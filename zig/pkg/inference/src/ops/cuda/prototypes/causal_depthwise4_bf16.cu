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

// Row `row` of the input, or of the history when negative; zero before
// the history's `valid_history` rows.
__device__ __forceinline__ __nv_bfloat16 antfly_causal_sample(const __nv_bfloat16 * input, const __nv_bfloat16 * history, int row, unsigned channel, unsigned channels, unsigned valid_history) {
    if (row >= 0) return input[(size_t)row * channels + channel];
    if ((unsigned)-row > valid_history) return __float2bfloat16_rn(0.0f);
    return history[(size_t)(row + 3) * channels + channel];
}

__device__ __forceinline__ float antfly_causal_tap_weight(
    const __nv_bfloat16 * weight, const __nv_bfloat16 * dynamic_taps,
    unsigned row, unsigned channel, unsigned channels, unsigned head_size, unsigned tap
) {
    if (!dynamic_taps) return __bfloat162float(weight[(size_t)channel * 4 + tap]);
    const size_t head = (size_t)row * (channels / head_size) + channel / head_size;
    return __bfloat162float(weight[(size_t)tap * channels + channel]) +
           __bfloat162float(dynamic_taps[head * 4 + tap]);
}

// The four products, oldest input first, with fused multiply-adds.
__device__ __forceinline__ float antfly_causal_taps4(
    const __nv_bfloat16 * input, const __nv_bfloat16 * history, const __nv_bfloat16 * weight, const __nv_bfloat16 * dynamic_taps,
    int row, unsigned channel, unsigned channels, unsigned head_size, unsigned valid_history
) {
    const bool dynamic = dynamic_taps != nullptr;
    float sum = 0.0f;
    #pragma unroll
    for (unsigned tap = 0; tap < 4; ++tap) {
        const unsigned lag = dynamic ? tap : 3 - tap;
        const float next = __bfloat162float(antfly_causal_sample(input, history, row - (int)lag, channel, channels, valid_history));
        sum = __fmaf_rn(next, antfly_causal_tap_weight(weight, dynamic_taps, row, channel, channels, head_size, tap), sum);
    }
    return sum;
}

namespace {

template<bool reference = false>
__device__ __nv_bfloat16 convolve(
    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps, int row, unsigned c, unsigned channels,
    unsigned head_size, unsigned valid_history, float output_scale
) {
    float sum;
    if (reference && dynamic_taps != nullptr) {
        // Training order: the four products round separately and add in pairs.
        float product[4];
        #pragma unroll
        for (unsigned tap=0;tap<4;++tap) {
            const float x=__bfloat162float(antfly_causal_sample(input,history,row-static_cast<int>(tap),c,channels,valid_history));
            product[tap]=x*antfly_causal_tap_weight(weight,dynamic_taps,row,c,channels,head_size,tap);
        }
        sum=(product[0]+product[2])+(product[1]+product[3]);
    } else {
        sum = antfly_causal_taps4(input, history, weight, dynamic_taps, row, c, channels, head_size, valid_history);
    }
    const size_t index = (size_t)row * channels + c;
    return __float2bfloat16_rn((sum + __bfloat162float(input[index])) * output_scale);
}

__device__ void stage_history(__nv_bfloat16* next_history, const __nv_bfloat16* input,
                              const __nv_bfloat16* history, unsigned c, unsigned channels,
                              unsigned rows, unsigned valid_history) {
    #pragma unroll
    for (unsigned i = 0; i < 3; ++i)
        next_history[(size_t)i * channels + c] = antfly_causal_sample(input, history, (int)rows - 3 + (int)i, c, channels, valid_history);
}

} // namespace

extern "C" __global__ void antfly_causal_depthwise4_bf16_staged_history(
    __nv_bfloat16* output, __nv_bfloat16* next_history,
    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps,
    uint32_t channels, uint32_t head_size, uint32_t rows, uint32_t valid_history,
    float output_scale
) {
    const uint32_t c = blockIdx.x * blockDim.x + threadIdx.x;
    const int row = (int)blockIdx.y;
    if (c >= channels) return;
    output[(size_t)row * channels + c] = convolve(input, history, weight, dynamic_taps,
                                                     row, c, channels, head_size, valid_history, output_scale);
    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
}

extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_bf16(
    __nv_bfloat16* output, __nv_bfloat16* next_history,
    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps, uint32_t channels, uint32_t rows, uint32_t valid_history,
    float output_scale, float clip, float eps
) {
    constexpr unsigned dim = 128;
    const unsigned lane = threadIdx.x;
    const int row = (int)blockIdx.y;
    const unsigned head_base = blockIdx.x * dim;
    const unsigned c = head_base + lane;
    // Keep the original BF16 stage and one thread per stencil channel.
    __shared__ __nv_bfloat16 values[dim];
    values[lane] = convolve(input, history, weight, dynamic_taps, row, c, channels, dim, valid_history, output_scale);
    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    __syncthreads();
    if (lane >= 32) return;

    // A single warp preserves the original head normalization accumulation order.
    float data[4];
    float square = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        data[i] = __bfloat162float(values[i * 32 + lane]);
        square = __fmaf_rn(data[i], data[i], square);
    }
    const float norm = antfly_head_norm_factor(square, dim, clip, eps);
    const size_t base = (size_t)row * channels + head_base;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i)
        output[base + i * 32 + lane] = __float2bfloat16_rn(data[i] * norm);
}

extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_warp2_bf16(
    __nv_bfloat16* output, __nv_bfloat16* next_history,
    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps, unsigned channels, unsigned rows, unsigned valid_history,
    float output_scale, float clip, float eps
) {
    constexpr unsigned dim = 128;
    const unsigned lane = threadIdx.x & 31;
    const unsigned head = blockIdx.x * 2 + threadIdx.x / 32;
    const unsigned head_base = head * dim;
    if (head_base >= channels) return;
    const int row = (int)blockIdx.y;
    float data[4];
    float square = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned c = head_base + lane + i * 32;
        data[i] = __bfloat162float(convolve(input, history, weight, dynamic_taps,
                                                 row, c, channels, dim, valid_history, output_scale));
        square = __fmaf_rn(data[i],data[i],square);
        if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    }
    const float factor = antfly_head_norm_factor(square, dim, clip, eps);
    const size_t base = (size_t)row * channels + head_base + lane;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) output[base + i * 32] = __float2bfloat16_rn(data[i] * factor);
}


// Each input owns its residual contribution and the four future output
// rows that used it. This is the full-sequence adjoint with zero left padding.
extern "C" __global__ void antfly_causal_depthwise4_input_vjp_bf16_f32(
    float* dx, const float* upstream, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps, unsigned rows, unsigned channels,
    unsigned head_size, float scale
) {
    const unsigned row = blockIdx.y;
    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    if (c >= channels) return;
    const size_t index = (size_t)row * channels + c;
    float sum = upstream[index];
    #pragma unroll
    for (unsigned lag = 0; lag < 4; ++lag) {
        const unsigned out_row = row + lag;
        if (out_row < rows) {
            const unsigned tap = dynamic_taps ? lag : 3 - lag;
            const float w = antfly_causal_tap_weight(weight, dynamic_taps, out_row, c, channels, head_size, tap);
            sum = __fmaf_rn(upstream[(size_t)out_row * channels + c], w, sum);
        }
    }
    dx[index] = sum * scale;
}

// The static reference stencil publishes BF16 at both sides of a separate
// F32 scaling, convolution and residual sum.
extern "C" __global__ void antfly_causal_depthwise4_static_published_input_vjp_bf16_f32(
    float* dx, const float* upstream, const __nv_bfloat16* weight,
    unsigned rows, unsigned channels, float scale
) {
    const unsigned row = blockIdx.y;
    const unsigned channel = blockIdx.x * blockDim.x + threadIdx.x;
    if (channel >= channels) return;
    const size_t index = size_t(row) * channels + channel;
    const auto gradient = [&](size_t i) {
        return __bfloat162float(__float2bfloat16_rn(upstream[i])) * scale;
    };
    float convolution = 0.0f;
    #pragma unroll
    for (unsigned lag = 0; lag < 4; ++lag) {
        if (row + lag < rows) {
            const float tap = antfly_causal_tap_weight(weight, nullptr, 0, channel, channels, channels, 3 - lag);
            convolution = __fmaf_rn(gradient(index + size_t(lag) * channels), tap, convolution);
        }
    }
    dx[index] = __bfloat162float(__float2bfloat16_rn(convolution + gradient(index)));
}

// Each window product is materialized in F32 before the unfold adjoint adds
// the overlapping rows. The residual receives the same scaled cotangent.
extern "C" __global__ void antfly_causal_depthwise4_dynamic_published_input_vjp_bf16_f32(
    float* dx, const float* upstream, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps, unsigned rows, unsigned channels,
    unsigned head_size, float scale
) {
    const unsigned row = blockIdx.y;
    const unsigned channel = blockIdx.x * blockDim.x + threadIdx.x;
    if (channel >= channels) return;
    const size_t index = size_t(row) * channels + channel;
    float sum = 0.0f;
    #pragma unroll
    for (unsigned lag = 0; lag < 4; ++lag) {
        if (row + lag < rows) {
            const unsigned current = row + lag;
            const float grad = upstream[size_t(current) * channels + channel] * scale;
            const float tap = antfly_causal_tap_weight(weight, dynamic_taps, current, channel, channels, head_size, lag);
            sum += grad * tap;
        }
    }
    dx[index] = __bfloat162float(__float2bfloat16_rn(sum + upstream[index] * scale));
}

extern "C" __global__ void antfly_causal_depthwise4_dynamic_published_tap_vjp_bf16_f32(
    float* dtaps, const float* upstream, const __nv_bfloat16* input,
    unsigned channels, unsigned head_size, float scale
) {
    const unsigned row = blockIdx.y, head = blockIdx.x;
    const unsigned lag = threadIdx.x / 4;
    const unsigned lane = threadIdx.x % 4;
    float partials[4] = {};
    if (row >= lag) {
        const size_t source = size_t(row - lag) * channels + head * head_size;
        const size_t dest = size_t(row) * channels + head * head_size;
        for (unsigned c = lane; c < head_size; c += 16) {
            #pragma unroll
            for (unsigned i = 0; i < 4; ++i) {
                const unsigned channel = c + 4 * i;
                if (channel < head_size)
                    partials[i] += (upstream[dest + channel] * scale) * __bfloat162float(input[source + channel]);
            }
        }
    }
    float sum = ((partials[0] + partials[1]) + partials[2]) + partials[3];
    sum += __shfl_down_sync(0xffff, sum, 2, 4);
    sum += __shfl_down_sync(0xffff, sum, 1, 4);
    if (lane == 0)
        dtaps[(size_t(row) * (channels / head_size) + head) * 4 + lag] = __bfloat162float(__float2bfloat16_rn(sum));
}

// Dynamic taps are shared by every channel of one head. One warp owns
// their four reductions and writes zeros for the left-padding terms.
extern "C" __global__ void antfly_causal_depthwise4_dynamic_vjp_bf16_f32(
    float* dtaps, const float* upstream, const __nv_bfloat16* input,
    unsigned channels, unsigned head_size, float scale
) {
    const unsigned row = blockIdx.y, head = blockIdx.x, lane = threadIdx.x;
    const unsigned begin = head * head_size;
    const size_t base = (size_t)row * channels + begin;
    #pragma unroll
    for (unsigned lag = 0; lag < 4; ++lag) {
        float dot = 0.0f;
        if (row >= lag) {
            const size_t source = (size_t)(row - lag) * channels + begin;
            for (unsigned c = lane; c < head_size; c += 32)
                dot = __fmaf_rn(upstream[base + c], __bfloat162float(input[source + c]), dot);
        }
        dot = antfly_row_warp_sum(dot);
        if (lane == 0) dtaps[((size_t)row * (channels / head_size) + head) * 4 + lag] = dot * scale;
    }
}

__device__ float head_factor(float sum, unsigned dim, float clip, float eps) {
    sum = __shfl_sync(0xffffffffu, antfly_row_warp_sum(sum), 0);
    return clip > 0 ? fminf(1.0f, clip * __frcp_rn(sqrtf(sum) + eps))
                    : rsqrtf(sum / float(dim) + eps);
}

extern "C" __global__ void antfly_causal_depthwise4_bf16_staged_history_training(
    __nv_bfloat16* output, __nv_bfloat16* next_history,
    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps,
    uint32_t channels, uint32_t head_size, uint32_t rows, uint32_t valid_history,
    float output_scale
) {
    const uint32_t c = blockIdx.x * blockDim.x + threadIdx.x;
    const int row = (int)blockIdx.y;
    if (c >= channels) return;
    output[(size_t)row * channels + c] = convolve<true>(input, history, weight, dynamic_taps,
                                                     row, c, channels, head_size, valid_history, output_scale);
    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
}

extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_bf16_training(
    __nv_bfloat16* output, __nv_bfloat16* next_history,
    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps, uint32_t channels, uint32_t rows, uint32_t valid_history,
    float output_scale, float clip, float eps
) {
    constexpr unsigned dim = 128;
    const unsigned lane = threadIdx.x;
    const int row = (int)blockIdx.y;
    const unsigned head_base = blockIdx.x * dim;
    const unsigned c = head_base + lane;
    // Keep the original BF16 stage and one thread per stencil channel.
    __shared__ __nv_bfloat16 values[dim];
    values[lane] = convolve<true>(input, history, weight, dynamic_taps, row, c, channels, dim, valid_history, output_scale);
    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    __syncthreads();
    if (lane >= 32) return;

    // Adjacent channel groups use four independent square terms per lane.
    float data[4];
    float square = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        data[i] = __bfloat162float(values[lane * 4 + i]);
        square += data[i] * data[i];
    }
    const float norm = head_factor(square, dim, clip, eps);
    const size_t base = (size_t)row * channels + head_base;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i)
        output[base + lane * 4 + i] = __float2bfloat16_rn(data[i] * norm);
}

extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_warp2_bf16_training(
    __nv_bfloat16* output, __nv_bfloat16* next_history,
    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    const __nv_bfloat16* dynamic_taps, unsigned channels, unsigned rows, unsigned valid_history,
    float output_scale, float clip, float eps
) {
    constexpr unsigned dim = 128;
    const unsigned lane = threadIdx.x & 31;
    const unsigned head = blockIdx.x * 2 + threadIdx.x / 32;
    const unsigned head_base = head * dim;
    if (head_base >= channels) return;
    const int row = (int)blockIdx.y;
    float data[4];
    float square = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned c = head_base + lane * 4 + i;
        data[i] = __bfloat162float(convolve<true>(input, history, weight, dynamic_taps,
                                                 row, c, channels, dim, valid_history, output_scale));
        square += data[i] * data[i];
        if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    }
    const float factor = head_factor(square, dim, clip, eps);
    const size_t base = (size_t)row * channels + head_base + lane * 4;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) output[base + i] = __float2bfloat16_rn(data[i] * factor);
}
