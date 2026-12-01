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

namespace {
__device__ float block_sum(float x, float* shared) {
    const unsigned lane = threadIdx.x % 32u;
    const unsigned warp = threadIdx.x / 32u;
    x = antfly_row_warp_sum(x);
    if (lane == 0u) shared[warp] = x;
    __syncthreads();
    x = lane < 4u ? shared[lane] : 0.0f;
    x = __shfl_sync(0xffffffffu, antfly_row_warp_sum(x), 0);
    __syncthreads();
    return x;
}

__device__ float tanh_approx(float x) {
    float y;
    asm("tanh.approx.f32 %0, %1;" : "=f"(y) : "f"(x));
    return y;
}
} // namespace

namespace {
__device__ void residual_weights(
    const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    const float* query, unsigned rows, unsigned row, unsigned width, unsigned source_count, float eps,
    float* reduce, float* logits, float* normalized_weights,
    float* source_inverse = nullptr, float* source_query_dot = nullptr
) {
    const unsigned tid = threadIdx.x;
    const float query_scale = rsqrtf((float)width);
    for (unsigned source = 0; source < source_count; ++source) {
        const bool is_last = source + 1 == source_count;
        const __nv_bfloat16* base = is_last ? last + (size_t)row * width : blocks + ((size_t)source * rows + row) * width;
        const bool has_add = add_last && is_last;
        float dot = 0.0f, square = 0.0f;
        for (unsigned i = tid; i < width; i += 128u) {
            const float term = __bfloat162float(base[i]) + (has_add ? __bfloat162float(add_last[(size_t)row * width + i]) : 0.0f);
            dot = __fmaf_rn(term, query[i] * query_scale, dot);
            square = __fmaf_rn(term, term, square);
        }
        dot = block_sum(dot, reduce);
        const float inverse = rsqrtf(block_sum(square, reduce) / width + eps);
        if (tid == 0u) {
            logits[source] = dot * inverse;
            normalized_weights[source] = inverse;
            if (source_inverse) source_inverse[source] = inverse;
            if (source_query_dot) source_query_dot[source] = dot;
        }
    }
    if (tid == 0u) {
        float max_logit = -INFINITY;
        for (unsigned source = 0; source < source_count; ++source)
            max_logit = fmaxf(max_logit, logits[source]);
        float denominator = 0.0f;
        for (unsigned source = 0; source < source_count; ++source) {
            logits[source] = expf(logits[source] - max_logit);
            denominator += logits[source];
        }
        for (unsigned source = 0; source < source_count; ++source)
            normalized_weights[source] *= logits[source] / denominator;
    }
    __syncthreads();
}

__device__ float residual_value(
    const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    unsigned rows, unsigned row, unsigned width, unsigned sources, unsigned column, const float* weights
) {
    float value = 0;
    for (unsigned i = 0; i < sources; ++i) {
        const bool final = i + 1 == sources;
        const __nv_bfloat16* base = final ? last + (size_t)row * width : blocks + ((size_t)i * rows + row) * width;
        const float update = final && add_last ? __bfloat162float(add_last[(size_t)row * width + column]) : 0.0f;
        value = __fmaf_rn(__bfloat162float(base[column]) + update, weights[i], value);
    }
    return value;
}
} // namespace

extern "C" __global__ void antfly_mix_normalized_residual_blocks_bf16_f32(
    float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    const float* query, uint32_t rows, uint32_t width, uint32_t source_count, float eps
) {
    const unsigned row = blockIdx.x;
    __shared__ float reduce[4], logits[8], weights[8];
    residual_weights(blocks, last, add_last, query, rows, row, width, source_count, eps, reduce, logits, weights);
    for (unsigned i = threadIdx.x; i < width; i += 128u)
        output[(size_t)row * width + i] = residual_value(blocks, last, add_last, rows, row, width, source_count, i, weights);
}

extern "C" __global__ void antfly_mix_residual_blocks_rms_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    const float* query, const __nv_bfloat16* gamma, uint32_t rows, uint32_t width, uint32_t sources,
    float epsilon, float norm_epsilon
) {
    const unsigned row = blockIdx.x;
    __shared__ float reduce[4], logits[8], weights[8], mixed[4096];
    residual_weights(blocks, last, add_last, query, rows, row, width, sources, epsilon, reduce, logits, weights);
    float square = 0;
    for (unsigned i = threadIdx.x; i < width; i += 128u) {
        const float value = residual_value(blocks, last, add_last, rows, row, width, sources, i, weights);
        mixed[i] = value;
        square = __fmaf_rn(value, value, square);
    }
    const float norm = rsqrtf(block_sum(square, reduce) / width + norm_epsilon);
    for (unsigned i = threadIdx.x; i < width; i += 128u)
        out[(size_t)row * width + i] = __float2bfloat16_rn((mixed[i] * norm) * __bfloat162float(gamma[i]));
}

namespace {
template<class T> struct SharedRows { const T* values[3]; };
static_assert(sizeof(SharedRows<float>) == 24, "row pointer group ABI");

__device__ void mix_normalize_pair(
    __nv_bfloat16* pair, float* message, const float* dest,
    const __nv_bfloat16* first, const __nv_bfloat16* second, const float* query,
    uint32_t rows, uint32_t row, uint32_t width, float eps
) {
    const size_t base = (size_t)row * width;
    __shared__ float reduce[4], logits[2], weights[2];
    residual_weights(first, second, nullptr, query, rows, row, width, 2, eps, reduce, logits, weights);
    float dest_square = 0, msg_square = 0;
    for (unsigned i = threadIdx.x; i < width; i += 128u) {
        const float value = residual_value(first, second, nullptr, rows, row, width, 2, i, weights);
        message[base + i] = value;
        dest_square = __fmaf_rn(dest[base + i], dest[base + i], dest_square);
        msg_square = __fmaf_rn(value, value, msg_square);
    }
    const float dest_norm = rsqrtf(block_sum(dest_square, reduce) / width + eps);
    const float msg_norm = rsqrtf(block_sum(msg_square, reduce) / width + eps);
    for (unsigned i = threadIdx.x; i < width; i += 128u) {
        pair[base * 2 + i] = __float2bfloat16_rn(dest[base + i] * dest_norm);
        pair[base * 2 + width + i] = __float2bfloat16_rn(message[base + i] * msg_norm);
    }
}

__device__ __forceinline__ float blend_value(float input, float message, float gain, float forget) {
    return (1.0f - tanh_approx(forget)) * input + tanh_approx(gain) * message;
}

__device__ void blend_rms(
    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
) {
    const unsigned tid = threadIdx.x;
    __shared__ float reduce[4];
    float square = 0.0f;
    for (unsigned i = tid; i < width; i += 128u) {
        const float x = blend_value(input[i], message[i], gain[i], forget[i]);
        square = __fmaf_rn(x, x, square);
    }
    const float norm = rsqrtf(block_sum(square, reduce) / width + eps);
    for (unsigned i = tid; i < width; i += 128u) {
        const float x = blend_value(input[i], message[i], gain[i], forget[i]);
        output[i] = __float2bfloat16_rn((x * norm) * __bfloat162float(gamma[i]));
    }
}
__device__ void blend_rms_cached(
    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
) {
    const unsigned tid = threadIdx.x;
    __shared__ float reduce[4];
    float values[18];
    float square = 0.0f;
    #pragma unroll
    for (unsigned j = 0; j < 18; ++j) {
        const unsigned i = tid + j * 128u;
        const float x = blend_value(input[i], message[i], gain[i], forget[i]);
        values[j] = x;
        square = __fmaf_rn(x, x, square);
    }
    const float norm = rsqrtf(block_sum(square, reduce) / width + eps);
    #pragma unroll
    for (unsigned j = 0; j < 18; ++j) {
        const unsigned i = tid + j * 128u;
        const float x = values[j];
        output[i] = __float2bfloat16_rn((x * norm) * __bfloat162float(gamma[i]));
    }
}

} // namespace

extern "C" __global__ void antfly_mix_two_blocks_normalize_pair_bf16(
    __nv_bfloat16* pair, float* message, const float* dest,
    const __nv_bfloat16* first, const __nv_bfloat16* second, const float* query,
    uint32_t rows, uint32_t width, float eps
) {
    mix_normalize_pair(pair, message, dest, first, second, query, rows, blockIdx.x, width, eps);
}

extern "C" __global__ void antfly_mix_two_blocks_normalize_three_pairs_bf16(
    __nv_bfloat16* pairs, float* messages, const float* dest, uint32_t dest_stride,
    const __nv_bfloat16* first, const __nv_bfloat16* second, const __grid_constant__ SharedRows<float> queries,
    uint32_t width, float eps
) {
    const unsigned row = blockIdx.x;
    const size_t base = (size_t)row * width;
    mix_normalize_pair(pairs + base * 2, messages + base, dest + (size_t)row * dest_stride,
                       first, second, queries.values[row], 1, 0, width, eps);
}

extern "C" __global__ void antfly_controller_blend_rms_f32_bf16(
    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
) {
    const size_t base = (size_t)blockIdx.x * width;
    blend_rms(output + base, input + base, message + base, gain + base, forget + base, gamma, width, eps);
}

extern "C" __global__ void antfly_controller_blend_three_rms_f32_bf16(
    __nv_bfloat16* output, const float* dest, uint32_t dest_stride, const float* messages,
    const float* gains_and_forgets, const __grid_constant__ SharedRows<__nv_bfloat16> gammas, uint32_t width, float eps
) {
    const unsigned row = blockIdx.x;
    const size_t base = (size_t)row * width;
    const float* gains = gains_and_forgets + base * 2;
    blend_rms(output + base, dest + (size_t)row * dest_stride, messages + base,
              gains, gains + width, gammas.values[row], width, eps);
}

namespace {
__device__ __forceinline__ void rms_norm_row(
    __nv_bfloat16* output, const void* source, const __nv_bfloat16* gamma,
    uint32_t width, size_t base, uint32_t input_f32, float eps
) {
    const unsigned tid = threadIdx.x;
    __shared__ float reduce[4];
    float square = 0.0f;
    for (unsigned i = tid; i < width; i += 128u) {
        const float x = input_f32 ? ((const float*)source)[base + i] : __bfloat162float(((const __nv_bfloat16*)source)[base + i]);
        square = __fmaf_rn(x, x, square);
    }
    const float norm = rsqrtf(block_sum(square, reduce) / width + eps);
    for (unsigned i = tid; i < width; i += 128u) {
        const float x = input_f32 ? ((const float*)source)[base + i] : __bfloat162float(((const __nv_bfloat16*)source)[base + i]);
        output[i] = __float2bfloat16_rn((x * norm) * __bfloat162float(gamma[i]));
    }
}
} // namespace

extern "C" __global__ void antfly_rms_norm_to_bf16(
    __nv_bfloat16* output, const void* source, const __nv_bfloat16* gamma,
    uint32_t width, uint32_t input_f32, float eps
) {
    const size_t base = (size_t)blockIdx.x * width;
    rms_norm_row(output + base, source, gamma, width, base, input_f32, eps);
}

extern "C" __global__ void antfly_gather_rows_rms_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* table, const uint32_t* ids,
    const __nv_bfloat16* gamma, uint32_t width, uint32_t table_rows, float eps
) {
    const uint32_t id = ids[blockIdx.x];
    auto* row = output + (size_t)blockIdx.x * width;
    if (id >= table_rows) {
        for (unsigned i = threadIdx.x; i < width; i += 128u) row[i] = __float2bfloat16_rn(0);
        return;
    }
    rms_norm_row(row, table, gamma, width, (size_t)id * width, 0, eps);
}

extern "C" __global__ void antfly_residual_sum3_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* prev, const __nv_bfloat16* a,
    const __nv_bfloat16* b, uint32_t values
) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < values) {
        const float p = prev ? __bfloat162float(prev[i]) : 0.0f;
        out[i] = __float2bfloat16_rn((p + __bfloat162float(a[i])) + __bfloat162float(b[i]));
    }
}

extern "C" __global__ void antfly_softcap_logits_f32(float* logits, uint32_t count, float cap) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < count) logits[i] = tanh_approx(logits[i] / cap) * cap;
}

extern "C" __global__ void antfly_controller_blend_rms_w2304_f32_bf16(
    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
) {
    const size_t base = (size_t)blockIdx.x * width;
    blend_rms_cached(output + base, input + base, message + base, gain + base, forget + base, gamma, width, eps);
}


extern "C" __global__ void antfly_mix_residual_blocks_input_vjp_bf16_f32(
    float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    const float* query, const __nv_bfloat16* gamma, const float* upstream,
    uint32_t rows, uint32_t width, uint32_t sources, float epsilon, float norm_epsilon
) {
    const unsigned tid = threadIdx.x;
    const unsigned row = blockIdx.x;
    const size_t row_offset = (size_t)row * width;
    __shared__ float reduce[4], logits[8], weights[8], inverse[8], query_dot[8], mixed[4096];
    residual_weights(blocks, last, add_last, query, rows, row, width, sources, epsilon,
                     reduce, logits, weights, inverse, query_dot);
    float square = 0, cross = 0;
    for (unsigned i = tid; i < width; i += 128u) {
        const float y = residual_value(blocks, last, add_last, rows, row, width, sources, i, weights);
        mixed[i] = y;
        if (gamma) {
            const float weighted = upstream[row_offset + i] * __bfloat162float(gamma[i]);
            square = __fmaf_rn(y, y, square);
            cross = __fmaf_rn(y, weighted, cross);
        }
    }
    const float scale = gamma ? rsqrtf(block_sum(square, reduce) / width + norm_epsilon) : 1.0f;
    const float norm_center = gamma ? block_sum(cross, reduce) * scale * scale / width : 0.0f;
    float center_acc = 0;
    for (unsigned i = tid; i < width; i += 128u) {
        const float g = gamma ? upstream[row_offset + i] * __bfloat162float(gamma[i])
                              : upstream[row_offset + i];
        const float y = mixed[i];
        const float d = (g - y * norm_center) * scale;
        mixed[i] = d;
        center_acc = __fmaf_rn(d, y, center_acc);
    }
    const float center = block_sum(center_acc, reduce);
    const float query_scale = rsqrtf((float)width);
    for (unsigned source = 0; source < sources; ++source) {
        const bool final = source + 1 == sources;
        const __nv_bfloat16* x = final ? last + row_offset : blocks + ((size_t)source * rows + row) * width;
        const __nv_bfloat16* add = final && add_last ? add_last + row_offset : nullptr;
        float source_cross = 0;
        for (unsigned i = tid; i < width; i += 128u) {
            const float value = __bfloat162float(x[i]) + (add ? __bfloat162float(add[i]) : 0.0f);
            source_cross = __fmaf_rn(value, mixed[i], source_cross);
        }
        source_cross = block_sum(source_cross, reduce);
        const float inv = inverse[source];
        const float logit_gradient = source_cross * inv - center;
        const float radial = (source_cross + logit_gradient * query_dot[source]) * inv * inv / width;
        float* dst = output + ((size_t)source * rows + row) * width;
        for (unsigned i = tid; i < width; i += 128u) {
            const float value = __bfloat162float(x[i]) + (add ? __bfloat162float(add[i]) : 0.0f);
            dst[i] = weights[source] * (mixed[i] + logit_gradient * (query[i] * query_scale) - radial * value);
        }
    }
}

extern "C" __global__ void antfly_controller_blend_rms_input_vjp_f32(
    float* dinput, float* dmessage, float* dgain, float* dforget,
    const float* input, const float* message, const float* gain, const float* forget,
    const __nv_bfloat16* gamma, const float* upstream, unsigned width, float eps
) {
    const size_t base = (size_t)blockIdx.x * width;
    __shared__ float reduce[4];
    float square = 0, cross = 0;
    for (unsigned i = threadIdx.x; i < width; i += 128u) {
        const size_t at = base + i;
        const float x = blend_value(input[at], message[at], gain[at], forget[at]);
        square = __fmaf_rn(x, x, square);
        cross = __fmaf_rn(x, upstream[at] * __bfloat162float(gamma[i]), cross);
    }
    const float scale = rsqrtf(block_sum(square, reduce) / width + eps);
    const float center = block_sum(cross, reduce) * scale * scale / width;
    for (unsigned i = threadIdx.x; i < width; i += 128u) {
        const size_t at = base + i;
        const float g = tanh_approx(gain[at]), f = tanh_approx(forget[at]);
        const float x = blend_value(input[at], message[at], gain[at], forget[at]);
        const float dy = (upstream[at] * __bfloat162float(gamma[i]) - x * center) * scale;
        dinput[at] = dy * (1.0f - f);
        dmessage[at] = dy * g;
        dgain[at] = (dy * message[at]) * (1.0f - g * g);
        dforget[at] = (-dy * input[at]) * (1.0f - f * f);
    }
}

// The two normalized F32 operands were published as one row-interleaved BF16 pair.
// Accumulate the two pair cotangents into the corresponding blend cotangents.
extern "C" __global__ void antfly_normalized_pair_accumulate_input_vjp_f32(
    float* dfirst, float* dsecond, const float* first, const float* second,
    const float* upstream, unsigned width, float eps
) {
    const size_t base = (size_t)blockIdx.x * width;
    const float* src = (blockIdx.y == 0 ? first : second) + base;
    float* dx = (blockIdx.y == 0 ? dfirst : dsecond) + base;
    const float* dy = upstream + base * 2 + blockIdx.y * width;
    __shared__ float reduce[4];
    float square = 0, cross = 0;
    for (unsigned i = threadIdx.x; i < width; i += 128u) {
        square = __fmaf_rn(src[i], src[i], square);
        cross = __fmaf_rn(src[i], dy[i], cross);
    }
    const float scale = rsqrtf(block_sum(square, reduce) / width + eps);
    const float center = block_sum(cross, reduce) * scale * scale / width;
    for (unsigned i = threadIdx.x; i < width; i += 128u)
        dx[i] += (dy[i] - src[i] * center) * scale;
}
