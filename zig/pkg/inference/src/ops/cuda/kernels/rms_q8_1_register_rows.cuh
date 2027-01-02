// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once

// tile-codegen:begin rms_q8_1.register_rows family (do not edit; run: zig build tile-kernel-codegen -- --write)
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

#include <cuda_fp16.h>

// Exactly the production 256-thread reduction tree, including addition order.
__device__ __forceinline__ float antfly_rms_shared256_shuffle_sum(float value, float* partial) {
    const unsigned tid = threadIdx.x;
    partial[tid] = value;
    __syncthreads();
    if (tid < 32u) {
        const float a = partial[tid] + partial[tid + 128u];
        const float b = partial[tid + 64u] + partial[tid + 192u];
        const float c = partial[tid + 32u] + partial[tid + 160u];
        const float d = partial[tid + 96u] + partial[tid + 224u];
        float sum = (a + b) + (c + d);
        for (unsigned offset = 16u; offset; offset >>= 1u)
            sum += __shfl_down_sync(0xffffffffu, sum, offset);
        if (tid == 0u) partial[0] = sum;
    }
    __syncthreads();
    return partial[0];
}

__device__ __forceinline__ void antfly_quantize_q8_1_warp_store(unsigned char* block, float value) {
    const unsigned lane = threadIdx.x & 31u;
    float maximum = fabsf(value);
    for (int offset = 16; offset; offset >>= 1)
        maximum = fmaxf(maximum, __shfl_down_sync(0xffffffffu, maximum, offset));
    maximum = __shfl_sync(0xffffffffu, maximum, 0);
    const float scale = maximum > 0.0f ? maximum / 127.0f : 0.0f;
    int quantized = 0;
    if (scale > 0.0f) {
        quantized = __float2int_rn(value / scale);
        quantized = max(-127, min(127, quantized));
    }
    block[4u + lane] = (unsigned char)(signed char)quantized;
    if (lane == 0u) {
        const unsigned short raw = __half_as_ushort(__float2half_rn(scale));
        block[0] = (unsigned char)(raw & 255u);
        block[1] = (unsigned char)(raw >> 8u);
        block[2] = block[3] = 0u;
    }
}

// Op0 = weighted RMS; Op1 = weighted RMS + residual; Op2 = scale after add.
// A row is N * 256 values, N per thread. Tiled=false supports in-place F32
// output: all inputs are retained before publication. Tiled=true repeats
// the reduction across N CTAs to expose output quantization parallelism;
// its F32 output MUST NOT alias either input.
template <unsigned Op, bool Tiled, unsigned N>
__device__ __forceinline__ void antfly_rms_q8_1_register_rows_body(
    float* output, unsigned char* q8, unsigned short* bf16,
    const float* input, const float* weight, const float* residual,
    const float* scalar, unsigned rows, float eps
) {
    const unsigned row = Tiled ? blockIdx.x / N : blockIdx.x;
    const unsigned tile = Tiled ? blockIdx.x % N : 0u;
    if (row >= rows) return;
    const unsigned tid = threadIdx.x;
    const unsigned base = row * (N * 256u);
    __shared__ float partial[256];
    float values[N], weights[N], residuals[N];
#pragma unroll
    for (unsigned j = 0; j < N; ++j) {
        const unsigned index = tid + j * 256u;
        values[j] = input[base + index];
        if (!Tiled || j == tile) {
            weights[j] = weight[index];
            if (Op != 0u) residuals[j] = residual[base + index];
        }
    }
    float sum = 0.0f;
#pragma unroll
    for (unsigned j = 0; j < N; ++j) sum += values[j] * values[j];
    const float sumsq = antfly_rms_shared256_shuffle_sum(sum, partial);
    float mean;
    asm volatile("div.rn.f32 %0, %1, %2;" : "=f"(mean) : "f"(sumsq), "f"((float)(N * 256u)));
    const float norm_scale = rsqrtf(mean + eps);
    const float output_scale = Op == 2u ? scalar[0] : 1.0f;
#pragma unroll
    for (unsigned j = 0u; j < N; ++j) {
        if (Tiled && j != tile) continue;
        float value = values[j] * norm_scale * weights[j];
        if (Op != 0u) value += residuals[j];
        if (Op == 2u) value *= output_scale;
        const unsigned index = base + tid + j * 256u;
        output[index] = value;
        if (bf16) {
            const unsigned bits = __float_as_uint(value);
            bf16[index] = (unsigned short)((bits + 0x7fffu + ((bits >> 16u) & 1u)) >> 16u);
        }
        const unsigned block = row * (N * 8u) + j * 8u + (tid >> 5u);
        antfly_quantize_q8_1_warp_store(q8 + block * 36u, value);
    }
}

#define RMS_Q8_ENTRY(name, operation, tiled, n) \
extern "C" __global__ void name(float* output, unsigned char* q8, unsigned short* bf16, \
    const float* input, const float* weight, const float* residual, const float* scalar, \
    unsigned rows, float eps) { \
    antfly_rms_q8_1_register_rows_body<operation, tiled, n>(output, q8, bf16, input, weight, residual, scalar, rows, eps); \
}
RMS_Q8_ENTRY(antfly_rms_q8_1_2560, 0u, false, 10u)
RMS_Q8_ENTRY(antfly_rms_add_q8_1_2560, 1u, false, 10u)
RMS_Q8_ENTRY(antfly_rms_add_scale_q8_1_2560, 2u, false, 10u)
RMS_Q8_ENTRY(antfly_rms_q8_1_2560_tile256, 0u, true, 10u)
RMS_Q8_ENTRY(antfly_rms_add_q8_1_2560_tile256, 1u, true, 10u)
RMS_Q8_ENTRY(antfly_rms_add_scale_q8_1_2560_tile256, 2u, true, 10u)
RMS_Q8_ENTRY(antfly_rms_q8_1_1536_tile256, 0u, true, 6u)
RMS_Q8_ENTRY(antfly_rms_add_q8_1_1536_tile256, 1u, true, 6u)
RMS_Q8_ENTRY(antfly_rms_add_scale_q8_1_1536_tile256, 2u, true, 6u)
RMS_Q8_ENTRY(antfly_rms_q8_1_1024_tile256, 0u, true, 4u)
RMS_Q8_ENTRY(antfly_rms_add_q8_1_1024_tile256, 1u, true, 4u)
RMS_Q8_ENTRY(antfly_rms_q8_1_2048_tile256, 0u, true, 8u)
RMS_Q8_ENTRY(antfly_rms_add_q8_1_2048_tile256, 1u, true, 8u)
#undef RMS_Q8_ENTRY
// tile-codegen:end rms_q8_1.register_rows family
