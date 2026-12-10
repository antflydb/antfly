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

#include <cuda_runtime.h>

extern "C" __global__ void antfly_attention_relative_score_softmax_f32_warp32(float *out, const float *content, const float *relative, unsigned int rows, unsigned int queries, unsigned int keys, float scale, float *log_mass) {
    const unsigned int row = blockIdx.x * 4u + threadIdx.x / 32u;
    const unsigned int lane = threadIdx.x % 32u;
    const bool publish_mass = log_mass != nullptr;
    if (row >= rows) return;
    const unsigned int base = row * keys;
    const unsigned int relative_base = row * (queries + keys - 1u) + (queries - 1u - row % queries);
    float maximum = -INFINITY;
    for (unsigned int col = lane; col < keys; col += 32u) {
        const float value = content[base + col] * scale + relative[relative_base + col] * scale;
        maximum = fmaxf(maximum, value);
    }
    for (int step = 16; step > 0; step /= 2) maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, step));
    float sum = 0.0f;
    for (unsigned int col = lane; col < keys; col += 32u) {
        const float value = content[base + col] * scale + relative[relative_base + col] * scale;
        sum += expf(value - maximum);
    }
    for (int step = 16; step > 0; step /= 2) sum += __shfl_xor_sync(0xffffffffu, sum, step);
    if (publish_mass && lane == 0u) log_mass[row] = maximum + logf(sum);
    for (unsigned int col = lane; col < keys; col += 32u) {
        const float value = content[base + col] * scale + relative[relative_base + col] * scale;
        out[base + col] = expf(value - maximum) / sum;
    }
}

extern "C" __global__ void antfly_attention_merge_normalized_f32_warp32(float *out, float *output_mass, const float *previous, const float *next, const float *previous_mass, const float *next_mass, unsigned int rows, unsigned int width) {
    const unsigned int row = blockIdx.x * 4u + threadIdx.x / 32u;
    const unsigned int lane = threadIdx.x % 32u;
    if (row >= rows) return;
    float weight_a = 0.0f, weight_b = 0.0f;
    if (lane == 0u) {
        const float a = previous_mass[row], b = next_mass[row];
        const float maximum = fmaxf(a, b);
        weight_a = expf(a - maximum);
        weight_b = expf(b - maximum);
        const float sum = weight_a + weight_b;
        output_mass[row] = maximum + logf(sum);
        weight_a /= sum;
        weight_b /= sum;
    }
    weight_a = __shfl_sync(0xffffffffu, weight_a, 0); weight_b = __shfl_sync(0xffffffffu, weight_b, 0);
    const unsigned int base = row * width;
    for (unsigned int col = lane; col < width; col += 32u) {
        out[base + col] = weight_a * previous[base + col] + weight_b * next[base + col];
    }
}
