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
