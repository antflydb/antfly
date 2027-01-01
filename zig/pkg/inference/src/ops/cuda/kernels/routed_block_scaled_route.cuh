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

#pragma once

#include <math.h>
#include <stdint.h>
#include "row_program.cuh"

namespace {

__device__ float stable_log_sigmoid(float x) {
    return fminf(x, 0.0f) - log1pf(expf(-fabsf(x)));
}

__device__ void normalize_selected_routes(float* weights, float (&selected)[8], unsigned topk, float maximum, float route_scale) {
    float sum = 0.0f;
    for (unsigned k = 0; k < topk; ++k) {
        selected[k] = expf(selected[k] - maximum);
        sum += selected[k];
    }
    for (unsigned k = 0; k < topk; ++k) weights[k] = (selected[k] / sum) * route_scale;
}

__device__ void route_warp_128(uint32_t* ids, float* weights, const float* logits, const float* bias, unsigned topk, float route_scale) {
    const unsigned lane = threadIdx.x;
    unsigned long long keys[4];
    #pragma unroll
    for (unsigned tile = 0; tile < 4; ++tile) {
        const unsigned expert = tile * 32 + lane;
        const float score = __frcp_rn(1.0f + expf(-logits[expert])) + bias[expert];
        const unsigned bits = score == 0.0f ? 0 : __float_as_uint(score);
        const unsigned ordered = bits >> 31 ? ~bits : bits ^ 0x80000000u;
        // The scalar scan never selects NaN or -infinity and resolves ties
        // by advancing in expert order. Keep both rules in the key.
        keys[tile] = score > -INFINITY ? ((unsigned long long)ordered << 32) | ~expert : 0;
    }

    unsigned selected_expert = 0;
    for (unsigned k = 0; k < topk; ++k) {
        auto best = max(max(keys[0], keys[1]), max(keys[2], keys[3]));
        #pragma unroll
        for (unsigned offset = 16; offset != 0; offset /= 2)
            best = max(best, __shfl_down_sync(0xffffffffu, best, offset));
        best = __shfl_sync(0xffffffffu, best, 0);
        const unsigned expert = best != 0 ? ~(unsigned)best : 0;
        #pragma unroll
        for (unsigned tile = 0; tile < 4; ++tile)
            if (expert == tile * 32 + lane) keys[tile] = 0;
        if (lane == k) selected_expert = expert;
        if (lane == 0) ids[k] = expert;
    }
    const float log_weight = lane < topk ? stable_log_sigmoid(logits[selected_expert]) : -INFINITY;
    const float maximum = __shfl_sync(0xffffffffu, antfly_row_warp_max(log_weight), 0);
    const float value = expf(log_weight - maximum);
    float sum = 0.0f;
    for (unsigned k = 0; k < topk; ++k) sum += __shfl_sync(0xffffffffu, value, k);
    if (lane < topk) weights[lane] = (value / sum) * route_scale;
}

} // namespace

extern "C" __global__ void antfly_route_biased_sigmoid_topk_f32(
    uint32_t* ids, float* weights, const float* logits, const float* bias,
    uint32_t experts, uint32_t topk, float route_scale
) {
    const unsigned row = blockIdx.x;
    const unsigned tid = threadIdx.x;
    const float* row_logits = logits + (size_t)row * experts;
    if (experts == 128 && blockDim.x == 32) {
        route_warp_128(ids + (size_t)row * topk, weights + (size_t)row * topk, row_logits, bias, topk, route_scale);
        return;
    }
    __shared__ float scores[256];
    if (tid < experts) scores[tid] = __frcp_rn(1.0f + expf(-row_logits[tid])) + bias[tid];
    __syncthreads();
    if (tid != 0) return;

    float selected[8];
    float maximum = -INFINITY;
    for (unsigned k = 0; k < topk; ++k) {
        unsigned best = 0;
        float best_score = -INFINITY;
        for (unsigned expert = 0; expert < experts; ++expert) {
            const float value = scores[expert];
            if (value > best_score) {
                best_score = value;
                best = expert;
            }
        }
        scores[best] = -INFINITY;
        ids[(size_t)row * topk + k] = best;
        selected[k] = stable_log_sigmoid(row_logits[best]);
        maximum = fmaxf(maximum, selected[k]);
    }
    normalize_selected_routes(weights + (size_t)row * topk, selected, topk, maximum, route_scale);
}
