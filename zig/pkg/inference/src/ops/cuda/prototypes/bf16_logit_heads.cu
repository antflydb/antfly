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
#define thread_float float
#define thread_uint unsigned int
// Best of (score, id) across the 32 lanes; ties to the lower id.
static __device__ __forceinline__ void antfly_route_best(thread_float &score, thread_uint &id) {
    for (unsigned int off = 16u; off > 0u; off >>= 1u) {
        const float other = __shfl_xor_sync(0xffffffffu, score, off); const unsigned int other_id = __shfl_xor_sync(0xffffffffu, id, off);
        if (other > score || (other == score && other_id < id)) { score = other; id = other_id; }
    }
}
template<bool BiasedSigmoid> static __device__ __forceinline__ void antfly_route_select_row(const float *logits, const float *bias, const float *expert_scale, unsigned int *ids, float *weights, unsigned int row, unsigned int experts, unsigned int top_k, float logit_scale, float route_scale, unsigned int lane) {
    const float *l = logits + (unsigned long long)row * experts;
    unsigned int chosen[8]; float chosen_score[8];
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        float best = -3.402823466e+38f; unsigned int best_id = 0xffffffffu;
        for (unsigned int e = lane; e < experts; e += 32u) {
            bool taken = false;
            for (unsigned int p = 0u; p < slot; ++p) taken = taken || chosen[p] == e;
            if (taken) continue;
            const float s = BiasedSigmoid ? 1.0f / (1.0f + exp(-l[e])) + bias[e] : __bfloat162float(__float2bfloat16_rn(l[e])) * logit_scale;
            if (s > best || (s == best && e < best_id)) { best = s; best_id = e; }
        }
        antfly_route_best(best, best_id);
        chosen[slot] = best_id; chosen_score[slot] = best;
    }
    if (lane != 0u) return;
    float w[8]; float total = 0.0f;
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        w[slot] = BiasedSigmoid ? 1.0f / (1.0f + exp(-l[chosen[slot]])) : exp(chosen_score[slot] - chosen_score[0]);
        total += w[slot];
    }
    const float norm = total > 0.0f ? (BiasedSigmoid ? route_scale : 1.0f) / total : 0.0f;
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        const unsigned int e = chosen[slot];
        ids[(unsigned long long)row * top_k + slot] = e;
        weights[(unsigned long long)row * top_k + slot] = w[slot] * norm * (expert_scale ? expert_scale[e] : 1.0f);
    }
}
// With `expert_scale`, each route output is first scaled by its expert's
// scale: ((out * scale) * weight), the order the A4B schedules use.
static __device__ __forceinline__ void antfly_route_reduce_value(const float *route_output, const float *weights, const unsigned int *ids, const float *expert_scale, float *output, unsigned int rows, unsigned int top_k, unsigned int dim, unsigned int index) {
    if (index >= rows * dim) return;
    const unsigned int row = index / dim; const unsigned int col = index - row * dim;
    float value = 0.0f;
    for (unsigned int j = 0u; j < top_k; ++j) {
        const unsigned int route = row * top_k + j;
        const float out = route_output[(unsigned long long)route * dim + col];
        value += (expert_scale ? out * expert_scale[ids[route]] : out) * weights[route];
    }
    output[index] = value;
}
#undef thread_float
#undef thread_uint
extern "C" __global__ void antfly_route_select_softmax_bf16_logits(const float *logits, const float *bias, const float *expert_scale, unsigned int *ids, float *weights, unsigned int rows, unsigned int experts, unsigned int top_k, float logit_scale, float route_scale) {
    if (blockIdx.x >= rows || top_k == 0u || top_k > 8u || top_k > experts) return;
    antfly_route_select_row<false>(logits, bias, expert_scale, ids, weights, blockIdx.x, experts, top_k, logit_scale, route_scale, threadIdx.x & 31u);
}
#include <cuda_bf16.h>
extern "C" __global__ void antfly_softcap_bf16_logits_f32(float *dst, const float *src, unsigned long long count, float cap) {
    const unsigned long long i = (unsigned long long)blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    const float x = __bfloat162float(__float2bfloat16_rn(src[i]));
    dst[i] = cap * tanhf(x / cap);
}
