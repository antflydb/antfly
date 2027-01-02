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
#include <cuda_bf16.h>

// The first key a query at absolute position `prefix - 1` sees.
__device__ __forceinline__ unsigned antfly_relative_gqa_begin(unsigned prefix, unsigned window) {
    return window != 0 && prefix > window ? prefix - window : 0u;
}

__device__ __forceinline__ float antfly_relative_bias_score(float dot, float scale, float bias) {
    return dot * scale + bias;
}

// One key of a running softmax: updates the maximum and denominator and
// returns (retain, add) for the numerator, `n = fma(add, v, n * retain)`.
__device__ __forceinline__ float2 antfly_online_softmax_step(float score, float & maximum, float & denominator) {
    const float updated = fmaxf(score, maximum);
    const float retain = expf(maximum - updated);
    const float add = expf(score - updated);
    denominator = __fmaf_rn(denominator, retain, add);
    maximum = updated;
    return make_float2(retain, add);
}

// The normalized, gated output: `(n / d) * sigmoid(gate)` as one division.
__device__ __forceinline__ __nv_bfloat16 antfly_gated_attention_output(float numerator, float denominator, float gate) {
    return __float2bfloat16_rn((numerator / denominator) / (1.0f + expf(-gate)));
}

__device__ __forceinline__ float antfly_relative_gqa_score(
    float dot, float scale, const __nv_bfloat16* relative, unsigned extent, unsigned distance
) {
    const float bias = distance < extent ? __bfloat162float(relative[distance]) : 0.0f;
    return antfly_relative_bias_score(dot, scale, bias);
}
