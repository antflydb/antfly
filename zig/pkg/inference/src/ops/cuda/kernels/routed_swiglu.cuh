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
#include <math.h>
#include "block_scaled_formats.cuh"

namespace antfly_routed_swiglu {

__device__ inline float sigmoid(float x) { return antfly_sigmoid(x); }

__device__ inline float softcap(float x, float cap) { return antfly_softcap(x, cap); }

__device__ inline __nv_bfloat16 weighted(__nv_bfloat16 gate_word, __nv_bfloat16 up_word,
                                        float route_weight, float gate_cap, float up_cap) {
    const float gate = __bfloat162float(gate_word);
    const float up = __bfloat162float(up_word);
    const float value = antfly_capped_swiglu(gate, up, gate_cap, up_cap) * route_weight;
    return __float2bfloat16_rn(value);
}

template<bool fused_gate_derivative = false>
__device__ inline float2 input_adjoint(float gate, float up, float grad, float gate_cap, float up_cap) {
    const float g = tanhf(gate / gate_cap);
    const float u = tanhf(up / up_cap);
    const float s = sigmoid(gate);
    const float gate_value = gate_cap * g;
    if constexpr (fused_gate_derivative) {
        const float gate_sigmoid = gate_value * s;
        const float d_gate = __fmaf_rn(s, __fmaf_rn(-g, g, 1.0f), (1.0f - s) * gate_sigmoid);
        return make_float2(grad * (up_cap * u) * d_gate, grad * gate_sigmoid * __fmaf_rn(-u, u, 1.0f));
    }
    return make_float2(
        grad * (up_cap * u) * (s * (1.0f - g * g) + gate_value * s * (1.0f - s)),
        grad * (gate_value * s) * (1.0f - u * u)
    );
}

} // namespace antfly_routed_swiglu
