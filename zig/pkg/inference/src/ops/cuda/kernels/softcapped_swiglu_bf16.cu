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
#include "routed_swiglu.cuh"

namespace {

// Gate and up share a [rows, 2 * columns] tensor. Accumulate the products
// and activation derivatives in FP32, then publish BF16 once.
template<bool Backward>
__global__ void softcapped_swiglu(
    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* upstream,
    unsigned count, unsigned columns, float gate_cap, float up_cap
) {
    const unsigned index = blockIdx.x * blockDim.x + threadIdx.x;
    if (index >= count) return;
    const unsigned gate_index = index + (index / columns) * columns;
    const unsigned up_index = gate_index + columns;
    if constexpr (!Backward) {
        output[index] = antfly_routed_swiglu::weighted(input[gate_index], input[up_index], 1.0f, gate_cap, up_cap);
    } else {
        const float gate = __bfloat162float(input[gate_index]);
        const float up = __bfloat162float(input[up_index]);
        const float grad = __bfloat162float(upstream[index]);
        const float2 dx = antfly_routed_swiglu::input_adjoint(gate, up, grad, gate_cap, up_cap);
        output[gate_index] = __float2bfloat16_rn(dx.x);
        output[up_index] = __float2bfloat16_rn(dx.y);
    }
}

} // namespace

extern "C" int antfly_softcapped_swiglu_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* upstream,
    unsigned rows, unsigned columns, float gate_cap, float up_cap, cudaStream_t stream
) {
    if (rows == 0 || columns == 0 || !(gate_cap > 0.0f) || !(up_cap > 0.0f)) return cudaErrorInvalidValue;
    constexpr unsigned threads = 256;
    const unsigned count = rows * columns;
    const unsigned blocks = (count + threads - 1) / threads;
    if (upstream) softcapped_swiglu<true><<<blocks, threads, 0, stream>>>(output, input, upstream, count, columns, gate_cap, up_cap);
    else softcapped_swiglu<false><<<blocks, threads, 0, stream>>>(output, input, upstream, count, columns, gate_cap, up_cap);
    return cudaPeekAtLastError();
}
