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
#include <stdint.h>
#include "routed_swiglu.cuh"

extern "C" __global__ void antfly_weighted_softcapped_swiglu_interleaved_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* gate_up, const float* route_weights,
    uint32_t columns, uint32_t rows, float gate_cap, float up_cap
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned row = blockIdx.y;
    if (column >= columns || row >= rows) return;
    const size_t index = (size_t)row * columns + column;
    output[index] = antfly_routed_swiglu::weighted(gate_up[2 * index], gate_up[2 * index + 1], route_weights[row], gate_cap, up_cap);
}

// Plain SwiGLU (`gate * sigmoid(gate) * up`) over two independent gate/up
// buffers, for checkpoints that calibrate and store those projections as
// separate matrices instead of one interleaved or column-split operand.
// `gate_cap`/`up_cap` do not apply: there is no softcap to skip. Unweighted:
// the route weight is applied after the down projection instead (see
// `antfly_reduce_weighted_routed_rows_bf16`), because a per-expert
// *calibrated* NVFP4 quantizer (fixed, checkpoint-exported scale, not the
// row's own peak magnitude) assumes the down projection's input carries the
// unweighted SwiGLU magnitude the checkpoint was calibrated against;
// pre-multiplying by a route weight well below 1 here shrinks that input
// below the calibrated scale's useful range before it is quantized, losing
// most of the signal to FP4 underflow.
extern "C" __global__ void antfly_routed_swiglu_separate_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* gate, const __nv_bfloat16* up,
    uint32_t columns, uint32_t rows
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned row = blockIdx.y;
    if (column >= columns || row >= rows) return;
    const size_t index = (size_t)row * columns + column;
    const float g = __bfloat162float(gate[index]);
    const float u = __bfloat162float(up[index]);
    const float value = g * antfly_routed_swiglu::sigmoid(g) * u;
    output[index] = __float2bfloat16_rn(value);
}

extern "C" __global__ void antfly_softcapped_swiglu_split_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input, unsigned width, float gate_cap, float up_cap
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    if (column >= width) return;
    const size_t base = (size_t)blockIdx.y * width * 2 + column;
    output[(size_t)blockIdx.y * width + column] =
        antfly_routed_swiglu::weighted(input[base], input[base + width], 1.0f, gate_cap, up_cap);
}
