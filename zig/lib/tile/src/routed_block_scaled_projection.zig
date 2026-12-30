// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0 AND MIT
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

//! Routed block-scaled expert image for CUDA (`routed_block_scaled_projection`,
//! compute_80): the shared quantize, dot, route, combine and activation entries
//! from `block_scaled` (`kernels/routed_block_scaled_*.cuh`), plus the routed
//! expert training kernels written here: packing routed inputs with their
//! adjoints, the softcapped split SwiGLU input VJPs, the route weight and
//! normalized sigmoid top-k router VJPs, ordered and unordered routed input
//! adjoint accumulation, and the top-8 gather and four-partial combine.
//!
//! Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/routed_block_scaled_projection.cu`;
//! `scripts/regen_cuda_standalone.py` builds `routed_block_scaled_projection.ptx`
//! (CUDA 13.0, compute_80).

pub const ordered_exp =
    \\// Arithmetic profile for ordered FP32 exponentiation before BF16 publication.
    \\// Adapted from Zig 0.17 compiler_rt/exp.zig (exp_f32), derived from musl.
    \\// Copyright (c) Zig contributors. Copyright (c) 2005-2020 Rich Felker et al.
    \\// The MIT License (Expat)
    \\//
    \\// Copyright (c) Zig contributors
    \\//
    \\// Permission is hereby granted, free of charge, to any person obtaining a copy
    \\// of this software and associated documentation files (the "Software"), to deal
    \\// in the Software without restriction, including without limitation the rights
    \\// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
    \\// copies of the Software, and to permit persons to whom the Software is
    \\// furnished to do so, subject to the following conditions:
    \\//
    \\// The above copyright notice and this permission notice shall be included in
    \\// all copies or substantial portions of the Software.
    \\//
    \\// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
    \\// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
    \\// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
    \\// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
    \\// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
    \\// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
    \\// THE SOFTWARE.
    \\// Keep each range reduction and polynomial operation separately rounded.
    \\// Even one BF16 midpoint crossing can redirect subsequent top-k selections.
    \\static __device__ float ordered_exp_f32(float x) {
    \\    const unsigned magnitude = __float_as_uint(x) & 0x7fffffffU;
    \\    if (magnitude <= 0x39000000U) return 1.0f + x;
    \\    if (magnitude >= 0x42aeac50U) {
    \\        if (isnan(x)) return x;
    \\        if (x > 0 && magnitude >= 0x42b17218U) return INFINITY;
    \\        if (x < 0 && magnitude >= 0x42cff1b5U) return 0;
    \\    }
    \\    int k = 0;
    \\    float hi = x, lo = 0;
    \\    if (magnitude > 0x3eb17218U) {
    \\        k = magnitude > 0x3f851592U
    \\            ? __float2int_rz(x * 1.4426950216f + copysignf(0.5f, x))
    \\            : (x < 0 ? -1 : 1);
    \\        hi -= k * 6.9314575195e-1f;
    \\        lo = k * 1.4286067653e-6f;
    \\        x = hi - lo;
    \\    }
    \\    const float square = x * x;
    \\    const float c = x - square * (1.6666625440e-1f - square * 2.7667332906e-3f);
    \\    const float y = 1.0f + (x * c / (2.0f - c) - lo + hi);
    \\    return ldexpf(y, k);
    \\}
    \\
;

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp8.h>
    \\#include <float.h>
    \\#include <math.h>
    \\#include <stdint.h>
    \\#include "../kernels/quantize_bf16_nvfp4.cuh"
    \\#include "../kernels/quantize_bf16_mxfp8.cuh"
    \\#include "../kernels/routed_swiglu.cuh"
    \\#include "../kernels/routed_block_scaled_dot.cuh"
    \\#include "../kernels/routed_block_scaled_route.cuh"
    \\#include "../kernels/routed_block_scaled_quantize.cuh"
    \\#include "../kernels/routed_block_scaled_combine.cuh"
    \\#include "../kernels/routed_block_scaled_activate.cuh"
    \\#include "../kernels/routed_q8_0_projection.cuh"
    \\
    \\// Grouped training matrices preserve the original route index in order[].
    \\extern "C" __global__ void antfly_pack_routed_input_and_adjoint_bf16(
    \\    __nv_bfloat16* inputs, __nv_bfloat16* adjoints, const __nv_bfloat16* x,
    \\    const float* dy, const uint32_t* order, const float* weights, unsigned width, unsigned topk
    \\) {
    \\    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (c >= width) return;
    \\    const unsigned route = order[blockIdx.y];
    \\    const size_t row = (size_t)(route / topk) * width + c;
    \\    const size_t output = (size_t)blockIdx.y * width + c;
    \\    inputs[output] = x[row];
    \\    if (dy) adjoints[output] = __float2bfloat16_rn(dy[row] * weights[route]);
    \\}
    \\
    \\template<bool fused_gate_derivative>
    \\__device__ void softcapped_swiglu_split_input_vjp(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, const float* upstream, unsigned width,
    \\    float gate_cap, float up_cap
    \\) {
    \\    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (column >= width) return;
    \\    const size_t i = (size_t)blockIdx.y * width + column;
    \\    const size_t base = (size_t)blockIdx.y * width * 2 + column;
    \\    const float gradient = __bfloat162float(__float2bfloat16_rn(upstream[i]));
    \\    const float2 dx = antfly_routed_swiglu::input_adjoint<fused_gate_derivative>(
    \\        __bfloat162float(input[base]), __bfloat162float(input[base + width]), gradient, gate_cap, up_cap);
    \\    output[base] = __float2bfloat16_rn(dx.x);
    \\    output[base + width] = __float2bfloat16_rn(dx.y);
    \\}
    \\
    \\extern "C" __global__ void antfly_softcapped_swiglu_split_input_vjp_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, const float* upstream, unsigned width,
    \\    float gate_cap, float up_cap
    \\) {
    \\    softcapped_swiglu_split_input_vjp<false>(output, input, upstream, width, gate_cap, up_cap);
    \\}
    \\
    \\extern "C" __global__ void antfly_softcapped_swiglu_split_fused_gate_input_vjp_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, const float* upstream, unsigned width,
    \\    float gate_cap, float up_cap
    \\) {
    \\    softcapped_swiglu_split_input_vjp<true>(output, input, upstream, width, gate_cap, up_cap);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_output_weight_input_vjp_bf16_f32(
    \\    float* dweights, const __nv_bfloat16* outputs, const float* dy, const uint32_t* order,
    \\    unsigned width, unsigned topk
    \\) {
    \\    const unsigned route = order[blockIdx.x];
    \\    const size_t token_offset = (size_t)(route / topk) * width;
    \\    const size_t expert_offset = (size_t)blockIdx.x * width;
    \\    float sum = 0.0f;
    \\    for (unsigned c = threadIdx.x; c < width; c += 32)
    \\        sum = __fmaf_rn(__bfloat162float(outputs[expert_offset + c]), dy[token_offset + c], sum);
    \\    sum = antfly_row_warp_sum(sum);
    \\    if (threadIdx.x == 0) dweights[route] = sum;
    \\}
    \\
    \\extern "C" __global__ void antfly_normalized_sigmoid_topk_input_vjp_f32(
    \\    float* dx, const float* logits, const uint32_t* ids, const float* weights,
    \\    const float* dweights, unsigned experts, unsigned topk, float scale
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * topk;
    \\    float center = 0.0f;
    \\    for (unsigned k = 0; k < topk; ++k) center = __fmaf_rn(weights[base + k], dweights[base + k], center);
    \\    center /= scale;
    \\    for (unsigned expert = threadIdx.x; expert < experts; expert += blockDim.x) {
    \\        const size_t index = (size_t)blockIdx.x * experts + expert;
    \\        float grad = 0.0f;
    \\        for (unsigned k = 0; k < topk; ++k) {
    \\            if (ids[base + k] == expert) {
    \\                const float log_sigmoid = stable_log_sigmoid(logits[index]);
    \\                grad = weights[base + k] * (1.0f - expf(log_sigmoid)) * (dweights[base + k] - center);
    \\            }
    \\        }
    \\        dx[index] = grad;
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_accumulate_routed_input_adjoints_f32(
    \\    float* dx, const float* expert, const uint32_t* inverse, unsigned width, unsigned topk
    \\) {
    \\    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (c >= width) return;
    \\    const size_t base = (size_t)blockIdx.y * topk;
    \\    float sum = dx[(size_t)blockIdx.y * width + c];
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        const float value = expert[(size_t)inverse[base + k] * width + c];
    \\        sum += __bfloat162float(__float2bfloat16_rn(value));
    \\    }
    \\    dx[(size_t)blockIdx.y * width + c] = sum;
    \\}
    \\
    \\extern "C" __global__ void antfly_training_gather_sigmoid_top8(
    \\    unsigned* ids, float* weights, const float* logits, const float* bias,
    \\    unsigned experts, unsigned topk, float scale) {
    \\    __shared__ float score[256];
    \\    __shared__ float sigmoid[256];
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned column = threadIdx.x;
    \\    if (column < experts) {
    \\        const float value = 1.0f / (1.0f + expf(-logits[size_t(row) * experts + column]));
    \\        sigmoid[column] = value;
    \\        score[column] = value + bias[column];
    \\    }
    \\    __syncthreads();
    \\    if (column != 0) return;
    \\    float ranked_scores[256];
    \\    for (unsigned i = 0; i < experts; ++i) ranked_scores[i] = score[i];
    \\    float threshold = -INFINITY;
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        unsigned selected = 0;
    \\        for (unsigned i = 1; i < experts; ++i)
    \\            if (ranked_scores[i] > ranked_scores[selected]) selected = i;
    \\        threshold = ranked_scores[selected];
    \\        ranked_scores[selected] = -INFINITY;
    \\    }
    \\    unsigned selected[8] = {};
    \\    unsigned count = 0;
    \\    for (unsigned i = 0; i < experts; ++i)
    \\        if (score[i] > threshold) selected[count++] = i;
    \\    for (unsigned i = 0; i < experts && count < topk; ++i)
    \\        if (score[i] == threshold) selected[count++] = i;
    \\    float s[8] = {};
    \\    for (unsigned k = 0; k < topk; ++k) s[k] = sigmoid[selected[k]];
    \\    const float sum = ((s[0] + s[4]) + (s[2] + s[6])) + ((s[1] + s[5]) + (s[3] + s[7])) + 1e-20f;
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        ids[size_t(row) * topk + k] = selected[k];
    \\        weights[size_t(row) * topk + k] = (s[k] / sum) * scale;
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_training_combine_four_partials(__nv_bfloat16* output, const __nv_bfloat16* projected,
    \\    const float* weights, const unsigned* inverse, unsigned width, unsigned topk) {
    \\    const unsigned col = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (col >= width) return;
    \\    const size_t start = size_t(blockIdx.y) * topk;
    \\    float s[4] = {};
    \\    for (unsigned i = 0; i < topk; ++i)
    \\        s[i % 4] += weights[start+i] * __bfloat162float(projected[size_t(inverse[start+i])*width+col]);
    \\    output[size_t(blockIdx.y)*width+col] = __float2bfloat16_rn(((s[0]+s[1])+s[2])+s[3]);
    \\}
    \\
    \\extern "C" __global__ void antfly_accumulate_ordered_routed_input_adjoints_bf16_f32(
    \\    float* output, const float* expert, const unsigned* inverse, unsigned width, unsigned topk
    \\) {
    \\    __shared__ unsigned ordered[8];
    \\    const unsigned col = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const size_t first = size_t(blockIdx.y) * topk;
    \\    if (threadIdx.x == 0) {
    \\        // Packed slots are grouped in ascending expert order.
    \\        for (unsigned route = 0; route < topk; ++route) {
    \\            const unsigned index = inverse[first + route];
    \\            unsigned pos = route;
    \\            while (pos != 0 && ordered[pos - 1] > index) {
    \\                ordered[pos] = ordered[pos - 1];
    \\                --pos;
    \\            }
    \\            ordered[pos] = index;
    \\        }
    \\    }
    \\    __syncthreads();
    \\    if (col >= width) return;
    \\    float sum = 0.0f;
    \\    for (unsigned k = 0; k < topk; ++k) {
    \\        const float value = __bfloat162float(__float2bfloat16_rn(expert[size_t(ordered[k]) * width + col]));
    \\        sum = __bfloat162float(__float2bfloat16_rn(sum + value));
    \\    }
    \\    const size_t index = size_t(blockIdx.y) * width + col;
    \\    const float router = __bfloat162float(__float2bfloat16_rn(output[index]));
    \\    output[index] = __bfloat162float(__float2bfloat16_rn(router + sum));
    \\}
    \\
    \\// A row follows the contiguous four-value reduction used for the F32
    \\// product of the expert output and the published upstream cotangent.
    \\extern "C" __global__ void antfly_routed_weight_adjoint_vec4_f32(
    \\    float* dweights, const __nv_bfloat16* output, const float* upstream,
    \\    const uint32_t* order, unsigned width, unsigned topk
    \\) {
    \\    const unsigned slot = blockIdx.x;
    \\    const unsigned route = order[slot];
    \\    const size_t token_base = size_t(route / topk) * width;
    \\    const size_t expert_base = size_t(slot) * width;
    \\    const unsigned lane = threadIdx.x;
    \\    float partials[4] = {};
    \\    for (unsigned c = lane * 4; c < width; c += blockDim.x * 4) {
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) {
    \\            if (c + i < width)
    \\                partials[i] += __bfloat162float(output[expert_base + c + i]) * upstream[token_base + c + i];
    \\        }
    \\    }
    \\    __shared__ float sum[512];
    \\    sum[lane] = ((partials[0] + partials[1]) + partials[2]) + partials[3];
    \\    for (unsigned distance = blockDim.x / 2; distance >= 32; distance /= 2) {
    \\        __syncthreads();
    \\        if (lane < distance) sum[lane] += sum[lane + distance];
    \\    }
    \\    __syncthreads();
    \\    if (lane < 32) {
    \\        const float total = antfly_row_warp_sum(sum[lane]);
    \\        if (lane == 0) dweights[route] = total;
    \\    }
    \\}
    \\
    \\namespace {
    \\__device__ float sum_route_terms(const float (&x)[8]) {
    \\    return ((x[0] + x[4]) + (x[2] + x[6])) + ((x[1] + x[5]) + (x[3] + x[7]));
    \\}
    \\}
    \\
    \\extern "C" __global__ void antfly_gather_sigmoid_top8_adjoint_f32(
    \\    float* output, const float* logits, const unsigned* indices, const float* dweights,
    \\    unsigned experts, float scale
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned lane = threadIdx.x;
    \\    auto* dx = output + size_t(row) * experts;
    \\    for (unsigned e = lane; e < experts; e += blockDim.x) dx[e] = 0.f;
    \\    __syncthreads();
    \\    if (lane >= 8) return;
    \\    const auto* ids = indices + size_t(row) * 8;
    \\    const auto* raw_grad = dweights + size_t(row) * 8;
    \\    const auto* row_logits = logits + size_t(row) * experts;
    \\    float scores[8], d_denom[8];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 8; ++i)
    \\        scores[i] = 1.f / (1.f + expf(-row_logits[ids[i]]));
    \\    const float denominator = sum_route_terms(scores) + 1e-20f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 8; ++i)
    \\        d_denom[i] = -(raw_grad[i] * scale) * ((scores[i] / denominator) / denominator);
    \\    const float ds = (raw_grad[lane] * scale) / denominator + sum_route_terms(d_denom);
    \\    dx[ids[lane]] = (ds * (1.f - scores[lane])) * scores[lane];
    \\}
    \\
    \\// Float residual streams keep the expert projections in FP32. Only round at
    \\// the matrix input, after applying the route weight to a reverse seed.
    \\extern "C" __global__ void antfly_routed_gather_scaled_f32_to_bf16(
    \\    __nv_bfloat16* grouped, const float* source, const uint32_t* order,
    \\    const float* weights, unsigned width, unsigned topk
    \\) {
    \\    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (c >= width) return;
    \\    const unsigned route = order[blockIdx.y];
    \\    float value = source[(size_t)(route / topk) * width + c];
    \\    if (weights) value *= weights[route];
    \\    grouped[(size_t)blockIdx.y * width + c] = __float2bfloat16_rn(value);
    \\}
    \\
    \\// Each token owns its accumulation. The plan lists grouped row indices in
    \\// expert order. Walk those rows in reverse for the two input adjoints.
    \\extern "C" __global__ void antfly_routed_combine_ordered_f32(
    \\    float* output, const float* first, const float* second, const float* weights,
    \\    const uint32_t* order, const uint32_t* slots, unsigned width, unsigned topk
    \\) {
    \\    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (c >= width) return;
    \\    const size_t base = (size_t)blockIdx.y * topk;
    \\    float value = 0.0f;
    \\    for (unsigned i = 0; i < topk; ++i) {
    \\        const unsigned slot = slots[base + (second ? topk - 1 - i : i)];
    \\        const size_t at = (size_t)slot * width + c;
    \\        value += second ? first[at] + second[at] : first[at] * weights[order[slot]];
    \\    }
    \\    output[(size_t)blockIdx.y * width + c] = value;
    \\}
    \\
    \\// Preserve the existing left-to-right FP32 route dot, including its
    \\// separate product rounding. Each thread owns one route, with no atomics.
    \\extern "C" __global__ void antfly_routed_weight_adjoint_ordered_f32(
    \\    float* dw, const float* projected, const float* dy, const uint32_t* order,
    \\    unsigned width, unsigned topk, unsigned routes
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= routes) return;
    \\    const unsigned route = order[i];
    \\    const size_t token = (size_t)(route / topk) * width;
    \\    float sum = 0.0f;
    \\    for (unsigned c = 0; c < width; ++c)
    \\        sum += projected[(size_t)i * width + c] * dy[token + c];
    \\    dw[route] = sum;
    \\}
    \\
    \\
++ ordered_exp ++
    \\
    \\extern "C" __global__ void antfly_silu_product_f32_to_bf16_ordered_vjp(
    \\    const float* gate, const float* up, const float* seed,
    \\    __nv_bfloat16* output, __nv_bfloat16* dup, unsigned count
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= count) return;
    \\    const float g = gate[i];
    \\    const float s = 1.0f / (1.0f + ordered_exp_f32(-g));
    \\    const float a = g * s;
    \\    if (seed) {
    \\        const float da = s * (1.0f + g * (1.0f - s));
    \\        output[i] = __float2bfloat16_rn((seed[i] * up[i]) * da);
    \\        dup[i] = __float2bfloat16_rn(seed[i] * a);
    \\    } else {
    \\        output[i] = __float2bfloat16_rn(a * up[i]);
    \\    }
    \\}
    \\
;
