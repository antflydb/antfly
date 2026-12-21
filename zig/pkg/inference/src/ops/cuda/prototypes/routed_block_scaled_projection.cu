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
#include <cuda_fp8.h>
#include <float.h>
#include <math.h>
#include <stdint.h>
#include "../kernels/quantize_bf16_nvfp4.cuh"
#include "../kernels/quantize_bf16_mxfp8.cuh"
#include "../kernels/routed_swiglu.cuh"

namespace {

using antfly_nvfp4::e4m3;
using antfly_nvfp4::e2m1_twice;

using antfly_mxfp8::e8m0;

__device__ uint8_t e4m3_block(uint8_t* encoded, const __nv_bfloat16* source) {
    float maximum = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 32u; ++i)
        maximum = fmaxf(maximum, fabsf(__bfloat162float(source[i])));
    const unsigned exponent = antfly_mxfp8::block_exponent(maximum);
    const float inverse = antfly_mxfp8::inverse_scale(exponent);
    #pragma unroll
    for (unsigned i = 0; i < 32u; ++i)
        encoded[i] = __nv_cvt_float_to_fp8(__bfloat162float(source[i]) * inverse, __NV_SATFINITE, __NV_E4M3);
    return (uint8_t)exponent;
}

__device__ float stable_log_sigmoid(float x) {
    return fminf(x, 0.0f) - log1pf(expf(-fabsf(x)));
}

template <bool FP4>
__device__ void project(
    __nv_bfloat16* output,
    const uint8_t* act,
    const uint8_t* act_scales,
    const uint8_t* weights,
    const uint8_t* weight_scales,
    const uint32_t* experts,
    const float* outer_scale,
    uint32_t k,
    uint32_t n,
    uint32_t expert_count
) {
    constexpr unsigned block_values = FP4 ? 16 : 32;
    const unsigned lane = threadIdx.x & 31u;
    const unsigned column = blockIdx.x * (blockDim.x / 32u) + threadIdx.x / 32u;
    if (column >= n) return;
    const unsigned row = blockIdx.y;
    const unsigned expert = experts[row];
    if (expert >= expert_count) {
        if (lane == 0) output[(size_t)row * n + column] = __float2bfloat16_rn(0);
        return;
    }

    const size_t packed_k = FP4 ? k / 2 : k;
    const unsigned group_count = k / block_values;
    const size_t weight_row = (size_t)expert * n + column;
    const uint8_t* a = act + (size_t)row * packed_k;
    const uint8_t* w = weights + weight_row * packed_k;
    const uint8_t* sa = act_scales + (size_t)row * group_count;
    const uint8_t* sw = weight_scales + weight_row * group_count;
    float sum = 0.0f;
    for (unsigned group = lane; group < group_count; group += 32u) {
        if (FP4) {
            int dot = 0;
            #pragma unroll
            for (unsigned j = 0; j < 8u; ++j) {
                const uint32_t ai = a[group * 8u + j];
                const uint32_t wi = w[group * 8u + j];
                dot += e2m1_twice(ai) * e2m1_twice(wi);
                dot += e2m1_twice(ai >> 4) * e2m1_twice(wi >> 4);
            }
            const float scale = e4m3(sa[group]) * e4m3(sw[group]);
            sum = __fmaf_rn((float)dot * 0.25f, scale, sum);
        } else {
            const float input_scale = e8m0(sa[group]);
            const float weight_scale = e8m0(sw[group]);
            #pragma unroll
            for (unsigned j = 0; j < 32u; ++j) {
                const unsigned index = group * 32u + j;
                const float av = __bfloat162float(__float2bfloat16_rn(e4m3(a[index]) * input_scale));
                const float wv = __bfloat162float(__float2bfloat16_rn(e4m3(w[index]) * weight_scale));
                sum = __fmaf_rn(av, wv, sum);
            }
        }
    }
    #pragma unroll
    for (int stride = 16; stride > 0; stride >>= 1)
        sum += __shfl_down_sync(0xffffffffu, sum, stride);
    if (lane == 0) {
        if (FP4) sum *= outer_scale[row];
        output[(size_t)row * n + column] = __float2bfloat16_rn(sum);
    }
}

} // namespace

namespace {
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

extern "C" __global__ void antfly_reduce_routed_rows_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input,
    uint32_t columns, uint32_t rows, uint32_t route_count
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned row = blockIdx.y;
    if (column >= columns || row >= rows) return;
    const size_t base = (size_t)row * route_count * columns + column;
    float sum = 0.0f;
    for (unsigned i = 0; i < route_count; ++i)
        sum += __bfloat162float(input[base + (size_t)i * columns]);
    output[(size_t)row * columns + column] = __float2bfloat16_rn(sum);
}

// Same per-row-contiguous route layout as `antfly_reduce_routed_rows_bf16`,
// weighting each route before the sum instead of after a pre-weighted
// activation: `route_weights` uses the same `[row * route_count + i]`
// layout the separate-gate/up activation kernels already take, since a
// routed row's routes are contiguous. The down projection must run on the
// unweighted activation (see `antfly_routed_swiglu_separate_bf16`) for calibrated
// NVFP4 quantization to see the magnitude it was calibrated against; this
// kernel applies the weight after that projection instead, matching the
// hand-built ModelOpt NVFP4 graph's `combine_routed_bf16`.
extern "C" __global__ void antfly_reduce_weighted_routed_rows_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input, const float* route_weights,
    uint32_t columns, uint32_t rows, uint32_t route_count
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned row = blockIdx.y;
    if (column >= columns || row >= rows) return;
    const size_t base = (size_t)row * route_count * columns + column;
    float sum = 0.0f;
    for (unsigned i = 0; i < route_count; ++i)
        sum += __bfloat162float(input[base + (size_t)i * columns]) * route_weights[(size_t)row * route_count + i];
    output[(size_t)row * columns + column] = __float2bfloat16_rn(sum);
}

extern "C" __global__ void antfly_quantize_bf16_rows_e2m1_e4m3(
    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    uint32_t width, uint32_t repeat, uint32_t expert_count
) {
    antfly_nvfp4::quantize_nvfp4_rows<false>(values, scales, outer, input, ids, weight_amax,
                                              weight_denominator, width, repeat, expert_count);
}

// ModelOpt NVFP4 checkpoints (Qwen4's routed experts) calibrate one scale
// per expert per projection instead of deriving it from each row's data.
extern "C" __global__ void antfly_quantize_bf16_rows_e2m1_e4m3_calibrated(
    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    uint32_t width, uint32_t repeat, uint32_t expert_count, const float* calibrated_scale
) {
    antfly_nvfp4::quantize_nvfp4_rows<false>(values, scales, outer, input, ids, weight_amax,
                                              weight_denominator, width, repeat, expert_count, calibrated_scale);
}

extern "C" __global__ void antfly_quantize_bf16_rows_e4m3_e8m0(
    uint8_t* values, uint8_t* scales, float*, const __nv_bfloat16* input,
    const uint32_t*, const float*, const float*,
    uint32_t width, uint32_t repeat, uint32_t
) {
    const unsigned row = blockIdx.x;
    const unsigned group_count = width / 32u;
    const __nv_bfloat16* source = input + (size_t)(row / repeat) * width;
    for (unsigned group = threadIdx.x; group < group_count; group += blockDim.x) {
        uint8_t* dst = values + (size_t)row * width + group * 32u;
        scales[(size_t)row * group_count + group] = e4m3_block(dst, source + group * 32u);
    }
}

extern "C" __global__ void antfly_routed_e2m1_e4m3_projection_bf16(
    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
) {
    project<true>(out, a, as, w, ws, ids, scale, k, n, expert_count);
}

extern "C" __global__ void antfly_routed_e4m3_e8m0_projection_bf16(
    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
) {
    project<false>(out, a, as, w, ws, ids, scale, k, n, expert_count);
}


// Grouped training matrices preserve the original route index in order[].
extern "C" __global__ void antfly_pack_routed_input_and_adjoint_bf16(
    __nv_bfloat16* inputs, __nv_bfloat16* adjoints, const __nv_bfloat16* x,
    const float* dy, const uint32_t* order, const float* weights, unsigned width, unsigned topk
) {
    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    if (c >= width) return;
    const unsigned route = order[blockIdx.y];
    const size_t row = (size_t)(route / topk) * width + c;
    const size_t output = (size_t)blockIdx.y * width + c;
    inputs[output] = x[row];
    if (dy) adjoints[output] = __float2bfloat16_rn(dy[row] * weights[route]);
}

extern "C" __global__ void antfly_combine_weighted_routed_outputs_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* expert, const float* weights,
    const uint32_t* inverse, unsigned width, unsigned topk
) {
    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    if (c >= width) return;
    const size_t base = (size_t)blockIdx.y * topk;
    float sum = 0;
    for (unsigned k = 0; k < topk; ++k) {
        const float v = __bfloat162float(expert[(size_t)inverse[base + k] * width + c]);
        sum += v * weights[base + k];
    }
    out[(size_t)blockIdx.y * width + c] = __float2bfloat16_rn(sum);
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

template<bool fused_gate_derivative>
__device__ void softcapped_swiglu_split_input_vjp(
    __nv_bfloat16* output, const __nv_bfloat16* input, const float* upstream, unsigned width,
    float gate_cap, float up_cap
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    if (column >= width) return;
    const size_t i = (size_t)blockIdx.y * width + column;
    const size_t base = (size_t)blockIdx.y * width * 2 + column;
    const float gradient = __bfloat162float(__float2bfloat16_rn(upstream[i]));
    const float2 dx = antfly_routed_swiglu::input_adjoint<fused_gate_derivative>(
        __bfloat162float(input[base]), __bfloat162float(input[base + width]), gradient, gate_cap, up_cap);
    output[base] = __float2bfloat16_rn(dx.x);
    output[base + width] = __float2bfloat16_rn(dx.y);
}

extern "C" __global__ void antfly_softcapped_swiglu_split_input_vjp_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input, const float* upstream, unsigned width,
    float gate_cap, float up_cap
) {
    softcapped_swiglu_split_input_vjp<false>(output, input, upstream, width, gate_cap, up_cap);
}

extern "C" __global__ void antfly_softcapped_swiglu_split_fused_gate_input_vjp_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input, const float* upstream, unsigned width,
    float gate_cap, float up_cap
) {
    softcapped_swiglu_split_input_vjp<true>(output, input, upstream, width, gate_cap, up_cap);
}

extern "C" __global__ void antfly_routed_output_weight_input_vjp_bf16_f32(
    float* dweights, const __nv_bfloat16* outputs, const float* dy, const uint32_t* order,
    unsigned width, unsigned topk
) {
    const unsigned route = order[blockIdx.x];
    const size_t token_offset = (size_t)(route / topk) * width;
    const size_t expert_offset = (size_t)blockIdx.x * width;
    float sum = 0.0f;
    for (unsigned c = threadIdx.x; c < width; c += 32)
        sum = __fmaf_rn(__bfloat162float(outputs[expert_offset + c]), dy[token_offset + c], sum);
    sum = antfly_row_warp_sum(sum);
    if (threadIdx.x == 0) dweights[route] = sum;
}

extern "C" __global__ void antfly_normalized_sigmoid_topk_input_vjp_f32(
    float* dx, const float* logits, const uint32_t* ids, const float* weights,
    const float* dweights, unsigned experts, unsigned topk, float scale
) {
    const size_t base = (size_t)blockIdx.x * topk;
    float center = 0.0f;
    for (unsigned k = 0; k < topk; ++k) center = __fmaf_rn(weights[base + k], dweights[base + k], center);
    center /= scale;
    for (unsigned expert = threadIdx.x; expert < experts; expert += blockDim.x) {
        const size_t index = (size_t)blockIdx.x * experts + expert;
        float grad = 0.0f;
        for (unsigned k = 0; k < topk; ++k) {
            if (ids[base + k] == expert) {
                const float log_sigmoid = stable_log_sigmoid(logits[index]);
                grad = weights[base + k] * (1.0f - expf(log_sigmoid)) * (dweights[base + k] - center);
            }
        }
        dx[index] = grad;
    }
}

extern "C" __global__ void antfly_accumulate_routed_input_adjoints_f32(
    float* dx, const float* expert, const uint32_t* inverse, unsigned width, unsigned topk
) {
    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    if (c >= width) return;
    const size_t base = (size_t)blockIdx.y * topk;
    float sum = dx[(size_t)blockIdx.y * width + c];
    for (unsigned k = 0; k < topk; ++k) {
        const float value = expert[(size_t)inverse[base + k] * width + c];
        sum += __bfloat162float(__float2bfloat16_rn(value));
    }
    dx[(size_t)blockIdx.y * width + c] = sum;
}

extern "C" __global__ void antfly_training_gather_sigmoid_top8(
    unsigned* ids, float* weights, const float* logits, const float* bias,
    unsigned experts, unsigned topk, float scale) {
    __shared__ float score[256];
    __shared__ float sigmoid[256];
    const unsigned row = blockIdx.x;
    const unsigned column = threadIdx.x;
    if (column < experts) {
        const float value = 1.0f / (1.0f + expf(-logits[size_t(row) * experts + column]));
        sigmoid[column] = value;
        score[column] = value + bias[column];
    }
    __syncthreads();
    if (column != 0) return;
    float ranked_scores[256];
    for (unsigned i = 0; i < experts; ++i) ranked_scores[i] = score[i];
    float threshold = -INFINITY;
    for (unsigned k = 0; k < topk; ++k) {
        unsigned selected = 0;
        for (unsigned i = 1; i < experts; ++i)
            if (ranked_scores[i] > ranked_scores[selected]) selected = i;
        threshold = ranked_scores[selected];
        ranked_scores[selected] = -INFINITY;
    }
    unsigned selected[8] = {};
    unsigned count = 0;
    for (unsigned i = 0; i < experts; ++i)
        if (score[i] > threshold) selected[count++] = i;
    for (unsigned i = 0; i < experts && count < topk; ++i)
        if (score[i] == threshold) selected[count++] = i;
    float s[8] = {};
    for (unsigned k = 0; k < topk; ++k) s[k] = sigmoid[selected[k]];
    const float sum = ((s[0] + s[4]) + (s[2] + s[6])) + ((s[1] + s[5]) + (s[3] + s[7])) + 1e-20f;
    for (unsigned k = 0; k < topk; ++k) {
        ids[size_t(row) * topk + k] = selected[k];
        weights[size_t(row) * topk + k] = (s[k] / sum) * scale;
    }
}

extern "C" __global__ void antfly_training_combine_four_partials(__nv_bfloat16* output, const __nv_bfloat16* projected,
    const float* weights, const unsigned* inverse, unsigned width, unsigned topk) {
    const unsigned col = blockIdx.x * blockDim.x + threadIdx.x;
    if (col >= width) return;
    const size_t start = size_t(blockIdx.y) * topk;
    float s[4] = {};
    for (unsigned i = 0; i < topk; ++i)
        s[i % 4] += weights[start+i] * __bfloat162float(projected[size_t(inverse[start+i])*width+col]);
    output[size_t(blockIdx.y)*width+col] = __float2bfloat16_rn(((s[0]+s[1])+s[2])+s[3]);
}

extern "C" __global__ void antfly_accumulate_ordered_routed_input_adjoints_bf16_f32(
    float* output, const float* expert, const unsigned* inverse, unsigned width, unsigned topk
) {
    __shared__ unsigned ordered[8];
    const unsigned col = blockIdx.x * blockDim.x + threadIdx.x;
    const size_t first = size_t(blockIdx.y) * topk;
    if (threadIdx.x == 0) {
        // Packed slots are grouped in ascending expert order.
        for (unsigned route = 0; route < topk; ++route) {
            const unsigned index = inverse[first + route];
            unsigned pos = route;
            while (pos != 0 && ordered[pos - 1] > index) {
                ordered[pos] = ordered[pos - 1];
                --pos;
            }
            ordered[pos] = index;
        }
    }
    __syncthreads();
    if (col >= width) return;
    float sum = 0.0f;
    for (unsigned k = 0; k < topk; ++k) {
        const float value = __bfloat162float(__float2bfloat16_rn(expert[size_t(ordered[k]) * width + col]));
        sum = __bfloat162float(__float2bfloat16_rn(sum + value));
    }
    const size_t index = size_t(blockIdx.y) * width + col;
    const float router = __bfloat162float(__float2bfloat16_rn(output[index]));
    output[index] = __bfloat162float(__float2bfloat16_rn(router + sum));
}

// A row follows the contiguous four-value reduction used for the F32
// product of the expert output and the published upstream cotangent.
extern "C" __global__ void antfly_routed_weight_adjoint_vec4_f32(
    float* dweights, const __nv_bfloat16* output, const float* upstream,
    const uint32_t* order, unsigned width, unsigned topk
) {
    const unsigned slot = blockIdx.x;
    const unsigned route = order[slot];
    const size_t token_base = size_t(route / topk) * width;
    const size_t expert_base = size_t(slot) * width;
    const unsigned lane = threadIdx.x;
    float partials[4] = {};
    for (unsigned c = lane * 4; c < width; c += blockDim.x * 4) {
        #pragma unroll
        for (unsigned i = 0; i < 4; ++i) {
            if (c + i < width)
                partials[i] += __bfloat162float(output[expert_base + c + i]) * upstream[token_base + c + i];
        }
    }
    __shared__ float sum[512];
    sum[lane] = ((partials[0] + partials[1]) + partials[2]) + partials[3];
    for (unsigned distance = blockDim.x / 2; distance >= 32; distance /= 2) {
        __syncthreads();
        if (lane < distance) sum[lane] += sum[lane + distance];
    }
    __syncthreads();
    if (lane < 32) {
        const float total = antfly_row_warp_sum(sum[lane]);
        if (lane == 0) dweights[route] = total;
    }
}

namespace {
__device__ float sum_route_terms(const float (&x)[8]) {
    return ((x[0] + x[4]) + (x[2] + x[6])) + ((x[1] + x[5]) + (x[3] + x[7]));
}
}

extern "C" __global__ void antfly_gather_sigmoid_top8_adjoint_f32(
    float* output, const float* logits, const unsigned* indices, const float* dweights,
    unsigned experts, float scale
) {
    const unsigned row = blockIdx.x;
    const unsigned lane = threadIdx.x;
    auto* dx = output + size_t(row) * experts;
    for (unsigned e = lane; e < experts; e += blockDim.x) dx[e] = 0.f;
    __syncthreads();
    if (lane >= 8) return;
    const auto* ids = indices + size_t(row) * 8;
    const auto* raw_grad = dweights + size_t(row) * 8;
    const auto* row_logits = logits + size_t(row) * experts;
    float scores[8], d_denom[8];
    #pragma unroll
    for (unsigned i = 0; i < 8; ++i)
        scores[i] = 1.f / (1.f + expf(-row_logits[ids[i]]));
    const float denominator = sum_route_terms(scores) + 1e-20f;
    #pragma unroll
    for (unsigned i = 0; i < 8; ++i)
        d_denom[i] = -(raw_grad[i] * scale) * ((scores[i] / denominator) / denominator);
    const float ds = (raw_grad[lane] * scale) / denominator + sum_route_terms(d_denom);
    dx[ids[lane]] = (ds * (1.f - scores[lane])) * scores[lane];
}
