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

//! Causal depthwise convolution over four taps of BF16 rows
//! `[rows, channels]`, with the previous three rows in a history ring, for
//! Metal and CUDA.
//!
//! Each output is `(sum_tap x[row - lag] * w[tap] + x[row]) * scale`
//! rounded to BF16, the products accumulating oldest to newest with fused
//! multiply-adds. Static taps are channel-major and stored oldest to
//! current; dynamic taps add a per-row, per-head term to tap-major weights
//! stored current to oldest. Rows before the history read zero.
//!
//! Optional epilogues, as properties of the kernel rather than separate
//! families:
//!
//! - head norm: the per-head norm of `head_norm.zig` over 128-channel
//!   heads (an L2 cap on keys, RMS on values);
//! - paged destination (Metal): the normalized row lands in paged K/V
//!   planes through a page table, as BF16 or as `q4_head128` (4-bit values,
//!   one half scale per 128-channel head);
//! - declared training orders (CUDA): pairwise dynamic products and the
//!   contiguous head reduction of the training reference.
//!
//! The next three-row history is written by row 0's workers.
//!
//! Launch contract:
//!
//! | kernel | grid | threads |
//! |--------|------|---------|
//! | Metal `antfly_causal_depthwise4_head_norm_d128_bf16` | heads, rows | 32 |
//! | Metal `antfly_causal_depthwise4_paged_d128_bf16` | heads, rows | 32 |
//! | CUDA `antfly_causal_depthwise4_bf16_staged_history` | ceil(channels / block), rows | block |
//! | CUDA `antfly_causal_depthwise4_head_norm_d128_bf16` | heads, rows | 128 |
//! | CUDA `antfly_causal_depthwise4_head_norm_d128_warp2_bf16` | ceil(heads / 2), rows | 64 |

const std = @import("std");
const head_norm = @import("head_norm.zig");

pub const Lang = head_norm.Lang;

/// The stencil shared by every causal tap convolution.
pub fn fragments(comptime lang: Lang) []const u8 {
    return head_norm.dialect(lang,
        \\// Row `row` of the input, or of the history when negative; zero before
        \\// the history's `valid_history` rows.
        \\$QUAL $BF16 antfly_causal_sample($IN input, $IN history, int row, unsigned channel, unsigned channels, unsigned valid_history) {
        \\    if (row >= 0) return input[($SIZE)row * channels + channel];
        \\    if ((unsigned)-row > valid_history) return $TOBF(0.0f);
        \\    return history[($SIZE)(row + 3) * channels + channel];
        \\}
        \\
        \\$QUAL float antfly_causal_tap_weight(
        \\    $IN weight, $IN dynamic_taps,
        \\    unsigned row, unsigned channel, unsigned channels, unsigned head_size, unsigned tap
        \\) {
        \\    if (!dynamic_taps) return $TOF(weight[($SIZE)channel * 4 + tap]);
        \\    const $SIZE head = ($SIZE)row * (channels / head_size) + channel / head_size;
        \\    return $TOF(weight[($SIZE)tap * channels + channel]) +
        \\           $TOF(dynamic_taps[head * 4 + tap]);
        \\}
        \\
        \\// The four products, oldest input first, with fused multiply-adds.
        \\$QUAL float antfly_causal_taps4(
        \\    $IN input, $IN history, $IN weight, $IN dynamic_taps,
        \\    int row, unsigned channel, unsigned channels, unsigned head_size, unsigned valid_history
        \\) {
        \\    const bool dynamic = dynamic_taps != nullptr;
        \\    float sum = 0.0f;
        \\    $UNROLL    for (unsigned tap = 0; tap < 4; ++tap) {
        \\        const unsigned lag = dynamic ? tap : 3 - tap;
        \\        const float next = $TOF(antfly_causal_sample(input, history, row - (int)lag, channel, channels, valid_history));
        \\        sum = $FMA(next, antfly_causal_tap_weight(weight, dynamic_taps, row, channel, channels, head_size, tap), sum);
        \\    }
        \\    return sum;
        \\}
        \\
    );
}

/// The Metal family (`convolution.causal_depthwise4_bf16`). The head norm
/// fragments and the published orders come from the head norm family,
/// which precedes it in the same library.
pub const metal_source = "// native-program:entry antfly_causal_depthwise4_head_norm_d128_bf16\n" ++
    \\struct CausalDepthwise4Bf16Params {
    \\    uint channels, rows, valid_history, dynamic, normalize, ordered;
    \\    float output_scale, clip, epsilon, output_divisor;
    \\};
    \\
    \\struct CausalPagedKvParams {
    \\    uint start, page_tokens, first_page, page_count, physical_pages, q4;
    \\};
    \\
    \\struct CausalDepthwise4PagedWire {
    \\    CausalDepthwise4Bf16Params convolution;
    \\    CausalPagedKvParams pages;
    \\};
    \\
++ "\n" ++ fragments(.metal) ++ "\n" ++
    \\template <bool paged>
    \\inline void antfly_causal_depthwise4_apply(
    \\    device const bfloat *input, device const bfloat *weight,
    \\    device const bfloat *history, device const bfloat *dynamic_taps,
    \\    device bfloat *output, device bfloat *next_history,
    \\    constant CausalDepthwise4Bf16Params &p,
    \\    device const uint *page_ids, constant CausalPagedKvParams *pages,
    \\    uint2 group, uint lane
    \\) {
    \\    const uint head = group.x;
    \\    const int row = int(group.y);
    \\    const uint heads = p.channels / 128u;
    \\    const bool dynamic = p.dynamic != 0u;
    \\    float4 rounded;
    \\    float square = 0.0f;
    \\    for (uint i = 0; i < 4; ++i) {
    \\        const uint channel = head * 128u + lane + i * 32u;
    \\        const float sum = antfly_causal_taps4(input, history, weight, dynamic ? dynamic_taps : nullptr,
    \\            row, channel, p.channels, 128u, p.valid_history);
    \\        const ulong index = ulong(row) * p.channels + channel;
    \\        const float residual = sum + float(input[index]);
    \\        rounded[i] = float(bfloat(p.output_divisor > 0.0f ? precise::divide(residual, p.output_divisor) : residual * p.output_scale));
    \\        if (p.normalize) square = fma(rounded[i], rounded[i], square);
    \\        else output[index] = bfloat(rounded[i]);
    \\        if (row == 0) {
    \\            for (uint j = 0; j < 3; ++j)
    \\                next_history[ulong(j) * p.channels + channel] =
    \\                    antfly_causal_sample(input, history, int(p.rows) - 3 + int(j), channel, p.channels, p.valid_history);
    \\        }
    \\    }
    \\    if (!p.normalize) return;
    \\    const float factor = p.ordered && !dynamic && p.rows > 1u && p.rows <= 128u && heads == 8u ? antfly_strided_head_factor(rounded, p.clip, p.epsilon, lane)
    \\        : p.ordered ? antfly_ordered_head_factor(rounded, 128u, heads * p.rows, p.clip, p.epsilon, lane)
    \\        : antfly_head_norm_factor(square, 128u, p.clip, p.epsilon);
    \\    ulong target = ulong(row) * heads + head;
    \\    if (paged) {
    \\        const uint position = pages->start + uint(row);
    \\        const uint logical = position / pages->page_tokens - pages->first_page;
    \\        if (logical >= pages->page_count) return;
    \\        const uint physical = page_ids[logical];
    \\        if (physical >= pages->physical_pages) return;
    \\        target = (ulong(physical) * pages->page_tokens + position % pages->page_tokens) * heads + head;
    \\        if (pages->q4) {
    \\            // Keep the BF16 boundary that preceded cache quantization.
    \\            float4 values;
    \\            for (uint i = 0; i < 4; ++i) values[i] = float(bfloat(rounded[i] * factor));
    \\            const float4 magnitude = abs(values);
    \\            const float maximum = simd_max(max(max(magnitude.x, magnitude.y), max(magnitude.z, magnitude.w)));
    \\            const half scale = half(maximum / 7.0f);
    \\            const float inverse = scale == half(0.0f) ? 0.0f : 1.0f / float(scale);
    \\            const uint4 q = uint4(int4(clamp(rint(values * inverse), -8.0f, 7.0f)) + 8);
    \\            device ushort *bits = reinterpret_cast<device ushort *>(output);
    \\            const ulong offset = target * 33u;
    \\            bits[offset + lane] = ushort(q.x | (q.y << 4u) | (q.z << 8u) | (q.w << 12u));
    \\            if (lane == 0u) bits[offset + 32u] = as_type<ushort>(scale);
    \\            return;
    \\        }
    \\    }
    \\    const ulong base = target * 128u + lane;
    \\    for (uint i = 0; i < 4; ++i) output[base + i * 32u] = bfloat(rounded[i] * factor);
    \\}
    \\
    \\kernel void antfly_causal_depthwise4_head_norm_d128_bf16(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const bfloat *weight [[buffer(1)]],
    \\    device const bfloat *history [[buffer(2)]],
    \\    device const bfloat *dynamic_taps [[buffer(3)]],
    \\    device bfloat *output [[buffer(4)]],
    \\    device bfloat *next_history [[buffer(5)]],
    \\    constant CausalDepthwise4Bf16Params &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_causal_depthwise4_apply<false>(input, weight, history, dynamic_taps, output, next_history,
    \\        p, nullptr, nullptr, group, lane);
    \\}
    \\
    \\// native-program:entry antfly_causal_depthwise4_paged_d128_bf16
    \\kernel void antfly_causal_depthwise4_paged_d128_bf16(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const bfloat *weight [[buffer(1)]],
    \\    device const bfloat *history [[buffer(2)]],
    \\    device const bfloat *dynamic_taps [[buffer(3)]],
    \\    device bfloat *output [[buffer(4)]],
    \\    device bfloat *next_history [[buffer(5)]],
    \\    device const uint *page_ids [[buffer(6)]],
    \\    constant CausalDepthwise4PagedWire &wire [[buffer(7)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_causal_depthwise4_apply<true>(input, weight, history, dynamic_taps, output, next_history,
    \\        wire.convolution, page_ids, &wire.pages, group, lane);
    \\}
    \\
;

/// The CUDA program (`ops/cuda/prototypes/causal_depthwise4_bf16.cu`).
pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\#include "../kernels/row_program.cuh"
    \\
++ "\n" ++ head_norm.fragments(.cuda) ++ "\n" ++ fragments(.cuda) ++ "\n" ++
    \\namespace {
    \\
    \\template<bool reference = false>
    \\__device__ __nv_bfloat16 convolve(
    \\    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps, int row, unsigned c, unsigned channels,
    \\    unsigned head_size, unsigned valid_history, float output_scale
    \\) {
    \\    float sum;
    \\    if (reference && dynamic_taps != nullptr) {
    \\        // Training order: the four products round separately and add in pairs.
    \\        float product[4];
    \\        #pragma unroll
    \\        for (unsigned tap=0;tap<4;++tap) {
    \\            const float x=__bfloat162float(antfly_causal_sample(input,history,row-static_cast<int>(tap),c,channels,valid_history));
    \\            product[tap]=x*antfly_causal_tap_weight(weight,dynamic_taps,row,c,channels,head_size,tap);
    \\        }
    \\        sum=(product[0]+product[2])+(product[1]+product[3]);
    \\    } else {
    \\        sum = antfly_causal_taps4(input, history, weight, dynamic_taps, row, c, channels, head_size, valid_history);
    \\    }
    \\    const size_t index = (size_t)row * channels + c;
    \\    return __float2bfloat16_rn((sum + __bfloat162float(input[index])) * output_scale);
    \\}
    \\
    \\__device__ void stage_history(__nv_bfloat16* next_history, const __nv_bfloat16* input,
    \\                              const __nv_bfloat16* history, unsigned c, unsigned channels,
    \\                              unsigned rows, unsigned valid_history) {
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 3; ++i)
    \\        next_history[(size_t)i * channels + c] = antfly_causal_sample(input, history, (int)rows - 3 + (int)i, c, channels, valid_history);
    \\}
    \\
    \\} // namespace
    \\
    \\extern "C" __global__ void antfly_causal_depthwise4_bf16_staged_history(
    \\    __nv_bfloat16* output, __nv_bfloat16* next_history,
    \\    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps,
    \\    uint32_t channels, uint32_t head_size, uint32_t rows, uint32_t valid_history,
    \\    float output_scale
    \\) {
    \\    const uint32_t c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const int row = (int)blockIdx.y;
    \\    if (c >= channels) return;
    \\    output[(size_t)row * channels + c] = convolve(input, history, weight, dynamic_taps,
    \\                                                     row, c, channels, head_size, valid_history, output_scale);
    \\    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_bf16(
    \\    __nv_bfloat16* output, __nv_bfloat16* next_history,
    \\    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps, uint32_t channels, uint32_t rows, uint32_t valid_history,
    \\    float output_scale, float clip, float eps
    \\) {
    \\    constexpr unsigned dim = 128;
    \\    const unsigned lane = threadIdx.x;
    \\    const int row = (int)blockIdx.y;
    \\    const unsigned head_base = blockIdx.x * dim;
    \\    const unsigned c = head_base + lane;
    \\    // Keep the original BF16 stage and one thread per stencil channel.
    \\    __shared__ __nv_bfloat16 values[dim];
    \\    values[lane] = convolve(input, history, weight, dynamic_taps, row, c, channels, dim, valid_history, output_scale);
    \\    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    \\    __syncthreads();
    \\    if (lane >= 32) return;
    \\
    \\    // A single warp preserves the original head normalization accumulation order.
    \\    float data[4];
    \\    float square = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        data[i] = __bfloat162float(values[i * 32 + lane]);
    \\        square = __fmaf_rn(data[i], data[i], square);
    \\    }
    \\    const float norm = antfly_head_norm_factor(square, dim, clip, eps);
    \\    const size_t base = (size_t)row * channels + head_base;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i)
    \\        output[base + i * 32 + lane] = __float2bfloat16_rn(data[i] * norm);
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_warp2_bf16(
    \\    __nv_bfloat16* output, __nv_bfloat16* next_history,
    \\    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps, unsigned channels, unsigned rows, unsigned valid_history,
    \\    float output_scale, float clip, float eps
    \\) {
    \\    constexpr unsigned dim = 128;
    \\    const unsigned lane = threadIdx.x & 31;
    \\    const unsigned head = blockIdx.x * 2 + threadIdx.x / 32;
    \\    const unsigned head_base = head * dim;
    \\    if (head_base >= channels) return;
    \\    const int row = (int)blockIdx.y;
    \\    float data[4];
    \\    float square = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned c = head_base + lane + i * 32;
    \\        data[i] = __bfloat162float(convolve(input, history, weight, dynamic_taps,
    \\                                                 row, c, channels, dim, valid_history, output_scale));
    \\        square = __fmaf_rn(data[i],data[i],square);
    \\        if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    \\    }
    \\    const float factor = antfly_head_norm_factor(square, dim, clip, eps);
    \\    const size_t base = (size_t)row * channels + head_base + lane;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) output[base + i * 32] = __float2bfloat16_rn(data[i] * factor);
    \\}
    \\
    \\
    \\// Each input owns its residual contribution and the four future output
    \\// rows that used it. This is the full-sequence adjoint with zero left padding.
    \\extern "C" __global__ void antfly_causal_depthwise4_input_vjp_bf16_f32(
    \\    float* dx, const float* upstream, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps, unsigned rows, unsigned channels,
    \\    unsigned head_size, float scale
    \\) {
    \\    const unsigned row = blockIdx.y;
    \\    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (c >= channels) return;
    \\    const size_t index = (size_t)row * channels + c;
    \\    float sum = upstream[index];
    \\    #pragma unroll
    \\    for (unsigned lag = 0; lag < 4; ++lag) {
    \\        const unsigned out_row = row + lag;
    \\        if (out_row < rows) {
    \\            const unsigned tap = dynamic_taps ? lag : 3 - lag;
    \\            const float w = antfly_causal_tap_weight(weight, dynamic_taps, out_row, c, channels, head_size, tap);
    \\            sum = __fmaf_rn(upstream[(size_t)out_row * channels + c], w, sum);
    \\        }
    \\    }
    \\    dx[index] = sum * scale;
    \\}
    \\
    \\// The static reference stencil publishes BF16 at both sides of a separate
    \\// F32 scaling, convolution and residual sum.
    \\extern "C" __global__ void antfly_causal_depthwise4_static_published_input_vjp_bf16_f32(
    \\    float* dx, const float* upstream, const __nv_bfloat16* weight,
    \\    unsigned rows, unsigned channels, float scale
    \\) {
    \\    const unsigned row = blockIdx.y;
    \\    const unsigned channel = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (channel >= channels) return;
    \\    const size_t index = size_t(row) * channels + channel;
    \\    const auto gradient = [&](size_t i) {
    \\        return __bfloat162float(__float2bfloat16_rn(upstream[i])) * scale;
    \\    };
    \\    float convolution = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned lag = 0; lag < 4; ++lag) {
    \\        if (row + lag < rows) {
    \\            const float tap = antfly_causal_tap_weight(weight, nullptr, 0, channel, channels, channels, 3 - lag);
    \\            convolution = __fmaf_rn(gradient(index + size_t(lag) * channels), tap, convolution);
    \\        }
    \\    }
    \\    dx[index] = __bfloat162float(__float2bfloat16_rn(convolution + gradient(index)));
    \\}
    \\
    \\// Each window product is materialized in F32 before the unfold adjoint adds
    \\// the overlapping rows. The residual receives the same scaled cotangent.
    \\extern "C" __global__ void antfly_causal_depthwise4_dynamic_published_input_vjp_bf16_f32(
    \\    float* dx, const float* upstream, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps, unsigned rows, unsigned channels,
    \\    unsigned head_size, float scale
    \\) {
    \\    const unsigned row = blockIdx.y;
    \\    const unsigned channel = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (channel >= channels) return;
    \\    const size_t index = size_t(row) * channels + channel;
    \\    float sum = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned lag = 0; lag < 4; ++lag) {
    \\        if (row + lag < rows) {
    \\            const unsigned current = row + lag;
    \\            const float grad = upstream[size_t(current) * channels + channel] * scale;
    \\            const float tap = antfly_causal_tap_weight(weight, dynamic_taps, current, channel, channels, head_size, lag);
    \\            sum += grad * tap;
    \\        }
    \\    }
    \\    dx[index] = __bfloat162float(__float2bfloat16_rn(sum + upstream[index] * scale));
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_depthwise4_dynamic_published_tap_vjp_bf16_f32(
    \\    float* dtaps, const float* upstream, const __nv_bfloat16* input,
    \\    unsigned channels, unsigned head_size, float scale
    \\) {
    \\    const unsigned row = blockIdx.y, head = blockIdx.x;
    \\    const unsigned lag = threadIdx.x / 4;
    \\    const unsigned lane = threadIdx.x % 4;
    \\    float partials[4] = {};
    \\    if (row >= lag) {
    \\        const size_t source = size_t(row - lag) * channels + head * head_size;
    \\        const size_t dest = size_t(row) * channels + head * head_size;
    \\        for (unsigned c = lane; c < head_size; c += 16) {
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) {
    \\                const unsigned channel = c + 4 * i;
    \\                if (channel < head_size)
    \\                    partials[i] += (upstream[dest + channel] * scale) * __bfloat162float(input[source + channel]);
    \\            }
    \\        }
    \\    }
    \\    float sum = ((partials[0] + partials[1]) + partials[2]) + partials[3];
    \\    sum += __shfl_down_sync(0xffff, sum, 2, 4);
    \\    sum += __shfl_down_sync(0xffff, sum, 1, 4);
    \\    if (lane == 0)
    \\        dtaps[(size_t(row) * (channels / head_size) + head) * 4 + lag] = __bfloat162float(__float2bfloat16_rn(sum));
    \\}
    \\
    \\// Dynamic taps are shared by every channel of one head. One warp owns
    \\// their four reductions and writes zeros for the left-padding terms.
    \\extern "C" __global__ void antfly_causal_depthwise4_dynamic_vjp_bf16_f32(
    \\    float* dtaps, const float* upstream, const __nv_bfloat16* input,
    \\    unsigned channels, unsigned head_size, float scale
    \\) {
    \\    const unsigned row = blockIdx.y, head = blockIdx.x, lane = threadIdx.x;
    \\    const unsigned begin = head * head_size;
    \\    const size_t base = (size_t)row * channels + begin;
    \\    #pragma unroll
    \\    for (unsigned lag = 0; lag < 4; ++lag) {
    \\        float dot = 0.0f;
    \\        if (row >= lag) {
    \\            const size_t source = (size_t)(row - lag) * channels + begin;
    \\            for (unsigned c = lane; c < head_size; c += 32)
    \\                dot = __fmaf_rn(upstream[base + c], __bfloat162float(input[source + c]), dot);
    \\        }
    \\        dot = antfly_row_warp_sum(dot);
    \\        if (lane == 0) dtaps[((size_t)row * (channels / head_size) + head) * 4 + lag] = dot * scale;
    \\    }
    \\}
    \\
    \\__device__ float head_factor(float sum, unsigned dim, float clip, float eps) {
    \\    sum = __shfl_sync(0xffffffffu, antfly_row_warp_sum(sum), 0);
    \\    return clip > 0 ? fminf(1.0f, clip * __frcp_rn(sqrtf(sum) + eps))
    \\                    : rsqrtf(sum / float(dim) + eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_depthwise4_bf16_staged_history_training(
    \\    __nv_bfloat16* output, __nv_bfloat16* next_history,
    \\    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps,
    \\    uint32_t channels, uint32_t head_size, uint32_t rows, uint32_t valid_history,
    \\    float output_scale
    \\) {
    \\    const uint32_t c = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const int row = (int)blockIdx.y;
    \\    if (c >= channels) return;
    \\    output[(size_t)row * channels + c] = convolve<true>(input, history, weight, dynamic_taps,
    \\                                                     row, c, channels, head_size, valid_history, output_scale);
    \\    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_bf16_training(
    \\    __nv_bfloat16* output, __nv_bfloat16* next_history,
    \\    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps, uint32_t channels, uint32_t rows, uint32_t valid_history,
    \\    float output_scale, float clip, float eps
    \\) {
    \\    constexpr unsigned dim = 128;
    \\    const unsigned lane = threadIdx.x;
    \\    const int row = (int)blockIdx.y;
    \\    const unsigned head_base = blockIdx.x * dim;
    \\    const unsigned c = head_base + lane;
    \\    // Keep the original BF16 stage and one thread per stencil channel.
    \\    __shared__ __nv_bfloat16 values[dim];
    \\    values[lane] = convolve<true>(input, history, weight, dynamic_taps, row, c, channels, dim, valid_history, output_scale);
    \\    if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    \\    __syncthreads();
    \\    if (lane >= 32) return;
    \\
    \\    // Adjacent channel groups use four independent square terms per lane.
    \\    float data[4];
    \\    float square = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        data[i] = __bfloat162float(values[lane * 4 + i]);
    \\        square += data[i] * data[i];
    \\    }
    \\    const float norm = head_factor(square, dim, clip, eps);
    \\    const size_t base = (size_t)row * channels + head_base;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i)
    \\        output[base + lane * 4 + i] = __float2bfloat16_rn(data[i] * norm);
    \\}
    \\
    \\extern "C" __global__ void antfly_causal_depthwise4_head_norm_d128_warp2_bf16_training(
    \\    __nv_bfloat16* output, __nv_bfloat16* next_history,
    \\    const __nv_bfloat16* input, const __nv_bfloat16* history, const __nv_bfloat16* weight,
    \\    const __nv_bfloat16* dynamic_taps, unsigned channels, unsigned rows, unsigned valid_history,
    \\    float output_scale, float clip, float eps
    \\) {
    \\    constexpr unsigned dim = 128;
    \\    const unsigned lane = threadIdx.x & 31;
    \\    const unsigned head = blockIdx.x * 2 + threadIdx.x / 32;
    \\    const unsigned head_base = head * dim;
    \\    if (head_base >= channels) return;
    \\    const int row = (int)blockIdx.y;
    \\    float data[4];
    \\    float square = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned c = head_base + lane * 4 + i;
    \\        data[i] = __bfloat162float(convolve<true>(input, history, weight, dynamic_taps,
    \\                                                 row, c, channels, dim, valid_history, output_scale));
    \\        square += data[i] * data[i];
    \\        if (row == 0) stage_history(next_history, input, history, c, channels, rows, valid_history);
    \\    }
    \\    const float factor = head_factor(square, dim, clip, eps);
    \\    const size_t base = (size_t)row * channels + head_base + lane * 4;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) output[base + i] = __float2bfloat16_rn(data[i] * factor);
    \\}
    \\
;

test "causal conv dialects share one stencil" {
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const text = comptime fragments(lang);
        try std.testing.expect(std.mem.indexOf(u8, text, "$") == null);
    }
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "$") == null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_causal_depthwise4_paged_d128_bf16") != null);
}
