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

//! BF16 block decoder programs for Metal (`decoder.block_bf16`): the pieces
//! of a small dense decoder that runs a whole block of rows at once (a
//! block drafter for speculative decoding) and a low-rank recurrent head
//! that chains one selected token into the next row's logits.
//!
//! These are the Metal counterparts of the CUDA standalone image
//! `block_decoder_bf16` (`src/ops/cuda/prototypes/block_decoder_bf16.cu`,
//! the same entry names). Activations are BF16 rows, sums F32, and every
//! store rounds to BF16 nearest-even where the CUDA programs round. The
//! reductions use SIMD sums, so the two backends agree to BF16 rounding
//! rather than bit for bit; a drafter's numerics change which tokens it
//! proposes, never what a verifier accepts.
//!
//! | entry | geometry | contract |
//! |-------|----------|----------|
//! | `antfly_weighted_four_rows_rms_bf16` | one 128-thread group per row | `rms_norm(sum_t w[t] * plane_t[row]) * gamma`, width at most 4096 |
//! | `antfly_residual_add_rms_bf16` | one 128-thread group per row | `sum = bf16(residual + update)`, `normed = rms_norm(residual + update) * gamma` |
//! | `antfly_head_rms_neox_rope_d128_bf16` | one 64-thread group per (row, head) | per-head RMS norm with gamma, rounded, then NeoX rotary at `start + row` |
//! | `antfly_swiglu_separate_bf16` | 256 values per group | `silu(gate) * up` |
//! | `antfly_bshd_block_gqa_d128_bf16` | one 128-thread group per (row, query head) | every row attends every key (no mask), grouped query heads, running softmax over 32-key tiles |
//! | `antfly_low_rank_recurrent_gate_bf16` | 256 lanes per group | `state' = g * state + (1 - g) * tanh(c)`, `latent = tanh(l)` with `g = sigmoid`, from F32 `[g, c, l]` pre-activations |
//! | `antfly_gather_indexed_row_bf16` | 256 columns per group | the table row named by a device index (zeros past `row_count`) |
//! | `antfly_softcapped_sum_argmax_bf16` | one 512-thread group | lowest index of the highest `cap * tanh(bf16(base + bias) / cap)`, written to a device index slot |

pub const metal_source =
    \\// native-program:entry antfly_weighted_four_rows_rms_bf16
    \\struct BlockRowsParams { uint width; float epsilon; float weights[4]; };
    \\
    \\inline float antfly_block_rows_sum128(float value, uint tid, threadgroup float *partial) {
    \\    value = simd_sum(value);
    \\    if ((tid & 31u) == 0u) partial[tid / 32u] = value;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    return partial[0] + partial[1] + partial[2] + partial[3];
    \\}
    \\
    \\kernel void antfly_weighted_four_rows_rms_bf16(
    \\    device bfloat *output [[buffer(0)]],
    \\    device const bfloat *plane0 [[buffer(1)]],
    \\    device const bfloat *plane1 [[buffer(2)]],
    \\    device const bfloat *plane2 [[buffer(3)]],
    \\    device const bfloat *plane3 [[buffer(4)]],
    \\    device const bfloat *gamma [[buffer(5)]],
    \\    constant BlockRowsParams &p [[buffer(6)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float partial[4];
    \\    threadgroup float mixed[4096];
    \\    float squares = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        float x = 0.0f;
    \\        x += p.weights[0] * float(plane0[base + i]);
    \\        x += p.weights[1] * float(plane1[base + i]);
    \\        x += p.weights[2] * float(plane2[base + i]);
    \\        x += p.weights[3] * float(plane3[base + i]);
    \\        mixed[i] = x;
    \\        squares = fma(x, x, squares);
    \\    }
    \\    const float scale = rsqrt(antfly_block_rows_sum128(squares, tid, partial) / float(p.width) + p.epsilon);
    \\    for (uint i = tid; i < p.width; i += 128u)
    \\        output[base + i] = bfloat((mixed[i] * scale) * float(gamma[i]));
    \\}
    \\
    \\// native-program:entry antfly_residual_add_rms_bf16
    \\kernel void antfly_residual_add_rms_bf16(
    \\    device const bfloat *residual [[buffer(0)]],
    \\    device const bfloat *update [[buffer(1)]],
    \\    device const bfloat *gamma [[buffer(2)]],
    \\    device bfloat *sum [[buffer(3)]],
    \\    device bfloat *normed [[buffer(4)]],
    \\    constant BlockRowsParams &p [[buffer(5)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float partial[4];
    \\    threadgroup float added[4096];
    \\    float squares = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float x = float(residual[base + i]) + float(update[base + i]);
    \\        sum[base + i] = bfloat(x);
    \\        added[i] = x;
    \\        squares = fma(x, x, squares);
    \\    }
    \\    const float scale = rsqrt(antfly_block_rows_sum128(squares, tid, partial) / float(p.width) + p.epsilon);
    \\    for (uint i = tid; i < p.width; i += 128u)
    \\        normed[base + i] = bfloat((added[i] * scale) * float(gamma[i]));
    \\}
    \\
    \\// native-program:entry antfly_head_rms_neox_rope_d128_bf16
    \\struct HeadRmsRopeParams { uint heads, start; float theta, epsilon; };
    \\
    \\kernel void antfly_head_rms_neox_rope_d128_bf16(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const bfloat *gamma [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant HeadRmsRopeParams &p [[buffer(3)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong offset = (ulong(group.x) * p.heads + group.y) * 128u + lane;
    \\    float x = float(input[offset]);
    \\    float y = float(input[offset + 64u]);
    \\    const float total = simd_sum(fma(x, x, y * y));
    \\    threadgroup float sums[2];
    \\    if ((lane & 31u) == 0u) sums[lane / 32u] = total;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    const float scale = rsqrt((sums[0] + sums[1]) / 128.0f + p.epsilon);
    \\    x = float(bfloat((x * scale) * float(gamma[lane])));
    \\    y = float(bfloat((y * scale) * float(gamma[lane + 64u])));
    \\    const float angle = float(p.start + group.x) * precise::pow(p.theta, -float(lane) / 64.0f);
    \\    float cosine;
    \\    const float sine = precise::sincos(angle, cosine);
    \\    output[offset] = bfloat(x * cosine - y * sine);
    \\    output[offset + 64u] = bfloat(y * cosine + x * sine);
    \\}
    \\
    \\// native-program:entry antfly_swiglu_separate_bf16
    \\kernel void antfly_swiglu_separate_bf16(
    \\    device const bfloat *gate [[buffer(0)]],
    \\    device const bfloat *up [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant uint &values [[buffer(3)]],
    \\    uint i [[thread_position_in_grid]]
    \\) {
    \\    if (i >= values) return;
    \\    const float x = float(gate[i]);
    \\    output[i] = bfloat((x / (1.0f + precise::exp(-x))) * float(up[i]));
    \\}
    \\
    \\// native-program:entry antfly_bshd_block_gqa_d128_bf16
    \\struct BlockAttentionParams { uint query_heads, kv_heads, key_count; float scale; };
    \\
    \\kernel void antfly_bshd_block_gqa_d128_bf16(
    \\    device const bfloat *queries [[buffer(0)]],
    \\    device const bfloat *keys [[buffer(1)]],
    \\    device const bfloat *values [[buffer(2)]],
    \\    device bfloat *output [[buffer(3)]],
    \\    constant BlockAttentionParams &p [[buffer(4)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const uint lane = tid & 31u, warp = tid / 32u;
    \\    const uint head = group.y, kv_head = head / (p.query_heads / p.kv_heads);
    \\    const ulong qbase = (ulong(group.x) * p.query_heads + head) * 128u;
    \\    const uint stride = p.kv_heads * 128u;
    \\    float q[4];
    \\    for (uint d = 0u; d < 4u; ++d) q[d] = float(queries[qbase + lane + 32u * d]);
    \\    threadgroup float probabilities[32];
    \\    threadgroup float running[3];
    \\    if (tid == 0u) { running[0] = -INFINITY; running[1] = 0.0f; running[2] = 0.0f; }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    float out = 0.0f;
    \\    for (uint first = 0u; first < p.key_count; first += 32u) {
    \\        const uint valid = min(32u, p.key_count - first);
    \\        for (uint item = warp; item < 32u; item += 4u) {
    \\            float dot = 0.0f;
    \\            if (item < valid) {
    \\                const ulong index = ulong(first + item) * stride + kv_head * 128u + lane;
    \\                for (uint d = 0u; d < 4u; ++d) dot = fma(q[d], float(keys[index + d * 32u]), dot);
    \\            }
    \\            dot = simd_sum(dot);
    \\            if (lane == 0u) probabilities[item] = item < valid ? dot * p.scale : -INFINITY;
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        if (warp == 0u) {
    \\            const float score = probabilities[lane];
    \\            const float maximum = max(running[0], simd_max(score));
    \\            const float weight = precise::exp(score - maximum);
    \\            const float total = simd_sum(weight);
    \\            probabilities[lane] = weight;
    \\            if (lane == 0u) {
    \\                const float old_scale = precise::exp(running[0] - maximum);
    \\                running[1] = fma(running[1], old_scale, total);
    \\                running[0] = maximum;
    \\                running[2] = old_scale;
    \\            }
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        out *= running[2];
    \\        for (uint item = 0u; item < valid; ++item) {
    \\            const ulong index = ulong(first + item) * stride + kv_head * 128u + tid;
    \\            out = fma(float(values[index]), probabilities[item], out);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    output[qbase + tid] = bfloat(out / running[1]);
    \\}
    \\
    \\// native-program:entry antfly_low_rank_recurrent_gate_bf16
    \\kernel void antfly_low_rank_recurrent_gate_bf16(
    \\    device const bfloat *state [[buffer(0)]],
    \\    device const float *raw [[buffer(1)]],
    \\    device bfloat *next_state [[buffer(2)]],
    \\    device bfloat *latent [[buffer(3)]],
    \\    constant uint &rank [[buffer(4)]],
    \\    uint i [[thread_position_in_grid]]
    \\) {
    \\    if (i >= rank) return;
    \\    const float gain = float(bfloat(1.0f / (1.0f + precise::exp(-float(bfloat(raw[i]))))));
    \\    const float candidate = float(bfloat(precise::tanh(float(bfloat(raw[rank + i])))));
    \\    const float keep = float(bfloat(gain * float(state[i])));
    \\    const float update = float(bfloat(float(bfloat(1.0f - gain)) * candidate));
    \\    next_state[i] = bfloat(keep + update);
    \\    latent[i] = bfloat(precise::tanh(float(bfloat(raw[2u * rank + i]))));
    \\}
    \\
    \\// native-program:entry antfly_gather_indexed_row_bf16
    \\struct GatherRowParams { uint row_count, width, index_element; };
    \\
    \\kernel void antfly_gather_indexed_row_bf16(
    \\    device const bfloat *table [[buffer(0)]],
    \\    device const uint *index [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant GatherRowParams &p [[buffer(3)]],
    \\    uint column [[thread_position_in_grid]]
    \\) {
    \\    if (column >= p.width) return;
    \\    const uint row = index[p.index_element];
    \\    output[column] = row < p.row_count ? table[ulong(row) * p.width + column] : bfloat(0.0f);
    \\}
    \\
    \\// native-program:entry antfly_softcapped_sum_argmax_bf16
    \\struct SoftcappedArgmaxParams { uint count; float cap; uint destination; };
    \\
    \\inline bool antfly_block_argmax_better(float score, uint token, float best, uint best_token) {
    \\    return score > best || (score == best && token < best_token);
    \\}
    \\
    \\kernel void antfly_softcapped_sum_argmax_bf16(
    \\    device const bfloat *base [[buffer(0)]],
    \\    device const bfloat *bias [[buffer(1)]],
    \\    device uint *destination [[buffer(2)]],
    \\    constant SoftcappedArgmaxParams &p [[buffer(3)]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    float best = -INFINITY;
    \\    uint best_token = 0xffffffffu;
    \\    for (uint i = tid; i < p.count; i += 512u) {
    \\        const float total = float(bfloat(float(base[i]) + float(bias[i])));
    \\        const float score = float(bfloat(precise::tanh(total / p.cap) * p.cap));
    \\        if (isfinite(score) && antfly_block_argmax_better(score, i, best, best_token)) {
    \\            best = score;
    \\            best_token = i;
    \\        }
    \\    }
    \\    for (uint offset = 16u; offset > 0u; offset /= 2u) {
    \\        const float other = simd_shuffle_down(best, offset);
    \\        const uint other_token = simd_shuffle_down(best_token, offset);
    \\        if (antfly_block_argmax_better(other, other_token, best, best_token)) {
    \\            best = other;
    \\            best_token = other_token;
    \\        }
    \\    }
    \\    threadgroup float scores[16];
    \\    threadgroup uint tokens[16];
    \\    if ((tid & 31u) == 0u) {
    \\        scores[tid / 32u] = best;
    \\        tokens[tid / 32u] = best_token;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (tid == 0u) {
    \\        for (uint w = 1u; w < 16u; ++w) {
    \\            if (antfly_block_argmax_better(scores[w], tokens[w], best, best_token)) {
    \\                best = scores[w];
    \\                best_token = tokens[w];
    \\            }
    \\        }
    \\        destination[p.destination] = best_token;
    \\    }
    \\}
    \\
;

/// The CUDA program of the same entries (standalone image
/// `block_decoder_bf16`, rendered verbatim into
/// `ops/cuda/prototypes/block_decoder_bf16.cu` by tile-kernel-codegen). It
/// keeps the qualified PTX's instruction sequence: CUDA reduces with warp
/// shuffles and `__fmaf_rn`, Metal with SIMD sums, and both round to BF16
/// at the same points.
pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <math.h>
    \\#include <stdint.h>
    \\#include "../kernels/row_program.cuh"
    \\
    \\using Bf16 = __nv_bfloat16;
    \\
    \\__device__ float bf(Bf16 x) { return __bfloat162float(x); }
    \\__device__ Bf16 rounded(float x) { return __float2bfloat16_rn(x); }
    \\
    \\__device__ float row_sum(float value, float* warp_sums) {
    \\    const unsigned tid = threadIdx.x, lane = tid % 32, warp = tid / 32;
    \\    value = antfly_row_warp_sum(value);
    \\    if (lane == 0) warp_sums[warp] = value;
    \\    __syncthreads();
    \\    return warp_sums[0] + warp_sums[1] + warp_sums[2] + warp_sums[3];
    \\}
    \\
    \\struct Bf16Planes4 { const Bf16* ptr[4]; };
    \\struct Weights4 { float value[4]; };
    \\
    \\extern "C" __global__ void antfly_weighted_four_rows_rms_bf16(
    \\    Bf16* out, const __grid_constant__ Bf16Planes4 inputs,
    \\    const __grid_constant__ Weights4 weights, const Bf16* gamma, unsigned width, float eps
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    __shared__ float partials[4];
    \\    __shared__ float mixed[4096];
    \\    float squares = 0;
    \\    for (unsigned i = threadIdx.x; i < width; i += 128) {
    \\        float x = 0;
    \\        #pragma unroll
    \\        for (unsigned tap = 0; tap < 4; ++tap)
    \\            x += weights.value[tap] * bf(inputs.ptr[tap][base + i]);
    \\        mixed[i] = x;
    \\        squares = __fmaf_rn(x, x, squares);
    \\    }
    \\    const float scale = rsqrtf(row_sum(squares, partials) / width + eps);
    \\    for (unsigned i = threadIdx.x; i < width; i += 128)
    \\        out[base + i] = rounded((mixed[i] * scale) * bf(gamma[i]));
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_add_rms_bf16(
    \\    Bf16* output, Bf16* residual, const Bf16* update, const Bf16* gamma, unsigned width, float eps
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    __shared__ float partials[4];
    \\    float squares = 0;
    \\    __shared__ float added[4096];
    \\    for (unsigned i = threadIdx.x; i < width; i += 128) {
    \\        const float sum = bf(residual[base + i]) + bf(update[base + i]);
    \\        residual[base + i] = rounded(sum);
    \\        added[i] = sum;
    \\        squares = __fmaf_rn(sum, sum, squares);
    \\    }
    \\    const float scale = rsqrtf(row_sum(squares, partials) / width + eps);
    \\    for (unsigned i = threadIdx.x; i < width; i += 128)
    \\        output[base + i] = rounded((added[i] * scale) * bf(gamma[i]));
    \\}
    \\
    \\extern "C" __global__ void antfly_head_rms_neox_rope_d128_bf16(
    \\    Bf16* data, const Bf16* gamma, unsigned heads, unsigned start, float theta, float eps
    \\) {
    \\    const unsigned lane = threadIdx.x;
    \\    const size_t offset = ((size_t)blockIdx.x * heads + blockIdx.y) * 128 + lane;
    \\    float x = bf(data[offset]), y = bf(data[offset + 64]);
    \\    const float total = antfly_row_warp_sum(__fmaf_rn(x, x, y * y));
    \\    __shared__ float sums[2];
    \\    if (lane == 0 || lane == 32) sums[lane / 32] = total;
    \\    __syncthreads();
    \\    const float scale = rsqrtf((sums[0] + sums[1]) / 128.0f + eps);
    \\    x = bf(rounded((x * scale) * bf(gamma[lane])));
    \\    y = bf(rounded((y * scale) * bf(gamma[lane + 64])));
    \\    const float angle = (start + blockIdx.x) * powf(theta, -float(lane) / 64.0f);
    \\    float sine, cosine;
    \\    sincosf(angle, &sine, &cosine);
    \\    data[offset] = rounded(x * cosine - y * sine);
    \\    data[offset + 64] = rounded(y * cosine + x * sine);
    \\}
    \\
    \\extern "C" __global__ void antfly_swiglu_separate_bf16(
    \\    Bf16* gate, const Bf16* up, unsigned values
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < values) {
    \\        const float x = bf(gate[i]);
    \\        gate[i] = rounded((x / (1.0f + expf(-x))) * bf(up[i]));
    \\    }
    \\}
    \\
    \\// All queries see the same interval, including all of the block's own keys.
    \\extern "C" __global__ void antfly_bshd_block_gqa_d128_bf16(
    \\    Bf16* output, const Bf16* queries, const Bf16* keys, const Bf16* values,
    \\    unsigned query_heads, unsigned kv_heads, unsigned key_count
    \\) {
    \\    constexpr unsigned key_tile = 32, dim = 128;
    \\    const unsigned tid = threadIdx.x, lane = tid % 32, warp = tid / 32;
    \\    const unsigned head = blockIdx.y, kv_head = head / (query_heads / kv_heads);
    \\    const size_t qbase = ((size_t)blockIdx.x * query_heads + head) * dim;
    \\    const unsigned stride = kv_heads * dim;
    \\    float q[4];
    \\    #pragma unroll
    \\    for (unsigned d = 0; d < 4; ++d) q[d] = bf(queries[qbase + lane + 32 * d]);
    \\    __shared__ float probabilities[key_tile];
    \\    __shared__ float running_max, running_sum, old_scale;
    \\    if (tid == 0) { running_max = -INFINITY; running_sum = 0; }
    \\    float out = 0;
    \\    for (unsigned first = 0; first < key_count; first += key_tile) {
    \\        const unsigned valid = min(key_tile, key_count - first);
    \\        for (unsigned item = warp; item < key_tile; item += 4) {
    \\            float dot = 0;
    \\            if (item < valid) {
    \\                const size_t index = (size_t)(first + item) * stride + kv_head * dim + lane;
    \\                #pragma unroll
    \\                for (unsigned d = 0; d < 4; ++d)
    \\                    dot = __fmaf_rn(q[d], bf(keys[index + d * 32]), dot);
    \\            }
    \\            dot = antfly_row_warp_sum(dot);
    \\            if (lane == 0) probabilities[item] = item < valid ? dot * 0.08838834764831845f : -INFINITY;
    \\        }
    \\        __syncthreads();
    \\        if (warp == 0) {
    \\            const float score = probabilities[lane];
    \\            float maximum = score;
    \\            for (unsigned offset = 16; offset > 0; offset /= 2)
    \\                maximum = fmaxf(maximum, __shfl_down_sync(0xffffffffu, maximum, offset));
    \\            maximum = fmaxf(running_max, __shfl_sync(0xffffffffu, maximum, 0));
    \\            const float weight = __expf(score - maximum);
    \\            const float sum = antfly_row_warp_sum(weight);
    \\            probabilities[lane] = weight;
    \\            if (lane == 0) {
    \\                old_scale = __expf(running_max - maximum);
    \\                running_sum = __fmaf_rn(running_sum, old_scale, sum);
    \\                running_max = maximum;
    \\            }
    \\        }
    \\        __syncthreads();
    \\        out *= old_scale;
    \\        for (unsigned item = 0; item < valid; ++item) {
    \\            const size_t index = (size_t)(first + item) * stride + kv_head * dim + tid;
    \\            out = __fmaf_rn(bf(values[index]), probabilities[item], out);
    \\        }
    \\        __syncthreads();
    \\    }
    \\    output[qbase + tid] = rounded(out / running_sum);
    \\}
    \\
    \\extern "C" __global__ void antfly_gather_indexed_row_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* table, const uint32_t* index,
    \\    unsigned row_count, unsigned width
    \\) {
    \\    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (column >= width) return;
    \\    const unsigned row = *index;
    \\    out[column] = row < row_count ? table[(size_t)row * width + column] : __float2bfloat16_rn(0.0f);
    \\}
    \\
    \\extern "C" __global__ void antfly_low_rank_recurrent_gate_bf16(
    \\    Bf16* state, Bf16* latent, const float* raw, unsigned rank
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= rank) return;
    \\    const float gain = bf(rounded(1.0f / (1.0f + expf(-bf(rounded(raw[i]))))));
    \\    const float candidate = bf(rounded(tanhf(bf(rounded(raw[rank + i])))));
    \\    const float keep = bf(rounded(gain * bf(state[i])));
    \\    const float update = bf(rounded(bf(rounded(1.0f - gain)) * candidate));
    \\    state[i] = rounded(keep + update);
    \\    latent[i] = rounded(tanhf(bf(rounded(raw[2 * rank + i]))));
    \\}
    \\
    \\struct Winner { float score; unsigned token; };
    \\__device__ Winner better(Winner a, Winner b) {
    \\    return b.score > a.score || (b.score == a.score && b.token < a.token) ? b : a;
    \\}
    \\__device__ Winner warp_winner(Winner win) {
    \\    for (unsigned offset = 16; offset > 0; offset /= 2) {
    \\        Winner other{ __shfl_down_sync(0xffffffffu, win.score, offset),
    \\                      __shfl_down_sync(0xffffffffu, win.token, offset) };
    \\        win = better(win, other);
    \\    }
    \\    return win;
    \\}
    \\__device__ Winner block_winner(Winner win, Winner* warps) {
    \\    const unsigned lane = threadIdx.x % 32;
    \\    win = warp_winner(win);
    \\    if (lane == 0) warps[threadIdx.x / 32] = win;
    \\    __syncthreads();
    \\    return warp_winner(lane < 8 ? warps[lane] : Winner{-INFINITY, UINT32_MAX});
    \\}
    \\
    \\extern "C" __global__ void antfly_softcapped_sum_argmax_bf16_tiles(
    \\    Winner* out, const Bf16* base, const Bf16* bias, unsigned count, float cap
    \\) {
    \\    constexpr unsigned tile = 4096;
    \\    const unsigned start = blockIdx.x * tile;
    \\    Winner win{-INFINITY, UINT32_MAX};
    \\    for (unsigned i = start + threadIdx.x; i < min(start + tile, count); i += 256) {
    \\        const float sum = bf(rounded(bf(base[i]) + bf(bias[i])));
    \\        const float score = bf(rounded(tanhf(sum / cap) * cap));
    \\        if (isfinite(score)) win = better(win, {score, i});
    \\    }
    \\    __shared__ Winner warps[8];
    \\    win = block_winner(win, warps);
    \\    if (threadIdx.x == 0) out[blockIdx.x] = win;
    \\}
    \\
    \\extern "C" __global__ void antfly_softcapped_argmax_rows_f32_tiles(
    \\    Winner* out, const float* logits, unsigned count, unsigned stride, float cap
    \\) {
    \\    constexpr unsigned tile = 4096;
    \\    const unsigned start = blockIdx.x * tile;
    \\    const float* row = logits + (size_t)blockIdx.y * stride;
    \\    Winner win{-INFINITY, UINT32_MAX};
    \\    for (unsigned i = start + threadIdx.x; i < min(start + tile, count); i += 256) {
    \\        float score;
    \\        asm("tanh.approx.f32 %0, %1;" : "=f"(score) : "f"(row[i] / cap));
    \\        score *= cap;
    \\        if (isfinite(score)) win = better(win, {score, i});
    \\    }
    \\    __shared__ Winner warps[8];
    \\    win = block_winner(win, warps);
    \\    if (threadIdx.x == 0) out[(size_t)blockIdx.y * gridDim.x + blockIdx.x] = win;
    \\}
    \\
    \\extern "C" __global__ void antfly_argmax_merge_tiles_f32(
    \\    unsigned* out, const Winner* tiles, unsigned count
    \\) {
    \\    Winner win{-INFINITY, UINT32_MAX};
    \\    for (unsigned i = threadIdx.x; i < count; i += 256) win = better(win, tiles[(size_t)blockIdx.y * count + i]);
    \\    __shared__ Winner warps[8];
    \\    win = block_winner(win, warps);
    \\    if (threadIdx.x == 0) out[blockIdx.y] = win.token;
    \\}
    \\
;

pub const entries = [_][]const u8{
    "antfly_weighted_four_rows_rms_bf16",
    "antfly_residual_add_rms_bf16",
    "antfly_head_rms_neox_rope_d128_bf16",
    "antfly_swiglu_separate_bf16",
    "antfly_bshd_block_gqa_d128_bf16",
    "antfly_low_rank_recurrent_gate_bf16",
    "antfly_gather_indexed_row_bf16",
    "antfly_softcapped_sum_argmax_bf16",
};

const std = @import("std");

test "block decoder Metal source marks every entry once" {
    for (entries) |name| {
        var marker_buf: [128]u8 = undefined;
        const marker = try std.fmt.bufPrint(&marker_buf, "native-program:entry {s}\n", .{name});
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, marker));
        var kernel_buf: [128]u8 = undefined;
        const kernel = try std.fmt.bufPrint(&kernel_buf, "kernel void {s}(", .{name});
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, kernel));
    }
}
