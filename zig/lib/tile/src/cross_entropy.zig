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

//! Masked dense and softcapped sparse cross-entropy loss and its VJP over F32 additive
//! logits, plus the small BF16/F32 convert, accumulate and zero helpers the
//! training path stages around it. Relocated verbatim from the hand-written
//! `ops/cuda/prototypes/softcapped_cross_entropy_f32.cu`.

const std = @import("std");

const CudaShuffle = @import("native_statistics.zig").CudaShuffle;
const masked = struct {
    const loop = "    for (int offset = 16; offset; offset >>= 1) ";
    const maximum = (CudaShuffle{ .value = "peak", .loop = loop, .operation = .maximum }).native();
    const sums = (CudaShuffle{ .value = "sum", .loop = loop, .operation = .sum }).native() ++
        (CudaShuffle{ .value = "gap", .loop = loop, .operation = .sum }).native();
};

/// The CUDA program (`ops/cuda/prototypes/softcapped_cross_entropy_f32.cu`).
pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include "../kernels/row_program.cuh"
    \\
    \\extern "C" __global__ void antfly_convert_bf16_f32(
    \\    float* out, const __nv_bfloat16* input, unsigned elements
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < elements) out[i] = __bfloat162float(input[i]);
    \\}
    \\
    \\extern "C" __global__ void antfly_convert_f32_bf16(
    \\    __nv_bfloat16* out, const float* input, unsigned elements
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < elements) out[i] = __float2bfloat16_rn(input[i]);
    \\}
    \\
    \\extern "C" __global__ void antfly_accumulate_f32(float* out, const float* addend, unsigned elements) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < elements) out[i] += addend[i];
    \\}
    \\
    \\extern "C" __global__ void antfly_zero_f32(float* out, unsigned elements) {
    \\    const unsigned at = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (at < elements) out[at] = 0.0f;
    \\}
    \\
    \\// One block owns a supervised token. Publish log-sum-exp loss and overwrite
    \\// the additive logits with their VJP, including the softcap derivative.
    \\template<bool Softcap>
    \\__device__ __forceinline__ void sparse_cross_entropy(
    \\    float* additive, float* losses, const float* base, const unsigned* targets,
    \\    unsigned width, float cap, float inverse_rows
    \\) {
    \\    const float scale = Softcap ? cap : 1.0f;
    \\    const size_t row = (size_t)blockIdx.x * width;
    \\    const unsigned target = targets[blockIdx.x];
    \\    // The uncapped path also admits a 1024-thread block for wide rows.
    \\    __shared__ float partials[Softcap ? 8 : 32];
    \\    __shared__ float maximum, denominator;
    \\
    \\    float local_max = -INFINITY;
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        const float x = base[row + i] + additive[row + i];
    \\        const float t = Softcap ? tanhf(x / cap) : x;
    \\        additive[row + i] = t;
    \\        local_max = fmaxf(local_max, scale * t);
    \\    }
    \\    float max_values[] = {local_max};
    \\    float* const planes[] = {partials};
    \\    antfly_warp_block_statistics<true, 1, (Softcap ? 8 : 0)>(max_values, planes,
    \\        [&](const float* value) { maximum = value[0]; }, -INFINITY);
    \\    __syncthreads();
    \\
    \\    float local_sum = 0.0f;
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x)
    \\        local_sum += expf(scale * additive[row + i] - maximum);
    \\    float sum_values[] = {local_sum};
    \\    antfly_warp_block_statistics<false, 1, (Softcap ? 8 : 0)>(sum_values, planes, [&](const float* value) {
    \\        denominator = value[0];
    \\        losses[blockIdx.x] = target < width
    \\            ? logf(denominator) + (maximum - scale * additive[row + target])
    \\            : NAN;
    \\    });
    \\    __syncthreads();
    \\
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        const float t = additive[row + i];
    \\        const float p = expf(scale * t - maximum) / denominator;
    \\        additive[row + i] = (p - (i == target ? 1.0f : 0.0f)) * (Softcap ? 1.0f - t * t : 1.0f) * inverse_rows;
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_softcapped_sparse_cross_entropy_f32(
    \\    float* additive, float* losses, const float* base, const unsigned* targets,
    \\    unsigned width, float cap, float inverse_rows
    \\) {
    \\    sparse_cross_entropy<true>(additive, losses, base, targets, width, cap, inverse_rows);
    \\}
    \\
    \\extern "C" __global__ void antfly_sparse_cross_entropy_f32(
    \\    float* additive, float* losses, const float* base, const unsigned* targets,
    \\    unsigned width, float cap, float inverse_rows
    \\) {
    \\    sparse_cross_entropy<false>(additive, losses, base, targets, width, cap, inverse_rows);
    \\}
    \\
    \\extern "C" __global__ void antfly_round_f32_through_bf16(float* output, const float* input, unsigned count) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < count) output[i] = __bfloat162float(__float2bfloat16_rn(input[i]));
    \\}
    \\
    \\// Wide F32 rows use the log-softmax publication boundary. The aligned groups
    \\// of four and scalar tail define the order of the row denominator reduction.
    \\extern "C" __global__ void antfly_softcapped_log_softmax_nll_vjp_wide_f32(
    \\    float* additive, float* losses, const float* base, const unsigned* targets,
    \\    unsigned width, float cap, float inverse_rows
    \\) {
    \\    const size_t row = size_t(blockIdx.x) * width;
    \\    const unsigned lane = threadIdx.x;
    \\    const unsigned target = targets[blockIdx.x];
    \\    const float inverse_cap = 1.0f / cap;
    \\    __shared__ float partials[32], maximum, log_denominator;
    \\    float* const planes[] = {partials};
    \\
    \\    float maximums[] = {-INFINITY};
    \\    for (size_t i = lane; i < width; i += blockDim.x) {
    \\        const float value = tanhf((base[row + i] + additive[row + i]) * inverse_cap);
    \\        additive[row + i] = value;
    \\        maximums[0] = fmaxf(maximums[0], cap * value);
    \\    }
    \\    antfly_warp_block_statistics<true, 1, 32>(maximums, planes,
    \\        [&](const float* v) { maximum = v[0]; }, -INFINITY);
    \\    __syncthreads();
    \\
    \\    const unsigned shift = row % 4;
    \\    const unsigned first = shift ? min(blockDim.x - shift, width) : 0;
    \\    const size_t aligned_end = first + (width - first) / (4 * blockDim.x) * (4 * blockDim.x);
    \\    const auto term = [&](size_t i) { return expf(cap * additive[row + i] - maximum); };
    \\    float sum = 0.0f;
    \\    if (shift && lane >= shift && lane - shift < width) sum = term(lane - shift);
    \\    for (size_t i = first + 4 * lane; i < aligned_end; i += 4 * blockDim.x) {
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) sum += term(i + j);
    \\    }
    \\    for (size_t i = aligned_end + lane; i < width; i += blockDim.x) sum += term(i);
    \\    float sums[] = {sum};
    \\    antfly_warp_block_statistics<false, 1, 32>(sums, planes, [&](const float* v) {
    \\        log_denominator = logf(v[0]);
    \\        losses[blockIdx.x] = target < width
    \\            ? -((cap * additive[row + target] - maximum) - log_denominator)
    \\            : NAN;
    \\    });
    \\    __syncthreads();
    \\
    \\    for (size_t i = lane; i < width; i += blockDim.x) {
    \\        const float value = additive[row + i];
    \\        const float log_probability = (cap * value - maximum) - log_denominator;
    \\        const float d_score = __fmaf_rn(expf(log_probability), inverse_rows, i == target ? -inverse_rows : 0.0f);
    \\        const float d_tanh = (d_score * cap) * __fmaf_rn(-value, value, 1.0f);
    \\        additive[row + i] = d_tanh * inverse_cap;
    \\    }
    \\}
    \\
    \\// One warp per row. Negative targets mask padding, zero is an active class.
    \\// Keep the log-sum-exp and target gap in double precision until the VJP store.
    \\extern "C" __global__ void antfly_masked_dense_cross_entropy_warp_f32(
    \\    float* gradient, double* losses, const float* logits, const double* targets,
    \\    unsigned width, double temperature, unsigned global_rows
    \\) {
    \\    const size_t row = (size_t)blockIdx.x * width;
    \\    const unsigned lane = threadIdx.x;
    \\    float peak = -INFINITY;
    \\    for (unsigned i = lane; i < width; i += 32)
    \\        if (targets[row + i] >= 0) peak = fmaxf(peak, logits[row + i]);
    \\
++ masked.maximum ++
    \\
    \\    double sum = 0, gap = 0;
    \\    for (unsigned i = lane; i < width; i += 32) {
    \\        const double target = targets[row + i];
    \\        if (target >= 0) {
    \\            const double x = logits[row + i];
    \\            sum += isfinite(x) ? exp((x - peak) / temperature) : NAN;
    \\            gap += target * (peak - x);
    \\        }
    \\    }
    \\
++ masked.sums ++
    \\    if (lane == 0) losses[blockIdx.x] = gap / temperature + log(sum);
    \\    // Microbatches report the first maximum for hard-label accuracy.
    \\    // Soft supervision can disagree with the label, so the caller
    \\    // compares this index with the class independently of the VJP.
    \\    if (global_rows && lane == 0) {
    \\        unsigned best = 0;
    \\        while (best < width && !(targets[row + best] >= 0 && logits[row + best] == peak)) ++best;
    \\        losses[gridDim.x + blockIdx.x] = best;
    \\    }
    \\    for (unsigned i = lane; i < width; i += 32) {
    \\        const double target = targets[row + i];
    \\        const double x = logits[row + i];
    \\        if (target < 0) {
    \\            gradient[row + i] = 0.f;
    \\        } else {
    \\            const double delta = exp((x - peak) / temperature) / sum - target;
    \\            gradient[row + i] = global_rows ?
    \\                (float)(delta / temperature) / (float)global_rows :
    \\                (float)(delta / (temperature * gridDim.x));
    \\        }
    \\    }
    \\}
    \\
;

test "cross entropy CUDA source carries every expected entry" {
    inline for (.{
        "antfly_convert_bf16_f32",
        "antfly_convert_f32_bf16",
        "antfly_masked_dense_cross_entropy_warp_f32",
        "antfly_accumulate_f32",
        "antfly_zero_f32",
        "antfly_softcapped_sparse_cross_entropy_f32",
        "antfly_sparse_cross_entropy_f32",
        "antfly_round_f32_through_bf16",
        "antfly_softcapped_log_softmax_nll_vjp_wide_f32",
    }) |name| {
        try std.testing.expect(std.mem.indexOf(u8, cuda_source, name) != null);
    }
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "$") == null);
}
