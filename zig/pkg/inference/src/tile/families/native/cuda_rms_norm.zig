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

//! Qualified native program instances and specialization exports.

const program = @import("../../native_program.zig");
const norm = @import("antfly_tile").native_normalization;
fn rms(comptime e: norm.RmsExport) []const u8 {
    return norm.cudaRms(e, "antfly_rms_norm_impl") ++ "\n";
}
pub const source_0 = program.join(&.{
    rms(.{ .name = "antfly_rms_norm_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_PARAMS", .register_row = .{ .width = 2560 } }),
    rms(.{ .name = "antfly_rms_norm_f32_bf16", .params_macro = "ANTFLY_CUDA_RMS_NORM_F32_BF16_PARAMS", .bf16 = true }),
    rms(.{ .name = "antfly_rms_norm_add_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_PARAMS", .residual = true, .register_row = .{ .width = 2560 } }),
    rms(.{ .name = "antfly_rms_norm_add_f32_bf16", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_F32_BF16_PARAMS", .residual = true, .bf16 = true }),
    rms(.{ .name = "antfly_rms_norm_add_mul_scalar_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_MUL_SCALAR_PARAMS", .residual = true, .scale = .before_residual }),
    rms(.{ .name = "antfly_rms_norm_add_output_scale_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_ADD_MUL_SCALAR_PARAMS", .residual = true, .scale = .output, .register_row = .{ .width = 2560 } }),
    rms(.{ .name = "antfly_rms_norm_bare_f32", .params_macro = "ANTFLY_CUDA_RMS_NORM_BARE_PARAMS", .weighted = false }),
    \\
    \\#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
    \\extern "C" __global__ void antfly_rms_norm_f32_register_2816(ANTFLY_CUDA_RMS_NORM_PARAMS) {
    \\    antfly_rms_register_2816_f32<0>(dst, input, weight, nullptr, nullptr, eps);
    \\}
    \\extern "C" __global__ void antfly_rms_norm_add_f32_register_2816(ANTFLY_CUDA_RMS_NORM_ADD_PARAMS) {
    \\    antfly_rms_register_2816_f32<1>(dst, input, weight, residual, nullptr, eps);
    \\}
    \\#endif
    \\
    ,
});

pub const source_1 =
    \\// One warp per row for rows of at most 1,024 values (per-head norms over
    \\// [rows * heads, head_dim] and encoder-width rows): four-wide loads, a
    \\// shuffle tree, no shared memory or barriers. The one-block-per-row
    \\// kernel left 192 of 256 threads idle on a 64-wide row.
    \\extern "C" __global__ void antfly_rms_norm_f32_warp_rows(ANTFLY_CUDA_RMS_NORM_PARAMS) {
    \\    const unsigned int row = (blockIdx.x * blockDim.x + threadIdx.x) >> 5;
    \\    const unsigned int lane = threadIdx.x & 31u;
    \\    if (row >= rows) return;
    \\    const float* x = input + (unsigned long long)row * dim;
    \\    float* y = dst + (unsigned long long)row * dim;
    \\    float sum = 0.0f;
    \\    const bool vector = (dim & 3u) == 0u;
    \\    if (vector) {
    \\        const float4* x4 = reinterpret_cast<const float4*>(x);
    \\        for (unsigned int i = lane; i < dim / 4u; i += 32u) {
    \\            const float4 v = x4[i];
    \\            sum += v.x * v.x;
    \\            sum += v.y * v.y;
    \\            sum += v.z * v.z;
    \\            sum += v.w * v.w;
    \\        }
    \\    } else {
    \\        for (unsigned int i = lane; i < dim; i += 32u) sum += x[i] * x[i];
    \\    }
    \\    #pragma unroll
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    const float scale = rsqrtf(sum / (float)dim + eps);
    \\    if (vector) {
    \\        const float4* x4 = reinterpret_cast<const float4*>(x);
    \\        const float4* w4 = reinterpret_cast<const float4*>(weight);
    \\        float4* y4 = reinterpret_cast<float4*>(y);
    \\        for (unsigned int i = lane; i < dim / 4u; i += 32u) {
    \\            const float4 v = x4[i];
    \\            const float4 w = w4[i];
    \\            y4[i] = make_float4(v.x * scale * w.x, v.y * scale * w.y, v.z * scale * w.z, v.w * scale * w.w);
    \\        }
    \\    } else {
    \\        for (unsigned int i = lane; i < dim; i += 32u) y[i] = x[i] * scale * weight[i];
    \\    }
    \\}
    \\
    \\// Two post-normed branches summed, the sum normed, added to the residual
    \\// and scaled, optionally published as BF16 values: the separate chain's
    \\// roundings (each branch (x * inverse) * weight; their sum; the impl's
    \\// (x * inverse) fused with weight and residual, then the scale) with the
    \\// same shared-tree denominators, so the chain's bits in one row pass.
    \\// The sum is parked in dst for the third denominator.
    \\extern "C" __global__ void antfly_rms_norm_branch_pair_residual_scale_f32(
    \\    float* dst, const float* first, const float* first_weight, const float* second, const float* second_weight,
    \\    const float* combined_weight, const float* residual, const float* scalar, unsigned int rows, unsigned int dim, float eps,
    \\    unsigned int round_bf16) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int base = row * dim;
    \\    __shared__ float partial[256];
    \\    const float first_scale = antfly_row_rms_tree_inverse(dim, eps, partial, [&](unsigned i) { return first[base + i]; });
    \\    __syncthreads();
    \\    const float second_scale = antfly_row_rms_tree_inverse(dim, eps, partial, [&](unsigned i) { return second[base + i]; });
    \\    __syncthreads();
    \\    for (unsigned int i = tid; i < dim; i += blockDim.x) {
    \\        const unsigned int idx = base + i;
    \\        dst[idx] = __fadd_rn(__fmul_rn(__fmul_rn(first[idx], first_scale), first_weight[i]),
    \\                             __fmul_rn(__fmul_rn(second[idx], second_scale), second_weight[i]));
    \\    }
    \\    const float combined_scale = antfly_row_rms_tree_inverse(dim, eps, partial, [&](unsigned i) { return dst[base + i]; });
    \\    const float output_scale = scalar[0];
    \\    for (unsigned int i = tid; i < dim; i += blockDim.x) {
    \\        const unsigned int idx = base + i;
    \\        float value = __fmul_rn(__fmaf_rn(__fmul_rn(dst[idx], combined_scale), combined_weight[i], residual[idx]), output_scale);
    \\        if (round_bf16 != 0u) value = __bfloat162float(__float2bfloat16_rn(value));
    \\        dst[idx] = value;
    \\    }
    \\}
    \\
    \\// Three weighted norms of one row over its one shared-tree denominator,
    \\// the third times a scale after its weight (flag 4), with the BF16
    \\// roundings of the first (flag 1) and third (flag 2) written beside
    \\// them for the projections that read them: each value the separate
    \\// norm's (and scale's) rounding, each copy the staging cast's.
    \\extern "C" __global__ void antfly_rms_norm_triple_projection_f32(
    \\    float* first, unsigned short* first_bf16, float* second, float* third, unsigned short* third_bf16,
    \\    const float* input, const float* first_weight, const float* second_weight, const float* third_weight,
    \\    unsigned int rows, unsigned int dim, float eps, float third_scale, unsigned int flags) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const unsigned int base = row * dim;
    \\    __shared__ float partial[256];
    \\    const float scale = antfly_row_rms_tree_inverse(dim, eps, partial, [&](unsigned i) { return input[base + i]; });
    \\    for (unsigned int i = threadIdx.x; i < dim; i += blockDim.x) {
    \\        const unsigned int idx = base + i;
    \\        const float normalized = __fmul_rn(input[idx], scale);
    \\        const float a = __fmul_rn(normalized, first_weight[i]);
    \\        float c = __fmul_rn(normalized, third_weight[i]);
    \\        if (flags & 4u) c = __fmul_rn(c, third_scale);
    \\        first[idx] = a;
    \\        second[idx] = __fmul_rn(normalized, second_weight[i]);
    \\        third[idx] = c;
    \\        if (flags & 1u) first_bf16[idx] = antfly_f32_to_bf16(a);
    \\        if (flags & 2u) third_bf16[idx] = antfly_f32_to_bf16(c);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_gemma4_a4b_rms_norm_triple_f32(ANTFLY_CUDA_GEMMA4_A4B_RMS_NORM_TRIPLE_PARAMS) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int base = row * dim;
    \\    __shared__ float partial[256];
    \\    const float scale = antfly_row_rms_tree_inverse(dim, eps, partial,
    \\        [&](unsigned i) { return input[base + i]; });
    \\
    \\    for (unsigned int i = tid; i < dim; i += blockDim.x) {
    \\        const unsigned int idx = base + i;
    \\        const float normalized = input[idx] * scale;
    \\        first[idx] = normalized * first_weight[i];
    \\        second[idx] = normalized * second_weight[i];
    \\        third[idx] = normalized * third_weight[i];
    \\    }
    \\}
    \\
    \\#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
    \\__device__ __forceinline__ float antfly_register_row_rms_inverse_2816(
    \\    float partial_sum, float* partial, float eps) {
    \\    const float sum = antfly_rms_sum_tree_256_f32(partial_sum, partial);
    \\    float mean;
    \\    asm volatile("div.rn.f32 %0, %1, %2;" : "=f"(mean) : "f"(sum), "f"(2816.0f));
    \\    return rsqrtf(mean + eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_rms_norm_triple_f32_register_2816(ANTFLY_CUDA_GEMMA4_A4B_RMS_NORM_TRIPLE_PARAMS) {
    \\    __shared__ float partial[256];
    \\    float x[11], w0[11], w1[11], w2[11];
    \\    float sum = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 11; ++j) {
    \\        const unsigned i = threadIdx.x + 256 * j;
    \\        x[j] = input[i];
    \\        w0[j] = first_weight[i];
    \\        w1[j] = second_weight[i];
    \\        w2[j] = third_weight[i];
    \\        sum += x[j] * x[j];
    \\    }
    \\    const float scale = antfly_register_row_rms_inverse_2816(sum, partial, eps);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 11; ++j) {
    \\        const unsigned i = threadIdx.x + 256 * j;
    \\        const float normalized = x[j] * scale;
    \\        first[i] = normalized * w0[j];
    \\        second[i] = normalized * w1[j];
    \\        third[i] = normalized * w2[j];
    \\    }
    \\}
    \\#endif
    \\
;
