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

//! BF16 patch transformer stages, for Metal (`vision.patch_transformer_bf16`).
//!
//! Eight kernels cover the stages of a patch-embedding vision transformer
//! that the shared projection and attention families do not: they share one
//! `PatchTransformerParams` record (row count, hidden width, patch grid,
//! image extent, epsilon) and publish every result as BF16.
//!
//! | entry | stage |
//! |-------|-------|
//! | `antfly_rgb_patch_rows_bf16` | 20x20 RGB8 patches to normalized rows; pixels past the image extent read as -1 |
//! | `antfly_patch_position_bf16` | class row plus bilinear sample of a 32x32 learned position grid |
//! | `antfly_patch_rotary_bf16` | in-place 2D rotary rotation of Q and K: 16 x frequencies then 16 y frequencies per 64-wide head |
//! | `antfly_attention_simd_rows_d64_bf16` | head-dim 64 full attention rendered from the `attention` description below: 64 queries of one head per threadgroup, F16 simdgroup-matrix QK and PV over 32-key tiles, online softmax in F32 |
//! | `antfly_layer_scale_residual_bf16` | `hidden += bf16(update * gamma)` |
//! | `antfly_erf_gelu_bf16` | in-place erf-form GELU through a five-term erf polynomial |
//! | `antfly_merge_patch_rows_bf16` | concatenates each 2x2 patch neighborhood into one row |
//! | `antfly_layer_norm_bf16` | centered two-pass layer norm, four SIMD-group partials summed pairwise |
//!
//! Row kernels run one 128-thread workgroup per row. Explicit `bfloat`
//! casts mark every place an intermediate is rounded to storage precision
//! before further arithmetic; they are part of the numerical contract.

/// The Metal family (`vision.patch_transformer_bf16`). `antfly_patch_lerp`
/// and `antfly_vision_erf` follow the entry before their first use, so they
/// belong to that earlier exported program.
pub const metal_source =
    \\// native-program:entry antfly_rgb_patch_rows_bf16
    \\struct PatchTransformerParams {
    \\    uint rows, width, gx, gy, image_x, image_y;
    \\    float epsilon;
    \\};
    \\
    \\kernel void antfly_rgb_patch_rows_bf16(
    \\    device bfloat *out [[buffer(0)]], device const uchar *rgb [[buffer(1)]],
    \\    constant PatchTransformerParams &p [[buffer(5)]],
    \\    uint row [[threadgroup_position_in_grid]], uint lane [[thread_index_in_threadgroup]]) {
    \\    constexpr uint patch = 20u, features = patch * patch * 3u;
    \\    const float3 mean = float3(0.48145466f, 0.4578275f, 0.40821073f);
    \\    const float3 processor_std = float3(0.26862954f, 0.2613026f, 0.2757771f);
    \\    const float3 scale = float3(0.26862954f, 0.26130258f, 0.27577711f);
    \\    const uint x = (row % p.gx) * patch, y = (row / p.gx) * patch;
    \\    for (uint i = lane; i < features; i += 128u) {
    \\        const uint px = x + i / 3u % patch, py = y + i / (3u * patch), c = i % 3u;
    \\        const float v = px < p.image_x && py < p.image_y ? float(rgb[(ulong(py) * p.image_x + px) * 3u + c]) : -1.0f;
    \\        const float normalized = float(bfloat((v / 255.0f - mean[c]) / processor_std[c]));
    \\        out[ulong(row) * features + i] = bfloat(2.0f * (normalized * scale[c] + mean[c]) - 1.0f);
    \\    }
    \\}
    \\
    \\inline float antfly_patch_lerp(float a, float b, float t) {
    \\    return t < 0.5f ? fma(a, 1.0f - t, b * t) : fma(b, t, a * (1.0f - t));
    \\}
    \\
    \\// native-program:entry antfly_patch_position_bf16
    \\kernel void antfly_patch_position_bf16(
    \\    device bfloat *out [[buffer(0)]], device const bfloat *patch [[buffer(1)]],
    \\    device const bfloat *pos [[buffer(2)]], device const bfloat *cls [[buffer(3)]],
    \\    device const bfloat *cls_pos [[buffer(4)]], constant PatchTransformerParams &p [[buffer(5)]],
    \\    uint row [[threadgroup_position_in_grid]], uint lane [[thread_index_in_threadgroup]]) {
    \\    const float x = row == 0u ? 0.0f : clamp(32.0f * (float((row - 1u) % p.gx) + 0.5f) / float(p.gx) - 0.5f, 0.0f, 31.0f);
    \\    const float y = row == 0u ? 0.0f : clamp(32.0f * (float((row - 1u) / p.gx) + 0.5f) / float(p.gy) - 0.5f, 0.0f, 31.0f);
    \\    const uint x0 = uint(x), x1 = min(x0 + 1u, 31u), y0 = uint(y), y1 = min(y0 + 1u, 31u);
    \\    for (uint i = lane; i < p.width; i += 128u) {
    \\        float v;
    \\        if (row == 0u) v = float(cls[i]) + float(cls_pos[i]);
    \\        else {
    \\            const float top = antfly_patch_lerp(float(pos[(y0 * 32u + x0) * p.width + i]), float(pos[(y0 * 32u + x1) * p.width + i]), x - float(x0));
    \\            const float bottom = antfly_patch_lerp(float(pos[(y1 * 32u + x0) * p.width + i]), float(pos[(y1 * 32u + x1) * p.width + i]), x - float(x0));
    \\            v = float(patch[ulong(row - 1u) * p.width + i]) + float(bfloat(antfly_patch_lerp(top, bottom, y - float(y0))));
    \\        }
    \\        out[ulong(row) * p.width + i] = bfloat(v);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_patch_rotary_bf16
    \\kernel void antfly_patch_rotary_bf16(
    \\    device bfloat *q [[buffer(0)]], device bfloat *k [[buffer(1)]],
    \\    constant PatchTransformerParams &p [[buffer(5)]],
    \\    uint row [[threadgroup_position_in_grid]], uint lane [[thread_index_in_threadgroup]]) {
    \\    if (row == 0u) return;
    \\    const uint x = (row - 1u) % p.gx + 1u, y = (row - 1u) / p.gx + 1u;
    \\    for (uint i = lane; i < p.width / 2u; i += 128u) {
    \\        const uint pair = i % 32u;
    \\        const float angle = float(pair < 16u ? x : y) * pow(10000.0f, -float(pair % 16u) / 16.0f);
    \\        const float sn = sin(angle), cs = cos(angle);
    \\        const ulong at = ulong(row) * p.width + i * 2u;
    \\        const float qe = float(q[at]), qo = float(q[at + 1u]), ke = float(k[at]), ko = float(k[at + 1u]);
    \\        q[at] = bfloat(fma(qe, cs, -qo * sn)); q[at + 1u] = bfloat(fma(qo, cs, qe * sn));
    \\        k[at] = bfloat(fma(ke, cs, -ko * sn)); k[at + 1u] = bfloat(fma(ko, cs, ke * sn));
    \\    }
    \\}
    \\
++ attention_entry ++
    \\// native-program:entry antfly_layer_scale_residual_bf16
    \\kernel void antfly_layer_scale_residual_bf16(
    \\    device bfloat *hidden [[buffer(0)]], device const bfloat *update [[buffer(1)]],
    \\    device const bfloat *gamma [[buffer(2)]], constant PatchTransformerParams &p [[buffer(5)]],
    \\    uint i [[thread_position_in_grid]]) {
    \\    if (i < p.rows * p.width)
    \\        hidden[i] = bfloat(float(hidden[i]) + float(bfloat(float(update[i]) * float(gamma[i % p.width]))));
    \\}
    \\
    \\inline float antfly_vision_erf(float x) {
    \\    const float a = abs(x), t = 1.0f / (1.0f + 0.3275911f * a);
    \\    const float poly = (((((1.061405429f * t - 1.453152027f) * t) + 1.421413741f) * t - 0.284496736f) * t + 0.254829592f) * t;
    \\    return copysign(1.0f - poly * exp(-a * a), x);
    \\}
    \\
    \\// native-program:entry antfly_erf_gelu_bf16
    \\kernel void antfly_erf_gelu_bf16(
    \\    device bfloat *values [[buffer(0)]], constant PatchTransformerParams &p [[buffer(5)]],
    \\    uint i [[thread_position_in_grid]]) {
    \\    if (i < p.rows * p.width) {
    \\        const float x = float(values[i]);
    \\        values[i] = bfloat(x * 0.5f * (1.0f + antfly_vision_erf(x * 0.7071067811865476f)));
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_merge_patch_rows_bf16
    \\kernel void antfly_merge_patch_rows_bf16(
    \\    device bfloat *out [[buffer(0)]], device const bfloat *hidden [[buffer(1)]],
    \\    constant PatchTransformerParams &p [[buffer(5)]],
    \\    uint row [[threadgroup_position_in_grid]], uint lane [[thread_index_in_threadgroup]]) {
    \\    const uint half_x = p.gx / 2u;
    \\    const uint first = 1u + 2u * (row / half_x) * p.gx + 2u * (row % half_x);
    \\    for (uint i = lane; i < p.width * 4u; i += 128u) {
    \\        const uint part = i / p.width;
    \\        out[ulong(row) * p.width * 4u + i] = hidden[ulong(first + (part / 2u) * p.gx + part % 2u) * p.width + i % p.width];
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_layer_norm_bf16
    \\kernel void antfly_layer_norm_bf16(
    \\    device bfloat *out [[buffer(0)]], device const bfloat *input [[buffer(1)]],
    \\    device const bfloat *gamma [[buffer(2)]], device const bfloat *beta [[buffer(3)]],
    \\    constant PatchTransformerParams &p [[buffer(5)]], uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]], uint warp [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]) {
    \\    threadgroup float sums[4];
    \\    threadgroup float mean, inv;
    \\    const ulong base = ulong(row) * p.width;
    \\    float sum = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) sum += float(input[base + i]);
    \\    sum = simd_sum(sum);
    \\    if (lane == 0u) sums[warp] = sum;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (tid == 0u) mean = ((sums[0] + sums[1]) + (sums[2] + sums[3])) / float(p.width);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    sum = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float v = float(input[base + i]) - mean;
    \\        sum = fma(v, v, sum);
    \\    }
    \\    sum = simd_sum(sum);
    \\    if (lane == 0u) sums[warp] = sum;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (tid == 0u) inv = rsqrt(((sums[0] + sums[1]) + (sums[2] + sums[3])) / float(p.width) + p.epsilon);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float centered = float(input[base + i]) - mean;
    \\        out[base + i] = bfloat(fma(float(gamma[i]), centered * inv, float(beta[i])));
    \\    }
    \\}
    \\
;

const std = @import("std");
const attention_ir = @import("attention.zig");
const attention_gpu = @import("attention_gpu.zig");

/// Full bidirectional attention over the BF16 Q, K and V matrices (rows x
/// width, one 64-wide head per 64 columns). Launch it with `attention_ir.launch`
/// and `attention_ir.Params{ .batch = 1, .tq = rows, .tk = rows, .heads =
/// width / 64, .ld_* = width, .scale = 0.125 }`. Operands round to F16 (the
/// query after scaling), scores, the online state and the accumulation stay
/// F32, and the output rounds once to BF16. Validated against the F64
/// reference; Q and K entries must stay inside the F16 range.
pub const attention: attention_ir.Attention = .{
    .name = "antfly_attention_simd_rows_d64_bf16",
    .head_dim = 64,
    .layout = .token_major,
    .schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 32, .warps = 8, .skew = 8, .accumulate = .simd_rows, .vector = 4 } },
    .storage = .{ .q = .bf16, .k = .bf16, .v = .bf16, .out = .bf16, .operand = .f16, .probabilities = .f16 },
    .mask = .{ .causal = .none },
    .scale = .{ .source = .param, .apply = .query },
    .softmax = .{ .finite_guard = true, .final = .reciprocal },
};

const attention_entry = "// native-program:entry " ++ attention.name ++ "\n" ++ attention_gpu.renderKernel(attention, .metal) ++ "\n";

test "patch transformer bf16 Metal source carries its eight stages in order" {
    const entries = [_][]const u8{
        "antfly_rgb_patch_rows_bf16",
        "antfly_patch_position_bf16",
        "antfly_patch_rotary_bf16",
        attention.name,
        "antfly_layer_scale_residual_bf16",
        "antfly_erf_gelu_bf16",
        "antfly_merge_patch_rows_bf16",
        "antfly_layer_norm_bf16",
    };
    var cursor: usize = 0;
    inline for (entries) |name| {
        const marker = "// native-program:entry " ++ name ++ "\n";
        cursor = (std.mem.indexOfPos(u8, metal_source, cursor, marker) orelse return error.MissingEntry) + marker.len;
        const kernel = "kernel void " ++ name ++ "(";
        cursor = (std.mem.indexOfPos(u8, metal_source, cursor, kernel) orelse return error.MissingKernel) + kernel.len;
    }
    try std.testing.expectEqual(entries.len, std.mem.count(u8, metal_source, "// native-program:entry "));
    try std.testing.expect(std.mem.startsWith(u8, metal_source, "// native-program:entry "));
    try std.testing.expect(std.mem.endsWith(u8, metal_source, "}\n"));
}

/// The CUDA standalone image of the same stages (`patch_transformer_bf16.ptx`,
/// CUDA 13.0, compute_80); tile codegen writes it to
/// `pkg/inference/src/ops/cuda/prototypes/patch_transformer_bf16.cu`. Its entries
/// keep their own names (`antfly_rgb_patches20_bf16`, ...) and the attention
/// stage is a WMMA kernel, `antfly_bidirectional_attention_d64_bf16`.
pub const cuda_source =
    \\#include <mma.h>
    \\#include <stdint.h>
    \\#include "../kernels/row_program.cuh"
    \\
    \\namespace {
    \\constexpr unsigned width = 1024, dim = 64, patch = 20;
    \\__device__ float f(__nv_bfloat16 x) { return __bfloat162float(x); }
    \\__device__ __nv_bfloat16 b(float x) { return __float2bfloat16_rn(x); }
    \\__device__ float interpolate(float a, float c, float t) {
    \\    return t < 0.5f ? __fmaf_rn(a, 1.0f - t, c * t) : __fmaf_rn(c, t, a * (1.0f - t));
    \\}
    \\}
    \\
    \\extern "C" __global__ void antfly_rgb_patches20_bf16(
    \\    __nv_bfloat16* out, const uint8_t* rgb, unsigned image_x, unsigned image_y, unsigned grid_x
    \\) {
    \\    constexpr unsigned features = patch * patch * 3;
    \\    constexpr float mean[3] = {0.48145466f, 0.4578275f, 0.40821073f};
    \\    constexpr float processor_std[3] = {0.26862954f, 0.2613026f, 0.2757771f};
    \\    constexpr float std[3] = {0.26862954f, 0.26130258f, 0.27577711f};
    \\    const unsigned x = (blockIdx.x % grid_x) * patch;
    \\    const unsigned y = (blockIdx.x / grid_x) * patch;
    \\    for (unsigned i = threadIdx.x; i < features; i += blockDim.x) {
    \\        const unsigned px = x + i / 3 % patch, py = y + i / (3 * patch), channel = i % 3;
    \\        const float value = px < image_x && py < image_y ? rgb[((size_t)py * image_x + px) * 3 + channel] : -1.0f;
    \\        const float normalized = f(b((value / 255.0f - mean[channel]) / processor_std[channel]));
    \\        out[(size_t)blockIdx.x * features + i] = b(2.0f * (normalized * std[channel] + mean[channel]) - 1.0f);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_patch_position_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* tokens, const __nv_bfloat16* positions,
    \\    const __nv_bfloat16* cls, const __nv_bfloat16* cls_pos, unsigned gx, unsigned gy
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const float x = row == 0 ? 0 : fmaxf(0, fminf(31, 32.0f * ((row - 1) % gx + 0.5f) / gx - 0.5f));
    \\    const float y = row == 0 ? 0 : fmaxf(0, fminf(31, 32.0f * ((row - 1) / gx + 0.5f) / gy - 0.5f));
    \\    const unsigned x0 = (unsigned)x, x1 = min(x0 + 1, 31u), y0 = (unsigned)y, y1 = min(y0 + 1, 31u);
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        float value;
    \\        if (row == 0) value = f(cls[i]) + f(cls_pos[i]);
    \\        else {
    \\            const float top = interpolate(f(positions[(y0 * 32 + x0) * width + i]), f(positions[(y0 * 32 + x1) * width + i]), x - x0);
    \\            const float bottom = interpolate(f(positions[(y1 * 32 + x0) * width + i]), f(positions[(y1 * 32 + x1) * width + i]), x - x0);
    \\            value = f(tokens[(size_t)(row - 1) * width + i]) + f(b(interpolate(top, bottom, y - y0)));
    \\        }
    \\        out[(size_t)row * width + i] = b(value);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_apply_patch_rotary_bf16(__nv_bfloat16* q, __nv_bfloat16* k, unsigned grid_x) {
    \\    const unsigned row = blockIdx.x;
    \\    if (row == 0) return;
    \\    const unsigned x = (row - 1) % grid_x + 1, y = (row - 1) / grid_x + 1;
    \\    for (unsigned i = threadIdx.x; i < width / 2; i += blockDim.x) {
    \\        const unsigned pair = i % (dim / 2);
    \\        const float angle = (pair < dim / 4 ? x : y) * powf(10000.0f, -(float)(pair % (dim / 4)) / (dim / 4));
    \\        float sin, cos;
    \\        sincosf(angle, &sin, &cos);
    \\        const size_t j = (size_t)row * width + 2 * i;
    \\        const float qe = f(q[j]), qo = f(q[j+1]), ke = f(k[j]), ko = f(k[j+1]);
    \\        q[j] = b(__fmaf_rn(qe, cos, -qo * sin)); q[j+1] = b(__fmaf_rn(qo, cos, qe * sin));
    \\        k[j] = b(__fmaf_rn(ke, cos, -ko * sin)); k[j+1] = b(__fmaf_rn(ko, cos, ke * sin));
    \\    }
    \\}
    \\
    \\// 64 queries of one head per 128-thread block, 16 per warp. Keys and values
    \\// arrive 32 at a time as F32 in shared memory. Each warp forms its 16x32
    \\// scores and adds its 16x64 share of probabilities times values on TF32
    \\// tensor cores (BF16 queries, keys and values are exact in TF32;
    \\// probabilities enter as a TF32 high part and remainder) with F32
    \\// accumulation. The online softmax gives each score row to a lane pair
    \\// (16 keys a lane). The output rows live in shared memory, where each block
    \\// rescales them before adding its values.
    \\extern "C" __global__ void __launch_bounds__(128) antfly_bidirectional_attention_d64_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k, const __nv_bfloat16* v, unsigned rows
    \\) {
    \\    using namespace nvcuda;
    \\    constexpr unsigned Rows = 64, Keys = 32;
    \\    __shared__ __align__(32) float keys[Keys * dim];
    \\    __shared__ __align__(32) float values[Keys * dim];
    \\    __shared__ __align__(32) float scores[Rows * Keys];
    \\    __shared__ __align__(32) float output[Rows * dim];
    \\    __shared__ float peaks[Rows], totals[Rows];
    \\    const unsigned head = blockIdx.y, first = blockIdx.x * Rows, warp = threadIdx.x / 32, lane = threadIdx.x % 32;
    \\    // Stage the block's queries, prescaled by 1/8 (exact), through `output`.
    \\    for (unsigned i = threadIdx.x; i < Rows * dim; i += blockDim.x) {
    \\        const unsigned row = first + i / dim;
    \\        output[i] = row < rows ? f(q[(size_t)row * width + head * dim + i % dim]) * 0.125f : 0.0f;
    \\    }
    \\    if (threadIdx.x < Rows) {
    \\        peaks[threadIdx.x] = -INFINITY;
    \\        totals[threadIdx.x] = 0;
    \\    }
    \\    __syncthreads();
    \\    wmma::fragment<wmma::matrix_a, 16, 16, 8, wmma::precision::tf32, wmma::row_major> query[dim / 8];
    \\    float* const own = output + warp * 16 * dim;
    \\    float* const own_scores = scores + warp * 16 * Keys;
    \\#pragma unroll
    \\    for (unsigned d = 0; d < dim / 8; ++d) {
    \\        wmma::load_matrix_sync(query[d], own + d * 8, dim);
    \\#pragma unroll
    \\        for (int e = 0; e < query[d].num_elements; ++e) query[d].x[e] = wmma::__float_to_tf32(query[d].x[e]);
    \\    }
    \\    __syncwarp();
    \\    for (unsigned i = lane; i < 16 * dim; i += 32) own[i] = 0;
    \\    // This lane's half of one score row.
    \\    const unsigned pair_row = lane / 2, half = lane % 2, row = warp * 16 + pair_row;
    \\    for (unsigned start = 0; start < rows; start += Keys) {
    \\        __syncthreads();
    \\        for (unsigned i = threadIdx.x; i < Keys * dim; i += blockDim.x) {
    \\            const unsigned key = start + i / dim;
    \\            const size_t from = (size_t)key * width + head * dim + i % dim;
    \\            keys[i] = key < rows ? f(k[from]) : 0.0f;
    \\            values[i] = key < rows ? f(v[from]) : 0.0f;
    \\        }
    \\        __syncthreads();
    \\#pragma unroll
    \\        for (unsigned n = 0; n < Keys; n += 16) {
    \\            wmma::fragment<wmma::accumulator, 16, 16, 8, float> score;
    \\            wmma::fill_fragment(score, 0.0f);
    \\#pragma unroll
    \\            for (unsigned d = 0; d < dim / 8; ++d) {
    \\                // Column-major keys from the row-major block are K transposed.
    \\                wmma::fragment<wmma::matrix_b, 16, 16, 8, wmma::precision::tf32, wmma::col_major> key;
    \\                wmma::load_matrix_sync(key, keys + n * dim + d * 8, dim);
    \\#pragma unroll
    \\                for (int e = 0; e < key.num_elements; ++e) key.x[e] = wmma::__float_to_tf32(key.x[e]);
    \\                wmma::mma_sync(score, query[d], key, score);
    \\            }
    \\            wmma::store_matrix_sync(own_scores + n, score, Keys, wmma::mem_row_major);
    \\        }
    \\        __syncwarp();
    \\        {
    \\            float* const line = own_scores + pair_row * Keys + half * 16;
    \\            float x[16], peak = -INFINITY;
    \\#pragma unroll
    \\            for (unsigned j = 0; j < 16; ++j) {
    \\                x[j] = start + half * 16 + j < rows ? line[j] : -INFINITY;
    \\                peak = fmaxf(peak, x[j]);
    \\            }
    \\            const float previous = peaks[row];
    \\            const float m = fmaxf(previous, fmaxf(peak, __shfl_xor_sync(0xffffffffu, peak, 1)));
    \\            const float alpha = __expf(previous - m);
    \\            float sum = 0;
    \\#pragma unroll
    \\            for (unsigned j = 0; j < 16; ++j) {
    \\                const float weight = __expf(x[j] - m);
    \\                line[j] = weight;
    \\                sum += weight;
    \\            }
    \\            sum += __shfl_xor_sync(0xffffffffu, sum, 1);
    \\            float* const result = own + pair_row * dim + half * 32;
    \\#pragma unroll
    \\            for (unsigned c = 0; c < 32; ++c) result[c] *= alpha;
    \\            __syncwarp();
    \\            if (half == 0) {
    \\                totals[row] = __fmaf_rn(alpha, totals[row], sum);
    \\                peaks[row] = m;
    \\            }
    \\        }
    \\        __syncwarp();
    \\#pragma unroll
    \\        for (unsigned n = 0; n < dim; n += 16) {
    \\            wmma::fragment<wmma::accumulator, 16, 16, 8, float> acc;
    \\            wmma::load_matrix_sync(acc, own + n, dim, wmma::mem_row_major);
    \\#pragma unroll
    \\            for (unsigned r = 0; r < Keys; r += 8) {
    \\                wmma::fragment<wmma::matrix_a, 16, 16, 8, wmma::precision::tf32, wmma::row_major> prob, rest;
    \\                wmma::fragment<wmma::matrix_b, 16, 16, 8, wmma::precision::tf32, wmma::row_major> value;
    \\                wmma::load_matrix_sync(prob, own_scores + r, Keys);
    \\                wmma::load_matrix_sync(value, values + r * dim + n, dim);
    \\                // Probabilities as a TF32 pair (high part, then the remainder).
    \\#pragma unroll
    \\                for (int e = 0; e < prob.num_elements; ++e) {
    \\                    const float high = wmma::__float_to_tf32(prob.x[e]);
    \\                    rest.x[e] = wmma::__float_to_tf32(prob.x[e] - high);
    \\                    prob.x[e] = high;
    \\                }
    \\#pragma unroll
    \\                for (int e = 0; e < value.num_elements; ++e) value.x[e] = wmma::__float_to_tf32(value.x[e]);
    \\                wmma::mma_sync(acc, prob, value, acc);
    \\                wmma::mma_sync(acc, rest, value, acc);
    \\            }
    \\            wmma::store_matrix_sync(own + n, acc, dim, wmma::mem_row_major);
    \\        }
    \\        __syncwarp();
    \\    }
    \\    for (unsigned i = lane; i < 16 * dim; i += 32) {
    \\        const unsigned out_row = first + warp * 16 + i / dim;
    \\        if (out_row < rows) out[(size_t)out_row * width + head * dim + i % dim] = b(own[i] / totals[warp * 16 + i / dim]);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_layer_scale_residual_bf16(
    \\    __nv_bfloat16* hidden, const __nv_bfloat16* update, const __nv_bfloat16* gamma, unsigned count
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < count) hidden[i] = b(f(hidden[i]) + f(b(f(update[i]) * f(gamma[i % width]))));
    \\}
    \\
    \\extern "C" __global__ void antfly_exact_gelu_bf16(__nv_bfloat16* input, unsigned count) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < count) {
    \\        const float x = f(input[i]);
    \\        input[i] = b(x * 0.5f * (1.0f + erff(x * 0.70710678118f)));
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_merge_2x2_patch_rows_bf16(__nv_bfloat16* out, const __nv_bfloat16* hidden, unsigned grid_x) {
    \\    const unsigned merged = blockIdx.x, half_width = grid_x / 2;
    \\    const unsigned top_left = 1 + 2 * (merged / half_width) * grid_x + 2 * (merged % half_width);
    \\    for (unsigned i = threadIdx.x; i < 4 * width; i += blockDim.x) {
    \\        const unsigned part = i / width;
    \\        out[(size_t)merged * 4 * width + i] = hidden[(size_t)(top_left + (part / 2) * grid_x + part % 2) * width + i % width];
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_patch_layer_norm_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* input,
    \\    const __nv_bfloat16* gamma, const __nv_bfloat16* beta, float eps
    \\) {
    \\    const size_t offset = (size_t)blockIdx.x * width;
    \\    __shared__ float partials[4], mean, inv;
    \\    float sum = 0;
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) sum += f(input[offset + i]);
    \\    float values[] = {sum};
    \\    float* const planes[] = {partials};
    \\    antfly_warp_block_statistics<false, 1, 4>(values, planes, [&](const float* total) { mean = total[0] / width; });
    \\    __syncthreads();
    \\    float square = 0;
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        const float centered = f(input[offset + i]) - mean;
    \\        square = __fmaf_rn(centered, centered, square);
    \\    }
    \\    values[0] = square;
    \\    antfly_warp_block_statistics<false, 1, 4>(values, planes, [&](const float* total) { inv = rsqrtf(total[0] / width + eps); });
    \\    __syncthreads();
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        const float centered = f(input[offset + i]) - mean;
    \\        out[offset + i] = b(__fmaf_rn(f(gamma[i]), centered * inv, f(beta[i])));
    \\    }
    \\}
    \\
;
