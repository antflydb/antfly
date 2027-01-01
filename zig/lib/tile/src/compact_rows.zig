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

//! Compact token rows for CUDA (`rows.compact`): per-head RMS normalization
//! with split-half rotary at explicit positions over packed projection rows,
//! segment and masked means over token rows, and prefix truncation with L2
//! normalization. An encoder that keeps only its active tokens, items
//! contiguous, runs on these between its projections and attention and for
//! its pooled output. Two entries keep rows at two bytes between projections:
//! packed Q/K/V heads to F16 attention rows, a per-layer input gate with
//! its normalization, a BF16-only norm and a residual add with the norm after
//! it.
//!
//! Tile codegen writes this source into the regions of
//! `pkg/inference/src/ops/cuda/compact_rows.cu`; the PTX beside it is rebuilt
//! from that file (`nvcc -ptx -arch=compute_80`) and carries its SHA-256.
//! The first four entries are F32 in, F32 out.

const std = @import("std");

/// One region per export, in file order.
pub const cuda_source =
    \\// native-program:entry antfly_head_rms_rope_rows_f32_sg32
    \\
    \\// One 32-lane warp owns one (row, head) pair; four warps share a CTA.
    \\// The head's `dim` values start at column `start + (head / (heads /
    \\// source_heads)) * dim` of source row `src` in rows of `stride` values,
    \\// so a packed Q/K/V projection is read in place and grouped heads are
    \\// repeated. `gather` selects the source row and the rotary position:
    \\// 0, row `r` at position `r % sequence`; 1, row `ids[r]` at `ids[r] %
    \\// sequence`; 2, row `r` at position `ids[r]`. Each lane squares its
    \\// strided elements, the warp sums with an xor butterfly, and the row is
    \\// scaled by rsqrt(mean + eps), by `weight` when `weighted`, rotated
    \\// pairwise (`j`, `j + dim / 2`) at frequency theta^(-2j / dim) when
    \\// `rotate`, then multiplied by `scale`. Output rows are [rows * heads, dim].
    \\struct antfly_head_rows_params {
    \\    unsigned int rows, heads, source_heads, dim, stride, start, sequence, rotate, gather, weighted;
    \\    float eps, theta, scale;
    \\};
    \\
    \\extern "C" __global__ void __launch_bounds__(128) antfly_head_rms_rope_rows_f32_sg32(
    \\    const float* input, const float* weight, const int* ids, float* output, antfly_head_rows_params p) {
    \\    const unsigned int pair = blockIdx.x * 4u + (threadIdx.x >> 5);
    \\    const unsigned int lane = threadIdx.x & 31u;
    \\    if (pair >= p.rows * p.heads) return;
    \\    const unsigned int row = pair / p.heads, head = pair - row * p.heads;
    \\    const unsigned int src = p.gather == 1u ? (unsigned int)ids[row] : row;
    \\    const unsigned int position = p.gather == 2u ? (unsigned int)ids[row] : src % p.sequence;
    \\    const float* x = input + (size_t)src * p.stride + p.start + (size_t)(head / (p.heads / p.source_heads)) * p.dim;
    \\    float* out = output + (size_t)pair * p.dim;
    \\    float sum = 0.0f;
    \\    for (unsigned int d = lane; d < p.dim; d += 32u) sum += x[d] * x[d];
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    const float inv = rsqrtf(sum / float(p.dim) + p.eps);
    \\    const unsigned int half = p.dim / 2u;
    \\    for (unsigned int j = lane; j < half; j += 32u) {
    \\        float a = x[j] * inv, b = x[half + j] * inv;
    \\        if (p.weighted) {
    \\            a *= weight[j];
    \\            b *= weight[half + j];
    \\        }
    \\        if (p.rotate) {
    \\            const float freq = 1.0f / powf(p.theta, float(2u * j) / float(p.dim));
    \\            float s, c;
    \\            sincosf(float(position) * freq, &s, &c);
    \\            const float ra = a * c - b * s, rb = a * s + b * c;
    \\            a = ra;
    \\            b = rb;
    \\        }
    \\        out[j] = a * p.scale;
    \\        out[half + j] = b * p.scale;
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_segment_mean_rows_f32
    \\
    \\// The mean of each item's rows: item `i` owns rows [offsets[i],
    \\// offsets[i + 1]) of `width` values. One CTA per item; a thread sums a
    \\// column in row order and divides once. An empty item is zero.
    \\extern "C" __global__ void __launch_bounds__(256) antfly_segment_mean_rows_f32(
    \\    float* out, const float* input, const unsigned int* offsets, unsigned int items, unsigned int width) {
    \\    const unsigned int item = blockIdx.x;
    \\    if (item >= items) return;
    \\    const unsigned int first = offsets[item], end = offsets[item + 1u];
    \\    const float count = float(end - first);
    \\    for (unsigned int c = threadIdx.x; c < width; c += blockDim.x) {
    \\        float sum = 0.0f;
    \\        for (unsigned int r = first; r < end; ++r) sum += input[(size_t)r * width + c];
    \\        out[(size_t)item * width + c] = count > 0.0f ? sum / count : 0.0f;
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_masked_mean_rows_f32
    \\
    \\// The mean of each sequence's unmasked rows of `width` values (`mask`
    \\// null: every row). One CTA per sequence; a thread sums a column in row
    \\// order and divides once by the unmasked count. No unmasked row is zero.
    \\extern "C" __global__ void __launch_bounds__(256) antfly_masked_mean_rows_f32(
    \\    float* out, const float* input, const long long* mask, unsigned int batch, unsigned int sequence, unsigned int width) {
    \\    const unsigned int item = blockIdx.x;
    \\    if (item >= batch) return;
    \\    const size_t base = (size_t)item * sequence;
    \\    for (unsigned int c = threadIdx.x; c < width; c += blockDim.x) {
    \\        float sum = 0.0f, count = 0.0f;
    \\        for (unsigned int r = 0; r < sequence; ++r) {
    \\            if (mask && mask[base + r] == 0) continue;
    \\            sum += input[(base + r) * width + c];
    \\            count += 1.0f;
    \\        }
    \\        out[(size_t)item * width + c] = count > 0.0f ? sum / count : 0.0f;
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_rows_prefix_l2_f32
    \\
    \\// The first `dims` of each row's `width` values, divided by their L2 norm
    \\// when `normalize` (a zero row stays zero). One CTA of 256 threads per
    \\// row: strided squares, a warp butterfly, then the eight warp sums in
    \\// order from shared memory.
    \\extern "C" __global__ void __launch_bounds__(256) antfly_rows_prefix_l2_f32(
    \\    float* out, const float* input, unsigned int rows, unsigned int width, unsigned int dims, unsigned int normalize) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const float* x = input + (size_t)row * width;
    \\    __shared__ float warps[8];
    \\    __shared__ float scale;
    \\    float sum = 0.0f;
    \\    for (unsigned int c = threadIdx.x; c < dims; c += 256u) sum += x[c] * x[c];
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    if ((threadIdx.x & 31u) == 0u) warps[threadIdx.x >> 5] = sum;
    \\    __syncthreads();
    \\    if (threadIdx.x == 0u) {
    \\        float total = 0.0f;
    \\        for (unsigned int w = 0; w < 8u; ++w) total += warps[w];
    \\        scale = !normalize ? 1.0f : (total > 0.0f ? rsqrtf(total) : 0.0f);
    \\    }
    \\    __syncthreads();
    \\    for (unsigned int c = threadIdx.x; c < dims; c += 256u) out[(size_t)row * dims + c] = x[c] * scale;
    \\}
    \\
    \\// native-program:entry antfly_packed_qkv_rms_rope_rows_f16_sg32
    \\
    \\// Every head of packed Q/K/V projection rows in one pass, to the F16 rows
    \\// grouped flash attention reads. Source row `r` holds `heads` query heads,
    \\// then `kv_heads` key heads, then `kv_heads` value heads, `dim` values each
    \\// (F32, or BF16 when `bf16_input`). One 32-lane warp owns one (row, head)
    \\// slot, four warps a CTA, with the arithmetic of
    \\// `antfly_head_rms_rope_rows_f32_sg32` at scale 1: RMS-normalize, then for
    \\// query and key heads weight by `q_weight` or `k_weight` and rotate at
    \\// the row's position (`positions[r]` when `explicit_positions`, else
    \\// `r % sequence`); value heads are normalized only. Each value is rounded
    \\// to F16 once. The output is [rows * heads, dim] query rows, then
    \\// [rows * kv_heads, dim] key rows, then as many value rows.
    \\struct antfly_packed_qkv_params {
    \\    unsigned int rows, heads, kv_heads, dim, sequence, explicit_positions, bf16_input;
    \\    float eps, theta;
    \\};
    \\
    \\__device__ __forceinline__ float antfly_packed_qkv_value(const void* input, size_t index, bool bf16) {
    \\    if (!bf16) return static_cast<const float*>(input)[index];
    \\    const unsigned int bits = (unsigned int)static_cast<const unsigned short*>(input)[index] << 16;
    \\    return __uint_as_float(bits);
    \\}
    \\
    \\extern "C" __global__ void __launch_bounds__(128) antfly_packed_qkv_rms_rope_rows_f16_sg32(
    \\    const void* input, const float* q_weight, const float* k_weight, const int* positions, __half* output, antfly_packed_qkv_params p) {
    \\    const unsigned int slots = p.heads + 2u * p.kv_heads;
    \\    const unsigned int pair = blockIdx.x * 4u + (threadIdx.x >> 5);
    \\    const unsigned int lane = threadIdx.x & 31u;
    \\    if (pair >= p.rows * slots) return;
    \\    const unsigned int row = pair / slots, slot = pair - row * slots;
    \\    const bool query = slot < p.heads, value = slot >= p.heads + p.kv_heads;
    \\    const bool bf16 = p.bf16_input != 0u;
    \\    const unsigned int position = p.explicit_positions ? (unsigned int)positions[row] : row % p.sequence;
    \\    const size_t source = ((size_t)row * slots + slot) * p.dim;
    \\    const size_t query_values = (size_t)p.rows * p.heads * p.dim, key_values = (size_t)p.rows * p.kv_heads * p.dim;
    \\    __half* out = query ? output + ((size_t)row * p.heads + slot) * p.dim
    \\        : !value ? output + query_values + ((size_t)row * p.kv_heads + (slot - p.heads)) * p.dim
    \\        : output + query_values + key_values + ((size_t)row * p.kv_heads + (slot - p.heads - p.kv_heads)) * p.dim;
    \\    const float* weight = query ? q_weight : k_weight;
    \\    float sum = 0.0f;
    \\    for (unsigned int d = lane; d < p.dim; d += 32u) {
    \\        const float x = antfly_packed_qkv_value(input, source + d, bf16);
    \\        sum += x * x;
    \\    }
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    const float inv = rsqrtf(sum / float(p.dim) + p.eps);
    \\    const unsigned int half = p.dim / 2u;
    \\    for (unsigned int j = lane; j < half; j += 32u) {
    \\        float a = antfly_packed_qkv_value(input, source + j, bf16) * inv, b = antfly_packed_qkv_value(input, source + half + j, bf16) * inv;
    \\        if (!value) {
    \\            a *= weight[j];
    \\            b *= weight[half + j];
    \\            const float freq = 1.0f / powf(p.theta, float(2u * j) / float(p.dim));
    \\            float s, c;
    \\            sincosf(float(position) * freq, &s, &c);
    \\            const float ra = a * c - b * s, rb = a * s + b * c;
    \\            a = ra;
    \\            b = rb;
    \\        }
    \\        out[j] = __float2half_rn(a);
    \\        out[half + j] = __float2half_rn(b);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_scaled_rms_gelu_product_rows_bf16
    \\
    \\// A per-layer input gate: `gelu(gate) * (w * rmsNorm(scale * x))` per row
    \\// of `width` values, the normalization and the gated product in one pass.
    \\// `gate` and the output are BF16, `x` and `w` F32. One CTA of 256 threads
    \\// per row: strided squares of `scale * x`, a warp butterfly, then the
    \\// eight warp sums in order from shared memory. The tanh GELU of the gate
    \\// is rounded to BF16 before the product, as `antfly_bf16_gelu_product`.
    \\extern "C" __global__ void __launch_bounds__(256) antfly_scaled_rms_gelu_product_rows_bf16(
    \\    unsigned short* out, const unsigned short* gate, const float* input, const float* weight, unsigned int rows, unsigned int width, float scale, float eps) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const float* x = input + (size_t)row * width;
    \\    __shared__ float warps[8];
    \\    __shared__ float inv;
    \\    float sum = 0.0f;
    \\    for (unsigned int c = threadIdx.x; c < width; c += 256u) {
    \\        const float v = x[c] * scale;
    \\        sum += v * v;
    \\    }
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    if ((threadIdx.x & 31u) == 0u) warps[threadIdx.x >> 5] = sum;
    \\    __syncthreads();
    \\    if (threadIdx.x == 0u) {
    \\        float total = 0.0f;
    \\        for (unsigned int w = 0; w < 8u; ++w) total += warps[w];
    \\        inv = rsqrtf(total / float(width) + eps);
    \\    }
    \\    __syncthreads();
    \\    for (unsigned int c = threadIdx.x; c < width; c += 256u) {
    \\        const size_t i = (size_t)row * width + c;
    \\        const float g0 = __bfloat162float(__ushort_as_bfloat16(gate[i]));
    \\        float g = 0.5f * g0 * (1.0f + tanhf(0.7978845608028654f * (g0 + 0.044715f * g0 * g0 * g0)));
    \\        g = __bfloat162float(__float2bfloat16_rn(g));
    \\        const float normalized = x[c] * scale * inv * weight[c];
    \\        out[i] = __bfloat16_as_ushort(__float2bfloat16_rn(g * normalized));
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_rms_norm_rows_bf16
    \\
    \\// `w * rmsNorm(x)` per row of `width` F32 values, written once as BF16
    \\// for a projection that reads it next and nothing else. One CTA of 256
    \\// threads per row: strided squares, a warp butterfly, then the eight warp
    \\// sums in order from shared memory.
    \\extern "C" __global__ void __launch_bounds__(256) antfly_rms_norm_rows_bf16(
    \\    unsigned short* out, const float* input, const float* weight, unsigned int rows, unsigned int width, float eps) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const float* x = input + (size_t)row * width;
    \\    __shared__ float warps[8];
    \\    __shared__ float inv;
    \\    float sum = 0.0f;
    \\    for (unsigned int c = threadIdx.x; c < width; c += 256u) sum += x[c] * x[c];
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    if ((threadIdx.x & 31u) == 0u) warps[threadIdx.x >> 5] = sum;
    \\    __syncthreads();
    \\    if (threadIdx.x == 0u) {
    \\        float total = 0.0f;
    \\        for (unsigned int w = 0; w < 8u; ++w) total += warps[w];
    \\        inv = rsqrtf(total / float(width) + eps);
    \\    }
    \\    __syncthreads();
    \\    for (unsigned int c = threadIdx.x; c < width; c += 256u)
    \\        out[(size_t)row * width + c] = __bfloat16_as_ushort(__float2bfloat16_rn(x[c] * inv * weight[c]));
    \\}
    \\
    \\// native-program:entry antfly_residual_rms_norm_pair_rows_f32_bf16
    \\
    \\// A residual add and the norm that follows it in one pass, per row of
    \\// `width` F32 values: `r = x + w1 * rmsNorm(y)` written as F32, then
    \\// `w2 * rmsNorm(r)` written as BF16 for the projection that reads it
    \\// next. One CTA of 256 threads per row; each reduction is strided
    \\// squares, a warp butterfly and the eight warp sums in order. The row's
    \\// `r` is reread from the F32 output after a barrier.
    \\extern "C" __global__ void __launch_bounds__(256) antfly_residual_rms_norm_pair_rows_f32_bf16(
    \\    float* residual, unsigned short* out, const float* input, const float* added, const float* first_weight, const float* second_weight,
    \\    unsigned int rows, unsigned int width, float eps) {
    \\    const unsigned int row = blockIdx.x;
    \\    if (row >= rows) return;
    \\    const size_t base = (size_t)row * width;
    \\    __shared__ float warps[8];
    \\    __shared__ float inv;
    \\    float sum = 0.0f;
    \\    for (unsigned int c = threadIdx.x; c < width; c += 256u) sum += added[base + c] * added[base + c];
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    if ((threadIdx.x & 31u) == 0u) warps[threadIdx.x >> 5] = sum;
    \\    __syncthreads();
    \\    if (threadIdx.x == 0u) {
    \\        float total = 0.0f;
    \\        for (unsigned int w = 0; w < 8u; ++w) total += warps[w];
    \\        inv = rsqrtf(total / float(width) + eps);
    \\    }
    \\    __syncthreads();
    \\    const float first = inv;
    \\    sum = 0.0f;
    \\    for (unsigned int c = threadIdx.x; c < width; c += 256u) {
    \\        const float r = input[base + c] + added[base + c] * first * first_weight[c];
    \\        residual[base + c] = r;
    \\        sum += r * r;
    \\    }
    \\    for (unsigned int offset = 16u; offset > 0u; offset >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, offset);
    \\    __syncthreads();
    \\    if ((threadIdx.x & 31u) == 0u) warps[threadIdx.x >> 5] = sum;
    \\    __syncthreads();
    \\    if (threadIdx.x == 0u) {
    \\        float total = 0.0f;
    \\        for (unsigned int w = 0; w < 8u; ++w) total += warps[w];
    \\        inv = rsqrtf(total / float(width) + eps);
    \\    }
    \\    __syncthreads();
    \\    for (unsigned int c = threadIdx.x; c < width; c += 256u)
    \\        out[base + c] = __bfloat16_as_ushort(__float2bfloat16_rn(residual[base + c] * inv * second_weight[c]));
    \\}
    \\
;

/// The head preparation in f64: RMS-normalize, weight, rotate, scale.
pub fn referenceHead(input: []const f32, weight: ?[]const f32, rotate: bool, theta: f64, position: f64, scale: f64, eps: f64, out: []f64) void {
    var sq: f64 = 0;
    for (input) |x| sq += @as(f64, x) * x;
    const inv = 1.0 / @sqrt(sq / @as(f64, @floatFromInt(input.len)) + eps);
    const half = input.len / 2;
    for (0..half) |j| {
        var a: f64 = input[j] * inv;
        var b: f64 = input[half + j] * inv;
        if (weight) |w| {
            a *= w[j];
            b *= w[half + j];
        }
        if (rotate) {
            const freq = 1.0 / std.math.pow(f64, theta, @as(f64, @floatFromInt(2 * j)) / @as(f64, @floatFromInt(input.len)));
            const angle = position * freq;
            const ra = a * @cos(angle) - b * @sin(angle);
            b = a * @sin(angle) + b * @cos(angle);
            a = ra;
        }
        out[j] = a * scale;
        out[half + j] = b * scale;
    }
}

test "compact rows export eight entries with their launch bounds" {
    const names = [_][]const u8{ "antfly_head_rms_rope_rows_f32_sg32", "antfly_segment_mean_rows_f32", "antfly_masked_mean_rows_f32", "antfly_rows_prefix_l2_f32", "antfly_packed_qkv_rms_rope_rows_f16_sg32", "antfly_scaled_rms_gelu_product_rows_bf16", "antfly_rms_norm_rows_bf16", "antfly_residual_rms_norm_pair_rows_f32_bf16" };
    var cursor: usize = 0;
    for (names) |name| {
        cursor = (std.mem.indexOfPos(u8, cuda_source, cursor, "// native-program:entry ") orelse return error.MissingEntry) + "// native-program:entry ".len;
        try std.testing.expect(std.mem.startsWith(u8, cuda_source[cursor..], name));
    }
    try std.testing.expectEqual(names.len, std.mem.count(u8, cuda_source, "// native-program:entry "));
}

test "compact rows reference head rotates only when asked" {
    const input = [_]f32{ 1, 2, 3, 4 };
    var plain: [4]f64 = undefined;
    referenceHead(&input, null, false, 10000, 3, 1, 1e-6, &plain);
    const inv = 1.0 / @sqrt((1.0 + 4.0 + 9.0 + 16.0) / 4.0 + 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 2) * inv, plain[1], 1e-12);
    var rotated: [4]f64 = undefined;
    referenceHead(&input, null, true, 10000, 0, 1, 1e-6, &rotated);
    try std.testing.expectApproxEqAbs(plain[0], rotated[0], 1e-12);
}
