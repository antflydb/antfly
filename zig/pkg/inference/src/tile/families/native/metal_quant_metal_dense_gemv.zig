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

//! Single-row dense projection for any input width: one SIMD group computes
//! four outputs, each lane owning every 32nd four-wide input chunk and reusing
//! it across the four weight rows. The lanes join with `simd_sum`, so the
//! summation order differs from the serial and tree row kernels.
//!
//! The activation entry applies the elementwise activation kernel's
//! arithmetic (`antfly_apply_activation_scalar`) to each biased sum in the
//! store, so a projection and the activation that only consumes it are one
//! dispatch with the same sums.

const program = @import("../../native_program.zig");

const helpers =
    \\inline float4 antfly_dense_weight4(device const float *w) { return float4(*reinterpret_cast<device const packed_float4 *>(w)); }
    \\inline float4 antfly_dense_weight4(device const half *w) { return float4(half4(*reinterpret_cast<device const packed_half4 *>(w))); }
    \\inline float4 antfly_dense_weight4(device const ushort *w) { return as_type<float4>(uint4(ushort4(*reinterpret_cast<device const packed_ushort4 *>(w))) << 16u); }
    \\template<typename W, uint Rows, bool Activation = false> __attribute__((always_inline)) inline void antfly_dense_gemv(device const float *x, device const W *w, device const float *bias, device float *y, uint in_dim, uint out_dim, uint group, uint lane, uint activation_kind = 0u) {
    \\    float4 acc[Rows];
    \\    for (uint r = 0u; r < Rows; ++r) acc[r] = float4(0.0f);
    \\    const uint first = group * Rows;
    \\    const uint whole = in_dim & ~3u;
    \\    for (uint i = lane * 4u; i < whole; i += 128u) {
    \\        const float4 v = float4(*reinterpret_cast<device const packed_float4 *>(x + i));
    \\        for (uint r = 0u; r < Rows; ++r) {
    \\            const uint row = min(first + r, out_dim - 1u);
    \\            acc[r] += v * antfly_dense_weight4(w + row * in_dim + i);
    \\        }
    \\    }
    \\    if (whole + lane < in_dim) {
    \\        const float v = x[whole + lane];
    \\        for (uint r = 0u; r < Rows; ++r) {
    \\            const uint row = min(first + r, out_dim - 1u);
    \\            acc[r].x += v * antfly_dense_weight(w[row * in_dim + whole + lane]);
    \\        }
    \\    }
    \\    for (uint r = 0u; r < Rows; ++r) {
    \\        const uint row = first + r;
    \\        const float total = simd_sum(dot(acc[r], float4(1.0f)));
    \\        if (lane == 0u && row < out_dim) y[row] = Activation ? antfly_apply_activation_scalar(total + bias[row], activation_kind) : total + bias[row];
    \\    }
    \\}
    \\// Split-K form for few outputs over long rows: Splits SIMD groups share
    \\// the four outputs, group s taking every Splits-th 128-wide input chunk
    \\// from chunk s; the groups' sums join in group order. In widths a
    \\// multiple of four.
    \\template<typename W, uint Rows, uint Splits> __attribute__((always_inline)) inline void antfly_dense_gemv_split(device const float *x, device const W *w, device const float *bias, device float *y, uint in_dim, uint out_dim, uint group, uint lane, uint split, threadgroup float *partials) {
    \\    float4 acc[Rows];
    \\    for (uint r = 0u; r < Rows; ++r) acc[r] = float4(0.0f);
    \\    const uint first = group * Rows;
    \\    for (uint i = (split * 32u + lane) * 4u; i < in_dim; i += 128u * Splits) {
    \\        const float4 v = float4(*reinterpret_cast<device const packed_float4 *>(x + i));
    \\        for (uint r = 0u; r < Rows; ++r) {
    \\            const uint row = min(first + r, out_dim - 1u);
    \\            acc[r] += v * antfly_dense_weight4(w + row * in_dim + i);
    \\        }
    \\    }
    \\    for (uint r = 0u; r < Rows; ++r) {
    \\        const float total = simd_sum(dot(acc[r], float4(1.0f)));
    \\        if (lane == 0u) partials[split * Rows + r] = total;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (split == 0u && lane < Rows && first + lane < out_dim) {
    \\        float total = 0.0f;
    \\        for (uint s = 0u; s < Splits; ++s) total += partials[s * Rows + lane];
    \\        y[first + lane] = total + bias[first + lane];
    \\    }
    \\}
    \\// Batched form for a few input rows (a decoder prompt): each SIMD group
    \\// still owns four outputs, and every weight chunk it loads serves up to
    \\// Batch input rows, so the weights are read once per Batch rows instead
    \\// of once per row. Each row keeps the single-row schedule above (the
    \\// same lane chunks, tail and `simd_sum`), so a row's result is the bits
    \\// the one-row kernel gives it. Grid: (ceil(out / Rows), ceil(rows / Batch)).
    \\template<typename W, uint Rows, uint Batch> __attribute__((always_inline)) inline void antfly_dense_gemv_batch(device const float *x, device const W *w, device const float *bias, device float *y, uint rows, uint in_dim, uint out_dim, uint group, uint batch, uint lane) {
    \\    float4 acc[Batch][Rows];
    \\    for (uint b = 0u; b < Batch; ++b) for (uint r = 0u; r < Rows; ++r) acc[b][r] = float4(0.0f);
    \\    const uint first = group * Rows;
    \\    const uint row0 = batch * Batch;
    \\    const uint live = min(Batch, rows - row0);
    \\    const uint whole = in_dim & ~3u;
    \\    for (uint i = lane * 4u; i < whole; i += 128u) {
    \\        float4 wv[Rows];
    \\        for (uint r = 0u; r < Rows; ++r) wv[r] = antfly_dense_weight4(w + min(first + r, out_dim - 1u) * in_dim + i);
    \\        for (uint b = 0u; b < Batch; ++b) {
    \\            if (b >= live) break;
    \\            const float4 v = float4(*reinterpret_cast<device const packed_float4 *>(x + (row0 + b) * in_dim + i));
    \\            for (uint r = 0u; r < Rows; ++r) acc[b][r] += v * wv[r];
    \\        }
    \\    }
    \\    if (whole + lane < in_dim) {
    \\        for (uint b = 0u; b < Batch; ++b) {
    \\            if (b >= live) break;
    \\            const float v = x[(row0 + b) * in_dim + whole + lane];
    \\            for (uint r = 0u; r < Rows; ++r) acc[b][r].x += v * antfly_dense_weight(w[min(first + r, out_dim - 1u) * in_dim + whole + lane]);
    \\        }
    \\    }
    \\    for (uint b = 0u; b < Batch; ++b) {
    \\        if (b >= live) break;
    \\        for (uint r = 0u; r < Rows; ++r) {
    \\            const uint col = first + r;
    \\            const float total = simd_sum(dot(acc[b][r], float4(1.0f)));
    \\            if (lane == 0u && col < out_dim) y[(row0 + b) * out_dim + col] = total + bias[col];
    \\        }
    \\    }
    \\}
    \\
;

const entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const {{weight_type}} *weight [[buffer(1)]], device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_linear_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], uint group [[threadgroup_position_in_grid]]) {
    \\    antfly_dense_gemv<{{weight_type}}, 4u>(input, weight, bias, output, p.in_dim, p.out_dim, group, uint(lane));
    \\}
    \\
;

const activation_entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const {{weight_type}} *weight [[buffer(1)]], device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_linear_params &p [[buffer(4)]], constant uint &activation_kind [[buffer(5)]], ushort lane [[thread_index_in_simdgroup]], uint group [[threadgroup_position_in_grid]]) {
    \\    antfly_dense_gemv<{{weight_type}}, 4u, true>(input, weight, bias, output, p.in_dim, p.out_dim, group, uint(lane), activation_kind);
    \\}
    \\
;

const split_entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const {{weight_type}} *weight [[buffer(1)]], device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_linear_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], ushort split [[simdgroup_index_in_threadgroup]], uint group [[threadgroup_position_in_grid]]) {
    \\    threadgroup float partials[32];
    \\    antfly_dense_gemv_split<{{weight_type}}, 4u, 8u>(input, weight, bias, output, p.in_dim, p.out_dim, group, uint(lane), uint(split), partials);
    \\}
    \\
;

const batch_entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const {{weight_type}} *weight [[buffer(1)]], device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_linear_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], uint2 group [[threadgroup_position_in_grid]]) {
    \\    antfly_dense_gemv_batch<{{weight_type}}, 4u, 4u>(input, weight, bias, output, p.rows, p.in_dim, p.out_dim, group.x, group.y, uint(lane));
    \\}
    \\
;

// Up to eight input rows per weight read: a transducer's joint head over
// several windows' rows reads its weights once.
const batch8_entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const {{weight_type}} *weight [[buffer(1)]], device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_linear_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], uint2 group [[threadgroup_position_in_grid]]) {
    \\    antfly_dense_gemv_batch<{{weight_type}}, 4u, 8u>(input, weight, bias, output, p.rows, p.in_dim, p.out_dim, group.x, group.y, uint(lane));
    \\}
    \\
;

pub const source_0 = program.metal(program.join(&.{
    helpers,
    program.render(entry, .{ .name = "antfly_apply_linear_gemv_rows4", .weight_type = "float" }),
    program.render(entry, .{ .name = "antfly_apply_linear_f16_gemv_rows4", .weight_type = "half" }),
    program.render(entry, .{ .name = "antfly_apply_linear_bf16_gemv_rows4", .weight_type = "ushort" }),
    program.render(split_entry, .{ .name = "antfly_apply_linear_gemv_rows4_split8", .weight_type = "float" }),
    program.render(split_entry, .{ .name = "antfly_apply_linear_f16_gemv_rows4_split8", .weight_type = "half" }),
    program.render(split_entry, .{ .name = "antfly_apply_linear_bf16_gemv_rows4_split8", .weight_type = "ushort" }),
    program.render(batch_entry, .{ .name = "antfly_apply_linear_gemv_rows4_batch4", .weight_type = "float" }),
    program.render(batch_entry, .{ .name = "antfly_apply_linear_f16_gemv_rows4_batch4", .weight_type = "half" }),
    program.render(batch_entry, .{ .name = "antfly_apply_linear_bf16_gemv_rows4_batch4", .weight_type = "ushort" }),
    program.render(activation_entry, .{ .name = "antfly_apply_linear_f16_gemv_rows4_activation", .weight_type = "half" }),
    program.render(batch8_entry, .{ .name = "antfly_apply_linear_gemv_rows4_batch8", .weight_type = "float" }),
}));
