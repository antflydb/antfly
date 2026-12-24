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

const program = @import("../../native_program.zig");

const helpers =
    \\inline float4 antfly_dense_weight4(device const float *w) { return float4(*reinterpret_cast<device const packed_float4 *>(w)); }
    \\inline float4 antfly_dense_weight4(device const half *w) { return float4(half4(*reinterpret_cast<device const packed_half4 *>(w))); }
    \\inline float4 antfly_dense_weight4(device const ushort *w) { return as_type<float4>(uint4(ushort4(*reinterpret_cast<device const packed_ushort4 *>(w))) << 16u); }
    \\template<typename W, uint Rows> __attribute__((always_inline)) inline void antfly_dense_gemv(device const float *x, device const W *w, device const float *bias, device float *y, uint in_dim, uint out_dim, uint group, uint lane) {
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
    \\        if (lane == 0u && row < out_dim) y[row] = total + bias[row];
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
    \\
;

const entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const {{weight_type}} *weight [[buffer(1)]], device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_linear_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], uint group [[threadgroup_position_in_grid]]) {
    \\    antfly_dense_gemv<{{weight_type}}, 4u>(input, weight, bias, output, p.in_dim, p.out_dim, group, uint(lane));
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

pub const source_0 = program.metal(program.join(&.{
    helpers,
    program.render(entry, .{ .name = "antfly_apply_linear_gemv_rows4", .weight_type = "float" }),
    program.render(entry, .{ .name = "antfly_apply_linear_f16_gemv_rows4", .weight_type = "half" }),
    program.render(entry, .{ .name = "antfly_apply_linear_bf16_gemv_rows4", .weight_type = "ushort" }),
    program.render(split_entry, .{ .name = "antfly_apply_linear_gemv_rows4_split8", .weight_type = "float" }),
    program.render(split_entry, .{ .name = "antfly_apply_linear_f16_gemv_rows4_split8", .weight_type = "half" }),
    program.render(split_entry, .{ .name = "antfly_apply_linear_bf16_gemv_rows4_split8", .weight_type = "ushort" }),
}));
