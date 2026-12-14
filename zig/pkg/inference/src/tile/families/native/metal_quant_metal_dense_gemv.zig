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
    \\
;

const entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const {{weight_type}} *weight [[buffer(1)]], device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_linear_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], uint group [[threadgroup_position_in_grid]]) {
    \\    antfly_dense_gemv<{{weight_type}}, 4u>(input, weight, bias, output, p.in_dim, p.out_dim, group, uint(lane));
    \\}
    \\
;

pub const source_0 = program.metal(program.join(&.{
    helpers,
    program.render(entry, .{ .name = "antfly_apply_linear_gemv_rows4", .weight_type = "float" }),
    program.render(entry, .{ .name = "antfly_apply_linear_f16_gemv_rows4", .weight_type = "half" }),
    program.render(entry, .{ .name = "antfly_apply_linear_bf16_gemv_rows4", .weight_type = "ushort" }),
}));
