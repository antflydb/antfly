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

//! Two Q4_0 projections of one F32 input, four rows by 32 outputs per SIMD
//! group, in the summation order of the one-row scalar pair kernel.
//!
//! `antfly_q4_0_pair_linear` gives each thread one `(output, row)` and reads
//! the 32 input values of every block itself. Compiled with fast math, its
//! per-block loop runs as two chains: nibble bytes 0..7 and 8..15, each
//! fusing the low-nibble product and then the high-nibble product of a byte
//! into an unscaled sum (`sum = fma(nibble, x, sum)`). The chains then join
//! the running sum in that order, each fused with the block scale
//! (`acc = fma(sum, scale, acc)`). `q4_0_f32_ordered_pair_4x32` writes that
//! association out with explicit `fma`, so the precise library gives the
//! same bits and a host loop of `@mulAdd` reproduces them, and changes only
//! where the operands come from:
//!
//! - a SIMD group is 32 consecutive outputs of four consecutive rows;
//! - lane `L` loads input column `L` of the block for the four rows, and the
//!   group replays the columns in index order with `simd_shuffle`, one load
//!   per lane and block where the scalar kernel takes 32 per row;
//! - a thread decodes its output's nibbles once for four rows, as four
//!   packed loads per bank and block.
//!
//! Grid `(out_dim, ceil(rows / 4))` in threadgroups of `(32, 1)`, so
//! `out_dim` must be a multiple of 32 and the pipeline's execution width 32.
//! Rows past the end repeat the last row and are not stored. This text has
//! no entry markers: the Q4_0 simdgroup-matrix family splices it after its
//! own kernels.

/// The ordered Q4_0 pair kernel.
pub const metal_source =
    \\kernel void q4_0_f32_ordered_pair_4x32(
    \\    device const float *input [[buffer(0)]], device const uchar *weight_a [[buffer(1)]],
    \\    device const uchar *weight_b [[buffer(2)]], device float *output_a [[buffer(3)]],
    \\    device float *output_b [[buffer(4)]], constant antfly_metal_linear_params &p [[buffer(5)]],
    \\    uint2 tid [[thread_position_in_grid]], ushort lane [[thread_index_in_simdgroup]]) {
    \\    const uint o = tid.x, r = 4u * tid.y;
    \\    if (r >= p.rows) return;
    \\    const uint last = p.rows - 1u;
    \\    const device float *x0 = input + r * p.in_dim + lane;
    \\    const device float *x1 = input + min(r + 1u, last) * p.in_dim + lane;
    \\    const device float *x2 = input + min(r + 2u, last) * p.in_dim + lane;
    \\    const device float *x3 = input + min(r + 3u, last) * p.in_dim + lane;
    \\    float4 acc_a = 0.0f, acc_b = 0.0f;
    \\    for (uint b = 0; b < p.row_blocks; ++b) {
    \\        const uint off = (o * p.row_blocks + b) * 18u;
    \\        const float da = float(as_type<half>(ushort(ushort(weight_a[off]) | (ushort(weight_a[off + 1u]) << 8))));
    \\        const float db = float(as_type<half>(ushort(ushort(weight_b[off]) | (ushort(weight_b[off + 1u]) << 8))));
    \\        const float4 loaded(x0[b * 32u], x1[b * 32u], x2[b * 32u], x3[b * 32u]);
    \\        const device packed_uchar4 *na = (const device packed_uchar4 *)(weight_a + off + 2u);
    \\        const device packed_uchar4 *nb = (const device packed_uchar4 *)(weight_b + off + 2u);
    \\        #pragma clang loop unroll(full)
    \\        for (ushort chain = 0; chain < 2u; ++chain) {
    \\            float4 sum_a = 0.0f, sum_b = 0.0f;
    \\            #pragma clang loop unroll(full)
    \\            for (ushort j = 0; j < 2u; ++j) {
    \\                const uchar4 va = na[2u * chain + j], vb = nb[2u * chain + j];
    \\                #pragma clang loop unroll(full)
    \\                for (ushort u = 0; u < 4u; ++u) {
    \\                    const ushort i = ushort(8u * chain + 4u * j + u);
    \\                    const uchar qa = va[u], qb = vb[u];
    \\                    const float4 lo = simd_shuffle(loaded, i), hi = simd_shuffle(loaded, ushort(i + 16u));
    \\                    sum_a = fma(float4(float(int(qa & 15u) - 8)), lo, sum_a);
    \\                    sum_a = fma(float4(float(int(qa >> 4) - 8)), hi, sum_a);
    \\                    sum_b = fma(float4(float(int(qb & 15u) - 8)), lo, sum_b);
    \\                    sum_b = fma(float4(float(int(qb >> 4) - 8)), hi, sum_b);
    \\                }
    \\            }
    \\            acc_a = fma(sum_a, float4(da), acc_a);
    \\            acc_b = fma(sum_b, float4(db), acc_b);
    \\        }
    \\    }
    \\    #pragma clang loop unroll(full)
    \\    for (uint k = 0; k < 4u; ++k) {
    \\        if (r + k > last) break;
    \\        output_a[(r + k) * p.out_dim + o] = acc_a[k];
    \\        output_b[(r + k) * p.out_dim + o] = acc_b[k];
    \\    }
    \\}
    \\
;

const std = @import("std");

test "ordered Q4_0 pair Metal source keeps the two-chain association" {
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, "kernel void "));
    try std.testing.expect(std.mem.startsWith(u8, metal_source, "kernel void q4_0_f32_ordered_pair_4x32(\n"));
    try std.testing.expect(std.mem.endsWith(u8, metal_source, "}\n"));
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry") == null);
    // Low product before high product inside a chain, chains joined scaled.
    const low = std.mem.indexOf(u8, metal_source, "sum_a = fma(float4(float(int(qa & 15u) - 8)), lo, sum_a);") orelse return error.MissingLowProduct;
    const high = std.mem.indexOf(u8, metal_source, "sum_a = fma(float4(float(int(qa >> 4) - 8)), hi, sum_a);") orelse return error.MissingHighProduct;
    const join = std.mem.indexOf(u8, metal_source, "acc_a = fma(sum_a, float4(da), acc_a);") orelse return error.MissingJoin;
    try std.testing.expect(low < high and high < join);
    // Every product is fused: an unfused multiply would round twice.
    try std.testing.expectEqual(@as(usize, 6), std.mem.count(u8, metal_source, "fma("));
    try std.testing.expect(std.mem.indexOf(u8, metal_source, " * lo") == null and std.mem.indexOf(u8, metal_source, " * hi") == null);
}
