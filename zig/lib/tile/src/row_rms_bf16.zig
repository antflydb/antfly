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

//! Row RMS normalization to BF16, for Metal (`normalization.row_rms_bf16`).
//!
//! One 128-thread workgroup reduces one row's sum of squares (F32 or BF16
//! input, or Q8_0 blocks decoded through their stored scale and a signed
//! byte), optionally gathered by `antfly_indexed_row_rms_to_bf16` through a
//! per-workgroup row id. Each output is `bfloat(x * rsqrt(mean(x^2) + eps) *
//! gamma)`. At hidden width 2304 with `ordered_rows` set, the published
//! reference's segmented reduction (`antfly_residual_row_sum_2304` and
//! `antfly_residual_mix_reduce`, both in `residual.zig`'s Metal source)
//! replaces the plain warp-strided one; both schedules share this file's
//! `antfly_row_rms_round` epilogue and scale/gamma arithmetic.

/// The Metal row RMS family (`normalization.row_rms_bf16`). Depends on
/// `antfly_residual_row_sum_2304` and `antfly_residual_mix_reduce`, which the
/// residual family's Metal source (`residual.zig`) defines earlier in the
/// same translation unit.
pub const metal_source =
    \\// native-program:entry antfly_row_rms_to_bf16
    \\struct RowRmsBf16Params { uint width, input_f32; float epsilon; uint ordered_rows; };
    \\
    \\inline float antfly_row_rms_input(device const uchar *source, ulong index, uint format) {
    \\    if (format == 2u) {
    \\        const device uchar *block = source + index / 32u * 34u;
    \\        return float(bfloat(float(*reinterpret_cast<device const half *>(block)) * float(as_type<char>(block[2u + index % 32u]))));
    \\    }
    \\    return format == 1u ? reinterpret_cast<device const float *>(source)[index]
    \\               : float(reinterpret_cast<device const bfloat *>(source)[index]);
    \\}
    \\
    \\inline void antfly_row_rms_round(
    \\    device const uchar *source, device const bfloat *gamma, device bfloat *output,
    \\    RowRmsBf16Params p, uint tid, threadgroup float *partial
    \\) {
    \\    if (p.ordered_rows && p.width == 2304u && p.input_f32 != 2u) {
    \\        const float sum = p.input_f32
    \\            ? antfly_residual_row_sum_2304<true>(reinterpret_cast<device const float *>(source), p.ordered_rows, tid, partial)
    \\            : antfly_residual_row_sum_2304<true>(reinterpret_cast<device const bfloat *>(source), p.ordered_rows, tid, partial);
    \\        const float scale = precise::divide(1.0f, precise::sqrt(precise::divide(sum, 2304.0f) + p.epsilon));
    \\        for (uint i = tid; i < p.width; i += 128u) {
    \\            const float value = antfly_row_rms_input(source, i, p.input_f32);
    \\            output[i] = bfloat((value * scale) * float(gamma[i]));
    \\        }
    \\        return;
    \\    }
    \\    float square = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float value = antfly_row_rms_input(source, i, p.input_f32);
    \\        square = fma(value, value, square);
    \\    }
    \\    const float scale = rsqrt(antfly_residual_mix_reduce(square, tid, partial) / float(p.width) + p.epsilon);
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float value = antfly_row_rms_input(source, i, p.input_f32);
    \\        output[i] = bfloat((value * scale) * float(gamma[i]));
    \\    }
    \\}
    \\
    \\kernel void antfly_row_rms_to_bf16(
    \\    device const uchar *source [[buffer(0)]],
    \\    device const bfloat *gamma [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant RowRmsBf16Params &p [[buffer(3)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float partial[36];
    \\    antfly_row_rms_round(source + base * (p.input_f32 ? 4u : 2u), gamma, output + base, p, tid, partial);
    \\}
    \\
    \\// native-program:entry antfly_indexed_row_rms_to_bf16
    \\struct IndexedRowRmsBf16Params { uint width; float epsilon; uint q8_0, ordered_rows, ids[512]; };
    \\
    \\kernel void antfly_indexed_row_rms_to_bf16(
    \\    device const uchar *source [[buffer(0)]],
    \\    device const bfloat *gamma [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant IndexedRowRmsBf16Params &p [[buffer(3)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const RowRmsBf16Params norm{p.width, p.q8_0 ? 2u : 0u, p.epsilon, p.ordered_rows};
    \\    const ulong first = ulong(p.ids[row]) * (p.q8_0 ? p.width / 32u * 34u : p.width * 2u);
    \\    threadgroup float partial[36];
    \\    antfly_row_rms_round(source + first, gamma, output + ulong(row) * p.width, norm, tid, partial);
    \\}
    \\
;

const std = @import("std");

test "row RMS bf16 Metal source carries both entries" {
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_row_rms_to_bf16") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_indexed_row_rms_to_bf16") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "antfly_residual_mix_reduce") != null);
}
