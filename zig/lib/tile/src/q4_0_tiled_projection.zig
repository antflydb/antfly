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

//! Q4_0 tiled matmul over Metal 4 tensor ops, for Metal
//! (`projection.q4_0_tiled_f16`).
//!
//! Two kernels. `antfly_f32_pack_f16_zero_tail` casts an F32 activation row
//! to F16 four values a thread, zero-filling past its element count.
//! `antfly_q4_0_tiled_projection_m32_n32_k32` multiplies those rows by a
//! Q4_0 matrix read in place: one SIMD group owns a 32x32 output tile and
//! walks the input 32 columns at a time, which is one Q4_0 block of each of
//! the tile's 32 weight rows. Each thread unpacks the elements it owns of
//! the right operand's cooperative tensor (the block's F16 scale times the
//! 4-bit value, rounded to F16) and `matmul2d` accumulates in F32, in input
//! order. No unpacked copy of the matrix exists outside the kernel's
//! registers.
//!
//! The library must be compiled for a macOS 26.2 deployment target or later.
//! MetalPerformancePrimitives gives input operands their own cooperative
//! layout only from 26.2; below it the calls compile, use the destination's
//! layout and read every other weight row as zero.

/// The Metal family (`projection.q4_0_tiled_f16`).
pub const metal_source =
    \\// native-program:entry antfly_f32_pack_f16_zero_tail
    \\kernel void antfly_f32_pack_f16_zero_tail(device const packed_float4 *x [[buffer(0)]],
    \\    device packed_half4 *packed [[buffer(1)]], constant uint &elements [[buffer(2)]],
    \\    uint i [[thread_position_in_grid]]) {
    \\    // Four values a thread; both lengths are multiples of four.
    \\    packed[i] = 4u * i < elements ? half4(float4(x[i])) : half4(0.0h);
    \\}
    \\
    \\// native-program:entry antfly_q4_0_tiled_projection_m32_n32_k32
    \\kernel void antfly_q4_0_tiled_projection_m32_n32_k32(device half *input [[buffer(0)]],
    \\    device const uchar *weights [[buffer(1)]], device float *output [[buffer(2)]],
    \\    constant uint3 &dims [[buffer(3)]], uint2 tile [[threadgroup_position_in_grid]]) {
    \\    constexpr uint side = 32;
    \\    constexpr auto schedule = matmul2d_descriptor(side, side, side, false, false, false,
    \\        matmul2d_descriptor::mode::multiply_accumulate);
    \\    matmul2d<schedule, execution_simdgroup> op;
    \\    using view = tensor<device half, dextents<int, 2>, tensor_inline>;
    \\    auto acc = op.template get_destination_cooperative_tensor<view, view, float>();
    \\    auto unpacked = op.template get_right_input_cooperative_tensor<half, half, float>();
    \\    for (ushort i = 0u; i < acc.get_capacity(); ++i) acc[i] = 0;
    \\    const uint column = tile.x * side, row = tile.y * side, width = dims.y, blocks = width / side;
    \\    for (uint block = 0; block < blocks; ++block) {
    \\        for (ushort i = 0u; i < unpacked.get_capacity(); ++i) {
    \\            if (!unpacked.is_valid_element(i)) continue;
    \\            const auto at = unpacked.get_multidimensional_index(i);
    \\            device const uchar *src = weights + ((column + uint(at[0])) * blocks + block) * 18u;
    \\            const float scale = float(*reinterpret_cast<device const half *>(src));
    \\            const uint j = uint(at[1]);
    \\            const uchar q = src[2u + (j & 15u)];
    \\            unpacked[i] = half(float(int(j < 16u ? (q & 15u) : (q >> 4u)) - 8) * scale);
    \\        }
    \\        view a(input + row * width + block * side, dextents<int, 2>(side, side), array<int, 2>{1, int(width)});
    \\        op.run(a, unpacked, acc);
    \\    }
    \\    for (ushort i = 0u; i < acc.get_capacity(); ++i) {
    \\        if (!acc.is_valid_element(i)) continue;
    \\        const auto at = acc.get_multidimensional_index(i);
    \\        const uint r = row + uint(at[1]);
    \\        if (r < dims.x) output[r * dims.z + column + uint(at[0])] = acc[i];
    \\    }
    \\}
    \\
;

const std = @import("std");

test "Q4_0 tiled projection carries both entries and no unpacked weight plane" {
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_f32_pack_f16_zero_tail") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_q4_0_tiled_projection_m32_n32_k32") != null);
    // The matrix is read as Q4_0 blocks; a kernel that writes an F16 copy of it
    // would bring back a second, larger weight plane.
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "device const uchar *weights") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "device half *packed") == null);
}
