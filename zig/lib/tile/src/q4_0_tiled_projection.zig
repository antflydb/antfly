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

//! Q4_0 unpack-to-F16 plus tiled F16 matmul, for Metal
//! (`projection.q4_0_tiled_f16`).
//!
//! Three kernels: `antfly_q4_0_pack_f16_n64` unpacks a Q4_0 matrix's values
//! (scaled by each block's F16 scale) into an N64-tiled F16 layout;
//! `antfly_f32_pack_f16_zero_tail` casts an F32 activation row to F16 four
//! values a thread, zero-filling past its element count; `antfly_f16_tiled_projection_m64_n64_k64`
//! runs the 64x64x64-tiled F16 matmul over Metal 4's cooperative
//! `matmul2d` tensor op, four SIMD groups per threadgroup, accumulating in
//! F32 and storing through threadgroup scratch.

/// The Metal family (`projection.q4_0_tiled_f16`).
pub const metal_source =
    \\// native-program:entry antfly_q4_0_pack_f16_n64
    \\kernel void antfly_q4_0_pack_f16_n64(device const uchar *weights [[buffer(0)]],
    \\    device half *packed [[buffer(1)]], constant uint2 &dims [[buffer(2)]],
    \\    uint block [[thread_position_in_grid]]) {
    \\    const uint width = dims.x, blocks = width / 32u, row = block / blocks;
    \\    if (row >= dims.y) return;
    \\    device const uchar *src = weights + block * 18u;
    \\    const float scale = float(*reinterpret_cast<device const half *>(src));
    \\    const uint offset = (row / 64u) * 64u * width + (row % 64u) + (block % blocks) * 32u * 64u;
    \\    for (uint j = 0; j < 16u; ++j) {
    \\        const uchar q = src[2u + j];
    \\        packed[offset + j * 64u] = half(float(int(q & 15u) - 8) * scale);
    \\        packed[offset + (j + 16u) * 64u] = half(float(int(q >> 4u) - 8) * scale);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_f32_pack_f16_zero_tail
    \\kernel void antfly_f32_pack_f16_zero_tail(device const packed_float4 *x [[buffer(0)]],
    \\    device packed_half4 *packed [[buffer(1)]], constant uint &elements [[buffer(2)]],
    \\    uint i [[thread_position_in_grid]]) {
    \\    // Four values a thread; both lengths are multiples of four.
    \\    packed[i] = 4u * i < elements ? half4(float4(x[i])) : half4(0.0h);
    \\}
    \\
    \\// native-program:entry antfly_f16_tiled_projection_m64_n64_k64
    \\kernel void antfly_f16_tiled_projection_m64_n64_k64(device half *input [[buffer(0)]],
    \\    device half *weights [[buffer(1)]], device float *output [[buffer(2)]],
    \\    constant uint3 &dims [[buffer(3)]], threadgroup float *scratch [[threadgroup(0)]],
    \\    ushort tid [[thread_index_in_threadgroup]], uint2 tile [[threadgroup_position_in_grid]]) {
    \\    constexpr uint side = 64;
    \\    constexpr auto schedule = matmul2d_descriptor(side, side, side, false, false, false,
    \\        matmul2d_descriptor::mode::multiply_accumulate);
    \\    matmul2d<schedule, execution_simdgroups<4>> op;
    \\    using view = tensor<device half, dextents<int, 2>, tensor_inline>;
    \\    auto acc = op.template get_destination_cooperative_tensor<view, view, float>();
    \\    for (ushort i = 0u; i < acc.get_capacity(); ++i) acc[i] = 0;
    \\    const uint column = tile.x * side, row = tile.y * side, width = dims.y;
    \\    for (uint k = 0; k < width; k += side) {
    \\        view a(input + row * width + k, dextents<int, 2>(side, side), array<int, 2>{1, int(width)});
    \\        view b(weights + column * width + k * side, dextents<int, 2>(side, side), array<int, 2>{1, int(side)});
    \\        op.run(a, b, acc);
    \\    }
    \\    tensor<threadgroup float, dextents<int, 2>, tensor_inline> result(scratch, dextents<int, 2>(side, side));
    \\    acc.store(result);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint i = tid; i < side * side; i += 128u) {
    \\        const uint r = row + i / side;
    \\        if (r < dims.x) output[r * dims.z + column + i % side] = scratch[i];
    \\    }
    \\}
    \\
;

const std = @import("std");

test "Q4_0 tiled F16 projection carries all three entries" {
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_q4_0_pack_f16_n64") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_f32_pack_f16_zero_tail") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_f16_tiled_projection_m64_n64_k64") != null);
}
