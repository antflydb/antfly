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

//! Grouped and routed Q4_0 projections over a plane table, for Metal.
//!
//! A launch covers several independent projections ("planes") in one grid.
//! Each `q4_0_grouped_plane` names a run of rows, the weight bank (`expert`)
//! they multiply and the linear shape; `tiles[group.y]` maps a threadgroup
//! row to `(plane, row tile)`, so planes of different heights pack into one
//! dispatch. The kernels are thin shells over the aligned Q4_0 simdgroup
//! matrix program (`antfly_q4_0_matrix_aligned_impl`, defined earlier in
//! the same translation unit), selecting its tile mode:
//!
//! | kernels | rows x columns per threadgroup |
//! |---------|--------------------------------|
//! | `q4_0_{f32,f16}_{grouped,routed}_projection_32x64` | 32 x 64, ragged row tail when the plane height is not a multiple of 32 |
//! | `q4_0_f32_{grouped,routed}_projection_64x64` | 64 x 64, each packed weight tile shared by eight SIMD groups |
//! | `q4_0_f32_{grouped,routed}_projection_16x64` | 16 x 64 |
//! | `q4_0_f32_{routed,dense}_pair_32x64` | 32 x 64 for two weight banks at once; the dense pair takes one linear shape instead of the plane table |
//! | `q4_0_f32_dense_pair_f32_tile_32x64` | the dense pair with F32 weight and input tiles |
//!
//! Grouped kernels read plane rows contiguously from `first_row`. Routed
//! kernels gather each input row through `route_rows` instead. The F16
//! variants take activations already rounded by `pack_f32_rows_f16`, so two
//! projections of one input reuse the same rounded elements.
//!
//! The pair kernels (`q4_0_pair_project`) decode both banks' blocks, stage
//! one F16 input tile, and accumulate two independent F32 sums per SIMD
//! group, storing each through `store_q4_projection_tile` (direct for a
//! full 32-row tile, through threadgroup scratch otherwise).
//!
//! `q4_0_f32_dense_pair_f32_tile_32x64` is the same schedule with both
//! operands staged as F32: the activations are not rounded, and a weight is
//! its 4-bit value times the block's F16 scale, which F32 holds exactly. Its
//! sums are those of the one-row Q4_0 pair up to F32 summation order.
//!
//! This text has no entry markers: the Q4_0 simdgroup-matrix family splices
//! it after its own kernels, followed by the route directory rendered by
//! `quant_matmul.routeDirectoryMetalSource`.

/// The grouped and routed Q4_0 projection kernels.
pub const metal_source =
    \\struct q4_0_grouped_plane {
    \\    antfly_metal_linear_params linear;
    \\    uint first_row;
    \\    uint expert;
    \\};
    \\
    \\template<bool Routed, bool PackedF16 = false> inline void grouped_q4_project(
    \\    device const float *input, device const uchar *weights, device float *output,
    \\    constant q4_0_grouped_plane *planes, device const uint2 *tiles, uint expert_bytes,
    \\    device const uint *route_rows, threadgroup char *scratch, ushort thread_id,
    \\    ushort simd_group, uint3 group, device const half *packed_input = nullptr) {
    \\    const uint2 tile = tiles[group.y];
    \\    constant q4_0_grouped_plane &plane = planes[tile.x];
    \\    if (Routed) route_rows += plane.first_row;
    \\    else if constexpr (PackedF16) packed_input += ulong(plane.first_row) * plane.linear.in_dim;
    \\    else input += ulong(plane.first_row) * plane.linear.in_dim;
    \\    output += ulong(plane.first_row) * plane.linear.out_dim;
    \\    weights += ulong(plane.expert) * expert_bytes;
    \\    const uint3 position(group.x, tile.y, 0);
    \\    if ((plane.linear.rows & 31u) != 0) {
    \\        antfly_q4_0_matrix_aligned_impl<1, Routed, PackedF16>(input, weights, output, plane.linear, scratch, thread_id, simd_group, position, route_rows, packed_input);
    \\    } else {
    \\        antfly_q4_0_matrix_aligned_impl<0, Routed, PackedF16>(input, weights, output, plane.linear, scratch, thread_id, simd_group, position, route_rows, packed_input);
    \\    }
    \\}
    \\
    \\kernel void q4_0_f32_grouped_projection_32x64(
    \\    device const float *input [[buffer(0)]],
    \\    device const uchar *weights [[buffer(1)]],
    \\    device float *output [[buffer(2)]],
    \\    constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]],
    \\    constant uint &expert_bytes [[buffer(5)]],
    \\    threadgroup char *scratch [[threadgroup(0)]],
    \\    ushort thread_id [[thread_index_in_threadgroup]],
    \\    ushort simd_group [[simdgroup_index_in_threadgroup]],
    \\    uint3 group [[threadgroup_position_in_grid]]) {
    \\    grouped_q4_project<false>(input, weights, output, planes, tiles, expert_bytes, nullptr, scratch, thread_id, simd_group, group);
    \\}
    \\
    \\kernel void q4_0_f32_routed_projection_32x64(
    \\    device const float *input [[buffer(0)]],
    \\    device const uchar *weights [[buffer(1)]],
    \\    device float *output [[buffer(2)]],
    \\    constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]],
    \\    constant uint &expert_bytes [[buffer(5)]],
    \\    device const uint *route_rows [[buffer(6)]],
    \\    threadgroup char *scratch [[threadgroup(0)]],
    \\    ushort thread_id [[thread_index_in_threadgroup]],
    \\    ushort simd_group [[simdgroup_index_in_threadgroup]],
    \\    uint3 group [[threadgroup_position_in_grid]]) {
    \\    grouped_q4_project<true>(input, weights, output, planes, tiles, expert_bytes, route_rows, scratch, thread_id, simd_group, group);
    \\}
    \\
    \\// Reuse the same rounded activation elements across both routed projections.
    \\kernel void pack_f32_rows_f16(device const float4 *input [[buffer(0)]],
    \\    device half4 *output [[buffer(1)]], constant uint &elements [[buffer(2)]],
    \\    uint i [[thread_position_in_grid]]) {
    \\    if (i < elements / 4u) output[i] = half4(input[i]);
    \\}
    \\
    \\kernel void q4_0_f16_routed_projection_32x64(
    \\    device const half *input [[buffer(0)]],
    \\    device const uchar *weights [[buffer(1)]],
    \\    device float *output [[buffer(2)]],
    \\    constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]],
    \\    constant uint &expert_bytes [[buffer(5)]],
    \\    device const uint *route_rows [[buffer(6)]],
    \\    threadgroup char *scratch [[threadgroup(0)]],
    \\    ushort thread_id [[thread_index_in_threadgroup]],
    \\    ushort simd_group [[simdgroup_index_in_threadgroup]],
    \\    uint3 group [[threadgroup_position_in_grid]]) {
    \\    grouped_q4_project<true, true>(nullptr, weights, output, planes, tiles, expert_bytes,
    \\        route_rows, scratch, thread_id, simd_group, group, input);
    \\}
    \\
    \\kernel void q4_0_f16_grouped_projection_32x64(
    \\    device const half *input [[buffer(0)]],
    \\    device const uchar *weights [[buffer(1)]],
    \\    device float *output [[buffer(2)]],
    \\    constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]],
    \\    constant uint &expert_bytes [[buffer(5)]],
    \\    threadgroup char *scratch [[threadgroup(0)]],
    \\    ushort thread_id [[thread_index_in_threadgroup]],
    \\    ushort simd_group [[simdgroup_index_in_threadgroup]],
    \\    uint3 group [[threadgroup_position_in_grid]]) {
    \\    grouped_q4_project<false, true>(nullptr, weights, output, planes, tiles, expert_bytes,
    \\        nullptr, scratch, thread_id, simd_group, group, input);
    \\}
    \\
    \\// A 64-row tile shares each packed Q4 tile across eight SIMD groups.
    \\kernel void q4_0_f32_grouped_projection_64x64(
    \\    device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]],
    \\    device float *output [[buffer(2)]], constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]], constant uint &expert_bytes [[buffer(5)]],
    \\    threadgroup char *scratch [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],
    \\    ushort simd [[simdgroup_index_in_threadgroup]], uint3 group [[threadgroup_position_in_grid]]) {
    \\    const uint2 tile = tiles[group.y];
    \\    constant q4_0_grouped_plane &plane = planes[tile.x];
    \\    antfly_q4_0_matrix_aligned_impl<4>(
    \\        input + ulong(plane.first_row) * plane.linear.in_dim,
    \\        weight + ulong(plane.expert) * expert_bytes,
    \\        output + ulong(plane.first_row) * plane.linear.out_dim,
    \\        plane.linear, scratch, tid, simd, uint3(group.x, tile.y, 0));
    \\}
    \\
    \\kernel void q4_0_f32_routed_projection_64x64(
    \\    device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]],
    \\    device float *output [[buffer(2)]], constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]], constant uint &expert_bytes [[buffer(5)]],
    \\    device const uint *route_rows [[buffer(6)]], threadgroup char *scratch [[threadgroup(0)]],
    \\    ushort tid [[thread_index_in_threadgroup]], ushort simd [[simdgroup_index_in_threadgroup]],
    \\    uint3 group [[threadgroup_position_in_grid]]) {
    \\    const uint2 tile = tiles[group.y];
    \\    constant q4_0_grouped_plane &plane = planes[tile.x];
    \\    antfly_q4_0_matrix_aligned_impl<4, true>(
    \\        input, weight + ulong(plane.expert) * expert_bytes,
    \\        output + ulong(plane.first_row) * plane.linear.out_dim,
    \\        plane.linear, scratch, tid, simd, uint3(group.x, tile.y, 0),
    \\        route_rows + plane.first_row);
    \\}
    \\
    \\kernel void q4_0_f32_grouped_projection_16x64(
    \\    device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]],
    \\    device float *output [[buffer(2)]], constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]], constant uint &expert_bytes [[buffer(5)]],
    \\    threadgroup char *scratch [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],
    \\    ushort simd [[simdgroup_index_in_threadgroup]], uint3 group [[threadgroup_position_in_grid]]) {
    \\    const uint2 tile = tiles[group.y];
    \\    constant q4_0_grouped_plane &plane = planes[tile.x];
    \\    antfly_q4_0_matrix_aligned_impl<5>(
    \\        input + ulong(plane.first_row) * plane.linear.in_dim,
    \\        weight + ulong(plane.expert) * expert_bytes,
    \\        output + ulong(plane.first_row) * plane.linear.out_dim,
    \\        plane.linear, scratch, tid, simd, uint3(group.x, tile.y, 0));
    \\}
    \\
    \\kernel void q4_0_f32_routed_projection_16x64(
    \\    device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]],
    \\    device float *output [[buffer(2)]], constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]], constant uint &expert_bytes [[buffer(5)]],
    \\    device const uint *route_rows [[buffer(6)]], threadgroup char *scratch [[threadgroup(0)]],
    \\    ushort tid [[thread_index_in_threadgroup]], ushort simd [[simdgroup_index_in_threadgroup]],
    \\    uint3 group [[threadgroup_position_in_grid]]) {
    \\    const uint2 tile = tiles[group.y];
    \\    constant q4_0_grouped_plane &plane = planes[tile.x];
    \\    antfly_q4_0_matrix_aligned_impl<5, true>(
    \\        input, weight + ulong(plane.expert) * expert_bytes,
    \\        output + ulong(plane.first_row) * plane.linear.out_dim,
    \\        plane.linear, scratch, tid, simd, uint3(group.x, tile.y, 0),
    \\        route_rows + plane.first_row);
    \\}
    \\
    \\
    \\// Each of four SIMD groups consumes the same routed input tile for both
    \\// projections. The two packed banks have independent strides and FP32 sums.
    \\inline void store_q4_projection_tile(thread simdgroup_float8x8 *values,
    \\    device float *out, threadgroup float *scratch, uint first_row, uint first_column,
    \\    uint rows, uint pitch, ushort thread_id, ushort simd_group) {
    \\    const uint x = 32u * (simd_group & 1u);
    \\    const uint y = 16u * (simd_group >> 1u);
    \\    device float *base = out + first_row * pitch + first_column;
    \\    if (rows == 32u) {
    \\        for (ushort i = 0; i < 8; ++i)
    \\            simdgroup_store(values[i], base + x + 8u * (i % 4u) + (y + 8u * (i / 4u)) * pitch, pitch);
    \\        return;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (ushort i = 0; i < 8; ++i)
    \\        simdgroup_store(values[i], scratch + x + 8u * (i % 4u) + (y + 8u * (i / 4u)) * 64u, 64u);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint index = thread_id; index < rows * 64u; index += 128u)
    \\        base[(index / 64u) * pitch + index % 64u] = scratch[index];
    \\}
    \\
    \\inline void q4_0_decode_tile(device const antfly_block_q4_0 *block, short il, thread half4x4 &tile) {
    \\    antfly_dequantize_q4_0_4x4_half(block, il, tile);
    \\}
    \\
    \\// The same sixteen weights unrounded: a 4-bit value times an F16 scale has
    \\// at most fifteen significant bits.
    \\inline void q4_0_decode_tile(device const antfly_block_q4_0 *block, short il, thread float4x4 &tile) {
    \\    const float scale = float(block->d);
    \\    ANTFLY_FOR_UNROLL(short i = 0; i < 16; ++i) {
    \\        const uchar packed = block->qs[i];
    \\        tile[i / 4][i % 4] = float(int(il ? packed >> 4u : packed & 15u) - 8) * scale;
    \\    }
    \\}
    \\
    \\template<bool Routed, typename Tile = half> inline void q4_0_pair_project(
    \\    device const float *input, device const uchar *first, device const uchar *second,
    \\    device float *first_output, device float *second_output, uint in_dim, uint out_dim,
    \\    uint row_blocks, uint first_row, uint col, uint nr, device const uint *route_rows,
    \\    threadgroup char *scratch, ushort tid, ushort simd) {
    \\    const uint row = first_row + min(uint(tid / 4u), nr - 1u);
    \\    const uint src = Routed ? route_rows[row] / 8u : row;
    \\    device const float *input_lane = input + ulong(src) * in_dim + 8u * (tid % 4u);
    \\    const uint offset = (col + tid / 2u) * row_blocks * 18u;
    \\    device const antfly_block_q4_0 *a = (device const antfly_block_q4_0 *)(first + offset);
    \\    device const antfly_block_q4_0 *b = (device const antfly_block_q4_0 *)(second + offset);
    \\    // Two 64 x 32 weight tiles around one 32 x 32 input tile.
    \\    threadgroup Tile *wa = (threadgroup Tile *)scratch;
    \\    threadgroup Tile *xx = (threadgroup Tile *)(scratch + 2048u * sizeof(Tile));
    \\    threadgroup Tile *wb = (threadgroup Tile *)(scratch + 4096u * sizeof(Tile));
    \\    simdgroup_float8x8 acc_a[8], acc_b[8];
    \\    for (ushort i = 0; i < 8; ++i) {
    \\        acc_a[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\        acc_b[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    }
    \\    const short il = short(tid % 2u);
    \\    for (uint block = 0; block < row_blocks; ++block) {
    \\        matrix<Tile, 4, 4> da, db;
    \\        q4_0_decode_tile(a + block, il, da);
    \\        q4_0_decode_tile(b + block, il, db);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        ANTFLY_FOR_UNROLL(short i = 0; i < 16; ++i) {
    \\            const uint slot = 64u * (8u * (2u * il + i / 8) + tid / 16u) + 8u * (i % 8) + (tid / 2u) % 8u;
    \\            wa[slot] = da[i / 4][i % 4];
    \\            wb[slot] = db[i / 4][i % 4];
    \\        }
    \\        const uint input_slot = 64u * (4u * (tid % 4u) + tid / 32u) + 8u * ((tid / 4u) % 8u);
    \\        *(threadgroup matrix<Tile, 2, 4> *)(xx + input_slot) = (matrix<Tile, 2, 4>)(*(device const float2x4 *)(input_lane + block * 32u));
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        ANTFLY_FOR_UNROLL(short k = 0; k < 4; ++k) {
    \\            simdgroup_matrix<Tile, 8, 8> w[4], x[2];
    \\            const uint wslot = 512u * k + 256u * (simd % 2u);
    \\            const uint xslot = 256u * k + 128u * (simd / 2u);
    \\            simdgroup_barrier(mem_flags::mem_none);
    \\            ANTFLY_FOR_UNROLL(short i = 0; i < 4; ++i) simdgroup_load(w[i], wa + wslot + 64u * i, 8);
    \\            simdgroup_barrier(mem_flags::mem_none);
    \\            ANTFLY_FOR_UNROLL(short i = 0; i < 2; ++i) simdgroup_load(x[i], xx + xslot + 64u * i, 8);
    \\            simdgroup_barrier(mem_flags::mem_none);
    \\            ANTFLY_FOR_UNROLL(short i = 0; i < 8; ++i) simdgroup_multiply_accumulate(acc_a[i], x[i / 4], w[i % 4], acc_a[i]);
    \\            ANTFLY_FOR_UNROLL(short i = 0; i < 4; ++i) simdgroup_load(w[i], wb + wslot + 64u * i, 8);
    \\            simdgroup_barrier(mem_flags::mem_none);
    \\            ANTFLY_FOR_UNROLL(short i = 0; i < 8; ++i) simdgroup_multiply_accumulate(acc_b[i], x[i / 4], w[i % 4], acc_b[i]);
    \\        }
    \\    }
    \\    store_q4_projection_tile(acc_a, first_output, (threadgroup float *)scratch, first_row, col, nr, out_dim, tid, simd);
    \\    store_q4_projection_tile(acc_b, second_output, (threadgroup float *)scratch, first_row, col, nr, out_dim, tid, simd);
    \\}
    \\
    \\kernel void q4_0_f32_routed_pair_32x64(
    \\    device const float *input [[buffer(0)]], device const uchar *first [[buffer(1)]],
    \\    device float *first_output [[buffer(2)]], constant q4_0_grouped_plane *planes [[buffer(3)]],
    \\    device const uint2 *tiles [[buffer(4)]], constant uint &first_stride [[buffer(5)]],
    \\    device const uint *route_rows [[buffer(6)]], constant uint &second_stride [[buffer(7)]],
    \\    device const uchar *second [[buffer(8)]], device float *second_output [[buffer(9)]],
    \\    threadgroup char *scratch [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],
    \\    ushort simd [[simdgroup_index_in_threadgroup]], uint3 group [[threadgroup_position_in_grid]]) {
    \\    const uint2 tile = tiles[group.y];
    \\    constant q4_0_grouped_plane &plane = planes[tile.x];
    \\    const uint row = tile.y * 32u;
    \\    q4_0_pair_project<true>(input,
    \\        first + ulong(plane.expert) * first_stride, second + ulong(plane.expert) * second_stride,
    \\        first_output, second_output, plane.linear.in_dim, plane.linear.out_dim,
    \\        plane.linear.row_blocks, plane.first_row + row, group.x * 64u,
    \\        min(32u, plane.linear.rows - row), route_rows, scratch, tid, simd);
    \\}
    \\
    \\kernel void q4_0_f32_dense_pair_32x64(
    \\    device const float *input [[buffer(0)]], device const uchar *first [[buffer(1)]],
    \\    device const uchar *second [[buffer(2)]], device float *first_output [[buffer(3)]],
    \\    device float *second_output [[buffer(4)]], constant antfly_metal_linear_params &p [[buffer(5)]],
    \\    threadgroup char *scratch [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],
    \\    ushort simd [[simdgroup_index_in_threadgroup]], uint3 group [[threadgroup_position_in_grid]]) {
    \\    const uint row = group.y * 32u;
    \\    if (row >= p.rows) return;
    \\    q4_0_pair_project<false>(input, first, second, first_output, second_output,
    \\        p.in_dim, p.out_dim, p.row_blocks, row, group.x * 64u,
    \\        min(32u, p.rows - row), nullptr, scratch, tid, simd);
    \\}
    \\
    \\kernel void q4_0_f32_dense_pair_f32_tile_32x64(
    \\    device const float *input [[buffer(0)]], device const uchar *first [[buffer(1)]],
    \\    device const uchar *second [[buffer(2)]], device float *first_output [[buffer(3)]],
    \\    device float *second_output [[buffer(4)]], constant antfly_metal_linear_params &p [[buffer(5)]],
    \\    threadgroup char *scratch [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],
    \\    ushort simd [[simdgroup_index_in_threadgroup]], uint3 group [[threadgroup_position_in_grid]]) {
    \\    const uint row = group.y * 32u;
    \\    if (row >= p.rows) return;
    \\    q4_0_pair_project<false, float>(input, first, second, first_output, second_output,
    \\        p.in_dim, p.out_dim, p.row_blocks, row, group.x * 64u,
    \\        min(32u, p.rows - row), nullptr, scratch, tid, simd);
    \\}
    \\
;

const std = @import("std");

test "grouped Q4_0 projection Metal source carries every plane-table kernel" {
    const kernels = [_][]const u8{
        "q4_0_f32_grouped_projection_32x64",
        "q4_0_f32_routed_projection_32x64",
        "pack_f32_rows_f16",
        "q4_0_f16_routed_projection_32x64",
        "q4_0_f16_grouped_projection_32x64",
        "q4_0_f32_grouped_projection_64x64",
        "q4_0_f32_routed_projection_64x64",
        "q4_0_f32_grouped_projection_16x64",
        "q4_0_f32_routed_projection_16x64",
        "q4_0_f32_routed_pair_32x64",
        "q4_0_f32_dense_pair_32x64",
        "q4_0_f32_dense_pair_f32_tile_32x64",
    };
    var cursor: usize = 0;
    inline for (kernels) |name| {
        const kernel = "kernel void " ++ name ++ "(";
        cursor = (std.mem.indexOfPos(u8, metal_source, cursor, kernel) orelse return error.MissingKernel) + kernel.len;
    }
    try std.testing.expectEqual(kernels.len, std.mem.count(u8, metal_source, "kernel void "));
    try std.testing.expect(std.mem.startsWith(u8, metal_source, "struct q4_0_grouped_plane {\n"));
    try std.testing.expect(std.mem.endsWith(u8, metal_source, "}\n"));
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry") == null);
}
