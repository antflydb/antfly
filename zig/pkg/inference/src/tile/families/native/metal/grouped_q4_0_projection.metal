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

struct q4_0_grouped_plane {
    termite_metal_linear_params linear;
    uint first_row;
    uint expert;
};

template<bool Routed> inline void grouped_q4_project(
    device const float *input, device const uchar *weights, device float *output,
    constant q4_0_grouped_plane *planes, device const uint2 *tiles, uint expert_bytes,
    device const uint *route_rows, threadgroup char *scratch, ushort thread_id,
    ushort simd_group, uint3 group) {
    const uint2 tile = tiles[group.y];
    constant q4_0_grouped_plane &plane = planes[tile.x];
    if (Routed) route_rows += plane.first_row;
    else input += ulong(plane.first_row) * plane.linear.in_dim;
    output += ulong(plane.first_row) * plane.linear.out_dim;
    weights += ulong(plane.expert) * expert_bytes;
    const uint3 position(group.x, tile.y, 0);
    if ((plane.linear.rows & 31u) != 0) {
        termite_q4_0_matrix_aligned_impl<1, Routed>(input, weights, output, plane.linear, scratch, thread_id, simd_group, position, route_rows);
    } else {
        termite_q4_0_matrix_aligned_impl<0, Routed>(input, weights, output, plane.linear, scratch, thread_id, simd_group, position, route_rows);
    }
}

kernel void q4_0_f32_grouped_projection_32x64(
    device const float *input [[buffer(0)]],
    device const uchar *weights [[buffer(1)]],
    device float *output [[buffer(2)]],
    constant q4_0_grouped_plane *planes [[buffer(3)]],
    device const uint2 *tiles [[buffer(4)]],
    constant uint &expert_bytes [[buffer(5)]],
    threadgroup char *scratch [[threadgroup(0)]],
    ushort thread_id [[thread_index_in_threadgroup]],
    ushort simd_group [[simdgroup_index_in_threadgroup]],
    uint3 group [[threadgroup_position_in_grid]]) {
    grouped_q4_project<false>(input, weights, output, planes, tiles, expert_bytes, nullptr, scratch, thread_id, simd_group, group);
}

kernel void q4_0_f32_routed_projection_32x64(
    device const float *input [[buffer(0)]],
    device const uchar *weights [[buffer(1)]],
    device float *output [[buffer(2)]],
    constant q4_0_grouped_plane *planes [[buffer(3)]],
    device const uint2 *tiles [[buffer(4)]],
    constant uint &expert_bytes [[buffer(5)]],
    device const uint *route_rows [[buffer(6)]],
    threadgroup char *scratch [[threadgroup(0)]],
    ushort thread_id [[thread_index_in_threadgroup]],
    ushort simd_group [[simdgroup_index_in_threadgroup]],
    uint3 group [[threadgroup_position_in_grid]]) {
    grouped_q4_project<true>(input, weights, output, planes, tiles, expert_bytes, route_rows, scratch, thread_id, simd_group, group);
}

// Each of four SIMD groups consumes the same routed input tile for both
// projections. The two packed banks have independent strides and FP32 sums.
inline void store_q4_projection_tile(thread simdgroup_float8x8 *values,
    device float *out, threadgroup float *scratch, uint first_row, uint first_column,
    uint rows, uint pitch, ushort thread_id, ushort simd_group) {
    const uint x = 32u * (simd_group & 1u);
    const uint y = 16u * (simd_group >> 1u);
    device float *base = out + first_row * pitch + first_column;
    if (rows == 32u) {
        for (ushort i = 0; i < 8; ++i)
            simdgroup_store(values[i], base + x + 8u * (i % 4u) + (y + 8u * (i / 4u)) * pitch, pitch);
        return;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (ushort i = 0; i < 8; ++i)
        simdgroup_store(values[i], scratch + x + 8u * (i % 4u) + (y + 8u * (i / 4u)) * 64u, 64u);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint index = thread_id; index < rows * 64u; index += 128u)
        base[(index / 64u) * pitch + index % 64u] = scratch[index];
}

kernel void q4_0_f32_routed_pair_32x64(
    device const float *input [[buffer(0)]], device const uchar *first [[buffer(1)]],
    device float *first_output [[buffer(2)]], constant q4_0_grouped_plane *planes [[buffer(3)]],
    device const uint2 *tiles [[buffer(4)]], constant uint &first_stride [[buffer(5)]],
    device const uint *route_rows [[buffer(6)]], constant uint &second_stride [[buffer(7)]],
    device const uchar *second [[buffer(8)]], device float *second_output [[buffer(9)]],
    threadgroup char *scratch [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],
    ushort simd [[simdgroup_index_in_threadgroup]], uint3 group [[threadgroup_position_in_grid]]) {
    const uint2 tile = tiles[group.y];
    constant q4_0_grouped_plane &plane = planes[tile.x];
    const uint row = 32u * tile.y, col = 64u * group.x;
    const uint nr = min(32u, plane.linear.rows - row);
    const uint first_row = plane.first_row + row;
    const uint src = route_rows[first_row + min(uint(tid / 4u), nr - 1u)] / 8u;
    device const float *input_lane = input + src * plane.linear.in_dim + 8u * (tid % 4u);
    const uint offset = (col + tid / 2u) * plane.linear.row_blocks * 18u;
    device const termite_block_q4_0 *a = (device const termite_block_q4_0 *)(first + ulong(plane.expert) * first_stride + offset);
    device const termite_block_q4_0 *b = (device const termite_block_q4_0 *)(second + ulong(plane.expert) * second_stride + offset);
    threadgroup half *wa = (threadgroup half *)scratch;
    threadgroup half *xx = (threadgroup half *)(scratch + 4096);
    threadgroup half *wb = (threadgroup half *)(scratch + 8192);
    simdgroup_float8x8 acc_a[8], acc_b[8];
    for (ushort i = 0; i < 8; ++i) {
        acc_a[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
        acc_b[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    }
    const short il = short(tid % 2u);
    for (uint block = 0; block < plane.linear.row_blocks; ++block) {
        half4x4 da, db;
        termite_dequantize_q4_0_4x4_half(a + block, il, da);
        termite_dequantize_q4_0_4x4_half(b + block, il, db);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        TERMITE_FOR_UNROLL(short i = 0; i < 16; ++i) {
            const uint slot = 64u * (8u * (2u * il + i / 8) + tid / 16u) + 8u * (i % 8) + (tid / 2u) % 8u;
            wa[slot] = da[i / 4][i % 4];
            wb[slot] = db[i / 4][i % 4];
        }
        const uint input_slot = 64u * (4u * (tid % 4u) + tid / 32u) + 8u * ((tid / 4u) % 8u);
        *(threadgroup half2x4 *)(xx + input_slot) = (half2x4)(*(device const float2x4 *)(input_lane + block * 32u));
        threadgroup_barrier(mem_flags::mem_threadgroup);
        TERMITE_FOR_UNROLL(short k = 0; k < 4; ++k) {
            simdgroup_half8x8 w[4], x[2];
            const uint wslot = 512u * k + 256u * (simd % 2u);
            const uint xslot = 256u * k + 128u * (simd / 2u);
            simdgroup_barrier(mem_flags::mem_none);
            TERMITE_FOR_UNROLL(short i = 0; i < 4; ++i) simdgroup_load(w[i], wa + wslot + 64u * i, 8);
            simdgroup_barrier(mem_flags::mem_none);
            TERMITE_FOR_UNROLL(short i = 0; i < 2; ++i) simdgroup_load(x[i], xx + xslot + 64u * i, 8);
            simdgroup_barrier(mem_flags::mem_none);
            TERMITE_FOR_UNROLL(short i = 0; i < 8; ++i) simdgroup_multiply_accumulate(acc_a[i], x[i / 4], w[i % 4], acc_a[i]);
            TERMITE_FOR_UNROLL(short i = 0; i < 4; ++i) simdgroup_load(w[i], wb + wslot + 64u * i, 8);
            simdgroup_barrier(mem_flags::mem_none);
            TERMITE_FOR_UNROLL(short i = 0; i < 8; ++i) simdgroup_multiply_accumulate(acc_b[i], x[i / 4], w[i % 4], acc_b[i]);
        }
    }
    store_q4_projection_tile(acc_a, first_output, (threadgroup float *)scratch, first_row, col, nr, plane.linear.out_dim, tid, simd);
    store_q4_projection_tile(acc_b, second_output, (threadgroup float *)scratch, first_row, col, nr, plane.linear.out_dim, tid, simd);
}
