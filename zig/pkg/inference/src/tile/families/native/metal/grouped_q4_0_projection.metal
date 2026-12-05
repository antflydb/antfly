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
    const uint2 tile = tiles[group.y];
    constant q4_0_grouped_plane &plane = planes[tile.x];
    input += ulong(plane.first_row) * plane.linear.in_dim;
    output += ulong(plane.first_row) * plane.linear.out_dim;
    weights += ulong(plane.expert) * expert_bytes;
    const uint3 position(group.x, tile.y, 0);
    if ((plane.linear.rows & 31u) != 0) {
        termite_q4_0_matrix_aligned_impl<1>(input, weights, output, plane.linear, scratch, thread_id, simd_group, position);
    } else {
        termite_q4_0_matrix_aligned_impl<0>(input, weights, output, plane.linear, scratch, thread_id, simd_group, position);
    }
}
