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

{{routed}}inline void project_q4_indexed_row(device const float *input, device const uchar *weight,
    device float *output, constant antfly_metal_linear_id_params &p, uint r, uint input_row,
    uint expert, ushort lane, ushort sgitg, uint3 tg) {
    const uint NR0 = 4u; const uint NSG = 2u; const uint NQ = 16u; const uint NW = 32u; uint first_o = (tg.x * NSG + uint(sgitg)) * NR0; if (r >= p.rows || lane >= NW) return;
    if (expert >= p.expert_count) { if (lane == 0u) { uint idx = r * p.out_dim + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < p.out_dim) output[idx + row] = 0.0f; } return; }
    uint expert_row = expert * p.source_out_dim + p.row_offset; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    q4_0_routed_rows_accumulate<NQ, true>(input + input_row * p.in_dim, weight, p.row_blocks, expert_row, first_o, p.out_dim, lane, acc);
    ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) acc[row] = simd_sum(acc[row]); if (lane == 0u) { uint idx = r * p.out_dim + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < p.out_dim) output[idx + row] = acc[row]; }
}

kernel void antfly_q4_0_linear_id(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *expert_ids [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    if (tg.y >= p.rows) return;
    project_q4_indexed_row(input, weight, output, p, tg.y, p.routes_per_input ? tg.y / p.routes_per_input : tg.y, expert_ids[tg.y], lane, sgitg, tg);
}

kernel void q4_0_routed_short_projection(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint2 *short_rows [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]], device const uint *routes [[buffer(5)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    const uint2 pair = short_rows[tg.y];
    project_q4_indexed_row(input, weight, output, p, pair.x, p.routes_per_input ? routes[pair.x] / p.routes_per_input : pair.x, pair.y, lane, sgitg, tg);
}
