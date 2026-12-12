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

//! Qualified native program instances and specialization exports.

const program = @import("../../native_program.zig");

pub const source_0 =
    program.join(&.{
        program.metal(
            \\kernel void antfly_q4_0_linear_id_a4b_down_reduce(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device const uint *expert_ids [[buffer(2)]], device const float *route_weights [[buffer(3)]], device const float *expert_scale [[buffer(4)]], device float *output [[buffer(5)]], constant antfly_metal_a4b_down_reduce_params &p [[buffer(6)]], threadgroup float *route_values [[threadgroup(0)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
            \\    const uint NR0 = 4u; const uint NSG = 2u; const uint NQ = 16u; const uint NW = 32u; const uint ROW_BLOCKS = 22u; const uint IN_DIM = 704u; const uint OUT_DIM = 2816u; const uint EXPERTS = 128u; uint first_o = (tg.x * NSG + uint(sgitg)) * NR0; if (lane >= NW) return; uint ix = lane / (NW / NQ); uint il = (lane - ix * (NW / NQ)) * 8u;
            \\    ANTFLY_FOR_UNROLL (uint route = 0u; route < 8u; ++route) { uint expert = expert_ids[route]; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f}; if (expert < EXPERTS) { uint in_row = route * IN_DIM; uint expert_row = expert * OUT_DIM; for (uint b = ix; b < ROW_BLOCKS; b += NQ) { float yl[16]; float sumy = 0.0f; uint in_off = in_row + b * 32u + il; ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { float x0 = input[in_off + i]; float x1 = input[in_off + i + 1u]; float x16 = input[in_off + 16u + i]; float x17 = input[in_off + 16u + i + 1u]; sumy += x0 + x1 + x16 + x17; yl[i] = x0; yl[i + 1u] = x1 / 256.0f; yl[i + 8u] = x16 / 16.0f; yl[i + 9u] = x17 / 4096.0f; } ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { uint off = (expert_row + first_o + row) * 396u + b * 18u; ushort bits = (ushort(weight[off + 1u]) << 8) | ushort(weight[off]); float d = float(as_type<half>(bits)); const device ushort *qs = reinterpret_cast<const device ushort *>(weight + off + 2u) + (il >> 1); float qacc[4] = {0.0f, 0.0f, 0.0f, 0.0f}; ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { uint packed = uint(qs[i >> 1]); qacc[0] += yl[i] * float(packed & 0x000Fu); qacc[1] += yl[i + 1u] * float(packed & 0x0F00u); qacc[2] += yl[i + 8u] * float(packed & 0x00F0u); qacc[3] += yl[i + 9u] * float(packed & 0xF000u); } acc[row] += d * (qacc[0] + qacc[1] + qacc[2] + qacc[3] - 8.0f * sumy); } } } ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) acc[row] = simd_sum(acc[row]); if (lane == 0u) { ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) route_values[(uint(sgitg) * NR0 + row) * 8u + route] = acc[row]; } }
            \\    threadgroup_barrier(mem_flags::mem_threadgroup);
            \\    {
            \\#pragma clang fp contract(off)
            \\#pragma clang fp reassociate(off)
            \\    if (lane == 0u) { ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { float value = 0.0f; ANTFLY_FOR_UNROLL (uint route = 0u; route < 8u; ++route) { uint expert = expert_ids[route]; float scale = p.has_expert_scale != 0u ? expert_scale[expert] : 1.0f; value += (route_values[(uint(sgitg) * NR0 + row) * 8u + route] * scale) * route_weights[route]; } output[first_o + row] = value; } }
            \\    }
            \\}
            \\inline void project_q4_pair_row(device const float *input, device const uchar *weight_a, device const uchar *weight_b, device float *output_a, device float *output_b, uint r, uint input_row, uint expert, constant antfly_metal_linear_pair_id_params &pair, ushort lane, ushort sgitg, uint3 tg) {
            \\    constant antfly_metal_linear_id_params &pa = pair.first; constant antfly_metal_linear_id_params &pb = pair.second; const uint NR0 = 4u; const uint NSG = 2u; const uint NQ = 16u; const uint NW = 32u; uint first_o = (tg.x * NSG + uint(sgitg)) * NR0; if (r >= pa.rows || lane >= NW) return;
            \\    if (expert >= pa.expert_count || expert >= pb.expert_count) { if (lane == 0u) { uint idx = r * pa.out_dim + first_o; for (uint row = 0u; row < NR0; ++row) if (first_o + row < pa.out_dim) { output_a[idx + row] = 0.0f; output_b[idx + row] = 0.0f; } } return; }
            \\    uint ix = lane / (NW / NQ); uint il = (lane - ix * (NW / NQ)) * 8u; uint ib0 = ix; uint in_row = input_row * pa.in_dim; uint expert_row_a = expert * pa.source_out_dim + pa.row_offset; uint expert_row_b = expert * pb.source_out_dim + pb.row_offset; float acc_a[4] = {0.0f, 0.0f, 0.0f, 0.0f}; float acc_b[4] = {0.0f, 0.0f, 0.0f, 0.0f};
            \\
        ),

        \\           "    for (uint block = ib0; block < pa.row_blocks; block += NQ) { float yl[16]; float sumy = 0.0f; uint in_off = in_row + block * 32u + il; "
        \\           ANTFLY_MSL_Q4_YL16("for")
        \\
        ,
        program.metal(
            \\ for (uint row = 0u; row < NR0; ++row) { uint o = first_o + row; if (o >= pa.out_dim) continue; uint off_a = (expert_row_a + o) * pa.row_blocks * 18u + block * 18u; uint off_b = (expert_row_b + o) * pb.row_blocks * 18u + block * 18u; ushort bits_a = (ushort(weight_a[off_a + 1]) << 8) | ushort(weight_a[off_a]); ushort bits_b = (ushort(weight_b[off_b + 1]) << 8) | ushort(weight_b[off_b]); float d_a = float(as_type<half>(bits_a)); float d_b = float(as_type<half>(bits_b)); const device ushort *qs_a = reinterpret_cast<const device ushort *>(weight_a + off_a + 2u) + (il >> 1); const device ushort *qs_b = reinterpret_cast<const device ushort *>(weight_b + off_b + 2u) + (il >> 1); float qacc_a = 0.0f; float qacc_b = 0.0f; for (uint i = 0u; i < 8u; i += 2u) { uint qa = uint(qs_a[i >> 1]); uint qb = uint(qs_b[i >> 1]); qacc_a += yl[i] * float(qa & 0x000Fu); qacc_a += yl[i + 1u] * float(qa & 0x0F00u); qacc_a += yl[i + 8u] * float(qa & 0x00F0u); qacc_a += yl[i + 9u] * float(qa & 0xF000u); qacc_b += yl[i] * float(qb & 0x000Fu); qacc_b += yl[i + 1u] * float(qb & 0x0F00u); qacc_b += yl[i + 8u] * float(qb & 0x00F0u); qacc_b += yl[i + 9u] * float(qb & 0xF000u); } acc_a[row] += d_a * (qacc_a - 8.0f * sumy); acc_b[row] += d_b * (qacc_b - 8.0f * sumy); } }
            \\    for (uint row = 0u; row < NR0; ++row) { acc_a[row] = simd_sum(acc_a[row]); acc_b[row] = simd_sum(acc_b[row]); } if (lane == 0u) { uint idx = r * pa.out_dim + first_o; for (uint row = 0u; row < NR0; ++row) if (first_o + row < pa.out_dim) { output_a[idx + row] = acc_a[row]; output_b[idx + row] = acc_b[row]; } }
            \\}
            \\kernel void antfly_q4_0_pair_linear_id(device const float *input [[buffer(0)]], device const uchar *weight_a [[buffer(1)]], device const uchar *weight_b [[buffer(2)]], device float *output_a [[buffer(3)]], device float *output_b [[buffer(4)]], device const uint *expert_ids [[buffer(5)]], constant antfly_metal_linear_pair_id_params &pair [[buffer(6)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
            \\    if (tg.y >= pair.first.rows) return;
            \\    project_q4_pair_row(input, weight_a, weight_b, output_a, output_b, tg.y, tg.y, expert_ids[tg.y], pair, lane, sgitg, tg);
            \\}
            \\kernel void q4_0_routed_short_pair(device const float *input [[buffer(0)]], device const uchar *weight_a [[buffer(1)]], device const uchar *weight_b [[buffer(2)]], device float *output_a [[buffer(3)]], device float *output_b [[buffer(4)]], device const uint2 *short_rows [[buffer(5)]], constant antfly_metal_linear_pair_id_params &pair [[buffer(6)]], device const uint *forward [[buffer(7)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
            \\    uint2 row = short_rows[tg.y];
            \\    project_q4_pair_row(input, weight_a, weight_b, output_a, output_b, row.x, forward[row.x] / 8u, row.y, pair, lane, sgitg, tg);
            \\}
            \\struct q4_weight_view { device const uchar *first; device const uchar *second; };
            \\kernel void q4_0_indexed_weight_views(device const float *input [[buffer(0)]], constant q4_weight_view *views [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_linear_id_params &p [[buffer(3)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
            \\    if (tg.y >= p.rows) return;
            \\    project_q4_indexed_row(input, views[tg.y].first, output, p, tg.y, tg.y, 0u, lane, sgitg, tg);
            \\}
            \\kernel void q4_0_paired_weight_views(device const float *input [[buffer(0)]], constant q4_weight_view *views [[buffer(1)]], device float *first [[buffer(2)]], device float *second [[buffer(3)]], constant antfly_metal_linear_pair_id_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
            \\    if (tg.y >= p.first.rows) return;
            \\    project_q4_pair_row(input, views[tg.y].first, views[tg.y].second, first, second, tg.y, tg.y, 0u, p, lane, sgitg, tg);
            \\}
            \\
        ),
    });

pub const source_1 =
    \\           "kernel void antfly_q4_0_pair_activation_id(device const float *input [[buffer(0)]], device const uchar *weight_gate [[buffer(1)]], device const uchar *weight_up [[buffer(2)]], device float *output [[buffer(3)]], device const uint *expert_ids [[buffer(4)]], constant antfly_metal_pair_activation_id_params &p [[buffer(5)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {\n"
    \\           "    constant antfly_metal_linear_id_params &gate_p = p.pair.first; constant antfly_metal_linear_id_params &up_p = p.pair.second; const uint NR0 = 4u; const uint NSG = 2u; const uint NQ = 16u; const uint NW = 32u; uint first_o = (tg.x * NSG + uint(sgitg)) * NR0; uint route = tg.y; if (route >= gate_p.rows || lane >= NW || p.top_k == 0u) return; uint expert = expert_ids[route];\n"
    \\           "    if (expert >= gate_p.expert_count || expert >= up_p.expert_count) { if (lane == 0u) { uint idx = route * gate_p.out_dim + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < gate_p.out_dim) output[idx + row] = 0.0f; } return; }\n"
    \\           "    uint ix = lane / (NW / NQ); uint il = (lane - ix * (NW / NQ)) * 8u; uint input_row = route / p.top_k; uint in_row = input_row * gate_p.in_dim; uint gate_expert_row = expert * gate_p.source_out_dim + gate_p.row_offset; uint up_expert_row = expert * up_p.source_out_dim + up_p.row_offset; float gate[4] = {0.0f, 0.0f, 0.0f, 0.0f}; float up[4] = {0.0f, 0.0f, 0.0f, 0.0f};\n"
    \\           "    for (uint block = ix; block < gate_p.row_blocks; block += NQ) { float yl[16]; float sumy = 0.0f; uint in_off = in_row + block * 32u + il; "
    \\           ANTFLY_MSL_Q4_YL16("ANTFLY_FOR_UNROLL")
    \\           " ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { uint o = first_o + row; if (o >= gate_p.out_dim) continue; uint gate_off = (gate_expert_row + o) * gate_p.row_blocks * 18u + block * 18u; uint up_off = (up_expert_row + o) * up_p.row_blocks * 18u + block * 18u; ushort gate_bits = (ushort(weight_gate[gate_off + 1u]) << 8) | ushort(weight_gate[gate_off]); ushort up_bits = (ushort(weight_up[up_off + 1u]) << 8) | ushort(weight_up[up_off]); float d_gate = float(as_type<half>(gate_bits)); float d_up = float(as_type<half>(up_bits)); const device ushort *qs_gate = reinterpret_cast<const device ushort *>(weight_gate + gate_off + 2u) + (il >> 1); const device ushort *qs_up = reinterpret_cast<const device ushort *>(weight_up + up_off + 2u) + (il >> 1); float qacc_gate[4] = {0.0f, 0.0f, 0.0f, 0.0f}; float qacc_up[4] = {0.0f, 0.0f, 0.0f, 0.0f}; ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { uint packed_gate = uint(qs_gate[i >> 1]); uint packed_up = uint(qs_up[i >> 1]); qacc_gate[0] += yl[i] * float(packed_gate & 0x000Fu); qacc_gate[1] += yl[i + 1u] * float(packed_gate & 0x0F00u); qacc_gate[2] += yl[i + 8u] * float(packed_gate & 0x00F0u); qacc_gate[3] += yl[i + 9u] * float(packed_gate & 0xF000u); qacc_up[0] += yl[i] * float(packed_up & 0x000Fu); qacc_up[1] += yl[i + 1u] * float(packed_up & 0x0F00u); qacc_up[2] += yl[i + 8u] * float(packed_up & 0x00F0u); qacc_up[3] += yl[i + 9u] * float(packed_up & 0xF000u); } gate[row] += d_gate * (qacc_gate[0] + qacc_gate[1] + qacc_gate[2] + qacc_gate[3] - 8.0f * sumy); up[row] += d_up * (qacc_up[0] + qacc_up[1] + qacc_up[2] + qacc_up[3] - 8.0f * sumy); } }\n"
    \\           "    ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { gate[row] = simd_sum(gate[row]); up[row] = simd_sum(up[row]); } if (lane == 0u) { uint idx = route * gate_p.out_dim + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < gate_p.out_dim) output[idx + row] = antfly_gated_activation_product(gate[row], up[row], p.activation_kind); }\n"
    \\           "}\n"
    \\
;
