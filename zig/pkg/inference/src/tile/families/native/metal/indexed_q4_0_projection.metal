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

inline void project_q4_indexed_row(device const float *input, device const uchar *weight,
    device float *output, constant antfly_metal_linear_id_params &p, uint r, uint input_row,
    uint expert, ushort lane, ushort sgitg, uint3 tg) {
    const uint NR0 = 4u; const uint NSG = 2u; const uint NQ = 16u; const uint NW = 32u; uint first_o = (tg.x * NSG + uint(sgitg)) * NR0; if (r >= p.rows || lane >= NW) return;
    if (expert >= p.expert_count) { if (lane == 0u) { uint idx = r * p.out_dim + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < p.out_dim) output[idx + row] = 0.0f; } return; }
    uint ix = lane / (NW / NQ); uint il = (lane - ix * (NW / NQ)) * 8u; uint ib0 = ix; uint in_row = input_row * p.in_dim; uint expert_row = expert * p.source_out_dim + p.row_offset; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    for (uint b = ib0; b < p.row_blocks; b += NQ) { float yl[16]; float sumy = 0.0f; uint in_off = in_row + b * 32u + il; ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { float x0 = input[in_off + i]; float x1 = input[in_off + i + 1u]; float x16 = input[in_off + 16u + i]; float x17 = input[in_off + 16u + i + 1u]; sumy += x0 + x1 + x16 + x17; yl[i] = x0; yl[i + 1u] = x1 / 256.0f; yl[i + 8u] = x16 / 16.0f; yl[i + 9u] = x17 / 4096.0f; } ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { uint o = first_o + row; if (o >= p.out_dim) continue; uint off = (expert_row + o) * p.row_blocks * 18u + b * 18u; ushort bits = (ushort(weight[off + 1]) << 8) | ushort(weight[off]); float d = float(as_type<half>(bits)); const device ushort *qs = reinterpret_cast<const device ushort *>(weight + off + 2u) + (il >> 1); float qacc[4] = {0.0f, 0.0f, 0.0f, 0.0f}; ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { uint packed = uint(qs[i >> 1]); qacc[0] += yl[i] * float(packed & 0x000Fu); qacc[1] += yl[i + 1u] * float(packed & 0x0F00u); qacc[2] += yl[i + 8u] * float(packed & 0x00F0u); qacc[3] += yl[i + 9u] * float(packed & 0xF000u); } acc[row] += d * (qacc[0] + qacc[1] + qacc[2] + qacc[3] - 8.0f * sumy); } }
    ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) acc[row] = simd_sum(acc[row]); if (lane == 0u) { uint idx = r * p.out_dim + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) if (first_o + row < p.out_dim) output[idx + row] = acc[row]; }
}

kernel void antfly_q4_0_linear_id(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *expert_ids [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    if (tg.y >= p.rows) return;
    project_q4_indexed_row(input, weight, output, p, tg.y, p.reserved ? tg.y / p.reserved : tg.y, expert_ids[tg.y], lane, sgitg, tg);
}

kernel void q4_0_routed_short_projection(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint2 *short_rows [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]], device const uint *routes [[buffer(5)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    const uint2 pair = short_rows[tg.y];
    project_q4_indexed_row(input, weight, output, p, pair.x, p.reserved ? routes[pair.x] / p.reserved : pair.x, pair.y, lane, sgitg, tg);
}

// q4_0_routed_expert_gemv family: a Q4_0 GEMV against one top-k routed
// expert's weight rows. EXPERTS and TOP_K are the MoE routing bounds;
// ROW_BLOCKS/OUT_DIM are one weight shape's static tile geometry; NQ
// selects the per-block lane/decode schedule (16 lanes per block hold the
// packed yl16/sumy-correction decode used by every production gate/up and
// down dispatch; 8 lanes per block hold the direct nibble decode that
// trades K-loop occupancy for A4B's 22-block routed-down rows, 22/32 vs
// 22/24 blocks in flight -- the down_nq8 Class-B schedule); PerRouteInput
// selects whether each route reads its own input slice (the down
// projection, whose input is already split per expert) or a shared input
// row (gate/up). A route past EXPERTS (a padded or short-route slot)
// zero-fills instead of branching at the call site.
template<uint ROW_BLOCKS, uint NQ, bool PerRouteInput>
__attribute__((always_inline)) inline void q4_0_routed_expert_accumulate(device const float *input, device const uchar *weight, uint route, uint expert_row, uint first_o, ushort lane, thread float *acc) {
    const uint NR0 = 4u; const uint NW = 32u;
    if constexpr (NQ == 8u) {
        uint ix = uint(lane) >> 2u; uint il = uint(lane) & 3u; uint qj0 = il * NQ; uint byte_base = (il & 1u) * 8u; bool high = il >= 2u; uint in_row = PerRouteInput ? route * ROW_BLOCKS * 32u : 0u;
        for (uint b = ix; b < ROW_BLOCKS; b += NQ) { uint in_off = in_row + b * 32u + qj0; float x0 = input[in_off]; float x1 = input[in_off + 1u]; float x2 = input[in_off + 2u]; float x3 = input[in_off + 3u]; float x4 = input[in_off + 4u]; float x5 = input[in_off + 5u]; float x6 = input[in_off + 6u]; float x7 = input[in_off + 7u]; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { uint off = (expert_row + first_o + row) * (ROW_BLOCKS * 18u) + b * 18u; ushort bits = (ushort(weight[off + 1u]) << 8) | ushort(weight[off]); float d = float(as_type<half>(bits)); const device ushort *qs = reinterpret_cast<const device ushort *>(weight + off + 2u + byte_base); uint p0 = uint(qs[0]); uint p1 = uint(qs[1]); uint p2 = uint(qs[2]); uint p3 = uint(qs[3]); uint shift0 = high ? 4u : 0u; uint shift1 = shift0 + 8u; float a0 = x0 * float(int((p0 >> shift0) & 15u) - 8) + x1 * float(int((p0 >> shift1) & 15u) - 8); float a1 = x2 * float(int((p1 >> shift0) & 15u) - 8) + x3 * float(int((p1 >> shift1) & 15u) - 8); float a2 = x4 * float(int((p2 >> shift0) & 15u) - 8) + x5 * float(int((p2 >> shift1) & 15u) - 8); float a3 = x6 * float(int((p3 >> shift0) & 15u) - 8) + x7 * float(int((p3 >> shift1) & 15u) - 8); acc[row] += d * ((a0 + a1) + (a2 + a3)); } }
    } else {
        uint ix = lane / (NW / NQ); uint il = (lane - ix * (NW / NQ)) * 8u; uint in_row = PerRouteInput ? route * ROW_BLOCKS * 32u : 0u;
        for (uint b = ix; b < ROW_BLOCKS; b += NQ) { float yl[16]; float sumy = 0.0f; uint in_off = in_row + b * 32u + il; ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { float x0 = input[in_off + i]; float x1 = input[in_off + i + 1u]; float x16 = input[in_off + 16u + i]; float x17 = input[in_off + 16u + i + 1u]; sumy += x0 + x1 + x16 + x17; yl[i] = x0; yl[i + 1u] = x1 / 256.0f; yl[i + 8u] = x16 / 16.0f; yl[i + 9u] = x17 / 4096.0f; } ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { uint off = (expert_row + first_o + row) * (ROW_BLOCKS * 18u) + b * 18u; ushort bits = (ushort(weight[off + 1u]) << 8) | ushort(weight[off]); float d = float(as_type<half>(bits)); const device ushort *qs = reinterpret_cast<const device ushort *>(weight + off + 2u) + (il >> 1); float qacc[4] = {0.0f, 0.0f, 0.0f, 0.0f}; ANTFLY_FOR_UNROLL (uint i = 0u; i < 8u; i += 2u) { uint packed = uint(qs[i >> 1]); qacc[0] += yl[i] * float(packed & 0x000Fu); qacc[1] += yl[i + 1u] * float(packed & 0x0F00u); qacc[2] += yl[i + 8u] * float(packed & 0x00F0u); qacc[3] += yl[i + 9u] * float(packed & 0xF000u); } acc[row] += d * (qacc[0] + qacc[1] + qacc[2] + qacc[3] - 8.0f * sumy); } }
    }
}

template<uint EXPERTS, uint TOP_K, uint ROW_BLOCKS, uint OUT_DIM, uint NQ, bool PerRouteInput> __attribute__((always_inline)) inline void q4_0_routed_expert_gemv_impl(device const float *input, device const uchar *weight, device float *output, device const uint *expert_ids, constant antfly_metal_linear_id_params &p, ushort lane, ushort sgitg, uint3 tg, uint groups) {
    const uint NR0 = 4u; const uint NW = 32u; uint first_o = (tg.x * groups + uint(sgitg)) * NR0; uint route = tg.y; if (route >= TOP_K || lane >= NW) return; uint expert = expert_ids[route];
    if (expert >= EXPERTS) { if (lane == 0u) { uint idx = route * OUT_DIM + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) output[idx + row] = 0.0f; } return; }
    uint expert_row = expert * OUT_DIM; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    q4_0_routed_expert_accumulate<ROW_BLOCKS, NQ, PerRouteInput>(input, weight, route, expert_row, first_o, lane, acc);
    ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) acc[row] = simd_sum(acc[row]); if (lane == 0u) { uint idx = route * OUT_DIM + first_o; ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) output[idx + row] = acc[row]; }
}

// Route-weighted reduce epilogue of the same family: computes every top-k
// route's projection for one output tile into threadgroup scratch, then
// folds the routes with the router's weights (and an optional per-expert
// scale) in the stored route order, with FP contraction/reassociation
// disabled for the weighted sum so its order matches a separate projection
// followed by a separate weighted-sum pass exactly.
template<uint EXPERTS, uint TOP_K, uint ROW_BLOCKS, uint OUT_DIM, uint NQ, bool PerRouteInput> __attribute__((always_inline)) inline void q4_0_routed_expert_reduce_epilogue(device const float *input, device const uchar *weight, device const uint *expert_ids, device const float *route_weights, device const float *expert_scale, uint has_expert_scale, device float *output, threadgroup float *route_values, ushort lane, ushort sgitg, uint first_o) {
    const uint NR0 = 4u;
    ANTFLY_FOR_UNROLL (uint route = 0u; route < TOP_K; ++route) {
        uint expert = expert_ids[route]; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        if (expert < EXPERTS) { uint expert_row = expert * OUT_DIM; q4_0_routed_expert_accumulate<ROW_BLOCKS, NQ, PerRouteInput>(input, weight, route, expert_row, first_o, lane, acc); }
        ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) acc[row] = simd_sum(acc[row]); if (lane == 0u) { ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) route_values[(uint(sgitg) * NR0 + row) * TOP_K + route] = acc[row]; }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    if (lane == 0u) { ANTFLY_FOR_UNROLL (uint row = 0u; row < NR0; ++row) { float value = 0.0f; ANTFLY_FOR_UNROLL (uint route = 0u; route < TOP_K; ++route) { uint expert = expert_ids[route]; float scale = has_expert_scale != 0u ? expert_scale[expert] : 1.0f; value += (route_values[(uint(sgitg) * NR0 + row) * TOP_K + route] * scale) * route_weights[route]; } output[first_o + row] = value; } }
    }
}
