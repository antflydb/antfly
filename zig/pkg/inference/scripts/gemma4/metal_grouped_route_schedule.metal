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

#include <metal_stdlib>
using namespace metal;

struct RouteShape { uint rows, experts, top_k, tile_rows; };
struct ExpertRun { uint start, count, tile_start, tiles; };

// Each route block writes its expert histogram and each route's stable local
// rank. SIMD-group-local counters avoid contention across the threadgroup.
kernel void index_expert_routes(device const uint *ids [[buffer(0)]],
                                device uint *ranks [[buffer(1)]],
                                device uint *histogram [[buffer(2)]],
                                constant RouteShape &s [[buffer(3)]],
                                uint block [[threadgroup_position_in_grid]],
                                uint tid [[thread_index_in_threadgroup]],
                                uint lane [[thread_index_in_simdgroup]],
                                uint simd [[simdgroup_index_in_threadgroup]]) {
    // The validated shape has 128 experts, four 32-lane SIMD groups per block.
    threadgroup atomic_uint counts[4][128];
    for (uint group = 0; group < 4; ++group) atomic_store_explicit(&counts[group][tid], 0u, memory_order_relaxed);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const uint route = block * 128u + tid;
    const uint id = route < s.rows * s.top_k ? ids[route] : 128u;
    if (id < 128u) atomic_fetch_add_explicit(&counts[simd][id], 1u, memory_order_relaxed);
    uint before = 0;
    for (ushort j = 0; j < 32; ++j) {
        const uint peer = simd_shuffle(id, j);
        before += uint(j < lane && peer == id);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    if (id < 128u) {
        for (uint prior = 0; prior < simd; ++prior) before += atomic_load_explicit(&counts[prior][id], memory_order_relaxed);
        ranks[route] = before;
    }
    uint count = 0;
    for (uint group = 0; group < 4; ++group) count += atomic_load_explicit(&counts[group][tid], memory_order_relaxed);
    histogram[block * 128u + tid] = count;
}

// A lane owns one expert. The four SIMD groups scan expert totals to publish
// the same expert order and small-run / matrix-tile boundary as the CPU path.
kernel void compact_expert_runs(device uint *histogram [[buffer(0)]],
                                device ExpertRun *runs [[buffer(1)]],
                                device uint2 *tiles [[buffer(2)]],
                                constant RouteShape &s [[buffer(3)]],
                                uint expert [[thread_index_in_threadgroup]],
                                uint lane [[thread_index_in_simdgroup]],
                                uint simd [[simdgroup_index_in_threadgroup]]) {
    const uint blocks = (s.rows * s.top_k + 127u) / 128u;
    uint count = 0;
    for (uint block = 0; block < blocks; ++block) {
        const uint ix = block * 128u + expert;
        const uint n = histogram[ix]; histogram[ix] = count; count += n;
    }
    const uint nt = count > 8 ? (count + s.tile_rows - 1) / s.tile_rows : 0;
    uint start = simd_prefix_exclusive_sum(count), tile = simd_prefix_exclusive_sum(nt);
    const uint total = simd_sum(count), tile_total = simd_sum(nt);
    threadgroup uint2 totals[4];
    if (lane == 0) totals[simd] = uint2(total, tile_total);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint prior = 0; prior < simd; ++prior) { start += totals[prior].x; tile += totals[prior].y; }
    runs[expert] = {start, count, tile, nt};
    for (uint t = 0; t < nt; ++t) tiles[tile+t] = uint2(expert, t*s.tile_rows);
}

kernel void scatter_sorted_routes(device const uint *ids [[buffer(0)]],
                                  device const uint *ranks [[buffer(1)]],
                                  device const uint *offsets [[buffer(2)]],
                                  device const ExpertRun *runs [[buffer(3)]],
                                  device uint *forward [[buffer(4)]],
                                  device uint *inverse [[buffer(5)]],
                                  constant RouteShape &s [[buffer(6)]],
                                  uint route [[thread_position_in_grid]]) {
    if (route >= s.rows * s.top_k) return;
    const uint expert = ids[route];
    const uint sorted = runs[expert].start + offsets[(route/128u)*128u + expert] + ranks[route];
    forward[sorted] = route; inverse[route] = sorted;
}

// Consume the stable order with the actual Gemma 4 A4B FP32 input row width.
kernel void gather_expert_inputs(device const uint *forward [[buffer(0)]],
                                 device const uint4 *input [[buffer(1)]],
                                 device uint4 *packed [[buffer(2)]],
                                 constant RouteShape &s [[buffer(3)]],
                                 uint gid [[thread_position_in_grid]]) {
    const uint width4 = 2816u / 4u;
    if (gid >= s.rows*s.top_k*width4) return;
    const uint route = forward[gid/width4];
    packed[gid] = input[(route/s.top_k)*width4 + gid%width4];
}
