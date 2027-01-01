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
    threadgroup atomic_uint first_lane[128];
    atomic_store_explicit(&first_lane[tid], 128u, memory_order_relaxed);
    for (uint group = 0; group < 4; ++group) atomic_store_explicit(&counts[group][tid], 0u, memory_order_relaxed);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const uint route = block * 128u + tid;
    const uint id = route < s.rows * s.top_k ? ids[route] : 128u;
    if (id < 128u) {
        atomic_fetch_add_explicit(&counts[simd][id], 1u, memory_order_relaxed);
        atomic_fetch_min_explicit(&first_lane[id], tid, memory_order_relaxed);
    }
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
    histogram[block * 128u + tid] = count | (atomic_load_explicit(&first_lane[tid], memory_order_relaxed) << 8);
}

// A lane owns one expert. The request runtime visits active experts in order
// of first selection. Keep that order through projection and scatter-add.
kernel void compact_expert_runs(device uint *histogram [[buffer(0)]],
                                device ExpertRun *runs [[buffer(1)]],
                                device uint2 *tiles [[buffer(2)]],
                                constant RouteShape &s [[buffer(3)]],
                                uint expert [[thread_index_in_threadgroup]]) {
    const uint blocks = (s.rows * s.top_k + 127u) / 128u;
    uint count = 0;
    uint first = s.rows * s.top_k + expert;
    for (uint block = 0; block < blocks; ++block) {
        const uint ix = block * 128u + expert;
        const uint entry = histogram[ix];
        const uint n = entry & 255u;
        if (n && !count) first = block * 128u + (entry >> 8);
        histogram[ix] = count;
        count += n;
    }
#if defined(ANTFLY_TILED_SHORT_EXPERT_RUNS)
    constexpr uint short_limit = 0;
#else
    constexpr uint short_limit = 8;
#endif
    const uint nt = count > short_limit ? (count + s.tile_rows - 1) / s.tile_rows : 0;
    threadgroup uint3 contributions[128];
    contributions[expert] = uint3(first, count, nt);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    uint start = 0, tile = 0;
    for (uint other = 0; other < 128; ++other) {
        uint3 peer = contributions[other];
        if (peer.x < first) { start += peer.y; tile += peer.z; }
    }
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

// Publish the packed eight-word plane ABI used by q4_0_f32_grouped_projection_32x64.
// The x/y/z indirect grid is written by the last nonempty run in first-use order.
inline bool has_q4_half_tile_tail(ExpertRun run) {
    const uint remainder = run.count % 32u;
    return run.tiles != 0 && remainder != 0 && remainder <= 16u;
}

template<bool SplitTails> inline void publish_q4_projection_directory(device const ExpertRun *runs,
                                          device uint *planes,
                                          device uint2 *projection_tiles,
                                          device uint *grid,
                                          device uint2 *short_rows,
                                          constant uint4 &shape,
                                          device uint *down_planes,
                                          device uint *down_grid,
                                          device uint2 *tail_tiles, device uint *tail_grid, uint expert) {
    const ExpertRun run = runs[expert];
    device uint *plane = planes + 8u * expert;
    plane[0] = run.count;
    plane[1] = run.count ? shape.x : 0;
    plane[2] = run.count ? shape.y : 0;
    plane[3] = plane[1] / 32u;
    plane[4] = plane[5] = 0;
    plane[6] = run.count ? run.start : 0;
    plane[7] = run.count ? expert : 0;
    device uint *down = down_planes + 8u * expert;
    down[0] = plane[0];
    down[1] = plane[2];
    down[2] = plane[1];
    down[3] = plane[2] / 32u;
    down[4] = down[5] = 0;
    down[6] = plane[6];
    down[7] = plane[7];
    const bool tail = SplitTails && has_q4_half_tile_tail(run);
    uint preceding_tails = 0;
    if constexpr (SplitTails) {
        if (run.count == 0) return;
        for (uint i = 0; i < 128; ++i) {
            const ExpertRun other = runs[i];
            if (other.start < run.start && has_q4_half_tile_tail(other)) ++preceding_tails;
        }
        // Both grids visit the same disjoint row spans as the original 32-row
        // directory. A tail tile index is expressed in units of 16 rows.
        if (tail) tail_tiles[preceding_tails] = uint2(expert, 2u * (run.tiles - 1u));
    }
    for (uint i = 0; i < run.tiles - uint(tail); ++i)
        projection_tiles[run.tile_start - preceding_tails + i] = uint2(expert, i);
    const bool last = run.count && run.start + run.count == shape.z;
    const bool use_short = run.count && run.tiles == 0;
    uint short_start = 0;
    if (last || use_short) {
        for (uint i = 0; i < 128; ++i) {
            const ExpertRun other = runs[i];
            if (other.tiles == 0 && other.start < run.start) short_start += other.count;
        }
        if (use_short) {
            for (uint row = 0; row < run.count; ++row)
                short_rows[short_start + row] = uint2(run.start + row, expert);
        }
    }
    if (last) {
        grid[3] = shape.y / 8u;
        grid[4] = short_start + (use_short ? run.count : 0);
        grid[5] = 1;
        grid[0] = shape.y / 64u;
        const uint tails = preceding_tails + uint(tail);
        grid[1] = run.tile_start + run.tiles - tails;
        grid[2] = 1;
        if constexpr (SplitTails) {
            tail_grid[0] = shape.y / 64u;
            tail_grid[1] = tails;
            tail_grid[2] = 1;
            tail_grid[3] = shape.x / 64u;
            tail_grid[4] = tails;
            tail_grid[5] = 1;
        }
        down_grid[0] = shape.x / 64u;
        down_grid[1] = grid[1];
        down_grid[2] = 1;
        down_grid[3] = shape.x / 8u;
        down_grid[4] = grid[4];
        down_grid[5] = 1;
    }
}

kernel void write_q4_projection_directory(device const ExpertRun *runs [[buffer(0)]],
                                          device uint *planes [[buffer(1)]],
                                          device uint2 *projection_tiles [[buffer(2)]],
                                          device uint *grid [[buffer(3)]],
                                          device uint2 *short_rows [[buffer(4)]],
                                          constant uint4 &shape [[buffer(5)]],
                                          device uint *down_planes [[buffer(6)]],
                                          device uint *down_grid [[buffer(7)]],
                                          uint expert [[thread_position_in_grid]]) {
    publish_q4_projection_directory<false>(runs, planes, projection_tiles, grid, short_rows, shape, down_planes, down_grid, nullptr, nullptr, expert);
}

kernel void write_q4_split_tail_projection_directory(device const ExpertRun *runs [[buffer(0)]],
                                          device uint *planes [[buffer(1)]],
                                          device uint2 *projection_tiles [[buffer(2)]],
                                          device uint *grid [[buffer(3)]],
                                          device uint2 *short_rows [[buffer(4)]],
                                          constant uint4 &shape [[buffer(5)]],
                                          device uint *down_planes [[buffer(6)]],
                                          device uint *down_grid [[buffer(7)]],
                                          device uint2 *tail_tiles [[buffer(8)]],
                                          device uint *tail_grid [[buffer(9)]],
                                          uint expert [[thread_position_in_grid]]) {
    publish_q4_projection_directory<true>(runs, planes, projection_tiles, grid, short_rows, shape, down_planes, down_grid, tail_tiles, tail_grid, expert);
}

kernel void gather_projection_rows(device const uint *forward [[buffer(0)]],
                                   device const uint4 *input [[buffer(1)]],
                                   device uint4 *packed [[buffer(2)]],
                                   constant uint4 &shape [[buffer(3)]],
                                   uint gid [[thread_position_in_grid]]) {
    const uint width = shape.x / 4u;
    if (gid >= shape.z * width) return;
    const uint source = forward[gid / width] / shape.w;
    packed[gid] = input[source * width + gid % width];
}

// In the runtime the scatter table is built by walking the grouped projections
// in increasing row order. Sorting each token's eight inverse positions gives
// that same addition order, including when expert IDs are non-monotonic.
kernel void prepare_eight_route_scatter(device const uint *inverse [[buffer(0)]],
                                        device const uint *ids [[buffer(1)]],
                                        device const float *weights [[buffer(2)]],
                                        device const float *expert_scales [[buffer(3)]],
                                        device uint *table [[buffer(4)]],
                                        device float *grouped_weights [[buffer(5)]],
                                        constant uint &rows [[buffer(6)]],
                                        uint row [[thread_position_in_grid]]) {
    if (row >= rows) return;
    uint sorted[8];
    for (uint k = 0; k < 8; ++k) {
        uint slot = 8 * row + k;
        uint position = inverse[slot];
        grouped_weights[position] = weights[slot] * expert_scales[ids[slot]];
        uint i = k;
        while (i && sorted[i - 1] > position) {
            sorted[i] = sorted[i - 1];
            --i;
        }
        sorted[i] = position;
    }
    table[row] = 8 * row;
    if (row + 1 == rows) table[rows] = 8 * rows;
    for (uint k = 0; k < 8; ++k) table[rows + 1 + 8 * row + k] = sorted[k];
}
