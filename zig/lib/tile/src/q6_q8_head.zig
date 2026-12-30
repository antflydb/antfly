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

//! Q6_K vocabulary head against a q8_1 row, argmax per eight-column tile:
//! the first stage of CUDA's greedy head.
//!
//! A workgroup owns eight adjacent columns. Their weights are one
//! contiguous span (8 * row_blocks * 210 bytes, 16-byte aligned because
//! 8 * 210 is a multiple of 16), so the workgroup copies the span into
//! shared memory with 16-byte loads before any arithmetic. Q6_K blocks
//! themselves are only 2-byte aligned, which held the direct kernel to
//! 2-byte global loads and about 185 GB/s on GB10; staged, the same tile
//! reaches 235-240 GB/s.
//!
//! The arithmetic is the direct kernel's: a lane task is one sixteen-value
//! sub-block of one Q6_K block (`row_blocks * 16` tasks, at most
//! `warps * 32`), four `__dp4a` against the q8_1 values times
//! `q8_d * sub_scale`. `groups` groups of `warps` warps split the eight
//! columns, group g taking columns g, g + groups, and so on; within a group
//! the lanes and warps cover the tasks exactly as the direct kernel's
//! threads do, the warp sums use the same shuffle tree and the warp
//! partials fold in warp order. Every column value, and so every tile's
//! (value, index), matches the direct kernel bit for bit.
//!
//! Launch contract:
//!
//! | kernel | grid | threads | shared |
//! |--------|------|---------|--------|
//! | staged | rows * ceil(out_dim / 8) | 32 * warps * groups | static, 8 * max_row_blocks * 210 bytes |
//! | staged F32 | rows * ceil(out_dim / 8) | 32 * warps * groups | static, 8 * max_row_blocks * 210 bytes |

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Head = struct {
    name: []const u8,
    /// Warps covering one column's lane tasks (row_blocks * 16 <= 32 * warps).
    warps: u32,
    /// Column groups; a power of two dividing 8.
    groups: u32,
    /// Largest row length in Q6_K blocks the shared tile holds.
    max_row_blocks: u32,

    pub fn threads(comptime h: Head) u32 {
        return 32 * h.warps * h.groups;
    }
};

pub const heads = [_]Head{
    // Gemma 4 E2B (1536 wide) and anything up to six blocks.
    .{ .name = "antfly_linear_q6_k_q8_1_argmax_rows_stage1_staged_rb6", .warps = 3, .groups = 8, .max_row_blocks = 6 },
    // Gemma 4 E4B (2560 wide) and anything up to ten blocks.
    .{ .name = "antfly_linear_q6_k_q8_1_argmax_rows_stage1_staged_rb10", .warps = 5, .groups = 4, .max_row_blocks = 10 },
};

/// Full F32 logits from the same staged tile: the sampled head, and the
/// greedy head while a step needs its logits. Each column is the direct
/// `antfly_linear_q6_k_q8_1_f32_tile8_e4b` value bit for bit (same tasks,
/// shuffle tree and warp-order fold from the first partial).
pub const f32_heads = [_]Head{
    .{ .name = "antfly_linear_q6_k_q8_1_f32_rows_staged_rb10", .warps = 5, .groups = 4, .max_row_blocks = 10 },
};

pub fn find(comptime name: []const u8) Head {
    for (heads ++ f32_heads) |h| if (std.mem.eql(u8, h.name, name)) return h;
    @compileError("no Q6_K head named " ++ name);
}

/// The staged tile and the column products, shared by every entry: each
/// workgroup's warp partials for its eight columns, folded in warp order by
/// the entry's epilogue (argmax per tile, or the F32 logits).
const staged_partials =
    \\    const unsigned int cols = 8u;
    \\    const unsigned int group_threads = Warps * 32u;
    \\    unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    \\    unsigned int global_tile = blockIdx.x;
    \\    unsigned int row = col_tiles == 0u ? 0u : global_tile / col_tiles;
    \\    unsigned int col_tile = (global_tile - row * col_tiles) * cols;
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int group = tid / group_threads;
    \\    unsigned int task = tid - group * group_threads;
    \\    unsigned int lane = task & 31u;
    \\    unsigned int warp = task >> 5;
    \\    unsigned int row_blocks = in_dim / 256u;
    \\    unsigned int q8_row_blocks = in_dim / 32u;
    \\    unsigned int task_count = row_blocks * 16u;
    \\    __shared__ float warp_partial[8][Warps];
    \\    __shared__ __align__(16) unsigned char tile[8u * MaxRowBlocks * 210u];
    \\    const unsigned int column_bytes = row_blocks * 210u;
    \\    const unsigned int tile_bytes = cols * column_bytes;
    \\    const unsigned char* tile_weight = weight + (size_t)col_tile * column_bytes;
    \\    if (col_tile + 7u < out_dim) {
    \\        const uint4* src = (const uint4*)tile_weight;
    \\        uint4* dst = (uint4*)tile;
    \\        for (unsigned int i = tid; i < tile_bytes / 16u; i += blockDim.x) dst[i] = src[i];
    \\    } else {
    \\        for (unsigned int i = tid; i < tile_bytes; i += blockDim.x) {
    \\            tile[i] = col_tile + i / column_bytes < out_dim ? tile_weight[i] : (unsigned char)0;
    \\        }
    \\    }
    \\    __syncthreads();
    \\    float acc[8u / Groups];
    \\    #pragma unroll
    \\    for (unsigned int i = 0u; i < 8u / Groups; ++i) acc[i] = 0.0f;
    \\    if (row < rows && task < task_count) {
    \\        unsigned int block = task / 16u;
    \\        unsigned int sub = task - block * 16u;
    \\        unsigned int q8_sub_block = sub >> 1u;
    \\        unsigned int q8_lane_base = (sub & 1u) * 16u;
    \\        const unsigned char* q8_bp = input_q8_1 + (row * q8_row_blocks + block * 8u + q8_sub_block) * 36u;
    \\        unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
    \\        float q8_d = antfly_half_to_float(q8_d_h);
    \\        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
    \\        int q8_pack0 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 0u);
    \\        int q8_pack1 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 4u);
    \\        int q8_pack2 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 8u);
    \\        int q8_pack3 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 12u);
    \\        #pragma unroll
    \\        for (unsigned int i = 0u; i < 8u / Groups; ++i) {
    \\            unsigned int c = group + i * Groups;
    \\            if (col_tile + c < out_dim) {
    \\                const unsigned char* bp = tile + (c * row_blocks + block) * 210u;
    \\                int sumi = 0;
    \\                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 0u), q8_pack0, sumi);
    \\                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 4u), q8_pack1, sumi);
    \\                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 8u), q8_pack2, sumi);
    \\                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 12u), q8_pack3, sumi);
    \\                acc[i] = (q8_d * antfly_q6k_sub_scale_f32(bp, sub)) * (float)sumi;
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned int i = 0u; i < 8u / Groups; ++i) {
    \\        float sum = antfly_device_warp_reduce_sum(acc[i]);
    \\        if (lane == 0u) warp_partial[group + i * Groups][warp] = sum;
    \\    }
    \\    __syncthreads();
    \\
;

const impl =
    \\template<unsigned int Warps, unsigned int Groups, unsigned int MaxRowBlocks>
    \\__device__ __forceinline__ void antfly_q6_k_q8_1_argmax_staged_impl(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
    \\
++ staged_partials ++
    \\    if (tid == 0u) {
    \\        float best_value = -3.402823466e+38f;
    \\        unsigned int best_index = 0xffffffffu;
    \\        if (row < rows) {
    \\            for (unsigned int c = 0u; c < cols; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                if (col >= out_dim) continue;
    \\                float value = 0.0f;
    \\                #pragma unroll
    \\                for (unsigned int w = 0u; w < Warps; ++w) value += warp_partial[c][w];
    \\                bool suppressed = false;
    \\                for (unsigned int j = 0u; j < suppress_count; ++j) {
    \\                    int token_id = suppress_token_ids[j];
    \\                    if (token_id >= 0 && (unsigned int)token_id == col) {
    \\                        suppressed = true;
    \\                        break;
    \\                    }
    \\                }
    \\                if (suppressed) continue;
    \\                if (value > best_value || (value == best_value && col < best_index)) {
    \\                    best_value = value;
    \\                    best_index = col;
    \\                }
    \\            }
    \\        }
    \\        partial_values[global_tile] = best_value;
    \\        partial_indices[global_tile] = best_index;
    \\    }
    \\}
    \\
;

const f32_impl =
    \\template<unsigned int Warps, unsigned int Groups, unsigned int MaxRowBlocks>
    \\__device__ __forceinline__ void antfly_q6_k_q8_1_f32_staged_impl(float* dst, const unsigned char* input_q8_1, const unsigned char* weight, unsigned int rows, unsigned int in_dim, unsigned int out_dim) {
    \\
++ staged_partials ++
    \\    // Fold from the first warp partial, the direct F32 head's order (no 0.0f seed).
    \\    if (row < rows && tid < cols && col_tile + tid < out_dim) {
    \\        float value = warp_partial[tid][0];
    \\        #pragma unroll
    \\        for (unsigned int w = 1u; w < Warps; ++w) value += warp_partial[tid][w];
    \\        dst[(size_t)row * out_dim + col_tile + tid] = value;
    \\    }
    \\}
    \\
;

fn renderEntry(comptime h: Head) []const u8 {
    if (8 % h.groups != 0) @compileError("groups must divide 8");
    if (h.threads() > 1024) @compileError("a staged head workgroup exceeds 1024 threads");
    return template.render(
        \\
        \\extern "C" __global__ void {{name}}(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
        \\    antfly_q6_k_q8_1_argmax_staged_impl<{{warps}}u, {{groups}}u, {{rows}}u>(partial_values, partial_indices, input_q8_1, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
        \\}
        \\
    , .{ .name = h.name, .warps = fmt("{d}", .{h.warps}), .groups = fmt("{d}", .{h.groups}), .rows = fmt("{d}", .{h.max_row_blocks}) });
}

fn renderF32Entry(comptime h: Head) []const u8 {
    if (8 % h.groups != 0) @compileError("groups must divide 8");
    if (h.threads() > 1024) @compileError("a staged head workgroup exceeds 1024 threads");
    return template.render(
        \\
        \\extern "C" __global__ void {{name}}(float* dst, const unsigned char* input_q8_1, const unsigned char* weight, unsigned int rows, unsigned int in_dim, unsigned int out_dim) {
        \\    antfly_q6_k_q8_1_f32_staged_impl<{{warps}}u, {{groups}}u, {{rows}}u>(dst, input_q8_1, weight, rows, in_dim, out_dim);
        \\}
        \\
    , .{ .name = h.name, .warps = fmt("{d}", .{h.warps}), .groups = fmt("{d}", .{h.groups}), .rows = fmt("{d}", .{h.max_row_blocks}) });
}

/// The impls and their entries, one region of the CUDA artifact.
pub const cuda_source: []const u8 = blk: {
    var out: []const u8 = impl;
    for (heads) |h| out = out ++ renderEntry(h);
    out = out ++ f32_impl;
    for (f32_heads) |h| out = out ++ renderF32Entry(h);
    break :blk out;
};

test "staged Q6_K heads cover their row lengths" {
    inline for (heads) |h| {
        try std.testing.expect(h.max_row_blocks * 16 <= h.warps * 32);
        try std.testing.expect(std.mem.indexOf(u8, cuda_source, h.name) != null);
    }
    try std.testing.expectEqual(@as(u32, 768), comptime find("antfly_linear_q6_k_q8_1_argmax_rows_stage1_staged_rb6").threads());
    inline for (f32_heads) |h| {
        try std.testing.expect(h.max_row_blocks * 16 <= h.warps * 32);
        try std.testing.expect(std.mem.indexOf(u8, cuda_source, h.name ++ "(") != null);
    }
}
