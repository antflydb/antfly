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

//! Q4_0 weights against q8_1 activations with integer dot products: CUDA's
//! quantized projection algorithm.
//!
//! The input row is quantized once to 36-byte q8_1 blocks (half scale, two
//! zero bytes, 32 int8 values). Two lanes share a 32-value block, each
//! taking half of it as four `__dp4a` against the weight's centred nibbles,
//! so a warp walks 16 blocks per step. A workgroup owns `columns` adjacent
//! outputs of one input row; its `warps` warps split the row's blocks, sum
//! within the warp, and fold the warp partials in warp order through shared
//! memory. On GB10 this beats the f32-activation row GEMV
//! (`row_gemv.zig`) on every Gemma 4 shape measured, which is why CUDA
//! keeps it.
//!
//! `row_blocks` compiles one weight shape's row length in: the entry takes
//! only `dst`, `q8_input` and `weight`, reads row 0 and skips the column
//! bounds checks (the shape's `out_dim` is a multiple of `columns`).
//!
//! Launch contract:
//!
//! | kernel | buffers | grid | threads |
//! |--------|---------|------|---------|
//! | linear | dst, q8_input, weight, rows, in_dim, out_dim | ceil(out_dim / columns), rows | 32 * warps |
//! | fixed  | dst, q8_input, weight | out_dim / columns | 32 * warps |
//!
//! The pieces render CUDA only: the plain entries, the column partial and
//! warp-ordered store, the pair and pair-activation impls, and the phases
//! (column walks, pair dots, multi-row loops, workgroup tiles) that the
//! QKV, multi-row, prefetch and routed families splice. Each renders the
//! artifact's existing text byte for byte, so the compiled kernels do not
//! change; `zig build tile-kernel-codegen -- --check` proves the text.

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Projection = struct {
    name: []const u8,
    /// Adjacent outputs per workgroup.
    columns: u32 = 4,
    /// Warps splitting one row's blocks.
    warps: u32,
    /// One weight shape's row length in Q4_0 blocks; null reads `in_dim`.
    row_blocks: ?u32 = null,
    /// Declare the column count as a `cols` constant (the tile8 entry's text).
    named_columns: bool = false,
};

/// The plain projections: one output per column, f32 result.
pub const plain = [_]Projection{
    .{ .name = "antfly_linear_q4_0_q8_1_f32_tile4", .warps = 4 },
    .{ .name = "antfly_linear_q4_0_q8_1_f32_tile4_e4b_attn_2048", .warps = 4, .row_blocks = 64 },
    .{ .name = "antfly_linear_q4_0_q8_1_f32_tile4_e4b_attn_4096", .warps = 4, .row_blocks = 128 },
    .{ .name = "antfly_linear_q4_0_q8_1_f32_tile4_w8", .warps = 8 },
    .{ .name = "antfly_linear_q4_0_q8_1_f32_tile4_w8_e4b_down", .warps = 8, .row_blocks = 320 },
    .{ .name = "antfly_linear_q4_0_q8_1_f32_tile4_w10_e4b_down", .warps = 10, .row_blocks = 320 },
    .{ .name = "antfly_linear_q4_0_q8_1_f32_tile8", .columns = 8, .warps = 4, .named_columns = true },
};

pub fn find(comptime name: []const u8) Projection {
    for (plain) |p| if (std.mem.eql(u8, p.name, name)) return p;
    @compileError("no Q4_0 x q8_1 projection named " ++ name);
}

/// The CUDA entry for `p`.
pub fn renderCuda(comptime p: Projection) []const u8 {
    if (p.columns == 0 or p.warps == 0) @compileError("a projection needs columns and warps");
    const columns = fmt("{d}", .{p.columns});
    const warps = fmt("{d}", .{p.warps});
    if (p.row_blocks) |row_blocks| return template.render(
        \\extern "C" __global__ void {{name}}(
        \\    float* dst,
        \\    const unsigned char* q8_input,
        \\    const unsigned char* weight
        \\) {
        \\    const unsigned int cols = {{columns}}u;
        \\    const unsigned int row_blocks = {{row_blocks}}u;
        \\    unsigned int col_tile = blockIdx.x * cols;
        \\    unsigned int tid = threadIdx.x;
        \\    unsigned int lane = tid & 31u;
        \\    unsigned int warp = tid >> 5;
        \\    __shared__ float warp_partial[{{columns}}][{{warps}}];
        \\    float acc[{{columns}}];
        \\    antfly_q4_0_q8_1_cols_partial<{{columns}}u>(acc, q8_input, weight, 0u, row_blocks, 0u, col_tile, true, tid);
        \\    antfly_store_q4_0_cols_warp_sum_warps<{{columns}}u, {{warps}}u, true, true>(dst, 0u, 0u, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
        \\}
        \\
    , .{ .name = p.name, .columns = columns, .warps = warps, .row_blocks = fmt("{d}", .{row_blocks}) });
    return template.render(
        \\extern "C" __global__ void {{name}}(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
        \\{{col_tile}}
        \\    unsigned int row = blockIdx.y;
        \\    if (row >= rows) return;
        \\    unsigned int tid = threadIdx.x;
        \\    unsigned int lane = tid & 31u;
        \\    unsigned int warp = tid >> 5;
        \\    unsigned int row_blocks = in_dim / 32u;
        \\    __shared__ float warp_partial[{{columns}}][{{warps}}];
        \\    float acc[{{columns}}];
        \\    bool full_tile = col_tile + {{last}}u < out_dim;
        \\    antfly_q4_0_q8_1_cols_partial<{{columns}}u>(acc, q8_input, weight, row, row_blocks, out_dim, col_tile, full_tile, tid);
        \\    antfly_store_q4_0_cols_warp_sum_warps<{{columns}}u, {{warps}}u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
        \\}
        \\
    , .{
        .name = p.name,
        .columns = columns,
        .warps = warps,
        .last = fmt("{d}", .{p.columns - 1}),
        .col_tile = if (p.named_columns)
            fmt("    const unsigned int cols = {d}u;\n    unsigned int col_tile = blockIdx.x * cols;", .{p.columns})
        else
            fmt("    unsigned int col_tile = blockIdx.x * {d}u;", .{p.columns}),
    });
}

// The column walk every Q4_0 x q8_1 projection shares: `count` adjacent
// outputs from `weight` rows `col_tile..`, two lanes per q8_1 block, the
// partial tile checked against `out_dim`. Ends inside the block loop.
const column_loop =
    \\    #pragma unroll
    \\    for (unsigned int c = 0; c < {{count}}; ++c) acc[c] = 0.0f;
    \\
    \\    unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
    \\        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
    \\#include "../kernels/q4_q8_half_block_load.cuh"
    \\
    \\        if (full_tile) {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < {{count}}; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
    \\                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\            }
    \\        } else {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < {{count}}; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                if (col < out_dim) {
    \\                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
    \\                    acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\                }
    \\            }
    \\        }
    \\
;

const store_columns =
    \\template <unsigned int COLS, unsigned int WARPS, bool Checked = true, bool FullTile = false>
    \\__device__ __forceinline__ void antfly_store_q4_0_cols_warp_sum_warps(
    \\    float* dst,
    \\    unsigned int row,
    \\    unsigned int out_dim,
    \\    unsigned int col_tile,
    \\    const float* acc,
    \\    float* warp_partial,
    \\    unsigned int tid,
    \\    unsigned int lane,
    \\    unsigned int warp
    \\) {
    \\    #pragma unroll
    \\    for (unsigned int c = 0; c < COLS; ++c) {
    \\        float sum = antfly_device_warp_reduce_sum(acc[c]);
    \\        if (lane == 0u && (!Checked || warp < WARPS)) warp_partial[c * WARPS + warp] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (tid == 0u) {
    \\        #pragma unroll
    \\        for (unsigned int c = 0; c < COLS; ++c) {
    \\            unsigned int col = col_tile + c;
    \\            if (FullTile || col < out_dim) {
    \\                float y = 0.0f;
    \\                #pragma unroll
    \\                for (unsigned int w = 0; w < WARPS; ++w) y += warp_partial[c * WARPS + w];
    \\                dst[row * out_dim + col] = y;
    \\            }
    \\        }
    \\    }
    \\}
    \\
;

const columns_partial_head =
    \\template<unsigned int Cols>
    \\__device__ __forceinline__ void antfly_q4_0_q8_1_cols_partial(
    \\    float (&acc)[Cols], const unsigned char* q8_input, const unsigned char* weight,
    \\    unsigned int row, unsigned int row_blocks, unsigned int out_dim,
    \\    unsigned int col_tile, bool full_tile, unsigned int tid
    \\) {
    \\
;

const pair_head =
    \\template<unsigned int Warps>
    \\__device__ __forceinline__ void antfly_q4_0_pair_q8_1_tile4_impl(
    \\    float* dst_a,
    \\    float* dst_b,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight_a,
    \\    const unsigned char* weight_b,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim
    \\) {
    \\    const unsigned int cols = 4u;
    \\    unsigned int tiles = (out_dim + cols - 1u) / cols;
    \\    unsigned int tiles_per_row = tiles * 2u;
    \\    unsigned int global = blockIdx.x;
    \\    unsigned int row = global / tiles_per_row;
    \\    if (row >= rows) return;
    \\    unsigned int tile_local = global - row * tiles_per_row;
    \\    unsigned int projection = tile_local / tiles;
    \\    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    \\    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    \\    float* dst = projection == 0u ? dst_a : dst_b;
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    unsigned int row_blocks = in_dim / 32u;
    \\    __shared__ float warp_partial[4][Warps];
    \\    float acc[4];
    \\    bool full_tile = col_tile + 3u < out_dim;
    \\
;

/// The device helpers the entries call: the warp-ordered column store, the
/// column partial, and the pair projection (two weights selected by the
/// workgroup index, one input). Each is one region of the CUDA artifact.
pub const cuda_store_columns: []const u8 = store_columns;
pub const cuda_columns_partial: []const u8 = columns_partial_head ++ template.render(column_loop, .{ .count = "Cols" }) ++ "    }\n}\n";
pub const cuda_pair_impl: []const u8 = pair_head ++ template.render(column_loop, .{ .count = "4u" }) ++
    \\    }
    \\    antfly_store_q4_0_cols_warp_sum_warps<4u, Warps>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
    \\}
    \\
;

// Phases of the pair (gate/up) and multi-row forms, spliced by the CUDA
// families that bind them to a schedule.

/// Gate and up partials of one column against the q8_1 block in registers.
pub const pair_dot =
    \\{{indent}}const unsigned char* gate_bp = weight_gate + ({{index_cast}}col * row_blocks + block) * 18u;
    \\{{indent}}const unsigned char* up_bp = weight_up + ({{index_cast}}col * row_blocks + block) * 18u;
    \\{{indent}}gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\{{indent}}up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
;

/// Original two-plane warp publication; barriers stay with each caller.
/// Routed storage retains const temporaries and its unsigned loop literal.
pub fn pairWarp(comptime cols: []const u8, comptime warps: []const u8, comptime routed: bool) []const u8 {
    return template.render(
        \\    #pragma unroll
        \\    for (unsigned int c = {{zero}}; c < {{cols}}; ++c) {
        \\        {{qualifier}}float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        \\        {{qualifier}}float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        \\        if (lane == 0u && warp < {{warps}}) {
        \\            gate_partial[c][warp] = gate_sum;
        \\            up_partial[c][warp] = up_sum;
        \\        }
        \\    }
    , .{ .cols = cols, .warps = warps, .zero = if (routed) "0u" else "0", .qualifier = if (routed) "const " else "" });
}

/// Ordered warp-partial fold and fused activation/publication. Bounds and
/// output index width belong to the schedule binding, outside this phase.
pub fn pairResult(comptime warps: []const u8, comptime zero: []const u8, comptime destination: []const u8) []const u8 {
    return template.render(
        \\                float gate_y = 0.0f;
        \\                float up_y = 0.0f;
        \\                #pragma unroll
        \\                for (unsigned int w = {{zero}}; w < {{warps}}; ++w) {
        \\                    gate_y += gate_partial[c][w];
        \\                    up_y += up_partial[c][w];
        \\                }
        \\                {{destination}} = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
    , .{ .warps = warps, .zero = zero, .destination = destination });
}

// Preserve the array extents, lane reductions, and full/tail paths of each schedule.
pub const rows =
    \\    #pragma unroll
    \\    for (unsigned int r = 0u; r < rows_per_block; ++r) {
    \\        #pragma unroll
    \\        for (unsigned int c = 0u; c < cols; ++c) acc[r][c] = 0.0f;
    \\    }
    \\
    \\    unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
    \\        float q8_d[{{array_rows}}];
    \\        int q8_low0[{{array_rows}}];
    \\        int q8_high0[{{array_rows}}];
    \\        int q8_low1[{{array_rows}}];
    \\        int q8_high1[{{array_rows}}];
    \\        unsigned int q8_base0 = iqs * 4u;
    \\        unsigned int q8_base1 = q8_base0 + 4u;
    \\        #pragma unroll
    \\        for (unsigned int r = 0u; r < rows_per_block; ++r) {
    \\            unsigned int row = row_base + r;
    \\            if (row < rows) {
    \\                const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
    \\                unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
    \\                q8_d[r] = antfly_half_to_float(q8_d_h);
    \\                const signed char* q8_values = (const signed char*)(q8_bp + 4u);
    \\                q8_low0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0);
    \\                q8_high0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
    \\                q8_low1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1);
    \\                q8_high1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);
    \\            } else {
    \\                q8_d[r] = 0.0f;
    \\                q8_low0[r] = 0;
    \\                q8_high0[r] = 0;
    \\                q8_low1[r] = 0;
    \\                q8_high1[r] = 0;
    \\            }
    \\        }
    \\
    \\        if (full_tile) {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < cols; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
    \\                #pragma unroll
    \\                for (unsigned int r = 0u; r < rows_per_block; ++r) {
    \\                    if (row_base + r < rows) {
    \\                        acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
    \\                    }
    \\                }
    \\            }
    \\        } else {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < cols; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                if (col < out_dim) {
    \\                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
    \\                    #pragma unroll
    \\                    for (unsigned int r = 0u; r < rows_per_block; ++r) {
    \\                        if (row_base + r < rows) {
    \\                            acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
    \\                        }
    \\                    }
    \\                }
    \\            }
    \\        }
    \\    }
    \\
    \\    #pragma unroll
    \\    for (unsigned int r = 0u; r < rows_per_block; ++r) {
    \\        #pragma unroll
    \\        for (unsigned int c = 0u; c < cols; ++c) {
    \\            float sum = antfly_device_warp_reduce_sum(acc[r][c]);
    \\            if (lane == 0u && warp < {{warp_count}}u) warp_partial[r][c][warp] = sum;
    \\        }
    \\    }
    \\    __syncthreads();
    \\    if (tid == 0u) {
    \\        #pragma unroll
    \\        for (unsigned int r = 0u; r < rows_per_block; ++r) {
    \\            unsigned int row = row_base + r;
    \\            if (row < rows) {
    \\                #pragma unroll
    \\                for (unsigned int c = 0u; c < cols; ++c) {
    \\                    unsigned int col = col_tile + c;
    \\                    if (col < out_dim) {
    \\                        float y = 0.0f;
    \\                        #pragma unroll
    \\                        for (unsigned int w = 0u; w < {{warp_count}}u; ++w) y += warp_partial[r][c][w];
    \\                        dst[row * out_dim + col] = y;
    \\                    }
    \\                }
    \\            }
    \\        }
    \\    }
;

/// Gate and up against one q8_1 row, activation(gate) * up per column; one
/// workgroup per row's column tile, `Warps` warps over the row's blocks.
const pair_activation_impl =
    \\template<unsigned int Warps>
    \\__device__ __forceinline__ void antfly_q4_0_pair_activation_q8_1_tile4_impl(
    \\    float* dst,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight_gate,
    \\    const unsigned char* weight_up,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim,
    \\    unsigned int activation
    \\) {
    \\    const unsigned int cols = 4u;
    \\    unsigned int tiles = (out_dim + cols - 1u) / cols;
    \\    unsigned int global = blockIdx.x;
    \\    unsigned int row = global / tiles;
    \\    if (row >= rows) return;
    \\    unsigned int col_tile = (global - row * tiles) * cols;
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    unsigned int row_blocks = in_dim / 32u;
    \\    __shared__ float gate_partial[4][Warps];
    \\    __shared__ float up_partial[4][Warps];
    \\    float gate_acc[4];
    \\    float up_acc[4];
    \\    bool full_tile = col_tile + 3u < out_dim;
    \\    #pragma unroll
    \\    for (unsigned int c = 0; c < 4u; ++c) {
    \\        gate_acc[c] = 0.0f;
    \\        up_acc[c] = 0.0f;
    \\    }
    \\
    \\    unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
    \\        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
    \\#include "../kernels/q4_q8_half_block_load.cuh"
    \\
    \\        if (full_tile) {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < 4u; ++c) {
    \\                unsigned int col = col_tile + c;
    \\{{q4q8_pair_dot_u32_inner}}
    \\            }
    \\        } else {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < 4u; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                if (col < out_dim) {
    \\{{q4q8_pair_dot_u32_tail}}
    \\                }
    \\            }
    \\        }
    \\    }
    \\
    \\{{q4q8_pair_warp_tile4}}
    \\    __syncthreads();
    \\    if (tid == 0u) {
    \\        #pragma unroll
    \\        for (unsigned int c = 0; c < 4u; ++c) {
    \\            unsigned int col = col_tile + c;
    \\            if (full_tile || col < out_dim) {
    \\{{pair_result_row_warps}}
    \\            }
    \\        }
    \\    }
    \\}
    \\
    \\
;

pub const cuda_pair_activation_impl: []const u8 = template.render(pair_activation_impl, .{
    .q4q8_pair_dot_u32_inner = template.render(pair_dot, .{ .indent = "                ", .index_cast = "" }),
    .q4q8_pair_dot_u32_tail = template.render(pair_dot, .{ .indent = "                    ", .index_cast = "" }),
    .q4q8_pair_warp_tile4 = pairWarp("4u", "Warps", false),
    .pair_result_row_warps = pairResult("Warps", "0", "dst[row * out_dim + col]"),
});

/// The column walk with every column checked against `out_dim` (no full-tile
/// fast path), for schedules whose tile may straddle the end.
pub const checked_column_dot =
    \\    unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
    \\        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
    \\#include "../kernels/q4_q8_half_block_load.cuh"
    \\
    \\        #pragma unroll
    \\        for (unsigned int c = 0u; c < cols; ++c) {
    \\            unsigned int col = col_tile + c;
    \\            if (col < out_dim) {
    \\                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
    \\                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\            }
    \\        }
    \\    }
;

/// Which of two projections and which column tile a workgroup owns.
pub const pair_tile =
    \\    unsigned int global = blockIdx.x;
    \\    unsigned int row = global / tiles_per_row;
    \\    if (row >= rows) return;
    \\    unsigned int tile_local = global - row * tiles_per_row;
    \\    unsigned int projection = tile_local / tiles;
    \\    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    \\    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    \\    float* dst = projection == 0u ? dst_a : dst_b;
;

/// Row and tile counts of a packed Q/K/V workgroup grid.
pub const qkv_tile =
    \\    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    \\    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    \\    unsigned int tiles_per_row = q_tiles + kv_tiles * 2u;
    \\    unsigned int global = blockIdx.x;
    \\    unsigned int row = global / tiles_per_row;
    \\    if (row >= rows) return;
    \\    unsigned int tile = global - row * tiles_per_row;
;

/// The Q, K or V weight, output and width a packed QKV tile writes.
pub const qkv_planes =
    \\    const unsigned char* weight;
    \\    float* dst;
    \\    unsigned int out_dim;
    \\    unsigned int col_tile;
    \\    if (tile < q_tiles) {
    \\        weight = weight_q;
    \\        dst = dst_q;
    \\        out_dim = q_out_dim;
    \\        col_tile = tile * cols;
    \\    } else if (tile < q_tiles + kv_tiles) {
    \\        weight = weight_k;
    \\        dst = dst_k;
    \\        out_dim = kv_out_dim;
    \\        col_tile = (tile - q_tiles) * cols;
    \\    } else {
    \\        weight = weight_v;
    \\        dst = dst_v;
    \\        out_dim = kv_out_dim;
    \\        col_tile = (tile - q_tiles - kv_tiles) * cols;
    \\    }
;

/// The multi-row impl (rows of q8_1 input sharing each weight block), a
/// native-program source whose schedule fields the CUDA family binds.
pub const rows_impl_source =
    \\// native-program:entry antfly_q4_0_q8_1_rows_impl
    \\template<unsigned int Rows>
    \\__device__ __forceinline__ void antfly_q4_0_q8_1_rows_impl(
    \\    float* dst,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim
    \\) {
    \\    static_assert(Rows == {{q4q8_linear4_rows}}u || Rows == {{q4q8_linear8_rows}}u, "the two-row operand schedule is independently specialized");
    \\    const unsigned int cols = {{q4q8_linear_columns}}u;
    \\    const unsigned int rows_per_block = Rows;
    \\    unsigned int col_tile = blockIdx.x * cols;
    \\    unsigned int row_base = blockIdx.y * rows_per_block;
    \\    if (row_base >= rows) return;
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    unsigned int row_blocks = in_dim / 32u;
    \\    __shared__ float warp_partial[Rows][{{q4q8_linear_columns}}][{{q4q8_linear_warps}}];
    \\    bool full_tile = col_tile + {{q4q8_linear_last_column}}u < out_dim;
    \\    float acc[Rows][{{q4q8_linear_columns}}];
    \\{{q4q8_rows_linear}}
    \\
    \\}
    \\
    \\
;

/// One output per workgroup with the weight blocks of the next stride
/// prefetched into L2: llama.cpp's mmvq row schedule. Each lane's blocks,
/// per-block dot, warp sum and warp-ordered fold are the column entries',
/// so an entry here matches the column entry with the same `warps` bit for
/// bit; on GB10 it is 6-14% faster on every weight above 6 MB and level
/// below. `pair` multiplies activation(gate) by up as the pair entries do.
///
/// | kernel | grid | threads |
/// |--------|------|---------|
/// | row linear / pair | out_dim, rows | 32 * warps |
pub const Row = struct {
    name: []const u8,
    warps: u32,
    pair: bool,
};

pub const row_entries = [_]Row{
    .{ .name = "antfly_linear_q4_0_q8_1_f32_row_w4", .warps = 4, .pair = false },
    .{ .name = "antfly_linear_q4_0_q8_1_f32_row_w8", .warps = 8, .pair = false },
    .{ .name = "antfly_linear_q4_0_pair_activation_q8_1_f32_row_w4", .warps = 4, .pair = true },
    .{ .name = "antfly_linear_q4_0_pair_activation_q8_1_f32_row_w8", .warps = 8, .pair = true },
};

const row_impl =
    \\template<unsigned int Warps, bool Pair>
    \\__device__ __forceinline__ void antfly_q4_0_q8_1_row_at(
    \\    float* dst,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight_gate,
    \\    const unsigned char* weight_up,
    \\    unsigned int row,
    \\    unsigned int col,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim,
    \\    unsigned int activation
    \\) {
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    unsigned int row_blocks = in_dim / 32u;
    \\    const unsigned char* gate_row = weight_gate + (size_t)col * row_blocks * 18u;
    \\    const unsigned char* up_row = weight_up + (size_t)col * row_blocks * 18u;
    \\    __shared__ float gate_partial[Warps];
    \\    __shared__ float up_partial[Warps];
    \\    float gate_acc = 0.0f;
    \\    float up_acc = 0.0f;
    \\
    \\    unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += Warps * 16u) {
    \\        const unsigned int ahead = block + Warps * 16u;
    \\        if (ahead < row_blocks) {
    \\            asm volatile("prefetch.global.L2 [%0];" :: "l"(gate_row + ahead * 18u));
    \\            if (Pair) asm volatile("prefetch.global.L2 [%0];" :: "l"(up_row + ahead * 18u));
    \\        }
    \\        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
    \\#include "../kernels/q4_q8_half_block_load.cuh"
    \\
    \\        gate_acc += antfly_q4_0_q8_1_partial_mmvq2(gate_row + block * 18u, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\        if (Pair) up_acc += antfly_q4_0_q8_1_partial_mmvq2(up_row + block * 18u, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\    }
    \\
    \\    const float gate_sum = antfly_device_warp_reduce_sum(gate_acc);
    \\    const float up_sum = Pair ? antfly_device_warp_reduce_sum(up_acc) : 0.0f;
    \\    if (lane == 0u) {
    \\        gate_partial[warp] = gate_sum;
    \\        if (Pair) up_partial[warp] = up_sum;
    \\    }
    \\    __syncthreads();
    \\    if (tid == 0u) {
    \\        float gate_y = 0.0f;
    \\        float up_y = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned int w = 0u; w < Warps; ++w) {
    \\            gate_y += gate_partial[w];
    \\            if (Pair) up_y += up_partial[w];
    \\        }
    \\        dst[row * out_dim + col] = Pair ? antfly_decoder_activation_precise_f32(gate_y, activation) * up_y : gate_y;
    \\    }
    \\}
    \\
    \\template<unsigned int Warps, bool Pair>
    \\__device__ __forceinline__ void antfly_q4_0_q8_1_row_impl(
    \\    float* dst,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight_gate,
    \\    const unsigned char* weight_up,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim,
    \\    unsigned int activation
    \\) {
    \\    unsigned int col = blockIdx.x;
    \\    unsigned int row = blockIdx.y;
    \\    if (col >= out_dim || row >= rows) return;
    \\    antfly_q4_0_q8_1_row_at<Warps, Pair>(dst, q8_input, weight_gate, weight_up, row, col, in_dim, out_dim, activation);
    \\}
    \\
;

fn renderRowCuda(comptime r: Row) []const u8 {
    const warps = fmt("{d}", .{r.warps});
    if (r.pair) return template.render(
        \\
        \\extern "C" __global__ void {{name}}(ANTFLY_CUDA_Q8_INPUT_PAIR_ACTIVATION_PARAMS) {
        \\    antfly_q4_0_q8_1_row_impl<{{warps}}u, true>(dst, q8_input, weight_gate, weight_up, rows, in_dim, out_dim, activation);
        \\}
        \\
    , .{ .name = r.name, .warps = warps });
    return template.render(
        \\
        \\extern "C" __global__ void {{name}}(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
        \\    antfly_q4_0_q8_1_row_impl<{{warps}}u, false>(dst, q8_input, weight, weight, rows, in_dim, out_dim, 0u);
        \\}
        \\
    , .{ .name = r.name, .warps = warps });
}

/// The row impl and its four entries, one region of the CUDA artifact.
pub const cuda_rows_prefetch: []const u8 = blk: {
    var out: []const u8 = row_impl;
    for (row_entries) |r| out = out ++ renderRowCuda(r);
    break :blk out;
};

/// The packed Q/K/V projection: `Columns` adjacent outputs of the Q, K or V
/// plane a workgroup's tile index selects, four warps over the row's blocks.
pub const cuda_packed_qkv_impl =
    \\template<unsigned int Columns>
    \\__device__ __forceinline__ void antfly_packed_qkv_projection_impl(    float* dst_q,      float* dst_k,      float* dst_v,      const unsigned char* q8_input,      const unsigned char* weight_q,      const unsigned char* weight_k,      const unsigned char* weight_v,      unsigned int rows,      unsigned int in_dim,      unsigned int q_out_dim,      unsigned int kv_out_dim
    \\){
    \\    const unsigned int cols = Columns;
    \\    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    \\    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    \\    unsigned int tiles_per_row = q_tiles + kv_tiles * 2u;
    \\    unsigned int global = blockIdx.x;
    \\    unsigned int row = global / tiles_per_row;
    \\    if (row >= rows) return;
    \\    unsigned int tile = global - row * tiles_per_row;
    \\
    \\    const unsigned char* weight;
    \\    float* dst;
    \\    unsigned int out_dim;
    \\    unsigned int col_tile;
    \\    if (tile < q_tiles) {
    \\        weight = weight_q;
    \\        dst = dst_q;
    \\        out_dim = q_out_dim;
    \\        col_tile = tile * cols;
    \\    } else if (tile < q_tiles + kv_tiles) {
    \\        weight = weight_k;
    \\        dst = dst_k;
    \\        out_dim = kv_out_dim;
    \\        col_tile = (tile - q_tiles) * cols;
    \\    } else {
    \\        weight = weight_v;
    \\        dst = dst_v;
    \\        out_dim = kv_out_dim;
    \\        col_tile = (tile - q_tiles - kv_tiles) * cols;
    \\    }
    \\
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    unsigned int row_blocks = in_dim / 32u;
    \\    __shared__ float warp_partial[Columns][4];
    \\    float acc[Columns];
    \\    bool full_tile = col_tile + Columns - 1u < out_dim;
    \\    #pragma unroll
    \\    for (unsigned int c = 0; c < cols; ++c) acc[c] = 0.0f;
    \\
    \\    unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
    \\        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
    \\#include "../kernels/q4_q8_half_block_load.cuh"
    \\
    \\        if (Columns == 8u && full_tile) {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < cols; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
    \\                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\            }
    \\        } else {
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < cols; ++c) {
    \\                unsigned int col = col_tile + c;
    \\                if (col < out_dim) {
    \\                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
    \\                    acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\                }
    \\            }
    \\        }
    \\    }
    \\    antfly_store_q4_0_cols_warp_sum_warps<Columns, 4u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
    \\}
;

/// Q/K/V as three single-row projections in one launch: one output per
/// workgroup, the grid's first axis running over Q, then K, then V. Four
/// warps, as the packed tile8 entry has, so the bits are the same.
pub const cuda_qkv_row_w4 =
    \\extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_q8_1_f32_row_w4(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    \\    unsigned int col = blockIdx.x;
    \\    unsigned int row = blockIdx.y;
    \\    if (row >= rows) return;
    \\    if (col < q_out_dim) {
    \\        antfly_q4_0_q8_1_row_at<4u, false>(dst_q, q8_input, weight_q, weight_q, row, col, in_dim, q_out_dim, 0u);
    \\        return;
    \\    }
    \\    col -= q_out_dim;
    \\    if (col < kv_out_dim) {
    \\        antfly_q4_0_q8_1_row_at<4u, false>(dst_k, q8_input, weight_k, weight_k, row, col, in_dim, kv_out_dim, 0u);
    \\        return;
    \\    }
    \\    col -= kv_out_dim;
    \\    if (col < kv_out_dim) antfly_q4_0_q8_1_row_at<4u, false>(dst_v, q8_input, weight_v, weight_v, row, col, in_dim, kv_out_dim, 0u);
    \\}
    \\
;

/// Threads per workgroup for `p`.
pub fn threads(comptime p: Projection) u32 {
    return 32 * p.warps;
}

test "q4 q8 projections render their schedule" {
    const tile4 = comptime renderCuda(find("antfly_linear_q4_0_q8_1_f32_tile4_w8"));
    try std.testing.expect(std.mem.indexOf(u8, tile4, "warp_partial[4][8]") != null);
    try std.testing.expect(std.mem.indexOf(u8, tile4, "antfly_store_q4_0_cols_warp_sum_warps<4u, 8u>") != null);
    try std.testing.expect(std.mem.indexOf(u8, tile4, "col_tile + 3u < out_dim") != null);
    const fixed = comptime renderCuda(find("antfly_linear_q4_0_q8_1_f32_tile4_w10_e4b_down"));
    try std.testing.expect(std.mem.indexOf(u8, fixed, "const unsigned int row_blocks = 320u;") != null);
    try std.testing.expect(std.mem.indexOf(u8, fixed, "<4u, 10u, true, true>") != null);
    try std.testing.expectEqual(@as(u32, 320), comptime threads(find("antfly_linear_q4_0_q8_1_f32_tile4_w10_e4b_down")));
    try std.testing.expect(std.mem.indexOf(u8, cuda_rows_prefetch, "antfly_q4_0_q8_1_row_impl<8u, true>(dst, q8_input, weight_gate, weight_up") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda_rows_prefetch, "antfly_q4_0_q8_1_row_impl<4u, false>(dst, q8_input, weight, weight") != null);
}
