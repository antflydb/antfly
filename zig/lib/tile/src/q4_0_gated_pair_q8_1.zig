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

//! The Q4_0 gated FFN pair with q8_1 activations in and out: `activation(gate
//! x) * (up x)` over GGUF Q4_0 gate and up weights of 2,560 inputs and 10,240
//! outputs, written as q8_1 blocks for the down projection. Five static
//! geometries (rows a block and columns a group) choose the acquisition order
//! and register spelling; each row's integer dots and F32 sums are the same.
//! These are the bodies of five CUDA ABI shells in
//! inference_cuda_kernels.cu (`antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn*`).
const std = @import("std");

const E = struct {
    text: []const u8 = "",
    fn raw(comptime e: *E, comptime t: []const u8) void {
        e.text = e.text ++ t;
    }
    fn add(comptime e: *E, comptime f: []const u8, comptime args: anytype) void {
        e.text = e.text ++ std.fmt.comptimePrint(f, args);
    }
};

const projections = [_][]const u8{ "gate", "up" };
const words = [_][]const u8{ "low0", "high0", "low1", "high1" };
pub const Geometry = enum(u8) {
    single = 1,
    pair = 2,
    columns_first = 4,
    rows_first = 8,
    packed_weights_first = 16,
    pub fn rows(comptime g: Geometry) usize {
        return @backingInt(g);
    }
    pub fn cols(comptime g: Geometry) usize {
        return switch (g) {
            .rows_first => 2,
            .packed_weights_first => 1,
            else => 4,
        };
    }
};
const bases = "unsigned int q8_base0 = iqs * 4u;\nunsigned int q8_base1 = q8_base0 + 4u;\n";
const row_loop = "#pragma unroll\nfor (unsigned int r = 0u; r < rows_per_block; ++r) {\n";
const column_loop = "#pragma unroll\nfor (unsigned int c = 0u; c < group_cols; ++c) {\n";
const row_guard = "unsigned int row = row_base + r;\nif (row < rows) {\n";

// Scalar pair state deliberately uses separate names, not a two-row array.
fn q8Acquire(comptime e: *E, comptime g: Geometry, comptime second: bool) void {
    const pair = g == .pair;
    const suffix: []const u8 = if (pair) (if (second) "1" else "0") else "";
    const row: []const u8 = if (pair) (if (second) "row1" else "row0") else "row";
    const scale_type: []const u8 = if (second or g == .columns_first) "" else "float ";
    const index: []const u8 = if (g == .columns_first) "[r]" else "";
    e.add("const unsigned char* q8_bp{s} = q8_input + ({s} * row_blocks + block) * 36u;\nunsigned short q8_d{s}_h = (unsigned short)q8_bp{s}[0] | ((unsigned short)q8_bp{s}[1] << 8);\n{s}q8_d{s}{s} = antfly_half_to_float(q8_d{s}_h);\nconst signed char* q8_values{s} = (const signed char*)(q8_bp{s} + 4u);\n", .{ suffix, row, suffix, suffix, suffix, scale_type, suffix, index, suffix, suffix, suffix });
    if (g == .single or (pair and !second)) e.raw(bases);
    for (words, 0..) |word, i| e.add("{s}q8_{s}{s}{s}{s} = antfly_load_i8x4_aligned(q8_values{s} + q8_base{d}{s});\n", .{
        if (second or g == .columns_first) "" else "int ", word,  if (pair) "_" else "",            suffix, index,
        suffix,                                            i / 2, if (i % 2 == 1) " + 16u" else "",
    });
}
fn weights(comptime e: *E) void {
    for (projections) |p| e.add("const unsigned char* {s}_bp = weight_{s} + (col * row_blocks + block) * 18u;\n", .{ p, p });
}
fn partialDot(comptime e: *E, comptime acc: []const u8, comptime q: []const u8, comptime word_suffix: []const u8, comptime array: []const u8) void {
    for (projections) |p| e.add("{s}_acc{s} += antfly_q4_0_q8_1_partial_mmvq2({s}_bp, q8_d{s}{s}, iqs, q8_low0{s}{s}, q8_high0{s}{s}, q8_low1{s}{s}, q8_high1{s}{s});\n", .{ p, acc, p, q, array, word_suffix, array, word_suffix, array, word_suffix, array, word_suffix, array });
}
fn accumulation(comptime e: *E, comptime g: Geometry) void {
    e.raw("unsigned int iqs = (local_tid & 1u) * 2u;\n");
    if (g == .rows_first or g == .packed_weights_first) e.raw(bases);
    e.add("for (unsigned int block = local_tid >> 1u; block < row_blocks; block += {d}u) {{\n", .{if (g == .packed_weights_first) @as(usize, 64) else 80});
    switch (g) {
        .single, .pair => {
            q8Acquire(e, g, false);
            if (g == .pair) {
                e.raw("float q8_d1 = 0.0f;\n");
                for (words) |w| e.add("int q8_{s}_1 = 0;\n", .{w});
                e.raw("if (has_row1) {\n");
                q8Acquire(e, g, true);
                e.raw("}\n");
            }
            e.raw(column_loop);
            e.raw("unsigned int col = col_tile + c;\n");
            weights(e);
            partialDot(e, if (g == .pair) "0[c]" else "[c]", if (g == .pair) "0" else "", if (g == .pair) "_0" else "", "");
            if (g == .pair) {
                e.raw("if (has_row1) {\n");
                partialDot(e, "1[c]", "1", "_1", "");
                e.raw("}\n");
            }
            e.raw("}\n");
        },
        .columns_first => {
            e.raw("float q8_d[4];\n");
            for (words) |w| e.add("int q8_{s}[4];\n", .{w});
            e.raw(bases);
            e.raw(row_loop);
            e.raw(row_guard);
            q8Acquire(e, g, false);
            e.raw("} else {\nq8_d[r] = 0.0f;\n");
            for (words) |w| e.add("q8_{s}[r] = 0;\n", .{w});
            e.raw("}\n}\n");
            e.raw(column_loop);
            e.raw("unsigned int col = col_tile + c;\n");
            weights(e);
            e.raw(row_loop);
            e.raw("if (row_base + r < rows) {\n");
            partialDot(e, "[r][c]", "", "", "[r]");
            e.raw("}\n}\n}\n");
        },
        .rows_first, .packed_weights_first => {
            if (g == .packed_weights_first) {
                weights(e);
                for (projections) |p| e.add("unsigned short {s}_d_h = (unsigned short){s}_bp[0] | ((unsigned short){s}_bp[1] << 8);\n", .{ p, p, p });
                for (projections) |p| e.add("float {s}_d = antfly_half_to_float({s}_d_h);\n", .{ p, p });
                for (projections) |p| for (0..2) |i| e.add("antfly_q4_0_centered_i8x4_pair {s}_packed{d} = antfly_pack_q4_0_low_high_centered_i8x4({s}_bp, q8_base{d});\n", .{ p, i, p, i });
            }
            e.raw(row_loop);
            e.raw(row_guard);
            q8Acquire(e, g, false);
            if (g == .rows_first) {
                e.raw(column_loop);
                e.raw("unsigned int col = col_tile + c;\n");
                weights(e);
                partialDot(e, "[r][c]", "", "", "");
                e.raw("}\n");
            } else {
                for (projections) |p| {
                    for (words, 0..) |w, i| e.add("{s}{s}_sumi = __dp4a({s}_packed{d}.{s}, q8_{s}, {s}{s});\n", .{
                        if (i == 0) "int " else "", p,                           p, i / 2, if (i % 2 == 0) "low" else "high", w,
                        if (i == 0) "0" else p,     if (i == 0) "" else "_sumi",
                    });
                }
                for (projections) |p| e.add("{s}_acc[r] += {s}_d * q8_d * (float){s}_sumi;\n", .{ p, p, p });
            }
            e.raw("}\n}\n");
        },
    }
    e.raw("}\n");
}

/// The body of the shell for geometry `g` (the text between its region
/// markers in inference_cuda_kernels.cu).
pub fn body(comptime g: Geometry) []const u8 {
    comptime {
        @setEvalBranchQuota(10_000_000);
        var state = E{};
        const e = &state;
        const n = g.rows();
        const cols = g.cols();
        const packed_first = g == .packed_weights_first;
        if (!packed_first) e.add("const unsigned int group_cols = {d}u;\n", .{cols});
        e.raw("const unsigned int groups_per_wave = 4u;\n");
        if (packed_first) e.raw("const unsigned int warps_per_group = 4u;\n");
        e.add("const unsigned int waves = {d}u;\n", .{8 / cols});
        if (n > 1) e.add("const unsigned int rows_per_block = {d}u;\n", .{n});
        e.raw("const unsigned int row_blocks = 80u;\nconst unsigned int q8_block_cols = 32u;\nconst unsigned int out_row_blocks = 320u;\n");
        if (g == .single) {
            e.raw("unsigned int global_q8_out_block = blockIdx.x;\nunsigned int row = global_q8_out_block / out_row_blocks;\nunsigned int q8_out_block = global_q8_out_block - row * out_row_blocks;\n");
        } else if (g == .pair) {
            e.raw("unsigned int global_pair_block = blockIdx.x;\nunsigned int row_pair = global_pair_block / out_row_blocks;\nunsigned int row0 = row_pair * rows_per_block;\nif (row0 >= rows) return;\nunsigned int row1 = row0 + 1u;\nbool has_row1 = row1 < rows;\nunsigned int q8_out_block = global_pair_block - row_pair * out_row_blocks;\n");
        } else {
            e.raw("unsigned int global_group_block = blockIdx.x;\nunsigned int row_group = global_group_block / out_row_blocks;\nunsigned int row_base = row_group * rows_per_block;\nif (row_base >= rows) return;\nunsigned int q8_out_block = global_group_block - row_group * out_row_blocks;\n");
        }
        e.raw("unsigned int col_block = q8_out_block * q8_block_cols;\nunsigned int tid = threadIdx.x;\nunsigned int lane = tid & 31u;\nunsigned int warp = tid >> 5;\n");
        const warps: []const u8 = if (packed_first) "warps_per_group" else "5u";
        e.add("unsigned int group = warp / {s};\nunsigned int group_warp = warp - group * {s};\n", .{ warps, warps });
        for (projections) |p| {
            e.add("__shared__ float {s}_partial", .{p});
            if (n > 1) e.add("[{d}]", .{n});
            e.raw("[4]");
            if (!packed_first) e.add("[{d}]", .{cols});
            e.add("[{d}];\n", .{if (packed_first) @as(usize, 4) else 5});
        }
        e.raw("__shared__ float activated");
        if (n > 1) e.add("[{d}]", .{n});
        e.raw("[32];\n#pragma unroll\nfor (unsigned int wave = 0u; wave < waves; ++wave) {\nif (group < groups_per_wave) {\nunsigned int local_tid = group_warp * 32u + lane;\n");
        e.raw(if (packed_first) "unsigned int col = col_block + wave * groups_per_wave + group;\n" else "unsigned int col_tile = col_block + (wave * groups_per_wave + group) * group_cols;\n");
        const row_registers: usize = if (g == .pair) 2 else 1;
        for (0..row_registers) |r| for (projections) |p| {
            e.add("float {s}_acc", .{p});
            if (g == .pair) e.add("{d}", .{r});
            if (n >= 4) e.add("[{d}]", .{n});
            if (!packed_first) e.add("[{d}]", .{cols});
            e.raw(";\n");
        };
        if (n >= 4) e.raw(row_loop);
        if (!packed_first) e.raw(column_loop);
        for (0..row_registers) |r| for (projections) |p| {
            e.add("{s}_acc", .{p});
            if (g == .pair) e.add("{d}", .{r});
            if (n >= 4) e.raw("[r]");
            if (!packed_first) e.raw("[c]");
            e.raw(" = 0.0f;\n");
        };
        if (!packed_first) e.raw("}\n");
        if (n >= 4) e.raw("}\n");
        accumulation(e, g);
        if (n >= 4) e.raw(row_loop);
        if (!packed_first) e.raw(column_loop);
        for (0..row_registers) |r| for (projections) |p| {
            e.add("float {s}_sum", .{p});
            if (g == .pair) e.add("{d}", .{r});
            e.add(" = antfly_device_warp_reduce_sum({s}_acc", .{p});
            if (g == .pair) e.add("{d}", .{r});
            if (n >= 4) e.raw("[r]");
            if (!packed_first) e.raw("[c]");
            e.raw(");\n");
        };
        e.raw("if (lane == 0u) {\n");
        for (0..row_registers) |r| for (projections) |p| {
            e.add("{s}_partial", .{p});
            if (g == .pair) e.add("[{d}]", .{r});
            if (n >= 4) e.raw("[r]");
            e.raw("[group]");
            if (!packed_first) e.raw("[c]");
            e.add("[group_warp] = {s}_sum", .{p});
            if (g == .pair) e.add("{d}", .{r});
            e.raw(";\n");
        };
        e.raw("}\n");
        if (!packed_first) e.raw("}\n");
        if (n >= 4) e.raw("}\n");
        e.add("}}\n__syncthreads();\nif (tid < {d}u) {{\n", .{if (g == .single) @as(usize, 16) else if (g == .pair) 32 else 64});
        if (g == .single) {
            e.raw("unsigned int out_group = tid >> 2u;\nunsigned int c = tid & 3u;\n");
        } else {
            const shift: usize = if (packed_first) 2 else if (cols == 2) 3 else 4;
            e.add("unsigned int out_row = tid >> {d}u;\n", .{shift});
            if (packed_first) {
                e.raw("unsigned int out_group = tid & 3u;\n");
            } else e.add("unsigned int local = tid & {d}u;\n", .{if (cols == 2) @as(usize, 7) else 15});
            e.raw(if (g == .pair) "if (out_row == 0u || has_row1) {\n" else "if (row_base + out_row < rows) {\n");
            if (!packed_first) e.add("unsigned int out_group = local >> {d}u;\nunsigned int c = local & {d}u;\n", .{ if (cols == 2) @as(usize, 1) else 2, cols - 1 });
        }
        e.add("float gate_y = 0.0f;\nfloat up_y = 0.0f;\n#pragma unroll\nfor (unsigned int w = 0u; w < {s}; ++w) {{\n", .{warps});
        for (projections) |p| e.add("{s}_y += {s}_partial{s}[out_group]{s}[w];\n", .{ p, p, if (n > 1) "[out_row]" else "", if (packed_first) "" else "[c]" });
        e.raw("}\nactivated");
        if (n > 1) e.raw("[out_row]");
        e.add("[wave * {d}u + out_group{s}] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;\n", .{ 4 * cols, if (packed_first) "" else " * group_cols + c" });
        if (n > 1) e.raw("}\n");
        e.raw("}\n__syncthreads();\n}\n");
        e.raw(switch (g) {
            .single => "if (warp == 0u) {\n",
            .pair => "if (warp < rows_per_block && (warp == 0u || has_row1)) {\nunsigned int row = row0 + warp;\n",
            else => "if (warp < rows_per_block && row_base + warp < rows) {\nunsigned int row = row_base + warp;\n",
        });
        e.add("float x = activated{s}[lane];\n", .{if (n > 1) "[warp]" else ""});
        if (g == .columns_first or g == .rows_first) {
            e.raw("antfly_store_q8_1_zero_sum_warp(dst_q8, row, out_row_blocks, q8_out_block, lane, x);\n");
        } else {
            e.add("antfly_q8_1_store_block(dst_q8 + {s} * 36u, lane, x);\n", .{if (g == .single) "global_q8_out_block" else "(row * out_row_blocks + q8_out_block)"});
        }
        e.raw("}\n");
        return state.text;
    }
}

pub const geometries = [_]Geometry{ .single, .pair, .columns_first, .rows_first, .packed_weights_first };
