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

//! The promoted Q4_0 CUDA projections: the F32-input nibble projection
//! (one row, eight-row tiles or a weight pair; four columns a block, eight
//! warps, warp sums then a shared tree over warps) and the Q4_0 x q8_1 gated
//! pair / down schedules (`ffn_schedules`), instantiated with the legacy
//! zero-sum q8_1 policy or the GGML q8_1 policy. Each body keeps its decode,
//! product and reduction order as written.

const q4_0_q8_1_dot = @import("q4_0_q8_1_dot.zig");

/// The compile-time Q4_0 x q8_1 gated pair and down schedules. Written as a
/// whole file to `src/graph/templates/cuda_q4_q8_projection.cuh` (standalone
/// candidates include it) and inlined in the promoted projection region.
pub const ffn_schedules =
    \\// Copyright 2026 Antfly, Inc.
    \\// SPDX-License-Identifier: Apache-2.0
    \\// Native compile-time Q4_0/Q8_1 FFN schedules. Keep packed-sum precision,
    \\// reduction order and output rounding distinct through the Ggml policy.
    \\// Preserve each caller's address width and Decode input-sum precision.
    \\#ifndef ANTFLY_Q8_1_NATIVE_INPUT
    \\#define ANTFLY_Q8_1_NATIVE_INPUT(Address) \
    \\    const unsigned char *q8_bp = Address; \
    \\    const float q8_d = antfly_half_bits_to_float(((const unsigned short *)q8_bp)[0]); \
    \\    const float q8_sum = Decode::input_sum(q8_bp); \
    \\    const signed char *q8_values = (const signed char *)(q8_bp + 4u); \
    \\    const unsigned int q8_base0 = iqs * 4u; \
    \\    const unsigned int q8_base1 = q8_base0 + 4u; \
    \\    const int q8_low0 = *(const int *)(q8_values + q8_base0); \
    \\    const int q8_high0 = *(const int *)(q8_values + q8_base0 + 16u); \
    \\    const int q8_low1 = *(const int *)(q8_values + q8_base1); \
    \\    const int q8_high1 = *(const int *)(q8_values + q8_base1 + 16u)
    \\#endif
    \\
    \\#define ANTFLY_Q4_Q8_PAIR_PARAMS unsigned char* dst_q8, const unsigned char* q8_input, const unsigned char* weight_gate, const unsigned char* weight_up, unsigned int activation, unsigned int rows, unsigned int in_dim, unsigned int out_dim
    \\#define ANTFLY_Q4_Q8_PAIR_ARGS dst_q8, q8_input, weight_gate, weight_up, activation, rows, in_dim, out_dim
    \\#define ANTFLY_Q4_Q8_DOWN_PARAMS float* dst, const unsigned char* q8_input, const unsigned char* weight, unsigned int rows, unsigned int in_dim, unsigned int out_dim
    \\#define ANTFLY_Q4_Q8_DOWN_ARGS dst, q8_input, weight, rows, in_dim, out_dim
    \\template<unsigned Warps, typename Decode>
    \\__device__ __forceinline__ void antfly_q4_q8_pair(ANTFLY_Q4_Q8_PAIR_PARAMS) {
    \\    if (rows == 0u || (in_dim & 31u) != 0u || (out_dim & 31u) != 0u) return;
    \\    const unsigned int row_blocks = in_dim >> 5;
    \\    const unsigned int out_row_blocks = out_dim >> 5;
    \\    const unsigned int group_cols = 4u;
    \\    const unsigned int groups_per_wave = 4u;
    \\    const unsigned int waves = 2u;
    \\
    \\    const unsigned int out_block = blockIdx.x % out_row_blocks;
    \\    const unsigned int row = blockIdx.x / out_row_blocks;
    \\    const unsigned int col_block = out_block * 32u;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int lane = tid & 31u;
    \\    const unsigned int warp = tid >> 5u;
    \\    const unsigned int group = warp / Warps;
    \\    const unsigned int group_warp = warp - group * Warps;
    \\    if (blockDim.x != Warps * 128u || row >= rows) return;
    \\
    \\    __shared__ float gate_partial[4][4][Warps];
    \\    __shared__ float up_partial[4][4][Warps];
    \\    __shared__ float activated[32];
    \\
    \\    #pragma unroll
    \\    for (unsigned int wave = 0u; wave < waves; ++wave) {
    \\        if (group < groups_per_wave) {
    \\            const unsigned int local_tid = group_warp * 32u + lane;
    \\            const unsigned int col_tile = col_block + (wave * groups_per_wave + group) * group_cols;
    \\            float gate_acc[4];
    \\            float up_acc[4];
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < group_cols; ++c) {
    \\                gate_acc[c] = 0.0f;
    \\                up_acc[c] = 0.0f;
    \\            }
    \\
    \\            const unsigned int iqs = (local_tid & 1u) * 2u;
    \\            for (unsigned int block = local_tid >> 1u; block < row_blocks; block += Warps * 16u) {
    \\                ANTFLY_Q8_1_NATIVE_INPUT(q8_input + (row * row_blocks + block) * 36u);
    \\
    \\                #pragma unroll
    \\                for (unsigned int c = 0u; c < group_cols; ++c) {
    \\                    const unsigned int col = col_tile + c;
    \\                    const unsigned char *gate_bp = weight_gate + ((size_t)col * row_blocks + block) * 18u;
    \\                    const unsigned char *up_bp = weight_up + ((size_t)col * row_blocks + block) * 18u;
    \\                    gate_acc[c] += Decode::dot(gate_bp, q8_d, q8_sum, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\                    up_acc[c] += Decode::dot(up_bp, q8_d, q8_sum, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\                }
    \\            }
    \\
    \\            #pragma unroll
    \\            for (unsigned int c = 0u; c < group_cols; ++c) {
    \\                const float gate_sum = antfly_warp_reduce_sum_f32(gate_acc[c]);
    \\                const float up_sum = antfly_warp_reduce_sum_f32(up_acc[c]);
    \\                if (lane == 0u) {
    \\                    gate_partial[group][c][group_warp] = gate_sum;
    \\                    up_partial[group][c][group_warp] = up_sum;
    \\                }
    \\            }
    \\        }
    \\        __syncthreads();
    \\        if (tid < 16u) {
    \\            const unsigned int out_group = tid >> 2u;
    \\            const unsigned int c = tid & 3u;
    \\            float gate_y = 0.0f;
    \\            float up_y = 0.0f;
    \\            #pragma unroll
    \\            for (unsigned int w = 0u; w < Warps; ++w) {
    \\                gate_y += gate_partial[out_group][c][w];
    \\                up_y += up_partial[out_group][c][w];
    \\            }
    \\            activated[wave * 16u + out_group * group_cols + c] = antfly_decoder_activation_f32(gate_y, activation) * up_y;
    \\        }
    \\        __syncthreads();
    \\    }
    \\
    \\    if (warp == 0u) {
    \\        const float x = activated[lane];
    \\        const float sum = Decode::output_sum(x);
    \\        const float amax = antfly_warp_reduce_max_f32(fabsf(x));
    \\        const float d = amax > 0.0f ? amax / 127.0f : 0.0f;
    \\        int q = 0;
    \\        if (d > 0.0f) {
    \\            q = __float2int_rn(x / d);
    \\            q = max(-127, min(127, q));
    \\        }
    \\        unsigned char *bp = dst_q8 + ((size_t)row * out_row_blocks + out_block) * 36u;
    \\        bp[4u + lane] = (unsigned char)(signed char)q;
    \\        if (lane == 0u) {
    \\            const unsigned short d_bits = __half_as_ushort(__float2half(d));
    \\            bp[0] = (unsigned char)(d_bits & 0xffu);
    \\            bp[1] = (unsigned char)(d_bits >> 8);
    \\            Decode::store_sum(bp, sum);
    \\        }
    \\    }
    \\}
    \\template<unsigned Threads, unsigned Cols, typename Decode>
    \\__device__ __forceinline__ void antfly_q4_q8_down(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    \\    const unsigned int cols = Cols;
    \\    if (rows == 0u || (in_dim & 31u) != 0u || out_dim == 0u) return;
    \\    const unsigned int row_blocks = in_dim >> 5;
    \\    const unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    \\    const unsigned int row = blockIdx.x / col_tiles;
    \\    const unsigned int col_tile = (blockIdx.x % col_tiles) * cols;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int lane = tid & 31u;
    \\    const unsigned int warp = tid >> 5u;
    \\    if (blockDim.x != Threads || row >= rows) return;
    \\
    \\    __shared__ float warp_partial[Cols][Threads / 32u];
    \\    float acc[Cols];
    \\    #pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;
    \\
    \\    const unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += Threads / 2u) {
    \\        ANTFLY_Q8_1_NATIVE_INPUT(q8_input + ((size_t)row * row_blocks + block) * 36u);
    \\
    \\        #pragma unroll
    \\        for (unsigned int c = 0u; c < cols; ++c) {
    \\            const unsigned int col = col_tile + c;
    \\            if (col < out_dim) {
    \\                const unsigned char *bp = weight + ((size_t)col * row_blocks + block) * 18u;
    \\                acc[c] += Decode::dot(bp, q8_d, q8_sum, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\            }
    \\        }
    \\    }
    \\
    \\    #pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) {
    \\        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
    \\        if (lane == 0u) warp_partial[c][warp] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (tid < Cols) {
    \\        float y = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned int w = 0u; w < Threads / 32u; ++w) y += warp_partial[tid][w];
    \\        const unsigned int col = col_tile + tid;
    \\        if (col < out_dim) dst[(size_t)row * out_dim + col] = y;
    \\    }
    \\}
    \\
;

/// How a q8_1 activation block's sum is read, reduced and stored.
pub const Decode = enum {
    /// Zero sum (the historical 36-byte layout); centered words.
    legacy,
    /// llama.cpp block_q8_1: half2(d, raw sum); unsigned words and the -8 sum correction.
    ggml,

    pub fn policy(self: Decode) []const u8 {
        return switch (self) {
            .legacy => "antfly_q8_legacy",
            .ggml => "antfly_q8_ggml",
        };
    }
};

pub const legacy_policy =
    \\struct antfly_q8_legacy {
    \\    static __device__ __forceinline__ float input_sum(const unsigned char* bp) { return 0.0f; }
    \\    static __device__ __forceinline__ float output_sum(float x) { return 0.0f; }
    \\    static __device__ __forceinline__ float dot(const unsigned char* bp, float d, float sum, unsigned iqs, int lo0, int hi0, int lo1, int hi1) { return antfly_q4_0_q8_dot16(bp, d, iqs, lo0, hi0, lo1, hi1); }
    \\    static __device__ __forceinline__ void store_sum(unsigned char* bp, float sum) { bp[2] = 0u; bp[3] = 0u; }
    \\};
;
pub const ggml_policy =
    \\struct antfly_q8_ggml {
    \\    static __device__ __forceinline__ float input_sum(const unsigned char* bp) { return antfly_half_bits_to_float(((const unsigned short*)bp)[1]); }
    \\    static __device__ __forceinline__ float output_sum(float x) { return antfly_warp_reduce_sum_f32(x); }
    \\    static __device__ __forceinline__ float dot(const unsigned char* bp, float d, float sum, unsigned iqs, int lo0, int hi0, int lo1, int hi1) { return antfly_q4_0_ggml_q8_1_dot16(bp, d, sum, iqs, lo0, hi0, lo1, hi1); }
    \\    static __device__ __forceinline__ void store_sum(unsigned char* bp, float sum) { const unsigned short bits = __half_as_ushort(__float2half(sum)); bp[2] = (unsigned char)(bits & 0xffu); bp[3] = (unsigned char)(bits >> 8); }
    \\};
;

/// `std.fmt` formats shared by the compile-time region and the standalone
/// candidate renderer: kernel name, warps per projection group, policy.
pub const pair_shell_format =
    \\extern "C" __global__ void {s}(ANTFLY_Q4_Q8_PAIR_PARAMS) {{
    \\    antfly_q4_q8_pair<{d}u, {s}>(ANTFLY_Q4_Q8_PAIR_ARGS);
    \\}}
    \\
;
/// Kernel name, threads per block, columns per block, policy.
pub const down_shell_format =
    \\extern "C" __global__ void {s}(ANTFLY_Q4_Q8_DOWN_PARAMS) {{
    \\    antfly_q4_q8_down<{d}u, {d}u, {s}>(ANTFLY_Q4_Q8_DOWN_ARGS);
    \\}}
    \\
;

/// F32-input nibble projection shapes: one row, an eight-row tile (9 to 64
/// rows) or one row against a weight pair.
pub const Shape = enum {
    row,
    rows8,
    pair,

    pub fn rowTile(self: Shape) u8 {
        return if (self == .rows8) 8 else 1;
    }
    pub fn projections(self: Shape) u8 {
        return if (self == .pair) 2 else 1;
    }
};
pub const columns_per_block = 4;
pub const warps_per_block = 8;

/// Everything after `extern "C" __global__ void <name>(\n`. `byte` spells
/// the weight byte type (`uint8_t` in standalone candidates, `unsigned char`
/// in the runtime bundle).
pub fn projectionTail(comptime shape: Shape, comptime byte: []const u8) []const u8 {
    comptime {
        const fmt = @import("std").fmt.comptimePrint;
        const rows = shape.rowTile();
        const projections = shape.projections();
        const cols = columns_per_block;
        const warps = warps_per_block;
        const threads = warps * 32;
        var out: []const u8 = "    const float *input,\n";
        out = out ++ (if (projections == 1)
            "    const " ++ byte ++ " *weight_q4_0,\n    float *output,\n"
        else
            "    const " ++ byte ++ " *weight_a_q4_0,\n" ++
                "    const " ++ byte ++ " *weight_b_q4_0,\n" ++
                "    float *output_a,\n" ++
                "    float *output_b,\n");
        out = out ++ "    int rows,\n    int in_dim,\n    int out_dim\n) {\n";
        out = out ++ "    const int col0 = blockIdx.x << 2;\n";
        out = out ++ (if (rows == 1)
            "    if (rows != 1 || col0 >= out_dim) return;\n"
        else
            "    const int row0 = blockIdx.y << 3;\n" ++
                "    if (rows < 9 || rows > 64) return;\n" ++
                "    if (col0 >= out_dim || row0 >= rows) return;\n");
        out = out ++ fmt("    if (blockDim.x != {d}) return;\n", .{threads}) ++
            "    if ((in_dim & 31) != 0) return;\n\n" ++
            "    const int row_blocks = in_dim >> 5;\n" ++
            "    const int half_bytes = in_dim >> 1;\n";
        if (rows == 1 and projections == 1) {
            out = out ++ fmt("    float acc[{d}] = {{0.0f, 0.0f, 0.0f, 0.0f}};\n", .{cols});
        } else if (rows == 1) {
            out = out ++ fmt("    float acc[{d}][{d}];\n" ++
                "#pragma unroll\n" ++
                "    for (int w = 0; w < {d}; ++w) {{\n" ++
                "#pragma unroll\n" ++
                "        for (int c = 0; c < {d}; ++c) acc[w][c] = 0.0f;\n" ++
                "    }}\n", .{ projections, cols, projections, cols });
        } else {
            out = out ++ fmt("    float acc[{d}][{d}];\n" ++
                "#pragma unroll\n" ++
                "    for (int c = 0; c < {d}; ++c) {{\n" ++
                "#pragma unroll\n" ++
                "        for (int r = 0; r < {d}; ++r) acc[c][r] = 0.0f;\n" ++
                "    }}\n", .{ cols, rows, cols, rows });
        }
        if (rows != 1 or projections != 1) out = out ++ "\n";
        out = out ++ fmt("    for (int byte_idx = threadIdx.x; byte_idx < half_bytes; byte_idx += {d}) {{\n", .{threads}) ++
            "        const int block_idx = byte_idx >> 4;\n" ++
            "        const int offset = byte_idx & 15;\n" ++
            "        const int base = block_idx << 5;\n";
        out = out ++ (if (rows == 1)
            "        const float x_lo = input[base + offset];\n" ++
                "        const float x_hi = input[base + offset + 16];\n"
        else
            fmt("        float x_lo[{d}];\n" ++
                "        float x_hi[{d}];\n" ++
                "#pragma unroll\n" ++
                "        for (int r = 0; r < {d}; ++r) {{\n" ++
                "            const int row = row0 + r;\n" ++
                "            x_lo[r] = row < rows ? input[(size_t)row * in_dim + base + offset] : 0.0f;\n" ++
                "            x_hi[r] = row < rows ? input[(size_t)row * in_dim + base + offset + 16] : 0.0f;\n" ++
                "        }}\n", .{ rows, rows, rows }));
        if (projections == 2) {
            out = out ++ fmt("#pragma unroll\n" ++
                "        for (int w = 0; w < {d}; ++w) {{\n" ++
                "            const " ++ byte ++ " *weight = w == 0 ? weight_a_q4_0 : weight_b_q4_0;\n", .{projections});
        }
        const loop_indent = if (projections == 2) "            " else "        ";
        const body_indent = if (projections == 2) "                " else "            ";
        out = out ++ fmt("#pragma unroll\n" ++
            "{s}for (int c = 0; c < {d}; ++c) {{\n" ++
            "{s}if (col0 + c >= out_dim) continue;\n", .{ loop_indent, cols, body_indent });
        const weight_name = if (projections == 2) "weight" else "weight_q4_0";
        out = out ++ fmt("{s}const " ++ byte ++ " *block = {s} + ((size_t)(col0 + c) * row_blocks + block_idx) * 18;\n" ++
            "{s}const float d = antfly_half_le_to_float(block);\n" ++
            "{s}const int packed = (int)block[2 + offset];\n", .{ body_indent, weight_name, body_indent, body_indent });
        if (rows == 1) {
            out = out ++ (if (projections == 1)
                "            acc[c] += d * (x_lo * (float)((packed & 15) - 8) + x_hi * (float)((packed >> 4) - 8));\n"
            else
                "                acc[w][c] += d * (x_lo * (float)((packed & 15) - 8) + x_hi * (float)((packed >> 4) - 8));\n");
        } else {
            out = out ++ "            const float w_lo = d * (float)((packed & 15) - 8);\n" ++
                "            const float w_hi = d * (float)((packed >> 4) - 8);\n" ++
                "#pragma unroll\n" ++
                fmt("            for (int r = 0; r < {d}; ++r) acc[c][r] += w_lo * x_lo[r] + w_hi * x_hi[r];\n", .{rows});
        }
        out = out ++ (if (projections == 2) "            }\n        }\n    }\n" else "        }\n    }\n");
        if (rows == 1 and projections == 1) {
            out = out ++ fmt("\n    __shared__ float partial[{d}][{d}];\n", .{ cols, warps });
        } else if (rows == 1) {
            out = out ++ fmt("\n    __shared__ float partial[{d}][{d}][{d}];\n", .{ projections, cols, warps });
        } else {
            out = out ++ fmt("\n    __shared__ float partial[{d}][{d}][{d}];\n", .{ cols, rows, warps });
        }
        out = out ++ "    const int lane = threadIdx.x & 31;\n" ++
            "    const int warp = threadIdx.x >> 5;\n";
        if (projections == 2) out = out ++ fmt("#pragma unroll\n    for (int w = 0; w < {d}; ++w) {{\n", .{projections});
        const reduction_indent = if (projections == 2) "        " else "    ";
        out = out ++ fmt("#pragma unroll\n{s}for (int c = 0; c < {d}; ++c) {{\n", .{ reduction_indent, cols });
        if (rows > 1) out = out ++ fmt("#pragma unroll\n        for (int r = 0; r < {d}; ++r) {{\n", .{rows});
        const acc_expr = if (rows > 1) "acc[c][r]" else if (projections == 2) "acc[w][c]" else "acc[c]";
        const partial_expr = if (rows > 1) "partial[c][r][warp]" else if (projections == 2) "partial[w][c][warp]" else "partial[c][warp]";
        const indent = if (rows > 1 or projections == 2) "            " else "        ";
        out = out ++ fmt("{s}const float total = antfly_warp_reduce_sum({s});\n" ++
            "{s}if (lane == 0) {s} = total;\n", .{ indent, acc_expr, indent, partial_expr });
        if (rows > 1) out = out ++ "        }\n";
        out = out ++ (if (projections == 2) "        }\n" else "    }\n");
        if (projections == 2) out = out ++ "    }\n";
        out = out ++ "    __syncthreads();\n";
        out = out ++ fmt("    if (threadIdx.x < {d}) {{\n", .{projections * cols * rows});
        if (projections == 2) {
            out = out ++ fmt("        const int w = threadIdx.x >> 2;\n" ++
                "        const int c = threadIdx.x & 3;\n" ++
                "        float total = 0.0f;\n" ++
                "#pragma unroll\n" ++
                "        for (int i = 0; i < {d}; ++i) total += partial[w][c][i];\n" ++
                "        if (col0 + c < out_dim) {{\n" ++
                "            float *output = w == 0 ? output_a : output_b;\n" ++
                "            output[col0 + c] = total;\n" ++
                "        }}\n", .{warps});
        } else if (rows == 1) {
            out = out ++ fmt("        float total = 0.0f;\n" ++
                "#pragma unroll\n" ++
                "        for (int w = 0; w < {d}; ++w) total += partial[threadIdx.x][w];\n" ++
                "        if (col0 + threadIdx.x < out_dim) output[col0 + threadIdx.x] = total;\n", .{warps});
        } else {
            out = out ++ fmt("        const int c = threadIdx.x >> 3;\n" ++
                "        const int r = threadIdx.x & 7;\n" ++
                "        float total = 0.0f;\n" ++
                "#pragma unroll\n" ++
                "        for (int w = 0; w < {d}; ++w) total += partial[c][r][w];\n" ++
                "        const int col = col0 + c;\n" ++
                "        const int row = row0 + r;\n" ++
                "        if (col < out_dim && row < rows) output[(size_t)row * out_dim + col] = total;\n", .{warps});
        }
        return out ++ "    }\n}\n";
    }
}

pub const Kernel = union(enum) {
    projection: Shape,
    /// Warps per projection group.
    pair: struct { warps: u8, decode: Decode },
    down: struct { threads: u16, columns: u8, decode: Decode },
};

/// The promoted (runtime default) CUDA kernels, in bundle order. The quant
/// compiler's production-enabled CUDA matmul artifacts must name exactly
/// these kernels and plan ids (checked by its tests).
pub const Promoted = struct { kernel_id: []const u8, plan_id: []const u8, kernel: Kernel };
pub const promoted = [_]Promoted{
    .{ .kernel_id = "antfly_q4_0_mmv_f32_v1", .plan_id = "cuda/q4_0/rows_1/none/mmv", .kernel = .{ .projection = .row } },
    .{ .kernel_id = "antfly_q4_0_mm_f32_v1", .plan_id = "cuda/q4_0/rows_9_64/none/mm", .kernel = .{ .projection = .rows8 } },
    .{ .kernel_id = "antfly_q4_0_pair_mmv_f32_v1", .plan_id = "cuda/q4_0/rows_1/pair/mmv", .kernel = .{ .projection = .pair } },
    .{ .kernel_id = "antfly_q4_0_pair_activation_q8_1_mmv_v1", .plan_id = "cuda/q4_0/rows_1/pair_activation/mmv", .kernel = .{ .pair = .{ .warps = 5, .decode = .legacy } } },
    .{ .kernel_id = "antfly_q4_0_down_q8_1_mmv_v1", .plan_id = "cuda/q4_0/rows_1/gated_down/mmv", .kernel = .{ .down = .{ .threads = 256, .columns = 4, .decode = .legacy } } },
};

pub fn kernelSource(comptime kernel_id: []const u8, comptime kernel: Kernel, comptime byte: []const u8) []const u8 {
    const fmt = @import("std").fmt.comptimePrint;
    return switch (kernel) {
        .projection => |shape| "extern \"C\" __global__ void " ++ kernel_id ++ "(\n" ++ projectionTail(shape, byte),
        .pair => |p| fmt(pair_shell_format, .{ kernel_id, p.warps, p.decode.policy() }),
        .down => |p| fmt(down_shell_format, .{ kernel_id, p.threads, p.columns, p.decode.policy() }),
    };
}

/// The runtime bundle region: the GGML dot helper, both q8_1 policies, the
/// FFN schedules, then each promoted kernel.
pub const promoted_region = blk: {
    @setEvalBranchQuota(1_000_000);
    var out: []const u8 = q4_0_q8_1_dot.source(.ggml_words) ++ "\n" ++ legacy_policy ++ "\n" ++ ggml_policy ++ "\n" ++ ffn_schedules;
    for (promoted) |entry| {
        out = out ++ "// Production generated CUDA matmul route from graph/quant_kernel_compiler.zig.\n// kernel_id=" ++
            entry.kernel_id ++ " plan_id=" ++ entry.plan_id ++ "\n" ++ kernelSource(entry.kernel_id, entry.kernel, "unsigned char") ++ "\n";
    }
    break :blk out;
};

// ---------------------------------------------------------------------------
// Runtime-wired opt-in candidates: the llama.cpp block_q8_1 row quantizer, the
// q8_1 gated pair / down shells at fixed widths, the exact F32 FFN pair and
// down projections (the hand-written F32 activation boundary and warp order)
// and the one-row Q4_0 x q8_1 argmax stage.

/// llama.cpp CUDA's block_q8_1 layout: half2(d, raw f32 input sum) followed
/// by 32 signed values; one warp per block.
pub const ggml_q8_1_quantize_rows_kernel_id = "antfly_quantize_f32_ggml_q8_1_rows_v1";
pub const ggml_q8_1_quantize_rows =
    \\extern "C" __global__ void antfly_quantize_f32_ggml_q8_1_rows_v1(
    \\    unsigned char *dst_q8,
    \\    const float *input,
    \\    unsigned int rows,
    \\    unsigned int dim
    \\) {
    \\    if (blockDim.x != 32u || rows == 0u || dim == 0u || (dim & 31u) != 0u) return;
    \\    const unsigned int blocks_per_row = dim >> 5;
    \\    const unsigned int block = blockIdx.x;
    \\    const unsigned int row = block / blocks_per_row;
    \\    const unsigned int value_block = block - row * blocks_per_row;
    \\    if (row >= rows) return;
    \\    const unsigned int lane = threadIdx.x;
    \\    const float x = input[(size_t)row * dim + value_block * 32u + lane];
    \\    const float amax = antfly_warp_reduce_max_f32(fabsf(x));
    \\    const float sum = antfly_warp_reduce_sum_f32(x);
    \\    const float d = amax > 0.0f ? amax / 127.0f : 0.0f;
    \\    int q = d > 0.0f ? __float2int_rn(x / d) : 0;
    \\    q = max(-127, min(127, q));
    \\    unsigned char *bp = dst_q8 + (size_t)block * 36u;
    \\    bp[4u + lane] = (unsigned char)(signed char)q;
    \\    if (lane == 0u) {
    \\        const unsigned short d_bits = __half_as_ushort(__float2half(d));
    \\        const unsigned short sum_bits = __half_as_ushort(__float2half(sum));
    \\        bp[0] = (unsigned char)(d_bits & 0xffu);
    \\        bp[1] = (unsigned char)(d_bits >> 8);
    \\        bp[2] = (unsigned char)(sum_bits & 0xffu);
    \\        bp[3] = (unsigned char)(sum_bits >> 8);
    \\    }
    \\}
;

const exact_input_traversal = "\n    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {\n        const float x = input[row * in_dim + i];\n        const unsigned int block = i / 32u;\n        const unsigned int value_lane = i - block * 32u;\n        const unsigned int q_offset = 2u + (value_lane & 15u);\n        const unsigned int high_nibble = value_lane >> 4u;\n        #pragma unroll\n        for (unsigned int c = 0u; c < 4u; ++c) {\n            const unsigned int col = col_tile + c;\n            if (col < out_dim) {";

pub const ExactFfn = enum { pair, down };

pub fn exactParams(comptime ffn: ExactFfn) []const u8 {
    return switch (ffn) {
        .pair =>
        \\    float* dst,
        \\    const float* input,
        \\    const unsigned char* weight_gate,
        \\    const unsigned char* weight_up,
        \\    unsigned int rows,
        \\    unsigned int in_dim,
        \\    unsigned int out_dim,
        \\    unsigned int activation
        ,
        .down =>
        \\    float* dst,
        \\    const float* input,
        \\    const unsigned char* weight,
        \\    unsigned int rows,
        \\    unsigned int in_dim,
        \\    unsigned int out_dim
        ,
    };
}

fn exactArgs(comptime ffn: ExactFfn) []const u8 {
    return switch (ffn) {
        .pair => "dst, input, weight_gate, weight_up, rows, in_dim, out_dim, activation",
        .down => "dst, input, weight, rows, in_dim, out_dim",
    };
}

/// The parameter list and body after `void <name>(\n`. `in_dim` and `out_dim`
/// are the admitted widths as CUDA expressions (`6144u`, or a template
/// parameter in the shared body).
pub fn exactTail(comptime ffn: ExactFfn, comptime in_dim: []const u8, comptime out_dim: []const u8, comptime threads: u16, comptime warps: u8) []const u8 {
    const fmt = @import("std").fmt.comptimePrint;
    return switch (ffn) {
        .pair => exactParams(.pair) ++ "\n" ++
            \\) {
            \\    const unsigned int cols = 4u;
            \\    const unsigned int tiles = (out_dim + cols - 1u) / cols;
            \\    const unsigned int row = blockIdx.x / tiles;
            \\    const unsigned int col_tile = (blockIdx.x - row * tiles) * cols;
            \\    const unsigned int tid = threadIdx.x;
            \\    const unsigned int lane = tid & 31u;
            \\    const unsigned int warp = tid >> 5u;
            \\    const unsigned int row_blocks = in_dim / 32u;
        ++ fmt("\n    if (rows != 1u || in_dim != {s} || out_dim != {s} || blockDim.x != {d}u || row >= rows) return;\n\n", .{ in_dim, out_dim, threads }) ++
            fmt("    __shared__ float gate_partial[4][{d}];\n    __shared__ float up_partial[4][{d}];\n", .{ warps, warps }) ++
            \\    float gate_acc[4];
            \\    float up_acc[4];
            \\    #pragma unroll
            \\    for (unsigned int c = 0u; c < 4u; ++c) {
            \\        gate_acc[c] = 0.0f;
            \\        up_acc[c] = 0.0f;
            \\    }
        ++ "\n" ++ exact_input_traversal ++ "\n" ++
            \\                const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
            \\                const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
            \\                gate_acc[c] += x * antfly_q4_0_value_nibble(gate_bp, q_offset, high_nibble);
            \\                up_acc[c] += x * antfly_q4_0_value_nibble(up_bp, q_offset, high_nibble);
            \\            }
            \\        }
            \\    }
            \\
            \\    #pragma unroll
            \\    for (unsigned int c = 0u; c < 4u; ++c) {
            \\        const float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
            \\        const float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
            \\        if (lane == 0u && warp < 4u) {
            \\            gate_partial[c][warp] = gate_sum;
            \\            up_partial[c][warp] = up_sum;
            \\        }
            \\    }
            \\    __syncthreads();
            \\    if (tid == 0u) {
            \\        #pragma unroll
            \\        for (unsigned int c = 0u; c < 4u; ++c) {
            \\            const unsigned int col = col_tile + c;
            \\            if (col < out_dim) {
            \\                float gate_y = 0.0f;
            \\                float up_y = 0.0f;
            \\                #pragma unroll
            \\                for (unsigned int w = 0u; w < 4u; ++w) {
            \\                    gate_y += gate_partial[c][w];
            \\                    up_y += up_partial[c][w];
            \\                }
            \\                dst[row * out_dim + col] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
            \\            }
            \\        }
            \\    }
            \\}
        ,
        .down => exactParams(.down) ++ "\n" ++
            \\) {
            \\    const unsigned int cols = 4u;
            \\    const unsigned int col_tile = blockIdx.x * cols;
            \\    const unsigned int row = 0u;
            \\    const unsigned int tid = threadIdx.x;
            \\    const unsigned int lane = tid & 31u;
            \\    const unsigned int warp = tid >> 5u;
            \\    const unsigned int row_blocks = in_dim / 32u;
        ++ fmt("\n    if (rows != 1u || in_dim != {s} || out_dim != {s} || blockDim.x != {d}u) return;\n\n", .{ in_dim, out_dim, threads }) ++
            fmt("    __shared__ float warp_partial[4][{d}];\n", .{warps}) ++
            \\    float acc[4];
            \\    #pragma unroll
            \\    for (unsigned int c = 0u; c < 4u; ++c) acc[c] = 0.0f;
        ++ "\n" ++ exact_input_traversal ++ "\n" ++
            \\                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
            \\                acc[c] += x * antfly_q4_0_value_nibble(bp, q_offset, high_nibble);
            \\            }
            \\        }
            \\    }
            \\
            \\    #pragma unroll
            \\    for (unsigned int c = 0u; c < 4u; ++c) {
            \\        const float sum = antfly_device_warp_reduce_sum(acc[c]);
            \\        if (lane == 0u && warp < 8u) warp_partial[c][warp] = sum;
            \\    }
            \\    __syncthreads();
            \\    if (tid == 0u) {
            \\        #pragma unroll
            \\        for (unsigned int c = 0u; c < 4u; ++c) {
            \\            const unsigned int col = col_tile + c;
            \\            if (col < out_dim) {
            \\                float y = 0.0f;
            \\                #pragma unroll
            \\                for (unsigned int w = 0u; w < 8u; ++w) y += warp_partial[c][w];
            \\                dst[row * out_dim + col] = y;
            \\            }
            \\        }
            \\    }
            \\}
        ,
    };
}

/// The one-row Q4_0 x q8_1 argmax stage at K = 1536 over 262,144 columns:
/// eight columns a block, three warps, warp sums then a serial argmax with
/// suppressed tokens (lowest index on ties). Everything after `void <name>(\n`.
pub const argmax_rows_stage1_kernel_id = "antfly_q4_0_q8_1_argmax_rows_stage1_tile8_v1";
pub const argmax_rows_stage1_tail =
    \\    float* partial_values,
    \\    unsigned int* partial_indices,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight,
    \\    const int* suppress_token_ids,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim,
    \\    unsigned int suppress_count
    \\) {
    \\    const unsigned int cols = 8u;
    \\    const unsigned int row_blocks = 48u;
    \\    if (rows != 1u || in_dim != 1536u || out_dim != 262144u || blockDim.x != 96u) return;
    \\
    \\    const unsigned int global_tile = blockIdx.x;
    \\    const unsigned int col_tile = global_tile * cols;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int lane = tid & 31u;
    \\    const unsigned int warp = tid >> 5u;
    \\    __shared__ float warp_partial[8][3];
    \\    float acc[8];
    \\#pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;
    \\
    \\    const unsigned int iqs = (tid & 1u) * 2u;
    \\    const unsigned int block = tid >> 1u;
    \\    if (block < row_blocks) {
    \\        const unsigned char* q8_bp = q8_input + block * 36u;
    \\        const float q8_d = antfly_half_bits_to_float(((const unsigned short*)q8_bp)[0]);
    \\        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
    \\        const unsigned int q8_base0 = iqs * 4u;
    \\        const unsigned int q8_base1 = q8_base0 + 4u;
    \\        const int q8_low0 = *(const int*)(q8_values + q8_base0);
    \\        const int q8_high0 = *(const int*)(q8_values + q8_base0 + 16u);
    \\        const int q8_low1 = *(const int*)(q8_values + q8_base1);
    \\        const int q8_high1 = *(const int*)(q8_values + q8_base1 + 16u);
    \\#pragma unroll
    \\        for (unsigned int c = 0u; c < cols; ++c) {
    \\            const unsigned int col = col_tile + c;
    \\            const unsigned char* bp = weight + ((size_t)col * row_blocks + block) * 18u;
    \\            acc[c] = antfly_q4_0_q8_dot16(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\        }
    \\    }
    \\
    \\#pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) {
    \\        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
    \\        if (lane == 0u) warp_partial[c][warp] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (tid != 0u) return;
    \\
    \\    float best_value = -3.402823466e+38f;
    \\    unsigned int best_index = 0xffffffffu;
    \\#pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) {
    \\        const unsigned int col = col_tile + c;
    \\        float value = 0.0f;
    \\#pragma unroll
    \\        for (unsigned int w = 0u; w < 3u; ++w) value += warp_partial[c][w];
    \\        bool suppressed = false;
    \\        for (unsigned int j = 0u; j < suppress_count; ++j) {
    \\            const int token_id = suppress_token_ids[j];
    \\            if (token_id >= 0 && (unsigned int)token_id == col) {
    \\                suppressed = true;
    \\                break;
    \\            }
    \\        }
    \\        if (!suppressed && (value > best_value || (value == best_value && col < best_index))) {
    \\            best_value = value;
    \\            best_index = col;
    \\        }
    \\    }
    \\    partial_values[global_tile] = best_value;
    \\    partial_indices[global_tile] = best_index;
    \\}
;

pub const CandidateKernel = union(enum) {
    shell: Kernel,
    /// Width-specialized exact FFN; `shared` names the body the widths share.
    exact: struct { ffn: ExactFfn, in_dim: u32, out_dim: u32, threads: u16, warps: u8, shared: []const u8, first: bool },
    argmax,
};
pub const Candidate = struct { kernel_id: []const u8, plan_id: []const u8, kernel: CandidateKernel };

const pair_plan = "cuda/q4_0/rows_1/pair_activation/mmv";
const down_plan = "cuda/q4_0/rows_1/gated_down/mmv";
const exact_pair_shared = "antfly_q4_0_pair_activation_f32_e2b_exact_v1_impl";
const exact_down_shared = "antfly_q4_0_down_f32_e2b_exact_v1_impl";
/// The runtime-wired opt-in Q4_0 candidates, in bundle order. The quant
/// compiler's runtime-wired dev CUDA Q4_0 artifacts must name exactly these.
pub const candidates = [_]Candidate{
    .{ .kernel_id = "antfly_q4_0_pair_activation_q8_1_e2b_6144_mmv_v1", .plan_id = pair_plan, .kernel = .{ .shell = .{ .pair = .{ .warps = 3, .decode = .legacy } } } },
    .{ .kernel_id = "antfly_q4_0_pair_activation_q8_1_e2b_12288_mmv_v1", .plan_id = pair_plan, .kernel = .{ .shell = .{ .pair = .{ .warps = 3, .decode = .legacy } } } },
    .{ .kernel_id = "antfly_q4_0_down_q8_1_e2b_6144_mmv_v1", .plan_id = down_plan, .kernel = .{ .shell = .{ .down = .{ .threads = 128, .columns = 4, .decode = .legacy } } } },
    .{ .kernel_id = "antfly_q4_0_down_q8_1_e2b_12288_mmv_v1", .plan_id = down_plan, .kernel = .{ .shell = .{ .down = .{ .threads = 256, .columns = 4, .decode = .legacy } } } },
    .{ .kernel_id = "antfly_q4_0_pair_activation_ggml_q8_1_e2b_6144_mmv_v1", .plan_id = pair_plan, .kernel = .{ .shell = .{ .pair = .{ .warps = 3, .decode = .ggml } } } },
    .{ .kernel_id = "antfly_q4_0_pair_activation_ggml_q8_1_e2b_12288_mmv_v1", .plan_id = pair_plan, .kernel = .{ .shell = .{ .pair = .{ .warps = 3, .decode = .ggml } } } },
    .{ .kernel_id = "antfly_q4_0_down_ggml_q8_1_e2b_6144_mmv_v1", .plan_id = down_plan, .kernel = .{ .shell = .{ .down = .{ .threads = 128, .columns = 1, .decode = .ggml } } } },
    .{ .kernel_id = "antfly_q4_0_down_ggml_q8_1_e2b_12288_mmv_v1", .plan_id = down_plan, .kernel = .{ .shell = .{ .down = .{ .threads = 128, .columns = 1, .decode = .ggml } } } },
    .{ .kernel_id = "antfly_q4_0_pair_activation_f32_e2b_6144_exact_v1", .plan_id = pair_plan, .kernel = .{ .exact = .{ .ffn = .pair, .in_dim = 1536, .out_dim = 6144, .threads = 128, .warps = 4, .shared = exact_pair_shared, .first = true } } },
    .{ .kernel_id = "antfly_q4_0_pair_activation_f32_e2b_12288_exact_v1", .plan_id = pair_plan, .kernel = .{ .exact = .{ .ffn = .pair, .in_dim = 1536, .out_dim = 12288, .threads = 128, .warps = 4, .shared = exact_pair_shared, .first = false } } },
    .{ .kernel_id = "antfly_q4_0_down_f32_e2b_6144_exact_v1", .plan_id = down_plan, .kernel = .{ .exact = .{ .ffn = .down, .in_dim = 6144, .out_dim = 1536, .threads = 256, .warps = 8, .shared = exact_down_shared, .first = true } } },
    .{ .kernel_id = "antfly_q4_0_down_f32_e2b_12288_exact_v1", .plan_id = down_plan, .kernel = .{ .exact = .{ .ffn = .down, .in_dim = 12288, .out_dim = 1536, .threads = 256, .warps = 8, .shared = exact_down_shared, .first = false } } },
    .{ .kernel_id = argmax_rows_stage1_kernel_id, .plan_id = "cuda/q4_0/rows_1/argmax/mmv", .kernel = .argmax },
};

/// The standalone (one kernel) source of a candidate.
pub fn candidateSource(comptime entry: Candidate) []const u8 {
    const fmt = @import("std").fmt.comptimePrint;
    const head = "extern \"C\" __global__ void " ++ entry.kernel_id ++ "(\n";
    return switch (entry.kernel) {
        .shell => |kernel| kernelSource(entry.kernel_id, kernel, "unsigned char"),
        .exact => |e| head ++ exactTail(e.ffn, fmt("{d}u", .{e.in_dim}), fmt("{d}u", .{e.out_dim}), e.threads, e.warps),
        .argmax => head ++ argmax_rows_stage1_tail,
    };
}

/// The runtime bundle region of the candidates: the q8_1 row quantizer, then
/// each candidate; the exact widths share one templated body (the width that
/// differs becomes `N0`) behind per-width wrappers.
pub const candidate_region = blk: {
    @setEvalBranchQuota(1_000_000);
    const fmt = @import("std").fmt;
    var out: []const u8 = "// Runtime-owned llama.cpp CUDA block_q8_1 support; generated, never hand-edited.\n\n" ++ ggml_q8_1_quantize_rows ++ "\n";
    for (candidates, 0..) |entry, index| {
        if (index != 0) out = out ++ "\n";
        out = out ++ "// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.\n// kernel_id=" ++
            entry.kernel_id ++ " plan_id=" ++ entry.plan_id ++ "\n";
        switch (entry.kernel) {
            .exact => |e| {
                const varies_in = e.ffn == .down;
                const width = if (varies_in) e.in_dim else e.out_dim;
                if (e.first) {
                    out = out ++ "// cuda-kernel-fold: shared body, instantiated by the wrappers below\ntemplate <unsigned int N0>\n__device__ __forceinline__ void " ++
                        e.shared ++ "(\n" ++ exactTail(
                        e.ffn,
                        if (varies_in) "N0" else fmt.comptimePrint("{d}u", .{e.in_dim}),
                        if (varies_in) fmt.comptimePrint("{d}u", .{e.out_dim}) else "N0",
                        e.threads,
                        e.warps,
                    ) ++ "\n";
                }
                out = out ++ "extern \"C\" __global__ void " ++ entry.kernel_id ++ "(\n" ++ exactParams(e.ffn) ++
                    fmt.comptimePrint("\n) {{ {s}<{d}u>({s}); }}\n", .{ e.shared, width, exactArgs(e.ffn) });
            },
            else => {
                const source = candidateSource(entry);
                out = out ++ source ++ (if (source[source.len - 1] == '\n') "" else "\n");
            },
        }
    }
    break :blk out;
};

test "promoted Q4_0 projection region names each kernel once" {
    const std = @import("std");
    try std.testing.expectEqual(@as(usize, promoted.len), std.mem.count(u8, promoted_region, "extern \"C\" __global__ void"));
    try std.testing.expect(std.mem.indexOf(u8, promoted_region, "uint8_t") == null);
    try std.testing.expect(std.mem.indexOf(u8, comptime projectionTail(.pair, "uint8_t"), "const uint8_t *weight = w == 0") != null);
    try std.testing.expectEqual(@as(usize, candidates.len + 1), std.mem.count(u8, candidate_region, "extern \"C\" __global__ void"));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, candidate_region, "template <unsigned int N0>"));
}
