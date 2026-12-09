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

//! Exact numerical and ownership phases shared before CUDA compilation.

const program = @import("../../native_program.zig");
const Dot = @import("antfly_tile").native_projection.Dot;
const CausalWindow = @import("antfly_tile").native_attention.CausalWindow;
const row_schedules = @import("../../q4_q8_schedule.zig");

pub const attention = .{
    .attention_sum_separate = @import("row_statistics.zig").native_stages.attention_sum_separate,
    .channel_row_maximum = @import("row_statistics.zig").native_stages.channel_row_maximum,
    .cross_row_maximum = @import("row_statistics.zig").native_stages.cross_row_maximum,
    .channel_row_sum = @import("row_statistics.zig").native_stages.channel_row_sum,
    .cross_row_sum = @import("row_statistics.zig").native_stages.cross_row_sum,
    .relative_maximum = @import("antfly_tile").native_statistics.Tree.native(.{
        .integer = "unsigned int",
        .lane = "tid",
        .threads = "kThreads",
        .barrier = "__syncthreads();",
        .operation = .maximum,
        .maximum = "fmaxf",
        .broadcast = "max_score",
        .planes = &.{.{ .partial = "reductions", .value = "local_max" }},
    }),
    .relative_denominator = @import("antfly_tile").native_statistics.Tree.native(.{
        .integer = "unsigned int",
        .lane = "tid",
        .threads = "kThreads",
        .barrier = "__syncthreads();",
        .planes = &.{.{ .partial = "reductions", .value = "local_sum" }},
    }),

    .relative_products = @import("antfly_tile").native_projection.accumulate(&.{
        .{ .left = "q_value", .right = "k_value" },           .{ .left = "q_value", .right = "k_r[rel_base + j]" },
        .{ .left = "q_r[rel_base + j]", .right = "k_value" },
    }, .termwise, "partial"),
    .relative_stream_f16 = @import("antfly_tile").native_attention.RelativeRow64.cudaStream(.f16),
    .relative_stream_f32 = @import("antfly_tile").native_attention.RelativeRow64.cudaStream(.f32),
    .relative_softmax = relativeSoftmax(false),
    .qk_mma_dot_single = program.render(qk_mma_dot, .{ .indent = "        " }),
    .qk_mma_dot_grouped = program.render(qk_mma_dot, .{ .indent = "            " }),
    .paged_key_dot_cached = program.render(paged_key_dot, .{ .indent = "        " }),
    .paged_key_dot_replayed = program.render(paged_key_dot, .{ .indent = "            " }),
    .f16_page_admission =
    \\        mask_len != 0u ||
    \\        bias_mode != 0u ||
    \\        format != 2u ||
    \\        value_format != 2u ||
    \\        key_row_bytes != expected_row_bytes ||
    \\        base_key_row_bytes != expected_row_bytes ||
    \\        value_row_bytes != expected_row_bytes ||
    \\        !antfly_tq_f16_prefill_page_layout_valid(
    \\            kv_seq_len,
    \\            block_table,
    \\            block_count,
    \\            page_size_tokens,
    \\            physical_token_capacity
    \\        ) ||
    \\        decode_scalars != 0) return;
    \\
    \\    const unsigned int head = blockIdx.x;
    \\    const unsigned int tile_row_start = blockIdx.y * tile_m;
    \\    if (head >= num_heads || tile_row_start >= q_seq_len) return;
    ,
    .paged_key_visibility =
    \\        unsigned int key_pos = kv_position_offset + ki;
    ++ "        bool valid = " ++ CausalWindow.native("query_pos", "key_pos", "sliding_window") ++ ";\n" ++
        \\        if (key_pos > query_pos && attn_or_mask != nullptr) {
        \\            const unsigned long long index = static_cast<unsigned long long>(query_pos) * total_sequence_len + key_pos;
        \\            valid = index < mask_len && attn_or_mask[index] != 0u;
        \\        }
        \\
    ++
        \\        unsigned int physical_token = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
        \\        if (physical_token == 0xffffffffu) valid = false;
        \\        const unsigned char* k_row = valid ? k + tq_row_offset(physical_token, key_row_bytes) : k;
    ,
    .online_softmax_shared_half = "            ANTFLY_CUDA_ATTENTION_ONLINE_ROW64(__expf, probabilities[row * N + lane + j * 32u] = __float2half_rn(p);)",
    .online_softmax_register_f32 = "            ANTFLY_CUDA_ATTENTION_ONLINE_ROW64(__expf, staged_probabilities[g][j] = p;)",
    .dense_gqa_parameters =
    \\    float* dst,
    \\    const float* q,
    \\    const float* k,
    \\    const float* v,
    \\    const unsigned char* attn_or_mask,
    \\    const float* bias,
    \\    unsigned int batch,
    \\    unsigned int q_seq_len,
    \\    unsigned int kv_seq_len,
    \\    unsigned int num_heads,
    \\    unsigned int num_kv_heads,
    \\    unsigned int head_dim,
    \\    unsigned int query_position_offset,
    \\    unsigned int kv_position_offset,
    \\    unsigned int sliding_window,
    \\    unsigned int total_sequence_len,
    \\    unsigned int mask_len,
    ,
    .visible_key_window =
    \\    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
    \\        ANTFLY_CAUSAL_KEY_WINDOW(unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    \\    }
    ,
    .tensor_attention_tile =
    \\    const unsigned int tid = threadIdx.x, lane = tid & 31u, warp = tid >> 5u;
    \\    const unsigned int tiles = (seq + M - 1u) / M;
    \\    const unsigned int start = (blockIdx.x % tiles) * M;
    \\    const unsigned int matrix = blockIdx.x / tiles, head = matrix % heads, b = matrix / heads;
    \\    if (b >= batch) return;
    \\    const unsigned int hidden = heads * D, head_off = head * D;
    ,
    .cross_attention_scores =
    \\    for (unsigned int ki = 0; ki < enc_seq; ++ki) {
    \\        if (mask != nullptr && mask[b * enc_seq + ki] == 0ll) continue;
    \\        unsigned int k_base = (b * enc_seq + ki) * hidden + head * head_dim;
    \\        float score = 0.0f;
    ++ (Dot{ .integer = "unsigned int", .index = "j", .end = "head_dim", .left = "q[q_base + j]", .right = "k[k_base + j]", .accumulator = "score", .indent = "        " }).native() ++
        \\        score *= scale;
    ,
    .self_scores =
    \\        if (causal && ki > qi) continue;
    \\        if (has_mask && mask[b * seq_len + ki] == 0ll) continue;
    \\        float score = 0.0f;
    \\        unsigned int q_base = head_major ? ((b * num_heads + head) * seq_len + qi) * head_dim : (b * seq_len + qi) * hidden + head * head_dim;
    \\        unsigned int k_base = head_major ? ((b * num_heads + head) * seq_len + ki) * head_dim : (b * seq_len + ki) * hidden + head * head_dim;
    ++ (Dot{ .integer = "unsigned int", .index = "j", .end = "head_dim", .left = "q[q_base + j]", .right = "k[k_base + j]", .accumulator = "score", .indent = "        " }).native() ++
        \\        score *= scale;
        \\        if (bias_mode == 1u) score += bias[(head * seq_len + qi) * seq_len + ki];
        \\        if (bias_mode == 2u) score += bias[((b * num_heads + head) * seq_len + qi) * seq_len + ki];
    ,
    .masked_cross_scores =
    \\        unsigned int key_pos = kv_position_offset + ki;
    ++ "        bool valid = " ++ CausalWindow.native("query_pos", "key_pos", "sliding_window") ++ ";\n" ++
        \\        if (!valid) continue;
        \\
        \\        unsigned int q_base = (b * q_seq_len + qi) * q_hidden + head * head_dim;
        \\        unsigned int k_base = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim;
        \\        float score = 0.0f;
    ++ (Dot{ .integer = "unsigned int", .index = "j", .end = "head_dim", .left = "q[q_base + j]", .right = "k[k_base + j]", .accumulator = "score", .indent = "        " }).native() ++
        \\        score *= scale;
        \\        if (bias_mode == 1u) score += bias[(head * q_seq_len + qi) * kv_seq_len + ki];
        \\        if (bias_mode == 2u) score += bias[((b * num_heads + head) * q_seq_len + qi) * kv_seq_len + ki];
    ,
};

pub const projection = .{
    .projection_tile_sum = @import("row_statistics.zig").native_stages.projection_tile_sum,
    .q4q8_linear2_entry = row_schedules.linear2.entry(),
    .q4q8_linear2_abi = row_schedules.linear2.cppAbi(),
    .q4q8_linear2_rows = @import("std").fmt.comptimePrint("{d}", .{row_schedules.linear2.rows}),
    .q4q8_linear_columns = @import("std").fmt.comptimePrint("{d}", .{row_schedules.linear4.columns}),
    .q4q8_linear_warps = @import("std").fmt.comptimePrint("{d}", .{row_schedules.linear4.warps}),
    .q4q8_linear_last_column = @import("std").fmt.comptimePrint("{d}", .{row_schedules.linear4.columns - 1}),
    .q4q8_linear4_rows = @import("std").fmt.comptimePrint("{d}", .{row_schedules.linear4.rows}),
    .q4q8_linear8_rows = @import("std").fmt.comptimePrint("{d}", .{row_schedules.linear8.rows}),
    .q4q8_qkv_columns = @import("std").fmt.comptimePrint("{d}", .{row_schedules.qkv4.columns}),
    .q4q8_qkv_rows = @import("std").fmt.comptimePrint("{d}", .{row_schedules.qkv4.rows}),
    .q4q8_qkv_warps = @import("std").fmt.comptimePrint("{d}", .{row_schedules.qkv4.warps}),
    .q4q8_qkv_last_column = @import("std").fmt.comptimePrint("{d}", .{row_schedules.qkv4.columns - 1}),
    .q4q8_qkv_entry = row_schedules.qkv4.entry(),
    .q4q8_qkv_abi = row_schedules.qkv4.cppAbi(),
    .q4q8_rows_linear = program.render(q4q8_rows, row_schedules.linear4.phase()),
    .q4q8_rows_qkv = program.render(q4q8_rows, row_schedules.qkv4.phase()),
    .q4q8_pair_dot_u32_inner = program.render(q4q8_pair_dot, .{ .indent = "                ", .index_cast = "" }),
    .q4q8_pair_dot_u64_inner = program.render(q4q8_pair_dot, .{ .indent = "                ", .index_cast = "(size_t)" }),
    .q4q8_pair_dot_u32_tail = program.render(q4q8_pair_dot, .{ .indent = "                    ", .index_cast = "" }),
    .q4q8_pair_warp_tile8 = pairWarp("8u", "4u", false),
    .q4q8_pair_warp_tile4 = pairWarp("4u", "Warps", false),
    .q4q8_pair_warp_scalar = pairWarp("4u", "4u", false),
    .q4q8_pair_warp_routed = pairWarp("cols", "8u", true),
    .pair_result_row_warps = pairResult("Warps", "0", "dst[row * out_dim + col]"),
    .pair_result_routed = pairResult("8u", "0u", "dst[(size_t)route * out_dim + col]"),
    .pair_projection_tile =
    \\    unsigned int global = blockIdx.x;
    \\    unsigned int row = global / tiles_per_row;
    \\    if (row >= rows) return;
    \\    unsigned int tile_local = global - row * tiles_per_row;
    \\    unsigned int projection = tile_local / tiles;
    \\    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    \\    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    \\    float* dst = projection == 0u ? dst_a : dst_b;
    ,
    .q4_q8_pair_dot =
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
    ,
    .qkv_projection_tile =
    \\    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    \\    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    \\    unsigned int tiles_per_row = q_tiles + kv_tiles * 2u;
    \\    unsigned int global = blockIdx.x;
    \\    unsigned int row = global / tiles_per_row;
    \\    if (row >= rows) return;
    \\    unsigned int tile = global - row * tiles_per_row;
    ,
    .q4k_biased_dot =
    \\    unsigned int row_blocks = in_dim / 256u;
    \\    float acc = bias[col];
    \\    for (unsigned int block = 0; block < row_blocks; ++block) {
    \\        const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
    \\        for (unsigned int i = 0; i < 256u; ++i) {
    \\            acc += input[row * in_dim + block * 256u + i] * antfly_q4k_value(bp, i);
    \\        }
    \\    }
    ,
    .gate_up_warp_publish = program.render(
        \\            unsigned int col = col_tile + c;
        \\            if (col < out_dim) {
        \\{{result}}
        \\            }
    , .{ .result = pairResult("4u", "0", "dst[row * out_dim + col]") }),
    .qkv_planes =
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
    ,
    .q6_suppressed_selection =
    \\                    #pragma unroll
    \\                    for (unsigned int w = 0u; w < 8u; ++w) {
    \\                        if (w >= warp_count) continue;
    \\                        value += warp_partial[c][w];
    \\                    }
    \\                    bool suppressed = false;
    \\                    if (suppress_count != 0u) {
    \\                        for (unsigned int j = 0; j < suppress_count; ++j) {
    \\                            int token_id = suppress_token_ids[j];
    \\                            if (token_id >= 0 && (unsigned int)token_id == col) {
    \\                                suppressed = true;
    \\                                break;
    \\                            }
    \\                        }
    \\                    }
    \\                    if (suppressed) continue;
    \\                    if (value > best_value || (value == best_value && col < best_index)) {
    \\                        best_value = value;
    \\                        best_index = col;
    \\                    }
    ,
};

// Publication precision and storage remain properties of the static schedule.

const q4q8_pair_dot =
    \\{{indent}}const unsigned char* gate_bp = weight_gate + ({{index_cast}}col * row_blocks + block) * 18u;
    \\{{indent}}const unsigned char* up_bp = weight_up + ({{index_cast}}col * row_blocks + block) * 18u;
    \\{{indent}}gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\{{indent}}up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
;

/// Original two-plane warp publication; barriers stay with each caller.
/// Routed storage retains const temporaries and its unsigned loop literal.
pub fn pairWarp(comptime cols: []const u8, comptime warps: []const u8, comptime routed: bool) []const u8 {
    return program.render(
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
    return program.render(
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
const q4q8_rows =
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

const tile = @import("antfly_tile");
pub const elementwise = .{
    .relative_maximum = attention.relative_maximum,
    .relative_denominator = attention.relative_denominator,
    .selected_maximum = @import("antfly_tile").native_statistics.Tree.native(.{
        .integer = "unsigned int",
        .lane = "threadIdx.x",
        .threads = "blockDim.x",
        .barrier = "__syncthreads();",
        .operation = .maximum,
        .maximum = "fmaxf",
        .broadcast = "row_max",
        .planes = &.{.{ .partial = "reduction", .value = "local_max" }},
    }),
    .selected_denominator = @import("antfly_tile").native_statistics.Tree.native(.{
        .integer = "unsigned int",
        .lane = "threadIdx.x",
        .threads = "blockDim.x",
        .barrier = "__syncthreads();",
        .planes = &.{.{ .partial = "reduction", .value = "local_sum" }},
    }),
    .gelu_derivative_x = tile.native_math.geluDerivative(tile.fexpr.lit(1).minus(tile.fexpr.operand("t").times(tile.fexpr.operand("t")))).renderNative(tile.native_math.cuda, .{ .value = "x", .t = "t", .x2 = "x2" }, null),
};
const AdamW = @import("antfly_tile").native_math.AdamW;
const math_cuda = @import("antfly_tile").native_math.cuda;
pub const training = .{
    .adamw_first = AdamW.first.renderNative(math_cuda, .{ .beta1 = "beta1", .m = "m[i]", .g = "g" }, null),
    .adamw_second = AdamW.second.renderNative(math_cuda, .{ .beta2 = "beta2", .v = "v[i]", .g = "g" }, null),
    .adamw_update = AdamW.update.renderNative(math_cuda, .{ .m_hat = "m_hat", .root_v = "sqrtf(v_hat)", .eps = "eps", .decay = "weight_decay", .w = "w" }, null),
    .training_tensor_sum = @import("row_statistics.zig").native_stages.training_tensor_sum,
    .relative_probability_vjp_sum = @import("row_statistics.zig").native_stages.relative_probability_vjp_sum,
    .relative_softmax = relativeSoftmax(true),
};

const paged_key_dot =
    \\{{indent}}float partial = 0.0f;
    \\{{indent}}if (valid && lane < head_dim) {
    \\{{indent}}    unsigned int value_index = kv_head * head_dim + lane;
    \\{{indent}}    float key_value = format == 0u
    \\{{indent}}        ? antfly_tq_decode_polar4_at(k_row, value_index)
    \\{{indent}}        : (format == 1u
    \\{{indent}}            ? antfly_tq_decode_turbo3_at(k_row, value_index)
    \\{{indent}}            : antfly_tq_f16_value(k_row, value_index));
    \\{{indent}}    partial = q[q_base + lane] * key_value;
    \\{{indent}}}
    \\{{indent}}reduce[lane] = partial;
    \\{{indent}}__syncthreads();
    \\{{indent}}for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
    \\{{indent}}    if (lane < stride) reduce[lane] += reduce[lane + stride];
    \\{{indent}}    __syncthreads();
    \\{{indent}}}
;

const qk_mma_dot =
    \\{{indent}}ANTFLY_CUDA_WMMA_LIVE_DOT16_F32(dot, half, wmma::col_major, d, D, qt + qr * 16u * P + d, P, kt + kc * 16u * P + d, P, qf, kf)
;

const relative_softmax =
    \\    float local_max = -3.402823466e+38f;
    \\    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
    \\        if (antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) {
    \\            float score = {{score_function}}(q, k, q_r, k_r, b, qi, ki, head, seq_len, num_heads, head_dim);
    \\            scores[ki] = score;
    \\{{#training}}            d_probability[ki] = antfly_attention_probability_vjp_dot_f32(v, d_out, b, qi, ki, head, seq_len, num_heads, head_dim);
    \\{{/training}}
    \\            local_max = fmaxf(local_max, score);
    \\        } else {
    \\            scores[ki] = -3.402823466e+38f;
    \\{{#training}}            d_probability[ki] = 0.0f;
    \\{{/training}}
    \\        }
    \\    }
    \\{{maximum_tree}}
    \\    float local_sum = 0.0f;
    \\    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
    \\        if (antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) {
    \\            float e = expf(scores[ki] - row_max);
    \\            scores[ki] = e;
    \\            local_sum += e;
    \\        }{{^training}} else {
    \\            scores[ki] = 0.0f;
    \\        }{{/training}}
    \\    }
    \\{{sum_tree}}
    \\    float {{denominator}} = reduction[0];
    \\    __syncthreads();
;

fn relativeSoftmax(comptime training_mode: bool) []const u8 {
    return program.render(relative_softmax, .{ .maximum_tree = @import("antfly_tile").native_statistics.Tree.native(.{
        .integer = "unsigned int",
        .lane = "tid",
        .threads = "blockDim.x",
        .barrier = "__syncthreads();",
        .maximum = "fmaxf",
        .operation = .maximum,
        .broadcast = "row_max",
        .planes = &.{.{ .partial = "reduction", .value = "local_max" }},
    }), .sum_tree = @import("antfly_tile").native_statistics.Tree.native(.{
        .integer = "unsigned int",
        .lane = "tid",
        .threads = "blockDim.x",
        .barrier = "__syncthreads();",
        .planes = &.{.{ .partial = "reduction", .value = "local_sum" }},
    }), .training = training_mode, .score_function = "antfly_relative_attention_score_f32", .denominator = if (training_mode) "denominator" else "denom" });
}

/// Four-column fixed-row Q4/Q8 paired projection. Static L2 prefetching
/// preserves each future-column issue point; neither traversal nor folds move.
pub fn fixedRowPair(comptime row_blocks: u32, comptime prefetch_l2: bool) []const u8 {
    return program.render(
        \\    const unsigned int cols = 4u;
        \\    const unsigned int row_blocks = {{row_blocks}}u;
        \\    unsigned int col_tile = blockIdx.x * cols;
        \\    unsigned int tid = threadIdx.x;
        \\    unsigned int lane = tid & 31u;
        \\    unsigned int warp = tid >> 5;
        \\    __shared__ float gate_partial[4][{{warps}}];
        \\    __shared__ float up_partial[4][{{warps}}];
        \\    float gate_acc[4];
        \\    float up_acc[4];
        \\    #pragma unroll
        \\    for (unsigned int c = 0; c < cols; ++c) {
        \\        gate_acc[c] = 0.0f;
        \\        up_acc[c] = 0.0f;
        \\    }
        \\
        \\    unsigned int iqs = (tid & 1u) * 2u;
        \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        \\        const unsigned char* q8_bp = q8_input + block * 36u;
        \\#include "{{half_load_include}}"
        \\
        \\        #pragma unroll
        \\        for (unsigned int c = 0u; c < cols; ++c) {
        \\{{prefetch}}
        \\            unsigned int col = col_tile + c;
        \\{{dot}}
        \\        }
        \\    }
        \\
        \\{{warp_publish}}
        \\    __syncthreads();
        \\    if (tid == 0u) {
        \\        #pragma unroll
        \\        for (unsigned int c = 0; c < cols; ++c) {
        \\{{result}}
        \\        }
        \\    }
    , .{
        .row_blocks = @import("std").fmt.comptimePrint("{d}", .{row_blocks}),
        .half_load_include = if (prefetch_l2) "q4_q8_half_block_load.cuh" else "../kernels/q4_q8_half_block_load.cuh",
        .warps = if (prefetch_l2) "8" else "Warps",
        .warp_publish = pairWarp("cols", if (prefetch_l2) "8u" else "Warps", false),
        .dot = program.render(q4q8_pair_dot, .{ .indent = "            ", .index_cast = "" }),
        .result = pairResult(if (prefetch_l2) "8u" else "Warps", "0", "dst[col_tile + c]"),
        .prefetch = if (prefetch_l2)
            \\            if (c + 1u < cols && (tid & 1u) == 0u) {
            \\                antfly_quant_rows_prefetch_l2(weight_gate + ((col_tile + c + 1u) * row_blocks + block) * 18u);
            \\                antfly_quant_rows_prefetch_l2(weight_up + ((col_tile + c + 1u) * row_blocks + block) * 18u);
            \\            }
        else
            "",
    });
}
