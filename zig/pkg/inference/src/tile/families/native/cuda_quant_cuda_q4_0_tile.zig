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
const row_schedules = @import("../../q4_q8_schedule.zig");

const program_0 =
    \\extern "C" __global__ void {{name}}(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    \\    unsigned int col_tile = blockIdx.x * 4u;
    \\    unsigned int row = blockIdx.y;
    \\    if (row >= rows) return;
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    unsigned int row_blocks = in_dim / 32u;
    \\    __shared__ float warp_partial[4][{{literal_5}}];
    \\    float acc[4];
    \\    bool full_tile = col_tile + 3u < out_dim;
    \\    termite_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, row, row_blocks, out_dim, col_tile, full_tile, tid);
    \\    termite_store_q4_0_cols_warp_sum_warps<4u, {{literal_10}}>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
    \\}
    \\
;

const program_1 =
    \\extern "C" __global__ void {{name}}(
    \\    float* dst,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight
    \\) {
    \\    const unsigned int cols = 4u;
    \\    const unsigned int row_blocks = {{literal_1}};
    \\    unsigned int col_tile = blockIdx.x * cols;
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    __shared__ float warp_partial[4][{{literal_5}}];
    \\    float acc[4];
    \\    termite_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, 0u, row_blocks, 0u, col_tile, true, tid);
    \\    termite_store_q4_0_cols_warp_sum_warps<4u, {{literal_12}}, true, true>(dst, 0u, 0u, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
    \\}
    \\
;

const program_2 =
    \\extern "C" __global__ void {{name}}(ANTFLY_CUDA_LINEAR_Q4_0_ACTIVATION_SLICE_LAST_DIM_F32_TILE4_PARAMS) {
    \\    unsigned int col_tile = blockIdx.x * 4u;
    \\    unsigned int row = blockIdx.y;
    \\    if (row >= rows) return;
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    __shared__ float warp_partial[4][{{literal_4}}];
    \\    termite_q4_0_activation_slice_partials<{{literal_5}}>(input, weight, in_dim, out_dim, row, col_tile, tid, lane, warp, warp_partial);
    \\    __syncthreads();
    \\    if (tid == 0u) {
    \\        #pragma unroll
    \\        for (unsigned int c = 0; c < 4u; ++c) {
    \\            unsigned int col = col_tile + c;
    \\            if (col < out_dim) {
    \\                float y = 0.0f;
    \\                #pragma unroll
    \\                for (unsigned int w = 0; w < {{literal_10}}; ++w) y += warp_partial[c][w];
    \\                dst[row * out_dim + col] =
    \\                    termite_decoder_activation_f32(y, activation) *
    \\                    source[row * source_cols + source_start + col];
    \\            }
    \\        }
    \\    }
    \\}
    \\
;

const program_3 =
    \\extern "C" __global__ void {{name}}(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
    \\    termite_q4_0_tile_cols<{{literal_0}}, {{literal_1}}, true>(dst, gate, weight, rows, in_dim, out_dim, up, activation);
    \\}
    \\
;

pub const source_0 = program.join(&.{
    \\extern "C" __global__ void termite_linear_q4_0_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    \\    termite_q4_0_tile_cols<4u>(dst, input, weight, rows, in_dim, out_dim);
    \\}
    \\
    ,

    \\
    \\
    ,

    \\extern "C" __global__ void termite_linear_q4_0_f32_tile4_w4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    \\    termite_q4_0_tile_cols<4u, 4u>(dst, input, weight, rows, in_dim, out_dim);
    \\}
    \\
});

pub const source_1 = program.join(&.{
    program.render(program_0, .{ .name = "termite_linear_q4_0_q8_1_f32_tile4", .literal_5 = "4", .literal_10 = "4u" }),

    \\
    \\
    ,
    program.render(program_1, .{ .name = "termite_linear_q4_0_q8_1_f32_tile4_e4b_attn_2048", .literal_1 = "64u", .literal_5 = "4", .literal_12 = "4u" }),

    \\
    \\
    ,
    program.render(program_1, .{ .name = "termite_linear_q4_0_q8_1_f32_tile4_e4b_attn_4096", .literal_1 = "128u", .literal_5 = "4", .literal_12 = "4u" }),

    \\
    \\
    ,
    program.render(program_0, .{ .name = "termite_linear_q4_0_q8_1_f32_tile4_w8", .literal_5 = "8", .literal_10 = "8u" }),

    \\
    \\#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
    \\#include "../kernels/routed_q4_q8_warp_columns.cuh"
    \\
    \\// Two output columns share the Q8 input correction. Keep the original
    \\// half-block dot products and the original order of the inter-warp fold.
    \\template<unsigned Warps>
    \\__device__ __forceinline__ void antfly_q4_q8_two_columns(
    \\    float* dst, const unsigned char* input, const unsigned char* weight,
    \\    unsigned blocks, unsigned column) {
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned iqs = (tid & 1u) * 2u;
    \\    float sums[2] = {};
    \\    for (unsigned block = tid / 2; block < blocks; block += Warps * 16) {
    \\        const unsigned char* q8_bp = input + block * 36u;
    \\#include "../kernels/q4_q8_half_block_load.cuh"
    \\        constexpr int ones = 0x01010101;
    \\        int input_sum = __dp4a(q8_low0, ones, 0);
    \\        input_sum = __dp4a(q8_high0, ones, input_sum);
    \\        input_sum = __dp4a(q8_low1, ones, input_sum);
    \\        const int correction = -8 * __dp4a(q8_high1, ones, input_sum);
    \\        #pragma unroll
    \\        for (unsigned c = 0; c < 2; ++c) {
    \\            const unsigned char* bp = weight + ((size_t)(column + c) * blocks + block) * 18u;
    \\            sums[c] += antfly_routed_q4_q8_dot_half_block(bp, q8_d, iqs,
    \\                correction, q8_low0, q8_high0, q8_low1, q8_high1);
    \\        }
    \\    }
    \\    __shared__ float partial[2][Warps];
    \\    #pragma unroll
    \\    for (unsigned c = 0; c < 2; ++c) {
    \\        const float sum = termite_warp_reduce_sum(sums[c]);
    \\        if ((tid & 31u) == 0) partial[c][tid / 32] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (tid < 2) {
    \\        float sum = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned w = 0; w < Warps; ++w) sum += partial[tid][w];
    \\        dst[column + tid] = sum;
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile2_w8(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    \\    antfly_q4_q8_two_columns<8>(dst, q8_input, weight, in_dim / 32u, blockIdx.x * 2u);
    \\}
    \\
    \\extern "C" __global__ void antfly_linear_q4_0_qkv_q8_1_f32_tile2_w4(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    \\    const unsigned column = blockIdx.x * 2u;
    \\    if (column < q_out_dim) {
    \\        antfly_q4_q8_two_columns<4>(dst_q, q8_input, weight_q, in_dim / 32u, column);
    \\    } else if (column < q_out_dim + kv_out_dim) {
    \\        antfly_q4_q8_two_columns<4>(dst_k, q8_input, weight_k, in_dim / 32u, column - q_out_dim);
    \\    } else {
    \\        antfly_q4_q8_two_columns<4>(dst_v, q8_input, weight_v, in_dim / 32u, column - q_out_dim - kv_out_dim);
    \\    }
    \\}
    \\#endif
    \\
    ,
});

pub const source_2 = program.join(&.{
    program.render(
        \\extern "C" __global__ void {{entry}}({{abi}}) {
        \\    termite_q4_0_q8_1_rows_impl<{{rows}}u>(dst, q8_input, weight, rows, in_dim, out_dim);
        \\}
        \\
    , row_schedules.linear4.native()),

    \\
    \\
    ,

    program.render(
        \\extern "C" __global__ void {{entry}}({{abi}}) {
        \\    termite_q4_0_q8_1_rows_impl<{{rows}}u>(dst, q8_input, weight, rows, in_dim, out_dim);
        \\}
        \\
    , row_schedules.linear8.native()),

    \\
    \\
    ,
    program.render(program_1, .{ .name = "termite_linear_q4_0_q8_1_f32_tile4_w8_e4b_down", .literal_1 = "320u", .literal_5 = "8", .literal_12 = "8u" }),
});

pub const source_3 = program.render(program_1, .{ .name = "termite_linear_q4_0_q8_1_f32_tile4_w10_e4b_down", .literal_1 = "320u", .literal_5 = "10", .literal_12 = "10u" });

pub const source_4 =
    \\extern "C" __global__ void termite_linear_q4_0_f32_tile8(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    \\    termite_q4_0_tile_cols<8u>(dst, input, weight, rows, in_dim, out_dim);
    \\}
    \\
;

pub const source_5 = program.join(&.{
    program.render(program_2, .{ .name = "termite_linear_q4_0_activation_slice_last_dim_f32_tile4", .literal_4 = "8", .literal_5 = "8u", .literal_10 = "8u" }),

    \\
    \\
    ,
    program.render(program_2, .{ .name = "termite_linear_q4_0_activation_slice_last_dim_f32_tile4_w4", .literal_4 = "4", .literal_5 = "4u", .literal_10 = "4u" }),
});

pub const source_6 = program.join(&.{
    program.render(program_3, .{ .name = "termite_linear_q4_0_gated_down_f32_tile4", .literal_0 = "4u", .literal_1 = "8u" }),

    \\
    \\
    ,
    program.render(program_3, .{ .name = "termite_linear_q4_0_gated_down_f32_tile4_w4", .literal_0 = "4u", .literal_1 = "4u" }),

    \\
    \\
    ,
    program.render(program_3, .{ .name = "termite_linear_q4_0_gated_down_f32_tile8", .literal_0 = "8u", .literal_1 = "8u" }),

    \\
    \\
    ,
    program.render(program_3, .{ .name = "termite_linear_q4_0_gated_down_f32_tile16", .literal_0 = "16u", .literal_1 = "8u" }),
});
