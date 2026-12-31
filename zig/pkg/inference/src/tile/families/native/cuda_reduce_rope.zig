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

pub const source_0 =
    \\extern "C" __global__ void antfly_rope_f32(ANTFLY_CUDA_ROPE_PARAMS) {
    \\    antfly_rope_impl<false, false>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, 1.0f, nullptr);
    \\}
    \\
;

pub const mrope_phase =
    \\    unsigned int rotary_pairs = head_dim / 2u;
    \\    unsigned int pair = d < rotary_pairs ? d : d - rotary_pairs;
    \\    unsigned int axis = 0u;
    \\    if ((pair % 3u) == 1u && pair < section_height * 3u) {
    \\        axis = 1u;
    \\    } else if ((pair % 3u) == 2u && pair < section_width * 3u) {
    \\        axis = 2u;
    \\    }
    \\    unsigned int token = chunk / chunks_per_token;
    \\    unsigned int position = positions[axis * token_count + token];
    \\    float exponent = (2.0f * (float)pair) / (float)head_dim;
    \\    float frequency = 1.0f / powf(theta, exponent);
    \\    float angle = (float)position * freq_scale * frequency;
;

pub const source_1 =
    \\extern "C" __global__ void antfly_qwen3vl_mrope_f32(ANTFLY_CUDA_QWEN3VL_MROPE_F32_PARAMS) {
    \\    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    \\    unsigned int total = total_chunks * head_dim;
    \\    if (idx >= total) return;
    \\
    \\    unsigned int chunk = idx / head_dim;
    \\    unsigned int d = idx - chunk * head_dim;
++ "\n" ++ mrope_phase ++ "\n" ++
    \\    dst[idx] = antfly_qwen3vl_rotate(input, chunk * head_dim, pair, rotary_pairs, d, angle);
    \\}
    \\
;

pub const source_2 =
    \\extern "C" __global__ void antfly_qwen3vl_vision_rope_f32(ANTFLY_CUDA_QWEN3VL_VISION_ROPE_PARAMS) {
    \\    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    \\    unsigned int total = total_chunks * head_dim;
    \\    if (idx >= total) return;
    \\
    \\    unsigned int chunk = idx / head_dim;
    \\    unsigned int d = idx - chunk * head_dim;
    \\    unsigned int rotary_pairs = head_dim / 2u;
    \\    unsigned int pairs_per_axis = rotary_pairs / 2u;
    \\    unsigned int pair = d < rotary_pairs ? d : d - rotary_pairs;
    \\    unsigned int axis = pair < pairs_per_axis ? 0u : 1u;
    \\    unsigned int local_pair = pair % pairs_per_axis;
    \\    unsigned int token = chunk / heads_per_token;
    \\    unsigned int position = positions[axis * token_count + token];
    \\    float exponent = (2.0f * (float)local_pair) / (float)(head_dim / 2u);
    \\    float frequency = 1.0f / powf(theta, exponent);
    \\    float angle = (float)position * frequency;
    \\    dst[idx] = antfly_qwen3vl_rotate(input, chunk * head_dim, pair, rotary_pairs, d, angle);
    \\}
    \\
    \\extern "C" __global__ void antfly_rope_decode_scalars_f32(ANTFLY_CUDA_ROPE_DECODE_SCALARS_PARAMS) {
    \\    antfly_rope_impl<false, true>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, 1.0f, decode_scalars);
    \\}
    \\
;

pub const source_3 =
    \\extern "C" __global__ void antfly_rope_scaled_f32(ANTFLY_CUDA_ROPE_SCALED_PARAMS) {
    \\    antfly_rope_impl<true, false>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, scale, nullptr);
    \\}
    \\
    \\extern "C" __global__ void antfly_rope_scaled_decode_scalars_f32(ANTFLY_CUDA_ROPE_SCALED_DECODE_SCALARS_PARAMS) {
    \\    antfly_rope_impl<true, true>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, scale, decode_scalars);
    \\}
    \\
    \\extern "C" __global__ void antfly_rope_per_item_f32(ANTFLY_CUDA_ROPE_PER_ITEM_PARAMS) {
    \\    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    \\    unsigned int total_chunks = batch * max_seq_len * num_heads;
    \\    unsigned int total = total_chunks * head_dim;
    \\    if (idx >= total) return;
    \\    unsigned int chunk = idx / head_dim;
    \\    unsigned int d = idx - chunk * head_dim;
    \\    unsigned int token = chunk / num_heads;
    \\    unsigned int item = token / max_seq_len;
    \\    unsigned int pos = token - item * max_seq_len;
    \\    unsigned int position = 0u;
    \\    if (item < batch && pos < query_lengths[item]) {
    \\        position = position_offsets[item] + pos;
    \\    }
    \\    unsigned int base = chunk * head_dim;
    \\    dst[idx] = antfly_rope_value(input, base, d, head_dim, rope_dim, position, theta, freq_scale, consecutive_pairs);
    \\}
    \\
;

pub const source_4 =
    \\extern "C" __global__ void antfly_rms_norm_heads_rope_f32(ANTFLY_CUDA_RMS_NORM_HEADS_ROPE_PARAMS) {
    \\    antfly_rms_norm_heads_rope_impl<false>(dst, input, weight, total_chunks, head_dim, rope_dim, eps, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, output_scale, nullptr);
    \\}
    \\
    \\extern "C" __global__ void antfly_rms_norm_heads_rope_decode_scalars_f32(ANTFLY_CUDA_RMS_NORM_HEADS_ROPE_DECODE_SCALARS_PARAMS) {
    \\    antfly_rms_norm_heads_rope_impl<true>(dst, input, weight, total_chunks, head_dim, rope_dim, eps, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, output_scale, decode_scalars);
    \\}
    \\
;

/// Static source-value specialization, registered as a separate family so
/// historical rotary region keys and original source_N bytes stay unchanged.
pub const bf16_source =
    \\// native-program:entry antfly_rotary_axis_bf16_values_f32
    \\#include "../kernels/rotary_program.cuh"
    \\extern "C" __global__ void antfly_rotary_axis_bf16_values_f32(ANTFLY_CUDA_ROTARY_AXIS_BF16_VALUES_F32_PARAMS) {
    \\    antfly_rotary_indexed<antfly_rotary_products::bf16_source>(dst,input,positions,total_chunks,token_count,chunks_per_token,head_dim,theta,freq_scale,section_height,section_width);
    \\}
    \\
;

/// Packed Q/K/V rows split with the two-axis vision rotation of
/// `antfly_qwen3vl_vision_rope_f32` (the same expressions, so Q's bits equal
/// a split then that rope) while K and V are rounded to F16 with
/// `__float2half_rn` for attention over F16 keys and values. Positions are
/// axis-major `[2][rows]`; one thread per output column of a row.
pub const split_rotary_qkv_source =
    \\// native-program:entry antfly_split_rotary_qkv_f16kv_f32
    \\extern "C" __global__ void antfly_split_rotary_qkv_f16kv_f32(ANTFLY_CUDA_SPLIT_ROTARY_QKV_F16KV_PARAMS) {
    \\    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    \\    unsigned int total = rows * hidden;
    \\    if (idx >= total) return;
    \\
    \\    unsigned int row = idx / hidden;
    \\    unsigned int column = idx - row * hidden;
    \\    unsigned int head = column / head_dim;
    \\    unsigned int d = column - head * head_dim;
    \\    unsigned int rotary_pairs = head_dim / 2u;
    \\    unsigned int pairs_per_axis = rotary_pairs / 2u;
    \\    unsigned int pair = d < rotary_pairs ? d : d - rotary_pairs;
    \\    unsigned int axis = pair < pairs_per_axis ? 0u : 1u;
    \\    unsigned int local_pair = pair % pairs_per_axis;
    \\    unsigned int position = positions[axis * rows + row];
    \\    float exponent = (2.0f * (float)local_pair) / (float)(head_dim / 2u);
    \\    float frequency = 1.0f / powf(theta, exponent);
    \\    float angle = (float)position * frequency;
    \\    unsigned int base = row * 3u * hidden + head * head_dim;
    \\    q[idx] = antfly_qwen3vl_rotate(input, base, pair, rotary_pairs, d, angle);
    \\    k[idx] = __half_as_ushort(__float2half_rn(antfly_qwen3vl_rotate(input, base + hidden, pair, rotary_pairs, d, angle)));
    \\    v[idx] = __half_as_ushort(__float2half_rn(input[base + 2u * hidden + d]));
    \\}
    \\
;

/// F16 to F32, exact (every F16 value is an F32 value).
pub const widen_f16_source =
    \\// native-program:entry antfly_widen_f16_f32
    \\extern "C" __global__ void antfly_widen_f16_f32(ANTFLY_CUDA_WIDEN_F16_F32_PARAMS) {
    \\    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (idx >= count) return;
    \\    dst[idx] = __half2float(__ushort_as_half(input[idx]));
    \\}
    \\
;

test "static source rotary export has one parseable native entry after original programs" {
    const std = @import("std");
    const programs = comptime @import("../../native_sources.zig").sources(bf16_source, .cuda);
    try std.testing.expectEqual(@as(usize, 1), programs.len);
    try std.testing.expect(std.mem.startsWith(u8, programs[0], "#include "));
    try std.testing.expect(std.mem.indexOf(u8, programs[0], "antfly_rotary_axis_bf16_values_f32(") != null);
}
