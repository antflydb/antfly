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

const norm = @import("antfly_tile").native_normalization;
pub const source_0 = "\t" ++ program.metal(norm.metalSerialRms("antfly_apply_rms_norm_1x", false, "antfly_metal_apply_layer_norm_params"));

pub const source_1 =
    program.join(&.{
        program.metal(
            \\kernel void antfly_apply_rms_norm_1x_reduce(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_apply_layer_norm_params &p [[buffer(3)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]]) {
            \\    antfly_rms_norm_tree<false, false>(input, weight, input, output, shmem, 0u, p.hidden_size, p.eps, 1.0f, tid, tpg);
            \\}
            \\kernel void antfly_compute_rms_inv_scale_1x(device const float *input [[buffer(0)]], device float *inv_scale [[buffer(1)]], constant antfly_metal_apply_layer_norm_params &p [[buffer(2)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]]) {
            \\    if (p.hidden_size == 0) return;
            \\    float inv_rms = antfly_rms_tree_inverse<float, false>(input, 0u, p.hidden_size, p.eps, shmem, tid, tpg, nullptr, 0u);
            \\    if (tid == 0u) inv_scale[0] = inv_rms;
            \\}
            \\
        ),

        \\
        \\
        ,
        program.metal(norm.metal_ordered_packed_rms_inverse),
        program.metal(norm.metalSerialRms("antfly_apply_rms_norm_rows", true, "antfly_metal_apply_row_norm_params")),
        program.metal(norm.metalPackedSerialRowRms("antfly_rms_norm_rows_f32_packed4_ordered", "antfly_metal_apply_row_norm_params")),
        program.metal(
            \\kernel void antfly_apply_rms_norm_rows_reduce(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_apply_row_norm_params &p [[buffer(3)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint row [[threadgroup_position_in_grid]]) {
            \\    if (row >= p.rows) return; antfly_rms_norm_tree<false, false>(input, weight, input, output, shmem, row * p.hidden_size, p.hidden_size, p.eps, 1.0f, tid, tpg);
            \\}
            \\
        ),
    });

pub const source_2 =
    \\           "kernel void antfly_apply_rms_norm_rows_simd4_reduce(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_apply_row_norm_params &p [[buffer(3)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint simd_group [[simdgroup_index_in_threadgroup]], uint simd_lane [[thread_index_in_simdgroup]], uint row [[threadgroup_position_in_grid]]) {\n"
    \\           "    antfly_rms_norm_simd4_impl<false>(input, weight, output, p.rows, p.hidden_size, p.eps, 0u, 0.0f, 0.0f, shmem, tid, tpg, simd_group, simd_lane, row);\n"
    \\           "}\n"
    \\
;

pub const source_3 =
    program.metal(
        \\kernel void antfly_norm_clamp(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_norm_clamp_params &p [[buffer(3)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint simd_group [[simdgroup_index_in_threadgroup]], uint simd_lane [[thread_index_in_simdgroup]], uint row [[threadgroup_position_in_grid]]) {
        \\    threadgroup float shmem[32];
        \\    antfly_rms_norm_simd4_impl<true>(input, weight, output, p.rows, p.dim, p.eps, p.flags, p.lo, p.hi, shmem, tid, tpg, simd_group, simd_lane, row);
        \\}
        \\kernel void antfly_rms_norm_rows_triple_ordered_packed(device const packed_float4 *input [[buffer(0)]],
        \\    device const packed_float4 *first_weight [[buffer(1)]], device const packed_float4 *second_weight [[buffer(2)]],
        \\    device const packed_float4 *third_weight [[buffer(3)]], device packed_float4 *first_output [[buffer(4)]],
        \\    device packed_float4 *second_output [[buffer(5)]], device packed_float4 *third_output [[buffer(6)]],
        \\    constant antfly_metal_apply_row_norm_params &p [[buffer(7)]],
        \\    uint row [[threadgroup_position_in_grid]], ushort lane [[thread_index_in_simdgroup]]) {
        \\    if (row >= p.rows || p.hidden_size == 0u || (p.hidden_size & 3u) != 0u) return;
        \\    uint columns = p.hidden_size / 4u;
        \\    uint base = row * columns;
        \\    float inv_rms = lane == 0u ? antfly_ordered_packed_rms_inverse(input + base, p.hidden_size, p.eps) : 0.0f;
        \\    inv_rms = simd_broadcast_first(inv_rms);
        \\    for (uint i = lane; i < columns; i += 32u) {
        \\        float4 normalized = float4(input[base + i]) * inv_rms;
        \\        first_output[base + i] = normalized * float4(first_weight[i]);
        \\        second_output[base + i] = normalized * float4(second_weight[i]);
        \\        third_output[base + i] = normalized * float4(third_weight[i]);
        \\    }
        \\}
        \\kernel void antfly_apply_rms_norm_rows_triple_simd4_reduce(device const float *input [[buffer(0)]], device const float *first_weight [[buffer(1)]], device const float *second_weight [[buffer(2)]], device const float *third_weight [[buffer(3)]], device float *first_output [[buffer(4)]], device float *second_output [[buffer(5)]], device float *third_output [[buffer(6)]], constant antfly_metal_apply_row_norm_params &p [[buffer(7)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint simd_group [[simdgroup_index_in_threadgroup]], uint simd_lane [[thread_index_in_simdgroup]], uint row [[threadgroup_position_in_grid]]) {
        \\    if (row >= p.rows || p.hidden_size == 0u || (p.hidden_size & 3u) != 0u) return;
        \\    uint row_base = row * p.hidden_size;
        \\    uint vectors = p.hidden_size >> 2u;
        \\    float inv_rms = antfly_rms_norm_simd4_inverse(input, row_base, p.hidden_size, p.eps, shmem, tid, tpg, simd_group, simd_lane);
        \\    for (uint v = tid; v < vectors; v += tpg) {
        \\        uint j = v << 2u;
        \\        uint i = row_base + j;
        \\        float4 x = float4(input[i], input[i + 1u], input[i + 2u], input[i + 3u]);
        \\        float4 first_y = x * (inv_rms * float4(first_weight[j], first_weight[j + 1u], first_weight[j + 2u], first_weight[j + 3u]));
        \\        float4 second_y = x * (inv_rms * float4(second_weight[j], second_weight[j + 1u], second_weight[j + 2u], second_weight[j + 3u]));
        \\        float4 third_y = x * (inv_rms * float4(third_weight[j], third_weight[j + 1u], third_weight[j + 2u], third_weight[j + 3u]));
        \\        first_output[i] = first_y.x; first_output[i + 1u] = first_y.y; first_output[i + 2u] = first_y.z; first_output[i + 3u] = first_y.w;
        \\        second_output[i] = second_y.x; second_output[i + 1u] = second_y.y; second_output[i + 2u] = second_y.z; second_output[i + 3u] = second_y.w;
        \\        third_output[i] = third_y.x; third_output[i + 1u] = third_y.y; third_output[i + 2u] = third_y.z; third_output[i + 3u] = third_y.w;
        \\    }
        \\}
        \\
    );

pub const source_4 =
    program.metal(
        \\kernel void antfly_apply_rms_norm_add_1x(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_layer_norm_params &p [[buffer(4)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]]) {
        \\    antfly_rms_norm_tree<true, false>(input, weight, residual, output, shmem, 0u, p.hidden_size, p.eps, 1.0f, tid, tpg);
        \\}
        \\kernel void antfly_apply_rms_norm_add_rows_canonical(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_layer_norm_params &p [[buffer(4)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint r [[threadgroup_position_in_grid]]) {
        \\    antfly_rms_norm_tree<true, false>(input, weight, residual, output, shmem, r * p.hidden_size, p.hidden_size, p.eps, 1.0f, tid, tpg);
        \\}
        \\kernel void antfly_apply_rms_norm_add_1x_sumsq(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], device const float *sumsq [[buffer(4)]], constant antfly_metal_apply_layer_norm_params &p [[buffer(5)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]]) {
        \\    antfly_rms_norm_tree<true, false, float, true, true>(input, weight, residual, output, shmem, 0u, p.hidden_size, p.eps, 1.0f, tid, tpg, sumsq, 0u);
        \\}
        \\kernel void antfly_apply_rms_norm_add_rows_sumsq(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], device const float *sumsq [[buffer(4)]], constant antfly_metal_apply_layer_norm_params &p [[buffer(5)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint r [[threadgroup_position_in_grid]]) {
        \\    antfly_rms_norm_tree<true, false, float, true, true>(input, weight, residual, output, shmem, r * p.hidden_size, p.hidden_size, p.eps, 1.0f, tid, tpg, sumsq, r * ((p.hidden_size + 7u) / 8u));
        \\}
        \\kernel void antfly_apply_rms_norm_add_scale_1x_sumsq(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], device const float *sumsq [[buffer(4)]], constant antfly_metal_apply_layer_norm_scale_params &p [[buffer(5)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]]) {
        \\    antfly_rms_norm_tree<true, true, float, true, true>(input, weight, residual, output, shmem, 0u, p.hidden_size, p.eps, p.scale, tid, tpg, sumsq, 0u);
        \\}
        \\kernel void antfly_apply_rms_norm_add_1x_f16_input(device const half *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_layer_norm_params &p [[buffer(4)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]]) {
        \\    antfly_rms_norm_tree<true, false, half, false, true>(input, weight, residual, output, shmem, 0u, p.hidden_size, p.eps, 1.0f, tid, tpg);
        \\}
        \\kernel void antfly_apply_rms_norm_add_scale_1x(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_layer_norm_scale_params &p [[buffer(4)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]]) {
        \\    antfly_rms_norm_tree<true, true>(input, weight, residual, output, shmem, 0u, p.hidden_size, p.eps, p.scale, tid, tpg);
        \\}
        \\kernel void antfly_apply_rms_norm_add_scale_rows(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_row_norm_scale_params &p [[buffer(4)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint row [[threadgroup_position_in_grid]], uint tpg [[threads_per_threadgroup]]) {
        \\    if (row >= p.rows) return; antfly_rms_norm_tree<true, true>(input, weight, residual, output, shmem, row * p.hidden_size, p.hidden_size, p.eps, p.scale, tid, tpg);
        \\}
        \\// One row of (residual + rms_norm(input) * weight) * scale; the scale is
        \\// a launch constant or, for a scale the device holds, read from a buffer.
        \\inline void antfly_rms_norm_add_scale_simd4_row(device const float *input, device const float *weight, device const float *residual, device float *output, constant antfly_metal_apply_row_norm_scale_params &p, float scale, threadgroup float *shmem, uint tid, uint tpg, uint simd_group, uint simd_lane, uint row) {
        \\    if (row >= p.rows || p.hidden_size == 0u || (p.hidden_size & 3u) != 0u) return;
        \\    uint base = row * p.hidden_size;
        \\    uint vectors = p.hidden_size >> 2u;
        \\    float inv_rms = antfly_rms_norm_simd4_inverse(input, base, p.hidden_size, p.eps, shmem, tid, tpg, simd_group, simd_lane);
        \\    device volatile float *rounded = output;
        \\    for (uint v = tid; v < vectors; v += tpg) {
        \\        uint j = v << 2u; uint i = base + j;
        \\        float4 x = float4(input[i], input[i + 1u], input[i + 2u], input[i + 3u]);
        \\        float4 w = float4(weight[j], weight[j + 1u], weight[j + 2u], weight[j + 3u]);
        \\        float4 normalized = x * (inv_rms * w);
        \\        rounded[i] = normalized.x; rounded[i + 1u] = normalized.y; rounded[i + 2u] = normalized.z; rounded[i + 3u] = normalized.w;
        \\    }
        \\    threadgroup_barrier(mem_flags::mem_device);
        \\    for (uint v = tid; v < vectors; v += tpg) {
        \\        uint j = v << 2u; uint i = base + j;
        \\        float4 normalized = float4(rounded[i], rounded[i + 1u], rounded[i + 2u], rounded[i + 3u]);
        \\        float4 r = float4(residual[i], residual[i + 1u], residual[i + 2u], residual[i + 3u]);
        \\        float4 y = normalized + r;
        \\        if (scale != 1.0f) y *= scale;
        \\        output[i] = y.x; output[i + 1u] = y.y; output[i + 2u] = y.z; output[i + 3u] = y.w;
        \\    }
        \\}
        \\kernel void antfly_apply_rms_norm_add_scale_simd4(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_row_norm_scale_params &p [[buffer(4)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint simd_group [[simdgroup_index_in_threadgroup]], uint simd_lane [[thread_index_in_simdgroup]], uint row [[threadgroup_position_in_grid]]) {
        \\    antfly_rms_norm_add_scale_simd4_row(input, weight, residual, output, p, p.scale, shmem, tid, tpg, simd_group, simd_lane, row);
        \\}
        \\kernel void antfly_apply_rms_norm_add_device_scale_simd4(device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]], device const float *residual [[buffer(2)]], device float *output [[buffer(3)]], constant antfly_metal_apply_row_norm_scale_params &p [[buffer(4)]], device const float *scale [[buffer(5)]], threadgroup float *shmem [[threadgroup(0)]], uint tid [[thread_index_in_threadgroup]], uint tpg [[threads_per_threadgroup]], uint simd_group [[simdgroup_index_in_threadgroup]], uint simd_lane [[thread_index_in_simdgroup]], uint row [[threadgroup_position_in_grid]]) {
        \\    antfly_rms_norm_add_scale_simd4_row(input, weight, residual, output, p, scale[0], shmem, tid, tpg, simd_group, simd_lane, row);
        \\}
        \\
    );

pub const source_5 = program.metal(
    \\kernel void antfly_sum_rms_rows_f32(device const float *left [[buffer(0)]], device const float *right [[buffer(1)]],
    \\    device const float *weight [[buffer(2)]], device float *sum [[buffer(3)]], device float *normalized [[buffer(4)]],
    \\    constant antfly_metal_apply_row_norm_params &p [[buffer(5)]], threadgroup float *partial [[threadgroup(0)]],
    \\    uint tid [[thread_index_in_threadgroup]], uint threads [[threads_per_threadgroup]],
    \\    uint sg [[simdgroup_index_in_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint row [[threadgroup_position_in_grid]]) {
    \\    if (row >= p.rows) return;
    \\    uint base = row * p.hidden_size;
    \\    // Publish exactly the original F32 add before either norm schedule uses its result.
    \\    device volatile float *rounded = sum;
    \\    for (uint i = tid; i < p.hidden_size; i += threads) rounded[base+i] = left[base+i] + right[base+i];
    \\    threadgroup_barrier(mem_flags::mem_device);
    \\    if (threads == 128u) {
    \\        device const float4 *x = (device const float4 *)sum;
    \\        device const float4 *w = (device const float4 *)weight;
    \\        device float4 *y = (device float4 *)normalized;
    \\        if (p.hidden_size == 1024u) antfly_lightonocr3_norm_cached_body<1024u>(x, w, y, p, partial, tid, sg, lane, row);
    \\        else antfly_lightonocr3_norm_cached_body<2560u>(x, w, y, p, partial, tid, sg, lane, row);
    \\    } else {
    \\        antfly_rms_norm_simd4_impl<false>(sum, weight, normalized, p.rows, p.hidden_size, p.eps,
    \\                                           0u, 0.0f, 0.0f, partial, tid, threads, sg, lane, row);
    \\    }
    \\}
    \\
);
