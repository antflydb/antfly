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

pub const source_0 =
    program.metal(
        \\kernel void antfly_apply_gelu_backward_1x(device const float *input [[buffer(0)]], device const float *upstream_grad [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_apply_activation_params &p [[buffer(3)]], uint gid [[thread_position_in_grid]]) {
        \\    uint total = p.rows * p.dim; if (gid >= total) return;
        \\    output[gid] = antfly_gelu_backward_scalar(input[gid], upstream_grad, gid, p.activation_kind);
        \\}
        \\kernel void antfly_ffn_gelu_backward_rank1_branches(device const float *first_lhs [[buffer(0)]], device const float *first_rhs [[buffer(1)]], device const float *second_lhs [[buffer(2)]], device const float *second_rhs [[buffer(3)]], device const float *gelu_input [[buffer(4)]], device float *first_output [[buffer(5)]], device float *second_output [[buffer(6)]], device float *upstream_output [[buffer(7)]], device float *gelu_output [[buffer(8)]], constant antfly_metal_apply_activation_params &p [[buffer(9)]], uint gid [[thread_position_in_grid]]) {
        \\    antfly_ffn_gelu_backward_rank1_impl<false, true, true>(first_lhs, first_rhs, second_lhs, second_rhs, nullptr, gelu_input, first_output, second_output, upstream_output, gelu_output, p, gid);
        \\}
        \\kernel void antfly_ffn_gelu_backward_rank1_output(device const float *first_lhs [[buffer(0)]], device const float *first_rhs [[buffer(1)]], device const float *second_lhs [[buffer(2)]], device const float *second_rhs [[buffer(3)]], device const float *gelu_input [[buffer(4)]], device float *first_output [[buffer(5)]], device float *gelu_output [[buffer(6)]], constant antfly_metal_apply_activation_params &p [[buffer(7)]], uint gid [[thread_position_in_grid]]) {
        \\    antfly_ffn_gelu_backward_rank1_impl<false, false, false>(first_lhs, first_rhs, second_lhs, second_rhs, nullptr, gelu_input, first_output, nullptr, nullptr, gelu_output, p, gid);
        \\}
        \\kernel void antfly_ffn_gelu_backward_rank1_first_output(device const float *first_lhs [[buffer(0)]], device const float *first_rhs [[buffer(1)]], device const float *second_output [[buffer(2)]], device const float *gelu_input [[buffer(3)]], device float *first_output [[buffer(4)]], device float *gelu_output [[buffer(5)]], constant antfly_metal_apply_activation_params &p [[buffer(6)]], uint gid [[thread_position_in_grid]]) {
        \\    antfly_ffn_gelu_backward_rank1_impl<true, false, false>(first_lhs, first_rhs, nullptr, nullptr, second_output, gelu_input, first_output, nullptr, nullptr, gelu_output, p, gid);
        \\}
        \\kernel void antfly_ffn_gelu_backward_rank1_first_branch(device const float *first_lhs [[buffer(0)]], device const float *first_rhs [[buffer(1)]], device const float *second_output [[buffer(2)]], device const float *gelu_input [[buffer(3)]], device float *first_output [[buffer(4)]], device float *upstream_output [[buffer(5)]], device float *gelu_output [[buffer(6)]], constant antfly_metal_apply_activation_params &p [[buffer(7)]], uint gid [[thread_position_in_grid]]) {
        \\    antfly_ffn_gelu_backward_rank1_impl<true, false, true>(first_lhs, first_rhs, nullptr, nullptr, second_output, gelu_input, first_output, nullptr, upstream_output, gelu_output, p, gid);
        \\}
        \\
    );

pub const source_1 =
    program.metal(
        \\kernel void antfly_apply_activation_multiply_1x(device const float *gate [[buffer(0)]], device const float *up [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_apply_activation_params &p [[buffer(3)]], uint gid [[thread_position_in_grid]]) {
        \\    uint total = p.rows * p.dim; if (gid >= total) return;
        \\    float y = antfly_apply_activation_scalar(gate[gid], p.activation_kind);
        \\    output[gid] = y == 0.0f ? 0.0f : y * up[gid];
        \\}
        \\// Clipped gated product: each operand, then the product, clipped as a
        \\// separate clip pass would (max with the lower bound, then min with the
        \\// upper; `flags` bits 0-5 mark gate, up and output lower/upper bounds).
        \\kernel void antfly_apply_activation_multiply_bounded_1x(device const float *gate [[buffer(0)]], device const float *up [[buffer(1)]], device float *output [[buffer(2)]], constant float *bounds [[buffer(3)]], constant uint *meta [[buffer(4)]], uint gid [[thread_position_in_grid]]) {
        \\    if (gid >= meta[0]) return; const uint flags = meta[1];
        \\    float g = gate[gid]; if ((flags & 1u) != 0u) g = max(g, bounds[0]); if ((flags & 2u) != 0u) g = min(g, bounds[1]);
        \\    float u = up[gid]; if ((flags & 4u) != 0u) u = max(u, bounds[2]); if ((flags & 8u) != 0u) u = min(u, bounds[3]);
        \\    float y = antfly_apply_activation_scalar(g, meta[2]);
        \\    float v = y == 0.0f ? 0.0f : y * u;
        \\    if ((flags & 16u) != 0u) v = max(v, bounds[4]); if ((flags & 32u) != 0u) v = min(v, bounds[5]);
        \\    output[gid] = v;
        \\}
        \\kernel void antfly_apply_activation_multiply_ordered_f32(device const float *gate [[buffer(0)]], device const float *up [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_apply_activation_params &p [[buffer(3)]], uint gid [[thread_position_in_grid]]) {
        \\    uint total = p.rows * p.dim; if (gid >= total) return;
        \\    float activated = antfly_apply_activation_scalar(gate[gid], p.activation_kind);
        \\    output[gid] = activated * up[gid];
        \\}
        \\// Matrix tiles use F16 inputs. Short runs keep the F32 input their dot product expects.
        \\kernel void antfly_apply_routed_activation_pack(device float *gate [[buffer(0)]], device const float *up [[buffer(1)]], device half *packed [[buffer(2)]], constant antfly_metal_apply_activation_params &p [[buffer(3)]], device const uint *forward [[buffer(4)]], device const uint *ids [[buffer(5)]], device const uint4 *runs [[buffer(6)]], uint gid [[thread_position_in_grid]]) {
        \\    if (gid >= p.rows * p.dim) return;
        \\    const uint expert = ids[forward[gid / p.dim]];
        \\    const float activated = antfly_apply_activation_scalar(gate[gid], p.activation_kind);
        \\    const float value = activated * up[gid];
        \\    if (runs[expert].w == 0u) gate[gid] = value;
        \\    else packed[gid] = half(value);
        \\}
        \\kernel void antfly_apply_routed_activation_pack_four(device float4 *gate [[buffer(0)]], device const float4 *up [[buffer(1)]], device half4 *packed [[buffer(2)]], constant antfly_metal_apply_activation_params &p [[buffer(3)]], device const uint *forward [[buffer(4)]], device const uint *ids [[buffer(5)]], device const uint4 *runs [[buffer(6)]], uint2 tid [[thread_position_in_grid]]) {
        \\    const uint vectors_per_row = p.dim / 4u;
        \\    if (tid.x >= vectors_per_row || tid.y >= p.rows) return;
        \\    const uint index = tid.y * vectors_per_row + tid.x;
        \\    const float4 g = gate[index];
        \\    const float4 activated(antfly_apply_activation_scalar(g.x, p.activation_kind),
        \\                           antfly_apply_activation_scalar(g.y, p.activation_kind),
        \\                           antfly_apply_activation_scalar(g.z, p.activation_kind),
        \\                           antfly_apply_activation_scalar(g.w, p.activation_kind));
        \\    const float4 value = activated * up[index];
        \\    const uint expert = ids[forward[tid.y]];
        \\    if (runs[expert].w == 0u) gate[index] = value;
        \\    else packed[index] = half4(value);
        \\}
        \\kernel void antfly_apply_activation_multiply_f16_output(device const float *gate [[buffer(0)]], device const float *up [[buffer(1)]], device half *output [[buffer(2)]], constant antfly_metal_apply_activation_params &p [[buffer(3)]], uint gid [[thread_position_in_grid]]) {
        \\    uint total = p.rows * p.dim; if (gid >= total) return;
        \\    float y = antfly_apply_activation_scalar(gate[gid], p.activation_kind);
        \\    output[gid] = half(y == 0.0f ? 0.0f : y * up[gid]);
        \\}
        \\
    );
