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

/// Head-major BF16 training layout and its transpose. Share the serving
/// phase calculation, including the reciprocal after the positive power.
pub const grouped_training = struct {
    const plan = @import("../../cuda_standalone.zig").GroupedRotary;
    const attention = @import("../../cuda_standalone.zig").Bf16HeadMajorAttention;
    const fmt = @import("std").fmt.comptimePrint;

    // Axial frequencies depend only on the static head shape. Preserve
    // separate F32 roundings of the exponent, positive power and reciprocal
    // while keeping double-precision power out of the per-element kernel.
    fn axialTable(comptime width: u32) []const u8 {
        @setEvalBranchQuota(100000);
        comptime var values: []const u8 = "";
        inline for (0..width / 4) |i| {
            const exponent: f32 = @as(f32, @floatFromInt(i)) / (width / 4);
            const power: f32 = @floatCast(@exp2(@log2(@as(f64, plan.axial_theta)) * @as(f64, exponent)));
            values = values ++ fmt("{e}f, ", .{1.0 / power});
        }
        return values;
    }

    pub const source_0 = @import("../../native_program.zig").render(
        \\static __constant__ float antfly_axial_a[] = { {{a}}};
        \\static __constant__ float antfly_axial_b[] = { {{b}}};
        \\static __device__ float antfly_grouped_phase(
        \\    const unsigned* positions, unsigned token_count, unsigned chunk, unsigned d,
        \\    unsigned head_dim, float theta, unsigned section_height, unsigned section_width) {
        \\    const unsigned chunks_per_token = 1;
        \\    const float freq_scale = 1.0f;
        \\{{phase}}
        \\    return angle;
        \\}
        \\
        \\extern "C" __global__ void {{entry}}(
        \\    const float* x, float* y, const unsigned* positions,
        \\    unsigned n, unsigned heads, unsigned repeat, unsigned dim, unsigned rotary,
        \\    float theta, int height, unsigned width, unsigned inverse) {
        \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
        \\    if (i >= n * heads * dim) return;
        \\    const unsigned d = i % dim, h = (i / dim) % heads, t = i / (dim * heads);
        \\    const unsigned first = (h * repeat * n + t) * dim + d;
        \\    const int half_dim = (int)rotary / 2;
        \\    const int shift = d < rotary / 2 ? half_dim : -half_dim;
        \\    float u = 0.0f, v = 0.0f;
        \\    for (unsigned j = 0; j < (inverse ? repeat : 1u); ++j) {
        \\        const unsigned k = inverse ? first + j * n * dim : i;
        \\        u += x[k];
        \\        if (d < rotary) v += x[k + shift];
        \\    }
        \\    if (d < rotary) {
        \\        const float partner = (shift > 0) != (inverse != 0) ? -v : v;
        \\        if (height < 0) {
        \\            // Axial rotation keeps both products in F32. Reproduce the
        \\            // host frequency table's F32 power and separate reciprocal.
        \\            const unsigned axis_width = rotary / 4, pair = d % half_dim;
        \\            const unsigned freq = pair % axis_width;
        \\            const float frequency = rotary == {{width_a}} ? antfly_axial_a[freq] : antfly_axial_b[freq];
        \\            const float a = positions[(pair / axis_width) * n + t] * frequency;
        \\            u = u * cosf(a) + partner * sinf(a);
        \\        } else {
        \\            const float a = antfly_grouped_phase(positions, n, t, d, rotary, theta, height, width);
        \\            u = bf16(bf16(u) * bf16(cosf(a))) + bf16(bf16(partner) * bf16(sinf(a)));
        \\        }
        \\    }
        \\    if (inverse) y[i] = bf16(u);
        \\    else for (unsigned j = 0; j < repeat; ++j) y[first + j * n * dim] = bf16(u);
        \\}
        \\
    , .{
        .phase = mrope_phase,
        .entry = plan.entry,
        .width_a = fmt("{d}", .{attention.flash64.width}),
        .a = axialTable(attention.flash64.width),
        .b = axialTable(attention.flash72.width),
    });
};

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

test "static source rotary export has one parseable native entry after original programs" {
    const std = @import("std");
    const programs = comptime @import("../../native_sources.zig").sources(bf16_source, .cuda);
    try std.testing.expectEqual(@as(usize, 1), programs.len);
    try std.testing.expect(std.mem.startsWith(u8, programs[0], "#include "));
    try std.testing.expect(std.mem.indexOf(u8, programs[0], "antfly_rotary_axis_bf16_values_f32(") != null);
}

pub const rotary_training = struct {
    pub const source_0 = @import("../../native_program.zig").render(
        \\// Token-major <-> head-major. Transposing the repetition of a KV head
        \\// sums over its query group. The transpose of a rotary pair negates sine.
        \\extern "C" __global__ void {{rotary_grouped_heads_f32}}(const float *x,float *y,
        \\        const unsigned *pos,int n,int heads,int repeat,int dim,int rotary,
        \\        float theta,int height,int width,int inverse,int narrow) {
        \\    int i=blockIdx.x*blockDim.x+threadIdx.x;
        \\    if(i>=n*heads*dim) return;
        \\    int d=i%dim,h=(i/dim)%heads,t=i/(dim*heads);
        \\    int pair=d%(rotary ? rotary/2 : 1), shift=d<rotary/2 ? rotary/2 : -rotary/2;
        \\    float u=0,v=0;
        \\    if(inverse) {
        \\        for(int j=0;j<repeat;j++) {
        \\            int k=((h*repeat+j)*n+t)*dim+d;
        \\            u+=x[k];
        \\            if(d<rotary) v+=x[k+shift];
        \\        }
        \\    } else {
        \\        u=x[i];
        \\        if(d<rotary) v=x[i+shift];
        \\    }
        \\    if(d<rotary) {
        \\        int axis=height<0 ? pair/(rotary/4) :
        \\          (pair%3==1 && pair<3*height ? 1 : pair%3==2 && pair<3*width ? 2 : 0);
        \\        int freq=height<0 ? pair%(rotary/4) : pair;
        \\        float angle=pos[axis*n+t]*powf(theta,-(height<0 ? 4.f : 2.f)*freq/rotary);
        \\        float partner=(shift>0)^inverse ? -v : v;
        \\        if(narrow && height>=0) {
        \\            u=bf16(bf16(u)*bf16(cosf(angle)))+bf16(bf16(partner)*bf16(sinf(angle)));
        \\        } else u=u*cosf(angle)+partner*sinf(angle);
        \\    }
        \\    if(narrow) u=bf16(u);
        \\    if(inverse) y[i]=u;
        \\    else for(int j=0;j<repeat;j++) y[((h*repeat+j)*n+t)*dim+d]=u;
        \\}
        \\
    , @import("../../cuda_standalone.zig").bidirectional_delta_training_entries);
};
