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

//! F32 epilogues that also store a round-to-nearest-even BF16 copy of their
//! output, for CUDA: a consumer whose weights are BF16 reads the copy instead
//! of converting the activation itself.
//!
//! `normalization.layer_norm_bf16_mirror`: centered LayerNorm of x, or of
//! x + residual, one warp per row, in the reduction order of the boundary
//! operators' row norm (lane-strided sums, XOR shuffle 16/8/4/2/1).
//! `elementwise.gelu_erf_bf16_mirror`: exact (erf) GELU.
//!
//! Tile codegen writes these sources into the regions of
//! `pkg/inference/src/ops/cuda/kernels/bf16_mirror_epilogues.cuh`.

/// `normalization.layer_norm_bf16_mirror`: one export.
pub const layer_norm_cuda_source =
    \\// native-program:entry antfly_layer_norm_residual_f32_bf16_mirror
    \\// Eight rows per 256-thread block, one warp per row. With residual != 0
    \\// the row is a[i] + b[i], recomputed in each pass as the F32 operator does.
    \\extern "C" __global__ void antfly_layer_norm_residual_f32_bf16_mirror(
    \\    float* output, __nv_bfloat16* mirror, const float* a, const float* b,
    \\    const float* gamma, const float* beta, unsigned rows, unsigned width,
    \\    float eps, unsigned residual) {
    \\    const unsigned lane = threadIdx.x & 31u;
    \\    const unsigned row = blockIdx.x * 8u + (threadIdx.x >> 5u);
    \\    if (row >= rows) return;
    \\    const unsigned base = row * width;
    \\    float sum = 0.0f;
    \\    for (unsigned d = lane; d < width; d += 32u)
    \\        sum += (residual ? a[base+d] + b[base+d] : a[base+d]);
    \\    for (int s = 16; s; s >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, s);
    \\    const float mean = sum / float(width);
    \\    float square = 0.0f;
    \\    for (unsigned d = lane; d < width; d += 32u) {
    \\        const float x = (residual ? a[base+d] + b[base+d] : a[base+d]) - mean;
    \\        square += x*x;
    \\    }
    \\    for (int s = 16; s; s >>= 1) square += __shfl_xor_sync(0xffffffffu, square, s);
    \\    const float inv = rsqrtf(square / float(width) + eps);
    \\    for (unsigned d = lane; d < width; d += 32u) {
    \\        const float x = (residual ? a[base+d] + b[base+d] : a[base+d]);
    \\        const float value = (x-mean) * inv * gamma[d] + beta[d];
    \\        output[base+d] = value;
    \\        mirror[base+d] = __float2bfloat16_rn(value);
    \\    }
    \\}
    \\
    \\
;

/// `elementwise.gelu_erf_bf16_mirror`: one export.
pub const gelu_cuda_source =
    \\// native-program:entry antfly_gelu_erf_f32_bf16_mirror
    \\extern "C" __global__ void antfly_gelu_erf_f32_bf16_mirror(
    \\    float* output, __nv_bfloat16* mirror, const float* input, unsigned count) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= count) return;
    \\    const float x = input[i];
    \\    const float value = 0.5f*x*(1.0f+erff(x*0.7071067811865476f));
    \\    output[i] = value;
    \\    mirror[i] = __float2bfloat16_rn(value);
    \\}
    \\
    \\
;

const std = @import("std");

test "BF16 mirror epilogue sources carry one export each" {
    inline for (.{ .{ layer_norm_cuda_source, "antfly_layer_norm_residual_f32_bf16_mirror" }, .{ gelu_cuda_source, "antfly_gelu_erf_f32_bf16_mirror" } }) |entry| {
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, entry[0], "// native-program:entry "));
        try std.testing.expect(std.mem.indexOf(u8, entry[0], "// native-program:entry " ++ entry[1]) != null);
        try std.testing.expect(std.mem.indexOf(u8, entry[0], "extern \"C\" __global__ void " ++ entry[1] ++ "(") != null);
    }
}
