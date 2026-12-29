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

//! Disentangled (DeBERTa) attention rows over strict-F32 batched products,
//! for CUDA (`attention.disentangled_rows_f32`): the row softmax that adds
//! the content-to-position and position-to-content terms through relative
//! buckets, and the device pointer arrays that batch the three products
//! across heads and documents.
//!
//! Tile codegen writes this source into the regions of
//! `pkg/inference/src/ops/cuda/kernels/gliner25_attention_fp32.cuh`.

/// One region per export, in file order.
pub const cuda_source =
    \\// native-program:entry antfly_gliner25_attention_softmax_f32_v2
    \\// The three strict-FP32 batched GEMMs have layouts [head,query,key] and
    \\// [head,query,relative]. Each CTA owns one complete softmax row. Boundary
    \\// descriptors supply compact bucket IDs and i32 masks; legacy Decide supplies
    \\// expanded relative rows and i64 masks. No storage or arithmetic is reduced.
    \\extern "C" __global__ void antfly_gliner25_attention_softmax_f32_v2(
    \\    float* scores, const float* c2p, const float* p2c,
    \\    const void* mask_data, const int* buckets, unsigned sequence,
    \\    unsigned relative, unsigned heads, unsigned first_head, unsigned boundary,
    \\    unsigned model_heads) {
    \\    const unsigned qi = blockIdx.x % sequence;
    \\    const unsigned head = blockIdx.x / sequence;
    \\    if (head >= heads) return;
    \\    const unsigned document = (first_head + head) / model_heads;
    \\    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5u;
    \\    const unsigned row = (head * sequence + qi) * sequence;
    \\    __shared__ float reductions[8];
    \\    float value[2] = {-INFINITY, -INFINITY};
    \\    const bool valid_query = !boundary || ((const int*)mask_data)[document * sequence + qi] != 0;
    \\    float maximum = -INFINITY;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 2; ++i) {
    \\        const unsigned ki = threadIdx.x + i * 256u;
    \\        if (ki < sequence && valid_query) {
    \\            const bool valid_key = boundary ? ((const int*)mask_data)[document * sequence + ki] != 0
    \\                : ((const long long*)mask_data)[document * sequence + ki] != 0;
    \\            if (valid_key) {
    \\                const unsigned offset = qi + sequence - 1u - ki;
    \\                const int bucket = buckets ? buckets[offset] : (int)offset;
    \\                if (bucket < 0 || (unsigned)bucket >= relative) value[i] = NAN;
    \\                else value[i] = (scores[row + ki]
    \\                    + c2p[(head * sequence + qi) * relative + bucket]
    \\                    + p2c[(head * sequence + ki) * relative + bucket]) * rsqrtf(192.0f);
    \\            }
    \\        }
    \\        maximum = fmaxf(maximum, value[i]);
    \\    }
    \\    for (unsigned d = 16; d; d >>= 1) maximum = fmaxf(maximum, __shfl_down_sync(0xffffffffu, maximum, d));
    \\    if (lane == 0) reductions[warp] = maximum;
    \\    __syncthreads();
    \\    if (warp == 0) {
    \\        maximum = lane < 8 ? reductions[lane] : -INFINITY;
    \\        for (unsigned d = 16; d; d >>= 1) maximum = fmaxf(maximum, __shfl_down_sync(0xffffffffu, maximum, d));
    \\        if (lane == 0) reductions[0] = maximum;
    \\    }
    \\    __syncthreads();
    \\    maximum = reductions[0];
    \\    __syncthreads();
    \\    float sum = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 2; ++i) {
    \\        value[i] = value[i] == -INFINITY ? 0.0f : expf(value[i] - maximum);
    \\        sum += value[i];
    \\    }
    \\    for (unsigned d = 16; d; d >>= 1) sum += __shfl_down_sync(0xffffffffu, sum, d);
    \\    if (lane == 0) reductions[warp] = sum;
    \\    __syncthreads();
    \\    if (warp == 0) {
    \\        sum = lane < 8 ? reductions[lane] : 0.0f;
    \\        for (unsigned d = 16; d; d >>= 1) sum += __shfl_down_sync(0xffffffffu, sum, d);
    \\        if (lane == 0) reductions[0] = sum;
    \\    }
    \\    __syncthreads();
    \\    const float denominator = reductions[0];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 2; ++i) {
    \\        const unsigned ki = threadIdx.x + i * 256u;
    \\        if (ki < sequence) scores[row + ki] = denominator == 0.0f ? 0.0f : value[i] / denominator;
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_gliner25_attention_pointer_views_f32_v1
    \\// Device pointer arrays batch interleaved heads across document boundaries,
    \\// without packing activations or repeating shared relative-position vectors.
    \\extern "C" __global__ void antfly_gliner25_attention_pointer_views_f32_v1(
    \\    unsigned long long* arrays, const float* q, const float* k, const float* v,
    \\    const float* qr, const float* kr, float* output, float* cc, float* cp,
    \\    float* pc, unsigned sequence, unsigned heads, unsigned relative,
    \\    unsigned first, unsigned count) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= count) return;
    \\    const unsigned head = (first + i) % heads, document = (first + i) / heads;
    \\    const size_t input_offset = ((size_t)document * sequence * heads + head) * 64u;
    \\    const size_t relative_offset = (size_t)head * 64u;
    \\    arrays[i] = (unsigned long long)(q + input_offset);
    \\    arrays[count + i] = (unsigned long long)(k + input_offset);
    \\    arrays[2u * count + i] = (unsigned long long)(v + input_offset);
    \\    arrays[3u * count + i] = (unsigned long long)(qr + relative_offset);
    \\    arrays[4u * count + i] = (unsigned long long)(kr + relative_offset);
    \\    arrays[5u * count + i] = (unsigned long long)(cc + (size_t)i * sequence * sequence);
    \\    arrays[6u * count + i] = (unsigned long long)(cp + (size_t)i * sequence * relative);
    \\    arrays[7u * count + i] = (unsigned long long)(pc + (size_t)i * sequence * relative);
    \\    arrays[8u * count + i] = (unsigned long long)(output + input_offset);
    \\}
    \\
    \\
;

const std = @import("std");

test "disentangled attention rows source carries its two exports in order" {
    const names = [_][]const u8{ "antfly_gliner25_attention_softmax_f32_v2", "antfly_gliner25_attention_pointer_views_f32_v1" };
    var cursor: usize = 0;
    for (names) |name| {
        cursor = (std.mem.indexOfPos(u8, cuda_source, cursor, "// native-program:entry ") orelse return error.MissingEntry) + "// native-program:entry ".len;
        try std.testing.expect(std.mem.startsWith(u8, cuda_source[cursor..], name));
        try std.testing.expect(std.mem.indexOfPos(u8, cuda_source, cursor, "extern \"C\" __global__ void " ++ "antfly_gliner25_attention_") != null);
    }
    try std.testing.expectEqual(names.len, std.mem.count(u8, cuda_source, "// native-program:entry "));
}
