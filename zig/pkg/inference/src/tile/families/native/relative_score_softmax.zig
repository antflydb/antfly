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

//! F32 Transformer-XL score lookup followed by a subgroup softmax.
const program = @import("../../native_program.zig");

const body =
    \\    if (row >= rows) return;
    \\    const unsigned int base = row * keys;
    \\    const unsigned int relative_base = row * (queries + keys - 1u) + (queries - 1u - row % queries);
    \\    float maximum = -INFINITY;
    \\    for (unsigned int col = lane; col < keys; col += 32u) {
    \\        const float value = content[base + col] * scale + relative[relative_base + col] * scale;
    \\        maximum = {{max_value}}(maximum, value);
    \\    }
    \\    {{reduce_max}}
    \\    float sum = 0.0f;
    \\    for (unsigned int col = lane; col < keys; col += 32u) {
    \\        const float value = content[base + col] * scale + relative[relative_base + col] * scale;
    \\        sum += {{exp}}(value - maximum);
    \\    }
    \\    {{reduce_sum}}
    \\    if (publish_mass && lane == 0u) log_mass[row] = maximum + {{log}}(sum);
    \\    for (unsigned int col = lane; col < keys; col += 32u) {
    \\        const float value = content[base + col] * scale + relative[relative_base + col] * scale;
    \\        out[base + col] = {{exp}}(value - maximum) / sum;
    \\    }
    \\
;

const merge_body =
    \\    if (row >= rows) return;
    \\    float weight_a = 0.0f, weight_b = 0.0f;
    \\    if (lane == 0u) {
    \\        const float a = previous_mass[row], b = next_mass[row];
    \\        const float maximum = {{max_value}}(a, b);
    \\        weight_a = {{exp}}(a - maximum);
    \\        weight_b = {{exp}}(b - maximum);
    \\        const float sum = weight_a + weight_b;
    \\        output_mass[row] = maximum + {{log}}(sum);
    \\        weight_a /= sum;
    \\        weight_b /= sum;
    \\    }
    \\    {{broadcast}}
    \\    const unsigned int base = row * width;
    \\    for (unsigned int col = lane; col < width; col += 32u) {
    \\        out[base + col] = weight_a * previous[base + col] + weight_b * next[base + col];
    \\    }
    \\
;

pub const cuda_export = "antfly_attention_relative_score_softmax_f32_warp32";
pub const cuda_merge_export = "antfly_attention_merge_normalized_f32_warp32";
pub const cuda_source = "#include <cuda_runtime.h>\n\n" ++
    "extern \"C\" __global__ void " ++ cuda_export ++
    "(float *out, const float *content, const float *relative, unsigned int rows, unsigned int queries, unsigned int keys, float scale, float *log_mass) {\n" ++
    "    const unsigned int row = blockIdx.x * 4u + threadIdx.x / 32u;\n" ++
    "    const unsigned int lane = threadIdx.x % 32u;\n" ++
    "    const bool publish_mass = log_mass != nullptr;\n" ++
    program.render(body, .{
        .max_value = "fmaxf",
        .reduce_max = "for (int step = 16; step > 0; step /= 2) maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, step));",
        .exp = "expf",
        .log = "logf",
        .reduce_sum = "for (int step = 16; step > 0; step /= 2) sum += __shfl_xor_sync(0xffffffffu, sum, step);",
    }) ++ "}\n" ++
    "\nextern \"C\" __global__ void " ++ cuda_merge_export ++
    "(float *out, float *output_mass, const float *previous, const float *next, const float *previous_mass, const float *next_mass, unsigned int rows, unsigned int width) {\n" ++
    "    const unsigned int row = blockIdx.x * 4u + threadIdx.x / 32u;\n" ++
    "    const unsigned int lane = threadIdx.x % 32u;\n" ++
    program.render(merge_body, .{
        .max_value = "fmaxf",
        .exp = "expf",
        .log = "logf",
        .broadcast = "weight_a = __shfl_sync(0xffffffffu, weight_a, 0); weight_b = __shfl_sync(0xffffffffu, weight_b, 0);",
    }) ++ "}\n";

pub const source_0 = program.metal(
    \\kernel void antfly_attention_relative_score_softmax_f32_simd32(
    \\    device float *out [[buffer(0)]], device const float *content [[buffer(1)]],
    \\    device const float *relative [[buffer(2)]], constant uint4 &geometry [[buffer(3)]],
    \\    constant float &scale [[buffer(4)]], device float *log_mass [[buffer(5)]],
    \\    uint gid [[thread_position_in_grid]]) {
    \\    const uint row = gid / 32u, lane = gid % 32u;
    \\    const uint rows = geometry.x, queries = geometry.y, keys = geometry.z;
    \\    const bool publish_mass = geometry.w != 0u;
    \\
++ program.render(body, .{
    .max_value = "fmax",
    .reduce_max = "maximum = simd_max(maximum);",
    .exp = "exp",
    .log = "log",
    .reduce_sum = "sum = simd_sum(sum);",
}) ++ "}\n");

pub const source_1 = program.metal(
    \\kernel void antfly_attention_merge_normalized_f32_simd32(
    \\    device float *out [[buffer(0)]], device float *output_mass [[buffer(1)]],
    \\    device const float *previous [[buffer(2)]], device const float *next [[buffer(3)]],
    \\    device const float *previous_mass [[buffer(4)]], device const float *next_mass [[buffer(5)]],
    \\    constant uint2 &geometry [[buffer(6)]], uint gid [[thread_position_in_grid]]) {
    \\    const uint row = gid / 32u, lane = gid % 32u;
    \\    const uint rows = geometry.x, width = geometry.y;
    \\
++ program.render(merge_body, .{
    .max_value = "fmax",
    .exp = "exp",
    .log = "log",
    .broadcast = "weight_a = simd_broadcast(weight_a, 0); weight_b = simd_broadcast(weight_b, 0);",
}) ++ "}\n");
