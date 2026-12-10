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

pub const cuda_export = "antfly_attention_relative_score_softmax_f32_warp32";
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
