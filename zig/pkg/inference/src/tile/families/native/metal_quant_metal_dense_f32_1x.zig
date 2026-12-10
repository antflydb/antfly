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
const metal_phases = @import("metal_phases.zig");

const vector_dot =
    \\#ifdef ANTFLY_F32_VECTOR_DOT_2816_128
    \\    if (p.in_dim == 2816u && p.out_dim == 128u) {
    \\        if (group >= 128u) return;
    \\        device const packed_float4 *x = reinterpret_cast<device const packed_float4 *>(input);
    \\        device const packed_float4 *w = reinterpret_cast<device const packed_float4 *>(weight + group * 2816u);
    \\        float acc = lane == 0u ? bias[group] : 0.0f;
    \\        for (uint i = lane; i < 704u; i += 32u) acc += dot(float4(x[i]), float4(w[i]));
    \\        float total = simd_sum(acc);
    \\        if (lane == 0u) output[group] = total;
    \\        return;
    \\    }
    \\#endif
    \\
;

pub const source_0 = program.metal(program.render(metal_phases.dense_row, .{
    .scalar_name = "antfly_apply_linear_1x",
    .reduce_name = "antfly_apply_linear_1x_reduce",
    .specialization = vector_dot,
    .weight_type = "float",
}));
