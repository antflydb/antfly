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

pub const source_0 =
    \\           ANTFLY_MSL_ABI_DENSE_TILED(antfly_apply_linear_multi_row_tiled32_m16_f32) "\n"
    \\           "    threadgroup float a_tile[16][32]; threadgroup float b_tile[32][32];\n"
++ "\n" ++ program.metal(
    \\#ifdef ANTFLY_F32_PROJECTION_16X32_SIMDGROUP
    \\    if (p.in_dim == 2816u && p.out_dim == 128u &&
    \\        (p.rows == 896u || p.rows == 166u) && (tg.y + 1u) * 16u <= p.rows) {
    \\        // Four SIMD groups each own eight columns and two eight-row tiles.
    \\        const uint thread_index = uint(tid.y) * 8u + tid.x;
    \\        const uint group_col = (thread_index / 32u) * 8u;
    \\        const uint col = tg.x * 32u + group_col;
    \\        const uint row = tg.y * 16u;
    \\        for (uint i = thread_index; i < 256u; i += 128u)
    \\            b_tile[i / 32u][i % 32u] = bias[tg.x * 32u + i % 32u];
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        simdgroup_float8x8 low, high;
    \\        simdgroup_load(low, &b_tile[0][group_col], 32u);
    \\        high = low;
    \\        for (uint k = 0; k < 2816u; k += 8u) {
    \\            simdgroup_float8x8 inputs, weights;
    \\            simdgroup_load(weights, weight + col * 2816u + k, 2816u, ulong2(0, 0), true);
    \\            simdgroup_load(inputs, input + row * 2816u + k, 2816u);
    \\            simdgroup_multiply_accumulate(low, inputs, weights, low);
    \\            simdgroup_load(inputs, input + (row + 8u) * 2816u + k, 2816u);
    \\            simdgroup_multiply_accumulate(high, inputs, weights, high);
    \\        }
    \\        simdgroup_store(low, output + row * 128u + col, 128u);
    \\        simdgroup_store(high, output + (row + 8u) * 128u + col, 128u);
    \\        return;
    \\    }
    \\#endif
    \\    antfly_dense_tile<16u, 32u, false>(input, weight, bias, output, p, 0u, &a_tile[0][0], &b_tile[0][0], tid, tg);
    \\}
    \\
);

pub const source_1 =
    program.metal(program.render(metal_phases.dense_rows, .{ .scalar_name = "antfly_apply_linear_f16_multi_row", .reduce_name = "antfly_apply_linear_f16_multi_row_reduce", .weight_type = "half" }));
