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

const program_0 =
    \\           ANTFLY_MSL_ABI_QUANT_MATRIX({{name}}) "\n"
    \\           "    antfly_q4_0_matrix_aligned_impl<{{literal_0}}>(input, weight, output, p, shmem, tiitg, sgitg, tg);\n"
    \\           "}\n"
    \\
;

const aligned_tail =
    \\           ANTFLY_MSL_ABI_QUANT_MATRIX(antfly_q4_0_linear_mm_sg_aligned_tail) "\n"
    \\           "#ifdef ANTFLY_Q4_PREFILL_F32_KV\n"
    \\           "    if (p.rows == 870u && p.in_dim == 2816u && p.out_dim == 2048u) {\n"
    \\           "        antfly_q4_0_matrix_aligned_impl<1u, false, false, float>(input, weight, output, p, shmem, tiitg, sgitg, tg);\n"
    \\           "        return;\n"
    \\           "    }\n"
    \\           "#endif\n"
    \\           "    antfly_q4_0_matrix_aligned_impl<1u>(input, weight, output, p, shmem, tiitg, sgitg, tg);\n"
    \\           "}\n"
    \\
;

pub const source_0 =
    \\           ANTFLY_MSL_ABI_QUANT_MATRIX(antfly_q4_0_linear_mm_sg) "\n"
    \\           "    antfly_quant_linear_mm_sg<antfly_block_q4_0, 18u>(input, weight, output, p, shmem, tiitg, sgitg, tg);\n"
    \\           "}\n"
    \\
;

const grouped_projection = @import("std").mem.cutPrefix(
    u8,
    @embedFile("metal/grouped_q4_0_projection.metal"),
    @import("../../source_boundary.zig").apache_header,
).?;

const directory = @import("std").mem.cutPrefix(u8, @embedFile("metal/grouped_route_directory.metal"), @import("../../source_boundary.zig").apache_header).?;

pub const source_1 = program.join(&.{ program.render(program_0, .{ .name = "antfly_q4_0_linear_mm_sg_unrolled", .literal_0 = "2u" }), program.render(program_0, .{ .name = "antfly_q4_0_linear_mm_sg_aligned", .literal_0 = "0u" }), aligned_tail, program.render(program_0, .{ .name = "q4_0_f32_dense_projection_64x64", .literal_0 = "3u" }), program.metal(grouped_projection), program.metal(directory) });
