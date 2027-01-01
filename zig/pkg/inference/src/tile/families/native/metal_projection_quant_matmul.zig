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

//! Many-row quantized projections on simdgroup matrices (`lib/tile`
//! `quant_matmul`): the dense Q4_K/Q6_K matrix entries, the grouped routed
//! experts for Q4_0/Q4_K/Q6_K and BF16 banks, a narrow (32-row) variant of the Q4_K
//! grouped kernel for sparsely-occupied tiles, and the expert grouping
//! they read.

const program = @import("../../native_program.zig");
const quant_matmul = @import("antfly_tile").quant_matmul;

pub const entries = [_]quant_matmul.Matmul{
    .{ .name = "antfly_florence_q4_k_mm_matrix_m64_n64", .format = .q4_k },
    .{ .name = "antfly_florence_q4_k_mm_matrix_m64_n64_in_f16", .format = .q4_k, .input = .f16 },
    .{ .name = "antfly_q4_0_grouped_mm", .format = .q4_0, .grouped = true },
    .{ .name = "antfly_q4_k_grouped_mm", .format = .q4_k, .grouped = true },
    .{ .name = "antfly_q4_k_grouped_mm_32", .format = .q4_k, .grouped = true, .narrow = true },
    .{ .name = "antfly_q6_k_grouped_mm", .format = .q6_k, .grouped = true },
    .{ .name = "antfly_bf16_grouped_mm", .format = .bf16, .grouped = true },
};

pub const source_0 = program.metal(quant_matmul.renderFamily(&entries) ++ quant_matmul.grouping);
