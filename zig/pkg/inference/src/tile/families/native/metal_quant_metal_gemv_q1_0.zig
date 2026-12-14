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

const scalar_source =
    \\           ANTFLY_MSL_ABI_QUANT_LINEAR_SCALAR(antfly_q1_0_linear) "\n"
    \\           "    uint total = p.rows * p.out_dim; if (gid >= total) return; uint r = gid / p.out_dim; uint o = gid % p.out_dim; uint row_offset = o * p.row_blocks * 18u; float acc = 0.0f;\n"
    \\           "    for (uint b = 0; b < p.row_blocks; ++b) { uint off = row_offset + b * 18u; ushort bits = (ushort(weight[off + 1]) << 8) | ushort(weight[off]); float d = float(as_type<half>(bits)); float signed_sum = 0.0f; uint in_off = r * p.in_dim + b * 128u; for (uint by = 0; by < 16u; ++by) { uchar sbits = weight[off + 2u + by]; uint base = in_off + by * 8u; signed_sum += (sbits & 0x01u) != 0u ? input[base] : -input[base]; signed_sum += (sbits & 0x02u) != 0u ? input[base + 1u] : -input[base + 1u]; signed_sum += (sbits & 0x04u) != 0u ? input[base + 2u] : -input[base + 2u]; signed_sum += (sbits & 0x08u) != 0u ? input[base + 3u] : -input[base + 3u]; signed_sum += (sbits & 0x10u) != 0u ? input[base + 4u] : -input[base + 4u]; signed_sum += (sbits & 0x20u) != 0u ? input[base + 5u] : -input[base + 5u]; signed_sum += (sbits & 0x40u) != 0u ? input[base + 6u] : -input[base + 6u]; signed_sum += (sbits & 0x80u) != 0u ? input[base + 7u] : -input[base + 7u]; } acc += d * signed_sum; }\n"
    \\           "    output[gid] = acc;\n"
    \\           "}\n"
    \\           ANTFLY_MSL_ABI_QUANT_LINEAR_SCALAR(antfly_i8_s_linear) "\n"
    \\           "    uint total = p.rows * p.out_dim; if (gid >= total) return; uint r = gid / p.out_dim; uint o = gid % p.out_dim; uint row_offset = o * p.row_blocks; float acc = 0.0f;\n"
    \\           "    for (uint b = 0; b < p.row_blocks; ++b) { char q = as_type<char>(weight[row_offset + b]); acc += input[r * p.in_dim + b] * float(q); }\n"
    \\           "    output[gid] = acc;\n"
    \\           "}\n"
    \\           ANTFLY_MSL_ABI_QUANT_LINEAR_SCALAR(antfly_q4_0_linear) "\n"
    \\           "    uint total = p.rows * p.out_dim; if (gid >= total) return; uint r = gid / p.out_dim; uint o = gid % p.out_dim; uint row_offset = o * p.row_blocks * 18u; float acc = 0.0f;\n"
    \\           "    for (uint b = 0; b < p.row_blocks; ++b) { uint off = row_offset + b * 18u; ushort bits = (ushort(weight[off + 1]) << 8) | ushort(weight[off]); float d = float(as_type<half>(bits)); const device uchar *qs = weight + off + 2u; uint in_off = r * p.in_dim + b * 32u; for (uint i = 0; i < 16; ++i) { uchar packed = qs[i]; float lo = float(int(packed & 0x0Fu) - 8); acc += input[in_off + i] * (d * lo); } for (uint i = 0; i < 16; ++i) { uchar packed = qs[i]; float hi = float(int((packed >> 4) & 0x0Fu) - 8); acc += input[in_off + 16u + i] * (d * hi); } }\n"
    \\           "    output[gid] = acc;\n"
    \\           "}\n"
    \\
;
const indexed_projection = @import("std").mem.cutPrefix(u8, @embedFile("metal/indexed_q4_0_projection.metal"), @import("../../source_boundary.zig").apache_header).?;
pub const source_0 = @import("../../native_program.zig").join(&.{ scalar_source, @import("../../native_program.zig").metal(indexed_projection) });

pub const source_1 =
    \\           ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD_GROUPS(antfly_q4_0_linear_id_a4b_gate_up) "\n"
    \\           "    q4_0_routed_expert_gemv_impl<128u, 8u, 88u, 1408u, 16u, false>(input, weight, output, expert_ids, p, lane, sgitg, tg, groups);\n"
    \\           "}\n"
    \\           ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD_GROUPS(antfly_q4_0_linear_id_a4b_down) "\n"
    \\           "    q4_0_routed_expert_gemv_impl<128u, 8u, 22u, 2816u, 16u, true>(input, weight, output, expert_ids, p, lane, sgitg, tg, groups);\n"
    \\           "}\n"
    \\
;
