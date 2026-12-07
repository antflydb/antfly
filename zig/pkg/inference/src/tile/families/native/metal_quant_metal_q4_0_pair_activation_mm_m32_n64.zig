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

const staged =
    \\           TERMITE_MSL_ABI_QUANT_PAIR_MATRIX(termite_q4_0_pair_activation_mm_m32_n64_aligned) " termite_q4_0_pair_activation_mm_m32_n64_impl(input, weight_gate, weight_up, output, p, ap, shmem, tiitg, sgitg, tg, false); }\n"
    \\           TERMITE_MSL_ABI_QUANT_PAIR_MATRIX(termite_q4_0_pair_activation_mm_m32_n64_tail) " termite_q4_0_pair_activation_mm_m32_n64_impl(input, weight_gate, weight_up, output, p, ap, shmem, tiitg, sgitg, tg, true); }\n"
    \\
;

pub const source_0 = staged ++ program.metal(
    \\// One SIMD group owns 16 output channels and eight prompt rows. Keep each
    \\// operand in matrix registers. Q4_0 blocks guarantee two-byte alignment.
    \\inline half2 antfly_q4_0_pair_values(device const uchar *block, uint offset, uint shift) {
    \\    ushort pair = *reinterpret_cast<device const ushort *>(block + 2u + offset);
    \\    short2 codes = short2((pair >> shift) & 15u, (pair >> (shift + 8u)) & 15u);
    \\    return half2(codes - short2(8)) * *reinterpret_cast<device const half *>(block);
    \\}
    \\template<bool Gated> inline void antfly_q4_0_project_m8_n64(device const float *input, device const uchar *gate,
    \\        device const uchar *up, device float *output, constant termite_metal_linear_params &p,
    \\        uint activation_kind, ushort lane, ushort sg, uint3 group) {
    \\    const uint fragment_row = ((lane / 4u) & 4u) + ((lane / 2u) % 4u);
    \\    const uint fragment_col = ((lane / 4u) & 2u) * 2u + (lane % 2u) * 2u;
    \\    const uint channel = group.x * 64u + uint(sg) * 16u + fragment_row;
    \\    const uint row = group.y * 8u + fragment_col;
    \\    const uint row0 = min(row, p.rows - 1u);
    \\    const uint row1 = min(row + 1u, p.rows - 1u);
    \\    simdgroup_float8x8 gates[2], ups[2];
    \\    for (uint tile = 0; tile < 2u; ++tile) {
    \\        gates[tile] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\        if (Gated) ups[tile] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    }
    \\    for (uint block = 0; block < p.row_blocks; ++block) {
    \\        for (uint part = 0; part < 4u; ++part) {
    \\            const uint k = block * 32u + part * 8u + fragment_row;
    \\            simdgroup_half8x8 activation;
    \\            reinterpret_cast<thread half2 &>(activation.thread_elements()) =
    \\                half2(input[row0 * p.in_dim + k], input[row1 * p.in_dim + k]);
    \\            for (uint tile = 0; tile < 2u; ++tile) {
    \\                const uint base = ((channel + tile * 8u) * p.row_blocks + block) * 18u;
    \\                const uint pair = (part % 2u) * 8u + fragment_col;
    \\                const uint shift = (part / 2u) * 4u;
    \\                simdgroup_half8x8 g, u;
    \\                reinterpret_cast<thread half2 &>(g.thread_elements()) = antfly_q4_0_pair_values(gate + base, pair, shift);
    \\                simdgroup_multiply_accumulate(gates[tile], g, activation, gates[tile]);
    \\                if (Gated) {
    \\                    reinterpret_cast<thread half2 &>(u.thread_elements()) = antfly_q4_0_pair_values(up + base, pair, shift);
    \\                    simdgroup_multiply_accumulate(ups[tile], u, activation, ups[tile]);
    \\                }
    \\            }
    \\        }
    \\    }
    \\    for (uint tile = 0; tile < 2u; ++tile) {
    \\        const float2 g = reinterpret_cast<thread float2 &>(gates[tile].thread_elements());
    \\        float2 y = g;
    \\        if (Gated) {
    \\            const float2 u = reinterpret_cast<thread float2 &>(ups[tile].thread_elements());
    \\            y = float2(termite_gated_activation_product(g.x, u.x, activation_kind), termite_gated_activation_product(g.y, u.y, activation_kind));
    \\        }
    \\        const uint col = channel + tile * 8u;
    \\        if (row < p.rows) output[row * p.out_dim + col] = y.x;
    \\        if (row + 1u < p.rows) output[(row + 1u) * p.out_dim + col] = y.y;
    \\    }
    \\}
    \\
) ++
    \\           TERMITE_MSL_ABI_QUANT_PAIR_MATRIX(antfly_q4_0_pair_activation_m8_n64) " antfly_q4_0_project_m8_n64<true>(input, weight_gate, weight_up, output, p, ap.activation_kind, tiitg % 32u, sgitg, tg); }\n"
    \\           TERMITE_MSL_ABI_QUANT_MATRIX(antfly_q4_0_linear_m8_n64) " antfly_q4_0_project_m8_n64<false>(input, weight, weight, output, p, 0u, tiitg % 32u, sgitg, tg); }\n"
    \\
;
