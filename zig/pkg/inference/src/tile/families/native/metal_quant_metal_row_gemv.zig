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

//! Single-row quantized projection: one SIMD group computes `Rows` outputs
//! with no threadgroup barrier. A block decoder splits a block's values among
//! `pieces` lanes; `stage` loads a lane's share of the input once and `dot`
//! multiplies it into one weight block, so the staged input is reused across
//! the group's rows (and across both matrices in the pair form, which serves
//! the gate and up projections). The lanes join with `simd_sum`, so the
//! summation order differs from the kernels that reduce through threadgroup
//! memory.

const program = @import("../../native_program.zig");

const helpers =
    \\struct antfly_row_q4_k {
    \\    enum : uint { block_bytes = 144u, block_values = 256u, pieces = 8u };
    \\    struct staged { float yl[16]; float yh[16]; float4 sumy; };
    \\    static inline staged stage(device const float *x, uint piece) {
    \\        const uint iq = piece / 4u; const uint ir = piece % 4u;
    \\        device const float *y4 = x + 64u * iq + 8u * ir;
    \\        staged s; s.sumy = float4(0.0f);
    \\        for (uint i = 0u; i < 8u; ++i) {
    \\            s.yl[i] = y4[i]; s.sumy[0] += s.yl[i];
    \\            s.yl[i + 8u] = y4[i + 32u]; s.sumy[1] += s.yl[i + 8u];
    \\            s.yh[i] = y4[i + 128u]; s.sumy[2] += s.yh[i];
    \\            s.yh[i + 8u] = y4[i + 160u]; s.sumy[3] += s.yh[i + 8u];
    \\        }
    \\        return s;
    \\    }
    \\    static inline float dot(thread const staged &s, device const uchar *block, uint piece) {
    \\        const uint iq = piece / 4u; const uint ir = piece % 4u;
    \\        device const ushort *sc = reinterpret_cast<device const ushort *>(block + 4u) + iq;
    \\        device const ushort *q1 = reinterpret_cast<device const ushort *>(block + 16u) + 16u * iq + 4u * ir;
    \\        device const ushort *q2 = q1 + 32u;
    \\        device const half *dh = reinterpret_cast<device const half *>(block);
    \\        ushort sc16[4]; thread const uchar *sc8 = reinterpret_cast<thread const uchar *>(sc16);
    \\        sc16[0] = sc[0] & 0x3f3f; sc16[1] = sc[2] & 0x3f3f;
    \\        sc16[2] = ((sc[4] >> 0) & 0x0f0f) | ((sc[0] & 0xc0c0) >> 2);
    \\        sc16[3] = ((sc[4] >> 4) & 0x0f0f) | ((sc[2] & 0xc0c0) >> 2);
    \\        float4 acc1 = float4(0.0f); float4 acc2 = float4(0.0f);
    \\        for (uint i = 0u; i < 8u; i += 2u) {
    \\            acc1[0] += s.yl[i] * float(q1[i / 2u] & 0x000F); acc1[1] += s.yl[i + 1u] * float(q1[i / 2u] & 0x0F00);
    \\            acc1[2] += s.yl[i + 8u] * float(q1[i / 2u] & 0x00F0); acc1[3] += s.yl[i + 9u] * float(q1[i / 2u] & 0xF000);
    \\            acc2[0] += s.yh[i] * float(q2[i / 2u] & 0x000F); acc2[1] += s.yh[i + 1u] * float(q2[i / 2u] & 0x0F00);
    \\            acc2[2] += s.yh[i + 8u] * float(q2[i / 2u] & 0x00F0); acc2[3] += s.yh[i + 9u] * float(q2[i / 2u] & 0xF000);
    \\        }
    \\        return float(dh[0]) * ((acc1[0] + (1.0f / 256.0f) * acc1[1]) * float(sc8[0]) + (acc1[2] + (1.0f / 256.0f) * acc1[3]) * float(sc8[1]) * (1.0f / 16.0f) + (acc2[0] + (1.0f / 256.0f) * acc2[1]) * float(sc8[4]) + (acc2[2] + (1.0f / 256.0f) * acc2[3]) * float(sc8[5]) * (1.0f / 16.0f))
    \\            - float(dh[1]) * (s.sumy[0] * float(sc8[2]) + s.sumy[1] * float(sc8[3]) + s.sumy[2] * float(sc8[6]) + s.sumy[3] * float(sc8[7]));
    \\    }
    \\};
    \\struct antfly_row_q6_k {
    \\    enum : uint { block_bytes = 210u, block_values = 256u, pieces = 16u };
    \\    struct staged { float yl[16]; };
    \\    static inline staged stage(device const float *x, uint piece) {
    \\        device const float *y = x + 128u * (piece / 8u) + 4u * (piece % 8u);
    \\        staged s;
    \\        for (uint l = 0u; l < 4u; ++l) { s.yl[4u * l] = y[l]; s.yl[4u * l + 1u] = y[l + 32u]; s.yl[4u * l + 2u] = y[l + 64u]; s.yl[4u * l + 3u] = y[l + 96u]; }
    \\        return s;
    \\    }
    \\    static inline float dot(thread const staged &s, device const uchar *block, uint piece) {
    \\        const uint ip = piece / 8u; const uint l0 = 4u * (piece % 8u);
    \\        device const uchar *q1 = block + 64u * ip + l0; device const uchar *q2 = q1 + 32u;
    \\        device const uchar *qh = block + 128u + 32u * ip + l0;
    \\        device const char *sc = reinterpret_cast<device const char *>(block + 192u) + 8u * ip + l0 / 16u;
    \\        float4 sums = float4(0.0f);
    \\        for (uint l = 0u; l < 4u; ++l) {
    \\            sums[0] += s.yl[4u * l] * float(char((q1[l] & 0x0Fu) | ((qh[l] & 0x03u) << 4)) - 32);
    \\            sums[1] += s.yl[4u * l + 1u] * float(char((q2[l] & 0x0Fu) | ((qh[l] & 0x0Cu) << 2)) - 32);
    \\            sums[2] += s.yl[4u * l + 2u] * float(char((q1[l] >> 4) | (qh[l] & 0x30u)) - 32);
    \\            sums[3] += s.yl[4u * l + 3u] * float(char((q2[l] >> 4) | ((qh[l] & 0xC0u) >> 2)) - 32);
    \\        }
    \\        const float d = float(as_type<half>(ushort((ushort(block[209]) << 8) | ushort(block[208]))));
    \\        return d * (sums[0] * float(sc[0]) + sums[1] * float(sc[2]) + sums[2] * float(sc[4]) + sums[3] * float(sc[6]));
    \\    }
    \\};
    \\struct antfly_row_q4_0 {
    \\    enum : uint { block_bytes = 18u, block_values = 32u, pieces = 2u };
    \\    struct staged { float y[16]; float sumy; };
    \\    static inline staged stage(device const float *x, uint piece) {
    \\        staged s; s.sumy = 0.0f;
    \\        for (uint i = 0u; i < 8u; ++i) { s.y[i] = x[8u * piece + i]; s.y[i + 8u] = x[16u + 8u * piece + i]; s.sumy += s.y[i] + s.y[i + 8u]; }
    \\        return s;
    \\    }
    \\    static inline float dot(thread const staged &s, device const uchar *block, uint piece) {
    \\        device const ushort *q = reinterpret_cast<device const ushort *>(block + 2u) + 4u * piece;
    \\        float4 acc = float4(0.0f);
    \\        for (uint i = 0u; i < 8u; i += 2u) {
    \\            acc[0] += s.y[i] * float(q[i / 2u] & 0x000F); acc[1] += s.y[i + 1u] * float(q[i / 2u] & 0x0F00);
    \\            acc[2] += s.y[i + 8u] * float(q[i / 2u] & 0x00F0); acc[3] += s.y[i + 9u] * float(q[i / 2u] & 0xF000);
    \\        }
    \\        return float(*reinterpret_cast<device const half *>(block)) * (acc[0] + (1.0f / 256.0f) * acc[1] + (1.0f / 16.0f) * acc[2] + (1.0f / 4096.0f) * acc[3] - 8.0f * s.sumy);
    \\    }
    \\};
    \\template<typename D, uint Rows> __attribute__((always_inline)) inline void antfly_quant_row_gemv(device const float *x, device const uchar *w, device float *y, uint row_blocks, uint out_dim, uint group, uint lane) {
    \\    const uint first = group * Rows; const uint piece = lane % D::pieces; const uint row_bytes = row_blocks * D::block_bytes;
    \\    float acc[Rows];
    \\    for (uint r = 0u; r < Rows; ++r) acc[r] = 0.0f;
    \\    for (uint b = lane / D::pieces; b < row_blocks; b += 32u / D::pieces) {
    \\        const typename D::staged s = D::stage(x + b * D::block_values, piece);
    \\        for (uint r = 0u; r < Rows; ++r) {
    \\            const uint row = min(first + r, out_dim - 1u);
    \\            acc[r] += D::dot(s, w + row * row_bytes + b * D::block_bytes, piece);
    \\        }
    \\    }
    \\    for (uint r = 0u; r < Rows; ++r) {
    \\        const float total = simd_sum(acc[r]);
    \\        if (lane == 0u && first + r < out_dim) y[first + r] = total;
    \\    }
    \\}
    \\template<typename D, uint Rows> __attribute__((always_inline)) inline void antfly_quant_row_gemv_pair(device const float *x, device const uchar *wa, device const uchar *wb, device float *ya, device float *yb, uint row_blocks, uint out_dim, uint group, uint lane) {
    \\    const uint first = group * Rows; const uint piece = lane % D::pieces; const uint row_bytes = row_blocks * D::block_bytes;
    \\    float acc_a[Rows]; float acc_b[Rows];
    \\    for (uint r = 0u; r < Rows; ++r) { acc_a[r] = 0.0f; acc_b[r] = 0.0f; }
    \\    for (uint b = lane / D::pieces; b < row_blocks; b += 32u / D::pieces) {
    \\        const typename D::staged s = D::stage(x + b * D::block_values, piece);
    \\        for (uint r = 0u; r < Rows; ++r) {
    \\            const uint off = min(first + r, out_dim - 1u) * row_bytes + b * D::block_bytes;
    \\            acc_a[r] += D::dot(s, wa + off, piece);
    \\            acc_b[r] += D::dot(s, wb + off, piece);
    \\        }
    \\    }
    \\    for (uint r = 0u; r < Rows; ++r) {
    \\        const float ta = simd_sum(acc_a[r]); const float tb = simd_sum(acc_b[r]);
    \\        if (lane == 0u && first + r < out_dim) { ya[first + r] = ta; yb[first + r] = tb; }
    \\    }
    \\}
    \\
;

const entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_linear_params &p [[buffer(3)]], ushort lane [[thread_index_in_simdgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    \\    antfly_quant_row_gemv<{{decoder}}, 2u>(input, weight, output, p.row_blocks, p.out_dim, tg.x, uint(lane));
    \\}
    \\
;

const pair_entry =
    \\kernel void {{name}}(device const float *input [[buffer(0)]], device const uchar *weight_a [[buffer(1)]], device const uchar *weight_b [[buffer(2)]], device float *output_a [[buffer(3)]], device float *output_b [[buffer(4)]], constant antfly_metal_linear_params &p [[buffer(5)]], ushort lane [[thread_index_in_simdgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    \\    antfly_quant_row_gemv_pair<{{decoder}}, 2u>(input, weight_a, weight_b, output_a, output_b, p.row_blocks, p.out_dim, tg.x, uint(lane));
    \\}
    \\
;

pub const source_0 = program.metal(program.join(&.{
    helpers,
    program.render(entry, .{ .name = "antfly_q4_k_row_gemv_rows2", .decoder = "antfly_row_q4_k" }),
    program.render(entry, .{ .name = "antfly_q6_k_row_gemv_rows2", .decoder = "antfly_row_q6_k" }),
    program.render(entry, .{ .name = "antfly_q4_0_row_gemv_rows2", .decoder = "antfly_row_q4_0" }),
    program.render(pair_entry, .{ .name = "antfly_q4_k_pair_row_gemv_rows2", .decoder = "antfly_row_q4_k" }),
}));
