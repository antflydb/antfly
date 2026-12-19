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

//! Q8_1 activation quantization for the CUDA integer-dot projections.
//!
//! One warp owns one 32-value block. Scale `d = amax / 127`; each value is
//! `round_to_nearest_even(x / d)` clamped to [-127, 127], or 0 when the
//! block is all zero. The 36-byte block stores `d` as F16, then a zero
//! auxiliary half (not GGML's raw block sum: the consumers never read it),
//! then the 32 signed bytes.
//!
//! - `antfly_q8_1_store_block(block, lane, x)`: the warp store above.
//! - `antfly_store_q8_1_zero_sum_warp`: the same store addressed by output
//!   row and block, for fused producers.
//! - `antfly_quantize_q8_1_rows_impl<Gated>`: F32 rows, or
//!   `activation(gate) * up` when gated, one warp per block.
//!
//! Entries: `antfly_quantize_f32_q8_1_rows(dst, input, rows, in_dim)` and
//! `antfly_quantize_gated_f32_q8_1_rows(dst, gate, up, rows, in_dim,
//! activation)`, any block size that is a multiple of 32 threads, grid
//! `ceil(rows * in_dim / 32 / warps_per_block)`.

const std = @import("std");

pub const block_values = 32;
pub const block_bytes = 36;

pub const cuda_helpers =
    \\__device__ __forceinline__ void antfly_q8_1_store_block(unsigned char* bp, unsigned int lane, float x) {
    \\    float amax = antfly_device_warp_reduce_max_f32(fabsf(x));
    \\    float d = amax > 0.0f ? amax / 127.0f : 0.0f;
    \\    int q = 0;
    \\    if (d > 0.0f) {
    \\        q = __float2int_rn(x / d);
    \\        q = max(-127, min(127, q));
    \\    }
    \\    bp[4u + lane] = (unsigned char)(signed char)q;
    \\    if (lane == 0u) {
    \\        antfly_store_half_bytes(bp, d);
    \\        bp[2u] = 0u;
    \\        bp[3u] = 0u;
    \\    }
    \\}
    \\
    \\__device__ __forceinline__ void antfly_store_q8_1_zero_sum_warp(unsigned char* dst_q8,
    \\    unsigned int row, unsigned int out_row_blocks, unsigned int q8_out_block,
    \\    unsigned int lane, float x) {
    \\    antfly_q8_1_store_block(dst_q8 + (row * out_row_blocks + q8_out_block) * 36u, lane, x);
    \\}
    \\
    \\template<bool Gated>
    \\__device__ __forceinline__ void antfly_quantize_q8_1_rows_impl(
    \\    unsigned char* dst,
    \\    const float* gate,
    \\    const float* up,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int activation
    \\) {
    \\    unsigned int tid = threadIdx.x;
    \\    unsigned int lane = tid & 31u;
    \\    unsigned int warp = tid >> 5;
    \\    unsigned int warps_per_block = blockDim.x >> 5;
    \\    unsigned int row_blocks = in_dim / 32u;
    \\    unsigned int q8_block = blockIdx.x * warps_per_block + warp;
    \\    unsigned int total_blocks = rows * row_blocks;
    \\    if (q8_block >= total_blocks) return;
    \\
    \\    unsigned int row = q8_block / row_blocks;
    \\    unsigned int block = q8_block - row * row_blocks;
    \\    unsigned int index = row * in_dim + block * 32u + lane;
    \\    float x = Gated ? antfly_decoder_activation_precise_f32(gate[index], activation) * up[index] : gate[index];
    \\    antfly_q8_1_store_block(dst + q8_block * 36u, lane, x);
    \\}
    \\
;

pub const cuda_entries =
    \\extern "C" __global__ void antfly_quantize_f32_q8_1_rows(
    \\    unsigned char* dst,
    \\    const float* input,
    \\    unsigned int rows,
    \\    unsigned int in_dim
    \\) {
    \\    antfly_quantize_q8_1_rows_impl<false>(dst, input, nullptr, rows, in_dim, 0u);
    \\}
    \\
    \\extern "C" __global__ void antfly_quantize_gated_f32_q8_1_rows(
    \\    unsigned char* dst,
    \\    const float* gate,
    \\    const float* up,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int activation
    \\) {
    \\    antfly_quantize_q8_1_rows_impl<true>(dst, gate, up, rows, in_dim, activation);
    \\}
    \\
;

pub const cuda_source = cuda_helpers ++ "\n" ++ cuda_entries;

/// Reference for one block: F16 scale, zero auxiliary half, 32 bytes.
pub fn quantizeBlock(x: *const [block_values]f32) [block_bytes]u8 {
    var amax: f32 = 0;
    for (x) |v| amax = @max(amax, @abs(v));
    const d: f32 = if (amax > 0) amax / 127.0 else 0;
    var out: [block_bytes]u8 = @splat(0);
    std.mem.writeInt(u16, out[0..2], @bitCast(@as(f16, @floatCast(d))), .little);
    for (x, 0..) |v, i| {
        var q: i32 = 0;
        if (d > 0) q = std.math.clamp(@as(i32, @intFromFloat(@round(v / d) - roundHalfAwayCorrection(v / d))), -127, 127);
        out[4 + i] = @bitCast(@as(i8, @intCast(q)));
    }
    return out;
}

// `@round` rounds half away from zero; CUDA's `__float2int_rn` rounds half
// to even. Subtract one step toward zero on exact odd halves.
fn roundHalfAwayCorrection(v: f32) f32 {
    const r = @round(v);
    if (@abs(r - v) != 0.5) return 0;
    return if (@mod(r, 2) != 0) std.math.sign(v) else 0;
}

test "q8_1 quantize reference rounds half to even and stores a zero auxiliary half" {
    var x: [block_values]f32 = @splat(0);
    x[0] = 127;
    x[1] = 2.5;
    x[2] = 3.5;
    x[3] = -2.5;
    x[4] = -127;
    const block = quantizeBlock(&x);
    try std.testing.expectEqual(@as(u16, @bitCast(@as(f16, 1))), std.mem.readInt(u16, block[0..2], .little));
    try std.testing.expectEqual(@as(u16, 0), std.mem.readInt(u16, block[2..4], .little));
    try std.testing.expectEqual(@as(i8, 127), @as(i8, @bitCast(block[4])));
    try std.testing.expectEqual(@as(i8, 2), @as(i8, @bitCast(block[5])));
    try std.testing.expectEqual(@as(i8, 4), @as(i8, @bitCast(block[6])));
    try std.testing.expectEqual(@as(i8, -2), @as(i8, @bitCast(block[7])));
    try std.testing.expectEqual(@as(i8, -127), @as(i8, @bitCast(block[8])));
    const zero = quantizeBlock(&@as([block_values]f32, @splat(0)));
    try std.testing.expectEqual(@as([block_bytes]u8, @splat(0)), zero);
}

test "q8_1 quantize CUDA source declares the store, the row impl and both entries" {
    inline for (.{ "antfly_q8_1_store_block(", "antfly_store_q8_1_zero_sum_warp(", "antfly_quantize_q8_1_rows_impl(", "antfly_quantize_f32_q8_1_rows(", "antfly_quantize_gated_f32_q8_1_rows(" }) |needle|
        try std.testing.expect(std.mem.indexOf(u8, cuda_source, needle) != null);
}
