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

//! A few BF16 activation rows times a BF16 weight, with each output's
//! arithmetic independent of the row count (`projection.bf16_rows`, CUDA).
//!
//! `out[r, n] = sum_k x[r, k] * w[n, k]` (+ `bias[n]`) for one to eight rows
//! `r`, F32 or BF16 out. One warp owns `columns` adjacent outputs `n`. Lane
//! `l` walks the 16-byte chunks `l, l + 32, ...` of the input width (eight
//! BF16 values a chunk), loads each weight chunk once for all rows and adds
//! the eight products of every row into that row's accumulator in index
//! order with explicit `__fmaf_rn`. Each accumulator then joins the
//! others of its warp in one fixed xor butterfly (16, 8, 4, 2, 1). The row
//! count only bounds the loop over rows, so a row's outputs are the same
//! bits whether it is projected alone or among seven others: a speculative
//! verifier's rows equal the one-row decode step that would have produced
//! them. The weight is read once for every row, which is where several rows
//! gain over one.
//!
//! Launch contract (`antfly_bf16_rows_projection_{f32,bf16}`):
//!
//! | buffers | grid | threads |
//! |---------|------|---------|
//! | out, x, w, bias (or 0) | ceil(n / (8 * columns)) | 256 |
//!
//! Scalars: `rows` (1..8), `k` (a multiple of 8), `n`, `has_bias`. `x` rows
//! are `k` values apart; `x` and `w` start 16-byte aligned. BF16 outputs
//! round once, after the bias.

pub const columns = 2;
pub const max_rows = 8;

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\
    \\namespace {
    \\constexpr unsigned kColumns = 2;
    \\constexpr unsigned kMaxRows = 8;
    \\
    \\__device__ __forceinline__ float antfly_bf16_low(uint32_t word) { return __uint_as_float(word << 16); }
    \\__device__ __forceinline__ float antfly_bf16_high(uint32_t word) { return __uint_as_float(word & 0xffff0000u); }
    \\
    \\// Eight products of one 16-byte chunk, in index order.
    \\__device__ __forceinline__ float antfly_bf16_chunk_dot(uint4 x, uint4 w, float acc) {
    \\    const uint32_t xs[4] = {x.x, x.y, x.z, x.w};
    \\    const uint32_t ws[4] = {w.x, w.y, w.z, w.w};
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        acc = __fmaf_rn(antfly_bf16_low(xs[i]), antfly_bf16_low(ws[i]), acc);
    \\        acc = __fmaf_rn(antfly_bf16_high(xs[i]), antfly_bf16_high(ws[i]), acc);
    \\    }
    \\    return acc;
    \\}
    \\
    \\__device__ __forceinline__ float antfly_bf16_rows_warp_sum(float value) {
    \\    #pragma unroll
    \\    for (unsigned offset = 16; offset > 0; offset /= 2) value += __shfl_xor_sync(0xffffffffu, value, offset);
    \\    return value;
    \\}
    \\
    \\template <bool f32_out>
    \\__device__ __forceinline__ void antfly_bf16_rows_projection(
    \\    void* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias
    \\) {
    \\    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    \\    const unsigned first = (blockIdx.x * (blockDim.x / 32) + warp) * kColumns;
    \\    if (first >= n) return;
    \\    const unsigned chunks = k / 8;
    \\    const uint4* x4 = reinterpret_cast<const uint4*>(x);
    \\    const uint4* w4[kColumns];
    \\    bool live[kColumns];
    \\    #pragma unroll
    \\    for (unsigned c = 0; c < kColumns; ++c) {
    \\        live[c] = first + c < n;
    \\        w4[c] = reinterpret_cast<const uint4*>(w + (size_t)(live[c] ? first + c : first) * k);
    \\    }
    \\    float acc[kMaxRows][kColumns];
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < kMaxRows; ++r)
    \\        #pragma unroll
    \\        for (unsigned c = 0; c < kColumns; ++c) acc[r][c] = 0.0f;
    \\    for (unsigned chunk = lane; chunk < chunks; chunk += 32) {
    \\        uint4 wv[kColumns];
    \\        #pragma unroll
    \\        for (unsigned c = 0; c < kColumns; ++c) wv[c] = __ldg(w4[c] + chunk);
    \\        #pragma unroll
    \\        for (unsigned r = 0; r < kMaxRows; ++r) {
    \\            if (r < rows) {
    \\                const uint4 xv = __ldg(x4 + (size_t)r * chunks + chunk);
    \\                #pragma unroll
    \\                for (unsigned c = 0; c < kColumns; ++c) acc[r][c] = antfly_bf16_chunk_dot(xv, wv[c], acc[r][c]);
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < kMaxRows; ++r) {
    \\        if (r >= rows) break;
    \\        #pragma unroll
    \\        for (unsigned c = 0; c < kColumns; ++c) {
    \\            const float total = antfly_bf16_rows_warp_sum(acc[r][c]);
    \\            if (lane == 0 && live[c]) {
    \\                const unsigned column = first + c;
    \\                const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
    \\                const size_t index = (size_t)r * n + column;
    \\                if (f32_out) reinterpret_cast<float*>(out)[index] = value;
    \\                else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
    \\            }
    \\        }
    \\    }
    \\}
    \\}  // namespace
    \\
    \\extern "C" __global__ void __launch_bounds__(256) antfly_bf16_rows_projection_f32(
    \\    float* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias
    \\) {
    \\    antfly_bf16_rows_projection<true>(out, x, w, bias, rows, k, n, has_bias);
    \\}
    \\
    \\extern "C" __global__ void __launch_bounds__(256) antfly_bf16_rows_projection_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias
    \\) {
    \\    antfly_bf16_rows_projection<false>(out, x, w, bias, rows, k, n, has_bias);
    \\}
    \\
;

pub const entries = [_][]const u8{ "antfly_bf16_rows_projection_f32", "antfly_bf16_rows_projection_bf16" };

/// The F32 output of one `[k]` row against weight row `w` in the CUDA
/// program's order: lane partials over its chunks, each chunk's eight
/// products in index order, then the xor butterfly over 32 lanes. Lets a
/// host test predict the device's bits exactly.
pub fn referenceDot(x: []const u16, w: []const u16) f32 {
    var lanes: [32]f32 = @splat(0);
    const chunks = x.len / 8;
    for (0..chunks) |chunk| {
        const lane = chunk % 32;
        for (0..8) |e| {
            const i = chunk * 8 + e;
            lanes[lane] = @mulAdd(f32, bf16(x[i]), bf16(w[i]), lanes[lane]);
        }
    }
    var offset: usize = 16;
    while (offset > 0) : (offset /= 2) {
        var next: [32]f32 = undefined;
        for (&next, 0..) |*v, l| v.* = lanes[l] + lanes[l ^ offset];
        lanes = next;
    }
    return lanes[0];
}

fn bf16(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

const std = @import("std");

test "BF16 rows projection marks both entries and keeps the row loop bounded" {
    for (entries) |name| {
        var buf: [96]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, try std.fmt.bufPrint(&buf, "void __launch_bounds__(256) {s}(", .{name})));
    }
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "if (r < rows)") != null);
}

test "BF16 rows reference sums lanes in butterfly order" {
    var x: [512]u16 = undefined;
    var w: [512]u16 = undefined;
    for (&x, &w, 0..) |*a, *b, i| {
        a.* = @truncate(@as(u32, @bitCast(@as(f32, @floatFromInt(i % 7)) - 3)) >> 16);
        b.* = @truncate(@as(u32, @bitCast(@as(f32, @floatFromInt(i % 5)) * 0.5)) >> 16);
    }
    var exact: f64 = 0;
    for (x, w) |a, b| exact += @as(f64, bf16(a)) * bf16(b);
    try std.testing.expectApproxEqAbs(exact, referenceDot(&x, &w), 1e-3);
}
