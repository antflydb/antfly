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
//! `r`, F32 or BF16 out. One warp owns `columns` adjacent outputs `n` (or,
//! for narrow outputs, eight warps split one group's width and add their
//! sums in warp order; `Schedule`). Lane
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
//! Launch contract (`antfly_bf16_rows_projection_{f32,bf16}_c{2,4,8}` and
//! `_c2_split8`):
//!
//! | buffers | grid | threads |
//! |---------|------|---------|
//! | out, x, w, bias (or 0) | ceil(n / `Schedule.outputsPerBlock`) | 256 |
//!
//! Scalars: `rows` (1..8), `k` (a multiple of 8), `n`, `has_bias`. `x` rows
//! are `k` values apart; `x` and `w` start 16-byte aligned. BF16 outputs
//! round once, after the bias.

pub const max_rows = 8;

/// Schedules: `columns` outputs per group (2, 4 or 8; a schedule may pick it
/// by row count, since it never changes an output's arithmetic) and
/// `split` warps over the input width of one group (1 or 8; picked by shape
/// only, since it fixes each output's summation order).
pub const Schedule = struct {
    columns: u32,
    split: u32,

    /// Narrow outputs split the width over a block's warps so enough warps
    /// run; otherwise more rows share each weight load across more columns.
    pub fn choose(rows: usize, n: usize) Schedule {
        if (n <= 512) return .{ .columns = 2, .split = 8 };
        return .{ .columns = if (rows <= 1) 2 else if (rows <= 4) 4 else 8, .split = 1 };
    }

    /// Outputs one 256-thread block covers.
    pub fn outputsPerBlock(self: Schedule) u32 {
        return if (self.split == 1) 8 * self.columns else self.columns;
    }
};

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\
    \\namespace {
    \\constexpr unsigned kMaxRows = 8;
    \\constexpr unsigned kWarps = 8;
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
    \\// One output column group of `columns` outputs. `split` warps divide the
    \\// chunks of a group (warp w takes chunks lane + 32 w, + 32 split, ...) and
    \\// add their warp sums in warp order; with `split` 1 every warp owns its
    \\// own group. Neither choice depends on the row count.
    \\template <bool f32_out, unsigned columns, unsigned split>
    \\__device__ __forceinline__ void antfly_bf16_rows_projection(
    \\    void* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias
    \\) {
    \\    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    \\    const unsigned group = split == 1 ? blockIdx.x * kWarps + warp : blockIdx.x;
    \\    const unsigned first = group * columns;
    \\    const unsigned part = split == 1 ? 0 : warp;
    \\    const unsigned chunks = k / 8;
    \\    const uint4* x4 = reinterpret_cast<const uint4*>(x);
    \\    const uint4* w4[columns];
    \\    bool live[columns];
    \\    #pragma unroll
    \\    for (unsigned c = 0; c < columns; ++c) {
    \\        live[c] = first + c < n;
    \\        w4[c] = reinterpret_cast<const uint4*>(w + (size_t)(live[c] ? first + c : 0) * k);
    \\    }
    \\    float acc[kMaxRows][columns];
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < kMaxRows; ++r)
    \\        #pragma unroll
    \\        for (unsigned c = 0; c < columns; ++c) acc[r][c] = 0.0f;
    \\    if (first < n) {
    \\        for (unsigned chunk = lane + 32 * part; chunk < chunks; chunk += 32 * split) {
    \\            uint4 wv[columns];
    \\            #pragma unroll
    \\            for (unsigned c = 0; c < columns; ++c) wv[c] = __ldg(w4[c] + chunk);
    \\            #pragma unroll
    \\            for (unsigned r = 0; r < kMaxRows; ++r) {
    \\                if (r < rows) {
    \\                    const uint4 xv = __ldg(x4 + (size_t)r * chunks + chunk);
    \\                    #pragma unroll
    \\                    for (unsigned c = 0; c < columns; ++c) acc[r][c] = antfly_bf16_chunk_dot(xv, wv[c], acc[r][c]);
    \\                }
    \\            }
    \\        }
    \\    }
    \\    __shared__ float partial[split == 1 ? 1 : kWarps * kMaxRows * columns];
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < kMaxRows; ++r) {
    \\        if (r >= rows) break;
    \\        #pragma unroll
    \\        for (unsigned c = 0; c < columns; ++c) {
    \\            float total = antfly_bf16_rows_warp_sum(acc[r][c]);
    \\            if (split != 1) {
    \\                if (lane == 0) partial[(warp * kMaxRows + r) * columns + c] = total;
    \\                continue;
    \\            }
    \\            if (lane == 0 && live[c]) {
    \\                const unsigned column = first + c;
    \\                const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
    \\                const size_t index = (size_t)r * n + column;
    \\                if (f32_out) reinterpret_cast<float*>(out)[index] = value;
    \\                else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
    \\            }
    \\        }
    \\    }
    \\    if (split == 1) return;
    \\    __syncthreads();
    \\    // One thread per (row, column) adds the warps' sums in warp order.
    \\    const unsigned item = threadIdx.x;
    \\    if (item >= rows * columns) return;
    \\    const unsigned r = item / columns, c = item % columns;
    \\    if (first + c >= n) return;
    \\    float total = partial[r * columns + c];
    \\    #pragma unroll
    \\    for (unsigned v = 1; v < split; ++v) total += partial[(v * kMaxRows + r) * columns + c];
    \\    const unsigned column = first + c;
    \\    const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
    \\    const size_t index = (size_t)r * n + column;
    \\    if (f32_out) reinterpret_cast<float*>(out)[index] = value;
    \\    else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
    \\}
    \\}  // namespace
    \\
    \\#define ANTFLY_BF16_ROWS_ENTRY(name, f32, columns, split, out_type) \
    \\extern "C" __global__ void __launch_bounds__(256) name( \
    \\    out_type* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias, \
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias \
    \\) { antfly_bf16_rows_projection<f32, columns, split>(out, x, w, bias, rows, k, n, has_bias); }
    \\
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c2, true, 2, 1, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c4, true, 4, 1, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c8, true, 8, 1, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c2_split8, true, 2, 8, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c2, false, 2, 1, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c4, false, 4, 1, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c8, false, 8, 1, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c2_split8, false, 2, 8, __nv_bfloat16)
    \\
;

pub const entries = [_][]const u8{
    "antfly_bf16_rows_projection_f32_c2",  "antfly_bf16_rows_projection_f32_c4",
    "antfly_bf16_rows_projection_f32_c8",  "antfly_bf16_rows_projection_f32_c2_split8",
    "antfly_bf16_rows_projection_bf16_c2", "antfly_bf16_rows_projection_bf16_c4",
    "antfly_bf16_rows_projection_bf16_c8", "antfly_bf16_rows_projection_bf16_c2_split8",
};

/// The F32 output of one `[k]` row against weight row `w` in the CUDA
/// program's order for `split` warps: each lane's partial over its chunks,
/// each chunk's eight products in index order, the xor butterfly over 32
/// lanes, then the warps' sums in warp order. Lets a host test predict the
/// device's bits exactly.
pub fn referenceDot(x: []const u16, w: []const u16, split: usize) f32 {
    const chunks = x.len / 8;
    var total: f32 = 0;
    for (0..split) |warp| {
        var lanes: [32]f32 = @splat(0);
        var chunk = warp * 32;
        while (chunk < chunks) : (chunk += 32 * split) {
            for (0..32) |lane| {
                const c = chunk + lane;
                if (c >= chunks) break;
                for (0..8) |e| {
                    const i = c * 8 + e;
                    lanes[lane] = @mulAdd(f32, bf16(x[i]), bf16(w[i]), lanes[lane]);
                }
            }
        }
        var offset: usize = 16;
        while (offset > 0) : (offset /= 2) {
            var next: [32]f32 = undefined;
            for (&next, 0..) |*v, l| v.* = lanes[l] + lanes[l ^ offset];
            lanes = next;
        }
        total = if (warp == 0) lanes[0] else total + lanes[0];
    }
    return total;
}

fn bf16(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

const std = @import("std");

test "BF16 rows projection marks every entry and keeps the row loop bounded" {
    for (entries) |name| {
        var buf: [96]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, try std.fmt.bufPrint(&buf, "ANTFLY_BF16_ROWS_ENTRY({s},", .{name})));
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
    try std.testing.expectApproxEqAbs(exact, referenceDot(&x, &w, 1), 1e-3);
    try std.testing.expectApproxEqAbs(exact, referenceDot(&x, &w, 8), 1e-3);
}
