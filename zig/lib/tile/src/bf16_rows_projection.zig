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

//! A few BF16 activation rows times a BF16 weight on tensor cores, with each
//! output's arithmetic independent of the row count (`projection.bf16_rows`,
//! CUDA).
//!
//! `out[r, n] = sum_k x[r, k] * w[n, k]` (+ `bias[n]`) for one to eight rows
//! `r`, F32 or BF16 out. One warp computes a tile of sixteen outputs for all
//! eight activation rows with m16n8k16 BF16 products and F32 accumulation:
//! weight rows are the products' left operand, activation rows the eight
//! columns of the right one, and rows past `rows` are zero columns, so a
//! row's outputs are the same bits whether it is projected alone or among
//! seven others. A speculative verifier's rows therefore equal the one-row
//! decode step that would have produced them, and every row count reads
//! each weight once, so eight rows cost about what one does. Each lane loads sixteen bytes of two weight rows and of
//! one activation row per 32-wide chunk of the width, which feeds two
//! products (the width is taken in a lane-blocked order, the same for every
//! operand). A block's warps split one tile's width and add their partial
//! tiles in warp order (`Schedule`, chosen by the call's width only).
//!
//! Launch contract (`antfly_bf16_rows_projection_{f32,bf16}_split{8,32}`):
//!
//! | buffers | grid | threads |
//! |---------|------|---------|
//! | out, x, w, bias (or 0) | ceil(n / 16) | 32 * split |
//!
//! Scalars: `rows` (1..8), `k` (a multiple of 32), `n`, `has_bias`. `x` rows
//! are `k` values apart; `x` and `w` start 16-byte aligned. BF16 outputs
//! round once, after the bias.

pub const max_rows = 8;
pub const width_multiple = 32;

/// `split` warps, one block, over the width of one sixteen-output tile:
/// eight, or thirty-two for calls up to 512 outputs wide so enough warps
/// run. Chosen by the call's whole output width (a stacked projection's
/// planes pass it too), never by the row count, since it fixes each
/// output's summation order.
pub const Schedule = struct {
    split: u32,

    pub fn choose(call_width: usize) Schedule {
        return .{ .split = if (call_width <= 512) 32 else 8 };
    }

    pub fn threads(self: Schedule) u32 {
        return self.split * 32;
    }

    pub const outputs_per_block = 16;
};

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\
    \\namespace {
    \\constexpr unsigned kTile = 16;
    \\
    \\__device__ __forceinline__ void antfly_bf16_rows_mma(float acc[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1) {
    \\    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
    \\                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%0,%1,%2,%3};"
    \\                 : "+f"(acc[0]), "+f"(acc[1]), "+f"(acc[2]), "+f"(acc[3])
    \\                 : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
    \\}
    \\
    \\// A block owns a tile of sixteen outputs and all eight activation rows.
    \\// Lane (g, t) = (lane / 4, lane % 4) loads sixteen bytes of weight rows
    \\// g and g + 8 and of activation row g at width offset 32 c + 8 t, so one
    \\// 32-wide chunk feeds two m16n8k16 products (the chunk's first and second
    \\// eight values of each lane). The block's `split` warps share the tile, taking chunks
    \\// warp, warp + split, ..., and add their tiles in warp order. Rows past
    \\// `rows` are zero columns of the product, so a row's sums never depend on
    \\// the others.
    \\template <bool f32_out, unsigned split>
    \\__device__ __forceinline__ void antfly_bf16_rows_projection(
    \\    void* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias
    \\) {
    \\    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    \\    const unsigned g = lane / 4, t = lane % 4;
    \\    const unsigned tile = blockIdx.x;
    \\    const unsigned n0 = tile * kTile;
    \\    const unsigned part = warp;
    \\    const bool row_a = n0 + g < n, row_b = n0 + g + 8 < n, live_x = g < rows;
    \\    const uint4* wa = reinterpret_cast<const uint4*>(w + (size_t)(row_a ? n0 + g : 0) * k);
    \\    const uint4* wb = reinterpret_cast<const uint4*>(w + (size_t)(row_b ? n0 + g + 8 : 0) * k);
    \\    const uint4* xg = reinterpret_cast<const uint4*>(x + (size_t)(live_x ? g : 0) * k);
    \\    const uint4 zero = make_uint4(0, 0, 0, 0);
    \\    float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    \\    if (n0 < n) {
    \\        const unsigned chunks = k / 32;
    \\        for (unsigned chunk = part; chunk < chunks; chunk += split) {
    \\            const unsigned at = chunk * 4 + t;
    \\            const uint4 a = row_a ? __ldg(wa + at) : zero;
    \\            const uint4 b = row_b ? __ldg(wb + at) : zero;
    \\            const uint4 v = live_x ? __ldg(xg + at) : zero;
    \\            antfly_bf16_rows_mma(acc, a.x, b.x, a.y, b.y, v.x, v.y);
    \\            antfly_bf16_rows_mma(acc, a.z, b.z, a.w, b.w, v.z, v.w);
    \\        }
    \\    }
    \\    // acc[0..1]: output n0 + g, rows 2t and 2t + 1; acc[2..3]: output n0 + g + 8.
    \\    __shared__ float partial[split][kTile][8];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) partial[warp][g + (i >= 2 ? 8 : 0)][2 * t + i % 2] = acc[i];
    \\    __syncthreads();
    \\    const unsigned item = threadIdx.x;
    \\    if (item >= kTile * 8) return;
    \\    const unsigned column = n0 + item / 8, r = item % 8;
    \\    if (column >= n || r >= rows) return;
    \\    float total = partial[0][item / 8][r];
    \\    #pragma unroll
    \\    for (unsigned v = 1; v < split; ++v) total += partial[v][item / 8][r];
    \\    const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
    \\    const size_t index = (size_t)r * n + column;
    \\    if (f32_out) reinterpret_cast<float*>(out)[index] = value;
    \\    else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
    \\}
    \\}  // namespace
    \\
    \\#define ANTFLY_BF16_ROWS_ENTRY(name, f32, split, out_type) \
    \\extern "C" __global__ void __launch_bounds__(split * 32) name( \
    \\    out_type* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias, \
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias \
    \\) { antfly_bf16_rows_projection<f32, split>(out, x, w, bias, rows, k, n, has_bias); }
    \\
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split8, true, 8, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32, true, 32, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split8, false, 8, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32, false, 32, __nv_bfloat16)
    \\
;

pub const entries = [_][]const u8{
    "antfly_bf16_rows_projection_f32_split8",  "antfly_bf16_rows_projection_f32_split32",
    "antfly_bf16_rows_projection_bf16_split8", "antfly_bf16_rows_projection_bf16_split32",
};

const std = @import("std");

test "BF16 rows projection marks every entry" {
    for (entries) |name| {
        var buf: [96]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, try std.fmt.bufPrint(&buf, "ANTFLY_BF16_ROWS_ENTRY({s},", .{name})));
    }
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "live_x = g < rows") != null);
}
