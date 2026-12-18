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

//! Weighted RMS norm with a q8_1 epilogue: one row of `width` F32 values is
//! normalized, written as F32 (and optionally BF16), and quantized into the
//! 36-byte q8_1 blocks the CUDA integer-dot projections read, so the next
//! projection skips its own quantize pass.
//!
//! Operations: `rms` is `x * rsqrt(mean(x^2) + eps) * w`; `rms_add` adds a
//! residual row after the weight; `rms_add_scale` then multiplies by a
//! device scalar.
//!
//! Declared reduction order (`Reduction.shared256_shuffle`): 256 threads,
//! thread `t` owns values `t + 256 j` (`j < width / 256`) and sums their
//! squares in `j` order; the 256 partials fold as
//! `((p[t] + p[t+128]) + (p[t+64] + p[t+192])) + ((p[t+32] + p[t+160]) +
//! (p[t+96] + p[t+224]))` for `t < 32`, then a 32-lane `shfl_down` tree.
//! The mean is `div.rn(sum, width)`. This is the order of the production
//! unfused norm, so the F32 output is bit-identical to it.
//!
//! The q8_1 epilogue quantizes each 32-value block with its warp: scale
//! `max|v| / 127` (stored as F16, sum field zero), values
//! `clamp(rn(v / scale), -127, 127)`.
//!
//! `tiled` launches `width / 256` CTAs per row, each repeating the reduction
//! and writing one 256-value slice: more blocks for the quantize, at the
//! cost of the F32 output not aliasing an input.
//!
//! Launch contract (CUDA only: Metal decode projections take F32 inputs):
//!
//! | kernel | arguments | grid | threads |
//! |--------|-----------|------|---------|
//! | entry  | output, q8, bf16 (nullable), input, weight, residual, scalar, rows, eps | rows (x width/256 when tiled) | 256 |

const std = @import("std");

const fmt = std.fmt.comptimePrint;

pub const Op = enum(u2) { rms = 0, rms_add = 1, rms_add_scale = 2 };

pub const Reduction = enum { shared256_shuffle };

pub const RmsQ8_1 = struct {
    name: []const u8,
    op: Op,
    /// Row width, a multiple of 256.
    width: u32,
    tiled: bool,
    reduction: Reduction = .shared256_shuffle,
};

/// Instantiated widths: 2560 and 1536 (qualified, with untiled 2560
/// variants), 1024 and 2048 (any model whose projections take q8_1).
pub const instances = [_]RmsQ8_1{
    .{ .name = "antfly_rms_q8_1_2560", .op = .rms, .width = 2560, .tiled = false },
    .{ .name = "antfly_rms_add_q8_1_2560", .op = .rms_add, .width = 2560, .tiled = false },
    .{ .name = "antfly_rms_add_scale_q8_1_2560", .op = .rms_add_scale, .width = 2560, .tiled = false },
    .{ .name = "antfly_rms_q8_1_2560_tile256", .op = .rms, .width = 2560, .tiled = true },
    .{ .name = "antfly_rms_add_q8_1_2560_tile256", .op = .rms_add, .width = 2560, .tiled = true },
    .{ .name = "antfly_rms_add_scale_q8_1_2560_tile256", .op = .rms_add_scale, .width = 2560, .tiled = true },
    .{ .name = "antfly_rms_q8_1_1536_tile256", .op = .rms, .width = 1536, .tiled = true },
    .{ .name = "antfly_rms_add_q8_1_1536_tile256", .op = .rms_add, .width = 1536, .tiled = true },
    .{ .name = "antfly_rms_add_scale_q8_1_1536_tile256", .op = .rms_add_scale, .width = 1536, .tiled = true },
    .{ .name = "antfly_rms_q8_1_1024_tile256", .op = .rms, .width = 1024, .tiled = true },
    .{ .name = "antfly_rms_add_q8_1_1024_tile256", .op = .rms_add, .width = 1024, .tiled = true },
    .{ .name = "antfly_rms_q8_1_2048_tile256", .op = .rms, .width = 2048, .tiled = true },
    .{ .name = "antfly_rms_add_q8_1_2048_tile256", .op = .rms_add, .width = 2048, .tiled = true },
};

const license =
    \\// Copyright 2026 Antfly, Inc.
    \\// SPDX-License-Identifier: Apache-2.0
    \\//
    \\// Licensed under the Apache License, Version 2.0 (the "License");
    \\// you may not use this file except in compliance with the License.
    \\// You may obtain a copy of the License at
    \\//
    \\//     http://www.apache.org/licenses/LICENSE-2.0
    \\//
    \\// Unless required by applicable law or agreed to in writing, software
    \\// distributed under the License is distributed on an "AS IS" BASIS,
    \\// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    \\// See the License for the specific language governing permissions and
    \\// limitations under the License.
    \\
    \\
;

const body =
    \\#include <cuda_fp16.h>
    \\
    \\// Exactly the production 256-thread reduction tree, including addition order.
    \\__device__ __forceinline__ float antfly_rms_shared256_shuffle_sum(float value, float* partial) {
    \\    const unsigned tid = threadIdx.x;
    \\    partial[tid] = value;
    \\    __syncthreads();
    \\    if (tid < 32u) {
    \\        const float a = partial[tid] + partial[tid + 128u];
    \\        const float b = partial[tid + 64u] + partial[tid + 192u];
    \\        const float c = partial[tid + 32u] + partial[tid + 160u];
    \\        const float d = partial[tid + 96u] + partial[tid + 224u];
    \\        float sum = (a + b) + (c + d);
    \\        for (unsigned offset = 16u; offset; offset >>= 1u)
    \\            sum += __shfl_down_sync(0xffffffffu, sum, offset);
    \\        if (tid == 0u) partial[0] = sum;
    \\    }
    \\    __syncthreads();
    \\    return partial[0];
    \\}
    \\
    \\__device__ __forceinline__ void antfly_quantize_q8_1_warp_store(unsigned char* block, float value) {
    \\    const unsigned lane = threadIdx.x & 31u;
    \\    float maximum = fabsf(value);
    \\    for (int offset = 16; offset; offset >>= 1)
    \\        maximum = fmaxf(maximum, __shfl_down_sync(0xffffffffu, maximum, offset));
    \\    maximum = __shfl_sync(0xffffffffu, maximum, 0);
    \\    const float scale = maximum > 0.0f ? maximum / 127.0f : 0.0f;
    \\    int quantized = 0;
    \\    if (scale > 0.0f) {
    \\        quantized = __float2int_rn(value / scale);
    \\        quantized = max(-127, min(127, quantized));
    \\    }
    \\    block[4u + lane] = (unsigned char)(signed char)quantized;
    \\    if (lane == 0u) {
    \\        const unsigned short raw = __half_as_ushort(__float2half_rn(scale));
    \\        block[0] = (unsigned char)(raw & 255u);
    \\        block[1] = (unsigned char)(raw >> 8u);
    \\        block[2] = block[3] = 0u;
    \\    }
    \\}
    \\
    \\// Op0 = weighted RMS; Op1 = weighted RMS + residual; Op2 = scale after add.
    \\// A row is N * 256 values, N per thread. Tiled=false supports in-place F32
    \\// output: all inputs are retained before publication. Tiled=true repeats
    \\// the reduction across N CTAs to expose output quantization parallelism;
    \\// its F32 output MUST NOT alias either input.
    \\template <unsigned Op, bool Tiled, unsigned N>
    \\__device__ __forceinline__ void antfly_rms_q8_1_register_rows_body(
    \\    float* output, unsigned char* q8, unsigned short* bf16,
    \\    const float* input, const float* weight, const float* residual,
    \\    const float* scalar, unsigned rows, float eps
    \\) {
    \\    const unsigned row = Tiled ? blockIdx.x / N : blockIdx.x;
    \\    const unsigned tile = Tiled ? blockIdx.x % N : 0u;
    \\    if (row >= rows) return;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned base = row * (N * 256u);
    \\    __shared__ float partial[256];
    \\    float values[N], weights[N], residuals[N];
    \\#pragma unroll
    \\    for (unsigned j = 0; j < N; ++j) {
    \\        const unsigned index = tid + j * 256u;
    \\        values[j] = input[base + index];
    \\        if (!Tiled || j == tile) {
    \\            weights[j] = weight[index];
    \\            if (Op != 0u) residuals[j] = residual[base + index];
    \\        }
    \\    }
    \\    float sum = 0.0f;
    \\#pragma unroll
    \\    for (unsigned j = 0; j < N; ++j) sum += values[j] * values[j];
    \\    const float sumsq = antfly_rms_shared256_shuffle_sum(sum, partial);
    \\    float mean;
    \\    asm volatile("div.rn.f32 %0, %1, %2;" : "=f"(mean) : "f"(sumsq), "f"((float)(N * 256u)));
    \\    const float norm_scale = rsqrtf(mean + eps);
    \\    const float output_scale = Op == 2u ? scalar[0] : 1.0f;
    \\#pragma unroll
    \\    for (unsigned j = 0u; j < N; ++j) {
    \\        if (Tiled && j != tile) continue;
    \\        float value = values[j] * norm_scale * weights[j];
    \\        if (Op != 0u) value += residuals[j];
    \\        if (Op == 2u) value *= output_scale;
    \\        const unsigned index = base + tid + j * 256u;
    \\        output[index] = value;
    \\        if (bf16) {
    \\            const unsigned bits = __float_as_uint(value);
    \\            bf16[index] = (unsigned short)((bits + 0x7fffu + ((bits >> 16u) & 1u)) >> 16u);
    \\        }
    \\        const unsigned block = row * (N * 8u) + j * 8u + (tid >> 5u);
    \\        antfly_quantize_q8_1_warp_store(q8 + block * 36u, value);
    \\    }
    \\}
    \\
    \\#define RMS_Q8_ENTRY(name, operation, tiled, n) \
    \\extern "C" __global__ void name(float* output, unsigned char* q8, unsigned short* bf16, \
    \\    const float* input, const float* weight, const float* residual, const float* scalar, \
    \\    unsigned rows, float eps) { \
    \\    antfly_rms_q8_1_register_rows_body<operation, tiled, n>(output, q8, bf16, input, weight, residual, scalar, rows, eps); \
    \\}
    \\
;

fn entry(comptime d: RmsQ8_1) []const u8 {
    if (d.width == 0 or d.width % 256 != 0) @compileError("rms_q8_1 width must be a multiple of 256");
    return fmt("RMS_Q8_ENTRY({s}, {d}u, {s}, {d}u)\n", .{ d.name, @backingInt(d.op), if (d.tiled) "true" else "false", d.width / 256 });
}

/// The CUDA source: helpers, the entry macro, one entry per description.
pub fn renderCuda(comptime descs: []const RmsQ8_1) []const u8 {
    comptime {
        var out: []const u8 = license ++ body;
        for (descs) |d| out = out ++ entry(d);
        return out ++ "#undef RMS_Q8_ENTRY\n";
    }
}

/// The f64 normalized row, for checks: `out = x * rsqrt(mean(x^2) + eps) * w
/// (+ residual) (* scalar)`.
pub fn reference(op: Op, x: []const f32, w: []const f32, residual: []const f32, scalar: f32, eps: f32, out: []f64) void {
    var sum: f64 = 0;
    for (x) |v| sum += @as(f64, v) * v;
    const scale = 1.0 / @sqrt(sum / @as(f64, @floatFromInt(x.len)) + @as(f64, eps));
    for (out, 0..) |*o, i| {
        var value = @as(f64, x[i]) * scale * @as(f64, w[i]);
        if (op != .rms) value += residual[i];
        if (op == .rms_add_scale) value *= @as(f64, scalar);
        o.* = value;
    }
}

test "rms q8_1 renders the Gemma 4 entries" {
    const source = comptime renderCuda(&instances);
    try std.testing.expect(std.mem.indexOf(u8, source, "RMS_Q8_ENTRY(antfly_rms_add_scale_q8_1_1536_tile256, 2u, true, 6u)") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_rms_shared256_shuffle_sum") != null);
    try std.testing.expect(std.mem.endsWith(u8, source, "#undef RMS_Q8_ENTRY\n"));
}

test "rms q8_1 reference normalizes, adds and scales" {
    const x = [_]f32{ 3, 4 };
    const w = [_]f32{ 1, 2 };
    const r = [_]f32{ 1, 1 };
    var out: [2]f64 = undefined;
    reference(.rms_add_scale, &x, &w, &r, 2, 0, &out);
    // rms(3, 4) = sqrt(12.5)
    try std.testing.expectApproxEqAbs(2 * (3.0 / @sqrt(12.5) + 1), out[0], 1e-12);
    try std.testing.expectApproxEqAbs(2 * (8.0 / @sqrt(12.5) + 1), out[1], 1e-12);
}
