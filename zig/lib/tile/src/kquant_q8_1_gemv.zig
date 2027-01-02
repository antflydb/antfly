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

//! Q4_K and Q6_K weights against q8_1 activations with integer dots (CUDA).
//!
//! The weights stay in their GGUF blocks (256 values); the activation row is
//! q8_1 (36-byte blocks of 32 values: an f16 scale, two unused bytes, 32
//! int8). One warp computes `rows` adjacent outputs. Lane `l` owns eight
//! consecutive values of each 256-value block: 32-value group `l / 4`
//! (Q4_K) or the Q6_K quarter the group maps to, at offset `8 * (l % 4)`.
//! It extracts those eight weight codes into two int32 words, `__dp4a`s them
//! with the matching activation words, and scales the integer dot by the
//! group's weight and activation scales; Q4_K subtracts the group minimum
//! times the activation sum (itself a `__dp4a` against ones). The 32 lane
//! partials join in an xor butterfly, then warps write their own rows.
//!
//! With `routed`, the grid's second axis is the route: route `r` projects
//! through expert `ids[r]`'s `out_dim` rows (from `row_offset` of its
//! `source_out_dim`) of a stacked `[experts * source_out_dim, in]` matrix,
//! against q8_1 row `r / routes_per_input` (row `r` when zero). A route id
//! past `expert_count` writes zeros.
//!
//! Launch contract: grid `(ceil(out_dim / (warps * rows)), routes)`, block
//! `warps * 32`. Arguments: q8_1 input, weight, output, expert ids (null
//! when not routed), `row_blocks` (in / 256), `out_dim`, `source_out_dim`,
//! `row_offset`, `expert_count`, `routes_per_input`.

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Format = enum {
    q4_k,
    q6_k,

    pub fn blockBytes(f: Format) usize {
        return switch (f) {
            .q4_k => 144,
            .q6_k => 210,
        };
    }
    fn decoder(f: Format) []const u8 {
        return switch (f) {
            .q4_k => "antfly_kq8_q4_k",
            .q6_k => "antfly_kq8_q6_k",
        };
    }
};

pub const Gemv = struct {
    name: []const u8,
    format: Format,
    /// Outputs per warp.
    rows: u32 = 1,
    /// Warps per block.
    warps: u32 = 4,
    routed: bool = false,
};

pub const q8_1_block_bytes = 36;

const helpers =
    \\// q8_1 activation words: block `g` of a row, lane's eight values at `offset`.
    \\static __device__ __forceinline__ void antfly_kq8_load_x(const unsigned char *x, unsigned int g, unsigned int offset, int &x0, int &x1, float &dx) {
    \\    const unsigned char *block = x + (unsigned long long)g * 36u;
    \\    dx = __half2float(*reinterpret_cast<const __half *>(block));
    \\    const int *words = reinterpret_cast<const int *>(block + 4u + offset);
    \\    x0 = words[0]; x1 = words[1];
    \\}
    \\static __device__ __forceinline__ float antfly_kq8_warp_sum(float v) {
    \\    for (int offset = 16; offset > 0; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
    \\    return v;
    \\}
    \\struct antfly_kq8_q4_k {
    \\    enum : unsigned int { block_bytes = 144u };
    \\    // Lane `l`: group g = l / 4, values 8 * (l % 4) .. +8 of that group.
    \\    static __device__ __forceinline__ float dot(const unsigned char *block, const unsigned char *x_row, unsigned int b, unsigned int lane) {
    \\        const unsigned int g = lane >> 2u; const unsigned int offset = (lane & 3u) * 8u;
    \\        const unsigned char *q = block + 4u;
    \\        unsigned int sc, m;
    \\        if (g < 4u) { sc = q[g] & 63u; m = q[g + 4u] & 63u; }
    \\        else { sc = (q[g + 4u] & 0x0Fu) | ((q[g - 4u] >> 6) << 4); m = (q[g + 4u] >> 4) | ((q[g] >> 6) << 4); }
    \\        const unsigned int *codes = reinterpret_cast<const unsigned int *>(block + 16u + (g >> 1) * 32u + offset);
    \\        const unsigned int shift = (g & 1u) * 4u;
    \\        const int w0 = int((codes[0] >> shift) & 0x0F0F0F0Fu);
    \\        const int w1 = int((codes[1] >> shift) & 0x0F0F0F0Fu);
    \\        int x0, x1; float dx;
    \\        antfly_kq8_load_x(x_row, b * 8u + g, offset, x0, x1, dx);
    \\        const int dot = __dp4a(w1, x1, __dp4a(w0, x0, 0));
    \\        const int sum = __dp4a(0x01010101, x1, __dp4a(0x01010101, x0, 0));
    \\        const float d = __half2float(*reinterpret_cast<const __half *>(block));
    \\        const float dmin = __half2float(*reinterpret_cast<const __half *>(block + 2u));
    \\        return dx * (d * float(sc) * float(dot) - dmin * float(m) * float(sum));
    \\    }
    \\};
    \\struct antfly_kq8_q6_k {
    \\    enum : unsigned int { block_bytes = 210u };
    \\    // Lane `l`: half n = l / 16, quarter k = (l / 4) % 4, values 8 * (l % 4) .. +8
    \\    // of 32-value group 4n + k.
    \\    static __device__ __forceinline__ float dot(const unsigned char *block, const unsigned char *x_row, unsigned int b, unsigned int lane) {
    \\        const unsigned int n = lane >> 4u; const unsigned int k = (lane >> 2u) & 3u; const unsigned int offset = (lane & 3u) * 8u;
    \\        // Blocks are 210 bytes, so only 2-byte aligned: read halfwords.
    \\        const unsigned short *ql = reinterpret_cast<const unsigned short *>(block + 64u * n + (k & 1u) * 32u + offset);
    \\        const unsigned short *qh = reinterpret_cast<const unsigned short *>(block + 128u + 32u * n + offset);
    \\        const unsigned int l0 = ql[0] | ((unsigned int)ql[1] << 16), l1 = ql[2] | ((unsigned int)ql[3] << 16);
    \\        const unsigned int h0 = qh[0] | ((unsigned int)qh[1] << 16), h1 = qh[2] | ((unsigned int)qh[3] << 16);
    \\        const unsigned int lo_shift = (k >> 1) * 4u; const unsigned int hi_shift = 2u * k;
    \\        const int w0 = int(__vsub4(((l0 >> lo_shift) & 0x0F0F0F0Fu) | (((h0 >> hi_shift) & 0x03030303u) << 4), 0x20202020u));
    \\        const int w1 = int(__vsub4(((l1 >> lo_shift) & 0x0F0F0F0Fu) | (((h1 >> hi_shift) & 0x03030303u) << 4), 0x20202020u));
    \\        int x0, x1; float dx;
    \\        antfly_kq8_load_x(x_row, b * 8u + 4u * n + k, offset, x0, x1, dx);
    \\        const int dot = __dp4a(w1, x1, __dp4a(w0, x0, 0));
    \\        const float sc = float(reinterpret_cast<const signed char *>(block + 192u)[8u * n + offset / 16u + 2u * k]);
    \\        const float d = __half2float(__ushort_as_half((unsigned short)(block[208] | (block[209] << 8))));
    \\        return dx * d * sc * float(dot);
    \\    }
    \\};
    \\template<typename D, unsigned int Rows, bool Routed> static __device__ __forceinline__ void antfly_kq8_gemv(const unsigned char *x, const unsigned char *w, float *y, const unsigned int *ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    \\    const unsigned int lane = threadIdx.x & 31u; const unsigned int warp = threadIdx.x >> 5u;
    \\    const unsigned int first = (blockIdx.x * (blockDim.x >> 5u) + warp) * Rows;
    \\    const unsigned int route = Routed ? blockIdx.y : 0u;
    \\    float *yr = y + (unsigned long long)route * out_dim;
    \\    if (first >= out_dim) return;
    \\    unsigned long long first_row = first;
    \\    if (Routed) {
    \\        const unsigned int expert = ids[route];
    \\        if (expert >= expert_count) {
    \\            if (lane == 0u) for (unsigned int r = 0u; r < Rows; ++r) if (first + r < out_dim) yr[first + r] = 0.0f;
    \\            return;
    \\        }
    \\        first_row += (unsigned long long)expert * source_out_dim + row_offset;
    \\    }
    \\    const unsigned int input_row = !Routed ? 0u : (routes_per_input != 0u ? route / routes_per_input : route);
    \\    const unsigned char *x_row = x + (unsigned long long)input_row * row_blocks * 8u * 36u;
    \\    const unsigned long long row_bytes = (unsigned long long)row_blocks * D::block_bytes;
    \\    float acc[Rows];
    \\    for (unsigned int r = 0u; r < Rows; ++r) acc[r] = 0.0f;
    \\    for (unsigned int b = 0u; b < row_blocks; ++b) {
    \\        for (unsigned int r = 0u; r < Rows; ++r) {
    \\            const unsigned long long row = first_row + min(r, out_dim - 1u - first);
    \\            acc[r] += D::dot(w + row * row_bytes + (unsigned long long)b * D::block_bytes, x_row, b, lane);
    \\        }
    \\    }
    \\    for (unsigned int r = 0u; r < Rows; ++r) {
    \\        const float total = antfly_kq8_warp_sum(acc[r]);
    \\        if (lane == 0u && first + r < out_dim) yr[first + r] = total;
    \\    }
    \\}
    \\
;

pub fn renderEntry(comptime desc: Gemv) []const u8 {
    return fmt(
        \\extern "C" __global__ void {0s}(const unsigned char *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {{
        \\    antfly_kq8_gemv<{1s}, {2d}u, {3s}>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input);
        \\}}
        \\
    , .{ desc.name, desc.format.decoder(), desc.rows, if (desc.routed) "true" else "false" });
}

pub fn renderFamily(comptime descs: []const Gemv) []const u8 {
    comptime {
        var out: []const u8 = helpers;
        for (descs) |d| out = out ++ renderEntry(d);
        return out;
    }
}

/// A standalone translation unit (out-of-runtime compiles and benchmarks).
pub fn renderSource(comptime descs: []const Gemv) []const u8 {
    return "#include <cuda_fp16.h>\n" ++ renderFamily(descs);
}

// ---------------------------------------------------------------------------
// CPU reference and schedule emulation.

fn halfAt(bytes: []const u8) f32 {
    return @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, bytes[0..2], .little))));
}

/// q8_1 blocks of a row, as the activation quantizer writes them.
pub fn quantizeQ8_1(x: []const f32, out: []u8) void {
    for (0..x.len / 32) |g| {
        var amax: f32 = 0;
        for (x[g * 32 ..][0..32]) |v| amax = @max(amax, @abs(v));
        const d: f32 = amax / 127.0;
        const dh: f16 = @floatCast(d);
        const block = out[g * 36 ..][0..36];
        std.mem.writeInt(u16, block[0..2], @bitCast(dh), .little);
        block[2] = 0;
        block[3] = 0;
        for (x[g * 32 ..][0..32], 0..) |v, i| {
            const q: f32 = if (d == 0) 0 else @round(v / d);
            block[4 + i] = @bitCast(@as(i8, @intFromFloat(std.math.clamp(q, -127, 127))));
        }
    }
}

fn q4kGroup(block: []const u8, g: usize) struct { sc: f32, m: f32 } {
    const q = block[4..16];
    if (g < 4) return .{ .sc = @floatFromInt(q[g] & 63), .m = @floatFromInt(q[g + 4] & 63) };
    return .{
        .sc = @floatFromInt((q[g + 4] & 0x0F) | ((q[g - 4] >> 6) << 4)),
        .m = @floatFromInt((q[g + 4] >> 4) | ((q[g] >> 6) << 4)),
    };
}

/// Dequantized values of one block (f64 reference input).
fn dequant(format: Format, block: []const u8, out: *[256]f64) void {
    switch (format) {
        .q4_k => {
            const d: f64 = halfAt(block[0..2]);
            const dmin: f64 = halfAt(block[2..4]);
            for (0..8) |g| {
                const s = q4kGroup(block, g);
                for (0..32) |j| {
                    const byte = block[16 + (g / 2) * 32 + j];
                    const code: f64 = @floatFromInt(if (g % 2 == 0) byte & 0x0F else byte >> 4);
                    out[g * 32 + j] = d * s.sc * code - dmin * s.m;
                }
            }
        },
        .q6_k => {
            const d: f64 = halfAt(block[208..210]);
            for (0..2) |n| for (0..32) |l| {
                const ql = block[64 * n ..];
                const qh = block[128 + 32 * n + l];
                const sc = block[192 + 8 * n ..];
                const is = l / 16;
                const vals = [4]u8{
                    (ql[l] & 0x0F) | ((qh & 3) << 4),
                    (ql[l + 32] & 0x0F) | (((qh >> 2) & 3) << 4),
                    (ql[l] >> 4) | (((qh >> 4) & 3) << 4),
                    (ql[l + 32] >> 4) | (((qh >> 6) & 3) << 4),
                };
                for (vals, 0..) |v, k| {
                    const scale: f64 = @floatFromInt(@as(i8, @bitCast(sc[is + 2 * k])));
                    out[128 * n + 32 * k + l] = d * scale * @as(f64, @floatFromInt(@as(i32, v) - 32));
                }
            };
        },
    }
}

/// `W x` in f64 against the q8_1-quantized activation.
pub fn reference(format: Format, weight: []const u8, xq: []const u8, out_dim: usize, out: []f64) void {
    const row_blocks = xq.len / 36 / 8;
    for (0..out_dim) |o| {
        var acc: f64 = 0;
        for (0..row_blocks) |b| {
            var w: [256]f64 = undefined;
            dequant(format, weight[(o * row_blocks + b) * format.blockBytes() ..][0..format.blockBytes()], &w);
            for (0..8) |g| {
                const block = xq[(b * 8 + g) * 36 ..];
                const dx: f64 = halfAt(block[0..2]);
                for (0..32) |j| acc += w[g * 32 + j] * dx * @as(f64, @floatFromInt(@as(i8, @bitCast(block[4 + j]))));
            }
        }
        out[o] = acc;
    }
}

test "K-quant q8_1 GEMV matches the f64 reference" {
    var prng = std.Random.DefaultPrng.init(11);
    const random = prng.random();
    const in_dim = 512;
    const out_dim = 3;
    var x: [in_dim]f32 = undefined;
    for (&x) |*v| v.* = random.floatNorm(f32);
    var xq: [in_dim / 32 * 36]u8 = undefined;
    quantizeQ8_1(&x, &xq);
    inline for (.{ Format.q4_k, Format.q6_k }) |format| {
        var weight: [out_dim * (in_dim / 256) * format.blockBytes()]u8 = undefined;
        random.bytes(&weight);
        var i: usize = 0;
        while (i < weight.len) : (i += format.blockBytes()) {
            const at = if (format == .q4_k) 0 else 208;
            std.mem.writeInt(u16, weight[i + at ..][0..2], @bitCast(@as(f16, @floatCast(random.float(f32) * 0.01))), .little);
            if (format == .q4_k) std.mem.writeInt(u16, weight[i + 2 ..][0..2], @bitCast(@as(f16, @floatCast(random.float(f32) * 0.01))), .little);
        }
        var want: [out_dim]f64 = undefined;
        reference(format, &weight, &xq, out_dim, &want);
        // The kernel's arithmetic: per lane, per group, float(int dot) scaled.
        var got: [out_dim]f64 = undefined;
        for (0..out_dim) |o| {
            var acc: f64 = 0;
            for (0..in_dim / 256) |b| {
                var w: [256]f64 = undefined;
                dequant(format, weight[(o * (in_dim / 256) + b) * format.blockBytes() ..][0..format.blockBytes()], &w);
                for (0..256) |v| {
                    const block = xq[(b * 8 + v / 32) * 36 ..];
                    acc += w[v] * halfAt(block[0..2]) * @as(f64, @floatFromInt(@as(i8, @bitCast(block[4 + v % 32]))));
                }
            }
            got[o] = acc;
        }
        for (got, want) |g, w| try std.testing.expectApproxEqRel(w, g, 1e-9);
    }
}

test "K-quant q8_1 GEMV renders plain and routed entries" {
    const descs = [_]Gemv{
        .{ .name = "antfly_q4_k_q8_1_gemv", .format = .q4_k },
        .{ .name = "antfly_q6_k_q8_1_routed_gemv", .format = .q6_k, .routed = true },
    };
    const source = comptime renderFamily(&descs);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_kq8_gemv<antfly_kq8_q4_k, 1u, false>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_kq8_gemv<antfly_kq8_q6_k, 1u, true>") != null);
}
