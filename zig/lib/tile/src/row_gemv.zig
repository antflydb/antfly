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

//! Single-row quantized projection as one schedule for Metal and CUDA.
//!
//! One 32-lane group computes `rows` adjacent outputs of `y = W x` for one
//! F32 activation row, with no workgroup barrier. A block format splits a
//! block's values among `pieces` lanes: `stage` loads a lane's share of the
//! input once and `dot` multiplies it into one weight block, so the staged
//! input is reused across the group's rows (and across both matrices in the
//! pair form, which serves gate and up projections). Lane `l` takes blocks
//! `l / pieces, l / pieces + 32 / pieces, ...` in order; each output's lane
//! partials then join in one 32-lane sum (Metal `simd_sum`, CUDA an xor
//! butterfly).
//!
//! Each output's arithmetic is independent of `rows`: the row count changes
//! how many outputs share a staged input, not any output's summation order,
//! so it is a schedule parameter chosen by shape. Metal and CUDA agree to
//! the rounding of their 32-lane sums; within one backend every row count
//! gives the same bits.
//!
//! The row count is per device: on an M4 Max four rows beat two on every
//! measured A4B shape (8192x2816: 43 vs 65 us), on a GB10 two beat four and
//! eight. CUDA decode keeps its q8_1 integer-dot kernels, which beat this
//! F32 schedule on all thirteen Gemma 4 shapes measured on the GB10 (3-13%;
//! 8192x2816: 63 vs 71 us); the CUDA dialect is compiled and checked
//! against an f64 projection, not dispatched.
//!
//! Launch contract:
//!
//! | kernel | buffers                                   | grid                   | threads |
//! |--------|-------------------------------------------|------------------------|---------|
//! | plain  | input, weight, output, params             | ceil(out_dim / rows)   | 32      |
//! | pair   | input, weight_a, weight_b, out_a, out_b, params | ceil(out_dim / rows) | 32  |
//!
//! Metal takes `antfly_metal_linear_params` (`row_blocks`, `out_dim` read)
//! as `constant&`; CUDA takes `row_blocks` and `out_dim` by value. Weight row
//! `r` starts at `r * row_blocks * block_bytes`.

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Lang = enum { metal, cuda };

pub const Format = enum {
    q4_0,
    q4_k,
    q6_k,
    /// Block-scaled E2M1 repacked by `repackNvfp4`: 32 values in 16 bytes
    /// (even index in the low nibble), then the E4M3 scales of its two
    /// 16-value halves. A per-expert outer scale multiplies the output.
    nvfp4,
    /// Block-scaled E4M3 repacked by `repackMxfp8`: 32 values, then their
    /// E8M0 scale.
    mxfp8,

    pub fn blockBytes(f: Format) usize {
        return switch (f) {
            .q4_0, .nvfp4 => 18,
            .q4_k => 144,
            .q6_k => 210,
            .mxfp8 => 33,
        };
    }
    pub fn blockValues(f: Format) usize {
        return switch (f) {
            .q4_0, .nvfp4, .mxfp8 => 32,
            .q4_k, .q6_k => 256,
        };
    }
    fn decoder(f: Format) []const u8 {
        return switch (f) {
            .q4_0 => "antfly_row_q4_0",
            .q4_k => "antfly_row_q4_k",
            .q6_k => "antfly_row_q6_k",
            .nvfp4 => "antfly_row_nvfp4",
            .mxfp8 => "antfly_row_mxfp8",
        };
    }
    fn blockScaled(f: Format) bool {
        return f == .nvfp4 or f == .mxfp8;
    }
};

/// On Metal the grid's second axis is the input row of a plain or pair entry,
/// so a batch is one launch and each row gets the bits it gets alone. Up to
/// this many rows take it; past it the multi-row matrix kernels win.
pub const batch_rows_max = 8;
pub const batch_contract_header = std.fmt.comptimePrint("#define ANTFLY_ROW_GEMV_BATCH_ROWS_MAX {d}u\n", .{batch_rows_max});

pub const RowGemv = struct {
    name: []const u8,
    format: Format,
    /// Outputs per 32-lane group.
    rows: u32 = 2,
    /// Two weight matrices against one staged input.
    pair: bool = false,
    /// One projection per route through its expert's rows of a stacked
    /// `[experts * source_out_dim, in]` matrix (the grid's second axis is
    /// the route); each route reads input row `route / routes_per_input`
    /// (its own row when that is zero), or with `shared_input` row 0.
    routed: bool = false,
    shared_input: bool = false,
};

/// Dialect words the shared source is written in.
fn dialect(comptime lang: Lang) type {
    return struct {
        const dev = if (lang == .metal) "device " else "";
        const thr = if (lang == .metal) "thread " else "";
        const uchar = if (lang == .metal) "uchar" else "unsigned char";
        const ushort = if (lang == .metal) "ushort" else "unsigned short";
        const uint = if (lang == .metal) "uint" else "unsigned int";
        const ulong = if (lang == .metal) "ulong" else "unsigned long long";
        const schar = if (lang == .metal) "char" else "signed char";
        const func = if (lang == .metal) "static inline" else "static __device__ __forceinline__";
        const inl = if (lang == .metal) "__attribute__((always_inline)) inline" else "static __device__ __forceinline__";
        const half_ptr = if (lang == .metal) "device const half" else "const __half";
        fn h2f(comptime e: []const u8) []const u8 {
            return if (lang == .metal) fmt("float({s})", .{e}) else fmt("__half2float({s})", .{e});
        }
        fn bitsToFloat(comptime e: []const u8) []const u8 {
            return if (lang == .metal) fmt("float(as_type<half>({s}))", .{e}) else fmt("__half2float(__ushort_as_half({s}))", .{e});
        }
        fn sum(comptime e: []const u8) []const u8 {
            return if (lang == .metal) fmt("simd_sum({s})", .{e}) else fmt("antfly_row_gemv_warp_sum({s})", .{e});
        }
    };
}

fn decoders(comptime lang: Lang) []const u8 {
    const w = dialect(lang);
    return template.render(
        \\struct antfly_row_q4_k {
        \\    enum : {{uint}} { block_bytes = 144u, block_values = 256u, pieces = 8u };
        \\    struct staged { float yl[16]; float yh[16]; float sumy[4]; };
        \\    {{func}} staged stage({{dev}}const float *x, {{uint}} piece) {
        \\        const {{uint}} iq = piece / 4u; const {{uint}} ir = piece % 4u;
        \\        {{dev}}const float *y4 = x + 64u * iq + 8u * ir;
        \\        staged s; s.sumy[0] = 0.0f; s.sumy[1] = 0.0f; s.sumy[2] = 0.0f; s.sumy[3] = 0.0f;
        \\        for ({{uint}} i = 0u; i < 8u; ++i) {
        \\            s.yl[i] = y4[i]; s.sumy[0] += s.yl[i];
        \\            s.yl[i + 8u] = y4[i + 32u]; s.sumy[1] += s.yl[i + 8u];
        \\            s.yh[i] = y4[i + 128u]; s.sumy[2] += s.yh[i];
        \\            s.yh[i + 8u] = y4[i + 160u]; s.sumy[3] += s.yh[i + 8u];
        \\        }
        \\        return s;
        \\    }
        \\    {{func}} float dot({{thr}}const staged &s, {{dev}}const {{uchar}} *block, {{uint}} piece) {
        \\        const {{uint}} iq = piece / 4u; const {{uint}} ir = piece % 4u;
        \\        {{dev}}const {{ushort}} *sc = reinterpret_cast<{{dev}}const {{ushort}} *>(block + 4u) + iq;
        \\        {{dev}}const {{ushort}} *q1 = reinterpret_cast<{{dev}}const {{ushort}} *>(block + 16u) + 16u * iq + 4u * ir;
        \\        {{dev}}const {{ushort}} *q2 = q1 + 32u;
        \\        {{half_ptr}} *dh = reinterpret_cast<{{half_ptr}} *>(block);
        \\        {{ushort}} sc16[4]; {{thr}}const {{uchar}} *sc8 = reinterpret_cast<{{thr}}const {{uchar}} *>(sc16);
        \\        sc16[0] = sc[0] & 0x3f3f; sc16[1] = sc[2] & 0x3f3f;
        \\        sc16[2] = ((sc[4] >> 0) & 0x0f0f) | ((sc[0] & 0xc0c0) >> 2);
        \\        sc16[3] = ((sc[4] >> 4) & 0x0f0f) | ((sc[2] & 0xc0c0) >> 2);
        \\        float acc1[4] = {0.0f, 0.0f, 0.0f, 0.0f}; float acc2[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        \\        for ({{uint}} i = 0u; i < 8u; i += 2u) {
        \\            acc1[0] += s.yl[i] * float(q1[i / 2u] & 0x000F); acc1[1] += s.yl[i + 1u] * float(q1[i / 2u] & 0x0F00);
        \\            acc1[2] += s.yl[i + 8u] * float(q1[i / 2u] & 0x00F0); acc1[3] += s.yl[i + 9u] * float(q1[i / 2u] & 0xF000);
        \\            acc2[0] += s.yh[i] * float(q2[i / 2u] & 0x000F); acc2[1] += s.yh[i + 1u] * float(q2[i / 2u] & 0x0F00);
        \\            acc2[2] += s.yh[i + 8u] * float(q2[i / 2u] & 0x00F0); acc2[3] += s.yh[i + 9u] * float(q2[i / 2u] & 0xF000);
        \\        }
        \\        return {{d0}} * ((acc1[0] + (1.0f / 256.0f) * acc1[1]) * float(sc8[0]) + (acc1[2] + (1.0f / 256.0f) * acc1[3]) * float(sc8[1]) * (1.0f / 16.0f) + (acc2[0] + (1.0f / 256.0f) * acc2[1]) * float(sc8[4]) + (acc2[2] + (1.0f / 256.0f) * acc2[3]) * float(sc8[5]) * (1.0f / 16.0f))
        \\            - {{d1}} * (s.sumy[0] * float(sc8[2]) + s.sumy[1] * float(sc8[3]) + s.sumy[2] * float(sc8[6]) + s.sumy[3] * float(sc8[7]));
        \\    }
        \\};
        \\struct antfly_row_q6_k {
        \\    enum : {{uint}} { block_bytes = 210u, block_values = 256u, pieces = 16u };
        \\    struct staged { float yl[16]; };
        \\    {{func}} staged stage({{dev}}const float *x, {{uint}} piece) {
        \\        {{dev}}const float *y = x + 128u * (piece / 8u) + 4u * (piece % 8u);
        \\        staged s;
        \\        for ({{uint}} l = 0u; l < 4u; ++l) { s.yl[4u * l] = y[l]; s.yl[4u * l + 1u] = y[l + 32u]; s.yl[4u * l + 2u] = y[l + 64u]; s.yl[4u * l + 3u] = y[l + 96u]; }
        \\        return s;
        \\    }
        \\    {{func}} float dot({{thr}}const staged &s, {{dev}}const {{uchar}} *block, {{uint}} piece) {
        \\        const {{uint}} ip = piece / 8u; const {{uint}} l0 = 4u * (piece % 8u);
        \\        {{dev}}const {{uchar}} *q1 = block + 64u * ip + l0; {{dev}}const {{uchar}} *q2 = q1 + 32u;
        \\        {{dev}}const {{uchar}} *qh = block + 128u + 32u * ip + l0;
        \\        {{dev}}const {{schar}} *sc = reinterpret_cast<{{dev}}const {{schar}} *>(block + 192u) + 8u * ip + l0 / 16u;
        \\        float sums[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        \\        for ({{uint}} l = 0u; l < 4u; ++l) {
        \\            sums[0] += s.yl[4u * l] * float(({{schar}})((q1[l] & 0x0Fu) | ((qh[l] & 0x03u) << 4)) - 32);
        \\            sums[1] += s.yl[4u * l + 1u] * float(({{schar}})((q2[l] & 0x0Fu) | ((qh[l] & 0x0Cu) << 2)) - 32);
        \\            sums[2] += s.yl[4u * l + 2u] * float(({{schar}})((q1[l] >> 4) | (qh[l] & 0x30u)) - 32);
        \\            sums[3] += s.yl[4u * l + 3u] * float(({{schar}})((q2[l] >> 4) | ((qh[l] & 0xC0u) >> 2)) - 32);
        \\        }
        \\        const float d = {{d6}};
        \\        return d * (sums[0] * float(sc[0]) + sums[1] * float(sc[2]) + sums[2] * float(sc[4]) + sums[3] * float(sc[6]));
        \\    }
        \\};
        \\struct antfly_row_q4_0 {
        \\    enum : {{uint}} { block_bytes = 18u, block_values = 32u, pieces = 2u };
        \\    struct staged { float y[16]; float sumy; };
        \\    {{func}} staged stage({{dev}}const float *x, {{uint}} piece) {
        \\        staged s; s.sumy = 0.0f;
        \\        for ({{uint}} i = 0u; i < 8u; ++i) { s.y[i] = x[8u * piece + i]; s.y[i + 8u] = x[16u + 8u * piece + i]; s.sumy += s.y[i] + s.y[i + 8u]; }
        \\        return s;
        \\    }
        \\    {{func}} float dot({{thr}}const staged &s, {{dev}}const {{uchar}} *block, {{uint}} piece) {
        \\        {{dev}}const {{ushort}} *q = reinterpret_cast<{{dev}}const {{ushort}} *>(block + 2u) + 4u * piece;
        \\        float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        \\        for ({{uint}} i = 0u; i < 8u; i += 2u) {
        \\            acc[0] += s.y[i] * float(q[i / 2u] & 0x000F); acc[1] += s.y[i + 1u] * float(q[i / 2u] & 0x0F00);
        \\            acc[2] += s.y[i + 8u] * float(q[i / 2u] & 0x00F0); acc[3] += s.y[i + 9u] * float(q[i / 2u] & 0xF000);
        \\        }
        \\        return {{d40}} * (acc[0] + (1.0f / 256.0f) * acc[1] + (1.0f / 16.0f) * acc[2] + (1.0f / 4096.0f) * acc[3] - 8.0f * s.sumy);
        \\    }
        \\};
        \\
    , .{
        .uint = w.uint,
        .uchar = w.uchar,
        .ushort = w.ushort,
        .schar = w.schar,
        .func = w.func,
        .dev = w.dev,
        .thr = w.thr,
        .half_ptr = w.half_ptr,
        .d0 = w.h2f("dh[0]"),
        .d1 = w.h2f("dh[1]"),
        .d6 = w.bitsToFloat(fmt("({0s})((({0s})block[209] << 8) | ({0s})block[208])", .{w.ushort})),
        .d40 = w.h2f(fmt("*reinterpret_cast<{s} *>(block)", .{w.half_ptr})),
    });
}

/// Block-scaled decoders: each lane of a pair takes one 16-value half of a
/// 32-value block, accumulating with `fma` before its block scale. The
/// element decoders are `block_scaled.zig`'s formulas under this source's own
/// names.
fn blockScaledDecoders(comptime lang: Lang) []const u8 {
    const w = dialect(lang);
    return @import("block_scaled.zig").decoders(if (lang == .metal) .metal else .cuda, "antfly_row_decode_") ++ template.render(
        \\struct antfly_row_nvfp4 {
        \\    enum : {{uint}} { block_bytes = 18u, block_values = 32u, pieces = 2u };
        \\    struct staged { float y[16]; };
        \\    {{func}} staged stage({{dev}}const float *x, {{uint}} piece) {
        \\        staged s;
        \\        for ({{uint}} i = 0u; i < 16u; ++i) s.y[i] = x[16u * piece + i];
        \\        return s;
        \\    }
        \\    {{func}} float dot({{thr}}const staged &s, {{dev}}const {{uchar}} *block, {{uint}} piece) {
        \\        {{dev}}const {{uchar}} *q = block + 8u * piece;
        \\        float acc = 0.0f;
        \\        for ({{uint}} j = 0u; j < 8u; ++j) {
        \\            acc = {{fma}}(s.y[2u * j], antfly_row_decode_e2m1(q[j] & 15u), acc);
        \\            acc = {{fma}}(s.y[2u * j + 1u], antfly_row_decode_e2m1(q[j] >> 4), acc);
        \\        }
        \\        return acc * antfly_row_decode_e4m3(block[16u + piece]);
        \\    }
        \\};
        \\struct antfly_row_mxfp8 {
        \\    enum : {{uint}} { block_bytes = 33u, block_values = 32u, pieces = 2u };
        \\    struct staged { float y[16]; };
        \\    {{func}} staged stage({{dev}}const float *x, {{uint}} piece) {
        \\        staged s;
        \\        for ({{uint}} i = 0u; i < 16u; ++i) s.y[i] = x[16u * piece + i];
        \\        return s;
        \\    }
        \\    {{func}} float dot({{thr}}const staged &s, {{dev}}const {{uchar}} *block, {{uint}} piece) {
        \\        {{dev}}const {{uchar}} *q = block + 16u * piece;
        \\        float acc = 0.0f;
        \\        for ({{uint}} i = 0u; i < 16u; ++i) acc = {{fma}}(s.y[i], antfly_row_decode_e4m3(q[i]), acc);
        \\        return acc * antfly_row_decode_e8m0(block[32u]);
        \\    }
        \\};
        \\
    , .{ .uint = w.uint, .uchar = w.uchar, .func = w.func, .dev = w.dev, .thr = w.thr, .fma = if (lang == .metal) "fma" else "fmaf" });
}

fn schedules(comptime lang: Lang) []const u8 {
    const w = dialect(lang);
    const warp_sum = if (lang == .cuda)
        \\static __device__ __forceinline__ float antfly_row_gemv_warp_sum(float v) {
        \\    for (int offset = 16; offset > 0; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
        \\    return v;
        \\}
        \\
    else
        "";
    return warp_sum ++ template.render(
        \\template<typename D, {{uint}} Rows> {{inl}} void antfly_quant_row_gemv({{dev}}const float *x, {{dev}}const {{uchar}} *w, {{dev}}float *y, {{uint}} row_blocks, {{uint}} out_dim, {{uint}} group, {{uint}} lane) {
        \\    const {{uint}} first = group * Rows; const {{uint}} piece = lane % D::pieces; const {{uint}} row_bytes = row_blocks * D::block_bytes;
        \\    float acc[Rows];
        \\    for ({{uint}} r = 0u; r < Rows; ++r) acc[r] = 0.0f;
        \\    for ({{uint}} b = lane / D::pieces; b < row_blocks; b += 32u / D::pieces) {
        \\        const typename D::staged s = D::stage(x + b * D::block_values, piece);
        \\        for ({{uint}} r = 0u; r < Rows; ++r) {
        \\            const {{uint}} row = min(first + r, out_dim - 1u);
        \\            acc[r] += D::dot(s, w + row * row_bytes + b * D::block_bytes, piece);
        \\        }
        \\    }
        \\    for ({{uint}} r = 0u; r < Rows; ++r) {
        \\        const float total = {{sum_acc}};
        \\        if (lane == 0u && first + r < out_dim) y[first + r] = total;
        \\    }
        \\}
        \\template<typename D, {{uint}} Rows> {{inl}} void antfly_quant_row_gemv_pair({{dev}}const float *x, {{dev}}const {{uchar}} *wa, {{dev}}const {{uchar}} *wb, {{dev}}float *ya, {{dev}}float *yb, {{uint}} row_blocks, {{uint}} out_dim, {{uint}} group, {{uint}} lane) {
        \\    const {{uint}} first = group * Rows; const {{uint}} piece = lane % D::pieces; const {{uint}} row_bytes = row_blocks * D::block_bytes;
        \\    float acc_a[Rows]; float acc_b[Rows];
        \\    for ({{uint}} r = 0u; r < Rows; ++r) { acc_a[r] = 0.0f; acc_b[r] = 0.0f; }
        \\    for ({{uint}} b = lane / D::pieces; b < row_blocks; b += 32u / D::pieces) {
        \\        const typename D::staged s = D::stage(x + b * D::block_values, piece);
        \\        for ({{uint}} r = 0u; r < Rows; ++r) {
        \\            const {{uint}} offset = min(first + r, out_dim - 1u) * row_bytes + b * D::block_bytes;
        \\            acc_a[r] += D::dot(s, wa + offset, piece);
        \\            acc_b[r] += D::dot(s, wb + offset, piece);
        \\        }
        \\    }
        \\    for ({{uint}} r = 0u; r < Rows; ++r) {
        \\        const float total_a = {{sum_a}}; const float total_b = {{sum_b}};
        \\        if (lane == 0u && first + r < out_dim) { ya[first + r] = total_a; yb[first + r] = total_b; }
        \\    }
        \\}
        \\
        \\// Route `route` of a routed projection: expert `ids[route]`'s rows from
        \\// `row_offset` of its `source_out_dim`, against input row
        \\// `route / routes_per_input` (`route` when zero; row 0 with SharedInput),
        \\// into output row `route`. Each output is the plain schedule's
        \\// arithmetic on that expert's 2D slice. A route id past `expert_count`
        \\// writes zeros.
        \\template<typename D, {{uint}} Rows, bool SharedInput> {{inl}} void antfly_quant_row_gemv_routed({{dev}}const float *x, {{dev}}const {{uchar}} *w, {{dev}}float *y, {{dev}}const {{uint}} *ids, {{uint}} row_blocks, {{uint}} out_dim, {{uint}} source_out_dim, {{uint}} row_offset, {{uint}} expert_count, {{uint}} routes_per_input, {{uint}} group, {{uint}} route, {{uint}} lane) {
        \\    const {{uint}} expert = ids[route]; {{dev}}float *yr = y + ({{ulong}})route * out_dim;
        \\    if (expert >= expert_count) {
        \\        if (lane == 0u) for ({{uint}} r = 0u; r < Rows; ++r) if (group * Rows + r < out_dim) yr[group * Rows + r] = 0.0f;
        \\        return;
        \\    }
        \\    const {{ulong}} first_row = ({{ulong}})expert * source_out_dim + row_offset;
        \\    const {{uint}} input_row = SharedInput ? 0u : (routes_per_input != 0u ? route / routes_per_input : route);
        \\    antfly_quant_row_gemv<D, Rows>(x + ({{ulong}})input_row * row_blocks * D::block_values, w + first_row * row_blocks * D::block_bytes, yr, row_blocks, out_dim, group, lane);
        \\}
        \\
    , .{
        .uint = w.uint,
        .ulong = w.ulong,
        .uchar = w.uchar,
        .inl = w.inl,
        .dev = w.dev,
        .sum_acc = w.sum("acc[r]"),
        .sum_a = w.sum("acc_a[r]"),
        .sum_b = w.sum("acc_b[r]"),
    });
}

/// Block decoders and the shared schedule, once per source.
pub fn renderHelpers(comptime lang: Lang) []const u8 {
    return comptime decoders(lang) ++ schedules(lang);
}

/// The kernel entry of `desc`.
pub fn renderEntry(comptime desc: RowGemv, comptime lang: Lang) []const u8 {
    comptime {
        const decoder = desc.format.decoder();
        const rows = fmt("{d}u", .{desc.rows});
        if (desc.routed) return switch (lang) {
            .metal => fmt(
                \\kernel void {0s}(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *expert_ids [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], uint3 tg [[threadgroup_position_in_grid]]) {{
                \\    antfly_quant_row_gemv_routed<{1s}, {2s}, {3s}>(input, weight, output, expert_ids, p.row_blocks, p.out_dim, p.source_out_dim, p.row_offset, p.expert_count, p.routes_per_input, tg.x, tg.y, uint(lane));
                \\}}
                \\
            , .{ desc.name, decoder, rows, if (desc.shared_input) "true" else "false" }),
            .cuda => fmt(
                \\extern "C" __global__ void {0s}(const float *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {{
                \\    antfly_quant_row_gemv_routed<{1s}, {2s}, {3s}>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input, blockIdx.x, blockIdx.y, threadIdx.x);
                \\}}
                \\
            , .{ desc.name, decoder, rows, if (desc.shared_input) "true" else "false" }),
        };
        return switch (lang) {
            .metal => if (desc.pair) fmt(
                \\kernel void {0s}(device const float *input [[buffer(0)]], device const uchar *weight_a [[buffer(1)]], device const uchar *weight_b [[buffer(2)]], device float *output_a [[buffer(3)]], device float *output_b [[buffer(4)]], constant antfly_metal_linear_params &p [[buffer(5)]], ushort lane [[thread_index_in_simdgroup]], uint3 tg [[threadgroup_position_in_grid]]) {{
                \\    const ulong x_row = ulong(tg.y) * p.row_blocks * {1s}::block_values; const ulong y_row = ulong(tg.y) * p.out_dim;
                \\    antfly_quant_row_gemv_pair<{1s}, {2s}>(input + x_row, weight_a, weight_b, output_a + y_row, output_b + y_row, p.row_blocks, p.out_dim, tg.x, uint(lane));
                \\}}
                \\
            , .{ desc.name, decoder, rows }) else fmt(
                \\kernel void {0s}(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_metal_linear_params &p [[buffer(3)]], ushort lane [[thread_index_in_simdgroup]], uint3 tg [[threadgroup_position_in_grid]]) {{
                \\    antfly_quant_row_gemv<{1s}, {2s}>(input + ulong(tg.y) * p.row_blocks * {1s}::block_values, weight, output + ulong(tg.y) * p.out_dim, p.row_blocks, p.out_dim, tg.x, uint(lane));
                \\}}
                \\
            , .{ desc.name, decoder, rows }),
            .cuda => if (desc.pair) fmt(
                \\extern "C" __global__ void {0s}(const float *input, const unsigned char *weight_a, const unsigned char *weight_b, float *output_a, float *output_b, unsigned int row_blocks, unsigned int out_dim) {{
                \\    antfly_quant_row_gemv_pair<{1s}, {2s}>(input, weight_a, weight_b, output_a, output_b, row_blocks, out_dim, blockIdx.x, threadIdx.x);
                \\}}
                \\
            , .{ desc.name, decoder, rows }) else fmt(
                \\extern "C" __global__ void {0s}(const float *input, const unsigned char *weight, float *output, unsigned int row_blocks, unsigned int out_dim) {{
                \\    antfly_quant_row_gemv<{1s}, {2s}>(input, weight, output, row_blocks, out_dim, blockIdx.x, threadIdx.x);
                \\}}
                \\
            , .{ desc.name, decoder, rows }),
        };
    }
}

/// Helpers and the entries of `descs`.
pub fn renderFamily(comptime descs: []const RowGemv, comptime lang: Lang) []const u8 {
    comptime {
        var out: []const u8 = renderHelpers(lang);
        // Block-scaled decoders only where an entry reads them, so the other
        // families' sources stay as they are.
        for (descs) |desc| if (desc.format.blockScaled()) {
            out = out ++ blockScaledDecoders(lang);
            break;
        };
        for (descs) |desc| out = out ++ renderEntry(desc, lang);
        return out;
    }
}

/// A standalone source for compiling outside the runtime library.
pub fn renderSource(comptime descs: []const RowGemv, comptime lang: Lang) []const u8 {
    const header = switch (lang) {
        .metal => "#include <metal_stdlib>\nusing namespace metal;\nstruct antfly_metal_linear_params { uint rows, in_dim, out_dim, row_blocks, weight_offset, second_weight_offset; };\nstruct antfly_metal_linear_id_params { uint rows, in_dim, out_dim, row_blocks, source_out_dim, row_offset, expert_count, routes_per_input; };\n",
        .cuda => "#include <cuda_fp16.h>\n",
    };
    return header ++ renderFamily(descs, lang);
}

pub fn decodeE2m1(code: u8) f32 {
    const magnitude = [8]f32{ 0, 0.5, 1, 1.5, 2, 3, 4, 6 };
    const value = magnitude[code & 7];
    return if (code & 8 == 0) value else -value;
}

pub fn decodeE4m3(code: u8) f32 {
    const mag = code & 127;
    if (mag == 127) return std.math.nan(f32);
    const exp: u32 = mag >> 3;
    const fraction: u32 = mag & 7;
    const value: f32 = if (exp == 0) @as(f32, @floatFromInt(fraction)) / 512.0 else @bitCast(((exp + 120) << 23) | (fraction << 20));
    return if (code & 128 != 0) -value else value;
}

pub fn decodeE8m0(code: u8) f32 {
    if (code == 255) return std.math.nan(f32);
    return @bitCast(if (code == 0) @as(u32, 0x00400000) else @as(u32, code) << 23);
}

/// NVFP4 values `[rows, k / 2]` and E4M3 scales `[rows, k / 16]` as
/// `.nvfp4` blocks (`rows * k / 32 * 18` bytes).
pub fn repackNvfp4(values: []const u8, scales: []const u8, rows: usize, k: usize, out: []u8) !void {
    if (k % 32 != 0 or values.len != rows * k / 2 or scales.len != rows * k / 16 or out.len != rows * k / 32 * 18) return error.InvalidShape;
    for (0..rows) |r| for (0..k / 32) |b| {
        const block = out[(r * (k / 32) + b) * 18 ..][0..18];
        @memcpy(block[0..16], values[r * k / 2 + b * 16 ..][0..16]);
        block[16] = scales[r * k / 16 + 2 * b];
        block[17] = scales[r * k / 16 + 2 * b + 1];
    };
}

/// MXFP8 values `[rows, k]` and E8M0 scales `[rows, k / 32]` as `.mxfp8`
/// blocks (`rows * k / 32 * 33` bytes).
pub fn repackMxfp8(values: []const u8, scales: []const u8, rows: usize, k: usize, out: []u8) !void {
    if (k % 32 != 0 or values.len != rows * k or scales.len != rows * k / 32 or out.len != rows * k / 32 * 33) return error.InvalidShape;
    for (0..rows) |r| for (0..k / 32) |b| {
        const block = out[(r * (k / 32) + b) * 33 ..][0..33];
        @memcpy(block[0..32], values[r * k + b * 32 ..][0..32]);
        block[32] = scales[r * k / 32 + b];
    };
}

fn blockScaledValue(format: Format, block: []const u8, i: usize) f32 {
    return switch (format) {
        .nvfp4 => decodeE2m1((block[i / 2] >> @intCast(4 * (i & 1))) & 15) * decodeE4m3(block[16 + i / 16]),
        .mxfp8 => decodeE4m3(block[i]) * decodeE8m0(block[32]),
        else => unreachable,
    };
}

/// Block-scaled reference in f64 over repacked blocks.
pub fn referenceBlockScaled(format: Format, weight: []const u8, x: []const f32, out_dim: usize, out: []f64) void {
    const blocks = x.len / 32;
    const bytes = format.blockBytes();
    for (0..out_dim) |r| {
        var total: f64 = 0;
        for (0..blocks) |b| {
            const block = weight[(r * blocks + b) * bytes ..][0..bytes];
            for (0..32) |i| total += @as(f64, blockScaledValue(format, block, i)) * x[b * 32 + i];
        }
        out[r] = total;
    }
}

/// The schedule's block-scaled arithmetic on the CPU (xor-butterfly lane sum).
pub fn emulateBlockScaled(format: Format, weight: []const u8, x: []const f32, out_dim: usize, out: []f32) void {
    const row_blocks = x.len / 32;
    const bytes = format.blockBytes();
    for (0..out_dim) |r| {
        var lanes: [32]f32 = @splat(0);
        for (&lanes, 0..) |*acc, lane| {
            const piece = lane % 2;
            var b = lane / 2;
            while (b < row_blocks) : (b += 16) {
                const block = weight[(r * row_blocks + b) * bytes ..][0..bytes];
                var sum: f32 = 0;
                for (0..16) |i| {
                    const index = 16 * piece + i;
                    const element: f32 = switch (format) {
                        .nvfp4 => decodeE2m1((block[index / 2] >> @intCast(4 * (index & 1))) & 15),
                        .mxfp8 => decodeE4m3(block[index]),
                        else => unreachable,
                    };
                    sum = @mulAdd(f32, x[b * 32 + index], element, sum);
                }
                acc.* += sum * switch (format) {
                    .nvfp4 => decodeE4m3(block[16 + piece]),
                    .mxfp8 => decodeE8m0(block[32]),
                    else => unreachable,
                };
            }
        }
        var offset: usize = 16;
        while (offset > 0) : (offset >>= 1) {
            var next = lanes;
            for (&next, 0..) |*v, lane| v.* = lanes[lane] + lanes[lane ^ offset];
            lanes = next;
        }
        out[r] = lanes[0];
    }
}

test "row GEMV block-scaled schedules match the f64 projection" {
    var prng = std.Random.DefaultPrng.init(23);
    const random = prng.random();
    const k = 256;
    const rows = 5;
    var x: [k]f32 = undefined;
    for (&x) |*v| v.* = random.floatNorm(f32);
    inline for (.{ Format.nvfp4, Format.mxfp8 }) |format| {
        const nvfp4 = format == .nvfp4;
        var values: [rows * k]u8 = undefined;
        random.bytes(&values);
        // E4M3 elements avoid the NaN code; scales stay near one.
        if (!nvfp4) for (&values) |*v| {
            if (v.* & 127 == 127) v.* &= 0xf7;
        };
        var scales: [rows * k / 16]u8 = undefined;
        for (&scales) |*s| s.* = if (nvfp4) @intCast(48 + random.uintLessThan(u8, 16)) else @intCast(120 + random.uintLessThan(u8, 8));
        var packed_weight: [rows * k / 32 * format.blockBytes()]u8 = undefined;
        if (nvfp4)
            try repackNvfp4(values[0 .. rows * k / 2], &scales, rows, k, &packed_weight)
        else
            try repackMxfp8(&values, scales[0 .. rows * k / 32], rows, k, &packed_weight);
        var got: [rows]f32 = undefined;
        var want: [rows]f64 = undefined;
        emulateBlockScaled(format, &packed_weight, &x, rows, &got);
        referenceBlockScaled(format, &packed_weight, &x, rows, &want);
        for (got, want) |g, w| try std.testing.expectApproxEqRel(w, @as(f64, g), 1e-4);
    }
}

test "row GEMV renders block-scaled decoders only where used" {
    const plain = comptime renderFamily(&.{.{ .name = "antfly_q4_0_row_gemv_rows2", .format = .q4_0 }}, .cuda);
    try std.testing.expect(std.mem.indexOf(u8, plain, "antfly_row_nvfp4") == null);
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const source = comptime renderSource(&.{
            .{ .name = "antfly_nvfp4_routed_row_gemv_rows2", .format = .nvfp4, .routed = true },
            .{ .name = "antfly_mxfp8_routed_row_gemv_rows2", .format = .mxfp8, .routed = true },
        }, lang);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_quant_row_gemv_routed<antfly_row_nvfp4, 2u, false>") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_row_decode_e8m0") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "$") == null);
    }
}

/// Q4_0 reference in f64: `out[r] = sum_b d_b * sum_i (q_i - 8) * x_i`.
pub fn referenceQ4_0(weight: []const u8, x: []const f32, out_dim: usize, out: []f64) void {
    const blocks = x.len / 32;
    for (0..out_dim) |r| {
        var total: f64 = 0;
        for (0..blocks) |b| {
            const block = weight[(r * blocks + b) * 18 ..][0..18];
            const d: f64 = @as(f16, @bitCast(std.mem.readInt(u16, block[0..2], .little)));
            var s: f64 = 0;
            for (0..16) |i| {
                const byte = block[2 + i];
                s += @as(f64, @floatFromInt(@as(i32, byte & 0x0f) - 8)) * x[b * 32 + i];
                s += @as(f64, @floatFromInt(@as(i32, byte >> 4) - 8)) * x[b * 32 + 16 + i];
            }
            total += d * s;
        }
        out[r] = total;
    }
}

/// The schedule's Q4_0 arithmetic on the CPU, with the 32-lane sum taken in
/// xor-butterfly order (CUDA's; Metal's `simd_sum` rounds its own way).
pub fn emulateQ4_0(weight: []const u8, x: []const f32, out_dim: usize, out: []f32) void {
    const row_blocks = x.len / 32;
    for (0..out_dim) |r| {
        var lanes: [32]f32 = @splat(0);
        for (&lanes, 0..) |*acc, lane| {
            const piece = lane % 2;
            var b = lane / 2;
            while (b < row_blocks) : (b += 16) {
                const xb = x[b * 32 ..][0..32];
                var y: [16]f32 = undefined;
                var sumy: f32 = 0;
                for (0..8) |i| {
                    y[i] = xb[8 * piece + i];
                    y[i + 8] = xb[16 + 8 * piece + i];
                    sumy += y[i] + y[i + 8];
                }
                const block = weight[(r * row_blocks + b) * 18 ..][0..18];
                var a: [4]f32 = @splat(0);
                var i: usize = 0;
                while (i < 8) : (i += 2) {
                    const q = std.mem.readInt(u16, block[2 + 8 * piece + i ..][0..2], .little);
                    a[0] += y[i] * @as(f32, @floatFromInt(q & 0x000F));
                    a[1] += y[i + 1] * @as(f32, @floatFromInt(q & 0x0F00));
                    a[2] += y[i + 8] * @as(f32, @floatFromInt(q & 0x00F0));
                    a[3] += y[i + 9] * @as(f32, @floatFromInt(q & 0xF000));
                }
                const d: f32 = @as(f16, @bitCast(std.mem.readInt(u16, block[0..2], .little)));
                acc.* += d * (a[0] + (1.0 / 256.0) * a[1] + (1.0 / 16.0) * a[2] + (1.0 / 4096.0) * a[3] - 8.0 * sumy);
            }
        }
        var offset: usize = 16;
        while (offset > 0) : (offset >>= 1) {
            var next = lanes;
            for (&next, 0..) |*v, lane| v.* = lanes[lane] + lanes[lane ^ offset];
            lanes = next;
        }
        out[r] = lanes[0];
    }
}

test "row GEMV Q4_0 schedule matches the f64 projection" {
    var prng = std.Random.DefaultPrng.init(11);
    const random = prng.random();
    const in_dim = 512;
    const out_dim = 7;
    var x: [in_dim]f32 = undefined;
    for (&x) |*v| v.* = random.floatNorm(f32);
    var weight: [out_dim * (in_dim / 32) * 18]u8 = undefined;
    random.bytes(&weight);
    var i: usize = 0;
    while (i < weight.len) : (i += 18) std.mem.writeInt(u16, weight[i..][0..2], @bitCast(@as(f16, @floatCast(random.float(f32) * 0.05))), .little);
    var got: [out_dim]f32 = undefined;
    var want: [out_dim]f64 = undefined;
    emulateQ4_0(&weight, &x, out_dim, &got);
    referenceQ4_0(&weight, &x, out_dim, &want);
    for (got, want) |g, w| try std.testing.expectApproxEqAbs(w, @as(f64, g), 1e-3);
}

test "row GEMV renders both dialects" {
    const descs = [_]RowGemv{
        .{ .name = "antfly_q4_0_row_gemv_rows4", .format = .q4_0, .rows = 4 },
        .{ .name = "antfly_q4_k_pair_row_gemv_rows2", .format = .q4_k, .pair = true },
        .{ .name = "antfly_q6_k_routed_row_gemv_rows2", .format = .q6_k, .routed = true },
    };
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const source = comptime renderSource(&descs, lang);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_q4_0_row_gemv_rows4") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_quant_row_gemv_pair<antfly_row_q4_k, 2u>") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_quant_row_gemv_routed<antfly_row_q6_k, 2u, false>") != null);
    }
}
