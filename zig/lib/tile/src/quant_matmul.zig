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

//! Many-row quantized projection `Y = X W^T` on Metal simdgroup matrices.
//!
//! A threadgroup of four simdgroups computes a 64x64 output tile; each
//! simdgroup owns a 32x32 quarter as 4x4 8x8 accumulators. The K loop walks
//! 32 values at a time: the format stages a 32x64 weight tile (dequantized
//! once per threadgroup) and the input stages a 64x32 row tile, both in
//! threadgroup memory as `Tile` (half for every format: Apple GPU
//! `simdgroup_matrix` throughput for half is well above float, and parity
//! against a float Q6_K tile measured bit-identical token ids on every
//! model whose weights reach this kernel — see plan-2106), then each
//! simdgroup multiplies 4x4 fragments.
//!
//! The dense form reads input rows `first_r ..` and writes output rows in
//! place (a full tile stores straight from the accumulators, a partial one
//! through threadgroup memory). The grouped form serves routed experts at
//! any geometry: threadgroup row `y` takes tile `tiles[y] = (expert, start,
//! count)` of the expert-sorted route list; local row `r` is route
//! `routes[start + r]`, which reads input row `route / routes_per_input`
//! (`route` when zero) and writes output row `route`, through expert
//! `expert`'s rows of the stacked `[experts * source_out_dim, in]` weight
//! (from `row_offset`). Tiles past `tile_count` exit.
//!
//! Launch contract: threads 128; grid `(ceil(out_dim / 64), ceil(rows /
//! 64))` dense, `(ceil(out_dim / 64), max_tiles)` grouped. Threadgroup
//! memory is static (2048 floats, sized for half tiles).

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Format = enum {
    q4_0,
    q4_k,
    q6_k,
    /// Stored BF16 rows (Metal grouped entries): each value widened exactly
    /// and staged in the half tile; a value under half's normal range
    /// (2^-14) keeps half's subnormal precision.
    bf16,

    pub fn blockBytes(f: Format) usize {
        return switch (f) {
            .q4_0 => 18,
            .q4_k => 144,
            .q6_k => 210,
            .bf16 => 2,
        };
    }
    pub fn blockValues(f: Format) usize {
        return switch (f) {
            .q4_0 => 32,
            .q4_k, .q6_k => 256,
            .bf16 => 1,
        };
    }
    fn stager(f: Format) []const u8 {
        return switch (f) {
            .q4_0 => "antfly_qmm_q4_0",
            .q4_k => "antfly_qmm_q4_k",
            .q6_k => "antfly_qmm_q6_k",
            .bf16 => "antfly_qmm_bf16",
        };
    }
    /// A 64-thread/2-simdgroup stager for a 32-row tile (see `narrow` on
    /// `Matmul`): only the format whose grouped host occupancy was measured
    /// sparse (plan-2106) has one, so this errors for the rest rather than
    /// generating an unverified kernel no caller asked for.
    fn narrowStager(f: Format) []const u8 {
        return switch (f) {
            .q4_k => "antfly_qmm_q4_k_narrow",
            .q4_0, .q6_k, .bf16 => @compileError("no narrow stager rendered for this format yet"),
        };
    }
};

pub const Input = enum { f32, f16 };

pub const Matmul = struct {
    name: []const u8,
    format: Format,
    input: Input = .f32,
    grouped: bool = false,
    /// Renders a 32-row-tile, 64-thread/2-simdgroup variant instead of the
    /// 64-row/128-thread one. Grouped-only: a dense tile always starts at
    /// row 0 of a 64-row threadgroup, so there is no dense use for a
    /// smaller tile. See `antfly_qmm_tile_narrow` for why this halves the
    /// per-tile work rather than just relabeling it.
    narrow: bool = false,
};

pub const helpers =
    \\inline float antfly_qmm_half(device const uchar *p) { return float(as_type<half>(ushort(ushort(p[0]) | (ushort(p[1]) << 8)))); }
    \\// Weight tile stagers: rows k of 32, columns col of 64, for output
    \\// columns first_o .. of a [out_dim, in] matrix at `weight`.
    \\struct antfly_qmm_q4_0 {
    \\    typedef half Tile;
    \\    static void stage(threadgroup half *wt, device const uchar *weight, uint first_o, uint out_dim, uint in_dim, uint k0, uint tid) {
    \\        const uint col = tid & 63u, khalf = tid >> 6u;
    \\        device const uchar *block = weight + (min(first_o + col, out_dim - 1u) * (in_dim >> 5) + (k0 >> 5)) * 18u;
    \\        const float d = antfly_qmm_half(block);
    \\        for (uint j = 0; j < 16u; ++j) {
    \\            const uchar b = block[2u + j];
    \\            wt[(khalf * 16u + j) * 64u + col] = half(d * (float(khalf != 0u ? (b >> 4) : (b & 15u)) - 8.0f));
    \\        }
    \\    }
    \\};
    \\inline void antfly_qmm_q4_k_scale_min(device const uchar *q, uint sub, thread float &sc, thread float &mn) {
    \\    if (sub < 4u) { sc = float(q[sub] & 63u); mn = float(q[sub + 4u] & 63u); }
    \\    else { sc = float((q[sub + 4u] & 15u) | ((q[sub - 4u] >> 6) << 4)); mn = float((q[sub + 4u] >> 4) | ((q[sub] >> 6) << 4)); }
    \\}
    \\struct antfly_qmm_q4_k {
    \\    typedef half Tile;
    \\    static void stage(threadgroup half *wt, device const uchar *weight, uint first_o, uint out_dim, uint in_dim, uint k0, uint tid) {
    \\        const uint col = tid & 63u, khalf = tid >> 6u;
    \\        device const uchar *block = weight + (min(first_o + col, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 144u;
    \\        const uint sub = (k0 & 255u) >> 5;
    \\        float sc, mn; antfly_qmm_q4_k_scale_min(block + 4u, sub, sc, mn);
    \\        const float d = antfly_qmm_half(block) * sc;
    \\        const float m = antfly_qmm_half(block + 2u) * mn;
    \\        device const uchar *qs = block + 16u + (sub >> 1) * 32u + khalf * 16u;
    \\        const bool hi = (sub & 1u) != 0u;
    \\        for (uint j = 0; j < 16u; ++j) {
    \\            const uchar b = qs[j];
    \\            const float q = float(hi ? (b >> 4) : (b & 15u));
    \\            wt[(khalf * 16u + j) * 64u + col] = half(d * q - m);
    \\        }
    \\    }
    \\};
    \\// Narrow (32-row) weight stager: the same dequantization as
    \\// antfly_qmm_q4_k, but one thread (col = tid, 64 threads) covers both
    \\// K-halves instead of thread bit 6 selecting one. `block`, `sc`/`mn`,
    \\// `d`, `m` and `hi` don't depend on khalf, so hoisting them out of the
    \\// loop changes no value computed, only how many threads compute it
    \\// (plan-2106: the output this stages into is read back bit-identically
    \\// by the same simdgroup_multiply_accumulate sequence as the wide
    \\// kernel's first two simdgroups already run for any tile <=32 rows).
    \\struct antfly_qmm_q4_k_narrow {
    \\    typedef half Tile;
    \\    static void stage(threadgroup half *wt, device const uchar *weight, uint first_o, uint out_dim, uint in_dim, uint k0, uint tid) {
    \\        const uint col = tid;
    \\        device const uchar *block = weight + (min(first_o + col, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 144u;
    \\        const uint sub = (k0 & 255u) >> 5;
    \\        float sc, mn; antfly_qmm_q4_k_scale_min(block + 4u, sub, sc, mn);
    \\        const float d = antfly_qmm_half(block) * sc;
    \\        const float m = antfly_qmm_half(block + 2u) * mn;
    \\        const bool hi = (sub & 1u) != 0u;
    \\        for (uint khalf = 0; khalf < 2u; ++khalf) {
    \\            device const uchar *qs = block + 16u + (sub >> 1) * 32u + khalf * 16u;
    \\            for (uint j = 0; j < 16u; ++j) {
    \\                const uchar b = qs[j];
    \\                const float q = float(hi ? (b >> 4) : (b & 15u));
    \\                wt[(khalf * 16u + j) * 64u + col] = half(d * q - m);
    \\            }
    \\        }
    \\    }
    \\};
    \\// BF16 rows: thread (col, khalf) widens sixteen consecutive values of
    \\// one weight row (the bits shifted into an F32) and stages them as half.
    \\struct antfly_qmm_bf16 {
    \\    typedef half Tile;
    \\    static void stage(threadgroup half *wt, device const uchar *weight, uint first_o, uint out_dim, uint in_dim, uint k0, uint tid) {
    \\        const uint col = tid & 63u, khalf = tid >> 6u;
    \\        device const ushort *row = reinterpret_cast<device const ushort *>(weight) + ulong(min(first_o + col, out_dim - 1u)) * in_dim + k0 + khalf * 16u;
    \\        for (uint j = 0; j < 16u; ++j) wt[(khalf * 16u + j) * 64u + col] = half(as_type<float>(uint(row[j]) << 16));
    \\    }
    \\};
    \\template<typename T> struct antfly_qmm_q6_k_tile {
    \\    typedef T Tile;
    \\    // Thread (col, khalf): sixteen consecutive values of one quarter, so
    \\    // one scale and contiguous low/high bytes.
    \\    static void stage(threadgroup T *wt, device const uchar *weight, uint first_o, uint out_dim, uint in_dim, uint k0, uint tid) {
    \\        const uint col = tid & 63u, khalf = tid >> 6u, gcol = first_o + col;
    \\        device const uchar *block = weight + (min(gcol, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 210u;
    \\        const uint v0 = (k0 & 255u) + khalf * 16u;
    \\        const uint n = v0 >> 7, k = (v0 >> 5) & 3u, l0 = v0 & 31u;
    \\        device const uchar *lo = block + 64u * n + (k & 1u) * 32u + l0;
    \\        device const uchar *hi = block + 128u + 32u * n + l0;
    \\        const float d = antfly_qmm_half(block + 208u) * float(as_type<char>(block[192u + 8u * n + l0 / 16u + 2u * k]));
    \\        const uint lo_shift = (k >> 1) * 4u, hi_shift = 2u * k;
    \\        for (uint j = 0; j < 16u; ++j) {
    \\            const int q = int(((lo[j] >> lo_shift) & 15u) | (((hi[j] >> hi_shift) & 3u) << 4)) - 32;
    \\            wt[(khalf * 16u + j) * 64u + col] = T(gcol < out_dim ? d * float(q) : 0.0f);
    \\        }
    \\    }
    \\};
    \\// Q6_K stages half tiles, like the 4-bit formats (plan-2106: parity
    \\// against a float tile measured bit-identical token ids on every
    \\// model whose weights reach this kernel).
    \\typedef antfly_qmm_q6_k_tile<half> antfly_qmm_q6_k;
    \\// One 64x64 tile. `row_of(r)` gives local row r's input row or ~0u past
    \\// the tile's rows; `out_row(r)` its output row.
    \\template<typename F, typename Input, bool Grouped>
    \\inline void antfly_qmm_tile(device const Input *input, device const uchar *weight, device float *output, uint in_dim, uint out_dim,
    \\        uint first_o, uint first_r, uint rows, device const uint *routes, uint start, uint routes_per_input,
    \\        uint tid, ushort sg, threadgroup float *shared_f) {
    \\    typedef typename F::Tile Tile;
    \\    threadgroup Tile *wt = (threadgroup Tile *)shared_f;
    \\    threadgroup Tile *xt = wt + 32 * 64;
    \\    simdgroup_matrix<float, 8, 8> acc[4][4];
    \\    for (uint i = 0; i < 4; ++i) for (uint j = 0; j < 4; ++j) acc[i][j] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    const uint sg_m = (uint(sg) >> 1) * 32u, sg_n = (uint(sg) & 1u) * 32u;
    \\    for (uint k0 = 0; k0 < in_dim; k0 += 32u) {
    \\        F::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
    \\        for (uint i = 0; i < 4u; ++i) {
    \\            const uint idx = tid + i * 128u; const uint r = idx >> 3; const uint k4 = (idx & 7u) * 4u;
    \\            vec<Input, 4> v = vec<Input, 4>(0);
    \\            if (first_r + r < rows) {
    \\                const uint in_row = Grouped ? (routes_per_input != 0u ? routes[start + first_r + r] / routes_per_input : routes[start + first_r + r]) : first_r + r;
    \\                v = *reinterpret_cast<device const vec<Input, 4> *>(input + ulong(in_row) * in_dim + k0 + k4);
    \\            }
    \\            *reinterpret_cast<threadgroup vec<Tile, 4> *>(xt + r * 32u + k4) = vec<Tile, 4>(v);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint kk = 0; kk < 32u; kk += 8u) {
    \\            simdgroup_matrix<Tile, 8, 8> a[4], b[4];
    \\            for (uint i = 0; i < 4u; ++i) simdgroup_load(a[i], xt + (sg_m + i * 8u) * 32u + kk, 32u);
    \\            for (uint j = 0; j < 4u; ++j) simdgroup_load(b[j], wt + kk * 64u + sg_n + j * 8u, 64u);
    \\            for (uint i = 0; i < 4u; ++i) for (uint j = 0; j < 4u; ++j) simdgroup_multiply_accumulate(acc[i][j], a[i], b[j], acc[i][j]);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    if (!Grouped && first_r + 64u <= rows && first_o + 64u <= out_dim) {
    \\        for (uint i = 0; i < 4u; ++i) for (uint j = 0; j < 4u; ++j)
    \\            simdgroup_store(acc[i][j], output + ulong(first_r + sg_m + i * 8u) * out_dim + first_o + sg_n + j * 8u, out_dim);
    \\        return;
    \\    }
    \\    for (uint s = 0; s < 4u; ++s) {
    \\        if (uint(sg) == s) for (uint i = 0; i < 4u; ++i) for (uint j = 0; j < 4u; ++j) simdgroup_store(acc[i][j], shared_f + i * 8u * 32u + j * 8u, 32u);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        const uint r0 = (s >> 1) * 32u, c0 = (s & 1u) * 32u;
    \\        for (uint e = tid; e < 1024u; e += 128u) {
    \\            const uint r = r0 + (e >> 5), c = c0 + (e & 31u);
    \\            if (first_r + r < rows && first_o + c < out_dim) {
    \\                const uint out_row = Grouped ? routes[start + first_r + r] : first_r + r;
    \\                output[ulong(out_row) * out_dim + first_o + c] = shared_f[e];
    \\            }
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\}
    \\// A 32-row, 64-thread/2-simdgroup grouped tile: each simdgroup covers
    \\// all 32 rows times one 32-column half, exactly what simdgroups 0 and
    \\// 1 of antfly_qmm_tile already compute for a <=32-row tile (the other
    \\// two simdgroups there only ever computed rows 32-63, discarded by the
    \\// `r < rows` guard for such a tile). Grouped-only: rows always start
    \\// at local row 0 of the tile, so there is no `first_r`.
    \\template<typename F, typename Input>
    \\inline void antfly_qmm_tile_narrow(device const Input *input, device const uchar *weight, device float *output, uint in_dim, uint out_dim,
    \\        uint first_o, uint rows, device const uint *routes, uint start, uint routes_per_input,
    \\        uint tid, ushort sg, threadgroup float *shared_f) {
    \\    typedef typename F::Tile Tile;
    \\    threadgroup Tile *wt = (threadgroup Tile *)shared_f;
    \\    threadgroup Tile *xt = wt + 32 * 64;
    \\    simdgroup_matrix<float, 8, 8> acc[4][4];
    \\    for (uint i = 0; i < 4; ++i) for (uint j = 0; j < 4; ++j) acc[i][j] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    const uint sg_n = uint(sg) * 32u;
    \\    for (uint k0 = 0; k0 < in_dim; k0 += 32u) {
    \\        F::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
    \\        for (uint i = 0; i < 4u; ++i) {
    \\            const uint idx = tid + i * 64u; const uint r = idx >> 3; const uint k4 = (idx & 7u) * 4u;
    \\            vec<Input, 4> v = vec<Input, 4>(0);
    \\            if (r < rows) {
    \\                const uint in_row = routes_per_input != 0u ? routes[start + r] / routes_per_input : routes[start + r];
    \\                v = *reinterpret_cast<device const vec<Input, 4> *>(input + ulong(in_row) * in_dim + k0 + k4);
    \\            }
    \\            *reinterpret_cast<threadgroup vec<Tile, 4> *>(xt + r * 32u + k4) = vec<Tile, 4>(v);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint kk = 0; kk < 32u; kk += 8u) {
    \\            simdgroup_matrix<Tile, 8, 8> a[4], b[4];
    \\            for (uint i = 0; i < 4u; ++i) simdgroup_load(a[i], xt + (i * 8u) * 32u + kk, 32u);
    \\            for (uint j = 0; j < 4u; ++j) simdgroup_load(b[j], wt + kk * 64u + sg_n + j * 8u, 64u);
    \\            for (uint i = 0; i < 4u; ++i) for (uint j = 0; j < 4u; ++j) simdgroup_multiply_accumulate(acc[i][j], a[i], b[j], acc[i][j]);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    for (uint s = 0; s < 2u; ++s) {
    \\        if (uint(sg) == s) for (uint i = 0; i < 4u; ++i) for (uint j = 0; j < 4u; ++j) simdgroup_store(acc[i][j], shared_f + i * 8u * 32u + j * 8u, 32u);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        const uint c0 = s * 32u;
    \\        for (uint e = tid; e < 1024u; e += 64u) {
    \\            const uint r = e >> 5, c = c0 + (e & 31u);
    \\            if (r < rows && first_o + c < out_dim) {
    \\                const uint out_row = routes[start + r];
    \\                output[ulong(out_row) * out_dim + first_o + c] = shared_f[e];
    \\            }
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\}
    \\struct antfly_qmm_grouped_params { uint in_dim, out_dim, source_out_dim, row_offset, routes_per_input, max_tiles; };
    \\
;

pub fn renderEntry(comptime desc: Matmul) []const u8 {
    const input = if (desc.input == .f16) "half" else "float";
    const shared = "2048";
    if (desc.narrow) {
        if (!desc.grouped) @compileError("narrow matmul entries are grouped-only");
        return fmt(
            \\kernel void {0s}(device const {1s} *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *routes [[buffer(3)]], device const uint4 *tiles [[buffer(4)]], constant antfly_qmm_grouped_params &p [[buffer(5)]], device const uint *tile_count [[buffer(6)]], uint3 thread_pos [[thread_position_in_threadgroup]], uint3 group_pos [[threadgroup_position_in_grid]], ushort simdgroup_id [[simdgroup_index_in_threadgroup]]) {{
            \\    threadgroup float shared_f[{2s}];
            \\    if (group_pos.y >= tile_count[0] || group_pos.x * 64u >= p.out_dim) return;
            \\    const uint4 tile = tiles[group_pos.y];
            \\    const ulong row_bytes = ulong(p.in_dim / {3d}u) * {5d}u;
            \\    device const uchar *expert_weight = weight + (ulong(tile.x) * p.source_out_dim + p.row_offset) * row_bytes;
            \\    antfly_qmm_tile_narrow<{4s}, {1s}>(input, expert_weight, output, p.in_dim, p.out_dim, group_pos.x * 64u, tile.z, routes, tile.y, p.routes_per_input, thread_pos.x, simdgroup_id, shared_f);
            \\}}
            \\
        , .{ desc.name, input, shared, desc.format.blockValues(), desc.format.narrowStager(), desc.format.blockBytes() });
    }
    if (!desc.grouped) return fmt(
        \\kernel void {0s}(device const {1s} *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], constant int &rows [[buffer(3)]], constant int &in_dim [[buffer(4)]], constant int &out_dim [[buffer(5)]], uint3 thread_pos [[thread_position_in_threadgroup]], uint3 group_pos [[threadgroup_position_in_grid]], ushort simdgroup_id [[simdgroup_index_in_threadgroup]]) {{
        \\    threadgroup float shared_f[{2s}];
        \\    const uint first_o = group_pos.x * 64u, first_r = group_pos.y * 64u;
        \\    if (in_dim <= 0 || (uint(in_dim) % {3d}u) != 0u || first_r >= uint(rows) || first_o >= uint(out_dim)) return;
        \\    antfly_qmm_tile<{4s}, {1s}, false>(input, weight, output, uint(in_dim), uint(out_dim), first_o, first_r, uint(rows), nullptr, 0u, 0u, thread_pos.x, simdgroup_id, shared_f);
        \\}}
        \\
    , .{ desc.name, input, shared, desc.format.blockValues(), desc.format.stager() });
    return fmt(
        \\kernel void {0s}(device const {1s} *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *routes [[buffer(3)]], device const uint4 *tiles [[buffer(4)]], constant antfly_qmm_grouped_params &p [[buffer(5)]], device const uint *tile_count [[buffer(6)]], uint3 thread_pos [[thread_position_in_threadgroup]], uint3 group_pos [[threadgroup_position_in_grid]], ushort simdgroup_id [[simdgroup_index_in_threadgroup]]) {{
        \\    threadgroup float shared_f[{2s}];
        \\    if (group_pos.y >= tile_count[0] || group_pos.x * 64u >= p.out_dim) return;
        \\    const uint4 tile = tiles[group_pos.y];
        \\    const ulong row_bytes = ulong(p.in_dim / {3d}u) * {5d}u;
        \\    device const uchar *expert_weight = weight + (ulong(tile.x) * p.source_out_dim + p.row_offset) * row_bytes;
        \\    antfly_qmm_tile<{4s}, {1s}, true>(input, expert_weight, output, p.in_dim, p.out_dim, group_pos.x * 64u, 0u, tile.z, routes, tile.y, p.routes_per_input, thread_pos.x, simdgroup_id, shared_f);
        \\}}
        \\
    , .{ desc.name, input, shared, desc.format.blockValues(), desc.format.stager(), desc.format.blockBytes() });
}

pub fn renderFamily(comptime descs: []const Matmul) []const u8 {
    comptime {
        var out: []const u8 = helpers;
        for (descs) |d| out = out ++ renderEntry(d);
        return out;
    }
}

/// CUDA dialect: the same 64x64 tile, four warps of 32x32, as 2x2 WMMA
/// 16x16x16 half fragments with F32 accumulators; weight and input tiles
/// staged in half (all formats).
pub const cuda_helpers =
    \\#include <mma.h>
    \\__device__ __forceinline__ float antfly_qmm_half(const unsigned char *p) { return __half2float(__ushort_as_half((unsigned short)(p[0] | (p[1] << 8)))); }
    \\struct antfly_qmm_q4_0 {
    \\    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
    \\        const unsigned col = tid & 63u, khalf = tid >> 6u;
    \\        const unsigned char *block = weight + ((unsigned long long)min(first_o + col, out_dim - 1u) * (in_dim >> 5) + (k0 >> 5)) * 18u;
    \\        const float d = antfly_qmm_half(block);
    \\        for (unsigned j = 0; j < 16u; ++j) {
    \\            const unsigned char b = block[2u + j];
    \\            wt[(khalf * 16u + j) * 64u + col] = __float2half(d * (float(khalf != 0u ? (b >> 4) : (b & 15u)) - 8.0f));
    \\        }
    \\    }
    \\};
    \\__device__ __forceinline__ void antfly_qmm_q4_k_scale_min(const unsigned char *q, unsigned sub, float &sc, float &mn) {
    \\    if (sub < 4u) { sc = float(q[sub] & 63u); mn = float(q[sub + 4u] & 63u); }
    \\    else { sc = float((q[sub + 4u] & 15u) | ((q[sub - 4u] >> 6) << 4)); mn = float((q[sub + 4u] >> 4) | ((q[sub] >> 6) << 4)); }
    \\}
    \\struct antfly_qmm_q4_k {
    \\    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
    \\        const unsigned col = tid & 63u, khalf = tid >> 6u;
    \\        const unsigned char *block = weight + ((unsigned long long)min(first_o + col, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 144u;
    \\        const unsigned sub = (k0 & 255u) >> 5;
    \\        float sc, mn; antfly_qmm_q4_k_scale_min(block + 4u, sub, sc, mn);
    \\        const float d = antfly_qmm_half(block) * sc, m = antfly_qmm_half(block + 2u) * mn;
    \\        const unsigned char *qs = block + 16u + (sub >> 1) * 32u + khalf * 16u;
    \\        const bool hi = (sub & 1u) != 0u;
    \\        for (unsigned j = 0; j < 16u; ++j) wt[(khalf * 16u + j) * 64u + col] = __float2half(d * float(hi ? (qs[j] >> 4) : (qs[j] & 15u)) - m);
    \\    }
    \\};
    \\struct antfly_qmm_q6_k {
    \\    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
    \\        const unsigned col = tid & 63u, khalf = tid >> 6u, gcol = first_o + col;
    \\        const unsigned char *block = weight + ((unsigned long long)min(gcol, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 210u;
    \\        const unsigned v0 = (k0 & 255u) + khalf * 16u, n = v0 >> 7, k = (v0 >> 5) & 3u, l0 = v0 & 31u;
    \\        const unsigned char *lo = block + 64u * n + (k & 1u) * 32u + l0, *hi = block + 128u + 32u * n + l0;
    \\        const float d = antfly_qmm_half(block + 208u) * float((signed char)block[192u + 8u * n + l0 / 16u + 2u * k]);
    \\        const unsigned lo_shift = (k >> 1) * 4u, hi_shift = 2u * k;
    \\        for (unsigned j = 0; j < 16u; ++j) {
    \\            const int q = int(((lo[j] >> lo_shift) & 15u) | (((hi[j] >> hi_shift) & 3u) << 4)) - 32;
    \\            wt[(khalf * 16u + j) * 64u + col] = __float2half(gcol < out_dim ? d * float(q) : 0.0f);
    \\        }
    \\    }
    \\};
    \\template<typename F, bool Grouped>
    \\__device__ __forceinline__ void antfly_qmm_tile(const float *input, const unsigned char *weight, float *output, unsigned in_dim, unsigned out_dim,
    \\        unsigned first_o, unsigned first_r, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    \\    using namespace nvcuda;
    \\    __shared__ __align__(32) __half wt[32 * 64];
    \\    __shared__ __align__(32) __half xt[64 * 32];
    \\    __shared__ __align__(32) float ct[4][32 * 32];
    \\    const unsigned tid = threadIdx.x, warp = tid >> 5u;
    \\    const unsigned wm = (warp >> 1) * 32u, wn = (warp & 1u) * 32u;
    \\    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[2][2];
    \\    for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    \\    for (unsigned k0 = 0; k0 < in_dim; k0 += 32u) {
    \\        F::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
    \\        for (unsigned i = 0; i < 4u; ++i) {
    \\            const unsigned idx = tid + i * 128u, r = idx >> 3, k4 = (idx & 7u) * 4u;
    \\            float4 v = make_float4(0.0f, 0.0f, 0.0f, 0.0f);
    \\            if (first_r + r < rows) {
    \\                const unsigned in_row = Grouped ? (routes_per_input != 0u ? routes[start + first_r + r] / routes_per_input : routes[start + first_r + r]) : first_r + r;
    \\                v = *reinterpret_cast<const float4 *>(input + (unsigned long long)in_row * in_dim + k0 + k4);
    \\            }
    \\            __half *dst = xt + r * 32u + k4;
    \\            dst[0] = __float2half(v.x); dst[1] = __float2half(v.y); dst[2] = __float2half(v.z); dst[3] = __float2half(v.w);
    \\        }
    \\        __syncthreads();
    \\        for (unsigned kk = 0; kk < 32u; kk += 16u) {
    \\            wmma::fragment<wmma::matrix_a, 16, 16, 16, __half, wmma::row_major> a[2];
    \\            wmma::fragment<wmma::matrix_b, 16, 16, 16, __half, wmma::row_major> b[2];
    \\            for (int i = 0; i < 2; ++i) wmma::load_matrix_sync(a[i], xt + (wm + i * 16u) * 32u + kk, 32);
    \\            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + kk * 64u + wn + j * 16u, 64);
    \\            for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a[i], b[j], acc[i][j]);
    \\        }
    \\        __syncthreads();
    \\    }
    \\    for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct[warp] + i * 16 * 32 + j * 16, acc[i][j], 32, wmma::mem_row_major);
    \\    __syncwarp();
    \\    const unsigned lane = tid & 31u;
    \\    for (unsigned e = lane; e < 1024u; e += 32u) {
    \\        const unsigned r = wm + (e >> 5), c = wn + (e & 31u);
    \\        if (first_r + r < rows && first_o + c < out_dim) {
    \\            const unsigned out_row = Grouped ? routes[start + first_r + r] : first_r + r;
    \\            output[(unsigned long long)out_row * out_dim + first_o + c] = ct[warp][e];
    \\        }
    \\    }
    \\}
    \\
;

/// CUDA entries: dense `(input, weight, output, rows, in_dim, out_dim)`,
/// grid `(ceil(out/64), ceil(rows/64))`; grouped `(input, weight, output,
/// routes, tiles, tile_count, in_dim, out_dim, source_out_dim, row_offset,
/// routes_per_input)`, grid `(ceil(out/64), max_tiles)`. 128 threads.
pub fn renderCudaEntry(comptime desc: Matmul) []const u8 {
    if (desc.input != .f32) @compileError("CUDA quant matmul takes F32 input");
    const stager = switch (desc.format) {
        .q4_0 => "antfly_qmm_q4_0",
        .q4_k => "antfly_qmm_q4_k",
        .q6_k => "antfly_qmm_q6_k",
        .bf16 => @compileError("CUDA BF16 experts use GroupedBf16"),
    };
    if (!desc.grouped) return fmt(
        \\extern "C" __global__ void {0s}(const float *input, const unsigned char *weight, float *output, unsigned rows, unsigned in_dim, unsigned out_dim) {{
        \\    const unsigned first_o = blockIdx.x * 64u, first_r = blockIdx.y * 64u;
        \\    if (in_dim == 0u || in_dim % {2d}u != 0u || first_r >= rows || first_o >= out_dim) return;
        \\    antfly_qmm_tile<{1s}, false>(input, weight, output, in_dim, out_dim, first_o, first_r, rows, nullptr, 0u, 0u);
        \\}}
        \\
    , .{ desc.name, stager, desc.format.blockValues() });
    return fmt(
        \\extern "C" __global__ void {0s}(const float *input, const unsigned char *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {{
        \\    if (blockIdx.y >= tile_count[0] || blockIdx.x * 64u >= out_dim) return;
        \\    const uint4 tile = tiles[blockIdx.y];
        \\    const unsigned long long row_bytes = (unsigned long long)(in_dim / {2d}u) * {3d}u;
        \\    const unsigned char *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * row_bytes;
        \\    antfly_qmm_tile<{1s}, true>(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 64u, 0u, tile.z, routes, tile.y, routes_per_input);
        \\}}
        \\
    , .{ desc.name, stager, desc.format.blockValues(), desc.format.blockBytes() });
}

/// Expert grouping on CUDA, as `grouping` on Metal.
pub const cuda_grouping =
    \\extern "C" __global__ void antfly_route_group_count(const unsigned *ids, unsigned *counts, unsigned routes, unsigned experts) {
    \\    const unsigned r = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (r < routes && ids[r] < experts) atomicAdd(&counts[ids[r]], 1u);
    \\}
    \\extern "C" __global__ void antfly_route_group_layout(unsigned *counts, unsigned *cursors, uint4 *tiles, unsigned *tile_count, unsigned experts, unsigned max_tiles) {
    \\    if (blockIdx.x != 0u || threadIdx.x != 0u) return;
    \\    unsigned offset = 0u, n = 0u;
    \\    for (unsigned e = 0u; e < experts; ++e) {
    \\        const unsigned c = counts[e];
    \\        cursors[e] = offset;
    \\        for (unsigned s = 0u; s < c && n < max_tiles; s += 64u) tiles[n++] = make_uint4(e, offset + s, min(64u, c - s), 0u);
    \\        offset += c;
    \\        counts[e] = 0u;
    \\    }
    \\    tile_count[0] = n;
    \\}
    \\extern "C" __global__ void antfly_route_group_scatter(const unsigned *ids, unsigned *cursors, unsigned *routes, unsigned count, unsigned experts) {
    \\    const unsigned r = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (r < count && ids[r] < experts) routes[atomicAdd(&cursors[ids[r]], 1u)] = r;
    \\}
    \\
;

pub fn renderCudaFamily(comptime descs: []const Matmul) []const u8 {
    comptime {
        var out: []const u8 = cuda_helpers;
        for (descs) |d| out = out ++ renderCudaEntry(d);
        return out ++ cuda_grouping;
    }
}

/// A whole `[out_dim, in_dim]` matrix dequantized into a row-major half
/// plane through the tile stagers, for a vendor GEMM over prompt-sized rows
/// (the plane holds exactly the halves `antfly_qmm_tile` multiplies).
pub const Plane = struct {
    name: []const u8,
    format: Format,
};

/// CUDA plane entry `(weight, plane, out_dim, in_dim)`: grid `(ceil(out /
/// 64), in_dim / 32)`, 128 threads; block `(x, y)` stages weight rows `64 x
/// ..` over values `32 y ..` and stores them.
pub fn renderCudaPlaneEntry(comptime desc: Plane) []const u8 {
    const stager = switch (desc.format) {
        .q4_0 => "antfly_qmm_q4_0",
        .q4_k => "antfly_qmm_q4_k",
        .q6_k => "antfly_qmm_q6_k",
        .bf16 => @compileError("CUDA BF16 experts use GroupedBf16"),
    };
    return fmt(
        \\extern "C" __global__ void {0s}(const unsigned char *weight, __half *plane, unsigned out_dim, unsigned in_dim) {{
        \\    __shared__ __align__(32) __half wt[32 * 64];
        \\    const unsigned first_o = blockIdx.x * 64u, k0 = blockIdx.y * 32u, tid = threadIdx.x;
        \\    if (in_dim == 0u || in_dim % {2d}u != 0u || first_o >= out_dim || k0 >= in_dim) return;
        \\    {1s}::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
        \\    __syncthreads();
        \\    for (unsigned e = tid; e < 2048u; e += 128u) {{
        \\        const unsigned k = e >> 6, col = e & 63u;
        \\        if (first_o + col < out_dim) plane[(unsigned long long)(first_o + col) * in_dim + k0 + k] = wt[e];
        \\    }}
        \\}}
        \\
    , .{ desc.name, stager, desc.format.blockValues() });
}

/// Standalone CUDA source of the plane entries.
pub fn renderCudaPlaneSource(comptime descs: []const Plane) []const u8 {
    comptime {
        var out: []const u8 = "#include <cuda_fp16.h>\n" ++ cuda_helpers;
        for (descs) |d| out = out ++ renderCudaPlaneEntry(d);
        return out;
    }
}

/// Grouped routed projection over BF16 expert banks on CUDA tensor cores.
/// A 128-thread block computes a 64-row by 128-column output tile of one
/// expert's rows from the device expert grouping (tile `(expert, start,
/// count)`), each warp 64 rows by 32 columns as 16x16x16 BF16 WMMA fragments
/// with F32 accumulators. K is walked 64 values at a time: the weight rows are
/// staged as stored (`[column][k]`, read as a column-major B fragment) and
/// each input value is rounded to BF16 nearest-even, the operand a BF16 GEMM
/// reads; the next step is loaded into registers while the current one
/// multiplies, and row fragments past the tile's rows are skipped (a canvas
/// gives an expert about 16 rows). Entry `(input, weight, output, routes,
/// tiles, tile_count, in_dim, out_dim, source_out_dim, row_offset,
/// routes_per_input)` as the quantized grouped entries, grid `(ceil(out /
/// 128), max_tiles)`, 128 threads; expert `e`'s rows start at row `e *
/// source_out_dim + row_offset` of the `[experts * source_out_dim, in_dim]`
/// bank, so one launch can read the gate or the up half of a stacked gate/up
/// bank. `in_dim` is a multiple of 64.
pub const GroupedBf16 = struct {
    name: []const u8,
    /// The staged schedule for tiles that fill up (prompt chunks): the
    /// weights go to shared memory by cp.async in two stages, so the next K
    /// step lands while the current one multiplies. A 65,536-route gate
    /// projection on the GB10: 11.0 to 5.6 ms; a 256-row canvas (16 rows an
    /// expert) is faster unstaged (2.5 against 3.1 ms).
    staged: bool = false,
    /// What the entry computes. `.projection` writes F32 route rows of one
    /// projection. The fused pair is what a prompt chunk runs (staged, like
    /// vLLM's fused MoE): `.gated` multiplies both halves of a stacked
    /// gate/up bank in one tile and writes act(gate) * up as BF16 route rows;
    /// `.weighted` projects those BF16 rows and writes route_weight * row as
    /// BF16; `.route_sum` adds each token's top_k route rows in route order
    /// into F32. No F32 per-route intermediate is left: at 65,536 routes of
    /// DiffusionGemma's 704/2,816 experts, 1.29 GB of F32 rows become 461 MB
    /// of BF16.
    kind: Kind = .projection,
    /// The paired schedule for canvases (`.projection`, unstaged): a
    /// 256-thread block takes two consecutive 64-row tiles of one expert
    /// from the same grouping (a 128-row tile), eight warps each the
    /// unstaged tile's 64-row by 32-column product, so each output keeps the
    /// same products in the same K order (bit-identical to the 64-row
    /// tiles). The block finds its tile's place in the expert by a binary
    /// search of the expert-ordered tile list; the second tile of a pair
    /// returns at once. A canvas's experts read their weight rows once per
    /// 128 rows instead of once per 64, and the eight warps keep more weight
    /// loads in flight per SM. DiffusionGemma's 256-row canvases on the
    /// GB10, 30 layers of gate, up and down (90 calls) from captured route
    /// counts: 140 to 130 ms on real-text routing (75 experts a layer), 98
    /// to 88 ms on a random canvas (48 experts).
    paired: bool = false,
    /// With `paired`: `.projection` reads BF16 route rows (the rows the
    /// paired `.gated` entry writes) instead of F32 ones. The F32 entry
    /// rounds each input value to BF16 nearest-even before the product, so
    /// over BF16 rows holding those roundings the outputs are the same bits.
    bf16_input: bool = false,

    pub const Kind = enum { projection, gated, weighted, route_sum };
};

pub const cuda_bf16_helpers =
    \\#include <mma.h>
    \\#include <cuda_bf16.h>
    \\// 64-row x 128-column tile, K walked 64 at a time; weight rows staged as
    \\// stored ([column][k], read as a column-major B fragment), the next K step
    \\// prefetched into registers while the current one multiplies; row
    \\// fragments past the tile's rows are skipped.
    \\__device__ __forceinline__ void antfly_qmm_bf16_tile(const float *input, const __nv_bfloat16 *weight, float *output, unsigned in_dim, unsigned out_dim,
    \\        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    \\    using namespace nvcuda;
    \\    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8;
    \\    __shared__ __align__(128) unsigned char smem[128 * LDW * 2 + 64 * LDX * 2];
    \\    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    \\    __nv_bfloat16 *xt = wt + 128 * LDW;
    \\    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    \\    const unsigned wn = warp * 32u;
    \\    const unsigned row_frags = (rows + 15u) >> 4;
    \\    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    \\    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    \\    // Weight loads: 128 columns x 64 k = 1024 uint4; 8 per thread.
    \\    // Thread t loads column (t + 128 * s) / 8 ... use col = idx >> 3, part = idx & 7.
    \\    uint4 wreg[8];
    \\    float4 xreg[8];
    \\    unsigned in_rows[8];
    \\    for (unsigned s = 0; s < 8u; ++s) {
    \\        const unsigned idx = tid + s * 128u, r = idx >> 4;
    \\        in_rows[s] = ~0u;
    \\        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    \\    }
    \\    auto load = [&](unsigned k0) {
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
    \\            const unsigned gcol = min(first_o + col, out_dim - 1u);
    \\            wreg[s] = *reinterpret_cast<const uint4 *>(weight + (unsigned long long)gcol * in_dim + k0 + part * 8u);
    \\        }
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, k4 = (idx & 15u) * 4u;
    \\            xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
    \\        }
    \\    };
    \\    auto store = [&]() {
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
    \\            const bool live = first_o + col < out_dim;
    \\            *reinterpret_cast<uint4 *>(wt + col * LDW + part * 8u) = live ? wreg[s] : make_uint4(0, 0, 0, 0);
    \\        }
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, r = idx >> 4, k4 = (idx & 15u) * 4u;
    \\            __nv_bfloat162 lo = __floats2bfloat162_rn(xreg[s].x, xreg[s].y), hi = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
    \\            __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
    \\            dst[0] = lo; dst[1] = hi;
    \\        }
    \\    };
    \\    load(0);
    \\    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
    \\        store();
    \\        __syncthreads();
    \\        if (k0 + BK < in_dim) load(k0 + BK);
    \\        for (unsigned kk = 0; kk < BK; kk += 16u) {
    \\            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
    \\            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (wn + j * 16u) * LDW + kk, LDW);
    \\            for (unsigned i = 0; i < 4u; ++i) {
    \\                if (i >= row_frags) break;
    \\                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
    \\                wmma::load_matrix_sync(a, xt + (i * 16u) * LDX + kk, LDX);
    \\                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    \\    for (unsigned i = 0; i < row_frags; ++i) {
    \\        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
    \\        __syncwarp();
    \\        for (unsigned e = lane; e < 512u; e += 32u) {
    \\            const unsigned r = i * 16u + (e >> 5), c = wn + (e & 31u);
    \\            if (r < rows && first_o + c < out_dim) output[(unsigned long long)routes[start + r] * out_dim + first_o + c] = ct[e];
    \\        }
    \\        __syncwarp();
    \\    }
    \\}
    \\
;

/// The paired tile (`GroupedBf16.paired`): rows up to 128 of one expert,
/// 256 threads; warp w takes rows 64 * (w / 4) and columns 32 * (w % 4) of the
/// unstaged tile's 64 x 128 product.
pub const cuda_bf16_paired_helpers =
    \\template <bool Bf16In>
    \\__device__ __forceinline__ void antfly_qmm_bf16_tile_paired(const void *input_v, const __nv_bfloat16 *weight, float *output, unsigned in_dim, unsigned out_dim,
    \\        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    \\    using namespace nvcuda;
    \\    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8, T = 256;
    \\    __shared__ __align__(128) unsigned char smem[128 * LDW * 2 + 128 * LDX * 2];
    \\    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    \\    __nv_bfloat16 *xt = wt + 128 * LDW;
    \\    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    \\    const unsigned wm = warp >> 2, wn = (warp & 3u) * 32u;
    \\    const unsigned my_rows = rows > wm * 64u ? min(64u, rows - wm * 64u) : 0u;
    \\    const unsigned row_frags = (my_rows + 15u) >> 4;
    \\    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    \\    #pragma unroll
    \\    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    \\    // Weights: 128 columns x 64 k = 1024 uint4, 4 a thread; inputs: 128 rows x 16 float4, 8 a thread.
    \\    uint4 wreg[4];
    \\    float4 xreg[8];
    \\    uint2 xbreg[8];
    \\    unsigned in_rows[8];
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8u; ++s) {
    \\        const unsigned idx = tid + s * T, r = idx >> 4;
    \\        in_rows[s] = ~0u;
    \\        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    \\    }
    \\    auto load = [&](unsigned k0) {
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 4u; ++s) {
    \\            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
    \\            const unsigned gcol = min(first_o + col, out_dim - 1u);
    \\            wreg[s] = *reinterpret_cast<const uint4 *>(weight + (unsigned long long)gcol * in_dim + k0 + part * 8u);
    \\        }
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * T, k4 = (idx & 15u) * 4u;
    \\            if (Bf16In) {
    \\                const __nv_bfloat16 *input = reinterpret_cast<const __nv_bfloat16 *>(input_v);
    \\                xbreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const uint2 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_uint2(0u, 0u);
    \\            } else {
    \\                const float *input = reinterpret_cast<const float *>(input_v);
    \\                xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
    \\            }
    \\        }
    \\    };
    \\    auto store = [&]() {
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 4u; ++s) {
    \\            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
    \\            const bool live = first_o + col < out_dim;
    \\            *reinterpret_cast<uint4 *>(wt + col * LDW + part * 8u) = live ? wreg[s] : make_uint4(0, 0, 0, 0);
    \\        }
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * T, r = idx >> 4, k4 = (idx & 15u) * 4u;
    \\            if (Bf16In) {
    \\                *reinterpret_cast<uint2 *>(xt + r * LDX + k4) = xbreg[s];
    \\            } else {
    \\                __nv_bfloat162 lo = __floats2bfloat162_rn(xreg[s].x, xreg[s].y), hi = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
    \\                __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
    \\                dst[0] = lo; dst[1] = hi;
    \\            }
    \\        }
    \\    };
    \\    load(0);
    \\    #pragma unroll
    \\    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
    \\        store();
    \\        __syncthreads();
    \\        if (k0 + BK < in_dim) load(k0 + BK);
    \\        #pragma unroll
    \\        for (unsigned kk = 0; kk < BK; kk += 16u) {
    \\            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
    \\            #pragma unroll
    \\            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (wn + j * 16u) * LDW + kk, LDW);
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < 4u; ++i) {
    \\                if (i >= row_frags) break;
    \\                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
    \\                wmma::load_matrix_sync(a, xt + (wm * 64u + i * 16u) * LDX + kk, LDX);
    \\                #pragma unroll
    \\                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < row_frags; ++i) {
    \\        #pragma unroll
    \\        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
    \\        __syncwarp();
    \\        #pragma unroll
    \\        for (unsigned e = lane; e < 512u; e += 32u) {
    \\            const unsigned r = wm * 64u + i * 16u + (e >> 5), c = wn + (e & 31u);
    \\            if (r < rows && first_o + c < out_dim) output[(unsigned long long)routes[start + r] * out_dim + first_o + c] = ct[e];
    \\        }
    \\        __syncwarp();
    \\    }
    \\}
    \\
;

/// The paired gated tile (`GroupedBf16.paired` with `.gated`): a canvas
/// expert's gate and up rows in one 256-thread block over the paired tile's
/// 128 weight rows (64 gate columns, then the same 64 up columns). Warp w
/// takes rows 64 * (w / 4) and columns 16 * (w % 4) of both halves, so every
/// gate and up sum is the paired projection's, product for product in the
/// same K order. The epilogue writes act(gate) * up rounded to BF16, the
/// operand the down projection rounds its F32 input to. The tanh GELU is the
/// decoder activation kernel's (`antfly_decoder_activation_precise_f32` as
/// nvcc contracts it with fused multiply-adds), written in explicit
/// roundings so the outputs keep its bits in this `--fmad=false` image.
pub const cuda_bf16_paired_gated_helpers =
    \\__device__ __forceinline__ float antfly_ex2_approx_ftz_f32(float x) { float y; asm("ex2.approx.ftz.f32 %0, %1;" : "=f"(y) : "f"(x)); return y; }
    \\__device__ __forceinline__ float antfly_rcp_approx_ftz_f32(float x) { float y; asm("rcp.approx.ftz.f32 %0, %1;" : "=f"(y) : "f"(x)); return y; }
    \\__device__ __forceinline__ float antfly_gelu_tanh_contracted_f32(float x) {
    \\    const float half = __fmul_rn(x, 0.5f);
    \\    const float cubic = __fmul_rn(x, __fmul_rn(x, __int_as_float(0x3D372713)));
    \\    const float u = __fmul_rn(__fmaf_rn(x, cubic, x), __int_as_float(0x3F4C422A));
    \\    const float a = fabsf(u);
    \\    const float r = antfly_rcp_approx_ftz_f32(__fadd_rn(antfly_ex2_approx_ftz_f32(__fmul_rn(a, __int_as_float(0x4038AA3B))), 1.0f));
    \\    const float wide = copysignf(a >= __int_as_float(0x41102CB4) ? 1.0f : __fmaf_rn(r, -2.0f, 1.0f), u);
    \\    const float u2 = __fmul_rn(u, u);
    \\    float p = __fmaf_rn(__int_as_float(0x3C80F082), u2, __int_as_float(0xBD563CAE));
    \\    p = __fmaf_rn(p, u2, __int_as_float(0x3E085941));
    \\    p = __fmaf_rn(p, u2, __int_as_float(0xBEAAA9ED));
    \\    p = __fmaf_rn(p, u2, 0.0f);
    \\    const float narrow = __fmaf_rn(p, u, u);
    \\    return __fmul_rn(half, __fadd_rn(a >= __int_as_float(0x3F19999A) ? wide : narrow, 1.0f));
    \\}
    \\__device__ __forceinline__ float antfly_route_activation_contracted(float g, unsigned kind) {
    \\    if (kind == 2u) return g / (1.0f + __expf(-g));
    \\    return antfly_gelu_tanh_contracted_f32(g);
    \\}
    \\__device__ __forceinline__ void antfly_qmm_bf16_tile_paired_gated(const float *input, const __nv_bfloat16 *gate_w, const __nv_bfloat16 *up_w, __nv_bfloat16 *output, unsigned in_dim, unsigned inter,
    \\        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input, unsigned activation) {
    \\    using namespace nvcuda;
    \\    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8, T = 256;
    \\    __shared__ __align__(128) unsigned char smem[128 * LDW * 2 + 128 * LDX * 2];
    \\    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    \\    __nv_bfloat16 *xt = wt + 128 * LDW;
    \\    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    \\    const unsigned wm = warp >> 2, wn = (warp & 3u) * 16u;
    \\    const unsigned my_rows = rows > wm * 64u ? min(64u, rows - wm * 64u) : 0u;
    \\    const unsigned row_frags = (my_rows + 15u) >> 4;
    \\    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    \\    #pragma unroll
    \\    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    \\    // Weights: 64 gate then 64 up rows x 64 k = 1024 uint4, 4 a thread; inputs: 128 rows x 16 float4, 8 a thread.
    \\    uint4 wreg[4];
    \\    float4 xreg[8];
    \\    unsigned in_rows[8];
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8u; ++s) {
    \\        const unsigned idx = tid + s * T, r = idx >> 4;
    \\        in_rows[s] = ~0u;
    \\        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    \\    }
    \\    auto load = [&](unsigned k0) {
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 4u; ++s) {
    \\            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
    \\            const __nv_bfloat16 *w = col < 64u ? gate_w : up_w;
    \\            const unsigned gcol = min(first_o + (col & 63u), inter - 1u);
    \\            wreg[s] = *reinterpret_cast<const uint4 *>(w + (unsigned long long)gcol * in_dim + k0 + part * 8u);
    \\        }
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * T, k4 = (idx & 15u) * 4u;
    \\            xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
    \\        }
    \\    };
    \\    auto store = [&]() {
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 4u; ++s) {
    \\            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
    \\            const bool live = first_o + (col & 63u) < inter;
    \\            *reinterpret_cast<uint4 *>(wt + col * LDW + part * 8u) = live ? wreg[s] : make_uint4(0, 0, 0, 0);
    \\        }
    \\        #pragma unroll
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * T, r = idx >> 4, k4 = (idx & 15u) * 4u;
    \\            __nv_bfloat162 lo = __floats2bfloat162_rn(xreg[s].x, xreg[s].y), hi = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
    \\            __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
    \\            dst[0] = lo; dst[1] = hi;
    \\        }
    \\    };
    \\    load(0);
    \\    #pragma unroll
    \\    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
    \\        store();
    \\        __syncthreads();
    \\        if (k0 + BK < in_dim) load(k0 + BK);
    \\        #pragma unroll
    \\        for (unsigned kk = 0; kk < BK; kk += 16u) {
    \\            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
    \\            #pragma unroll
    \\            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (j * 64u + wn) * LDW + kk, LDW);
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < 4u; ++i) {
    \\                if (i >= row_frags) break;
    \\                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
    \\                wmma::load_matrix_sync(a, xt + (wm * 64u + i * 16u) * LDX + kk, LDX);
    \\                #pragma unroll
    \\                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < row_frags; ++i) {
    \\        #pragma unroll
    \\        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
    \\        __syncwarp();
    \\        #pragma unroll
    \\        for (unsigned e = lane; e < 256u; e += 32u) {
    \\            const unsigned r = wm * 64u + i * 16u + (e >> 4), c = e & 15u;
    \\            const float g = ct[(e >> 4) * 32u + c], u = ct[(e >> 4) * 32u + 16u + c];
    \\            if (r < rows && first_o + wn + c < inter) output[(unsigned long long)routes[start + r] * inter + first_o + wn + c] = __float2bfloat16_rn(__fmul_rn(antfly_route_activation_contracted(g, activation), u));
    \\        }
    \\        __syncwarp();
    \\    }
    \\}
    \\
;

pub const cuda_bf16_staged_helpers =
    \\__device__ __forceinline__ void cp_async16(void *smem, const void *gmem) {
    \\    unsigned s = (unsigned)__cvta_generic_to_shared(smem);
    \\    asm volatile("cp.async.cg.shared.global [%0], [%1], 16;\n" :: "r"(s), "l"(gmem));
    \\}
    \\__device__ __forceinline__ void cp_async_commit() { asm volatile("cp.async.commit_group;\n" ::); }
    \\__device__ __forceinline__ void cp_async_wait1() { asm volatile("cp.async.wait_group 1;\n" ::); }
    \\__device__ __forceinline__ void cp_async_wait0() { asm volatile("cp.async.wait_group 0;\n" ::); }
    \\__device__ __forceinline__ void antfly_qmm_bf16_tile_staged(const float *input, const __nv_bfloat16 *weight, float *output, unsigned in_dim, unsigned out_dim,
    \\        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    \\    using namespace nvcuda;
    \\    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8;
    \\    __shared__ __align__(128) unsigned char smem[2 * 128 * LDW * 2 + 64 * LDX * 2];
    \\    __nv_bfloat16 *wt0 = reinterpret_cast<__nv_bfloat16 *>(smem);
    \\    __nv_bfloat16 *wt1 = wt0 + 128 * LDW;
    \\    __nv_bfloat16 *xt = wt1 + 128 * LDW;
    \\    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    \\    const unsigned wn = warp * 32u;
    \\    const unsigned row_frags = (rows + 15u) >> 4;
    \\    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    \\    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    \\    unsigned in_rows[8];
    \\    for (unsigned s = 0; s < 8u; ++s) {
    \\        const unsigned idx = tid + s * 128u, r = idx >> 4;
    \\        in_rows[s] = ~0u;
    \\        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    \\    }
    \\    auto issue_w = [&](__nv_bfloat16 *wt, unsigned k0) {
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
    \\            const unsigned gcol = min(first_o + col, out_dim - 1u);
    \\            cp_async16(wt + col * LDW + part * 8u, weight + (unsigned long long)gcol * in_dim + k0 + part * 8u);
    \\        }
    \\        cp_async_commit();
    \\    };
    \\    float4 xreg[8];
    \\    auto load_x = [&](unsigned k0) {
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, k4 = (idx & 15u) * 4u;
    \\            xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
    \\        }
    \\    };
    \\    auto store_x = [&]() {
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, r = idx >> 4, k4 = (idx & 15u) * 4u;
    \\            __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
    \\            dst[0] = __floats2bfloat162_rn(xreg[s].x, xreg[s].y); dst[1] = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
    \\        }
    \\    };
    \\    issue_w(wt0, 0);
    \\    load_x(0);
    \\    unsigned stage = 0;
    \\    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
    \\        __nv_bfloat16 *wt = stage ? wt1 : wt0;
    \\        const bool more = k0 + BK < in_dim;
    \\        if (more) issue_w(stage ? wt0 : wt1, k0 + BK);
    \\        store_x();
    \\        if (more) cp_async_wait1(); else cp_async_wait0();
    \\        __syncthreads();
    \\        if (more) load_x(k0 + BK);
    \\        for (unsigned kk = 0; kk < BK; kk += 16u) {
    \\            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
    \\            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (wn + j * 16u) * LDW + kk, LDW);
    \\            for (unsigned i = 0; i < 4u; ++i) {
    \\                if (i >= row_frags) break;
    \\                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
    \\                wmma::load_matrix_sync(a, xt + (i * 16u) * LDX + kk, LDX);
    \\                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
    \\            }
    \\        }
    \\        __syncthreads();
    \\        stage ^= 1u;
    \\    }
    \\    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    \\    for (unsigned i = 0; i < row_frags; ++i) {
    \\        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
    \\        __syncwarp();
    \\        for (unsigned e = lane; e < 512u; e += 32u) {
    \\            const unsigned r = i * 16u + (e >> 5), c = wn + (e & 31u);
    \\            if (r < rows && first_o + c < out_dim) output[(unsigned long long)routes[start + r] * out_dim + first_o + c] = ct[e];
    \\        }
    \\        __syncwarp();
    \\    }
    \\}
    \\
;

pub const cuda_bf16_fused_helpers =
    \\__device__ __forceinline__ float antfly_route_activation(float g, unsigned kind) {
    \\    if (kind == 2u) return g / (1.0f + __expf(-g));
    \\    const float c = 0.7978845608028654f;
    \\    return 0.5f * g * (1.0f + tanhf(c * (g + 0.044715f * g * g * g)));
    \\}
    \\// 64-row tile over two 64-column weight blocks, staged by cp.async in two
    \\// stages; input rows F32 or BF16. Gated: the same columns of the gate and
    \\// the up matrix, written as act(gate) * up. Otherwise 128 adjacent
    \\// columns of one matrix, written as route_weight * row. BF16 route rows.
    \\template <bool Gated, bool Bf16In>
    \\__device__ __forceinline__ void antfly_qmm_bf16_fused_tile(const void *input_v, const __nv_bfloat16 *w0, const __nv_bfloat16 *w1, __nv_bfloat16 *output,
    \\        const float *route_weights, unsigned activation, unsigned in_dim, unsigned out_dim,
    \\        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    \\    using namespace nvcuda;
    \\    constexpr unsigned BK = 64, BN = 64, LDW = BK + 8, LDX = BK + 8;
    \\    constexpr int MATS = 2;
    \\    __shared__ __align__(128) unsigned char smem[2 * MATS * BN * LDW * 2 + 64 * LDX * 2];
    \\    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    \\    __nv_bfloat16 *xt = wt + 2 * MATS * BN * LDW;
    \\    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    \\    const unsigned wn = warp * 16u;
    \\    const unsigned row_frags = (rows + 15u) >> 4;
    \\    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[MATS][4];
    \\    for (int m = 0; m < MATS; ++m) for (int i = 0; i < 4; ++i) wmma::fill_fragment(acc[m][i], 0.0f);
    \\    unsigned in_rows[8];
    \\    for (unsigned s = 0; s < 8u; ++s) {
    \\        const unsigned idx = tid + s * 128u, r = idx >> 4;
    \\        in_rows[s] = ~0u;
    \\        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    \\    }
    \\    auto issue_w = [&](unsigned stage, unsigned k0) {
    \\        for (int m = 0; m < MATS; ++m) {
    \\            const __nv_bfloat16 *w = Gated && m == 1 ? w1 : w0;
    \\            const unsigned base = first_o + (Gated ? 0u : (unsigned)m * BN);
    \\            __nv_bfloat16 *dst = wt + (stage * MATS + m) * BN * LDW;
    \\            for (unsigned s = 0; s < 4u; ++s) {
    \\                const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
    \\                const unsigned gcol = min(base + col, out_dim - 1u);
    \\                cp_async16(dst + col * LDW + part * 8u, w + (unsigned long long)gcol * in_dim + k0 + part * 8u);
    \\            }
    \\        }
    \\        cp_async_commit();
    \\    };
    \\    float4 xf[8];
    \\    uint2 xb[8];
    \\    auto load_x = [&](unsigned k0) {
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, k4 = (idx & 15u) * 4u;
    \\            if (Bf16In) {
    \\                const __nv_bfloat16 *in = reinterpret_cast<const __nv_bfloat16 *>(input_v);
    \\                xb[s] = in_rows[s] != ~0u ? *reinterpret_cast<const uint2 *>(in + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_uint2(0u, 0u);
    \\            } else {
    \\                const float *in = reinterpret_cast<const float *>(input_v);
    \\                xf[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(in + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
    \\            }
    \\        }
    \\    };
    \\    auto store_x = [&]() {
    \\        for (unsigned s = 0; s < 8u; ++s) {
    \\            const unsigned idx = tid + s * 128u, r = idx >> 4, k4 = (idx & 15u) * 4u;
    \\            if (Bf16In) {
    \\                *reinterpret_cast<uint2 *>(xt + r * LDX + k4) = xb[s];
    \\            } else {
    \\                __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
    \\                dst[0] = __floats2bfloat162_rn(xf[s].x, xf[s].y); dst[1] = __floats2bfloat162_rn(xf[s].z, xf[s].w);
    \\            }
    \\        }
    \\    };
    \\    issue_w(0, 0);
    \\    load_x(0);
    \\    unsigned stage = 0;
    \\    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
    \\        const bool more = k0 + BK < in_dim;
    \\        if (more) issue_w(stage ^ 1u, k0 + BK);
    \\        store_x();
    \\        if (more) cp_async_wait1(); else cp_async_wait0();
    \\        __syncthreads();
    \\        if (more) load_x(k0 + BK);
    \\        for (unsigned kk = 0; kk < BK; kk += 16u) {
    \\            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[MATS];
    \\            for (int m = 0; m < MATS; ++m) wmma::load_matrix_sync(b[m], wt + (stage * MATS + m) * BN * LDW + wn * LDW + kk, LDW);
    \\            for (unsigned i = 0; i < 4u; ++i) {
    \\                if (i >= row_frags) break;
    \\                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
    \\                wmma::load_matrix_sync(a, xt + (i * 16u) * LDX + kk, LDX);
    \\                for (int m = 0; m < MATS; ++m) wmma::mma_sync(acc[m][i], a, b[m], acc[m][i]);
    \\            }
    \\        }
    \\        __syncthreads();
    \\        stage ^= 1u;
    \\    }
    \\    float *ct = reinterpret_cast<float *>(smem) + warp * (MATS * 16 * 16);
    \\    for (unsigned i = 0; i < row_frags; ++i) {
    \\        for (int m = 0; m < MATS; ++m) wmma::store_matrix_sync(ct + m * 256, acc[m][i], 16, wmma::mem_row_major);
    \\        __syncwarp();
    \\        for (unsigned e = lane; e < 256u; e += 32u) {
    \\            const unsigned r = i * 16u + (e >> 4), c = wn + (e & 15u);
    \\            if (r >= rows) continue;
    \\            const unsigned route = routes[start + r];
    \\            if (Gated) {
    \\                if (first_o + c < out_dim) output[(unsigned long long)route * out_dim + first_o + c] = __float2bfloat16_rn(antfly_route_activation(ct[e], activation) * ct[256 + e]);
    \\            } else {
    \\                const float weight = route_weights[route];
    \\                for (int m = 0; m < MATS; ++m) {
    \\                    const unsigned col = first_o + (unsigned)m * BN + c;
    \\                    if (col < out_dim) output[(unsigned long long)route * out_dim + col] = __float2bfloat16_rn(ct[m * 256 + e] * weight);
    \\                }
    \\            }
    \\        }
    \\        __syncwarp();
    \\    }
    \\}
    \\
;

pub fn renderCudaGroupedBf16Entry(comptime desc: GroupedBf16) []const u8 {
    switch (desc.kind) {
        .projection => {},
        .gated => if (desc.paired) return fmt(
            \\extern "C" __global__ void {0s}(const float *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned inter, unsigned activation, unsigned routes_per_input) {{
            \\    const unsigned n = tile_count[0], y = blockIdx.y;
            \\    if (y >= n || blockIdx.x * 64u >= inter || in_dim % 64u != 0u) return;
            \\    const uint4 tile = tiles[y];
            \\    unsigned lo = 0u, hi = y;
            \\    while (lo < hi) {{ const unsigned mid = (lo + hi) >> 1; if (tiles[mid].x < tile.x) lo = mid + 1u; else hi = mid; }}
            \\    if (((y - lo) & 1u) != 0u) return;
            \\    unsigned rows = tile.z;
            \\    if (y + 1u < n) {{ const uint4 next = tiles[y + 1u]; if (next.x == tile.x && next.y == tile.y + tile.z && tile.z == 64u) rows += next.z; }}
            \\    const __nv_bfloat16 *gate = weight + (unsigned long long)tile.x * 2u * inter * in_dim;
            \\    antfly_qmm_bf16_tile_paired_gated(input, gate, gate + (unsigned long long)inter * in_dim, output, in_dim, inter, blockIdx.x * 64u, rows, routes, tile.y, routes_per_input, activation);
            \\}}
            \\
        , .{desc.name}) else return fmt(
            \\extern "C" __global__ void {0s}(const float *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned inter, unsigned activation, unsigned routes_per_input) {{
            \\    if (blockIdx.y >= tile_count[0] || blockIdx.x * 64u >= inter || in_dim % 64u != 0u) return;
            \\    const uint4 tile = tiles[blockIdx.y];
            \\    const __nv_bfloat16 *gate = weight + (unsigned long long)tile.x * 2u * inter * in_dim;
            \\    antfly_qmm_bf16_fused_tile<true, false>(input, gate, gate + (unsigned long long)inter * in_dim, output, nullptr, activation, in_dim, inter, blockIdx.x * 64u, tile.z, routes, tile.y, routes_per_input);
            \\}}
            \\
        , .{desc.name}),
        .weighted => return fmt(
            \\extern "C" __global__ void {0s}(const __nv_bfloat16 *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, const float *route_weights, unsigned in_dim, unsigned out_dim) {{
            \\    if (blockIdx.y >= tile_count[0] || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
            \\    const uint4 tile = tiles[blockIdx.y];
            \\    const __nv_bfloat16 *w = weight + (unsigned long long)tile.x * out_dim * in_dim;
            \\    antfly_qmm_bf16_fused_tile<false, true>(input, w, nullptr, output, route_weights, 0u, in_dim, out_dim, blockIdx.x * 128u, tile.z, routes, tile.y, 0u);
            \\}}
            \\
        , .{desc.name}),
        .route_sum => return fmt(
            \\extern "C" __global__ void {0s}(const __nv_bfloat16 *rows, float *output, unsigned tokens, unsigned top_k, unsigned width) {{
            \\    const unsigned long long i = (unsigned long long)blockIdx.x * blockDim.x + threadIdx.x;
            \\    if (i >= (unsigned long long)tokens * width) return;
            \\    const unsigned t = (unsigned)(i / width), c = (unsigned)(i % width);
            \\    float sum = 0.0f;
            \\    for (unsigned k = 0; k < top_k; ++k) sum += __bfloat162float(rows[((unsigned long long)t * top_k + k) * width + c]);
            \\    output[i] = sum;
            \\}}
            \\
        , .{desc.name}),
    }
    if (desc.paired) return fmt(
        \\extern "C" __global__ void {0s}(const {1s} *input, const __nv_bfloat16 *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {{
        \\    const unsigned n = tile_count[0], y = blockIdx.y;
        \\    if (y >= n || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
        \\    const uint4 tile = tiles[y];
        \\    // The expert's first tile (the list is in ascending expert order): odd tiles of an expert are their pair's second half.
        \\    unsigned lo = 0u, hi = y;
        \\    while (lo < hi) {{ const unsigned mid = (lo + hi) >> 1; if (tiles[mid].x < tile.x) lo = mid + 1u; else hi = mid; }}
        \\    if (((y - lo) & 1u) != 0u) return;
        \\    unsigned rows = tile.z;
        \\    if (y + 1u < n) {{ const uint4 next = tiles[y + 1u]; if (next.x == tile.x && next.y == tile.y + tile.z && tile.z == 64u) rows += next.z; }}
        \\    const __nv_bfloat16 *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * in_dim;
        \\    antfly_qmm_bf16_tile_paired<{2s}>(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 128u, rows, routes, tile.y, routes_per_input);
        \\}}
        \\
    , .{ desc.name, if (desc.bf16_input) "__nv_bfloat16" else "float", if (desc.bf16_input) "true" else "false" });
    const tile = if (desc.staged) "antfly_qmm_bf16_tile_staged" else "antfly_qmm_bf16_tile";
    return fmt(
        \\extern "C" __global__ void {0s}(const float *input, const __nv_bfloat16 *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {{
        \\    if (blockIdx.y >= tile_count[0] || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
        \\    const uint4 tile = tiles[blockIdx.y];
        \\    const __nv_bfloat16 *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * in_dim;
        \\    {1s}(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 128u, tile.z, routes, tile.y, routes_per_input);
        \\}}
        \\
    , .{ desc.name, tile });
}

/// Standalone CUDA source of the BF16 grouped entries.
pub fn renderCudaGroupedBf16Source(comptime descs: []const GroupedBf16) []const u8 {
    comptime {
        var out: []const u8 = cuda_bf16_helpers ++ cuda_bf16_paired_helpers ++ cuda_bf16_paired_gated_helpers ++ cuda_bf16_staged_helpers ++ cuda_bf16_fused_helpers;
        for (descs) |d| out = out ++ renderCudaGroupedBf16Entry(d);
        return out;
    }
}

/// Expert grouping for the grouped form (`route_group` kernels rendered with
/// it): count routes per expert, lay out each expert's tiles of up to
/// `p.tile_rows` rows, and scatter route indices into expert order. The
/// layout kernel also writes an indirect-dispatch triple (`tile_count[1..3]`,
/// contiguous so it can be bound directly as
/// `dispatchThreadgroupsWithIndirectBuffer`'s argument) sized to the tiles
/// it actually built, `grid_x` by `n` by one, so the grouped product
/// kernel's grid need not cover `max_tiles`' worst case: real routing is
/// usually far sparser than one route per expert per tile, so most of that
/// worst case would otherwise dispatch threadgroups that do no work beyond
/// an immediate bounds-check return.
///
/// `tile_rows` is a runtime property, not a literal, so one host launcher
/// can route sparse calls (few routes per expert) to a product kernel built
/// for a smaller tile instead of always paying for `max_group_tile_rows`'
/// worth of mostly-padding simdgroup-matrix work; see
/// `routeGroupTileRowsFor` for how a caller should choose it from its own
/// `routes`/`experts` counts (generated, not a model name).
pub const grouping =
    \\struct antfly_route_group_params { uint routes, experts, max_tiles, grid_x, tile_rows; };
    \\kernel void antfly_route_group_count(device const uint *ids [[buffer(0)]], device atomic_uint *counts [[buffer(1)]], constant antfly_route_group_params &p [[buffer(2)]], uint r [[thread_position_in_grid]]) {
    \\    if (r < p.routes && ids[r] < p.experts) atomic_fetch_add_explicit(&counts[ids[r]], 1u, memory_order_relaxed);
    \\}
    \\// One thread: offsets, cursors, the tile list (expert, start, rows) and
    \\// the indirect dispatch triple for the product kernel's real tile count.
    \\kernel void antfly_route_group_layout(device uint *counts [[buffer(0)]], device uint *cursors [[buffer(1)]], device uint4 *tiles [[buffer(2)]], device uint *tile_count [[buffer(3)]], constant antfly_route_group_params &p [[buffer(4)]], uint t [[thread_position_in_grid]]) {
    \\    if (t != 0u) return;
    \\    uint offset = 0u, n = 0u;
    \\    for (uint e = 0u; e < p.experts; ++e) {
    \\        const uint c = counts[e];
    \\        cursors[e] = offset;
    \\        for (uint s = 0u; s < c && n < p.max_tiles; s += p.tile_rows) tiles[n++] = uint4(e, offset + s, min(p.tile_rows, c - s), 0u);
    \\        offset += c;
    \\        counts[e] = 0u;
    \\    }
    \\    tile_count[0] = n;
    \\    tile_count[1] = p.grid_x;
    \\    tile_count[2] = n;
    \\    tile_count[3] = 1u;
    \\}
    \\kernel void antfly_route_group_scatter(device const uint *ids [[buffer(0)]], device atomic_uint *cursors [[buffer(1)]], device uint *routes [[buffer(2)]], constant antfly_route_group_params &p [[buffer(3)]], uint r [[thread_position_in_grid]]) {
    \\    if (r < p.routes && ids[r] < p.experts) routes[atomic_fetch_add_explicit(&cursors[ids[r]], 1u, memory_order_relaxed)] = r;
    \\}
    \\
;

/// The largest tile row count any registered product kernel supports
/// (`routeDirectoryMetalSource`-style descriptions are free to add smaller
/// ones; this caps `maxTiles`' worst case and the tile list's row-capacity
/// field, not any one kernel's actual tile size).
pub const max_group_tile_rows = 64;

/// A call with this few routes per expert (on average, across all experts,
/// not just the ones actually used) is sparse enough that even a 32-row
/// product kernel tile is mostly padding past that point; below it, pick
/// the smaller tile. Measured on Qwen4 prefill (512-row chunk, 256 experts,
/// top-k 16): 4096 routes / 256 experts = 16, actual mean routes per used
/// expert 25.76 of a 64-row tile (36% full) -- well under this threshold.
pub const narrow_tile_threshold_routes_per_expert = 32;

/// Tile rows a host launcher should request for the given call shape,
/// generated so no caller needs to special-case a model to get the right
/// pick. `narrow_tile_rows` is the smaller tile size the caller has a
/// product kernel for (32 where only a 32-row variant of a format is
/// registered); callers without one should just pass `max_group_tile_rows`
/// for both arguments to always get the wide tile.
pub fn routeGroupTileRowsFor(routes: usize, experts: usize, narrow_tile_rows: usize) usize {
    if (experts == 0) return max_group_tile_rows;
    return if (routes <= experts * narrow_tile_threshold_routes_per_expert) narrow_tile_rows else max_group_tile_rows;
}

/// Tiles a grouped launch must cover: every expert's partial tile, at the
/// given tile row count (the worst case, one route past a boundary per
/// expert, is largest at `max_group_tile_rows`; a caller dispatching at a
/// smaller `tile_rows` needs this recomputed for that size).
pub fn maxTiles(routes: usize, experts: usize, tile_rows: usize) usize {
    return routes / tile_rows + @min(routes, experts);
}

/// Host launchers size the tile list (at the widest tile rows any call
/// might request) and compute each call's own tile_rows and max_tiles from
/// this. `ANTFLY_ROUTE_GROUP_TILE_ROWS_FOR` mirrors `routeGroupTileRowsFor`
/// above exactly; keep them in sync.
pub const grouping_contract_header = std.fmt.comptimePrint(
    "#define ANTFLY_ROUTE_GROUP_MAX_GROUP_TILE_ROWS {d}u\n" ++
        "#define ANTFLY_ROUTE_GROUP_NARROW_THRESHOLD {d}u\n" ++
        "#define ANTFLY_ROUTE_GROUP_TILE_ROWS_FOR(routes, experts, narrow_tile_rows) ((experts) == 0u ? ANTFLY_ROUTE_GROUP_MAX_GROUP_TILE_ROWS : ((routes) <= (experts) * ANTFLY_ROUTE_GROUP_NARROW_THRESHOLD ? (narrow_tile_rows) : ANTFLY_ROUTE_GROUP_MAX_GROUP_TILE_ROWS))\n" ++
        "#define ANTFLY_ROUTE_GROUP_MAX_TILES(routes, experts, tile_rows) ((routes) / (tile_rows) + ((routes) < (experts) ? (routes) : (experts)))\n",
    .{ max_group_tile_rows, narrow_tile_threshold_routes_per_expert },
);

/// A stable, first-use-ordered expert grouping directory for Metal: unlike
/// `grouping` above (ascending expert index; scatter order within an expert
/// is not stable), this form ranks each route within its expert in the
/// order experts are first selected across all routes, and is stable
/// within an expert (original route order). A downstream combine whose
/// floating-point summation order follows directory order (for example, a
/// per-token weighted sum over several selected experts) depends on this
/// form; `grouping` is sufficient, and faster to build, when the combine
/// addresses each route's own output independently of directory order.
///
/// `experts` doubles as `index_expert_routes`'s per-block route-chunk size
/// (one thread per route and, in the same kernel, the same threads reused
/// one-per-expert for the histogram writeback), so it must be a multiple
/// of 32 (one SIMD group per 32 lanes). The histogram word's 8-bit
/// count/8-bit-or-more first-lane-rank packing is a fixed scheme assuming
/// `experts <= 256`, true for every registered caller, so it stays a
/// literal rather than a property. The eight-route sort network in
/// `prepare_eight_route_scatter` is a fixed top-8 shape, left as literal
/// source until a caller needs another top-k width.
pub const RouteDirectoryConfig = struct {
    experts: usize,
    input_width: usize,
    short_limit: usize = 8,
};

fn decimal(comptime n: usize) []const u8 {
    return std.fmt.comptimePrint("{d}", .{n});
}

pub fn routeDirectoryMetalSource(comptime cfg: RouteDirectoryConfig) []const u8 {
    comptime {
        if (cfg.experts == 0 or cfg.experts % 32 != 0)
            @compileError("routeDirectoryMetalSource: experts must be a positive multiple of 32");
        const groups = cfg.experts / 32;
        const e = decimal(cfg.experts);
        const g = decimal(groups);
        const w = decimal(cfg.input_width);
        const sl = decimal(cfg.short_limit);

        const index_expert_routes =
            \\struct RouteShape { uint rows, experts, top_k, tile_rows; };
            \\struct ExpertRun { uint start, count, tile_start, tiles; };
            \\
            \\// Each route block writes its expert histogram and each route's stable local
            \\// rank. SIMD-group-local counters avoid contention across the threadgroup.
            \\kernel void index_expert_routes(device const uint *ids [[buffer(0)]],
            \\                                device uint *ranks [[buffer(1)]],
            \\                                device uint *histogram [[buffer(2)]],
            \\                                constant RouteShape &s [[buffer(3)]],
            \\                                uint block [[threadgroup_position_in_grid]],
            \\                                uint tid [[thread_index_in_threadgroup]],
            \\                                uint lane [[thread_index_in_simdgroup]],
            \\                                uint simd [[simdgroup_index_in_threadgroup]]) {
            \\    // The validated shape has 128 experts, four 32-lane SIMD groups per block.
        ++ "\n    threadgroup atomic_uint counts[" ++ g ++ "][" ++ e ++ "];\n" ++
            "    threadgroup atomic_uint first_lane[" ++ e ++ "];\n" ++
            "    atomic_store_explicit(&first_lane[tid], " ++ e ++ "u, memory_order_relaxed);\n" ++
            "    for (uint group = 0; group < " ++ g ++ "; ++group) atomic_store_explicit(&counts[group][tid], 0u, memory_order_relaxed);\n" ++
            \\    threadgroup_barrier(mem_flags::mem_threadgroup);
        ++ "\n    const uint route = block * " ++ e ++ "u + tid;\n" ++
            "    const uint id = route < s.rows * s.top_k ? ids[route] : " ++ e ++ "u;\n" ++
            "    if (id < " ++ e ++ "u) {\n" ++
            \\        atomic_fetch_add_explicit(&counts[simd][id], 1u, memory_order_relaxed);
            \\        atomic_fetch_min_explicit(&first_lane[id], tid, memory_order_relaxed);
            \\    }
            \\    uint before = 0;
            \\    for (ushort j = 0; j < 32; ++j) {
            \\        const uint peer = simd_shuffle(id, j);
            \\        before += uint(j < lane && peer == id);
            \\    }
            \\    threadgroup_barrier(mem_flags::mem_threadgroup);
        ++ "\n    if (id < " ++ e ++ "u) {\n" ++
            \\        for (uint prior = 0; prior < simd; ++prior) before += atomic_load_explicit(&counts[prior][id], memory_order_relaxed);
            \\        ranks[route] = before;
            \\    }
            \\    uint count = 0;
        ++ "\n    for (uint group = 0; group < " ++ g ++ "; ++group) count += atomic_load_explicit(&counts[group][tid], memory_order_relaxed);\n" ++
            "    histogram[block * " ++ e ++ "u + tid] = count | (atomic_load_explicit(&first_lane[tid], memory_order_relaxed) << 8);\n" ++
            \\}
            \\
        ;

        const compact_expert_runs =
            \\// A lane owns one expert. The request runtime visits active experts in order
            \\// of first selection. Keep that order through projection and scatter-add.
            \\kernel void compact_expert_runs(device uint *histogram [[buffer(0)]],
            \\                                device ExpertRun *runs [[buffer(1)]],
            \\                                device uint2 *tiles [[buffer(2)]],
            \\                                constant RouteShape &s [[buffer(3)]],
            \\                                uint expert [[thread_index_in_threadgroup]]) {
        ++ "\n    const uint blocks = (s.rows * s.top_k + " ++ decimal(cfg.experts - 1) ++ "u) / " ++ e ++ "u;\n" ++
            \\    uint count = 0;
            \\    uint first = s.rows * s.top_k + expert;
            \\    for (uint block = 0; block < blocks; ++block) {
        ++ "\n        const uint ix = block * " ++ e ++ "u + expert;\n" ++
            \\        const uint entry = histogram[ix];
            \\        const uint n = entry & 255u;
        ++ "\n        if (n && !count) first = block * " ++ e ++ "u + (entry >> 8);\n" ++
            \\        histogram[ix] = count;
            \\        count += n;
            \\    }
            \\#if defined(ANTFLY_TILED_SHORT_EXPERT_RUNS)
            \\    constexpr uint short_limit = 0;
            \\#else
        ++ "\n    constexpr uint short_limit = " ++ sl ++ ";\n" ++
            \\#endif
            \\    const uint nt = count > short_limit ? (count + s.tile_rows - 1) / s.tile_rows : 0;
        ++ "\n    threadgroup uint3 contributions[" ++ e ++ "];\n" ++
            \\    contributions[expert] = uint3(first, count, nt);
            \\    threadgroup_barrier(mem_flags::mem_threadgroup);
            \\    uint start = 0, tile = 0;
        ++ "\n    for (uint other = 0; other < " ++ e ++ "; ++other) {\n" ++
            \\        uint3 peer = contributions[other];
            \\        if (peer.x < first) { start += peer.y; tile += peer.z; }
            \\    }
            \\    runs[expert] = {start, count, tile, nt};
            \\    for (uint t = 0; t < nt; ++t) tiles[tile+t] = uint2(expert, t*s.tile_rows);
            \\}
            \\
        ;

        const scatter_sorted_routes =
            \\kernel void scatter_sorted_routes(device const uint *ids [[buffer(0)]],
            \\                                  device const uint *ranks [[buffer(1)]],
            \\                                  device const uint *offsets [[buffer(2)]],
            \\                                  device const ExpertRun *runs [[buffer(3)]],
            \\                                  device uint *forward [[buffer(4)]],
            \\                                  device uint *inverse [[buffer(5)]],
            \\                                  constant RouteShape &s [[buffer(6)]],
            \\                                  uint route [[thread_position_in_grid]]) {
            \\    if (route >= s.rows * s.top_k) return;
            \\    const uint expert = ids[route];
        ++ "\n    const uint sorted = runs[expert].start + offsets[(route/" ++ e ++ "u)*" ++ e ++ "u + expert] + ranks[route];\n" ++
            \\    forward[sorted] = route; inverse[route] = sorted;
            \\}
            \\
            \\// Consume the stable order with the actual Gemma 4 A4B FP32 input row width.
            \\kernel void gather_expert_inputs(device const uint *forward [[buffer(0)]],
            \\                                 device const uint4 *input [[buffer(1)]],
            \\                                 device uint4 *packed [[buffer(2)]],
            \\                                 constant RouteShape &s [[buffer(3)]],
            \\                                 uint gid [[thread_position_in_grid]]) {
        ++ "\n    const uint width4 = " ++ w ++ "u / 4u;\n" ++
            \\    if (gid >= s.rows*s.top_k*width4) return;
            \\    const uint route = forward[gid/width4];
            \\    packed[gid] = input[(route/s.top_k)*width4 + gid%width4];
            \\}
            \\
        ;

        const publish_q4_projection_directory =
            \\// Publish the packed eight-word plane ABI used by q4_0_f32_grouped_projection_32x64.
            \\// The x/y/z indirect grid is written by the last nonempty run in first-use order.
            \\inline bool has_q4_half_tile_tail(ExpertRun run) {
            \\    const uint remainder = run.count % 32u;
            \\    return run.tiles != 0 && remainder != 0 && remainder <= 16u;
            \\}
            \\
            \\template<bool SplitTails> inline void publish_q4_projection_directory(device const ExpertRun *runs,
            \\                                          device uint *planes,
            \\                                          device uint2 *projection_tiles,
            \\                                          device uint *grid,
            \\                                          device uint2 *short_rows,
            \\                                          constant uint4 &shape,
            \\                                          device uint *down_planes,
            \\                                          device uint *down_grid,
            \\                                          device uint2 *tail_tiles, device uint *tail_grid, uint expert) {
            \\    const ExpertRun run = runs[expert];
            \\    device uint *plane = planes + 8u * expert;
            \\    plane[0] = run.count;
            \\    plane[1] = run.count ? shape.x : 0;
            \\    plane[2] = run.count ? shape.y : 0;
            \\    plane[3] = plane[1] / 32u;
            \\    plane[4] = plane[5] = 0;
            \\    plane[6] = run.count ? run.start : 0;
            \\    plane[7] = run.count ? expert : 0;
            \\    device uint *down = down_planes + 8u * expert;
            \\    down[0] = plane[0];
            \\    down[1] = plane[2];
            \\    down[2] = plane[1];
            \\    down[3] = plane[2] / 32u;
            \\    down[4] = down[5] = 0;
            \\    down[6] = plane[6];
            \\    down[7] = plane[7];
            \\    const bool tail = SplitTails && has_q4_half_tile_tail(run);
            \\    uint preceding_tails = 0;
            \\    if constexpr (SplitTails) {
            \\        if (run.count == 0) return;
        ++ "\n        for (uint i = 0; i < " ++ e ++ "; ++i) {\n" ++
            \\            const ExpertRun other = runs[i];
            \\            if (other.start < run.start && has_q4_half_tile_tail(other)) ++preceding_tails;
            \\        }
            \\        // Both grids visit the same disjoint row spans as the original 32-row
            \\        // directory. A tail tile index is expressed in units of 16 rows.
            \\        if (tail) tail_tiles[preceding_tails] = uint2(expert, 2u * (run.tiles - 1u));
            \\    }
            \\    for (uint i = 0; i < run.tiles - uint(tail); ++i)
            \\        projection_tiles[run.tile_start - preceding_tails + i] = uint2(expert, i);
            \\    const bool last = run.count && run.start + run.count == shape.z;
            \\    const bool use_short = run.count && run.tiles == 0;
            \\    uint short_start = 0;
            \\    if (last || use_short) {
        ++ "\n        for (uint i = 0; i < " ++ e ++ "; ++i) {\n" ++
            \\            const ExpertRun other = runs[i];
            \\            if (other.tiles == 0 && other.start < run.start) short_start += other.count;
            \\        }
            \\        if (use_short) {
            \\            for (uint row = 0; row < run.count; ++row)
            \\                short_rows[short_start + row] = uint2(run.start + row, expert);
            \\        }
            \\    }
            \\    if (last) {
            \\        grid[3] = shape.y / 8u;
            \\        grid[4] = short_start + (use_short ? run.count : 0);
            \\        grid[5] = 1;
            \\        grid[0] = shape.y / 64u;
            \\        const uint tails = preceding_tails + uint(tail);
            \\        grid[1] = run.tile_start + run.tiles - tails;
            \\        grid[2] = 1;
            \\        if constexpr (SplitTails) {
            \\            tail_grid[0] = shape.y / 64u;
            \\            tail_grid[1] = tails;
            \\            tail_grid[2] = 1;
            \\            tail_grid[3] = shape.x / 64u;
            \\            tail_grid[4] = tails;
            \\            tail_grid[5] = 1;
            \\        }
            \\        down_grid[0] = shape.x / 64u;
            \\        down_grid[1] = grid[1];
            \\        down_grid[2] = 1;
            \\        down_grid[3] = shape.x / 8u;
            \\        down_grid[4] = grid[4];
            \\        down_grid[5] = 1;
            \\    }
            \\}
            \\
            \\kernel void write_q4_projection_directory(device const ExpertRun *runs [[buffer(0)]],
            \\                                          device uint *planes [[buffer(1)]],
            \\                                          device uint2 *projection_tiles [[buffer(2)]],
            \\                                          device uint *grid [[buffer(3)]],
            \\                                          device uint2 *short_rows [[buffer(4)]],
            \\                                          constant uint4 &shape [[buffer(5)]],
            \\                                          device uint *down_planes [[buffer(6)]],
            \\                                          device uint *down_grid [[buffer(7)]],
            \\                                          uint expert [[thread_position_in_grid]]) {
            \\    publish_q4_projection_directory<false>(runs, planes, projection_tiles, grid, short_rows, shape, down_planes, down_grid, nullptr, nullptr, expert);
            \\}
            \\
            \\kernel void write_q4_split_tail_projection_directory(device const ExpertRun *runs [[buffer(0)]],
            \\                                          device uint *planes [[buffer(1)]],
            \\                                          device uint2 *projection_tiles [[buffer(2)]],
            \\                                          device uint *grid [[buffer(3)]],
            \\                                          device uint2 *short_rows [[buffer(4)]],
            \\                                          constant uint4 &shape [[buffer(5)]],
            \\                                          device uint *down_planes [[buffer(6)]],
            \\                                          device uint *down_grid [[buffer(7)]],
            \\                                          device uint2 *tail_tiles [[buffer(8)]],
            \\                                          device uint *tail_grid [[buffer(9)]],
            \\                                          uint expert [[thread_position_in_grid]]) {
            \\    publish_q4_projection_directory<true>(runs, planes, projection_tiles, grid, short_rows, shape, down_planes, down_grid, tail_tiles, tail_grid, expert);
            \\}
            \\
            \\kernel void gather_projection_rows(device const uint *forward [[buffer(0)]],
            \\                                   device const uint4 *input [[buffer(1)]],
            \\                                   device uint4 *packed [[buffer(2)]],
            \\                                   constant uint4 &shape [[buffer(3)]],
            \\                                   uint gid [[thread_position_in_grid]]) {
            \\    const uint width = shape.x / 4u;
            \\    if (gid >= shape.z * width) return;
            \\    const uint source = forward[gid / width] / shape.w;
            \\    packed[gid] = input[source * width + gid % width];
            \\}
            \\
        ;

        const prepare_eight_route_scatter =
            \\// In the runtime the scatter table is built by walking the grouped projections
            \\// in increasing row order. Sorting each token's eight inverse positions gives
            \\// that same addition order, including when expert IDs are non-monotonic.
            \\kernel void prepare_eight_route_scatter(device const uint *inverse [[buffer(0)]],
            \\                                        device const uint *ids [[buffer(1)]],
            \\                                        device const float *weights [[buffer(2)]],
            \\                                        device const float *expert_scales [[buffer(3)]],
            \\                                        device uint *table [[buffer(4)]],
            \\                                        device float *grouped_weights [[buffer(5)]],
            \\                                        constant uint &rows [[buffer(6)]],
            \\                                        uint row [[thread_position_in_grid]]) {
            \\    if (row >= rows) return;
            \\    uint sorted[8];
            \\    for (uint k = 0; k < 8; ++k) {
            \\        uint slot = 8 * row + k;
            \\        uint position = inverse[slot];
            \\        grouped_weights[position] = weights[slot] * expert_scales[ids[slot]];
            \\        uint i = k;
            \\        while (i && sorted[i - 1] > position) {
            \\            sorted[i] = sorted[i - 1];
            \\            --i;
            \\        }
            \\        sorted[i] = position;
            \\    }
            \\    table[row] = 8 * row;
            \\    if (row + 1 == rows) table[rows] = 8 * rows;
            \\    for (uint k = 0; k < 8; ++k) table[rows + 1 + 8 * row + k] = sorted[k];
            \\}
            \\
        ;

        return index_expert_routes ++ "\n" ++ compact_expert_runs ++ "\n" ++ scatter_sorted_routes ++ "\n" ++
            publish_q4_projection_directory ++ "\n" ++ prepare_eight_route_scatter;
    }
}

test "BF16 grouped CUDA source names its entry and stages BF16 tiles" {
    const source = comptime renderCudaGroupedBf16Source(&.{.{ .name = "antfly_bf16_grouped_mm" }});
    try std.testing.expect(std.mem.indexOf(u8, source, "extern \"C\" __global__ void antfly_bf16_grouped_mm(") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "__nv_bfloat16, wmma::col_major") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "__floats2bfloat162_rn(xreg[s].x, xreg[s].y)") != null);
}

test "BF16 grouped CUDA source renders the paired canvas entry" {
    const source = comptime renderCudaGroupedBf16Source(&.{.{ .name = "p", .paired = true }});
    try std.testing.expect(std.mem.indexOf(u8, source, "extern \"C\" __global__ void p(const float *input") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_bf16_tile_paired<false>(input, expert_weight") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "if (((y - lo) & 1u) != 0u) return;") != null);
}

test "BF16 grouped CUDA source renders the paired gated canvas pair" {
    const source = comptime renderCudaGroupedBf16Source(&.{
        .{ .name = "g", .paired = true, .kind = .gated },
        .{ .name = "d", .paired = true, .bf16_input = true },
    });
    try std.testing.expect(std.mem.indexOf(u8, source, "void g(const float *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_bf16_tile_paired_gated(input, gate, gate + ") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "void d(const __nv_bfloat16 *input, const __nv_bfloat16 *weight, float *output") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_bf16_tile_paired<true>(input, expert_weight") != null);
}

test "BF16 grouped CUDA source renders the fused gated, weighted and route-sum entries" {
    const source = comptime renderCudaGroupedBf16Source(&.{
        .{ .name = "g", .staged = true, .kind = .gated },
        .{ .name = "w", .staged = true, .kind = .weighted },
        .{ .name = "s", .kind = .route_sum },
    });
    try std.testing.expect(std.mem.indexOf(u8, source, "void g(const float *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_bf16_fused_tile<true, false>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "void w(const __nv_bfloat16 *input") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "void s(const __nv_bfloat16 *rows, float *output") != null);
}

test "routeDirectoryMetalSource renders the frozen A4B directory byte-for-byte" {
    const generated = comptime routeDirectoryMetalSource(.{ .experts = 128, .input_width = 2816, .short_limit = 8 });
    const apache_header =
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
    const frozen = std.mem.cutPrefix(u8, @embedFile("test_fixtures/grouped_route_directory_frozen.metal"), apache_header).?;
    try std.testing.expectEqualStrings(frozen, generated);
}

test "grouped tile bound covers every expert's partial tile" {
    try std.testing.expectEqual(@as(usize, 4096 / 64 + 256), maxTiles(4096, 256, 64));
    try std.testing.expectEqual(@as(usize, 8), maxTiles(8, 256, 64));
    try std.testing.expectEqual(@as(usize, 4096 / 32 + 256), maxTiles(4096, 256, 32));
}

test "routeGroupTileRowsFor picks the narrow tile only when sparse" {
    // 4096 routes over 256 experts (16/expert) is the measured Qwen4 shape:
    // sparse, picks narrow.
    try std.testing.expectEqual(@as(usize, 32), routeGroupTileRowsFor(4096, 256, 32));
    // Dense: every expert near a full 64-row tile on average, picks wide.
    try std.testing.expectEqual(@as(usize, 64), routeGroupTileRowsFor(4096, 4, 32));
    // No narrow kernel registered for this caller: always wide.
    try std.testing.expectEqual(@as(usize, 64), routeGroupTileRowsFor(4096, 256, 64));
    // No experts: degenerate, defined as wide.
    try std.testing.expectEqual(@as(usize, 64), routeGroupTileRowsFor(0, 0, 32));
}

test "quant matmul renders dense and grouped entries" {
    const descs = [_]Matmul{
        .{ .name = "antfly_q4_k_mm", .format = .q4_k },
        .{ .name = "antfly_q6_k_mm_grouped", .format = .q6_k, .grouped = true },
        .{ .name = "antfly_q4_0_mm_f16", .format = .q4_0, .input = .f16 },
    };
    const source = comptime renderFamily(&descs);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_tile<antfly_qmm_q4_k, float, false>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_tile<antfly_qmm_q6_k, float, true>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_tile<antfly_qmm_q4_0, half, false>") != null);
    try std.testing.expectEqual(@as(usize, 2 + 4), maxTiles(130, 4, 64));
}

test "quant matmul renders a narrow grouped entry over the narrow stager" {
    const descs = [_]Matmul{
        .{ .name = "antfly_q4_k_grouped_mm_32", .format = .q4_k, .grouped = true, .narrow = true },
    };
    const source = comptime renderFamily(&descs);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_tile_narrow<antfly_qmm_q4_k_narrow, float>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "kernel void antfly_q4_k_grouped_mm_32(") != null);
}

test "quant matmul renders plane entries over the tile stagers" {
    const source = comptime renderCudaPlaneSource(&.{.{ .name = "antfly_q6_k_plane_f16", .format = .q6_k }});
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_q6_k_plane_f16(const unsigned char *weight, __half *plane") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_q6_k::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);") != null);
}
