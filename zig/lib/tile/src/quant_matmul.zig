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
//! threadgroup memory as `Tile` (half for Q4_0/Q4_K, float for Q6_K), then
//! each simdgroup multiplies 4x4 fragments.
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
//! memory is static (2048 floats for half tiles, 4096 for float tiles).

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Format = enum {
    q4_0,
    q4_k,
    q6_k,

    pub fn blockBytes(f: Format) usize {
        return switch (f) {
            .q4_0 => 18,
            .q4_k => 144,
            .q6_k => 210,
        };
    }
    pub fn blockValues(f: Format) usize {
        return switch (f) {
            .q4_0 => 32,
            .q4_k, .q6_k => 256,
        };
    }
    fn stager(f: Format, grouped: bool) []const u8 {
        return switch (f) {
            .q4_0 => "antfly_qmm_q4_0",
            .q4_k => "antfly_qmm_q4_k",
            .q6_k => if (grouped) "antfly_qmm_q6_k_half" else "antfly_qmm_q6_k",
        };
    }
};

pub const Input = enum { f32, f16 };

pub const Matmul = struct {
    name: []const u8,
    format: Format,
    input: Input = .f32,
    grouped: bool = false,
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
    \\// Dense Q6_K keeps F32 tiles (its qualified token histories); routed
    \\// experts stage half tiles like the 4-bit formats.
    \\typedef antfly_qmm_q6_k_tile<float> antfly_qmm_q6_k;
    \\typedef antfly_qmm_q6_k_tile<half> antfly_qmm_q6_k_half;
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
    \\struct antfly_qmm_grouped_params { uint in_dim, out_dim, source_out_dim, row_offset, routes_per_input, max_tiles; };
    \\
;

pub fn renderEntry(comptime desc: Matmul) []const u8 {
    const input = if (desc.input == .f16) "half" else "float";
    const shared = if (desc.format == .q6_k and !desc.grouped) "4096" else "2048";
    if (!desc.grouped) return fmt(
        \\kernel void {0s}(device const {1s} *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], constant int &rows [[buffer(3)]], constant int &in_dim [[buffer(4)]], constant int &out_dim [[buffer(5)]], uint3 thread_pos [[thread_position_in_threadgroup]], uint3 group_pos [[threadgroup_position_in_grid]], ushort simdgroup_id [[simdgroup_index_in_threadgroup]]) {{
        \\    threadgroup float shared_f[{2s}];
        \\    const uint first_o = group_pos.x * 64u, first_r = group_pos.y * 64u;
        \\    if (in_dim <= 0 || (uint(in_dim) % {3d}u) != 0u || first_r >= uint(rows) || first_o >= uint(out_dim)) return;
        \\    antfly_qmm_tile<{4s}, {1s}, false>(input, weight, output, uint(in_dim), uint(out_dim), first_o, first_r, uint(rows), nullptr, 0u, 0u, thread_pos.x, simdgroup_id, shared_f);
        \\}}
        \\
    , .{ desc.name, input, shared, desc.format.blockValues(), desc.format.stager(desc.grouped) });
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
    , .{ desc.name, input, shared, desc.format.blockValues(), desc.format.stager(desc.grouped), desc.format.blockBytes() });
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

/// Expert grouping for the grouped form (`route_group` kernels rendered with
/// it): count routes per expert, lay out each expert's tiles of up to 64
/// rows, and scatter route indices into expert order.
pub const grouping =
    \\struct antfly_route_group_params { uint routes, experts, max_tiles; };
    \\kernel void antfly_route_group_count(device const uint *ids [[buffer(0)]], device atomic_uint *counts [[buffer(1)]], constant antfly_route_group_params &p [[buffer(2)]], uint r [[thread_position_in_grid]]) {
    \\    if (r < p.routes && ids[r] < p.experts) atomic_fetch_add_explicit(&counts[ids[r]], 1u, memory_order_relaxed);
    \\}
    \\// One thread: offsets, cursors and the tile list (expert, start, rows).
    \\kernel void antfly_route_group_layout(device uint *counts [[buffer(0)]], device uint *cursors [[buffer(1)]], device uint4 *tiles [[buffer(2)]], device uint *tile_count [[buffer(3)]], constant antfly_route_group_params &p [[buffer(4)]], uint t [[thread_position_in_grid]]) {
    \\    if (t != 0u) return;
    \\    uint offset = 0u, n = 0u;
    \\    for (uint e = 0u; e < p.experts; ++e) {
    \\        const uint c = counts[e];
    \\        cursors[e] = offset;
    \\        for (uint s = 0u; s < c && n < p.max_tiles; s += 64u) tiles[n++] = uint4(e, offset + s, min(64u, c - s), 0u);
    \\        offset += c;
    \\        counts[e] = 0u;
    \\    }
    \\    tile_count[0] = n;
    \\}
    \\kernel void antfly_route_group_scatter(device const uint *ids [[buffer(0)]], device atomic_uint *cursors [[buffer(1)]], device uint *routes [[buffer(2)]], constant antfly_route_group_params &p [[buffer(3)]], uint r [[thread_position_in_grid]]) {
    \\    if (r < p.routes && ids[r] < p.experts) routes[atomic_fetch_add_explicit(&cursors[ids[r]], 1u, memory_order_relaxed)] = r;
    \\}
    \\
;

/// Rows of one grouped tile; the layout kernel above cuts each expert's
/// routes into tiles of this many rows.
pub const group_tile_rows = 64;
comptime {
    if (std.mem.indexOf(u8, grouping, std.fmt.comptimePrint("s += {d}u) tiles[n++] = uint4(e, offset + s, min({d}u, c - s), 0u);", .{ group_tile_rows, group_tile_rows })) == null)
        @compileError("grouping layout kernel and group_tile_rows disagree");
}

/// Tiles a grouped launch must cover: every expert's partial tile.
pub fn maxTiles(routes: usize, experts: usize) usize {
    return routes / group_tile_rows + @min(routes, experts);
}

/// Host launchers size the tile list and the launch grid from this.
pub const grouping_contract_header = std.fmt.comptimePrint(
    "#define ANTFLY_ROUTE_GROUP_TILE_ROWS {d}u\n#define ANTFLY_ROUTE_GROUP_MAX_TILES(routes, experts) ((routes) / ANTFLY_ROUTE_GROUP_TILE_ROWS + ((routes) < (experts) ? (routes) : (experts)))\n",
    .{group_tile_rows},
);

test "grouped tile bound covers every expert's partial tile" {
    try std.testing.expectEqual(@as(usize, 4096 / 64 + 256), maxTiles(4096, 256));
    try std.testing.expectEqual(@as(usize, 8), maxTiles(8, 256));
}

test "quant matmul renders dense and grouped entries" {
    const descs = [_]Matmul{
        .{ .name = "antfly_q4_k_mm", .format = .q4_k },
        .{ .name = "antfly_q6_k_mm_grouped", .format = .q6_k, .grouped = true },
        .{ .name = "antfly_q4_0_mm_f16", .format = .q4_0, .input = .f16 },
    };
    const source = comptime renderFamily(&descs);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_tile<antfly_qmm_q4_k, float, false>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_tile<antfly_qmm_q6_k_half, float, true>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_tile<antfly_qmm_q4_0, half, false>") != null);
    try std.testing.expectEqual(@as(usize, 2 + 4), maxTiles(130, 4));
}

test "quant matmul renders plane entries over the tile stagers" {
    const source = comptime renderCudaPlaneSource(&.{.{ .name = "antfly_q6_k_plane_f16", .format = .q6_k }});
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_q6_k_plane_f16(const unsigned char *weight, __half *plane") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_qmm_q6_k::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);") != null);
}
