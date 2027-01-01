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

//! Per-head RMS norm with split-half RoPE for Q, K and V in one dispatch,
//! as one schedule for Metal and CUDA.
//!
//! One 32-lane group owns one head of width 256 or 512 and four groups share
//! a workgroup. Lane `l` squares elements `l + 32 i` (and `l + 32 i + 256`
//! at width 512), folds its eight partials as `((p0 + p4) + (p2 + p6)) +
//! ((p1 + p5) + (p3 + p7))`, and the lanes join with a shuffle-down sum
//! read back from lane 0: the order of the 256-thread shared-memory tree,
//! so the reduction lives in registers without changing the result. Q and
//! K are scaled by their weights and rotated pairwise (`j`, `j + width /
//! 2`) for `j < rotary_width / 2`; V is normalized without a weight.
//!
//! Heads index Q, then K, then V, so `heads + 2 * kv_heads` groups cover a
//! token. The cache form writes K and V as f16 straight into paged cache
//! rows (`pages` holds token bases per page, as the KV seed kernels read
//! them) instead of F32 outputs, which removes the separate seed dispatch
//! while storing the same values.
//!
//! Launch contract (Metal buffers in binding order; CUDA by value):
//!
//! | kernel | buffers                                              | grid                              | threads |
//! |--------|------------------------------------------------------|-----------------------------------|---------|
//! | split  | input, weight, output, params                        | ceil(heads / 4)                   | 128     |
//! | qkv    | q, k, v, q_weight, k_weight, q_out, k_out, v_out, params | ceil((heads + 2 kv_heads) / 4) | 128     |
//! | cache  | q, k, v, q_weight, k_weight, q_out, k_cache, v_cache, pages, params, cache | as qkv  | 128     |

const std = @import("std");
const template = @import("source_template.zig");

pub const Lang = enum { metal, cuda };

/// Geometries the schedule serves; widths are the ones its lane fold unrolls.
pub fn supported(heads: u32, kv_heads: u32, width: u32, rotary_width: u32) bool {
    const grouped = (heads == 8 and (kv_heads == 1 or kv_heads == 2)) or
        (heads == 16 and (kv_heads == 2 or kv_heads == 8));
    return grouped and (width == 256 or width == 512) and rotary_width != 0 and
        rotary_width <= width and rotary_width % 2 == 0;
}

fn words(comptime lang: Lang) type {
    return struct {
        const metal = lang == .metal;
        const dev = if (metal) "device " else "";
        const cst = if (metal) "constant " else "const ";
        const uint = if (metal) "uint" else "unsigned int";
        const ushort = if (metal) "ushort" else "unsigned short";
        const half = if (metal) "half" else "__half";
        const inl = if (metal) "inline" else "static __device__ __forceinline__";
        const params = if (metal) "antfly_metal_head_rms_rope_params" else "antfly_head_rms_rope_params";
        const cache_params = if (metal) "antfly_metal_paged_f32_kv_seed_params" else "antfly_paged_kv_seed_params";
        const shuffle_down = if (metal) "simd_shuffle_down(sum, offset)" else "__shfl_down_sync(0xffffffffu, sum, offset)";
        const broadcast = if (metal) "simd_broadcast_first(sum)" else "__shfl_sync(0xffffffffu, sum, 0)";
        const rsqrt = if (metal) "rsqrt" else "rsqrtf";
        const pow = if (metal) "pow" else "powf";
        const cos = if (metal) "cos" else "cosf";
        const sin = if (metal) "sin" else "sinf";
    };
}

fn helpers(comptime lang: Lang) []const u8 {
    const w = words(lang);
    const structs = if (lang == .cuda)
        \\struct antfly_head_rms_rope_params {
        \\    unsigned int total_heads, head_dim, rope_dim, position;
        \\    float theta, freq_scale, eps, value_scale;
        \\    unsigned int consecutive_pairs, heads_per_row, position_period;
        \\};
        \\struct antfly_paged_kv_seed_params {
        \\    unsigned int total_tokens, suffix_tokens, values_per_row, page_size, key_row_floats, v_row_stride;
        \\};
        \\
    else
        "";
    return structs ++ template.render(
        \\// One SIMD group owns one split-half head. Fold in the same order as the
        \\// 256-thread shared-memory tree so moving the reduction to registers leaves
        \\// the normalization and rotary arithmetic unchanged.
        \\template<bool weighted, typename Output>
        \\{{inl}} void antfly_split_head_to({{dev}}const float *input, {{dev}}const float *weight,
        \\    {{dev}}Output *output, {{cst}}{{params}} &p, {{uint}} head, {{ushort}} lane) {
        \\    {{uint}} base = head * p.head_dim;
        \\    float partial[8];
        \\    for ({{uint}} i = 0; i < 8; ++i) {
        \\        {{uint}} d = lane + i * 32u;
        \\        float x = input[base + d];
        \\        partial[i] = x * x;
        \\        if (p.head_dim == 512u) {
        \\            float y = input[base + d + 256u];
        \\            partial[i] += y * y;
        \\        }
        \\    }
        \\    for ({{uint}} i = 0; i < 4; ++i) partial[i] += partial[i + 4];
        \\    float sum = (partial[0] + partial[2]) + (partial[1] + partial[3]);
        \\    for ({{ushort}} offset = 16; offset > 0; offset >>= 1)
        \\        sum += {{shuffle_down}};
        \\    float inv = {{rsqrt}}({{broadcast}} / float(p.head_dim) + p.eps);
        \\    if (!weighted) {
        \\        for ({{uint}} d = lane; d < p.head_dim; d += 32u)
        \\            output[d] = input[base + d] * inv;
        \\        return;
        \\    }
        \\    {{uint}} half_head = p.head_dim / 2u, half_rope = p.rope_dim / 2u;
        \\    {{uint}} row = head / p.heads_per_row;
        \\    if (p.position_period != 0u) row %= p.position_period;
        \\    for ({{uint}} j = lane; j < half_head; j += 32u) {
        \\        float x = input[base + j] * inv * weight[j] * p.value_scale;
        \\        float y = input[base + half_head + j] * inv * weight[half_head + j] * p.value_scale;
        \\        if (j < half_rope) {
        \\            float freq = 1.0f / {{pow}}(p.theta, float(2u * j) / float(p.rope_dim));
        \\            float angle = float(p.position + row) * p.freq_scale * freq;
        \\            float c = {{cos}}(angle), sn = {{sin}}(angle);
        \\            output[j] = x * c - y * sn;
        \\            output[half_head + j] = x * sn + y * c;
        \\        } else {
        \\            output[j] = x;
        \\            output[half_head + j] = y;
        \\        }
        \\    }
        \\}
        \\template<bool weighted>
        \\{{inl}} void antfly_split_head({{dev}}const float *input, {{dev}}const float *weight,
        \\    {{dev}}float *output, {{cst}}{{params}} &p, {{uint}} head, {{ushort}} lane) {
        \\    antfly_split_head_to<weighted>(input, weight, output + head*p.head_dim, p, head, lane);
        \\}
        \\
    , .{
        .inl = w.inl,
        .dev = w.dev,
        .cst = w.cst,
        .params = w.params,
        .uint = w.uint,
        .ushort = w.ushort,
        .shuffle_down = w.shuffle_down,
        .broadcast = w.broadcast,
        .rsqrt = w.rsqrt,
        .pow = w.pow,
        .cos = w.cos,
        .sin = w.sin,
    });
}

const metal_entries =
    \\kernel void antfly_head_rms_rope_split_f32_sg32(
    \\    device const float *input [[buffer(0)]], device const float *weight [[buffer(1)]],
    \\    device float *output [[buffer(2)]], constant antfly_metal_head_rms_rope_params &p [[buffer(3)]],
    \\    ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]],
    \\    uint group [[threadgroup_position_in_grid]]) {
    \\    uint head = group * 4u + sg;
    \\    if (head >= p.total_heads) return;
    \\    antfly_split_head<true>(input, weight, output, p, head, lane);
    \\}
    \\
    \\struct antfly_qkv_head_params { antfly_metal_head_rms_rope_params q, k, v; };
    \\
    \\kernel void antfly_qkv_head_rms_rope_f32_sg32(
    \\    device const float *q [[buffer(0)]], device const float *k [[buffer(1)]], device const float *v [[buffer(2)]],
    \\    device const float *qw [[buffer(3)]], device const float *kw [[buffer(4)]],
    \\    device float *qo [[buffer(5)]], device float *ko [[buffer(6)]], device float *vo [[buffer(7)]],
    \\    constant antfly_qkv_head_params &p [[buffer(8)]], ushort lane [[thread_index_in_simdgroup]],
    \\    ushort sg [[simdgroup_index_in_threadgroup]], uint group [[threadgroup_position_in_grid]]) {
    \\    uint head = group * 4u + sg;
    \\    if (head < p.q.total_heads) {
    \\        antfly_split_head<true>(q, qw, qo, p.q, head, lane);
    \\    } else if ((head -= p.q.total_heads) < p.k.total_heads) {
    \\        antfly_split_head<true>(k, kw, ko, p.k, head, lane);
    \\    } else if ((head -= p.k.total_heads) < p.v.total_heads) {
    \\        antfly_split_head<false>(v, kw, vo, p.v, head, lane);
    \\    }
    \\}
    \\kernel void antfly_qkv_head_rms_rope_f16_pages_sg32(
    \\    device const float *q [[buffer(0)]], device const float *k [[buffer(1)]], device const float *v [[buffer(2)]],
    \\    device const float *qw [[buffer(3)]], device const float *kw [[buffer(4)]],
    \\    device float *qo [[buffer(5)]], device half *kc [[buffer(6)]], device half *vc [[buffer(7)]],
    \\    device const uint *pages [[buffer(8)]], constant antfly_qkv_head_params &p [[buffer(9)]],
    \\    constant antfly_metal_paged_f32_kv_seed_params &cache [[buffer(10)]], ushort lane [[thread_index_in_simdgroup]],
    \\    ushort sg [[simdgroup_index_in_threadgroup]], uint group [[threadgroup_position_in_grid]]) {
    \\    antfly_qkv_heads_to_pages(q, k, v, qw, kw, qo, kc, vc, pages, p, cache, group * 4u + sg, lane);
    \\}
    \\
;

const cuda_entries =
    \\extern "C" __global__ void antfly_head_rms_rope_split_f32_sg32(const float *input, const float *weight, float *output, antfly_head_rms_rope_params p) {
    \\    unsigned int head = blockIdx.x * 4u + (threadIdx.x >> 5);
    \\    if (head >= p.total_heads) return;
    \\    antfly_split_head<true>(input, weight, output, p, head, (unsigned short)(threadIdx.x & 31u));
    \\}
    \\struct antfly_qkv_head_params { antfly_head_rms_rope_params q, k, v; };
    \\extern "C" __global__ void antfly_qkv_head_rms_rope_f32_sg32(const float *q, const float *k, const float *v,
    \\    const float *qw, const float *kw, float *qo, float *ko, float *vo, antfly_qkv_head_params p) {
    \\    unsigned int head = blockIdx.x * 4u + (threadIdx.x >> 5);
    \\    const unsigned short lane = (unsigned short)(threadIdx.x & 31u);
    \\    if (head < p.q.total_heads) {
    \\        antfly_split_head<true>(q, qw, qo, p.q, head, lane);
    \\    } else if ((head -= p.q.total_heads) < p.k.total_heads) {
    \\        antfly_split_head<true>(k, kw, ko, p.k, head, lane);
    \\    } else if ((head -= p.k.total_heads) < p.v.total_heads) {
    \\        antfly_split_head<false>(v, kw, vo, p.v, head, lane);
    \\    }
    \\}
    \\extern "C" __global__ void antfly_qkv_head_rms_rope_f16_pages_sg32(const float *q, const float *k, const float *v,
    \\    const float *qw, const float *kw, float *qo, __half *kc, __half *vc, const unsigned int *pages,
    \\    antfly_qkv_head_params p, antfly_paged_kv_seed_params cache) {
    \\    antfly_qkv_heads_to_pages(q, k, v, qw, kw, qo, kc, vc, pages, p, cache, blockIdx.x * 4u + (threadIdx.x >> 5), (unsigned short)(threadIdx.x & 31u));
    \\}
    \\
;

fn pagesBody(comptime lang: Lang) []const u8 {
    const w = words(lang);
    return template.render(
        \\// Q to its F32 output; K and V as f16 into the cache rows of the suffix
        \\// tokens, the values the seed kernel would have converted.
        \\{{inl}} void antfly_qkv_heads_to_pages({{dev}}const float *q, {{dev}}const float *k, {{dev}}const float *v,
        \\    {{dev}}const float *qw, {{dev}}const float *kw, {{dev}}float *qo, {{dev}}{{half}} *kc, {{dev}}{{half}} *vc,
        \\    {{dev}}const {{uint}} *pages, {{cst}}antfly_qkv_head_params &p, {{cst}}{{cache_params}} &cache, {{uint}} head, {{ushort}} lane) {
        \\    if (head < p.q.total_heads) { antfly_split_head<true>(q, qw, qo, p.q, head, lane); return; }
        \\    head -= p.q.total_heads;
        \\    const bool key = head < p.k.total_heads;
        \\    if (!key && (head -= p.k.total_heads) >= p.v.total_heads) return;
        \\    const {{uint}} per_row = key ? p.k.heads_per_row : p.v.heads_per_row;
        \\    const {{uint}} logical = cache.total_tokens - cache.suffix_tokens + head / per_row;
        \\    const {{uint}} physical = pages[logical / cache.page_size] + logical % cache.page_size;
        \\    const {{uint}} col = (head % per_row) * p.k.head_dim;
        \\    if (key) antfly_split_head_to<true>(k, kw, kc + physical * cache.key_row_floats + col, p.k, head, lane);
        \\    else antfly_split_head_to<false>(v, kw, vc + physical * cache.v_row_stride + col, p.v, head, lane);
        \\}
        \\
    , .{ .inl = w.inl, .dev = w.dev, .half = w.half, .uint = w.uint, .ushort = w.ushort, .cst = w.cst, .cache_params = w.cache_params });
}

/// Helpers and the three entries.
pub fn render(comptime lang: Lang) []const u8 {
    return comptime switch (lang) {
        // Metal declares the params struct before the cache body uses it.
        .metal => helpers(.metal) ++ metal_entries[0..std.mem.indexOf(u8, metal_entries, "kernel void antfly_qkv_head_rms_rope_f16_pages_sg32").?] ++
            pagesBody(.metal) ++ metal_entries[std.mem.indexOf(u8, metal_entries, "kernel void antfly_qkv_head_rms_rope_f16_pages_sg32").?..],
        .cuda => helpers(.cuda) ++ cuda_entries[0..std.mem.indexOf(u8, cuda_entries, "extern \"C\" __global__ void antfly_qkv_head_rms_rope_f16_pages_sg32").?] ++
            pagesBody(.cuda) ++ cuda_entries[std.mem.indexOf(u8, cuda_entries, "extern \"C\" __global__ void antfly_qkv_head_rms_rope_f16_pages_sg32").?..],
    };
}

/// A standalone source for compiling outside the runtime library.
pub fn renderSource(comptime lang: Lang) []const u8 {
    const header = switch (lang) {
        .metal =>
        \\#include <metal_stdlib>
        \\using namespace metal;
        \\struct antfly_metal_head_rms_rope_params { uint total_heads, head_dim, rope_dim, position; float theta, freq_scale, eps, value_scale; uint consecutive_pairs, heads_per_row, position_period; };
        \\struct antfly_metal_paged_f32_kv_seed_params { uint total_tokens, suffix_tokens, values_per_row, page_size, key_row_floats, v_row_stride; };
        \\
        ,
        .cuda => "#include <cuda_fp16.h>\n",
    };
    return header ++ render(lang);
}

/// The split-half head in f64: RMS-normalize, weight, scale, rotate.
pub fn referenceHead(input: []const f32, weight: ?[]const f32, rope: struct { width: usize, theta: f64, position: f64, freq_scale: f64, scale: f64, eps: f64 }, out: []f64) void {
    var sq: f64 = 0;
    for (input) |x| sq += @as(f64, x) * x;
    const inv = 1.0 / @sqrt(sq / @as(f64, @floatFromInt(input.len)) + rope.eps);
    const half = input.len / 2;
    for (0..half) |j| {
        const wa: f64 = if (weight) |w| w[j] * rope.scale else 1;
        const wb: f64 = if (weight) |w| w[half + j] * rope.scale else 1;
        const x = input[j] * inv * wa;
        const y = input[half + j] * inv * wb;
        if (weight != null and j < rope.width / 2) {
            const freq = 1.0 / std.math.pow(f64, rope.theta, @as(f64, @floatFromInt(2 * j)) / @as(f64, @floatFromInt(rope.width)));
            const angle = rope.position * rope.freq_scale * freq;
            out[j] = x * @cos(angle) - y * @sin(angle);
            out[half + j] = x * @sin(angle) + y * @cos(angle);
        } else {
            out[j] = x;
            out[half + j] = y;
        }
    }
}

test "fused heads serve the Gemma 4 geometries only" {
    try std.testing.expect(supported(8, 1, 256, 256));
    try std.testing.expect(supported(16, 8, 256, 256));
    try std.testing.expect(supported(16, 2, 512, 128));
    try std.testing.expect(!supported(16, 4, 256, 256));
    try std.testing.expect(!supported(8, 2, 128, 128));
    try std.testing.expect(!supported(8, 2, 256, 3));
}

test "fused heads render both dialects with the cache form" {
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const source = comptime renderSource(lang);
        for ([_][]const u8{ "antfly_head_rms_rope_split_f32_sg32", "antfly_qkv_head_rms_rope_f32_sg32", "antfly_qkv_head_rms_rope_f16_pages_sg32", "antfly_qkv_heads_to_pages" }) |name|
            try std.testing.expect(std.mem.indexOf(u8, source, name) != null);
    }
}
