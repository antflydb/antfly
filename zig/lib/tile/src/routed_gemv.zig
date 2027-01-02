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

//! Routed-expert Q4_0 projection for one token, as one schedule for Metal
//! and CUDA.
//!
//! Each of the token's `top_k` routes projects through its expert's rows of
//! a stacked `[experts * out_dim, row_blocks * 32]` Q4_0 matrix. A 32-lane
//! group owns four adjacent outputs of one route; `groups` groups share a
//! workgroup along the outputs and the grid's second axis is the route.
//! `nq` lanes split a block: at 16, each lane stages eight values (scaled
//! by the nibble positions' 1/256, 1/16, 1/4096) and corrects with
//! `-8 * sum(x)`; at 8, each lane decodes eight nibbles directly, which
//! keeps more blocks in flight on short rows (22 blocks: 22/24 against
//! 22/32 of the lanes busy). `per_route_input` reads each route's own input
//! row (the down projection, after the activation) instead of one shared
//! row (gate/up). A route id past `experts` writes zeros.
//!
//! The reduce form computes every route's four outputs into workgroup
//! memory, then folds them in route order as `(value * expert_scale) *
//! route_weight` with contraction and reassociation off, matching a
//! separate projection followed by a separate weighted sum exactly.
//!
//! Launch contract:
//!
//! | kernel | buffers | grid | threads |
//! |--------|---------|------|---------|
//! | gemv   | input, weight, output, expert_ids, params | out_dim / (4 groups), top_k | 32 groups |
//!
//! Metal entries keep the runtime's `ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD_GROUPS`
//! signature; CUDA entries take the same buffers and `groups` by value.

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Lang = enum { metal, cuda };

pub const RoutedGemv = struct {
    name: []const u8,
    experts: u32,
    top_k: u32,
    row_blocks: u32,
    out_dim: u32,
    /// Lanes per Q4_0 block: 16 (staged, sum-corrected) or 8 (direct).
    nq: u32 = 16,
    per_route_input: bool,
    /// Simdgroups per threadgroup fixed in the entry (the runtime's
    /// ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD form) instead of read at launch.
    fixed_groups: ?u32 = null,
};

fn templateArgs(comptime d: RoutedGemv) []const u8 {
    return fmt("{d}u, {d}u, {d}u, {d}u, {d}u, {s}", .{ d.experts, d.top_k, d.row_blocks, d.out_dim, d.nq, if (d.per_route_input) "true" else "false" });
}

fn groupsArg(comptime d: RoutedGemv) []const u8 {
    return if (d.fixed_groups) |g| fmt("{d}u", .{g}) else "groups";
}

/// One Metal entry in the runtime's encoded form (an ABI macro, then quoted
/// source lines), for the families that splice into metal_kernels.m.
pub fn renderMetalEncodedEntry(comptime d: RoutedGemv) []const u8 {
    const abi = if (d.fixed_groups != null) "ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD" else "ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD_GROUPS";
    return fmt(
        \\           {0s}({1s}) "\n"
        \\           "    q4_0_routed_expert_gemv_impl<{2s}>(input, weight, output, expert_ids, p, lane, sgitg, tg, {3s});\n"
        \\           "}}\n"
        \\
    , .{ abi, d.name, templateArgs(d), groupsArg(d) });
}

pub fn renderMetalEncodedEntries(comptime descs: []const RoutedGemv) []const u8 {
    comptime {
        var out: []const u8 = "";
        for (descs) |d| out = out ++ renderMetalEncodedEntry(d);
        return out;
    }
}

fn words(comptime lang: Lang) type {
    return struct {
        const metal = lang == .metal;
        const dev = if (metal) "device " else "";
        const thr = if (metal) "thread " else "";
        // CUDA gets these names as typedefs, so one text serves both.
        const uchar = "uchar";
        const ushort = "ushort";
        const uint = "uint";
        const tg = if (metal) "threadgroup " else "";
        const lane_t = "ushort";
        const inl = if (metal) "__attribute__((always_inline)) inline" else "static __device__ __forceinline__";
        const unroll = if (metal) "ANTFLY_FOR_UNROLL" else "_Pragma(\"unroll\") for";
        const barrier = if (metal) "threadgroup_barrier(mem_flags::mem_threadgroup);" else "__syncthreads();";
        const params = if (metal) "constant antfly_metal_linear_id_params &p" else "unsigned int groups_unused";
        fn bits(comptime off: []const u8) []const u8 {
            return if (metal)
                // An 18-byte Q4_0 block keeps its scale 2-byte aligned: one
                // half load reads the same bits as the two byte loads.
                fmt("float d = float(*reinterpret_cast<const device half *>(weight + {0s}));", .{off})
            else
                fmt("unsigned short bits = (unsigned short)(((unsigned short)weight[{0s} + 1u] << 8) | (unsigned short)weight[{0s}]); float d = __half2float(__ushort_as_half(bits));", .{off});
        }
        fn sum(comptime e: []const u8) []const u8 {
            return if (metal) fmt("simd_sum({s})", .{e}) else fmt("antfly_routed_warp_sum({s})", .{e});
        }
    };
}

/// The shared accumulate, per-route GEMV and route-weighted reduce.
pub fn renderHelpers(comptime lang: Lang) []const u8 {
    const w = words(lang);
    const prelude = if (lang == .cuda)
        \\#ifndef ANTFLY_ROUTED_WARP_SUM
        \\#define ANTFLY_ROUTED_WARP_SUM
        \\typedef unsigned int uint;
        \\typedef unsigned short ushort;
        \\typedef unsigned char uchar;
        \\static __device__ __forceinline__ float antfly_routed_warp_sum(float v) {
        \\    for (int offset = 16; offset > 0; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
        \\    return v;
        \\}
        \\#endif
        \\
    else
        "";
    return prelude ++ template.render(
        \\// The one decode schedule: four outputs of one expert's rows starting at
        \\// `first_o`, against one input row `x`. Checked stops at `out_dim` (the
        \\// indexed kernels' runtime shapes); a constant `row_blocks` inlines to
        \\// the fixed-shape loop the routed entries run.
        \\template<{{uint}} NQ, bool Checked>
        \\{{inl}} void q4_0_routed_rows_accumulate({{dev}}const float *x, {{dev}}const {{uchar}} *weight, {{uint}} row_blocks, {{uint}} expert_row, {{uint}} first_o, {{uint}} out_dim, {{lane_t}} lane, {{thr}}float *acc) {
        \\    const {{uint}} NR0 = 4u; const {{uint}} NW = 32u;
        \\    if constexpr (NQ == 8u) {
        \\        {{uint}} ix = {{uint}}(lane) >> 2u; {{uint}} il = {{uint}}(lane) & 3u; {{uint}} qj0 = il * NQ; {{uint}} byte_base = (il & 1u) * 8u; bool high = il >= 2u;
        \\        for ({{uint}} b = ix; b < row_blocks; b += NQ) { {{uint}} in_off = b * 32u + qj0; float x0 = x[in_off]; float x1 = x[in_off + 1u]; float x2 = x[in_off + 2u]; float x3 = x[in_off + 3u]; float x4 = x[in_off + 4u]; float x5 = x[in_off + 5u]; float x6 = x[in_off + 6u]; float x7 = x[in_off + 7u]; {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) { if (Checked && first_o + row >= out_dim) continue; {{uint}} off = (expert_row + first_o + row) * (row_blocks * 18u) + b * 18u; {{bits}} const {{dev}}{{ushort}} *qs = reinterpret_cast<const {{dev}}{{ushort}} *>(weight + off + 2u + byte_base); {{uint}} p0 = {{uint}}(qs[0]); {{uint}} p1 = {{uint}}(qs[1]); {{uint}} p2 = {{uint}}(qs[2]); {{uint}} p3 = {{uint}}(qs[3]); {{uint}} shift0 = high ? 4u : 0u; {{uint}} shift1 = shift0 + 8u; float a0 = x0 * float(int((p0 >> shift0) & 15u) - 8) + x1 * float(int((p0 >> shift1) & 15u) - 8); float a1 = x2 * float(int((p1 >> shift0) & 15u) - 8) + x3 * float(int((p1 >> shift1) & 15u) - 8); float a2 = x4 * float(int((p2 >> shift0) & 15u) - 8) + x5 * float(int((p2 >> shift1) & 15u) - 8); float a3 = x6 * float(int((p3 >> shift0) & 15u) - 8) + x7 * float(int((p3 >> shift1) & 15u) - 8); acc[row] += d * ((a0 + a1) + (a2 + a3)); } }
        \\    } else {
        \\        {{uint}} ix = lane / (NW / NQ); {{uint}} il = (lane - ix * (NW / NQ)) * 8u;
        \\        for ({{uint}} b = ix; b < row_blocks; b += NQ) { float yl[16]; float sumy = 0.0f; {{uint}} in_off = b * 32u + il; {{unroll}} ({{uint}} i = 0u; i < 8u; i += 2u) { float x0 = x[in_off + i]; float x1 = x[in_off + i + 1u]; float x16 = x[in_off + 16u + i]; float x17 = x[in_off + 16u + i + 1u]; sumy += x0 + x1 + x16 + x17; yl[i] = x0; yl[i + 1u] = x1 / 256.0f; yl[i + 8u] = x16 / 16.0f; yl[i + 9u] = x17 / 4096.0f; } {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) { if (Checked && first_o + row >= out_dim) continue; {{uint}} off = (expert_row + first_o + row) * (row_blocks * 18u) + b * 18u; {{bits}} const {{dev}}{{ushort}} *qs = reinterpret_cast<const {{dev}}{{ushort}} *>(weight + off + 2u) + (il >> 1); float qacc[4] = {0.0f, 0.0f, 0.0f, 0.0f}; {{unroll}} ({{uint}} i = 0u; i < 8u; i += 2u) { {{uint}} packed = {{uint}}(qs[i >> 1]); qacc[0] += yl[i] * float(packed & 0x000Fu); qacc[1] += yl[i + 1u] * float(packed & 0x0F00u); qacc[2] += yl[i + 8u] * float(packed & 0x00F0u); qacc[3] += yl[i + 9u] * float(packed & 0xF000u); } acc[row] += d * (qacc[0] + qacc[1] + qacc[2] + qacc[3] - 8.0f * sumy); } }
        \\    }
        \\}
        \\
        \\// q4_0_routed_expert_gemv family: a Q4_0 GEMV against one top-k routed
        \\// expert's weight rows. EXPERTS and TOP_K are the MoE routing bounds;
        \\// ROW_BLOCKS/OUT_DIM are one weight shape's static tile geometry; NQ
        \\// selects the per-block lane/decode schedule (16 lanes per block hold the
        \\// packed yl16/sumy-correction decode used by every production gate/up and
        \\// down dispatch; 8 lanes per block hold the direct nibble decode that
        \\// trades K-loop occupancy for A4B's 22-block routed-down rows, 22/32 vs
        \\// 22/24 blocks in flight -- the down_nq8 Class-B schedule); PerRouteInput
        \\// selects whether each route reads its own input slice (the down
        \\// projection, whose input is already split per expert) or a shared input
        \\// row (gate/up). A route past EXPERTS (a padded or short-route slot)
        \\// zero-fills instead of branching at the call site.
        \\template<{{uint}} ROW_BLOCKS, {{uint}} NQ, bool PerRouteInput>
        \\{{inl}} void q4_0_routed_expert_accumulate({{dev}}const float *input, {{dev}}const {{uchar}} *weight, {{uint}} route, {{uint}} expert_row, {{uint}} first_o, {{lane_t}} lane, {{thr}}float *acc) {
        \\    q4_0_routed_rows_accumulate<NQ, false>(input + (PerRouteInput ? route * ROW_BLOCKS * 32u : 0u), weight, ROW_BLOCKS, expert_row, first_o, 0u, lane, acc);
        \\}
        \\
        \\template<{{uint}} EXPERTS, {{uint}} TOP_K, {{uint}} ROW_BLOCKS, {{uint}} OUT_DIM, {{uint}} NQ, bool PerRouteInput> {{inl}} void q4_0_routed_expert_gemv_impl({{dev}}const float *input, {{dev}}const {{uchar}} *weight, {{dev}}float *output, {{dev}}const {{uint}} *expert_ids, {{params}}, {{lane_t}} lane, {{lane_t}} sgitg, uint3 tg, {{uint}} groups) {
        \\    const {{uint}} NR0 = 4u; const {{uint}} NW = 32u; {{uint}} first_o = (tg.x * groups + {{uint}}(sgitg)) * NR0; {{uint}} route = tg.y; if (route >= TOP_K || lane >= NW) return; {{uint}} expert = expert_ids[route];
        \\    if (expert >= EXPERTS) { if (lane == 0u) { {{uint}} idx = route * OUT_DIM + first_o; {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) output[idx + row] = 0.0f; } return; }
        \\    {{uint}} expert_row = expert * OUT_DIM; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        \\    q4_0_routed_expert_accumulate<ROW_BLOCKS, NQ, PerRouteInput>(input, weight, route, expert_row, first_o, lane, acc);
        \\    {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) acc[row] = {{sum_row}}; if (lane == 0u) { {{uint}} idx = route * OUT_DIM + first_o; {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) output[idx + row] = acc[row]; }
        \\}
        \\
        \\// Route-weighted reduce epilogue of the same family: computes every top-k
        \\// route's projection for one output tile into threadgroup scratch, then
        \\// folds the routes with the router's weights (and an optional per-expert
        \\// scale) in the stored route order, with FP contraction/reassociation
        \\// disabled for the weighted sum so its order matches a separate projection
        \\// followed by a separate weighted-sum pass exactly.
        \\template<{{uint}} EXPERTS, {{uint}} TOP_K, {{uint}} ROW_BLOCKS, {{uint}} OUT_DIM, {{uint}} NQ, bool PerRouteInput> {{inl}} void q4_0_routed_expert_reduce_epilogue({{dev}}const float *input, {{dev}}const {{uchar}} *weight, {{dev}}const {{uint}} *expert_ids, {{dev}}const float *route_weights, {{dev}}const float *expert_scale, {{uint}} has_expert_scale, {{dev}}float *output, {{tg}}float *route_values, {{lane_t}} lane, {{lane_t}} sgitg, {{uint}} first_o) {
        \\    const {{uint}} NR0 = 4u;
        \\    {{unroll}} ({{uint}} route = 0u; route < TOP_K; ++route) {
        \\        {{uint}} expert = expert_ids[route]; float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        \\        if (expert < EXPERTS) { {{uint}} expert_row = expert * OUT_DIM; q4_0_routed_expert_accumulate<ROW_BLOCKS, NQ, PerRouteInput>(input, weight, route, expert_row, first_o, lane, acc); }
        \\        {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) acc[row] = {{sum_row}}; if (lane == 0u) { {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) route_values[({{uint}}(sgitg) * NR0 + row) * TOP_K + route] = acc[row]; }
        \\    }
        \\    {{barrier}}
        \\    {
        \\#pragma clang fp contract(off)
        \\#pragma clang fp reassociate(off)
        \\    if (lane == 0u) { {{unroll}} ({{uint}} row = 0u; row < NR0; ++row) { float value = 0.0f; {{unroll}} ({{uint}} route = 0u; route < TOP_K; ++route) { {{uint}} expert = expert_ids[route]; float scale = has_expert_scale != 0u ? expert_scale[expert] : 1.0f; value += (route_values[({{uint}}(sgitg) * NR0 + row) * TOP_K + route] * scale) * route_weights[route]; } output[first_o + row] = value; } }
        \\    }
        \\}
        \\
    , .{
        .uint = w.uint,
        .uchar = w.uchar,
        .ushort = w.ushort,
        .dev = w.dev,
        .thr = w.thr,
        .tg = w.tg,
        .lane_t = w.lane_t,
        .inl = w.inl,
        .unroll = w.unroll,
        .barrier = w.barrier,
        .params = w.params,
        .bits = w.bits("off"),
        .sum_row = w.sum("acc[row]"),
    });
}

/// One GEMV entry: the runtime's ABI macro on Metal, a full signature on CUDA.
pub fn renderEntry(comptime d: RoutedGemv, comptime lang: Lang) []const u8 {
    comptime {
        const args = templateArgs(d);
        return switch (lang) {
            .metal => fmt(
                \\{2s}({0s})
                \\    q4_0_routed_expert_gemv_impl<{1s}>(input, weight, output, expert_ids, p, lane, sgitg, tg, {3s});
                \\}}
                \\
            , .{ d.name, args, if (d.fixed_groups != null) "ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD" else "ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD_GROUPS", groupsArg(d) }),
            .cuda => fmt(
                \\extern "C" __global__ void {0s}(const float *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int groups) {{
                \\    q4_0_routed_expert_gemv_impl<{1s}>(input, weight, output, expert_ids, 0u, (unsigned short)(threadIdx.x & 31u), (unsigned short)(threadIdx.x >> 5), make_uint3(blockIdx.x, blockIdx.y, 0u), {2s});
                \\}}
                \\
            , .{ d.name, args, groupsArg(d) }),
        };
    }
}

/// Gemma 4 26B-A4B's routed projections: 128 experts, top 8, hidden 2816,
/// expert width 704 (gate and up merged to 1408).
pub const a4b = [_]RoutedGemv{
    .{ .name = "antfly_q4_0_linear_id_a4b_gate_up", .experts = 128, .top_k = 8, .row_blocks = 88, .out_dim = 1408, .per_route_input = false },
    .{ .name = "antfly_q4_0_linear_id_a4b_down", .experts = 128, .top_k = 8, .row_blocks = 22, .out_dim = 2816, .per_route_input = true },
};

/// The Class-B direct-decode down schedule (eight lanes per block), with a
/// fixed two-simdgroup threadgroup.
pub const a4b_down_nq8 = RoutedGemv{ .name = "antfly_q4_0_linear_id_a4b_down_nq8", .experts = 128, .top_k = 8, .row_blocks = 22, .out_dim = 2816, .nq = 8, .per_route_input = true, .fixed_groups = 2 };

pub fn renderSource(comptime descs: []const RoutedGemv, comptime lang: Lang) []const u8 {
    comptime {
        var out: []const u8 = switch (lang) {
            .metal => "#include <metal_stdlib>\nusing namespace metal;\n#define ANTFLY_FOR_UNROLL _Pragma(\"unroll\") for\nstruct antfly_metal_linear_id_params { uint rows, in_dim, out_dim, row_blocks, source_out_dim, row_offset, expert_count, routes_per_input; };\n#define ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD(name) kernel void name(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *expert_ids [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {\n#define ANTFLY_MSL_ABI_QUANT_EXPERT_SIMD_GROUPS(name) kernel void name(device const float *input [[buffer(0)]], device const uchar *weight [[buffer(1)]], device float *output [[buffer(2)]], device const uint *expert_ids [[buffer(3)]], constant antfly_metal_linear_id_params &p [[buffer(4)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]], ushort groups [[simdgroups_per_threadgroup]]) {\n",
            .cuda => "#include <cuda_fp16.h>\n",
        };
        out = out ++ renderHelpers(lang);
        for (descs) |d| out = out ++ renderEntry(d, lang);
        return out;
    }
}

/// The f64 projection of one route's four outputs, for checks.
pub fn referenceRoute(weight: []const u8, input: []const f32, row_blocks: usize, expert_row: usize, out: []f64) void {
    for (out, 0..) |*o, r| {
        var total: f64 = 0;
        for (0..row_blocks) |b| {
            const block = weight[((expert_row + r) * row_blocks + b) * 18 ..][0..18];
            const d: f64 = @as(f16, @bitCast(std.mem.readInt(u16, block[0..2], .little)));
            var s: f64 = 0;
            for (0..16) |i| {
                s += @as(f64, @floatFromInt(@as(i32, block[2 + i] & 0x0f) - 8)) * input[b * 32 + i];
                s += @as(f64, @floatFromInt(@as(i32, block[2 + i] >> 4) - 8)) * input[b * 32 + 16 + i];
            }
            total += d * s;
        }
        o.* = total;
    }
}

test "routed GEMV renders both dialects" {
    const descs = [_]RoutedGemv{
        .{ .name = "antfly_q4_0_linear_id_a4b_gate_up", .experts = 128, .top_k = 8, .row_blocks = 88, .out_dim = 1408, .per_route_input = false },
        .{ .name = "antfly_q4_0_linear_id_a4b_down", .experts = 128, .top_k = 8, .row_blocks = 22, .out_dim = 2816, .per_route_input = true },
    };
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const source = comptime renderSource(&descs, lang);
        try std.testing.expect(std.mem.indexOf(u8, source, "q4_0_routed_expert_gemv_impl<128u, 8u, 22u, 2816u, 16u, true>") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "q4_0_routed_expert_reduce_epilogue") != null);
    }
}
