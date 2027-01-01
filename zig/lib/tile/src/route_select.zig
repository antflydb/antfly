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

//! Mixture-of-experts route selection and the per-token route reduction,
//! one schedule for Metal and CUDA.
//!
//! Selection: one 32-lane group per token row. Lane `l` scans experts
//! `l, l + 32, ...` for its best not-yet-chosen candidate (higher score,
//! ties to the lower id), the group takes the best of the 32 by an xor
//! butterfly on (score, id), and that repeats `top_k` times. Then lane 0
//! writes the ids in selection order and their weights:
//!
//! - `softmax`: score `s * logit`; weight the softmax over the selected
//!   scores (equal to the full softmax renormalized over the selection).
//!   With `bf16_logits` each logit is first rounded to its BF16 value
//!   (round to nearest even), as a BF16 runtime's router publishes it.
//! - `biased_sigmoid`: score `sigmoid(logit) + bias[e]` (the bias steers
//!   selection only); weight `sigmoid(logit_i) / sum_selected * route_scale`.
//!
//! An optional per-expert scale multiplies each weight (`scale[id]`).
//!
//! Reduction: output row `t` is the sum over its `top_k` routes, in route
//! order, of `route_output[t * top_k + j] * weight[t * top_k + j]`.
//!
//! Launch contract: select, grid `rows`, 32 threads; reduce, one thread per
//! output value. Arguments by value on CUDA, `constant` params on Metal
//! (`antfly_route_select_params` / `antfly_route_reduce_params`).

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Lang = enum { metal, cuda };

pub const Scoring = enum { softmax, biased_sigmoid };

pub const Select = struct {
    name: []const u8,
    scoring: Scoring,
    /// Score each logit at its BF16 value (softmax only).
    bf16_logits: bool = false,
};

fn dialect(comptime lang: Lang) type {
    return struct {
        const dev = if (lang == .metal) "device " else "";
        const uint = if (lang == .metal) "uint" else "unsigned int";
        const inl = if (lang == .metal) "__attribute__((always_inline)) inline" else "static __device__ __forceinline__";
        fn shuffleXor(comptime v: []const u8, comptime off: []const u8) []const u8 {
            return if (lang == .metal) fmt("simd_shuffle_xor({s}, {s})", .{ v, off }) else fmt("__shfl_xor_sync(0xffffffffu, {s}, {s})", .{ v, off });
        }
        fn shuffle(comptime v: []const u8, comptime lane: []const u8) []const u8 {
            return if (lang == .metal) fmt("simd_shuffle({s}, {s})", .{ v, lane }) else fmt("__shfl_sync(0xffffffffu, {s}, {s})", .{ v, lane });
        }
    };
}

fn body(comptime lang: Lang) []const u8 {
    const w = dialect(lang);
    return template.render(
        \\// Best of (score, id) across the 32 lanes; ties to the lower id.
        \\{{inl}} void antfly_route_best(thread_float &score, thread_uint &id) {
        \\    for ({{uint}} off = 16u; off > 0u; off >>= 1u) {
        \\        const float other = {{xs}}; const {{uint}} other_id = {{xi}};
        \\        if (other > score || (other == score && other_id < id)) { score = other; id = other_id; }
        \\    }
        \\}
        \\// Round to the nearest BF16 value, ties to even (finite inputs).
        \\{{inl}} float antfly_route_bf16_value(float x) {
        \\    {{uint}} u = {{as_uint}}; u += 0x7fffu + ((u >> 16) & 1u); u &= 0xffff0000u;
        \\    return {{as_float}};
        \\}
        \\template<bool BiasedSigmoid, bool Bf16Logits> {{inl}} void antfly_route_select_row({{dev}}const float *logits, {{dev}}const float *bias, {{dev}}const float *expert_scale, {{dev}}{{uint}} *ids, {{dev}}float *weights, {{uint}} row, {{uint}} experts, {{uint}} top_k, float logit_scale, float route_scale, {{uint}} lane) {
        \\    {{dev}}const float *l = logits + ({{ulong}})row * experts;
        \\    {{uint}} chosen[8]; float chosen_score[8];
        \\    if (experts <= 256u) {
        \\        // Each lane scores its experts (lane, lane + 32, ...) once and drops
        \\        // each chosen one; the same scores and comparisons as the loop below.
        \\        float s[8]; bool live[8];
        \\        for ({{uint}} j = 0u; j < 8u; ++j) {
        \\            const {{uint}} e = lane + 32u * j;
        \\            live[j] = e < experts;
        \\            s[j] = live[j] ? (BiasedSigmoid ? 1.0f / (1.0f + exp(-l[e])) + bias[e] : (Bf16Logits ? antfly_route_bf16_value(l[e]) : l[e]) * logit_scale) : 0.0f;
        \\        }
        \\        for ({{uint}} slot = 0u; slot < top_k; ++slot) {
        \\            float best = -3.402823466e+38f; {{uint}} best_id = 0xffffffffu;
        \\            for ({{uint}} j = 0u; j < 8u; ++j) {
        \\                const {{uint}} e = lane + 32u * j;
        \\                if (live[j] && (s[j] > best || (s[j] == best && e < best_id))) { best = s[j]; best_id = e; }
        \\            }
        \\            antfly_route_best(best, best_id);
        \\            chosen[slot] = best_id; chosen_score[slot] = best;
        \\            for ({{uint}} j = 0u; j < 8u; ++j) if (lane + 32u * j == best_id) live[j] = false;
        \\        }
        \\    } else for ({{uint}} slot = 0u; slot < top_k; ++slot) {
        \\        float best = -3.402823466e+38f; {{uint}} best_id = 0xffffffffu;
        \\        for ({{uint}} e = lane; e < experts; e += 32u) {
        \\            bool taken = false;
        \\            for ({{uint}} p = 0u; p < slot; ++p) taken = taken || chosen[p] == e;
        \\            if (taken) continue;
        \\            const float s = BiasedSigmoid ? 1.0f / (1.0f + exp(-l[e])) + bias[e] : (Bf16Logits ? antfly_route_bf16_value(l[e]) : l[e]) * logit_scale;
        \\            if (s > best || (s == best && e < best_id)) { best = s; best_id = e; }
        \\        }
        \\        antfly_route_best(best, best_id);
        \\        chosen[slot] = best_id; chosen_score[slot] = best;
        \\    }
        \\    if (lane != 0u) return;
        \\    float w[8]; float total = 0.0f;
        \\    for ({{uint}} slot = 0u; slot < top_k; ++slot) {
        \\        w[slot] = BiasedSigmoid ? 1.0f / (1.0f + exp(-l[chosen[slot]])) : exp(chosen_score[slot] - chosen_score[0]);
        \\        total += w[slot];
        \\    }
        \\    const float norm = total > 0.0f ? (BiasedSigmoid ? route_scale : 1.0f) / total : 0.0f;
        \\    for ({{uint}} slot = 0u; slot < top_k; ++slot) {
        \\        const {{uint}} e = chosen[slot];
        \\        ids[({{ulong}})row * top_k + slot] = e;
        \\        weights[({{ulong}})row * top_k + slot] = w[slot] * norm * (expert_scale ? expert_scale[e] : 1.0f);
        \\    }
        \\}
        \\// With `expert_scale`, each route output is first scaled by its expert's
        \\// scale: ((out * scale) * weight), the order the A4B schedules use.
        \\{{inl}} void antfly_route_reduce_value({{dev}}const float *route_output, {{dev}}const float *weights, {{dev}}const {{uint}} *ids, {{dev}}const float *expert_scale, {{dev}}float *output, {{uint}} rows, {{uint}} top_k, {{uint}} dim, {{uint}} index) {
        \\    if (index >= rows * dim) return;
        \\    const {{uint}} row = index / dim; const {{uint}} col = index - row * dim;
        \\    float value = 0.0f;
        \\    for ({{uint}} j = 0u; j < top_k; ++j) {
        \\        const {{uint}} route = row * top_k + j;
        \\        const float out = route_output[({{ulong}})route * dim + col];
        \\        value += (expert_scale ? out * expert_scale[ids[route]] : out) * weights[route];
        \\    }
        \\    output[index] = value;
        \\}
        \\
    , .{
        .inl = w.inl,
        .dev = w.dev,
        .uint = w.uint,
        .ulong = if (lang == .metal) "ulong" else "unsigned long long",
        .as_uint = if (lang == .metal) "as_type<uint>(x)" else "__float_as_uint(x)",
        .as_float = if (lang == .metal) "as_type<float>(u)" else "__uint_as_float(u)",
        .xs = w.shuffleXor("score", "off"),
        .xi = w.shuffleXor("id", "off"),
    });
}

/// Helpers once per source: the shared select and reduce bodies.
pub fn renderHelpers(comptime lang: Lang) []const u8 {
    comptime {
        const params = if (lang == .metal)
            "struct antfly_route_select_params { uint rows, experts, top_k; float logit_scale, route_scale; uint has_scale; };\n" ++
                "struct antfly_route_reduce_params { uint rows, top_k, dim, has_scale; };\n"
        else
            "";
        // Metal references are `thread T &`; CUDA plain references.
        const refs = if (lang == .metal) "#define thread_float thread float\n#define thread_uint thread uint\n" else "#define thread_float float\n#define thread_uint unsigned int\n";
        return params ++ refs ++ body(lang) ++ "#undef thread_float\n#undef thread_uint\n";
    }
}

pub fn renderSelect(comptime desc: Select, comptime lang: Lang) []const u8 {
    if (desc.bf16_logits and desc.scoring != .softmax) @compileError("bf16_logits is a softmax selector");
    const biased = if (desc.scoring == .biased_sigmoid) "true, false" else if (desc.bf16_logits) "false, true" else "false, false";
    return switch (lang) {
        .metal => fmt(
            \\kernel void {0s}(device const float *logits [[buffer(0)]], device const float *bias [[buffer(1)]], device const float *expert_scale [[buffer(2)]], device uint *ids [[buffer(3)]], device float *weights [[buffer(4)]], constant antfly_route_select_params &p [[buffer(5)]], uint row [[threadgroup_position_in_grid]], ushort lane [[thread_index_in_simdgroup]]) {{
            \\    if (row >= p.rows || p.top_k == 0u || p.top_k > 8u || p.top_k > p.experts) return;
            \\    antfly_route_select_row<{1s}>(logits, bias, p.has_scale != 0u ? expert_scale : nullptr, ids, weights, row, p.experts, p.top_k, p.logit_scale, p.route_scale, uint(lane));
            \\}}
            \\
        , .{ desc.name, biased }),
        .cuda => fmt(
            \\extern "C" __global__ void {0s}(const float *logits, const float *bias, const float *expert_scale, unsigned int *ids, float *weights, unsigned int rows, unsigned int experts, unsigned int top_k, float logit_scale, float route_scale) {{
            \\    if (blockIdx.x >= rows || top_k == 0u || top_k > 8u || top_k > experts) return;
            \\    antfly_route_select_row<{1s}>(logits, bias, expert_scale, ids, weights, blockIdx.x, experts, top_k, logit_scale, route_scale, threadIdx.x & 31u);
            \\}}
            \\
        , .{ desc.name, biased }),
    };
}

pub fn renderReduce(comptime name: []const u8, comptime lang: Lang) []const u8 {
    return switch (lang) {
        .metal => fmt(
            \\kernel void {0s}(device const float *route_output [[buffer(0)]], device const float *weights [[buffer(1)]], device float *output [[buffer(2)]], constant antfly_route_reduce_params &p [[buffer(3)]], device const uint *ids [[buffer(4)]], device const float *expert_scale [[buffer(5)]], uint index [[thread_position_in_grid]]) {{
            \\    antfly_route_reduce_value(route_output, weights, ids, p.has_scale != 0u ? expert_scale : nullptr, output, p.rows, p.top_k, p.dim, index);
            \\}}
            \\
        , .{name}),
        .cuda => fmt(
            \\extern "C" __global__ void {0s}(const float *route_output, const float *weights, float *output, unsigned int rows, unsigned int top_k, unsigned int dim) {{
            \\    antfly_route_reduce_value(route_output, weights, nullptr, nullptr, output, rows, top_k, dim, blockIdx.x * blockDim.x + threadIdx.x);
            \\}}
            \\
        , .{name}),
    };
}

/// The family: helpers, every selector, the reducer.
pub fn renderFamily(comptime selects: []const Select, comptime reduce_name: []const u8, comptime lang: Lang) []const u8 {
    comptime {
        var out: []const u8 = renderHelpers(lang);
        for (selects) |s| out = out ++ renderSelect(s, lang);
        return out ++ renderReduce(reduce_name, lang);
    }
}

pub const family_selects = [_]Select{
    .{ .name = "antfly_route_select_softmax", .scoring = .softmax },
    .{ .name = "antfly_route_select_biased_sigmoid", .scoring = .biased_sigmoid },
    .{ .name = "antfly_route_select_softmax_bf16_logits", .scoring = .softmax, .bf16_logits = true },
};
pub const family_reduce = "antfly_route_reduce";

// ---------------------------------------------------------------------------
// CPU reference.

/// `x` rounded to its nearest BF16 value, ties to even (finite inputs).
pub fn bf16Value(x: f32) f32 {
    var u: u32 = @bitCast(x);
    u +%= 0x7fff + ((u >> 16) & 1);
    u &= 0xffff0000;
    return @bitCast(u);
}

pub fn reference(scoring: Scoring, logits: []const f32, bias: []const f32, logit_scale: f32, route_scale: f32, top_k: usize, ids: []u32, weights: []f32) void {
    referenceLogits(scoring, false, logits, bias, logit_scale, route_scale, top_k, ids, weights);
}

pub fn referenceLogits(scoring: Scoring, bf16_logits: bool, logits: []const f32, bias: []const f32, logit_scale: f32, route_scale: f32, top_k: usize, ids: []u32, weights: []f32) void {
    var chosen: [8]u32 = undefined;
    var score: [8]f32 = undefined;
    for (0..top_k) |slot| {
        var best: f32 = -std.math.floatMax(f32);
        var best_id: u32 = std.math.maxInt(u32);
        for (logits, 0..) |l, e| {
            if (std.mem.indexOfScalar(u32, chosen[0..slot], @intCast(e)) != null) continue;
            const s = if (scoring == .biased_sigmoid) 1.0 / (1.0 + @exp(-l)) + bias[e] else (if (bf16_logits) bf16Value(l) else l) * logit_scale;
            if (s > best or (s == best and e < best_id)) {
                best = s;
                best_id = @intCast(e);
            }
        }
        chosen[slot] = best_id;
        score[slot] = best;
    }
    var total: f32 = 0;
    for (0..top_k) |slot| {
        weights[slot] = if (scoring == .biased_sigmoid) 1.0 / (1.0 + @exp(-logits[chosen[slot]])) else @exp(score[slot] - score[0]);
        total += weights[slot];
    }
    const norm = (if (scoring == .biased_sigmoid) route_scale else 1.0) / total;
    for (0..top_k) |slot| {
        ids[slot] = chosen[slot];
        weights[slot] *= norm;
    }
}

test "route selection picks distinct top experts and normalizes" {
    var logits: [40]f32 = undefined;
    for (&logits, 0..) |*l, i| l.* = @as(f32, @floatFromInt((i * 17) % 40)) * 0.1 - 2.0;
    const bias: [40]f32 = @splat(0);
    var ids: [8]u32 = undefined;
    var weights: [8]f32 = undefined;
    reference(.softmax, &logits, &bias, 1.0, 1.0, 8, &ids, &weights);
    var sum: f32 = 0;
    for (weights) |w| sum += w;
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), sum, 1e-5);
    for (ids[0..7], ids[1..8]) |a, b| try std.testing.expect(logits[a] >= logits[b]);
    reference(.biased_sigmoid, &logits, &bias, 1.0, 2.5, 8, &ids, &weights);
    sum = 0;
    for (weights) |w| sum += w;
    try std.testing.expectApproxEqAbs(@as(f32, 2.5), sum, 1e-5);
}

test "the BF16-logit selector scores each logit at its BF16 value" {
    try std.testing.expectEqual(@as(f32, 1.0), bf16Value(1.0 + 1.0 / 512.0));
    try std.testing.expectEqual(@as(f32, 1.0 + 1.0 / 64.0), bf16Value(1.0 + 3.0 / 256.0));
    // Two logits that differ only below BF16 precision tie, so the lower id wins.
    const logits = [_]f32{ 1.0, 1.0 + 1.0 / 512.0, -1.0, -2.0 };
    const bias: [4]f32 = @splat(0);
    var ids: [2]u32 = undefined;
    var weights: [2]f32 = undefined;
    referenceLogits(.softmax, false, &logits, &bias, 1.0, 1.0, 2, &ids, &weights);
    try std.testing.expectEqual([2]u32{ 1, 0 }, ids);
    referenceLogits(.softmax, true, &logits, &bias, 1.0, 1.0, 2, &ids, &weights);
    try std.testing.expectEqual([2]u32{ 0, 1 }, ids);
    try std.testing.expectEqual(weights[0], weights[1]);
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const source = comptime renderFamily(&family_selects, family_reduce, lang);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_route_select_softmax_bf16_logits(") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_route_select_row<false, true>") != null);
    }
}

test "route selection renders both dialects" {
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const source = comptime renderFamily(&family_selects, family_reduce, lang);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_route_select_row<true, false>") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_route_reduce(") != null);
    }
}
