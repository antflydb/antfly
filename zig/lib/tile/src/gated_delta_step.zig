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

//! One Gated DeltaNet step (`ComputeBackend.gatedDeltaStep`) as one
//! schedule for Metal and CUDA.
//!
//! A workgroup owns one value head `h` and has `head_dim` (D) threads;
//! thread `t` owns value column `t`. For each of `rows` tokens it:
//!
//! 1. Runs the causal depthwise conv (`kernel` taps, SiLU) on its query,
//!    key and value channels, keeping each channel's last `kernel` inputs
//!    in registers. The query and key heads are `h % key_heads` (tiled) or
//!    `h / (value_heads / key_heads)` (grouped).
//! 2. L2-normalizes the query and key heads (`x / sqrt(sum x^2 + 1e-6)`,
//!    query times `1 / sqrt(D)`) through workgroup memory.
//! 3. Advances its state column in key order: `s *= decay`, `mem += s * k`,
//!    then `delta = (v - mem) * beta`, `s += k * delta`, `out += s * q`,
//!    with `decay = exp(-exp(a_log) * softplus(a + dt_bias))` (softplus
//!    linear past 20, `exp` below -20) and `beta = sigmoid(b)`.
//! 4. Normalizes the head's outputs (`rsqrt(mean square + eps)`), times
//!    the norm weight and the gate: `z * sigmoid(z)` or `sigmoid(z)`.
//!
//! State is read from `conv_in`/`recurrent_in` and written to
//! `conv_out`/`recurrent_out`, which must not alias them, so a step run
//! twice gives the same result. Conv history is `[channel][kernel]`, newest
//! last; the recurrent matrix is `[head][key][value]`. The value channels
//! are written by their head; a query/key channel by the first value head
//! that reads it.
//!
//! Launch contract:
//!
//! | kernel | buffers | grid | threads |
//! |--------|---------|------|---------|
//! | step   | mixed, z, beta, a, conv_weight, a_log, dt_bias, norm_weight, conv_in, conv_out, recurrent_in, recurrent_out, output, params | value_heads | D |
//!
//! `params` is `{ rows, key_heads, value_heads, tiled, sigmoid_gate, eps }`
//! (five `uint`s and a `float`).

const std = @import("std");

const fmt = std.fmt.comptimePrint;

pub const Lang = enum { metal, cuda };

pub const GatedDeltaStep = struct {
    name: []const u8,
    head_dim: u32 = 128,
    kernel: u32 = 4,
};

pub const qualified = GatedDeltaStep{ .name = "antfly_gated_delta_step_d128_k4" };

fn Dialect(comptime lang: Lang) type {
    return struct {
        const metal = lang == .metal;
        const shared = if (metal) "threadgroup float" else "__shared__ float";
        const barrier = if (metal) "threadgroup_barrier(mem_flags::mem_threadgroup);" else "__syncthreads();";
        const exp = if (metal) "precise::exp" else "expf";
        const log = if (metal) "precise::log" else "logf";
        const sqrt = if (metal) "precise::sqrt" else "sqrtf";
        const lane_sum = if (metal) "simd_sum(v)" else "antfly_gds_warp_sum(v)";
    };
}

/// The workgroup sum of one value per thread: lane sums, then the warp
/// partials added in warp order by every thread.
fn reduce(comptime lang: Lang, comptime d: u32) []const u8 {
    const D = Dialect(lang);
    const warps = d / 32;
    return fmt(
        \\    {0s} antfly_gds_reduce(float v, {1s} *partial, unsigned t) {{
        \\        v = {2s};
        \\        if ((t & 31u) == 0u) partial[t >> 5] = v;
        \\        {3s}
        \\        float total = 0.0f;
        \\        for (uint w = 0u; w < {4d}u; ++w) total += partial[w];
        \\        {3s}
        \\        return total;
        \\    }}
        \\
    , .{
        if (lang == .metal) "static inline float" else "static __device__ __forceinline__ float",
        if (lang == .metal) "threadgroup float" else "float",
        D.lane_sum,
        D.barrier,
        warps,
    });
}

pub fn render(comptime lang: Lang, comptime spec: GatedDeltaStep) []const u8 {
    comptime {
        if (spec.head_dim % 32 != 0 or spec.head_dim > 1024 or spec.kernel < 2) @compileError("gated delta step: unsupported geometry");
        const D = Dialect(lang);
        const d = spec.head_dim;
        const k = spec.kernel;
        const buf = if (lang == .metal) "device const float *" else "const float *__restrict__ ";
        const out_buf = if (lang == .metal) "device float *" else "float *__restrict__ ";
        const params_t = if (lang == .metal) "constant AntflyGatedDeltaStepParams &p [[buffer(13)]]" else "const AntflyGatedDeltaStepParams p";
        const bind = struct {
            fn at(comptime i: u32) []const u8 {
                return if (lang == .metal) fmt(" [[buffer({d})]]", .{i}) else "";
            }
        }.at;
        const signature = if (lang == .metal) fmt(
            \\kernel void {s}({s}mixed{s}, {s}z{s}, {s}beta{s}, {s}alpha{s}, {s}conv_weight{s}, {s}a_log{s}, {s}dt_bias{s}, {s}norm_weight{s}, {s}conv_in{s}, {s}conv_out{s}, {s}recurrent_in{s}, {s}recurrent_out{s}, {s}output{s}, {s}, uint h [[threadgroup_position_in_grid]], uint t [[thread_position_in_threadgroup]])
        , .{ spec.name, buf, bind(0), buf, bind(1), buf, bind(2), buf, bind(3), buf, bind(4), buf, bind(5), buf, bind(6), buf, bind(7), buf, bind(8), out_buf, bind(9), buf, bind(10), out_buf, bind(11), out_buf, bind(12), params_t }) else fmt(
            \\extern "C" __global__ void __launch_bounds__({d}) {s}({s}mixed, {s}z, {s}beta, {s}alpha, {s}conv_weight, {s}a_log, {s}dt_bias, {s}norm_weight, {s}conv_in, {s}conv_out, {s}recurrent_in, {s}recurrent_out, {s}output, {s})
        , .{ d, spec.name, buf, buf, buf, buf, buf, buf, buf, buf, buf, out_buf, buf, out_buf, out_buf, params_t });
        const prologue = if (lang == .metal) "" else "    const unsigned h = blockIdx.x, t = threadIdx.x;\n";
        const struct_decl =
            \\struct AntflyGatedDeltaStepParams { unsigned int rows; unsigned int key_heads; unsigned int value_heads; unsigned int tiled; unsigned int sigmoid_gate; float eps; };
            \\
        ;
        const warp_sum = if (lang == .cuda)
            \\static __device__ __forceinline__ float antfly_gds_warp_sum(float v) {
            \\    for (int offset = 16; offset; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
            \\    return v;
            \\}
            \\
        else
            "";
        return struct_decl ++ warp_sum ++ reduce(lang, d) ++ signature ++ " {\n" ++ prologue ++ fmt(
            \\    {0s} qs[{1d}];
            \\    {0s} ks[{1d}];
            \\    {0s} partial[{2d}];
            \\    const unsigned key_heads = p.key_heads, value_heads = p.value_heads;
            \\    const unsigned conv_dim = (2u * key_heads + value_heads) * {1d}u;
            \\    const unsigned kh = p.tiled != 0u ? h % key_heads : h / (value_heads / key_heads);
            \\    const unsigned channel[3] = {{ kh * {1d}u + t, (key_heads + kh) * {1d}u + t, (2u * key_heads + h) * {1d}u + t }};
            \\    float history[3][{3d}], weight[3][{3d}];
            \\    for (unsigned i = 0u; i < 3u; ++i) for (unsigned j = 0u; j < {3d}u; ++j) {{
            \\        history[i][j] = conv_in[channel[i] * {3d}u + j];
            \\        weight[i][j] = conv_weight[channel[i] * {3d}u + j];
            \\    }}
            \\    float s[{1d}];
            \\    for (unsigned key = 0u; key < {1d}u; ++key) s[key] = recurrent_in[(h * {1d}u + key) * {1d}u + t];
            \\    const float decay_scale = -{4s}(a_log[h]);
            \\    const float q_scale = 1.0f / {5s}((float){1d});
            \\    for (unsigned r = 0u; r < p.rows; ++r) {{
            \\        float x[3];
            \\        for (unsigned i = 0u; i < 3u; ++i) {{
            \\            const float input = mixed[r * conv_dim + channel[i]];
            \\            float sum = 0.0f;
            \\            for (unsigned j = 0u; j + 1u < {3d}u; ++j) sum += history[i][j + 1u] * weight[i][j];
            \\            sum += input * weight[i][{6d}u];
            \\            for (unsigned j = 0u; j + 1u < {3d}u; ++j) history[i][j] = history[i][j + 1u];
            \\            history[i][{6d}u] = input;
            \\            x[i] = sum / (1.0f + {4s}(-sum));
            \\        }}
            \\        const float q_norm = 1.0f / {5s}(antfly_gds_reduce(x[0] * x[0], partial, t) + 1e-6f);
            \\        const float k_norm = 1.0f / {5s}(antfly_gds_reduce(x[1] * x[1], partial, t) + 1e-6f);
            \\        qs[t] = x[0] * q_norm * q_scale;
            \\        ks[t] = x[1] * k_norm;
            \\        {7s}
            \\        const float b = 1.0f / (1.0f + {4s}(-beta[r * value_heads + h]));
            \\        const float raw = alpha[r * value_heads + h] + dt_bias[h];
            \\        const float soft = raw > 20.0f ? raw : (raw < -20.0f ? {4s}(raw) : {8s}(1.0f + {4s}(raw)));
            \\        const float decay = {4s}(decay_scale * soft);
            \\        float memory = 0.0f;
            \\        for (unsigned key = 0u; key < {1d}u; ++key) {{
            \\            s[key] *= decay;
            \\            memory += s[key] * ks[key];
            \\        }}
            \\        const float delta = (x[2] - memory) * b;
            \\        float o = 0.0f;
            \\        for (unsigned key = 0u; key < {1d}u; ++key) {{
            \\            s[key] += ks[key] * delta;
            \\            o += s[key] * qs[key];
            \\        }}
            \\        {7s}
            \\        const float inv_rms = 1.0f / {5s}(antfly_gds_reduce(o * o, partial, t) / (float){1d} + p.eps);
            \\        const float g = z[(r * value_heads + h) * {1d}u + t];
            \\        const float gate = p.sigmoid_gate != 0u ? 1.0f / (1.0f + {4s}(-g)) : g / (1.0f + {4s}(-g));
            \\        output[(r * value_heads + h) * {1d}u + t] = o * inv_rms * norm_weight[t] * gate;
            \\    }}
            \\    for (unsigned key = 0u; key < {1d}u; ++key) recurrent_out[(h * {1d}u + key) * {1d}u + t] = s[key];
            \\    // A query/key head is written by the first value head that reads it.
            \\    const bool first = p.tiled != 0u ? h < key_heads : h % (value_heads / key_heads) == 0u;
            \\    for (unsigned i = 0u; i < 3u; ++i) {{
            \\        if (i < 2u && !first) continue;
            \\        for (unsigned j = 0u; j < {3d}u; ++j) conv_out[channel[i] * {3d}u + j] = history[i][j];
            \\    }}
            \\}}
            \\
        , .{ D.shared, d, d / 32, k, D.exp, D.sqrt, k - 1, D.barrier, D.log });
    }
}

test "gated delta step renders both dialects" {
    const metal = comptime render(.metal, qualified);
    const cuda = comptime render(.cuda, qualified);
    try std.testing.expect(std.mem.indexOf(u8, metal, "kernel void antfly_gated_delta_step_d128_k4(") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda, "extern \"C\" __global__ void __launch_bounds__(128) antfly_gated_delta_step_d128_k4(") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal, "simd_sum") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda, "__shfl_xor_sync") != null);
}

/// The Metal text as Objective-C string literal lines (the shader source
/// is one concatenated literal in `metal_kernels.m`).
pub fn renderMetalEncoded(comptime spec: GatedDeltaStep) []const u8 {
    comptime {
        @setEvalBranchQuota(400_000);
        const text = render(.metal, spec);
        var out: []const u8 = "";
        var it = std.mem.splitScalar(u8, text, '\n');
        while (it.next()) |line| {
            if (line.len == 0 and it.peek() == null) break;
            var escaped: []const u8 = "";
            for (line) |c| escaped = escaped ++ switch (c) {
                '"' => "\\\"",
                '\\' => "\\\\",
                else => &[_]u8{c},
            };
            out = out ++ "           \"" ++ escaped ++ "\\n\"\n";
        }
        return out;
    }
}

test "gated delta step encodes for the Metal shader literal" {
    const encoded = comptime renderMetalEncoded(qualified);
    try std.testing.expect(std.mem.startsWith(u8, encoded, "           \"struct AntflyGatedDeltaStepParams"));
}
