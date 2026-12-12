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

//! WGSL lowerings for the browser's WebGPU backend, rendered at comptime
//! from tile descriptions like the Metal and CUDA ones.
//!
//! WGSL is the narrowest GPU target: no subgroup operations or `f16`
//! without optional features, 16 KiB of workgroup memory, and barriers in
//! uniform control flow only. These schedules use workgroup memory for every
//! reduction so they run on any WebGPU adapter.
//!
//! Launch contract (bindings in order, params as a uniform):
//!
//! | kernel             | bindings                                   | params                     | grid                              | threads |
//! |--------------------|--------------------------------------------|----------------------------|-----------------------------------|---------|
//! | GEMM `x · wᵀ`      | x f32, w f32, bias, residual, out          | m, n, k, scale bits, epilogue, pad×3 | ceil(n/tile_n), ceil(m/tile_m) | `threads()` |
//! | quantized GEMM     | x f32, w u32 (GGML blocks), bias, residual, out | as GEMM               | ceil(n/tile_n), ceil(m/tile_m)    | `threads()` |
//! | quantized MMV      | x f32, w u32 (GGML blocks), bias, residual, out | as GEMM               | n, m                              | `threads` |
//! | LayerNorm          | x, gamma, beta, out                        | rows, dim, eps bits, pad   | rows                              | `threads` |
//! | RMSNorm            | x, gamma, out                              | rows, dim, eps bits, pad   | rows                              | `threads` |
//! | im2col             | x, (binding 1 unused), out                 | len, channels, time, kernel, stride, pad, out_time, time_major | ceil(len/threads) split over x, y | `threads` |
//! | relative attention | q_content, q_position, k, v, pos, out      | t, heads, width, scale     | ceil(t/queries), heads            | queries * keys |
//! | flash attention    | q, k, v, mask u32, out                     | q_len, kv_len, heads, kv_heads, head_dim, scale, causal, window, has_mask | ceil(q_len/queries), heads, batch | queries * keys |
//! | elementwise        | x, out                                     | len, dim, scale bits, pad  | ceil(len/threads) split over x, y | `threads` |
//! | gated rows (GLU)   | x, out                                     | rows, dim, pad×2           | ceil(rows·dim/threads) over x, y  | `threads` |
//! | strided copy       | x, out                                     | len, offset, pad×2, shape[8], strides[8] | ceil(len/threads) over x, y | `threads` |
//! | add + LayerNorm    | a, b, gamma, beta, sum_out, out            | rows, dim, eps bits, pad   | rows split over x, y              | `threads` |
//! | gated depthwise    | x, w, bias, out                            | rows, dim, kernel, pad     | ceil(rows·dim/threads) over x, y  | `threads` |
//! | row reduction      | x, out                                     | rows, dim, pad×2           | rows split over x, y              | `threads` |
//! | rope               | x, out                                     | len, dim, seq, interleaved, theta f32, pad×3 | ceil(len/threads) over x, y | `threads` |
//! | embedding          | table, ids u32, out                        | rows, dim, pad×2           | ceil(rows·dim/threads) over x, y  | `threads` |
//! | conv2d (NCHW)      | x, w, bias, out                            | batch, in_ch, out_ch, groups, h, w, out_h, out_w, kh, kw, sh, sw, ph, pw, pad×2 | ceil(len/threads) over x, y | `threads` |
//! | argmax             | x, out (index bits in out[0])              | offset, dim                | 1                                 | `threads` |
//!
//! Every GEMM ends in `antfly_epilogue(acc, row, col)`, a switch on
//! `epilogue` (`GemmEpilogue`): one shader per schedule serves plain, bias,
//! bias+ReLU/GELU/SiLU, bias then scale, and bias plus residual.
//!
//! The quantized schedules leave the block format to the caller, which
//! supplies `antfly_dequant` (the inference quant recipes render it).
//!
//! Norm epsilons and im2col geometry are call parameters here rather than
//! comptime constants: one browser shader serves every model, and the WGSL
//! bindings match the runtime's dispatch contract.
//!
//! Relative attention computes `softmax_j(scale * (qc_i · k_j +
//! qp_i · pos_{t-1-i+j})) · v` per head, FastConformer's shifted relative
//! positions, with an online softmax over key tiles.

const std = @import("std");
const gpu = @import("gpu.zig");
const gemm = @import("gemm.zig");
const fexpr = @import("fexpr.zig");
const vmath = @import("vmath.zig");
const norm = @import("norm.zig");

const fmt = std.fmt.comptimePrint;

/// `x · wᵀ` with `w` rows stored as packed GGML blocks of `block_values`
/// values in `block_bytes` bytes, dequantized once per tile into workgroup
/// memory. The format's arithmetic is the caller's: the shader calls
/// `fn antfly_dequant(base: u32, lane: i32) -> f32` (the block at byte
/// `base`), which reads bytes through `antfly_qk_byte`, `antfly_qk_half` and
/// `antfly_qk_word` declared here. The inference quant recipes render it.
pub const QuantGemm = struct {
    name: []const u8,
    block_values: u32,
    block_bytes: u32,
    tile_m: u32 = 64,
    tile_n: u32 = 64,
    /// Each thread accumulates a `reg_m x reg_n` block.
    reg_m: u32 = 4,
    reg_n: u32 = 4,

    pub fn threads(comptime g: QuantGemm) u32 {
        return (g.tile_m / g.reg_m) * (g.tile_n / g.reg_n);
    }

    /// The K step of one tile; every GGML block holds a multiple of it.
    pub const block_k = 32;

    fn check(comptime g: QuantGemm) void {
        if (g.tile_m % g.reg_m != 0 or g.tile_n % g.reg_n != 0) @compileError("tile must divide by the register block");
        if (g.threads() == 0 or g.threads() > 256) @compileError("WebGPU allows at most 256 threads per workgroup");
        if (g.block_values % block_k != 0) @compileError("blocks must hold whole K steps");
        // Two f32 tiles of block_k rows.
        if ((g.tile_m + g.tile_n) * block_k * 4 > 16384) @compileError("tiles exceed 16 KiB of workgroup memory");
        if ((g.tile_n * block_k) % g.threads() != 0 or (g.tile_m * block_k) % g.threads() != 0) @compileError("tile loads must split evenly across threads");
    }
};

/// One output column per workgroup for a single activation row (`m` rows
/// dispatch as the second grid dimension): threads stride K and reduce in
/// workgroup memory. Same block contract as `QuantGemm`.
pub const QuantMmv = struct {
    name: []const u8,
    block_values: u32,
    block_bytes: u32,
    threads: u32 = 128,

    fn check(comptime v: QuantMmv) void {
        if (v.threads == 0 or v.threads > 256 or v.threads & (v.threads - 1) != 0) @compileError("MMV threads must be a power of two up to 256");
    }
};

/// WGSL spellings of the tile expression helpers.
const wgsl_source = fexpr.FExpr.Source{ .gelu = "antfly_tile_gelu", .silu = "antfly_tile_silu", .expand_silu = false };

/// GEMM epilogues, chosen per call by `params.epilogue`: the accumulator,
/// then bias with no activation, ReLU, GELU, SiLU, a scale and a residual.
/// Every GEMM binds `bias` (per column) and `residual` (output-shaped);
/// unused ones may be any buffer.
pub const GemmEpilogue = enum(u32) { none, bias, bias_relu, bias_gelu, bias_silu, bias_scale, bias_residual };

pub fn gemmEpilogueExpr(comptime which: GemmEpilogue) fexpr.FExpr {
    const F = fexpr.FExpr;
    const biased = comptime F.plus(.acc, .bias);
    return comptime switch (which) {
        .none => .acc,
        .bias => biased,
        .bias_relu => F.maxWith(biased, .{ .lit = 0 }),
        .bias_gelu => F.geluOf(biased),
        .bias_silu => F.siluOf(biased),
        .bias_scale => F.times(biased, fexpr.operand("scale")),
        .bias_residual => F.plus(biased, .residual),
    };
}

/// `antfly_epilogue(acc, row, col)` selecting `gemmEpilogueExpr` by
/// `p.epilogue`.
fn gemmEpilogueFunction() []const u8 {
    comptime {
        @setEvalBranchQuota(200_000);
        var cases: []const u8 = "";
        for (@typeInfo(GemmEpilogue).@"enum".field_names, 0..) |field, index| {
            const expr = gemmEpilogueExpr(@field(GemmEpilogue, field)).renderNative(wgsl_source, .{
                .value = "acc",
                .bias = "bias[col]",
                .gate = "",
                .residual = "residual[row * p.n + col]",
                .scale = "bitcast<f32>(p.scale)",
            }, null);
            cases = cases ++ fmt("        case {d}u: {{ return {s}; }}\n", .{ index, expr });
        }
        return "fn antfly_epilogue(acc: f32, row: u32, col: u32) -> f32 {\n    switch p.epilogue {\n" ++ cases ++
            "        default: { return acc; }\n    }\n}\n\n";
    }
}

/// The bindings, params and helpers every GEMM shares.
fn gemmBindings(comptime weight_type: []const u8) []const u8 {
    return fmt(
        \\struct Params {{ m: u32, n: u32, k: u32, scale: u32, epilogue: u32, pad0: u32, pad1: u32, pad2: u32 }};
        \\
        \\@group(0) @binding(0) var<storage, read> x: array<f32>;
        \\@group(0) @binding(1) var<storage, read> w: array<{s}>;
        \\@group(0) @binding(2) var<storage, read> bias: array<f32>;
        \\@group(0) @binding(3) var<storage, read> residual: array<f32>;
        \\@group(0) @binding(4) var<storage, read_write> out: array<f32>;
        \\@group(0) @binding(5) var<uniform> p: Params;
        \\
        \\
    , .{weight_type}) ++ vmath.wgslHelpers() ++ "\n" ++ gemmEpilogueFunction();
}

/// Storage bindings an epilogue reads besides the accumulator, in binding
/// order after the kernel's own inputs: a per-column `bias`, and `gate` and
/// `residual` shaped like the output. A `named("scale")` operand is the
/// params' last word, as f32 bits.
fn epilogueOperands(comptime e: fexpr.FExpr) []const []const u8 {
    comptime {
        var names: []const []const u8 = &.{};
        if (e.uses(.bias)) names = names ++ .{"bias"};
        if (e.uses(.gate)) names = names ++ .{"gate"};
        if (e.uses(.residual)) names = names ++ .{"residual"};
        return names;
    }
}

/// `inputs` then the epilogue operands, then `out` and the params uniform.
fn bindings(comptime inputs: []const [2][]const u8, comptime e: fexpr.FExpr, comptime params: []const u8) []const u8 {
    comptime {
        var text: []const u8 = params ++ "\n\n";
        var slot: u32 = 0;
        for (inputs) |input| {
            text = text ++ fmt("@group(0) @binding({d}) var<storage, read> {s}: array<{s}>;\n", .{ slot, input[0], input[1] });
            slot += 1;
        }
        for (epilogueOperands(e)) |name| {
            text = text ++ fmt("@group(0) @binding({d}) var<storage, read> {s}: array<f32>;\n", .{ slot, name });
            slot += 1;
        }
        return text ++ fmt("@group(0) @binding({d}) var<storage, read_write> out: array<f32>;\n@group(0) @binding({d}) var<uniform> p: Params;\n\n", .{ slot, slot + 1 }) ++ vmath.wgslHelpers() ++ "\n";
    }
}

const quant_byte_helpers =
    \\fn antfly_qk_byte(offset: u32) -> u32 {
    \\    return (w[offset >> 2u] >> ((offset & 3u) * 8u)) & 0xffu;
    \\}
    \\
    \\fn antfly_qk_half(offset: u32) -> f32 {
    \\    return unpack2x16float(antfly_qk_byte(offset) | (antfly_qk_byte(offset + 1u) << 8u)).x;
    \\}
    \\
    \\fn antfly_qk_word(offset: u32) -> u32 {
    \\    return antfly_qk_byte(offset) | (antfly_qk_byte(offset + 1u) << 8u) | (antfly_qk_byte(offset + 2u) << 16u) | (antfly_qk_byte(offset + 3u) << 24u);
    \\}
    \\
;

fn quantBindings() []const u8 {
    return gemmBindings("u32") ++ quant_byte_helpers;
}

/// Flash attention over token rows with heads side by side, the tile
/// `Attention` schedule (online softmax over key tiles; the score matrix is
/// never stored) with the browser's runtime options: a head size up to
/// `max_head_dim`, grouped KV heads, a causal limit offset by
/// `kv_len - q_len` (cached decode), a local window and a per-key mask.
/// A workgroup is `queries` query rows of one head by `keys` keys; each
/// thread owns a strided slice of its row's output.
pub const FlashAttention = struct {
    name: []const u8,
    queries: u32 = 16,
    keys: u32 = 16,
    max_head_dim: u32 = 256,

    fn check(comptime a: FlashAttention) void {
        if (a.queries * a.keys > 256) @compileError("WebGPU allows at most 256 threads per workgroup");
        if (a.max_head_dim % a.keys != 0) @compileError("max_head_dim must divide by the key tile");
    }
};

pub const RelativeAttention = struct {
    name: []const u8,
    head_dim: u32,
    /// Queries and keys per tile; the workgroup is `queries * keys` threads.
    queries: u32 = 16,
    keys: u32 = 16,

    fn check(comptime a: RelativeAttention) void {
        if (a.queries * a.keys > 256) @compileError("WebGPU allows at most 256 threads per workgroup");
        if (a.head_dim % a.keys != 0) @compileError("head_dim must divide by the key tile (one output slice per thread)");
    }
};

fn header(comptime title: []const u8) []const u8 {
    return gpu.license_header ++ "// Generated by `zig build tile-kernel-codegen -- --write` from " ++ title ++ ". Do not edit.\n\n";
}

pub fn renderQuantGemm(comptime g: QuantGemm) []const u8 {
    comptime {
        g.check();
        @setEvalBranchQuota(100_000);
        const bk = QuantGemm.block_k;
        const cols_per = g.tile_n / g.reg_n;
        const a_per = g.tile_m * bk / g.threads();
        const b_per = g.tile_n * bk / g.threads();
        return quantBindings() ++ fmt(
            \\var<workgroup> xs: array<f32, {[xs]d}>;
            \\var<workgroup> ws: array<f32, {[wsz]d}>;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let row0 = group.y * {[tm]d}u;
            \\    let col0 = group.x * {[tn]d}u;
            \\    let tr = tid / {[cp]d}u;
            \\    let tc = tid % {[cp]d}u;
            \\    let blocks = p.k / {[bv]d}u;
            \\    let steps = p.k / {[bk]d}u;
            \\    var acc: array<f32, {[regs]d}>;
            \\    for (var i = 0u; i < {[regs]d}u; i++) {{ acc[i] = 0.0; }}
            \\    for (var step = 0u; step < steps; step++) {{
            \\        let k0 = step * {[bk]d}u;
            \\        let block = k0 / {[bv]d}u;
            \\        let lane0 = i32(k0 % {[bv]d}u);
            \\        // x tile: {[tm]d} rows of {[bk]d} values, stored k-major.
            \\        for (var e = 0u; e < {[ap]d}u; e++) {{
            \\            let idx = tid * {[ap]d}u + e;
            \\            let r = idx / {[bk]d}u;
            \\            let kk = idx % {[bk]d}u;
            \\            let gr = row0 + r;
            \\            var value = 0.0;
            \\            if (gr < p.m) {{ value = x[gr * p.k + k0 + kk]; }}
            \\            xs[kk * {[tm]d}u + r] = value;
            \\        }}
            \\        // w tile: {[bk]d} values of one block per output column, dequantized here.
            \\        for (var e = 0u; e < {[bp]d}u; e++) {{
            \\            let idx = tid * {[bp]d}u + e;
            \\            let c = idx / {[bk]d}u;
            \\            let kk = idx % {[bk]d}u;
            \\            let gc = col0 + c;
            \\            var value = 0.0;
            \\            if (gc < p.n) {{ value = antfly_dequant((gc * blocks + block) * {[bb]d}u, lane0 + i32(kk)); }}
            \\            ws[kk * {[tn]d}u + c] = value;
            \\        }}
            \\        workgroupBarrier();
            \\        for (var kk = 0u; kk < {[bk]d}u; kk++) {{
            \\            var a: array<f32, {[rm]d}>;
            \\            var b: array<f32, {[rn]d}>;
            \\            for (var i = 0u; i < {[rm]d}u; i++) {{ a[i] = xs[kk * {[tm]d}u + tr * {[rm]d}u + i]; }}
            \\            for (var j = 0u; j < {[rn]d}u; j++) {{ b[j] = ws[kk * {[tn]d}u + tc * {[rn]d}u + j]; }}
            \\            for (var i = 0u; i < {[rm]d}u; i++) {{
            \\                for (var j = 0u; j < {[rn]d}u; j++) {{ acc[i * {[rn]d}u + j] = fma(a[i], b[j], acc[i * {[rn]d}u + j]); }}
            \\            }}
            \\        }}
            \\        workgroupBarrier();
            \\    }}
            \\    for (var i = 0u; i < {[rm]d}u; i++) {{
            \\        for (var j = 0u; j < {[rn]d}u; j++) {{
            \\            let gr = row0 + tr * {[rm]d}u + i;
            \\            let gc = col0 + tc * {[rn]d}u + j;
            \\            if (gr < p.m && gc < p.n) {{ out[gr * p.n + gc] = {[store]s}; }}
            \\        }}
            \\    }}
            \\}}
            \\
        , .{
            .name = g.name,
            .threads = g.threads(),
            .xs = g.tile_m * bk,
            .wsz = g.tile_n * bk,
            .tm = g.tile_m,
            .tn = g.tile_n,
            .rm = g.reg_m,
            .rn = g.reg_n,
            .regs = g.reg_m * g.reg_n,
            .cp = cols_per,
            .bk = bk,
            .bv = g.block_values,
            .bb = g.block_bytes,
            .store = "antfly_epilogue(acc[i * " ++ fmt("{d}", .{g.reg_n}) ++ "u + j], gr, gc)",
            .ap = a_per,
            .bp = b_per,
        });
    }
}

pub fn renderQuantMmv(comptime v: QuantMmv) []const u8 {
    comptime {
        v.check();
        return quantBindings() ++ fmt(
            \\var<workgroup> partial: array<f32, {[threads]d}>;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let col = group.x;
            \\    let row = group.y;
            \\    if (col >= p.n || row >= p.m) {{ return; }}
            \\    let blocks = p.k / {[bv]d}u;
            \\    var acc = 0.0;
            \\    for (var k = tid; k < p.k; k += {[threads]d}u) {{
            \\        let base = (col * blocks + k / {[bv]d}u) * {[bb]d}u;
            \\        acc = fma(x[row * p.k + k], antfly_dequant(base, i32(k % {[bv]d}u)), acc);
            \\    }}
            \\    partial[tid] = acc;
            \\    workgroupBarrier();
            \\    for (var stride = {[half]d}u; stride > 0u; stride >>= 1u) {{
            \\        if (tid < stride) {{ partial[tid] += partial[tid + stride]; }}
            \\        workgroupBarrier();
            \\    }}
            \\    if (tid == 0u) {{ out[row * p.n + col] = {[store]s}; }}
            \\}}
            \\
        , .{ .name = v.name, .threads = v.threads, .half = v.threads / 2, .bv = v.block_values, .bb = v.block_bytes, .store = "antfly_epilogue(partial[0], row, col)" });
    }
}

pub fn renderFlashAttention(comptime a: FlashAttention) []const u8 {
    comptime {
        a.check();
        @setEvalBranchQuota(100_000);
        return header("the tile FlashAttention `" ++ a.name ++ "` (lib/tile/src/wgsl.zig)") ++ fmt(
            \\struct Params {{
            \\    q_len: u32, kv_len: u32, heads: u32, kv_heads: u32,
            \\    head_dim: u32, scale: f32, causal: u32, window: u32,
            \\    has_mask: u32, pad0: u32, pad1: u32, pad2: u32,
            \\}};
            \\
            \\@group(0) @binding(0) var<storage, read> q: array<f32>;
            \\@group(0) @binding(1) var<storage, read> k: array<f32>;
            \\@group(0) @binding(2) var<storage, read> v: array<f32>;
            \\@group(0) @binding(3) var<storage, read> mask: array<u32>;
            \\@group(0) @binding(4) var<storage, read_write> out: array<f32>;
            \\@group(0) @binding(5) var<uniform> p: Params;
            \\
            \\const NEG: f32 = -3.402823e38;
            \\var<workgroup> scores: array<f32, {[tile]d}>;
            \\
            \\fn visible(i: u32, j: u32, b: u32) -> bool {{
            \\    let at = i + p.kv_len - p.q_len;
            \\    if (p.causal != 0u && j > at) {{ return false; }}
            \\    if (p.window != 0u && max(at, j) - min(at, j) >= p.window) {{ return false; }}
            \\    return p.has_mask == 0u || mask[b * p.kv_len + j] != 0u;
            \\}}
            \\
            \\@compute @workgroup_size({[keys]d}, {[queries]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_id) lid: vec3<u32>) {{
            \\    let h = group.y;
            \\    let b = group.z;
            \\    let qi = lid.y;
            \\    let tx = lid.x;
            \\    let i = group.x * {[queries]d}u + qi;
            \\    let live = i < p.q_len;
            \\    let d = p.head_dim;
            \\    let kvh = h / (p.heads / p.kv_heads);
            \\    let q_row = ((b * p.q_len + i) * p.heads + h) * d;
            \\    var o: array<f32, {[per]d}>;
            \\    for (var e = 0u; e < {[per]d}u; e++) {{ o[e] = 0.0; }}
            \\    var m = NEG;
            \\    var l = 0.0;
            \\    for (var k0 = 0u; k0 < p.kv_len; k0 += {[keys]d}u) {{
            \\        let j = k0 + tx;
            \\        var s = NEG;
            \\        if (live && j < p.kv_len && visible(i, j, b)) {{
            \\            let k_row = ((b * p.kv_len + j) * p.kv_heads + kvh) * d;
            \\            var dot = 0.0;
            \\            for (var e = 0u; e < d; e++) {{ dot = fma(q[q_row + e], k[k_row + e], dot); }}
            \\            s = dot * p.scale;
            \\        }}
            \\        scores[qi * {[keys]d}u + tx] = s;
            \\        workgroupBarrier();
            \\        var mx = m;
            \\        for (var c = 0u; c < {[keys]d}u; c++) {{ mx = max(mx, scores[qi * {[keys]d}u + c]); }}
            \\        if (mx > NEG) {{
            \\            let corr = select(exp(m - mx), 0.0, m <= NEG);
            \\            var total = 0.0;
            \\            for (var e = 0u; e < {[per]d}u; e++) {{ o[e] = o[e] * corr; }}
            \\            for (var c = 0u; c < {[keys]d}u; c++) {{
            \\                let sc = scores[qi * {[keys]d}u + c];
            \\                if (sc <= NEG) {{ continue; }}
            \\                let pr = exp(sc - mx);
            \\                total += pr;
            \\                let v_row = ((b * p.kv_len + k0 + c) * p.kv_heads + kvh) * d;
            \\                for (var e = 0u; e < {[per]d}u; e++) {{
            \\                    let col = tx + {[keys]d}u * e;
            \\                    if (col < d) {{ o[e] = fma(pr, v[v_row + col], o[e]); }}
            \\                }}
            \\            }}
            \\            l = l * corr + total;
            \\            m = mx;
            \\        }}
            \\        workgroupBarrier();
            \\    }}
            \\    if (!live) {{ return; }}
            \\    // A row with every key masked attends to nothing.
            \\    let inv = select(0.0, 1.0 / l, l > 0.0);
            \\    for (var e = 0u; e < {[per]d}u; e++) {{
            \\        let col = tx + {[keys]d}u * e;
            \\        if (col < d) {{ out[q_row + col] = o[e] * inv; }}
            \\    }}
            \\}}
            \\
        , .{
            .name = a.name,
            .queries = a.queries,
            .keys = a.keys,
            .tile = a.queries * a.keys,
            .per = a.max_head_dim / a.keys,
        });
    }
}

pub fn renderRelativeAttention(comptime a: RelativeAttention) []const u8 {
    comptime {
        a.check();
        @setEvalBranchQuota(100_000);
        const per = a.head_dim / a.keys;
        return header("the tile RelativeAttention `" ++ a.name ++ "` (lib/tile/src/wgsl.zig)") ++ fmt(
            \\struct Params {{ t: u32, heads: u32, width: u32, scale: f32 }};
            \\
            \\@group(0) @binding(0) var<storage, read> qc: array<f32>;
            \\@group(0) @binding(1) var<storage, read> qp: array<f32>;
            \\@group(0) @binding(2) var<storage, read> k: array<f32>;
            \\@group(0) @binding(3) var<storage, read> v: array<f32>;
            \\@group(0) @binding(4) var<storage, read> pos: array<f32>;
            \\@group(0) @binding(5) var<storage, read_write> out: array<f32>;
            \\@group(0) @binding(6) var<uniform> p: Params;
            \\
            \\const NEG: f32 = -3.402823e38;
            \\var<workgroup> scores: array<f32, {[tile]d}>;
            \\
            \\@compute @workgroup_size({[keys]d}, {[queries]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_id) lid: vec3<u32>) {{
            \\    let h = group.y;
            \\    let qi = lid.y;
            \\    let tx = lid.x;
            \\    let i = group.x * {[queries]d}u + qi;
            \\    let live = i < p.t;
            \\    let col = h * {[d]d}u;
            \\    var o: array<f32, {[per]d}>;
            \\    for (var e = 0u; e < {[per]d}u; e++) {{ o[e] = 0.0; }}
            \\    var m = NEG;
            \\    var l = 0.0;
            \\    for (var k0 = 0u; k0 < p.t; k0 += {[keys]d}u) {{
            \\        let j = k0 + tx;
            \\        var s = NEG;
            \\        if (live && j < p.t) {{
            \\            let r = p.t - 1u - i + j;
            \\            var dot = 0.0;
            \\            for (var e = 0u; e < {[d]d}u; e++) {{
            \\                dot = fma(qc[i * p.width + col + e], k[j * p.width + col + e], dot);
            \\                dot = fma(qp[i * p.width + col + e], pos[r * p.width + col + e], dot);
            \\            }}
            \\            s = dot * p.scale;
            \\        }}
            \\        scores[qi * {[keys]d}u + tx] = s;
            \\        workgroupBarrier();
            \\        var mx = m;
            \\        for (var c = 0u; c < {[keys]d}u; c++) {{ mx = max(mx, scores[qi * {[keys]d}u + c]); }}
            \\        if (mx > NEG) {{
            \\            let corr = select(exp(m - mx), 0.0, m <= NEG);
            \\            var total = 0.0;
            \\            for (var e = 0u; e < {[per]d}u; e++) {{ o[e] = o[e] * corr; }}
            \\            for (var c = 0u; c < {[keys]d}u; c++) {{
            \\                let sc = scores[qi * {[keys]d}u + c];
            \\                if (sc <= NEG) {{ continue; }}
            \\                let pr = exp(sc - mx);
            \\                total += pr;
            \\                let row = (k0 + c) * p.width + col;
            \\                for (var e = 0u; e < {[per]d}u; e++) {{ o[e] = fma(pr, v[row + tx + {[keys]d}u * e], o[e]); }}
            \\            }}
            \\            l = l * corr + total;
            \\            m = mx;
            \\        }}
            \\        workgroupBarrier();
            \\    }}
            \\    if (!live) {{ return; }}
            \\    let inv = select(0.0, 1.0 / l, l > 0.0);
            \\    for (var e = 0u; e < {[per]d}u; e++) {{ out[i * p.width + col + tx + {[keys]d}u * e] = o[e] * inv; }}
            \\}}
            \\
        , .{
            .name = a.name,
            .queries = a.queries,
            .keys = a.keys,
            .tile = a.queries * a.keys,
            .d = a.head_dim,
            .per = per,
        });
    }
}

/// `x · wᵀ` (row-major `x [m, k]`, `w [n, k]`), register-tiled. Only the
/// plain accumulator epilogue lowers here; the browser applies bias and
/// activations as separate operations.
pub fn renderGemm(comptime g: gemm.Gemm) []const u8 {
    comptime {
        if (g.epilogue != .acc) @compileError("WGSL GEMMs choose their epilogue per call (GemmEpilogue)");
        if (g.threads() == 0 or g.threads() > 256) @compileError("WebGPU allows at most 256 threads per workgroup");
        if ((g.tile_m + g.tile_n) * g.tile_k * 4 > 16384) @compileError("tiles exceed 16 KiB of workgroup memory");
        @setEvalBranchQuota(100_000);
        const cols_per = g.tile_n / g.reg_n;
        return header("the tile Gemm `" ++ g.name ++ "` (lib/tile/src/gemm.zig)") ++
            gemmBindings("f32") ++ fmt(
            \\var<workgroup> xs: array<f32, {[xs]d}>;
            \\var<workgroup> ws: array<f32, {[wsz]d}>;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let row0 = group.y * {[tm]d}u;
            \\    let col0 = group.x * {[tn]d}u;
            \\    let tr = tid / {[cp]d}u;
            \\    let tc = tid % {[cp]d}u;
            \\    var acc: array<f32, {[regs]d}>;
            \\    for (var i = 0u; i < {[regs]d}u; i++) {{ acc[i] = 0.0; }}
            \\    for (var k0 = 0u; k0 < p.k; k0 += {[tk]d}u) {{
            \\        for (var idx = tid; idx < {[tm]d}u * {[tk]d}u; idx += {[threads]d}u) {{
            \\            let r = idx / {[tk]d}u;
            \\            let kk = idx % {[tk]d}u;
            \\            let gr = row0 + r;
            \\            let gk = k0 + kk;
            \\            var value = 0.0;
            \\            if (gr < p.m && gk < p.k) {{ value = x[gr * p.k + gk]; }}
            \\            xs[kk * {[tm]d}u + r] = value;
            \\        }}
            \\        for (var idx = tid; idx < {[tn]d}u * {[tk]d}u; idx += {[threads]d}u) {{
            \\            let c = idx / {[tk]d}u;
            \\            let kk = idx % {[tk]d}u;
            \\            let gc = col0 + c;
            \\            let gk = k0 + kk;
            \\            var value = 0.0;
            \\            if (gc < p.n && gk < p.k) {{ value = w[gc * p.k + gk]; }}
            \\            ws[kk * {[tn]d}u + c] = value;
            \\        }}
            \\        workgroupBarrier();
            \\        for (var kk = 0u; kk < {[tk]d}u; kk++) {{
            \\            var a: array<f32, {[rm]d}>;
            \\            var b: array<f32, {[rn]d}>;
            \\            for (var i = 0u; i < {[rm]d}u; i++) {{ a[i] = xs[kk * {[tm]d}u + tr * {[rm]d}u + i]; }}
            \\            for (var j = 0u; j < {[rn]d}u; j++) {{ b[j] = ws[kk * {[tn]d}u + tc * {[rn]d}u + j]; }}
            \\            for (var i = 0u; i < {[rm]d}u; i++) {{
            \\                for (var j = 0u; j < {[rn]d}u; j++) {{ acc[i * {[rn]d}u + j] = fma(a[i], b[j], acc[i * {[rn]d}u + j]); }}
            \\            }}
            \\        }}
            \\        workgroupBarrier();
            \\    }}
            \\    for (var i = 0u; i < {[rm]d}u; i++) {{
            \\        for (var j = 0u; j < {[rn]d}u; j++) {{
            \\            let gr = row0 + tr * {[rm]d}u + i;
            \\            let gc = col0 + tc * {[rn]d}u + j;
            \\            if (gr < p.m && gc < p.n) {{ out[gr * p.n + gc] = {[store]s}; }}
            \\        }}
            \\    }}
            \\}}
            \\
        , .{
            .name = g.name,
            .threads = g.threads(),
            .xs = g.tile_m * g.tile_k,
            .wsz = g.tile_n * g.tile_k,
            .tm = g.tile_m,
            .tn = g.tile_n,
            .tk = g.tile_k,
            .rm = g.reg_m,
            .rn = g.reg_n,
            .regs = g.reg_m * g.reg_n,
            .cp = cols_per,
            .store = "antfly_epilogue(acc[i * " ++ fmt("{d}", .{g.reg_n}) ++ "u + j], gr, gc)",
        });
    }
}

/// Workgroup tree sum of `value` into `slot[0]`; every thread reads it after.
fn treeSum(comptime threads: u32, comptime value: []const u8, comptime out: []const u8) []const u8 {
    return fmt(
        \\    red[tid] = {[value]s};
        \\    workgroupBarrier();
        \\    for (var stride = {[half]d}u; stride > 0u; stride >>= 1u) {{
        \\        if (tid < stride) {{ red[tid] += red[tid + stride]; }}
        \\        workgroupBarrier();
        \\    }}
        \\    let {[out]s} = red[0];
        \\    workgroupBarrier();
        \\
    , .{ .value = value, .half = threads / 2, .out = out });
}

fn checkNormThreads(comptime threads: u32) void {
    if (threads == 0 or threads > 256 or threads & (threads - 1) != 0) @compileError("WGSL norm threads must be a power of two up to 256");
}

/// Centered two-pass LayerNorm (mean, then the variance of the centered
/// values), as the CPU and Metal/CUDA lowerings compute it.
pub fn renderLayerNorm(comptime ln: norm.LayerNorm) []const u8 {
    comptime {
        checkNormThreads(ln.threads);
        return header("the tile LayerNorm `" ++ ln.name ++ "` (lib/tile/src/norm.zig)") ++ fmt(
            \\struct Params {{ rows: u32, dim: u32, eps_bits: u32, pad: u32 }};
            \\
            \\@group(0) @binding(0) var<storage, read> x: array<f32>;
            \\@group(0) @binding(1) var<storage, read> gamma: array<f32>;
            \\@group(0) @binding(2) var<storage, read> beta: array<f32>;
            \\@group(0) @binding(3) var<storage, read_write> out: array<f32>;
            \\@group(0) @binding(4) var<uniform> p: Params;
            \\
            \\var<workgroup> red: array<f32, {[threads]d}>;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let row = group.x;
            \\    let base = row * p.dim;
            \\    let live = row < p.rows;
            \\    var s = 0.0;
            \\    if (live) {{ for (var c = tid; c < p.dim; c += {[threads]d}u) {{ s += x[base + c]; }} }}
            \\{[sum]s}    let mean = sum / f32(p.dim);
            \\    var q = 0.0;
            \\    if (live) {{ for (var c = tid; c < p.dim; c += {[threads]d}u) {{ let d = x[base + c] - mean; q += d * d; }} }}
            \\{[sq]s}    if (!live) {{ return; }}
            \\    let inv = inverseSqrt(sq / f32(p.dim) + bitcast<f32>(p.eps_bits));
            \\    for (var c = tid; c < p.dim; c += {[threads]d}u) {{ out[base + c] = (x[base + c] - mean) * inv * gamma[c] + beta[c]; }}
            \\}}
            \\
        , .{ .name = ln.name, .threads = ln.threads, .sum = treeSum(ln.threads, "s", "sum"), .sq = treeSum(ln.threads, "q", "sq") });
    }
}

/// Uncentered RMS normalization: one sum of squares.
pub fn renderRmsNorm(comptime rn: norm.RmsNorm) []const u8 {
    comptime {
        checkNormThreads(rn.threads);
        return header("the tile RmsNorm `" ++ rn.name ++ "` (lib/tile/src/norm.zig)") ++ fmt(
            \\struct Params {{ rows: u32, dim: u32, eps_bits: u32, pad: u32 }};
            \\
            \\@group(0) @binding(0) var<storage, read> x: array<f32>;
            \\@group(0) @binding(1) var<storage, read> gamma: array<f32>;
            \\@group(0) @binding(2) var<storage, read_write> out: array<f32>;
            \\@group(0) @binding(3) var<uniform> p: Params;
            \\
            \\var<workgroup> red: array<f32, {[threads]d}>;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let row = group.x;
            \\    let base = row * p.dim;
            \\    let live = row < p.rows;
            \\    var q = 0.0;
            \\    if (live) {{ for (var c = tid; c < p.dim; c += {[threads]d}u) {{ let v = x[base + c]; q += v * v; }} }}
            \\{[sq]s}    if (!live) {{ return; }}
            \\    let inv = inverseSqrt(sq / f32(p.dim) + bitcast<f32>(p.eps_bits));
            \\    for (var c = tid; c < p.dim; c += {[threads]d}u) {{ out[base + c] = (x[base + c] * inv) * gamma[c]; }}
            \\}}
            \\
        , .{ .name = rn.name, .threads = rn.threads, .sq = treeSum(rn.threads, "q", "sq") });
    }
}

/// `layout.Im2col` with its geometry (kernel, stride, padding, layout and a
/// batch of sequences) taken from the call: one row per output time step,
/// `channels * kernel` taps, zero padding.
pub fn renderIm2col(comptime name: []const u8, comptime threads: u32) []const u8 {
    comptime {
        if (threads == 0 or threads > 256) @compileError("WebGPU allows at most 256 threads per workgroup");
        return header("the tile Im2col layout (lib/tile/src/layout.zig), call-time geometry") ++ fmt(
            \\struct Params {{ len: u32, channels: u32, time: u32, kernel: u32, stride: u32, padding: u32, out_time: u32, time_major: u32 }};
            \\
            \\@group(0) @binding(0) var<storage, read> x: array<f32>;
            \\@group(0) @binding(2) var<storage, read_write> out: array<f32>;
            \\@group(0) @binding(3) var<uniform> p: Params;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * {[threads]d}u + gid.x;
            \\    if (i >= p.len) {{ return; }}
            \\    let tap = i % p.kernel;
            \\    let channel = (i / p.kernel) % p.channels;
            \\    let row = i / (p.channels * p.kernel);
            \\    let sequence = row / p.out_time;
            \\    let at = (row % p.out_time) * p.stride + tap;
            \\    var value = 0.0;
            \\    if (at >= p.padding && at - p.padding < p.time) {{
            \\        let t = at - p.padding;
            \\        value = x[select((sequence * p.channels + channel) * p.time + t, (sequence * p.time + t) * p.channels + channel, p.time_major != 0u)];
            \\    }}
            \\    out[i] = value;
            \\}}
            \\
        , .{ .name = name, .threads = threads });
    }
}

// ---------------------------------------------------------------------------
// Elementwise, layout and row kernels. Every one binds its storage inputs in
// order, then `out`, then the params uniform last, so one host dispatcher
// runs them all (`gpu_kernel`).

/// One expression per element: `out[i] = expr(value[i])` with an optional
/// per-column `bias[i % dim]`, `gate[i]` and `residual[i]`, and a
/// `named("scale")` call parameter. The grid is `ceil(len/threads)` groups
/// split over x and y.
pub const Elementwise = struct {
    name: []const u8,
    expr: fexpr.FExpr,
    threads: u32 = 256,
};

pub fn renderElementwise(comptime e: Elementwise) []const u8 {
    comptime {
        @setEvalBranchQuota(100_000);
        const body = e.expr.renderNative(wgsl_source, .{
            .value = "value[i]",
            .bias = "bias[i % p.dim]",
            .gate = "gate[i]",
            .residual = "residual[i]",
            .scale = "bitcast<f32>(p.scale)",
        }, null);
        return header("the tile Elementwise `" ++ e.name ++ "` (lib/tile/src/wgsl.zig)") ++
            bindings(&.{.{ "value", "f32" }}, e.expr, "struct Params { len: u32, dim: u32, scale: u32, pad: u32 };") ++ fmt(
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * {[threads]d}u + gid.x;
            \\    if (i >= p.len) {{ return; }}
            \\    out[i] = {[body]s};
            \\}}
            \\
        , .{ .name = e.name, .threads = e.threads, .body = body });
    }
}

/// A gated linear unit over the two halves of `[rows, 2 * dim]` rows:
/// `out[r, c] = expr(x[r, c], gate = x[r, dim + c])`.
pub fn renderGatedRows(comptime name: []const u8, comptime expr: fexpr.FExpr) []const u8 {
    comptime {
        @setEvalBranchQuota(100_000);
        const body = expr.renderNative(wgsl_source, .{
            .value = "x[r * 2u * p.dim + c]",
            .bias = "",
            .gate = "x[r * 2u * p.dim + p.dim + c]",
            .residual = "",
            .scale = "",
        }, null);
        return header("the gated rows `" ++ name ++ "` (lib/tile/src/wgsl.zig)") ++
            bindings(&.{.{ "x", "f32" }}, .acc, "struct Params { rows: u32, dim: u32, pad0: u32, pad1: u32 };") ++ fmt(
            \\@compute @workgroup_size(256)
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * 256u + gid.x;
            \\    if (i >= p.rows * p.dim) {{ return; }}
            \\    let r = i / p.dim;
            \\    let c = i % p.dim;
            \\    out[i] = {[body]s};
            \\}}
            \\
        , .{ .name = name, .body = body });
    }
}

/// The tile `Copy` layout kernel as a strided gather of up to six axes:
/// output element (c0 .. c5) of shape `shape` reads
/// `x[offset + sum(c_k * strides_k)]`. Slices, transposes and broadcasts
/// (zero strides) are all such gathers.
pub const max_copy_rank = 6;

pub fn renderCopy(comptime name: []const u8) []const u8 {
    comptime {
        return header("the tile Copy layout `" ++ name ++ "` (lib/tile/src/layout.zig), strided") ++
            bindings(&.{.{ "x", "f32" }}, .acc,
                \\struct Params {
                \\    len: u32, offset: u32, pad0: u32, pad1: u32,
                \\    shape: array<vec4<u32>, 2>,
                \\    strides: array<vec4<u32>, 2>,
                \\};
            ) ++ fmt(
            \\@compute @workgroup_size(256)
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * 256u + gid.x;
            \\    if (i >= p.len) {{ return; }}
            \\    var rest = i;
            \\    var at = p.offset;
            \\    for (var axis = 5; axis >= 0; axis--) {{
            \\        let size = p.shape[axis / 4][axis % 4];
            \\        at += (rest % size) * p.strides[axis / 4][axis % 4];
            \\        rest /= size;
            \\    }}
            \\    out[i] = x[at];
            \\}}
            \\
        , .{ .name = name });
    }
}

/// The tile LayerNorm after a residual add: `sum = a + b` and
/// `out = LayerNorm(sum)`, both written (the normalization epilogue).
pub fn renderAddLayerNorm(comptime ln: norm.LayerNorm) []const u8 {
    comptime {
        checkNormThreads(ln.threads);
        return header("the tile LayerNorm `" ++ ln.name ++ "` after a residual add (lib/tile/src/norm.zig)") ++ fmt(
            \\struct Params {{ rows: u32, dim: u32, eps_bits: u32, pad: u32 }};
            \\
            \\@group(0) @binding(0) var<storage, read> a: array<f32>;
            \\@group(0) @binding(1) var<storage, read> b: array<f32>;
            \\@group(0) @binding(2) var<storage, read> gamma: array<f32>;
            \\@group(0) @binding(3) var<storage, read> beta: array<f32>;
            \\@group(0) @binding(4) var<storage, read_write> sum_out: array<f32>;
            \\@group(0) @binding(5) var<storage, read_write> out: array<f32>;
            \\@group(0) @binding(6) var<uniform> p: Params;
            \\
            \\var<workgroup> red: array<f32, {[threads]d}>;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let row = group.y * grid.x + group.x;
            \\    let base = row * p.dim;
            \\    let live = row < p.rows;
            \\    var s = 0.0;
            \\    if (live) {{
            \\        for (var c = tid; c < p.dim; c += {[threads]d}u) {{
            \\            let v = a[base + c] + b[base + c];
            \\            sum_out[base + c] = v;
            \\            s += v;
            \\        }}
            \\    }}
            \\{[sum]s}    let mean = sum / f32(p.dim);
            \\    var q = 0.0;
            \\    if (live) {{ for (var c = tid; c < p.dim; c += {[threads]d}u) {{ let d = a[base + c] + b[base + c] - mean; q += d * d; }} }}
            \\{[sq]s}    if (!live) {{ return; }}
            \\    let inv = inverseSqrt(sq / f32(p.dim) + bitcast<f32>(p.eps_bits));
            \\    for (var c = tid; c < p.dim; c += {[threads]d}u) {{ out[base + c] = (a[base + c] + b[base + c] - mean) * inv * gamma[c] + beta[c]; }}
            \\}}
            \\
        , .{ .name = ln.name, .threads = ln.threads, .sum = treeSum(ln.threads, "s", "sum"), .sq = treeSum(ln.threads, "q", "sq") });
    }
}

/// The Conformer convolution module's core on time-major rows: a GLU over
/// the halves of `x [rows, 2 * dim]`, a centered depthwise convolution of
/// `kernel` taps (`w [dim, kernel]`, batch norm folded in, plus `bias`),
/// then SiLU. Rows outside the recording read zero.
pub fn renderGatedDepthwiseSilu(comptime name: []const u8) []const u8 {
    comptime {
        return header("the Conformer convolution core `" ++ name ++ "` (lib/tile/src/wgsl.zig)") ++
            bindings(&.{ .{ "x", "f32" }, .{ "w", "f32" }, .{ "bias", "f32" } }, .acc, "struct Params { rows: u32, dim: u32, kernel: u32, pad: u32 };") ++ fmt(
            \\@compute @workgroup_size(256)
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * 256u + gid.x;
            \\    if (i >= p.rows * p.dim) {{ return; }}
            \\    let r = i32(i / p.dim);
            \\    let c = i % p.dim;
            \\    let half = i32((p.kernel - 1u) / 2u);
            \\    var acc = bias[c];
            \\    for (var j = 0u; j < p.kernel; j++) {{
            \\        let t = r + i32(j) - half;
            \\        if (t < 0 || t >= i32(p.rows)) {{ continue; }}
            \\        let row = u32(t) * 2u * p.dim;
            \\        let gated = x[row + c] / (1.0 + exp(-x[row + p.dim + c]));
            \\        acc = fma(w[c * p.kernel + j], gated, acc);
            \\    }}
            \\    out[i] = antfly_tile_silu(acc);
            \\}}
            \\
        , .{ .name = name });
    }
}

/// Direct 2-D convolution over NCHW `x` with `w` `[out_ch, in_ch / groups,
/// kh, kw]` and a per-channel bias, one thread per output element. Covers
/// dense, depthwise (`groups == in_ch`) and pointwise kernels: the
/// FastConformer subsampling stem is small enough that direct loops beat an
/// unfold.
pub fn renderConv2d(comptime name: []const u8) []const u8 {
    comptime {
        return header("the 2-D convolution `" ++ name ++ "` (lib/tile/src/wgsl.zig)") ++
            bindings(&.{ .{ "x", "f32" }, .{ "w", "f32" }, .{ "bias", "f32" } }, .acc,
                \\struct Params {
                \\    batch: u32, in_ch: u32, out_ch: u32, groups: u32,
                \\    h: u32, w: u32, out_h: u32, out_w: u32,
                \\    kh: u32, kw: u32, sh: u32, sw: u32,
                \\    ph: u32, pw: u32, pad0: u32, pad1: u32,
                \\};
            ) ++ fmt(
            \\@compute @workgroup_size(256)
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * 256u + gid.x;
            \\    let plane = p.out_h * p.out_w;
            \\    if (i >= p.batch * p.out_ch * plane) {{ return; }}
            \\    let ox = i % p.out_w;
            \\    let oy = (i / p.out_w) % p.out_h;
            \\    let oc = (i / plane) % p.out_ch;
            \\    let n = i / (plane * p.out_ch);
            \\    let in_per_group = p.in_ch / p.groups;
            \\    let first_in = (oc / (p.out_ch / p.groups)) * in_per_group;
            \\    var acc = bias[oc];
            \\    for (var ic = 0u; ic < in_per_group; ic++) {{
            \\        let x_base = (n * p.in_ch + first_in + ic) * p.h;
            \\        let w_base = (oc * in_per_group + ic) * p.kh;
            \\        for (var ky = 0u; ky < p.kh; ky++) {{
            \\            let iy = i32(oy * p.sh + ky) - i32(p.ph);
            \\            if (iy < 0 || iy >= i32(p.h)) {{ continue; }}
            \\            for (var kx = 0u; kx < p.kw; kx++) {{
            \\                let ix = i32(ox * p.sw + kx) - i32(p.pw);
            \\                if (ix < 0 || ix >= i32(p.w)) {{ continue; }}
            \\                acc = fma(w[(w_base + ky) * p.kw + kx], x[(x_base + u32(iy)) * p.w + u32(ix)], acc);
            \\            }}
            \\        }}
            \\    }}
            \\    out[i] = acc;
            \\}}
            \\
        , .{ .name = name });
    }
}

/// Row reductions over the last axis, one workgroup per row (rows split
/// over x and y): softmax, log-softmax, sum, max and mean.
pub const RowReduce = enum { softmax, log_softmax, sum, max, mean };

pub fn renderRowReduce(comptime name: []const u8, comptime kind: RowReduce) []const u8 {
    comptime {
        const threads = 256;
        const finish = switch (kind) {
            .softmax =>
            \\    for (var c = tid; c < p.dim; c += 256u) { out[base + c] = exp(x[base + c] - mx) / total; }
            ,
            .log_softmax =>
            \\    for (var c = tid; c < p.dim; c += 256u) { out[base + c] = x[base + c] - mx - log(total); }
            ,
            .sum => "    if (tid == 0u) { out[row] = total; }",
            .max => "    if (tid == 0u) { out[row] = mx; }",
            .mean => "    if (tid == 0u) { out[row] = total / f32(p.dim); }",
        };
        const needs_max = kind != .sum and kind != .mean;
        const needs_sum = kind != .max;
        const sum_value = if (kind == .softmax or kind == .log_softmax) "exp(x[base + c] - mx)" else "x[base + c]";
        return header("the row reduction `" ++ name ++ "` (lib/tile/src/rows.zig)") ++
            bindings(&.{.{ "x", "f32" }}, .acc, "struct Params { rows: u32, dim: u32, pad0: u32, pad1: u32 };") ++ fmt(
            \\var<workgroup> red: array<f32, {[threads]d}>;
            \\
            \\@compute @workgroup_size({[threads]d})
            \\fn {[name]s}(@builtin(workgroup_id) group: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let row = group.y * grid.x + group.x;
            \\    let live = row < p.rows;
            \\    let base = row * p.dim;
            \\{[max]s}{[sum]s}    if (!live) {{ return; }}
            \\{[finish]s}
            \\}}
            \\
        , .{
            .name = name,
            .threads = threads,
            .max = if (needs_max) fmt(
                \\    var m = -3.402823e38;
                \\    if (live) {{ for (var c = tid; c < p.dim; c += 256u) {{ m = max(m, x[base + c]); }} }}
                \\    red[tid] = m;
                \\    workgroupBarrier();
                \\    for (var stride = 128u; stride > 0u; stride >>= 1u) {{
                \\        if (tid < stride) {{ red[tid] = max(red[tid], red[tid + stride]); }}
                \\        workgroupBarrier();
                \\    }}
                \\    let mx = red[0];
                \\    workgroupBarrier();
                \\
            , .{}) else "",
            .sum = if (needs_sum) fmt(
                \\    var s = 0.0;
                \\    if (live) {{ for (var c = tid; c < p.dim; c += 256u) {{ s += {[value]s}; }} }}
                \\{[tree]s}
            , .{ .value = sum_value, .tree = treeSum(threads, "s", "total") }) else "",
            .finish = finish,
        });
    }
}

/// Rotary positions over `[rows, dim]` rows of `seq`-position sequences:
/// rotate-half pairs (`d`, `d + dim/2`), or adjacent pairs with
/// `interleaved`, at angle `pos / theta^(2 pair / dim)`.
pub fn renderRope(comptime name: []const u8) []const u8 {
    comptime {
        return header("the rotary embedding `" ++ name ++ "` (lib/tile/src/wgsl.zig)") ++
            bindings(&.{.{ "x", "f32" }}, .acc, "struct Params { len: u32, dim: u32, seq: u32, interleaved: u32, theta: f32, pad0: u32, pad1: u32, pad2: u32 };") ++ fmt(
            \\@compute @workgroup_size(256)
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * 256u + gid.x;
            \\    if (i >= p.len) {{ return; }}
            \\    let d = i % p.dim;
            \\    let half = p.dim / 2u;
            \\    let interleaved = p.interleaved != 0u;
            \\    let pair = select(d % half, d / 2u, interleaved);
            \\    let other = select(select(d + half, d - half, d >= half), d ^ 1u, interleaved);
            \\    let negative = select(d < half, d % 2u == 0u, interleaved);
            \\    let pos = (i / p.dim) / (p.len / (p.seq * p.dim));
            \\    let angle = f32(pos) / pow(p.theta, 2.0 * f32(pair) / f32(p.dim));
            \\    let rotated = x[i - d + other] * select(1.0, -1.0, negative);
            \\    out[i] = x[i] * cos(angle) + rotated * sin(angle);
            \\}}
            \\
        , .{ .name = name });
    }
}

/// The tile `Embed` layout as a gather: `out[r, c] = table[ids[r], c]`.
pub fn renderEmbed(comptime name: []const u8) []const u8 {
    comptime {
        return header("the tile Embed layout `" ++ name ++ "` (lib/tile/src/layout.zig)") ++
            bindings(&.{ .{ "table", "f32" }, .{ "ids", "u32" } }, .acc, "struct Params { rows: u32, dim: u32, pad0: u32, pad1: u32 };") ++ fmt(
            \\@compute @workgroup_size(256)
            \\fn {[name]s}(@builtin(global_invocation_id) gid: vec3<u32>, @builtin(num_workgroups) grid: vec3<u32>) {{
            \\    let i = gid.y * grid.x * 256u + gid.x;
            \\    if (i >= p.rows * p.dim) {{ return; }}
            \\    out[i] = table[ids[i / p.dim] * p.dim + i % p.dim];
            \\}}
            \\
        , .{ .name = name });
    }
}

/// The index of the largest value of the row starting at `offset`, as f32
/// bits in `out[0]` (one workgroup; first index on ties, like the CPU).
pub fn renderArgmax(comptime name: []const u8) []const u8 {
    comptime {
        return header("the row argmax `" ++ name ++ "` (lib/tile/src/rows.zig)") ++
            bindings(&.{.{ "x", "f32" }}, .acc, "struct Params { offset: u32, dim: u32, pad0: u32, pad1: u32 };") ++ fmt(
            \\var<workgroup> best_value: array<f32, 256>;
            \\var<workgroup> best_index: array<u32, 256>;
            \\
            \\@compute @workgroup_size(256)
            \\fn {[name]s}(@builtin(local_invocation_index) tid: u32) {{
            \\    var value = -3.402823e38;
            \\    var index = 0xffffffffu;
            \\    for (var c = tid; c < p.dim; c += 256u) {{
            \\        let v = x[p.offset + c];
            \\        if (v > value || index == 0xffffffffu) {{ value = v; index = c; }}
            \\    }}
            \\    best_value[tid] = value;
            \\    best_index[tid] = index;
            \\    workgroupBarrier();
            \\    for (var stride = 128u; stride > 0u; stride >>= 1u) {{
            \\        if (tid < stride) {{
            \\            let v = best_value[tid + stride];
            \\            let j = best_index[tid + stride];
            \\            if (j != 0xffffffffu && (v > best_value[tid] || (v == best_value[tid] && j < best_index[tid]) || best_index[tid] == 0xffffffffu)) {{
            \\                best_value[tid] = v;
            \\                best_index[tid] = j;
            \\            }}
            \\        }}
            \\        workgroupBarrier();
            \\    }}
            \\    if (tid == 0u) {{ out[0] = bitcast<f32>(best_index[0]); }}
            \\}}
            \\
        , .{ .name = name });
    }
}

/// `1 / (1 + exp(-x))` over an operand.
pub fn sigmoidOf(comptime x: fexpr.FExpr) fexpr.FExpr {
    return fexpr.FExpr.dividedBy(.{ .lit = 1 }, fexpr.FExpr.plus(.{ .lit = 1 }, fexpr.FExpr.expOf(fexpr.FExpr.negated(x))));
}

test "wgsl lowerings render their entry points and respect WebGPU limits" {
    const g = comptime renderQuantGemm(.{ .name = "tile_gemm_q8_0", .block_values = 32, .block_bytes = 34 });
    try std.testing.expect(std.mem.indexOf(u8, g, "fn tile_gemm_q8_0(") != null);
    try std.testing.expect(std.mem.indexOf(u8, g, "@workgroup_size(256)") != null);
    const v = comptime renderQuantMmv(.{ .name = "quant_mmv_q4_k", .block_values = 256, .block_bytes = 144 });
    try std.testing.expect(std.mem.indexOf(u8, v, "antfly_dequant(base, i32(k % 256u))") != null);
    const a = comptime renderRelativeAttention(.{ .name = "tile_relative_attention_128", .head_dim = 128 });
    try std.testing.expect(std.mem.indexOf(u8, a, "@workgroup_size(16, 16)") != null);
    try std.testing.expect(std.mem.indexOf(u8, a, "var o: array<f32, 8>") != null);
    const silu = comptime renderElementwise(.{ .name = "tile_silu", .expr = fexpr.FExpr.siluOf(.acc) });
    try std.testing.expect(std.mem.indexOf(u8, silu, "out[i] = antfly_tile_silu(value[i]);") != null);
    const scaled = comptime renderElementwise(.{ .name = "tile_scale", .expr = fexpr.FExpr.times(.acc, fexpr.operand("scale")) });
    try std.testing.expect(std.mem.indexOf(u8, scaled, "value[i] * bitcast<f32>(p.scale)") != null);
    const f32_gemm = comptime renderGemm(.{ .name = "tile_gemm_f32" });
    try std.testing.expect(std.mem.indexOf(u8, f32_gemm, "@binding(2) var<storage, read> bias") != null);
    try std.testing.expect(std.mem.indexOf(u8, f32_gemm, "case 4u: { return antfly_tile_silu(acc + bias[col]); }") != null);
    _ = comptime renderCopy("tile_copy");
    _ = comptime renderAddLayerNorm(.{ .name = "tile_add_layer_norm", .threads = 256 });
    _ = comptime renderGatedDepthwiseSilu("tile_gated_depthwise_silu");
    _ = comptime renderConv2d("tile_conv2d");
    _ = comptime renderGatedRows("tile_glu_rows", fexpr.FExpr.times(.acc, sigmoidOf(.gate)));
    inline for (.{ RowReduce.softmax, .log_softmax, .sum, .max, .mean }) |kind| _ = comptime renderRowReduce("tile_" ++ @tagName(kind), kind);
    _ = comptime renderRope("tile_rope");
    _ = comptime renderEmbed("tile_embed");
    _ = comptime renderArgmax("tile_argmax");
    const fa = comptime renderFlashAttention(.{ .name = "tile_flash_attention_decode", .queries = 1, .keys = 64 });
    try std.testing.expect(std.mem.indexOf(u8, fa, "@workgroup_size(64, 1)") != null);
    try std.testing.expect(std.mem.indexOf(u8, fa, "var o: array<f32, 4>") != null);
    const f = comptime renderGemm(.{ .name = "tile_gemm_f32" });
    try std.testing.expect(std.mem.indexOf(u8, f, "fn tile_gemm_f32(") != null);
    try std.testing.expect(std.mem.indexOf(u8, f, "@workgroup_size(256)") != null);
    const ln = comptime renderLayerNorm(.{ .name = "tile_layer_norm", .threads = 256 });
    try std.testing.expect(std.mem.indexOf(u8, ln, "bitcast<f32>(p.eps_bits)") != null);
    const rn = comptime renderRmsNorm(.{ .name = "tile_rms_norm", .threads = 256 });
    try std.testing.expect(std.mem.indexOf(u8, rn, "@binding(3) var<uniform> p") != null);
    const ic = comptime renderIm2col("tile_im2col", 256);
    try std.testing.expect(std.mem.indexOf(u8, ic, "@binding(2) var<storage, read_write> out") != null);
}
