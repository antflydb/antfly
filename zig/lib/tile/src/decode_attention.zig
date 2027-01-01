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

//! Single-query decode attention as one schedule for Metal, CUDA and WGSL.
//!
//! One query row per head attends over `kv_len` cached keys (the query is
//! the newest position, so every key up to it is visible, or its last
//! `window` with a sliding window). The keys are split into chunks of
//! `chunk_keys`. The partial kernel runs one workgroup of `threads` per
//! (chunk, head):
//!
//! 1. Keys are scored by `kl = clamp(head_dim / 64, 2, 32)` lanes each, so
//!    a 32-lane group scores `32 / kl` keys at a time. Lane `l` takes a
//!    serial `fma` dot over head elements `l, l + kl, ...`; the `kl`
//!    partials join in an xor butterfly (offsets `kl / 2` down to 1), and
//!    the sum times `scale` is kept in workgroup memory. WGSL, without
//!    subgroup shuffles, joins the partials in the same tree from workgroup
//!    memory.
//! 2. The chunk maximum: each thread's maximum over keys `tid, tid +
//!    threads, ...`, then a 32-lane xor butterfly, then the 32-lane partials
//!    folded in lane-group order.
//! 3. Each score becomes `exp(score - max)` (the polynomial `exp` below);
//!    each thread sums its keys in key order, and the sums are joined like
//!    the maximum.
//! 4. Each thread owns four adjacent output components (a block); the `4 *
//!    threads / head_dim` threads of a block split the keys, striding with
//!    `fma`, and their partials are added in thread order.
//!
//! A single chunk writes `acc / sum` directly. Otherwise each chunk writes
//! its maximum, sum and unnormalized values to scratch, and the combine
//! kernel joins the chunks in chunk order against their common maximum.
//! The result depends only on `chunk_keys` and `threads`, not on the grid,
//! so every backend computes the same thing.
//!
//! Every multiply-add is an explicit `fma` and every other operation is a
//! single correctly rounded one (CUDA uses the `_rn` intrinsics so nothing
//! is contracted). Metal and CUDA therefore match `emulate` bit for bit.
//! WGSL lets `fma` be unfused and division be within 2.5 ulp, so WebGPU
//! agrees to a few ulp.
//!
//! Launch contract (buffers in binding order, then the params struct;
//! Metal `constant&`, CUDA by value, WGSL a uniform):
//!
//! | kernel  | buffers                                 | grid               | threads   |
//! |---------|-----------------------------------------|--------------------|-----------|
//! | partial | q, k, v, pages, out, scratch, steps     | chunks, heads      | `threads` |
//! | combine | scratch, out (CUDA: scratch, out, steps)| 1, heads           | `threads` |
//!
//! `q` and `out` are f32 [heads * head_dim]. Key `j` of key head `g`,
//! element `e`, is at `row(j) * key_row + g * head_dim + e` (values the
//! same with `value_row`), where `row(j)` is `j` for a dense cache, and for
//! a paged one (`page_size != 0`) `pages[j / page_size]` scaled by
//! `page_size` (`page_unit == 0`, page indices) or not (`page_unit == 1`,
//! token bases), plus `j % page_size`. `scratch` holds `heads * chunks *
//! (head_dim + 2)` floats when `chunks > 1`. With `device_len` set, the
//! partial kernel reads the length from `steps[2]` instead of `kv_len` (a
//! relaunched step's words); the grid may then hold more chunks than the
//! length fills, and the extra chunks add exact zeros. On CUDA a chunk with
//! no live key returns at once and the combine (which reads the length the
//! same way) folds only the live chunks, so a step's cost follows its live
//! length rather than the reserved capacity, with the same bits.

const std = @import("std");

const fmt = std.fmt.comptimePrint;

pub const Storage = enum { f32, f16 };

/// The softmax order of a decode attention kernel.
///
/// - `chunked`: the schedule above, a chunk's scores before its softmax.
/// - `online_per_key`: one key at a time through a running softmax, with
///   relative-position bias, sinks, an output gate, page ranges and BF16 or
///   4-bit planes (`decode_attention_online.zig`).
///
/// The two round differently, so a kernel keeps the order it was
/// qualified with.
pub const Order = enum { chunked, online_per_key };

pub const online = @import("decode_attention_online.zig");

pub const DecodeAttention = struct {
    name: []const u8,
    key: Storage = .f16,
    value: Storage = .f16,
    /// Keys per chunk; a chunk's scores live in workgroup memory (16 KiB
    /// on WebGPU). Short chunks give long caches more workgroups: on an
    /// M4 Max, 128 keys matched the hand-written Metal kernel at 128 to
    /// 2048 keys, where 2048-key chunks were 1.2 to 4.9 times slower.
    chunk_keys: u32 = 128,
    threads: u32 = 256,
    /// Most chunks the combine joins (its per-chunk weights live in
    /// workgroup memory): with 128-key chunks, 131072 keys.
    max_chunks: u32 = 1024,
    /// Query heads one workgroup may take (see `Params.group_heads`).
    max_group_heads: u32 = 1,
    /// Bound on `group_heads * head_dim`: the group's queries live in
    /// workgroup memory, which WebGPU limits to 16 KiB.
    max_group_floats: u32 = 512,
    /// Widest head the kernel serves; a power of two.
    max_head_dim: u32 = 512,

    pub fn scratchFloats(comptime d: DecodeAttention, heads: usize, chunk_count: usize, head_dim: usize) usize {
        _ = d;
        return if (chunk_count <= 1) 0 else heads * chunk_count * (head_dim + 2);
    }

    pub fn chunks(comptime d: DecodeAttention, kv_len: usize) usize {
        return @max(1, std.math.divCeil(usize, kv_len, d.chunk_keys) catch unreachable);
    }
};

/// The params every lowering takes, in this order.
pub const Params = extern struct {
    kv_len: u32,
    heads: u32,
    kv_heads: u32,
    head_dim: u32,
    key_row: u32,
    value_row: u32,
    page_size: u32,
    page_unit: u32,
    window: u32,
    chunks: u32,
    scale: f32,
    /// Nonzero: the length is `steps[2]`.
    device_len: u32 = 0,
    /// Query heads one workgroup takes (a divisor of `heads / kv_heads`,
    /// at most `max_group_heads`, with `group_heads * head_dim` at most
    /// `max_group_floats`); the grid has `heads / group_heads` rows. The
    /// result does not depend on it.
    group_heads: u32 = 1,
    reserved: [3]u32 = .{ 0, 0, 0 },
};

pub const Lang = enum { metal, cuda, wgsl };

// ---------------------------------------------------------------------------
// CPU emulation: the GPU schedule step by step, in f32.

/// The polynomial `exp` every lowering uses (Cephes coefficients, as
/// `vmath.vexp`), with each multiply-add fused.
pub fn expPoly(x: f32) f32 {
    if (x < -87.3) return 0;
    const xc = @min(@max(x, -87.3), 88.37);
    const n = @floor(@mulAdd(f32, xc, 1.44269504088896341, 0.5));
    const r = @mulAdd(f32, n, 2.12194440e-4, @mulAdd(f32, n, -0.693359375, xc));
    var p: f32 = 1.9875691500e-4;
    p = @mulAdd(f32, p, r, 1.3981999507e-3);
    p = @mulAdd(f32, p, r, 8.3334519073e-3);
    p = @mulAdd(f32, p, r, 4.1665795894e-2);
    p = @mulAdd(f32, p, r, 1.6666665459e-1);
    p = @mulAdd(f32, p, r, 5.0000001201e-1);
    const y = @mulAdd(f32, p * r, r, r) + 1.0;
    const bits: u32 = @bitCast((@as(i32, @intFromFloat(n)) + 127) << 23);
    return y * @as(f32, @bitCast(bits));
}

pub const Args = struct {
    q: []const f32,
    /// Keys and values as f32 (an f16 cache is converted by the caller; the
    /// conversion is exact).
    k: []const f32,
    v: []const f32,
    pages: []const u32 = &.{},
    out: []f32,
    p: Params,
};

fn row(a: Args, j: usize) usize {
    if (a.p.page_size == 0) return j;
    const page = a.pages[j / a.p.page_size];
    const base = if (a.p.page_unit == 0) @as(usize, page) * a.p.page_size else page;
    return base + j % a.p.page_size;
}

fn butterfly(comptime op: enum { max, sum }, values: []f32, threads: u32) f32 {
    const lanes = 32;
    var next: [1024]f32 = undefined;
    var off: u32 = 16;
    while (off > 0) : (off /= 2) {
        for (0..threads) |t| {
            const other = values[t ^ off];
            next[t] = switch (op) {
                .max => @max(values[t], other),
                .sum => values[t] + other,
            };
        }
        @memcpy(values[0..threads], next[0..threads]);
    }
    var total = values[0];
    var w: usize = 1;
    while (w < threads / lanes) : (w += 1) total = switch (op) {
        .max => @max(total, values[w * lanes]),
        .sum => total + values[w * lanes],
    };
    return total;
}

const Partial = struct { max: f32, sum: f32 };

/// Lanes that score one key: 64 head elements each, two to 32 lanes.
pub fn keyLanes(head_dim: usize) usize {
    return @min(32, @max(2, head_dim / 64));
}

fn partial(comptime d: DecodeAttention, a: Args, h: usize, c: usize, acc_out: []f32) Partial {
    const p = a.p;
    const hd: usize = p.head_dim;
    const g = h / (p.heads / p.kv_heads);
    const lo: usize = if (p.window != 0 and p.kv_len > p.window) p.kv_len - p.window else 0;
    const begin = @max(c * d.chunk_keys, lo);
    const end = @min((c + 1) * d.chunk_keys, p.kv_len);
    const n = if (end > begin) end - begin else 0;
    const T: usize = d.threads;
    var scores: [8192]f32 = undefined;
    var lane: [1024]f32 = undefined;
    const q = a.q[h * hd ..][0..hd];
    for (0..n) |slot| {
        const base = row(a, begin + slot) * p.key_row + g * hd;
        const width_lanes = keyLanes(hd);
        var parts: [32]f32 = undefined;
        for (0..width_lanes) |l| {
            var s: f32 = 0;
            var quad = l;
            while (quad < hd / 4) : (quad += width_lanes) {
                for (quad * 4..quad * 4 + 4) |e| s = @mulAdd(f32, q[e], a.k[base + e], s);
            }
            parts[l] = s;
        }
        var width: usize = width_lanes / 2;
        while (width > 0) : (width /= 2) {
            for (0..width) |l| parts[l] = parts[l] + parts[l + width];
        }
        scores[slot] = parts[0] * p.scale;
    }
    for (0..T) |t| {
        var local: f32 = -std.math.floatMax(f32);
        var slot = t;
        while (slot < n) : (slot += T) local = @max(local, scores[slot]);
        lane[t] = local;
    }
    const m = butterfly(.max, lane[0..T], d.threads);
    for (0..T) |t| {
        var local: f32 = 0;
        var slot = t;
        while (slot < n) : (slot += T) {
            const e = expPoly(scores[slot] - m);
            scores[slot] = e;
            local = local + e;
        }
        lane[t] = local;
    }
    const sum = butterfly(.sum, lane[0..T], d.threads);
    // Values: each thread owns four adjacent components of one block, and
    // the `4 * threads / head_dim` threads of a block split its keys.
    const groups = 4 * T / hd;
    for (0..hd) |e| {
        var parts: [32]f32 = undefined;
        for (0..groups) |grp| {
            var acc: f32 = 0;
            var slot = grp;
            while (slot < n) : (slot += groups) {
                const base = row(a, begin + slot) * p.value_row + g * hd;
                acc = @mulAdd(f32, scores[slot], a.v[base + e], acc);
            }
            parts[grp] = acc;
        }
        var width: usize = groups / 2;
        while (width > 0) : (width /= 2) {
            for (0..width) |x| parts[x] = parts[x] + parts[x + width];
        }
        acc_out[e] = parts[0];
    }
    return .{ .max = m, .sum = sum };
}

/// The schedule on the CPU: what Metal and CUDA compute, bit for bit.
pub fn emulate(comptime d: DecodeAttention, a: Args) void {
    const p = a.p;
    const hd: usize = p.head_dim;
    var acc: [1024]f32 = undefined;
    var maxes: [64]f32 = undefined;
    var sums: [64]f32 = undefined;
    var accs: [64 * 512]f32 = undefined;
    for (0..p.heads) |h| {
        if (p.chunks <= 1) {
            const part = partial(d, a, h, 0, acc[0..hd]);
            for (0..hd) |e| a.out[h * hd + e] = acc[e] / part.sum;
            continue;
        }
        for (0..p.chunks) |c| {
            const part = partial(d, a, h, c, accs[c * hd ..][0..hd]);
            maxes[c] = part.max;
            sums[c] = part.sum;
        }
        var big: f32 = -std.math.floatMax(f32);
        for (maxes[0..p.chunks]) |m| big = @max(big, m);
        var total: f32 = 0;
        for (0..p.chunks) |c| total = @mulAdd(f32, sums[c], expPoly(maxes[c] - big), total);
        for (0..hd) |e| {
            var value: f32 = 0;
            for (0..p.chunks) |c| value = @mulAdd(f32, accs[c * hd + e], expPoly(maxes[c] - big), value);
            a.out[h * hd + e] = value / total;
        }
    }
}

/// f64 attention for tests.
pub fn reference(a: Args, out: []f64) void {
    const p = a.p;
    const hd: usize = p.head_dim;
    const lo: usize = if (p.window != 0 and p.kv_len > p.window) p.kv_len - p.window else 0;
    var scores: [16384]f64 = undefined;
    for (0..p.heads) |h| {
        const g = h / (p.heads / p.kv_heads);
        var big: f64 = -std.math.inf(f64);
        for (lo..p.kv_len) |j| {
            const base = row(a, j) * p.key_row + g * hd;
            var s: f64 = 0;
            for (0..hd) |e| s += @as(f64, a.q[h * hd + e]) * a.k[base + e];
            scores[j] = s * p.scale;
            big = @max(big, scores[j]);
        }
        var total: f64 = 0;
        for (lo..p.kv_len) |j| {
            scores[j] = @exp(scores[j] - big);
            total += scores[j];
        }
        for (0..hd) |e| {
            var value: f64 = 0;
            for (lo..p.kv_len) |j| value += scores[j] * a.v[row(a, j) * p.value_row + g * hd + e];
            out[h * hd + e] = value / total;
        }
    }
}

// ---------------------------------------------------------------------------
// GPU lowerings.

const D = struct {
    lang: Lang,
    fn pick(comptime d: D, comptime metal: []const u8, comptime cuda: []const u8, comptime wgsl: []const u8) []const u8 {
        return switch (d.lang) {
            .metal => metal,
            .cuda => cuda,
            .wgsl => wgsl,
        };
    }
    fn fma(comptime d: D, comptime a: []const u8, comptime b: []const u8, comptime c: []const u8) []const u8 {
        return fmt("{s}({s}, {s}, {s})", .{ d.pick("fma", "__fmaf_rn", "fma"), a, b, c });
    }
    fn mul(comptime d: D, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return d.pick(fmt("({s} * {s})", .{ a, b }), fmt("__fmul_rn({s}, {s})", .{ a, b }), fmt("({s} * {s})", .{ a, b }));
    }
    fn add(comptime d: D, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return d.pick(fmt("({s} + {s})", .{ a, b }), fmt("__fadd_rn({s}, {s})", .{ a, b }), fmt("({s} + {s})", .{ a, b }));
    }
    fn sub(comptime d: D, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return d.pick(fmt("({s} - {s})", .{ a, b }), fmt("__fsub_rn({s}, {s})", .{ a, b }), fmt("({s} - {s})", .{ a, b }));
    }
    fn div(comptime d: D, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return d.pick(fmt("({s} / {s})", .{ a, b }), fmt("__fdiv_rn({s}, {s})", .{ a, b }), fmt("({s} / {s})", .{ a, b }));
    }
    fn max(comptime d: D, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return fmt("{s}({s}, {s})", .{ d.pick("max", "fmaxf", "max"), a, b });
    }
    fn float(comptime d: D) []const u8 {
        return d.pick("float", "float", "f32");
    }
    fn uint(comptime d: D) []const u8 {
        return d.pick("uint", "unsigned int", "u32");
    }
    fn let(comptime d: D, comptime ty: []const u8, comptime name: []const u8, comptime value: []const u8) []const u8 {
        return switch (d.lang) {
            .wgsl => fmt("let {s}: {s} = {s};", .{ name, ty, value }),
            else => fmt("const {s} {s} = {s};", .{ ty, name, value }),
        };
    }
    fn variable(comptime d: D, comptime ty: []const u8, comptime name: []const u8, comptime value: []const u8) []const u8 {
        return switch (d.lang) {
            .wgsl => fmt("var {s}: {s} = {s};", .{ name, ty, value }),
            else => fmt("{s} {s} = {s};", .{ ty, name, value }),
        };
    }
    fn barrier(comptime d: D) []const u8 {
        return d.pick("threadgroup_barrier(mem_flags::mem_threadgroup);", "__syncthreads();", "workgroupBarrier();");
    }
    /// The lowest finite float, where a maximum starts (WGSL has no -inf
    /// constant).
    fn lowest(comptime d: D) []const u8 {
        return d.pick("(-0x1.fffffep+127f)", "(-0x1.fffffep+127f)", "-0x1.fffffep+127f");
    }
};

fn expSource(comptime d: D) []const u8 {
    const f = d.float();
    const body = fmt(
        \\    if (x < -87.3{[s]s}) {{ return 0.0{[s]s}; }}
        \\    {[xc]s}
        \\    {[n]s}
        \\    {[r]s}
        \\    {[p0]s}
        \\    p = {[p1]s};
        \\    p = {[p2]s};
        \\    p = {[p3]s};
        \\    p = {[p4]s};
        \\    p = {[p5]s};
        \\    {[y]s}
        \\    {[scale]s}
        \\    return {[ret]s};
        \\
    , .{
        .s = d.pick("f", "f", ""),
        .xc = d.let(f, "xc", fmt("min(max(x, -87.3{0s}), 88.37{0s})", .{d.pick("f", "f", "")})),
        .n = d.let(f, "n", fmt("floor({s})", .{d.fma("xc", d.pick("1.44269504088896341f", "1.44269504088896341f", "1.44269504088896341"), d.pick("0.5f", "0.5f", "0.5"))})),
        .r = d.let(f, "r", d.fma("n", d.pick("2.12194440e-4f", "2.12194440e-4f", "2.12194440e-4"), d.fma("n", d.pick("-0.693359375f", "-0.693359375f", "-0.693359375"), "xc"))),
        .p0 = d.variable(f, "p", d.pick("1.9875691500e-4f", "1.9875691500e-4f", "1.9875691500e-4")),
        .p1 = d.fma("p", "r", d.pick("1.3981999507e-3f", "1.3981999507e-3f", "1.3981999507e-3")),
        .p2 = d.fma("p", "r", d.pick("8.3334519073e-3f", "8.3334519073e-3f", "8.3334519073e-3")),
        .p3 = d.fma("p", "r", d.pick("4.1665795894e-2f", "4.1665795894e-2f", "4.1665795894e-2")),
        .p4 = d.fma("p", "r", d.pick("1.6666665459e-1f", "1.6666665459e-1f", "1.6666665459e-1")),
        .p5 = d.fma("p", "r", d.pick("5.0000001201e-1f", "5.0000001201e-1f", "5.0000001201e-1")),
        .y = d.let(f, "y", d.add(d.fma(d.mul("p", "r"), "r", "r"), d.pick("1.0f", "1.0f", "1.0"))),
        .scale = d.let(f, "scale", d.pick(
            "as_type<float>(uint((int(n) + 127) << 23))",
            "__int_as_float((((int)n) + 127) << 23)",
            "bitcast<f32>(u32((i32(n) + 127) << 23u))",
        )),
        .ret = d.mul("y", "scale"),
    });
    return switch (d.lang) {
        .metal => "inline float antfly_dw_exp(float x) {\n" ++ body ++ "}\n",
        .cuda => "static __device__ __forceinline__ float antfly_dw_exp(float x) {\n" ++ body ++ "}\n",
        .wgsl => "fn antfly_dw_exp(x: f32) -> f32 {\n" ++ body ++ "}\n",
    };
}

fn paramsSource(comptime d: D) []const u8 {
    return switch (d.lang) {
        .wgsl =>
        \\struct Params {
        \\    kv_len: u32, heads: u32, kv_heads: u32, head_dim: u32,
        \\    key_row: u32, value_row: u32, page_size: u32, page_unit: u32,
        \\    window: u32, chunks: u32, scale: f32, device_len: u32,
        \\    group_heads: u32, reserved0: u32, reserved1: u32, reserved2: u32,
        \\}
        \\
        ,
        else =>
        \\struct AntflyDecodeParams {
        \\    unsigned int kv_len, heads, kv_heads, head_dim;
        \\    unsigned int key_row, value_row, page_size, page_unit;
        \\    unsigned int window, chunks;
        \\    float scale;
        \\    unsigned int device_len;
        \\    unsigned int group_heads, reserved0, reserved1, reserved2;
        \\};
        \\
        ,
    };
}

/// Step 4 for a group of heads: each thread's four components of one block,
/// for every head of the group, from value rows loaded once. Metal and CUDA
/// issue four keys' loads before their `fma`s; a head's additions keep the
/// single-head order. The `groups` partials of a block join in an xor
/// butterfly (WGSL builds the same tree from workgroup memory).
fn valueGroup(comptime d: D, comptime value: Storage, comptime T: u32, comptime C: u32, comptime MG: u32) []const u8 {
    const u = d.uint();
    const f = d.float();
    const c_like = d.lang != .wgsl;
    var head_fmas: [4][]const u8 = undefined;
    for (0..4) |k| {
        const ks = fmt("{d}", .{k});
        var s: []const u8 = fmt("            {s}\n", .{d.let(f, "w" ++ ks, fmt("sp[hh * {d}u + value_slot + {d}u * groups]", .{ C, k }))});
        for ([_][]const u8{ "x", "y", "z", "w" }, 0..) |c, i| s = s ++ fmt("            acc[hh * 4u + {d}u] = {s};\n", .{ i, d.fma("w" ++ ks, "v4_" ++ ks ++ "." ++ c, fmt("acc[hh * 4u + {d}u]", .{i})) });
        head_fmas[k] = s;
    }
    var loads: []const u8 = "";
    for (0..4) |k| {
        const ks = fmt("{d}", .{k});
        loads = loads ++ fmt("        {s} {s}\n", .{ d.let(u, "vb" ++ ks, fmt("kr[value_slot + {d}u * groups] * p.value_row + g * hd + e0", .{k})), load4(d, value, "v", "vb" ++ ks, "v4_" ++ ks) });
    }
    const hh = switch (d.lang) {
        .wgsl => "for (var hh: u32 = 0u; hh < hg; hh = hh + 1u) {",
        else => "for (unsigned int hh = 0u; hh < hg; ++hh) {",
    };
    const unrolled = if (c_like) fmt(
        \\    unsigned int value_slot = grp;
        \\    for (; value_slot + 3u * groups < n; value_slot += 4u * groups) {{
        \\{[loads]s}        {[hh]s}
        \\{[f0]s}{[f1]s}{[f2]s}{[f3]s}        }}
        \\    }}
        \\
    , .{ .loads = loads, .hh = hh, .f0 = head_fmas[0], .f1 = head_fmas[1], .f2 = head_fmas[2], .f3 = head_fmas[3] }) else "    let value_slot = grp;\n";
    var tail_fmas: []const u8 = "";
    for ([_][]const u8{ "x", "y", "z", "w" }, 0..) |c, i| tail_fmas = tail_fmas ++ fmt("            acc[hh * 4u + {d}u] = {s};\n", .{ i, d.fma("w", "v4." ++ c, fmt("acc[hh * 4u + {d}u]", .{i})) });
    const tail = fmt(
        \\    {[loop]s}
        \\        {[vb]s}
        \\        {[v4]s}
        \\        {[hh]s}
        \\            {[w]s}
        \\{[fmas]s}        }}
        \\    }}
        \\
    , .{
        .loop = switch (d.lang) {
            .wgsl => "for (var slot: u32 = value_slot; slot < n; slot = slot + groups) {",
            else => "for (unsigned int slot = value_slot; slot < n; slot += groups) {",
        },
        .vb = d.let(u, "vb", "kr[slot] * p.value_row + g * hd + e0"),
        .v4 = load4(d, value, "v", "vb", "v4"),
        .hh = hh,
        .w = d.let(f, "w", fmt("sp[hh * {d}u + slot]", .{C})),
        .fmas = tail_fmas,
    });
    const fold = switch (d.lang) {
        .metal, .cuda => blk: {
            const sh = d.pick("simd_shuffle_xor({s}, off)", "__shfl_xor_sync(0xffffffffu, {s}, off)", "");
            var body: []const u8 = "";
            for (0..4) |i| {
                const a = fmt("acc[hh * 4u + {d}u]", .{i});
                body = body ++ fmt(" {s} = {s};", .{ a, d.add(a, fmt(sh, .{a})) });
            }
            break :blk fmt("    {s} for (unsigned int off = groups >> 1; off > 0u; off >>= 1) {{{s} }} }}\n", .{ hh, body });
        },
        .wgsl => fmt(
            \\    for (var hh: u32 = 0u; hh < hg; hh = hh + 1u) {{
            \\        for (var c: u32 = 0u; c < 4u; c = c + 1u) {{ red[tid * 4u + c] = acc[hh * 4u + c]; }}
            \\        workgroupBarrier();
            \\        if (grp == 0u) {{
            \\            var t: array<f32, 32>;
            \\            for (var c: u32 = 0u; c < 4u; c = c + 1u) {{
            \\                for (var x: u32 = 0u; x < groups; x = x + 1u) {{ t[x] = red[(tid + x) * 4u + c]; }}
            \\                for (var width: u32 = groups >> 1u; width > 0u; width = width >> 1u) {{
            \\                    for (var x: u32 = 0u; x < width; x = x + 1u) {{ t[x] = {s}; }}
            \\                }}
            \\                acc[hh * 4u + c] = t[0];
            \\            }}
            \\        }}
            \\        workgroupBarrier();
            \\    }}
            \\
        , .{d.add("t[x]", "t[x + width]")}),
    };
    var outs: []const u8 = "";
    var saves: []const u8 = "";
    for (0..4) |i| {
        outs = outs ++ fmt("                out[h * hd + e0 + {d}u] = {s};\n", .{ i, d.div(fmt("acc[hh * 4u + {d}u]", .{i}), "csm[hh]") });
        saves = saves ++ fmt("                scratch[sb + {d}u] = acc[hh * 4u + {d}u];\n", .{ i, i });
    }
    return fmt(
        \\    {[blocks]s}
        \\    {[groups]s}
        \\    {[blk]s}
        \\    {[grp]s}
        \\    {[e0]s}
        \\    {[acc]s}
        \\{[zero]s}
        \\{[unrolled]s}{[tail]s}{[fold]s}    if (grp == 0u) {{
        \\        {[hh]s}
        \\            {[h]s}
        \\            if (p.chunks <= 1u) {{
        \\{[outs]s}            }} else {{
        \\                {[sb]s}
        \\{[saves]s}            }}
        \\        }}
        \\    }}
        \\    if (tid == 0u && p.chunks > 1u) {{
        \\        {[hh]s}
        \\            {[h]s}
        \\            scratch[(h * p.chunks + chunk) * (hd + 2u) + hd] = cmx[hh];
        \\            scratch[(h * p.chunks + chunk) * (hd + 2u) + hd + 1u] = csm[hh];
        \\        }}
        \\    }}
        \\}}
        \\
    , .{
        .blocks = d.let(u, "blocks", "hd / 4u"),
        .groups = d.let(u, "groups", fmt("{d}u / blocks", .{T})),
        .blk = d.let(u, "blk", "tid / groups"),
        .grp = d.let(u, "grp", "tid % groups"),
        .e0 = d.let(u, "e0", "blk * 4u"),
        .acc = switch (d.lang) {
            .wgsl => fmt("var acc: array<f32, {d}>;", .{MG * 4}),
            else => fmt("float acc[{d}];", .{MG * 4}),
        },
        .zero = if (c_like) fmt("    for (unsigned int i = 0u; i < {d}u; ++i) acc[i] = 0.0f;", .{MG * 4}) else "",
        .unrolled = unrolled,
        .tail = tail,
        .fold = fold,
        .hh = hh,
        .h = d.let(u, "h", "h0 + hh"),
        .outs = outs,
        .sb = d.let(u, "sb", "(h * p.chunks + chunk) * (hd + 2u) + e0"),
        .saves = saves,
    });
}

/// Elements `index` to `index + 3` of a cache stored as `storage`, as a
/// declaration of `name` (four floats `.x` to `.w`). `index` is a multiple
/// of four, so Metal and CUDA read them as one vector.
fn load4(comptime d: D, comptime storage: Storage, comptime buffer: []const u8, comptime index: []const u8, comptime name: []const u8) []const u8 {
    return switch (d.lang) {
        .metal => fmt("const float4 {s} = float4(*reinterpret_cast<device const {s} *>({s} + {s}));", .{ name, if (storage == .f16) "packed_half4" else "packed_float4", buffer, index }),
        .cuda => switch (storage) {
            .f32 => fmt("const float4 {s} = *reinterpret_cast<const float4 *>({s} + {s});", .{ name, buffer, index }),
            .f16 => fmt("const uint2 {[n]s}_raw = *reinterpret_cast<const uint2 *>({[b]s} + {[i]s}); const float2 {[n]s}_lo = __half22float2(*reinterpret_cast<const __half2 *>(&{[n]s}_raw.x)); const float2 {[n]s}_hi = __half22float2(*reinterpret_cast<const __half2 *>(&{[n]s}_raw.y)); const float4 {[n]s} = make_float4({[n]s}_lo.x, {[n]s}_lo.y, {[n]s}_hi.x, {[n]s}_hi.y);", .{ .n = name, .b = buffer, .i = index }),
        },
        .wgsl => fmt("let {s} = vec4<f32>({s}, {s}, {s}, {s});", .{ name, load(d, storage, buffer, index), load(d, storage, buffer, index ++ " + 1u"), load(d, storage, buffer, index ++ " + 2u"), load(d, storage, buffer, index ++ " + 3u") }),
    };
}

/// Element `index` of a cache stored as `storage`.
fn load(comptime d: D, comptime storage: Storage, comptime buffer: []const u8, comptime index: []const u8) []const u8 {
    return switch (storage) {
        .f32 => fmt("{s}[{s}]", .{ buffer, index }),
        .f16 => switch (d.lang) {
            .metal => fmt("float({s}[{s}])", .{ buffer, index }),
            .cuda => fmt("__half2float(__ushort_as_half({s}[{s}]))", .{ buffer, index }),
            .wgsl => fmt("antfly_dw_{s}({s})", .{ buffer, index }),
        },
    };
}

fn elementType(comptime d: D, comptime storage: Storage) []const u8 {
    return switch (storage) {
        .f32 => d.pick("float", "float", "f32"),
        .f16 => d.pick("half", "unsigned short", "u32"),
    };
}

/// Both kernels of `desc` in `lang`, with the helpers they need. Names are
/// `<name>_partial` and `<name>_combine`.
pub fn render(comptime desc: DecodeAttention, comptime lang: Lang) []const u8 {
    return renderParts(desc, lang, "", "");
}

/// The helpers and kernels as two native exports (`native-program:entry`
/// descriptions), for splicing into a backend's kernel sources.
pub fn renderEntries(comptime desc: DecodeAttention, comptime lang: Lang) []const u8 {
    return renderParts(desc, lang, "// native-program:entry " ++ desc.name ++ "_partial\n" ++ renderHelpers(lang), "// native-program:entry " ++ desc.name ++ "_combine\n");
}

/// A second schedule of the same family in one source, after a
/// `renderEntries` that already defined the params struct and helpers
/// (for example a grouped-head variant beside the one-head kernel).
pub fn renderEntriesSharingHelpers(comptime desc: DecodeAttention, comptime lang: Lang) []const u8 {
    return renderParts(desc, lang, "// native-program:entry " ++ desc.name ++ "_partial\n", "// native-program:entry " ++ desc.name ++ "_combine\n");
}

fn renderParts(comptime desc: DecodeAttention, comptime lang: Lang, comptime before_partial: []const u8, comptime before_combine: []const u8) []const u8 {
    @setEvalBranchQuota(200_000);
    const d: D = .{ .lang = lang };
    const T = desc.threads;
    const C = desc.chunk_keys;
    const HD = desc.max_head_dim;
    comptime std.debug.assert(T % 32 == 0 and T <= 1024 and std.math.isPowerOfTwo(HD) and HD / 4 <= T);
    const u = d.uint();
    const f = d.float();
    const kt = elementType(d, desc.key);
    const vt = elementType(d, desc.value);

    const header = switch (lang) {
        .metal => "#include <metal_stdlib>\nusing namespace metal;\n",
        .cuda => "#include <cuda_fp16.h>\n",
        .wgsl => "",
    };
    const helpers = paramsSource(d) ++ expSource(d) ++ switch (lang) {
        // f16 caches are u32 words of two halves.
        .wgsl =>
        \\fn antfly_dw_k(index: u32) -> f32 {
        \\    let pair = unpack2x16float(bitcast<u32>(k[index >> 1u]));
        \\    return select(pair.x, pair.y, (index & 1u) == 1u);
        \\}
        \\fn antfly_dw_v(index: u32) -> f32 {
        \\    let pair = unpack2x16float(bitcast<u32>(v[index >> 1u]));
        \\    return select(pair.x, pair.y, (index & 1u) == 1u);
        \\}
        \\
        ,
        else => "",
    };

    // The row of logical key `j` (dense, or through the page table).
    const row_fn = switch (lang) {
        .metal => "inline uint antfly_dw_row(device const uint *pages, constant AntflyDecodeParams &p, uint j) {\n",
        .cuda => "static __device__ __forceinline__ unsigned int antfly_dw_row(const unsigned int *pages, const AntflyDecodeParams &p, unsigned int j) {\n",
        .wgsl => "fn antfly_dw_row(j: u32) -> u32 {\n",
    } ++ (if (lang == .wgsl)
        \\    if (p.page_size == 0u) { return j; }
        \\    let entry = pages[j / p.page_size];
        \\    let base = select(entry, entry * p.page_size, p.page_unit == 0u);
        \\    return base + j % p.page_size;
        \\}
        \\
    else
        \\    if (p.page_size == 0u) return j;
        \\    const unsigned int entry = pages[j / p.page_size];
        \\    const unsigned int base = p.page_unit == 0u ? entry * p.page_size : entry;
        \\    return base + j % p.page_size;
        \\}
        \\
    );
    const row_call = d.pick("antfly_dw_row(pages, p, {s})", "antfly_dw_row(pages, p, {s})", "antfly_dw_row({s})");

    // 32-lane xor butterfly, then the lane groups in order. `op` is "max"
    // or "add"; the result is in `name` for every thread.
    const reduce = struct {
        fn source(comptime dd: D, comptime op: []const u8, comptime local: []const u8, comptime name: []const u8, comptime threads: u32) []const u8 {
            const join = struct {
                fn call(comptime ddd: D, comptime o: []const u8, comptime a: []const u8, comptime b: []const u8) []const u8 {
                    return if (std.mem.eql(u8, o, "max")) ddd.max(a, b) else ddd.add(a, b);
                }
            }.call;
            var s: []const u8 = "";
            switch (dd.lang) {
                .metal, .cuda => {
                    s = s ++ fmt("    {{ {s} v = {s};\n", .{ dd.float(), local });
                    for ([_][]const u8{ "16", "8", "4", "2", "1" }) |off| {
                        const shuffled = dd.pick(fmt("simd_shuffle_xor(v, {s}u)", .{off}), fmt("__shfl_xor_sync(0xffffffffu, v, {s})", .{off}), "");
                        s = s ++ fmt("      v = {s};\n", .{join(dd, op, "v", shuffled)});
                    }
                    s = s ++ "      if ((tid & 31u) == 0u) lanes[tid >> 5] = v; }\n";
                    s = s ++ "    " ++ dd.barrier() ++ "\n";
                },
                .wgsl => {
                    s = s ++ fmt("    red[tid] = {s};\n", .{local});
                    for ([_][]const u8{ "16u", "8u", "4u", "2u", "1u" }) |off| {
                        s = s ++ "    workgroupBarrier();\n";
                        s = s ++ fmt("    {{ let v = {s}; workgroupBarrier(); red[tid] = v; }}\n", .{join(dd, op, "red[tid]", "red[tid ^ " ++ off ++ "]")});
                    }
                    s = s ++ "    workgroupBarrier();\n";
                    s = s ++ "    if ((tid & 31u) == 0u) { lanes[tid >> 5u] = red[tid]; }\n    workgroupBarrier();\n";
                },
            }
            s = s ++ fmt("    {s}\n", .{dd.variable(dd.float(), name, "lanes[0]")});
            const loop = switch (dd.lang) {
                .wgsl => "for (var w: u32 = 1u; w < {d}u; w = w + 1u)",
                else => "for (unsigned int w = 1u; w < {d}u; ++w)",
            };
            s = s ++ fmt("    " ++ loop ++ " {{ {s} = {s}; }}\n", .{ threads / 32, name, join(dd, op, name, "lanes[w]") });
            s = s ++ "    " ++ dd.barrier() ++ "\n";
            return s;
        }
    }.source;

    // Up to `max_group_heads` query heads of one key/value head share a
    // workgroup, so each key and value row is read once for all of them.
    // A head's arithmetic is the single-head schedule's, in the same order.
    const MG = desc.max_group_heads;
    const SQ = desc.max_group_floats;
    const sig_partial = switch (lang) {
        .metal => fmt(
            \\kernel void {[n]s}_partial(device const float *q [[buffer(0)]], device const {[kt]s} *k [[buffer(1)]], device const {[vt]s} *v [[buffer(2)]],
            \\    device const uint *pages [[buffer(3)]], device float *out [[buffer(4)]], device float *scratch [[buffer(5)]],
            \\    device const uint *steps [[buffer(6)]], constant AntflyDecodeParams &p [[buffer(7)]], uint3 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]]) {{
            \\    threadgroup float sq[{[sq]d}];
            \\    threadgroup float sp[{[sp]d}];
            \\    threadgroup uint kr[{[c]d}];
            \\    threadgroup float lanes[{[w]d}];
            \\    const uint chunk = group.x, h0 = group.y * p.group_heads;
            \\
        , .{ .n = desc.name, .kt = kt, .vt = vt, .sq = SQ, .sp = MG * C, .c = C, .w = T / 32 }),
        .cuda => fmt(
            \\extern "C" __global__ void __launch_bounds__({[t]d}) {[n]s}_partial(const float *__restrict__ q, const {[kt]s} *__restrict__ k, const {[vt]s} *__restrict__ v,
            \\    const unsigned int *__restrict__ pages, float *out, float *scratch, const unsigned int *__restrict__ steps, AntflyDecodeParams p) {{
            \\    __shared__ float sq[{[sq]d}];
            \\    __shared__ float sp[{[sp]d}];
            \\    __shared__ unsigned int kr[{[c]d}];
            \\    __shared__ float lanes[{[w]d}];
            \\    const unsigned int chunk = blockIdx.x, h0 = blockIdx.y * p.group_heads, tid = threadIdx.x;
            \\
        , .{ .n = desc.name, .kt = kt, .vt = vt, .sq = SQ, .sp = MG * C, .c = C, .w = T / 32, .t = T }),
        .wgsl => fmt(
            \\@group(0) @binding(0) var<storage, read> q: array<f32>;
            \\@group(0) @binding(1) var<storage, read> k: array<{[kt]s}>;
            \\@group(0) @binding(2) var<storage, read> v: array<{[vt]s}>;
            \\@group(0) @binding(3) var<storage, read> pages: array<u32>;
            \\@group(0) @binding(4) var<storage, read_write> out: array<f32>;
            \\@group(0) @binding(5) var<storage, read_write> scratch: array<f32>;
            \\@group(0) @binding(6) var<storage, read> steps: array<u32>;
            \\@group(0) @binding(7) var<uniform> p: Params;
            \\var<workgroup> sq: array<f32, {[sq]d}>;
            \\var<workgroup> sp: array<f32, {[sp]d}>;
            \\var<workgroup> kr: array<u32, {[c]d}>;
            \\var<workgroup> lanes: array<f32, {[w]d}>;
            \\var<workgroup> red: array<f32, {[t4]d}>;
            \\
            \\@compute @workgroup_size({[t]d})
            \\fn {[n]s}_partial(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let chunk = group.x;
            \\    let h0 = group.y * p.group_heads;
            \\
        , .{ .n = desc.name, .kt = kt, .vt = vt, .sq = SQ, .sp = MG * C, .c = C, .w = T / 32, .t = T, .t4 = T * 4 }),
    };

    const loop_slot = struct {
        fn open(comptime dd: D, comptime start: []const u8, comptime step: []const u8) []const u8 {
            return switch (dd.lang) {
                .wgsl => fmt("for (var slot: u32 = {s}; slot < n; slot = slot + {s}) {{\n", .{ start, step }),
                else => fmt("for (unsigned int slot = {s}; slot < n; slot += {s}) {{\n", .{ start, step }),
            };
        }
    }.open;
    const for_u = struct {
        fn open(comptime dd: D, comptime name: []const u8, comptime start: []const u8, comptime bound: []const u8) []const u8 {
            return switch (dd.lang) {
                .wgsl => fmt("for (var {[n]s}: u32 = {[s]s}; {[n]s} < {[b]s}; {[n]s} = {[n]s} + 1u) {{", .{ .n = name, .s = start, .b = bound }),
                else => fmt("for (unsigned int {[n]s} = {[s]s}; {[n]s} < {[b]s}; ++{[n]s}) {{", .{ .n = name, .s = start, .b = bound }),
            };
        }
    }.open;
    const farr = struct {
        fn decl(comptime dd: D, comptime name: []const u8, comptime len: u32) []const u8 {
            return switch (dd.lang) {
                .wgsl => fmt("var {s}: array<f32, {d}>;", .{ name, len }),
                else => fmt("float {s}[{d}];", .{ name, len }),
            };
        }
    }.decl;

    // Step 1: keys scored by `kl` lanes, each key's quads loaded once for
    // every head of the group.
    const kquad = load4(d, desc.key, "k", "kb + e", "k4");
    const head_dot = fmt("{s} {s} s[hh] = {s}; s[hh] = {s}; s[hh] = {s}; s[hh] = {s}; }}", .{
        for_u(d, "hh", "0u", "hg"),            d.let(u, "qe", "hh * hd + e"),
        d.fma("sq[qe]", "k4.x", "s[hh]"),      d.fma("sq[qe + 1u]", "k4.y", "s[hh]"),
        d.fma("sq[qe + 2u]", "k4.z", "s[hh]"), d.fma("sq[qe + 3u]", "k4.w", "s[hh]"),
    });
    const quad_loop = switch (lang) {
        .wgsl => fmt("for (var quad: u32 = sl; quad < hd / 4u; quad = quad + kl) {{ let e = quad * 4u; {s} {s} }}", .{ kquad, head_dot }),
        else => fmt("for (unsigned int quad = sl; quad < hd / 4u; quad += kl) {{ const unsigned int e = quad * 4u; {s} {s} }}", .{ kquad, head_dot }),
    };
    const zero_s = fmt("{s} {s} s[hh] = {s}; }}", .{ for_u(d, "hh", "0u", fmt("{d}u", .{MG})), "", d.pick("0.0f", "0.0f", "0.0") });
    const scores_src = switch (lang) {
        .metal, .cuda => fmt(
            \\    {{ {[lane]s} {[warp]s}
            \\      {[kl]s} {[sub]s} {[sl]s} {[per]s}
            \\      for (unsigned int first = warp * per; first < n; first += {[g]d}u * per) {{
            \\        {[slot]s}
            \\        {[sdecl]s} {[zero]s}
            \\        {[u]s} kr_keep = 0u;
            \\        if (slot < n) {{
            \\          {[row]s} {[kb]s}
            \\          kr_keep = kr_row;
            \\          {[dot]s}
            \\        }}
            \\        {[hh_loop]s}
            \\          for (unsigned int off = kl >> 1; off > 0u; off >>= 1) s[hh] = {[join]s};
            \\          if (sl == 0u && slot < n) sp[hh * {[c]d}u + slot] = {[scale]s};
            \\        }}
            \\        if (sl == 0u && slot < n) kr[slot] = kr_keep;
            \\      }}
            \\    }}
            \\
        , .{
            .lane = d.let(u, "lane", "tid & 31u"),
            .warp = d.let(u, "warp", "tid >> 5"),
            .kl = d.let(u, "kl", "min(32u, max(2u, hd / 64u))"),
            .sub = d.let(u, "key_sub", "lane / kl"),
            .sl = d.let(u, "sl", "lane % kl"),
            .per = d.let(u, "per", "32u / kl"),
            .g = T / 32,
            .slot = d.let(u, "slot", "first + key_sub"),
            .sdecl = farr(d, "s", MG),
            .zero = zero_s,
            .u = u,
            .row = d.let(u, "kr_row", fmt(row_call, .{"begin + slot"})),
            .kb = d.let(u, "kb", "kr_row * p.key_row + g * hd"),
            .dot = quad_loop,
            .hh_loop = for_u(d, "hh", "0u", "hg"),
            .join = d.add("s[hh]", d.pick("simd_shuffle_xor(s[hh], off)", "__shfl_xor_sync(0xffffffffu, s[hh], off)", "")),
            .c = C,
            .scale = d.mul("s[hh]", "p.scale"),
        }),
        .wgsl => fmt(
            \\    let lane = tid & 31u;
            \\    let warp = tid >> 5u;
            \\    let kl = min(32u, max(2u, hd / 64u));
            \\    let key_sub = lane / kl;
            \\    let sl = lane % kl;
            \\    let per = 32u / kl;
            \\    let score_rounds = (n + {[g]d}u * per - 1u) / ({[g]d}u * per);
            \\    for (var r: u32 = 0u; r < score_rounds; r = r + 1u) {{
            \\        let slot = (r * {[g]d}u + warp) * per + key_sub;
            \\        {[sdecl]s}
            \\        var kr_keep: u32 = 0u;
            \\        if (slot < n) {{
            \\            {[row]s} {[kb]s}
            \\            kr_keep = kr_row;
            \\            {[dot]s}
            \\        }}
            \\        for (var hh: u32 = 0u; hh < hg; hh = hh + 1u) {{
            \\            red[tid] = s[hh];
            \\            workgroupBarrier();
            \\            if (sl == 0u && slot < n) {{
            \\                var t: array<f32, 32>;
            \\                for (var l: u32 = 0u; l < kl; l = l + 1u) {{ t[l] = red[tid + l]; }}
            \\                for (var width: u32 = kl >> 1u; width > 0u; width = width >> 1u) {{
            \\                    for (var l: u32 = 0u; l < width; l = l + 1u) {{ t[l] = {[join]s}; }}
            \\                }}
            \\                sp[hh * {[c]d}u + slot] = t[0] * p.scale;
            \\                if (hh == 0u) {{ kr[slot] = kr_keep; }}
            \\            }}
            \\            workgroupBarrier();
            \\        }}
            \\    }}
            \\
        , .{ .g = T / 32, .sdecl = farr(d, "s", MG), .row = d.let(u, "kr_row", fmt(row_call, .{"begin + slot"})), .kb = d.let(u, "kb", "kr_row * p.key_row + g * hd"), .dot = quad_loop, .join = d.add("t[l]", "t[l + width]"), .c = C }),
    };

    // Steps 2 and 3, one head at a time.
    const softmax_src = fmt(
        \\    {[cmx]s}
        \\    {[csm]s}
        \\    {[hh_loop]s}
        \\    {[lmax]s}
        \\    {[score_loop]s}        local_max = {[lmax_join]s};
        \\    }}
        \\{[reduce_max]s}
        \\    cmx[hh] = chunk_max;
        \\    {[lsum]s}
        \\    {[exp_loop]s}        {[pe]s}
        \\        sp[hh * {[c]d}u + slot] = pe;
        \\        local_sum = {[sum_join]s};
        \\    }}
        \\{[reduce_sum]s}
        \\    csm[hh] = chunk_sum;
        \\    }}
        \\
    , .{
        .cmx = farr(d, "cmx", MG),
        .csm = farr(d, "csm", MG),
        .hh_loop = for_u(d, "hh", "0u", "hg"),
        .lmax = d.variable(f, "local_max", d.lowest()),
        .score_loop = loop_slot(d, "tid", fmt("{d}u", .{T})),
        .lmax_join = d.max("local_max", fmt("sp[hh * {d}u + slot]", .{C})),
        .reduce_max = reduce(d, "max", "local_max", "chunk_max", T),
        .lsum = d.variable(f, "local_sum", d.pick("0.0f", "0.0f", "0.0")),
        .exp_loop = loop_slot(d, "tid", fmt("{d}u", .{T})),
        .pe = d.let(f, "pe", "antfly_dw_exp(" ++ d.sub(fmt("sp[hh * {d}u + slot]", .{C}), "chunk_max") ++ ")"),
        .c = C,
        .sum_join = d.add("local_sum", "pe"),
        .reduce_sum = reduce(d, "add", "local_sum", "chunk_sum", T),
    });

    const body = fmt(
        \\    {[hd_let]s}
        \\    {[hg_let]s}
        \\    {[g_let]s}
        \\    {[lo_let]s}
        \\    {[begin_let]s}
        \\    {[end_let]s}
        \\    {[n_let]s}
        \\{[skip]s}    {[qi]s}sq[e] = q[h0 * hd + e]; }}
        \\    {[bar]s}
        \\{[scores]s}
        \\    {[bar]s}
        \\{[softmax]s}
    , .{
        .hd_let = d.let(u, "hd", "p.head_dim"),
        .hg_let = d.let(u, "hg", "p.group_heads"),
        .g_let = d.let(u, "g", "h0 / (p.heads / p.kv_heads)") ++ " " ++ d.let(u, "kv_len", d.pick("p.device_len != 0u ? steps[2] : p.kv_len", "p.device_len != 0u ? steps[2] : p.kv_len", "select(p.kv_len, steps[2], p.device_len != 0u)")),
        .lo_let = d.let(u, "lo", d.pick("(p.window != 0u && kv_len > p.window) ? kv_len - p.window : 0u", "(p.window != 0u && kv_len > p.window) ? kv_len - p.window : 0u", "select(0u, kv_len - p.window, p.window != 0u && kv_len > p.window)")),
        .begin_let = d.let(u, "begin", fmt("max(chunk * {d}u, lo)", .{C})),
        .end_let = d.let(u, "end", fmt("min((chunk + 1u) * {d}u, kv_len)", .{C})),
        .n_let = d.let(u, "n", d.pick("end > begin ? end - begin : 0u", "end > begin ? end - begin : 0u", "select(0u, end - begin, end > begin)")),
        // A chunk past the live keys (the grid covers the reserved capacity
        // when the length is on the device) returns before touching Q, K or
        // V; the CUDA combine reads only the live chunks.
        .skip = if (lang == .cuda) "    if (n == 0u) return;\n" else "",
        .qi = switch (lang) {
            .wgsl => fmt("for (var e: u32 = tid; e < hg * hd; e = e + {d}u) {{ ", .{T}),
            else => fmt("for (unsigned int e = tid; e < hg * hd; e += {d}u) {{ ", .{T}),
        },
        .bar = d.barrier(),
        .scores = scores_src,
        .softmax = softmax_src,
    }) ++ valueGroup(d, desc.value, T, C, MG);

    const sig_combine = switch (lang) {
        .metal => fmt(
            \\kernel void {[n]s}_combine(device const float *scratch [[buffer(0)]], device float *out [[buffer(1)]],
            \\    constant AntflyDecodeParams &p [[buffer(2)]], uint3 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]]) {{
            \\    threadgroup float cm[{[mc]d}];
            \\    threadgroup float cs[{[mc]d}];
            \\    const uint h = group.y;
            \\
        , .{ .n = desc.name, .mc = desc.max_chunks }),
        .cuda => fmt(
            \\extern "C" __global__ void __launch_bounds__({[t]d}) {[n]s}_combine(const float *__restrict__ scratch, float *out, const unsigned int *__restrict__ steps, AntflyDecodeParams p) {{
            \\    __shared__ float cm[{[mc]d}];
            \\    __shared__ float cs[{[mc]d}];
            \\    const unsigned int h = blockIdx.y, tid = threadIdx.x;
            \\
        , .{ .n = desc.name, .t = T, .mc = desc.max_chunks }),
        .wgsl => fmt(
            \\@group(0) @binding(0) var<storage, read> partials: array<f32>;
            \\@group(0) @binding(1) var<storage, read_write> combined: array<f32>;
            \\@group(0) @binding(2) var<uniform> cp: Params;
            \\var<workgroup> cm: array<f32, {[mc]d}>;
            \\var<workgroup> cs: array<f32, {[mc]d}>;
            \\
            \\@compute @workgroup_size({[t]d})
            \\fn {[n]s}_combine(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {{
            \\    let h = group.y;
            \\
        , .{ .n = desc.name, .t = T, .mc = desc.max_chunks }),
    };
    // WGSL keeps the combine's bindings apart from the partial's (one
    // module, two entry points).
    const sc = if (lang == .wgsl) "partials" else "scratch";
    const oc = if (lang == .wgsl) "combined" else "out";
    const pc = if (lang == .wgsl) "cp" else "p";
    // Each chunk's weight `exp(max_c - big)` once, in workgroup memory;
    // the sums keep the chunk order.
    const combine = fmt(
        \\    {[hd_let]s}
        \\    {[stride_let]s}
        \\{[live]s}    {[fill_loop]s} cm[c] = {[sc]s}[base + c * (hd + 2u) + hd]; cs[c] = {[sc]s}[base + c * (hd + 2u) + hd + 1u]; }}
        \\    {[bar]s}
        \\    {[big0]s}
        \\    {[c_loop]s} big = {[big_join]s}; }}
        \\    {[bar]s}
        \\    {[fill_loop]s} cm[c] = antfly_dw_exp({[gap]s}); }}
        \\    {[bar]s}
        \\    {[total0]s}
        \\    {[c_loop]s} total = {[total_fma]s}; }}
        \\    {[e_loop]s}
        \\        {[value0]s}
        \\        {[value_loop]s}
        \\        {[oc]s}[h * hd + e] = {[norm]s};
        \\    }}
        \\}}
        \\
    , .{
        .hd_let = d.let(u, "hd", pc ++ ".head_dim"),
        .stride_let = d.let(u, "base", fmt("h * {s}.chunks * ({s}.head_dim + 2u)", .{ pc, pc })),
        // CUDA folds only the chunks holding live keys, [first, last); the
        // others are empty (maximum lowest, sum and values zero), so skipping
        // them leaves every sum and the maximum unchanged.
        .live = if (lang == .cuda) fmt(
            \\    const unsigned int kv_len = p.device_len != 0u ? steps[2] : p.kv_len;
            \\    const unsigned int lo = (p.window != 0u && kv_len > p.window) ? kv_len - p.window : 0u;
            \\    const unsigned int first = lo / {0d}u, last = min(p.chunks, (kv_len + {0d}u - 1u) / {0d}u);
            \\
        , .{C}) else "",
        .fill_loop = switch (lang) {
            .wgsl => fmt("for (var c: u32 = tid; c < {s}.chunks; c = c + {d}u) {{", .{ pc, T }),
            .cuda => fmt("for (unsigned int c = first + tid; c < last; c += {d}u) {{", .{T}),
            else => fmt("for (unsigned int c = tid; c < {s}.chunks; c += {d}u) {{", .{ pc, T }),
        },
        .sc = sc,
        .bar = d.barrier(),
        .big0 = d.variable(f, "big", d.lowest()),
        .c_loop = switch (lang) {
            .wgsl => fmt("for (var c: u32 = 0u; c < {s}.chunks; c = c + 1u) {{", .{pc}),
            .cuda => "for (unsigned int c = first; c < last; ++c) {",
            else => fmt("for (unsigned int c = 0u; c < {s}.chunks; ++c) {{", .{pc}),
        },
        .big_join = d.max("big", "cm[c]"),
        .gap = d.sub("cm[c]", "big"),
        .total0 = d.variable(f, "total", d.pick("0.0f", "0.0f", "0.0")),
        .total_fma = d.fma("cs[c]", "cm[c]", "total"),
        .e_loop = switch (lang) {
            .wgsl => fmt("for (var e: u32 = tid; e < hd; e = e + {d}u) {{", .{T}),
            else => fmt("for (unsigned int e = tid; e < hd; e += {d}u) {{", .{T}),
        },
        .value0 = d.variable(f, "value", d.pick("0.0f", "0.0f", "0.0")),
        // Metal issues eight chunks' loads before their FMAs (the same
        // order): the serial chain otherwise waits on every load, and the
        // combine took 12% of a 28.8k-key layer on an M4 Max.
        .value_loop = switch (lang) {
            .metal => fmt("unsigned int c = 0u; for (; c + 8u <= {0s}.chunks; c += 8u) {{ float s[8]; for (unsigned int j = 0u; j < 8u; ++j) s[j] = {1s}[base + (c + j) * (hd + 2u) + e]; for (unsigned int j = 0u; j < 8u; ++j) value = fma(s[j], cm[c + j], value); }} for (; c < {0s}.chunks; ++c) {{ value = fma({1s}[base + c * (hd + 2u) + e], cm[c], value); }}", .{ pc, sc }),
            else => fmt("{s} value = {s}; }}", .{
                switch (lang) {
                    .wgsl => fmt("for (var c: u32 = 0u; c < {s}.chunks; c = c + 1u) {{", .{pc}),
                    .cuda => "for (unsigned int c = first; c < last; ++c) {",
                    else => fmt("for (unsigned int c = 0u; c < {s}.chunks; ++c) {{", .{pc}),
                },
                d.fma(fmt("{s}[base + c * (hd + 2u) + e]", .{sc}), "cm[c]", "value"),
            }),
        },
        .oc = oc,
        .norm = d.div("value", "total"),
    });

    _ = header;
    _ = helpers;
    _ = row_fn;
    return before_partial ++ sig_partial ++ body ++ before_combine ++ sig_combine ++ combine;
}

/// The helpers every kernel of a dialect shares (params struct, `exp`,
/// page mapping, f16 loads), once per library or module.
pub fn renderHelpers(comptime lang: Lang) []const u8 {
    return comptime blk: {
        const d: D = .{ .lang = lang };
        const row_fn = switch (lang) {
            .metal => "inline uint antfly_dw_row(device const uint *pages, constant AntflyDecodeParams &p, uint j) {\n",
            .cuda => "static __device__ __forceinline__ unsigned int antfly_dw_row(const unsigned int *pages, const AntflyDecodeParams &p, unsigned int j) {\n",
            .wgsl => "fn antfly_dw_row(j: u32) -> u32 {\n",
        } ++ (if (lang == .wgsl)
            \\    if (p.page_size == 0u) { return j; }
            \\    let entry = pages[j / p.page_size];
            \\    let base = select(entry, entry * p.page_size, p.page_unit == 0u);
            \\    return base + j % p.page_size;
            \\}
            \\
        else
            \\    if (p.page_size == 0u) return j;
            \\    const unsigned int entry = pages[j / p.page_size];
            \\    const unsigned int base = p.page_unit == 0u ? entry * p.page_size : entry;
            \\    return base + j % p.page_size;
            \\}
            \\
        );
        const half = switch (lang) {
            // f16 caches are u32 words of two halves.
            .wgsl =>
            \\fn antfly_dw_k(index: u32) -> f32 {
            \\    let pair = unpack2x16float(bitcast<u32>(k[index >> 1u]));
            \\    return select(pair.x, pair.y, (index & 1u) == 1u);
            \\}
            \\fn antfly_dw_v(index: u32) -> f32 {
            \\    let pair = unpack2x16float(bitcast<u32>(v[index >> 1u]));
            \\    return select(pair.x, pair.y, (index & 1u) == 1u);
            \\}
            \\
            ,
            else => "",
        };
        break :blk paramsSource(d) ++ expSource(d) ++ half ++ row_fn;
    };
}

/// A standalone source: headers, helpers and the kernels of `desc`.
pub fn renderSource(comptime desc: DecodeAttention, comptime lang: Lang) []const u8 {
    const header = switch (lang) {
        .metal => "#include <metal_stdlib>\nusing namespace metal;\n",
        .cuda => "#include <cuda_fp16.h>\n",
        .wgsl => "",
    };
    return header ++ renderHelpers(lang) ++ render(desc, lang);
}

test "decode attention emulation matches f64 attention across chunks, pages and windows" {
    const desc: DecodeAttention = .{ .name = "t", .chunk_keys = 64, .threads = 64, .max_head_dim = 64 };
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();
    const Case = struct { kv: u32, heads: u32, kv_heads: u32, hd: u32, window: u32 = 0, paged: bool = false };
    for ([_]Case{
        .{ .kv = 1, .heads = 2, .kv_heads = 1, .hd = 32 },
        .{ .kv = 50, .heads = 4, .kv_heads = 2, .hd = 64 },
        .{ .kv = 200, .heads = 4, .kv_heads = 1, .hd = 32, .paged = true },
        .{ .kv = 300, .heads = 2, .kv_heads = 2, .hd = 16, .window = 70 },
    }) |case| {
        const a = std.testing.allocator;
        const pages = (case.kv + 15) / 16;
        const rows = pages * 16;
        const q = try a.alloc(f32, case.heads * case.hd);
        defer a.free(q);
        const k = try a.alloc(f32, rows * case.kv_heads * case.hd);
        defer a.free(k);
        const v = try a.alloc(f32, rows * case.kv_heads * case.hd);
        defer a.free(v);
        for (q) |*x| x.* = random.floatNorm(f32);
        for (k) |*x| x.* = random.floatNorm(f32);
        for (v) |*x| x.* = random.floatNorm(f32);
        const table = try a.alloc(u32, pages);
        defer a.free(table);
        for (table, 0..) |*t, i| t.* = @intCast(pages - 1 - i);
        const out = try a.alloc(f32, case.heads * case.hd);
        defer a.free(out);
        const want = try a.alloc(f64, case.heads * case.hd);
        defer a.free(want);
        const args: Args = .{ .q = q, .k = k, .v = v, .pages = if (case.paged) table else &.{}, .out = out, .p = .{
            .kv_len = case.kv,
            .heads = case.heads,
            .kv_heads = case.kv_heads,
            .head_dim = case.hd,
            .key_row = case.kv_heads * case.hd,
            .value_row = case.kv_heads * case.hd,
            .page_size = if (case.paged) 16 else 0,
            .page_unit = 0,
            .window = case.window,
            .chunks = @intCast(desc.chunks(case.kv)),
            .scale = 1.0 / @sqrt(@as(f32, @floatFromInt(case.hd))),
        } };
        emulate(desc, args);
        reference(args, want);
        for (out, want) |x, y| try std.testing.expectApproxEqAbs(y, @as(f64, x), 2e-5);
    }
}

test "decode attention exp agrees with the f64 exp to a few ulp" {
    var x: f32 = -80;
    while (x < 0) : (x += 0.37) {
        const got: f64 = expPoly(x);
        const want = @exp(@as(f64, x));
        try std.testing.expectApproxEqRel(want, got, 4e-7);
    }
    try std.testing.expectEqual(@as(f32, 0), expPoly(-std.math.inf(f32)));
}

test "decode attention renders every dialect" {
    const desc: DecodeAttention = .{ .name = "antfly_decode_attention_f16" };
    inline for (.{ Lang.metal, Lang.cuda, Lang.wgsl }) |lang| {
        const source = comptime renderSource(desc, lang);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_decode_attention_f16_partial") != null);
        try std.testing.expect(std.mem.indexOf(u8, source, "antfly_decode_attention_f16_combine") != null);
    }
}
