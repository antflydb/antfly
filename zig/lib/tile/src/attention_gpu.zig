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

//! CUDA and Metal renderers for extended `attention.Attention` descriptions
//! (layouts, masks, bias, rounding points, row/thread/matrix schedules,
//! split-K). Every policy in the description is emitted as written: the
//! exponential, the scale association, fused or round-to-nearest arithmetic,
//! the reduction tree and the rounding points are text in the kernel, not
//! choices left to a template.
//!
//! Launch contract (`attention.launch`, `attention.mergeLaunch`):
//!
//! | kernel | buffers | params |
//! |---|---|---|
//! | stage | q, k, v, out (or partials with split-K), [mask], [segments], [seq_starts], [bias] | `antfly_tile_attention_ex_params` (`attention.Params`) |
//! | merge | partials, out, [seq_starts] | same |
//!
//! Metal binds buffers in that order, then the params as `constant&`; row
//! and matrix schedules take their dynamic memory at threadgroup index 0.
//! CUDA passes the params by value after the pointers. A SIMD-group / warp
//! is 32 lanes.

const std = @import("std");
const attention = @import("attention.zig");
const Attention = attention.Attention;
const Element = attention.Element;

const fmt = std.fmt.comptimePrint;

pub const Lang = enum { metal, cuda };

fn sub(comptime text: []const u8, comptime pairs: anytype) []const u8 {
    comptime {
        @setEvalBranchQuota(4_000_000);
        var out: []const u8 = text;
        for (pairs) |pair| {
            var next: []const u8 = "";
            var i: usize = 0;
            while (i < out.len) {
                if (std.mem.startsWith(u8, out[i..], pair[0])) {
                    next = next ++ pair[1];
                    i += pair[0].len;
                } else {
                    next = next ++ out[i .. i + 1];
                    i += 1;
                }
            }
            out = next;
        }
        return out;
    }
}

/// Target spellings of the arithmetic the description names.
const Dialect = struct {
    lang: Lang,

    fn cu(comptime d: Dialect) bool {
        return d.lang == .cuda;
    }
    fn pick(comptime d: Dialect, comptime metal: []const u8, comptime cuda: []const u8) []const u8 {
        return if (d.cu()) cuda else metal;
    }
    fn uint(comptime d: Dialect) []const u8 {
        return d.pick("uint", "unsigned int");
    }
    fn barrier(comptime d: Dialect) []const u8 {
        return d.pick("threadgroup_barrier(mem_flags::mem_threadgroup);", "__syncthreads();");
    }
    fn negInf(comptime d: Dialect) []const u8 {
        return d.pick("(-INFINITY)", "(__int_as_float(0xff800000))");
    }
    fn fmax(comptime d: Dialect, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return d.pick("max(", "fmaxf(") ++ a ++ ", " ++ b ++ ")";
    }
    fn exp(comptime d: Dialect, comptime e: attention.Exp, comptime x: []const u8) []const u8 {
        return switch (e) {
            .precise => d.pick("precise::exp(", "expf("),
            .fast => d.pick("fast::exp(", "__expf("),
        } ++ x ++ ")";
    }
    fn add(comptime d: Dialect, comptime rn: bool, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return if (rn and d.cu()) "__fadd_rn(" ++ a ++ ", " ++ b ++ ")" else "(" ++ a ++ " + " ++ b ++ ")";
    }
    fn subtract(comptime d: Dialect, comptime rn: bool, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return if (rn and d.cu()) "__fsub_rn(" ++ a ++ ", " ++ b ++ ")" else "(" ++ a ++ " - " ++ b ++ ")";
    }
    fn mul(comptime d: Dialect, comptime rn: bool, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return if (rn and d.cu()) "__fmul_rn(" ++ a ++ ", " ++ b ++ ")" else "(" ++ a ++ " * " ++ b ++ ")";
    }
    fn div(comptime d: Dialect, comptime rn: bool, comptime a: []const u8, comptime b: []const u8) []const u8 {
        return if (rn and d.cu()) "__fdiv_rn(" ++ a ++ ", " ++ b ++ ")" else "(" ++ a ++ " / " ++ b ++ ")";
    }
    fn fma(comptime d: Dialect, comptime a: []const u8, comptime b: []const u8, comptime c: []const u8) []const u8 {
        return d.pick("fma(", "fmaf(") ++ a ++ ", " ++ b ++ ", " ++ c ++ ")";
    }
    fn elemType(comptime d: Dialect, comptime e: Element) []const u8 {
        return switch (e) {
            .f32 => "float",
            .f16 => "half",
            .bf16 => d.pick("bfloat", "__nv_bfloat16"),
        };
    }
    fn maskType(comptime d: Dialect, comptime m: attention.MaskElement) []const u8 {
        return switch (m) {
            .i64 => d.pick("long", "long long"),
            .u32 => d.uint(),
            .u8 => d.pick("uchar", "unsigned char"),
        };
    }
    /// Widen a stored element to F32.
    fn load(comptime d: Dialect, comptime e: Element, comptime x: []const u8) []const u8 {
        return switch (e) {
            .f32 => x,
            .f16 => d.pick("float(", "__half2float(") ++ x ++ ")",
            .bf16 => d.pick("float(", "__bfloat162float(") ++ x ++ ")",
        };
    }
    /// Round an F32 value to a stored element.
    fn convert(comptime d: Dialect, comptime e: Element, comptime x: []const u8) []const u8 {
        return switch (e) {
            .f32 => x,
            .f16 => d.pick("half(", "__float2half_rn(") ++ x ++ ")",
            .bf16 => d.pick("bfloat(", "__float2bfloat16_rn(") ++ x ++ ")",
        };
    }
    /// A rounding point: round to `e` and widen back to F32.
    fn round(comptime d: Dialect, comptime e: Element, comptime x: []const u8) []const u8 {
        return if (e == .f32) x else d.load(e, d.convert(e, x));
    }
    fn shuffle(comptime d: Dialect, comptime kind: attention.Shuffle, comptime x: []const u8, comptime off: []const u8) []const u8 {
        return switch (kind) {
            .xor => d.pick("simd_shuffle_xor(", "__shfl_xor_sync(0xffffffffu, "),
            .down => d.pick("simd_shuffle_down(", "__shfl_down_sync(0xffffffffu, "),
        } ++ x ++ ", " ++ off ++ ")";
    }
    fn broadcast0(comptime d: Dialect, comptime x: []const u8) []const u8 {
        return d.pick("simd_broadcast(" ++ x ++ ", (ushort)0)", "__shfl_sync(0xffffffffu, " ++ x ++ ", 0)");
    }
};

const Op = enum { sum, maximum };

/// Lane reduction of `x` over the 32 lanes. With `broadcast`, every lane
/// holds the result afterwards.
fn warpReduce(comptime d: Dialect, comptime kind: attention.Shuffle, comptime op: Op, comptime rn: bool, comptime x: []const u8, comptime broadcast: bool, comptime indent: []const u8) []const u8 {
    const step = switch (op) {
        .sum => d.add(rn, x, d.shuffle(kind, x, "off")),
        .maximum => d.fmax(x, d.shuffle(kind, x, "off")),
    };
    const loop = indent ++ d.pick("for (ushort off = 16; off > 0; off >>= 1) ", "for (unsigned int off = 16u; off > 0u; off >>= 1u) ") ++ x ++ " = " ++ step ++ ";\n";
    return loop ++ if (broadcast and kind == .down) indent ++ x ++ " = " ++ d.broadcast0(x) ++ ";\n" else "";
}

fn floatLiteral(comptime x: f32) []const u8 {
    const text = fmt("{e}", .{x});
    return text ++ "f";
}

/// Index, mask, bias and scale expressions of one description.
fn Exprs(comptime att: Attention, comptime d: Dialect) type {
    return struct {
        const D = fmt("{d}u", .{att.head_dim});
        const kv_heads = if (att.kv_group == 1) "p.heads" else fmt("(p.heads / {d}u)", .{att.kv_group});

        fn qrow(comptime i: []const u8) []const u8 {
            return if (att.mask.ragged) "(seq_begin + " ++ i ++ ")" else "(b * p.tq + " ++ i ++ ")";
        }
        fn krow(comptime j: []const u8) []const u8 {
            return if (att.mask.ragged) "(seq_begin + " ++ j ++ ")" else "(b * p.tk + " ++ j ++ ")";
        }
        fn qIdx(comptime i: []const u8, comptime e: []const u8) []const u8 {
            return switch (att.layout) {
                .token_major => qrow(i) ++ " * p.ld_q + h * " ++ D ++ " + " ++ e,
                .head_major => "((b * p.heads + h) * p.tq + " ++ i ++ ") * " ++ D ++ " + " ++ e,
            };
        }
        fn kIdx(comptime j: []const u8, comptime e: []const u8) []const u8 {
            return switch (att.layout) {
                .token_major => krow(j) ++ " * p.ld_k + g * " ++ D ++ " + " ++ e,
                .head_major => switch (att.key_order) {
                    .rows => "((b * " ++ kv_heads ++ " + g) * p.tk + " ++ j ++ ") * " ++ D ++ " + " ++ e,
                    .columns => "((b * " ++ kv_heads ++ " + g) * " ++ D ++ " + " ++ e ++ ") * p.tk + " ++ j,
                },
            };
        }
        fn vIdx(comptime j: []const u8, comptime e: []const u8) []const u8 {
            return switch (att.layout) {
                .token_major => krow(j) ++ " * p.ld_v + g * " ++ D ++ " + " ++ e,
                .head_major => "((b * " ++ kv_heads ++ " + g) * p.tk + " ++ j ++ ") * " ++ D ++ " + " ++ e,
            };
        }
        fn oIdx(comptime i: []const u8, comptime e: []const u8) []const u8 {
            return switch (att.layout) {
                .token_major => qrow(i) ++ " * p.ld_o + h * " ++ D ++ " + " ++ e,
                .head_major => "((b * p.heads + h) * p.tq + " ++ i ++ ") * " ++ D ++ " + " ++ e,
            };
        }
        /// Q, K and V values after the operand rounding point.
        fn qValue(comptime i: []const u8, comptime e: []const u8) []const u8 {
            return d.round(att.storage.operand, d.load(att.storage.q, "q[" ++ qIdx(i, e) ++ "]"));
        }
        fn kValue(comptime j: []const u8, comptime e: []const u8) []const u8 {
            return d.round(att.storage.operand, d.load(att.storage.k, "k[" ++ kIdx(j, e) ++ "]"));
        }
        fn vValue(comptime j: []const u8, comptime e: []const u8) []const u8 {
            return d.round(att.storage.operand, d.load(att.storage.v, "v[" ++ vIdx(j, e) ++ "]"));
        }
        fn scale() []const u8 {
            return switch (att.scale.source) {
                .param => "p.scale",
                .rsqrt_head_dim => d.pick("rsqrt((float)", "rsqrtf((float)") ++ D ++ ")",
                .constant => |c| floatLiteral(c),
            };
        }
        fn biasTerm(comptime i: []const u8, comptime j: []const u8) []const u8 {
            return switch (att.bias) {
                .none => "",
                .additive => " + bias[b * p.bias_batch + h * p.bias_head + " ++ i ++ " * p.bias_query + " ++ j ++ " * p.bias_key]",
                .relative => " + bias[h * (2u * p.relative_max + 1u) + antfly_tile_attention_relative(" ++ j ++ ", p.q_offset + " ++ i ++ ", p.relative_max)]",
            };
        }
        /// Scale and bias applied to a finished dot product.
        fn score(comptime dot: []const u8, comptime i: []const u8, comptime j: []const u8) []const u8 {
            const scaled = switch (att.scale.apply) {
                .query => dot,
                .score => d.mul(false, dot, scale()),
                .score_rn => d.mul(true, dot, scale()),
            };
            return scaled ++ biasTerm(i, j);
        }
        fn keyPadding(comptime row: []const u8) []const u8 {
            return if (att.mask.key_padding == null) "" else if (d.cu()) " && (!mask || mask[" ++ row ++ "] != 0)" else " && (mask[" ++ row ++ "] != 0)";
        }
        /// Per-key predicates the key range does not cover.
        fn keyValid(comptime i: []const u8, comptime j: []const u8) []const u8 {
            var s: []const u8 = "true" ++ keyPadding(krow(j));
            if (att.mask.segments) s = s ++ " && segments[" ++ qrow(i) ++ "] == segments[" ++ krow(j) ++ "]";
            return "(" ++ s ++ ")";
        }
        fn causalOn() []const u8 {
            return switch (att.mask.causal) {
                .none => "false",
                .runtime => "(p.causal != 0u)",
                .always => "true",
            };
        }
        /// Every predicate, for tile schedules that visit keys outside the
        /// query's own range.
        fn visible(comptime i: []const u8, comptime j: []const u8) []const u8 {
            var s: []const u8 = keyValid(i, j);
            if (att.mask.causal != .none) s = s ++ " && (!" ++ causalOn() ++ " || " ++ j ++ " <= p.q_offset + " ++ i ++ ")";
            if (att.mask.window) s = s ++ " && (p.window >= k_len || ((p.q_offset + " ++ i ++ " > " ++ j ++ ") ? p.q_offset + " ++ i ++ " - " ++ j ++ " : " ++ j ++ " - p.q_offset - " ++ i ++ ") <= p.window)";
            if (att.mask.query_padding) s = s ++ keyPadding(if (att.mask.ragged) "(seq_begin + " ++ i ++ ")" else "(b * p.tk + " ++ i ++ ")");
            return s;
        }
        fn initMax() []const u8 {
            return switch (att.softmax.max_init) {
                .neg_inf => d.negInf(),
                .lowest => "(-3.402823466e+38f)",
            };
        }
        /// exp(x - max) with the description's exponential, subtraction
        /// and finite guard.
        fn prob(comptime x: []const u8, comptime max: []const u8) []const u8 {
            const e = d.exp(att.softmax.exp, d.subtract(att.softmax.rn, x, max));
            return if (att.softmax.finite_guard) "(isfinite(" ++ max ++ ") ? " ++ e ++ " : 0.0f)" else e;
        }
        /// exp(old - new) for an online correction.
        fn correction(comptime old: []const u8, comptime new: []const u8) []const u8 {
            const e = d.exp(att.softmax.exp, d.subtract(att.softmax.rn, old, new));
            return if (att.softmax.finite_guard) "(isfinite(" ++ old ++ ") ? " ++ e ++ " : 0.0f)" else e;
        }
        fn finish(comptime acc: []const u8, comptime l: []const u8) []const u8 {
            if (att.softmax.normalize == .probabilities and att.split == null) return acc;
            return switch (att.softmax.final) {
                .divide => "(" ++ l ++ " > 0.0f ? " ++ d.div(att.softmax.rn, acc, l) ++ " : 0.0f)",
                .reciprocal => "(" ++ acc ++ " * (" ++ l ++ " > 0.0f ? 1.0f / " ++ l ++ " : 0.0f))",
            };
        }
        fn store(comptime x: []const u8) []const u8 {
            return d.convert(att.storage.out, x);
        }
        fn probability(comptime x: []const u8) []const u8 {
            return d.round(att.storage.probabilities, x);
        }

        /// Batch lengths and the kv head.
        fn prologue() []const u8 {
            const u = d.uint();
            var s: []const u8 = "    const " ++ u ++ " g = " ++ (if (att.kv_group == 1) "h" else fmt("h / {d}u", .{att.kv_group})) ++ ";\n";
            s = s ++ if (att.mask.ragged)
                "    const " ++ u ++ " seq_begin = seq_starts[b];\n    const " ++ u ++ " q_len = seq_starts[b + 1u] - seq_begin;\n    const " ++ u ++ " k_len = q_len;\n"
            else
                "    const " ++ u ++ " q_len = p.tq;\n    const " ++ u ++ " k_len = p.tk;\n";
            return s ++ "    (void)g; (void)k_len;\n";
        }
        /// Visible key range of query `i` (and of split `split`).
        fn keyRange() []const u8 {
            const u = d.uint();
            var s: []const u8 = "    const " ++ u ++ " qpos = p.q_offset + i;\n    (void)qpos;\n    " ++ u ++ " key_begin = 0u;\n    " ++ u ++ " key_end = k_len;\n";
            if (att.mask.causal != .none) s = s ++ "    if (" ++ causalOn() ++ " && qpos + 1u < key_end) key_end = qpos + 1u;\n";
            if (att.mask.window) s = s ++ "    if (p.window < k_len) {\n        key_begin = qpos > p.window ? qpos - p.window : 0u;\n        if (qpos + p.window + 1u < key_end) key_end = qpos + p.window + 1u;\n    }\n";
            if (att.split) |sp| s = s ++ fmt("    {{\n        const {s} split_begin = split * {d}u;\n        const {s} split_end = split_begin + {d}u;\n        if (key_begin < split_begin) key_begin = split_begin;\n        if (key_end > split_end) key_end = split_end;\n    }}\n", .{ u, sp.keys, u, sp.keys });
            s = s ++ "    if (key_begin > key_end) key_begin = key_end;\n";
            if (att.mask.query_padding) s = s ++ "    if (!(true" ++ keyPadding(if (att.mask.ragged) "(seq_begin + i)" else "(b * p.tk + i)") ++ ")) key_end = key_begin;\n";
            return s;
        }
        fn record() []const u8 {
            return fmt("(((b * p.tq + i) * p.heads + h) * p.splits + split) * {d}u", .{att.head_dim + 2});
        }
    };
}

/// Guarded declarations every kernel source carries.
fn preamble(comptime att: Attention, comptime d: Dialect) []const u8 {
    var s: []const u8 = d.pick("#include <metal_stdlib>\nusing namespace metal;\n", "#include <cuda_fp16.h>\n#include <cuda_bf16.h>\n");
    if (d.cu() and att.schedule == .matrix_tile and att.schedule.matrix_tile.accumulate == .shared) s = s ++ "#include <mma.h>\n";
    s = s ++ "#ifndef ANTFLY_TILE_ATTENTION_EX_PARAMS\n#define ANTFLY_TILE_ATTENTION_EX_PARAMS\nstruct antfly_tile_attention_ex_params {";
    for (@typeInfo(attention.Params).@"struct".field_names) |f| s = s ++ " " ++ (if (@FieldType(attention.Params, f) == f32) "float" else d.uint()) ++ " " ++ f ++ ";";
    s = s ++ " };\n#endif\n";
    if (att.bias == .relative) s = s ++ "#ifndef ANTFLY_TILE_ATTENTION_RELATIVE\n#define ANTFLY_TILE_ATTENTION_RELATIVE\n" ++ d.pick("inline", "static __device__ __forceinline__") ++ " " ++ d.uint() ++ " antfly_tile_attention_relative(" ++ d.uint() ++ " key, " ++ d.uint() ++ " query, " ++ d.uint() ++ " limit) { int distance = (int)key - (int)query; const int r = (int)limit; distance = distance < -r ? -r : (distance > r ? r : distance); return (" ++ d.uint() ++ ")(distance + r); }\n#endif\n";
    return s;
}

const Output = enum { out, partials };

fn signature(comptime att: Attention, comptime d: Dialect, comptime name: []const u8, comptime threads: u32, comptime output: Output, comptime metal_scratch: bool, comptime builtins: []const u8) []const u8 {
    var args: []const []const u8 = &.{};
    var slot: usize = 0;
    const In = struct {
        fn f(comptime dd: Dialect, comptime ty: []const u8, comptime n: []const u8, comptime s: usize) []const u8 {
            return if (dd.cu()) fmt("const {s} *__restrict__ {s}", .{ ty, n }) else fmt("device const {s} *{s} [[buffer({d})]]", .{ ty, n, s });
        }
        fn out(comptime dd: Dialect, comptime ty: []const u8, comptime n: []const u8, comptime s: usize) []const u8 {
            return if (dd.cu()) fmt("{s} *__restrict__ {s}", .{ ty, n }) else fmt("device {s} *{s} [[buffer({d})]]", .{ ty, n, s });
        }
    };
    args = args ++ .{In.f(d, d.elemType(att.storage.q), "q", 0)};
    args = args ++ .{In.f(d, d.elemType(att.storage.k), "k", 1)};
    args = args ++ .{In.f(d, d.elemType(att.storage.v), "v", 2)};
    args = args ++ .{switch (output) {
        .out => In.out(d, d.elemType(att.storage.out), "out", 3),
        .partials => In.out(d, "float", "partials", 3),
    }};
    slot = 4;
    if (att.mask.key_padding) |m| {
        args = args ++ .{In.f(d, d.maskType(m), "mask", slot)};
        slot += 1;
    }
    if (att.mask.segments) {
        args = args ++ .{In.f(d, d.uint(), "segments", slot)};
        slot += 1;
    }
    if (att.mask.ragged) {
        args = args ++ .{In.f(d, d.uint(), "seq_starts", slot)};
        slot += 1;
    }
    if (att.bias != .none) {
        args = args ++ .{In.f(d, "float", "bias", slot)};
        slot += 1;
    }
    args = args ++ .{if (d.cu()) "const antfly_tile_attention_ex_params p" else fmt("constant antfly_tile_attention_ex_params &p [[buffer({d})]]", .{slot})};
    if (!d.cu()) {
        if (metal_scratch) args = args ++ .{"threadgroup uchar *smem [[threadgroup(0)]]"};
        args = args ++ .{builtins};
    }
    var s: []const u8 = if (d.cu()) fmt("extern \"C\" __global__ void __launch_bounds__({d}) {s}(", .{ threads, name }) else "kernel void " ++ name ++ "(";
    for (args, 0..) |a, n| s = s ++ (if (n == 0) "" else ",\n    ") ++ a;
    return s ++ ") {\n";
}

const group_builtins = "uint3 tg [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint sg [[simdgroup_index_in_threadgroup]]";
const cuda_group_ids = "    const uint3 tg = blockIdx;\n    const unsigned int tid = threadIdx.x, lane = tid & 31u, sg = tid >> 5u;\n    (void)lane; (void)sg;\n";

fn groupIds(comptime d: Dialect) []const u8 {
    return if (d.cu()) cuda_group_ids else "    (void)tid; (void)lane; (void)sg;\n";
}

/// `b` (and `split`) from the z grid coordinate.
fn batchIds(comptime att: Attention, comptime d: Dialect) []const u8 {
    const u = d.uint();
    return if (att.split != null)
        "    const " ++ u ++ " b = tg.z / p.splits;\n    const " ++ u ++ " split = tg.z % p.splits;\n"
    else
        "    const " ++ u ++ " b = tg.z;\n";
}

/// Turns contraction off for kernels whose description rounds each product
/// and sum (Metal has no `__fadd_rn`).
fn metalExact(comptime att: Attention, comptime d: Dialect) []const u8 {
    return if (!d.cu() and (att.dot.accumulate == .separate_rn or att.softmax.rn or att.scale.apply == .score_rn)) "#pragma clang fp contract(off)\n" else "";
}

/// Lane-split dot of query registers `qv` with key `j` into `part`.
fn laneDot(comptime att: Attention, comptime d: Dialect, comptime indent: []const u8) []const u8 {
    const X = Exprs(att, d);
    var s: []const u8 = indent ++ "float part = 0.0f;\n";
    for (0..att.head_dim / 32) |t| {
        const e = fmt("lane + {d}u", .{32 * t});
        const term_k = X.kValue("j", e);
        const qv = fmt("qv[{d}]", .{t});
        s = s ++ indent ++ switch (att.dot.accumulate) {
            .contract => "part += " ++ qv ++ " * " ++ term_k ++ ";\n",
            .fma => "part = " ++ d.fma(qv, term_k, "part") ++ ";\n",
            .separate_rn => "part = " ++ (if (t == 0) d.mul(true, qv, term_k) else d.add(true, "part", d.mul(true, qv, term_k))) ++ ";\n",
        };
    }
    return s;
}

fn loadQueryRegisters(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    var s: []const u8 = fmt("    float qv[{d}];\n", .{att.head_dim / 32});
    for (0..att.head_dim / 32) |t| {
        const v = X.qValue("i", fmt("lane + {d}u", .{32 * t}));
        s = s ++ fmt("    qv[{d}] = ", .{t}) ++ (if (att.scale.apply == .query) d.mul(false, v, X.scale()) else v) ++ ";\n";
    }
    return s;
}

fn renderThreadPerOutput(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const threads = att.schedule.thread_per_output.threads;
    var s = signature(att, d, att.name, threads, .out, false, "uint gid [[thread_position_in_grid]]");
    s = s ++ metalExact(att, d);
    if (d.cu()) s = s ++ "    const unsigned int gid = blockIdx.x * blockDim.x + threadIdx.x;\n";
    s = s ++ "    const " ++ u ++ " e = gid % " ++ X.D ++ ";\n    " ++ u ++ " rest = gid / " ++ X.D ++ ";\n";
    s = s ++ switch (att.layout) {
        .token_major => "    const " ++ u ++ " h = rest % p.heads; rest /= p.heads;\n    const " ++ u ++ " i = rest % p.tq;\n    const " ++ u ++ " b = rest / p.tq;\n",
        .head_major => "    const " ++ u ++ " i = rest % p.tq; rest /= p.tq;\n    const " ++ u ++ " h = rest % p.heads;\n    const " ++ u ++ " b = rest / p.heads;\n",
    };
    s = s ++ "    if (b >= p.batch) return;\n" ++ X.prologue() ++ "    if (i >= q_len) return;\n" ++ X.keyRange();
    const q_term = if (att.scale.apply == .query) d.mul(false, X.qValue("i", "x"), X.scale()) else X.qValue("i", "x");
    const step = switch (att.dot.accumulate) {
        .contract => "score += " ++ q_term ++ " * " ++ X.kValue("j", "x") ++ ";",
        .fma => "score = " ++ d.fma(q_term, X.kValue("j", "x"), "score") ++ ";",
        .separate_rn => "score = " ++ d.add(true, "score", d.mul(true, q_term, X.kValue("j", "x"))) ++ ";",
    };
    const score_block = "        float score = 0.0f;\n        for (" ++ u ++ " x = 0u; x < " ++ X.D ++ "; ++x) " ++ step ++ "\n        score = " ++ X.score("score", "i", "j") ++ ";\n";
    s = s ++ "    float max_score = " ++ X.initMax() ++ ";\n";
    s = s ++ "    for (" ++ u ++ " j = key_begin; j < key_end; ++j) {\n        if (!" ++ X.keyValid("i", "j") ++ ") continue;\n" ++ score_block ++ "        max_score = " ++ d.fmax("max_score", "score") ++ ";\n    }\n";
    s = s ++ "    float denom = 0.0f;\n    float acc = 0.0f;\n";
    s = s ++ "    for (" ++ u ++ " j = key_begin; j < key_end; ++j) {\n        if (!" ++ X.keyValid("i", "j") ++ ") continue;\n" ++ score_block ++
        "        const float w = " ++ X.prob("score", "max_score") ++ ";\n        denom = " ++ d.add(att.softmax.rn, "denom", "w") ++ ";\n        acc += " ++ X.probability("w") ++ " * " ++ X.vValue("j", "e") ++ ";\n    }\n";
    s = s ++ "    out[" ++ X.oIdx("i", "e") ++ "] = " ++ X.store(X.finish("acc", "denom")) ++ ";\n}\n";
    return s;
}

fn storeRows(comptime att: Attention, comptime d: Dialect, comptime acc: []const u8, comptime l: []const u8, comptime m: []const u8, comptime e: []const u8, comptime indent: []const u8) []const u8 {
    const X = Exprs(att, d);
    if (att.split != null) return indent ++ "partials[" ++ X.record() ++ " + " ++ e ++ "] = " ++ acc ++ ";\n";
    _ = m;
    return indent ++ "out[" ++ X.oIdx("i", e) ++ "] = " ++ X.store(X.finish(acc, l)) ++ ";\n";
}

fn renderWarpPerQuery(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const E = att.head_dim / 32;
    var s = signature(att, d, att.name, 32 * att.queries_per_block, if (att.split != null) .partials else .out, false, group_builtins);
    s = s ++ metalExact(att, d) ++ groupIds(d);
    s = s ++ "    const " ++ u ++ " h = tg.y;\n" ++ fmt("    const {s} i = tg.x * {d}u + sg;\n", .{ u, att.queries_per_block }) ++ batchIds(att, d);
    s = s ++ "    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue() ++ "    if (i >= q_len) return;\n" ++ X.keyRange();
    s = s ++ loadQueryRegisters(att, d) ++ fmt("    float o[{d}];\n    for ({s} t = 0u; t < {d}u; ++t) o[t] = 0.0f;\n", .{ E, u, E });
    s = s ++ "    float m = " ++ X.initMax() ++ ";\n    float l = 0.0f;\n";
    s = s ++ "    for (" ++ u ++ " j = key_begin; j < key_end; ++j) {\n        if (!" ++ X.keyValid("i", "j") ++ ") continue;\n";
    s = s ++ laneDot(att, d, "        ") ++ warpReduce(d, att.dot.shuffle, .sum, att.dot.accumulate == .separate_rn, "part", true, "        ");
    s = s ++ "        const float sc = " ++ X.score("part", "i", "j") ++ ";\n";
    s = s ++ "        const float m_new = " ++ d.fmax("m", "sc") ++ ";\n";
    s = s ++ "        const float corr = " ++ X.correction("m", "m_new") ++ ";\n";
    s = s ++ "        const float pr = " ++ d.exp(att.softmax.exp, d.subtract(att.softmax.rn, "sc", "m_new")) ++ ";\n";
    s = s ++ "        l = l * corr + pr;\n        const float pv = " ++ X.probability("pr") ++ ";\n";
    for (0..E) |t| s = s ++ fmt("        o[{d}] = o[{d}] * corr + pv * ", .{ t, t }) ++ X.vValue("j", fmt("lane + {d}u", .{32 * t})) ++ ";\n";
    s = s ++ "        m = m_new;\n    }\n";
    for (0..E) |t| s = s ++ storeRows(att, d, fmt("o[{d}]", .{t}), "l", "m", fmt("lane + {d}u", .{32 * t}), "    ");
    if (att.split != null) s = s ++ "    if (lane == 0u) {\n        partials[" ++ X.record() ++ " + " ++ X.D ++ "] = m;\n        partials[" ++ X.record() ++ " + " ++ X.D ++ " + 1u] = l;\n    }\n";
    return s ++ "}\n";
}

fn combine(comptime d: Dialect, comptime op: Op, comptime rn: bool, comptime lo: usize, comptime hi: usize, comptime pairwise: bool) []const u8 {
    if (hi - lo == 1) return fmt("partial[{d}]", .{lo});
    if (!pairwise) return opText(d, op, rn, combine(d, op, rn, lo, hi - 1, false), fmt("partial[{d}]", .{hi - 1}));
    const mid = lo + (hi - lo) / 2;
    return opText(d, op, rn, combine(d, op, rn, lo, mid, true), combine(d, op, rn, mid, hi, true));
}

fn opText(comptime d: Dialect, comptime op: Op, comptime rn: bool, comptime a: []const u8, comptime b: []const u8) []const u8 {
    return switch (op) {
        .sum => d.add(rn, a, b),
        .maximum => d.fmax(a, b),
    };
}

/// One row-block reduction of the staged scores into `result`. For the sum,
/// `body` turns each score into a probability first.
fn rowReduce(comptime att: Attention, comptime d: Dialect, comptime op: Op, comptime result: []const u8) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const W = att.schedule.row_block.warps;
    const T = 32 * W;
    const rn = att.softmax.rn;
    const init = if (op == .sum) "0.0f" else X.initMax();
    const slot = "scores[j - key_begin]";
    const visit = switch (op) {
        .maximum => "x = " ++ d.fmax("x", slot) ++ ";",
        .sum => "{ const float pr = " ++ X.prob(slot, "row_max") ++ "; " ++ slot ++ " = pr; x = " ++ d.add(rn, "x", "pr") ++ "; }",
    };
    const bar = "    " ++ d.barrier() ++ "\n";
    return switch (att.softmax.reduce) {
        .serial => "    if (tid == 0u) {\n        float x = " ++ init ++ ";\n        for (" ++ u ++ " j = key_begin; j < key_end; ++j) " ++ visit ++ "\n        " ++ result ++ " = x;\n    }\n" ++ bar,
        .warp_partials => blk: {
            var s: []const u8 = "    {\n        float x = " ++ init ++ ";\n" ++ fmt("        for ({s} j = key_begin + tid; j < key_end; j += {d}u) ", .{ u, T }) ++ visit ++ "\n";
            s = s ++ warpReduce(d, att.dot.shuffle, op, rn, "x", false, "        ") ++ "        if (lane == 0u) partial[sg] = x;\n    }\n" ++ bar;
            s = s ++ switch (att.softmax.combine) {
                .shuffle => fmt("    if (sg == 0u) {{\n        float x = lane < {d}u ? partial[lane] : {s};\n", .{ W, init }) ++ warpReduce(d, .down, op, rn, "x", false, "        ") ++ "        if (lane == 0u) " ++ result ++ " = x;\n    }\n",
                .pairwise => "    if (tid == 0u) " ++ result ++ " = " ++ combine(d, op, rn, 0, W, std.math.isPowerOfTwo(W)) ++ ";\n",
                .serial => "    if (tid == 0u) " ++ result ++ " = " ++ combine(d, op, rn, 0, W, false) ++ ";\n",
            };
            break :blk s ++ bar;
        },
        .tree => blk: {
            const TT = if (att.softmax.tree_threads == 0) T else att.softmax.tree_threads;
            var s: []const u8 = fmt("    if (tid < {d}u) {{\n        float x = {s};\n        for ({s} j = key_begin + tid; j < key_end; j += {d}u) ", .{ TT, init, u, TT }) ++ visit ++ "\n        tree[tid] = x;\n    }\n" ++ bar;
            s = s ++ fmt("    for ({s} stride = {d}u; stride > 0u; stride >>= 1u) {{\n        if (tid < stride) tree[tid] = ", .{ u, TT / 2 }) ++ opText(d, op, rn, "tree[tid]", "tree[tid + stride]") ++ ";\n    " ++ bar ++ "    }\n";
            break :blk s ++ "    if (tid == 0u) " ++ result ++ " = tree[0];\n" ++ bar;
        },
    };
}

fn renderRowBlock(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const r = att.schedule.row_block;
    const T = 32 * r.warps;
    const shared = d.pick("threadgroup float", "__shared__ float");
    var s = signature(att, d, att.name, T, if (att.split != null) .partials else .out, true, group_builtins);
    s = s ++ metalExact(att, d) ++ groupIds(d);
    s = s ++ "    const " ++ u ++ " i = tg.x;\n    const " ++ u ++ " h = tg.y;\n" ++ batchIds(att, d);
    s = s ++ "    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue() ++ "    if (i >= q_len) return;\n" ++ X.keyRange();
    s = s ++ fmt("    if (key_end - key_begin > {d}u) return;\n", .{r.max_keys});
    s = s ++ d.pick("    threadgroup float *scores = (threadgroup float *)smem;\n", "    extern __shared__ float scores[];\n");
    if (att.softmax.reduce == .warp_partials) s = s ++ fmt("    {s} partial[{d}];\n", .{ shared, r.warps });
    s = s ++ fmt("    {s} row_stats[2];\n", .{shared});
    if (att.softmax.reduce == .tree) s = s ++ fmt("    {s} tree[{d}];\n", .{ shared, if (att.softmax.tree_threads == 0) T else att.softmax.tree_threads });
    s = s ++ loadQueryRegisters(att, d);
    s = s ++ fmt("    for ({s} j = key_begin + sg; j < key_end; j += {d}u) {{\n", .{ u, r.warps });
    s = s ++ "        const bool valid = " ++ X.keyValid("i", "j") ++ ";\n" ++ laneDot(att, d, "        ");
    // Masked keys keep a zero dot so every lane joins the same shuffles.
    s = s ++ "        if (!valid) part = 0.0f;\n";
    s = s ++ warpReduce(d, att.dot.shuffle, .sum, att.dot.accumulate == .separate_rn, "part", false, "        ");
    s = s ++ "        if (lane == 0u) scores[j - key_begin] = valid ? " ++ X.score("part", "i", "j") ++ " : " ++ d.negInf() ++ ";\n    }\n    " ++ d.barrier() ++ "\n";
    s = s ++ rowReduce(att, d, .maximum, "row_stats[0]") ++ "    const float row_max = row_stats[0];\n";
    s = s ++ rowReduce(att, d, .sum, "row_stats[1]") ++ "    const float row_sum = row_stats[1];\n";
    if (att.softmax.normalize == .probabilities)
        s = s ++ fmt("    for ({s} j = key_begin + tid; j < key_end; j += {d}u) scores[j - key_begin] = ", .{ u, T }) ++ d.div(att.softmax.rn, "scores[j - key_begin]", "row_sum") ++ ";\n    " ++ d.barrier() ++ "\n";
    s = s ++ fmt("    for ({s} e = tid; e < {s}; e += {d}u) {{\n        float acc = 0.0f;\n", .{ u, X.D, T });
    s = s ++ "        for (" ++ u ++ " j = key_begin; j < key_end; ++j) acc += " ++ X.probability("scores[j - key_begin]") ++ " * " ++ X.vValue("j", "e") ++ ";\n";
    s = s ++ storeRows(att, d, "acc", "row_sum", "row_max", "e", "        ") ++ "    }\n";
    if (att.split != null) s = s ++ "    if (tid == 0u) {\n        partials[" ++ X.record() ++ " + " ++ X.D ++ "] = row_max;\n        partials[" ++ X.record() ++ " + " ++ X.D ++ " + 1u] = row_sum;\n    }\n";
    return s ++ "}\n";
}

/// Shared tile pointers, Q staging and the per-tile key range.
fn matrixPrologue(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const m = att.schedule.matrix_tile;
    const L = attention.matrixShared(att);
    const T = 32 * m.warps;
    const op = d.elemType(att.storage.operand);
    const tg_ptr = d.pick("threadgroup ", "");
    const base = d.pick("smem", "antfly_attention_smem");
    var s: []const u8 = groupIds(d);
    s = s ++ "    const " ++ u ++ " h = tg.y;\n    const " ++ u ++ " b = tg.z;\n    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue();
    s = s ++ fmt("    const {s} start = tg.x * {d}u;\n    if (start >= q_len) return;\n", .{ u, m.query_rows });
    if (d.cu()) s = s ++ "    extern __shared__ __align__(128) unsigned char antfly_attention_smem[];\n";
    const Ptr = struct {
        fn f(comptime pre: []const u8, comptime ty: []const u8, comptime name: []const u8, comptime b: []const u8, comptime off: u32) []const u8 {
            return fmt("    {s}{s} *{s} = ({s}{s} *)({s} + {d});\n", .{ pre, ty, name, pre, ty, b, off });
        }
    };
    s = s ++ Ptr.f(tg_ptr, op, "qt", base, L.q) ++ Ptr.f(tg_ptr, op, "kt", base, L.k) ++ Ptr.f(tg_ptr, op, "vt", base, L.v) ++ Ptr.f(tg_ptr, op, "probabilities", base, L.probabilities);
    if (m.accumulate == .shared) s = s ++ Ptr.f(tg_ptr, "float", "scores", base, L.scores) ++ Ptr.f(tg_ptr, "float", "output", base, L.output);
    s = s ++ Ptr.f(tg_ptr, "float", "maximum", base, L.maximum) ++ Ptr.f(tg_ptr, "float", "denominator", base, L.denominator) ++ Ptr.f(tg_ptr, "float", "alpha", base, L.alpha);
    const q_load = X.qValue("qi", "c");
    const q_staged = if (att.scale.apply == .query) d.mul(false, q_load, X.scale()) else q_load;
    s = s ++ fmt("    for ({s} x = tid; x < {d}u; x += {d}u) {{\n        const {s} row = x / {s}, c = x % {s}, qi = start + row;\n", .{ u, m.query_rows * att.head_dim, T, u, X.D, X.D });
    s = s ++ fmt("        qt[row * {d}u + c] = ", .{L.pitch}) ++ d.convert(att.storage.operand, "qi < q_len ? " ++ q_staged ++ " : 0.0f") ++ ";\n";
    if (m.accumulate == .shared) s = s ++ "        output[x] = 0.0f;\n";
    s = s ++ "    }\n" ++ fmt("    if (tid < {d}u) {{ maximum[tid] = {s}; denominator[tid] = 0.0f; }}\n    {s}\n", .{ m.query_rows, d.negInf(), d.barrier() });
    s = s ++ "    " ++ u ++ " tile_begin = 0u;\n    " ++ u ++ " tile_end = k_len;\n";
    if (att.mask.causal != .none) s = s ++ fmt("    if ({s} && p.q_offset + start + {d}u < tile_end) tile_end = p.q_offset + start + {d}u;\n", .{ X.causalOn(), m.query_rows, m.query_rows });
    if (att.mask.window) s = s ++ fmt("    if (p.window < k_len) {{\n        const {s} first = p.q_offset + start;\n        tile_begin = first > p.window ? ((first - p.window) / {d}u) * {d}u : 0u;\n        if (first + {d}u + p.window < tile_end) tile_end = first + {d}u + p.window;\n    }}\n", .{ u, m.key_cols, m.key_cols, m.query_rows, m.query_rows });
    s = s ++ fmt("    for ({s} key_start = tile_begin; key_start < tile_end; key_start += {d}u) {{\n", .{ u, m.key_cols });
    s = s ++ fmt("        for ({s} x = tid; x < {d}u; x += {d}u) {{\n            const {s} n = x / {s}, c = x % {s}, key = key_start + n;\n", .{ u, m.key_cols * att.head_dim, T, u, X.D, X.D });
    s = s ++ "            const bool ok = key < k_len" ++ X.keyPadding(X.krow("key")) ++ ";\n";
    s = s ++ fmt("            kt[n * {d}u + c] = ", .{L.pitch}) ++ d.convert(att.storage.operand, "ok ? " ++ d.load(att.storage.k, "k[" ++ X.kIdx("key", "c") ++ "]") ++ " : 0.0f") ++ ";\n";
    s = s ++ fmt("            vt[n * {d}u + c] = ", .{L.pitch}) ++ d.convert(att.storage.operand, "ok ? " ++ d.load(att.storage.v, "v[" ++ X.vIdx("key", "c") ++ "]") ++ " : 0.0f") ++ ";\n";
    s = s ++ "        }\n        " ++ d.barrier() ++ "\n";
    return s;
}

fn renderMatrixShared(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const m = att.schedule.matrix_tile;
    const L = attention.matrixShared(att);
    const T = 32 * m.warps;
    const M = m.query_rows;
    const N = m.key_cols;
    const tile: u32 = if (d.cu()) 16 else 8;
    const op = d.elemType(att.storage.operand);
    if (!d.cu() and L.total > 32768) @compileError(fmt("attention `{s}`: {d} bytes of threadgroup memory exceed Metal's 32 KiB", .{ att.name, L.total }));
    var s = signature(att, d, att.name, T, .out, true, group_builtins);
    s = s ++ metalExact(att, d) ++ matrixPrologue(att, d);
    // Scores S = Q K^T, one tile x tile block per step.
    s = s ++ fmt("        for ({s} t = sg; t < {d}u; t += {d}u) {{\n            const {s} qr = t / {d}u, kc = t % {d}u;\n", .{ u, (M / tile) * (N / tile), m.warps, u, N / tile, N / tile });
    if (d.cu()) {
        s = s ++ "            nvcuda::wmma::fragment<nvcuda::wmma::accumulator, 16, 16, 16, float> dot;\n            nvcuda::wmma::fill_fragment(dot, 0.0f);\n";
        s = s ++ fmt("            for (unsigned int d0 = 0u; d0 < {d}u; d0 += 16u) {{\n", .{att.head_dim});
        s = s ++ fmt("                nvcuda::wmma::fragment<nvcuda::wmma::matrix_a, 16, 16, 16, {s}, nvcuda::wmma::row_major> qf;\n                nvcuda::wmma::fragment<nvcuda::wmma::matrix_b, 16, 16, 16, {s}, nvcuda::wmma::col_major> kf;\n", .{ op, op });
        s = s ++ fmt("                nvcuda::wmma::load_matrix_sync(qf, qt + qr * {d}u + d0, {d});\n                nvcuda::wmma::load_matrix_sync(kf, kt + kc * {d}u + d0, {d});\n                nvcuda::wmma::mma_sync(dot, qf, kf, dot);\n            }}\n", .{ 16 * L.pitch, L.pitch, 16 * L.pitch, L.pitch });
        s = s ++ fmt("            nvcuda::wmma::store_matrix_sync(scores + qr * {d}u + kc * 16u, dot, {d}, nvcuda::wmma::mem_row_major);\n        }}\n", .{ 16 * N, N });
    } else {
        s = s ++ "            simdgroup_float8x8 dot = make_filled_simdgroup_matrix<float, 8, 8>(0.0f);\n";
        s = s ++ fmt("            for (uint d0 = 0u; d0 < {d}u; d0 += 8u) {{\n                simdgroup_{s}8x8 qf;\n                simdgroup_{s}8x8 kf;\n", .{ att.head_dim, op, op });
        s = s ++ fmt("                simdgroup_load(qf, qt + qr * {d}u + d0, {d});\n                simdgroup_load(kf, kt + kc * {d}u + d0, {d}, ulong2(0, 0), true);\n                simdgroup_multiply_accumulate(dot, qf, kf, dot);\n            }}\n", .{ 8 * L.pitch, L.pitch, 8 * L.pitch, L.pitch });
        s = s ++ fmt("            simdgroup_store(dot, scores + qr * {d}u + kc * 8u, {d});\n        }}\n", .{ 8 * N, N });
    }
    s = s ++ "        " ++ d.barrier() ++ "\n";
    // Online softmax: each warp owns rows, each lane N / 32 columns.
    const RPW = M / m.warps;
    const CPL = N / 32;
    s = s ++ fmt("        for ({s} rr = 0u; rr < {d}u; ++rr) {{\n            const {s} row = sg * {d}u + rr, qi = start + row;\n            float values[{d}];\n            float next_max = {s};\n", .{ u, RPW, u, RPW, CPL, d.negInf() });
    s = s ++ fmt("            for ({s} c = 0u; c < {d}u; ++c) {{\n                const {s} n = lane + 32u * c, key = key_start + n;\n", .{ u, CPL, u });
    s = s ++ "                const bool ok = qi < q_len && key < k_len && " ++ X.visible("qi", "key") ++ ";\n";
    s = s ++ fmt("                values[c] = ok ? ", .{}) ++ X.score(fmt("scores[row * {d}u + n]", .{N}), "qi", "key") ++ " : " ++ d.negInf() ++ ";\n                next_max = " ++ d.fmax("next_max", "values[c]") ++ ";\n            }\n";
    s = s ++ warpReduce(d, att.dot.shuffle, .maximum, false, "next_max", true, "            ");
    s = s ++ "            const float m_new = " ++ d.fmax("maximum[row]", "next_max") ++ ";\n";
    s = s ++ "            const float a = " ++ X.correction("maximum[row]", "m_new") ++ ";\n            float sum = 0.0f;\n";
    s = s ++ fmt("            for ({s} c = 0u; c < {d}u; ++c) {{\n                const float pr = ", .{ u, CPL }) ++ X.prob("values[c]", "m_new") ++ ";\n";
    s = s ++ fmt("                probabilities[row * {d}u + lane + 32u * c] = ", .{N}) ++ d.convert(att.storage.operand, "pr") ++ ";\n                sum = " ++ d.add(att.softmax.rn, "sum", "pr") ++ ";\n            }\n";
    s = s ++ warpReduce(d, att.dot.shuffle, .sum, att.softmax.rn, "sum", false, "            ");
    s = s ++ "            if (lane == 0u) {\n                alpha[row] = a;\n                denominator[row] = denominator[row] * a + sum;\n                maximum[row] = m_new;\n            }\n        }\n        " ++ d.barrier() ++ "\n";
    s = s ++ fmt("        for ({s} x = tid; x < {d}u; x += {d}u) output[x] *= alpha[x / {s}];\n        {s}\n", .{ u, M * att.head_dim, T, X.D, d.barrier() });
    // Output += P V.
    s = s ++ fmt("        for ({s} t = sg; t < {d}u; t += {d}u) {{\n            const {s} qr = t / {d}u, dc = t % {d}u;\n", .{ u, (M / tile) * (att.head_dim / tile), m.warps, u, att.head_dim / tile, att.head_dim / tile });
    if (d.cu()) {
        s = s ++ fmt("            nvcuda::wmma::fragment<nvcuda::wmma::accumulator, 16, 16, 16, float> acc;\n            nvcuda::wmma::load_matrix_sync(acc, output + qr * {d}u + dc * 16u, {d}, nvcuda::wmma::mem_row_major);\n", .{ 16 * att.head_dim, att.head_dim });
        s = s ++ fmt("            for (unsigned int n0 = 0u; n0 < {d}u; n0 += 16u) {{\n                nvcuda::wmma::fragment<nvcuda::wmma::matrix_a, 16, 16, 16, {s}, nvcuda::wmma::row_major> pf;\n                nvcuda::wmma::fragment<nvcuda::wmma::matrix_b, 16, 16, 16, {s}, nvcuda::wmma::row_major> vf;\n", .{ N, op, op });
        s = s ++ fmt("                nvcuda::wmma::load_matrix_sync(pf, probabilities + qr * {d}u + n0, {d});\n                nvcuda::wmma::load_matrix_sync(vf, vt + n0 * {d}u + dc * 16u, {d});\n                nvcuda::wmma::mma_sync(acc, pf, vf, acc);\n            }}\n", .{ 16 * N, N, L.pitch, L.pitch });
        s = s ++ fmt("            nvcuda::wmma::store_matrix_sync(output + qr * {d}u + dc * 16u, acc, {d}, nvcuda::wmma::mem_row_major);\n        }}\n", .{ 16 * att.head_dim, att.head_dim });
    } else {
        s = s ++ fmt("            simdgroup_float8x8 acc;\n            simdgroup_load(acc, output + qr * {d}u + dc * 8u, {d});\n", .{ 8 * att.head_dim, att.head_dim });
        s = s ++ fmt("            for (uint n0 = 0u; n0 < {d}u; n0 += 8u) {{\n                simdgroup_{s}8x8 pf;\n                simdgroup_{s}8x8 vf;\n", .{ N, op, op });
        s = s ++ fmt("                simdgroup_load(pf, probabilities + qr * {d}u + n0, {d});\n                simdgroup_load(vf, vt + n0 * {d}u + dc * 8u, {d});\n                simdgroup_multiply_accumulate(acc, pf, vf, acc);\n            }}\n", .{ 8 * N, N, L.pitch, L.pitch });
        s = s ++ fmt("            simdgroup_store(acc, output + qr * {d}u + dc * 8u, {d});\n        }}\n", .{ 8 * att.head_dim, att.head_dim });
    }
    s = s ++ "        " ++ d.barrier() ++ "\n    }\n";
    s = s ++ fmt("    for ({s} x = tid; x < {d}u; x += {d}u) {{\n        const {s} row = x / {s}, c = x % {s}, qi = start + row;\n", .{ u, M * att.head_dim, T, u, X.D, X.D });
    s = s ++ "        if (qi < q_len) out[" ++ X.oIdx("qi", "c") ++ "] = " ++ X.store("(denominator[row] > 0.0f ? " ++ d.div(att.softmax.rn, "output[x]", "denominator[row]") ++ " : 0.0f)") ++ ";\n    }\n}\n";
    return s;
}

/// CUDA register-accumulator tile: PTX m16n8k16 with `ldmatrix`, query
/// groups of 16 rows scored by even warps, the output split in head-dim
/// halves across warp pairs and rescaled in registers.
fn renderMatrixRegisters(comptime att: Attention, comptime d: Dialect) []const u8 {
    if (!d.cu()) @compileError("the register matrix schedule is CUDA only");
    const X = Exprs(att, d);
    const m = att.schedule.matrix_tile;
    const L = attention.matrixShared(att);
    const T = 32 * m.warps;
    const M = m.query_rows;
    const N = m.key_cols;
    const P = L.pitch;
    const PP = N + 8;
    const NT = N / 8;
    const F = att.head_dim / 16;
    var s = signature(att, d, att.name, T, .out, true, group_builtins);
    s = s ++ "#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800\n";
    s = s ++ matrixPrologue(att, d);
    // matrixPrologue opened the key loop and staged K/V; scores follow.
    s = s ++ "        if ((sg & 1u) == 0u) {\n            const unsigned int group = sg / 2u;\n" ++ fmt("            float sc[{d}][4] = {{}};\n", .{NT});
    s = s ++ fmt("            for (unsigned int d0 = 0u; d0 < {d}u; d0 += 16u) {{\n                unsigned int qa[4];\n", .{att.head_dim});
    s = s ++ fmt("                const unsigned int qa_addr = __cvta_generic_to_shared(qt + (group * 16u + lane % 16u) * {d}u + d0 + (lane / 16u) * 8u);\n", .{P});
    s = s ++ "                asm volatile(\"ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];\" : \"=r\"(qa[0]), \"=r\"(qa[1]), \"=r\"(qa[2]), \"=r\"(qa[3]) : \"r\"(qa_addr));\n";
    s = s ++ fmt("                for (unsigned int tile = 0u; tile < {d}u; ++tile) {{\n                    unsigned int kb[2];\n", .{NT});
    s = s ++ fmt("                    const unsigned int kb_addr = __cvta_generic_to_shared(kt + (tile * 8u + lane % 8u) * {d}u + d0 + ((lane / 8u) % 2u) * 8u);\n", .{P});
    s = s ++ "                    asm volatile(\"ldmatrix.sync.aligned.m8n8.x2.shared.b16 {%0,%1}, [%2];\" : \"=r\"(kb[0]), \"=r\"(kb[1]) : \"r\"(kb_addr));\n";
    s = s ++ "                    asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\" : \"+f\"(sc[tile][0]), \"+f\"(sc[tile][1]), \"+f\"(sc[tile][2]), \"+f\"(sc[tile][3]) : \"r\"(qa[0]), \"r\"(qa[1]), \"r\"(qa[2]), \"r\"(qa[3]), \"r\"(kb[0]), \"r\"(kb[1]));\n";
    s = s ++ "                }\n            }\n";
    s = s ++ fmt("            for (unsigned int r = 0u; r < 2u; ++r) {{\n                const unsigned int row = group * 16u + lane / 4u + r * 8u, qi = start + row;\n                float values[{d}];\n                float next_max = {s};\n", .{ 2 * NT, d.negInf() });
    s = s ++ fmt("                for (unsigned int c = 0u; c < {d}u; ++c) {{\n                    const unsigned int column = (c / 2u) * 8u + (lane % 4u) * 2u + c % 2u, key = key_start + column;\n", .{2 * NT});
    s = s ++ "                    const bool ok = qi < q_len && key < k_len && " ++ X.visible("qi", "key") ++ ";\n";
    s = s ++ "                    values[c] = ok ? " ++ X.score("sc[c / 2u][r * 2u + c % 2u]", "qi", "key") ++ " : " ++ d.negInf() ++ ";\n                    next_max = fmaxf(next_max, values[c]);\n                }\n";
    s = s ++ "                next_max = fmaxf(next_max, __shfl_xor_sync(0xffffffffu, next_max, 2, 4));\n                next_max = fmaxf(next_max, __shfl_xor_sync(0xffffffffu, next_max, 1, 4));\n                next_max = fmaxf(maximum[row], next_max);\n";
    s = s ++ "                const float correction = " ++ X.correction("maximum[row]", "next_max") ++ ";\n                float sum = 0.0f;\n";
    s = s ++ fmt("                for (unsigned int c = 0u; c < {d}u; ++c) {{\n                    const float pr = ", .{2 * NT}) ++ X.prob("values[c]", "next_max") ++ ";\n";
    s = s ++ fmt("                    probabilities[row * {d}u + (c / 2u) * 8u + (lane % 4u) * 2u + c % 2u] = __float2half_rn(pr);\n                    sum = ", .{PP}) ++ d.add(att.softmax.rn, "sum", "pr") ++ ";\n                }\n";
    s = s ++ "                sum = " ++ d.add(att.softmax.rn, "sum", "__shfl_xor_sync(0xffffffffu, sum, 2, 4)") ++ ";\n                sum = " ++ d.add(att.softmax.rn, "sum", "__shfl_xor_sync(0xffffffffu, sum, 1, 4)") ++ ";\n";
    s = s ++ "                if ((lane % 4u) == 0u) {\n                    alpha[row] = correction;\n                    denominator[row] = denominator[row] * correction + sum;\n                    maximum[row] = next_max;\n                }\n            }\n        }\n        __syncthreads();\n";
    s = s ++ "        const unsigned int query_group = sg / 2u, output_half = sg % 2u, first_row = query_group * 16u + lane / 4u;\n";
    s = s ++ fmt("        for (unsigned int f = 0u; f < {d}u; ++f) {{\n            output[f][0] *= alpha[first_row];\n            output[f][1] *= alpha[first_row];\n            output[f][2] *= alpha[first_row + 8u];\n            output[f][3] *= alpha[first_row + 8u];\n        }}\n", .{F});
    s = s ++ fmt("        for (unsigned int n0 = 0u; n0 < {d}u; n0 += 16u) {{\n            unsigned int pa[4];\n            const unsigned int pa_addr = __cvta_generic_to_shared(probabilities + (query_group * 16u + lane % 16u) * {d}u + n0 + (lane / 16u) * 8u);\n", .{ N, PP });
    s = s ++ "            asm volatile(\"ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];\" : \"=r\"(pa[0]), \"=r\"(pa[1]), \"=r\"(pa[2]), \"=r\"(pa[3]) : \"r\"(pa_addr));\n";
    s = s ++ fmt("            for (unsigned int f = 0u; f < {d}u; ++f) {{\n                unsigned int vb[2];\n                const unsigned int col = output_half * {d}u + f * 8u;\n", .{ F, att.head_dim / 2 });
    s = s ++ fmt("                const unsigned int vb_addr = __cvta_generic_to_shared(vt + (n0 + lane % 16u) * {d}u + col);\n", .{P});
    s = s ++ "                asm volatile(\"ldmatrix.sync.aligned.m8n8.x2.trans.shared.b16 {%0,%1}, [%2];\" : \"=r\"(vb[0]), \"=r\"(vb[1]) : \"r\"(vb_addr));\n";
    s = s ++ "                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\" : \"+f\"(output[f][0]), \"+f\"(output[f][1]), \"+f\"(output[f][2]), \"+f\"(output[f][3]) : \"r\"(pa[0]), \"r\"(pa[1]), \"r\"(pa[2]), \"r\"(pa[3]), \"r\"(vb[0]), \"r\"(vb[1]));\n";
    s = s ++ "            }\n        }\n        __syncthreads();\n    }\n";
    s = s ++ fmt("    for (unsigned int f = 0u; f < {d}u; ++f) {{\n        for (unsigned int e = 0u; e < 4u; ++e) {{\n            const unsigned int row = (sg / 2u) * 16u + lane / 4u + (e / 2u) * 8u, qi = start + row;\n            const unsigned int c = (sg % 2u) * {d}u + f * 8u + (lane % 4u) * 2u + e % 2u;\n", .{ F, att.head_dim / 2 });
    s = s ++ "            if (qi < q_len) out[" ++ X.oIdx("qi", "c") ++ "] = " ++ X.store("(denominator[row] > 0.0f ? " ++ d.div(att.softmax.rn, "output[f][e]", "denominator[row]") ++ " : 0.0f)") ++ ";\n        }\n    }\n";
    s = s ++ "#endif\n}\n";
    // The output fragments must exist before the key loop: insert them
    // after the Q staging barrier that matrixPrologue emits.
    _ = M;
    return sub(s, .{.{ "    unsigned int tile_begin = 0u;\n", fmt("    float output[{d}][4] = {{}};\n    unsigned int tile_begin = 0u;\n", .{F}) }});
}

/// The stage kernel of `att` (the only kernel without split-K), with the
/// guarded declarations it needs.
pub fn renderKernel(comptime att: Attention, comptime lang: Lang) []const u8 {
    comptime {
        @setEvalBranchQuota(4_000_000);
        attention.validate(att) catch |e| @compileError("attention `" ++ att.name ++ "`: " ++ @errorName(e));
        const d: Dialect = .{ .lang = lang };
        return preamble(att, d) ++ switch (att.schedule) {
            .warp_per_query => renderWarpPerQuery(att, d),
            .thread_per_output => renderThreadPerOutput(att, d),
            .row_block => renderRowBlock(att, d),
            .matrix_tile => |m| if (m.accumulate == .shared) renderMatrixShared(att, d) else renderMatrixRegisters(att, d),
        };
    }
}

/// Split-K merge `<name>_merge`: joins the stage records in split order.
pub fn renderMerge(comptime att: Attention, comptime lang: Lang) []const u8 {
    comptime {
        @setEvalBranchQuota(4_000_000);
        attention.validate(att) catch |e| @compileError("attention `" ++ att.name ++ "`: " ++ @errorName(e));
        if (att.split == null) @compileError("merge requires split-K");
        if (att.head_dim % 32 != 0) @compileError("merge lanes own head_dim / 32 elements");
        const d: Dialect = .{ .lang = lang };
        const X = Exprs(att, d);
        const u = d.uint();
        const E = att.head_dim / 32;
        var args: []const u8 = if (d.cu())
            "const float *__restrict__ partials,\n    " ++ d.elemType(att.storage.out) ++ " *__restrict__ out,\n    "
        else
            "device const float *partials [[buffer(0)]],\n    device " ++ d.elemType(att.storage.out) ++ " *out [[buffer(1)]],\n    ";
        var slot: usize = 2;
        if (att.mask.ragged) {
            args = args ++ (if (d.cu()) "const unsigned int *__restrict__ seq_starts,\n    " else "device const uint *seq_starts [[buffer(2)]],\n    ");
            slot += 1;
        }
        args = args ++ (if (d.cu()) "const antfly_tile_attention_ex_params p" else fmt("constant antfly_tile_attention_ex_params &p [[buffer({d})]],\n    {s}", .{ slot, group_builtins }));
        var s: []const u8 = preamble(att, d) ++ (if (d.cu()) "extern \"C\" __global__ void __launch_bounds__(32) " else "kernel void ") ++ att.name ++ "_merge(\n    " ++ args ++ ") {\n";
        s = s ++ groupIds(d) ++ "    const " ++ u ++ " i = tg.x;\n    const " ++ u ++ " h = tg.y;\n    const " ++ u ++ " b = tg.z;\n    if (h >= p.heads || b >= p.batch) return;\n";
        s = s ++ (if (att.mask.ragged) "    const " ++ u ++ " seq_begin = seq_starts[b];\n    if (i >= seq_starts[b + 1u] - seq_begin) return;\n" else "    if (i >= p.tq) return;\n");
        const rec = fmt("(((b * p.tq + i) * p.heads + h) * p.splits + s) * {d}u", .{att.head_dim + 2});
        s = s ++ "    float big_m = " ++ d.negInf() ++ ";\n    for (" ++ u ++ " s = 0u; s < p.splits; ++s) big_m = " ++ d.fmax("big_m", "partials[" ++ rec ++ " + " ++ X.D ++ "]") ++ ";\n";
        s = s ++ fmt("    float big_l = 0.0f;\n    float o[{d}];\n    for ({s} t = 0u; t < {d}u; ++t) o[t] = 0.0f;\n", .{ E, u, E });
        s = s ++ "    for (" ++ u ++ " s = 0u; s < p.splits; ++s) {\n        const " ++ u ++ " base = " ++ rec ++ ";\n        const float ms = partials[base + " ++ X.D ++ "];\n";
        s = s ++ "        const float w = (isfinite(ms) && isfinite(big_m)) ? " ++ d.exp(att.softmax.exp, "ms - big_m") ++ " : 0.0f;\n";
        s = s ++ "        big_l = partials[base + " ++ X.D ++ " + 1u] * w + big_l;\n";
        s = s ++ fmt("        for ({s} t = 0u; t < {d}u; ++t) o[t] = partials[base + lane + 32u * t] * w + o[t];\n    }}\n", .{ u, E });
        s = s ++ fmt("    for ({s} t = 0u; t < {d}u; ++t) out[", .{ u, E }) ++ X.oIdx("i", "lane + 32u * t") ++ "] = " ++ X.store(X.finish("o[t]", "big_l")) ++ ";\n}\n";
        return s;
    }
}

/// Every kernel of a description: the stage, then the merge with split-K.
pub fn renderSource(comptime att: Attention, comptime lang: Lang) []const u8 {
    return comptime renderKernel(att, lang) ++ if (att.split != null) renderMerge(att, lang) else "";
}
