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

pub const Lang = enum { metal, cuda, wgsl };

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
            .exp2 => d.pick("exp2(", "exp2f("),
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
        const D = if (att.head_dim == 0) "p.head_dim" else fmt("{d}u", .{att.head_dim});
        /// Lane registers per row and whether lane `t` needs a tail guard.
        const lanes = (att.headDimCap() + 31) / 32;
        const tails = att.head_dim == 0 or att.head_dim % 32 != 0;
        fn laneOk(comptime t: usize) []const u8 {
            return fmt("lane + {d}u < ", .{32 * t}) ++ D;
        }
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
        /// The Q and K offsets with 64-bit row bases (`Dot.lanes = .strided`).
        fn qIdx64(comptime i: []const u8, comptime e: []const u8) []const u8 {
            const wide = d.pick("(ulong)", "(size_t)");
            return switch (att.layout) {
                .token_major => wide ++ qrow(i) ++ " * p.ld_q + h * " ++ D ++ " + " ++ e,
                .head_major => wide ++ "((b * p.heads + h) * p.tq + " ++ i ++ ") * " ++ D ++ " + " ++ e,
            };
        }
        fn kIdx64(comptime j: []const u8, comptime e: []const u8) []const u8 {
            const wide = d.pick("(ulong)", "(size_t)");
            return switch (att.layout) {
                .token_major => wide ++ krow(j) ++ " * p.ld_k + g * " ++ D ++ " + " ++ e,
                .head_major => switch (att.key_order) {
                    .rows => wide ++ "((b * " ++ kv_heads ++ " + g) * p.tk + " ++ j ++ ") * " ++ D ++ " + " ++ e,
                    .columns => wide ++ "((b * " ++ kv_heads ++ " + g) * " ++ D ++ " + " ++ e ++ ") * p.tk + " ++ j,
                },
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
                .additive => optional("bias[b * p.bias_batch + h * p.bias_head + " ++ i ++ " * p.bias_query + " ++ j ++ " * p.bias_key]"),
                .relative => optional("bias[h * (2u * p.relative_max + 1u) + antfly_tile_attention_relative(" ++ j ++ ", p.q_offset + " ++ i ++ ", p.relative_max)]"),
            };
        }
        fn optional(comptime term: []const u8) []const u8 {
            return " + " ++ term;
        }
        /// Scale and bias applied to a finished dot product. An optional
        /// bias selects between `scaled + bias` and `scaled`, so the
        /// compiler may fuse the multiply and add exactly where an original
        /// `score *= scale; if (bias) score += bias` fused them.
        fn score(comptime dot: []const u8, comptime i: []const u8, comptime j: []const u8) []const u8 {
            const scaled = switch (att.scale.apply) {
                .query => dot,
                .score => d.mul(false, dot, scale()),
                .score_rn => d.mul(true, dot, scale()),
            };
            if (att.optional_bias and att.bias != .none) return "(p.bias_present != 0u ? (" ++ scaled ++ biasTerm(i, j) ++ ") : " ++ scaled ++ ")";
            return scaled ++ biasTerm(i, j);
        }
        /// `target = score` as statements: an optional bias is a separate
        /// conditional add, as in `score *= scale; if (bias) score += bias`,
        /// so the scaled score is a branch join the compiler fuses neither
        /// into the bias add nor into a later subtraction. `valid`, when
        /// given, selects -infinity for an invisible key.
        fn scoreInto(comptime target: []const u8, comptime decl: bool, comptime dot: []const u8, comptime i: []const u8, comptime j: []const u8, comptime valid: ?[]const u8, comptime indent: []const u8) []const u8 {
            return scoreIntoFused(target, decl, dot, i, j, valid, indent, false);
        }
        fn scoreIntoFused(comptime target: []const u8, comptime decl: bool, comptime dot: []const u8, comptime i: []const u8, comptime j: []const u8, comptime valid: ?[]const u8, comptime indent: []const u8, comptime fused_add: bool) []const u8 {
            if (!(att.optional_bias and att.bias != .none)) {
                const value = if (valid) |v| v ++ " ? " ++ score(dot, i, j) ++ " : " ++ d.negInf() else score(dot, i, j);
                return indent ++ (if (decl) "float " else "") ++ target ++ " = " ++ value ++ ";\n";
            }
            const scaled = switch (att.scale.apply) {
                .query => dot,
                .score => d.mul(false, dot, scale()),
                .score_rn => d.mul(true, dot, scale()),
            };
            const value = if (valid) |v| v ++ " ? " ++ scaled ++ " : " ++ d.negInf() else scaled;
            const cond = (if (valid) |v| v ++ " && " else "") ++ "p.bias_present != 0u";
            if (fused_add) {
                // Both branches read `dot` before the one assignment.
                const fused = d.fma(dot, scale(), biasValue(i, j));
                return (if (decl) indent ++ "float " ++ target ++ ";\n" else "") ++ indent ++ "if (" ++ cond ++ ") " ++ target ++ " = " ++ fused ++ ";\n" ++ indent ++ "else " ++ target ++ " = " ++ value ++ ";\n";
            }
            return indent ++ (if (decl) "float " else "") ++ target ++ " = " ++ value ++ ";\n" ++ indent ++ "if (" ++ cond ++ ") " ++ target ++ biasAdd(i, j) ++ ";\n";
        }
        fn biasValue(comptime i: []const u8, comptime j: []const u8) []const u8 {
            return switch (att.bias) {
                .none => "0.0f",
                .additive => "bias[b * p.bias_batch + h * p.bias_head + " ++ i ++ " * p.bias_query + " ++ j ++ " * p.bias_key]",
                .relative => "bias[h * (2u * p.relative_max + 1u) + antfly_tile_attention_relative(" ++ j ++ ", p.q_offset + " ++ i ++ ", p.relative_max)]",
            };
        }
        fn biasAdd(comptime i: []const u8, comptime j: []const u8) []const u8 {
            return switch (att.bias) {
                .none => "",
                .additive => " += bias[b * p.bias_batch + h * p.bias_head + " ++ i ++ " * p.bias_query + " ++ j ++ " * p.bias_key]",
                .relative => " += bias[h * (2u * p.relative_max + 1u) + antfly_tile_attention_relative(" ++ j ++ ", p.q_offset + " ++ i ++ ", p.relative_max)]",
            };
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
        fn fixedKeys() u32 {
            return if (att.schedule == .query_tile) att.schedule.query_tile.fixed_keys else 0;
        }
        fn prologue() []const u8 {
            const u = d.uint();
            var s: []const u8 = "    const " ++ u ++ " g = " ++ (if (att.kv_group == 1) "h" else fmt("h / {d}u", .{att.kv_group})) ++ ";\n";
            s = s ++ if (att.mask.ragged)
                "    const " ++ u ++ " seq_begin = seq_starts[b];\n    const " ++ u ++ " q_len = seq_starts[b + 1u] - seq_begin;\n    const " ++ u ++ " k_len = q_len;\n"
            else if (fixedKeys() != 0)
                fmt("    if (p.tk != {d}u) return;\n    const {s} q_len = p.tq;\n    const {s} k_len = {d}u;\n", .{ fixedKeys(), u, u, fixedKeys() })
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
            return "(((b * p.tq + i) * p.heads + h) * p.splits + split) * (" ++ D ++ " + 2u)";
        }
    };
}

/// Guarded declarations every kernel source carries.
fn preamble(comptime att: Attention, comptime d: Dialect) []const u8 {
    var s: []const u8 = d.pick("#include <metal_stdlib>\nusing namespace metal;\n", "#include <cuda_fp16.h>\n#include <cuda_bf16.h>\n");
    if (d.cu() and att.schedule == .matrix_tile and att.schedule.matrix_tile.accumulate != .registers) s = s ++ "#include <mma.h>\n";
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
    const key = struct {
        fn f(comptime e: []const u8) []const u8 {
            return Exprs(att, d).kValue("j", e);
        }
    }.f;
    return laneDotWith(att, d, indent, key);
}

/// Lane-split dot of `qv` with the key values `key(e)`.
fn laneDotWith(comptime att: Attention, comptime d: Dialect, comptime indent: []const u8, comptime key: fn (comptime []const u8) []const u8) []const u8 {
    const X = Exprs(att, d);
    var s: []const u8 = indent ++ "float part = 0.0f;\n";
    for (0..X.lanes) |t| {
        const e = fmt("lane + {d}u", .{32 * t});
        const term_k = key(e);
        const qv = fmt("qv[{d}]", .{t});
        const guard = if (X.tails) "if (" ++ X.laneOk(t) ++ ") " else "";
        s = s ++ indent ++ guard ++ switch (att.dot.accumulate) {
            .contract => "part += " ++ qv ++ " * " ++ term_k ++ ";\n",
            .fma => "part = " ++ d.fma(qv, term_k, "part") ++ ";\n",
            .separate_rn => "part = " ++ (if (t == 0 and !X.tails) d.mul(true, qv, term_k) else d.add(true, "part", d.mul(true, qv, term_k))) ++ ";\n",
        };
    }
    return s;
}

/// `Dot.lanes = .strided`: each lane walks e = lane, lane + 32, .. and reads
/// Q and K in place; the products and their order are the register form's.
fn stridedLaneDot(comptime att: Attention, comptime d: Dialect, comptime indent: []const u8) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const qv = d.round(att.storage.operand, d.load(att.storage.q, "q[" ++ X.qIdx64("i", "e") ++ "]"));
    const kv = d.round(att.storage.operand, d.load(att.storage.k, "k[" ++ X.kIdx64("j", "e") ++ "]"));
    const step = switch (att.dot.accumulate) {
        .contract => "part += " ++ qv ++ " * " ++ kv ++ ";",
        .fma => "part = " ++ d.fma(qv, kv, "part") ++ ";",
        .separate_rn => unreachable,
    };
    return indent ++ "float part = 0.0f;\n" ++ indent ++ "for (" ++ u ++ " e = lane; e < " ++ X.D ++ "; e += 32u) " ++ step ++ "\n";
}

fn loadQueryRegisters(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    var s: []const u8 = fmt("    float qv[{d}];\n", .{X.lanes});
    for (0..X.lanes) |t| {
        const v = X.qValue("i", fmt("lane + {d}u", .{32 * t}));
        const value = if (att.scale.apply == .query) d.mul(false, v, X.scale()) else v;
        s = s ++ fmt("    qv[{d}] = ", .{t}) ++ (if (X.tails) "(" ++ X.laneOk(t) ++ ") ? " ++ value ++ " : 0.0f" else value) ++ ";\n";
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
    const dot_block = "        float score = 0.0f;\n        for (" ++ u ++ " x = 0u; x < " ++ X.D ++ "; ++x) " ++ step ++ "\n";
    const score_block = dot_block ++ X.scoreInto("score", false, "score", "i", "j", null, "        ");
    const max_block = dot_block ++ X.scoreIntoFused("score", false, "score", "i", "j", null, "        ", att.scale.fused_bias == .max_pass);
    s = s ++ "    float max_score = " ++ X.initMax() ++ ";\n";
    s = s ++ "    for (" ++ u ++ " j = key_begin; j < key_end; ++j) {\n        if (!" ++ X.keyValid("i", "j") ++ ") continue;\n" ++ max_block ++ "        max_score = " ++ d.fmax("max_score", "score") ++ ";\n    }\n";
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
    const E = X.lanes;
    var s = signature(att, d, att.name, 32 * att.queries_per_block, if (att.split != null) .partials else .out, false, group_builtins);
    s = s ++ metalExact(att, d) ++ groupIds(d);
    s = s ++ "    const " ++ u ++ " h = tg.y;\n" ++ fmt("    const {s} i = tg.x * {d}u + sg;\n", .{ u, att.queries_per_block }) ++ batchIds(att, d);
    s = s ++ "    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue() ++ "    if (i >= q_len) return;\n" ++ X.keyRange();
    s = s ++ loadQueryRegisters(att, d) ++ fmt("    float o[{d}];\n    for ({s} t = 0u; t < {d}u; ++t) o[t] = 0.0f;\n", .{ E, u, E });
    s = s ++ "    float m = " ++ X.initMax() ++ ";\n    float l = 0.0f;\n";
    s = s ++ "    for (" ++ u ++ " j = key_begin; j < key_end; ++j) {\n        if (!" ++ X.keyValid("i", "j") ++ ") continue;\n";
    s = s ++ laneDot(att, d, "        ") ++ warpReduce(d, att.dot.shuffle, .sum, att.dot.accumulate == .separate_rn, "part", true, "        ");
    s = s ++ X.scoreInto("sc", true, "part", "i", "j", null, "        ");
    s = s ++ "        const float m_new = " ++ d.fmax("m", "sc") ++ ";\n";
    s = s ++ "        const float corr = " ++ X.correction("m", "m_new") ++ ";\n";
    s = s ++ "        const float pr = " ++ d.exp(att.softmax.exp, d.subtract(att.softmax.rn, "sc", "m_new")) ++ ";\n";
    s = s ++ "        l = l * corr + pr;\n        const float pv = " ++ X.probability("pr") ++ ";\n";
    for (0..E) |t| s = s ++ (if (X.tails) "        if (" ++ X.laneOk(t) ++ ")" else "") ++ fmt("        o[{d}] = o[{d}] * corr + pv * ", .{ t, t }) ++ X.vValue("j", fmt("lane + {d}u", .{32 * t})) ++ ";\n";
    s = s ++ "        m = m_new;\n    }\n";
    for (0..E) |t| s = s ++ (if (X.tails) "    if (" ++ X.laneOk(t) ++ ")\n" else "") ++ storeRows(att, d, fmt("o[{d}]", .{t}), "l", "m", fmt("lane + {d}u", .{32 * t}), "    ");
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
    if (r.dot == .block_per_key) {
        // One key at a time: threads stride the head dim, then a shared
        // halving tree over every thread.
        const q_term = if (att.scale.apply == .query) d.mul(false, X.qValue("i", "x"), X.scale()) else X.qValue("i", "x");
        const step = switch (att.dot.accumulate) {
            .contract => "part += " ++ q_term ++ " * " ++ X.kValue("j", "x") ++ ";",
            .fma => "part = " ++ d.fma(q_term, X.kValue("j", "x"), "part") ++ ";",
            .separate_rn => "part = " ++ d.add(true, "part", d.mul(true, q_term, X.kValue("j", "x"))) ++ ";",
        };
        s = s ++ fmt("    {s} dot_tree[{d}];\n", .{ shared, T });
        s = s ++ "    for (" ++ u ++ " j = key_begin; j < key_end; ++j) {\n        const bool valid = " ++ X.keyValid("i", "j") ++ ";\n        float part = 0.0f;\n";
        s = s ++ fmt("        if (valid) for ({s} x = tid; x < {s}; x += {d}u) ", .{ u, X.D, T }) ++ step ++ "\n        dot_tree[tid] = part;\n        " ++ d.barrier() ++ "\n";
        s = s ++ fmt("        for ({s} stride = {d}u; stride > 0u; stride >>= 1u) {{\n            if (tid < stride) dot_tree[tid] = ", .{ u, T / 2 }) ++ d.add(att.dot.accumulate == .separate_rn, "dot_tree[tid]", "dot_tree[tid + stride]") ++ ";\n            " ++ d.barrier() ++ "\n        }\n";
        s = s ++ "        if (tid == 0u) {\n" ++ X.scoreInto("sc", true, "dot_tree[0]", "i", "j", "valid", "            ") ++ "            scores[j - key_begin] = sc;\n        }\n        " ++ d.barrier() ++ "\n    }\n";
    } else {
        if (att.dot.lanes == .registers) s = s ++ loadQueryRegisters(att, d);
        s = s ++ fmt("    for ({s} j = key_begin + sg; j < key_end; j += {d}u) {{\n", .{ u, r.warps });
        s = s ++ "        const bool valid = " ++ X.keyValid("i", "j") ++ ";\n" ++ if (att.dot.lanes == .strided) stridedLaneDot(att, d, "        ") else laneDot(att, d, "        ");
        // Masked keys keep a zero dot so every lane joins the same shuffles.
        s = s ++ "        if (!valid) part = 0.0f;\n";
        s = s ++ warpReduce(d, att.dot.shuffle, .sum, att.dot.accumulate == .separate_rn, "part", false, "        ");
        s = s ++ "        if (lane == 0u) {\n" ++ X.scoreInto("sc", true, "part", "i", "j", "valid", "            ") ++ "            scores[j - key_begin] = sc;\n        }\n    }\n    " ++ d.barrier() ++ "\n";
    }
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

/// Lane-local fold of a `tree_threads` halving tree, then the warp tree:
/// lane l owns the partials of threads l, l + 32, .. (each a key-ordered
/// sum of keys t, t + TT, ..), joined in halving order before the shuffles.
fn laneTree(comptime att: Attention, comptime d: Dialect, comptime row: []const u8, comptime visit: fn (comptime []const u8) []const u8, comptime result: []const u8) []const u8 {
    const u = d.uint();
    const TT = att.softmax.tree_threads;
    const M = TT / 32;
    const rn = att.softmax.rn;
    var s: []const u8 = fmt("    float tree_part[{d}];\n", .{M});
    for (0..M) |m| {
        s = s ++ fmt("    tree_part[{d}] = 0.0f;\n    for ({s} r = lane + {d}u; r < {s}; r += {d}u) {{ ", .{ m, u, 32 * m, row, TT }) ++ visit("r") ++ fmt(" tree_part[{d}] = ", .{m}) ++ d.add(rn, fmt("tree_part[{d}]", .{m}), "pr") ++ "; }\n";
    }
    var stride = M / 2;
    while (stride > 0) : (stride /= 2) {
        for (0..stride) |m| s = s ++ fmt("    tree_part[{d}] = ", .{m}) ++ d.add(rn, fmt("tree_part[{d}]", .{m}), fmt("tree_part[{d}]", .{m + stride})) ++ ";\n";
    }
    s = s ++ "    float " ++ result ++ " = tree_part[0];\n";
    return s ++ warpReduce(d, att.dot.shuffle, .sum, rn, result, true, "    ") ++ (if (att.dot.shuffle == .xor) "" else "");
}

fn renderQueryTile(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    const u = d.uint();
    const qt = att.schedule.query_tile;
    const T = 32 * qt.queries;
    const cap = att.headDimCap();
    const shared = d.pick("threadgroup float", "__shared__ float");
    const warp_sync = d.pick("simdgroup_barrier(mem_flags::mem_threadgroup);", "__syncwarp();");
    var s = signature(att, d, att.name, T, .out, false, group_builtins);
    s = s ++ metalExact(att, d) ++ groupIds(d);
    s = s ++ "    const " ++ u ++ " h = tg.y;\n    const " ++ u ++ " b = tg.z;\n" ++ fmt("    const {s} i = tg.x * {d}u + sg;\n", .{ u, qt.queries });
    s = s ++ "    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue();
    s = s ++ fmt("    if (k_len > {d}u) return;\n", .{qt.max_keys});
    // Rows past the batch keep joining the block's staging barriers.
    s = s ++ "    const bool row_live = i < q_len;\n" ++ X.keyRange();
    s = s ++ fmt("    {s} scores[{d}][{d}];\n    {s} tile[{d}][{d}];\n", .{ shared, qt.queries, qt.max_keys, shared, qt.key_tile, cap });
    s = s ++ loadQueryRegisters(att, d);
    s = s ++ "    float max_score = " ++ X.initMax() ++ ";\n";
    const stage = struct {
        fn f(comptime a: Attention, comptime dd: Dialect, comptime value: fn (comptime []const u8, comptime []const u8) []const u8) []const u8 {
            const XX = Exprs(a, dd);
            const q = a.schedule.query_tile;
            return fmt("        for ({s} x = tid; x < {d}u * {s}; x += {d}u) {{\n            const {s} n = x / {s}, c = x % {s}, key = key_start + n;\n", .{ dd.uint(), q.key_tile, XX.D, 32 * q.queries, dd.uint(), XX.D, XX.D }) ++
                "            tile[n][c] = key < k_len ? " ++ value("key", "c") ++ " : 0.0f;\n        }\n        " ++ dd.barrier() ++ "\n";
        }
    }.f;
    s = s ++ fmt("    for ({s} key_start = 0u; key_start < k_len; key_start += {d}u) {{\n", .{ u, qt.key_tile }) ++ stage(att, d, X.kValue);
    // Fixed key counts fill every tile: the bound is the tile alone.
    const tile_bound = if (qt.fixed_keys != 0) "" else " && key_start + n < k_len";
    s = s ++ fmt("        for ({s} n = 0u; n < {d}u{s}; ++n) {{\n            const {s} j = key_start + n;\n", .{ u, qt.key_tile, tile_bound, u });
    // The lane dot reads the staged tile in place of K.
    const staged = struct {
        fn f(comptime e: []const u8) []const u8 {
            return "tile[n][" ++ e ++ "]";
        }
    }.f;
    s = s ++ laneDotWith(att, d, "            ", staged) ++ warpReduce(d, att.dot.shuffle, .sum, att.dot.accumulate == .separate_rn, "part", false, "            ");
    s = s ++ "            if (lane == 0u) {\n                const bool valid = row_live && j >= key_begin && j < key_end && " ++ X.keyValid("i", "j") ++ ";\n";
    s = s ++ X.scoreInto("sc", true, "part", "i", "j", "valid", "                ") ++ "                scores[sg][j] = sc;\n                max_score = " ++ d.fmax("max_score", "sc") ++ ";\n            }\n        }\n        " ++ d.barrier() ++ "\n    }\n";
    s = s ++ "    max_score = " ++ d.broadcast0("max_score") ++ ";\n    " ++ warp_sync ++ "\n";
    const visit = struct {
        fn f(comptime r: []const u8) []const u8 {
            return "const float pr = " ++ Exprs(att, d).prob("scores[sg][" ++ r ++ "]", "max_score") ++ "; scores[sg][" ++ r ++ "] = pr;";
        }
    }.f;
    s = s ++ switch (att.softmax.reduce) {
        .tree => laneTree(att, d, "k_len", visit, "row_sum"),
        .warp_partials => "    float row_sum = 0.0f;\n    for (" ++ u ++ " r = lane; r < k_len; r += 32u) { " ++ visit("r") ++ " row_sum = " ++ d.add(att.softmax.rn, "row_sum", "pr") ++ "; }\n" ++ warpReduce(d, att.dot.shuffle, .sum, att.softmax.rn, "row_sum", true, "    "),
        .serial => "    float row_sum = 0.0f;\n    if (lane == 0u) for (" ++ u ++ " r = 0u; r < k_len; ++r) { " ++ visit("r") ++ " row_sum = " ++ d.add(att.softmax.rn, "row_sum", "pr") ++ "; }\n    row_sum = " ++ d.broadcast0("row_sum") ++ ";\n",
    };
    s = s ++ "    " ++ warp_sync ++ "\n";
    if (att.softmax.normalize == .probabilities)
        s = s ++ "    for (" ++ u ++ " r = lane; r < k_len; r += 32u) scores[sg][r] = " ++ d.div(att.softmax.rn, "scores[sg][r]", "row_sum") ++ ";\n    " ++ warp_sync ++ "\n";
    s = s ++ fmt("    float acc[{d}];\n", .{X.lanes});
    for (0..X.lanes) |t| s = s ++ fmt("    acc[{d}] = 0.0f;\n", .{t});
    s = s ++ fmt("    for ({s} key_start = 0u; key_start < k_len; key_start += {d}u) {{\n", .{ u, qt.key_tile }) ++ stage(att, d, X.vValue);
    s = s ++ fmt("        for ({s} n = 0u; n < {d}u{s}; ++n) {{\n            const float w = ", .{ u, qt.key_tile, tile_bound }) ++ X.probability("scores[sg][key_start + n]") ++ ";\n";
    for (0..X.lanes) |t| s = s ++ "            " ++ (if (X.tails) "if (" ++ X.laneOk(t) ++ ") " else "") ++ fmt("acc[{d}] += w * tile[n][lane + {d}u];\n", .{ t, 32 * t });
    s = s ++ "        }\n        " ++ d.barrier() ++ "\n    }\n    if (!row_live) return;\n";
    for (0..X.lanes) |t| s = s ++ (if (X.tails) "    if (" ++ X.laneOk(t) ++ ")\n" else "") ++ storeRows(att, d, fmt("acc[{d}]", .{t}), "row_sum", "max_score", fmt("lane + {d}u", .{32 * t}), "    ");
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
    if (d.cu()) s = s ++ if (attention.cudaStaticShared(att))
        fmt("    __shared__ __align__(128) unsigned char antfly_attention_smem[{d}];\n", .{L.total})
    else
        "    extern __shared__ __align__(128) unsigned char antfly_attention_smem[];\n";
    const Ptr = struct {
        fn f(comptime pre: []const u8, comptime ty: []const u8, comptime name: []const u8, comptime b: []const u8, comptime off: u32) []const u8 {
            return fmt("    {s}{s} *{s} = ({s}{s} *)({s} + {d});\n", .{ pre, ty, name, pre, ty, b, off });
        }
    };
    s = s ++ Ptr.f(tg_ptr, op, "qt", base, L.q) ++ Ptr.f(tg_ptr, op, "kt", base, L.k) ++ Ptr.f(tg_ptr, op, "vt", base, L.v) ++ Ptr.f(tg_ptr, op, "probabilities", base, L.probabilities);
    if (m.accumulate == .shared) s = s ++ Ptr.f(tg_ptr, "float", "scores", base, L.scores) ++ Ptr.f(tg_ptr, "float", "output", base, L.output);
    if (m.accumulate == .fragments) s = s ++ Ptr.f(tg_ptr, "float", "scores", base, L.scores) ++ Ptr.f(tg_ptr, "float", "scratch", base, L.output);
    s = s ++ Ptr.f(tg_ptr, "float", "maximum", base, L.maximum) ++ Ptr.f(tg_ptr, "float", "denominator", base, L.denominator) ++ Ptr.f(tg_ptr, "float", "alpha", base, L.alpha);
    // Staging converts to the operand type once: no second rounding.
    const q_load = d.load(att.storage.q, "q[" ++ X.qIdx("qi", "c") ++ "]");
    const q_staged = if (att.scale.apply == .query) d.mul(false, q_load, X.scale()) else q_load;
    // The tile head dimension rounds up to 16; padded columns stage zeros.
    const DP = attention.matrixHeadDim(att);
    const pad = DP != att.head_dim;
    const col_ok = if (pad) " && c < " ++ X.D else "";
    s = s ++ fmt("    for ({s} x = tid; x < {d}u; x += {d}u) {{\n        const {s} row = x / {d}u, c = x % {d}u, qi = start + row;\n", .{ u, m.query_rows * DP, T, u, DP, DP });
    s = s ++ fmt("        qt[row * {d}u + c] = ", .{L.pitch}) ++ d.convert(att.storage.operand, "qi < q_len" ++ col_ok ++ " ? " ++ q_staged ++ " : 0.0f") ++ ";\n";
    if (m.accumulate == .shared) s = s ++ "        output[x] = 0.0f;\n";
    s = s ++ "    }\n" ++ fmt("    if (tid < {d}u) {{ maximum[tid] = {s}; denominator[tid] = 0.0f; }}\n    {s}\n", .{ m.query_rows, d.negInf(), d.barrier() });
    s = s ++ "    " ++ u ++ " tile_begin = 0u;\n    " ++ u ++ " tile_end = k_len;\n";
    if (att.mask.causal != .none) s = s ++ fmt("    if ({s} && p.q_offset + start + {d}u < tile_end) tile_end = p.q_offset + start + {d}u;\n", .{ X.causalOn(), m.query_rows, m.query_rows });
    if (att.mask.window) s = s ++ fmt("    if (p.window < k_len) {{\n        const {s} first = p.q_offset + start;\n        tile_begin = first > p.window ? ((first - p.window) / {d}u) * {d}u : 0u;\n        if (first + {d}u + p.window < tile_end) tile_end = first + {d}u + p.window;\n    }}\n", .{ u, m.key_cols, m.key_cols, m.query_rows, m.query_rows });
    s = s ++ fmt("    for ({s} key_start = tile_begin; key_start < tile_end; key_start += {d}u) {{\n", .{ u, m.key_cols });
    s = s ++ fmt("        for ({s} x = tid; x < {d}u; x += {d}u) {{\n            const {s} n = x / {d}u, c = x % {d}u, key = key_start + n;\n", .{ u, m.key_cols * DP, T, u, DP, DP });
    s = s ++ "            const bool ok = key < k_len" ++ col_ok ++ X.keyPadding(X.krow("key")) ++ ";\n";
    // Offsets before the selects: NVCC predicates the loads and overlaps
    // the tile's keys instead of branching around each one.
    s = s ++ "            const " ++ u ++ " k_at = " ++ X.kIdx("key", "c") ++ ", v_at = " ++ X.vIdx("key", "c") ++ ";\n";
    s = s ++ fmt("            kt[n * {d}u + c] = ", .{L.pitch}) ++ d.convert(att.storage.operand, "ok ? " ++ d.load(att.storage.k, "k[k_at]") ++ " : 0.0f") ++ ";\n";
    s = s ++ fmt("            vt[n * {d}u + c] = ", .{L.pitch}) ++ d.convert(att.storage.operand, "ok ? " ++ d.load(att.storage.v, "v[v_at]") ++ " : 0.0f") ++ ";\n";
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
    const DP = attention.matrixHeadDim(att);
    if (!d.cu() and L.total > 32768) @compileError(fmt("attention `{s}`: {d} bytes of threadgroup memory exceed Metal's 32 KiB", .{ att.name, L.total }));
    var s = signature(att, d, att.name, T, .out, true, group_builtins);
    s = s ++ metalExact(att, d) ++ matrixPrologue(att, d);
    // Scores S = Q K^T, one tile x tile block per step.
    s = s ++ fmt("        for ({s} t = sg; t < {d}u; t += {d}u) {{\n            const {s} qr = t / {d}u, kc = t % {d}u;\n", .{ u, (M / tile) * (N / tile), m.warps, u, N / tile, N / tile });
    if (d.cu()) {
        s = s ++ "            nvcuda::wmma::fragment<nvcuda::wmma::accumulator, 16, 16, 16, float> dot;\n            nvcuda::wmma::fill_fragment(dot, 0.0f);\n";
        s = s ++ fmt("            for (unsigned int d0 = 0u; d0 < {d}u; d0 += 16u) {{\n", .{DP});
        s = s ++ fmt("                nvcuda::wmma::fragment<nvcuda::wmma::matrix_a, 16, 16, 16, {s}, nvcuda::wmma::row_major> qf;\n                nvcuda::wmma::fragment<nvcuda::wmma::matrix_b, 16, 16, 16, {s}, nvcuda::wmma::col_major> kf;\n", .{ op, op });
        s = s ++ fmt("                nvcuda::wmma::load_matrix_sync(qf, qt + qr * {d}u + d0, {d});\n                nvcuda::wmma::load_matrix_sync(kf, kt + kc * {d}u + d0, {d});\n                nvcuda::wmma::mma_sync(dot, qf, kf, dot);\n            }}\n", .{ 16 * L.pitch, L.pitch, 16 * L.pitch, L.pitch });
        s = s ++ fmt("            nvcuda::wmma::store_matrix_sync(scores + qr * {d}u + kc * 16u, dot, {d}, nvcuda::wmma::mem_row_major);\n        }}\n", .{ 16 * N, N });
    } else {
        s = s ++ "            simdgroup_float8x8 dot = make_filled_simdgroup_matrix<float, 8, 8>(0.0f);\n";
        s = s ++ fmt("            for (uint d0 = 0u; d0 < {d}u; d0 += 8u) {{\n                simdgroup_{s}8x8 qf;\n                simdgroup_{s}8x8 kf;\n", .{ DP, op, op });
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
    s = s ++ fmt("        for ({s} x = tid; x < {d}u; x += {d}u) output[x] *= alpha[x / {d}u];\n        {s}\n", .{ u, M * DP, T, DP, d.barrier() });
    // Output += P V.
    s = s ++ fmt("        for ({s} t = sg; t < {d}u; t += {d}u) {{\n            const {s} qr = t / {d}u, dc = t % {d}u;\n", .{ u, (M / tile) * (DP / tile), m.warps, u, DP / tile, DP / tile });
    if (d.cu()) {
        s = s ++ fmt("            nvcuda::wmma::fragment<nvcuda::wmma::accumulator, 16, 16, 16, float> acc;\n            nvcuda::wmma::load_matrix_sync(acc, output + qr * {d}u + dc * 16u, {d}, nvcuda::wmma::mem_row_major);\n", .{ 16 * DP, DP });
        s = s ++ fmt("            for (unsigned int n0 = 0u; n0 < {d}u; n0 += 16u) {{\n                nvcuda::wmma::fragment<nvcuda::wmma::matrix_a, 16, 16, 16, {s}, nvcuda::wmma::row_major> pf;\n                nvcuda::wmma::fragment<nvcuda::wmma::matrix_b, 16, 16, 16, {s}, nvcuda::wmma::row_major> vf;\n", .{ N, op, op });
        s = s ++ fmt("                nvcuda::wmma::load_matrix_sync(pf, probabilities + qr * {d}u + n0, {d});\n                nvcuda::wmma::load_matrix_sync(vf, vt + n0 * {d}u + dc * 16u, {d});\n                nvcuda::wmma::mma_sync(acc, pf, vf, acc);\n            }}\n", .{ 16 * N, N, L.pitch, L.pitch });
        s = s ++ fmt("            nvcuda::wmma::store_matrix_sync(output + qr * {d}u + dc * 16u, acc, {d}, nvcuda::wmma::mem_row_major);\n        }}\n", .{ 16 * DP, DP });
    } else {
        s = s ++ fmt("            simdgroup_float8x8 acc;\n            simdgroup_load(acc, output + qr * {d}u + dc * 8u, {d});\n", .{ 8 * DP, DP });
        s = s ++ fmt("            for (uint n0 = 0u; n0 < {d}u; n0 += 8u) {{\n                simdgroup_{s}8x8 pf;\n                simdgroup_{s}8x8 vf;\n", .{ N, op, op });
        s = s ++ fmt("                simdgroup_load(pf, probabilities + qr * {d}u + n0, {d});\n                simdgroup_load(vf, vt + n0 * {d}u + dc * 8u, {d});\n                simdgroup_multiply_accumulate(acc, pf, vf, acc);\n            }}\n", .{ 8 * N, N, L.pitch, L.pitch });
        s = s ++ fmt("            simdgroup_store(acc, output + qr * {d}u + dc * 8u, {d});\n        }}\n", .{ 8 * DP, DP });
    }
    s = s ++ "        " ++ d.barrier() ++ "\n    }\n";
    s = s ++ fmt("    for ({s} x = tid; x < {d}u; x += {d}u) {{\n        const {s} row = x / {d}u, c = x % {d}u, qi = start + row;\n", .{ u, M * DP, T, u, DP, DP });
    s = s ++ "        if (qi < q_len" ++ (if (DP != att.head_dim) " && c < " ++ X.D else "") ++ ") out[" ++ X.oIdx("qi", "c") ++ "] = " ++ X.store("(denominator[row] > 0.0f ? " ++ d.div(att.softmax.rn, "output[x]", "denominator[row]") ++ " : 0.0f)") ++ ";\n    }\n}\n";
    return s;
}

/// CUDA WMMA tile with the output in accumulator fragments. Each warp owns
/// tiles `warp + f * warps`; a pass f rescales its rows by a store, an F32
/// multiply and a reload through scratch.
fn renderMatrixFragments(comptime att: Attention, comptime d: Dialect) []const u8 {
    if (!d.cu()) @compileError("the fragment matrix schedule is CUDA only");
    const X = Exprs(att, d);
    const m = att.schedule.matrix_tile;
    const L = attention.matrixShared(att);
    const T = 32 * m.warps;
    const M = m.query_rows;
    const N = m.key_cols;
    const D = att.head_dim;
    const SP = N + 4;
    const PP = N + 8;
    const DT = D / 16;
    const G = (M / 16) * DT / m.warps;
    const R = (m.warps / DT) * 16;
    const RPW = M / m.warps;
    const CPL = N / 32;
    const op = d.elemType(att.storage.operand);
    const wm = "nvcuda::wmma::";
    var s = signature(att, d, att.name, T, .out, true, group_builtins);
    s = s ++ matrixPrologue(att, d);
    s = s ++ fmt("        for (unsigned int t = sg; t < {d}u; t += {d}u) {{\n            const unsigned int qr = t / {d}u, kc = t % {d}u;\n", .{ (M / 16) * (N / 16), m.warps, N / 16, N / 16 });
    s = s ++ "            " ++ wm ++ "fragment<" ++ wm ++ "accumulator, 16, 16, 16, float> dot;\n            " ++ wm ++ "fill_fragment(dot, 0.0f);\n";
    s = s ++ fmt("            for (unsigned int d0 = 0u; d0 < {d}u; d0 += 16u) {{\n", .{D});
    s = s ++ fmt("                {s}fragment<{s}matrix_a, 16, 16, 16, {s}, {s}row_major> qf;\n                {s}fragment<{s}matrix_b, 16, 16, 16, {s}, {s}col_major> kf;\n", .{ wm, wm, op, wm, wm, wm, op, wm });
    s = s ++ fmt("                {s}load_matrix_sync(qf, qt + qr * {d}u + d0, {d});\n                {s}load_matrix_sync(kf, kt + kc * {d}u + d0, {d});\n                {s}mma_sync(dot, qf, kf, dot);\n            }}\n", .{ wm, 16 * L.pitch, L.pitch, wm, 16 * L.pitch, L.pitch, wm });
    s = s ++ fmt("            {s}store_matrix_sync(scores + qr * {d}u + kc * 16u, dot, {d}, {s}mem_row_major);\n        }}\n        __syncthreads();\n", .{ wm, 16 * SP, SP, wm });
    s = s ++ fmt("        float staged[{d}][{d}];\n        for (unsigned int rr = 0u; rr < {d}u; ++rr) {{\n            const unsigned int row = sg * {d}u + rr, qi = start + row;\n            float values[{d}];\n            float next_max = {s};\n", .{ RPW, CPL, RPW, RPW, CPL, d.negInf() });
    s = s ++ fmt("            for (unsigned int c = 0u; c < {d}u; ++c) {{\n                const unsigned int n = lane + 32u * c, key = key_start + n;\n", .{CPL});
    s = s ++ "                const bool ok = qi < q_len && key < k_len && " ++ X.visible("qi", "key") ++ ";\n";
    s = s ++ "                values[c] = ok ? " ++ X.score(fmt("scores[row * {d}u + n]", .{SP}), "qi", "key") ++ " : " ++ d.negInf() ++ ";\n                next_max = fmaxf(next_max, values[c]);\n            }\n";
    s = s ++ warpReduce(d, att.dot.shuffle, .maximum, false, "next_max", true, "            ");
    s = s ++ "            const float m_new = fmaxf(maximum[row], next_max);\n            const float a = " ++ X.correction("maximum[row]", "m_new") ++ ";\n            float sum = 0.0f;\n";
    s = s ++ fmt("            for (unsigned int c = 0u; c < {d}u; ++c) {{\n                const float pr = ", .{CPL}) ++ X.prob("values[c]", "m_new") ++ ";\n                staged[rr][c] = pr;\n                sum = " ++ d.add(att.softmax.rn, "sum", "pr") ++ ";\n            }\n";
    s = s ++ warpReduce(d, att.dot.shuffle, .sum, att.softmax.rn, "sum", false, "            ");
    s = s ++ "            if (lane == 0u) {\n                alpha[row] = a;\n                denominator[row] = denominator[row] * a + sum;\n                maximum[row] = m_new;\n            }\n        }\n";
    // Probabilities alias the scores: publish after every score read.
    s = s ++ fmt("        __syncthreads();\n        for (unsigned int rr = 0u; rr < {d}u; ++rr)\n            for (unsigned int c = 0u; c < {d}u; ++c) probabilities[(sg * {d}u + rr) * {d}u + lane + 32u * c] = ", .{ RPW, CPL, RPW, PP }) ++ d.convert(att.storage.operand, "staged[rr][c]") ++ ";\n        __syncthreads();\n";
    for (0..G) |f| {
        s = s ++ fmt("        {{\n            const unsigned int t = sg + {d}u, qr = t / {d}u, dc = t % {d}u, local = sg / {d}u;\n", .{ f * m.warps, DT, DT, DT });
        s = s ++ fmt("            {s}store_matrix_sync(scratch + local * {d}u + dc * 16u, output[{d}], {d}, {s}mem_row_major);\n            __syncthreads();\n", .{ wm, 16 * SP, f, SP, wm });
        s = s ++ fmt("            for (unsigned int x = tid; x < {d}u; x += {d}u) scratch[(x / {d}u) * {d}u + x % {d}u] *= alpha[{d}u + x / {d}u];\n            __syncthreads();\n", .{ R * D, T, D, SP, D, f * R, D });
        s = s ++ fmt("            {s}load_matrix_sync(output[{d}], scratch + local * {d}u + dc * 16u, {d}, {s}mem_row_major);\n", .{ wm, f, 16 * SP, SP, wm });
        s = s ++ fmt("            for (unsigned int n0 = 0u; n0 < {d}u; n0 += 16u) {{\n                {s}fragment<{s}matrix_a, 16, 16, 16, {s}, {s}row_major> pf;\n                {s}fragment<{s}matrix_b, 16, 16, 16, {s}, {s}row_major> vf;\n", .{ N, wm, wm, op, wm, wm, wm, op, wm });
        s = s ++ fmt("                {s}load_matrix_sync(pf, probabilities + qr * {d}u + n0, {d});\n                {s}load_matrix_sync(vf, vt + n0 * {d}u + dc * 16u, {d});\n                {s}mma_sync(output[{d}], pf, vf, output[{d}]);\n            }}\n            __syncthreads();\n        }}\n", .{ wm, 16 * PP, PP, wm, L.pitch, L.pitch, wm, f, f });
    }
    s = s ++ "    }\n";
    for (0..G) |f| {
        s = s ++ fmt("    {s}store_matrix_sync(scratch + (sg / {d}u) * {d}u + (sg % {d}u) * 16u, output[{d}], {d}, {s}mem_row_major);\n    __syncthreads();\n", .{ wm, DT, 16 * SP, DT, f, SP, wm });
        s = s ++ fmt("    for (unsigned int x = tid; x < {d}u; x += {d}u) {{\n        const unsigned int row = {d}u + x / {d}u, c = x % {d}u, qi = start + row;\n", .{ R * D, T, f * R, D, D });
        s = s ++ "        if (qi < q_len) out[" ++ X.oIdx("qi", "c") ++ "] = " ++ X.store("(denominator[row] > 0.0f ? " ++ d.div(att.softmax.rn, fmt("scratch[(x / {d}u) * {d}u + c]", .{ D, SP }), "denominator[row]") ++ " : 0.0f)") ++ ";\n    }\n    __syncthreads();\n";
    }
    s = s ++ "}\n";
    return sub(s, .{.{ "    unsigned int tile_begin = 0u;\n", fmt("    {s}fragment<{s}accumulator, 16, 16, 16, float> output[{d}];\n    for (unsigned int f = 0u; f < {d}u; ++f) {s}fill_fragment(output[f], 0.0f);\n    unsigned int tile_begin = 0u;\n", .{ wm, wm, G, G, wm }) }});
}

/// CUDA flash rows (`MatrixAccumulate.warp_rows`): every warp owns 16 query
/// rows for the whole key loop with no block-level softmax state.
/// CUDA vector loads of 2 or 4 consecutive stored elements widened to F32
/// (exact for every storage element).
fn cudaLoad2(comptime e: attention.Element, comptime ptr: []const u8) []const u8 {
    return switch (e) {
        .f32 => "*reinterpret_cast<const float2 *>(" ++ ptr ++ ")",
        .f16 => "__half22float2(*reinterpret_cast<const __half2 *>(" ++ ptr ++ "))",
        .bf16 => "__bfloat1622float2(*reinterpret_cast<const __nv_bfloat162 *>(" ++ ptr ++ "))",
    };
}
fn cudaLoad4(comptime e: attention.Element, comptime ptr: []const u8) []const u8 {
    return switch (e) {
        .f32 => "*reinterpret_cast<const float4 *>(" ++ ptr ++ ")",
        .f16 => "antfly_tile_half4_to_float4(*reinterpret_cast<const uint2 *>(" ++ ptr ++ "))",
        .bf16 => "antfly_tile_bfloat4_to_float4(*reinterpret_cast<const uint2 *>(" ++ ptr ++ "))",
    };
}
const cuda_vector_helpers =
    \\#ifndef ANTFLY_TILE_VECTOR4
    \\#define ANTFLY_TILE_VECTOR4
    \\static __device__ __forceinline__ float4 antfly_tile_half4_to_float4(uint2 w) {
    \\    const float2 a = __half22float2(*reinterpret_cast<const __half2 *>(&w.x)), b = __half22float2(*reinterpret_cast<const __half2 *>(&w.y));
    \\    return make_float4(a.x, a.y, b.x, b.y);
    \\}
    \\static __device__ __forceinline__ float4 antfly_tile_bfloat4_to_float4(uint2 w) {
    \\    const float2 a = __bfloat1622float2(*reinterpret_cast<const __nv_bfloat162 *>(&w.x)), b = __bfloat1622float2(*reinterpret_cast<const __nv_bfloat162 *>(&w.y));
    \\    return make_float4(a.x, a.y, b.x, b.y);
    \\}
    \\#endif
    \\
;

/// Four stored elements as two F16 pairs (each rounds as `__float2half_rn`
/// of its F32 value does) and the raw register type a prefetch holds.
fn cudaRaw4(comptime e: attention.Element) []const u8 {
    return if (e == .f32) "float4" else "uint2";
}
fn cudaRawLoad4(comptime e: attention.Element, comptime ptr: []const u8) []const u8 {
    return "*reinterpret_cast<const " ++ cudaRaw4(e) ++ " *>(" ++ ptr ++ ")";
}
fn cudaRawZero4(comptime e: attention.Element) []const u8 {
    return if (e == .f32) "make_float4(0.0f, 0.0f, 0.0f, 0.0f)" else "make_uint2(0u, 0u)";
}
fn cudaRawHalf4(comptime e: attention.Element, comptime x: []const u8) []const u8 {
    return switch (e) {
        .f16 => x,
        .bf16 => "antfly_tile_bfloat4_to_half4(" ++ x ++ ")",
        .f32 => "antfly_tile_float4_to_half4(" ++ x ++ ")",
    };
}
const cuda_half4_helpers =
    \\#ifndef ANTFLY_TILE_HALF4
    \\#define ANTFLY_TILE_HALF4
    \\static __device__ __forceinline__ uint2 antfly_tile_float4_to_half4(float4 x) {
    \\    __half2 a = __floats2half2_rn(x.x, x.y), b = __floats2half2_rn(x.z, x.w);
    \\    return make_uint2(*reinterpret_cast<unsigned int *>(&a), *reinterpret_cast<unsigned int *>(&b));
    \\}
    \\static __device__ __forceinline__ uint2 antfly_tile_bfloat4_to_half4(uint2 w) {
    \\    const float2 x = __bfloat1622float2(*reinterpret_cast<const __nv_bfloat162 *>(&w.x)), y = __bfloat1622float2(*reinterpret_cast<const __nv_bfloat162 *>(&w.y));
    \\    __half2 a = __floats2half2_rn(x.x, x.y), b = __floats2half2_rn(y.x, y.y);
    \\    return make_uint2(*reinterpret_cast<unsigned int *>(&a), *reinterpret_cast<unsigned int *>(&b));
    \\}
    \\#endif
    \\
;

const cuda_mma_template = "asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(C[0]), \"+f\"(C[1]), \"+f\"(C[2]), \"+f\"(C[3]) : \"r\"(A[0]), \"r\"(A[1]), \"r\"(A[2]), \"r\"(A[3]), \"r\"(B0), \"r\"(B1));";

/// `warp_rows` with `row_tiles` MMA tiles per warp and optional prefetch
/// (the ldmatrix, four-wide form). Each row's operations are the one-tile
/// renderer's in the same order: query pairs scaled then rounded to F16,
/// keys and values staged as F16 per key tile, scores from the same
/// ldmatrix fragments and m16n8k16 chain, the same online softmax
/// expressions and the same output stores.
fn renderMatrixWarpRowsStaged(comptime att: Attention, comptime d: Dialect) []const u8 {
    const X = Exprs(att, d);
    const m = att.schedule.matrix_tile;
    const L = attention.matrixShared(att);
    const R = m.row_tiles;
    const T = 32 * m.warps;
    const M = m.query_rows;
    const KT = m.key_cols;
    const DP = attention.matrixHeadDim(att);
    const KP = L.pitch;
    const QS = DP / 16;
    const NS = KT / 8;
    // Output column tiles: the head width's, not the padded width's (a
    // padded tile's columns are never stored).
    const NO = (att.head_dim + 7) / 8;
    const PS = KT / 16;
    const PER = KT * DP / 4 / T;
    const pair_bytes = if (m.prefetch) L.total / 2 else L.total;
    const pad = DP != att.head_dim;
    const mma = cuda_mma_template;
    const ex = struct {
        fn f(comptime x: []const u8) []const u8 {
            return Dialect.exp(.{ .lang = .cuda }, att.softmax.exp, x);
        }
    }.f;
    const narrow_io = att.storage.q != .f32 or att.storage.k != .f32 or att.storage.v != .f32;
    var s: []const u8 = if (narrow_io) cuda_vector_helpers else "";
    s = s ++ cuda_half4_helpers;
    s = s ++ signature(att, d, att.name, T, .out, true, group_builtins);
    s = s ++ "#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800\n" ++ groupIds(d);
    s = s ++ "    const unsigned int h = tg.y;\n    const unsigned int b = tg.z;\n    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue();
    s = s ++ fmt("    const unsigned int start = tg.x * {d}u;\n    if (start >= q_len) return;\n", .{M});
    s = s ++ if (attention.cudaStaticShared(att))
        fmt("    __shared__ __align__(128) unsigned char antfly_attention_smem[{d}];\n", .{L.total})
    else
        "    extern __shared__ __align__(128) unsigned char antfly_attention_smem[];\n";
    s = s ++ "    const unsigned int c = (lane % 4u) * 2u;\n";
    s = s ++ fmt("    unsigned int qa[{d}][{d}][4];\n    {{\n        __half2 pair;\n", .{ R, QS });
    // `exp2`: the query carries log2(e) with the scale.
    const scale_q = if (att.softmax.exp == .exp2) " * (" ++ X.scale() ++ " * 1.44269504088896341f)" else " * " ++ X.scale();
    for (0..R) |w| {
        s = s ++ fmt("        {{\n        const unsigned int r0 = start + (sg * {d}u + {d}u) * 16u + lane / 4u, r1 = r0 + 8u;\n", .{ R, w });
        for (0..QS) |step| {
            for ([_][2][]const u8{ .{ "r0", "0" }, .{ "r1", "1" }, .{ "r0", "2" }, .{ "r1", "3" } }) |e| {
                const off: usize = if (e[1][0] == '2' or e[1][0] == '3') 8 else 0;
                const col = fmt("({d}u + c)", .{step * 16 + off});
                const col_ok = if (pad) " && " ++ col ++ " < " ++ X.D else "";
                s = s ++ "        { const float2 x = " ++ e[0] ++ " < q_len" ++ col_ok ++ " ? " ++ cudaLoad2(att.storage.q, "q + " ++ X.qIdx(e[0], col)) ++ " : make_float2(0.0f, 0.0f);\n";
                s = s ++ fmt("          pair = __floats2half2_rn(x.x{s}, x.y{s}); qa[{d}][{d}][{s}] = *reinterpret_cast<unsigned int *>(&pair); }}\n", .{ scale_q, scale_q, w, step, e[1] });
            }
        }
        s = s ++ "        }\n";
    }
    s = s ++ "    }\n";
    s = s ++ fmt("    float o[{d}][{d}][4];\n    float m[{d}][2], l[{d}][2];\n", .{ R, NO, R, R });
    s = s ++ fmt("    #pragma unroll\n    for (unsigned int w = 0u; w < {d}u; ++w) {{\n        m[w][0] = m[w][1] = (-INFINITY);\n        l[w][0] = l[w][1] = 0.0f;\n", .{R});
    s = s ++ fmt("        #pragma unroll\n        for (unsigned int i = 0u; i < {d}u; ++i) o[w][i][0] = o[w][i][1] = o[w][i][2] = o[w][i][3] = 0.0f;\n    }}\n", .{NO});
    if (!m.async_copy) s = s ++ fmt("    {s} rk[{d}];\n    {s} rv[{d}];\n", .{ cudaRaw4(att.storage.k), PER, cudaRaw4(att.storage.v), PER });
    // Staging: element group i = tid + j * T is key row i / (DP / 4),
    // columns (i % (DP / 4)) * 4 .. + 3.
    const fetch = struct {
        fn f(comptime key0: []const u8) []const u8 {
            const XX = Exprs(att, .{ .lang = .cuda });
            var t: []const u8 = fmt("        #pragma unroll\n        for (unsigned int j = 0u; j < {d}u; ++j) {{\n", .{PER});
            t = t ++ fmt("            const unsigned int i = tid + j * {d}u, row = i / {d}u, col = (i % {d}u) * 4u, key = {s} + row;\n", .{ T, DP / 4, DP / 4, key0 });
            t = t ++ "            const bool ok = key < k_len" ++ (if (pad) " && col < " ++ XX.D else "") ++ XX.keyPadding(XX.krow("key")) ++ ";\n";
            t = t ++ "            rk[j] = ok ? " ++ cudaRawLoad4(att.storage.k, "k + " ++ XX.kIdx("key", "col")) ++ " : " ++ cudaRawZero4(att.storage.k) ++ ";\n";
            t = t ++ "            rv[j] = ok ? " ++ cudaRawLoad4(att.storage.v, "v + " ++ XX.vIdx("key", "col")) ++ " : " ++ cudaRawZero4(att.storage.v) ++ ";\n        }\n";
            return t;
        }
    }.f;
    const put = struct {
        fn f(comptime base: []const u8) []const u8 {
            var t: []const u8 = fmt("        #pragma unroll\n        for (unsigned int j = 0u; j < {d}u; ++j) {{\n", .{PER});
            t = t ++ fmt("            const unsigned int i = tid + j * {d}u, row = i / {d}u, col = (i % {d}u) * 4u;\n", .{ T, DP / 4, DP / 4 });
            t = t ++ fmt("            *reinterpret_cast<uint2 *>((half *)(antfly_attention_smem + {s}) + row * {d}u + col) = {s};\n", .{ base, KP, cudaRawHalf4(att.storage.k, "rk[j]") });
            t = t ++ fmt("            *reinterpret_cast<uint2 *>((half *)(antfly_attention_smem + {s} + {d}u) + row * {d}u + col) = {s};\n        }}\n", .{ base, L.v, KP, cudaRawHalf4(att.storage.v, "rv[j]") });
            return t;
        }
    }.f;
    // `async_copy`: 16-byte groups i = tid + j * T, key row i / (DP / 8),
    // columns (i % (DP / 8)) * 8 .. + 7, zero-filled where `ok` is false.
    const copy = struct {
        fn f(comptime key0: []const u8, comptime base: []const u8) []const u8 {
            const XX = Exprs(att, .{ .lang = .cuda });
            const G = KT * DP / 8 / T;
            var t: []const u8 = fmt("        #pragma unroll\n        for (unsigned int j = 0u; j < {d}u; ++j) {{\n", .{G});
            t = t ++ fmt("            const unsigned int i = tid + j * {d}u, row = i / {d}u, col = (i % {d}u) * 8u, key = {s} + row;\n", .{ T, DP / 8, DP / 8, key0 });
            t = t ++ "            const bool ok = key < k_len" ++ XX.keyPadding(XX.krow("key")) ++ ";\n";
            t = t ++ fmt("            const unsigned int sk = (unsigned int)__cvta_generic_to_shared((half *)(antfly_attention_smem + {s}) + row * {d}u + col), sv = sk + {d}u, bytes = ok ? 16u : 0u;\n", .{ base, KP, L.v });
            t = t ++ "            const half *gk = ok ? k + " ++ XX.kIdx("key", "col") ++ " : k;\n";
            t = t ++ "            const half *gv = ok ? v + " ++ XX.vIdx("key", "col") ++ " : v;\n";
            t = t ++ "            asm volatile(\"cp.async.cg.shared.global [%0], [%1], 16, %2;\\n\" :: \"r\"(sk), \"l\"(gk), \"r\"(bytes));\n";
            t = t ++ "            asm volatile(\"cp.async.cg.shared.global [%0], [%1], 16, %2;\\n\" :: \"r\"(sv), \"l\"(gv), \"r\"(bytes));\n        }\n";
            return t ++ "        asm volatile(\"cp.async.commit_group;\\n\" ::);\n";
        }
    }.f;
    if (m.async_copy) {
        s = s ++ "    {\n        const unsigned int key0 = 0u;\n" ++ copy("key0", "0u") ++ "        asm volatile(\"cp.async.wait_group 0;\\n\" ::);\n    }\n    __syncthreads();\n    unsigned int buf = 0u;\n";
    } else if (m.prefetch) {
        s = s ++ "    {\n        const unsigned int key0 = 0u;\n" ++ fetch("key0") ++ put("0u") ++ "    }\n    __syncthreads();\n    unsigned int buf = 0u;\n";
    }
    s = s ++ fmt("    for (unsigned int key0 = 0u; key0 < k_len; key0 += {d}u) {{\n        const bool more = key0 + {d}u < k_len;\n", .{ KT, KT });
    if (m.async_copy) {
        // The other buffer was last read before the previous tile's barrier.
        s = s ++ "        if (more) {\n" ++ copy(fmt("(key0 + {d}u)", .{KT}), fmt("(buf ^ 1u) * {d}u", .{pair_bytes})) ++ "        }\n";
        s = s ++ fmt("        const half *ks = (const half *)(antfly_attention_smem + buf * {d}u);\n        const half *vt = (const half *)(antfly_attention_smem + buf * {d}u + {d}u);\n", .{ pair_bytes, pair_bytes, L.v });
    } else if (m.prefetch) {
        s = s ++ "        if (more) {\n" ++ fetch(fmt("(key0 + {d}u)", .{KT})) ++ "        }\n";
        s = s ++ fmt("        const half *ks = (const half *)(antfly_attention_smem + buf * {d}u);\n        const half *vt = (const half *)(antfly_attention_smem + buf * {d}u + {d}u);\n", .{ pair_bytes, pair_bytes, L.v });
    } else {
        s = s ++ "        __syncthreads();\n" ++ fetch("key0") ++ put("0u") ++ "        __syncthreads();\n";
        s = s ++ fmt("        const half *ks = (const half *)antfly_attention_smem;\n        const half *vt = (const half *)(antfly_attention_smem + {d}u);\n", .{L.v});
    }
    // Scores: the one-tile ldmatrix chain, each fragment feeding every row tile.
    s = s ++ fmt("        float sc[{d}][{d}][4];\n        #pragma unroll\n        for (unsigned int n = 0u; n < {d}u; ++n) {{\n", .{ R, NS, NS });
    s = s ++ fmt("            #pragma unroll\n            for (unsigned int w = 0u; w < {d}u; ++w) sc[w][n][0] = sc[w][n][1] = sc[w][n][2] = sc[w][n][3] = 0.0f;\n", .{R});
    s = s ++ fmt("            const half *kp = ks + (n * 8u + (lane & 7u)) * {d}u + (lane >> 3u) * 8u;\n", .{KP});
    s = s ++ fmt("            #pragma unroll\n            for (unsigned int step = 0u; step + 1u < {d}u; step += 2u) {{\n                unsigned int b0, b1, b2, b3;\n", .{QS});
    s = s ++ "                asm volatile(\"ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];\\n\" : \"=r\"(b0), \"=r\"(b1), \"=r\"(b2), \"=r\"(b3) : \"r\"((unsigned int)__cvta_generic_to_shared(kp + step * 16u)));\n";
    s = s ++ fmt("                #pragma unroll\n                for (unsigned int w = 0u; w < {d}u; ++w) {{\n", .{R});
    s = s ++ "                    " ++ comptime sub(mma, .{ .{ "C[", "sc[w][n][" }, .{ "A[", "qa[w][step][" }, .{ "B0", "b0" }, .{ "B1", "b1" } }) ++ "\n";
    s = s ++ "                    " ++ comptime sub(mma, .{ .{ "C[", "sc[w][n][" }, .{ "A[", "qa[w][step + 1u][" }, .{ "B0", "b2" }, .{ "B1", "b3" } }) ++ "\n                }\n            }\n";
    if (QS % 2 == 1) {
        s = s ++ fmt("            {{\n                unsigned int b0, b1;\n                asm volatile(\"ldmatrix.sync.aligned.m8n8.x2.shared.b16 {{%0,%1}}, [%2];\\n\" : \"=r\"(b0), \"=r\"(b1) : \"r\"((unsigned int)__cvta_generic_to_shared(kp + {d}u * 16u)));\n", .{QS - 1});
        s = s ++ fmt("                #pragma unroll\n                for (unsigned int w = 0u; w < {d}u; ++w) {{\n", .{R});
        s = s ++ "                    " ++ comptime sub(mma, .{ .{ "C[", "sc[w][n][" }, .{ "A[", fmt("qa[w][{d}u][", .{QS - 1}) }, .{ "B0", "b0" }, .{ "B1", "b1" } }) ++ "\n                }\n            }\n";
    }
    s = s ++ "        }\n";
    // Keys past the sequence (the last tile) or padded keys score -inf;
    // every other score is kept exactly.
    s = s ++ "        if (!more" ++ (if (att.mask.key_padding != null) " || mask" else "") ++ ") {\n";
    s = s ++ fmt("            #pragma unroll\n            for (unsigned int n = 0u; n < {d}u; ++n) {{\n                const unsigned int key = key0 + n * 8u + c;\n", .{NS});
    s = s ++ "                const bool v0 = key < k_len" ++ X.keyPadding(X.krow("key")) ++ ", v1 = (key + 1u) < k_len" ++ X.keyPadding(X.krow("(key + 1u)")) ++ ";\n";
    s = s ++ fmt("                #pragma unroll\n                for (unsigned int w = 0u; w < {d}u; ++w) {{\n", .{R});
    s = s ++ "                    if (!v0) sc[w][n][0] = sc[w][n][2] = (-INFINITY);\n                    if (!v1) sc[w][n][1] = sc[w][n][3] = (-INFINITY);\n                }\n            }\n        }\n";
    s = s ++ fmt("        unsigned int pa[{d}][{d}][4];\n        #pragma unroll\n        for (unsigned int w = 0u; w < {d}u; ++w) {{\n", .{ R, PS, R });
    s = s ++ "            float m0 = m[w][0], m1 = m[w][1], l0 = l[w][0], l1 = l[w][1];\n";
    s = s ++ "            float next0 = m0, next1 = m1;\n";
    s = s ++ fmt("            #pragma unroll\n            for (unsigned int n = 0u; n < {d}u; ++n) {{\n                next0 = fmaxf(next0, fmaxf(sc[w][n][0], sc[w][n][1]));\n                next1 = fmaxf(next1, fmaxf(sc[w][n][2], sc[w][n][3]));\n            }}\n", .{NS});
    s = s ++ "            next0 = fmaxf(next0, __shfl_xor_sync(0xffffffffu, next0, 1));\n            next0 = fmaxf(next0, __shfl_xor_sync(0xffffffffu, next0, 2));\n";
    s = s ++ "            next1 = fmaxf(next1, __shfl_xor_sync(0xffffffffu, next1, 1));\n            next1 = fmaxf(next1, __shfl_xor_sync(0xffffffffu, next1, 2));\n";
    s = s ++ "            const float base0 = isfinite(next0) ? next0 : 0.0f, base1 = isfinite(next1) ? next1 : 0.0f;\n";
    s = s ++ "            const float a0 = " ++ ex("m0 - base0") ++ ", a1 = " ++ ex("m1 - base1") ++ ";\n            m[w][0] = next0;\n            m[w][1] = next1;\n";
    s = s ++ "            float sum0 = 0.0f, sum1 = 0.0f;\n";
    s = s ++ fmt("            #pragma unroll\n            for (unsigned int n = 0u; n < {d}u; ++n) {{\n", .{NS});
    s = s ++ "                const float p0 = " ++ ex("sc[w][n][0] - base0") ++ ", p1 = " ++ ex("sc[w][n][1] - base0") ++ ";\n";
    s = s ++ "                const float p2 = " ++ ex("sc[w][n][2] - base1") ++ ", p3 = " ++ ex("sc[w][n][3] - base1") ++ ";\n";
    s = s ++ "                sum0 += p0 + p1;\n                sum1 += p2 + p3;\n";
    s = s ++ "                __half2 lo = __floats2half2_rn(p0, p1), hi = __floats2half2_rn(p2, p3);\n";
    s = s ++ "                pa[w][n / 2u][(n & 1u) * 2u + 0u] = *reinterpret_cast<unsigned int *>(&lo);\n                pa[w][n / 2u][(n & 1u) * 2u + 1u] = *reinterpret_cast<unsigned int *>(&hi);\n            }\n";
    s = s ++ "            l[w][0] = l0 * a0 + sum0;\n            l[w][1] = l1 * a1 + sum1;\n";
    // `skip_rescale`: corrections of exactly 1 leave the output unchanged.
    if (m.skip_rescale) s = s ++ "            if (__any_sync(0xffffffffu, a0 != 1.0f || a1 != 1.0f)) {\n";
    s = s ++ fmt("            #pragma unroll\n            for (unsigned int i = 0u; i < {d}u; ++i) {{\n                o[w][i][0] *= a0; o[w][i][1] *= a0;\n                o[w][i][2] *= a1; o[w][i][3] *= a1;\n            }}\n", .{NO});
    if (m.skip_rescale) s = s ++ "            }\n";
    s = s ++ "        }\n";
    s = s ++ fmt("        #pragma unroll\n        for (unsigned int step = 0u; step < {d}u; ++step) {{\n            #pragma unroll\n            for (unsigned int n = 0u; {s}{d}u; n += 2u) {{\n                unsigned int b0, b1, b2, b3;\n", .{ PS, if (NO % 2 == 1) "n + 1u < " else "n < ", NO });
    s = s ++ fmt("                const half *vp = vt + (step * 16u + (lane & 7u) + ((lane >> 3u) & 1u) * 8u) * {d}u + n * 8u + (lane >> 4u) * 8u;\n", .{KP});
    s = s ++ "                asm volatile(\"ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];\\n\" : \"=r\"(b0), \"=r\"(b1), \"=r\"(b2), \"=r\"(b3) : \"r\"((unsigned int)__cvta_generic_to_shared(vp)));\n";
    s = s ++ fmt("                #pragma unroll\n                for (unsigned int w = 0u; w < {d}u; ++w) {{\n", .{R});
    s = s ++ "                    " ++ comptime sub(mma, .{ .{ "C[", "o[w][n][" }, .{ "A[", "pa[w][step][" }, .{ "B0", "b0" }, .{ "B1", "b1" } }) ++ "\n";
    s = s ++ "                    " ++ comptime sub(mma, .{ .{ "C[", "o[w][n + 1u][" }, .{ "A[", "pa[w][step][" }, .{ "B0", "b2" }, .{ "B1", "b3" } }) ++ "\n                }\n            }\n";
    if (NO % 2 == 1) {
        // The last column tile alone: ldmatrix.x2.trans of keys step * 16 .. + 15.
        s = s ++ fmt("            {{\n                unsigned int b0, b1;\n                const half *vp = vt + (step * 16u + (lane & 7u) + ((lane >> 3u) & 1u) * 8u) * {d}u + {d}u;\n", .{ KP, (NO - 1) * 8 });
        s = s ++ "                asm volatile(\"ldmatrix.sync.aligned.m8n8.x2.trans.shared.b16 {%0,%1}, [%2];\\n\" : \"=r\"(b0), \"=r\"(b1) : \"r\"((unsigned int)__cvta_generic_to_shared(vp)));\n";
        s = s ++ fmt("                #pragma unroll\n                for (unsigned int w = 0u; w < {d}u; ++w) {{\n", .{R});
        s = s ++ "                    " ++ comptime sub(mma, .{ .{ "C[", fmt("o[w][{d}u][", .{NO - 1}) }, .{ "A[", "pa[w][step][" }, .{ "B0", "b0" }, .{ "B1", "b1" } }) ++ "\n                }\n            }\n";
    }
    s = s ++ "        }\n";
    if (m.async_copy) {
        s = s ++ "        if (more) {\n            asm volatile(\"cp.async.wait_group 0;\\n\" ::);\n            buf ^= 1u;\n            __syncthreads();\n        }\n";
    } else if (m.prefetch) {
        s = s ++ "        if (more) {\n" ++ put(fmt("(buf ^ 1u) * {d}u", .{pair_bytes})) ++ "            buf ^= 1u;\n            __syncthreads();\n        }\n";
    }
    s = s ++ "    }\n";
    const fin = switch (att.softmax.final) {
        .reciprocal => "        const float i0 = l0 > 0.0f ? 1.0f / l0 : 0.0f, i1 = l1 > 0.0f ? 1.0f / l1 : 0.0f;\n",
        .divide => "",
    };
    const norm = struct {
        fn f(comptime x: []const u8, comptime which: []const u8) []const u8 {
            return switch (att.softmax.final) {
                .reciprocal => x ++ " * i" ++ which,
                .divide => "(l" ++ which ++ " > 0.0f ? " ++ x ++ " / l" ++ which ++ " : 0.0f)",
            };
        }
    }.f;
    s = s ++ fmt("    #pragma unroll\n    for (unsigned int w = 0u; w < {d}u; ++w) {{\n", .{R});
    s = s ++ fmt("        const unsigned int r0 = start + (sg * {d}u + w) * 16u + lane / 4u, r1 = r0 + 8u;\n", .{R});
    s = s ++ "        float l0 = l[w][0], l1 = l[w][1];\n";
    s = s ++ "        l0 += __shfl_xor_sync(0xffffffffu, l0, 1);\n        l0 += __shfl_xor_sync(0xffffffffu, l0, 2);\n";
    s = s ++ "        l1 += __shfl_xor_sync(0xffffffffu, l1, 1);\n        l1 += __shfl_xor_sync(0xffffffffu, l1, 2);\n" ++ fin;
    s = s ++ fmt("        #pragma unroll\n        for (unsigned int n = 0u; n < {d}u; ++n) {{\n            const unsigned int col = n * 8u + c;\n", .{NO});
    const col_ok0 = if (pad) " && col < " ++ X.D else "";
    const col_ok1 = if (pad) " && col + 1u < " ++ X.D else "";
    if (att.storage.out == .f32) {
        s = s ++ "            if (r0 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<float2 *>(out + " ++ X.oIdx("r0", "col") ++ ") = make_float2(" ++ norm("o[w][n][0]", "0") ++ ", " ++ norm("o[w][n][1]", "0") ++ ");\n";
        s = s ++ "            if (r1 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<float2 *>(out + " ++ X.oIdx("r1", "col") ++ ") = make_float2(" ++ norm("o[w][n][2]", "1") ++ ", " ++ norm("o[w][n][3]", "1") ++ ");\n";
    } else if (att.storage.out == .bf16) {
        s = s ++ "            if (r0 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<__nv_bfloat162 *>(out + " ++ X.oIdx("r0", "col") ++ ") = __floats2bfloat162_rn(" ++ norm("o[w][n][0]", "0") ++ ", " ++ norm("o[w][n][1]", "0") ++ ");\n";
        s = s ++ "            if (r1 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<__nv_bfloat162 *>(out + " ++ X.oIdx("r1", "col") ++ ") = __floats2bfloat162_rn(" ++ norm("o[w][n][2]", "1") ++ ", " ++ norm("o[w][n][3]", "1") ++ ");\n";
    } else {
        s = s ++ "            if (r0 < q_len" ++ col_ok0 ++ ") out[" ++ X.oIdx("r0", "col") ++ "] = " ++ X.store(norm("o[w][n][0]", "0")) ++ ";\n";
        s = s ++ "            if (r0 < q_len" ++ col_ok1 ++ ") out[" ++ X.oIdx("r0", "col + 1u") ++ "] = " ++ X.store(norm("o[w][n][1]", "0")) ++ ";\n";
        s = s ++ "            if (r1 < q_len" ++ col_ok0 ++ ") out[" ++ X.oIdx("r1", "col") ++ "] = " ++ X.store(norm("o[w][n][2]", "1")) ++ ";\n";
        s = s ++ "            if (r1 < q_len" ++ col_ok1 ++ ") out[" ++ X.oIdx("r1", "col + 1u") ++ "] = " ++ X.store(norm("o[w][n][3]", "1")) ++ ";\n";
    }
    s = s ++ "        }\n    }\n";
    return s ++ "#endif\n}\n";
}

fn renderMatrixWarpRows(comptime att: Attention, comptime d: Dialect) []const u8 {
    if (!d.cu()) @compileError("the warp-row matrix schedule is CUDA only");
    if (att.schedule.matrix_tile.row_tiles != 1 or att.schedule.matrix_tile.prefetch) return renderMatrixWarpRowsStaged(att, d);
    const X = Exprs(att, d);
    const m = att.schedule.matrix_tile;
    const L = attention.matrixShared(att);
    const W = m.warps;
    const T = 32 * W;
    const M = m.query_rows;
    const KT = m.key_cols;
    const DP = attention.matrixHeadDim(att);
    const KP = L.pitch;
    const VP = KT + 8;
    const QS = DP / 16;
    const NS = KT / 8;
    const NO = DP / 8;
    const PS = KT / 16;
    const pad = DP != att.head_dim;
    const ex = struct {
        fn f(comptime x: []const u8) []const u8 {
            return Dialect.exp(.{ .lang = .cuda }, att.softmax.exp, x);
        }
    }.f;
    // The widening helpers serve half and BF16 operands only.
    const narrow_io = att.storage.q != .f32 or att.storage.k != .f32 or att.storage.v != .f32;
    var s: []const u8 = if (m.vector == 4 and narrow_io) cuda_vector_helpers else "";
    s = s ++ signature(att, d, att.name, T, .out, true, group_builtins);
    s = s ++ "#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800\n" ++ groupIds(d);
    s = s ++ "    const unsigned int h = tg.y;\n    const unsigned int b = tg.z;\n    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue();
    s = s ++ fmt("    const unsigned int start = tg.x * {d}u;\n    if (start >= q_len) return;\n", .{M});
    s = s ++ if (attention.cudaStaticShared(att))
        fmt("    __shared__ __align__(128) unsigned char antfly_attention_smem[{d}];\n", .{L.total})
    else
        "    extern __shared__ __align__(128) unsigned char antfly_attention_smem[];\n";
    s = s ++ fmt("    half *ks = (half *)(antfly_attention_smem + {d});\n    half *vt = (half *)(antfly_attention_smem + {d});\n", .{ L.k, L.v });
    s = s ++ "    const unsigned int r0 = start + sg * 16u + lane / 4u, r1 = r0 + 8u, c = (lane % 4u) * 2u;\n";
    // Query fragments: rows r0/r1, columns c, c+1 and c+8, c+9 of each 16-wide step.
    const qv = struct {
        fn f(comptime row: []const u8, comptime col: []const u8) []const u8 {
            const XX = Exprs(att, .{ .lang = .cuda });
            const raw = Dialect.load(.{ .lang = .cuda }, att.storage.q, "q[" ++ XX.qIdx(row, col) ++ "]");
            const scaled = if (att.scale.apply == .query) "(" ++ raw ++ " * " ++ XX.scale() ++ ")" else raw;
            const col_ok = if (attention.matrixHeadDim(att) != att.head_dim) " && " ++ col ++ " < " ++ XX.D else "";
            return "(" ++ row ++ " < q_len" ++ col_ok ++ " ? " ++ scaled ++ " : 0.0f)";
        }
    }.f;
    s = s ++ fmt("    unsigned int qa[{d}][4];\n", .{QS});
    s = s ++ "    {\n        __half2 pair;\n";
    if (m.vector == 4) {
        // Column pairs (c, c + 1) and (c + 8, c + 9) load as float2.
        const scale_q = if (att.scale.apply == .query) " * " ++ X.scale() else "";
        for (0..QS) |step| {
            for ([_][2][]const u8{ .{ "r0", "0" }, .{ "r1", "1" }, .{ "r0", "2" }, .{ "r1", "3" } }) |e| {
                const off: usize = if (e[1][0] == '2' or e[1][0] == '3') 8 else 0;
                const col = fmt("({d}u + c)", .{step * 16 + off});
                const col_ok = if (pad) " && " ++ col ++ " < " ++ X.D else "";
                s = s ++ "        { const float2 x = " ++ e[0] ++ " < q_len" ++ col_ok ++ " ? " ++ cudaLoad2(att.storage.q, "q + " ++ X.qIdx(e[0], col)) ++ " : make_float2(0.0f, 0.0f);\n";
                s = s ++ fmt("          pair = __floats2half2_rn(x.x{s}, x.y{s}); qa[{d}][{s}] = *reinterpret_cast<unsigned int *>(&pair); }}\n", .{ scale_q, scale_q, step, e[1] });
            }
        }
    } else for (0..QS) |step| {
        const c0 = fmt("({d}u + c)", .{step * 16});
        const c1 = fmt("({d}u + c + 1u)", .{step * 16});
        const c8 = fmt("({d}u + c + 8u)", .{step * 16});
        const c9 = fmt("({d}u + c + 9u)", .{step * 16});
        s = s ++ fmt("        pair = __floats2half2_rn({s}, {s}); qa[{d}][0] = *reinterpret_cast<unsigned int *>(&pair);\n", .{ qv("r0", c0), qv("r0", c1), step });
        s = s ++ fmt("        pair = __floats2half2_rn({s}, {s}); qa[{d}][1] = *reinterpret_cast<unsigned int *>(&pair);\n", .{ qv("r1", c0), qv("r1", c1), step });
        s = s ++ fmt("        pair = __floats2half2_rn({s}, {s}); qa[{d}][2] = *reinterpret_cast<unsigned int *>(&pair);\n", .{ qv("r0", c8), qv("r0", c9), step });
        s = s ++ fmt("        pair = __floats2half2_rn({s}, {s}); qa[{d}][3] = *reinterpret_cast<unsigned int *>(&pair);\n", .{ qv("r1", c8), qv("r1", c9), step });
    }
    s = s ++ "    }\n";
    s = s ++ fmt("    float o[{d}][4];\n    for (unsigned int i = 0u; i < {d}u; ++i) o[i][0] = o[i][1] = o[i][2] = o[i][3] = 0.0f;\n", .{ NO, NO });
    s = s ++ "    float m0 = (-INFINITY), m1 = (-INFINITY), l0 = 0.0f, l1 = 0.0f;\n";
    s = s ++ "    unsigned int tile_begin = 0u;\n    unsigned int tile_end = k_len;\n";
    if (att.mask.causal != .none) s = s ++ fmt("    if ({s} && p.q_offset + start + {d}u < tile_end) tile_end = p.q_offset + start + {d}u;\n", .{ X.causalOn(), M, M });
    if (att.mask.window) s = s ++ fmt("    if (p.window < k_len) {{\n        const unsigned int first = p.q_offset + start;\n        tile_begin = first > p.window ? ((first - p.window) / {d}u) * {d}u : 0u;\n        if (first + {d}u + p.window < tile_end) tile_end = first + {d}u + p.window;\n    }}\n", .{ KT, KT, M, M });
    s = s ++ fmt("    for (unsigned int key0 = tile_begin; key0 < tile_end; key0 += {d}u) {{\n        __syncthreads();\n", .{KT});
    if (m.vector == 4) {
        // Four head columns per thread: float4 loads, half2 stores (each
        // half rounds as __float2half_rn does).
        s = s ++ fmt("        for (unsigned int i = tid; i < {d}u; i += {d}u) {{\n            const unsigned int row = i / {d}u, col = (i % {d}u) * 4u, key = key0 + row;\n", .{ KT * DP / 4, T, DP / 4, DP / 4 });
        s = s ++ "            const bool ok = key < k_len" ++ (if (pad) " && col < " ++ X.D else "") ++ X.keyPadding(X.krow("key")) ++ ";\n";
        s = s ++ "            float4 kv = make_float4(0.0f, 0.0f, 0.0f, 0.0f), vv = make_float4(0.0f, 0.0f, 0.0f, 0.0f);\n";
        s = s ++ "            if (ok) {\n                kv = " ++ cudaLoad4(att.storage.k, "k + " ++ X.kIdx("key", "col")) ++ ";\n                vv = " ++ cudaLoad4(att.storage.v, "v + " ++ X.vIdx("key", "col")) ++ ";\n            }\n";
        s = s ++ fmt("            *reinterpret_cast<__half2 *>(ks + row * {d}u + col) = __floats2half2_rn(kv.x, kv.y);\n            *reinterpret_cast<__half2 *>(ks + row * {d}u + col + 2u) = __floats2half2_rn(kv.z, kv.w);\n", .{ KP, KP });
        if (m.ldmatrix) {
            s = s ++ fmt("            *reinterpret_cast<__half2 *>(vt + row * {d}u + col) = __floats2half2_rn(vv.x, vv.y);\n            *reinterpret_cast<__half2 *>(vt + row * {d}u + col + 2u) = __floats2half2_rn(vv.z, vv.w);\n        }}\n        __syncthreads();\n", .{ KP, KP });
        } else s = s ++ fmt("            vt[(col + 0u) * {d}u + row] = __float2half_rn(vv.x);\n            vt[(col + 1u) * {d}u + row] = __float2half_rn(vv.y);\n            vt[(col + 2u) * {d}u + row] = __float2half_rn(vv.z);\n            vt[(col + 3u) * {d}u + row] = __float2half_rn(vv.w);\n        }}\n        __syncthreads();\n", .{ VP, VP, VP, VP });
    } else {
        s = s ++ fmt("        for (unsigned int i = tid; i < {d}u; i += {d}u) {{\n            const unsigned int row = i / {d}u, col = i % {d}u, key = key0 + row;\n", .{ KT * DP, T, DP, DP });
        s = s ++ "            const bool ok = key < k_len" ++ (if (pad) " && col < " ++ X.D else "") ++ X.keyPadding(X.krow("key")) ++ ";\n";
        s = s ++ "            const unsigned int k_at = " ++ X.kIdx("key", "col") ++ ", v_at = " ++ X.vIdx("key", "col") ++ ";\n";
        s = s ++ fmt("            ks[row * {d}u + col] = __float2half_rn(ok ? ", .{KP}) ++ d.load(att.storage.k, "k[k_at]") ++ " : 0.0f);\n";
        s = s ++ fmt("            vt[col * {d}u + row] = __float2half_rn(ok ? ", .{VP}) ++ d.load(att.storage.v, "v[v_at]") ++ " : 0.0f);\n        }\n        __syncthreads();\n";
    }
    if (m.ldmatrix) {
        // ldmatrix.x4: matrices (step, k lo), (step, k hi), (step + 1, k lo),
        // (step + 1, k hi) of key rows n * 8 .. n * 8 + 7; an odd last step takes x2.
        s = s ++ fmt("        float sc[{d}][4];\n        for (unsigned int n = 0u; n < {d}u; ++n) {{\n            sc[n][0] = sc[n][1] = sc[n][2] = sc[n][3] = 0.0f;\n", .{ NS, NS });
        s = s ++ fmt("            const half *kp = ks + (n * 8u + (lane & 7u)) * {d}u + (lane >> 3u) * 8u;\n", .{KP});
        s = s ++ fmt("            for (unsigned int step = 0u; step + 1u < {d}u; step += 2u) {{\n                unsigned int b0, b1, b2, b3;\n", .{QS});
        s = s ++ "                asm volatile(\"ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];\\n\" : \"=r\"(b0), \"=r\"(b1), \"=r\"(b2), \"=r\"(b3) : \"r\"((unsigned int)__cvta_generic_to_shared(kp + step * 16u)));\n";
        s = s ++ comptime sub("                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(sc[n][0]), \"+f\"(sc[n][1]), \"+f\"(sc[n][2]), \"+f\"(sc[n][3]) : \"r\"(qa[STEP][0]), \"r\"(qa[STEP][1]), \"r\"(qa[STEP][2]), \"r\"(qa[STEP][3]), \"r\"(B0), \"r\"(B1));\n", .{ .{ "STEP", "step" }, .{ "B0", "b0" }, .{ "B1", "b1" } });
        s = s ++ comptime sub("                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(sc[n][0]), \"+f\"(sc[n][1]), \"+f\"(sc[n][2]), \"+f\"(sc[n][3]) : \"r\"(qa[STEP][0]), \"r\"(qa[STEP][1]), \"r\"(qa[STEP][2]), \"r\"(qa[STEP][3]), \"r\"(B0), \"r\"(B1));\n", .{ .{ "STEP", "step + 1u" }, .{ "B0", "b2" }, .{ "B1", "b3" } });
        s = s ++ "            }\n";
        if (QS % 2 == 1) {
            s = s ++ fmt("            {{\n                unsigned int b0, b1;\n                asm volatile(\"ldmatrix.sync.aligned.m8n8.x2.shared.b16 {{%0,%1}}, [%2];\\n\" : \"=r\"(b0), \"=r\"(b1) : \"r\"((unsigned int)__cvta_generic_to_shared(kp + {d}u * 16u)));\n", .{QS - 1});
            s = s ++ comptime sub("                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(sc[n][0]), \"+f\"(sc[n][1]), \"+f\"(sc[n][2]), \"+f\"(sc[n][3]) : \"r\"(qa[STEP][0]), \"r\"(qa[STEP][1]), \"r\"(qa[STEP][2]), \"r\"(qa[STEP][3]), \"r\"(B0), \"r\"(B1));\n", .{ .{ "STEP", fmt("{d}u", .{QS - 1}) }, .{ "B0", "b0" }, .{ "B1", "b1" } });
            s = s ++ "            }\n";
        }
        s = s ++ "        }\n";
    } else {
        s = s ++ fmt("        float sc[{d}][4];\n        for (unsigned int n = 0u; n < {d}u; ++n) {{\n            sc[n][0] = sc[n][1] = sc[n][2] = sc[n][3] = 0.0f;\n", .{ NS, NS });
        s = s ++ fmt("            for (unsigned int step = 0u; step < {d}u; ++step) {{\n                unsigned int frag[2];\n                const half *kp = ks + (n * 8u + lane / 4u) * {d}u + step * 16u + c;\n", .{ QS, KP });
        s = s ++ "                frag[0] = *reinterpret_cast<const unsigned int *>(kp);\n                frag[1] = *reinterpret_cast<const unsigned int *>(kp + 8);\n";
        s = s ++ "                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(sc[n][0]), \"+f\"(sc[n][1]), \"+f\"(sc[n][2]), \"+f\"(sc[n][3]) : \"r\"(qa[step][0]), \"r\"(qa[step][1]), \"r\"(qa[step][2]), \"r\"(qa[step][3]), \"r\"(frag[0]), \"r\"(frag[1]));\n            }\n        }\n";
    }
    // Scale, bias and visibility per score; a valid score is kept exactly.
    s = s ++ fmt("        for (unsigned int n = 0u; n < {d}u; ++n) {{\n            const unsigned int key = key0 + n * 8u + c;\n", .{NS});
    for ([_][2][]const u8{ .{ "0", "r0" }, .{ "1", "r0" }, .{ "2", "r1" }, .{ "3", "r1" } }) |e| {
        const key = if (e[0][0] == '1' or e[0][0] == '3') "(key + 1u)" else "key";
        const cell = "sc[n][" ++ e[0] ++ "]";
        const scored = if (att.scale.apply == .query and att.bias == .none) cell else X.score(cell, e[1], key);
        s = s ++ "            " ++ cell ++ " = (" ++ e[1] ++ " < q_len && " ++ key ++ " < k_len && " ++ X.visible(e[1], key) ++ ") ? " ++ scored ++ " : (-INFINITY);\n";
    }
    s = s ++ "        }\n";
    s = s ++ "        float next0 = m0, next1 = m1;\n";
    s = s ++ fmt("        for (unsigned int n = 0u; n < {d}u; ++n) {{\n            next0 = fmaxf(next0, fmaxf(sc[n][0], sc[n][1]));\n            next1 = fmaxf(next1, fmaxf(sc[n][2], sc[n][3]));\n        }}\n", .{NS});
    s = s ++ "        next0 = fmaxf(next0, __shfl_xor_sync(0xffffffffu, next0, 1));\n        next0 = fmaxf(next0, __shfl_xor_sync(0xffffffffu, next0, 2));\n";
    s = s ++ "        next1 = fmaxf(next1, __shfl_xor_sync(0xffffffffu, next1, 1));\n        next1 = fmaxf(next1, __shfl_xor_sync(0xffffffffu, next1, 2));\n";
    s = s ++ "        const float base0 = isfinite(next0) ? next0 : 0.0f, base1 = isfinite(next1) ? next1 : 0.0f;\n";
    s = s ++ "        const float a0 = " ++ ex("m0 - base0") ++ ", a1 = " ++ ex("m1 - base1") ++ ";\n        m0 = next0;\n        m1 = next1;\n";
    s = s ++ fmt("        float sum0 = 0.0f, sum1 = 0.0f;\n        unsigned int pa[{d}][4];\n", .{PS});
    s = s ++ fmt("        for (unsigned int n = 0u; n < {d}u; ++n) {{\n", .{NS});
    s = s ++ "            const float p0 = " ++ ex("sc[n][0] - base0") ++ ", p1 = " ++ ex("sc[n][1] - base0") ++ ";\n";
    s = s ++ "            const float p2 = " ++ ex("sc[n][2] - base1") ++ ", p3 = " ++ ex("sc[n][3] - base1") ++ ";\n";
    s = s ++ "            sum0 += p0 + p1;\n            sum1 += p2 + p3;\n";
    s = s ++ "            __half2 lo = __floats2half2_rn(p0, p1), hi = __floats2half2_rn(p2, p3);\n";
    s = s ++ "            pa[n / 2u][(n & 1u) * 2u + 0u] = *reinterpret_cast<unsigned int *>(&lo);\n            pa[n / 2u][(n & 1u) * 2u + 1u] = *reinterpret_cast<unsigned int *>(&hi);\n        }\n";
    s = s ++ "        l0 = l0 * a0 + sum0;\n        l1 = l1 * a1 + sum1;\n";
    s = s ++ fmt("        for (unsigned int i = 0u; i < {d}u; ++i) {{\n            o[i][0] *= a0; o[i][1] *= a0;\n            o[i][2] *= a1; o[i][3] *= a1;\n        }}\n", .{NO});
    if (m.ldmatrix) {
        // ldmatrix.x4.trans on row-major values: keys step * 16 .. + 15 of
        // columns n * 8 .. + 7, then of n * 8 + 8 .. + 15.
        s = s ++ fmt("        for (unsigned int step = 0u; step < {d}u; ++step) {{\n            for (unsigned int n = 0u; n < {d}u; n += 2u) {{\n                unsigned int b0, b1, b2, b3;\n", .{ PS, NO });
        s = s ++ fmt("                const half *vp = vt + (step * 16u + (lane & 7u) + ((lane >> 3u) & 1u) * 8u) * {d}u + n * 8u + (lane >> 4u) * 8u;\n", .{KP});
        s = s ++ "                asm volatile(\"ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];\\n\" : \"=r\"(b0), \"=r\"(b1), \"=r\"(b2), \"=r\"(b3) : \"r\"((unsigned int)__cvta_generic_to_shared(vp)));\n";
        s = s ++ comptime sub("                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(o[N][0]), \"+f\"(o[N][1]), \"+f\"(o[N][2]), \"+f\"(o[N][3]) : \"r\"(pa[step][0]), \"r\"(pa[step][1]), \"r\"(pa[step][2]), \"r\"(pa[step][3]), \"r\"(B0), \"r\"(B1));\n", .{ .{ "N", "n" }, .{ "B0", "b0" }, .{ "B1", "b1" } });
        s = s ++ comptime sub("                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(o[N][0]), \"+f\"(o[N][1]), \"+f\"(o[N][2]), \"+f\"(o[N][3]) : \"r\"(pa[step][0]), \"r\"(pa[step][1]), \"r\"(pa[step][2]), \"r\"(pa[step][3]), \"r\"(B0), \"r\"(B1));\n", .{ .{ "N", "n + 1u" }, .{ "B0", "b2" }, .{ "B1", "b3" } });
        s = s ++ "            }\n        }\n    }\n";
    } else {
        s = s ++ fmt("        for (unsigned int step = 0u; step < {d}u; ++step) {{\n            for (unsigned int n = 0u; n < {d}u; ++n) {{\n                unsigned int frag[2];\n                const half *vp = vt + (n * 8u + lane / 4u) * {d}u + step * 16u + c;\n", .{ PS, NO, VP });
        s = s ++ "                frag[0] = *reinterpret_cast<const unsigned int *>(vp);\n                frag[1] = *reinterpret_cast<const unsigned int *>(vp + 8);\n";
        s = s ++ "                asm volatile(\"mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\\n\" : \"+f\"(o[n][0]), \"+f\"(o[n][1]), \"+f\"(o[n][2]), \"+f\"(o[n][3]) : \"r\"(pa[step][0]), \"r\"(pa[step][1]), \"r\"(pa[step][2]), \"r\"(pa[step][3]), \"r\"(frag[0]), \"r\"(frag[1]));\n            }\n        }\n    }\n";
    }
    s = s ++ "    l0 += __shfl_xor_sync(0xffffffffu, l0, 1);\n    l0 += __shfl_xor_sync(0xffffffffu, l0, 2);\n";
    s = s ++ "    l1 += __shfl_xor_sync(0xffffffffu, l1, 1);\n    l1 += __shfl_xor_sync(0xffffffffu, l1, 2);\n";
    const fin = switch (att.softmax.final) {
        .reciprocal => "    const float i0 = l0 > 0.0f ? 1.0f / l0 : 0.0f, i1 = l1 > 0.0f ? 1.0f / l1 : 0.0f;\n",
        .divide => "",
    };
    s = s ++ fin;
    const norm = struct {
        fn f(comptime x: []const u8, comptime which: []const u8) []const u8 {
            return switch (att.softmax.final) {
                .reciprocal => x ++ " * i" ++ which,
                .divide => "(l" ++ which ++ " > 0.0f ? " ++ x ++ " / l" ++ which ++ " : 0.0f)",
            };
        }
    }.f;
    s = s ++ fmt("    for (unsigned int n = 0u; n < {d}u; ++n) {{\n        const unsigned int col = n * 8u + c;\n", .{NO});
    const col_ok0 = if (pad) " && col < " ++ X.D else "";
    const col_ok1 = if (pad) " && col + 1u < " ++ X.D else "";
    if (m.vector == 4 and att.storage.out == .f32) {
        // Column pairs store as float2 (a pair is wholly inside or outside a
        // head width divisible by 4).
        s = s ++ "        if (r0 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<float2 *>(out + " ++ X.oIdx("r0", "col") ++ ") = make_float2(" ++ norm("o[n][0]", "0") ++ ", " ++ norm("o[n][1]", "0") ++ ");\n";
        s = s ++ "        if (r1 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<float2 *>(out + " ++ X.oIdx("r1", "col") ++ ") = make_float2(" ++ norm("o[n][2]", "1") ++ ", " ++ norm("o[n][3]", "1") ++ ");\n    }\n";
    } else if (m.vector == 4 and att.storage.out == .bf16) {
        // Column pairs store as one BF16 pair (each element rounds as
        // __float2bfloat16_rn does).
        s = s ++ "        if (r0 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<__nv_bfloat162 *>(out + " ++ X.oIdx("r0", "col") ++ ") = __floats2bfloat162_rn(" ++ norm("o[n][0]", "0") ++ ", " ++ norm("o[n][1]", "0") ++ ");\n";
        s = s ++ "        if (r1 < q_len" ++ col_ok0 ++ ") *reinterpret_cast<__nv_bfloat162 *>(out + " ++ X.oIdx("r1", "col") ++ ") = __floats2bfloat162_rn(" ++ norm("o[n][2]", "1") ++ ", " ++ norm("o[n][3]", "1") ++ ");\n    }\n";
    } else {
        s = s ++ "        if (r0 < q_len" ++ col_ok0 ++ ") out[" ++ X.oIdx("r0", "col") ++ "] = " ++ X.store(norm("o[n][0]", "0")) ++ ";\n";
        s = s ++ "        if (r0 < q_len" ++ col_ok1 ++ ") out[" ++ X.oIdx("r0", "col + 1u") ++ "] = " ++ X.store(norm("o[n][1]", "0")) ++ ";\n";
        s = s ++ "        if (r1 < q_len" ++ col_ok0 ++ ") out[" ++ X.oIdx("r1", "col") ++ "] = " ++ X.store(norm("o[n][2]", "1")) ++ ";\n";
        s = s ++ "        if (r1 < q_len" ++ col_ok1 ++ ") out[" ++ X.oIdx("r1", "col + 1u") ++ "] = " ++ X.store(norm("o[n][3]", "1")) ++ ";\n    }\n";
    }
    return s ++ "#endif\n}\n";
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
        if (lang == .wgsl) return if (att.schedule == .row_block) renderThreadKeyWgsl(att) else renderKeyTileWgsl(att);
        if (att.schedule == .row_block and att.schedule.row_block.dot == .thread_per_key) @compileError("attention `" ++ att.name ++ "`: thread-per-key rows lower to WGSL only");
        if (att.schedule == .key_tile) @compileError("attention `" ++ att.name ++ "`: the key-tile schedule lowers to WGSL only");
        const d: Dialect = .{ .lang = lang };
        const body = switch (att.schedule) {
            .warp_per_query => renderWarpPerQuery(att, d),
            .thread_per_output => renderThreadPerOutput(att, d),
            .row_block => renderRowBlock(att, d),
            .query_tile => renderQueryTile(att, d),
            .matrix_tile => |m| switch (m.accumulate) {
                .shared => renderMatrixShared(att, d),
                .registers => renderMatrixRegisters(att, d),
                .fragments => renderMatrixFragments(att, d),
                .warp_rows => renderMatrixWarpRows(att, d),
                .simd_rows => renderMatrixSimdRows(att, d),
            },
            .key_tile => unreachable,
        };
        // Warp-row tiles keep their strided staging loops (fixed trips
        // measured slower there).
        const block_strided = att.schedule == .matrix_tile and att.schedule.matrix_tile.accumulate != .warp_rows;
        return preamble(att, d) ++ if (d.cu()) cudaStaticLoops(body, block_strided) else body;
    }
}

/// CUDA loop shapes the hand-written kernels had and NVCC does not infer.
/// A loop from one literal to another (`for (unsigned int c = 0u; c < 2u;
/// ++c)`) gets `#pragma unroll`, so per-lane arrays stay in registers and
/// fragment loops are straight-line code. A warp-strided tile loop
/// `for (unsigned int t = sg; t < N; t += W)` runs N / W times for every
/// warp: one iteration becomes a block binding `t = sg`, more become an
/// unrolled fixed-trip loop. Arithmetic and its order are unchanged.
///
/// With `block_strided`, a loop `for (unsigned int x = tid; x < N; x += T)`
/// whose stride T is the block's thread count and divides N runs N / T times
/// for every thread: it becomes a fully unrolled fixed-trip loop
/// (`x = tid + pass * T`), so the tile's loads issue together. Matrix-tile
/// schedules stride every such loop by their thread count.
pub fn cudaStaticLoops(comptime src: []const u8, comptime block_strided: bool) []const u8 {
    comptime {
        @setEvalBranchQuota(20_000_000);
        var out: []const u8 = "";
        var it = std.mem.splitScalar(u8, src, '\n');
        var first = true;
        while (it.next()) |line| {
            if (!first) out = out ++ "\n";
            first = false;
            out = out ++ staticLoopLine(line, block_strided);
        }
        return out;
    }
}

fn literalU(comptime text: []const u8) ?u32 {
    if (text.len < 2 or text[text.len - 1] != 'u') return null;
    return std.fmt.parseInt(u32, text[0 .. text.len - 1], 10) catch null;
}

fn staticLoopLine(comptime line: []const u8, comptime block_strided: bool) []const u8 {
    const trimmed = std.mem.trimStart(u8, line, " ");
    const indent = line[0 .. line.len - trimmed.len];
    const head = "for (unsigned int ";
    if (!std.mem.startsWith(u8, trimmed, head)) return line;
    const rest = trimmed[head.len..];
    const eq = std.mem.indexOf(u8, rest, " = ") orelse return line;
    const name = rest[0..eq];
    const semi = std.mem.indexOfScalarPos(u8, rest, eq, ';') orelse return line;
    const start = rest[eq + 3 .. semi];
    const cond_prefix = " " ++ name ++ " < ";
    if (!std.mem.startsWith(u8, rest[semi + 1 ..], cond_prefix)) return line;
    const cond_at = semi + 1 + cond_prefix.len;
    const semi2 = std.mem.indexOfScalarPos(u8, rest, cond_at, ';') orelse return line;
    const bound = literalU(rest[cond_at..semi2]) orelse return line;
    if (literalU(start) != null) return indent ++ "#pragma unroll\n" ++ line;
    // `for (unsigned int x = tid; x < N; x += T) {` (thread-strided tiles)
    if (block_strided and std.mem.eql(u8, start, "tid")) {
        const tid_step = " " ++ name ++ " += ";
        if (!std.mem.startsWith(u8, rest[semi2 + 1 ..], tid_step)) return line;
        const at = semi2 + 1 + tid_step.len;
        const end = std.mem.indexOfPos(u8, rest, at, ") {") orelse return line;
        const threads = literalU(rest[at..end]) orelse return line;
        if (bound % threads != 0) return line;
        return indent ++ "#pragma unroll\n" ++ indent ++ fmt("for (unsigned int {s}_pass = 0u; {s}_pass < {d}u; ++{s}_pass) {{ const unsigned int {s} = tid + {s}_pass * {d}u;", .{ name, name, bound / threads, name, name, name, threads }) ++ rest[end + 3 ..];
    }
    // `for (unsigned int t = sg; t < N; t += W) {`
    if (!std.mem.eql(u8, start, "sg")) return line;
    const step_prefix = " " ++ name ++ " += ";
    if (!std.mem.startsWith(u8, rest[semi2 + 1 ..], step_prefix)) return line;
    const step_at = semi2 + 1 + step_prefix.len;
    const close = std.mem.indexOfPos(u8, rest, step_at, ") {") orelse return line;
    const step = literalU(rest[step_at..close]) orelse return line;
    if (bound % step != 0) return line;
    const tail = rest[close + 3 ..];
    if (bound == step) return indent ++ "{ const unsigned int " ++ name ++ " = sg;" ++ tail;
    return indent ++ "#pragma unroll\n" ++ indent ++ fmt("for (unsigned int {s}_pass = 0u; {s}_pass < {d}u; ++{s}_pass) {{ const unsigned int {s} = sg + {s}_pass * {d}u;", .{ name, name, bound / step, name, name, name, step }) ++ tail;
}

/// Split-K merge `<name>_merge`: joins the stage records in split order.
pub fn renderMerge(comptime att: Attention, comptime lang: Lang) []const u8 {
    comptime {
        @setEvalBranchQuota(4_000_000);
        attention.validate(att) catch |e| @compileError("attention `" ++ att.name ++ "`: " ++ @errorName(e));
        if (att.split == null) @compileError("merge requires split-K");
        const d: Dialect = .{ .lang = lang };
        const X = Exprs(att, d);
        const u = d.uint();
        const E = X.lanes;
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
        const rec = "(((b * p.tq + i) * p.heads + h) * p.splits + s) * (" ++ X.D ++ " + 2u)";
        s = s ++ "    float big_m = " ++ d.negInf() ++ ";\n    for (" ++ u ++ " s = 0u; s < p.splits; ++s) big_m = " ++ d.fmax("big_m", "partials[" ++ rec ++ " + " ++ X.D ++ "]") ++ ";\n";
        s = s ++ fmt("    float big_l = 0.0f;\n    float o[{d}];\n    for ({s} t = 0u; t < {d}u; ++t) o[t] = 0.0f;\n", .{ E, u, E });
        s = s ++ "    for (" ++ u ++ " s = 0u; s < p.splits; ++s) {\n        const " ++ u ++ " base = " ++ rec ++ ";\n        const float ms = partials[base + " ++ X.D ++ "];\n";
        s = s ++ "        const float w = (isfinite(ms) && isfinite(big_m)) ? " ++ d.exp(att.softmax.exp, "ms - big_m") ++ " : 0.0f;\n";
        s = s ++ "        big_l = partials[base + " ++ X.D ++ " + 1u] * w + big_l;\n";
        s = s ++ fmt("        for ({s} t = 0u; t < {d}u; ++t) if (lane + 32u * t < {s}) o[t] = partials[base + lane + 32u * t] * w + o[t];\n    }}\n", .{ u, E, X.D });
        s = s ++ fmt("    for ({s} t = 0u; t < {d}u; ++t) if (lane + 32u * t < {s}) out[", .{ u, E, X.D }) ++ X.oIdx("i", "lane + 32u * t") ++ "] = " ++ X.store(X.finish("o[t]", "big_l")) ++ ";\n}\n";
        return s;
    }
}

/// Every kernel of a description: the stage, then the merge with split-K.
pub fn renderSource(comptime att: Attention, comptime lang: Lang) []const u8 {
    return comptime renderKernel(att, lang) ++ if (att.split != null) renderMerge(att, lang) else "";
}

/// One export per layout (and key order) of `att`: `<name>_token_major`,
/// `<name>_head_major` and, for head-major, `<name>_head_major_key_columns`.
/// Launchers pick the export where the original read a runtime layout flag.
pub fn renderLayouts(comptime att: Attention, comptime lang: Lang, comptime key_columns: bool) []const u8 {
    comptime {
        var s: []const u8 = renderSource(att.withLayout(.token_major, .rows), lang) ++ renderSource(att.withLayout(.head_major, .rows), lang);
        if (key_columns) s = s ++ renderSource(att.withLayout(.head_major, .columns), lang);
        return s;
    }
}

/// Row softmax over materialized scores (`attention.ScoreSoftmax`).
/// Buffers: probabilities (out), scores, [mask], then
/// `antfly_tile_score_softmax_params` (`attention.ScoreSoftmaxParams`).
pub fn renderScoreSoftmax(comptime sm: attention.ScoreSoftmax, comptime lang: Lang) []const u8 {
    comptime {
        @setEvalBranchQuota(4_000_000);
        attention.validateScoreSoftmax(sm) catch |e| @compileError("score softmax `" ++ sm.name ++ "`: " ++ @errorName(e));
        const d: Dialect = .{ .lang = lang };
        const u = d.uint();
        const T = sm.threads;
        // CUDA strides by the block's thread count as the original kernel did
        // (`blockDim.x`; the launch always uses `threads`). NVCC schedules
        // that loop better than one with a literal step.
        const stride = if (d.cu()) "blockDim.x" else fmt("{d}u", .{T});
        const W = T / 32;
        var s: []const u8 = d.pick("#include <metal_stdlib>\nusing namespace metal;\n", "#include <cuda_fp16.h>\n#include <cuda_bf16.h>\n");
        s = s ++ "#ifndef ANTFLY_TILE_SCORE_SOFTMAX_PARAMS\n#define ANTFLY_TILE_SCORE_SOFTMAX_PARAMS\nstruct antfly_tile_score_softmax_params {";
        for (@typeInfo(attention.ScoreSoftmaxParams).@"struct".field_names) |f| s = s ++ " " ++ u ++ " " ++ f ++ ";";
        s = s ++ " };\n#endif\n";
        var args: []const []const u8 = &.{};
        if (d.cu()) {
            args = args ++ .{ "float *__restrict__ probabilities", "const " ++ d.elemType(sm.input) ++ " *__restrict__ scores" };
            if (sm.key_padding) |m| args = args ++ .{"const " ++ d.maskType(m) ++ " *__restrict__ mask"};
            args = args ++ .{"const antfly_tile_score_softmax_params p"};
        } else {
            args = args ++ .{ "device float *probabilities [[buffer(0)]]", "device const " ++ d.elemType(sm.input) ++ " *scores [[buffer(1)]]" };
            if (sm.key_padding) |m| args = args ++ .{"device const " ++ d.maskType(m) ++ " *mask [[buffer(2)]]"};
            args = args ++ .{ fmt("constant antfly_tile_score_softmax_params &p [[buffer({d})]]", .{if (sm.key_padding != null) 3 else 2}), group_builtins };
        }
        s = s ++ (if (d.cu()) fmt("extern \"C\" __global__ void __launch_bounds__({d}) ", .{T}) else "kernel void ") ++ sm.name ++ "(\n    ";
        for (args, 0..) |a, n| s = s ++ (if (n == 0) "" else ",\n    ") ++ a;
        s = s ++ ") {\n" ++ (if (!d.cu() and sm.rn) "#pragma clang fp contract(off)\n" else "") ++ groupIds(d);
        s = s ++ "    const " ++ u ++ " row = tg.x, h = tg.y, b = tg.z;\n    if (row >= p.rows || h >= p.heads || b >= p.batch) return;\n";
        s = s ++ "    const " ++ d.pick("ulong", "size_t") ++ " base = ((" ++ d.pick("ulong", "size_t") ++ ")(b * p.heads + h) * p.rows + row) * p.width;\n";
        var valid: []const u8 = "true";
        if (sm.key_padding != null) valid = valid ++ (if (d.cu()) " && (!mask || mask[b * p.width + key] != 0)" else " && mask[b * p.width + key] != 0");
        if (sm.query_padding) valid = valid ++ (if (d.cu()) " && (!mask || mask[b * p.width + row] != 0)" else " && mask[b * p.width + row] != 0");
        if (sm.window) valid = valid ++ " && (p.window == 0u || (row > key ? row - key : key - row) <= p.window)";
        const load = d.load(sm.input, "scores[base + key]");
        const shared = d.pick("threadgroup float", "__shared__ float");
        if (W > 1) s = s ++ fmt("    {s} partial[{d}];\n    {s} total[1];\n", .{ shared, W, shared });
        const reduce = struct {
            fn f(comptime op: Op, comptime x: []const u8) []const u8 {
                const dd: Dialect = .{ .lang = lang };
                var r: []const u8 = warpReduce(dd, sm.shuffle, op, sm.rn, x, W == 1, "    ");
                if (W == 1) return r;
                const neutral = if (op == .sum) "0.0f" else dd.negInf();
                r = r ++ "    if (lane == 0u) partial[sg] = " ++ x ++ ";\n    " ++ dd.barrier() ++ "\n";
                r = r ++ fmt("    if (sg == 0u) {{\n        float y = lane < {d}u ? partial[lane] : {s};\n", .{ W, neutral }) ++ warpReduce(dd, .down, op, sm.rn, "y", false, "        ") ++ "        if (lane == 0u) total[0] = y;\n    }\n    " ++ dd.barrier() ++ "\n    " ++ x ++ " = total[0];\n    " ++ dd.barrier() ++ "\n";
                return r;
            }
        }.f;
        s = s ++ "    float maximum = " ++ d.negInf() ++ ";\n";
        s = s ++ fmt("    for ({s} key = tid; key < p.width; key += {s}) maximum = ", .{ u, stride }) ++ d.fmax("maximum", "(" ++ valid ++ ") ? " ++ load ++ " : " ++ d.negInf()) ++ ";\n";
        s = s ++ reduce(.maximum, "maximum");
        s = s ++ fmt("    float sum = 0.0f;\n    for ({s} key = tid; key < p.width; key += {s}) {{\n", .{ u, stride });
        s = s ++ "        const float value = (" ++ valid ++ ") ? " ++ d.exp(sm.exp, d.subtract(sm.rn, load, "maximum")) ++ " : 0.0f;\n";
        s = s ++ "        probabilities[base + key] = value;\n        sum = " ++ d.add(sm.rn, "sum", "value") ++ ";\n    }\n";
        s = s ++ reduce(.sum, "sum");
        s = s ++ fmt("    for ({s} key = tid; key < p.width; key += {s}) probabilities[base + key] = ", .{ u, stride }) ++ "sum > 0.0f ? " ++ d.div(sm.rn, "probabilities[base + key]", "sum") ++ " : 0.0f;\n}\n";
        return s;
    }
}

const gpu_header = @import("gpu.zig").license_header;

/// WGSL lowering of the `key_tile` schedule, the WebGPU attention kernels.
/// The bindings and params are the browser runtime's dispatch contract
/// (`web/webgpu-ops.js`):
///
/// - content attention (`position = .none`): q, k, v, a U32 key mask, out;
///   params q_len, kv_len, heads, kv_heads, head_dim, scale, causal, window,
///   has_mask. Token rows `[batch, len, heads * head_dim]`, run-time head
///   size (`head_dim = 0`, at most `max_head_dim`) and grouped heads
///   (`kv_group = 0`). The causal limit is offset by `kv_len - q_len`
///   (cached decode): `q_offset = kv_len - q_len`. `window` is the band
///   width: a key at distance `window` or more is masked, zero masks
///   nothing (the description's window is `window - 1`).
/// - shifted relative positions (`position = .shifted`): qc, qp, k, v, pos,
///   out; params t, heads, width, scale. A fixed head size, no mask.
///
/// Scores are `scale * dot` (`scale.apply = .score`); a masked score is the
/// lowest finite F32, skipped by the fold. Each thread keeps its columns'
/// accumulators in registers.
fn renderKeyTileWgsl(comptime att: Attention) []const u8 {
    comptime {
        @setEvalBranchQuota(1_000_000);
        if (att.schedule != .key_tile) @compileError("attention `" ++ att.name ++ "`: WGSL lowers the key-tile schedule only");
        const t = att.schedule.key_tile;
        if (att.scale.source != .param or att.scale.apply != .score) @compileError("WGSL attention: parameter scale on the score");
        if (att.storage.q != .f32 or att.storage.k != .f32 or att.storage.v != .f32 or att.storage.out != .f32) @compileError("WGSL attention: F32 buffers");
        const head = gpu_header ++ "// Generated by `zig build tile-kernel-codegen -- --write` from the tile attention description `" ++ att.name ++ "` (lib/tile/src/attention_gpu.zig). Do not edit.\n\n";
        return head ++ switch (att.position) {
            .none => wgslContent(att, t),
            .shifted => wgslShifted(att, t),
            .disentangled => @compileError("WGSL key-tile attention: disentangled positions are thread-per-key rows"),
        };
    }
}

fn wgslContent(comptime att: Attention, comptime t: attention.KeyTile) []const u8 {
    if (att.head_dim != 0 or att.kv_group != 0) @compileError("WGSL content attention: run-time head size and grouped heads");
    if (att.mask.causal != .runtime or !att.mask.window or att.mask.key_padding != .u32) @compileError("WGSL content attention: runtime causal limit, window and U32 key mask");
    return fmt(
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
    , .{ .name = att.name, .queries = t.queries, .keys = t.keys, .tile = t.queries * t.keys, .per = att.max_head_dim / t.keys });
}

fn wgslShifted(comptime att: Attention, comptime t: attention.KeyTile) []const u8 {
    if (att.head_dim == 0 or att.kv_group != 1) @compileError("WGSL relative attention: a fixed head size, no grouped heads");
    if (att.mask.causal != .none or att.mask.window or att.mask.key_padding != null) @compileError("WGSL relative attention: no mask");
    return fmt(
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
    , .{ .name = att.name, .queries = t.queries, .keys = t.keys, .tile = t.queries * t.keys, .d = att.head_dim, .per = att.head_dim / t.keys });
}

/// WGSL lowering of thread-per-key rows (`row_block` with `dot =
/// .thread_per_key`): one 256-thread workgroup per (head, batch, query) in
/// the browser runtime's dispatch contract (web/webgpu-ops.js), grid
/// (heads, batch, queries). Each thread scores whole keys with a serial
/// dot, the maximum and the denominator fold through a workgroup halving
/// tree, the probabilities are multiplied by `1 / max(sum, floor)`, and the
/// threads own output columns over every key. The position term and the key
/// codec select the score:
///
/// - `position = .disentangled`: DeBERTa's content, content-to-position and
///   position-to-content products, a U32 key mask; bindings Q, K, V, Q_r,
///   K_r, mask, out; params seq_len, num_heads, head_dim, scale.
/// - `key_codec = .polar4` / `.turbo3`: grouped cached attention over packed
///   keys and F32 values with the cached-decode causal limit; bindings Q,
///   packed K words, V, out; params q_len, kv_len, num_heads, num_kv_heads,
///   head_dim, scale.
fn renderThreadKeyWgsl(comptime att: Attention) []const u8 {
    comptime {
        @setEvalBranchQuota(1_000_000);
        const r = att.schedule.row_block;
        if (r.dot != .thread_per_key) @compileError("WGSL row attention: thread-per-key dots only");
        if (att.softmax.reduce != .tree or att.softmax.normalize != .probabilities or att.softmax.final != .reciprocal or att.softmax.floor != 1e-12 or att.softmax.max_init != .lowest)
            @compileError("WGSL row attention: a lowest-initialized halving tree and floored reciprocal probabilities");
        if (att.scale.source != .param or att.scale.apply != .score or att.head_dim != 0) @compileError("WGSL row attention: parameter scale on the score, run-time head size");
        const head = gpu_header ++ "// Generated by `zig build tile-kernel-codegen -- --write` from the tile attention description `" ++ att.name ++ "` (lib/tile/src/attention_gpu.zig). Do not edit.\n\n";
        const args = .{ .name = att.name, .wg = 32 * r.warps, .max = r.max_keys };
        if (att.position == .disentangled) {
            if (att.kv_group != 1 or att.mask.key_padding != .u32 or att.mask.causal != .none or att.key_codec != .none) @compileError("WGSL disentangled attention: U32 key mask, no grouped heads");
            return head ++ fmt(deberta_rows, args);
        }
        if (att.kv_group != 0 or att.mask.causal != .always or att.mask.key_padding != null) @compileError("WGSL packed-key attention: grouped heads and the cached causal limit");
        return head ++ switch (att.key_codec) {
            .polar4 => fmt(polar4_rows, args),
            .turbo3 => fmt(turbo3_rows, args),
            .none => @compileError("WGSL row attention: a packed key codec or disentangled positions"),
        };
    }
}

const deberta_rows =
    \\// DeBERTa disentangled self-attention.
    \\// out = softmax((Q*K^T + Q*K_r^T + Q_r*K^T) / sqrt(head_dim * 3) + mask) * V
    \\//
    \\// Input layout:
    \\//   Q/K/V:   [batch*seq_len, num_heads*head_dim]
    \\//   Q_r/K_r: [2*seq_len-1, num_heads*head_dim]
    \\//   mask:    [batch*seq_len] as u32 (0 = masked/pad, 1 = attend)
    \\//
    \\// For pair (qi, ki), rel_idx = qi - ki + seq_len - 1.
    \\//
    \\// Dispatch: (num_heads, batch, seq_len) workgroups.
    \\
    \\struct Params {{
    \\    seq_len: u32,
    \\    num_heads: u32,
    \\    head_dim: u32,
    \\    scale: f32,
    \\}};
    \\
    \\@group(0) @binding(0) var<storage, read> Q: array<f32>;
    \\@group(0) @binding(1) var<storage, read> K: array<f32>;
    \\@group(0) @binding(2) var<storage, read> V: array<f32>;
    \\@group(0) @binding(3) var<storage, read> Qr: array<f32>;
    \\@group(0) @binding(4) var<storage, read> Kr: array<f32>;
    \\@group(0) @binding(5) var<storage, read> mask: array<u32>;
    \\@group(0) @binding(6) var<storage, read_write> out: array<f32>;
    \\@group(0) @binding(7) var<uniform> params: Params;
    \\
    \\const WG: u32 = {[wg]d}u;
    \\const MAX_SEQ: u32 = {[max]d}u;
    \\
    \\var<workgroup> scores: array<f32, MAX_SEQ>;
    \\var<workgroup> reduce_buf: array<f32, WG>;
    \\
    \\@compute @workgroup_size(WG)
    \\fn {[name]s}(
    \\    @builtin(workgroup_id) wg_id: vec3<u32>,
    \\    @builtin(local_invocation_index) tid: u32,
    \\) {{
    \\    let h = wg_id.x;
    \\    let b = wg_id.y;
    \\    let qi = wg_id.z;
    \\
    \\    let S = params.seq_len;
    \\    let H = params.num_heads;
    \\    let D = params.head_dim;
    \\    let stride = H * D;
    \\    let rel_base = S - 1u;
    \\
    \\    let q_base = (b * S + qi) * stride + h * D;
    \\
    \\    var local_max: f32 = -3.402823466e+38;
    \\
    \\    for (var ki = tid; ki < S; ki += WG) {{
    \\        let rel_idx = qi + rel_base - ki;
    \\        let k_base = (b * S + ki) * stride + h * D;
    \\        let rel_base_off = rel_idx * stride + h * D;
    \\
    \\        var cc: f32 = 0.0;
    \\        var c2p: f32 = 0.0;
    \\        var p2c: f32 = 0.0;
    \\        for (var d: u32 = 0u; d < D; d++) {{
    \\            let qv = Q[q_base + d];
    \\            let kv = K[k_base + d];
    \\            cc += qv * kv;
    \\            c2p += qv * Kr[rel_base_off + d];
    \\            p2c += Qr[rel_base_off + d] * kv;
    \\        }}
    \\
    \\        var score = (cc + c2p + p2c) * params.scale;
    \\        if (mask[b * S + ki] == 0u) {{
    \\            score = -3.402823466e+38;
    \\        }}
    \\
    \\        scores[ki] = score;
    \\        local_max = max(local_max, score);
    \\    }}
    \\
    \\    reduce_buf[tid] = local_max;
    \\    workgroupBarrier();
    \\
    \\    for (var s = WG >> 1u; s > 0u; s >>= 1u) {{
    \\        if (tid < s) {{
    \\            reduce_buf[tid] = max(reduce_buf[tid], reduce_buf[tid + s]);
    \\        }}
    \\        workgroupBarrier();
    \\    }}
    \\    let row_max = reduce_buf[0];
    \\
    \\    var local_sum: f32 = 0.0;
    \\    for (var ki = tid; ki < S; ki += WG) {{
    \\        let e = exp(scores[ki] - row_max);
    \\        scores[ki] = e;
    \\        local_sum += e;
    \\    }}
    \\
    \\    reduce_buf[tid] = local_sum;
    \\    workgroupBarrier();
    \\
    \\    for (var s = WG >> 1u; s > 0u; s >>= 1u) {{
    \\        if (tid < s) {{
    \\            reduce_buf[tid] += reduce_buf[tid + s];
    \\        }}
    \\        workgroupBarrier();
    \\    }}
    \\    let inv_sum = 1.0 / max(reduce_buf[0], 1e-12);
    \\
    \\    for (var ki = tid; ki < S; ki += WG) {{
    \\        scores[ki] *= inv_sum;
    \\    }}
    \\    workgroupBarrier();
    \\
    \\    let out_base = (b * S + qi) * stride + h * D;
    \\    for (var d = tid; d < D; d += WG) {{
    \\        var acc: f32 = 0.0;
    \\        for (var vi: u32 = 0u; vi < S; vi++) {{
    \\            acc += scores[vi] * V[(b * S + vi) * stride + h * D + d];
    \\        }}
    \\        out[out_base + d] = acc;
    \\    }}
    \\}}
    \\
;

const polar4_rows =
    \\// Fused GQA cached attention with polar4-packed keys and f32 values.
    \\//
    \\// Q layout: [batch*q_len, num_heads*head_dim] f32
    \\// K layout: [batch*kv_len, (num_kv_heads*head_dim)/2] packed polar4 bytes
    \\// V layout: [batch*kv_len, num_kv_heads*head_dim] f32
    \\// Output: [batch*q_len, num_heads*head_dim] f32
    \\
    \\struct Params {{
    \\    q_len: u32,
    \\    kv_len: u32,
    \\    num_heads: u32,
    \\    num_kv_heads: u32,
    \\    head_dim: u32,
    \\    scale: f32,
    \\}};
    \\
    \\@group(0) @binding(0) var<storage, read> Q: array<f32>;
    \\@group(0) @binding(1) var<storage, read> K_polar4_words: array<u32>;
    \\@group(0) @binding(2) var<storage, read> V: array<f32>;
    \\@group(0) @binding(3) var<storage, read_write> out: array<f32>;
    \\@group(0) @binding(4) var<uniform> params: Params;
    \\
    \\const WG: u32 = {[wg]d}u;
    \\const MAX_KV: u32 = {[max]d}u;
    \\
    \\var<workgroup> scores: array<f32, MAX_KV>;
    \\var<workgroup> reduce_buf: array<f32, WG>;
    \\
    \\fn decode_polar4_code(code: u32) -> f32 {{
    \\    return f32(code & 0x0fu) / 7.5 - 1.0;
    \\}}
    \\
    \\fn load_polar4_byte(byte_index: u32) -> u32 {{
    \\    let word = K_polar4_words[byte_index >> 2u];
    \\    let shift = (byte_index & 3u) * 8u;
    \\    return (word >> shift) & 0xffu;
    \\}}
    \\
    \\fn load_polar4_value(byte_index: u32, high_nibble: bool) -> f32 {{
    \\    let packed_byte = load_polar4_byte(byte_index);
    \\    let code = select(packed_byte & 0x0fu, (packed_byte >> 4u) & 0x0fu, high_nibble);
    \\    return decode_polar4_code(code);
    \\}}
    \\
    \\@compute @workgroup_size(WG)
    \\fn {[name]s}(
    \\    @builtin(workgroup_id) wg_id: vec3<u32>,
    \\    @builtin(local_invocation_index) tid: u32,
    \\) {{
    \\    let h = wg_id.x;
    \\    let b = wg_id.y;
    \\    let qi = wg_id.z;
    \\
    \\    let Q_LEN = params.q_len;
    \\    let KV_LEN = params.kv_len;
    \\    let H_q = params.num_heads * params.head_dim;
    \\    let H_kv = params.num_kv_heads * params.head_dim;
    \\    let K_ROW_BYTES = H_kv >> 1u;
    \\    let D = params.head_dim;
    \\    let heads_per_group = params.num_heads / params.num_kv_heads;
    \\    let kv_h = h / heads_per_group;
    \\    let kv_head_off = kv_h * D;
    \\
    \\    let abs_pos = KV_LEN - Q_LEN + qi;
    \\    let q_base = (b * Q_LEN + qi) * H_q + h * D;
    \\
    \\    var local_max: f32 = -3.402823466e+38;
    \\
    \\    for (var ki = tid; ki < KV_LEN; ki += WG) {{
    \\        if (ki > abs_pos) {{
    \\            scores[ki] = -3.402823466e+38;
    \\            continue;
    \\        }}
    \\
    \\        var dot: f32 = 0.0;
    \\        let k_row_byte_base = (b * KV_LEN + ki) * K_ROW_BYTES;
    \\        for (var d: u32 = 0u; d < D; d++) {{
    \\            let value_index = kv_head_off + d;
    \\            let k_byte_index = k_row_byte_base + (value_index >> 1u);
    \\            let k_value = load_polar4_value(k_byte_index, (value_index & 1u) != 0u);
    \\            dot += Q[q_base + d] * k_value;
    \\        }}
    \\        dot *= params.scale;
    \\
    \\        scores[ki] = dot;
    \\        local_max = max(local_max, dot);
    \\    }}
    \\
    \\    reduce_buf[tid] = local_max;
    \\    workgroupBarrier();
    \\
    \\    for (var s = WG >> 1u; s > 0u; s >>= 1u) {{
    \\        if (tid < s) {{
    \\            reduce_buf[tid] = max(reduce_buf[tid], reduce_buf[tid + s]);
    \\        }}
    \\        workgroupBarrier();
    \\    }}
    \\    let row_max = reduce_buf[0];
    \\
    \\    var local_sum: f32 = 0.0;
    \\    for (var ki = tid; ki < KV_LEN; ki += WG) {{
    \\        let e = exp(scores[ki] - row_max);
    \\        scores[ki] = e;
    \\        local_sum += e;
    \\    }}
    \\
    \\    reduce_buf[tid] = local_sum;
    \\    workgroupBarrier();
    \\
    \\    for (var s = WG >> 1u; s > 0u; s >>= 1u) {{
    \\        if (tid < s) {{
    \\            reduce_buf[tid] += reduce_buf[tid + s];
    \\        }}
    \\        workgroupBarrier();
    \\    }}
    \\    let inv_sum = 1.0 / max(reduce_buf[0], 1e-12);
    \\
    \\    for (var ki = tid; ki < KV_LEN; ki += WG) {{
    \\        scores[ki] *= inv_sum;
    \\    }}
    \\    workgroupBarrier();
    \\
    \\    let out_base = (b * Q_LEN + qi) * H_q + h * D;
    \\    for (var d = tid; d < D; d += WG) {{
    \\        var acc: f32 = 0.0;
    \\        for (var vi: u32 = 0u; vi < KV_LEN; vi++) {{
    \\            acc += scores[vi] * V[(b * KV_LEN + vi) * H_kv + kv_head_off + d];
    \\        }}
    \\        out[out_base + d] = acc;
    \\    }}
    \\}}
    \\
;

const turbo3_rows =
    \\// Fused GQA cached attention with turbo3-packed keys and f32 values.
    \\//
    \\// Q layout: [batch*q_len, num_heads*head_dim] f32
    \\// K layout: [batch*kv_len, ceil(num_kv_heads*head_dim*3/8) + ceil(num_kv_heads*32/8)]
    \\// packed 3-bit codes followed by one 32-bit residual sketch per KV head.
    \\// V layout: [batch*kv_len, num_kv_heads*head_dim] f32
    \\// Output: [batch*q_len, num_heads*head_dim] f32
    \\
    \\struct Params {{
    \\    q_len: u32,
    \\    kv_len: u32,
    \\    num_heads: u32,
    \\    num_kv_heads: u32,
    \\    head_dim: u32,
    \\    scale: f32,
    \\}};
    \\
    \\@group(0) @binding(0) var<storage, read> Q: array<f32>;
    \\@group(0) @binding(1) var<storage, read> K_turbo3_words: array<u32>;
    \\@group(0) @binding(2) var<storage, read> V: array<f32>;
    \\@group(0) @binding(3) var<storage, read_write> out: array<f32>;
    \\@group(0) @binding(4) var<uniform> params: Params;
    \\
    \\const WG: u32 = {[wg]d}u;
    \\const MAX_KV: u32 = {[max]d}u;
    \\const TURBO3_RESIDUAL_BITS_PER_HEAD: u32 = 32u;
    \\const TURBO3_RESIDUAL_SCALE: f32 = 0.125;
    \\
    \\var<workgroup> scores: array<f32, MAX_KV>;
    \\var<workgroup> reduce_buf: array<f32, WG>;
    \\
    \\fn decode_turbo3_code(code: u32) -> f32 {{
    \\    return f32(code & 0x07u) / 3.5 - 1.0;
    \\}}
    \\
    \\fn load_turbo3_byte(byte_index: u32) -> u32 {{
    \\    let word = K_turbo3_words[byte_index >> 2u];
    \\    let shift = (byte_index & 3u) * 8u;
    \\    return (word >> shift) & 0xffu;
    \\}}
    \\
    \\fn load_turbo3_code(row_byte_base: u32, value_index: u32) -> u32 {{
    \\    let bit_offset = value_index * 3u;
    \\    let byte_index = row_byte_base + (bit_offset >> 3u);
    \\    let shift = bit_offset & 7u;
    \\    var bits = load_turbo3_byte(byte_index) >> shift;
    \\    if (shift > 5u) {{
    \\        bits |= load_turbo3_byte(byte_index + 1u) << (8u - shift);
    \\    }}
    \\    return bits & 0x07u;
    \\}}
    \\
    \\fn load_residual_sign(residual_byte_base: u32, kv_h: u32, projection: u32) -> f32 {{
    \\    let bit_index = kv_h * TURBO3_RESIDUAL_BITS_PER_HEAD + projection;
    \\    let bit = (load_turbo3_byte(residual_byte_base + (bit_index >> 3u)) >> (bit_index & 7u)) & 1u;
    \\    return select(-1.0, 1.0, bit != 0u);
    \\}}
    \\
    \\fn mul32_hi(a: u32, b: u32) -> u32 {{
    \\    let a_lo = a & 0xffffu;
    \\    let a_hi = a >> 16u;
    \\    let b_lo = b & 0xffffu;
    \\    let b_hi = b >> 16u;
    \\    let p0 = a_lo * b_lo;
    \\    let p1 = a_lo * b_hi;
    \\    let p2 = a_hi * b_lo;
    \\    let p3 = a_hi * b_hi;
    \\    let carry = ((p0 >> 16u) + (p1 & 0xffffu) + (p2 & 0xffffu)) >> 16u;
    \\    return p3 + (p1 >> 16u) + (p2 >> 16u) + carry;
    \\}}
    \\
    \\fn mul_u64_const(x: vec2<u32>, c_lo: u32, c_hi: u32) -> vec2<u32> {{
    \\    let lo = x.x * c_lo;
    \\    let hi = mul32_hi(x.x, c_lo) + x.x * c_hi + x.y * c_lo;
    \\    return vec2<u32>(lo, hi);
    \\}}
    \\
    \\fn shr_u64(x: vec2<u32>, n: u32) -> vec2<u32> {{
    \\    if (n == 0u) {{
    \\        return x;
    \\    }}
    \\    if (n < 32u) {{
    \\        return vec2<u32>((x.x >> n) | (x.y << (32u - n)), x.y >> n);
    \\    }}
    \\    if (n == 32u) {{
    \\        return vec2<u32>(x.y, 0u);
    \\    }}
    \\    return vec2<u32>(x.y >> (n - 32u), 0u);
    \\}}
    \\
    \\fn xor_u64(a: vec2<u32>, b: vec2<u32>) -> vec2<u32> {{
    \\    return vec2<u32>(a.x ^ b.x, a.y ^ b.y);
    \\}}
    \\
    \\fn random_sign(head: u32, projection: u32, dim: u32) -> f32 {{
    \\    var x = mul_u64_const(vec2<u32>(head + 1u, 0u), 0x7f4a7c15u, 0x9e3779b9u);
    \\    x = xor_u64(x, mul_u64_const(vec2<u32>(projection + 1u, 0u), 0x1ce4e5b9u, 0xbf58476du));
    \\    x = xor_u64(x, mul_u64_const(vec2<u32>(dim + 1u, 0u), 0x133111ebu, 0x94d049bbu));
    \\    x = xor_u64(x, shr_u64(x, 30u));
    \\    x = mul_u64_const(x, 0x1ce4e5b9u, 0xbf58476du);
    \\    x = xor_u64(x, shr_u64(x, 27u));
    \\    x = mul_u64_const(x, 0x133111ebu, 0x94d049bbu);
    \\    x = xor_u64(x, shr_u64(x, 31u));
    \\    return select(-1.0, 1.0, (x.x & 1u) == 0u);
    \\}}
    \\
    \\@compute @workgroup_size(WG)
    \\fn {[name]s}(
    \\    @builtin(workgroup_id) wg_id: vec3<u32>,
    \\    @builtin(local_invocation_index) tid: u32,
    \\) {{
    \\    let h = wg_id.x;
    \\    let b = wg_id.y;
    \\    let qi = wg_id.z;
    \\
    \\    let Q_LEN = params.q_len;
    \\    let KV_LEN = params.kv_len;
    \\    let H_q = params.num_heads * params.head_dim;
    \\    let H_kv = params.num_kv_heads * params.head_dim;
    \\    let BASE_K_ROW_BYTES = (H_kv * 3u + 7u) >> 3u;
    \\    let RESIDUAL_K_ROW_BYTES = (params.num_kv_heads * TURBO3_RESIDUAL_BITS_PER_HEAD + 7u) >> 3u;
    \\    let K_ROW_BYTES = BASE_K_ROW_BYTES + RESIDUAL_K_ROW_BYTES;
    \\    let D = params.head_dim;
    \\    let heads_per_group = params.num_heads / params.num_kv_heads;
    \\    let kv_h = h / heads_per_group;
    \\    let kv_head_off = kv_h * D;
    \\
    \\    let abs_pos = KV_LEN - Q_LEN + qi;
    \\    let q_base = (b * Q_LEN + qi) * H_q + h * D;
    \\
    \\    var projected_query: array<f32, 32>;
    \\    for (var projection: u32 = 0u; projection < TURBO3_RESIDUAL_BITS_PER_HEAD; projection++) {{
    \\        var projection_acc: f32 = 0.0;
    \\        for (var d: u32 = 0u; d < D; d++) {{
    \\            projection_acc += random_sign(kv_h, projection, d) * Q[q_base + d];
    \\        }}
    \\        projected_query[projection] = projection_acc;
    \\    }}
    \\
    \\    var local_max: f32 = -3.402823466e+38;
    \\
    \\    for (var ki = tid; ki < KV_LEN; ki += WG) {{
    \\        if (ki > abs_pos) {{
    \\            scores[ki] = -3.402823466e+38;
    \\            continue;
    \\        }}
    \\
    \\        let k_row_byte_base = (b * KV_LEN + ki) * K_ROW_BYTES;
    \\        let residual_byte_base = k_row_byte_base + BASE_K_ROW_BYTES;
    \\        var base_dot: f32 = 0.0;
    \\        for (var d: u32 = 0u; d < D; d++) {{
    \\            let value_index = kv_head_off + d;
    \\            let k_value = decode_turbo3_code(load_turbo3_code(k_row_byte_base, value_index));
    \\            base_dot += Q[q_base + d] * k_value;
    \\        }}
    \\
    \\        var residual_dot: f32 = 0.0;
    \\        for (var projection: u32 = 0u; projection < TURBO3_RESIDUAL_BITS_PER_HEAD; projection++) {{
    \\            residual_dot += load_residual_sign(residual_byte_base, kv_h, projection) * projected_query[projection];
    \\        }}
    \\        residual_dot /= f32(TURBO3_RESIDUAL_BITS_PER_HEAD);
    \\
    \\        var dot = base_dot + TURBO3_RESIDUAL_SCALE * residual_dot;
    \\        dot *= params.scale;
    \\
    \\        scores[ki] = dot;
    \\        local_max = max(local_max, dot);
    \\    }}
    \\
    \\    reduce_buf[tid] = local_max;
    \\    workgroupBarrier();
    \\
    \\    for (var s = WG >> 1u; s > 0u; s >>= 1u) {{
    \\        if (tid < s) {{
    \\            reduce_buf[tid] = max(reduce_buf[tid], reduce_buf[tid + s]);
    \\        }}
    \\        workgroupBarrier();
    \\    }}
    \\    let row_max = reduce_buf[0];
    \\
    \\    var local_sum: f32 = 0.0;
    \\    for (var ki = tid; ki < KV_LEN; ki += WG) {{
    \\        let e = exp(scores[ki] - row_max);
    \\        scores[ki] = e;
    \\        local_sum += e;
    \\    }}
    \\
    \\    reduce_buf[tid] = local_sum;
    \\    workgroupBarrier();
    \\
    \\    for (var s = WG >> 1u; s > 0u; s >>= 1u) {{
    \\        if (tid < s) {{
    \\            reduce_buf[tid] += reduce_buf[tid + s];
    \\        }}
    \\        workgroupBarrier();
    \\    }}
    \\    let inv_sum = 1.0 / max(reduce_buf[0], 1e-12);
    \\
    \\    for (var ki = tid; ki < KV_LEN; ki += WG) {{
    \\        scores[ki] *= inv_sum;
    \\    }}
    \\    workgroupBarrier();
    \\
    \\    let out_base = (b * Q_LEN + qi) * H_q + h * D;
    \\    for (var d = tid; d < D; d += WG) {{
    \\        var acc: f32 = 0.0;
    \\        for (var vi: u32 = 0u; vi < KV_LEN; vi++) {{
    \\            acc += scores[vi] * V[(b * KV_LEN + vi) * H_kv + kv_head_off + d];
    \\        }}
    \\        out[out_base + d] = acc;
    \\    }}
    \\}}
    \\
;

/// Metal simdgroup-matrix flash rows (`MatrixAccumulate.simd_rows`): one
/// threadgroup per `query_rows = 8 * warps` queries of one head. Each
/// simdgroup stages its 8 query rows (scaled, at the F16 operand rounding)
/// and loads them as `head_dim / 8` F16 fragments. Per key tile of
/// `key_cols`: every thread stages K and V as F16; each simdgroup forms its
/// 8 x `key_cols` scores with simdgroup MMAs against transposed K fragments
/// and stores them to its scratch; four lanes per row take the tile maximum
/// and the F32 probabilities `exp(s - m)` (F16 for P*V), fold the running
/// denominator, and write the correction on an 8 x 8 diagonal; the output
/// fragments are rescaled by that diagonal and accumulate P*V. The output
/// leaves through the scratch as `acc * (1 / denominator)`.
fn renderMatrixSimdRows(comptime att: Attention, comptime d: Dialect) []const u8 {
    if (d.cu()) @compileError("the simd-row matrix schedule is Metal only");
    const X = Exprs(att, d);
    const m = att.schedule.matrix_tile;
    const W: u32 = m.warps;
    const N: u32 = m.key_cols;
    const D: u32 = att.head_dim;
    const R: u32 = m.query_rows;
    // Simdgroups per 8-row tile; each owns key and output columns c, c + G, ...
    const G = 8 * W / R;
    const KP = D + 8;
    const T = 32 * W;
    // Lanes per row, keys per lane, rows per simdgroup and row-tile scratch pitch.
    const LPR = 4 * G;
    const C = N / LPR;
    const RS = 8 / G;
    const SP: u32 = @max(N, D);
    const OC = (D / 8 + G - 1) / G;
    const bar = if (G == 1) "simdgroup_barrier(mem_flags::mem_threadgroup);" else "threadgroup_barrier(mem_flags::mem_threadgroup);";
    const ex = struct {
        fn f(comptime x: []const u8) []const u8 {
            return Dialect.exp(.{ .lang = .metal }, att.softmax.exp, x);
        }
    }.f;
    var s = signature(att, d, att.name, T, .out, false, group_builtins);
    s = s ++ fmt("    threadgroup half ks[{d}], vs[{d}], probs[{d}];\n    threadgroup float scratch[{d}], diag[{d}];\n", .{ N * KP, N * KP, R * N, R * SP, (R / 8) * 64 });
    s = s ++ "    const uint h = tg.y;\n    const uint b = tg.z;\n    if (h >= p.heads || b >= p.batch) return;\n" ++ X.prologue();
    // A threadgroup past its segment's rows (ragged batches launch for the
    // longest) has nothing to do.
    s = s ++ fmt("    if (tg.x * {d}u >= q_len) return;\n", .{R});
    s = s ++ fmt("    const uint rt = sg / {d}u, cg = sg % {d}u;\n    const uint row0 = tg.x * {d}u + rt * 8u;\n", .{ G, G, R });
    s = s ++ fmt("    threadgroup float *ss = scratch + rt * {d}u;\n    threadgroup half *ps = probs + rt * {d}u;\n    threadgroup float *dg = diag + rt * 64u;\n    threadgroup half *qq = (threadgroup half *)ss;\n", .{ 8 * SP, 8 * N });
    // Width 4 stages four head columns per access: packed loads, half4 stores.
    const VW: u32 = m.vector;
    const pk = struct {
        fn f(comptime e: attention.Element, comptime buf: []const u8, comptime at: []const u8) []const u8 {
            return "float4(*(device const packed_" ++ Dialect.elemType(.{ .lang = .metal }, e) ++ "4 *)(" ++ buf ++ " + " ++ at ++ "))";
        }
    }.f;
    if (VW == 4) {
        s = s ++ fmt("    for (uint x = cg * 32u + lane; x < {d}u; x += {d}u) {{\n        const uint r = x / {d}u, c = (x % {d}u) * 4u, i = row0 + r;\n", .{ 2 * D, 32 * G, D / 4, D / 4 });
        s = s ++ fmt("        *(threadgroup half4 *)(qq + r * {d}u + c) = half4(i < q_len ? ", .{KP}) ++ pk(att.storage.q, "q", X.qIdx("i", "c")) ++ " * " ++ X.scale() ++ " : float4(0.0f));\n    }\n";
    } else {
        const q_load = d.load(att.storage.q, "q[" ++ X.qIdx("i", "c") ++ "]");
        s = s ++ fmt("    for (uint x = cg * 32u + lane; x < {d}u; x += {d}u) {{\n        const uint r = x / {d}u, c = x % {d}u, i = row0 + r;\n", .{ 8 * D, 32 * G, D, D });
        s = s ++ fmt("        qq[r * {d}u + c] = half(i < q_len ? ", .{KP}) ++ q_load ++ " * " ++ X.scale() ++ " : 0.0f);\n    }\n";
    }
    s = s ++ fmt("    for (uint x = cg * 32u + lane; x < 64u; x += {d}u) dg[x] = 0.0f;\n    {s}\n", .{ 32 * G, bar });
    s = s ++ fmt("    simdgroup_half8x8 qf[{d}];\n    for (uint e = 0u; e < {d}u; ++e) simdgroup_load(qf[e], qq + e * 8u, {d});\n", .{ D / 8, D / 8, KP });
    s = s ++ fmt("    simdgroup_float8x8 o[{d}];\n    for (uint c = 0u; c < {d}u; ++c) o[c] = make_filled_simdgroup_matrix<float, 8, 8>(0.0f);\n", .{ OC, OC });
    s = s ++ fmt("    const uint row = cg * {d}u + lane / {d}u, part = lane % {d}u;\n    float m = -INFINITY, l = 0.0f;\n", .{ RS, LPR, LPR });
    s = s ++ fmt("    for (uint k0 = 0u; k0 < k_len; k0 += {d}u) {{\n        threadgroup_barrier(mem_flags::mem_threadgroup);\n", .{N});
    if (VW == 4) {
        s = s ++ fmt("        for (uint x = tid; x < {d}u; x += {d}u) {{\n            const uint n = x / {d}u, c = (x % {d}u) * 4u, key = k0 + n;\n", .{ N * D / 4, T, D / 4, D / 4 });
        s = s ++ fmt("            *(threadgroup half4 *)(ks + n * {d}u + c) = half4(key < k_len ? ", .{KP}) ++ pk(att.storage.k, "k", X.kIdx("key", "c")) ++ " : float4(0.0f));\n";
        s = s ++ fmt("            *(threadgroup half4 *)(vs + n * {d}u + c) = half4(key < k_len ? ", .{KP}) ++ pk(att.storage.v, "v", X.vIdx("key", "c")) ++ " : float4(0.0f));\n        }\n        threadgroup_barrier(mem_flags::mem_threadgroup);\n";
    } else {
        s = s ++ fmt("        for (uint x = tid; x < {d}u; x += {d}u) {{\n            const uint n = x / {d}u, c = x % {d}u, key = k0 + n;\n", .{ N * D, T, D, D });
        s = s ++ fmt("            ks[n * {d}u + c] = half(key < k_len ? ", .{KP}) ++ d.load(att.storage.k, "k[" ++ X.kIdx("key", "c") ++ "]") ++ " : 0.0f);\n";
        s = s ++ fmt("            vs[n * {d}u + c] = half(key < k_len ? ", .{KP}) ++ d.load(att.storage.v, "v[" ++ X.vIdx("key", "c") ++ "]") ++ " : 0.0f);\n        }\n        threadgroup_barrier(mem_flags::mem_threadgroup);\n";
    }
    s = s ++ fmt("        for (uint j = cg; j < {d}u; j += {d}u) {{\n            simdgroup_float8x8 sc = make_filled_simdgroup_matrix<float, 8, 8>(0.0f);\n            for (uint e = 0u; e < {d}u; ++e) {{\n", .{ N / 8, G, D / 8 });
    s = s ++ fmt("                simdgroup_half8x8 kt;\n                simdgroup_load(kt, ks + j * {d}u + e * 8u, {d}, ulong2(0, 0), true);\n                simdgroup_multiply_accumulate(sc, qf[e], kt, sc);\n            }}\n", .{ 8 * KP, KP });
    s = s ++ fmt("            simdgroup_store(sc, ss + j * 8u, {d});\n        }}\n        {s}\n", .{ SP, bar });
    s = s ++ fmt("        float sv[{d}];\n        float mx = -INFINITY;\n        for (uint c = 0u; c < {d}u; ++c) {{\n            const uint n = part * {d}u + c;\n", .{ C, C, C });
    s = s ++ fmt("            sv[c] = k0 + n < k_len ? ss[row * {d}u + n] : -INFINITY;\n            mx = max(mx, sv[c]);\n        }}\n", .{SP});
    inline for (0..std.math.log2_int(u32, LPR)) |bit| s = s ++ fmt("        mx = max(mx, simd_shuffle_xor(mx, {d}u));\n", .{@as(u32, 1) << @intCast(bit)});
    s = s ++ "        const float m_new = max(m, mx);\n        const float corr = isfinite(m) ? " ++ ex("m - m_new") ++ " : 0.0f;\n        float sum = 0.0f;\n";
    s = s ++ fmt("        for (uint c = 0u; c < {d}u; ++c) {{\n            const float pr = isfinite(m_new) ? ", .{C}) ++ ex("sv[c] - m_new") ++ fmt(" : 0.0f;\n            ps[row * {d}u + part * {d}u + c] = half(pr);\n            sum += pr;\n        }}\n", .{ N, C });
    inline for (0..std.math.log2_int(u32, LPR)) |bit| s = s ++ fmt("        sum += simd_shuffle_xor(sum, {d}u);\n", .{@as(u32, 1) << @intCast(bit)});
    s = s ++ "        l = l * corr + sum;\n        m = m_new;\n";
    s = s ++ fmt("        if (part == 0u) dg[row * 8u + row] = corr;\n        {s}\n", .{bar});
    s = s ++ fmt("        simdgroup_float8x8 dm;\n        simdgroup_load(dm, dg, 8);\n        for (uint c = 0u; c < {d}u; ++c) if (cg + c * {d}u < {d}u) simdgroup_multiply(o[c], dm, o[c]);\n", .{ OC, G, D / 8 });
    s = s ++ fmt("        for (uint j = 0u; j < {d}u; ++j) {{\n            simdgroup_half8x8 pf;\n            simdgroup_load(pf, ps + j * 8u, {d});\n            for (uint c = 0u; c < {d}u; ++c) {{\n                const uint col = cg + c * {d}u;\n                if (col >= {d}u) break;\n", .{ N / 8, N, OC, G, D / 8 });
    s = s ++ fmt("                simdgroup_half8x8 vf;\n                simdgroup_load(vf, vs + j * {d}u + col * 8u, {d});\n                simdgroup_multiply_accumulate(o[c], pf, vf, o[c]);\n            }}\n        }}\n    }}\n", .{ 8 * KP, KP });
    // Every simdgroup of the tile read its scores before the softmax barrier,
    // so the output may overwrite the score scratch without another one.
    s = s ++ fmt("    for (uint c = 0u; c < {d}u; ++c) if (cg + c * {d}u < {d}u) simdgroup_store(o[c], ss + (cg + c * {d}u) * 8u, {d});\n    {s}\n", .{ OC, G, D / 8, G, SP, bar });
    s = s ++ "    const float inv = l > 0.0f ? 1.0f / l : 0.0f;\n    const uint i = row0 + row;\n";
    s = s ++ fmt("    if (i < q_len) for (uint c = part; c < {d}u; c += {d}u) out[", .{ D, LPR }) ++ X.oIdx("i", "c") ++ "] = " ++ X.store(fmt("ss[row * {d}u + c] * inv", .{SP})) ++ ";\n";
    return s ++ "}\n";
}
