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

//! Extended attention descriptions: CPU lowering against the independent F64
//! oracle across layouts, masks, bias, rounding points, schedules and
//! split-K; validation; launch contracts; and the CUDA/Metal renderers.

const std = @import("std");
pub const attention = @import("attention.zig");
pub const gpu = @import("attention_gpu.zig");
const Attention = attention.Attention;

const Case = struct {
    batch: usize = 2,
    tq: usize = 37,
    tk: usize = 37,
    heads: usize = 4,
    causal: bool = false,
    q_offset: usize = 0,
    window: usize = 0,
    relative_max: usize = 0,
    /// Padded tokens per batch (masked at the end of each row).
    padded: usize = 0,
    /// Ragged batch lengths (the longest is tq = tk).
    lengths: ?[]const u32 = null,
    segment_every: usize = 0,
    scale: f32 = 0.17,
};

fn fill(rng: std.Random, x: []f32, comptime e: attention.Element) void {
    for (x) |*v| v.* = attention.roundTo(e, rng.float(f32) * 2 - 1);
}

/// Runs `att` through `runScalar` and the F64 reference on random data and
/// returns the largest absolute difference.
fn compare(comptime att: Attention, c: Case) !f32 {
    const alloc = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x5eed ^ att.head_dim ^ c.tq);
    const rng = prng.random();
    const d = att.head_dim;
    const kv_heads = c.heads / att.kv_group;
    const q_rows = c.batch * c.tq;
    const k_rows = c.batch * c.tk;
    const q = try alloc.alloc(f32, q_rows * c.heads * d);
    defer alloc.free(q);
    const k = try alloc.alloc(f32, k_rows * kv_heads * d);
    defer alloc.free(k);
    const v = try alloc.alloc(f32, k_rows * kv_heads * d);
    defer alloc.free(v);
    fill(rng, q, att.storage.q);
    fill(rng, k, att.storage.k);
    fill(rng, v, att.storage.v);
    const got = try alloc.alloc(f32, q.len);
    defer alloc.free(got);
    const want = try alloc.alloc(f32, q.len);
    defer alloc.free(want);
    @memset(got, 0);
    @memset(want, 0);

    const mask = try alloc.alloc(i64, k_rows);
    defer alloc.free(mask);
    for (0..c.batch) |b| for (0..c.tk) |j| {
        mask[b * c.tk + j] = if (j + c.padded * (b + 1) >= c.tk) 0 else 1;
    };
    const segments = try alloc.alloc(u32, @max(q_rows, k_rows));
    defer alloc.free(segments);
    for (segments, 0..) |*s, n| s.* = if (c.segment_every == 0) 0 else @intCast((n % c.tk) / c.segment_every);

    var starts: [9]u32 = undefined;
    if (c.lengths) |ls| {
        starts[0] = 0;
        for (ls, 0..) |l, b| starts[b + 1] = starts[b] + l;
    }

    const bias_len = switch (att.bias) {
        .none => 0,
        .additive => c.batch * c.heads * c.tq * c.tk,
        .relative => c.heads * (2 * c.relative_max + 1),
    };
    const bias = try alloc.alloc(f32, @max(bias_len, 1));
    defer alloc.free(bias);
    fill(rng, bias, .f32);

    const ld_q = c.heads * d;
    const ld_kv = kv_heads * d;
    var args: attention.Args = .{
        .q = q,
        .k = k,
        .v = v,
        .out = got,
        .tq = c.tq,
        .tk = c.tk,
        .heads = c.heads,
        .ld_q = ld_q,
        .ld_k = ld_kv,
        .ld_v = ld_kv,
        .ld_o = ld_q,
        .scale = c.scale,
        .causal = c.causal,
        .q_offset = c.q_offset,
        .batch = c.batch,
        .key_mask = if (att.mask.key_padding != null) mask else null,
        .segments = if (att.mask.segments) segments else null,
        .seq_starts = if (c.lengths != null) starts[0 .. c.batch + 1] else null,
        .bias = if (att.bias != .none) bias else null,
        .bias_strides = .{ c.heads * c.tq * c.tk, c.tq * c.tk, c.tk, 1 },
        .relative_max = c.relative_max,
        .window = c.window,
    };
    attention.runScalar(att, args);
    args.out = want;
    try attention.reference(att, args);
    var worst: f32 = 0;
    for (got, want) |a, b| {
        if (!std.math.isFinite(a)) return error.NonFinite;
        worst = @max(worst, @abs(a - b));
    }
    return worst;
}

fn expectClose(comptime att: Attention, c: Case, tolerance: f32) !void {
    const worst = try compare(att, c);
    if (worst > tolerance) {
        std.debug.print("attention `{s}`: max error {e} above {e}\n", .{ att.name, worst, tolerance });
        return error.TestExpectedApproxEq;
    }
}

const f32_tolerance = 2e-5;
const f16_tolerance = 4e-3;

test "extended attention schedules match the F64 oracle in F32" {
    const schedules = [_]attention.Schedule{ .warp_per_query, .{ .thread_per_output = .{} }, .{ .row_block = .{} } };
    inline for (schedules, 0..) |schedule, n| {
        const base: Attention = .{ .name = std.fmt.comptimePrint("s{d}", .{n}), .head_dim = 64, .schedule = schedule, .scale = .{ .apply = .score }, .softmax = .{} };
        try expectClose(base, .{}, f32_tolerance);
        // Grouped query heads, causal with an offset, key padding.
        const masked = comptime blk: {
            var x = base;
            x.kv_group = 2;
            x.mask.key_padding = .i64;
            break :blk x;
        };
        try expectClose(masked, .{ .causal = true, .q_offset = 3, .tk = 40, .padded = 5 }, f32_tolerance);
        // Head-major with transposed keys and an additive bias.
        const head_major = comptime blk: {
            var x = base;
            x.layout = .head_major;
            x.key_order = .columns;
            x.bias = .additive;
            break :blk x;
        };
        try expectClose(head_major, .{}, f32_tolerance);
        // Ragged batches, segments and a window with relative bias.
        const ragged = comptime blk: {
            var x = base;
            x.mask = .{ .causal = .none, .ragged = true, .segments = true, .window = true };
            x.bias = .relative;
            break :blk x;
        };
        try expectClose(ragged, .{ .batch = 3, .tq = 33, .tk = 33, .lengths = &.{ 33, 20, 7 }, .segment_every = 9, .window = 6, .relative_max = 4 }, f32_tolerance);
    }
}

test "extended attention arithmetic contracts stay within F32 rounding" {
    const contracts = [_]Attention{
        .{ .name = "rn", .head_dim = 64, .schedule = .{ .row_block = .{ .warps = 8 } }, .dot = .{ .accumulate = .separate_rn, .shuffle = .down }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score_rn }, .softmax = .{ .reduce = .tree, .tree_threads = 128, .rn = true, .max_init = .lowest } },
        .{ .name = "serial", .head_dim = 32, .schedule = .{ .row_block = .{} }, .scale = .{ .source = .rsqrt_head_dim, .apply = .score_rn }, .softmax = .{ .reduce = .serial, .normalize = .probabilities, .max_init = .lowest } },
        .{ .name = "fast", .head_dim = 128, .schedule = .{ .row_block = .{} }, .dot = .{ .accumulate = .fma }, .softmax = .{ .exp = .fast, .finite_guard = true, .combine = .pairwise } },
        .{ .name = "recip", .head_dim = 64, .softmax = .{ .final = .reciprocal, .combine = .serial } },
    };
    inline for (contracts) |att| try expectClose(att, .{}, f32_tolerance);
}

test "extended attention rounding points bound the error by their precision" {
    const tile: attention.MatrixTile = .{ .query_rows = 32, .key_cols = 64, .warps = 8 };
    const f16_matrix: Attention = .{ .name = "mma", .head_dim = 64, .schedule = .{ .matrix_tile = tile }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score }, .softmax = .{ .exp = .fast, .finite_guard = true }, .mask = .{ .causal = .none, .key_padding = .i64, .window = true } };
    try expectClose(f16_matrix, .{ .tq = 100, .tk = 100, .padded = 9, .window = 30 }, f16_tolerance);
    // The F16 rounding is visible: the same schedule in F32 is far closer.
    const err16 = try compare(f16_matrix, .{ .tq = 100, .tk = 100 });
    const row = Attention{ .name = "row", .head_dim = 64, .schedule = .{ .row_block = .{} }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score }, .softmax = .{} };
    const err32 = try compare(row, .{ .tq = 100, .tk = 100 });
    try std.testing.expect(err16 > 8 * err32);
    // Probability-only rounding, BF16 storage of every buffer.
    const bf16: Attention = .{ .name = "bf16", .head_dim = 64, .schedule = .{ .row_block = .{} }, .storage = .{ .q = .bf16, .k = .bf16, .v = .bf16, .out = .bf16, .probabilities = .bf16 }, .softmax = .{} };
    try expectClose(bf16, .{}, 2e-2);
    // Registers matrix variant and query pre-scaling at the F16 operand.
    const registers: Attention = .{ .name = "reg", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 64, .warps = 8, .accumulate = .registers } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .scale = .{ .apply = .query }, .softmax = .{ .exp = .fast, .finite_guard = true } };
    try expectClose(registers, .{ .tq = 130, .tk = 130 }, f16_tolerance);
}

test "split-K partials merge in split order to the unsplit result" {
    inline for ([_]attention.Schedule{ .warp_per_query, .{ .row_block = .{} } }, 0..) |schedule, n| {
        const whole: Attention = .{ .name = std.fmt.comptimePrint("whole{d}", .{n}), .head_dim = 64, .schedule = schedule, .softmax = .{}, .mask = .{ .key_padding = .u8 } };
        const split = comptime blk: {
            var x = whole;
            x.split = .{ .keys = 16 };
            break :blk x;
        };
        try expectClose(split, .{ .tk = 70, .padded = 20, .causal = true, .q_offset = 33 }, f32_tolerance);
        // A split with no visible key contributes nothing.
        try expectClose(split, .{ .tq = 5, .tk = 70, .causal = true }, f32_tolerance);
    }
}

test "fully masked queries write zero" {
    const att: Attention = .{ .name = "qp", .head_dim = 32, .schedule = .{ .row_block = .{} }, .softmax = .{ .finite_guard = true }, .mask = .{ .causal = .none, .key_padding = .i64, .query_padding = true } };
    try expectClose(att, .{ .padded = 10 }, f32_tolerance);
}

test "original descriptions keep the original lowering" {
    const original: Attention = .{ .name = "o", .head_dim = 64, .kv_group = 2, .queries_per_block = 8 };
    try std.testing.expect(original.isOriginal());
    const extended = comptime blk: {
        var x = original;
        x.mask.window = true;
        break :blk x;
    };
    try std.testing.expect(!extended.isOriginal());
    try expectClose(original, .{ .batch = 1, .causal = true }, f32_tolerance);
}

test "validation rejects descriptions renderers cannot honor" {
    const V = attention.validate;
    try std.testing.expectError(error.LaneHeadDim, V(.{ .name = "x", .head_dim = 48, .schedule = .{ .row_block = .{} } }));
    try std.testing.expectError(error.MatrixOperand, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .matrix_tile = .{} }, .softmax = .{ .finite_guard = true } }));
    try std.testing.expectError(error.MatrixProbabilities, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .matrix_tile = .{} }, .storage = .{ .operand = .f16 }, .softmax = .{ .finite_guard = true } }));
    try std.testing.expectError(error.MatrixMaxInit, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .matrix_tile = .{} }, .storage = .{ .operand = .f16, .probabilities = .f16 } }));
    try std.testing.expectError(error.SplitNormalize, V(.{ .name = "x", .head_dim = 64, .split = .{ .keys = 64 }, .softmax = .{ .normalize = .probabilities } }));
    try std.testing.expectError(error.ThreadSplit, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .thread_per_output = .{} }, .split = .{ .keys = 64 } }));
    try std.testing.expectError(error.RaggedLayout, V(.{ .name = "x", .head_dim = 64, .layout = .head_major, .mask = .{ .ragged = true } }));
    try std.testing.expectError(error.KeyColumnsLayout, V(.{ .name = "x", .head_dim = 64, .key_order = .columns }));
    try std.testing.expectError(error.QueryPaddingWithoutMask, V(.{ .name = "x", .head_dim = 64, .mask = .{ .query_padding = true } }));
    try std.testing.expectError(error.TreeThreads, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .row_block = .{} }, .softmax = .{ .reduce = .tree, .tree_threads = 96 } }));
    try std.testing.expectError(error.RegistersShape, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 64, .warps = 4, .accumulate = .registers } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .softmax = .{ .finite_guard = true } }));
}

test "launch contracts cover tails, splits, windows and matrix shared memory" {
    const p: attention.Params = .{ .batch = 2, .tq = 37, .tk = 300, .heads = 6, .splits = 1 };
    const warp = attention.launch(.{ .name = "w", .head_dim = 64 }, p);
    try std.testing.expectEqual([3]u32{ 10, 6, 2 }, warp.grid);
    try std.testing.expectEqual(@as(u32, 128), warp.threads);
    const split_att: Attention = .{ .name = "s", .head_dim = 64, .schedule = .{ .row_block = .{} }, .split = .{ .keys = 128 } };
    var ps = p;
    ps.splits = attention.splitCount(split_att, p.tk);
    try std.testing.expectEqual(@as(u32, 3), ps.splits);
    const row = attention.launch(split_att, ps);
    try std.testing.expectEqual([3]u32{ 37, 6, 6 }, row.grid);
    try std.testing.expectEqual(@as(u32, 128 * 4), row.shared_bytes);
    try std.testing.expectEqual(@as(usize, 2 * 37 * 6 * 3 * 66), attention.partialFloats(split_att, ps));
    var pw = p;
    pw.window = 10;
    const windowed = attention.launch(.{ .name = "wd", .head_dim = 64, .schedule = .{ .row_block = .{} }, .mask = .{ .window = true } }, pw);
    try std.testing.expectEqual(@as(u32, 21 * 4), windowed.shared_bytes);
    const thread = attention.launch(.{ .name = "t", .head_dim = 64, .schedule = .{ .thread_per_output = .{} } }, p);
    try std.testing.expectEqual([3]u32{ (2 * 37 * 6 * 64 + 255) / 256, 1, 1 }, thread.grid);
    const mma: Attention = .{ .name = "m", .head_dim = 64, .schedule = .{ .matrix_tile = .{} }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .softmax = .{ .finite_guard = true } };
    const matrix = attention.launch(mma, p);
    try std.testing.expectEqual([3]u32{ 2, 6, 2 }, matrix.grid);
    const layout = attention.matrixShared(mma);
    try std.testing.expectEqual(@as(u32, 72), layout.pitch);
    // Q 32x72, K and V 64x72 halves, P 32x64 halves, scores and output F32.
    try std.testing.expectEqual(@as(u32, 4608 + 9216 + 9216 + 4096 + 8192 + 8192 + 3 * 128), layout.total);
    inline for (.{ layout.k, layout.v, layout.probabilities, layout.scores, layout.output }) |offset| try std.testing.expectEqual(@as(u32, 0), offset % 32);
}

fn contains(haystack: []const u8, needle: []const u8) bool {
    return std.mem.indexOf(u8, haystack, needle) != null;
}

/// Descriptions the renderer tests and the Metal compile check render.
pub const rendered = struct {
    pub const thread_per_output: Attention = .{ .name = "antfly_tile_attention_thread_f32", .head_dim = 64, .schedule = .{ .thread_per_output = .{} }, .layout = .head_major, .mask = .{ .key_padding = .i64 }, .bias = .additive, .scale = .{ .source = .rsqrt_head_dim, .apply = .score }, .softmax = .{ .max_init = .lowest } };
    pub const warp_split: Attention = .{ .name = "antfly_tile_attention_warp_split_f32", .head_dim = 128, .kv_group = 4, .mask = .{ .causal = .runtime, .window = true }, .scale = .{ .apply = .query }, .softmax = .{}, .split = .{ .keys = 256 } };
    pub const row_window: Attention = .{ .name = "antfly_tile_attention_row_window_f32", .head_dim = 64, .schedule = .{ .row_block = .{} }, .mask = .{ .causal = .none, .window = true, .key_padding = .i64 }, .dot = .{ .shuffle = .down }, .scale = .{ .source = .rsqrt_head_dim, .apply = .score }, .softmax = .{ .finite_guard = true, .combine = .pairwise } };
    pub const row_exact: Attention = .{ .name = "antfly_tile_attention_row_exact_f32", .head_dim = 64, .schedule = .{ .row_block = .{ .warps = 8 } }, .layout = .head_major, .mask = .{ .causal = .none }, .dot = .{ .accumulate = .separate_rn, .shuffle = .down }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score }, .softmax = .{ .reduce = .tree, .tree_threads = 128, .rn = true, .max_init = .lowest } };
    pub const row_ragged: Attention = .{ .name = "antfly_tile_attention_row_ragged_bf16", .head_dim = 64, .schedule = .{ .row_block = .{} }, .storage = .{ .q = .bf16, .k = .bf16, .v = .bf16, .out = .bf16, .probabilities = .bf16 }, .mask = .{ .causal = .none, .ragged = true, .segments = true }, .bias = .relative, .softmax = .{ .reduce = .serial, .normalize = .probabilities } };
    pub const matrix_f16: Attention = .{ .name = "antfly_tile_attention_matrix_f16", .head_dim = 64, .schedule = .{ .matrix_tile = .{} }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .mask = .{ .causal = .none, .key_padding = .i64, .window = true }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score }, .softmax = .{ .exp = .fast, .finite_guard = true }, .dot = .{ .shuffle = .down } };
    pub const matrix_f16_small: Attention = .{ .name = "antfly_tile_attention_matrix_f16_m16", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 16, .key_cols = 32, .warps = 4 } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .mask = .{ .causal = .runtime, .key_padding = .i64 }, .scale = .{ .apply = .query }, .softmax = .{ .exp = .fast, .finite_guard = true } };
    pub const matrix_registers: Attention = .{ .name = "antfly_tile_attention_matrix_registers_f16", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 64, .warps = 8, .accumulate = .registers } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .mask = .{ .causal = .none, .key_padding = .i64 }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score }, .softmax = .{ .exp = .fast, .finite_guard = true } };
};

test "CUDA rendering emits the described arithmetic and ABI" {
    const t = comptime gpu.renderKernel(rendered.thread_per_output, .cuda);
    try std.testing.expect(contains(t, "extern \"C\" __global__ void __launch_bounds__(256) antfly_tile_attention_thread_f32("));
    try std.testing.expect(contains(t, "const long long *__restrict__ mask"));
    try std.testing.expect(contains(t, "rsqrtf((float)64u)"));
    try std.testing.expect(contains(t, "(-3.402823466e+38f)"));
    try std.testing.expect(contains(t, "expf("));
    try std.testing.expect(!contains(t, "__expf("));
    try std.testing.expect(contains(t, "bias[b * p.bias_batch"));

    const w = comptime gpu.renderSource(rendered.warp_split, .cuda);
    try std.testing.expect(contains(w, "float *__restrict__ partials"));
    try std.testing.expect(contains(w, "antfly_tile_attention_warp_split_f32_merge("));
    try std.testing.expect(contains(w, "split * 256u"));
    try std.testing.expect(contains(w, "const unsigned int g = h / 4u;"));
    try std.testing.expect(contains(w, "__shfl_xor_sync(0xffffffffu, part, off)"));

    const e = comptime gpu.renderKernel(rendered.row_exact, .cuda);
    try std.testing.expect(contains(e, "__fmul_rn(qv[0], k["));
    try std.testing.expect(contains(e, "__fadd_rn(part, __fmul_rn(qv[1]"));
    try std.testing.expect(contains(e, "__fsub_rn(scores[j - key_begin], row_max)"));
    try std.testing.expect(contains(e, "tree[tid] = __fadd_rn(tree[tid], tree[tid + stride])"));
    try std.testing.expect(contains(e, "1.25e-1f"));
    try std.testing.expect(contains(e, "__shfl_down_sync(0xffffffffu, part, off)"));

    const r = comptime gpu.renderKernel(rendered.row_ragged, .cuda);
    try std.testing.expect(contains(r, "const __nv_bfloat16 *__restrict__ q"));
    try std.testing.expect(contains(r, "seq_starts[b + 1u] - seq_begin"));
    try std.testing.expect(contains(r, "__bfloat162float(__float2bfloat16_rn(scores[j - key_begin]))"));
    try std.testing.expect(contains(r, "antfly_tile_attention_relative("));
    try std.testing.expect(contains(r, "out[(seq_begin + i) * p.ld_o + h * 64u + e] = __float2bfloat16_rn(acc)"));

    const m = comptime gpu.renderKernel(rendered.matrix_f16, .cuda);
    try std.testing.expect(contains(m, "#include <mma.h>"));
    try std.testing.expect(contains(m, "nvcuda::wmma::mma_sync(dot, qf, kf, dot)"));
    try std.testing.expect(contains(m, "__float2half_rn(pr)"));
    try std.testing.expect(contains(m, "__expf("));

    const g = comptime gpu.renderKernel(rendered.matrix_registers, .cuda);
    try std.testing.expect(contains(g, "mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32"));
    try std.testing.expect(contains(g, "float output[4][4] = {};"));
    try std.testing.expect(contains(g, "__CUDA_ARCH__ >= 800"));
}

test "Metal rendering emits the described arithmetic and bindings" {
    const t = comptime gpu.renderKernel(rendered.row_window, .metal);
    try std.testing.expect(contains(t, "kernel void antfly_tile_attention_row_window_f32("));
    try std.testing.expect(contains(t, "device const long *mask [[buffer(4)]]"));
    try std.testing.expect(contains(t, "constant antfly_tile_attention_ex_params &p [[buffer(5)]]"));
    try std.testing.expect(contains(t, "threadgroup uchar *smem [[threadgroup(0)]]"));
    try std.testing.expect(contains(t, "precise::exp("));
    try std.testing.expect(contains(t, "simd_broadcast") or contains(t, "simd_shuffle_down(part, off)"));
    const e = comptime gpu.renderKernel(rendered.row_exact, .metal);
    try std.testing.expect(contains(e, "#pragma clang fp contract(off)"));
    const m = comptime gpu.renderKernel(rendered.matrix_f16_small, .metal);
    try std.testing.expect(contains(m, "simdgroup_multiply_accumulate(dot, qf, kf, dot)"));
    try std.testing.expect(contains(m, "fast::exp("));
    try std.testing.expect(contains(m, "ulong2(0, 0), true"));
}

test "the model-tile renderer routes extended descriptions to the attention renderer" {
    const gpu_model = @import("gpu_model.zig");
    try std.testing.expectEqualStrings(comptime gpu.renderKernel(rendered.row_window, .cuda), comptime gpu_model.renderAttention(rendered.row_window, .cuda));
    const original: Attention = .{ .name = "antfly_tile_attention_hd64", .head_dim = 64 };
    try std.testing.expect(!contains(comptime gpu_model.renderAttention(original, .cuda), "antfly_tile_attention_ex_params"));
}
