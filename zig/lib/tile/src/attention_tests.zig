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
    /// Runtime head dimension for `head_dim = 0` descriptions.
    head_dim: usize = 0,
    bias_present: bool = true,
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
    const d: usize = if (att.head_dim == 0) c.head_dim else att.head_dim;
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
        .head_dim = d,
        .bias_present = c.bias_present,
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
    /// The block-local schedule: block-per-key dot, runtime head dim with
    /// a 128-thread tree, optional bias.
    pub const row_block_dot: Attention = .{ .name = "antfly_tile_attention_row_block_dot_f32", .head_dim = 0, .max_head_dim = 128, .schedule = .{ .row_block = .{ .warps = 4, .max_keys = 512, .dot = .block_per_key } }, .mask = .{ .causal = .runtime, .key_padding = .i64 }, .bias = .additive, .optional_bias = true, .scale = .{ .source = .rsqrt_head_dim, .apply = .score }, .softmax = .{ .reduce = .tree, .finite_guard = true } };
    /// The eight-query BERT tile: staged K/V, separate rounded dots, the
    /// 128-thread tree folded per lane.
    pub const query_tile: Attention = .{ .name = "antfly_tile_attention_query_tile_f32", .head_dim = 64, .layout = .head_major, .schedule = .{ .query_tile = .{ .queries = 8, .key_tile = 32, .max_keys = 256 } }, .mask = .{ .causal = .none }, .dot = .{ .accumulate = .separate_rn, .shuffle = .down }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score }, .softmax = .{ .reduce = .tree, .tree_threads = 128, .rn = true, .max_init = .lowest } };
    /// Lane tails with a runtime head dim and a strided optional bias.
    pub const row_tails: Attention = .{ .name = "antfly_tile_attention_row_tails_f32", .head_dim = 0, .max_head_dim = 256, .layout = .head_major, .key_order = .columns, .schedule = .{ .row_block = .{} }, .mask = .{ .causal = .none }, .bias = .additive, .optional_bias = true, .scale = .{ .apply = .score_rn }, .softmax = .{ .reduce = .serial, .normalize = .probabilities, .max_init = .lowest } };
    pub const matrix_fragments: Attention = .{ .name = "antfly_tile_attention_matrix_fragments_f16", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 64, .warps = 8, .accumulate = .fragments } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .mask = .{ .causal = .none, .key_padding = .i64 }, .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score }, .softmax = .{ .exp = .fast, .finite_guard = true }, .dot = .{ .shuffle = .down } };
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

test "block-per-key dots, runtime head dims, lane tails and optional bias match the F64 oracle" {
    try expectClose(rendered.row_block_dot, .{ .head_dim = 40, .causal = true, .padded = 4 }, f32_tolerance);
    try expectClose(rendered.row_block_dot, .{ .head_dim = 128, .bias_present = false }, f32_tolerance);
    try expectClose(rendered.row_tails, .{ .head_dim = 72 }, f32_tolerance);
    try expectClose(rendered.row_tails, .{ .head_dim = 200, .bias_present = false }, f32_tolerance);
    const warp_tails: Attention = .{ .name = "wt", .head_dim = 48, .softmax = .{}, .split = .{ .keys = 16 } };
    try expectClose(warp_tails, .{ .tk = 50 }, f32_tolerance);
    const thread_runtime: Attention = .{ .name = "tr", .head_dim = 0, .max_head_dim = 96, .schedule = .{ .thread_per_output = .{} }, .softmax = .{} };
    try expectClose(thread_runtime, .{ .head_dim = 96 }, f32_tolerance);
}

test "query tiles match the F64 oracle for every reduction and with masks" {
    try expectClose(rendered.query_tile, .{ .tq = 256, .tk = 256, .heads = 2 }, f32_tolerance);
    const masked = comptime blk: {
        var x = rendered.query_tile;
        x.layout = .token_major;
        x.mask = .{ .causal = .runtime, .key_padding = .u8, .window = true };
        x.softmax = .{ .reduce = .warp_partials, .finite_guard = true };
        break :blk x;
    };
    try expectClose(masked, .{ .tq = 70, .tk = 70, .causal = true, .padded = 6, .window = 20 }, f32_tolerance);
    const serial = comptime blk: {
        var x = rendered.query_tile;
        x.head_dim = 0;
        x.max_head_dim = 96;
        x.softmax = .{ .reduce = .serial, .normalize = .probabilities };
        break :blk x;
    };
    try expectClose(serial, .{ .tq = 41, .tk = 41, .head_dim = 80 }, f32_tolerance);
}

test "fragment-accumulated matrix tiles keep the shared tile arithmetic" {
    try expectClose(rendered.matrix_fragments, .{ .tq = 150, .tk = 150, .padded = 13 }, f16_tolerance);
    const layout = attention.matrixShared(rendered.matrix_fragments);
    // Q, K, V (64 x 72 halves each), then the 64 x 68 F32 scores aliasing the
    // 64 x 72 half probabilities and the 32 x 68 F32 scratch after them.
    try std.testing.expectEqual(@as(u32, 3 * 9216), layout.probabilities);
    try std.testing.expectEqual(layout.probabilities, layout.scores);
    try std.testing.expectEqual(@as(u32, 3 * 9216 + 9216), layout.output);
    try std.testing.expectEqual(@as(u32, 3 * 9216 + 9216 + 32 * 68 * 4 + 3 * 256), layout.total);
}

test "score softmax matches the F64 oracle with masks and windows" {
    const alloc = std.testing.allocator;
    const sm: attention.ScoreSoftmax = .{ .name = "antfly_tile_score_softmax_f32", .key_padding = .i64, .query_padding = true, .window = true };
    const batch = 2;
    const heads = 3;
    const width = 70;
    const scores = try alloc.alloc(f32, batch * heads * width * width);
    defer alloc.free(scores);
    var prng = std.Random.DefaultPrng.init(7);
    for (scores) |*x| x.* = prng.random().float(f32) * 8 - 4;
    var mask: [batch * width]i64 = undefined;
    for (&mask, 0..) |*m, n| m.* = if (n % width >= width - 9) 0 else 1;
    const got = try alloc.alloc(f32, scores.len);
    defer alloc.free(got);
    const want = try alloc.alloc(f32, scores.len);
    defer alloc.free(want);
    inline for (.{ 0, 11 }) |window| {
        const args: attention.ScoreSoftmaxArgs = .{ .scores = scores, .out = got, .batch = batch, .heads = heads, .rows = width, .width = width, .mask = &mask, .window = window };
        attention.scoreSoftmaxRun(sm, args);
        var oracle = args;
        oracle.out = want;
        attention.scoreSoftmaxReference(sm, oracle);
        for (got, want) |a, b| try std.testing.expectApproxEqAbs(b, a, 2e-6);
    }
    try std.testing.expectEqual([3]u32{ 70, 3, 2 }, attention.scoreSoftmaxLaunch(sm, .{ .batch = 2, .heads = 3, .rows = 70, .width = 70 }).grid);
}

test "new schedules render their arithmetic for CUDA and Metal" {
    const b = comptime gpu.renderKernel(rendered.row_block_dot, .cuda);
    try std.testing.expect(contains(b, "dot_tree[tid] = (dot_tree[tid] + dot_tree[tid + stride])"));
    try std.testing.expect(contains(b, "rsqrtf((float)p.head_dim)"));
    try std.testing.expect(contains(b, "if (valid && p.bias_present != 0u) sc += bias[b * p.bias_batch"));
    try std.testing.expect(contains(b, "x < p.head_dim; x += 128u"));
    const t = comptime gpu.renderKernel(rendered.row_tails, .cuda);
    try std.testing.expect(contains(t, "if (lane + 224u < p.head_dim) part += qv[7]"));
    try std.testing.expect(contains(t, "* p.head_dim + lane + 0u) * p.tk + j"));
    const q = comptime gpu.renderKernel(rendered.query_tile, .cuda);
    try std.testing.expect(contains(q, "__shared__ float scores[8][256];"));
    try std.testing.expect(contains(q, "tile[n][lane + 32u]"));
    try std.testing.expect(contains(q, "tree_part[0] = __fadd_rn(tree_part[0], tree_part[2]);"));
    try std.testing.expect(contains(q, "tree_part[1] = __fadd_rn(tree_part[1], tree_part[3]);"));
    try std.testing.expect(contains(q, "r += 128u"));
    try std.testing.expect(contains(q, "__syncwarp();"));
    const f = comptime gpu.renderKernel(rendered.matrix_fragments, .cuda);
    try std.testing.expect(contains(f, "nvcuda::wmma::fragment<nvcuda::wmma::accumulator, 16, 16, 16, float> output[2];"));
    try std.testing.expect(contains(f, "store_matrix_sync(scratch + local * 1088u + dc * 16u, output[1], 68"));
    try std.testing.expect(contains(f, "*= alpha[32u + x / 64u]"));
    try std.testing.expect(contains(f, "staged[rr][c] = pr;"));
    const layouts = comptime gpu.renderLayouts(rendered.row_window, .cuda, false);
    try std.testing.expect(contains(layouts, "antfly_tile_attention_row_window_f32_token_major("));
    try std.testing.expect(contains(layouts, "antfly_tile_attention_row_window_f32_head_major("));
    const sm32: attention.ScoreSoftmax = .{ .name = "antfly_tile_score_softmax_warp32_f32", .key_padding = .i64, .query_padding = true, .window = true };
    const ws = comptime gpu.renderScoreSoftmax(sm32, .cuda);
    try std.testing.expect(contains(ws, "__launch_bounds__(32) antfly_tile_score_softmax_warp32_f32("));
    try std.testing.expect(contains(ws, "expf(__fsub_rn(scores[base + key], maximum))"));
    try std.testing.expect(contains(ws, "__fdiv_rn(probabilities[base + key], sum)"));
    try std.testing.expect(contains(ws, "maximum = __shfl_sync(0xffffffffu, maximum, 0);"));
    const sm1024: attention.ScoreSoftmax = .{ .name = "antfly_tile_score_softmax_block1024_f32", .threads = 1024 };
    const wb = comptime gpu.renderScoreSoftmax(sm1024, .cuda);
    try std.testing.expect(contains(wb, "partial[32]"));
    try std.testing.expect(contains(wb, "float y = lane < 32u ? partial[lane] : 0.0f;"));
    const mq = comptime gpu.renderKernel(rendered.query_tile, .metal);
    try std.testing.expect(contains(mq, "threadgroup float scores[8][256];"));
    try std.testing.expect(contains(mq, "simdgroup_barrier(mem_flags::mem_threadgroup);"));
    const ms = comptime gpu.renderScoreSoftmax(sm32, .metal);
    try std.testing.expect(contains(ms, "kernel void antfly_tile_score_softmax_warp32_f32("));
}

test "validation covers the new schedules" {
    const V = attention.validate;
    try std.testing.expectError(error.QueryTileSplit, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .query_tile = .{} }, .split = .{ .keys = 64 } }));
    try std.testing.expectError(error.TreeThreads, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .query_tile = .{} }, .softmax = .{ .reduce = .tree, .tree_threads = 16 } }));
    try std.testing.expectError(error.RuntimeHeadDim, V(.{ .name = "x", .head_dim = 0, .max_head_dim = 64, .schedule = .{ .matrix_tile = .{} }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .softmax = .{ .finite_guard = true } }));
    try std.testing.expectError(error.EmptyHeadDim, V(.{ .name = "x", .head_dim = 0 }));
    try std.testing.expectError(error.OptionalBias, V(.{ .name = "x", .head_dim = 64, .optional_bias = true }));
    try std.testing.expectError(error.FragmentsShape, V(.{ .name = "x", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 16, .warps = 8, .accumulate = .fragments } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .softmax = .{ .finite_guard = true } }));
    try std.testing.expectError(error.QueryPaddingWithoutMask, attention.validateScoreSoftmax(.{ .name = "x", .query_padding = true }));
    try std.testing.expectEqual([3]u32{ 32, 4, 2 }, attention.launch(rendered.query_tile, .{ .batch = 2, .tq = 256, .tk = 256, .heads = 4 }).grid);
}

test "matrix tiles pad head dims to 16 and match the F64 oracle at widths 32, 72 and 128" {
    inline for (.{ 32, 72, 128 }) |width| {
        const att: Attention = .{ .name = std.fmt.comptimePrint("tiles{d}", .{width}), .head_dim = width, .layout = if (width == 72) .head_major else .token_major, .schedule = .{ .matrix_tile = .{} }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .mask = .{ .causal = .none, .key_padding = .i64 }, .scale = .{ .apply = .score }, .softmax = .{ .finite_guard = true } };
        try expectClose(att, .{ .tq = 90, .tk = 90, .padded = 7, .scale = 1.0 / @sqrt(@as(f32, width)) }, f16_tolerance);
        if (width == 72) {
            const src = comptime gpu.renderKernel(att, .cuda);
            try std.testing.expect(contains(src, "qi < q_len && c < 72u ?"));
            try std.testing.expect(contains(src, "x < 2560u"));
            try std.testing.expect(contains(src, "if (qi < q_len && c < 72u) out["));
            try std.testing.expectEqual(@as(u32, 88), attention.matrixShared(att).pitch);
        }
    }
}

test "warp-row flash tiles match the F64 oracle and render the flash schedule" {
    const flash: Attention = .{ .name = "antfly_tile_attention_flash_rows_f16_d64", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 64, .warps = 4, .accumulate = .warp_rows } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .mask = .{ .causal = .none }, .scale = .{ .apply = .query }, .softmax = .{ .finite_guard = true, .final = .reciprocal } };
    try expectClose(flash, .{ .tq = 150, .tk = 150, .scale = 0.125 }, f16_tolerance);
    const masked = comptime blk: {
        var x = flash;
        x.name = "antfly_tile_attention_flash_rows_f16_d72";
        x.head_dim = 72;
        x.mask = .{ .causal = .none, .key_padding = .i64 };
        x.scale = .{ .apply = .score };
        break :blk x;
    };
    try expectClose(masked, .{ .tq = 100, .tk = 100, .padded = 9, .scale = 1.0 / @sqrt(72.0) }, f16_tolerance);
    const src = comptime gpu.renderKernel(flash, .cuda);
    try std.testing.expect(contains(src, "__floats2half2_rn((r0 < q_len ? (q["));
    try std.testing.expect(contains(src, "sum0 += p0 + p1;"));
    try std.testing.expect(contains(src, "const float base0 = isfinite(next0) ? next0 : 0.0f"));
    try std.testing.expect(contains(src, "l0 += __shfl_xor_sync(0xffffffffu, l0, 1);"));
    try std.testing.expect(contains(src, "vt[col * 72u + row]"));
    try std.testing.expect(contains(src, "o[n][0] * i0"));
    try std.testing.expectError(error.WarpRowsShape, attention.validate(.{ .name = "x", .head_dim = 64, .schedule = .{ .matrix_tile = .{ .query_rows = 32, .warps = 4, .accumulate = .warp_rows } }, .storage = .{ .operand = .f16, .probabilities = .f16 }, .softmax = .{ .finite_guard = true } }));
}

test "simd-row attention renders Metal column groups and packed staging" {
    const one = comptime simdRows(64, 8, 64, 4);
    const src = comptime gpu.renderKernel(one, .metal);
    try std.testing.expect(contains(src, "threadgroup half ks[2304], vs[2304], probs[2048];"));
    try std.testing.expect(contains(src, "packed_bfloat4"));
    try std.testing.expect(contains(src, "simdgroup_barrier(mem_flags::mem_threadgroup);"));
    try std.testing.expectEqual(@as(u32, 0), attention.launch(one, .{ .batch = 1, .tq = 197, .tk = 197, .heads = 16 }).shared_bytes);
    // Four simdgroups per 8-row tile split key and output columns.
    const four = comptime simdRows(72, 8, 16, 1);
    const split = comptime gpu.renderKernel(four, .metal);
    try std.testing.expect(contains(split, "const uint rt = sg / 4u, cg = sg % 4u;"));
    try std.testing.expect(contains(split, "mx = max(mx, simd_shuffle_xor(mx, 8u));"));
    try std.testing.expect(contains(split, "for (uint j = cg; j < 4u; j += 4u)"));
    // Ragged batches (cumulative segment starts): one segment per grid z.
    const ragged = comptime blk: {
        var x = simdRows(72, 8, 32, 4);
        x.mask.ragged = true;
        break :blk x;
    };
    const segments = comptime gpu.renderKernel(ragged, .metal);
    try std.testing.expect(contains(segments, "device const uint *seq_starts [[buffer(4)]]"));
    try std.testing.expect(contains(segments, "if (tg.x * 32u >= q_len) return;"));
    try std.testing.expect(contains(segments, "seq_begin + key"));
    const V = attention.validate;
    try std.testing.expectError(error.SimdRowsShape, V(comptime simdRows(64, 8, 24, 1)));
    // 64 rows at head width 72 need more than 32 KiB of threadgroup memory.
    try std.testing.expectError(error.SimdRowsShape, V(comptime simdRows(72, 8, 64, 4)));
    try std.testing.expectError(error.MatrixVector, V(comptime simdRows(66, 8, 64, 4)));
}

fn simdRows(comptime d: u32, comptime warps: u32, comptime rows: u32, comptime vector: u32) Attention {
    return .{
        .name = "simd_rows_test",
        .head_dim = d,
        .layout = .token_major,
        .schedule = .{ .matrix_tile = .{ .query_rows = rows, .key_cols = 32, .warps = warps, .skew = 8, .accumulate = .simd_rows, .vector = vector } },
        .storage = .{ .q = .bf16, .k = .bf16, .v = .bf16, .out = .bf16, .operand = .f16, .probabilities = .f16 },
        .mask = .{ .causal = .none },
        .scale = .{ .source = .param, .apply = .query },
        .softmax = .{ .finite_guard = true, .final = .reciprocal },
    };
}

test "key-tile attention renders the WebGPU kernels" {
    const content: Attention = .{
        .name = "tile_flash_attention_decode",
        .head_dim = 0,
        .max_head_dim = 256,
        .kv_group = 0,
        .mask = .{ .causal = .runtime, .window = true, .key_padding = .u32 },
        .dot = .{ .accumulate = .fma },
        .scale = .{ .source = .param, .apply = .score },
        .softmax = .{ .max_init = .lowest, .final = .reciprocal },
        .schedule = .{ .key_tile = .{ .queries = 1, .keys = 64 } },
    };
    const fa = comptime gpu.renderKernel(content, .wgsl);
    try std.testing.expect(std.mem.indexOf(u8, fa, "fn tile_flash_attention_decode(") != null);
    try std.testing.expect(std.mem.indexOf(u8, fa, "@workgroup_size(64, 1)") != null);
    try std.testing.expect(std.mem.indexOf(u8, fa, "var o: array<f32, 4>") != null);
    const relative: Attention = .{
        .name = "tile_relative_attention",
        .head_dim = 128,
        .mask = .{ .causal = .none },
        .position = .shifted,
        .dot = .{ .accumulate = .fma },
        .scale = .{ .source = .param, .apply = .score },
        .softmax = .{ .max_init = .lowest, .final = .reciprocal },
        .schedule = .{ .key_tile = .{} },
    };
    const ra = comptime gpu.renderKernel(relative, .wgsl);
    try std.testing.expect(std.mem.indexOf(u8, ra, "@workgroup_size(16, 16)") != null);
    try std.testing.expect(std.mem.indexOf(u8, ra, "var o: array<f32, 8>") != null);
    try std.testing.expect(std.mem.indexOf(u8, ra, "pos[r * p.width + col + e]") != null);
}

test "key-tile CPU lowering matches the F64 oracle with grouped heads and shifted positions" {
    const a = std.testing.allocator;
    const content: Attention = .{
        .name = "c",
        .head_dim = 0,
        .max_head_dim = 64,
        .kv_group = 0,
        .mask = .{ .causal = .runtime, .window = true },
        .dot = .{ .accumulate = .fma },
        .scale = .{ .source = .param, .apply = .score },
        .softmax = .{ .max_init = .lowest, .final = .reciprocal },
        .schedule = .{ .key_tile = .{ .queries = 4, .keys = 8 } },
    };
    const heads = 4;
    const kv_heads = 2;
    const d = 24;
    const tq = 5;
    const tk = 19;
    const q = try a.alloc(f32, tq * heads * d);
    defer a.free(q);
    const k = try a.alloc(f32, tk * kv_heads * d);
    defer a.free(k);
    const v = try a.alloc(f32, tk * kv_heads * d);
    defer a.free(v);
    var rng = std.Random.DefaultPrng.init(31);
    for (q) |*x| x.* = rng.random().float(f32) * 2 - 1;
    for (k) |*x| x.* = rng.random().float(f32) * 2 - 1;
    for (v) |*x| x.* = rng.random().float(f32) * 2 - 1;
    const got = try a.alloc(f32, tq * heads * d);
    defer a.free(got);
    const want = try a.alloc(f32, tq * heads * d);
    defer a.free(want);
    const args: attention.Args = .{ .q = q, .k = k, .v = v, .out = got, .tq = tq, .tk = tk, .heads = heads, .kv_heads = kv_heads, .ld_q = heads * d, .ld_k = kv_heads * d, .ld_v = kv_heads * d, .ld_o = heads * d, .scale = 0.2, .causal = true, .q_offset = tk - tq, .window = 6, .head_dim = d };
    attention.runScalar(content, args);
    var ref = args;
    ref.out = want;
    try attention.reference(content, ref);
    for (got, want) |x, y| try std.testing.expectApproxEqAbs(y, x, 2e-5);

    const shifted: Attention = .{
        .name = "s",
        .head_dim = 16,
        .mask = .{ .causal = .none },
        .position = .shifted,
        .dot = .{ .accumulate = .fma },
        .scale = .{ .source = .param, .apply = .score },
        .softmax = .{ .max_init = .lowest, .final = .reciprocal },
        .schedule = .{ .key_tile = .{ .queries = 4, .keys = 8 } },
    };
    const t = 11;
    const w = 2 * 16;
    const qc = try a.alloc(f32, t * w);
    defer a.free(qc);
    const qp = try a.alloc(f32, t * w);
    defer a.free(qp);
    const kk = try a.alloc(f32, t * w);
    defer a.free(kk);
    const vv = try a.alloc(f32, t * w);
    defer a.free(vv);
    const pos = try a.alloc(f32, (2 * t - 1) * w);
    defer a.free(pos);
    for ([_][]f32{ qc, qp, kk, vv, pos }) |buf| for (buf) |*x| {
        x.* = rng.random().float(f32) * 2 - 1;
    };
    const got2 = try a.alloc(f32, t * w);
    defer a.free(got2);
    const want2 = try a.alloc(f32, t * w);
    defer a.free(want2);
    const args2: attention.Args = .{ .q = qc, .k = kk, .v = vv, .out = got2, .tq = t, .tk = t, .heads = 2, .ld_q = w, .ld_k = w, .ld_v = w, .ld_o = w, .scale = 0.25, .q_position = qp, .positions = pos };
    attention.runScalar(shifted, args2);
    var ref2 = args2;
    ref2.out = want2;
    try attention.reference(shifted, ref2);
    for (got2, want2) |x, y| try std.testing.expectApproxEqAbs(y, x, 2e-5);
}

test "thread-per-key rows match the F64 oracle with disentangled positions and packed keys" {
    const a = std.testing.allocator;
    var rng = std.Random.DefaultPrng.init(47);
    const fillRandom = struct {
        fn f(r: *std.Random.DefaultPrng, buf: []f32) void {
            for (buf) |*x| x.* = r.random().float(f32) * 2 - 1;
        }
    }.f;
    const softmax: attention.Softmax = .{ .reduce = .tree, .tree_threads = 256, .normalize = .probabilities, .final = .reciprocal, .floor = 1e-12, .max_init = .lowest };
    const rows_schedule: attention.Schedule = .{ .row_block = .{ .warps = 8, .max_keys = 512, .dot = .thread_per_key } };

    // Disentangled positions with a key mask.
    const dis: Attention = .{ .name = "dis", .head_dim = 0, .max_head_dim = 64, .position = .disentangled, .mask = .{ .causal = .none, .key_padding = .i64 }, .scale = .{ .source = .param, .apply = .score }, .softmax = softmax, .schedule = rows_schedule };
    const s = 9;
    const heads = 2;
    const d = 16;
    const w = heads * d;
    const bufs = try a.alloc(f32, 3 * s * w + 2 * (2 * s - 1) * w + 2 * s * w);
    defer a.free(bufs);
    fillRandom(&rng, bufs);
    const q = bufs[0 .. s * w];
    const k = bufs[s * w .. 2 * s * w];
    const v = bufs[2 * s * w .. 3 * s * w];
    const kr = bufs[3 * s * w .. 3 * s * w + (2 * s - 1) * w];
    const qr = bufs[3 * s * w + (2 * s - 1) * w .. 3 * s * w + 2 * (2 * s - 1) * w];
    const got = bufs[3 * s * w + 2 * (2 * s - 1) * w ..][0 .. s * w];
    const want = bufs[3 * s * w + 2 * (2 * s - 1) * w + s * w ..][0 .. s * w];
    var mask: [s]i64 = @splat(1);
    mask[3] = 0;
    const args: attention.Args = .{ .q = q, .k = k, .v = v, .out = got, .tq = s, .tk = s, .heads = heads, .ld_q = w, .ld_k = w, .ld_v = w, .ld_o = w, .scale = 0.144, .head_dim = d, .key_mask = &mask, .key_positions = kr, .query_positions = qr };
    attention.runScalar(dis, args);
    var ref = args;
    ref.out = want;
    try attention.reference(dis, ref);
    for (got, want) |x, y| try std.testing.expectApproxEqAbs(y, x, 2e-5);

    // Packed keys: polar4 and turbo3, grouped heads, the cached causal limit.
    inline for (.{ attention.KeyCodec.polar4, attention.KeyCodec.turbo3 }) |codec| {
        const desc: Attention = .{ .name = "packed", .head_dim = 0, .max_head_dim = 64, .kv_group = 0, .key_codec = codec, .mask = .{ .causal = .always }, .scale = .{ .source = .param, .apply = .score }, .softmax = softmax, .schedule = rows_schedule };
        const qh = 4;
        const kvh = 2;
        const hd = 16;
        const tq = 3;
        const tk = 13;
        const row_bytes: usize = switch (codec) {
            .polar4 => kvh * hd / 2,
            .turbo3 => (kvh * hd * 3 + 7) / 8 + (kvh * 32 + 7) / 8,
            .none => unreachable,
        };
        const keys = try a.alloc(u8, tk * row_bytes);
        defer a.free(keys);
        rng.random().bytes(keys);
        const qq = try a.alloc(f32, tq * qh * hd);
        defer a.free(qq);
        const vv = try a.alloc(f32, tk * kvh * hd);
        defer a.free(vv);
        const o1 = try a.alloc(f32, tq * qh * hd);
        defer a.free(o1);
        const o2 = try a.alloc(f32, tq * qh * hd);
        defer a.free(o2);
        fillRandom(&rng, qq);
        fillRandom(&rng, vv);
        const pa: attention.Args = .{ .q = qq, .k = &.{}, .v = vv, .out = o1, .tq = tq, .tk = tk, .heads = qh, .kv_heads = kvh, .ld_q = qh * hd, .ld_k = kvh * hd, .ld_v = kvh * hd, .ld_o = qh * hd, .scale = 0.25, .q_offset = tk - tq, .head_dim = hd, .packed_keys = keys, .key_row_bytes = row_bytes };
        attention.runScalar(desc, pa);
        var pr = pa;
        pr.out = o2;
        try attention.reference(desc, pr);
        for (o1, o2) |x, y| try std.testing.expectApproxEqAbs(y, x, 3e-5);
    }
}
