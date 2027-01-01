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

//! Production unmasked and encoder attention described as `antfly_tile`
//! attention descriptions (zig/lib/tile/src/attention.zig) and rendered by
//! tile codegen (attention_gpu.zig). Each description names its schedule and
//! arithmetic; launch adapters in ops/cuda/kernels.zig take their geometry
//! from `attention.launch`. Design and qualification:
//! docs/design/inference/attention-tile-descriptions.md.

const tile = @import("antfly_tile");
const attention = tile.attention;

/// Windowed rows: one 128-thread block per (query, head, batch); four warps
/// score keys with lane-split F32 dots and a halving shuffle, the maximum
/// and denominator fold one partial per warp pairwise, and threads own the
/// output columns. Optional I64 key padding (null admits every key), a
/// symmetric window (a radius at least the sequence admits every key) and a
/// run-time head dimension (64 or 128 at the launchers) with `rsqrtf` scaling.
/// Bit-identical to the warp attention it replaced
/// (`antfly_gliner_encoder_attention_f32` / `antfly_laya_attention_warp_f32`).
pub const window_rows: attention.Attention = .{
    .name = "antfly_attention_window_rows_f32",
    .head_dim = 0,
    .max_head_dim = 128,
    .schedule = .{ .row_block = .{ .warps = 4, .max_keys = 8192 } },
    .mask = .{ .causal = .none, .window = true, .key_padding = .i64 },
    .dot = .{ .shuffle = .down },
    .scale = .{ .source = .rsqrt_head_dim, .apply = .score },
    .softmax = .{ .finite_guard = true, .combine = .pairwise },
};

pub const window_rows_source = "// native-program:entry " ++ window_rows.name ++ "\n" ++ tile.attention_gpu.renderKernel(window_rows, .cuda);

/// Tensor-core flash rows (`warp_rows`): four warps of 16 query rows, 64-key
/// tiles, F16 Q/K/V operands and probabilities (the two declared rounding
/// points; the caller's scale applied to the query before its rounding), F32
/// scores, online softmax and output, optional I64 key padding. Head widths
/// not a multiple of 16 are padded in the tile.
/// Reference-validated against F64, not bit-identical to an F32 schedule.
pub fn tiles(comptime head_dim: u32, comptime layout: attention.Layout) attention.Attention {
    return .{
        .name = @import("std").fmt.comptimePrint("antfly_attention_tiles_f16_d{d}_{s}", .{ head_dim, @tagName(layout) }),
        .head_dim = head_dim,
        .layout = layout,
        .schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 64, .warps = 4, .skew = 8, .accumulate = .warp_rows } },
        .storage = .{ .operand = .f16, .probabilities = .f16 },
        .mask = .{ .causal = .none, .key_padding = .i64 },
        .scale = .{ .source = .param, .apply = .query },
        .softmax = .{ .finite_guard = true, .final = .reciprocal },
    };
}

pub const tile_widths = [_]u32{ 32, 64, 72, 128 };
pub const tile_layouts = [_]attention.Layout{ .token_major, .head_major };

/// The same tiles over BF16 Q/K/V and output buffers (BF16 activation
/// towers). Converting a BF16 value to the F16 operand is exact inside F16's
/// normal range (8 significant bits into 11), so the arithmetic is the F16
/// tile's; the output rounds to BF16 at the store.
pub fn tilesBf16(comptime head_dim: u32, comptime layout: attention.Layout) attention.Attention {
    var d = tiles(head_dim, layout);
    d.name = @import("std").fmt.comptimePrint("antfly_attention_tiles_bf16_d{d}_{s}", .{ head_dim, @tagName(layout) });
    d.storage.q = .bf16;
    d.storage.k = .bf16;
    d.storage.v = .bf16;
    d.storage.out = .bf16;
    // Width 64 (the Inkling 2 tower): eight warps of two 16-row tiles share
    // each staged key tile, and the next one is loaded while the current is
    // multiplied. Each row's arithmetic is unchanged (output bits equal to the
    // one-tile schedule); 246 to 144 ms at 42,437 rows on a GB10.
    if (head_dim == 64) d.schedule = .{ .matrix_tile = .{ .query_rows = 256, .key_cols = 64, .warps = 8, .skew = 8, .accumulate = .warp_rows, .vector = 4, .ldmatrix = true, .row_tiles = 2, .prefetch = true } };
    return d;
}

pub const tile_bf16_widths = [_]u32{ 64, 72 };

/// Long sequences (`tile_long_min_keys` keys or more, token-major) at widths
/// 64 and 72: eight warps of two 16-row tiles share each staged 64-key tile,
/// the next one is loaded into registers while the current is multiplied,
/// the query carries log2(e) with the scale and probabilities are `exp2f`
/// (one fewer multiply per score), and a warp skips rescaling its output
/// when no row's maximum moved. Over F32 buffers (`input = .f32`, F16
/// operands as in `tiles`) or BF16 buffers (as in `tilesBf16`). Not bit-identical
/// to the short schedules (the exponential differs); validated against F64
/// within the same bounds (ops/cuda/attention_bit_identity.zig). On a GB10 at
/// 9,882 rows: d64 x 12 heads 18.2 to 4.2 ms (F32), d72 x 16 heads 18.6 to
/// 7.2 ms (F32) and 17.1 to 6.4 ms (BF16); BF16 d64 x 16 heads at 8,113 rows
/// 4.1 to 3.4 ms.
pub const LongInput = enum { f32, bf16 };

pub fn tilesLong(comptime head_dim: u32, comptime input: LongInput) attention.Attention {
    var d = if (input == .bf16) tilesBf16(head_dim, .token_major) else tiles(head_dim, .token_major);
    d.name = @import("std").fmt.comptimePrint("antfly_attention_tiles_long_{s}_d{d}_token_major", .{ if (input == .bf16) "bf16" else "f16", head_dim });
    d.schedule = .{ .matrix_tile = .{ .query_rows = 256, .key_cols = 64, .warps = 8, .skew = 8, .accumulate = .warp_rows, .vector = 4, .ldmatrix = true, .row_tiles = 2, .prefetch = true, .skip_rescale = true } };
    d.softmax.exp = .exp2;
    return d;
}

/// `tilesLong` over F32 queries and output with F16 key and value buffers
/// (the caller rounds K and V to F16 with `__float2half_rn`, the rounding
/// the F32 tiles apply when they stage them): four warps of two 16-row
/// tiles (128 queries a block, so two blocks share an SM), and each next
/// key tile is copied to shared memory with `cp.async` while the current
/// one is multiplied. Every row's arithmetic is `tilesLong(.f32)`'s, so the
/// output bits are the same. On a GB10 at 65,536 rows, width 64 x 16 heads
/// (the LightOnOCR-3 4B tower): 235 to 208 ms.
pub fn tilesLongF16Kv(comptime head_dim: u32) attention.Attention {
    var d = tilesLong(head_dim, .f32);
    d.name = @import("std").fmt.comptimePrint("antfly_attention_tiles_long_f16kv_d{d}_token_major", .{head_dim});
    d.storage.k = .f16;
    d.storage.v = .f16;
    d.schedule.matrix_tile.query_rows = 128;
    d.schedule.matrix_tile.warps = 4;
    d.schedule.matrix_tile.async_copy = true;
    return d;
}

/// `tilesLongF16Kv` writing its output rows as BF16 (each value rounded to
/// nearest even as `__float2bfloat16_rn` rounds it), the rows a BF16
/// projection reads next, without the F32 rows and their staging pass.
pub fn tilesLongF16KvBf16Out(comptime head_dim: u32) attention.Attention {
    var d = tilesLongF16Kv(head_dim);
    d.name = @import("std").fmt.comptimePrint("antfly_attention_tiles_long_f16kv_bf16out_d{d}_token_major", .{head_dim});
    d.storage.out = .bf16;
    return d;
}

pub const tile_long_f16kv_widths = [_]u32{64};

pub const tile_long_widths = [_]u32{ 64, 72 };
/// Sequences of this many keys or more take `tilesLong` (shorter ones keep
/// the `tiles`/`tilesBf16` schedules and their bits).
pub const tile_long_min_keys: usize = 2048;

pub const tiles_source = blk: {
    var s: []const u8 = "";
    for (tile_widths) |w| for (tile_layouts) |l| {
        const desc = tiles(w, l);
        s = s ++ "// native-program:entry " ++ desc.name ++ "\n" ++ tile.attention_gpu.renderKernel(desc, .cuda);
    };
    for (tile_bf16_widths) |w| for (tile_layouts) |l| {
        const desc = tilesBf16(w, l);
        s = s ++ "// native-program:entry " ++ desc.name ++ "\n" ++ tile.attention_gpu.renderKernel(desc, .cuda);
    };
    for (tile_long_widths) |w| for ([_]LongInput{ .f32, .bf16 }) |input| {
        const desc = tilesLong(w, input);
        s = s ++ "// native-program:entry " ++ desc.name ++ "\n" ++ tile.attention_gpu.renderKernel(desc, .cuda);
    };
    for (tile_long_f16kv_widths) |w| {
        const desc = tilesLongF16Kv(w);
        s = s ++ "// native-program:entry " ++ desc.name ++ "\n" ++ tile.attention_gpu.renderKernel(desc, .cuda);
        const narrow = tilesLongF16KvBf16Out(w);
        s = s ++ "// native-program:entry " ++ narrow.name ++ "\n" ++ tile.attention_gpu.renderKernel(narrow, .cuda);
    }
    break :blk s;
};

/// F16 window tiles, 32 queries by 64 keys (WMMA, output tile in shared
/// memory): head width 64, F16 operands and probabilities, `__expf`, the
/// literal 1/8 scale on the finished dot, halving shuffles, I64 key padding
/// and a symmetric window. Bit-identical to
/// `antfly_gliner_encoder_attention_tc_f16`.
pub const window_tiles_f16: attention.Attention = .{
    .name = "antfly_attention_window_tiles_f16_d64",
    .head_dim = 64,
    .schedule = .{ .matrix_tile = .{ .query_rows = 32, .key_cols = 64, .warps = 8, .skew = 8 } },
    .storage = .{ .operand = .f16, .probabilities = .f16 },
    .mask = .{ .causal = .none, .window = true, .key_padding = .i64 },
    .dot = .{ .shuffle = .down },
    .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score },
    .softmax = .{ .exp = .fast, .finite_guard = true },
};

/// The same arithmetic at 64 queries with the output in WMMA fragments
/// (`antfly_gliner_encoder_attention_tc_f16_m64`); the launcher takes it for
/// unwindowed sequences of 2,048 or more.
pub const window_tiles_f16_m64: attention.Attention = blk: {
    var d = window_tiles_f16;
    d.name = "antfly_attention_window_tiles_f16_m64_d64";
    d.schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 64, .warps = 8, .skew = 8, .accumulate = .fragments } };
    break :blk d;
};

/// PTX m16n8k16 register tiles, 64 queries by 64 keys, head width 64, no
/// window (`antfly_gemma4_vision_attention_registers`, any head count).
pub const register_tiles_f16: attention.Attention = .{
    .name = "antfly_attention_register_tiles_f16_d64",
    .head_dim = 64,
    .schedule = .{ .matrix_tile = .{ .query_rows = 64, .key_cols = 64, .warps = 8, .skew = 8, .accumulate = .registers } },
    .storage = .{ .operand = .f16, .probabilities = .f16 },
    .mask = .{ .causal = .none, .key_padding = .i64 },
    .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score },
    .softmax = .{ .exp = .fast, .finite_guard = true },
};

pub const window_tiles_source = blk: {
    var s: []const u8 = "";
    for ([_]attention.Attention{ window_tiles_f16, window_tiles_f16_m64, register_tiles_f16 }) |desc|
        s = s ++ "// native-program:entry " ++ desc.name ++ "\n" ++ tile.attention_gpu.renderKernel(desc, .cuda);
    break :blk s;
};

/// Dense F32 rows for up to 512 keys and head widths up to 128: one
/// 128-thread block per (query, head, batch) scores one key at a time (each
/// thread strides the head dimension, a 128-thread halving tree sums), the
/// denominator folds 128 strided partials in the same tree, `rsqrtf` of the
/// run-time head width scales the finished dot, then an optional strided
/// bias. Run-time causality, I64 key padding and a window. Bit-identical to
/// `antfly_attention_f32_block` / `antfly_laya_local_attention_f32`.
pub const dense_rows: attention.Attention = .{
    .name = "antfly_attention_dense_rows_f32",
    .head_dim = 0,
    .max_head_dim = 128,
    .schedule = .{ .row_block = .{ .warps = 4, .max_keys = 512, .dot = .block_per_key } },
    .mask = .{ .causal = .runtime, .window = true, .key_padding = .i64 },
    .bias = .additive,
    .optional_bias = true,
    // The original rounds the scaled dot on its own (FMUL), never fused
    // into the bias add or the later max subtraction.
    .scale = .{ .source = .rsqrt_head_dim, .apply = .score_rn },
    .softmax = .{ .reduce = .tree, .finite_guard = true },
};

/// Dense F32 attention, one thread per output element, scores recomputed in
/// two passes (`antfly_attention_f32`): any run-time head width, run-time
/// causality, I64 key padding, optional strided bias.
pub const dense_threads: attention.Attention = .{
    .name = "antfly_attention_dense_threads_f32",
    .head_dim = 0,
    .max_head_dim = 1024,
    .schedule = .{ .thread_per_output = .{ .threads = 256 } },
    .mask = .{ .causal = .runtime, .key_padding = .i64 },
    .bias = .additive,
    .optional_bias = true,
    .scale = .{ .source = .rsqrt_head_dim, .apply = .score_rn },
    .softmax = .{ .max_init = .lowest },
};

pub const dense_layouts = [_]attention.Layout{ .token_major, .head_major };

/// The per-layout export of a dense family. On its head-major path the
/// original thread kernel's compiler fused the scale with a present bias
/// (FFMA) in the maximum pass and not in the value pass; its token-major
/// path never fused (FMUL then FADD). Measured bit for bit against the
/// frozen image.
pub fn denseLayout(comptime desc: attention.Attention, comptime layout: attention.Layout) attention.Attention {
    var d = desc.withLayout(layout, .rows);
    if (desc.schedule == .thread_per_output and layout == .head_major) d.scale.fused_bias = .max_pass;
    return d;
}

fn layoutSources(comptime desc: attention.Attention) []const u8 {
    var s: []const u8 = "";
    for (dense_layouts) |l| {
        const d = denseLayout(desc, l);
        s = s ++ "// native-program:entry " ++ d.name ++ "\n" ++ tile.attention_gpu.renderKernel(d, .cuda);
    }
    return s;
}

pub const dense_rows_source = layoutSources(dense_rows);
pub const dense_threads_source = layoutSources(dense_threads);

/// Head-major unmasked rows of 256 keys at width 64 with the encoder's exact
/// reduction: products rounded separately and summed round-to-nearest, the
/// literal 1/8 scale, a 128-thread round-to-nearest denominator tree
/// (`antfly_attention_f32_bert_prefill_s256_hd64`).
pub const exact_rows: attention.Attention = .{
    .name = "antfly_attention_exact_rows_f32_d64",
    .head_dim = 64,
    .layout = .head_major,
    .schedule = .{ .row_block = .{ .warps = 8, .max_keys = 256 } },
    .mask = .{ .causal = .none },
    .dot = .{ .accumulate = .separate_rn, .shuffle = .down },
    .scale = .{ .source = .{ .constant = 0.125 }, .apply = .score },
    .softmax = .{ .reduce = .tree, .tree_threads = 128, .rn = true, .max_init = .lowest },
};

/// The same arithmetic with 8 or 16 query rows per block sharing staged K
/// and V (`..._q8` / `..._q16`); the per-lane tree fold equals the rows'
/// 128-thread tree.
pub fn exactQueryTile(comptime queries: u32) attention.Attention {
    var d = exact_rows;
    d.name = @import("std").fmt.comptimePrint("antfly_attention_exact_query_tile{d}_f32_d64", .{queries});
    d.schedule = .{ .query_tile = .{ .queries = queries, .key_tile = 32, .max_keys = 256, .fixed_keys = 256 } };
    return d;
}

/// Head-major rows for the graph-lowered dot/bias/softmax/dot region: run-time
/// width up to 256 (lane tails), keys as rows or the transposed plane, the
/// caller's scale through a round-to-nearest multiply, an optional strided
/// bias, a serial softmax by one thread and normalized probabilities
/// (`antfly_head_major_attention_f32`).
pub const region_rows: attention.Attention = .{
    .name = "antfly_attention_region_rows_f32",
    .head_dim = 0,
    .max_head_dim = 256,
    .layout = .head_major,
    .schedule = .{ .row_block = .{ .warps = 4, .max_keys = 1024 } },
    .mask = .{ .causal = .none },
    .bias = .additive,
    .optional_bias = true,
    .dot = .{ .shuffle = .down, .lanes = .strided },
    .scale = .{ .source = .param, .apply = .score_rn },
    .softmax = .{ .reduce = .serial, .normalize = .probabilities, .max_init = .lowest },
};

pub const exact_source = blk: {
    var s: []const u8 = "";
    for ([_]attention.Attention{ exact_rows, exactQueryTile(8), exactQueryTile(16), region_rows.withLayout(.head_major, .rows), region_rows.withLayout(.head_major, .columns) }) |desc|
        s = s ++ "// native-program:entry " ++ desc.name ++ "\n" ++ tile.attention_gpu.renderKernel(desc, .cuda);
    break :blk s;
};

/// Row softmax over materialized scores (between the vendor score and value
/// GEMMs), F32 round-to-nearest subtract/add/divide, precise exponential,
/// halving shuffles; one warp or 1,024 threads per row
/// (`antfly_attention_softmax_training_f32` as the inference row
/// softmax).
pub fn scoreSoftmax(comptime threads: u32) attention.ScoreSoftmax {
    return .{ .name = @import("std").fmt.comptimePrint("antfly_attention_score_softmax_f32_t{d}", .{threads}), .threads = threads };
}

pub const score_softmax_source = "// native-program:entry " ++ scoreSoftmax(32).name ++ "\n" ++ tile.attention_gpu.renderScoreSoftmax(scoreSoftmax(32), .cuda) ++
    "// native-program:entry " ++ scoreSoftmax(1024).name ++ "\n" ++ tile.attention_gpu.renderScoreSoftmax(scoreSoftmax(1024), .cuda);

/// Flash rows at width 64: each warp owns 16 query rows (PTX m16n8k16),
/// query scaled by the caller then rounded to F16, keys row-major and values
/// transposed per 64-key tile, precise exponentials, per-lane denominators
/// folded at the end, reciprocal store. Four or eight warps per CTA
/// (`antfly_flash_attention_unmasked_f16_hd64_w4` / `_w8`).
pub fn flashRows(comptime warps: u32) attention.Attention {
    return .{
        .name = @import("std").fmt.comptimePrint("antfly_attention_flash_rows_f16_d64_w{d}", .{warps}),
        .head_dim = 64,
        .schedule = .{ .matrix_tile = .{ .query_rows = 16 * warps, .key_cols = 64, .warps = warps, .skew = 8, .accumulate = .warp_rows, .vector = 4 } },
        .storage = .{ .operand = .f16, .probabilities = .f16 },
        .mask = .{ .causal = .none },
        .scale = .{ .source = .param, .apply = .query },
        .softmax = .{ .finite_guard = true, .final = .reciprocal },
    };
}

pub const flash_rows_source = "// native-program:entry " ++ flashRows(4).name ++ "\n" ++ tile.attention_gpu.renderKernel(flashRows(4), .cuda) ++
    "// native-program:entry " ++ flashRows(8).name ++ "\n" ++ tile.attention_gpu.renderKernel(flashRows(8), .cuda);
