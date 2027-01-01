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

//! Tile attention: for each head h and query i,
//!   out[i, h] = softmax_j(scale * q[i, h] · k[j, g(h)]) · v[j, g(h)]
//! over keys j < tk, and with `causal`, j <= q_offset + i. Rows are token
//! rows with heads side by side (`ld_*` floats per row, head h at column
//! h * head_dim), which is the layout the projections produce. With
//! grouped-query attention, `kv_group` query heads share a key head:
//! g(h) = h / kv_group, and key and value rows hold heads / kv_group heads.
//! Over a KV cache, `tk` is the cache's live length and `ld_k` its row width,
//! so the live rows are read in place.
//!
//! Flash-style: keys are visited in tiles with an online softmax (running
//! max and sum, the same state as the RowReduce logsumexp channel), so the
//! score matrix is never stored.
//!
//! The fields after `kv_group` extend the description to encoder and
//! unmasked attention: physical layout, storage precisions with explicit
//! rounding points, padding/segment/ragged/window masks, additive or relative
//! bias, the score-scale association, dot-product and softmax arithmetic
//! contracts, a thread/warp/row/matrix schedule and split-K with a merge.
//! Their defaults are the original schedule above, which keeps its vector CPU
//! lowering and its rendered source. `attention_gpu.zig` renders extended
//! descriptions for CUDA and Metal, `runScalar` is their CPU lowering and
//! `reference` is the independent F64 oracle for every description. The
//! design is in docs/design/inference/attention-tile-descriptions.md.

const std = @import("std");
const vmath = @import("vmath.zig");
const parallel = @import("parallel.zig");

/// Storage precision of a buffer or of a value at a rounding point.
pub const Element = enum { f32, f16, bf16 };

/// Physical arrangement of Q, K, V and the output.
pub const Layout = enum {
    /// Token rows of `ld_*` elements, head h at column h * head_dim: the
    /// projection output. Batch b's rows follow batch b - 1's.
    token_major,
    /// Dense [batch, heads, tokens, head_dim] planes. `ld_*` is unused.
    head_major,
};

/// Head-major key storage: `rows` is [.., keys, head_dim]; `columns` is the
/// transposed [.., head_dim, keys] plane a score GEMM consumes directly.
pub const KeyOrder = enum { rows, columns };

/// `runtime` reads `Params.causal`; `always` specializes it on.
pub const Causal = enum { none, runtime, always };

/// Integer type of a padding mask. A zero entry masks its token.
pub const MaskElement = enum { i64, u32, u8 };

/// Key visibility. Every predicate below is ANDed. Masks index token rows:
/// `b * tk + j` (or `seq_starts[b] + j` with `ragged`).
pub const Mask = struct {
    causal: Causal = .runtime,
    /// Symmetric band: |q_offset + i - j| <= `Params.window`. A window at
    /// least as long as the keys admits every key.
    window: bool = false,
    key_padding: ?MaskElement = null,
    /// Self-attention only: a query whose own token is masked sees no key and
    /// writes zero. Reads the `key_padding` buffer at the query's token.
    query_padding: bool = false,
    /// Key j is visible to query i only within the same segment id
    /// (`segments[token row]`, U32).
    segments: bool = false,
    /// Packed variable-length batches: `seq_starts[b] .. seq_starts[b + 1]`
    /// are batch b's token rows; `tq`/`tk` are the longest length.
    ragged: bool = false,
};

/// Score bias, added after the scale.
pub const Bias = enum {
    none,
    /// `bias[b * bias_batch + h * bias_head + i * bias_query + j * bias_key]`.
    additive,
    /// `bias[h * (2R + 1) + clamp(j - (q_offset + i), -R, R) + R]` with
    /// R = `Params.relative_max`.
    relative,
};

pub const ScaleSource = union(enum) {
    param,
    rsqrt_head_dim,
    constant: f32,
};

/// Where the scale multiplies: the query before the dot (`query`), the
/// finished dot (`score`), or the dot with an unfused, round-to-nearest
/// multiply (`score_rn`).
pub const ScaleApply = enum { query, score, score_rn };

pub const Scale = struct {
    source: ScaleSource = .param,
    apply: ScaleApply = .query,
    /// Where a present bias fuses with the scale as `fma(dot, scale, bias)`
    /// (one rounding): never, or only in the maximum pass of a two-pass
    /// schedule (`thread_per_output`), as an original's compiler chose.
    fused_bias: FusedBias = .none,
};

pub const FusedBias = enum { none, max_pass };

/// Per-lane dot accumulation. `contract` writes `acc += a * b` and lets the
/// compiler fuse it (NVCC does); `fma` is an explicit fused multiply-add;
/// `separate_rn` rounds every product and every sum (`__fmul_rn`,
/// `__fadd_rn`; Metal turns contraction off for the expression).
pub const Accumulate = enum { contract, fma, separate_rn };

/// Warp/SIMD-group reduction tree: butterfly (`xor`, result in every lane)
/// or halving (`down`, result in lane 0, then broadcast).
pub const Shuffle = enum { xor, down };

/// How a lane walks the head dimension in a warp's lane-split dot:
/// `registers` stages the query in per-lane registers with tail guards;
/// `strided` loops `e = lane; e < head_dim; e += 32`, reading Q in place
/// through 64-bit row bases (the shape NVCC folds into immediate address
/// offsets). The products and their order are the same.
pub const DotLanes = enum { registers, strided };

pub const Dot = struct {
    accumulate: Accumulate = .contract,
    shuffle: Shuffle = .xor,
    lanes: DotLanes = .registers,
};

/// `precise` is `expf` / `precise::exp`; `fast` is `__expf` / `fast::exp`;
/// `exp2` folds log2(e) into the query scale and exponentiates with `exp2f`
/// (`warp_rows` with `row_tiles` or `prefetch` and the scale on the query
/// only). The CPU lowering evaluates all three with the same exponential.
pub const Exp = enum { precise, fast, exp2 };

/// Row-block maximum and denominator reductions over the staged scores:
/// thread 0 in key order (`serial`), lane-strided partials folded by warp
/// shuffles then across warps (`warp_partials`), or a shared halving tree
/// over `Softmax.tree_threads` threads (`tree`).
pub const Reduce = enum { serial, warp_partials, tree };

/// How `warp_partials` joins one partial per warp: a halving shuffle in warp
/// 0 (`shuffle`), adjacent pairs ((p0 + p1) + (p2 + p3)) (`pairwise`), or
/// left to right (`serial`).
pub const Combine = enum { shuffle, pairwise, serial };

/// `output` divides the accumulated P*V by the denominator at the store;
/// `probabilities` divides each probability first (no zero guard).
pub const Normalize = enum { output, probabilities };

/// Store of an `output`-normalized row: `acc / l` or `acc * (1 / l)`.
pub const Final = enum { divide, reciprocal };

pub const MaxInit = enum { neg_inf, lowest };

pub const Softmax = struct {
    exp: Exp = .precise,
    /// `isfinite(max) ? exp(x - max) : 0` for probabilities and corrections.
    finite_guard: bool = false,
    normalize: Normalize = .output,
    final: Final = .divide,
    max_init: MaxInit = .neg_inf,
    reduce: Reduce = .warp_partials,
    combine: Combine = .shuffle,
    /// `tree` reductions: threads that own the strided partials (0: all).
    tree_threads: u32 = 0,
    /// Round-to-nearest, unfused subtract/add/divide in the softmax.
    rn: bool = false,
    /// `normalize = .probabilities` with `final = .reciprocal`: each
    /// probability is multiplied by `1 / max(denominator, floor)` (zero: by
    /// `1 / denominator`).
    floor: f32 = 0,
};

/// Precisions. `q`/`k`/`v`/`out` are buffer element types. The two rounding
/// points are explicit: `operand` rounds Q, K and V where a matrix schedule
/// stages them (F16/BF16 MMA operands; F32 is no rounding), and
/// `probabilities` rounds each probability before it multiplies V. The
/// denominator always sums the unrounded F32 probabilities. Scores, the
/// running maximum and sum, and the output accumulator are F32.
pub const Storage = struct {
    q: Element = .f32,
    k: Element = .f32,
    v: Element = .f32,
    out: Element = .f32,
    operand: Element = .f32,
    probabilities: Element = .f32,
};

pub const ThreadPerOutput = struct { threads: u32 = 256 };

/// One block per (query, head): warps score keys `warp, warp + warps, ..`
/// into shared memory (at most `max_keys` per row), reduce, then threads
/// own output elements.
pub const RowBlock = struct {
    warps: u32 = 4,
    max_keys: u32 = 8192,
    dot: RowDot = .warp_per_key,
};

/// `warp_per_key`: each warp scores keys `warp, warp + warps, ..` with a
/// lane-split dot and a warp tree. `block_per_key`: the whole block scores
/// one key at a time, each thread striding the head dim, then a shared
/// halving tree over every thread.
/// `thread_per_key`: each thread scores whole keys `tid, tid + threads, ..`
/// with a serial dot; the softmax reductions are then the `tree` over every
/// thread of the block.
pub const RowDot = enum { warp_per_key, block_per_key, thread_per_key };

/// One block per `queries` consecutive query rows of one head, one warp
/// each. K and then V are staged through shared memory `key_tile` rows at a
/// time and shared by every warp; each warp keeps its row's scores (at most
/// `max_keys`) in shared memory and runs a two-pass softmax with no block
/// reduction. A `tree` reduction over `tree_threads` is folded per lane in
/// the halving order, so it equals the single-row block tree.
pub const QueryTile = struct {
    queries: u32 = 8,
    key_tile: u32 = 32,
    max_keys: u32 = 256,
    /// Nonzero: the kernel serves exactly this many keys (a multiple of
    /// `key_tile`, at most `max_keys`) and returns for any other length, so
    /// its key loops have constant trip counts, as the original fixed-length
    /// kernels did.
    fixed_keys: u32 = 0,
};

/// `shared`: WMMA (CUDA) or simdgroup matrices (Metal) with the output tile
/// in shared memory, rescaled there between key tiles. `registers`: CUDA PTX
/// m16n8k16 with `ldmatrix`, output fragments rescaled in registers.
/// `fragments`: CUDA WMMA with the output kept in accumulator fragments,
/// rescaled by a store/scale/reload through scratch that aliases the score
/// tile; probabilities are staged in registers and published after every
/// score read. Its arithmetic is the `shared` mode's.
/// `warp_rows`: CUDA PTX m16n8k16 flash rows. Each warp owns 16 query rows
/// end to end: query fragments in registers (scaled at the F16 operand
/// rounding when `scale.apply = .query`), keys staged row-major and values
/// transposed per key tile, scores, the online state and the output in F32
/// registers, probabilities packed to F16 as the P*V operand. A row with no
/// finite score so far subtracts zero (`finite_guard`); each lane keeps a
/// partial denominator (pairs of probabilities summed first) folded by
/// butterfly shuffles at the end.
/// `simd_rows`: Metal simdgroup-matrix flash rows. Every 8 query rows form a
/// row tile served by `G = 8 * warps / query_rows` simdgroups (1, 2, 4 or
/// 8): query fragments in registers (scaled at the F16 operand rounding),
/// keys and values staged as F16 per key tile and shared by every
/// simdgroup, simdgroup `c` of a tile computing the score blocks of key
/// columns `c, c + G, ...` and owning the output columns `c, c + G, ...`
/// in F32 registers. Each 8 x `key_cols` score block is published to
/// row-tile scratch for a `4G`-lanes-per-row softmax, and the output
/// fragments are rescaled by a diagonal-matrix multiply. Threadgroup memory
/// is static (at most 32 KiB).
pub const MatrixAccumulate = enum { shared, registers, fragments, warp_rows, simd_rows };

/// One block per `query_rows` queries of one head; keys in `key_cols`
/// tiles with an online softmax. Rows in shared memory are padded by `skew`
/// elements against bank conflicts.
pub const MatrixTile = struct {
    query_rows: u32 = 32,
    key_cols: u32 = 64,
    warps: u32 = 8,
    skew: u32 = 8,
    accumulate: MatrixAccumulate = .shared,
    /// Elements per global access in a `warp_rows` tile: 1, or 4 (K/V staged
    /// four elements at a time, query pairs and F32 output pairs two at a
    /// time). Width 4 needs a head width divisible by 4, buffers aligned to
    /// four elements and leading dimensions divisible by 4; the values are
    /// unchanged. In a
    /// `simd_rows` tile width 4 stages Q, K and V as packed four-element
    /// loads of any storage element (leading dimensions and buffer offsets
    /// divisible by 4); the values are unchanged.
    vector: u32 = 1,
    /// `warp_rows` with `vector = 4`: values staged row-major and both
    /// products' B fragments read with `ldmatrix` (x4, transposed for the
    /// values). The fragments hold the same values; sums are unchanged.
    ldmatrix: bool = false,
    /// `warp_rows`: 16-row MMA tiles each warp owns (`query_rows = 16 *
    /// row_tiles * warps`). Every B fragment read from shared memory feeds
    /// `row_tiles` products; each row's arithmetic is unchanged.
    row_tiles: u32 = 1,
    /// `warp_rows` with `vector = 4` and `ldmatrix`: two shared K/V buffers.
    /// The next key tile is loaded into registers while the current one is
    /// multiplied, then written to the other buffer: one barrier per tile.
    /// The staged values are unchanged.
    prefetch: bool = false,
    /// `warp_rows` with `row_tiles` or `prefetch`: a warp skips rescaling its
    /// output when no row's maximum moved (every correction is exactly 1), so
    /// the output is unchanged.
    skip_rescale: bool = false,
    /// `prefetch` over F16 key and value buffers (CUDA, sm_80): the next key
    /// tile is copied global to shared memory with `cp.async` (16 bytes per
    /// copy, zero-filled past the keys or at padded keys) into the other
    /// buffer while the current one is multiplied, instead of going through
    /// registers. The staged values, and so the output, are the register
    /// prefetch's; the registers it frees let more blocks share an SM.
    async_copy: bool = false,
};

/// One workgroup per `queries` query rows of one head, `queries * keys`
/// threads. Each key tile, every thread scores one (query, key) pair into
/// workgroup memory; then each query row folds the tile into its online
/// softmax in key order, its threads owning the strided output columns
/// `tx, tx + keys, ..` of a head (at most `headDimCap / keys` each). Every
/// reduction goes through workgroup memory, so it runs on any WebGPU
/// adapter (no subgroup operations).
pub const KeyTile = struct {
    queries: u32 = 16,
    keys: u32 = 16,
};

pub const Schedule = union(enum) {
    /// The original schedule: one SIMD-group per query row, online softmax
    /// per key, lanes own head-dim elements.
    warp_per_query,
    /// One thread per output element; scores recomputed in two passes.
    thread_per_output: ThreadPerOutput,
    row_block: RowBlock,
    query_tile: QueryTile,
    matrix_tile: MatrixTile,
    key_tile: KeyTile,
};

/// Split-K: keys in chunks of `keys`; the stage publishes one record of
/// `head_dim + 2` floats (unnormalized P*V, maximum, denominator) per
/// (batch, query, head, split) and the merge joins them in split order.
pub const Split = struct { keys: u32 };

/// An additional score term from relative positions. `shifted` adds
/// `q_position[i] . positions[tk - 1 - i + j]` to the content dot
/// (FastConformer's shifted relative positions): `q_position` is laid out
/// like Q and `positions` (2 * tk - 1 rows) like K, with the query head's
/// columns. The two products of a head element accumulate together, in
/// element order.
/// `disentangled` adds DeBERTa's two relative terms to the content dot:
/// `q_i . key_positions[rel] + query_positions[rel] . k_j` with
/// `rel = i - j + tk - 1` (2 * tk - 1 position rows laid out like Q). The
/// content, content-to-position and position-to-content products keep
/// separate accumulators, summed in that order.
pub const Position = enum { none, shifted, disentangled };

/// Packed key storage. `polar4`: two 4-bit codes per byte, low nibble
/// first, `code / 7.5 - 1`. `turbo3`: 3-bit codes `code / 3.5 - 1` packed
/// LSB-first across each row's bytes, then one 32-bit residual sign sketch
/// per key head; the score adds `0.125 / 32 * sum_p sign_p * (r_p . q)`
/// with deterministic random sign projections `r_p`. Keys are byte rows
/// (`Args.packed_keys`).
pub const KeyCodec = enum { none, polar4, turbo3 };

pub const Attention = struct {
    name: []const u8,
    /// Zero: read at run time (`Params.head_dim`, `Args.head_dim`), at most
    /// `max_head_dim`.
    head_dim: u32,
    max_head_dim: u32 = 0,
    /// GPU: SIMD-groups (one query row each) per block.
    queries_per_block: u32 = 4,
    /// Query heads per key head (grouped-query attention). Zero: read at
    /// run time, `heads / kv_heads` (`Args.kv_heads`; the `key_tile` and
    /// thread-per-key row schedules only).
    kv_group: u32 = 1,
    position: Position = .none,
    key_codec: KeyCodec = .none,
    layout: Layout = .token_major,
    key_order: KeyOrder = .rows,
    storage: Storage = .{},
    mask: Mask = .{},
    bias: Bias = .none,
    /// The bias buffer may be absent: `Params.bias_present` selects it at
    /// run time.
    optional_bias: bool = false,
    scale: Scale = .{},
    dot: Dot = .{},
    softmax: Softmax = .{ .final = .reciprocal },
    schedule: Schedule = .warp_per_query,
    split: ?Split = null,

    /// True when only the original fields are set: the vector CPU lowering
    /// and the original rendered source apply.
    pub fn isOriginal(comptime att: Attention) bool {
        const d: Attention = .{ .name = att.name, .head_dim = att.head_dim, .queries_per_block = att.queries_per_block, .kv_group = att.kv_group };
        return std.meta.eql(att.layout, d.layout) and std.meta.eql(att.key_order, d.key_order) and
            std.meta.eql(att.storage, d.storage) and std.meta.eql(att.mask, d.mask) and att.bias == d.bias and !att.optional_bias and att.max_head_dim == 0 and att.head_dim != 0 and
            std.meta.eql(att.scale, d.scale) and std.meta.eql(att.dot, d.dot) and std.meta.eql(att.softmax, d.softmax) and
            std.meta.eql(att.schedule, d.schedule) and att.split == null;
    }

    pub fn kvHeads(comptime att: Attention, heads: usize) usize {
        return heads / att.kv_group;
    }

    /// Largest head dimension the kernel holds in registers.
    pub fn headDimCap(att: Attention) u32 {
        return if (att.head_dim == 0) att.max_head_dim else att.head_dim;
    }

    /// The same description specialized to `layout` (and `key_order`),
    /// named `<name>_<layout>`: one export per layout replaces a runtime
    /// layout flag.
    pub fn withLayout(comptime att: Attention, comptime layout: Layout, comptime key_order: KeyOrder) Attention {
        var out = att;
        out.layout = layout;
        out.key_order = key_order;
        out.name = att.name ++ "_" ++ @tagName(layout) ++ (if (key_order == .columns) "_key_columns" else "");
        return out;
    }
};

pub const ValidationError = error{
    EmptyHeadDim,
    EmptyGroup,
    MatrixHeadDim,
    MatrixTileShape,
    MatrixWarps,
    MatrixOperand,
    MatrixProbabilities,
    MatrixMaxInit,
    MatrixSplit,
    RegistersShape,
    SplitNormalize,
    SplitKeys,
    ThreadSplit,
    ThreadNormalize,
    RaggedLayout,
    QueryPaddingWithoutMask,
    KeyColumnsLayout,
    RowBlockWarps,
    TreeThreads,
    RuntimeHeadDim,
    QueryTileShape,
    QueryTileSplit,
    /// A `key_tile` workgroup is at most 1,024 threads, its key count divides
    /// the head capacity, and it has no split or bias.
    KeyTileShape,
    /// Position terms are token-major `key_tile` (shifted) or thread-per-key
    /// row (disentangled) descriptions without grouped heads.
    PositionTerm,
    /// Packed keys are token-major thread-per-key rows.
    KeyCodec,
    /// `Dot.lanes = .strided` serves the row-block warp dot, with the scale
    /// on the score.
    StridedLanes,
    /// `simd_rows` tiles: F16 operands, row tiles of 8 query rows served by
    /// 1, 2, 4 or 8 simdgroups, key tiles a multiple of 32 and of 8 per simdgroup
    /// of a row tile, a fixed head width divisible by 8, the scale on the query, no
    /// mask or bias but ragged segments, and at most 32 KiB of threadgroup memory.
    SimdRowsShape,
    /// `MatrixTile.vector = 4` is a `warp_rows` or `simd_rows` tile with a
    /// head width divisible by 4.
    MatrixVector,
    OptionalBias,
    FragmentsShape,
    WarpRowsShape,
};

/// Checks a description. Renderers call this at comptime.
pub fn validate(att: Attention) ValidationError!void {
    if (att.head_dim == 0 and att.max_head_dim == 0) return error.EmptyHeadDim;
    if (att.headDimCap() > max_head_dim) return error.RuntimeHeadDim;
    const runtime_groups = att.schedule == .key_tile or (att.schedule == .row_block and att.schedule.row_block.dot == .thread_per_key);
    if (att.kv_group == 0 and !runtime_groups) return error.EmptyGroup;
    if (att.position == .shifted and (att.schedule != .key_tile or att.layout != .token_major or att.kv_group != 1)) return error.PositionTerm;
    if (att.position == .disentangled and (att.schedule != .row_block or att.schedule.row_block.dot != .thread_per_key or att.layout != .token_major or att.kv_group != 1)) return error.PositionTerm;
    if (att.key_codec != .none and (att.schedule != .row_block or att.schedule.row_block.dot != .thread_per_key or att.layout != .token_major or att.position != .none)) return error.KeyCodec;
    if (att.optional_bias and att.bias == .none) return error.OptionalBias;
    if (att.head_dim == 0 and att.schedule == .matrix_tile) return error.RuntimeHeadDim;
    if (att.mask.ragged and att.layout != .token_major) return error.RaggedLayout;
    if (att.mask.query_padding and att.mask.key_padding == null) return error.QueryPaddingWithoutMask;
    if (att.key_order == .columns and att.layout != .head_major) return error.KeyColumnsLayout;
    if (att.schedule == .matrix_tile and att.schedule.matrix_tile.vector != 1) {
        const m = att.schedule.matrix_tile;
        if (m.vector != 4 or !(m.accumulate == .warp_rows or m.accumulate == .simd_rows) or att.head_dim % 4 != 0) return error.MatrixVector;
        if (m.ldmatrix and m.accumulate != .warp_rows) return error.MatrixVector;
    }
    if (att.softmax.exp == .exp2 and att.schedule != .matrix_tile) return error.WarpRowsShape;
    if (att.dot.lanes == .strided) {
        const row_warp = att.schedule == .row_block and att.schedule.row_block.dot == .warp_per_key;
        if (!row_warp or att.scale.apply == .query or att.dot.accumulate == .separate_rn) return error.StridedLanes;
    }
    if (att.split) |s| {
        if (s.keys == 0) return error.SplitKeys;
        if (att.softmax.normalize != .output) return error.SplitNormalize;
    }
    switch (att.schedule) {
        .warp_per_query => {},
        .thread_per_output => {
            if (att.split != null) return error.ThreadSplit;
            if (att.softmax.normalize != .output) return error.ThreadNormalize;
        },
        .row_block => |r| {
            if (r.warps == 0 or r.warps > 32) return error.RowBlockWarps;
            if (att.softmax.reduce == .tree) {
                const t = if (att.softmax.tree_threads == 0) r.warps * 32 else att.softmax.tree_threads;
                if (t > r.warps * 32 or !std.math.isPowerOfTwo(t)) return error.TreeThreads;
            }
        },
        .query_tile => |t| {
            if (t.queries == 0 or t.queries > 32 or t.key_tile == 0 or t.max_keys == 0) return error.QueryTileShape;
            if (t.fixed_keys != 0 and (t.fixed_keys % t.key_tile != 0 or t.fixed_keys > t.max_keys)) return error.QueryTileShape;
            if (att.split != null) return error.QueryTileSplit;
            if (att.softmax.reduce == .tree and (att.softmax.tree_threads < 32 or att.softmax.tree_threads % 32 != 0 or !std.math.isPowerOfTwo(att.softmax.tree_threads))) return error.TreeThreads;
        },
        .key_tile => |t| {
            if (t.queries == 0 or t.keys == 0 or t.queries * t.keys > 1024 or att.headDimCap() % t.keys != 0) return error.KeyTileShape;
            if (att.split != null or att.bias != .none or att.layout != .token_major) return error.KeyTileShape;
        },
        .matrix_tile => |m| {
            if (m.accumulate != .shared and m.accumulate != .warp_rows and m.accumulate != .simd_rows and att.head_dim % 16 != 0) return error.MatrixHeadDim;
            if ((m.accumulate != .simd_rows and m.query_rows % 16 != 0) or m.key_cols % 32 != 0 or m.query_rows == 0) return error.MatrixTileShape;
            if (m.warps == 0 or m.warps > 32 or m.query_rows % m.warps != 0) return error.MatrixWarps;
            if (att.storage.operand == .f32) return error.MatrixOperand;
            if (att.storage.probabilities != att.storage.operand) return error.MatrixProbabilities;
            if (att.softmax.max_init != .neg_inf or !att.softmax.finite_guard) return error.MatrixMaxInit;
            if (att.split != null) return error.MatrixSplit;
            if (m.accumulate == .registers and (att.storage.operand != .f16 or m.warps != 2 * (m.query_rows / 16) or att.head_dim % 32 != 0))
                return error.RegistersShape;
            if (m.accumulate == .warp_rows and (att.storage.operand != .f16 or m.row_tiles == 0 or m.query_rows != 16 * m.row_tiles * m.warps or m.key_cols % 16 != 0))
                return error.WarpRowsShape;
            // Several row tiles and prefetch are rendered for the ldmatrix
            // form only, with the scale on the query and no bias, causality
            // or window (key padding is kept).
            if ((m.row_tiles != 1 or m.prefetch) and (m.accumulate != .warp_rows or m.vector != 4 or !m.ldmatrix or att.scale.apply != .query or
                att.bias != .none or att.mask.causal != .none or att.mask.window or att.mask.segments or att.mask.query_padding or att.mask.ragged or
                (m.key_cols * matrixHeadDim(att) / 4) % (32 * m.warps) != 0))
                return error.WarpRowsShape;
            if ((m.skip_rescale or att.softmax.exp == .exp2) and (m.accumulate != .warp_rows or (m.row_tiles == 1 and !m.prefetch)))
                return error.WarpRowsShape;
            // Asynchronous copies move whole 16-byte groups of eight stored
            // F16 values: no padded head columns, and every thread copies
            // the same number of groups per tile.
            if (m.async_copy and (!m.prefetch or att.storage.k != .f16 or att.storage.v != .f16 or matrixHeadDim(att) != att.head_dim or
                (m.key_cols * att.head_dim / 8) % (32 * m.warps) != 0))
                return error.WarpRowsShape;
            if (m.accumulate == .simd_rows and (att.storage.operand != .f16 or m.query_rows == 0 or m.query_rows % 8 != 0 or (8 * m.warps) % m.query_rows != 0 or
                !std.math.isPowerOfTwo(8 * m.warps / m.query_rows) or 8 * m.warps / m.query_rows > 8 or m.key_cols % 32 != 0 or m.key_cols % (8 * (8 * m.warps / m.query_rows)) != 0 or
                att.head_dim == 0 or att.head_dim % 8 != 0 or att.scale.apply != .query or att.mask.key_padding != null or att.mask.causal != .none or
                att.mask.window or att.mask.segments or att.bias != .none or simdRowsBytes(att) > 32768))
                return error.SimdRowsShape;
            if (m.accumulate == .fragments and ((m.query_rows / 16) * (att.head_dim / 16) % m.warps != 0 or m.warps % (att.head_dim / 16) != 0))
                return error.FragmentsShape;
        },
    }
}

/// Launch record shared by every rendered extended kernel: CUDA passes it by
/// value, Metal as `constant&` after the buffers.
pub const Params = extern struct {
    batch: u32,
    tq: u32,
    tk: u32,
    heads: u32,
    ld_q: u32 = 0,
    ld_k: u32 = 0,
    ld_v: u32 = 0,
    ld_o: u32 = 0,
    causal: u32 = 0,
    q_offset: u32 = 0,
    window: u32 = 0,
    relative_max: u32 = 0,
    bias_batch: u32 = 0,
    bias_head: u32 = 0,
    bias_query: u32 = 0,
    bias_key: u32 = 0,
    splits: u32 = 1,
    /// Runtime head dimension (descriptions with `head_dim = 0`).
    head_dim: u32 = 0,
    bias_present: u32 = 1,
    scale: f32 = 1,
};

pub const Launch = struct {
    grid: [3]u32,
    threads: u32,
    /// Dynamic shared / threadgroup memory.
    shared_bytes: u32,
};

fn ceilDiv(a: u32, b: u32) u32 {
    return (a + b - 1) / b;
}

pub fn splitCount(comptime att: Attention, tk: u32) u32 {
    return if (att.split) |s| @max(1, ceilDiv(tk, s.keys)) else 1;
}

/// Floats in the split-K partial buffer.
pub fn partialFloats(comptime att: Attention, p: Params) usize {
    const d: usize = if (att.head_dim == 0) p.head_dim else att.head_dim;
    return @as(usize, p.batch) * p.tq * p.heads * p.splits * (d + 2);
}

/// Shared-memory layout of the `shared` matrix schedule, in bytes from the
/// start of dynamic shared memory.
pub const MatrixShared = struct {
    pitch: u32,
    q: u32,
    k: u32,
    v: u32,
    probabilities: u32,
    scores: u32,
    output: u32,
    maximum: u32,
    denominator: u32,
    alpha: u32,
    total: u32,
};

/// Head dimension of the matrix tiles: rounded up to 16, padded with zero
/// columns that are staged but never stored.
pub fn matrixHeadDim(att: Attention) u32 {
    return (att.head_dim + 15) / 16 * 16;
}

/// Static threadgroup bytes of a `simd_rows` tile: F16 key and value tiles
/// (pitch head + 8), per-row-tile F16 probabilities, F32 score/output
/// scratch (which also stages the queries) and 8 x 8 F32 diagonals.
pub fn simdRowsBytes(att: Attention) u32 {
    const m = att.schedule.matrix_tile;
    const pitch = att.head_dim + 8;
    const scratch: u32 = @max(m.key_cols, att.head_dim);
    return 2 * m.key_cols * pitch * 2 + m.query_rows * m.key_cols * 2 + m.query_rows * scratch * 4 + (m.query_rows / 8) * 64 * 4;
}

pub fn matrixShared(comptime att: Attention) MatrixShared {
    const m = att.schedule.matrix_tile;
    const pitch = matrixHeadDim(att) + m.skew;
    // WMMA and simdgroup loads need 32-byte aligned tile origins.
    const align32 = struct {
        fn f(x: u32) u32 {
            return (x + 31) & ~@as(u32, 31);
        }
    }.f;
    const q: u32 = 0;
    const k = align32(q + m.query_rows * pitch * 2);
    const v = align32(k + m.key_cols * pitch * 2);
    const probabilities = align32(v + m.key_cols * pitch * 2);
    if (m.accumulate == .simd_rows) {
        const total = simdRowsBytes(att);
        return .{ .pitch = pitch, .q = 0, .k = 0, .v = 0, .probabilities = total, .scores = total, .output = total, .maximum = total, .denominator = total, .alpha = total, .total = total };
    }
    if (m.accumulate == .warp_rows) {
        // Keys row-major (pitch head + skew), values transposed (pitch keys + 8).
        const v_off = align32(m.key_cols * pitch * 2);
        const v_bytes = if (m.ldmatrix) m.key_cols * pitch * 2 else matrixHeadDim(att) * (m.key_cols + 8) * 2;
        // With prefetch a second key/value pair follows the first.
        const total = align32(v_off + v_bytes) * @as(u32, if (m.prefetch) 2 else 1);
        return .{ .pitch = pitch, .q = 0, .k = 0, .v = v_off, .probabilities = total, .scores = total, .output = total, .maximum = total, .denominator = total, .alpha = total, .total = total };
    }
    const prob_pitch: u32 = switch (m.accumulate) {
        .registers, .fragments => m.key_cols + 8,
        .shared => m.key_cols,
        .warp_rows, .simd_rows => unreachable,
    };
    if (m.accumulate == .fragments) {
        // Scores (pitch key_cols + 4) alias the probabilities and the
        // rescale scratch, which follows them.
        const score_pitch = m.key_cols + 4;
        const rows_per_pass = (m.warps / (att.head_dim / 16)) * 16;
        const scratch = align32(probabilities + m.query_rows * prob_pitch * 2);
        const end = @max(probabilities + m.query_rows * score_pitch * 4, scratch + rows_per_pass * score_pitch * 4);
        const maximum = align32(end);
        return .{ .pitch = pitch, .q = q, .k = k, .v = v, .probabilities = probabilities, .scores = probabilities, .output = scratch, .maximum = maximum, .denominator = maximum + m.query_rows * 4, .alpha = maximum + 2 * m.query_rows * 4, .total = align32(maximum + 3 * m.query_rows * 4) };
    }
    const scores = align32(probabilities + m.query_rows * prob_pitch * 2);
    const scores_bytes: u32 = if (m.accumulate == .registers) 0 else m.query_rows * m.key_cols * 4;
    const output = align32(scores + scores_bytes);
    const output_bytes: u32 = if (m.accumulate == .registers) 0 else m.query_rows * matrixHeadDim(att) * 4;
    const maximum = align32(output + output_bytes);
    const denominator = maximum + m.query_rows * 4;
    const alpha = denominator + m.query_rows * 4;
    return .{ .pitch = pitch, .q = q, .k = k, .v = v, .probabilities = probabilities, .scores = scores, .output = output, .maximum = maximum, .denominator = denominator, .alpha = alpha, .total = align32(alpha + m.query_rows * 4) };
}

/// Grid, threads and dynamic shared memory of the stage kernel. `p.splits`
/// must be `splitCount(att, p.tk)`.
/// A CUDA matrix tile of at most 48 KiB declares its shared memory
/// statically, as the hand-written tiles did (NVCC schedules the fixed
/// addresses better); larger tiles stay dynamic.
pub fn cudaStaticShared(comptime att: Attention) bool {
    return att.schedule == .matrix_tile and matrixShared(att).total <= 48 * 1024;
}

/// `launch` for the CUDA lowering: no dynamic shared bytes when the tile is
/// static (`cudaStaticShared`).
pub fn cudaLaunch(comptime att: Attention, p: Params) Launch {
    var l = launch(att, p);
    if (comptime cudaStaticShared(att)) l.shared_bytes = 0;
    return l;
}

pub fn launch(comptime att: Attention, p: Params) Launch {
    return switch (att.schedule) {
        .warp_per_query => .{ .grid = .{ ceilDiv(p.tq, att.queries_per_block), p.heads, p.batch * p.splits }, .threads = 32 * att.queries_per_block, .shared_bytes = 0 },
        .thread_per_output => |t| .{ .grid = .{ ceilDiv(p.batch * p.tq * p.heads * (if (att.head_dim == 0) p.head_dim else att.head_dim), t.threads), 1, 1 }, .threads = t.threads, .shared_bytes = 0 },
        .query_tile => |t| .{ .grid = .{ ceilDiv(p.tq, t.queries), p.heads, p.batch }, .threads = 32 * t.queries, .shared_bytes = 0 },
        .row_block => |r| blk: {
            var span = if (att.split) |s| @min(p.tk, s.keys) else p.tk;
            if (att.mask.window and p.window < p.tk) span = @min(span, 2 * p.window + 1);
            break :blk .{ .grid = .{ p.tq, p.heads, p.batch * p.splits }, .threads = 32 * r.warps, .shared_bytes = 4 * @as(u32, @min(span, r.max_keys)) };
        },
        .matrix_tile => |m| .{ .grid = .{ ceilDiv(p.tq, m.query_rows), p.heads, p.batch }, .threads = 32 * m.warps, .shared_bytes = if (m.accumulate == .simd_rows) 0 else matrixShared(att).total },
        .key_tile => |t| .{ .grid = .{ ceilDiv(p.tq, t.queries), p.heads, p.batch }, .threads = t.queries * t.keys, .shared_bytes = 4 * t.queries * t.keys },
    };
}

/// Split-K merge: one SIMD-group per (query, head, batch).
pub fn mergeLaunch(p: Params) Launch {
    return .{ .grid = .{ p.tq, p.heads, p.batch }, .threads = 32, .shared_bytes = 0 };
}

pub const Args = struct {
    q: []const f32,
    k: []const f32,
    v: []const f32,
    out: []f32,
    tq: usize,
    tk: usize,
    heads: usize,
    ld_q: usize,
    ld_k: usize,
    ld_v: usize,
    ld_o: usize,
    scale: f32,
    causal: bool = false,
    /// Absolute position of query 0 (causal masking).
    q_offset: usize = 0,
    batch: usize = 1,
    key_mask: ?[]const i64 = null,
    segments: ?[]const u32 = null,
    seq_starts: ?[]const u32 = null,
    bias: ?[]const f32 = null,
    /// Batch, head, query and key strides of an additive bias.
    bias_strides: [4]usize = .{ 0, 0, 0, 0 },
    relative_max: usize = 0,
    window: usize = 0,
    /// Runtime head dimension (descriptions with `head_dim = 0`).
    head_dim: usize = 0,
    /// `optional_bias` descriptions: the bias is applied only when set.
    bias_present: bool = true,
    /// `kv_group = 0` descriptions: key heads.
    kv_heads: usize = 0,
    /// `position = .shifted`: the position query (Q's layout) and the
    /// relative position rows (K's layout, 2 * tk - 1 rows).
    q_position: ?[]const f32 = null,
    positions: ?[]const f32 = null,
    /// `position = .disentangled`: the key-position rows (c2p) and the
    /// query-position rows (p2c), each 2 * tk - 1 rows laid out like Q.
    key_positions: ?[]const f32 = null,
    query_positions: ?[]const f32 = null,
    /// Key codecs other than `.none`: the packed key rows, `key_row_bytes`
    /// each, in token-row order.
    packed_keys: ?[]const u8 = null,
    key_row_bytes: usize = 0,
};

/// Decoded packed key element e of key head g in token row `row`.
fn packedKey(comptime att: Attention, a: Args, row: usize, g: usize, e: usize) f32 {
    const keys = a.packed_keys.?;
    const value_index = g * dim(att, a) + e;
    const base = row * a.key_row_bytes;
    switch (att.key_codec) {
        .none => unreachable,
        .polar4 => {
            const byte = keys[base + value_index / 2];
            const code: u32 = if (value_index % 2 == 1) (byte >> 4) & 0x0f else byte & 0x0f;
            return @as(f32, @floatFromInt(code)) / 7.5 - 1.0;
        },
        .turbo3 => {
            const bit = value_index * 3;
            const at = base + bit / 8;
            const shift: u5 = @intCast(bit % 8);
            var bits: u32 = @as(u32, keys[at]) >> shift;
            if (shift > 5) bits |= @as(u32, keys[at + 1]) << @intCast(8 - @as(u32, shift));
            return @as(f32, @floatFromInt(bits & 7)) / 3.5 - 1.0;
        },
    }
}

/// turbo3's deterministic projection sign of (key head, projection, element).
fn turboSign(head: usize, projection: usize, element: usize) f32 {
    var x: u64 = (@as(u64, head) + 1) *% 0x9e3779b97f4a7c15;
    x ^= (@as(u64, projection) + 1) *% 0xbf58476d1ce4e5b9;
    x ^= (@as(u64, element) + 1) *% 0x94d049bb133111eb;
    x ^= x >> 30;
    x *%= 0xbf58476d1ce4e5b9;
    x ^= x >> 27;
    x *%= 0x94d049bb133111eb;
    x ^= x >> 31;
    return if (x & 1 == 0) 1.0 else -1.0;
}

/// turbo3's residual term of key token row `row`, key head g, query (b, h, i).
fn turboResidual(comptime att: Attention, a: Args, r: Rows, b: usize, h: usize, i: usize, row: usize, g: usize) f64 {
    const keys = a.packed_keys.?;
    const kv_heads = kvHeadCount(att, a);
    const base_bytes = (kv_heads * dim(att, a) * 3 + 7) / 8;
    const residual = row * a.key_row_bytes + base_bytes;
    var sum: f64 = 0;
    for (0..32) |p| {
        var projected: f64 = 0;
        for (0..dim(att, a)) |e| projected += @as(f64, turboSign(g, p, e)) * a.q[qIndex(att, a, r, b, h, i, e)];
        const bit_index = g * 32 + p;
        const bit = (keys[residual + bit_index / 8] >> @intCast(bit_index % 8)) & 1;
        sum += (if (bit != 0) projected else -projected);
    }
    return 0.125 * sum / 32.0;
}

/// Key head of query head h.
fn group(comptime att: Attention, a: Args, h: usize) usize {
    return if (att.kv_group == 0) h / (a.heads / a.kv_heads) else h / att.kv_group;
}

fn kvHeadCount(comptime att: Attention, a: Args) usize {
    return if (att.kv_group == 0) a.kv_heads else a.heads / att.kv_group;
}

fn dim(comptime att: Attention, a: Args) usize {
    return if (att.head_dim == 0) a.head_dim else att.head_dim;
}

fn keyLimit(a: Args, i: usize) usize {
    return if (a.causal) @min(a.tk, a.q_offset + i + 1) else a.tk;
}

/// Lengths and token-row bases of batch b.
const Rows = struct { q_len: usize, k_len: usize, q_base: usize, k_base: usize };

fn rows(comptime att: Attention, a: Args, b: usize) Rows {
    if (att.mask.ragged) {
        const s = a.seq_starts.?;
        const n = s[b + 1] - s[b];
        return .{ .q_len = n, .k_len = n, .q_base = s[b], .k_base = s[b] };
    }
    return .{ .q_len = a.tq, .k_len = a.tk, .q_base = b * a.tq, .k_base = b * a.tk };
}

fn qIndex(comptime att: Attention, a: Args, r: Rows, b: usize, h: usize, i: usize, e: usize) usize {
    return switch (att.layout) {
        .token_major => (r.q_base + i) * a.ld_q + h * dim(att, a) + e,
        .head_major => ((b * a.heads + h) * a.tq + i) * dim(att, a) + e,
    };
}

fn kIndex(comptime att: Attention, a: Args, r: Rows, b: usize, g: usize, j: usize, e: usize) usize {
    return switch (att.layout) {
        .token_major => (r.k_base + j) * a.ld_k + g * dim(att, a) + e,
        .head_major => switch (att.key_order) {
            .rows => ((b * kvHeadCount(att, a) + g) * a.tk + j) * dim(att, a) + e,
            .columns => ((b * kvHeadCount(att, a) + g) * dim(att, a) + e) * a.tk + j,
        },
    };
}

fn vIndex(comptime att: Attention, a: Args, r: Rows, b: usize, g: usize, j: usize, e: usize) usize {
    return switch (att.layout) {
        .token_major => (r.k_base + j) * a.ld_v + g * dim(att, a) + e,
        .head_major => ((b * kvHeadCount(att, a) + g) * a.tk + j) * dim(att, a) + e,
    };
}

fn oIndex(comptime att: Attention, a: Args, r: Rows, b: usize, h: usize, i: usize, e: usize) usize {
    return switch (att.layout) {
        .token_major => (r.q_base + i) * a.ld_o + h * dim(att, a) + e,
        .head_major => ((b * a.heads + h) * a.tq + i) * dim(att, a) + e,
    };
}

fn visible(comptime att: Attention, a: Args, r: Rows, i: usize, j: usize) bool {
    if (j >= r.k_len) return false;
    const qpos = a.q_offset + i;
    const causal = switch (att.mask.causal) {
        .none => false,
        .runtime => a.causal,
        .always => true,
    };
    if (causal and j > qpos) return false;
    if (att.mask.window and (if (qpos > j) qpos - j else j - qpos) > a.window) return false;
    if (att.mask.key_padding != null) {
        if (a.key_mask) |m| if (m[r.k_base + j] == 0) return false;
    }
    if (att.mask.query_padding) {
        if (a.key_mask) |m| if (m[r.k_base + i] == 0) return false;
    }
    if (att.mask.segments and a.segments.?[r.q_base + i] != a.segments.?[r.k_base + j]) return false;
    return true;
}

fn biasValue(comptime att: Attention, a: Args, b: usize, h: usize, i: usize, j: usize) f32 {
    if (att.optional_bias and !a.bias_present) return 0;
    return switch (att.bias) {
        .none => 0,
        .additive => a.bias.?[b * a.bias_strides[0] + h * a.bias_strides[1] + i * a.bias_strides[2] + j * a.bias_strides[3]],
        .relative => blk: {
            const rmax: isize = @intCast(a.relative_max);
            const d = std.math.clamp(@as(isize, @intCast(j)) - @as(isize, @intCast(a.q_offset + i)), -rmax, rmax);
            break :blk a.bias.?[h * @as(usize, @intCast(2 * rmax + 1)) + @as(usize, @intCast(d + rmax))];
        },
    };
}

fn scaleValue(comptime att: Attention, a: Args) f32 {
    return switch (att.scale.source) {
        .param => a.scale,
        .rsqrt_head_dim => 1.0 / @sqrt(@as(f32, @floatFromInt(dim(att, a)))),
        .constant => |c| c,
    };
}

/// Independent F64 oracle: the logical attention of the description
/// (layout, masks, bias, scale), with no schedule, rounding point or
/// reduction order. A query with no visible key writes zero. Scores are
/// recomputed per pass, so it needs no allocation.
pub fn reference(comptime att: Attention, a: Args) !void {
    const d = dim(att, a);
    const scale: f64 = scaleValue(att, a);
    const Score = struct {
        fn f(r: Rows, b: usize, h: usize, i: usize, j: usize, args: Args, s: f64) f64 {
            const g = group(att, args, h);
            var acc: f64 = 0;
            for (0..dim(att, args)) |e| {
                const kv: f64 = if (att.key_codec != .none) packedKey(att, args, r.k_base + j, g, e) else args.k[kIndex(att, args, r, b, g, j, e)];
                acc += @as(f64, args.q[qIndex(att, args, r, b, h, i, e)]) * kv;
                if (att.position == .shifted) acc += @as(f64, args.q_position.?[qIndex(att, args, r, b, h, i, e)]) * args.positions.?[(args.tk - 1 - i + j) * args.ld_k + h * dim(att, args) + e];
                if (att.position == .disentangled) {
                    const rel = (i + args.tk - 1 - j) * args.ld_q + h * dim(att, args) + e;
                    acc += @as(f64, args.q[qIndex(att, args, r, b, h, i, e)]) * args.key_positions.?[rel];
                    acc += @as(f64, args.query_positions.?[rel]) * args.k[kIndex(att, args, r, b, g, j, e)];
                }
            }
            if (att.key_codec == .turbo3) acc += turboResidual(att, args, r, b, h, i, r.k_base + j, g);
            return acc * s + biasValue(att, args, b, h, i, j);
        }
    };
    for (0..a.batch) |b| {
        const r = rows(att, a, b);
        for (0..a.heads) |h| for (0..r.q_len) |i| {
            const g = group(att, a, h);
            var hi: f64 = -std.math.inf(f64);
            for (0..r.k_len) |j| if (visible(att, a, r, i, j)) {
                hi = @max(hi, Score.f(r, b, h, i, j, a, scale));
            };
            var total: f64 = 0;
            var o: [max_head_dim]f64 = undefined;
            @memset(o[0..d], 0);
            if (hi != -std.math.inf(f64)) for (0..r.k_len) |j| if (visible(att, a, r, i, j)) {
                const w = @exp(Score.f(r, b, h, i, j, a, scale) - hi);
                total += w;
                for (0..d) |e| o[e] += w * a.v[vIndex(att, a, r, b, g, j, e)];
            };
            for (0..d) |e| a.out[oIndex(att, a, r, b, h, i, e)] = if (total > 0) @floatCast(o[e] / total) else 0;
        };
    }
}

/// Rounds an F32 value to `e` and back (round to nearest even).
pub fn roundTo(comptime e: Element, x: f32) f32 {
    return switch (e) {
        .f32 => x,
        .f16 => @floatCast(@as(f16, @floatCast(x))),
        .bf16 => blk: {
            var u: u32 = @bitCast(x);
            u = if ((u & 0x7fffffff) > 0x7f800000) (u & 0xffff0000) | 0x00400000 else (u +% 0x7fff +% ((u >> 16) & 1)) & 0xffff0000;
            break :blk @bitCast(u);
        },
    };
}

fn cpuExp(x: f32) f32 {
    return vmath.vexp(1, @splat(x))[0];
}

fn stageRound(comptime att: Attention) Element {
    return att.storage.operand;
}

/// The schedule's F32 score for (b, h, i, j): operand rounding, scale
/// association, accumulation contract and bias. The dot runs in head-dim
/// order; lane-split schedules reduce in a tree on the GPU.
fn score(comptime att: Attention, a: Args, r: Rows, b: usize, h: usize, i: usize, j: usize) f32 {
    return scoreFused(att, a, r, b, h, i, j, false);
}

fn scoreFused(comptime att: Attention, a: Args, r: Rows, b: usize, h: usize, i: usize, j: usize, fused: bool) f32 {
    const g = group(att, a, h);
    const s = scaleValue(att, a);
    if (att.key_codec != .none or att.position == .disentangled) return threadKeyScore(att, a, r, b, h, i, j, g, s);
    var acc: f32 = 0;
    for (0..dim(att, a)) |e| {
        var qv = roundTo(stageRound(att), a.q[qIndex(att, a, r, b, h, i, e)]);
        if (att.scale.apply == .query) qv = if (att.schedule == .matrix_tile) roundTo(att.storage.operand, a.q[qIndex(att, a, r, b, h, i, e)] * s) else qv * s;
        const kv = roundTo(stageRound(att), a.k[kIndex(att, a, r, b, g, j, e)]);
        acc = switch (att.dot.accumulate) {
            .contract, .fma => @mulAdd(f32, qv, kv, acc),
            .separate_rn => if (e == 0) qv * kv else acc + qv * kv,
        };
        if (att.position == .shifted) {
            const row = a.tk - 1 - i + j;
            acc = @mulAdd(f32, a.q_position.?[qIndex(att, a, r, b, h, i, e)], a.positions.?[row * a.ld_k + h * dim(att, a) + e], acc);
        }
    }
    const biased = att.bias != .none and !(att.optional_bias and !a.bias_present);
    if (fused and att.scale.apply != .query and biased) return @mulAdd(f32, acc, s, biasValue(att, a, b, h, i, j));
    if (att.scale.apply != .query) acc *= s;
    if (att.bias != .none) acc += biasValue(att, a, b, h, i, j);
    return acc;
}

/// The serial per-thread score of a `thread_per_key` row (packed keys or
/// disentangled terms), in the WebGPU kernels' order.
fn threadKeyScore(comptime att: Attention, a: Args, r: Rows, b: usize, h: usize, i: usize, j: usize, g: usize, s: f32) f32 {
    var cc: f32 = 0;
    var c2p: f32 = 0;
    var p2c: f32 = 0;
    for (0..dim(att, a)) |e| {
        const qv = a.q[qIndex(att, a, r, b, h, i, e)];
        const kv = if (att.key_codec != .none) packedKey(att, a, r.k_base + j, g, e) else a.k[kIndex(att, a, r, b, g, j, e)];
        cc += qv * kv;
        if (att.position == .disentangled) {
            const rel = (i + a.tk - 1 - j) * a.ld_q + h * dim(att, a) + e;
            c2p += qv * a.key_positions.?[rel];
            p2c += a.query_positions.?[rel] * kv;
        }
    }
    var dot = cc + c2p + p2c;
    if (att.key_codec == .turbo3) dot += @floatCast(turboResidual(att, a, r, b, h, i, r.k_base + j, g));
    return dot * s;
}

fn guardedExp(comptime att: Attention, x: f32, max: f32) f32 {
    if (att.softmax.finite_guard and !std.math.isFinite(max)) return 0;
    if (x == -std.math.inf(f32)) return 0;
    return cpuExp(x - max);
}

fn initMax(comptime att: Attention) f32 {
    return switch (att.softmax.max_init) {
        .neg_inf => -std.math.inf(f32),
        .lowest => -std.math.floatMax(f32),
    };
}

/// Online or two-pass state of one (query, head) over a key range.
const Partial = struct { m: f32, l: f32 };

/// Accumulates keys [begin, end) into `o` (unnormalized) and returns the
/// running maximum and denominator, in the order of the schedule.
fn accumulate(comptime att: Attention, a: Args, r: Rows, b: usize, h: usize, i: usize, begin: usize, end: usize, o: []f32) Partial {
    const g = group(att, a, h);
    const P = att.storage.probabilities;
    @memset(o, 0);
    switch (att.schedule) {
        .warp_per_query => {
            var m = initMax(att);
            var l: f32 = 0;
            for (begin..end) |j| {
                if (!visible(att, a, r, i, j)) continue;
                const s = score(att, a, r, b, h, i, j);
                const m_new = @max(m, s);
                const corr = guardedExp(att, m, m_new);
                const p = cpuExp(s - m_new);
                l = @mulAdd(f32, l, corr, p);
                const pv = roundTo(P, p);
                for (o, 0..) |*x, e| x.* = @mulAdd(f32, pv, roundTo(stageRound(att), a.v[vIndex(att, a, r, b, g, j, e)]), x.* * corr);
                m = m_new;
            }
            return .{ .m = m, .l = l };
        },
        .key_tile => |t| {
            // Per key tile: the tile's maximum, then each visible key in
            // order folds into the running state.
            const lowest = -std.math.floatMax(f32);
            var m: f32 = lowest;
            var l: f32 = 0;
            var j0 = begin;
            while (j0 < end) : (j0 += t.keys) {
                const j1 = @min(end, j0 + t.keys);
                var mx = m;
                for (j0..j1) |j| if (visible(att, a, r, i, j)) {
                    mx = @max(mx, score(att, a, r, b, h, i, j));
                };
                if (!(mx > lowest)) continue;
                const corr: f32 = if (m <= lowest) 0 else cpuExp(m - mx);
                var total: f32 = 0;
                for (o) |*x| x.* *= corr;
                for (j0..j1) |j| {
                    if (!visible(att, a, r, i, j)) continue;
                    const pr = cpuExp(score(att, a, r, b, h, i, j) - mx);
                    total += pr;
                    for (o, 0..) |*x, e| x.* = @mulAdd(f32, pr, a.v[vIndex(att, a, r, b, g, j, e)], x.*);
                }
                l = l * corr + total;
                m = mx;
            }
            return .{ .m = m, .l = l };
        },
        .thread_per_output, .row_block, .query_tile => {
            var m = initMax(att);
            const fused_max = att.scale.fused_bias == .max_pass and att.schedule == .thread_per_output;
            for (begin..end) |j| {
                if (visible(att, a, r, i, j)) m = @max(m, scoreFused(att, a, r, b, h, i, j, fused_max));
            }
            var l: f32 = 0;
            for (begin..end) |j| {
                if (!visible(att, a, r, i, j)) continue;
                l += guardedExp(att, score(att, a, r, b, h, i, j), m);
            }
            for (begin..end) |j| {
                if (!visible(att, a, r, i, j)) continue;
                var p = guardedExp(att, score(att, a, r, b, h, i, j), m);
                if (att.softmax.normalize == .probabilities) {
                    if (att.softmax.final == .reciprocal) p *= 1.0 / @max(l, att.softmax.floor) else p /= l;
                }
                const pv = roundTo(P, p);
                for (o, 0..) |*x, e| x.* = @mulAdd(f32, pv, roundTo(stageRound(att), a.v[vIndex(att, a, r, b, g, j, e)]), x.*);
            }
            return .{ .m = m, .l = l };
        },
        .matrix_tile => |mt| {
            var m: f32 = -std.math.inf(f32);
            var l: f32 = 0;
            var t0 = begin;
            while (t0 < end) : (t0 += mt.key_cols) {
                const t1 = @min(end, t0 + mt.key_cols);
                var tile_max: f32 = -std.math.inf(f32);
                for (t0..t1) |j| if (visible(att, a, r, i, j)) {
                    tile_max = @max(tile_max, score(att, a, r, b, h, i, j));
                };
                const m_new = @max(m, tile_max);
                const corr = guardedExp(att, m, m_new);
                var sum: f32 = 0;
                for (o) |*x| x.* *= corr;
                for (t0..t1) |j| {
                    if (!visible(att, a, r, i, j)) continue;
                    const p = guardedExp(att, score(att, a, r, b, h, i, j), m_new);
                    sum += p;
                    const pv = roundTo(P, p);
                    for (o, 0..) |*x, e| x.* = @mulAdd(f32, pv, roundTo(stageRound(att), a.v[vIndex(att, a, r, b, g, j, e)]), x.*);
                }
                l = l * corr + sum;
                m = m_new;
            }
            return .{ .m = m, .l = l };
        },
    }
}

/// Visible key range of query i in batch rows `r` (before per-key masks).
fn keyRange(comptime att: Attention, a: Args, r: Rows, i: usize) [2]usize {
    var begin: usize = 0;
    var end: usize = r.k_len;
    const qpos = a.q_offset + i;
    const causal = switch (att.mask.causal) {
        .none => false,
        .runtime => a.causal,
        .always => true,
    };
    if (causal) end = @min(end, qpos + 1);
    if (att.mask.window and a.window < r.k_len) {
        begin = qpos -| a.window;
        end = @min(end, qpos + a.window + 1);
    }
    return .{ @min(begin, end), end };
}

fn store(comptime att: Attention, x: f32) f32 {
    return roundTo(att.storage.out, x);
}

fn finish(comptime att: Attention, acc: f32, l: f32) f32 {
    if (att.softmax.normalize == .probabilities and att.split == null) return acc;
    if (!(l > 0)) return 0;
    return switch (att.softmax.final) {
        .divide => acc / l,
        .reciprocal => acc * (1 / l),
    };
}

const max_head_dim = 1024;

fn scalarQuery(comptime att: Attention, a: Args, b: usize, h: usize, i: usize) void {
    const r = rows(att, a, b);
    if (i >= r.q_len) return;
    const d = dim(att, a);
    std.debug.assert(d <= att.headDimCap());
    const range = keyRange(att, a, r, i);
    var o_buf: [att.headDimCap()]f32 = undefined;
    const o = o_buf[0..d];
    if (att.split) |s| {
        // Stage records joined in split order, as the merge kernel does.
        const splits = @max(1, (a.tk + s.keys - 1) / s.keys);
        var big_m: f32 = -std.math.inf(f32);
        var part_buf: [att.headDimCap()]f32 = undefined;
        const part_o = part_buf[0..d];
        for (0..splits) |si| {
            const lo = @max(range[0], si * s.keys);
            const hi = @max(lo, @min(range[1], (si + 1) * s.keys));
            const p = accumulate(att, a, r, b, h, i, lo, hi, part_o);
            big_m = @max(big_m, p.m);
        }
        var big_l: f32 = 0;
        @memset(o, 0);
        for (0..splits) |si| {
            const lo = @max(range[0], si * s.keys);
            const hi = @max(lo, @min(range[1], (si + 1) * s.keys));
            const p = accumulate(att, a, r, b, h, i, lo, hi, part_o);
            const w: f32 = if (std.math.isFinite(p.m) and std.math.isFinite(big_m)) cpuExp(p.m - big_m) else 0;
            big_l = @mulAdd(f32, p.l, w, big_l);
            for (o, part_o) |*x, y| x.* = @mulAdd(f32, y, w, x.*);
        }
        for (0..d) |e| a.out[oIndex(att, a, r, b, h, i, e)] = store(att, finish(att, o[e], big_l));
        return;
    }
    const p = accumulate(att, a, r, b, h, i, range[0], range[1], o);
    for (0..d) |e| a.out[oIndex(att, a, r, b, h, i, e)] = store(att, finish(att, o[e], p.l));
}

/// CPU lowering of every description: the schedule's softmax form (online
/// per key, online per tile, or two-pass), scale association, operand,
/// probability and output rounding points, masks, bias and split-K merge
/// order, in F32. Warp reduction trees and the target exponential are the
/// GPU's own; tests hold this lowering to the F64 `reference`.
pub fn runScalar(comptime att: Attention, a: Args) void {
    comptime validate(att) catch |e| @compileError(@errorName(e));
    const Ctx = struct {
        a: Args,
        fn body(ctx: @This(), begin: usize, end: usize) void {
            const n = ctx.a.heads;
            for (begin..end) |item| {
                const h = item % n;
                const rest = item / n;
                scalarQuery(att, ctx.a, rest / ctx.a.tq, h, rest % ctx.a.tq);
            }
        }
    };
    parallel.forRanges(a.batch * a.tq * a.heads, 1, Ctx{ .a = a }, Ctx.body);
}

/// Row softmax over materialized scores (between vendor score and value
/// GEMMs): `probabilities[row, key] = valid ? exp(s - max) / sum : 0` over
/// dense [batch, heads, rows, width] planes, one block per row. A key is
/// valid unless masked by `key_padding` (`mask[b * width + key] == 0`), by
/// a masked query (`query_padding`, `mask[b * width + row]`), or outside a
/// nonzero `window` (|row - key| <= window; zero admits every key). A row
/// with no valid key writes zeros. With 32 threads the warp tree's lane 0
/// result is broadcast; wider blocks fold one partial per warp in warp 0
/// (`Softmax.combine = .shuffle`).
pub const ScoreSoftmax = struct {
    name: []const u8,
    threads: u32 = 32,
    key_padding: ?MaskElement = null,
    query_padding: bool = false,
    window: bool = false,
    exp: Exp = .precise,
    /// `__fsub_rn` / `__fadd_rn` / `__fdiv_rn`.
    rn: bool = true,
    shuffle: Shuffle = .down,
    /// Score element; probabilities are F32.
    input: Element = .f32,
};

pub const ScoreSoftmaxParams = extern struct {
    batch: u32,
    heads: u32,
    rows: u32,
    width: u32,
    window: u32 = 0,
};

pub fn validateScoreSoftmax(s: ScoreSoftmax) ValidationError!void {
    if (s.threads == 0 or s.threads % 32 != 0 or s.threads > 1024) return error.RowBlockWarps;
    if (s.query_padding and s.key_padding == null) return error.QueryPaddingWithoutMask;
}

pub fn scoreSoftmaxLaunch(comptime s: ScoreSoftmax, p: ScoreSoftmaxParams) Launch {
    return .{ .grid = .{ p.rows, p.heads, p.batch }, .threads = s.threads, .shared_bytes = 0 };
}

pub const ScoreSoftmaxArgs = struct {
    scores: []const f32,
    out: []f32,
    batch: usize,
    heads: usize,
    rows: usize,
    width: usize,
    mask: ?[]const i64 = null,
    window: usize = 0,
};

fn scoreValid(comptime s: ScoreSoftmax, a: ScoreSoftmaxArgs, b: usize, row: usize, key: usize) bool {
    if (s.key_padding != null) if (a.mask) |m| if (m[b * a.width + key] == 0) return false;
    if (s.query_padding) if (a.mask) |m| if (m[b * a.width + row] == 0) return false;
    if (s.window and a.window != 0 and (if (row > key) row - key else key - row) > a.window) return false;
    return true;
}

/// F64 oracle of `ScoreSoftmax`.
pub fn scoreSoftmaxReference(comptime s: ScoreSoftmax, a: ScoreSoftmaxArgs) void {
    for (0..a.batch) |b| for (0..a.heads) |h| for (0..a.rows) |row| {
        const base = ((b * a.heads + h) * a.rows + row) * a.width;
        var hi: f64 = -std.math.inf(f64);
        for (0..a.width) |key| if (scoreValid(s, a, b, row, key)) {
            hi = @max(hi, a.scores[base + key]);
        };
        var total: f64 = 0;
        for (0..a.width) |key| if (scoreValid(s, a, b, row, key)) {
            total += @exp(@as(f64, a.scores[base + key]) - hi);
        };
        for (0..a.width) |key| a.out[base + key] = if (scoreValid(s, a, b, row, key) and total > 0) @floatCast(@exp(@as(f64, a.scores[base + key]) - hi) / total) else 0;
    };
}

/// F32 CPU lowering of `ScoreSoftmax` (input rounding included).
pub fn scoreSoftmaxRun(comptime s: ScoreSoftmax, a: ScoreSoftmaxArgs) void {
    for (0..a.batch) |b| for (0..a.heads) |h| for (0..a.rows) |row| {
        const base = ((b * a.heads + h) * a.rows + row) * a.width;
        var hi: f32 = -std.math.inf(f32);
        for (0..a.width) |key| if (scoreValid(s, a, b, row, key)) {
            hi = @max(hi, roundTo(s.input, a.scores[base + key]));
        };
        var total: f32 = 0;
        for (0..a.width) |key| if (scoreValid(s, a, b, row, key)) {
            total += cpuExp(roundTo(s.input, a.scores[base + key]) - hi);
        };
        for (0..a.width) |key| {
            const p: f32 = if (scoreValid(s, a, b, row, key)) cpuExp(roundTo(s.input, a.scores[base + key]) - hi) else 0;
            a.out[base + key] = if (total > 0) p / total else 0;
        }
    };
}

const key_tile = 16;
const lanes = 16;
const V = @Vector(lanes, f32);
const S = @Vector(key_tile, f32);

/// CPU lowering. The original schedule keeps its vector path; extended
/// descriptions use `runScalar`.
pub fn run(comptime att: Attention, a: Args) void {
    if (comptime !att.isOriginal()) return runScalar(att, a);
    comptime std.debug.assert(att.head_dim % lanes == 0);
    const Ctx = struct {
        a: Args,
        fn body(ctx: @This(), begin: usize, end: usize) void {
            for (begin..end) |item| query(att, ctx.a, item % ctx.a.heads, item / ctx.a.heads);
        }
    };
    const min_items = @max(@as(usize, 1), 4096 / @max(a.tk, 1));
    parallel.forRanges(a.tq * a.heads, min_items, Ctx{ .a = a }, Ctx.body);
}

fn query(comptime att: Attention, a: Args, h: usize, i: usize) void {
    const chunks = att.head_dim / lanes;
    const limit = keyLimit(a, i);
    var q: [chunks]V = undefined;
    inline for (0..chunks) |c| q[c] = @as(V, a.q[i * a.ld_q + h * att.head_dim + c * lanes ..][0..lanes].*) * @as(V, @splat(a.scale));
    var o: [chunks]V = @splat(@splat(0));
    var m: f32 = -std.math.inf(f32);
    var l: f32 = 0;
    var j0: usize = 0;
    while (j0 < limit) : (j0 += key_tile) {
        var scores: [key_tile]f32 = @splat(-std.math.inf(f32));
        const n = @min(key_tile, limit - j0);
        for (0..n) |t| {
            const krow = a.k[(j0 + t) * a.ld_k + (h / att.kv_group) * att.head_dim ..];
            var dot: V = @splat(0);
            inline for (0..chunks) |c| dot = @mulAdd(V, q[c], krow[c * lanes ..][0..lanes].*, dot);
            scores[t] = @reduce(.Add, dot);
        }
        const s: S = scores;
        const m_new = @max(m, @reduce(.Max, s));
        const corr = vmath.vexp(1, @splat(m - m_new))[0];
        const p = vmath.vexp(key_tile, s - @as(S, @splat(m_new)));
        l = @import("native_attention.zig").Online.updateMass(l, corr, @reduce(.Add, p));
        const probs: [key_tile]f32 = p;
        inline for (0..chunks) |c| o[c] *= @as(V, @splat(corr));
        for (0..n) |t| {
            const vrow = a.v[(j0 + t) * a.ld_v + (h / att.kv_group) * att.head_dim ..];
            inline for (0..chunks) |c| o[c] = @mulAdd(V, @splat(probs[t]), vrow[c * lanes ..][0..lanes].*, o[c]);
        }
        m = m_new;
    }
    const inv: f32 = if (l > 0) 1 / l else 0;
    inline for (0..chunks) |c| a.out[i * a.ld_o + h * att.head_dim + c * lanes ..][0..lanes].* = o[c] * @as(V, @splat(inv));
}
