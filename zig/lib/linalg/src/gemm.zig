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

//! SGEMM kernel core (no threading, no Io).
//!
//! Houses the comptime-selected register tile, the per-row `*AddSlice`
//! workers shared by the threaded entry points in `mod.zig`, and the
//! single-threaded `*Sequential` public entry points used by inner-loop
//! callers (most notably `attention.zig`).
//!
//! The split exists because:
//!   - `attention.zig` wants to call SGEMM from inside a per-(batch, head)
//!     loop, and `mod.zig` re-exports `attention` -- importing `mod.zig`
//!     from `attention.zig` would form a cycle that's fragile under future
//!     refactors.  Routing through this file keeps the dependency
//!     direction clean: `mod.zig -> gemm.zig`, `attention.zig -> gemm.zig`.
//!   - The threaded dispatchers in `mod.zig` (Sync via the futex pool, Io
//!     via `std.Io.Group.async`) can stay in one place without dragging
//!     the inner kernels along.
//!
//! Adding a new SGEMM shape: drop the kernel body here, expose a
//! `*Sequential` wrapper, and add a `*Sync` / `*` (Io) wrapper in `mod.zig`
//! using the shared `pickWorkers` / `dispatchJobs` machinery.

const std = @import("std");
const builtin = @import("builtin");
const primitives = @import("primitives.zig");

const vec_len = primitives.vec_len;

/// Register-tile dimensions for ordinary SGEMM.
/// `sgemmAddSlice` consumes MR×NR vector
/// accumulators kept live across the K-loop; bigger tiles fill more of the
/// FMA pipeline (4-cycle latency on x86, ≥ 8 in-flight FMAs needed to
/// saturate two FMA pipes), at the cost of more vector registers.
///
/// We size the tile from the target's vector register file:
///
///   x86_64 + AVX-512F  : 32 zmm registers, vec_len=16  ->  MR=6 NR=2
///                         12 acc + ample headroom for B/A loads + temps.
///                         NR stays at 2 so the cached B panel is
///                         2 * K * 4 bytes -- still fits in 32KB L1d at
///                         CLIP-B (K=768, 6KB) and the largest BERT MLP
///                         shape we care about (K=3072, 24KB).
///   x86_64 + AVX2      : 16 ymm registers, vec_len=8   ->  MR=6 NR=2
///                         12 of 16 ymm.  Same NR=2 panel rule.
///   aarch64 (NEON)     : 32 q-registers, vec_len=8 (lowers to 2 q-regs
///                         each) -> MR=6 NR=2 = 24 q-regs of 32, leaves
///                         8 q-regs for loads/temps.
///   wasm / fallback    : MR=4 NR=2.  Conservative; matches the previous
///                         hand-tuned default.
///
/// The kernels do their own M-tail (rows < MR) and N-tail (cols < NR*V)
/// scalar fallback so any tile choice is correct, just possibly suboptimal.
pub const SgemmTile = struct {
    MR: usize,
    NR: usize,
};

pub const sgemm_tile: SgemmTile = blk: {
    if (builtin.cpu.arch == .x86_64) {
        if (std.Target.x86.featureSetHas(builtin.cpu.features, .avx512f))
            break :blk .{ .MR = 6, .NR = 2 };
        if (std.Target.x86.featureSetHas(builtin.cpu.features, .avx2))
            break :blk .{ .MR = 6, .NR = 2 };
    }
    if (builtin.cpu.arch == .aarch64) break :blk .{ .MR = 6, .NR = 2 };
    break :blk .{ .MR = 4, .NR = 2 };
};

/// Transposed dot-product tiles retain all A and B vectors alongside the
/// accumulators. Four-wide ARM64 vectors fit 16 accumulators plus eight
/// input vectors within NEON's register file. Paired shape measurements
/// qualify this separately from ordinary GEMM's wider output vectors.
pub const transb_vector_width: usize = if (builtin.cpu.arch == .aarch64) 4 else vec_len;
pub const transb_tile: SgemmTile = if (builtin.cpu.arch == .aarch64) .{ .MR = 4, .NR = 4 } else sgemm_tile;

/// Multiply C in-place by beta. Inline because it sits at every SGEMM entry;
/// beta=1.0 short-circuits to nothing.
pub inline fn applyBeta(c_out: []f32, beta: f32) void {
    if (beta == 1.0) return;
    if (beta == 0.0) {
        @memset(c_out, 0);
        return;
    }
    const V = vec_len;
    const beta_v: @Vector(V, f32) = @splat(beta);
    var idx: usize = 0;
    while (idx + V <= c_out.len) : (idx += V) {
        const cv: @Vector(V, f32) = c_out[idx..][0..V].*;
        c_out[idx..][0..V].* = cv * beta_v;
    }
    while (idx < c_out.len) : (idx += 1) c_out[idx] *= beta;
}

// --- sgemm: C = alpha * A @ B + beta * C ----------------------------------

// Per-tile MR x (NR_VECS * V) micro-kernel.  Builds a tile of C in registers,
// then adds to C in one pass.  A_block is MR rows of A; lda = k.  B_block is
// the full panel of B starting at column j_base; ldb = n.
fn matmulRegisterTile(
    comptime MR: usize,
    comptime NR_VECS: usize,
    k: usize,
    alpha: f32,
    a: [*]const f32,
    lda: usize,
    b: [*]const f32,
    ldb: usize,
    c: [*]f32,
    ldc: usize,
) void {
    const V = vec_len;
    const Vec = @Vector(V, f32);
    const zero: Vec = @splat(0.0);

    var acc: [MR][NR_VECS]Vec = undefined;
    inline for (0..MR) |r| {
        inline for (0..NR_VECS) |c_idx| acc[r][c_idx] = zero;
    }

    var l: usize = 0;
    while (l < k) : (l += 1) {
        var bv: [NR_VECS]Vec = undefined;
        inline for (0..NR_VECS) |c_idx| {
            bv[c_idx] = b[l * ldb + c_idx * V ..][0..V].*;
        }
        inline for (0..MR) |r| {
            const av: Vec = @splat(alpha * a[r * lda + l]);
            inline for (0..NR_VECS) |c_idx| {
                acc[r][c_idx] = primitives.mulAdd(Vec, av, bv[c_idx], acc[r][c_idx]);
            }
        }
    }

    inline for (0..MR) |r| {
        inline for (0..NR_VECS) |c_idx| {
            const cur: Vec = c[r * ldc + c_idx * V ..][0..V].*;
            c[r * ldc + c_idx * V ..][0..V].* = cur + acc[r][c_idx];
        }
    }
}

/// Per-worker compute slice for sgemm: process rows [m_start, m_end) and ADD
/// alpha * A[m_start:m_end] @ B into C.  Caller has already pre-scaled C by
/// beta.  Uses a Kc-blocked outer loop so a Kc-slice of B fits in L1.
pub fn sgemmAddSlice(
    m_start: usize,
    m_end: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    c_out: []f32,
) void {
    const V = vec_len;
    const MR_MAIN = sgemm_tile.MR;
    const NR_VECS_MAIN = sgemm_tile.NR;
    const NR_MAIN = NR_VECS_MAIN * V;
    const KC: usize = if (V >= 16) 128 else 256;

    var i: usize = m_start;
    const m_main_end = m_start + ((m_end - m_start) / MR_MAIN) * MR_MAIN;
    while (i < m_main_end) : (i += MR_MAIN) {
        var j: usize = 0;
        while (j + NR_MAIN <= n) : (j += NR_MAIN) {
            var kc: usize = 0;
            while (kc < k) {
                const kc_len = @min(KC, k - kc);
                matmulRegisterTile(
                    MR_MAIN,
                    NR_VECS_MAIN,
                    kc_len,
                    alpha,
                    a.ptr + i * k + kc,
                    k,
                    b.ptr + kc * n + j,
                    n,
                    c_out.ptr + i * n + j,
                    n,
                );
                kc += kc_len;
            }
        }
        // Tail in N: fall back to per-row vectorized loop.
        while (j < n) {
            const j_remaining = n - j;
            if (j_remaining >= V) {
                inline for (0..MR_MAIN) |r| {
                    var acc: @Vector(V, f32) = @splat(0.0);
                    var l: usize = 0;
                    while (l < k) : (l += 1) {
                        const av: @Vector(V, f32) = @splat(alpha * a[(i + r) * k + l]);
                        const bv: @Vector(V, f32) = b[l * n + j ..][0..V].*;
                        acc += av * bv;
                    }
                    const cv: @Vector(V, f32) = c_out[(i + r) * n + j ..][0..V].*;
                    c_out[(i + r) * n + j ..][0..V].* = cv + acc;
                }
                j += V;
            } else {
                inline for (0..MR_MAIN) |r| {
                    for (0..j_remaining) |jj| {
                        var sum: f32 = 0.0;
                        for (0..k) |l| {
                            sum += a[(i + r) * k + l] * b[l * n + j + jj];
                        }
                        c_out[(i + r) * n + j + jj] += alpha * sum;
                    }
                }
                j = n;
            }
        }
    }

    // Tail in M: rows that don't make a full MR block.  Row-at-a-time,
    // vectorized in N.
    while (i < m_end) : (i += 1) {
        const a_row = a[i * k ..];
        const c_row = c_out[i * n ..];
        for (0..k) |l| {
            const a_val: @Vector(V, f32) = @splat(alpha * a_row[l]);
            const b_row = b[l * n ..];
            var j: usize = 0;
            while (j + V <= n) : (j += V) {
                const bv: @Vector(V, f32) = b_row[j..][0..V].*;
                const cv: @Vector(V, f32) = c_row[j..][0..V].*;
                c_row[j..][0..V].* = cv + a_val * bv;
            }
            while (j < n) : (j += 1) {
                c_row[j] += a_val[0] * b_row[j];
            }
        }
    }
}

/// `C[0..m, n_start..n_end] += alpha * A * B` for few rows of A, with
/// `B[k, n]` rows: each pass adds four rows of B into the output rows, so
/// an output vector is loaded and stored once per four FMAs per row of A
/// and B streams once per group of rows. Column ranges let callers split a
/// bandwidth-bound product across threads.
pub fn sgemmFewRowsColumns(m: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, c_out: []f32) void {
    const group = if (vec_len >= 16) 4 else 2;
    var i: usize = 0;
    while (i < m) {
        const rows = @min(group, m - i);
        inline for (1..group + 1) |R| if (rows == R) fewRowsColumns(R, i, n_start, n_end, n, k, alpha, a, b, c_out);
        i += rows;
    }
}

/// Rows of B ahead that `fewRowsColumns` prefetches: 1.14-1.29x at 1-8 rows
/// over 1024 columns on 4 cores; 16 rows gained less (cpu-gemm-vs-openblas.md).
const few_rows_prefetch_rows = 8;

fn fewRowsColumns(comptime R: usize, i: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, c_out: []f32) void {
    const V = vec_len;
    const Vec = @Vector(V, f32);
    const Q = 4;
    var l: usize = 0;
    while (l < k) {
        const depth = @min(Q, k - l);
        if (depth == Q) {
            var av: [R][Q]Vec = undefined;
            inline for (0..R) |r| inline for (0..Q) |q| {
                av[r][q] = @splat(alpha * a[(i + r) * k + l + q]);
            };
            // Rows of B sit `n` apart, so a worker's column range touches a
            // new page per row and the hardware prefetcher restarts on each.
            // Fetch the same columns eight rows ahead.
            const ahead = @min(l + few_rows_prefetch_rows, k - Q);
            var j = n_start;
            while (j + V <= n_end) : (j += V) {
                var bv: [Q]Vec = undefined;
                inline for (0..Q) |q| bv[q] = b[(l + q) * n + j ..][0..V].*;
                inline for (0..Q) |q| @prefetch(b[(ahead + q) * n + j ..].ptr, .{ .locality = 3 });
                inline for (0..R) |r| {
                    var cv: Vec = c_out[(i + r) * n + j ..][0..V].*;
                    inline for (0..Q) |q| cv = primitives.mulAdd(Vec, av[r][q], bv[q], cv);
                    c_out[(i + r) * n + j ..][0..V].* = cv;
                }
            }
            while (j < n_end) : (j += 1) inline for (0..R) |r| {
                var sum = c_out[(i + r) * n + j];
                inline for (0..Q) |q| sum += alpha * a[(i + r) * k + l + q] * b[(l + q) * n + j];
                c_out[(i + r) * n + j] = sum;
            };
        } else for (l..l + depth) |x| inline for (0..R) |r| {
            const av: Vec = @splat(alpha * a[(i + r) * k + x]);
            var j = n_start;
            while (j + V <= n_end) : (j += V) {
                const cv: Vec = c_out[(i + r) * n + j ..][0..V].*;
                c_out[(i + r) * n + j ..][0..V].* = primitives.mulAdd(Vec, av, b[x * n + j ..][0..V].*, cv);
            }
            while (j < n_end) : (j += 1) c_out[(i + r) * n + j] += alpha * a[(i + r) * k + x] * b[x * n + j];
        };
        l += depth;
    }
}

// --- sgemmTransB: C = alpha * A @ B^T + beta * C --------------------------
//
// One generic kernel parametrized by `BT` (the storage type of B) covers
// both the f32 and f16 weight paths.  The two differ only in how a single
// B vector is loaded: f32 reads directly, f16 loads `@Vector(V, f16)` and
// `@floatCast`s to f32 on-chip via F16C / AVX-512 FP16 / NEON fcvtl, so we
// don't pay an up-front f32 weight materialization.  Comptime branching
// resolves the difference at compile time -- the two `pub` AddSlice
// wrappers below produce identical codegen to hand-written copies.

inline fn loadBVecAsF32(comptime BT: type, comptime V: usize, b: []const BT, offset: usize) @Vector(V, f32) {
    if (BT == f32) return b[offset..][0..V].*;
    if (BT == Bf16) {
        // BF16 is the upper half of an F32: widen each word by 16 bits.
        const words: @Vector(V, u16) = b[offset..][0..V].*;
        const wide: @Vector(V, u32) = words;
        return @bitCast(wide << @splat(16));
    }
    const bh: @Vector(V, BT) = b[offset..][0..V].*;
    return @floatCast(bh);
}

inline fn loadBScalarAsF32(comptime BT: type, b: []const BT, offset: usize) f32 {
    if (BT == f32) return b[offset];
    if (BT == Bf16) return @bitCast(@as(u32, b[offset]) << 16);
    return @floatCast(b[offset]);
}

/// The storage type of BF16 weights: each word is the upper half of an F32.
pub const Bf16 = u16;

fn sgemmTransBAddSliceGeneric(comptime BT: type, m_start: usize, m_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const BT, c_out: []f32) void {
    sgemmTransBAddSliceTiled(BT, transb_vector_width, transb_tile.MR, transb_tile.NR, m_start, m_end, n, k, alpha, a, b, c_out);
}

fn few_rows_columns(comptime R: usize) usize {
    return @max(2, @min(8, 12 / R));
}

/// `C[0..m, n_start..n_end] += alpha * A * B^T` for few rows of A: groups
/// of up to `transb_tile.MR - 1` rows stream each row of B once, so callers
/// can split a bandwidth-bound product by columns.
pub fn sgemmTransBFewRowsColumns(comptime BT: type, m: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const BT, c_out: []f32) void {
    const group = transb_tile.MR - 1;
    var i: usize = 0;
    while (i < m) {
        const rows = @min(group, m - i);
        inline for (1..group + 1) |R| if (rows == R) transBFewRows(BT, transb_vector_width, R, few_rows_columns(R), i, n_start, n_end, n, k, alpha, a, b, c_out);
        i += rows;
    }
}

/// Fewer rows of A than a register tile (decoder steps, short batches):
/// `R` rows against `C` columns of B at once keep `R * C` independent
/// accumulator chains in flight, where one row per column would wait on
/// FMA latency.
fn transBFewRows(comptime BT: type, comptime V: usize, comptime R: usize, comptime C: usize, i: usize, j_start: usize, j_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const BT, c_out: []f32) void {
    const Vec = @Vector(V, f32);
    var j: usize = j_start;
    while (j < j_end) : (j += C) {
        if (j + C > j_end) {
            // Column tail: one column at a time.
            while (j < j_end) : (j += 1) inline for (0..R) |r| {
                var acc: Vec = @splat(0.0);
                var l: usize = 0;
                while (l + V <= k) : (l += V) acc = primitives.mulAdd(Vec, a[(i + r) * k + l ..][0..V].*, loadBVecAsF32(BT, V, b, j * k + l), acc);
                var sum: f32 = @reduce(.Add, acc);
                while (l < k) : (l += 1) sum += a[(i + r) * k + l] * loadBScalarAsF32(BT, b, j * k + l);
                c_out[(i + r) * n + j] += alpha * sum;
            };
            return;
        }
        var acc: [R][C]Vec = undefined;
        inline for (0..R) |r| inline for (0..C) |c| {
            acc[r][c] = @splat(0.0);
        };
        var l: usize = 0;
        // Each row of B is a short stream the hardware prefetcher barely
        // ramps on; pull the next tile's rows into L2 a tile ahead.
        // Measured 1.08-1.5x at 1-8 rows on weights streamed from DRAM.
        const next_row = @min(j + C, j_end - 1);
        while (l + V <= k) : (l += V) {
            inline for (0..C) |c| @prefetch(@as([*]const u8, @ptrCast(b.ptr)) + ((next_row + c) * k + l) * @sizeOf(BT), .{ .locality = 2 });
            var av: [R]Vec = undefined;
            inline for (0..R) |r| av[r] = a[(i + r) * k + l ..][0..V].*;
            inline for (0..C) |c| {
                const bv = loadBVecAsF32(BT, V, b, (j + c) * k + l);
                inline for (0..R) |r| acc[r][c] = primitives.mulAdd(Vec, av[r], bv, acc[r][c]);
            }
        }
        var sum: [R][C]f32 = undefined;
        inline for (0..R) |r| inline for (0..C) |c| {
            sum[r][c] = @reduce(.Add, acc[r][c]);
        };
        while (l < k) : (l += 1) inline for (0..R) |r| {
            const a_val = a[(i + r) * k + l];
            inline for (0..C) |c| sum[r][c] += a_val * loadBScalarAsF32(BT, b, (j + c) * k + l);
        };
        inline for (0..R) |r| inline for (0..C) |c| {
            c_out[(i + r) * n + j + c] += alpha * sum[r][c];
        };
    }
}

/// Register-tile arithmetic shared by production dispatch and qualification.
pub fn sgemmTransBAddSliceTiled(
    comptime BT: type,
    comptime V: usize,
    comptime MR: usize,
    comptime NR: usize,
    m_start: usize,
    m_end: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const BT,
    c_out: []f32,
) void {
    const Vec = @Vector(V, f32);
    const rows = m_end - m_start;
    inline for (1..MR) |R| if (rows == R) return transBFewRows(BT, V, R, few_rows_columns(R), m_start, 0, n, n, k, alpha, a, b, c_out);
    const m_main = m_start + (rows / MR) * MR;
    var j: usize = 0;
    while (j + NR <= n) : (j += NR) {
        var i: usize = m_start;
        while (i < m_main) : (i += MR) {
            var acc: [MR][NR]Vec = undefined;
            inline for (0..MR) |r| inline for (0..NR) |c| {
                acc[r][c] = @splat(0.0);
            };

            var l: usize = 0;
            while (l + V <= k) : (l += V) {
                var av: [MR]Vec = undefined;
                inline for (0..MR) |r| {
                    av[r] = a[(i + r) * k + l ..][0..V].*;
                }
                var bv: [NR]Vec = undefined;
                inline for (0..NR) |c| {
                    bv[c] = loadBVecAsF32(BT, V, b, (j + c) * k + l);
                }
                inline for (0..MR) |r| {
                    inline for (0..NR) |c| {
                        acc[r][c] = primitives.mulAdd(Vec, av[r], bv[c], acc[r][c]);
                    }
                }
            }

            var sum: [MR][NR]f32 = undefined;
            inline for (0..MR) |r| inline for (0..NR) |c| {
                sum[r][c] = @reduce(.Add, acc[r][c]);
            };
            while (l < k) : (l += 1) {
                inline for (0..MR) |r| {
                    const a_val = a[(i + r) * k + l];
                    inline for (0..NR) |c| {
                        sum[r][c] += a_val * loadBScalarAsF32(BT, b, (j + c) * k + l);
                    }
                }
            }

            inline for (0..MR) |r| inline for (0..NR) |c| {
                c_out[(i + r) * n + j + c] += alpha * sum[r][c];
            };
        }

        // M-tail: rows that don't fill an MR tile within this j-block.
        while (i < m_end) : (i += 1) {
            const a_row = a[i * k ..][0..k];
            inline for (0..NR) |c| {
                const b_off = (j + c) * k;
                var acc: Vec = @splat(0.0);
                var l: usize = 0;
                while (l + V <= k) : (l += V) {
                    const av: Vec = a_row[l..][0..V].*;
                    const bv = loadBVecAsF32(BT, V, b, b_off + l);
                    acc = primitives.mulAdd(Vec, av, bv, acc);
                }
                var sum: f32 = @reduce(.Add, acc);
                while (l < k) : (l += 1) sum += a_row[l] * loadBScalarAsF32(BT, b, b_off + l);
                c_out[i * n + j + c] += alpha * sum;
            }
        }
    }
    // N-tail: leftover columns at the end of n.
    while (j < n) : (j += 1) {
        const b_off = j * k;
        var irow: usize = m_start;
        while (irow < m_end) : (irow += 1) {
            const a_row = a[irow * k ..][0..k];
            var acc: Vec = @splat(0.0);
            var l: usize = 0;
            while (l + V <= k) : (l += V) {
                const av: Vec = a_row[l..][0..V].*;
                const bv = loadBVecAsF32(BT, V, b, b_off + l);
                acc = primitives.mulAdd(Vec, av, bv, acc);
            }
            var sum: f32 = @reduce(.Add, acc);
            while (l < k) : (l += 1) sum += a_row[l] * loadBScalarAsF32(BT, b, b_off + l);
            c_out[irow * n + j] += alpha * sum;
        }
    }
}

/// Per-worker compute slice for sgemmTransB (f32 weights).  B is row-major
/// [n, k] so the NR-row B panel is contiguous; we iterate j-outer so the
/// panel stays L1-resident across all m rows.
pub fn sgemmTransBAddSlice(
    m_start: usize,
    m_end: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    c_out: []f32,
) void {
    sgemmTransBAddSliceGeneric(f32, m_start, m_end, n, k, alpha, a, b, c_out);
}

/// Per-worker compute slice for sgemmTransBBf16Weights: BF16 B vectors
/// widen to F32 on chip, accumulation in F32.
pub fn sgemmTransBBf16AddSlice(
    m_start: usize,
    m_end: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const Bf16,
    c_out: []f32,
) void {
    sgemmTransBAddSliceGeneric(Bf16, m_start, m_end, n, k, alpha, a, b, c_out);
}

/// Per-worker compute slice for sgemmTransBF16Weights.  Loads f16 B vectors
/// and `@floatCast`s on chip so we don't pay the up-front f32 weight
/// materialization.
pub fn sgemmTransBF16AddSlice(
    m_start: usize,
    m_end: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f16,
    c_out: []f32,
) void {
    sgemmTransBAddSliceGeneric(f16, m_start, m_end, n, k, alpha, a, b, c_out);
}

// --- Public single-threaded entry points ----------------------------------
//
// Threaded variants live in `mod.zig` and reuse the AddSlice workers above.

/// Pure Zig SGEMM with A transposed: C = alpha * A^T @ B + beta * C.
/// Single-threaded; no AddSlice / worker decomposition (KV compaction is
/// the only caller and sequential execution is fine there).
pub fn sgemmTransA(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) void {
    const V = vec_len;

    if (beta == 0.0) {
        @memset(c_out[0 .. m * n], 0.0);
    } else if (beta != 1.0) {
        const beta_v: @Vector(V, f32) = @splat(beta);
        var idx: usize = 0;
        while (idx + V <= m * n) : (idx += V) {
            const cv: @Vector(V, f32) = c_out[idx..][0..V].*;
            c_out[idx..][0..V].* = cv * beta_v;
        }
        while (idx < m * n) : (idx += 1) {
            c_out[idx] *= beta;
        }
    }

    for (0..k) |l| {
        const b_row = b[l * n ..];
        for (0..m) |i| {
            const a_val: @Vector(V, f32) = @splat(alpha * a[l * m + i]);
            const c_row = c_out[i * n ..];
            var j: usize = 0;
            while (j + V <= n) : (j += V) {
                const bv: @Vector(V, f32) = b_row[j..][0..V].*;
                const cv: @Vector(V, f32) = c_row[j..][0..V].*;
                c_row[j..][0..V].* = cv + a_val * bv;
            }
            while (j < n) : (j += 1) {
                c_row[j] += a_val[0] * b_row[j];
            }
        }
    }
}

/// Single-threaded sgemmTransB.  Same arithmetic as `mod.sgemmTransBSync`
/// but always runs on the calling thread — no worker dispatch, no per-call
/// thread pool overhead.  Use for matmuls that are already inside a
/// coarse-grained parallel loop (per-head attention, per-window Swin
/// attention) where threading the matmul itself would oversubscribe.
pub fn sgemmTransBSequential(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) void {
    if (m == 0 or n == 0) return;
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    sgemmTransBAddSlice(0, m, n, k, alpha, a, b, c_out);
}

/// Single-threaded sgemm (B not transposed).  See `sgemmTransBSequential`.
pub fn sgemmSequential(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) void {
    if (m == 0 or n == 0) return;
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    sgemmAddSlice(0, m, n, k, alpha, a, b, c_out);
}

test "transposed GEMM candidate tiles match independent F64 across tails and row slices" {
    const alloc = std.testing.allocator;
    var random = std.Random.DefaultPrng.init(95703);
    inline for (.{ f32, f16 }) |BT| {
        for ([_][3]usize{ .{ 7, 11, 5 }, .{ 64, 256, 64 }, .{ 63, 35, 257 }, .{ 17, 19, 65 }, .{ 64, 118, 64 }, .{ 3, 37, 41 }, .{ 6, 19, 33 }, .{ 4, 9, 17 }, .{ 2, 70, 300 } }) |shape| {
            const m, const n, const k = .{ shape[0], shape[1], shape[2] };
            const a = try alloc.alloc(f32, m * k);
            defer alloc.free(a);
            const b = try alloc.alloc(BT, n * k);
            defer alloc.free(b);
            const c = try alloc.alloc(f32, m * n);
            defer alloc.free(c);
            for (a) |*v| v.* = random.random().float(f32) - 0.5;
            for (b) |*v| v.* = @floatCast(random.random().float(f32) - 0.5);
            inline for (.{ .{ 8, 6, 2 }, .{ 4, 4, 4 }, .{ 4, 4, 3 } }) |tile| {
                @memset(c, 0.375);
                sgemmTransBAddSliceTiled(BT, tile[0], tile[1], tile[2], 1, m - 1, n, k, -0.75, a, b, c);
                for (0..m) |row| for (0..n) |col| {
                    var expected: f64 = 0.375;
                    if (row != 0 and row != m - 1) {
                        var dot: f64 = 0;
                        for (0..k) |inner| dot += @as(f64, a[row * k + inner]) * @as(f64, b[col * k + inner]);
                        expected += -0.75 * dot;
                    }
                    try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected)), c[row * n + col], 2e-5);
                };
            }
        }
    }
}
