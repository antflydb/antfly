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

const std = @import("std");
const builtin = @import("builtin");
pub const x86 = @import("x86.zig");
pub const primitives = @import("primitives.zig");
pub const prepared_gemm = @import("packed_gemm.zig");
pub const gemm = @import("gemm_dispatch.zig");
pub const pool = @import("pool.zig");
pub const attention = @import("attention.zig");
pub const bf16_gemm = @import("bf16_gemm.zig");
pub const attention_bf16 = @import("attention_bf16.zig");
pub const layout = @import("attention_layout.zig");

const vec_len = primitives.vec_len;
const PoolJob = pool.Job;
const dispatchJobs = pool.dispatchJobs;
const cachedCpuCount = pool.cachedCpuCount;

// SGEMM kernel core, register tile, and single-threaded entry points live
// in `gemm.zig`; this file owns the threaded dispatch (Sync via the
// process-wide futex pool, Io via std.Io.Group.async) and the public Sync
// / Io wrappers.  Re-exported here so existing callers keep working.
pub const SgemmTile = gemm.SgemmTile;
pub const sgemm_tile = gemm.sgemm_tile;
pub const sgemmTransA = gemm.sgemmTransA;
pub const sgemmSequential = gemm.sgemmSequential;
pub const sgemmTransBSequential = gemm.sgemmTransBSequential;
pub const sgemmSequentialValue = gemm.sgemmSequentialValue;
pub const sgemmTransBSequentialValue = gemm.sgemmTransBSequentialValue;

const applyBeta = gemm.applyBeta;
const sgemmAddSlice = gemm.sgemmAddSlice;
const sgemmTransBAddSlice = gemm.sgemmTransBAddSlice;
const sgemmTransBF16AddSlice = gemm.sgemmTransBF16AddSlice;

// --- Io plumbing ---
//
// Zig 0.16 moved Mutex / Condition / thread-pool primitives into std.Io,
// because they're the abstraction point that lets a library compose with
// async runtimes, fibers, etc.  GEMM is pure CPU work and doesn't need
// cooperative semantics for its own sake, but we plumb Io through the
// public API so callers can supply *their* runtime's thread pool and so
// we have a place to add cancellation later.
//
// Two API surfaces are exposed:
//   - The canonical functions (sgemm, sgemmTransB, ...) take an Io
//     parameter, dispatch via std.Io.Group, and return Cancelable!void.
//     Callers that already have an Io (servers, CLIs, anything plumbing
//     std.Io.Threaded) should use these so matmul work composes with the
//     caller's thread pool and inherits cancellation semantics.
//   - The `*Sync` escape hatches (sgemmSync, sgemmTransBSync, ...) keep
//     the no-Io signature.  They use a process-wide raw-futex worker pool
//     internally for zero-allocation, low-latency dispatch on Linux; on
//     other OSes they execute synchronously.  Use these only when the
//     caller genuinely doesn't have an Io: tests, one-shot benchmarks,
//     leaf utility functions with no runtime context.
pub const Io = std.Io;
pub const Cancelable = Io.Cancelable;

// --- Thread pool selection ---

// Don't thread tiny matmuls; even a persistent pool's enqueue+signal costs
// ~1us per worker, so each worker needs a few hundred us of work to justify
// it.  Threshold = 4M FMAs: e.g. 77x77x512 attention QK^T (3M FMAs) stays
// single-threaded, while 77x512x512 QKV projection (20M FMAs) goes parallel.
const sgemm_thread_flops_threshold: u64 = 4_000_000;

// Hard cap on workers.  Beyond ~8 threads, the bandwidth-limited GEMM shapes
// in transformer inference saturate the memory bus.
const sgemm_max_workers: usize = pool.max_workers;

fn pickWorkers(m: usize, work: u64, min_rows_per_worker: usize) usize {
    if (work < sgemm_thread_flops_threshold) return 1;
    if (builtin.single_threaded) return 1;
    const cpu = cachedCpuCount();
    const by_rows = if (min_rows_per_worker == 0) sgemm_max_workers else m / min_rows_per_worker;
    return @max(1, @min(@min(sgemm_max_workers, cpu), by_rows));
}

inline fn rowChunkBoundary(m: usize, total: usize, idx: usize, mr_align: usize) usize {
    var b = (m * idx + total - 1) / total;
    // Round to MR boundary so each worker gets full register tiles.  The last
    // worker still owns the m-tail.
    if (idx < total) b = (b / mr_align) * mr_align;
    return b;
}

// Worker pool dispatch lives in `pool.zig`; sgemm-specific tiling thresholds
// stay here.

// --- Generic SGEMM dispatch helpers ---------------------------------------
//
// Both helpers split a `[0, m)` row range into `pickWorkers`-many chunks
// aligned to `sgemm_tile.MR`, then dispatch each chunk via the chosen
// concurrency primitive.  The per-shape wrappers (sgemmSync,
// sgemmTransBSync, ...) bring their own Ctx/AddSlice pair and let comptime
// stamp out the boilerplate; the previous incarnation of this file copied
// the same 25-line dispatch loop into each public wrapper.
//
// Every route hands its typed Ctx jobs to `pool.dispatchKernelJobs`: the
// spinning GEMM workers when they are free, otherwise `std.Io.Group.async`
// for an Io caller or the process-wide Sync pool.

/// Row dispatch: per-worker contexts copied from `template`, with
/// `m_start` / `m_end` overwritten per chunk.  `CtxT` must declare those
/// fields and a static `pub fn run(raw: *anyopaque) void` that calls the
/// shape's AddSlice worker.  `pool.dispatchKernelJobs` runs the jobs on the
/// spinning GEMM workers when free, else on the caller's Io (or the Sync
/// pool when `io` is null); an Io caller observes cancellation either way.
///
/// Single-source replacement for the previous Sync / Io dispatch
/// helpers, which built the same per-worker contexts but routed through
/// two different code paths.  Now both routes share 95% of the code.
fn dispatchRows(
    io: ?Io,
    comptime CtxT: type,
    template: CtxT,
    m: usize,
    work: u64,
) Cancelable!void {
    const workers = pickWorkers(m, work, sgemm_tile.MR);
    if (workers <= 1) {
        var ctx = template;
        ctx.m_start = 0;
        ctx.m_end = m;
        defer if (comptime @hasDecl(CtxT, "observe_workers")) {
            if (comptime CtxT.observe_workers) CtxT.collect(&.{ctx});
        };
        CtxT.run(@ptrCast(&ctx));
        return;
    }
    var contexts: [sgemm_max_workers]CtxT = undefined;
    var jobs: [sgemm_max_workers]PoolJob = undefined;
    var num_jobs: usize = 0;
    for (0..workers) |w| {
        const start = rowChunkBoundary(m, workers, w, sgemm_tile.MR);
        const end = if (w + 1 == workers) m else rowChunkBoundary(m, workers, w + 1, sgemm_tile.MR);
        if (start >= end) continue;
        contexts[num_jobs] = template;
        contexts[num_jobs].m_start = start;
        contexts[num_jobs].m_end = end;
        jobs[num_jobs] = .{ .fn_ptr = CtxT.run, .ctx = @ptrCast(&contexts[num_jobs]) };
        num_jobs += 1;
    }
    // Dispatch drains canceled jobs before returning. Collect private
    // worker values only after that drain, including partial canceled work.
    defer if (comptime @hasDecl(CtxT, "observe_workers")) {
        if (comptime CtxT.observe_workers) CtxT.collect(contexts[0..num_jobs]);
    };
    try pool.dispatchKernelJobs(io, jobs[0..num_jobs]);
}

pub const GemmObservation = gemm.GemmObservation;

/// Generic dispatch context for SGEMM entry points.  Each shape
/// instantiates this with its B-element type (f32 or f16) and the AddSlice
/// kernel that consumes that type.  The futex pool's PoolJob.fn_ptr expects
/// a `*const fn(*anyopaque) void`, so each instantiation generates its own
/// concrete `run` static method that re-casts the type-erased pointer.
///
/// The `add_slice` parameter is comptime, so each `dispatchRows` call
/// dispatches through the AddSlice it was instantiated with -- no runtime
/// indirection and no risk of mixing shapes.
fn SgemmDispatchCtx(comptime observing: bool, comptime BT: type, comptime add_slice: anytype, comptime selected_slice: anytype) type {
    return struct {
        m_start: usize,
        m_end: usize,
        n: usize,
        k: usize,
        alpha: f32,
        a: []const f32,
        b: []const BT,
        c_out: []f32,
        measurement: if (observing) struct { out: *GemmObservation, evidence: GemmObservation = .{} } else void = if (observing) undefined else {},
        pub const observe_workers = observing;
        fn collect(contexts: []const @This()) void {
            if (comptime !observing) return;
            if (contexts.len == 0) return;
            const out = contexts[0].measurement.out;
            out.dispatched_workers += contexts.len;
            for (contexts) |ctx| {
                out.entered_workers += ctx.measurement.evidence.entered_workers;
                out.returned_workers += ctx.measurement.evidence.returned_workers;
                for (&out.successful_leaf_returns, ctx.measurement.evidence.successful_leaf_returns) |*count, value| count.* += value;
            }
        }

        const Self = @This();

        fn run(raw: *anyopaque) void {
            const ctx: *Self = @ptrCast(@alignCast(raw));
            if (comptime observing) ctx.measurement.evidence.entered_workers = 1;
            defer if (comptime observing) {
                ctx.measurement.evidence.returned_workers = 1;
            };
            if (comptime observing) {
                const body = selected_slice(ctx.m_start, ctx.m_end, ctx.n, ctx.k, ctx.alpha, ctx.a, ctx.b, ctx.c_out);
                ctx.measurement.evidence.successful_leaf_returns[@backingInt(body)] += 1;
            } else add_slice(ctx.m_start, ctx.m_end, ctx.n, ctx.k, ctx.alpha, ctx.a, ctx.b, ctx.c_out);
        }
    };
}

/// Column dispatch for C = A @ B^T with few rows (decode GEMV). Row
/// dispatch cannot split few rows, so each worker instead owns a contiguous
/// range of output columns, i.e. a contiguous panel of B rows, and streams
/// it once against groups of rows of A. Results are bit-identical to the
/// row-dispatched path: each output element is one kernel dot product.
fn TransBColsCtx(comptime observing: bool, comptime BT: type) type {
    return struct {
        n_start: usize,
        n_end: usize,
        m: usize,
        n: usize,
        k: usize,
        alpha: f32,
        a: []const f32,
        b: []const BT,
        c_out: []f32,
        measurement: if (observing) struct { out: *GemmObservation, evidence: GemmObservation = .{} } else void = if (observing) undefined else {},
        pub const observe_workers = observing;
        fn collect(contexts: []const @This()) void {
            if (comptime !observing) return;
            if (contexts.len == 0) return;
            const out = contexts[0].measurement.out;
            out.dispatched_workers += contexts.len;
            for (contexts) |ctx| {
                out.entered_workers += ctx.measurement.evidence.entered_workers;
                out.returned_workers += ctx.measurement.evidence.returned_workers;
                for (&out.successful_leaf_returns, ctx.measurement.evidence.successful_leaf_returns) |*count, value| count.* += value;
            }
        }

        const Self = @This();

        fn run(raw: *anyopaque) void {
            const ctx: *Self = @ptrCast(@alignCast(raw));
            if (comptime observing) ctx.measurement.evidence.entered_workers = 1;
            defer if (comptime observing) {
                ctx.measurement.evidence.returned_workers = 1;
            };
            const body = gemm.sgemmTransBFewRowsSelected(BT, ctx.m, ctx.n_start, ctx.n_end, ctx.n, ctx.k, ctx.alpha, ctx.a, ctx.b, ctx.c_out);
            if (comptime observing) ctx.measurement.evidence.successful_leaf_returns[@backingInt(body)] += 1;
        }
    };
}

const min_cols_per_worker: usize = 64;
const cols_min_b_elements: usize = 256 * 1024;

/// Returns false when column dispatch does not apply; the caller then uses
/// row dispatch.
fn dispatchColsTransB(
    io: ?Io,
    comptime CtxT: type,
    template: CtxT,
    m: usize,
    n: usize,
    work: u64,
) Cancelable!bool {
    if (m >= few_rows_max) return false;
    // Few-row products stream B once and are bandwidth-bound: split them by
    // columns once B reaches 1 MiB of f32, below the FMA threshold.
    if (builtin.single_threaded or (work < sgemm_thread_flops_threshold and work / @max(m, 1) < cols_min_b_elements)) return false;
    const workers = @min(@min(sgemm_max_workers, cachedCpuCount()), n / min_cols_per_worker);
    if (workers <= 1) return false;
    var contexts: [sgemm_max_workers]CtxT = undefined;
    var jobs: [sgemm_max_workers]PoolJob = undefined;
    var num_jobs: usize = 0;
    for (0..workers) |w| {
        // Keep NR-aligned panels so every worker stays on the tiled path.
        const start = ((n * w / workers) / sgemm_tile.NR) * sgemm_tile.NR;
        const end = if (w + 1 == workers) n else ((n * (w + 1) / workers) / sgemm_tile.NR) * sgemm_tile.NR;
        if (start >= end) continue;
        contexts[num_jobs] = template;
        contexts[num_jobs].n_start = start;
        contexts[num_jobs].n_end = end;
        jobs[num_jobs] = .{ .fn_ptr = CtxT.run, .ctx = @ptrCast(&contexts[num_jobs]) };
        num_jobs += 1;
    }
    defer if (comptime CtxT.observe_workers) CtxT.collect(contexts[0..num_jobs]);
    try pool.dispatchKernelJobs(io, jobs[0..num_jobs]);
    return true;
}

fn FewRowsCtx(comptime observing: bool) type {
    return struct {
        n_start: usize,
        n_end: usize,
        m: usize,
        n: usize,
        k: usize,
        alpha: f32,
        a: []const f32,
        b: []const f32,
        c_out: []f32,
        measurement: if (observing) struct { out: *GemmObservation, evidence: GemmObservation = .{} } else void = if (observing) undefined else {},
        pub const observe_workers = observing;
        fn collect(contexts: []const @This()) void {
            if (comptime !observing) return;
            if (contexts.len == 0) return;
            const out = contexts[0].measurement.out;
            out.dispatched_workers += contexts.len;
            for (contexts) |ctx| {
                out.entered_workers += ctx.measurement.evidence.entered_workers;
                out.returned_workers += ctx.measurement.evidence.returned_workers;
                for (&out.successful_leaf_returns, ctx.measurement.evidence.successful_leaf_returns) |*count, value| count.* += value;
            }
        }
        fn run(raw: *anyopaque) void {
            const ctx: *@This() = @ptrCast(@alignCast(raw));
            if (comptime observing) ctx.measurement.evidence.entered_workers = 1;
            defer if (comptime observing) {
                ctx.measurement.evidence.returned_workers = 1;
            };
            const body = gemm.sgemmFewRowsSelected(ctx.m, ctx.n_start, ctx.n_end, ctx.n, ctx.k, ctx.alpha, ctx.a, ctx.b, ctx.c_out);
            if (comptime observing) ctx.measurement.evidence.successful_leaf_returns[@backingInt(body)] += 1;
        }
    };
}

/// `sgemm` for fewer than `few_rows_max` rows: B streams once per group of
/// rows, so the product is bandwidth-bound. Like the transposed few-row
/// route, workers split columns once B reaches 1 MiB of f32.
fn dispatchFewRows(io: ?Io, comptime observing: bool, template: FewRowsCtx(observing)) Cancelable!void {
    const work = @as(u64, template.m) * @as(u64, template.n) * @as(u64, template.k);
    const threaded = !builtin.single_threaded and (work >= sgemm_thread_flops_threshold or template.k * template.n >= cols_min_b_elements);
    const workers = if (threaded) @max(1, @min(@min(sgemm_max_workers, cachedCpuCount()), template.n / min_cols_per_worker)) else 1;
    var contexts: [sgemm_max_workers]FewRowsCtx(observing) = undefined;
    var jobs: [sgemm_max_workers]PoolJob = undefined;
    var num_jobs: usize = 0;
    // Whole AVX-512 vectors per worker; only the last range has a tail.
    const align_cols = 16;
    for (0..workers) |w| {
        const start = template.n * w / workers / align_cols * align_cols;
        const end = if (w + 1 == workers) template.n else template.n * (w + 1) / workers / align_cols * align_cols;
        if (start >= end) continue;
        contexts[num_jobs] = template;
        contexts[num_jobs].n_start = start;
        contexts[num_jobs].n_end = end;
        jobs[num_jobs] = .{ .fn_ptr = FewRowsCtx(observing).run, .ctx = @ptrCast(&contexts[num_jobs]) };
        num_jobs += 1;
    }
    defer if (comptime observing) FewRowsCtx(observing).collect(contexts[0..num_jobs]);
    if (num_jobs == 1) {
        FewRowsCtx(observing).run(@ptrCast(&contexts[0]));
    } else try pool.dispatchKernelJobs(io, jobs[0..num_jobs]);
}

fn fewRowsTemplate(comptime observing: bool, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, c_out: []f32, out: if (observing) *GemmObservation else void) FewRowsCtx(observing) {
    return .{ .n_start = 0, .n_end = 0, .m = m, .n = n, .k = k, .alpha = alpha, .a = a, .b = b, .c_out = c_out, .measurement = if (observing) .{ .out = out } else {} };
}

/// Rows below which `sgemm` takes the few-row route: the panel route's
/// threshold, fixed because `sgemm_tile` describes the baseline target.
const few_rows_max: usize = panel_min_rows;

pub const PanelEncoding = gemm.PanelEncoding;
pub const PanelLayout = gemm.PanelLayout;

/// Rows of A from which decoding B into column panels once per call beats
/// the dot-product tiles. Measured on AVX2 and AVX-512 hosts for 16 to 750
/// rows; other targets keep the dot-product tiles.
const panel_min_rows: usize = 16;

/// Whether `sgemm` and `sgemmTransB*` route this shape to the column-panel
/// kernel, which packs each block of B once for every row tile of A.
pub fn transBPanelsPreferred(m: usize, n: usize, k: usize) bool {
    if (comptime !gemm.x86.enabled) return false;
    if (!gemm.x86.selected().hasAvx2()) return false;
    return m >= panel_min_rows and n >= 2 * gemm.transBPanelColumns() and k >= 32;
}

fn PanelsCtx(comptime observing: bool) type {
    return struct {
        n_start: usize,
        n_end: usize,
        encoding: PanelEncoding,
        b_layout: PanelLayout,
        m: usize,
        n: usize,
        k: usize,
        alpha: f32,
        a: []const f32,
        b: []const u8,
        c_out: []f32,
        /// Applied by each worker to its own columns; see `panelColumns`.
        beta: f32 = 1,
        measurement: if (observing) struct { out: *GemmObservation, evidence: GemmObservation = .{} } else void = if (observing) undefined else {},
        pub const observe_workers = observing;
        fn collect(contexts: []const @This()) void {
            if (comptime !observing) return;
            if (contexts.len == 0) return;
            const out = contexts[0].measurement.out;
            out.dispatched_workers += contexts.len;
            for (contexts) |ctx| {
                out.entered_workers += ctx.measurement.evidence.entered_workers;
                out.returned_workers += ctx.measurement.evidence.returned_workers;
                for (&out.successful_leaf_returns, ctx.measurement.evidence.successful_leaf_returns) |*count, value| count.* += value;
            }
        }

        fn run(raw: *anyopaque) void {
            const ctx: *@This() = @ptrCast(@alignCast(raw));
            if (comptime observing) ctx.measurement.evidence.entered_workers = 1;
            defer if (comptime observing) {
                ctx.measurement.evidence.returned_workers = 1;
            };
            const body = gemm.sgemmPanelsSelected(ctx.encoding, ctx.b_layout, ctx.n_start, ctx.n_end, ctx.m, ctx.n, ctx.k, ctx.alpha, ctx.a, ctx.b, ctx.beta, ctx.c_out);
            if (comptime observing) ctx.measurement.evidence.successful_leaf_returns[@backingInt(body)] += 1;
        }
    };
}

/// Splits output columns across workers in whole panel tiles; every worker
/// decodes only its own rows of B and streams all rows of A against them.
fn dispatchPanels(io: ?Io, comptime observing: bool, template: PanelsCtx(observing)) Cancelable!void {
    // Prepacked workers start on column-group boundaries.
    const tile = if (template.b_layout == .prepacked) @max(gemm.transBPanelColumns(), prepared_gemm.prepacked_columns) else gemm.transBPanelColumns();
    const work = @as(u64, template.m) * @as(u64, template.n) * @as(u64, template.k);
    // Few rows stream B once and are bandwidth-bound: split columns once B
    // reaches 1 MiB of f32, as the transposed few-row route does.
    const streamed = template.n * template.k >= cols_min_b_elements;
    const workers = pickWorkers(template.n, if (streamed) @max(work, sgemm_thread_flops_threshold) else work, 2 * tile);
    var contexts: [sgemm_max_workers]PanelsCtx(observing) = undefined;
    var jobs: [sgemm_max_workers]PoolJob = undefined;
    var num_jobs: usize = 0;
    const tiles = template.n / tile;
    for (0..workers) |w| {
        const start = tiles * w / workers * tile;
        const end = if (w + 1 == workers) template.n else tiles * (w + 1) / workers * tile;
        if (start >= end) continue;
        contexts[num_jobs] = template;
        contexts[num_jobs].n_start = start;
        contexts[num_jobs].n_end = end;
        jobs[num_jobs] = .{ .fn_ptr = PanelsCtx(observing).run, .ctx = @ptrCast(&contexts[num_jobs]) };
        num_jobs += 1;
    }
    defer if (comptime observing) PanelsCtx(observing).collect(contexts[0..num_jobs]);
    if (num_jobs == 1) {
        PanelsCtx(observing).run(@ptrCast(&contexts[0]));
    } else try pool.dispatchKernelJobs(io, jobs[0..num_jobs]);
}

fn panelsTemplate(comptime observing: bool, encoding: PanelEncoding, b_layout: PanelLayout, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, c_out: []f32, out: if (observing) *GemmObservation else void) PanelsCtx(observing) {
    return .{ .n_start = 0, .n_end = 0, .encoding = encoding, .b_layout = b_layout, .m = m, .n = n, .k = k, .alpha = alpha, .a = a, .b = b, .c_out = c_out, .measurement = if (observing) .{ .out = out } else {} };
}

/// C = alpha * A @ B^T + beta * C with B[n, k] rows stored in `encoding`
/// (f32, f16, or 32-value q4_0 / q8_0 blocks; k must be a multiple of 32
/// for blocks). B is decoded into column panels once per call, so the cost
/// is the f32 panel GEMM plus one pass over B, whatever the encoding.
pub fn sgemmTransBPanels(io: ?Io, encoding: PanelEncoding, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, beta: f32, c_out: []f32) (Cancelable || error{InvalidTensorShape})!void {
    const row_bytes = encoding.rowBytes(k) orelse return error.InvalidTensorShape;
    if (a.len < m * k or b.len < n * row_bytes or c_out.len < m * n) return error.InvalidTensorShape;
    if (m == 0 or n == 0) return;
    if (k == 0) return applyBeta(c_out[0 .. m * n], beta);
    var template = panelsTemplate(false, encoding, .n_by_k, m, n, k, alpha, a, b, c_out, {});
    template.beta = beta;
    try dispatchPanels(io, false, template);
}

/// Column-group layout of f32 and f16 weights for `sgemmTransBPrepacked`;
/// see `prepared_gemm.prepackColumns`.
pub const prepackedBytes = prepared_gemm.prepackedBytes;
pub const prepackColumns = prepared_gemm.prepackColumns;

/// `sgemmTransBPanels` over a weight already rearranged by `prepackColumns`
/// (f32 or f16): no per-call decode or transpose, so short inputs cost the
/// panel GEMM and one contiguous pass over the weight.
pub fn sgemmTransBPrepacked(io: ?Io, encoding: PanelEncoding, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, beta: f32, c_out: []f32) (Cancelable || error{InvalidTensorShape})!void {
    const bytes = prepared_gemm.prepackedBytes(encoding, n, k) orelse return error.InvalidTensorShape;
    if (a.len < m * k or b.len < bytes or c_out.len < m * n) return error.InvalidTensorShape;
    if (@intFromPtr(b.ptr) % 64 != 0) return error.InvalidTensorShape;
    if (m == 0 or n == 0) return;
    if (k == 0) return applyBeta(c_out[0 .. m * n], beta);
    var template = panelsTemplate(false, encoding, .prepacked, m, n, k, alpha, a, b, c_out, {});
    template.beta = beta;
    try dispatchPanels(io, false, template);
}

fn SgemmTransBF16ColsCtx(comptime observing: bool) type {
    return TransBColsCtx(observing, f16);
}
fn SgemmTransBBf16ColsCtx(comptime observing: bool) type {
    return TransBColsCtx(observing, gemm.Bf16);
}
fn SgemmTransBColsCtx(comptime observing: bool) type {
    return TransBColsCtx(observing, f32);
}
fn SgemmCtx(comptime observing: bool) type {
    return SgemmDispatchCtx(observing, f32, sgemmAddSlice, gemm.sgemmAddSliceSelected);
}
fn SgemmTransBCtx(comptime observing: bool) type {
    return SgemmDispatchCtx(observing, f32, sgemmTransBAddSlice, gemm.sgemmTransBAddSliceSelected);
}
fn SgemmTransBF16Ctx(comptime observing: bool) type {
    return SgemmDispatchCtx(observing, f16, sgemmTransBF16AddSlice, gemm.sgemmTransBF16AddSliceSelected);
}
fn SgemmTransBBf16Ctx(comptime observing: bool) type {
    return SgemmDispatchCtx(observing, gemm.Bf16, gemm.sgemmTransBBf16AddSlice, gemm.sgemmTransBBf16AddSliceSelected);
}
pub const Bf16 = gemm.Bf16;

// --- sgemm: C = alpha * A @ B + beta * C ---

/// Pure Zig SGEMM: C = alpha * A @ B + beta * C
pub fn sgemmSync(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) void {
    return sgemmSyncPolicy(false, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmSyncObserved(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: ?*GemmObservation,
) void {
    if (out) |value| return sgemmSyncPolicy(true, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmSyncPolicy(false, m, n, k, alpha, a, b, beta, c_out, {});
}
fn sgemmSyncPolicy(
    comptime observing: bool,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: if (observing) *GemmObservation else void,
) void {
    if (m == 0 or n == 0) return;
    if (k != 0 and transBPanelsPreferred(m, n, k)) {
        var template = panelsTemplate(observing, .f32, .k_by_n, m, n, k, alpha, a, std.mem.sliceAsBytes(b[0 .. k * n]), c_out, out);
        template.beta = beta;
        return dispatchPanels(null, observing, template) catch unreachable;
    }
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    if (m < few_rows_max) return dispatchFewRows(null, observing, fewRowsTemplate(observing, m, n, k, alpha, a, b, c_out, out)) catch unreachable;
    const work = @as(u64, m) * @as(u64, n) * @as(u64, k);
    dispatchRows(null, SgemmCtx(observing), .{
        .m_start = 0,
        .m_end = 0,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, work) catch unreachable;
}

// --- sgemmTransBF16Weights: C = alpha * A @ B^T + beta * C, B in f16 ---
//
// Halves weight memory bandwidth by consuming f16 weights directly: the inner
// K-loop loads @Vector(V, f16), upcasts to @Vector(V, f32) on-chip via F16C
// (VCVTPH2PS) or the AVX-512 FP16 instructions, then FMAs.  Accumulation
// stays in f32, so the only precision loss is whatever was already in the
// weight quantization.  Avoids the up-front f16 -> f32 weight materialization
// that the previous path did via convertTensorToOwnedF32.

/// Pure Zig SGEMM with B in f16 + transposed: C = alpha * A @ B^T + beta * C.
/// A and C are f32; B is f16 and consumed directly without prior up-cast.
pub fn sgemmTransBF16WeightsSync(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f16,
    beta: f32,
    c_out: []f32,
) void {
    return sgemmTransBTypedSyncPolicy(f16, false, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmTransBF16WeightsSyncObserved(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f16,
    beta: f32,
    c_out: []f32,
    out: ?*GemmObservation,
) void {
    if (out) |value| return sgemmTransBTypedSyncPolicy(f16, true, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmTransBTypedSyncPolicy(f16, false, m, n, k, alpha, a, b, beta, c_out, {});
}
fn sgemmTransBTypedSyncPolicy(
    comptime BT: type,
    comptime observing: bool,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const BT,
    beta: f32,
    c_out: []f32,
    out: if (observing) *GemmObservation else void,
) void {
    if (m == 0 or n == 0) return;
    if (BT == f16 and k != 0 and transBPanelsPreferred(m, n, k)) {
        var template = panelsTemplate(observing, .f16, .n_by_k, m, n, k, alpha, a, std.mem.sliceAsBytes(b), c_out, out);
        template.beta = beta;
        return dispatchPanels(null, observing, template) catch unreachable;
    }
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    const work = @as(u64, m) * @as(u64, n) * @as(u64, k);
    if (dispatchColsTransB(null, if (BT == f16) SgemmTransBF16ColsCtx(observing) else SgemmTransBBf16ColsCtx(observing), .{
        .n_start = 0,
        .n_end = 0,
        .m = m,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, n, work) catch unreachable) return;
    dispatchRows(null, if (BT == f16) SgemmTransBF16Ctx(observing) else SgemmTransBBf16Ctx(observing), .{
        .m_start = 0,
        .m_end = 0,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, work) catch unreachable;
}

// --- sgemmTransB: C = alpha * A @ B^T + beta * C ---

/// Pure Zig SGEMM with B transposed: C = alpha * A @ B^T + beta * C
pub fn sgemmTransBSync(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) void {
    return sgemmTransBSyncPolicy(false, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmTransBSyncObserved(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: ?*GemmObservation,
) void {
    if (out) |value| return sgemmTransBSyncPolicy(true, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmTransBSyncPolicy(false, m, n, k, alpha, a, b, beta, c_out, {});
}
fn sgemmTransBSyncPolicy(
    comptime observing: bool,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: if (observing) *GemmObservation else void,
) void {
    if (m == 0 or n == 0) return;
    if (k != 0 and transBPanelsPreferred(m, n, k)) {
        var template = panelsTemplate(observing, .f32, .n_by_k, m, n, k, alpha, a, std.mem.sliceAsBytes(b), c_out, out);
        template.beta = beta;
        return dispatchPanels(null, observing, template) catch unreachable;
    }
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    const work = @as(u64, m) * @as(u64, n) * @as(u64, k);
    if (dispatchColsTransB(null, SgemmTransBColsCtx(observing), .{
        .n_start = 0,
        .n_end = 0,
        .m = m,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, n, work) catch unreachable) return;
    dispatchRows(null, SgemmTransBCtx(observing), .{
        .m_start = 0,
        .m_end = 0,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, work) catch unreachable;
}

// Per-worker compute slice: process rows [m_start, m_end) and ADD into C.
// Caller has already pre-scaled C by beta.  Mirrors the previous sgemmTransB
// kernel body, but on a row range rather than [0, m).

/// Pure Zig SGEMM with A transposed: C = alpha * A^T @ B + beta * C
/// L2 normalize a batch of vectors in-place.
pub fn l2Normalize(embeddings: []f32, dim: usize) void {
    const batch = embeddings.len / dim;
    for (0..batch) |i| {
        const vec = embeddings[i * dim .. (i + 1) * dim];
        var norm: f32 = 0.0;
        for (vec) |v| norm += v * v;
        norm = @sqrt(norm);
        if (norm > 0.0) {
            for (vec) |*v| v.* /= norm;
        }
    }
}

/// Mean pool over sequence dimension with attention mask: [batch, seq, hidden] -> [batch, hidden]
pub fn meanPool(
    allocator: std.mem.Allocator,
    hidden_states: []const f32,
    attention_mask: []const i32,
    batch: usize,
    seq_len: usize,
    hidden: usize,
) ![]f32 {
    const result = try allocator.alloc(f32, batch * hidden);
    for (0..batch) |b| @import("antfly_tile").norm.maskedMeanTyped(primitives.vec_len, i32, hidden_states[b * seq_len * hidden ..][0 .. seq_len * hidden], attention_mask[b * seq_len ..][0..seq_len], result[b * hidden ..][0..hidden], seq_len, hidden);

    return result;
}
pub const t5RelativePositionBucket = attention.t5RelativePositionBucket;
pub const ropeCore = attention.ropeCore;
pub const ropeCoreWithPositions = attention.ropeCoreWithPositions;
pub const flashCausalAttentionHost = attention.flashCausalAttentionHost;
pub const flashCausalAttentionHostInto = attention.flashCausalAttentionHostInto;
pub const flashCausalAttentionHostIntoWithGemm = attention.flashCausalAttentionHostIntoWithGemm;
pub const FlashCausalWorkspace = attention.FlashCausalWorkspace;
pub const FlashCausalAttentionWorkspace = attention.FlashCausalAttentionWorkspace;
pub const flashCausalAttentionHostWithWorkspace = attention.flashCausalAttentionHostWithWorkspace;
pub const flashAttentionHost = attention.flashAttentionHost;
pub const flashAttentionHostWithIo = attention.flashAttentionHostWithIo;
pub const segmentAttentionHost = attention.segmentAttentionHost;
pub const segmentAttentionHostWithGemm = attention.segmentAttentionHostWithGemm;
pub const segmentAttentionHostWithGemmParallelIo = attention.segmentAttentionHostWithGemmParallelIo;
pub const segmentAttentionHostWithGemmSerialIo = attention.segmentAttentionHostWithGemmSerialIo;
pub const segmentTrainingAttentionForwardHost = attention.segmentTrainingAttentionForwardHost;
pub const segmentTrainingAttentionBackwardHost = attention.segmentTrainingAttentionBackwardHost;
pub const SegmentTrainingAttentionForward = attention.SegmentTrainingAttentionForward;
pub const SegmentTrainingAttentionGradient = attention.SegmentTrainingAttentionGradient;
pub const segmentAttentionDropoutKeep = attention.segmentAttentionDropoutKeep;
pub const crossAttentionHost = attention.crossAttentionHost;
pub const crossAttentionHostInto = attention.crossAttentionHostInto;
pub const debertaDisentangledAttentionHost = attention.debertaDisentangledAttentionHost;
pub const debertaDisentangledAttentionHostMapped = attention.debertaDisentangledAttentionHostMapped;
pub const relativeShiftAttentionHost = attention.relativeShiftAttentionHost;
pub const relativeShiftAttentionScratchBytes = attention.relativeShiftAttentionScratchBytes;
pub const WindowPack = layout.WindowPack;
pub const padTokensToWindows = layout.padTokensToWindows;
pub const unpadWindowTokens = layout.unpadWindowTokens;
pub const channelAttention = attention.channelAttention;
pub const dot = primitives.dot;
pub const axpy = primitives.axpy;

// Register-tiled microkernel: accumulate alpha * A_block @ B_block into a
// MR x (NR_VECS * V) tile of C in registers, then add to C in one pass.
// A_block is MR rows of A starting at row `i_base`; lda = k.
// B_block is the full panel of B starting at column `j_base`; ldb = n.
// C_block has stride ldc = n.  Caller is responsible for pre-scaling C by beta.
// --- Io-aware variants ---
//
// Same kernels, but parallel dispatch goes through `std.Io.Group.async` so
// the work is scheduled on the caller's runtime thread pool (typically a
// long-lived `std.Io.Threaded` instance owned by the application).  This
// avoids hand-rolling a process-wide thread pool inside lib/linalg and
// gives us a future hook for cancellation and async runtimes.
//
// The implementation reuses the same `*AddSlice` worker functions as the
// legacy void variants -- only the dispatch differs.  Single-threaded /
// below-threshold paths run inline on the calling thread (no Group).

// Note: the Io path also uses `pickWorkers`; over-emitting is safe because
// `io.Group.async` falls back to synchronous execution when no worker
// thread is available.

/// SGEMM: C = alpha * A @ B + beta * C.  Parallel work is dispatched via
/// `io.Group.async`; pass any `std.Io` implementation (typically from
/// `std.Io.Threaded`).  Use `sgemmSync` if you don't have an Io.
pub fn sgemm(
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) Cancelable!void {
    return sgemmPolicy(false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmObserved(
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: ?*GemmObservation,
) Cancelable!void {
    if (out) |value| return sgemmPolicy(true, io, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmPolicy(false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
fn sgemmPolicy(
    comptime observing: bool,
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: if (observing) *GemmObservation else void,
) Cancelable!void {
    if (m == 0 or n == 0) return;
    if (k != 0 and transBPanelsPreferred(m, n, k)) {
        var template = panelsTemplate(observing, .f32, .k_by_n, m, n, k, alpha, a, std.mem.sliceAsBytes(b[0 .. k * n]), c_out, out);
        template.beta = beta;
        return dispatchPanels(io, observing, template);
    }
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    if (m < few_rows_max) return dispatchFewRows(io, observing, fewRowsTemplate(observing, m, n, k, alpha, a, b, c_out, out));
    const work = @as(u64, m) * @as(u64, n) * @as(u64, k);
    return dispatchRows(io, SgemmCtx(observing), .{
        .m_start = 0,
        .m_end = 0,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, work);
}

/// SGEMM with B transposed: C = alpha * A @ B^T + beta * C.  Parallel work
/// dispatches via `io.Group.async`.  Use `sgemmTransBSync` for a no-Io call.
pub fn sgemmTransB(
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) Cancelable!void {
    return sgemmTransBPolicy(false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmTransBObserved(
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: ?*GemmObservation,
) Cancelable!void {
    if (out) |value| return sgemmTransBPolicy(true, io, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmTransBPolicy(false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
fn sgemmTransBPolicy(
    comptime observing: bool,
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    out: if (observing) *GemmObservation else void,
) Cancelable!void {
    if (m == 0 or n == 0) return;
    if (k != 0 and transBPanelsPreferred(m, n, k)) {
        var template = panelsTemplate(observing, .f32, .n_by_k, m, n, k, alpha, a, std.mem.sliceAsBytes(b), c_out, out);
        template.beta = beta;
        return dispatchPanels(io, observing, template);
    }
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    const work = @as(u64, m) * @as(u64, n) * @as(u64, k);
    if (try dispatchColsTransB(io, SgemmTransBColsCtx(observing), .{
        .n_start = 0,
        .n_end = 0,
        .m = m,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, n, work)) return;
    return dispatchRows(io, SgemmTransBCtx(observing), .{
        .m_start = 0,
        .m_end = 0,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, work);
}

/// SGEMM with f16 weights consumed directly via @floatCast (F16C / AVX-512
/// FP16 on x86); A and C are f32, accumulation in f32.  Use
/// `sgemmTransBF16WeightsSync` for a no-Io call.
pub fn sgemmTransBF16Weights(
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f16,
    beta: f32,
    c_out: []f32,
) Cancelable!void {
    return sgemmTransBTypedPolicy(f16, false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmTransBF16WeightsObserved(
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f16,
    beta: f32,
    c_out: []f32,
    out: ?*GemmObservation,
) Cancelable!void {
    if (out) |value| return sgemmTransBTypedPolicy(f16, true, io, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmTransBTypedPolicy(f16, false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
fn sgemmTransBTypedPolicy(
    comptime BT: type,
    comptime observing: bool,
    io: Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const BT,
    beta: f32,
    c_out: []f32,
    out: if (observing) *GemmObservation else void,
) Cancelable!void {
    if (m == 0 or n == 0) return;
    if (BT == f16 and k != 0 and transBPanelsPreferred(m, n, k)) {
        var template = panelsTemplate(observing, .f16, .n_by_k, m, n, k, alpha, a, std.mem.sliceAsBytes(b), c_out, out);
        template.beta = beta;
        return dispatchPanels(io, observing, template);
    }
    applyBeta(c_out[0 .. m * n], beta);
    if (k == 0) return;
    const work = @as(u64, m) * @as(u64, n) * @as(u64, k);
    if (try dispatchColsTransB(io, if (BT == f16) SgemmTransBF16ColsCtx(observing) else SgemmTransBBf16ColsCtx(observing), .{
        .n_start = 0,
        .n_end = 0,
        .m = m,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, n, work)) return;
    return dispatchRows(io, if (BT == f16) SgemmTransBF16Ctx(observing) else SgemmTransBBf16Ctx(observing), .{
        .m_start = 0,
        .m_end = 0,
        .n = n,
        .k = k,
        .alpha = alpha,
        .a = a,
        .b = b,
        .c_out = c_out,
        .measurement = if (observing) .{ .out = out } else {},
    }, m, work);
}

/// SGEMM with BF16 weights (each word the upper half of an F32), widened on
/// chip; A and C are f32, accumulation in f32. Rows of A below a register
/// tile split B by columns, and each row's sums are the same whichever rows
/// share its call.
pub fn sgemmTransBBf16Weights(io: Io, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const Bf16, beta: f32, c_out: []f32) Cancelable!void {
    return sgemmTransBTypedPolicy(Bf16, false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmTransBBf16WeightsObserved(io: Io, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const Bf16, beta: f32, c_out: []f32, out: ?*GemmObservation) Cancelable!void {
    if (out) |value| return sgemmTransBTypedPolicy(Bf16, true, io, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmTransBTypedPolicy(Bf16, false, io, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmTransBBf16WeightsSync(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const Bf16, beta: f32, c_out: []f32) void {
    return sgemmTransBTypedSyncPolicy(Bf16, false, m, n, k, alpha, a, b, beta, c_out, {});
}
pub fn sgemmTransBBf16WeightsSyncObserved(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const Bf16, beta: f32, c_out: []f32, out: ?*GemmObservation) void {
    if (out) |value| return sgemmTransBTypedSyncPolicy(Bf16, true, m, n, k, alpha, a, b, beta, c_out, value);
    return sgemmTransBTypedSyncPolicy(Bf16, false, m, n, k, alpha, a, b, beta, c_out, {});
}

test "sgemmTransBBf16Weights matches sgemmTransB on widened weights, and a row's sums do not depend on its neighbours" {
    const m = 5;
    const n = 300;
    const k = 133;
    var prng = std.Random.DefaultPrng.init(0xbf16);
    const random = prng.random();
    const a = try std.testing.allocator.alloc(f32, m * k);
    defer std.testing.allocator.free(a);
    const words = try std.testing.allocator.alloc(Bf16, n * k);
    defer std.testing.allocator.free(words);
    const wide = try std.testing.allocator.alloc(f32, n * k);
    defer std.testing.allocator.free(wide);
    for (a) |*value| value.* = random.float(f32) - 0.5;
    for (words, wide) |*word, *value| {
        word.* = @truncate(@as(u32, @bitCast(random.float(f32) - 0.5)) >> 16);
        value.* = @bitCast(@as(u32, word.*) << 16);
    }
    const want = try std.testing.allocator.alloc(f32, m * n);
    defer std.testing.allocator.free(want);
    const got = try std.testing.allocator.alloc(f32, m * n);
    defer std.testing.allocator.free(got);
    sgemmTransBSync(m, n, k, 1.0, a, wide, 0.0, want);
    sgemmTransBBf16WeightsSync(m, n, k, 1.0, a, words, 0.0, got);
    for (want, got) |expected, actual| try std.testing.expectApproxEqAbs(expected, actual, 1e-4);
    // Each row alone gives the bits it gets among the others.
    for (0..m) |row| {
        var one: [n]f32 = undefined;
        sgemmTransBBf16WeightsSync(1, n, k, 1.0, a[row * k ..][0..k], words, 0.0, &one);
        try std.testing.expectEqualSlices(f32, got[row * n ..][0..n], &one);
    }
}

// Pull in tests defined in our submodules so `zig build test-linalg` runs
// them too.  Without this, only tests living directly in mod.zig are picked
// up by the test runner.
test {
    std.testing.refAllDecls(x86);
    std.testing.refAllDecls(@import("cpu_budget.zig"));
    std.testing.refAllDecls(attention);
    std.testing.refAllDecls(attention_bf16);
    std.testing.refAllDecls(bf16_gemm);
    std.testing.refAllDecls(primitives);
    std.testing.refAllDecls(layout);
}

test "l2 normalize" {
    var data = [_]f32{ 3.0, 4.0, 0.0, 1.0 };
    l2Normalize(&data, 2);
    try std.testing.expectApproxEqAbs(@as(f32, 0.6), data[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.8), data[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), data[2], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), data[3], 1e-6);
}

test "sgemm identity multiply" {
    const a = [_]f32{ 1, 0, 0, 1 };
    const b = [_]f32{ 1, 2, 3, 4 };
    var result = [_]f32{ 0, 0, 0, 0 };
    sgemmSync(2, 2, 2, 1.0, &a, &b, 0.0, &result);
    try std.testing.expectEqualSlices(f32, &b, &result);
}

test "sgemmTransA computes A^T @ B" {
    const a = [_]f32{ 1, 2, 3, 4, 5, 6 };
    const b = [_]f32{ 1, 2, 3 };
    var result = [_]f32{ 0, 0 };
    sgemmTransA(2, 1, 3, 1.0, &a, &b, 0.0, &result);
    try std.testing.expectApproxEqAbs(@as(f32, 22.0), result[0], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 28.0), result[1], 1e-5);
}

test "meanPool with mask" {
    const allocator = std.testing.allocator;
    const hidden_states = [_]f32{
        1,   2,
        3,   4,
        100, 100,
    };
    const attention_mask = [_]i32{ 1, 1, 0 };
    const pooled = try meanPool(allocator, &hidden_states, &attention_mask, 1, 3, 2);
    defer allocator.free(pooled);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), pooled[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), pooled[1], 1e-6);
}

// Reference scalar matmul for sgemmTransB (B is row-major [n, k]).
fn refMatmulTransBForTest(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c: []f32,
) void {
    for (0..m) |i| {
        for (0..n) |j| {
            var sum: f32 = 0.0;
            for (0..k) |l| sum += a[i * k + l] * b[j * k + l];
            c[i * n + j] = alpha * sum + beta * c[i * n + j];
        }
    }
}

test "sgemmTransB threaded path matches reference" {
    const allocator = std.testing.allocator;
    // Shape large enough to trip the >= 4M FMA threading threshold.
    const m: usize = 96;
    const n: usize = 96;
    const k: usize = 480;

    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    const b = try allocator.alloc(f32, n * k);
    defer allocator.free(b);
    const c_ref = try allocator.alloc(f32, m * n);
    defer allocator.free(c_ref);
    const c_test = try allocator.alloc(f32, m * n);
    defer allocator.free(c_test);

    var prng = std.Random.DefaultPrng.init(0xa11ce);
    const rand = prng.random();
    for (a) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    for (b) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    @memset(c_ref, 0);
    @memset(c_test, 0);

    refMatmulTransBForTest(m, n, k, 1.0, a, b, 0.0, c_ref);
    sgemmTransBSync(m, n, k, 1.0, a, b, 0.0, c_test);

    for (c_ref, c_test) |x, y| try std.testing.expect(@abs(x - y) < 5e-4);
}

// The canonical sgemmTransB takes an Io and dispatches via io.Group.async;
// this test validates that path against sgemmTransBSync (which uses the
// process-wide futex pool).  Both should produce identical results.
test "sgemmTransB Io path matches sync via std.Io.Threaded" {
    const allocator = std.testing.allocator;
    if (builtin.single_threaded) return error.SkipZigTest;

    var threaded = Io.Threaded.init(allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const m: usize = 96;
    const n: usize = 96;
    const k: usize = 480;

    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    const b = try allocator.alloc(f32, n * k);
    defer allocator.free(b);
    const c_sync = try allocator.alloc(f32, m * n);
    defer allocator.free(c_sync);
    const c_io = try allocator.alloc(f32, m * n);
    defer allocator.free(c_io);

    var prng = std.Random.DefaultPrng.init(0xa11ce);
    const rand = prng.random();
    for (a) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    for (b) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    @memset(c_sync, 0);
    @memset(c_io, 0);

    sgemmTransBSync(m, n, k, 1.0, a, b, 0.0, c_sync);
    try sgemmTransB(io, m, n, k, 1.0, a, b, 0.0, c_io);

    for (c_sync, c_io) |x, y| try std.testing.expect(@abs(x - y) < 1e-4);
}

// Concurrent *Sync callers share the process-wide futex pool.  Without the
// submit_mu lock, simultaneous dispatchJobs calls overwrite each other's
// worker slots and corrupt the completion counter.  Run several threads in
// parallel, each computing the same matmul, and assert every output matches
// the single-threaded reference exactly.
test "sgemmTransBSync is safe under concurrent callers" {
    const allocator = std.testing.allocator;
    if (builtin.single_threaded) return error.SkipZigTest;

    // Shape is large enough to actually exercise the pool dispatch path
    // (>= sgemm_thread_flops_threshold = 4M FMAs).
    const m: usize = 96;
    const n: usize = 96;
    const k: usize = 480;
    const num_threads: usize = 4;
    const calls_per_thread: usize = 8;

    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    const b = try allocator.alloc(f32, n * k);
    defer allocator.free(b);
    var prng = std.Random.DefaultPrng.init(0xc0ffee);
    const rand = prng.random();
    for (a) |*v| v.* = rand.float(f32) * 2 - 1;
    for (b) |*v| v.* = rand.float(f32) * 2 - 1;

    // Reference: single-threaded run.
    const c_ref = try allocator.alloc(f32, m * n);
    defer allocator.free(c_ref);
    @memset(c_ref, 0);
    sgemmTransBSync(m, n, k, 1.0, a, b, 0.0, c_ref);

    const Worker = struct {
        fn run(buf_a: []const f32, buf_b: []const f32, out: []f32, M: usize, N: usize, K: usize, calls: usize) void {
            for (0..calls) |_| {
                @memset(out, 0);
                sgemmTransBSync(M, N, K, 1.0, buf_a, buf_b, 0.0, out);
            }
        }
    };

    var threads: [num_threads]std.Io.Future(void) = undefined;
    var per_thread_outputs: [num_threads][]f32 = undefined;
    for (0..num_threads) |i| {
        per_thread_outputs[i] = try allocator.alloc(f32, m * n);
    }
    defer for (per_thread_outputs) |buf| allocator.free(buf);

    var started_tasks: usize = 0;
    defer {
        for (threads[0..started_tasks]) |*task| task.await(std.testing.io);
    }
    for (0..num_threads) |i| {
        threads[i] = try std.testing.io.concurrent(Worker.run, .{ a, b, per_thread_outputs[i], m, n, k, calls_per_thread });
        started_tasks += 1;
    }
    for (&threads) |*t| t.await(std.testing.io);

    for (per_thread_outputs) |buf| {
        for (c_ref, buf) |x, y| try std.testing.expect(@abs(x - y) < 1e-3);
    }
}

// j-outer loop has separate code paths for the j-main loop, the j-tail
// (n not divisible by NR=2), the m-main loop, and the m-tail.  Use a shape
// that exercises all four and asserts equality with the reference.
test "sgemmTransB j-outer covers j and m tails" {
    const allocator = std.testing.allocator;
    // m=10 -> two MR=4 tiles + 2-row m-tail; n=21 -> ten NR=2 tiles + 1 j-tail.
    const m: usize = 10;
    const n: usize = 21;
    const k: usize = 35;

    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    const b = try allocator.alloc(f32, n * k);
    defer allocator.free(b);
    const c_ref = try allocator.alloc(f32, m * n);
    defer allocator.free(c_ref);
    const c_test = try allocator.alloc(f32, m * n);
    defer allocator.free(c_test);

    var prng = std.Random.DefaultPrng.init(0xbeef);
    const rand = prng.random();
    for (a) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    for (b) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    @memset(c_ref, 0);
    @memset(c_test, 0);
    refMatmulTransBForTest(m, n, k, 1.0, a, b, 0.0, c_ref);
    sgemmTransBSync(m, n, k, 1.0, a, b, 0.0, c_test);
    for (c_ref, c_test) |x, y| try std.testing.expect(@abs(x - y) < 1e-4);

    // Same shape, beta != 0 to exercise the pre-scale path against the j-outer kernel.
    for (c_ref) |*v| v.* = rand.float(f32) * 0.5;
    @memcpy(c_test, c_ref);
    refMatmulTransBForTest(m, n, k, 0.5, a, b, 0.75, c_ref);
    sgemmTransBSync(m, n, k, 0.5, a, b, 0.75, c_test);
    for (c_ref, c_test) |x, y| try std.testing.expect(@abs(x - y) < 1e-4);
}

test "sgemm Kc-blocked path matches reference for large K" {
    const allocator = std.testing.allocator;
    // K > Kc=256 forces multiple Kc-blocks.
    const m: usize = 16;
    const n: usize = 32;
    const k: usize = 600;

    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    const b = try allocator.alloc(f32, k * n);
    defer allocator.free(b);
    const c_ref = try allocator.alloc(f32, m * n);
    defer allocator.free(c_ref);
    const c_test = try allocator.alloc(f32, m * n);
    defer allocator.free(c_test);

    var prng = std.Random.DefaultPrng.init(0xb0b);
    const rand = prng.random();
    for (a) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    for (b) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    @memset(c_ref, 0);
    @memset(c_test, 0);

    for (0..m) |i| {
        for (0..n) |j| {
            var sum: f32 = 0.0;
            for (0..k) |l| sum += a[i * k + l] * b[l * n + j];
            c_ref[i * n + j] = sum;
        }
    }
    sgemmSync(m, n, k, 1.0, a, b, 0.0, c_test);
    for (c_ref, c_test) |x, y| try std.testing.expect(@abs(x - y) < 5e-4);
}

test "sgemmTransBF16Weights matches sgemmTransB on round-tripped weights" {
    const allocator = std.testing.allocator;
    const m: usize = 16;
    const n: usize = 64;
    const k: usize = 96;

    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    const b_f32 = try allocator.alloc(f32, n * k);
    defer allocator.free(b_f32);
    const b_f16 = try allocator.alloc(f16, n * k);
    defer allocator.free(b_f16);
    const c_f32 = try allocator.alloc(f32, m * n);
    defer allocator.free(c_f32);
    const c_f16 = try allocator.alloc(f32, m * n);
    defer allocator.free(c_f16);

    var prng = std.Random.DefaultPrng.init(0xd00d);
    const rand = prng.random();
    for (a) |*v| v.* = rand.float(f32) * 2.0 - 1.0;
    // Generate weights in f16 and round-trip to f32 so the two paths see
    // bit-identical inputs (no precision delta from the cast).
    for (b_f16, b_f32) |*v16, *v32| {
        const x = rand.float(f32) * 2.0 - 1.0;
        v16.* = @floatCast(x);
        v32.* = @floatCast(v16.*);
    }

    @memset(c_f32, 0);
    @memset(c_f16, 0);
    sgemmTransBSync(m, n, k, 1.0, a, b_f32, 0.0, c_f32);
    sgemmTransBF16WeightsSync(m, n, k, 1.0, a, b_f16, 0.0, c_f16);

    for (c_f32, c_f16) |x, y| try std.testing.expect(@abs(x - y) < 1e-4);
}

// Reference for plain sgemm (non-transposed B): C += alpha * A @ B + beta * C
// Used by the parity tests below to validate any tile-shape variation.
fn refMatmulForTest(
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
) void {
    for (0..m) |i| {
        for (0..n) |j| {
            var sum: f32 = 0.0;
            for (0..k) |l| sum += a[i * k + l] * b[l * n + j];
            c_out[i * n + j] = beta * c_out[i * n + j] + alpha * sum;
        }
    }
}

// Sweep of M-tail / N-tail / K-tail boundaries that a portable register tile
// has to handle correctly.  With sgemm_tile.MR potentially != 4 (today: 6 on
// AVX2/AVX-512/aarch64), the existing fixed-shape tests cover only one
// configuration; this sweep makes sure we keep parity for every M and N tail
// from 0 up to MR-1 / NR*V-1 plus a representative selection of K tails.
test "sgemmTransBSync matches reference across MR/NR/K tail boundaries" {
    const allocator = std.testing.allocator;
    const V = vec_len;
    const MR = sgemm_tile.MR;
    const NR_PANEL = sgemm_tile.NR; // B-rows per j-block
    var prng = std.Random.DefaultPrng.init(0x70F1_DEAD);

    const m_main: usize = 2 * MR;
    const n_main: usize = 4 * NR_PANEL;
    const m_tails = [_]usize{ 0, 1, MR - 1 };
    const n_tails = [_]usize{ 0, 1, NR_PANEL - 1, NR_PANEL };
    const k_values = [_]usize{ 1, V - 1, V, V + 1, 2 * V + 3, 3 * V };

    for (m_tails) |mt| for (n_tails) |nt| for (k_values) |k| {
        const m = m_main + mt;
        const n = n_main + nt;
        if (m == 0 or n == 0 or k == 0) continue;

        const a = try allocator.alloc(f32, m * k);
        defer allocator.free(a);
        const b = try allocator.alloc(f32, n * k);
        defer allocator.free(b);
        const c_ref = try allocator.alloc(f32, m * n);
        defer allocator.free(c_ref);
        const c_test = try allocator.alloc(f32, m * n);
        defer allocator.free(c_test);

        for (a) |*v| v.* = prng.random().float(f32) * 2.0 - 1.0;
        for (b) |*v| v.* = prng.random().float(f32) * 2.0 - 1.0;
        for (c_ref) |*v| v.* = prng.random().float(f32) * 0.25;
        @memcpy(c_test, c_ref);

        refMatmulTransBForTest(m, n, k, 0.7, a, b, 0.3, c_ref);
        sgemmTransBSync(m, n, k, 0.7, a, b, 0.3, c_test);
        for (c_ref, c_test) |x, y| try std.testing.expect(@abs(x - y) < 5e-4);
    };
}

test "sgemmSync matches reference across MR/NR/K tail boundaries" {
    const allocator = std.testing.allocator;
    const V = vec_len;
    const MR = sgemm_tile.MR;
    const NR_VECS = sgemm_tile.NR;
    const NR_MAIN = NR_VECS * V; // n column tile width
    var prng = std.Random.DefaultPrng.init(0x55A1_C0DE);

    const m_main: usize = 2 * MR;
    const n_main: usize = 2 * NR_MAIN;
    const m_tails = [_]usize{ 0, 1, MR - 1 };
    const n_tails = [_]usize{ 0, 1, V - 1, V, V + 1 };
    // Includes Kc-block boundaries (KC=128 on AVX-512, 256 elsewhere) so
    // the multi-Kc accumulation path is exercised too.
    const k_values = [_]usize{ 1, V, 64, 257 };

    for (m_tails) |mt| for (n_tails) |nt| for (k_values) |k| {
        const m = m_main + mt;
        const n = n_main + nt;

        const a = try allocator.alloc(f32, m * k);
        defer allocator.free(a);
        const b = try allocator.alloc(f32, k * n);
        defer allocator.free(b);
        const c_ref = try allocator.alloc(f32, m * n);
        defer allocator.free(c_ref);
        const c_test = try allocator.alloc(f32, m * n);
        defer allocator.free(c_test);

        for (a) |*v| v.* = prng.random().float(f32) * 2.0 - 1.0;
        for (b) |*v| v.* = prng.random().float(f32) * 2.0 - 1.0;
        for (c_ref) |*v| v.* = prng.random().float(f32) * 0.25;
        @memcpy(c_test, c_ref);

        refMatmulForTest(m, n, k, 0.5, a, b, 0.25, c_ref);
        sgemmSync(m, n, k, 0.5, a, b, 0.25, c_test);
        for (c_ref, c_test) |x, y| try std.testing.expect(@abs(x - y) < 5e-4);
    };
}

// Lock down the production CLIP/CLAP matmul shapes against a reference
// implementation.  These are the exact (m, n, k) triples the inference path
// drives; if a future tile change breaks them the failure surfaces here
// instead of as a numerical drift in the model.
test "sgemmTransBSync matches reference for CLIP/CLAP production shapes" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xC11C_AAAA);

    const cases = [_]struct { m: usize, n: usize, k: usize }{
        // CLIP-B-Patch16 text encoder QKV projection: 77 x 512 x 512.
        .{ .m = 77, .n = 512, .k = 512 },
        // CLIP-B-Patch16 vision encoder QKV projection: 257 x 768 x 768.
        .{ .m = 257, .n = 768, .k = 768 },
        // CLIP-B MLP up-projection (4x widening): 77 x 2048 x 512.
        .{ .m = 77, .n = 2048, .k = 512 },
        // CLIP-L vision MLP down-projection: 257 x 1024 x 4096.
        .{ .m = 257, .n = 1024, .k = 4096 },
    };

    for (cases) |c| {
        const a = try allocator.alloc(f32, c.m * c.k);
        defer allocator.free(a);
        const b = try allocator.alloc(f32, c.n * c.k);
        defer allocator.free(b);
        const c_ref = try allocator.alloc(f32, c.m * c.n);
        defer allocator.free(c_ref);
        const c_test = try allocator.alloc(f32, c.m * c.n);
        defer allocator.free(c_test);

        for (a) |*v| v.* = prng.random().float(f32) * 0.1;
        for (b) |*v| v.* = prng.random().float(f32) * 0.1;
        @memset(c_ref, 0);
        @memset(c_test, 0);

        refMatmulTransBForTest(c.m, c.n, c.k, 1.0, a, b, 0.0, c_ref);
        sgemmTransBSync(c.m, c.n, c.k, 1.0, a, b, 0.0, c_test);
        // Larger tolerance than the small tests — accumulation order
        // differences across a 4096-K dot product produce ~1e-3 drift.
        for (c_ref, c_test) |x, y| try std.testing.expect(@abs(x - y) < 5e-3);
    }
}

test "sgemmTransBF16Weights column dispatch matches the serial kernel for few rows" {
    const a_alloc = std.testing.allocator;
    const n: usize = 1030;
    const k: usize = 4100; // m * n * k crosses the threading threshold
    for ([_]usize{ 1, 3 }) |m| {
        const a = try a_alloc.alloc(f32, m * k);
        defer a_alloc.free(a);
        const b = try a_alloc.alloc(f16, n * k);
        defer a_alloc.free(b);
        for (a, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 17)) / 17.0 - 0.5;
        for (b, 0..) |*v, i| v.* = @floatCast(@as(f32, @floatFromInt(i % 23)) / 23.0 - 0.5);
        const got = try a_alloc.alloc(f32, m * n);
        defer a_alloc.free(got);
        const want = try a_alloc.alloc(f32, m * n);
        defer a_alloc.free(want);
        @memset(want, 0);
        sgemmTransBF16AddSlice(0, m, n, k, 1.0, a, b, want);
        sgemmTransBF16WeightsSync(m, n, k, 1.0, a, b, 0.0, got);
        try std.testing.expectEqualSlices(f32, want, got);
    }
}

pub const segmentAttentionGroupedHostWithGemmIo = attention.segmentAttentionGroupedHostWithGemmIo;
pub const segmentAttentionGroupedBf16HostWithGemmIo = attention.segmentAttentionGroupedBf16HostWithGemmIo;
pub const segmentAttentionGroupedBf16HostWithGemmIoObserved = attention.segmentAttentionGroupedBf16HostWithGemmIoObserved;
pub const denseAttentionHostWithGemmIo = attention.denseAttentionHostWithGemmIo;
pub const denseAttentionPortableHostWithIo = attention.denseAttentionPortableHostWithIo;

pub const segmentAttentionGroupedHostWithGemmParallelIo = attention.segmentAttentionGroupedHostWithGemmParallelIo;

extern fn antfly_x86_sgemm_prepared(start: usize, end: usize, n: usize, k: usize, panel_count: usize, data: [*]f32, a: [*]const f32, c: [*]f32) callconv(.c) void;
/// Actual authored leaf entries and successful returns, collected after join.
/// Workers write only their private dispatch context; no callback or TLS hook
/// runs in a numerical loop. Vendor BLAS and other schedules are not covered.
pub const PreparedObservation = struct {
    pub const Body = enum { portable_packed_rows, x86_avx2_prepared };
    entries: [2]u64 = @splat(0),
    successful_returns: [2]u64 = @splat(0),
    dispatched_workers: u64 = 0,
    not_entered_workers: u64 = 0,
};
fn PreparedCtx(comptime observing: bool) type {
    return struct {
        m_start: usize = 0,
        m_end: usize = 0,
        panels: prepared_gemm.Panels,
        a: []const f32,
        c: []f32,
        measurement: if (observing) struct { out: *PreparedObservation, selected: ?PreparedObservation.Body = null, returned: bool = false } else void = if (observing) undefined else {},
        pub const observe_workers = observing;
        fn collect(contexts: []const @This()) void {
            if (comptime !observing) return;
            if (contexts.len == 0) return;
            const out = contexts[0].measurement.out;
            out.dispatched_workers += contexts.len;
            for (contexts) |ctx| {
                if (ctx.measurement.selected) |body| {
                    out.entries[@backingInt(body)] += 1;
                    if (ctx.measurement.returned) out.successful_returns[@backingInt(body)] += 1;
                } else out.not_entered_workers += 1;
            }
        }
        pub fn run(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            defer if (comptime observing) {
                self.measurement.returned = true;
            };
            if (comptime x86.enabled) {
                if (x86.selected().hasAvx2()) {
                    if (comptime observing) self.measurement.selected = .x86_avx2_prepared;
                    antfly_x86_sgemm_prepared(self.m_start, self.m_end, self.panels.n, self.panels.k, self.panels.data.len, self.panels.data.ptr, self.a.ptr, self.c.ptr);
                    return;
                }
            }
            if (comptime observing) self.measurement.selected = .portable_packed_rows;
            prepared_gemm.rows(self.panels, self.m_start, self.m_end, self.a, self.c);
        }
    };
}
pub fn sgemmPrepared(io: ?Io, m: usize, panels: prepared_gemm.Panels, a: []const f32, c: []f32) Cancelable!void {
    return sgemmPreparedPolicy(false, io, m, panels, a, c, {});
}
/// Optional value-only evidence. The caller owns out through synchronous join;
/// on cancellation it contains only jobs actually entered before the drain.
pub fn sgemmPreparedObserved(io: ?Io, m: usize, panels: prepared_gemm.Panels, a: []const f32, c: []f32, out: ?*PreparedObservation) Cancelable!void {
    if (out) |value| return sgemmPreparedPolicy(true, io, m, panels, a, c, value);
    return sgemmPreparedPolicy(false, io, m, panels, a, c, {});
}
fn sgemmPreparedPolicy(comptime observing: bool, io: ?Io, m: usize, panels: prepared_gemm.Panels, a: []const f32, c: []f32, out: if (observing) *PreparedObservation else void) Cancelable!void {
    if (m == 0) return;
    return dispatchRows(io, PreparedCtx(observing), .{ .panels = panels, .a = a, .c = c, .measurement = if (observing) .{ .out = out } else {} }, m, @as(u64, m) * panels.n * panels.k);
}

test "prepared GEMM threaded sync and Io dispatch preserve independent columns" {
    const a = std.testing.allocator;
    const m = 64;
    const n = 131;
    const k = 513;
    const x = try a.alloc(f32, m * k);
    defer a.free(x);
    const w = try a.alloc(f32, n * k);
    defer a.free(w);
    const expected = try a.alloc(f32, m * n);
    defer a.free(expected);
    const actual = try a.alloc(f32, m * n);
    defer a.free(actual);
    for (x, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 13)) / 13;
    for (w, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 17)) / 17;
    const panels = try prepared_gemm.Panels.init(a, w, n, k);
    defer panels.deinit(a);
    prepared_gemm.rows(panels, 0, m, x, expected);
    const io = std.Io.Threaded.global_single_threaded.io();
    for ([_]?Io{ null, io }) |runtime| {
        @memset(actual, std.math.nan(f32));
        var evidence: PreparedObservation = .{};
        try sgemmPreparedObserved(runtime, m, panels, x, actual, &evidence);
        try std.testing.expect(evidence.dispatched_workers > 0);
        try std.testing.expectEqual(evidence.dispatched_workers, evidence.entries[0] + evidence.entries[1]);
        try std.testing.expectEqual(evidence.entries, evidence.successful_returns);
        try std.testing.expectEqual(@as(u64, 0), evidence.not_entered_workers);
        for (expected, actual) |e, v| try std.testing.expectApproxEqAbs(e, v, 2e-5);
    }
}

test "sgemm column panels and few-row columns over B[k, n] match a direct product at tail rows and columns" {
    const allocator = std.testing.allocator;
    const io = std.Io.Threaded.global_single_threaded.io();
    for ([_][3]usize{ .{ 16, 64, 32 }, .{ 29, 131, 300 }, .{ 50, 257, 545 }, .{ 7, 200, 64 }, .{ 1, 1024, 1027 }, .{ 3, 77, 9 }, .{ 5, 300, 70 }, .{ 11, 129, 3 } }) |shape| {
        const m, const n, const k = shape;
        const a = try allocator.alloc(f32, m * k);
        defer allocator.free(a);
        for (a, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 17)) - 8)) / 8;
        const b = try allocator.alloc(f32, k * n);
        defer allocator.free(b);
        for (b, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 13)) - 6)) / 4;
        const expected = try allocator.alloc(f32, m * n);
        defer allocator.free(expected);
        for (0..m) |i| for (0..n) |j| {
            var sum: f64 = 0;
            for (0..k) |l| sum += @as(f64, a[i * k + l]) * b[l * n + j];
            expected[i * n + j] = @floatCast(0.5 + 2 * sum);
        };
        const c = try allocator.alloc(f32, m * n);
        defer allocator.free(c);
        for (0..6) |route| {
            @memset(c, 1);
            switch (route) {
                0 => sgemmSync(m, n, k, 2, a, b, 0.5, c),
                1 => try sgemm(io, m, n, k, 2, a, b, 0.5, c),
                2 => prepared_gemm.panelColumns(.f32, .k_by_n, 0, n, m, n, k, 2, a, std.mem.sliceAsBytes(b), 0.5, c),
                5 => {
                    // beta = 0 stores without reading C: prior NaNs vanish.
                    @memset(c, std.math.nan(f32));
                    prepared_gemm.panelColumns(.f32, .k_by_n, 0, n / 2, m, n, k, 2, a, std.mem.sliceAsBytes(b), 0, c);
                    prepared_gemm.panelColumns(.f32, .k_by_n, n / 2, n, m, n, k, 2, a, std.mem.sliceAsBytes(b), 0, c);
                    for (c) |*v| v.* += 0.5;
                },
                3, 4 => {
                    applyBeta(c, 0.5);
                    // Split columns at an unaligned point to cover both tails.
                    const split = if (route == 3) n else n / 3;
                    _ = gemm.sgemmFewRowsSelected(m, 0, split, n, k, 2, a, b, c);
                    if (split < n) _ = gemm.sgemmFewRowsSelected(m, split, n, n, k, 2, a, b, c);
                },
                else => unreachable,
            }
            for (expected, c) |e, v| try std.testing.expectApproxEqAbs(e, v, 1e-3);
        }
    }
}

test "dense GEMM value observations retain row and column schedules and exact F32 F16 tails" {
    const allocator = std.testing.allocator;
    const m = 64;
    const n = 131;
    const k = 513;
    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    @memset(a, 1);
    const b = try allocator.alloc(f32, n * k);
    defer allocator.free(b);
    @memset(b, 2);
    const half = try allocator.alloc(f16, n * k);
    defer allocator.free(half);
    @memset(half, 2);
    const c = try allocator.alloc(f32, m * n);
    defer allocator.free(c);
    const io = std.Io.Threaded.global_single_threaded.io();
    inline for (.{ 0, 1, 2 }) |family| {
        for ([_]?Io{ null, io }) |runtime| {
            @memset(c, 8);
            var evidence: GemmObservation = .{};
            switch (family) {
                0 => if (runtime) |active| try sgemmObserved(active, m, n, k, 1, a, b, 0.25, c, &evidence) else sgemmSyncObserved(m, n, k, 1, a, b, 0.25, c, &evidence),
                1 => if (runtime) |active| try sgemmTransBObserved(active, m, n, k, 1, a, b, 0.25, c, &evidence) else sgemmTransBSyncObserved(m, n, k, 1, a, b, 0.25, c, &evidence),
                2 => if (runtime) |active| try sgemmTransBF16WeightsObserved(active, m, n, k, 1, a, half, 0.25, c, &evidence) else sgemmTransBF16WeightsSyncObserved(m, n, k, 1, a, half, 0.25, c, &evidence),
                else => unreachable,
            }
            try std.testing.expect(evidence.dispatched_workers > 0);
            try std.testing.expectEqual(evidence.dispatched_workers, evidence.returned_workers);
            try std.testing.expectEqual(evidence.entered_workers, evidence.returned_workers);
            const panel_leaves = if (transBPanelsPreferred(m, n, k)) evidence.successful_leaf_returns[6] + evidence.successful_leaf_returns[7] + evidence.successful_leaf_returns[8] else 0;
            try std.testing.expectEqual(evidence.returned_workers, evidence.successful_leaf_returns[family * 2] + evidence.successful_leaf_returns[family * 2 + 1] + panel_leaves);
            for (c) |value| try std.testing.expectEqual(@as(f32, 1028), value);
        }
    }
    // Actual tiny-row F16 column partition route (when the host can dispatch
    // multiple workers), including a tail column and multiple leaves per job.
    const col_k = 10923;
    const col_n = 129;
    const col_m = 3;
    const x = try allocator.alloc(f32, col_m * col_k);
    defer allocator.free(x);
    @memset(x, 1);
    const w = try allocator.alloc(f16, col_n * col_k);
    defer allocator.free(w);
    @memset(w, 2);
    const y = try allocator.alloc(f32, col_m * col_n);
    defer allocator.free(y);
    var columns: GemmObservation = .{};
    try sgemmTransBF16WeightsObserved(io, col_m, col_n, col_k, 1, x, w, 0, y, &columns);
    const leaf_returns = columns.successful_leaf_returns[4] + columns.successful_leaf_returns[5];
    try std.testing.expectEqual(columns.returned_workers, columns.dispatched_workers);
    try std.testing.expectEqual(columns.dispatched_workers, leaf_returns);
    for (y) |value| try std.testing.expectEqual(@as(f32, 21846), value);
}

test "unobserved dense and prepared worker contexts preserve original numerical argument layout" {
    const Dense = struct { m_start: usize, m_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, c_out: []f32 };
    const HalfDense = struct { m_start: usize, m_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f16, c_out: []f32 };
    const Columns = struct { n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f16, c_out: []f32 };
    const Prepared = struct { m_start: usize = 0, m_end: usize = 0, panels: prepared_gemm.Panels, a: []const f32, c: []f32 };
    inline for (.{ .{ Dense, SgemmCtx(false) }, .{ Dense, SgemmTransBCtx(false) }, .{ HalfDense, SgemmTransBF16Ctx(false) }, .{ Columns, SgemmTransBF16ColsCtx(false) }, .{ Prepared, PreparedCtx(false) } }) |pair| {
        try std.testing.expectEqual(@sizeOf(pair[0]), @sizeOf(pair[1]));
        try std.testing.expectEqual(@alignOf(pair[0]), @alignOf(pair[1]));
        try std.testing.expect(@FieldType(pair[1], "measurement") == void);
    }
}

pub const AttentionObservation = attention.AttentionObservation;
pub const flashAttentionHostWithIoObserved = attention.flashAttentionHostWithIoObserved;
pub const segmentAttentionHostWithGemmParallelIoObserved = attention.segmentAttentionHostWithGemmParallelIoObserved;
pub const segmentAttentionHostWithGemmSerialIoObserved = attention.segmentAttentionHostWithGemmSerialIoObserved;
pub const segmentAttentionGroupedHostWithGemmIoObserved = attention.segmentAttentionGroupedHostWithGemmIoObserved;
pub const segmentAttentionGroupedHostWithGemmParallelIoObserved = attention.segmentAttentionGroupedHostWithGemmParallelIoObserved;
pub const relativeAttentionHostObserved = attention.relativeAttentionHostObserved;
pub const denseAttentionHostWithGemmIoObserved = attention.denseAttentionHostWithGemmIoObserved;
pub const denseAttentionPortableHostWithIoObserved = attention.denseAttentionPortableHostWithIoObserved;

test "transposed column panels match the original dot-product tiles through threaded dispatch" {
    const allocator = std.testing.allocator;
    const m = 37;
    const n = 200;
    const k = 96;
    const a = try allocator.alloc(f32, m * k);
    defer allocator.free(a);
    for (a, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i * 7 % 23)) - 11)) / 23;
    const dense = try allocator.alloc(f32, n * k);
    defer allocator.free(dense);
    const half = try allocator.alloc(f16, n * k);
    defer allocator.free(half);
    const blocks = try allocator.alloc(u8, n * PanelEncoding.q4_0.rowBytes(k).?);
    defer allocator.free(blocks);
    // q4_0 rows whose decoded values are exact in f16 and f32.
    for (0..n) |j| for (0..k / 32) |blk| {
        const block = blocks[(j * (k / 32) + blk) * 18 ..][0..18];
        const scale: f16 = @floatCast(0.25 * @as(f32, @floatFromInt(1 + (j + blk) % 4)));
        std.mem.writeInt(u16, block[0..2], @bitCast(scale), .little);
        for (0..16) |q| block[2 + q] = @truncate((j * 5 + blk * 3 + q * 11) % 256);
        for (0..32) |l| {
            const byte = block[2 + l % 16];
            const nibble: i32 = if (l < 16) byte & 0x0f else byte >> 4;
            const value = @as(f32, @floatFromInt(nibble - 8)) * @as(f32, scale);
            dense[j * k + blk * 32 + l] = value;
            half[j * k + blk * 32 + l] = @floatCast(value);
        }
    };
    const expected = try allocator.alloc(f32, m * n);
    defer allocator.free(expected);
    const actual = try allocator.alloc(f32, m * n);
    defer allocator.free(actual);
    @memset(expected, 1);
    sgemmTransBSequential(m, n, k, 0.5, a, dense, 2, expected);
    const io = std.Io.Threaded.global_single_threaded.io();
    const packed_dense = try allocator.alignedAlloc(u8, .@"64", prepackedBytes(.f32, n, k).?);
    defer allocator.free(packed_dense);
    prepackColumns(.f32, n, k, std.mem.sliceAsBytes(dense), packed_dense);
    const packed_half = try allocator.alignedAlloc(u8, .@"64", prepackedBytes(.f16, n, k).?);
    defer allocator.free(packed_half);
    prepackColumns(.f16, n, k, std.mem.sliceAsBytes(half), packed_half);
    for (0..7) |route| {
        @memset(actual, 1);
        switch (route) {
            0 => sgemmTransBSync(m, n, k, 0.5, a, dense, 2, actual),
            1 => try sgemmTransB(io, m, n, k, 0.5, a, dense, 2, actual),
            2 => sgemmTransBF16WeightsSync(m, n, k, 0.5, a, half, 2, actual),
            3 => try sgemmTransBPanels(null, .q4_0, m, n, k, 0.5, a, blocks, 2, actual),
            4 => try sgemmTransBPrepacked(null, .f32, m, n, k, 0.5, a, packed_dense, 2, actual),
            5 => try sgemmTransBPrepacked(io, .f16, m, n, k, 0.5, a, packed_half, 2, actual),
            6 => try sgemmTransBPrepacked(null, .f16, m, n, k, 0.5, a, packed_half, 2, actual),
            else => unreachable,
        }
        for (expected, actual) |e, v| try std.testing.expectApproxEqAbs(e, v, 1e-4);
    }
    // beta = 0 stores over C without reading it, for full row tiles and for
    // fewer rows than one tile.
    for ([_]usize{ m, 3 }) |rows| {
        const want = expected[0 .. rows * n];
        @memset(want, 0);
        sgemmTransBSequential(rows, n, k, 0.5, a, dense, 0, want);
        for (0..4) |route| {
            const got = actual[0 .. rows * n];
            @memset(got, std.math.nan(f32));
            switch (route) {
                0 => try sgemmTransB(io, rows, n, k, 0.5, a, dense, 0, got),
                1 => try sgemmTransBPanels(null, .q4_0, rows, n, k, 0.5, a, blocks, 0, got),
                2 => try sgemmTransBPrepacked(null, .f32, rows, n, k, 0.5, a, packed_dense, 0, got),
                3 => try sgemmTransBPrepacked(io, .f16, rows, n, k, 0.5, a, packed_half, 0, got),
                else => unreachable,
            }
            for (want, got) |e, v| try std.testing.expectApproxEqAbs(e, v, 1e-4);
        }
    }
    try std.testing.expectError(error.InvalidTensorShape, sgemmTransBPanels(null, .q8_0, m, n, k + 1, 1, a, blocks, 0, actual));
    try std.testing.expectError(error.InvalidTensorShape, sgemmTransBPrepacked(null, .q4_0, m, n, k, 1, a, blocks, 0, actual));
    try std.testing.expectError(error.InvalidTensorShape, sgemmTransBPrepacked(null, .f32, m, n, k, 1, a, packed_dense[1..], 0, actual));
}
