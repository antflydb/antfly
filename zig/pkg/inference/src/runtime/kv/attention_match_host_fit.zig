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

//! FP64 attention-matching fit on the host through the system BLAS and LAPACK
//! (Accelerate on macOS). It is the fit a backend without a device FP64 fit
//! (Metal) uses, and the same numerical algorithm as the CUDA fitter
//! (`ops/cuda/attention_match_fit.zig`): the same column-major BLAS calls, the
//! same ridge-augmented Householder QR for values, and the same greedy
//! residual selection with an incrementally updated QR, Givens deletion and
//! the same native active-set fallback. Only reduction orders differ.
//!
//! Every callback is synchronous and allocates from the caller's allocator
//! (the solver's bounded scratch), so host memory stays within the declared
//! workspace. It prepares private candidates; it installs nothing.
const std = @import("std");
const builtin = @import("builtin");
const build_options = @import("build_options");
const solver = @import("attention_match.zig");
const engine = @import("attention_match_engine.zig");
const checkpoint = @import("attention_match_checkpoint.zig");

/// The host fit links the platform BLAS and LAPACK. Accelerate provides
/// both on macOS; other hosts keep the CUDA fit or no accelerated fit.
pub const available = builtin.os.tag == .macos and build_options.enable_system_blas;

const lapack = struct {
    const Int = c_int;
    // Column-major CBLAS, as the cuBLAS calls of the CUDA fitter.
    const col_major: c_int = 102;
    const no_trans: c_int = 111;
    const trans: c_int = 112;
    const upper: c_int = 121;
    const non_unit: c_int = 131;
    const left: c_int = 141;
    extern "c" fn cblas_dgemm(layout: c_int, ta: c_int, tb: c_int, m: Int, n: Int, k: Int, alpha: f64, a: [*]const f64, lda: Int, b: [*]const f64, ldb: Int, beta: f64, c_out: [*]f64, ldc: Int) void;
    extern "c" fn cblas_dgemv(layout: c_int, ta: c_int, m: Int, n: Int, alpha: f64, a: [*]const f64, lda: Int, x: [*]const f64, incx: Int, beta: f64, y: [*]f64, incy: Int) void;
    extern "c" fn cblas_dtrsv(layout: c_int, uplo: c_int, ta: c_int, diag: c_int, n: Int, a: [*]const f64, lda: Int, x: [*]f64, incx: Int) void;
    extern "c" fn cblas_dtrsm(layout: c_int, side: c_int, uplo: c_int, ta: c_int, diag: c_int, m: Int, n: Int, alpha: f64, a: [*]const f64, lda: Int, b: [*]f64, ldb: Int) void;
    extern "c" fn cblas_daxpy(n: Int, alpha: f64, x: [*]const f64, incx: Int, y: [*]f64, incy: Int) void;
    extern "c" fn dgeqrf_(m: *const Int, n: *const Int, a: [*]f64, lda: *const Int, tau: [*]f64, work: [*]f64, lwork: *const Int, info: *Int) c_int;
    extern "c" fn dormqr_(side: *const u8, t: *const u8, m: *const Int, n: *const Int, k: *const Int, a: [*]const f64, lda: *const Int, tau: [*]const f64, c_out: [*]f64, ldc: *const Int, work: [*]f64, lwork: *const Int, info: *Int) c_int;
};

fn int(value: usize) c_int {
    // Every public fitting shape is validated before reaching this helper.
    return @intCast(value);
}

/// Host bytes an FP64 accelerated fit may allocate beyond the reference
/// solver's own bound, for one fit (n source rows, m kept rows, q queries, d
/// dimensions). It covers the CUDA fitter's host arrays (padded QR input and
/// right-hand side, selection and fallback arrays) and the host fitter's
/// extra selection basis.
pub fn workspaceBytes(n: usize, m: usize, q: usize, d: usize) !usize {
    const rows = std.math.add(usize, q, m) catch return error.CompactionWorkspaceLimit;
    const width = std.math.add(usize, m, d) catch return error.CompactionWorkspaceLimit;
    const qr = std.math.mul(usize, rows, width) catch return error.CompactionWorkspaceLimit;
    const basis = std.math.mul(usize, q, m) catch return error.CompactionWorkspaceLimit;
    var count = std.math.add(usize, qr, std.math.mul(usize, basis, 2) catch return error.CompactionWorkspaceLimit) catch return error.CompactionWorkspaceLimit;
    count = std.math.add(usize, count, std.math.mul(usize, std.math.add(usize, n, rows) catch return error.CompactionWorkspaceLimit, 16) catch return error.CompactionWorkspaceLimit) catch return error.CompactionWorkspaceLimit;
    return std.math.mul(usize, count, 8) catch error.CompactionWorkspaceLimit;
}

/// Queries per BLAS call in output-only validation. The probability chunk
/// (rows x source rows) fits the declared 16 x (n + rows) slack.
const summary_chunk_queries: usize = 16;

pub const Fitter = struct {
    fallback_solves: usize = 0,
    selections: usize = 0,

    pub fn backend(self: *Fitter) solver.Backend {
        return descriptor(self);
    }

    fn descriptor(context: ?*anyopaque) solver.Backend {
        return .{ .context = context, .validation_batch = .rows_256, .workspace_fn = workspace, .attend_fn = attend, .summary_fn = summary, .values_fn = values, .select_fn = select };
    }

    /// Pure sizing for admission: the same per-head plan the fit enforces.
    pub fn headHostWorkspace(
        original_rows: usize,
        target_rows: usize,
        block_rows: usize,
        train_elements: usize,
        heldout_elements: usize,
        dim: usize,
        options: engine.Options,
    ) !engine.HeadWorkspace {
        var planned = options;
        planned.fit.backend = descriptor(null);
        return engine.headWorkspaceBytes(original_rows, target_rows, block_rows, train_elements, heldout_elements, dim, planned);
    }

    fn from(raw: ?*anyopaque) *Fitter {
        return @ptrCast(@alignCast(raw.?));
    }

    fn workspace(_: ?*anyopaque, n: usize, m: usize, q: usize, d: usize) !usize {
        return workspaceBytes(n, m, q, d);
    }

    fn attend(raw: ?*anyopaque, allocator: std.mem.Allocator, head: solver.Head, queries: []const f64, probabilities: []f64, targets: ?[]f64, masses: ?[]f64, control: solver.Control) !void {
        _ = raw;
        try control.check();
        const q = try attendShape(head, queries);
        if (probabilities.len != q * head.rows) return error.InvalidAttentionShape;
        _ = allocator;
        try attendRows(head, queries, probabilities, targets, masses);
        try control.check();
    }

    fn summary(raw: ?*anyopaque, allocator: std.mem.Allocator, head: solver.Head, queries: []const f64, targets: []f64, masses: []f64, control: solver.Control) !void {
        _ = raw;
        try control.check();
        const q = try attendShape(head, queries);
        const chunk = @min(q, summary_chunk_queries);
        const p = try allocator.alloc(f64, chunk * head.rows);
        defer allocator.free(p);
        var offset: usize = 0;
        while (offset < q) {
            try control.check();
            const count = @min(chunk, q - offset);
            try attendRows(head, queries[offset * head.dim ..][0 .. count * head.dim], p[0 .. count * head.rows], targets[offset * head.dim ..][0 .. count * head.dim], masses[offset..][0..count]);
            offset += count;
        }
        try control.check();
    }

    fn attendShape(head: solver.Head, queries: []const f64) !usize {
        if (head.dim == 0 or queries.len % head.dim != 0) return error.InvalidAttentionShape;
        const n = head.rows;
        const q = queries.len / head.dim;
        const d = head.dim;
        if (n == 0 or n > checkpoint.max_context_tokens or q == 0 or q > 8192 or d == 0 or d > 1024) return error.InvalidAttentionShape;
        return q;
    }

    /// p (q x n, row major) = softmax(scale * Q K^T + bias); the CUDA fitter's
    /// gemm, normalize and value gemm.
    fn attendRows(head: solver.Head, queries: []const f64, p: []f64, targets: ?[]f64, masses: ?[]f64) !void {
        const n = head.rows;
        const d = head.dim;
        const q = queries.len / d;
        lapack.cblas_dgemm(lapack.col_major, lapack.trans, lapack.no_trans, int(n), int(q), int(d), head.scale, head.keys.ptr, int(d), queries.ptr, int(d), 0, p.ptr, int(n));
        for (0..q) |row| {
            const v = p[row * n ..][0..n];
            var maximum: f64 = -std.math.inf(f64);
            for (v, 0..) |*x, j| {
                var z = x.*;
                if (head.softcap > 0) z = head.softcap * std.math.tanh(z / head.softcap);
                if (head.bias) |b| z += b[j];
                x.* = z;
                maximum = @max(maximum, z);
            }
            var sum: f64 = 0;
            for (v) |*x| {
                x.* = @exp(x.* - maximum);
                sum += x.*;
            }
            if (masses) |out| out[row] = maximum + @log(sum);
            for (v) |*x| x.* /= sum;
        }
        if (targets) |out| {
            if (out.len != q * d) return error.InvalidAttentionShape;
            lapack.cblas_dgemm(lapack.col_major, lapack.no_trans, lapack.no_trans, int(d), int(q), int(n), 1, head.values.ptr, int(d), p.ptr, int(n), 0, out.ptr, int(d));
        }
    }

    /// Ridge-augmented least squares [A; sqrt(ridge) I] X = [Y; 0] through
    /// Householder QR (dgeqrf), Q^T applied to the right-hand side (dormqr)
    /// and an upper triangular solve, in the CUDA fitter's column-major layout.
    fn values(raw: ?*anyopaque, allocator: std.mem.Allocator, a: []const f64, y: []const f64, q: usize, m: usize, d: usize, ridge: f64, control: solver.Control, out: []f64) !void {
        _ = raw;
        try control.check();
        if (q == 0 or q > 8192 or m == 0 or m > 2048 or d == 0 or d > 1024 or a.len != q * m or y.len != q * d or out.len != m * d or !std.math.isFinite(ridge) or ridge < 0) return error.InvalidAttentionShape;
        const rows = q + m;
        const ha = try allocator.alloc(f64, rows * m);
        defer allocator.free(ha);
        const hy = try allocator.alloc(f64, rows * d);
        defer allocator.free(hy);
        const tau = try allocator.alloc(f64, m);
        defer allocator.free(tau);
        @memset(ha, 0);
        @memset(hy, 0);
        for (0..m) |j| {
            for (0..q) |i| ha[j * rows + i] = a[i * m + j];
            ha[j * rows + q + j] = @sqrt(ridge);
        }
        for (0..d) |j| for (0..q) |i| {
            hy[j * rows + i] = y[i * d + j];
        };
        const side_left: u8 = 'L';
        const op_trans: u8 = 'T';
        const r: lapack.Int = int(rows);
        const mm: lapack.Int = int(m);
        const dd: lapack.Int = int(d);
        var info: lapack.Int = 0;
        // Blocked LAPACK wants m or d times its block size; the unblocked
        // minimum (max(m, d)) always fits the declared slack.
        var query: [2]f64 = .{ 0, 0 };
        const ask: lapack.Int = -1;
        _ = lapack.dgeqrf_(&r, &mm, ha.ptr, &r, tau.ptr, query[0..1].ptr, &ask, &info);
        if (info != 0) return error.CompactionHostLinalgFailure;
        _ = lapack.dormqr_(&side_left, &op_trans, &r, &dd, &mm, ha.ptr, &r, tau.ptr, hy.ptr, &r, query[1..2].ptr, &ask, &info);
        if (info != 0) return error.CompactionHostLinalgFailure;
        const minimum = @max(m, d);
        const optimal = @max(minimum, @as(usize, @intFromFloat(@max(query[0], query[1]))));
        const work = allocator.alloc(f64, optimal) catch try allocator.alloc(f64, minimum);
        defer allocator.free(work);
        const lwork: lapack.Int = int(work.len);
        try control.check();
        _ = lapack.dgeqrf_(&r, &mm, ha.ptr, &r, tau.ptr, work.ptr, &lwork, &info);
        if (info != 0) return error.CompactionHostLinalgFailure;
        try control.check();
        _ = lapack.dormqr_(&side_left, &op_trans, &r, &dd, &mm, ha.ptr, &r, tau.ptr, hy.ptr, &r, work.ptr, &lwork, &info);
        if (info != 0) return error.CompactionHostLinalgFailure;
        lapack.cblas_dtrsm(lapack.col_major, lapack.left, lapack.upper, lapack.no_trans, lapack.non_unit, mm, dd, 1, ha.ptr, r, hy.ptr, r);
        for (0..d) |j| for (0..m) |i| {
            const value = hy[j * rows + i];
            if (!std.math.isFinite(value)) return error.NonFiniteAttention;
            out[i * d + j] = value;
        };
        try control.check();
    }

    /// Greedy residual selection with a bounded active-set NNLS over the
    /// chosen columns: the CUDA fitter's `selectReference`, step for step.
    fn select(raw: ?*anyopaque, allocator: std.mem.Allocator, probabilities: []const f64, importance: []const f64, q: usize, n: usize, indices: []usize, weights: []f64, cfg: solver.Config) !usize {
        const self = from(raw);
        try cfg.control.check();
        const m = indices.len;
        if (q == 0 or q > 8192 or n == 0 or n > 8192 or m == 0 or m > n or m > 2048 or weights.len != m or probabilities.len != q * n or importance.len != n) return error.InvalidAttentionShape;
        const host = try allocator.alloc(f64, 2 * q * m + m * m + 2 * q + n + 7 * m);
        defer allocator.free(host);
        var remaining = host;
        const active = try allocator.alloc(usize, m);
        defer allocator.free(active);
        var state: Selection = .{
            .allocator = allocator,
            .cfg = cfg,
            .probabilities = probabilities,
            .q = q,
            .n = n,
            .m = m,
            .basis = take(&remaining, q * m),
            .orth = take(&remaining, q * m),
            .r = take(&remaining, m * m),
            .residual = take(&remaining, q),
            .host_residual = take(&remaining, q),
            .correlation = take(&remaining, n),
            .projected = take(&remaining, m),
            .dots = take(&remaining, m),
            .trial = take(&remaining, m),
            .norms = take(&remaining, m),
            .proposal = take(&remaining, m),
            .gradient = take(&remaining, m),
            .work_norms = take(&remaining, m),
            .active = active,
            .weights = weights,
        };
        @memset(state.r, 0);
        @memset(weights, 0);
        @memset(state.norms, 0);
        @memset(state.residual, 1);
        const tolerance = cfg.nnls_tolerance * @sqrt(@as(f64, @floatFromInt(q)));
        for (0..m) |selected| {
            try cfg.control.check();
            // correlation = P^T residual (P is q x n row major).
            lapack.cblas_dgemv(lapack.col_major, lapack.no_trans, int(n), int(q), 1, probabilities.ptr, int(n), state.residual.ptr, 1, 0, state.correlation.ptr, 1);
            var best: ?usize = null;
            var best_score: f64 = -std.math.inf(f64);
            for (state.correlation, importance, 0..) |score, norm, j| {
                if (!std.math.isFinite(norm) or norm < 0) return error.NonFiniteAttention;
                if (std.mem.indexOfScalar(usize, indices[0..selected], j) != null) continue;
                const normalized = if (norm > 0) score / @sqrt(norm) else 0;
                if (!std.math.isFinite(normalized)) return error.NonFiniteAttention;
                if (best == null or normalized > best_score) {
                    best = j;
                    best_score = normalized;
                }
            }
            const chosen = best orelse return error.InvalidSelectionResult;
            indices[selected] = chosen;
            state.norms[selected] = @sqrt(importance[chosen]);
            const count = selected + 1;
            const column = state.basis[selected * q ..][0..q];
            for (column, 0..) |*x, i| x.* = probabilities[i * n + chosen];
            if (!state.factor_valid) {
                try state.fallback(count);
                continue;
            }
            var iterations: usize = 0;
            while (true) {
                try step(&iterations, cfg);
                @memset(state.residual, 1);
                lapack.cblas_dgemv(lapack.col_major, lapack.no_trans, int(q), int(count), -1, state.basis.ptr, int(q), weights.ptr, 1, 1, state.residual.ptr, 1);
                lapack.cblas_dgemv(lapack.col_major, lapack.trans, int(q), int(count), 1, state.basis.ptr, int(q), state.residual.ptr, 1, 0, state.gradient.ptr, 1);
                var violation: f64 = 0;
                var best_gradient = tolerance;
                var entering: ?usize = null;
                for (state.gradient[0..count], state.norms[0..count], weights[0..count], 0..) |raw_gradient, norm, weight, j| {
                    if (norm == 0) continue;
                    const g = raw_gradient / norm;
                    if (!std.math.isFinite(g)) return error.NonFiniteAttention;
                    violation = @max(violation, if (weight > 0) @abs(g) else @max(0, g));
                    if (std.mem.indexOfScalar(usize, active[0..state.active_count], j) == null and g > best_gradient) {
                        best_gradient = g;
                        entering = j;
                    }
                }
                if (violation <= tolerance) break;
                if (entering == null or !state.addActive(entering.?)) {
                    try state.fallback(count);
                    break;
                }
                while (state.active_count > 0) {
                    try step(&iterations, cfg);
                    const ac = state.active_count;
                    @memcpy(state.trial[0..ac], state.projected[0..ac]);
                    lapack.cblas_dtrsv(lapack.col_major, lapack.upper, lapack.no_trans, lapack.non_unit, int(ac), state.r.ptr, int(m), state.trial.ptr, 1);
                    const proposal = state.proposal;
                    @memset(proposal, 0);
                    var feasible = true;
                    for (active[0..ac], state.trial[0..ac]) |idx, value| {
                        proposal[idx] = value / state.norms[idx];
                        if (!std.math.isFinite(proposal[idx])) return error.NonFiniteAttention;
                        if (proposal[idx] <= 0) feasible = false;
                    }
                    if (feasible) {
                        @memcpy(weights[0..count], proposal[0..count]);
                        break;
                    }
                    var alpha: f64 = 1;
                    var drop: ?usize = null;
                    for (active[0..ac]) |idx| if (proposal[idx] <= 0) {
                        const fraction = if (weights[idx] == 0) 0 else weights[idx] / (weights[idx] - proposal[idx]);
                        if (drop == null or fraction < alpha) {
                            alpha = fraction;
                            drop = idx;
                        }
                    };
                    if (drop == null or !std.math.isFinite(alpha) or alpha < 0 or alpha > 1) return error.NonFiniteAttention;
                    for (weights[0..count], proposal[0..count]) |*w, proposed| {
                        w.* += alpha * (proposed - w.*);
                        if (!std.math.isFinite(w.*)) return error.NonFiniteAttention;
                    }
                    var j = ac;
                    while (j > 0) {
                        j -= 1;
                        const idx = active[j];
                        if (weights[idx] <= 0 or idx == drop.?) state.removeActive(j);
                    }
                }
            }
        }
        try cfg.control.check();
        self.selections += 1;
        self.fallback_solves += state.fallback_solves;
        return state.fallback_solves;
    }
};

fn take(values: *[]f64, count: usize) []f64 {
    const result = values.*[0..count];
    values.* = values.*[count..];
    return result;
}

fn step(iterations: *usize, cfg: solver.Config) !void {
    try cfg.control.check();
    if (iterations.* >= cfg.max_sweeps) return error.MassFitDidNotConverge;
    iterations.* += 1;
}

const Selection = struct {
    allocator: std.mem.Allocator,
    cfg: solver.Config,
    probabilities: []const f64,
    q: usize,
    n: usize,
    m: usize,
    /// Chosen probability columns, column major (q rows, one column each).
    basis: []f64,
    /// Orthonormal columns of the active set and R (m leading dimension).
    orth: []f64,
    r: []f64,
    residual: []f64,
    host_residual: []f64,
    correlation: []f64,
    projected: []f64,
    dots: []f64,
    trial: []f64,
    norms: []f64,
    proposal: []f64,
    gradient: []f64,
    work_norms: []f64,
    active: []usize,
    active_count: usize = 0,
    weights: []f64,
    factor_valid: bool = true,
    fallback_solves: usize = 0,

    /// Append chosen column `index` to the active QR: twice-reorthogonalized
    /// Gram-Schmidt, then normalize (the CUDA copy_scaled_column and
    /// finalize_column kernels). False when the column is numerically
    /// dependent or the set is full.
    fn addActive(self: *Selection, index: usize) bool {
        const q = self.q;
        const m = self.m;
        const count = self.active_count;
        if (count >= q or self.norms[index] <= 0) return false;
        const column = self.orth[count * q ..][0..q];
        const inverse = 1 / self.norms[index];
        for (column, self.basis[index * q ..][0..q]) |*x, source| x.* = source * inverse;
        if (count > 0) for (0..2) |pass| {
            lapack.cblas_dgemv(lapack.col_major, lapack.trans, int(q), int(count), 1, self.orth.ptr, int(q), column.ptr, 1, 0, self.dots.ptr, 1);
            if (pass == 0)
                @memcpy(self.r[count * m ..][0..count], self.dots[0..count])
            else
                lapack.cblas_daxpy(int(count), 1, self.dots.ptr, 1, self.r[count * m ..].ptr, 1);
            lapack.cblas_dgemv(lapack.col_major, lapack.no_trans, int(q), int(count), -1, self.orth.ptr, int(q), self.dots.ptr, 1, 1, column.ptr, 1);
        };
        var square: f64 = 0;
        var sum: f64 = 0;
        for (column) |x| {
            square += x * x;
            sum += x;
        }
        const norm = @sqrt(square);
        if (!std.math.isFinite(norm) or norm <= 1e-12) return false;
        self.r[count * m + count] = norm;
        self.projected[count] = sum / norm;
        const scale = 1 / norm;
        for (column) |*x| x.* *= scale;
        self.active[count] = index;
        self.active_count += 1;
        return true;
    }

    /// Drop active column `column`: shift R left, restore its triangle with
    /// Givens rotations applied to R, the projection and the orthonormal
    /// columns (the delete_r_column and retriangularize kernels).
    fn removeActive(self: *Selection, column: usize) void {
        const q = self.q;
        const m = self.m;
        const count = self.active_count;
        self.weights[self.active[column]] = 0;
        if (count > 1) {
            for (column..count - 1) |col| @memcpy(self.r[col * m ..][0..count], self.r[(col + 1) * m ..][0..count]);
            for (column..count - 1) |j| {
                const a = self.r[j * m + j];
                const b = self.r[j * m + j + 1];
                const norm = std.math.hypot(a, b);
                const c = if (norm > 0) a / norm else 1;
                const s = if (norm > 0) b / norm else 0;
                const x = self.projected[j];
                const y = self.projected[j + 1];
                self.projected[j] = c * x + s * y;
                self.projected[j + 1] = -s * x + c * y;
                for (j..count - 1) |col| {
                    const u = self.r[col * m + j];
                    const v = self.r[col * m + j + 1];
                    self.r[col * m + j] = c * u + s * v;
                    self.r[col * m + j + 1] = -s * u + c * v;
                }
                const left = self.orth[j * q ..][0..q];
                const right = self.orth[(j + 1) * q ..][0..q];
                for (left, right) |*u, *v| {
                    const p = u.*;
                    const w = v.*;
                    u.* = c * p + s * w;
                    v.* = -s * p + c * w;
                }
            }
        }
        std.mem.copyForwards(usize, self.active[column .. count - 1], self.active[column + 1 .. count]);
        self.active_count -= 1;
    }

    /// Solve the chosen columns with the native active-set NNLS, then rebuild
    /// the QR from its positive weights. The orthonormal columns are rebuilt
    /// from scratch, so their storage holds the packed row-major basis.
    fn fallback(self: *Selection, count: usize) !void {
        const q = self.q;
        const packed_basis = self.orth[0 .. q * count];
        for (0..q) |row| for (0..count) |col| {
            packed_basis[row * count + col] = self.basis[col * q + row];
        };
        self.fallback_solves += try solver.fitMassActive(self.allocator, packed_basis, q, count, self.weights[0..count], self.host_residual, self.work_norms[0..count], self.cfg, true);
        @memcpy(self.residual, self.host_residual);
        self.active_count = 0;
        self.factor_valid = true;
        for (self.weights[0..count], 0..) |weight, index| if (weight > 0) {
            if (!self.addActive(index)) {
                self.factor_valid = false;
                break;
            }
        };
    }
};

fn randomHead(random: std.Random, buffer: []f64, rows: usize, dim: usize) solver.Head {
    const keys = buffer[0 .. rows * dim];
    const vals = buffer[rows * dim ..][0 .. rows * dim];
    for (keys) |*x| x.* = random.floatNorm(f64);
    for (vals) |*x| x.* = random.floatNorm(f64);
    return .{ .keys = keys, .values = vals, .rows = rows, .dim = dim, .scale = 1 / @sqrt(@as(f64, @floatFromInt(dim))) };
}

test "attention match host FP64 fit attention and values agree with the reference solver" {
    if (comptime !available) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x4a3);
    const random = prng.random();
    const rows = 37;
    const dim = 8;
    const q = 21;
    const buffer = try allocator.alloc(f64, 2 * rows * dim + rows);
    defer allocator.free(buffer);
    var head = randomHead(random, buffer, rows, dim);
    const bias = buffer[2 * rows * dim ..][0..rows];
    for (bias) |*x| x.* = random.float(f64) - 0.5;
    head.bias = bias;
    const queries = try allocator.alloc(f64, q * dim);
    defer allocator.free(queries);
    for (queries) |*x| x.* = random.floatNorm(f64) * 2;
    var fitter: Fitter = .{};
    const accelerated = fitter.backend();
    const p = try allocator.alloc(f64, q * rows);
    defer allocator.free(p);
    const y = try allocator.alloc(f64, q * dim);
    defer allocator.free(y);
    var masses: [q]f64 = undefined;
    try accelerated.attend_fn.?(accelerated.context, allocator, head, queries, p, y, &masses, .{});
    const p_ref = try allocator.alloc(f64, rows);
    defer allocator.free(p_ref);
    var y_ref: [dim]f64 = undefined;
    for (0..q) |i| {
        const mass = try solver.attend(head, queries[i * dim ..][0..dim], p_ref, &y_ref);
        try std.testing.expectApproxEqRel(mass, masses[i], 1e-12);
        for (p_ref, p[i * rows ..][0..rows]) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-13);
        for (y_ref, y[i * dim ..][0..dim]) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-12);
    }
    // Output-only validation chunks its queries; the results are the same.
    const y_summary = try allocator.alloc(f64, q * dim);
    defer allocator.free(y_summary);
    var summary_masses: [q]f64 = undefined;
    try accelerated.summary_fn.?(accelerated.context, allocator, head, queries, y_summary, &summary_masses, .{});
    for (y, y_summary) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-12);
    for (masses, summary_masses) |want, got| try std.testing.expectApproxEqRel(want, got, 1e-12);

    // Ridge least squares against the reference Householder solve.
    const m = 6;
    const a = try allocator.alloc(f64, q * m);
    defer allocator.free(a);
    for (a) |*x| x.* = random.float(f64);
    var got: [m * dim]f64 = undefined;
    try accelerated.values_fn.?(accelerated.context, allocator, a, y, q, m, dim, 1e-8, .{}, &got);
    var want: [m * dim]f64 = undefined;
    try solver.fitValues(allocator, a, y, q, m, dim, 1e-8, .{}, &want);
    for (want, got) |expected, actual| try std.testing.expectApproxEqAbs(expected, actual, 1e-9);
}

test "attention match host FP64 fit selects and fits like the reference solver" {
    if (comptime !available) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x51ec7);
    const random = prng.random();
    const rows = 96;
    const dim = 16;
    const buffer = try allocator.alloc(f64, 2 * rows * dim);
    defer allocator.free(buffer);
    const head = randomHead(random, buffer, rows, dim);
    const train = try allocator.alloc(f64, 80 * dim);
    defer allocator.free(train);
    const heldout = try allocator.alloc(f64, 24 * dim);
    defer allocator.free(heldout);
    for (train) |*x| x.* = random.floatNorm(f64) * 3;
    for (heldout) |*x| x.* = random.floatNorm(f64) * 3;
    var fitter: Fitter = .{};
    const base: solver.Config = .{ .target_rows = 24, .selection = .residual_omp, .mass_solver = .active_set, .max_relative_mass_error = 10, .max_relative_output_rmse = 10 };
    var accelerated_cfg = base;
    accelerated_cfg.backend = fitter.backend();
    var accelerated = try solver.fit(allocator, head, train, heldout, accelerated_cfg);
    defer accelerated.deinit();
    var reference = try solver.fit(allocator, head, train, heldout, base);
    defer reference.deinit();
    try std.testing.expectEqual(@as(usize, 1), fitter.selections);
    try std.testing.expectEqualSlices(usize, reference.source_indices, accelerated.source_indices);
    for (reference.bias, accelerated.bias) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
    for (reference.values, accelerated.values) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
}
