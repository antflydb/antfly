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
const build_options = @import("build_options");
const linalg = @import("inference_linalg");
pub const openblas = @import("openblas.zig");

pub fn useBlas() bool {
    return build_options.enable_system_blas or openblas.available();
}

/// Larger tiles amortize system BLAS dispatch on the wide embedding encoder.
pub const SegmentAttentionGemm = struct {
    pub const query_block = 128;
    pub const key_block = 512;
    pub const sgemmTransBSync = @import("native.zig").sgemmTransBSync;
    pub const sgemmSync = @import("native.zig").sgemmSync;
    pub const sgemmSyncValue = @import("native.zig").sgemmSyncValue;
    pub const sgemmTransBSyncValue = @import("native.zig").sgemmTransBSyncValue;
};

/// A 512-query BLAS tile amortizes dispatch for wide heads and short segments.
/// Callers choose key reuse; long sliding segments retain SegmentAttentionGemm.
pub fn WideSegmentAttentionGemm(comptime key_tile: usize) type {
    return struct {
        pub const query_block = 512;
        pub const key_block = key_tile;
        pub const sgemmTransBSync = @import("native.zig").sgemmTransBSync;
        pub const sgemmSync = @import("native.zig").sgemmSync;
        pub const sgemmSyncValue = @import("native.zig").sgemmSyncValue;
        pub const sgemmTransBSyncValue = @import("native.zig").sgemmTransBSyncValue;
    };
}

test "embeddinggemma2 rotary caching matches scalar positions partial geometry and pair layouts" {
    const a = std.testing.allocator;
    const positions = [_]usize{ 0, 1, 1, 512, 512, 0, 17, 8191, 1 };
    for ([_][2]usize{ .{ 256, 256 }, .{ 512, 256 }, .{ 512, 512 }, .{ 514, 514 } }) |geometry| {
        const head_dim = geometry[0];
        const rope_dim = geometry[1];
        const got = try a.alloc(f32, positions.len * head_dim);
        defer a.free(got);
        const want = try a.alloc(f32, got.len);
        defer a.free(want);
        for ([_]bool{ false, true }) |pairs| {
            for (got, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 37)) - 18)) / 19;
            @memcpy(want, got);
            linalg.ropeCore(got, &positions, head_dim, rope_dim, 10000, 0.125, pairs);
            for (positions, 0..) |position, row| for (0..rope_dim / 2) |j| {
                const frequency = 1.0 / std.math.pow(f32, 10000, @as(f32, @floatFromInt(2 * j)) / @as(f32, @floatFromInt(rope_dim)));
                const angle = @as(f32, @floatFromInt(position)) * 0.125 * frequency;
                const left = row * head_dim + if (pairs) 2 * j else j;
                const right = row * head_dim + if (pairs) 2 * j + 1 else j + head_dim / 2;
                const x0 = want[left];
                const x1 = want[right];
                want[left] = x0 * @cos(angle) - x1 * @sin(angle);
                want[right] = x0 * @sin(angle) + x1 * @cos(angle);
            };
            for (want, got) |expected, actual| try std.testing.expectApproxEqAbs(expected, actual, 1e-6);
        }
    }
}

test "embeddinggemma2 accelerated segment attention preserves wide heads masks and tile tails" {
    const a = std.testing.allocator;
    const queries = 131;
    const keys = 529;
    var ranges: [queries * 6]u32 = @splat(0);
    var qpos: [queries]i32 = undefined;
    var kpos: [keys]i32 = undefined;
    for (&kpos, 0..) |*p, i| p.* = @intCast(i % 97);
    for (&qpos, 0..) |*p, i| {
        p.* = @intCast(i);
        if (i > 0) ranges[i * 6 ..][0..6].* = if (i < 33) .{ 0, 100, 150, 180, 0, 0 } else .{ 180, keys, 0, 0, 0, 0 };
    }
    var prng = std.Random.DefaultPrng.init(773);
    const random = prng.random();
    for ([_]usize{ 256, 512 }) |d| {
        const q = try a.alloc(f32, queries * d);
        defer a.free(q);
        const k = try a.alloc(f32, keys * d);
        defer a.free(k);
        const v = try a.alloc(f32, keys * d);
        defer a.free(v);
        for (q) |*x| x.* = random.floatNorm(f32);
        for (k) |*x| x.* = random.floatNorm(f32);
        for (v) |*x| x.* = random.floatNorm(f32);
        for ([_]u32{ std.math.maxInt(u32), 12 }) |window| {
            const want = try linalg.segmentAttentionHost(a, q, k, v, &ranges, &qpos, &kpos, window, queries, keys, 1, d);
            defer a.free(want);
            const got = try linalg.segmentAttentionHostWithGemm(SegmentAttentionGemm, a, q, k, v, &ranges, &qpos, &kpos, window, queries, keys, 1, d);
            defer a.free(got);
            for (want, got) |expected, actual| try std.testing.expectApproxEqAbs(expected, actual, 2e-5);
            for (got[0..d]) |x| try std.testing.expectEqual(@as(f32, 0), x);
        }
    }
}

// Optional system BLAS bindings. CBLAS enum values are stable across vecLib
// and OpenBLAS; declaring the small surface we use avoids translate-c in
// optimized builds.
const c = struct {
    pub const CblasRowMajor: c_int = 101;
    pub const CblasNoTrans: c_int = 111;
    pub const CblasTrans: c_int = 112;

    extern "c" fn cblas_sgemm(
        layout: c_int,
        transa: c_int,
        transb: c_int,
        m: c_int,
        n: c_int,
        k: c_int,
        alpha: f32,
        a: [*]const f32,
        lda: c_int,
        b: [*]const f32,
        ldb: c_int,
        beta: f32,
        c_out: [*]f32,
        ldc: c_int,
    ) void;

    pub fn sgemm(layout: c_int, transa: c_int, transb: c_int, m: c_int, n: c_int, k: c_int, alpha: f32, a: [*]const f32, lda: c_int, b: [*]const f32, ldb: c_int, beta: f32, c_out: [*]f32, ldc: c_int) void {
        if (comptime build_options.enable_system_blas) {
            cblas_sgemm(layout, transa, transb, m, n, k, alpha, a, lda, b, ldb, beta, c_out, ldc);
        } else {
            openblas.sgemm(layout, transa, transb, m, n, k, alpha, a, lda, b, ldb, beta, c_out, ldc);
        }
    }
};

pub const Io = std.Io;
pub const Cancelable = std.Io.Cancelable;

const ObservedGemm = enum { normal, transposed, transposed_f16, transposed_bf16 };
fn observedGemm(comptime family: ObservedGemm, io: ?Io, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: anytype, beta: f32, c_out: []f32) Cancelable!void {
    const observed = @import("../execution/runtime_observation.zig");
    if (!observed.kernelEnabled()) {
        switch (family) {
            .normal => if (io) |active| try linalg.sgemm(active, m, n, k, alpha, a, b, beta, c_out) else linalg.sgemmSync(m, n, k, alpha, a, b, beta, c_out),
            .transposed => if (io) |active| try linalg.sgemmTransB(active, m, n, k, alpha, a, b, beta, c_out) else linalg.sgemmTransBSync(m, n, k, alpha, a, b, beta, c_out),
            .transposed_f16 => if (io) |active| try linalg.sgemmTransBF16Weights(active, m, n, k, alpha, a, b, beta, c_out) else linalg.sgemmTransBF16WeightsSync(m, n, k, alpha, a, b, beta, c_out),
            .transposed_bf16 => if (io) |active| try linalg.sgemmTransBBf16Weights(active, m, n, k, alpha, a, b, beta, c_out) else linalg.sgemmTransBBf16WeightsSync(m, n, k, alpha, a, b, beta, c_out),
        }
        return;
    }
    return observedGemmEnabled(family, io, m, n, k, alpha, a, b, beta, c_out);
}
noinline fn observedGemmEnabled(comptime family: ObservedGemm, io: ?Io, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: anytype, beta: f32, c_out: []f32) Cancelable!void {
    const observed = @import("../execution/runtime_observation.zig");
    var value: linalg.GemmObservation = .{};
    defer observed.nativeDenseWorkers(value);
    const evidence: ?*linalg.GemmObservation = &value;
    switch (family) {
        .normal => if (io) |active| try linalg.sgemmObserved(active, m, n, k, alpha, a, b, beta, c_out, evidence) else linalg.sgemmSyncObserved(m, n, k, alpha, a, b, beta, c_out, evidence),
        .transposed => if (io) |active| try linalg.sgemmTransBObserved(active, m, n, k, alpha, a, b, beta, c_out, evidence) else linalg.sgemmTransBSyncObserved(m, n, k, alpha, a, b, beta, c_out, evidence),
        .transposed_f16 => if (io) |active| try linalg.sgemmTransBF16WeightsObserved(active, m, n, k, alpha, a, b, beta, c_out, evidence) else linalg.sgemmTransBF16WeightsSyncObserved(m, n, k, alpha, a, b, beta, c_out, evidence),
        .transposed_bf16 => if (io) |active| try linalg.sgemmTransBBf16WeightsObserved(active, m, n, k, alpha, a, b, beta, c_out, evidence) else linalg.sgemmTransBBf16WeightsSyncObserved(m, n, k, alpha, a, b, beta, c_out, evidence),
    }
}

// --- Canonical Io-aware API ---
//
// These take an `io: std.Io` and dispatch via `linalg.sgemm*`, which uses
// `io.Group.async` for parallel work.  When system BLAS is available, Io
// is ignored: cblas owns its own thread pool, so per-call runtime dispatch
// would just thrash.

/// SGEMM: C = alpha * A @ B + beta * C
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
    if (!useBlas()) {
        return observedGemm(.normal, io, m, n, k, alpha, a, b, beta, c_out);
    }
    sgemmSync(m, n, k, alpha, a, b, beta, c_out);
}

/// SGEMM with B transposed: C = alpha * A @ B^T + beta * C
/// A: [m, k], B: [n, k] (stored as [n, k]), C: [m, n]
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
    if (!useBlas()) {
        return observedGemm(.transposed, io, m, n, k, alpha, a, b, beta, c_out);
    }
    sgemmTransBSync(m, n, k, alpha, a, b, beta, c_out);
}

/// Transposed-B SGEMM writing a column panel directly into row-major C.
/// `c_out` starts at the panel's first column; `output_stride` is the full
/// matrix row width. Padding columns are neither read nor written.
pub fn sgemmTransBStrided(
    io: ?Io,
    m: usize,
    n: usize,
    k: usize,
    alpha: f32,
    a: []const f32,
    b: []const f32,
    beta: f32,
    c_out: []f32,
    output_stride: usize,
) Cancelable!void {
    if (m == 0 or n == 0) return;
    std.debug.assert(output_stride >= n);
    std.debug.assert(a.len >= m * k and b.len >= n * k);
    std.debug.assert(c_out.len >= (m - 1) * output_stride + n);
    if (io) |runtime_io| try runtime_io.checkCancel();
    if (k == 0) {
        for (0..m) |row| {
            for (c_out[row * output_stride ..][0..n]) |*value| {
                value.* = if (beta == 0) 0 else value.* * beta;
            }
        }
        return;
    }
    if (useBlas()) {
        c.sgemm(
            c.CblasRowMajor,
            c.CblasNoTrans,
            c.CblasTrans,
            @intCast(m),
            @intCast(n),
            @intCast(k),
            alpha,
            a.ptr,
            @intCast(@max(k, 1)),
            b.ptr,
            @intCast(@max(k, 1)),
            beta,
            c_out.ptr,
            @intCast(output_stride),
        );
        if (io) |runtime_io| try runtime_io.checkCancel();
        return;
    }
    if (output_stride == n) {
        if (io) |runtime_io| return observedGemm(.transposed, runtime_io, m, n, k, alpha, a, b, beta, c_out);
        observedGemm(.transposed, null, m, n, k, alpha, a, b, beta, c_out) catch unreachable;
        return;
    }
    // The portable API has no output leading dimension. Callers processing
    // large panels should retain contiguous scratch for parallel GEMM there.
    for (0..m) |row| {
        const output_row = c_out[row * output_stride ..][0..n];
        const input_row = a[row * k ..][0..k];
        if (io) |runtime_io| {
            try observedGemm(.transposed, runtime_io, 1, n, k, alpha, input_row, b, beta, output_row);
        } else {
            observedGemm(.transposed, null, 1, n, k, alpha, input_row, b, beta, output_row) catch unreachable;
        }
    }
}

test "sgemmTransBStrided preserves padding offsets and beta" {
    const a = [_]f32{ 1, -2, 3, 4, 5, -6 };
    const b = [_]f32{ 1, 2, 3, -4, 5, 6, 7, 8, -9 };
    var output = @as([13]f32, @splat(17));
    try sgemmTransBStrided(null, 2, 3, 3, 0.5, &a, &b, 0.25, output[1..], 6);
    for (0..2) |row| {
        for (0..3) |column| {
            var expected: f32 = 17 * 0.25;
            for (0..3) |inner| expected += 0.5 * a[row * 3 + inner] * b[column * 3 + inner];
            try std.testing.expectApproxEqAbs(expected, output[1 + row * 6 + column], 1e-5);
        }
    }
    for ([_]usize{ 0, 4, 5, 6, 10, 11, 12 }) |index| try std.testing.expectEqual(@as(f32, 17), output[index]);
    try sgemmTransBStrided(null, 0, 3, 3, 1, &.{}, &.{}, 0, &.{}, 6);
    try sgemmTransBStrided(null, 2, 3, 0, 1, &.{}, &.{}, 0, output[1..], 6);
    for (0..2) |row| {
        for (0..3) |column| try std.testing.expectEqual(@as(f32, 0), output[1 + row * 6 + column]);
    }
    for ([_]usize{ 0, 4, 5, 6, 10, 11, 12 }) |index| try std.testing.expectEqual(@as(f32, 17), output[index]);
}

/// SGEMM with f16 weights consumed directly via @floatCast (F16C / AVX-512
/// FP16 on x86).  No system-BLAS f16-weight path; always uses linalg.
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
    return observedGemm(.transposed_f16, io, m, n, k, alpha, a, b, beta, c_out);
}

/// SGEMM with BF16 weights widened on chip; always uses linalg.
pub fn sgemmTransBBf16Weights(io: Io, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const linalg.Bf16, beta: f32, c_out: []f32) Cancelable!void {
    return observedGemm(.transposed_bf16, io, m, n, k, alpha, a, b, beta, c_out);
}

pub fn sgemmTransBBf16WeightsSync(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const linalg.Bf16, beta: f32, c_out: []f32) void {
    observedGemm(.transposed_bf16, null, m, n, k, alpha, a, b, beta, c_out) catch unreachable;
}

// --- Sync escape hatches ---
//
// No Io required.  Use when the caller doesn't have a runtime: tests,
// one-shot benchmarks, leaf utilities.  These dispatch parallel work via
// linalg's process-wide futex pool (Linux) or run synchronously (others).
// Production code that has access to an Io should prefer the canonical
// variants above so matmul work composes with the caller's thread pool.

// Only split a BLAS call across workers when the library offers
// thread-local control. Never change process-wide BLAS settings here.
pub const ThreadBlas = struct {
    const target = @import("builtin");
    pub const supported = build_options.enable_system_blas and target.os.tag == .macos and target.os.version_range.semver.min.major >= 15;
    extern "c" fn BLASSetThreading(threading: c_int) c_int;
    extern "c" fn BLASGetThreading() c_int;

    pub fn enter() ?c_int {
        if (comptime !supported) return null;
        const previous = BLASGetThreading();
        if (previous == 1) return previous;
        if (BLASSetThreading(1) != 0) return null;
        return previous;
    }

    pub fn leave(previous: c_int) void {
        if (comptime supported) {
            if (previous != 1) _ = BLASSetThreading(previous);
        }
    }
};

/// Accumulate a normal product into an output panel. The caller has
/// selected BLAS and populated the bias. Padding contains other live panels.
pub fn sgemmPanel(io: ?Io, m: usize, n: usize, k: usize, a: []const f32, b: []const f32, output: []f32, stride: usize) Cancelable!void {
    return sgemmStridedPanel(io, m, n, k, a, b, n, output, stride);
}

pub fn sgemmStridedPanel(io: ?Io, m: usize, n: usize, k: usize, a: []const f32, b: []const f32, input_stride: usize, output: []f32, stride: usize) Cancelable!void {
    std.debug.assert(useBlas() and stride >= n and input_stride >= n and m > 0 and n > 0 and k > 0);
    std.debug.assert(a.len >= m * k and b.len >= (k - 1) * input_stride + n and output.len >= (m - 1) * stride + n);
    if (io) |active| try active.checkCancel();
    c.sgemm(c.CblasRowMajor, c.CblasNoTrans, c.CblasNoTrans, @intCast(m), @intCast(n), @intCast(k), 1, a.ptr, @intCast(k), b.ptr, @intCast(input_stride), 1, output.ptr, @intCast(stride));
    if (io) |active| try active.checkCancel();
}

test "native detector normal SGEMM panels preserve bias and neighbouring columns" {
    if (!useBlas()) return error.SkipZigTest;
    var dest = [_]f32{ -1, 1, 1, -2, -3, 2, 2, -4 };
    try sgemmPanel(null, 2, 2, 3, &.{ 1, 2, 3, 4, 5, 6 }, &.{ 1, 0, 0, 1, 2, 1 }, dest[1..], 4);
    try std.testing.expectEqualSlices(f32, &.{ -1, 8, 6, -2, -3, 18, 13, -4 }, &dest);
}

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
    if (!useBlas()) {
        observedGemm(.normal, null, m, n, k, alpha, a, b, beta, c_out) catch unreachable;
        return;
    }
    c.sgemm(
        c.CblasRowMajor,
        c.CblasNoTrans,
        c.CblasNoTrans,
        @intCast(m),
        @intCast(n),
        @intCast(k),
        alpha,
        a.ptr,
        @intCast(k),
        b.ptr,
        @intCast(n),
        beta,
        c_out.ptr,
        @intCast(n),
    );
}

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
    if (!useBlas()) {
        observedGemm(.transposed, null, m, n, k, alpha, a, b, beta, c_out) catch unreachable;
        return;
    }
    c.sgemm(
        c.CblasRowMajor,
        c.CblasNoTrans,
        c.CblasTrans,
        @intCast(m),
        @intCast(n),
        @intCast(k),
        alpha,
        a.ptr,
        @intCast(k),
        b.ptr,
        @intCast(k),
        beta,
        c_out.ptr,
        @intCast(n),
    );
}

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
    observedGemm(.transposed_f16, null, m, n, k, alpha, a, b, beta, c_out) catch unreachable;
}

/// SGEMM with A transposed: C = alpha * A^T @ B + beta * C
/// A: [k, m] (stored row-major as [k, m]), B: [k, n], C: [m, n]
/// (No Io variant exists in lib/linalg yet; KV compaction is the only caller.)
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
    if (!useBlas()) {
        sgemmTransAAuthored(m, n, k, alpha, a, b, beta, c_out);
        return;
    }
    c.sgemm(
        c.CblasRowMajor,
        c.CblasTrans,
        c.CblasNoTrans,
        @intCast(m),
        @intCast(n),
        @intCast(k),
        alpha,
        a.ptr,
        @intCast(m),
        b.ptr,
        @intCast(n),
        beta,
        c_out.ptr,
        @intCast(n),
    );
    @import("../execution/runtime_observation.zig").nativeTransposedA(0, true);
}

pub const l2Normalize = linalg.l2Normalize;
pub const meanPool = linalg.meanPool;

test "Native actual dense worker dispatch values publish authored leaf identity while public BLAS stays opaque" {
    const observation = @import("../execution/runtime_observation.zig");
    const a = std.testing.allocator;
    const input = try a.alloc(f32, 64 * 513);
    defer a.free(input);
    @memset(input, 1);
    const weights = try a.alloc(f32, 131 * 513);
    defer a.free(weights);
    @memset(weights, 2);
    const output = try a.alloc(f32, 64 * 131);
    defer a.free(output);
    var parent: observation.KernelScope = .{};
    parent.begin();
    var parent_live = true;
    defer if (parent_live) {
        _ = parent.finish();
    };
    var child: observation.KernelScope = .{};
    child.begin();
    var child_live = true;
    defer if (child_live) {
        _ = child.finish();
    };
    try observedGemm(.normal, null, 64, 131, 513, 1, input, weights, 0, output);
    _ = child.finish();
    child_live = false;
    try std.testing.expect(child.native_workers.dense_dispatched_workers > 0);
    try std.testing.expectEqual(child.native_workers.dense_entered_workers, child.native_workers.dense_returned_workers);
    var returns: u64 = 0;
    for (child.native_workers.dense_successful_leaf_returns) |count| returns += count;
    try std.testing.expectEqual(child.native_workers.dense_returned_workers, returns);
    try std.testing.expectEqual(@as(u64, 0), child.native_workers.dense_successful_leaf_returns[2] + child.native_workers.dense_successful_leaf_returns[3]);
    const before_public = parent.native_workers.dense_returned_workers;
    sgemmSync(64, 131, 513, 1, input, weights, 0, output);
    if (useBlas()) try std.testing.expectEqual(before_public, parent.native_workers.dense_returned_workers) else try std.testing.expect(parent.native_workers.dense_returned_workers > before_public);
    _ = parent.finish();
    parent_live = false;
    for (output) |value| try std.testing.expectEqual(@as(f32, 1026), value);
}

/// Explicit worker-local values. These functions never look up an observing
/// scope or publish from a worker. Vendor calls preserve their existing entry
/// and expose only the actual synchronous API return, never internal kernels.
pub fn sgemmSyncValue(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c_out: []f32, result: *linalg.GemmObservation) void {
    if (useBlas()) {
        sgemmSync(m, n, k, alpha, a, b, beta, c_out);
        result.opaque_vendor_returns +|= 1;
    } else linalg.sgemmSyncObserved(m, n, k, alpha, a, b, beta, c_out, result);
}
pub fn sgemmTransBSyncValue(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c_out: []f32, result: *linalg.GemmObservation) void {
    if (useBlas()) {
        sgemmTransBSync(m, n, k, alpha, a, b, beta, c_out);
        result.opaque_vendor_returns +|= 1;
    } else linalg.sgemmTransBSyncObserved(m, n, k, alpha, a, b, beta, c_out, result);
}

// This is the actual portable branch used by the public adapter. The arithmetic
// remains in linalg; the post-return note has only the existing TLS-null check.
fn sgemmTransAAuthored(m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const f32, beta: f32, c_out: []f32) void {
    linalg.sgemmTransA(m, n, k, alpha, a, b, beta, c_out);
    @import("../execution/runtime_observation.zig").nativeTransposedA(@intFromPtr(&linalg.sgemmTransA), false);
}
test "Native actual transposed A branch preserves beta tails and separates vendor API returns" {
    const observation = @import("../execution/runtime_observation.zig");
    const a = [_]f32{ 1, 2, 3, 4, 5, 6 };
    const b = [_]f32{ 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    var authored: [6]f32 = @splat(2);
    var public: [6]f32 = @splat(2);
    var outer: observation.KernelScope = .{};
    outer.begin();
    defer if (outer.attached) {
        _ = outer.finish();
    };
    var inner: observation.KernelScope = .{};
    inner.begin();
    defer if (inner.attached) {
        _ = inner.finish();
    };
    sgemmTransAAuthored(2, 3, 3, 0.5, &a, &b, 0.25, &authored);
    _ = inner.finish();
    try std.testing.expectEqual(@as(u64, 1), inner.native_workers.transposed_a_successful_body_returns);
    try std.testing.expectEqual(@intFromPtr(&linalg.sgemmTransA), inner.native_workers.transposed_a_body_identity);
    sgemmTransA(2, 3, 3, 0.5, &a, &b, 0.25, &public);
    _ = outer.finish();
    for (0..2) |row| for (0..3) |col| {
        var expected: f32 = 0.5;
        for (0..3) |k| expected += 0.5 * a[k * 2 + row] * b[k * 3 + col];
        try std.testing.expectEqual(expected, authored[row * 3 + col]);
        try std.testing.expectApproxEqAbs(expected, public[row * 3 + col], 1e-5);
    };
    try std.testing.expectEqual(@as(u64, if (useBlas()) 1 else 2), outer.native_workers.transposed_a_successful_body_returns);
    try std.testing.expectEqual(@as(u64, if (useBlas()) 1 else 0), outer.native_workers.transposed_a_vendor_api_returns);
    const held = outer.native_workers;
    outer.native_workers = .{};
    try std.testing.expectEqual(@as(u64, 1), held.transposed_a_successful_body_returns - @intFromBool(!useBlas()));
}
