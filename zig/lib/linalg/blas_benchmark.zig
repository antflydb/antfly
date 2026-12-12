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

//! f32 GEMM against a system BLAS loaded at run time (OpenBLAS, or
//! Accelerate on macOS): `sgemm`, `sgemmTransB` and prepacked weights, with
//! `cblas_sgemv` for one row as numpy routes it. Both libraries read the
//! same buffers; each shape cycles through `BUDGET_MB` of distinct B.
//! Prints `shape,path,zig,blas` in GF/s. Method and tables:
//! docs/design/inference/cpu-gemm-vs-openblas.md.
//!
//! Environment: ANTFLY_BLAS_BENCH_LIBRARY (library path), THREADS (default
//! 4; 1 runs Zig without an Io and asks BLAS for one thread), TRIALS (5),
//! BUDGET_MB (192), MIN_M/MAX_M (row filter), MODE (both, zig or blas).
//! On 4 threads, run MODE=zig and MODE=blas as separate processes: OpenBLAS
//! threads keep spinning after a call and slow whatever runs next.
const std = @import("std");
const builtin = @import("builtin");
const linalg = @import("inference_linalg");

const Sgemm = *const fn (c_int, c_int, c_int, c_int, c_int, c_int, f32, [*]const f32, c_int, [*]const f32, c_int, f32, [*]f32, c_int) callconv(.c) void;
const Sgemv = *const fn (c_int, c_int, c_int, c_int, f32, [*]const f32, c_int, [*]const f32, c_int, f32, [*]f32, c_int) callconv(.c) void;
const Blas = struct { sgemm: Sgemm, sgemv: Sgemv };

const shapes = [_][3]usize{
    .{ 1, 1024, 1024 },    .{ 1, 4096, 1024 },    .{ 4, 1024, 1024 },   .{ 8, 1024, 1024 },
    .{ 16, 1024, 1024 },   .{ 16, 4096, 1024 },   .{ 64, 1024, 1024 },  .{ 100, 4096, 1024 },
    .{ 100, 1024, 4096 },  .{ 100, 1024, 1024 },  .{ 230, 4096, 1024 }, .{ 230, 1024, 4096 },
    .{ 230, 1024, 1024 },  .{ 750, 4096, 1024 },  .{ 750, 1024, 4096 }, .{ 512, 512, 512 },
    .{ 1024, 1024, 1024 }, .{ 2048, 2048, 2048 },
};
const Path = enum { nn, nt, pre };
const Bufs = struct { m: usize, n: usize, k: usize, a: []f32, w: []f32, p: []align(64) u8, c: []f32, reps: usize, io: ?std.Io };

fn now() u64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.MONOTONIC, &ts);
    return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
}

fn envUsize(name: [*:0]const u8, default: usize) usize {
    const raw = std.c.getenv(name) orelse return default;
    return std.fmt.parseInt(usize, std.mem.span(raw), 10) catch default;
}

fn zigRun(path: Path, x: Bufs, r: usize) void {
    const nk = x.n * x.k;
    const b = x.w[r * nk ..][0..nk];
    switch (path) {
        .nn => if (x.io) |io| linalg.sgemm(io, x.m, x.n, x.k, 1, x.a, b, 0, x.c) catch unreachable else linalg.sgemmSync(x.m, x.n, x.k, 1, x.a, b, 0, x.c),
        .nt => if (x.io) |io| linalg.sgemmTransB(io, x.m, x.n, x.k, 1, x.a, b, 0, x.c) catch unreachable else linalg.sgemmTransBSync(x.m, x.n, x.k, 1, x.a, b, 0, x.c),
        .pre => {
            const pb = linalg.prepackedBytes(.f32, x.n, x.k).?;
            linalg.sgemmTransBPrepacked(x.io, .f32, x.m, x.n, x.k, 1, x.a, x.p[r * pb ..][0..pb], 0, x.c) catch unreachable;
        },
    }
}

fn blasRun(blas: Blas, path: Path, x: Bufs, r: usize) void {
    const b = x.w[r * x.n * x.k ..].ptr;
    const m: c_int = @intCast(x.m);
    const n: c_int = @intCast(x.n);
    const k: c_int = @intCast(x.k);
    // CblasRowMajor = 101, NoTrans = 111, Trans = 112.
    if (x.m == 1) return switch (path) {
        .nn => blas.sgemv(101, 112, k, n, 1, b, n, x.a.ptr, 1, 0, x.c.ptr, 1),
        .nt, .pre => blas.sgemv(101, 111, n, k, 1, b, k, x.a.ptr, 1, 0, x.c.ptr, 1),
    };
    switch (path) {
        .nn => blas.sgemm(101, 111, 111, m, n, k, 1, x.a.ptr, k, b, n, 0, x.c.ptr, n),
        .nt, .pre => blas.sgemm(101, 111, 112, m, n, k, 1, x.a.ptr, k, b, k, 0, x.c.ptr, n),
    }
}

fn timeZig(path: Path, x: Bufs) u64 {
    const t0 = now();
    for (0..x.reps) |r| zigRun(path, x, r);
    return (now() - t0) / x.reps;
}

fn timeBlas(blas: Blas, path: Path, x: Bufs) u64 {
    const t0 = now();
    for (0..x.reps) |r| blasRun(blas, path, x, r);
    return (now() - t0) / x.reps;
}

pub fn main(init: std.process.Init) !void {
    const alloc = init.gpa;
    const mode = std.mem.span(std.c.getenv("MODE") orelse "both");
    const run_zig = !std.mem.eql(u8, mode, "blas");
    const run_blas = !std.mem.eql(u8, mode, "zig");
    const threads = envUsize("THREADS", 4);
    const default_library = if (builtin.os.tag.isDarwin()) "/System/Library/Frameworks/Accelerate.framework/Accelerate" else "libopenblas.so.0";
    const library = if (std.c.getenv("ANTFLY_BLAS_BENCH_LIBRARY")) |raw| std.mem.span(raw) else default_library;
    var lib: ?std.DynLib = null;
    defer if (lib) |*l| l.close();
    var blas: Blas = undefined;
    if (run_blas) {
        lib = std.DynLib.open(library) catch |err| {
            std.debug.print("cannot load {s} ({s}); set ANTFLY_BLAS_BENCH_LIBRARY or MODE=zig\n", .{ library, @errorName(err) });
            return err;
        };
        blas = .{
            .sgemm = lib.?.lookup(Sgemm, "cblas_sgemm") orelse return error.MissingCblasSgemm,
            .sgemv = lib.?.lookup(Sgemv, "cblas_sgemv") orelse return error.MissingCblasSgemv,
        };
        if (lib.?.lookup(*const fn (c_int) callconv(.c) void, "openblas_set_num_threads")) |set| set(@intCast(threads));
    }
    const budget = envUsize("BUDGET_MB", 192) << 20;
    const trials = envUsize("TRIALS", 5);
    const min_m = envUsize("MIN_M", 0);
    const max_m = envUsize("MAX_M", std.math.maxInt(usize));
    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    const io: ?std.Io = if (threads == 1) null else threaded.io();
    std.debug.print("# library {s}, threads {d}\nshape,path,zig,blas\n", .{ if (run_blas) library else "-", threads });
    for (shapes) |s| {
        const m, const n, const k = s;
        if (m < min_m or m > max_m) continue;
        const reps = @max(2, @min(256, budget / (n * k * 4)));
        const a = try alloc.alloc(f32, m * k);
        defer alloc.free(a);
        for (a, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 13)) / 13;
        const c = try alloc.alloc(f32, m * n);
        defer alloc.free(c);
        const w = try alloc.alloc(f32, reps * n * k);
        defer alloc.free(w);
        for (w, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 11)) / 11;
        const pb = linalg.prepackedBytes(.f32, n, k).?;
        const p = try alloc.alignedAlloc(u8, .@"64", reps * pb);
        defer alloc.free(p);
        for (0..reps) |r| linalg.prepackColumns(.f32, n, k, std.mem.sliceAsBytes(w[r * n * k ..][0 .. n * k]), p[r * pb ..][0..pb]);
        const x: Bufs = .{ .m = m, .n = n, .k = k, .a = a, .w = w, .p = p, .c = c, .reps = reps, .io = io };
        const flops: f64 = @floatFromInt(2 * m * n * k);
        for ([_]Path{ .nn, .nt, .pre }) |path| {
            if (run_zig) zigRun(path, x, 0);
            if (run_blas) blasRun(blas, path, x, 0);
            var tz: u64 = std.math.maxInt(u64);
            var tb: u64 = std.math.maxInt(u64);
            for (0..trials) |_| {
                if (run_zig) tz = @min(tz, timeZig(path, x));
                if (run_blas) tb = @min(tb, timeBlas(blas, path, x));
            }
            const gz = if (run_zig) flops / @as(f64, @floatFromInt(tz)) else 0;
            const gb = if (run_blas) flops / @as(f64, @floatFromInt(tb)) else 0;
            std.debug.print("{d}x{d}x{d},{s},{d:.1},{d:.1}\n", .{ m, n, k, @tagName(path), gz, gb });
        }
    }
}
