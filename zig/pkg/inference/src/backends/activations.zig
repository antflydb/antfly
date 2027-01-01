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

// Activation functions for neural network inference.
// Uses Zig's @Vector for vectorized operations on supported platforms.

const std = @import("std");
const kernel_math = @import("antfly_tile").native_math;
const linalg_primitives = @import("inference_linalg").primitives;

// Comptime-selected SIMD width and vectorized exp helper, sourced from
// `lib/linalg/src/primitives.zig` so the two sides cannot diverge.  The
// previous incarnation copied expVec into this file with a "Mirrors..."
// comment; that's a duplication tax (any bug fix had to land twice) and
// risked drifting whenever someone touched only one of them.
const VEC_LEN = linalg_primitives.vec_len;
const F32xN = @Vector(VEC_LEN, f32);

pub const expVec = linalg_primitives.expVec;

// tanh(x) = 1 - 2 / (exp(2x) + 1).  Clamp 2x to [-30, 30] so exp doesn't
// overflow; tanh saturates to ±1 well before then anyway.
inline fn tanhVec(x: F32xN) F32xN {
    const lo: F32xN = @splat(-30.0);
    const hi: F32xN = @splat(30.0);
    const two: F32xN = @splat(2.0);
    const one: F32xN = @splat(1.0);
    const x2 = @min(@max(two * x, lo), hi);
    return one - two / (expVec(x2) + one);
}

/// GELU activation: x * 0.5 * (1 + tanh(sqrt(2/pi) * (x + 0.044715 * x^3)))
pub fn gelu(data: []f32) void {
    applyActivation(.gelu, data);
}

const VectorMath = struct {
    pub inline fn exp(x: F32xN) F32xN {
        return expVec(x);
    }
    pub inline fn tanh(x: F32xN) F32xN {
        return tanhVec(x);
    }
};

/// Scheduling and transcendental approximations stay native-owned; the scalar
/// expression is shared with generated GPU kernels. Preserve the existing
/// cube-first SIMD GELU and left-associated scalar tail independently.
// One arithmetic source; compiler instantiations retain the original default
// inline body and a separate enabled terminal entry with truthful identity.
inline fn activationArithmetic(comptime kind: kernel_math.Activation, data: []f32) void {
    const vector_recipe = comptime kernel_math.activation(kind, .cube_first);
    const scalar_recipe = comptime kernel_math.activation(kind, .left_associated);
    var i: usize = 0;
    while (i + VEC_LEN <= data.len) : (i += VEC_LEN) {
        const v: F32xN = data[i..][0..VEC_LEN].*;
        data[i..][0..VEC_LEN].* = kernel_math.evaluate(vector_recipe, VectorMath, v);
    }
    while (i < data.len) : (i += 1) data[i] = kernel_math.evaluate(scalar_recipe, kernel_math.ScalarMath, data[i]);
}
fn applyActivation(comptime kind: kernel_math.Activation, data: []f32) void {
    activationArithmetic(kind, data);
    @import("../execution/runtime_observation.zig").nativeActivationBody(@tagName(kind), VEC_LEN, data.len / VEC_LEN, data.len % VEC_LEN);
}
noinline fn geluValue(data: []f32, values: *ActivationValues) void {
    activationArithmetic(.gelu, data);
    values.terminal_body_identity = @intFromPtr(&geluValue);
    values.terminal_calls +|= 1;
    values.vector_iterations +|= data.len / VEC_LEN;
    values.scalar_elements +|= data.len % VEC_LEN;
}

/// GELU and gate multiplication stream through cache-sized tiles. Workers
/// own disjoint output ranges and retain the exact existing SIMD arithmetic.
/// Internal nested callers already selected their outer diagnostics mode.
/// Preserve the old ordinary numerical body without another per-row TLS check.
/// Lanes each pool worker of an unobserved GELU multiply takes at least.
const gelu_multiply_pool_min_lanes = 1024;

pub fn geluMultiplyIoUnobserved(io: ?std.Io, gate: []const f32, up: []const f32, out: []f32) !void {
    return geluMultiplyBody(false, io, gate, up, out, {});
}
pub fn geluMultiplyIo(io: ?std.Io, gate: []const f32, up: []const f32, out: []f32) !void {
    if (!@import("../execution/runtime_observation.zig").kernelEnabled()) return geluMultiplyBody(false, io, gate, up, out, {});
    return geluMultiplyObserved(io, gate, up, out);
}
noinline fn geluMultiplyObserved(io: ?std.Io, gate: []const f32, up: []const f32, out: []f32) !void {
    var values: ActivationValues = .{};
    defer @import("../execution/runtime_observation.zig").nativeActivationPrograms(values);
    try geluMultiplyBody(true, io, gate, up, out, &values);
}
pub fn geluMultiplyIoValue(io: ?std.Io, gate: []const f32, up: []const f32, out: []f32, values: *ActivationValues) !void {
    try geluMultiplyBody(true, io, gate, up, out, values);
}
inline fn geluMultiplyBody(comptime observing: bool, io: ?std.Io, gate: []const f32, up: []const f32, out: []f32, values: if (observing) *ActivationValues else void) !void {
    if (gate.len != up.len or gate.len != out.len) return error.InvalidTensorShape;
    const Job = struct {
        io: ?std.Io,
        gate: []const f32,
        up: []const f32,
        out: []f32,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            self.execute() catch |err| {
                self.failure = err;
            };
        }
        fn runValue(self: *@This(), result: *ActivationValues) void {
            self.executeValue(result) catch |err| {
                self.failure = err;
            };
        }
        fn execute(self: *@This()) !void {
            return executeBody(false, self, {});
        }
        noinline fn executeValue(self: *@This(), result: *ActivationValues) !void {
            return executeBody(true, self, result);
        }
        inline fn executeBody(comptime measured: bool, self: *@This(), result: if (measured) *ActivationValues else void) !void {
            var offset: usize = 0;
            while (offset < self.out.len) {
                if (self.io) |runtime| try runtime.checkCancel();
                const stop = @min(self.out.len, offset + 4096);
                const tile = self.out[offset..stop];
                @memcpy(tile, self.gate[offset..stop]);
                if (comptime measured) geluValue(tile, result) else gelu(tile);
                var lane: usize = 0;
                while (lane + VEC_LEN <= tile.len) : (lane += VEC_LEN) tile[lane..][0..VEC_LEN].* = @as(F32xN, tile[lane..][0..VEC_LEN].*) * @as(F32xN, self.up[offset + lane ..][0..VEC_LEN].*);
                while (lane < tile.len) : (lane += 1) tile[lane] *= self.up[offset + lane];
                offset = stop;
            }
        }
    };
    if (comptime @import("builtin").is_test) {
        const OriginalJob = struct {
            io: ?std.Io,
            gate: []const f32,
            up: []const f32,
            out: []f32,
            failure: ?anyerror = null,
        };
        if (@sizeOf(Job) != @sizeOf(OriginalJob) or @alignOf(Job) != @alignOf(OriginalJob)) @compileError("ordinary GELU multiply Job gained metadata");
        const legacy_run: *const fn (*Job) void = Job.run;
        const legacy_execute: *const fn (*Job) anyerror!void = Job.execute;
        _ = legacy_run;
        _ = legacy_execute;
    }
    // Without observation the lanes split over the spinning kernel pool:
    // a decode step's gated feed-forward rows (6,144 or 12,288 values) took
    // about 10 us each on one core. Every slice starts on a SIMD group, so
    // each lane keeps its expression and the scalar tail stays the last
    // lanes'.
    if (comptime !observing) {
        const pool = @import("inference_linalg").pool;
        const pool_workers = @min(@min(pool.cachedCpuCount(), pool.max_workers), gate.len / gelu_multiply_pool_min_lanes);
        if (pool.supports_spin_pool and pool_workers > 1) {
            var pool_jobs: [pool.max_workers]Job = undefined;
            var entries: [pool.max_workers]pool.Job = undefined;
            const Entry = struct {
                fn run(raw: *anyopaque) void {
                    const job: *Job = @ptrCast(@alignCast(raw));
                    job.run();
                }
            };
            for (pool_jobs[0..pool_workers], entries[0..pool_workers], 0..) |*job, *entry, index| {
                const first = (gate.len / VEC_LEN * index / pool_workers) * VEC_LEN;
                const last = if (index + 1 == pool_workers) gate.len else (gate.len / VEC_LEN * (index + 1) / pool_workers) * VEC_LEN;
                // Pool threads are not the caller's Io threads: cancellation
                // is checked once on the caller.
                job.* = .{ .io = null, .gate = gate[first..last], .up = up[first..last], .out = out[first..last] };
                entry.* = .{ .fn_ptr = Entry.run, .ctx = job };
            }
            try pool.dispatchKernelJobs(io, entries[0..pool_workers]);
            for (pool_jobs[0..pool_workers]) |job| if (job.failure) |err| return err;
            return;
        }
    }
    const workers: usize = if (io != null and gate.len >= 262144) 4 else 1;
    var jobs: [4]Job = undefined;
    for (jobs[0..workers], 0..) |*job, index| {
        const first = (gate.len / VEC_LEN * index / workers) * VEC_LEN;
        const last = if (index + 1 == workers) gate.len else (gate.len / VEC_LEN * (index + 1) / workers) * VEC_LEN;
        job.* = .{ .io = io, .gate = gate[first..last], .up = up[first..last], .out = out[first..last] };
    }
    if (comptime observing) try collectGroupValues(Job, io, jobs[0..workers], .gelu_multiply_chunk, @intFromPtr(&Job.executeValue), values) else if (workers == 1) jobs[0].run() else {
        var group: std.Io.Group = .init;
        defer group.cancel(io.?);
        for (jobs[0..workers]) |*job| group.async(io.?, Job.run, .{job});
        try group.await(io.?);
    }
    for (jobs[0..workers]) |job| if (job.failure) |err| return err;
}

/// Split independent GELU lanes without changing SIMD groups or the scalar
/// tail. Jobs borrow disjoint slices; every job is drained before return.
const ActivationValueKernel = *const fn ([]f32, *ActivationValues) void;
const GeluParallelKernel = struct {
    fn apply(data: []f32) void {
        gelu(data);
    }
};
pub fn geluParallelIo(io: std.Io, data: []f32) std.Io.Cancelable!void {
    if (!@import("../execution/runtime_observation.zig").kernelEnabled()) return geluParallelWithKernel(GeluParallelKernel, io, data);
    return geluParallelObserved(io, data);
}
noinline fn geluParallelObserved(io: std.Io, data: []f32) std.Io.Cancelable!void {
    var values: ActivationValues = .{};
    defer @import("../execution/runtime_observation.zig").nativeActivationPrograms(values);
    try geluParallelBody(true, GeluParallelKernel, geluValue, io, data, &values);
}

fn geluParallelWithKernel(comptime Kernel: type, io: std.Io, data: []f32) std.Io.Cancelable!void {
    return geluParallelBody(false, Kernel, null, io, data, {});
}
inline fn geluParallelBody(comptime observing: bool, comptime Kernel: type, comptime value_kernel: ?ActivationValueKernel, io: std.Io, data: []f32, values: if (observing) *ActivationValues else void) std.Io.Cancelable!void {
    try io.checkCancel();
    const vectors = data.len / VEC_LEN;
    const lanes = @min(vectors, 4);
    if (lanes < 2) {
        if (comptime observing) directKernelValue(Kernel, value_kernel, data, values) else Kernel.apply(data);
        try io.checkCancel();
        return;
    }
    const Chunk = struct {
        values: []f32,
        fn runValue(self: *@This(), result: *ActivationValues) void {
            kernelValue(Kernel, value_kernel, self.values, result);
        }
        fn run(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            Kernel.apply(self.values);
        }
    };
    const pool = @import("inference_linalg").pool;
    if (comptime @import("builtin").is_test) {
        const OriginalChunk = struct { values: []f32 };
        if (@sizeOf(Chunk) != @sizeOf(OriginalChunk) or @alignOf(Chunk) != @alignOf(OriginalChunk)) @compileError("ordinary GELU parallel Chunk gained metadata");
        const legacy_run: *const fn (*anyopaque) void = Chunk.run;
        _ = legacy_run;
    }
    var chunks: [4]Chunk = undefined;
    var jobs: [4]pool.Job = undefined;
    for (0..lanes) |lane| {
        const begin = (vectors * lane / lanes) * VEC_LEN;
        const end = if (lane + 1 == lanes) data.len else (vectors * (lane + 1) / lanes) * VEC_LEN;
        chunks[lane] = .{ .values = data[begin..end] };
        jobs[lane] = .{ .fn_ptr = Chunk.run, .ctx = &chunks[lane] };
    }
    if (comptime observing) try collectPoolValues(Chunk, io, chunks[0..lanes], .gelu_parallel_chunk, kernelProgramIdentity(Kernel, value_kernel), values) else try pool.dispatchJobsIo(io, jobs[0..lanes]);
    try io.checkCancel();
}

test "embeddinggemma2 CPU parallel GELU preserves SIMD groups tails and independent F64" {
    const a = std.testing.allocator;
    for ([_]usize{ 0, 1, 7, 8, 9, 15, 16, 17, 37, 262143, 262144, 262149, 1048581 }) |count| {
        const seed = try a.alloc(f32, count);
        defer a.free(seed);
        for (seed, 0..) |*value, index| {
            value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 2049)) - 1024)) / 128;
        }
        if (count >= 17) {
            seed[3] = std.math.inf(f32);
            seed[4] = -std.math.inf(f32);
            seed[8] = std.math.nan(f32);
            seed[count - 1] = -0.0;
        }
        const serial = try a.dupe(f32, seed);
        defer a.free(serial);
        const parallel = try a.dupe(f32, seed);
        defer a.free(parallel);
        gelu(serial);
        try geluParallelIo(std.testing.io, parallel);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(serial), std.mem.sliceAsBytes(parallel));
        for (seed, parallel, 0..) |value, actual, index| {
            if (index % 131 != 0 or !std.math.isFinite(value)) continue;
            const x: f64 = value;
            const expected = 0.5 * x * (1 + std.math.tanh(@sqrt(2.0 / std.math.pi) * (x + 0.044715 * x * x * x)));
            try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected)), actual, 5e-6);
        }
    }
}

test "embeddinggemma2 CPU parallel GELU cancellation drains borrowed chunks and retries" {
    const Lifecycle = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        started: std.atomic.Value(usize) = .init(0),
        finished: std.atomic.Value(usize) = .init(0),
    };
    const BlockingKernel = struct {
        var lifecycle: *Lifecycle = undefined;
        fn apply(values: []f32) void {
            if (lifecycle.started.fetchAdd(1, .acq_rel) + 1 == 4) lifecycle.entered.set(lifecycle.io);
            lifecycle.release.waitUncancelable(lifecycle.io);
            gelu(values);
            _ = lifecycle.finished.fetchAdd(1, .acq_rel);
        }
    };
    const Case = struct {
        fn run(io: std.Io, values: []f32) std.Io.Cancelable!void {
            return geluParallelWithKernel(BlockingKernel, io, values);
        }
        fn release(lifecycle: *Lifecycle) void {
            std.Io.sleep(lifecycle.io, .fromMilliseconds(20), .awake) catch unreachable;
            lifecycle.release.set(lifecycle.io);
        }
    };
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .limited(4), .concurrent_limit = .limited(8) });
    defer runtime.deinit();
    const io = runtime.io();
    var lifecycle = Lifecycle{ .io = io };
    BlockingKernel.lifecycle = &lifecycle;
    var values: [67]f32 = @splat(0.75);
    var expected = values;
    gelu(&expected);
    var request = try io.concurrent(Case.run, .{ io, &values });
    var pending = true;
    defer if (pending) {
        lifecycle.release.set(io);
        _ = request.cancel(io) catch {};
    };
    lifecycle.entered.waitUncancelable(io);
    var releaser = try io.concurrent(Case.release, .{&lifecycle});
    defer releaser.await(io);
    const result = request.cancel(io);
    pending = false;
    try std.testing.expectError(error.Canceled, result);
    try std.testing.expectEqual(@as(usize, 4), lifecycle.finished.load(.acquire));
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&expected), std.mem.sliceAsBytes(&values));
    @memset(&values, 0.75);
    try Case.run(io, &values);
    try std.testing.expectEqual(@as(usize, 8), lifecycle.finished.load(.acquire));
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&expected), std.mem.sliceAsBytes(&values));
}

/// Exact-erf GELU used by Hugging Face configs whose `hidden_act` is `gelu`.
/// The erf approximation has a maximum absolute error around 1.5e-7 and is
/// shared semantically with the device implementation.
pub fn geluExact(data: []f32) void {
    geluExactInto(data, data);
}

// Share the vector polynomial and tail between the graph's standalone
// primitive and exact GELU. Exact aliasing is supported for consumed inputs.
pub fn erfInto(input: []const f32, output: []f32) void {
    var i: usize = 0;
    while (i + VEC_LEN <= input.len) : (i += VEC_LEN) {
        output[i..][0..VEC_LEN].* = erfApproxVec(input[i..][0..VEC_LEN].*);
    }
    while (i < input.len) : (i += 1) output[i] = erfApproxF32(input[i]);
}

pub fn geluExactInto(input: []const f32, data: []f32) void {
    const half: F32xN = @splat(0.5);
    const one: F32xN = @splat(1.0);
    const inv_sqrt_two: F32xN = @splat(0.7071067811865476);
    var i: usize = 0;
    while (i + VEC_LEN <= data.len) : (i += VEC_LEN) {
        const x: F32xN = input[i..][0..VEC_LEN].*;
        data[i..][0..VEC_LEN].* = half * x * (one + erfApproxVec(x * inv_sqrt_two));
    }
    while (i < data.len) : (i += 1) {
        const x = input[i];
        data[i] = 0.5 * x * (1.0 + erfApproxF32(x * 0.7071067811865476));
    }
}

inline fn erfApproxVec(x: F32xN) F32xN {
    const zero: F32xN = @splat(0.0);
    const one: F32xN = @splat(1.0);
    const p: F32xN = @splat(0.3275911);
    const a1: F32xN = @splat(0.254829592);
    const a2: F32xN = @splat(-0.284496736);
    const a3: F32xN = @splat(1.421413741);
    const a4: F32xN = @splat(-1.453152027);
    const a5: F32xN = @splat(1.061405429);
    const sign = @select(f32, x < zero, -one, one);
    const ax = @abs(x);
    const t = one / (one + p * ax);
    // Preserve the scalar polynomial and its operation order. expNonpositive also
    // sanitizes NaN/Inf before integer range reduction, including -Inf from
    // squaring a large finite input. The outer GELU expression retains +Inf,
    // negative zero, and the scalar -Inf -> NaN behavior.
    const poly = (((((a5 * t + a4) * t) + a3) * t + a2) * t + a1) * t;
    return sign * (one - poly * linalg_primitives.expNonpositive(-(ax * ax)));
}

/// Preserve the non-finite and saturation boundaries of the graph gradient.
pub fn geluBackwardInto(output: []f32, input_data: []const f32, upstream_data: []const f32, exact: bool) void {
    for (input_data, upstream_data, output) |x, upstream, *dst| {
        if (!std.math.isFinite(x)) {
            dst.* = 0.0;
            continue;
        }
        if (exact) {
            const cdf = 0.5 * (1.0 + erfApproxF32(x * 0.7071067811865476));
            const pdf = std.math.exp(-0.5 * x * x) * 0.3989422804014327;
            const derivative = cdf + x * pdf;
            dst.* = if (std.math.isFinite(derivative)) upstream * derivative else 0.0;
            continue;
        }
        const x2 = x * x;
        const inner = 0.7978845608028654 * (x + 0.044715 * x * x2);
        if (inner > 10.0) {
            dst.* = upstream;
            continue;
        }
        if (inner < -10.0) {
            dst.* = 0.0;
            continue;
        }
        const t = std.math.tanh(inner);
        const sech2 = 1.0 - t * t;
        const derivative = (comptime @import("antfly_tile").native_math.geluDerivative(@import("antfly_tile").fexpr.operand("sech2"))).evaluate(struct {}, .{ .value = x, .t = t, .x2 = x2, .sech2 = sech2 });
        dst.* = if (std.math.isFinite(derivative)) upstream * derivative else 0.0;
    }
}

pub fn erfApproxF32(x: f32) f32 {
    const sign: f32 = if (x < 0) -1.0 else 1.0;
    const ax = @abs(x);
    const t = 1.0 / (1.0 + 0.3275911 * ax);
    const poly = (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t;
    return sign * (1.0 - poly * @exp(-(ax * ax)));
}

/// ReLU activation: max(0, x)
pub fn relu(data: []f32) void {
    reluInto(data, data);
}

pub fn reluInto(input: []const f32, data: []f32) void {
    std.debug.assert(input.len == data.len);
    const zero: F32xN = @splat(0.0);
    var i: usize = 0;

    // Vectorized path
    while (i + VEC_LEN <= data.len) : (i += VEC_LEN) {
        const v: F32xN = input[i..][0..VEC_LEN].*;
        data[i..][0..VEC_LEN].* = @max(v, zero);
    }

    // Scalar remainder
    while (i < data.len) : (i += 1) {
        data[i] = if (input[i] < 0) 0 else input[i];
    }
}

/// Sigmoid activation: 1 / (1 + exp(-x))
pub fn sigmoid(data: []f32) void {
    applyActivation(.sigmoid, data);
}

/// SiLU/Swish activation: x * sigmoid(x) = x / (1 + exp(-x))
pub fn silu(data: []f32) void {
    const expression = comptime @import("antfly_tile").fexpr.acc.siluOf();
    const Math = struct {
        pub fn exp(comptime _: comptime_int, x: F32xN) F32xN {
            return expVec(x);
        }
    };
    var i: usize = 0;
    while (i + VEC_LEN <= data.len) : (i += VEC_LEN) {
        data[i..][0..VEC_LEN].* = expression.evalVecWith(VEC_LEN, Math, data[i..][0..VEC_LEN].*, @splat(0), @splat(0));
    }
    while (i < data.len) : (i += 1) data[i] = kernel_math.evaluate(comptime kernel_math.activation(.silu, .left_associated), kernel_math.ScalarMath, data[i]);
}

pub fn clampSilu(output: []f32, input: []const f32, min_value: ?f32, max_value: ?f32) void {
    @setFloatMode(.strict);
    const one: F32xN = @splat(1);
    var i: usize = 0;
    while (i + VEC_LEN <= input.len) : (i += VEC_LEN) {
        var v: F32xN = input[i..][0..VEC_LEN].*;
        if (min_value) |lo| v = @max(v, @as(F32xN, @splat(lo)));
        if (max_value) |hi| v = @min(v, @as(F32xN, @splat(hi)));
        output[i..][0..VEC_LEN].* = v / (one + expVec(-v));
    }
    while (i < input.len) : (i += 1) {
        var v = input[i];
        if (min_value) |lo| v = @max(v, lo);
        if (max_value) |hi| v = @min(v, hi);
        output[i] = v / (1 + @exp(-v));
    }
}

/// Quick GELU activation: x * sigmoid(1.702 * x)
/// Faster approximation used by CLIP and some other models.
pub fn quickGelu(data: []f32) void {
    applyActivation(.quick_gelu, data);
}

/// RMS normalization: x * rsqrt(mean(x^2) + eps) * weight. No bias, no mean subtraction.
pub fn rmsNorm(data: []f32, weight: []const f32, dim: usize, eps: f32) void {
    @import("antfly_tile").norm.runRms(VEC_LEN, false, .{ .x = data, .gamma = weight, .out = data, .dim = dim, .eps = eps });
}

/// Fused post-norm residual with the same strict arithmetic and reduction order.
pub fn rmsNormResidual(output: []f32, input: []const f32, weight: []const f32, residual: []const f32, dim: usize, eps: f32, norm_scale: f32, output_scale: f32) void {
    @import("antfly_tile").norm.runRms(VEC_LEN, true, .{ .x = input, .gamma = weight, .out = output, .residual = residual, .dim = dim, .eps = eps, .norm_scale = norm_scale, .output_scale = output_scale });
}

/// Softmax over the last dimension. data is [batch, dim], applied per row.
///
/// Uses the vectorized expVec instead of @exp(@Vector) so the inner loop runs
/// as native SIMD FMAs rather than per-lane libm expf calls. Attention scores
/// are softmaxed once per head per layer in CLIP/CLAP/CLIPCLAP, so this is on
/// every multimodal forward pass.
pub fn softmax(data: []f32, dim: usize) void {
    const batch = data.len / dim;
    for (0..batch) |b| {
        const row = data[b * dim .. (b + 1) * dim];

        const max_val = vectorMax(row);
        if (max_val == -std.math.inf(f32)) {
            @memset(row, 0.0);
            continue;
        }

        // exp(x - max) and sum, fused into a single vectorized pass.
        const max_splat: F32xN = @splat(max_val);
        var sum_acc: F32xN = @splat(0.0);
        var i: usize = 0;
        while (i + VEC_LEN <= dim) : (i += VEC_LEN) {
            const v: F32xN = row[i..][0..VEC_LEN].*;
            const e = expVec(v - max_splat);
            row[i..][0..VEC_LEN].* = e;
            sum_acc += e;
        }
        var sum: f32 = @reduce(.Add, sum_acc);
        while (i < dim) : (i += 1) {
            row[i] = @exp(row[i] - max_val);
            sum += row[i];
        }

        // Normalize.  Multiply by reciprocal once instead of dividing per lane.
        if (sum > 0.0) {
            const inv_sum_scalar = 1.0 / sum;
            const inv_sum: F32xN = @splat(inv_sum_scalar);
            i = 0;
            while (i + VEC_LEN <= dim) : (i += VEC_LEN) {
                const v: F32xN = row[i..][0..VEC_LEN].*;
                row[i..][0..VEC_LEN].* = v * inv_sum;
            }
            while (i < dim) : (i += 1) {
                row[i] *= inv_sum_scalar;
            }
        }
    }
}

/// Layer normalization: y = gamma * (x - mean) / sqrt(var + eps) + beta
///
/// Fuses the mean and variance reductions into a single sweep over the row
/// using var = E[x^2] - E[x]^2.  The previous two-pass version touched each
/// row three times (sum -> sum-of-squared-deviations -> normalize); CLIP
/// has 24 LayerNorms per text+vision encoder pair, and CLAP has another
/// pair per audio block, so halving the read traffic of the reduction
/// stage matters across the multimodal forward pass.
pub fn layerNorm(
    data: []f32,
    gamma: []const f32,
    beta: []const f32,
    dim: usize,
    eps: f32,
) void {
    const batch = data.len / dim;
    const dim_f: f32 = @floatFromInt(dim);
    const inv_dim: f32 = 1.0 / dim_f;

    for (0..batch) |b| {
        const row = data[b * dim .. (b + 1) * dim];

        // Single-pass sum and sum-of-squares.  Numerically this is fine for
        // typical f32 activations in [-10, 10]; the inputs to LayerNorm in a
        // transformer are always residual-stream values that have already been
        // bounded by previous norms.
        var sum_acc: F32xN = @splat(0.0);
        var sumsq_acc: F32xN = @splat(0.0);
        var i: usize = 0;
        while (i + VEC_LEN <= dim) : (i += VEC_LEN) {
            const v: F32xN = row[i..][0..VEC_LEN].*;
            sum_acc += v;
            sumsq_acc = linalg_primitives.mulAdd(F32xN, v, v, sumsq_acc);
        }
        var sum: f32 = @reduce(.Add, sum_acc);
        var sumsq: f32 = @reduce(.Add, sumsq_acc);
        while (i < dim) : (i += 1) {
            const v = row[i];
            sum += v;
            sumsq += v * v;
        }

        const mean = sum * inv_dim;
        const variance = @max(sumsq * inv_dim - mean * mean, 0.0);
        const inv_std = 1.0 / @sqrt(variance + eps);

        // Fold the affine transform into a single FMA: y = x*scale + bias_eff
        // where scale = gamma * inv_std and bias_eff = beta - mean*scale.
        const mean_splat: F32xN = @splat(mean);
        const inv_std_splat: F32xN = @splat(inv_std);
        i = 0;
        while (i + VEC_LEN <= dim) : (i += VEC_LEN) {
            const v: F32xN = row[i..][0..VEC_LEN].*;
            const g: F32xN = gamma[i..][0..VEC_LEN].*;
            const bt: F32xN = beta[i..][0..VEC_LEN].*;
            const scale = g * inv_std_splat;
            row[i..][0..VEC_LEN].* = linalg_primitives.mulAdd(F32xN, v - mean_splat, scale, bt);
        }
        while (i < dim) : (i += 1) {
            row[i] = gamma[i] * (row[i] - mean) * inv_std + beta[i];
        }
    }
}

/// Log-softmax over the last dimension.  data is [batch, dim], applied per row.
///
/// Numerically stable: log_softmax(x) = (x - max) - log(sum(exp(x - max))).
/// Uses the vectorized expVec for the sum-exp pass; the previous scalar
/// implementation in native_compute.zig went through libm expf per element.
pub fn logSoftmaxInPlace(data: []f32, dim: usize) void {
    const batch = data.len / dim;
    for (0..batch) |b| {
        const row = data[b * dim .. (b + 1) * dim];

        const max_val = vectorMax(row);
        const max_splat: F32xN = @splat(max_val);

        // Subtract max in place (so we only do the offset computation once),
        // then sum(exp(...)) via expVec.
        var sum_acc: F32xN = @splat(0.0);
        var i: usize = 0;
        while (i + VEC_LEN <= dim) : (i += VEC_LEN) {
            const v: F32xN = row[i..][0..VEC_LEN].*;
            const shifted = v - max_splat;
            row[i..][0..VEC_LEN].* = shifted;
            sum_acc += expVec(shifted);
        }
        var sum_exp: f32 = @reduce(.Add, sum_acc);
        while (i < dim) : (i += 1) {
            row[i] -= max_val;
            sum_exp += @exp(row[i]);
        }

        // Subtract log(sum_exp) in place.
        const lse = @log(sum_exp);
        const lse_splat: F32xN = @splat(lse);
        i = 0;
        while (i + VEC_LEN <= dim) : (i += VEC_LEN) {
            const v: F32xN = row[i..][0..VEC_LEN].*;
            row[i..][0..VEC_LEN].* = v - lse_splat;
        }
        while (i < dim) : (i += 1) {
            row[i] -= lse;
        }
    }
}

// --- Vectorized helpers ---

fn vectorMax(data: []const f32) f32 {
    if (data.len == 0) return -std.math.inf(f32);
    var max_vec: F32xN = @splat(data[0]);
    var i: usize = 0;
    while (i + VEC_LEN <= data.len) : (i += VEC_LEN) {
        const v: F32xN = data[i..][0..VEC_LEN].*;
        max_vec = @max(max_vec, v);
    }
    var max_val = @reduce(.Max, max_vec);
    while (i < data.len) : (i += 1) {
        if (data[i] > max_val) max_val = data[i];
    }
    return max_val;
}

// --- Sampling utilities (shared by generation pipelines) ---

/// Select from caller-owned logits with explicit suppression. Preserve argmax's
/// tie/NaN/empty conventions and its existing scan; no second vocabulary bank.
pub fn argmaxSuppressedInPlace(data: []f32, suppressed: []const i32) usize {
    applySuppressTokenMask(data, suppressed);
    return argmax(data);
}

pub fn applySuppressTokenMask(data: []f32, suppressed: []const i32) void {
    for (suppressed) |token| {
        if (token < 0) continue;
        const index: usize = @intCast(token);
        if (index < data.len) data[index] = -std.math.inf(f32);
    }
}

/// Return the index of the largest value.
pub fn argmax(data: []const f32) usize {
    if (data.len == 0) return 0;
    const max_val = vectorMax(data);
    for (data, 0..) |v, i| {
        if (v == max_val) return i;
    }
    return 0;
}

/// Top-k filtering: zero out everything below the k-th largest probability, then renormalize.
/// Single pass over the vector with a size-k min-heap (O(len·log k)). The
/// previous implementation rescanned the full vector once per kept value
/// (O(k·len)), which cost ~100ms per sampled token on a 262k-entry vocabulary
/// and made sampled decoding ~15x slower than greedy.
pub fn topK(probs: []f32, k: usize, allocator: std.mem.Allocator) void {
    if (k == 0 or k >= probs.len) return;

    // Min-heap of the k largest values seen so far; heap[0] is the running
    // k-th largest, so most elements cost a single compare.
    const heap = allocator.alloc(f32, k) catch {
        // Fallback: greedy keep-top-k without allocation
        topKScalar(probs, k);
        return;
    };
    defer allocator.free(heap);
    var size: usize = 0;
    for (probs) |v| {
        if (size < k) {
            heap[size] = v;
            size += 1;
            if (size == k) {
                var i = k / 2;
                while (i > 0) {
                    i -= 1;
                    siftDownMin(heap[0..k], i);
                }
            }
        } else if (v > heap[0]) {
            heap[0] = v;
            siftDownMin(heap[0..k], 0);
        }
    }

    // Threshold + renormalize. Ties at the k-th value are all kept, matching
    // the previous distinct-value semantics at the boundary.
    thresholdAndNormalize(probs, heap[0]);
}

fn siftDownMin(heap: []f32, start: usize) void {
    var i = start;
    while (true) {
        const left = 2 * i + 1;
        const right = left + 1;
        var smallest = i;
        if (left < heap.len and heap[left] < heap[smallest]) smallest = left;
        if (right < heap.len and heap[right] < heap[smallest]) smallest = right;
        if (smallest == i) return;
        std.mem.swap(f32, &heap[i], &heap[smallest]);
        i = smallest;
    }
}

/// Scalar fallback for topK when allocation fails.
fn topKScalar(probs: []f32, k: usize) void {
    var threshold: f32 = 0.0;
    var prev_max: f32 = std.math.inf(f32);
    for (0..k) |_| {
        var cur_max: f32 = -std.math.inf(f32);
        for (probs) |v| {
            if (v > cur_max and v < prev_max) cur_max = v;
        }
        if (cur_max == -std.math.inf(f32)) break;
        threshold = cur_max;
        prev_max = cur_max;
        var count: usize = 0;
        for (probs) |v| {
            if (v >= threshold) count += 1;
        }
        if (count >= k) break;
    }
    thresholdAndNormalize(probs, threshold);
}

/// Top-p (nucleus) filtering: keep the smallest set of tokens whose cumulative
/// probability >= p, zero out the rest, then renormalize.
/// Gathers the positive candidates once and sorts them descending; after
/// top-k filtering at most k survive, so the sort is tiny. The previous
/// implementation rescanned the full vector once per distinct kept value.
pub fn topP(probs: []f32, p: f32, allocator: std.mem.Allocator) void {
    if (p >= 1.0) return;

    var nonzero: usize = 0;
    for (probs) |v| {
        if (v > 0) nonzero += 1;
    }
    if (nonzero == 0) return;

    const scratch = allocator.alloc(f32, nonzero) catch {
        topPScalar(probs, p);
        return;
    };
    defer allocator.free(scratch);
    var idx: usize = 0;
    for (probs) |v| {
        if (v > 0) {
            scratch[idx] = v;
            idx += 1;
        }
    }
    std.mem.sort(f32, scratch, {}, std.sort.desc(f32));

    var cumsum: f32 = 0.0;
    var cutoff: f32 = scratch[scratch.len - 1];
    for (scratch) |v| {
        cumsum += v;
        if (cumsum >= p) {
            cutoff = v;
            break;
        }
    }

    thresholdAndNormalize(probs, cutoff);
}

/// Scalar fallback for topP when allocation fails.
fn topPScalar(probs: []f32, p: f32) void {
    var cumsum: f32 = 0.0;
    var cutoff: f32 = std.math.inf(f32);
    while (cumsum < p) {
        var max_val: f32 = -std.math.inf(f32);
        for (probs) |v| {
            if (v > max_val and v < cutoff) max_val = v;
        }
        if (max_val <= 0 or max_val == -std.math.inf(f32)) break;
        for (probs) |v| {
            if (v == max_val) cumsum += v;
        }
        cutoff = max_val;
    }
    thresholdAndNormalize(probs, cutoff);
}

/// Sample from a probability distribution using cumulative sum.
/// Accumulates partial sums in chunks for fast scanning.
pub fn sampleFromProbs(probs: []const f32) usize {
    // Use pointer address as entropy source — each call gets a different stack address
    const seed: u64 = @as(u64, @intFromPtr(probs.ptr)) *% 0x9E3779B97F4A7C15 +% @as(u64, @intCast(probs.len));
    var rng = std.Random.DefaultPrng.init(seed);
    const r = rng.random().float(f32);

    var cumsum: f32 = 0.0;
    var i: usize = 0;
    while (i + VEC_LEN <= probs.len) : (i += VEC_LEN) {
        const v: F32xN = probs[i..][0..VEC_LEN].*;
        const chunk_sum = @reduce(.Add, v);
        if (cumsum + chunk_sum >= r) {
            // Target is in this chunk — scan scalar
            for (0..VEC_LEN) |j| {
                cumsum += probs[i + j];
                if (cumsum >= r) return i + j;
            }
        }
        cumsum += chunk_sum;
    }
    // Scalar remainder
    while (i < probs.len) : (i += 1) {
        cumsum += probs[i];
        if (cumsum >= r) return i;
    }
    return probs.len - 1;
}

// --- Vectorized helpers for sampling ---

/// Zero values below `threshold`, then renormalize so sum = 1.
fn thresholdAndNormalize(data: []f32, threshold: f32) void {
    const thresh_vec: F32xN = @splat(threshold);
    const zero_vec: F32xN = @splat(0.0);
    var sum_acc: F32xN = @splat(0.0);
    var i: usize = 0;

    // Zero out below threshold and accumulate sum
    while (i + VEC_LEN <= data.len) : (i += VEC_LEN) {
        const v: F32xN = data[i..][0..VEC_LEN].*;
        const keep = v >= thresh_vec;
        const filtered = @select(f32, keep, v, zero_vec);
        data[i..][0..VEC_LEN].* = filtered;
        sum_acc += filtered;
    }
    var sum = @reduce(.Add, sum_acc);
    while (i < data.len) : (i += 1) {
        if (data[i] < threshold) {
            data[i] = 0.0;
        } else {
            sum += data[i];
        }
    }

    // Renormalize
    if (sum > 0) {
        const inv: F32xN = @splat(1.0 / sum);
        const inv_scalar = 1.0 / sum;
        i = 0;
        while (i + VEC_LEN <= data.len) : (i += VEC_LEN) {
            const v: F32xN = data[i..][0..VEC_LEN].*;
            data[i..][0..VEC_LEN].* = v * inv;
        }
        while (i < data.len) : (i += 1) {
            data[i] *= inv_scalar;
        }
    }
}

// -- Tests --

test "gelu" {
    var data = [_]f32{ 0.0, 1.0, -1.0, 2.0 };
    gelu(&data);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), data[0], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 0.8412), data[1], 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, -0.1588), data[2], 1e-3);
}

test "exact gelu matches erf reference values" {
    var data = [_]f32{ 0.0, 1.0, -1.0, 2.0 };
    geluExact(&data);
    // The f32 polynomial and exp lowering can differ by two ULPs across
    // supported targets; keep this a numerical contract, not a libm-bitwise
    // contract.
    const tolerance = 4 * std.math.floatEps(f32);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), data[0], tolerance);
    try std.testing.expectApproxEqAbs(@as(f32, 0.8413447), data[1], tolerance);
    try std.testing.expectApproxEqAbs(@as(f32, -0.15865526), data[2], tolerance);
    try std.testing.expectApproxEqAbs(@as(f32, 1.9544997), data[3], tolerance);
}

test "exact gelu SIMD agrees with independent f64 erf across vector and tail boundaries" {
    // Independent binary64 references, generated with Python math.erf as
    // 0.5*x*(1+erf(x/sqrt(2))) after rounding each input to binary32. These
    // values do not use the production erf or exp polynomial.
    const reference = [_][2]f64{
        .{ -12.0, -0.0 },
        .{ -8.0, -4.884981308350689e-15 },
        .{ -6.0, -5.919525869479969e-09 },
        .{ -5.0, -1.4332578593401202e-06 },
        .{ -4.0, -0.00012668496733247991 },
        .{ -3.0, -0.00404969409489031 },
        .{ -2.0, -0.04550026389635842 },
        .{ -1.0, -0.15865525393145707 },
        .{ -0.5, -0.15426876936299347 },
        .{ -0.125, -0.05628272189623589 },
        .{ -9.999999974752427e-07, -4.99999599795343e-07 },
        .{ 0.0, 0.0 },
        .{ 9.999999974752427e-07, 5.000003976798997e-07 },
        .{ 0.125, 0.06871727810376412 },
        .{ 0.5, 0.3457312306370065 },
        .{ 1.0, 0.8413447460685429 },
        .{ 2.0, 1.9544997361036416 },
        .{ 3.0, 2.99595030590511 },
        .{ 4.0, 3.9998733150326675 },
        .{ 5.0, 4.999998566742141 },
        .{ 6.0, 5.999999994080474 },
        .{ 8.0, 7.999999999999995 },
        .{ 12.0, 12.0 },
    };
    const eps: f64 = std.math.floatEps(f32);
    // The established erf approximation contributes ~1.5e-7 before the
    // GELU multiply; four absolute eps plus two relative eps cover that and
    // f32 rounding. This is far tighter than the inference confidence gate.
    for (0..reference.len) |offset| {
        for (0..2 * VEC_LEN + 2) |len| {
            var storage = @as([(2 * VEC_LEN + 3)]f32, @splat(777));
            const values = storage[1..][0..len];
            for (values, 0..) |*value, i| value.* = @floatCast(reference[(offset + i) % reference.len][0]);
            geluExact(values);
            for (values, 0..) |value, i| {
                const expected = reference[(offset + i) % reference.len][1];
                try std.testing.expectApproxEqAbs(expected, @as(f64, value), 4 * eps + 2 * eps * @abs(expected));
            }
            try std.testing.expectEqual(@as(f32, 777), storage[0]);
            for (storage[len + 1 ..]) |guard| try std.testing.expectEqual(@as(f32, 777), guard);
        }
    }
}

test "exact gelu SIMD preserves scalar polynomial over a dense activation grid" {
    const len = 257 * VEC_LEN + 3;
    var expected: [len]f32 = undefined;
    var actual: [len]f32 = undefined;
    for (&actual, &expected, 0..) |*value, *reference, i| {
        const x = -12.0 + 24.0 * @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(len - 1));
        value.* = x;
        reference.* = 0.5 * x * (1.0 + erfApproxF32(x * 0.7071067811865476));
    }
    geluExact(&actual);
    const eps = std.math.floatEps(f32);
    for (actual, expected) |value, reference| {
        // Only exp changes implementation in the vector prefix. Retain a
        // few f32 rounding units rather than requiring exp/libm bit identity.
        try std.testing.expectApproxEqAbs(reference, value, 4 * eps + eps * @abs(reference));
    }
    for (actual[len - 3 ..], expected[len - 3 ..]) |value, reference| {
        try std.testing.expectEqual(@as(u32, @bitCast(reference)), @as(u32, @bitCast(value)));
    }
}

test "exact gelu SIMD preserves exceptional lanes signed zero and finite saturation" {
    const tiny: f32 = @bitCast(@as(u32, 1));
    const inputs = [_]f32{
        std.math.nan(f32),       std.math.inf(f32),       -std.math.inf(f32),
        std.math.floatMax(f32),  -std.math.floatMax(f32), 1e30,
        -1e30,                   1e20,                    -1e20,
        13.25,                   -13.25,                  std.math.floatMin(f32),
        -std.math.floatMin(f32), tiny,                    -tiny,
        0.0,                     -0.0,
    };
    // Put every exceptional value in every vector lane and each scalar-tail
    // position. In particular, a NaN lane must not reach expVec's integer
    // reduction or poison the independent zero lanes around it.
    for (inputs) |x| {
        const expected = 0.5 * x * (1.0 + erfApproxF32(x * 0.7071067811865476));
        for (0..2 * VEC_LEN + 3) |position| {
            var values = @as([(2 * VEC_LEN + 3)]f32, @splat(0));
            values[position] = x;
            geluExact(&values);
            if (std.math.isNan(expected)) {
                try std.testing.expect(std.math.isNan(values[position]));
            } else {
                try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(values[position])));
            }
            for (values, 0..) |value, i| {
                if (i != position) try std.testing.expectEqual(@as(u32, 0), @as(u32, @bitCast(value)));
            }
        }
    }
}

// Vector vs scalar parity for gelu/silu/sigmoid/quickGelu across full activation range,
// including the SIMD tail.  Locks in tanhVec accuracy.
test "vectorized activations match libm scalar reference" {
    const allocator = std.testing.allocator;
    const len = 521; // odd length to exercise vector tail
    const buf_a = try allocator.alloc(f32, len);
    defer allocator.free(buf_a);
    const buf_b = try allocator.alloc(f32, len);
    defer allocator.free(buf_b);

    // Range [-8, 8] covers normal activation outputs plus saturation regions
    for (buf_a, 0..) |*v, i| {
        const t: f32 = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(len - 1));
        v.* = -8.0 + 16.0 * t;
    }
    @memcpy(buf_b, buf_a);

    // GELU
    geluScalarRef(buf_a);
    gelu(buf_b);
    for (buf_a, buf_b) |sc, vc| {
        try std.testing.expect(@abs(sc - vc) < 5e-6);
    }

    // SiLU
    for (buf_a, 0..) |*v, i| {
        const t: f32 = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(len - 1));
        v.* = -8.0 + 16.0 * t;
    }
    @memcpy(buf_b, buf_a);
    siluScalarRef(buf_a);
    silu(buf_b);
    for (buf_a, buf_b) |sc, vc| {
        try std.testing.expect(@abs(sc - vc) < 5e-6);
    }

    // Sigmoid
    for (buf_a, 0..) |*v, i| {
        const t: f32 = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(len - 1));
        v.* = -8.0 + 16.0 * t;
    }
    @memcpy(buf_b, buf_a);
    sigmoidScalarRef(buf_a);
    sigmoid(buf_b);
    for (buf_a, buf_b) |sc, vc| {
        try std.testing.expect(@abs(sc - vc) < 5e-6);
    }

    // QuickGELU
    for (buf_a, 0..) |*v, i| {
        const t: f32 = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(len - 1));
        v.* = -8.0 + 16.0 * t;
    }
    @memcpy(buf_b, buf_a);
    quickGeluScalarRef(buf_a);
    quickGelu(buf_b);
    for (buf_a, buf_b) |sc, vc| {
        try std.testing.expect(@abs(sc - vc) < 5e-6);
    }
}

test "vectorized activations handle non-finite lanes" {
    var sigmoid_data = @as([VEC_LEN]f32, @splat(0.0));
    sigmoid_data[0] = std.math.inf(f32);
    sigmoid_data[1] = -std.math.inf(f32);
    sigmoid_data[2] = std.math.nan(f32);
    sigmoid(&sigmoid_data);
    try std.testing.expectEqual(@as(f32, 1.0), sigmoid_data[0]);
    try std.testing.expectEqual(@as(f32, 0.0), sigmoid_data[1]);
    try std.testing.expect(std.math.isNan(sigmoid_data[2]));

    var silu_data = @as([VEC_LEN]f32, @splat(0.0));
    silu_data[0] = std.math.inf(f32);
    silu_data[1] = -std.math.inf(f32);
    silu_data[2] = std.math.nan(f32);
    silu(&silu_data);
    try std.testing.expect(silu_data[0] == std.math.inf(f32));
    try std.testing.expect(std.math.isNan(silu_data[1]));
    try std.testing.expect(std.math.isNan(silu_data[2]));

    var quick_gelu_data = @as([VEC_LEN]f32, @splat(0.0));
    quick_gelu_data[0] = std.math.inf(f32);
    quick_gelu_data[1] = -std.math.inf(f32);
    quick_gelu_data[2] = std.math.nan(f32);
    quickGelu(&quick_gelu_data);
    try std.testing.expect(quick_gelu_data[0] == std.math.inf(f32));
    try std.testing.expect(std.math.isNan(quick_gelu_data[1]));
    try std.testing.expect(std.math.isNan(quick_gelu_data[2]));
}

fn geluScalarRef(data: []f32) void {
    const sqrt_2_over_pi: f32 = 0.7978845608028654;
    for (data) |*x| {
        const val = x.*;
        const inner = sqrt_2_over_pi * (val + 0.044715 * val * val * val);
        x.* = 0.5 * val * (1.0 + std.math.tanh(inner));
    }
}

fn sigmoidScalarRef(data: []f32) void {
    for (data) |*x| x.* = 1.0 / (1.0 + @exp(-x.*));
}

fn siluScalarRef(data: []f32) void {
    for (data) |*x| {
        const v = x.*;
        x.* = v / (1.0 + @exp(-v));
    }
}

fn quickGeluScalarRef(data: []f32) void {
    for (data) |*x| {
        const v = x.*;
        x.* = v * (1.0 / (1.0 + @exp(-1.702 * v)));
    }
}

test "relu" {
    var data = [_]f32{ -2.0, -1.0, 0.0, 1.0, 2.0, -0.5, 0.5, -3.0, 4.0 };
    relu(&data);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), data[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), data[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), data[2], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), data[3], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 4.0), data[8], 1e-6);
}

test "silu" {
    var data = [_]f32{ 0.0, 1.0 };
    silu(&data);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), data[0], 1e-5);
    // silu(1) = 1 * sigmoid(1) ≈ 0.7311
    try std.testing.expectApproxEqAbs(@as(f32, 0.7311), data[1], 1e-3);
}

test "silu remains finite for larger positive activation range" {
    var data = @as([(VEC_LEN * 2)]f32, @splat(0.0));
    data[0] = 11.367456;
    data[VEC_LEN] = 11.367456;
    silu(&data);
    try std.testing.expect(std.math.isFinite(data[0]));
    try std.testing.expect(std.math.isFinite(data[VEC_LEN]));
    try std.testing.expectApproxEqAbs(@as(f32, 11.367327), data[0], 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 11.367327), data[VEC_LEN], 1e-3);
}

test "rmsNorm" {
    var data = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const weight = [_]f32{ 1.0, 1.0 };
    rmsNorm(&data, &weight, 2, 1e-6);
    // rms([1,2]) = sqrt((1+4)/2) = sqrt(2.5) ≈ 1.5811
    // [1/1.5811, 2/1.5811] ≈ [0.6325, 1.2649]
    try std.testing.expectApproxEqAbs(@as(f32, 0.6325), data[0], 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 1.2649), data[1], 1e-3);
}

test "softmax" {
    var data = [_]f32{ 1.0, 2.0, 3.0 };
    softmax(&data, 3);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0900), data[0], 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 0.2447), data[1], 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 0.6652), data[2], 1e-3);
}

test "softmax matches scalar reference across SIMD tail" {
    // Length deliberately straddles a vector boundary so we exercise both
    // the wide and the scalar tail.
    const allocator = std.testing.allocator;
    const dim: usize = 77; // CLIP attention tail length, has the SIMD tail
    const buf_a = try allocator.alloc(f32, dim);
    defer allocator.free(buf_a);
    const buf_b = try allocator.alloc(f32, dim);
    defer allocator.free(buf_b);
    var rng = std.Random.DefaultPrng.init(0xC0DEBABE);
    for (buf_a) |*v| v.* = (rng.random().float(f32) - 0.5) * 12.0;
    @memcpy(buf_b, buf_a);

    softmaxScalarRef(buf_a, dim);
    softmax(buf_b, dim);
    for (buf_a, buf_b) |sc, vc| try std.testing.expect(@abs(sc - vc) < 5e-6);
    var sum: f32 = 0;
    for (buf_b) |v| sum += v;
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), sum, 1e-5);
}

test "softmax zeroes fully masked rows" {
    var data = [_]f32{
        -std.math.inf(f32), -std.math.inf(f32), -std.math.inf(f32),
        1.0,                -std.math.inf(f32), 2.0,
    };
    softmax(&data, 3);

    try std.testing.expectEqual(@as(f32, 0.0), data[0]);
    try std.testing.expectEqual(@as(f32, 0.0), data[1]);
    try std.testing.expectEqual(@as(f32, 0.0), data[2]);
    try std.testing.expect(std.math.isFinite(data[3]));
    try std.testing.expect(std.math.isFinite(data[4]));
    try std.testing.expect(std.math.isFinite(data[5]));
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), data[3] + data[4] + data[5], 1e-6);
}

test "logSoftmaxInPlace matches scalar reference" {
    const allocator = std.testing.allocator;
    const dim: usize = 257; // CLIP ViT seq length (256 patches + CLS)
    const buf_a = try allocator.alloc(f32, dim);
    defer allocator.free(buf_a);
    const buf_b = try allocator.alloc(f32, dim);
    defer allocator.free(buf_b);
    var rng = std.Random.DefaultPrng.init(0xCAFEF00D);
    for (buf_a) |*v| v.* = (rng.random().float(f32) - 0.5) * 8.0;
    @memcpy(buf_b, buf_a);

    logSoftmaxScalarRef(buf_a, dim);
    logSoftmaxInPlace(buf_b, dim);
    for (buf_a, buf_b) |sc, vc| try std.testing.expect(@abs(sc - vc) < 1e-5);
}

fn softmaxScalarRef(data: []f32, dim: usize) void {
    const batch = data.len / dim;
    for (0..batch) |b| {
        const row = data[b * dim .. (b + 1) * dim];
        var max_val: f32 = -std.math.inf(f32);
        for (row) |v| max_val = @max(max_val, v);
        var sum: f32 = 0;
        for (row) |*v| {
            v.* = @exp(v.* - max_val);
            sum += v.*;
        }
        const inv = 1.0 / sum;
        for (row) |*v| v.* *= inv;
    }
}

fn logSoftmaxScalarRef(data: []f32, dim: usize) void {
    const batch = data.len / dim;
    for (0..batch) |b| {
        const row = data[b * dim .. (b + 1) * dim];
        var max_val: f32 = -std.math.inf(f32);
        for (row) |v| max_val = @max(max_val, v);
        var sum_exp: f32 = 0;
        for (row) |v| sum_exp += @exp(v - max_val);
        const lse = @log(sum_exp);
        for (row) |*v| v.* = (v.* - max_val) - lse;
    }
}

test "layer norm" {
    var data = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const gamma = [_]f32{ 1.0, 1.0 };
    const beta = [_]f32{ 0.0, 0.0 };
    layerNorm(&data, &gamma, &beta, 2, 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, -1.0), data[0], 1e-3);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), data[1], 1e-3);
}

test "layer norm matches two-pass reference" {
    // Lock in fused single-pass parity with the textbook two-pass formulation
    // across CLIP-sized hidden dims.  Uses a width that hits the SIMD tail.
    const allocator = std.testing.allocator;
    const dim: usize = 768; // CLIP ViT-B hidden size
    const batch: usize = 3;
    const total = dim * batch;
    const a = try allocator.alloc(f32, total);
    defer allocator.free(a);
    const b = try allocator.alloc(f32, total);
    defer allocator.free(b);
    const gamma = try allocator.alloc(f32, dim);
    defer allocator.free(gamma);
    const beta = try allocator.alloc(f32, dim);
    defer allocator.free(beta);

    var rng = std.Random.DefaultPrng.init(0xBEEFFACE);
    for (a) |*v| v.* = (rng.random().float(f32) - 0.5) * 6.0;
    @memcpy(b, a);
    for (gamma) |*g| g.* = 0.5 + rng.random().float(f32);
    for (beta) |*bt| bt.* = (rng.random().float(f32) - 0.5) * 2.0;

    layerNormTwoPassRef(a, gamma, beta, dim, 1e-5);
    layerNorm(b, gamma, beta, dim, 1e-5);
    for (a, b) |sc, vc| try std.testing.expect(@abs(sc - vc) < 5e-4);
}

fn layerNormTwoPassRef(
    data: []f32,
    gamma: []const f32,
    beta: []const f32,
    dim: usize,
    eps: f32,
) void {
    const batch = data.len / dim;
    const dim_f: f32 = @floatFromInt(dim);
    for (0..batch) |b| {
        const row = data[b * dim .. (b + 1) * dim];
        var sum: f32 = 0;
        for (row) |v| sum += v;
        const mean = sum / dim_f;
        var var_sum: f32 = 0;
        for (row) |v| {
            const d = v - mean;
            var_sum += d * d;
        }
        const variance = var_sum / dim_f;
        const inv_std = 1.0 / @sqrt(variance + eps);
        for (row, 0..) |*v, i| {
            v.* = gamma[i] * (v.* - mean) * inv_std + beta[i];
        }
    }
}

test "argmax" {
    const data = [_]f32{ 0.1, 0.3, 0.9, 0.2, 0.5 };
    try std.testing.expectEqual(@as(usize, 2), argmax(&data));
}

test "argmax single element" {
    const data = [_]f32{42.0};
    try std.testing.expectEqual(@as(usize, 0), argmax(&data));
}

test "topK basic" {
    const allocator = std.testing.allocator;
    var probs = [_]f32{ 0.1, 0.4, 0.05, 0.3, 0.15 };
    topK(&probs, 2, allocator);
    // Only indices 1 (0.4) and 3 (0.3) should be nonzero
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), probs[0], 1e-5);
    try std.testing.expect(probs[1] > 0.5); // 0.4/0.7 ≈ 0.571
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), probs[2], 1e-5);
    try std.testing.expect(probs[3] > 0.3); // 0.3/0.7 ≈ 0.429
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), probs[4], 1e-5);
    // Sum should be ~1.0
    var sum: f32 = 0.0;
    for (probs) |v| sum += v;
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), sum, 1e-5);
}

test "topP basic" {
    const allocator = std.testing.allocator;
    var probs = [_]f32{ 0.05, 0.6, 0.1, 0.2, 0.05 };
    topP(&probs, 0.8, allocator);
    // 0.6 alone < 0.8, so include 0.6 + 0.2 = 0.8 >= 0.8
    // Keep indices 1 (0.6) and 3 (0.2), zero out rest
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), probs[0], 1e-5);
    try std.testing.expect(probs[1] > 0.7); // 0.6/0.8 = 0.75
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), probs[2], 1e-5);
    try std.testing.expect(probs[3] > 0.2); // 0.2/0.8 = 0.25
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), probs[4], 1e-5);
    var sum: f32 = 0.0;
    for (probs) |v| sum += v;
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), sum, 1e-5);
}

test "topK heap selection matches scalar fallback on a large distribution" {
    const allocator = std.testing.allocator;
    var rng = std.Random.DefaultPrng.init(0x5eed);
    var heap_probs: [4096]f32 = undefined;
    for (&heap_probs) |*v| v.* = rng.random().float(f32);
    var sum: f32 = 0.0;
    for (heap_probs) |v| sum += v;
    for (&heap_probs) |*v| v.* /= sum;
    var scalar_probs = heap_probs;

    topK(&heap_probs, 64, allocator);
    topKScalar(&scalar_probs, 64);

    var kept: usize = 0;
    for (heap_probs, scalar_probs) |a, b| {
        try std.testing.expectApproxEqAbs(b, a, 1e-6);
        if (a > 0) kept += 1;
    }
    try std.testing.expectEqual(@as(usize, 64), kept);
}

test "topK keeps boundary ties" {
    const allocator = std.testing.allocator;
    var probs = [_]f32{ 0.3, 0.2, 0.2, 0.2, 0.1 };
    topK(&probs, 2, allocator);
    // The k-th largest value (0.2) ties across three entries; all are kept.
    try std.testing.expect(probs[0] > 0);
    try std.testing.expect(probs[1] > 0);
    try std.testing.expect(probs[2] > 0);
    try std.testing.expect(probs[3] > 0);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), probs[4], 1e-6);
}

test "topP candidate gather matches scalar fallback" {
    const allocator = std.testing.allocator;
    var rng = std.Random.DefaultPrng.init(0xcafe);
    var gathered: [1024]f32 = undefined;
    for (&gathered) |*v| v.* = rng.random().float(f32);
    var sum: f32 = 0.0;
    for (gathered) |v| sum += v;
    for (&gathered) |*v| v.* /= sum;
    var scalar = gathered;

    topP(&gathered, 0.9, allocator);
    topPScalar(&scalar, 0.9);

    for (gathered, scalar) |a, b| {
        try std.testing.expectApproxEqAbs(b, a, 1e-6);
    }
}

test "sampleFromProbs distribution" {
    // Deterministic-ish: a probability of 1.0 at one index should always return that index
    const probs = [_]f32{ 0.0, 0.0, 1.0, 0.0 };
    const idx = sampleFromProbs(&probs);
    try std.testing.expectEqual(@as(usize, 2), idx);
}

test "embeddinggemma2 fused GELU product preserves SIMD tails and parallel partitions" {
    const a = std.testing.allocator;
    for ([_]usize{ 0, 7, 4099, 262147 }) |count| {
        const gate = try a.alloc(f32, count);
        defer a.free(gate);
        const up = try a.alloc(f32, count);
        defer a.free(up);
        const expected = try a.alloc(f32, count);
        defer a.free(expected);
        const actual = try a.alloc(f32, count);
        defer a.free(actual);
        for (gate, up, 0..) |*x, *y, i| {
            x.* = @sin(@as(f32, @floatFromInt(i)) * 0.17) * 5;
            y.* = @cos(@as(f32, @floatFromInt(i)) * 0.11);
        }
        @memcpy(expected, gate);
        gelu(expected);
        for (expected, up) |*x, y| x.* *= y;
        for ([_]?std.Io{ null, std.testing.io }) |io| {
            try geluMultiplyIo(io, gate, up, actual);
            try std.testing.expectEqualSlices(f32, expected, actual);
        }
    }
}

pub const ActivationFamily = enum { gelu_multiply_chunk, gelu_parallel_chunk, packed_gelu_rows };
pub const ActivationProgramValue = struct {
    family: ActivationFamily = .gelu_multiply_chunk,
    program_identity: usize = 0,
    entries: u64 = 0,
    returns: u64 = 0,
    error_returns: u64 = 0,
    not_entered: u64 = 0,
    last_error: ?anyerror = null,
};
pub const ActivationValues = struct {
    records: [4]ActivationProgramValue = @splat(.{}),
    count: u8 = 0,
    unrecorded_events: u64 = 0,
    terminal_body_identity: usize = 0,
    terminal_calls: u64 = 0,
    vector_width: usize = VEC_LEN,
    vector_iterations: u64 = 0,
    scalar_elements: u64 = 0,
    unobserved_custom_callbacks: u64 = 0,
    pub fn merge(self: *ActivationValues, inner: ActivationValues) void {
        if (inner.terminal_body_identity != 0) self.terminal_body_identity = inner.terminal_body_identity;
        self.terminal_calls +|= inner.terminal_calls;
        self.vector_iterations +|= inner.vector_iterations;
        self.scalar_elements +|= inner.scalar_elements;
        self.unobserved_custom_callbacks +|= inner.unobserved_custom_callbacks;
        self.unrecorded_events +|= inner.unrecorded_events;
        for (inner.records[0..inner.count]) |item| self.add(item);
    }
    pub fn add(self: *ActivationValues, value: ActivationProgramValue) void {
        var found: ?*ActivationProgramValue = null;
        for (self.records[0..self.count]) |*item| if (item.family == value.family and item.program_identity == value.program_identity) {
            found = item;
            break;
        };
        if (found == null) {
            if (self.count == self.records.len) {
                self.unrecorded_events +|= value.entries +| value.not_entered;
                return;
            }
            found = &self.records[self.count];
            self.count += 1;
            found.?.* = .{ .family = value.family, .program_identity = value.program_identity };
        }
        found.?.entries +|= value.entries;
        found.?.returns +|= value.returns;
        found.?.error_returns +|= value.error_returns;
        found.?.not_entered +|= value.not_entered;
        if (value.last_error) |err| found.?.last_error = err;
    }
};
fn ActivationSlot(comptime Context: type) type {
    return struct {
        job: *Context,
        inner: ActivationValues = .{},
        entered: bool = false,
        returned: bool = false,
        fn run(self: *@This()) void {
            self.entered = true;
            defer self.returned = true;
            Context.runValue(self.job, &self.inner);
        }
        fn runRaw(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.run();
        }
        fn finish(self: *@This(), family: ActivationFamily, body: usize, values: *ActivationValues) void {
            const failure = if (comptime @hasField(Context, "failure")) self.job.failure else @as(?anyerror, null);
            values.merge(self.inner);
            values.add(.{ .family = family, .program_identity = body, .entries = @intFromBool(self.entered), .returns = @intFromBool(self.returned), .not_entered = @intFromBool(!self.entered), .error_returns = @intFromBool(self.returned and failure != null), .last_error = failure });
        }
    };
}
// This exact Group policy is also used by packed GELU rows. All async jobs
// retain their original disjoint contexts; cancel/drain precedes value reads.
pub noinline fn collectGroupValues(comptime Context: type, io: ?std.Io, jobs: []Context, family: ActivationFamily, body: usize, values: *ActivationValues) std.Io.Cancelable!void {
    std.debug.assert(jobs.len <= 4);
    var slots: [4]ActivationSlot(Context) = undefined;
    for (jobs, 0..) |*job, i| slots[i] = .{ .job = job };
    defer for (slots[0..jobs.len]) |*slot| slot.finish(family, body, values);
    if (jobs.len == 1) slots[0].run() else {
        var group: std.Io.Group = .init;
        defer group.cancel(io.?);
        for (slots[0..jobs.len]) |*slot| group.async(io.?, ActivationSlot(Context).run, .{slot});
        try group.await(io.?);
    }
}
noinline fn collectPoolValues(comptime Context: type, io: std.Io, contexts: []Context, family: ActivationFamily, body: usize, values: *ActivationValues) std.Io.Cancelable!void {
    const pool = @import("inference_linalg").pool;
    std.debug.assert(contexts.len <= 4);
    var slots: [4]ActivationSlot(Context) = undefined;
    var jobs: [4]pool.Job = undefined;
    for (contexts, 0..) |*ctx, i| {
        slots[i] = .{ .job = ctx };
        jobs[i] = .{ .fn_ptr = ActivationSlot(Context).runRaw, .ctx = &slots[i] };
    }
    defer for (slots[0..contexts.len]) |*slot| slot.finish(family, body, values);
    try pool.dispatchJobsIo(io, jobs[0..contexts.len]);
}
// Static binding belongs to the authored entry. No worker reflection/TLS or
// optional runtime dispatch can silently reclassify this known terminal body
// as an unknown custom callback. Custom test kernels pass null explicitly.
fn kernelProgramIdentity(comptime Kernel: type, comptime value_kernel: ?ActivationValueKernel) usize {
    if (comptime value_kernel != null) return @intFromPtr(value_kernel.?);
    return @intFromPtr(&Kernel.apply);
}
fn kernelValue(comptime Kernel: type, comptime value_kernel: ?ActivationValueKernel, data: []f32, values: *ActivationValues) void {
    if (comptime value_kernel != null) value_kernel.?(data, values) else {
        Kernel.apply(data);
        values.unobserved_custom_callbacks +|= 1;
    }
}
noinline fn directKernelValue(comptime Kernel: type, comptime value_kernel: ?ActivationValueKernel, data: []f32, values: *ActivationValues) void {
    kernelValue(Kernel, value_kernel, data, values);
    values.add(.{ .family = .gelu_parallel_chunk, .program_identity = kernelProgramIdentity(Kernel, value_kernel), .entries = 1, .returns = 1 });
}

test "Native activation values retain actual parallel GELU terminal returns and multiply bits" {
    const a = std.testing.allocator;
    const n = 262149;
    const gate = try a.alloc(f32, n);
    defer a.free(gate);
    const up = try a.alloc(f32, n);
    defer a.free(up);
    const expected = try a.alloc(f32, n);
    defer a.free(expected);
    const actual = try a.alloc(f32, n);
    defer a.free(actual);
    for (gate, up, 0..) |*x, *y, i| {
        x.* = @sin(@as(f32, @floatFromInt(i % 61))) * 3;
        y.* = @cos(@as(f32, @floatFromInt(i % 37)));
    }
    @memcpy(expected, gate);
    gelu(expected);
    for (expected, up) |*x, y| x.* *= y;
    const observation = @import("../execution/runtime_observation.zig");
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
    try geluMultiplyIo(std.testing.io, gate, up, actual);
    _ = inner.finish();
    try std.testing.expectEqualSlices(f32, expected, actual);
    const value = inner.activation_programs;
    try std.testing.expectEqual(@as(u8, 1), value.count);
    try std.testing.expectEqual(@as(u64, 4), value.records[0].entries);
    try std.testing.expectEqual(value.records[0].entries, value.records[0].returns);
    try std.testing.expect(value.terminal_gelu_calls > 4);
    try std.testing.expectEqual(@intFromPtr(&geluValue), value.terminal_body_identity);
    try std.testing.expectEqual(@as(u64, n / VEC_LEN), value.vector_iterations);
    try std.testing.expectEqual(@as(u64, n % VEC_LEN), value.scalar_elements);
    try std.testing.expectEqual(@as(u64, 0), inner.native_bodies.total_calls); // no double publication from worker TLS
    @memcpy(actual, gate);
    try std.testing.expect(observation.kernelEnabled());
    try geluParallelIo(std.testing.io, actual);
    try std.testing.expect(observation.kernelEnabled());
    try std.testing.expectEqual(@as(u64, 0), outer.activation_programs.unobserved_custom_callbacks);
    var parallel_entries: u64 = 0;
    var parallel_returns: u64 = 0;
    for (outer.activation_programs.records[0..outer.activation_programs.count]) |record| {
        if (std.mem.eql(u8, record.family, "gelu_parallel_chunk")) {
            try std.testing.expectEqual(@intFromPtr(&geluValue), record.program_identity);
            parallel_entries += record.entries;
            parallel_returns += record.returns;
        }
    }
    try std.testing.expectEqual(@as(u64, 4), parallel_entries);
    try std.testing.expectEqual(@as(u64, 4), parallel_returns);
    _ = outer.finish();
    @memcpy(expected, gate);
    gelu(expected);
    try std.testing.expectEqualSlices(f32, expected, actual);
    try std.testing.expectEqual(value.terminal_gelu_calls + 4, outer.activation_programs.terminal_gelu_calls);
    try std.testing.expectEqual(@as(u8, 2), outer.activation_programs.count);
    const snapshot = @import("../execution/diagnostics.zig").Snapshot{ .runtime = .{ .native_activation_programs = outer.activation_programs } };
    const report = @import("../execution/invocation_report.zig").Report.init(snapshot);
    outer.activation_programs = .{};
    try std.testing.expectEqual(value.terminal_gelu_calls + 4, report.native_activation_programs.?.terminal_gelu_calls);
}
test "Native activation values report actual canceled multiply bodies without completed terminal calls" {
    const Cancel = struct {
        fn check(_: ?*anyopaque) std.Io.Cancelable!void {
            return error.Canceled;
        }
    };
    var table = std.testing.io.vtable.*;
    table.checkCancel = Cancel.check;
    var io = std.testing.io;
    io.vtable = &table;
    const input: [17]f32 = @splat(0.25);
    var output: [17]f32 = @splat(-7);
    var values: ActivationValues = .{};
    try std.testing.expectError(error.Canceled, geluMultiplyIoValue(io, &input, &input, &output, &values));
    try std.testing.expectEqual(@as(u64, 0), values.terminal_calls);
    try std.testing.expectEqual(@as(u64, 1), values.records[0].entries);
    try std.testing.expectEqual(@as(u64, 1), values.records[0].returns);
    try std.testing.expectEqual(@as(u64, 1), values.records[0].error_returns);
    try std.testing.expectEqual(error.Canceled, values.records[0].last_error.?);
    for (output) |x| try std.testing.expectEqual(@as(f32, -7), x);
}

test "Native activation values wait for actual canceled custom GELU chunks and preserve unknown scope" {
    const Lifecycle = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        started: std.atomic.Value(usize) = .init(0),
        finished: std.atomic.Value(usize) = .init(0),
    };
    const BlockingKernel = struct {
        var lifecycle: *Lifecycle = undefined;
        fn apply(values: []f32) void {
            if (lifecycle.started.fetchAdd(1, .acq_rel) + 1 == 4) lifecycle.entered.set(lifecycle.io);
            lifecycle.release.waitUncancelable(lifecycle.io);
            gelu(values);
            _ = lifecycle.finished.fetchAdd(1, .acq_rel);
        }
    };
    const Case = struct {
        fn run(io: std.Io, values: []f32, observation: *ActivationValues) std.Io.Cancelable!void {
            return geluParallelBody(true, BlockingKernel, null, io, values, observation);
        }
        fn release(lifecycle: *Lifecycle) void {
            std.Io.sleep(lifecycle.io, .fromMilliseconds(20), .awake) catch unreachable;
            lifecycle.release.set(lifecycle.io);
        }
    };
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .limited(4), .concurrent_limit = .limited(8) });
    defer runtime.deinit();
    const io = runtime.io();
    var lifecycle = Lifecycle{ .io = io };
    BlockingKernel.lifecycle = &lifecycle;
    var values: [67]f32 = @splat(0.75);
    var expected = values;
    gelu(&expected);
    var observed: ActivationValues = .{};
    var request = try io.concurrent(Case.run, .{ io, &values, &observed });
    var pending = true;
    defer if (pending) {
        lifecycle.release.set(io);
        _ = request.cancel(io) catch {};
    };
    lifecycle.entered.waitUncancelable(io);
    var releaser = try io.concurrent(Case.release, .{&lifecycle});
    defer releaser.await(io);
    const result = request.cancel(io);
    pending = false;
    try std.testing.expectError(error.Canceled, result);
    try std.testing.expectEqual(@as(usize, 4), lifecycle.finished.load(.acquire));
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&expected), std.mem.sliceAsBytes(&values));
    @memset(&values, 0.75);
    try std.testing.expectEqual(@as(u64, 4), observed.records[0].entries);
    try std.testing.expectEqual(@as(u64, 4), observed.records[0].returns);
    try std.testing.expectEqual(@as(u64, 0), observed.terminal_calls);
    try std.testing.expectEqual(@as(u64, 4), observed.unobserved_custom_callbacks);
    try Case.run(io, &values, &observed);
    try std.testing.expectEqual(@as(u64, 8), observed.records[0].returns);
    try std.testing.expectEqual(@as(usize, 8), lifecycle.finished.load(.acquire));
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&expected), std.mem.sliceAsBytes(&values));
}

test "Native activation value capacity is explicit and error values own no borrowed text" {
    var values: ActivationValues = .{};
    for (0..6) |i| values.add(.{ .family = .gelu_multiply_chunk, .program_identity = i + 1, .entries = 1, .returns = 1, .error_returns = 1, .last_error = error.ActualGeluBodyCanceled });
    try std.testing.expectEqual(@as(u8, 4), values.count);
    try std.testing.expectEqual(@as(u64, 2), values.unrecorded_events);
    const observation = @import("../execution/runtime_observation.zig");
    var parent: observation.KernelScope = .{};
    parent.begin();
    defer if (parent.attached) {
        _ = parent.finish();
    };
    var child: observation.KernelScope = .{};
    child.begin();
    defer if (child.attached) {
        _ = child.finish();
    };
    observation.nativeActivationPrograms(values);
    _ = child.finish();
    _ = parent.finish();
    const held = child.activation_programs;
    values = .{};
    child.activation_programs = .{};
    try std.testing.expectEqual(@as(u64, 2), held.unrecorded_events);
    try std.testing.expectEqual(@as(u64, 1), held.records[0].error_returns);
    try std.testing.expectEqualStrings("ActualGeluBodyCanceled", held.records[0].last_error.bytes[0..held.records[0].last_error.len]);
    try std.testing.expectEqual(parent.activation_programs.records[0].returns, held.records[0].returns);
}

test "Native disabled activation jobs keep original layout and erased numerical call ABI" {
    const input = [_]f32{ -0.5, 0.25, 1.0, 0.75, 0.0, -1.0, 2.0, 0.5, 1.5 };
    var expected = input;
    gelu(&expected);
    var ordinary: [input.len]f32 = undefined;
    const up: [input.len]f32 = @splat(1);
    try geluMultiplyIoUnobserved(null, &input, &up, &ordinary);
    try std.testing.expectEqualSlices(f32, &expected, &ordinary);
    var parallel = input;
    try geluParallelWithKernel(GeluParallelKernel, std.testing.io, &parallel);
    try std.testing.expectEqualSlices(f32, &expected, &parallel);
}

test "Native authored GELU parallel binding returns exact joined terminals independently of TLS publication" {
    const n = 129;
    var values: [n]f32 = undefined;
    for (&values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i % 29)));
    var expected = values;
    gelu(&expected);
    var evidence: ActivationValues = .{};
    try geluParallelBody(true, GeluParallelKernel, geluValue, std.testing.io, &values, &evidence);
    try std.testing.expectEqualSlices(f32, &expected, &values);
    const lanes = @min(n / VEC_LEN, 4);
    try std.testing.expectEqual(@as(u64, lanes), evidence.terminal_calls);
    try std.testing.expectEqual(@as(u64, n / VEC_LEN), evidence.vector_iterations);
    try std.testing.expectEqual(@as(u64, n % VEC_LEN), evidence.scalar_elements);
    try std.testing.expectEqual(@as(u64, 0), evidence.unobserved_custom_callbacks);
    try std.testing.expectEqual(@intFromPtr(&geluValue), evidence.terminal_body_identity);
    try std.testing.expectEqual(@intFromPtr(&geluValue), evidence.records[0].program_identity);
    try std.testing.expectEqual(@as(u64, lanes), evidence.records[0].entries);
    try std.testing.expectEqual(@as(u64, lanes), evidence.records[0].returns);
}

test "prefill suppressed argmax preserves tie order and ignores invalid duplicate ids" {
    var logits = [_]f32{ 3, 8, 3, 8 };
    try std.testing.expectEqual(@as(usize, 0), argmaxSuppressedInPlace(&logits, &.{ -1, 1, 3, 1, 99 }));
    try std.testing.expectEqual(@as(f32, 3), logits[0]);
    try std.testing.expectEqual(-std.math.inf(f32), logits[1]);
    var masked = [_]f32{ 1, 2 };
    try std.testing.expectEqual(argmax(&.{ -std.math.inf(f32), -std.math.inf(f32) }), argmaxSuppressedInPlace(&masked, &.{ 0, 1 }));
}

test "unobserved GELU multiply split over the kernel pool gives the one-thread bits" {
    const a = std.testing.allocator;
    for ([_]usize{ 6144, 12288 + 3, 1000, 2047 }) |n| {
        const gate = try a.alloc(f32, n);
        defer a.free(gate);
        const up = try a.alloc(f32, n);
        defer a.free(up);
        const got = try a.alloc(f32, n);
        defer a.free(got);
        const want = try a.alloc(f32, n);
        defer a.free(want);
        for (gate, up, 0..) |*g, *u, i| {
            g.* = @sin(@as(f32, @floatFromInt(i)) * 0.013) * 6;
            u.* = @cos(@as(f32, @floatFromInt(i)) * 0.007) * 2;
        }
        @memcpy(want, gate);
        gelu(want);
        for (want, up) |*w, u| w.* *= u;
        try geluMultiplyIoUnobserved(null, gate, up, got);
        try std.testing.expectEqualSlices(u32, @as([]const u32, @ptrCast(want)), @as([]const u32, @ptrCast(got)));
    }
}
