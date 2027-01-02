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

//! The GLiNER boundary kernels on host memory: the strict F32 boundary
//! contracts (`gliner_boundary_device_ops.zig`) that the host backends
//! (`NativeCompute`, `WasmCompute`) run for the planned boundary forward
//! (`architectures/gliner/boundary_request_device.zig`). The element bodies
//! follow the shared GPU source (`zig/lib/tile/src/boundary_operators.zig`)
//! one output element at a time; the SIMD-group bodies (norms, banded and
//! record attention, norm chunks) are their row forms. Ranges of work items
//! run on the shared pool when an `Io` is given and there is enough
//! arithmetic; without one (single-threaded wasm) they run serially.

const std = @import("std");
const boundary = @import("gliner_boundary_device_ops.zig");

const Kind = boundary.Kind;

/// One boundary kernel's output, zero-initialized, from its validated
/// inputs (`Layout.input_elements`). The caller owns the result.
pub fn run(allocator: std.mem.Allocator, io: ?std.Io, kernel: anytype, layout: boundary.Layout, float_inputs: *const [boundary.max_inputs][]const f32, int_inputs: *const [boundary.max_inputs][]align(1) const i32) ![]f32 {
    const output = try allocator.alloc(f32, layout.output_elements);
    errdefer allocator.free(output);
    @memset(output, 0);
    try dispatch(io, .{ .kind = kernel.kind, .dims = kernel.dims, .scalars = kernel.scalars, .layout = layout, .f = float_inputs, .i = int_inputs, .out = output });
    return output;
}

inline fn rsqrt(x: f32) f32 {
    return 1.0 / @sqrt(x);
}

fn clampLength(raw: i32, n: u32) u32 {
    return @intCast(std.math.clamp(raw, 0, @as(i32, @intCast(n))));
}

const nan = std.math.nan(f32);
const inf = std.math.inf(f32);

const Job = struct {
    kind: Kind,
    dims: [8]u32,
    scalars: [4]f32,
    layout: boundary.Layout,
    f: *const [boundary.max_inputs][]const f32,
    i: *const [boundary.max_inputs][]align(1) const i32,
    out: []f32,
};

/// Bodies that own a whole reduction or a whole row set, not one work item.
fn serialOnly(kind: Kind) bool {
    return switch (kind) {
        .norm_chunks, .norm_merge, .record_attention => true,
        else => false,
    };
}

/// Work items of one kernel write disjoint outputs (the GPU contract), so
/// ranges of them run on the shared pool's workers once there is enough
/// arithmetic to pay for the hand-off, and serially without an `Io`.
fn dispatch(io: ?std.Io, job: Job) !void {
    const linalg = @import("inference_linalg");
    const units: usize = switch (job.kind) {
        .banded_attention => @as(usize, job.dims[0]) * job.dims[1],
        .film => job.layout.work_items / job.dims[3],
        .add_norm_centered => job.dims[0],
        else => job.layout.work_items,
    };
    // An estimate of each item's arithmetic: its inner reduction width.
    const inner: usize = switch (job.kind) {
        .banded_attention => @as(usize, job.dims[2]) * job.dims[3] * (2 * @as(usize, job.dims[4]) + 1),
        .film => job.dims[3],
        .add_norm_centered => 4 * @as(usize, job.dims[1]),
        .marginals, .explicit_content => job.dims[3] + job.dims[4],
        .shared_score => job.dims[4],
        .explicit_prior, .explicit_compat => job.dims[4],
        .inside_prefix, .content_prefix => job.dims[1],
        .relation_gated_score, .record_assign => job.dims[1],
        else => 1,
    };
    const workers: usize = if (serialOnly(job.kind) or units * inner < 1 << 18) 1 else @max(1, @min(@min(linalg.pool.max_workers, linalg.pool.cachedCpuCount()), units));
    if (workers <= 1) return runRange(job, 0, units);
    const Part = struct {
        job: Job,
        lo: usize,
        hi: usize,
        failed: bool = false,
        fn call(raw: *anyopaque) void {
            const part: *@This() = @ptrCast(@alignCast(raw));
            runRange(part.job, part.lo, part.hi) catch {
                part.failed = true;
            };
        }
    };
    var parts: [linalg.pool.max_workers]Part = undefined;
    var jobs: [linalg.pool.max_workers]linalg.pool.Job = undefined;
    for (0..workers) |w| {
        parts[w] = .{ .job = job, .lo = units * w / workers, .hi = units * (w + 1) / workers };
        jobs[w] = .{ .fn_ptr = Part.call, .ctx = @ptrCast(&parts[w]) };
    }
    try linalg.pool.dispatchKernelJobs(io, jobs[0..workers]);
    for (parts[0..workers]) |part| if (part.failed) return error.UnsupportedGlinerBoundaryDevice;
}

/// Work items `[lo, hi)` of one boundary kernel on host memory. `output` is
/// zeroed; bodies that skip an element leave it zero.
fn runRange(job: Job, lo: usize, hi: usize) !void {
    const kind = job.kind;
    const dims = job.dims;
    const scalars = job.scalars;
    const layout = job.layout;
    const f = job.f;
    const i = job.i;
    const out = job.out;
    const B = dims[0];
    const N = dims[1];
    const C = dims[2];
    const D = dims[3];
    switch (kind) {
        .bias => for (lo..hi) |g| {
            out[g] = f[0][g] + f[1][g % N];
        },
        .boundary_side => for (lo..hi) |g| {
            const h = g % C;
            const row = g / C;
            const pos = row % (N + 1);
            const b = row / (N + 1);
            const len = clampLength(i[3][b], N);
            out[g] = if (D == 0)
                (if (pos == 0) f[1][h] else f[0][(b * N + pos - 1) * C + h])
            else if (pos == N or pos == len) f[2][h] else f[0][(b * N + pos) * C + h];
        },
        .concat => for (lo..hi) |g| {
            const dim = N + C;
            const row = g / dim;
            const d = g % dim;
            out[g] = if (d < N) f[0][row * N + d] else f[1][row * C + d - N];
        },
        .mask_rows => for (lo..hi) |g| {
            out[g] = if (i[1][g / N] != 0) f[0][g] else 0;
        },
        .swiglu => for (lo..hi) |g| {
            const row = g / N;
            const d = g % N;
            const gate = f[0][row * 2 * N + N + d];
            out[g] = f[0][row * 2 * N + d] * (gate / (1.0 + @exp(-gate)));
        },
        .banded_attention => bandedAttention(dims, f, i, out, lo, hi),
        .marginals => for (lo..hi) |g| {
            const pos = g % N;
            const qi = g / N;
            const b = qi / C;
            const len = i[2][b];
            const valid = i[3][qi] != 0 and @as(i64, @intCast(pos)) < @as(i64, len) + dims[4];
            if (!valid) {
                out[g] = -10000.0;
                continue;
            }
            var sum: f32 = 0;
            for (0..D) |d| sum += f[0][(b * N + pos) * D + d] * f[1][qi * D + d];
            out[g] = sum * rsqrt(@floatFromInt(D));
        },
        .inside_prefix => for (lo..hi) |qi| {
            const b = qi / C;
            var len = clampLength(i[1][b], N);
            if (i[2][qi] == 0) len = 0;
            var sum: f32 = 0;
            for (0..len) |t| sum += f[0][qi * N + t];
            const mean = sum / @as(f32, @floatFromInt(@max(len, 1)));
            var running: f32 = 0;
            const base = qi * (N + 2);
            out[base] = 0;
            for (0..N) |t| {
                if (t < len) running += f[0][qi * N + t] - mean;
                out[base + t + 1] = running;
            }
            out[base + N + 1] = mean;
        },
        .content_prefix => for (lo..hi) |g| {
            const b = g / C;
            const d = g % C;
            const len = clampLength(i[1][b], N);
            var sum: f32 = 0;
            out[b * (N + 1) * C + d] = 0;
            for (0..N) |t| {
                if (t < len) sum += f[0][(b * N + t) * C + d];
                out[(b * (N + 1) + t + 1) * C + d] = sum;
            }
        },
        .endpoints => for (lo..hi) |g| {
            const d = g % (2 * D);
            const ci = g / (2 * D);
            const b = ci / C;
            const pos = i[1][ci * 2 + @intFromBool(d >= D)];
            out[g] = if (pos >= 0 and @as(u32, @intCast(pos)) < N) f[0][(b * N + @as(usize, @intCast(pos))) * D + d % D] else nan;
        },
        .length_features => for (lo..hi) |g| {
            const ci = g / 3;
            const d = g % 3;
            const b = ci / N;
            const start = i[0][ci * 2];
            const end = i[0][ci * 2 + 1];
            const len: f32 = @floatFromInt(@max(end - start, 1));
            out[g] = if (d == 0) @log(1.0 + len) else if (d == 1) len / @as(f32, @floatFromInt(@max(i[1][b], 1))) else rsqrt(len);
        },
        .range_mean => for (lo..hi) |g| {
            const d = g % D;
            const ci = g / D;
            const b = ci / C;
            const start = i[1][ci * 2];
            const end = i[1][ci * 2 + 1];
            out[g] = if (start >= 0 and end >= start and @as(u32, @intCast(end)) < N)
                (f[0][(b * N + @as(usize, @intCast(end))) * D + d] - f[0][(b * N + @as(usize, @intCast(start))) * D + d]) / @as(f32, @floatFromInt(@max(end - start, 1)))
            else
                nan;
        },
        .shared_sum => for (lo..hi) |g| {
            const d = g % D;
            const ci = g / D;
            const b = ci / C;
            const start = i[4][ci * 2];
            const end = i[4][ci * 2 + 1];
            out[g] = if (start >= 0 and end >= start and @as(u32, @intCast(end)) < N)
                f[0][(b * N + @as(usize, @intCast(start))) * D + d] + f[1][(b * N + @as(usize, @intCast(end))) * D + d] + f[2][g] + f[3][g]
            else
                nan;
        },
        // One work unit is one output row of D values.
        .film => for (lo..hi) |row| {
            const q = row % dims[5];
            const ci = row / dims[5];
            const b = ci / N;
            const qi = b * C + dims[4] + q;
            const source = f[0][ci * D ..][0..D];
            const scale = f[1][qi * 2 * D ..][0..D];
            const shift = f[1][qi * 2 * D + D ..][0..D];
            for (out[row * D ..][0..D], source, scale, shift) |*o, x, g, h| o.* = x * (1.0 + g) + h;
        },
        .shared_score => for (lo..hi) |g| {
            const cap = C;
            const queries = D;
            const dim = dims[4];
            const count = dims[6];
            const c = g % cap;
            const local = (g / cap) % count;
            const b = g / (cap * count);
            const qi = b * queries + dims[5] + local;
            const ci = b * cap + c;
            if (i[7][ci] == 0 or i[8][qi] == 0) {
                out[g] = -10000.0;
                continue;
            }
            const start = i[6][ci * 2];
            const end = i[6][ci * 2 + 1];
            if (start < 0 or end <= start or @as(u32, @intCast(end)) >= N) {
                out[g] = nan;
                continue;
            }
            const s: usize = @intCast(start);
            const e: usize = @intCast(end);
            var score: f32 = 0;
            for (0..dim) |d| score += f[0][ci * dim + d] * f[1][qi * dim + d];
            score = score * rsqrt(@floatFromInt(dim)) + f[2][ci * count + local];
            score += f[3][qi * N + s];
            score += f[4][qi * N + e];
            if (dims[7] != 0) {
                const base = qi * (N + 1);
                const len: f32 = @floatFromInt(end - start);
                score += (f[5][base + e] - f[5][base + s] + f[5][base + N] * len) * rsqrt(len);
            }
            out[g] = score;
        },
        .concat_queries => for (lo..hi) |g| {
            const stride = (N + C) * D;
            const b = g / stride;
            const offset = g % stride;
            out[g] = if (offset < N * D) f[0][b * N * D + offset] else f[1][b * C * D + offset - N * D];
        },
        .rotary => for (lo..hi) |g| {
            const d = g % C;
            const pos = (g / C) % N;
            const base = g - d;
            const even = d & ~@as(usize, 1);
            const angle = @as(f32, @floatFromInt(pos)) / std.math.pow(f32, scalars[0], @as(f32, @floatFromInt(even)) / @as(f32, @floatFromInt(C)));
            const cosine = @cos(angle);
            const sine = @sin(angle);
            const x = f[0][base + even];
            const y = f[0][base + even + 1];
            out[g] = if (d & 1 == 0) x * cosine - y * sine else x * sine + y * cosine;
        },
        .sigmoid => for (lo..hi) |g| {
            out[g] = 1.0 / (1.0 + @exp(-f[0][g]));
        },
        .explicit_prior, .explicit_compat => {
            const width = dims[4];
            const heads: u32 = if (kind == .explicit_compat) dims[7] else 1;
            const per = width / heads;
            for (lo..hi) |g| {
                const local = g / heads;
                const head = g % heads;
                const slot = dims[5] + local;
                const qi = slot / D;
                const b = qi / C;
                const start = i[3][slot * 2];
                const end = i[3][slot * 2 + 1];
                if (start < 0 or end < start or @as(u32, @intCast(end)) >= N) {
                    out[g] = nan;
                    continue;
                }
                if (kind == .explicit_prior and i[4][slot] == 0) {
                    out[g] = 0;
                    continue;
                }
                const s: usize = @intCast(start);
                const e: usize = @intCast(end);
                var sum: f32 = 0;
                for (head * per..(head + 1) * per) |d| sum += f[0][(b * N + s) * width + d] * f[2][qi * (width / 2) + d / 2] * f[1][(b * N + e) * width + d];
                out[g] = if (kind == .explicit_prior) sum * rsqrt(@floatFromInt(width)) else sum;
            }
        },
        .explicit_difference => {
            const width = dims[4];
            for (lo..hi) |g| {
                const local = g / (2 * width);
                const d = g % (2 * width);
                const slot = dims[5] + local;
                const qi = slot / D;
                const b = qi / C;
                const start = i[2][slot * 2];
                const end = i[2][slot * 2 + 1];
                if (start < 0 or end < start or @as(u32, @intCast(end)) >= N) {
                    out[g] = nan;
                    continue;
                }
                const delta = f[0][(b * N + @as(usize, @intCast(start))) * width + d % width] - f[1][(b * N + @as(usize, @intCast(end))) * width + d % width];
                out[g] = if (d < width) delta else @abs(delta);
            }
        },
        .explicit_range_mean => {
            const width = dims[4];
            for (lo..hi) |g| {
                const local = g / width;
                const d = g % width;
                const slot = dims[5] + local;
                const qi = slot / D;
                const b = qi / C;
                const start = i[1][slot * 2];
                const end = i[1][slot * 2 + 1];
                out[g] = if (start >= 0 and end >= start and @as(u32, @intCast(end)) < N)
                    (f[0][(b * N + @as(usize, @intCast(end))) * width + d] - f[0][(b * N + @as(usize, @intCast(start))) * width + d]) / @as(f32, @floatFromInt(@max(end - start, 1)))
                else
                    nan;
            }
        },
        .explicit_base => for (lo..hi) |g| {
            const slot = dims[5] + g;
            const qi = slot / D;
            const start = i[5][slot * 2];
            const end = i[5][slot * 2 + 1];
            out[g] = if (start >= 0 and end >= start and @as(u32, @intCast(end)) < N)
                f[0][g] * rsqrt(@floatFromInt(dims[4])) + f[1][g] + f[2][g] + f[3][qi * N + @as(usize, @intCast(start))] + f[4][qi * N + @as(usize, @intCast(end))]
            else
                nan;
        },
        .explicit_content => {
            const width = dims[4];
            for (lo..hi) |g| {
                const qi = (dims[5] + g) / D;
                var sum: f32 = 0;
                for (0..width) |d| sum += f[1][g * width + d] * f[2][qi * width + d];
                out[g] = f[0][g] + sum * rsqrt(@floatFromInt(width)) + f[3][g];
            }
        },
        .explicit_finish => for (lo..hi) |g| {
            const slot = dims[5] + g;
            const qi = slot / D;
            const b = qi / C;
            if (i[5][slot] == 0) {
                out[g] = -10000.0;
                continue;
            }
            const start = i[4][slot * 2];
            const end = i[4][slot * 2 + 1];
            if (start < 0 or end <= start or @as(u32, @intCast(end)) >= N) {
                out[g] = nan;
                continue;
            }
            const len: f32 = @floatFromInt(end - start);
            const inv = rsqrt(len);
            const base = qi * (N + 1);
            var score = f[0][g] + f[2][qi] * (f[1][base + @as(usize, @intCast(end))] - f[1][base + @as(usize, @intCast(start))] + f[1][base + N] * len) * inv;
            score += f[3][qi * 3] * @log(1.0 + len) + f[3][qi * 3 + 1] * len / @as(f32, @floatFromInt(@max(i[6][b], 1))) + f[3][qi * 3 + 2] * inv;
            out[g] = score;
        },
        .gather_i32 => for (lo..hi) |g| {
            const row = g / N;
            const d = g % N;
            const index = i[1][row];
            out[g] = if (index == -1) 0 else if (index >= 0 and @as(u32, @intCast(index)) < B) f[0][@as(usize, @intCast(index)) * N + d] else nan;
        },
        .relu => for (lo..hi) |g| {
            const x = f[0][g];
            out[g] = if (std.math.isNan(x)) nan else @max(x, 0);
        },
        .interval_means => for (lo..hi) |g| {
            const row = g / N;
            const d = g % N;
            const width = f[1][row];
            out[g] = if (width > 0) (f[0][(row * 2 + 1) * N + d] - f[0][row * 2 * N + d]) / width else nan;
        },
        .relation_gated_score => for (lo..hi) |g| {
            if (i[5][g] == 0) {
                out[g] = 0;
                continue;
            }
            var sum: f32 = 0;
            for (0..N) |d| {
                const index = g * N + d;
                sum += f[1][index] * (1.0 / (1.0 + @exp(-f[3][index]))) * f[2][index];
            }
            out[g] = (f[0][g] + sum * rsqrt(@floatFromInt(N))) + f[4][g];
        },
        .record_attention => recordAttention(dims, f, out),
        .record_assign => for (lo..hi) |g| {
            out[g] = recordAssign(dims, f, i, g);
        },
        .gather_i32_exact => for (lo..hi) |g| {
            const slot = g / N;
            const col = g % N;
            var row: i64 = i[1][slot];
            if (row < 0) row += B;
            out[g] = if (row >= 0 and row < B) f[0][@as(usize, @intCast(row)) * N + col] else nan;
        },
        .scatter_add_i32 => for (lo..hi) |g| {
            const row = g / N;
            const col = g % N;
            var sum: f32 = 0;
            for (0..C) |index| {
                var target: i64 = i[1][index];
                if (target < 0) target += B;
                if (target >= 0 and target == row) sum += f[0][index * N + col];
            }
            out[g] = sum;
        },
        .fill_zero => {},
        .scatter_grouped_i32 => for (lo..hi) |g| {
            const group = g / N;
            const col = g % N;
            const row = i[1][group];
            const first = i[2][group];
            const last = i[2][group + 1];
            if (row < 0 or @as(u32, @intCast(row)) >= B) continue;
            const target = @as(usize, @intCast(row)) * N + col;
            if (first < 0 or last < first or @as(u32, @intCast(last)) > C) {
                out[target] = nan;
                continue;
            }
            var sum: f32 = 0;
            var index = first;
            while (index < last) : (index += 1) {
                const value = i[3][@intCast(index)];
                if (value < 0 or @as(u32, @intCast(value)) >= C) {
                    sum = nan;
                    break;
                }
                sum += f[0][@as(usize, @intCast(value)) * N + col];
            }
            out[target] = sum;
        },
        .norm_chunks => {
            const chunks = layout.output_elements / 3;
            for (0..chunks) |chunk| {
                const first = chunk * N;
                const last = @min(B, first + N);
                var scale: f32 = 0;
                var invalid = false;
                for (f[0][first..last]) |x| {
                    if (std.math.isFinite(x)) scale = @max(scale, @abs(x)) else invalid = true;
                }
                var sum: f32 = 0;
                if (scale > 0) for (f[0][first..last]) |x| {
                    if (std.math.isFinite(x)) {
                        const v = x / scale;
                        sum += v * v;
                    }
                };
                out[chunk * 3] = scale;
                out[chunk * 3 + 1] = sum;
                out[chunk * 3 + 2] = if (invalid) 1 else 0;
            }
        },
        .norm_merge => {
            var scale: f32 = 0;
            var invalid = false;
            for (0..B) |index| {
                scale = @max(scale, f[0][index * 3]);
                if (f[0][index * 3 + 2] != 0) invalid = true;
            }
            var sum: f32 = 0;
            if (scale > 0) for (0..B) |index| {
                const v = f[0][index * 3] / scale;
                sum += v * v * f[0][index * 3 + 1];
            };
            out[0] = scale;
            out[1] = sum;
            out[2] = if (invalid) 1 else 0;
        },
        // One work unit is one row.
        .add_norm_centered => for (lo..hi) |row| {
            const base = row * N;
            var sum: f32 = 0;
            for (0..N) |d| sum += f[0][base + d] + f[1][base + d];
            const mean = sum / @as(f32, @floatFromInt(N));
            var sq: f32 = 0;
            for (0..N) |d| {
                const v = (f[0][base + d] + f[1][base + d]) - mean;
                sq += v * v;
            }
            const inv = rsqrt(sq / @as(f32, @floatFromInt(N)) + scalars[0]);
            for (0..N) |d| {
                const v = f[0][base + d] + f[1][base + d];
                out[base + d] = (v - mean) * inv * f[2][d] + f[3][d];
                if (C != 0) out[B * N + base + d] = v;
            }
        },
        else => return error.UnsupportedGlinerBoundaryDevice,
    }
}

/// Banded self-attention over packed Q/K/V rows ([B, N, 3, heads * D]):
/// each query attends to the keys within `window` of it, the padded keys
/// excluded except its own position.
fn bandedAttention(dims: [8]u32, f: *const [boundary.max_inputs][]const f32, i: *const [boundary.max_inputs][]align(1) const i32, out: []f32, lo_row: usize, hi_row: usize) void {
    const B = dims[0];
    const N = dims[1];
    const heads = dims[2];
    const D = dims[3];
    const window = dims[4];
    const hidden = heads * D;
    const scale = rsqrt(@floatFromInt(D));
    _ = B;
    for (lo_row..hi_row) |row| {
        const b = row / N;
        const q = row % N;
        const len = clampLength(i[1][b], N);
        for (0..heads) |h| {
            const target = out[(b * N + q) * hidden + h * D ..][0..D];
            if (q >= len) {
                @memset(target, 0);
                continue;
            }
            const query = f[0][(b * N + q) * 3 * hidden + h * D ..][0..D];
            const lo = if (q > window) q - window else 0;
            const hi = @min(N - 1, q + window);
            var best: f32 = -inf;
            var denom: f32 = 0;
            var acc: [32]f32 = @splat(0);
            for (lo..hi + 1) |k| {
                if (k >= len and k != q) continue;
                const key = f[0][(b * N + k) * 3 * hidden + hidden + h * D ..][0..D];
                const value = f[0][(b * N + k) * 3 * hidden + 2 * hidden + h * D ..][0..D];
                var dot: f32 = 0;
                for (query, key) |x, y| dot += x * y;
                const score = dot * scale;
                const next = @max(best, score);
                const old = @exp(best - next);
                const prob = @exp(score - next);
                for (acc[0..D], value) |*a, x| a.* = a.* * old + prob * x;
                denom = denom * old + prob;
                best = next;
            }
            for (target, acc[0..D]) |*o, a| o.* = a / denom;
        }
    }
}

/// Record instances attending over candidate keys: out = residual +
/// softmax(q . k / sqrt(record_dim)) V.
fn recordAttention(dims: [8]u32, f: *const [boundary.max_inputs][]const f32, out: []f32) void {
    const rows = dims[0];
    const candidates = dims[1];
    const C = dims[2];
    const D = dims[3];
    const scale = rsqrt(@floatFromInt(C));
    for (0..rows) |row| {
        const query = f[0][row * C ..][0..C];
        const target = out[row * D ..][0..D];
        @memset(target, 0);
        var best: f32 = -inf;
        var denom: f32 = 0;
        for (0..candidates) |k| {
            var dot: f32 = 0;
            for (query, f[1][k * C ..][0..C]) |x, y| dot += x * y;
            const score = dot * scale;
            const next = @max(best, score);
            const old = @exp(best - next);
            const prob = @exp(score - next);
            for (target, f[2][k * D ..][0..D]) |*a, x| a.* = a.* * old + prob * x;
            denom = denom * old + prob;
            best = next;
        }
        for (target, f[3][row * D ..][0..D]) |*o, residual| o.* = residual + o.* / denom;
    }
}

fn recordAssign(dims: [8]u32, f: *const [boundary.max_inputs][]const f32, i: *const [boundary.max_inputs][]align(1) const i32, g: usize) f32 {
    const B = dims[0];
    const N = dims[1];
    const C = dims[2];
    const D = dims[3];
    var lo: usize = 0;
    var hi: usize = C;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        const off = i[4][mid];
        if (off < 0 or @as(u32, @intCast(off)) > D) return nan;
        if (B * (@as(usize, @intCast(off)) + mid) <= g) lo = mid + 1 else hi = mid;
    }
    if (lo == 0) return nan;
    const field = lo - 1;
    const begin = i[4][field];
    const end = i[4][field + 1];
    if (begin < 0 or end < begin or @as(u32, @intCast(end)) > D) return nan;
    const cols: usize = @as(usize, @intCast(end - begin)) + 1;
    const local = g - B * (@as(usize, @intCast(begin)) + field);
    const row = local / cols;
    const col = local % cols;
    if (row >= B) return nan;
    var sum: f32 = 0;
    for (0..N) |d| {
        const key = if (col == 0) f[3][d] else f[2][(@as(usize, @intCast(begin)) + col - 1) * N + d];
        sum += (f[0][row * N + d] + f[1][field * N + d]) * key;
    }
    return sum;
}

const built_architectures = @import("../architectures/built.zig");

test "host banded boundary attention matches the online softmax over its window" {
    try built_architectures.skipUnless(.gliner);
    // B 1, N 3, heads 1, D 2, window 1, length 2: query 0 sees keys 0 and 1,
    // query 1 sees 0 and 1 (key 2 is padding), query 2 is padding.
    const qkv = [_]f32{ 1, 0, 1, 0, 1, 2, 0, 1, 0, 1, 3, 4, 5, 5, 5, 5, 9, 9 };
    const outputs = try std.testing.allocator.alloc(f32, 6);
    defer std.testing.allocator.free(outputs);
    var f: [boundary.max_inputs][]const f32 = @splat(&.{});
    var i: [boundary.max_inputs][]align(1) const i32 = @splat(&.{});
    f[0] = &qkv;
    const len = [_]i32{2};
    i[1] = &len;
    const dims = [8]u32{ 1, 3, 1, 2, 1, 0, 0, 0 };
    bandedAttention(dims, &f, &i, outputs, 0, 3);
    const s = rsqrt(2.0);
    // Query 0 = (1, 0): scores 1*s (key (1,0)) and 0 (key (0,1)).
    const p0 = @exp(s) / (@exp(s) + 1);
    try std.testing.expectApproxEqAbs(p0 * 1 + (1 - p0) * 3, outputs[0], 1e-6);
    try std.testing.expectApproxEqAbs(p0 * 2 + (1 - p0) * 4, outputs[1], 1e-6);
    try std.testing.expectEqual(@as(f32, 0), outputs[4]);
}
