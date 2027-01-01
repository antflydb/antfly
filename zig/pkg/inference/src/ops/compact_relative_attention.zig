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

//! CPU disentangled (DeBERTa) attention over a compact relative table.
//!
//! The relative projections stay `[rows, hidden]` (one row a distinct
//! relative bucket) and an `i32` map sends each of the `2 * sequence - 1`
//! offsets to its row, as `gliner_boundary_device.RelativeAttentionCall`
//! lays them out. Per head, the content-to-position scores are one
//! `[sequence, rows]` GEMM and the position-to-content scores one
//! `[rows, sequence]` GEMM, then each score gathers its two relative terms:
//! the position work is `sequence * rows` instead of the `sequence *
//! (2 * sequence - 1)` an expanded table costs. The content scores run in
//! query tiles, so scratch is bounded by the tile and not `sequence^2`.
//!
//! score(i, j) = (q_i . k_j + q_i . kr[r] + qr[r] . k_j) / sqrt(3 D),
//! r = map[i - j + sequence - 1]; padded keys are excluded and a padded
//! query's output row is zero.

const std = @import("std");
const native = @import("../backends/native.zig");
const linalg = @import("inference_linalg");
const activations = @import("../backends/activations.zig");

pub const Shape = struct {
    batch: usize,
    sequence: usize,
    heads: usize,
    head_dim: usize,
    /// Rows of the compact relative tables.
    relative_rows: usize,
};

pub const Input = struct {
    /// `[batch * sequence, heads * head_dim]` each.
    q: []const f32,
    k: []const f32,
    v: []const f32,
    /// `[relative_rows, heads * head_dim]` each.
    qr: []const f32,
    kr: []const f32,
    /// `2 * sequence - 1` offsets to relative rows.
    map: []align(1) const i32,
    /// `batch * sequence`, nonzero for a real token.
    mask: []align(1) const i32,
};

pub const query_tile = 128;

const Scratch = struct {
    q: []f32,
    k: []f32,
    v: []f32,
    qr: []f32,
    kr: []f32,
    c2p: []f32,
    p2c: []f32,
    scores: []f32,
    out: []f32,

    fn elements(shape: Shape) usize {
        const n = shape.sequence;
        const d = shape.head_dim;
        const r = shape.relative_rows;
        const t: usize = @min(query_tile, n);
        return t * d + 2 * n * d + 2 * r * d + t * r + r * n + t * n + t * d;
    }

    fn init(storage: []f32, shape: Shape) Scratch {
        const n = shape.sequence;
        const d = shape.head_dim;
        const r = shape.relative_rows;
        const t: usize = @min(query_tile, n);
        var cursor: usize = 0;
        const Take = struct {
            fn take(all: []f32, at: *usize, count: usize) []f32 {
                defer at.* += count;
                return all[at.*..][0..count];
            }
        };
        return .{
            .q = Take.take(storage, &cursor, t * d),
            .k = Take.take(storage, &cursor, n * d),
            .v = Take.take(storage, &cursor, n * d),
            .qr = Take.take(storage, &cursor, r * d),
            .kr = Take.take(storage, &cursor, r * d),
            .c2p = Take.take(storage, &cursor, t * r),
            .p2c = Take.take(storage, &cursor, r * n),
            .scores = Take.take(storage, &cursor, t * n),
            .out = Take.take(storage, &cursor, t * d),
        };
    }
};

fn validate(shape: Shape, input: Input) !void {
    if (shape.sequence == 0 or shape.heads == 0 or shape.head_dim == 0 or shape.relative_rows == 0) return error.InvalidAttentionShape;
    const hidden = try std.math.mul(usize, shape.heads, shape.head_dim);
    const tokens = try std.math.mul(usize, shape.batch, shape.sequence);
    const elements = try std.math.mul(usize, tokens, hidden);
    if (input.q.len != elements or input.k.len != elements or input.v.len != elements) return error.InvalidAttentionShape;
    const relative = try std.math.mul(usize, shape.relative_rows, hidden);
    if (input.qr.len != relative or input.kr.len != relative) return error.InvalidAttentionShape;
    if (input.map.len != 2 * shape.sequence - 1 or input.mask.len != tokens) return error.InvalidAttentionShape;
    for (input.map) |row| if (row < 0 or @as(usize, @intCast(row)) >= shape.relative_rows) return error.InvalidBoundaryRouting;
}

/// One head of one sequence, over the query rows `[first, last)`.
fn head(shape: Shape, input: Input, scratch: Scratch, output: []f32, batch: usize, head_index: usize, first: usize, last: usize) void {
    const n = shape.sequence;
    const d = shape.head_dim;
    const r = shape.relative_rows;
    const hidden = shape.heads * d;
    const offset = head_index * d;
    const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(d)) * 3.0);
    const mask = input.mask[batch * n ..][0..n];
    var all_keys = true;
    for (mask) |m| if (m == 0) {
        all_keys = false;
        break;
    };
    for (0..n) |j| {
        const at = (batch * n + j) * hidden + offset;
        @memcpy(scratch.k[j * d ..][0..d], input.k[at..][0..d]);
        @memcpy(scratch.v[j * d ..][0..d], input.v[at..][0..d]);
    }
    for (0..r) |row| {
        @memcpy(scratch.qr[row * d ..][0..d], input.qr[row * hidden + offset ..][0..d]);
        @memcpy(scratch.kr[row * d ..][0..d], input.kr[row * hidden + offset ..][0..d]);
    }
    // Position-to-content, transposed: p2c[r][j] = qr_r . k_j.
    native.sgemmTransBSync(r, n, d, scale, scratch.qr, scratch.k, 0, scratch.p2c);
    var start = first;
    while (start < last) {
        const t: usize = @min(query_tile, last - start);
        for (0..t) |i| @memcpy(scratch.q[i * d ..][0..d], input.q[(batch * n + start + i) * hidden + offset ..][0..d]);
        native.sgemmTransBSync(t, r, d, scale, scratch.q[0 .. t * d], scratch.kr, 0, scratch.c2p[0 .. t * r]);
        native.sgemmTransBSync(t, n, d, scale, scratch.q[0 .. t * d], scratch.k, 0, scratch.scores[0 .. t * n]);
        for (0..t) |i| {
            const query = start + i;
            const row = scratch.scores[i * n ..][0..n];
            const c2p = scratch.c2p[i * r ..][0..r];
            // map[query - j + n - 1] over j = 0..n is the map read backwards.
            const offsets = input.map[query..][0..n];
            for (row, 0..) |*value, j| {
                if (!all_keys and mask[j] == 0) {
                    value.* = -std.math.inf(f32);
                    continue;
                }
                const bucket: usize = @intCast(offsets[n - 1 - j]);
                value.* += c2p[bucket] + scratch.p2c[bucket * n + j];
            }
        }
        // The vectorized exponential of the materialized attention path.
        activations.softmax(scratch.scores[0 .. t * n], n);
        native.sgemmSync(t, d, n, 1, scratch.scores[0 .. t * n], scratch.v, 0, scratch.out[0 .. t * d]);
        for (0..t) |i| {
            const query = start + i;
            const target = output[(batch * n + query) * hidden + offset ..][0..d];
            if (mask[query] == 0) @memset(target, 0) else @memcpy(target, scratch.out[i * d ..][0..d]);
        }
        start += t;
    }
}

/// The attention output `[batch * sequence, heads * head_dim]`. Heads (and,
/// with fewer heads than workers, query ranges of a head) run on the native
/// pool's workers, each with its own scratch.
pub fn forward(allocator: std.mem.Allocator, io: ?std.Io, shape: Shape, input: Input) ![]f32 {
    try validate(shape, input);
    const hidden = shape.heads * shape.head_dim;
    const output = try allocator.alloc(f32, shape.batch * shape.sequence * hidden);
    errdefer allocator.free(output);
    const heads = shape.batch * shape.heads;
    const available: usize = if (io == null) 1 else @min(linalg.pool.max_workers, linalg.pool.cachedCpuCount());
    // Split heads into query ranges until every worker has two units.
    var chunks: usize = 1;
    while (heads * chunks < 2 * available and shape.sequence / (chunks * 2) >= query_tile) chunks *= 2;
    const units = heads * chunks;
    const workers = @max(1, @min(available, units));
    const per_worker = Scratch.elements(shape);
    const storage = try allocator.alloc(f32, per_worker * workers);
    defer allocator.free(storage);
    const Part = struct {
        shape: Shape,
        input: Input,
        scratch: Scratch,
        output: []f32,
        chunks: usize,
        first_unit: usize,
        last_unit: usize,
        fn run(raw: *anyopaque) void {
            const part: *const @This() = @ptrCast(@alignCast(raw));
            const n = part.shape.sequence;
            for (part.first_unit..part.last_unit) |unit| {
                const pair = unit / part.chunks;
                const chunk = unit % part.chunks;
                head(part.shape, part.input, part.scratch, part.output, pair / part.shape.heads, pair % part.shape.heads, n * chunk / part.chunks, n * (chunk + 1) / part.chunks);
            }
        }
    };
    var parts: [linalg.pool.max_workers]Part = undefined;
    var jobs: [linalg.pool.max_workers]linalg.pool.Job = undefined;
    for (0..workers) |w| {
        parts[w] = .{
            .shape = shape,
            .input = input,
            .scratch = Scratch.init(storage[w * per_worker ..][0..per_worker], shape),
            .output = output,
            .chunks = chunks,
            .first_unit = units * w / workers,
            .last_unit = units * (w + 1) / workers,
        };
        jobs[w] = .{ .fn_ptr = Part.run, .ctx = @ptrCast(&parts[w]) };
    }
    if (workers == 1) Part.run(@ptrCast(&parts[0])) else try linalg.pool.dispatchKernelJobs(io, jobs[0..workers]);
    for (output) |value| if (!std.math.isFinite(value)) return error.NonFiniteAttentionScore;
    return output;
}

test "compact relative attention matches the tiled attention over the expanded table" {
    try @import("../architectures/built.zig").skipUnless(.gliner);
    const a = std.testing.allocator;
    const deberta_tiled = @import("deberta_tiled_attention.zig");
    inline for (.{ .{ 1, 7, 2, 4, false }, .{ 2, 300, 3, 8, true } }) |case| {
        const shape = Shape{ .batch = case[0], .sequence = case[1], .heads = case[2], .head_dim = case[3], .relative_rows = 5 };
        const hidden = shape.heads * shape.head_dim;
        const tokens = shape.batch * shape.sequence;
        const q = try a.alloc(f32, tokens * hidden);
        defer a.free(q);
        const k = try a.alloc(f32, q.len);
        defer a.free(k);
        const v = try a.alloc(f32, q.len);
        defer a.free(v);
        for (q, k, v, 0..) |*x, *y, *z, i| {
            x.* = @sin(@as(f32, @floatFromInt(i % 31))) * 0.5;
            y.* = @cos(@as(f32, @floatFromInt(i % 29))) * 0.5;
            z.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 13)) - 6)) / 7;
        }
        var qr: [5 * 3 * 8]f32 = undefined;
        var kr: [5 * 3 * 8]f32 = undefined;
        for (qr[0 .. 5 * hidden], kr[0 .. 5 * hidden], 0..) |*x, *y, i| {
            x.* = @sin(@as(f32, @floatFromInt(i)) * 0.7) * 0.3;
            y.* = @cos(@as(f32, @floatFromInt(i)) * 0.3) * 0.3;
        }
        const offsets = 2 * shape.sequence - 1;
        const map = try a.alloc(i32, offsets);
        defer a.free(map);
        for (map, 0..) |*row, i| row.* = @intCast(@min(4, @abs(@as(i64, @intCast(i)) - @as(i64, @intCast(shape.sequence - 1))) % 5));
        const mask = try a.alloc(i32, tokens);
        defer a.free(mask);
        const mask64 = try a.alloc(i64, tokens);
        defer a.free(mask64);
        for (mask, mask64, 0..) |*m, *m64, i| {
            m.* = if (case[4] and i % shape.sequence == shape.sequence - 1) 0 else 1;
            m64.* = m.*;
        }
        const qr_full = try a.alloc(f32, offsets * hidden);
        defer a.free(qr_full);
        const kr_full = try a.alloc(f32, offsets * hidden);
        defer a.free(kr_full);
        for (map, 0..) |row, offset| {
            const source: usize = @intCast(row);
            @memcpy(qr_full[offset * hidden ..][0..hidden], qr[source * hidden ..][0..hidden]);
            @memcpy(kr_full[offset * hidden ..][0..hidden], kr[source * hidden ..][0..hidden]);
        }
        const want = try deberta_tiled.forward(a, .{ .batch = shape.batch, .sequence = shape.sequence, .heads = shape.heads, .head_dim = shape.head_dim }, .{ .q = q, .k = k, .v = v, .qr = qr_full, .kr = kr_full, .mask = mask64 }, .{});
        defer a.free(want);
        const got = try forward(a, std.testing.io, shape, .{ .q = q, .k = k, .v = v, .qr = qr[0 .. 5 * hidden], .kr = kr[0 .. 5 * hidden], .map = map, .mask = mask });
        defer a.free(got);
        for (want, got, 0..) |x, y, index| {
            // A padded query's row is zero here; the tiled form attends it.
            if (mask[index / hidden] == 0) {
                try std.testing.expectEqual(@as(f32, 0), y);
                continue;
            }
            try std.testing.expectApproxEqAbs(x, y, 1e-5);
        }
    }
}
