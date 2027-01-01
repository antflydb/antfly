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
const pool = @import("pool.zig");
const primitives = @import("primitives.zig");

const gemm = @import("bf16_gemm.zig");
pub const compiled = gemm.compiled;
pub const supported = gemm.supported;
const pair = gemm.pair;
const product = gemm.product;
const Packed = gemm.Packed;
const Four = @Vector(4, f32);
const width = 64;
const tile = 8;

fn packScores(comptime dim: usize, input: []const f32, sequence: usize, stride: usize, dest: []Packed) void {
    for (0..dest.len / dim) |t| {
        for (0..4) |r| {
            const i = @min(t * tile + r * 2, sequence - 1) * stride;
            const j = @min(t * tile + r * 2 + 1, sequence - 1) * stride;
            for (0..dim / 4) |g| {
                const col = g * 4;
                dest[t * dim + col + r] = pair(input[i + col ..][0..4].*, input[j + col ..][0..4].*);
            }
        }
    }
}

/// Packs one causal query tile whose rows sit at absolute positions
/// `tile_start..tile_start + tile`. Rows outside the live chunk
/// `[offset, offset + rows)` repeat its nearest live row; their scores are
/// computed and discarded, and no other row depends on them.
fn packQueryTile(comptime dim: usize, input: []const f32, offset: usize, rows: usize, tile_start: usize, stride: usize, dest: []Packed) void {
    for (0..4) |r| {
        const i = liveRow(tile_start + r * 2, offset, rows) * stride;
        const j = liveRow(tile_start + r * 2 + 1, offset, rows) * stride;
        for (0..dim / 4) |g| {
            const col = g * 4;
            dest[col + r] = pair(input[i + col ..][0..4].*, input[j + col ..][0..4].*);
        }
    }
}

fn liveRow(position: usize, offset: usize, rows: usize) usize {
    return @min(position -| offset, rows - 1);
}

fn packValues(comptime dim: usize, v: []const f32, sequence: usize, stride: usize, padded: usize, vp: []Packed) void {
    // P times V uses feature pairs as the output columns and tokens as depth.
    for (0..padded / 4) |g| {
        const base = g * 4;
        for (0..dim / 2) |c| {
            var x: Four = undefined;
            var y: Four = undefined;
            inline for (0..4) |r| {
                const at = @min(base + r, sequence - 1) * stride + 2 * c;
                x[r] = v[at];
                y[r] = v[at + 1];
            }
            vp[(c / 4) * padded + base + c % 4] = pair(x, y);
        }
    }
}

const Work = struct {
    io: ?std.Io,
    q: []const f32,
    k: []const Packed,
    v: []const Packed,
    output: []f32,
    scores: []f32,
    probs: []Packed,
    sequence: usize,
    /// Causal only: the live query rows are absolute positions
    /// `query_offset..query_offset + queries`; `sequence` keys start at 0.
    query_offset: usize = 0,
    queries: usize = 0,
    padded: usize,
    stride: usize,
    next: *std.atomic.Value(usize),
    failure: ?anyerror = null,

    fn unmasked64(raw: *anyopaque) void {
        run(raw, 64, false, .bf16);
    }

    fn unmaskedInt8Scores64(raw: *anyopaque) void {
        run(raw, 64, false, .symmetric_i8);
    }

    fn causal256(raw: *anyopaque) void {
        run(raw, 256, true, .bf16);
    }

    fn run(raw: *anyopaque, comptime dim: usize, comptime causal: bool, comptime operands: gemm.Operands) void {
        const w: *Work = @ptrCast(@alignCast(raw));
        // Group.async may run a submitted job inline when another request or
        // runtime task occupies a worker. Claim short ranges so the other
        // workers can finish the head while that submission is running.
        // Causal query tiles sit at absolute positions (multiples of the
        // tile), so a row has one tile, one key extent and one softmax length
        // whichever chunk of the prompt computes it.
        const first_tile = if (causal) w.query_offset / tile else 0;
        const tiles = if (causal) (w.query_offset + w.queries - 1) / tile + 1 - first_tile else w.padded / tile;
        const chunk = 4;
        while (true) {
            const first = w.next.fetchAdd(chunk, .monotonic);
            if (first >= tiles) return;
            if (w.io) |io| io.checkCancel() catch |err| {
                w.failure = err;
                return;
            };
            for (first..@min(first + chunk, tiles)) |index| {
                const t = if (causal) first_tile + tiles - 1 - index else index;
                const keys = if (causal) (t + 1) * tile else w.padded;
                // Each query tile is consumed once. Pack it on the worker that
                // computes its scores, keeping K and V shared across tiles.
                const panel = comptime gemm.panelSize(operands, dim);
                var query: [panel]Packed = undefined;
                if (causal) {
                    packQueryTile(dim, w.q, w.query_offset, w.queries, t * tile, w.stride, &query);
                } else {
                    const source = w.q[t * tile * w.stride ..];
                    const rows = @min(tile, w.sequence - t * tile);
                    if (operands == .symmetric_i8) {
                        gemm.packInt8(source, rows, dim, w.stride, &query) catch |err| {
                            w.failure = err;
                            return;
                        };
                    } else packScores(dim, source, rows, w.stride, &query);
                }
                for (0..keys / tile) |k_tile| {
                    gemm.tileProduct(operands, 1.0 / @sqrt(@as(f32, dim)), &query, w.k[k_tile * panel ..], dim, w.scores[k_tile * tile ..], w.padded, null);
                }
                var inv: [tile]Four = undefined;
                for (0..tile) |r| {
                    const row = w.scores[r * w.padded ..][0..w.padded];
                    const valid = if (causal) @min(t * tile + r + 1, w.sequence) else w.sequence;
                    inv[r] = @splat(primitives.softmaxRowWeights(row[0..valid]));
                    @memset(row[valid..keys], 0);
                }
                for (0..keys / 4) |g| {
                    inline for (0..4) |r| {
                        const x = r * 2 * w.padded + g * 4;
                        w.probs[g * 4 + r] = pair(@as(Four, w.scores[x..][0..4].*) * inv[2 * r], @as(Four, w.scores[x + w.padded ..][0..4].*) * inv[2 * r + 1]);
                    }
                }
                var result: [tile * dim]f32 = undefined;
                for (0..dim / tile) |c| product(1, w.probs, w.v[c * w.padded ..], keys, result[c * tile ..], dim);
                if (causal) {
                    const begin = @max(t * tile, w.query_offset);
                    const end = @min(t * tile + tile, w.query_offset + w.queries);
                    for (begin..end) |position| {
                        @memcpy(w.output[(position - w.query_offset) * w.stride ..][0..dim], result[(position - t * tile) * dim ..][0..dim]);
                    }
                } else for (0..@min(tile, w.sequence - t * tile)) |r| {
                    @memcpy(w.output[(t * tile + r) * w.stride ..][0..dim], result[r * dim ..][0..dim]);
                }
            }
        }
    }
};

/// Unmasked token-major [sequence, heads * 64]. Q, K, V and normalized
/// probabilities round to BF16. Scores, softmax and output accumulate in F32.
pub fn unmasked(a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, sequence: usize, heads: usize) ![]f32 {
    return unmaskedWithScores(.bf16, a, io, q, k, v, sequence, heads);
}

pub fn unmaskedWithScores(comptime operands: gemm.Operands, a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, sequence: usize, heads: usize) ![]f32 {
    if (comptime !compiled) return error.UnsupportedCpu;
    if (!supported() or (operands == .symmetric_i8 and !gemm.supportsInt8())) return error.UnsupportedCpu;
    if (sequence == 0 or heads == 0) return error.InvalidAttentionShape;
    const stride = try std.math.mul(usize, heads, width);
    const count = try std.math.mul(usize, sequence, stride);
    if (q.len != count or k.len != count or v.len != count) return error.InvalidAttentionShape;
    const output = try a.alloc(f32, count);
    errdefer a.free(output);
    try compute(width, false, operands, a, io, q, k, v, sequence, 0, heads, heads, output);
    return output;
}

/// Full-prefix causal attention with four width-256 query heads per KV head.
/// K/V panels are shared within each group. Future keys never enter softmax.
/// The caller supplies an output buffer disjoint from the three inputs.
pub fn causalGrouped256(a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, sequence: usize, heads: usize, kv_heads: usize, output: []f32) !void {
    return causalGrouped256Rows(a, io, q, k, v, 0, sequence, heads, kv_heads, output);
}

/// The last `queries` rows of a causal prefix: q and output hold the rows at
/// positions `query_offset..query_offset + queries`, k and v every key from
/// position 0 through the last query. Query tiles sit at absolute positions,
/// so each row gets the bits of `causalGrouped256` over the whole prefix,
/// whichever chunk computes it.
pub fn causalGrouped256Rows(a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, query_offset: usize, queries: usize, heads: usize, kv_heads: usize, output: []f32) !void {
    if (comptime !compiled) return error.UnsupportedCpu;
    if (!supported()) return error.UnsupportedCpu;
    if (queries == 0 or kv_heads == 0 or heads != try std.math.mul(usize, kv_heads, 4)) return error.InvalidAttentionShape;
    const sequence = try std.math.add(usize, query_offset, queries);
    const rows = try std.math.mul(usize, queries, 256);
    const values = try std.math.mul(usize, sequence, 256);
    if (q.len != try std.math.mul(usize, rows, heads) or k.len != try std.math.mul(usize, values, kv_heads) or v.len != k.len or output.len != q.len) return error.InvalidAttentionShape;
    try compute(256, true, .bf16, a, io, q, k, v, sequence, query_offset, heads, kv_heads, output);
}

fn workerCount(tiles: usize, parallel: bool) usize {
    return if (parallel) @min(tiles, pool.cachedCpuCount(), pool.max_workers) else 1;
}

pub fn scratchBytes(comptime dim: usize, sequence: usize, parallel: bool) !usize {
    const tiles = try std.math.divCeil(usize, sequence, tile);
    const per_tile = 2 * dim * @sizeOf(Packed) + workerCount(tiles, parallel) * tile * (tile * @sizeOf(f32) + @sizeOf(Packed));
    return std.math.mul(usize, tiles, per_tile);
}

fn compute(comptime dim: usize, comptime causal: bool, comptime operands: gemm.Operands, a: std.mem.Allocator, io: ?std.Io, q: []const f32, k: []const f32, v: []const f32, sequence: usize, query_offset: usize, heads: usize, kv_heads: usize, output: []f32) !void {
    const stride = heads * dim;
    const kv_stride = kv_heads * dim;
    const group = heads / kv_heads;
    const padded = std.mem.alignForward(usize, sequence, tile);
    const tiles = padded / tile;
    const query_tiles = tiles - query_offset / tile;
    const workers = workerCount(query_tiles, io != null);
    const packed_len = tiles * dim;
    const panels = try a.alloc(Packed, try std.math.mul(usize, packed_len, 2));
    defer a.free(panels);
    const kp = panels[0..packed_len];
    const vp = panels[packed_len..];
    const lane_values = try std.math.mul(usize, workers, padded);
    const scores = try a.alloc(f32, try std.math.mul(usize, lane_values, tile));
    defer a.free(scores);
    const probs = try a.alloc(Packed, lane_values);
    defer a.free(probs);
    for (0..heads) |h| {
        if (io) |runtime| try runtime.checkCancel();
        const start = h * dim;
        if (operands == .symmetric_i8) {
            const panel = gemm.panelSize(operands, dim);
            for (0..tiles) |t| {
                const rows = @min(tile, sequence - t * tile);
                const offset = start + t * tile * stride;
                try gemm.packInt8(k[offset..], rows, dim, stride, kp[t * panel ..]);
            }
        }
        if (h % group == 0) {
            const kv_start = h / group * dim;
            if (operands == .bf16) packScores(dim, k[kv_start..], sequence, kv_stride, kp);
            packValues(dim, v[kv_start..], sequence, kv_stride, padded, vp);
        }
        var next = std.atomic.Value(usize).init(0);
        var contexts: [pool.max_workers]Work = undefined;
        var jobs: [pool.max_workers]pool.Job = undefined;
        for (0..workers) |i| {
            contexts[i] = .{
                .io = io,
                .q = q[start..],
                .k = kp,
                .v = vp,
                .output = output[start..],
                .scores = scores[i * padded * tile ..][0 .. padded * tile],
                .probs = probs[i * padded ..][0..padded],
                .sequence = sequence,
                .query_offset = query_offset,
                .queries = sequence - query_offset,
                .padded = padded,
                .stride = stride,
                .next = &next,
            };
            jobs[i] = .{ .ctx = &contexts[i], .fn_ptr = if (causal) Work.causal256 else if (operands == .symmetric_i8) Work.unmaskedInt8Scores64 else Work.unmasked64 };
        }
        if (workers == 1) jobs[0].fn_ptr(jobs[0].ctx) else try pool.dispatchJobsIo(io.?, jobs[0..workers]);
        for (contexts[0..workers]) |ctx| if (ctx.failure) |err| return err;
    }
}

test "int8 attention propagates an unrepresentable query from a worker tile" {
    if (!supported() or !gemm.supportsInt8()) return error.SkipZigTest;
    const n = 65;
    var q: [n * width]f32 = @splat(0);
    const kv: [n * width]f32 = @splat(0);
    q[q.len - 1] = std.math.inf(f32);
    try std.testing.expectError(error.UnrepresentableInt8Scale, unmaskedWithScores(.symmetric_i8, std.testing.allocator, std.testing.io, &q, &kv, &kv, n, 1));
}

test "BF16 unmasked attention validates host and shape before allocation" {
    const a = std.testing.failing_allocator;
    if (!supported()) {
        try std.testing.expectError(error.UnsupportedCpu, unmasked(a, null, &.{}, &.{}, &.{}, 1, 1));
        return;
    }
    try std.testing.expectError(error.InvalidAttentionShape, unmasked(a, null, &.{}, &.{}, &.{}, 0, 1));
    try std.testing.expectError(error.InvalidAttentionShape, unmasked(a, null, &.{}, &.{}, &.{}, 1, 0));
    try std.testing.expectError(error.InvalidAttentionShape, unmasked(a, null, &.{}, &.{}, &.{}, 1, 1));
}

test "BF16 unmasked attention matches rounded scalar operands through head and tile tails" {
    if (comptime !compiled) return error.SkipZigTest;
    if (!supported()) return error.SkipZigTest;
    const round = @import("antfly_tile").fexpr.roundBf16Value;
    const a = std.testing.allocator;
    const heads = 2;
    const stride = heads * width;
    var rng = std.Random.DefaultPrng.init(306);
    for ([_]usize{ 1, 7, 8, 17, 513 }) |sequence| {
        const input = try a.alloc(f32, 3 * sequence * stride);
        defer a.free(input);
        for (input) |*value| value.* = rng.random().float(f32) * 2 - 1;
        const q = input[0 .. sequence * stride];
        const k = input[q.len..][0..q.len];
        const v = input[2 * q.len ..];
        inline for (.{ gemm.Operands.bf16, gemm.Operands.symmetric_i8 }) |operands| {
            if (operands == .bf16 or gemm.supportsInt8()) {
                const result = try unmaskedWithScores(operands, a, std.testing.io, q, k, v, sequence, heads);
                defer a.free(result);
                const serial = try unmaskedWithScores(operands, a, null, q, k, v, sequence, heads);
                defer a.free(serial);
                try std.testing.expectEqualSlices(f32, serial, result);

                const scores = try a.alloc(f64, sequence);
                defer a.free(scores);
                // Include the last partial panel on a long stream; check all short rows.
                for (0..sequence) |r| {
                    if (sequence > 32 and r != 0 and r != sequence / 2 and r != sequence - 1) continue;
                    for (0..heads) |h| {
                        const query = (r * heads + h) * width;
                        var maximum: f64 = -std.math.inf(f64);
                        for (scores, 0..) |*score, i| {
                            var dot: f64 = 0;
                            const qr = q[query..][0..width];
                            const kr = k[(i * heads + h) * width ..][0..width];
                            if (operands == .bf16) {
                                for (qr, kr) |x, y| dot += @as(f64, round(x)) * round(y);
                            } else {
                                var max_q: f64 = 0;
                                var max_k: f64 = 0;
                                for (qr, kr) |x, y| {
                                    max_q = @max(max_q, @abs(x));
                                    max_k = @max(max_k, @abs(y));
                                }
                                if (max_q != 0 and max_k != 0) {
                                    for (qr, kr) |x, y| dot += @round(@as(f64, x) * 127 / max_q) * @round(@as(f64, y) * 127 / max_k);
                                    dot *= max_q * max_k / (127 * 127);
                                }
                            }
                            score.* = dot / 8;
                            maximum = @max(maximum, score.*);
                        }
                        var sum: f64 = 0;
                        for (scores) |*score| {
                            score.* = @exp(score.* - maximum);
                            sum += score.*;
                        }
                        for (0..width) |c| {
                            var expected: f64 = 0;
                            for (scores, 0..) |score, i| expected += @as(f64, round(@floatCast(score / sum))) * round(v[(i * heads + h) * width + c]);
                            try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected)), result[query + c], 0.0001);
                        }
                    }
                }
            }
        }
    }
}

test "BF16 causal grouped attention respects head groups, row prefixes and scratch size" {
    if (comptime !compiled) return error.SkipZigTest;
    if (!supported()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const round = @import("antfly_tile").fexpr.roundBf16Value;
    const heads = 8;
    const kv_heads = 2;
    const dim = 256;
    const n = 19;
    var rng = std.Random.DefaultPrng.init(7124);
    const q = try a.alloc(f32, n * heads * dim);
    defer a.free(q);
    const k = try a.alloc(f32, n * kv_heads * dim);
    defer a.free(k);
    const v = try a.alloc(f32, k.len);
    defer a.free(v);
    for ([_][]f32{ q, k, v }) |input| for (input) |*x| {
        x.* = rng.random().float(f32) * 2 - 1;
    };
    const out = try a.alloc(f32, q.len);
    defer a.free(out);
    const serial = try a.alloc(f32, q.len);
    defer a.free(serial);
    try causalGrouped256(a, null, q, k, v, n, heads, kv_heads, serial);
    const bytes = try a.alignedAlloc(u8, .@"64", try scratchBytes(256, n, true));
    defer a.free(bytes);
    var scratch = std.heap.FixedBufferAllocator.init(bytes);
    try causalGrouped256(scratch.allocator(), std.testing.io, q, k, v, n, heads, kv_heads, out);
    try std.testing.expectEqualSlices(f32, serial, out);
    for (0..n) |row| for (0..heads) |h| {
        const query = (row * heads + h) * dim;
        const kv_head = h / 4;
        var scores: [n]f64 = undefined;
        var maximum: f64 = -std.math.inf(f64);
        for (scores[0 .. row + 1], 0..) |*score, i| {
            var dot: f64 = 0;
            for (0..dim) |c| dot += @as(f64, round(q[query + c])) * round(k[(i * kv_heads + kv_head) * dim + c]);
            score.* = dot / 16;
            maximum = @max(maximum, score.*);
        }
        var sum: f64 = 0;
        for (scores[0 .. row + 1]) |*score| {
            score.* = @exp(score.* - maximum);
            sum += score.*;
        }
        for (0..dim) |c| {
            var expected: f64 = 0;
            for (scores[0 .. row + 1], 0..) |score, i| expected += @as(f64, round(@floatCast(score / sum))) * round(v[(i * kv_heads + kv_head) * dim + c]);
            try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected)), out[query + c], 1e-4);
        }
    };
    try std.testing.expectError(error.InvalidAttentionShape, causalGrouped256(a, null, q, k, v, n, 4, kv_heads, out));
    try std.testing.expectError(error.InvalidAttentionShape, causalGrouped256(a, null, q[1..], k, v, n, heads, kv_heads, out));
}

test "BF16 causal grouped attention gives a row the same bits whichever chunk computes it" {
    if (comptime !compiled) return error.SkipZigTest;
    if (!supported()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const heads = 8;
    const kv_heads = 2;
    const dim = 256;
    const n = 75;
    const row_width = heads * dim;
    var rng = std.Random.DefaultPrng.init(0xb16);
    const q = try a.alloc(f32, n * row_width);
    defer a.free(q);
    const k = try a.alloc(f32, n * kv_heads * dim);
    defer a.free(k);
    const v = try a.alloc(f32, k.len);
    defer a.free(v);
    for ([_][]f32{ q, k, v }) |input| for (input) |*x| {
        x.* = rng.random().float(f32) * 2 - 1;
    };
    const whole = try a.alloc(f32, q.len);
    defer a.free(whole);
    try causalGrouped256(a, std.testing.io, q, k, v, n, heads, kv_heads, whole);
    const chunked = try a.alloc(f32, q.len);
    defer a.free(chunked);
    // Cuts off the tile grid, two-row chunks and a lone last tile included.
    const splits = [_][]const usize{ &.{ 2, 7, 9, 57 }, &.{ 24, 2, 49 }, &.{ 64, 11 }, &.{ 3, 5, 8, 16, 41, 2 } };
    for (splits) |sizes| {
        @memset(chunked, std.math.nan(f32));
        var start: usize = 0;
        for (sizes, 0..) |rows, index| {
            const end = start + rows;
            const io: ?std.Io = if (index % 2 == 0) std.testing.io else null;
            try causalGrouped256Rows(a, io, q[start * row_width .. end * row_width], k[0 .. end * kv_heads * dim], v[0 .. end * kv_heads * dim], start, rows, heads, kv_heads, chunked[start * row_width .. end * row_width]);
            start = end;
        }
        try std.testing.expectEqual(@as(usize, n), start);
        try std.testing.expectEqualSlices(f32, whole, chunked);
    }
    try std.testing.expectError(error.InvalidAttentionShape, causalGrouped256Rows(a, null, q[0..row_width], k, v, 3, 1, heads, kv_heads, chunked[0..row_width]));
}
