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

//! Standalone cosine routing experiment. No reader, publication or on-disk
//! changes. Check every refined prefix against the float32 reference.
const std = @import("std");
const vec = @import("vector.zig");
const codec = @import("rabitq_ex.zig");
const alloc = std.heap.smp_allocator;
const d = 768;
const Vector = [d]f32;
const limit = 2048;
const group = 64;
const trials = 48;

fn now() i128 {
    return std.Io.Clock.awake.now(std.testing.io).nanoseconds;
}

fn generate(rng: std.Random, center: ?*const Vector, noise: f32) Vector {
    var v: Vector = undefined;
    for (&v, 0..) |*x, i| x.* = rng.floatNorm(f32) * noise + if (center) |c| c[i] else 0;
    _ = vec.normalize(&v);
    return v;
}

const Score = struct {
    id: usize,
    distance: f32,
    fn less(_: void, a: Score, b: Score) bool {
        return a.distance < b.distance or (a.distance == b.distance and a.id < b.id);
    }
};

// Retain the same bounded frontier and posting-ID tie break for every method.
const Heap = struct {
    buf: []Score,
    n: usize = 0,

    fn offer(self: *Heap, item: Score) void {
        if (self.n < self.buf.len) {
            var i = self.n;
            self.n += 1;
            while (i > 0) {
                const parent = (i - 1) / 2;
                if (!Score.less({}, self.buf[parent], item)) break;
                self.buf[i] = self.buf[parent];
                i = parent;
            }
            self.buf[i] = item;
        } else if (Score.less({}, item, self.buf[0])) {
            var i: usize = 0;
            while (2 * i + 1 < self.n) {
                var child = 2 * i + 1;
                if (child + 1 < self.n and Score.less({}, self.buf[child], self.buf[child + 1])) child += 1;
                if (!Score.less({}, item, self.buf[child])) break;
                self.buf[i] = self.buf[child];
                i = child;
            }
            self.buf[i] = item;
        }
    }

    fn sorted(self: Heap) []Score {
        const items = self.buf[0..self.n];
        std.mem.sort(Score, items, {}, Score.less);
        return items;
    }
};

const Code = struct {
    data: [d]i8,
    scale: f32,
    residual: f32,

    fn encode(row: *const Vector, norm: f32) !Code {
        if (!std.math.isFinite(norm) or norm < 0.5 or norm > 2) return error.InvalidNorm;
        var peak: f32 = 0;
        for (row) |x| peak = @max(peak, @abs(x));
        var c: Code = .{ .data = undefined, .scale = peak / (127 * norm), .residual = 0 };
        var sq: f64 = 0;
        for (row, &c.data) |x, *p| {
            p.* = @intFromFloat(@round(x / peak * 127));
            const delta = @as(f64, x) / norm - @as(f64, @floatFromInt(p.*)) * c.scale;
            sq += delta * delta;
        }
        c.residual = @floatCast(@sqrt(sq) + 1e-7);
        return c;
    }

    fn distance(self: *const Code, q: *const Code) f32 {
        // The full sum fits in i32 even for 768 identical maximum codes.
        const Lane = @Vector(16, i32);
        var acc: Lane = @splat(0);
        var j: usize = 0;
        while (j < d) : (j += 16) {
            const x: @Vector(16, i8) = self.data[j..][0..16].*;
            const y: @Vector(16, i8) = q.data[j..][0..16].*;
            acc += @as(Lane, @intCast(x)) * @as(Lane, @intCast(y));
        }
        return 1 - @as(f32, @floatFromInt(@reduce(.Add, acc))) * self.scale * q.scale;
    }

    // Cauchy-Schwarz on both residuals of unit vectors plus their cross
    // term. Include slack for the reference f32 dot and norm reductions.
    // This diagnostic validates the envelope exhaustively on its inputs.
    fn radius(self: *const Code, q: *const Code) f32 {
        return self.residual + q.residual + self.residual * q.residual + 0.00025;
    }
};

fn cosine(x: *const Vector, xn: f32, q: *const Vector, qn: f32) f32 {
    return 1 - vec.dot(x, q) / (xn * qn);
}

const Mode = enum { float, int8, refined, two_level };
const Directory = struct {
    centers: []Vector,
    norms: []f32,
    codes: []Code,
    leaders: []Vector,
    estimates: []f32,
    groups: []Score,

    fn init(a: std.mem.Allocator, rng: std.Random, leaves: usize) !Directory {
        const self: Directory = .{
            .centers = try a.alloc(Vector, leaves),
            .norms = try a.alloc(f32, leaves),
            .codes = try a.alloc(Code, leaves),
            .leaders = try a.alloc(Vector, leaves / group),
            .estimates = try a.alloc(f32, leaves),
            .groups = try a.alloc(Score, leaves / group),
        };
        for (self.leaders) |*leader| leader.* = generate(rng, null, 1);
        for (self.centers, self.norms, 0..) |*v, *norm, i| {
            v.* = generate(rng, &self.leaders[i / group], 0.065);
            norm.* = vec.norm(v);
        }
        const start = now();
        for (self.centers, self.norms, self.codes) |*v, n, *c| c.* = try Code.encode(v, n);
        std.debug.print("centroid_dir leaves={} dims={} float_bytes={} extra_code_bytes={} encode_us={}\n", .{ leaves, d, leaves * (@sizeOf(Vector) + 4), leaves * @sizeOf(Code), @divTrunc(now() - start, 1000) });
        return self;
    }

    fn route(self: Directory, query: *const Vector, mode: Mode, out: []Score) !usize {
        var top: Heap = .{ .buf = out };
        const norm = vec.norm(query);
        if (mode == .float) {
            for (self.centers, self.norms, 0..) |*v, n, i| top.offer(.{ .id = i, .distance = cosine(v, n, query, norm) });
            _ = top.sorted();
            return self.centers.len;
        }
        const q = try Code.encode(query, norm);
        const coarse = mode == .two_level;
        // This coarse cap is deliberately approximate. Only the flat refined
        // mode must recover the original top-k. Keep each group contiguous.
        const blocks = if (coarse) @max(out.len / group, self.groups.len / 4) else self.groups.len;
        if (coarse) {
            for (self.leaders, self.groups, 0..) |*leader, *score, i| score.* = .{ .id = i, .distance = 1 - vec.dot(leader, query) / norm };
            std.mem.sort(Score, self.groups, {}, Score.less);
        }
        for (0..blocks) |b| {
            const first = (if (coarse) self.groups[b].id else b) * group;
            for (first..first + group) |i| {
                const code = &self.codes[i];
                const est = code.distance(&q);
                if (mode != .int8) self.estimates[i] = est;
                top.offer(.{ .id = i, .distance = if (mode == .int8) est else est + code.radius(&q) });
            }
        }
        if (mode == .int8) {
            _ = top.sorted();
            return 0;
        }
        // At least k candidates have exact distance <= the kth upper
        // endpoint. A strict lower-endpoint test preserves ties.
        const threshold = top.buf[0].distance;
        top.n = 0;
        var refined: usize = 0;
        for (0..blocks) |b| {
            const first = (if (coarse) self.groups[b].id else b) * group;
            for (first..first + group) |i| {
                const bound = if (top.n == out.len) @min(threshold, top.buf[0].distance) else threshold;
                if (self.estimates[i] - self.codes[i].radius(&q) > bound) continue;
                top.offer(.{ .id = i, .distance = cosine(&self.centers[i], self.norms[i], query, norm) });
                refined += 1;
            }
        }
        if (top.n != out.len) return error.IncompleteFrontier;
        _ = top.sorted();
        return refined;
    }
};

const Timing = struct {
    ns: [trials]i128 = @splat(0),
    fn p95(self: Timing) i128 {
        var times = self.ns;
        std.mem.sort(i128, &times, {}, std.sort.asc(i128));
        return @divTrunc(times[(trials * 95 + 99) / 100 - 1], 1000);
    }
};

test "centroid routing geometry and tied cutoff" {
    var rng = std.Random.DefaultPrng.init(817);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const dir = try Directory.init(arena.allocator(), rng.random(), 128);
    @memset(dir.centers, dir.centers[0]);
    @memset(dir.norms, dir.norms[0]);
    @memset(dir.codes, dir.codes[0]);
    var out: [64]Score = undefined;
    _ = try dir.route(&dir.centers[0], .refined, &out);
    for (out, 0..) |s, i| try std.testing.expectEqual(i, s.id);
    const zero: Vector = @splat(0);
    try std.testing.expectError(error.InvalidNorm, Code.encode(&zero, 0));
}

test "centroid routing on a large flat directory" {
    var rng = std.Random.DefaultPrng.init(6909);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const leaves = 40_000;
    const dir = try Directory.init(a, rng.random(), leaves);
    const modes = std.enums.values(Mode);
    var timing: [modes.len]Timing = @splat(.{});
    var exact: [modes.len]usize = @splat(0);
    var overlap: [modes.len]usize = @splat(0);
    const results = try a.alloc([limit]Score, modes.len);
    const selected = try a.alloc(bool, leaves);
    for (0..trials) |t| {
        const query = generate(rng.random(), if (t % 2 == 0) &dir.leaders[t] else null, 0.09);
        for (0..modes.len) |turn| {
            const i = (turn + t) % modes.len;
            const start = now();
            exact[i] += try dir.route(&query, modes[i], &results[i]);
            timing[i].ns[t] = now() - start;
        }
        const q = try Code.encode(&query, vec.norm(&query));
        const qn = vec.norm(&query);
        for (dir.codes, dir.centers, dir.norms) |*code, *v, n| {
            const err = @abs(code.distance(&q) - cosine(v, n, &query, qn));
            try std.testing.expect(err <= code.radius(&q));
        }
        @memset(selected, false);
        for (results[0]) |s| selected[s.id] = true;
        for (results, 0..) |*items, i| {
            for (items) |s| overlap[i] += @intFromBool(selected[s.id]);
            if (modes[i] == .refined) try std.testing.expectEqualSlices(Score, &results[0], items);
        }
    }
    for (modes, 0..) |mode, i| std.debug.print("centroid_route mode={s} queries={} k={} p95_us={} rescored={} overlap={} total={}\n", .{ @tagName(mode), trials, limit, timing[i].p95(), exact[i], overlap[i], limit * trials });
}

const fanout = 16;
const leaves_small = 4096;
const k = 100;
const Packed = [d / 2 + 16]u8;
const short = 154;
const Scope = enum { scattered, clustered };
const budgets = [_]usize{ 256, 512, 1024, 2048 };
const Work = struct {
    timing: Timing = .{},
    probes: usize = 0,
    fetched: usize = 0,
    eligible: usize = 0,
    rescored: usize = 0,
    hits20: usize = 0,
    hits100: usize = 0,
    changed: usize = 0,
    changed_full: usize = 0,
};

const Spread = enum { tight, diffuse };

const Corpus = struct {
    dense: []Vector,
    rows: []Packed,
    c: codec.Codec,

    fn init(a: std.mem.Allocator, rng: std.Random, dir: Directory, spread: Spread) !Corpus {
        const data: Corpus = .{
            .dense = try a.alloc(Vector, leaves_small * fanout),
            .rows = try a.alloc(Packed, leaves_small * fanout),
            .c = try codec.Codec.init(d, 4, .cosine),
        };
        try std.testing.expectEqual(@sizeOf(Packed), data.c.rowBytes());
        var temp: [16384]u8 = undefined;
        for (data.dense, data.rows, 0..) |*v, *row, i| {
            var fba = std.heap.FixedBufferAllocator.init(&temp);
            const origin = &dir.centers[i / fanout];
            v.* = generate(rng, origin, if (spread == .tight) 0.035 else 0.09);
            try data.c.encodeAlloc(fba.allocator(), origin, v, row);
        }
        return data;
    }

    fn distance(self: Corpus, q: *const Vector, id: usize) f32 {
        return cosine(&self.dense[id], vec.norm(&self.dense[id]), q, vec.norm(q));
    }

    fn oracle(self: Corpus, q: *const Vector, masks: []const u16) [k]Score {
        var result: [k]Score = undefined;
        var top: Heap = .{ .buf = &result };
        for (masks, 0..) |mask, i| {
            var bits = mask;
            while (bits != 0) : (bits &= bits - 1) {
                const id = i * fanout + @ctz(bits);
                top.offer(.{ .id = id, .distance = self.distance(q, id) });
            }
        }
        _ = top.sorted();
        return result;
    }

    // One already validated eligibility mask per leaf. Keep the original
    // prefix when skipping empty lists. Refilling the prefix after removing
    // empties is a distinct ANN policy with its own recall measurement.
    fn search(self: Corpus, dir: Directory, q: *const Vector, masks: []const u16, frontier: []const Score, stop: Stop, work: *Work) ![k]Score {
        var scratch: [short]Score = undefined;
        var top: Heap = .{ .buf = &scratch };
        var previous: ?[k]Score = null;
        var seen: std.StaticBitSet(leaves_small) = .empty;
        var temp: [16384]u8 = undefined;
        for (frontier, 1..) |s, n| {
            work.probes += 1;
            var bits = masks[s.id];
            if (bits != 0) {
                work.fetched += 1;
                var fba = std.heap.FixedBufferAllocator.init(&temp);
                const a = fba.allocator();
                var prepared = try self.c.prepare(a, &dir.centers[s.id], q);
                defer prepared.deinit(a);
                while (bits != 0) : (bits &= bits - 1) {
                    const id = s.id * fanout + @ctz(bits);
                    top.offer(.{ .id = id, .distance = self.c.estimate(&prepared, &self.rows[id]).distance });
                    work.eligible += 1;
                }
            }
            const end = n == frontier.len;
            if (!end and (stop == .fixed or n < budgets[0] or !std.math.isPowerOfTwo(n))) continue;
            if (top.n < k) continue;
            if (!end and stop == .shortlist) {
                // Score order is fixed per document. A surviving ID from
                // an earlier leaf must already have been in the old heap.
                // Stability is a heuristic, never an exclusion certificate.
                var added: usize = 0;
                for (top.buf[0..top.n]) |item| added += @intFromBool(!seen.isSet(item.id / fanout));
                if (added > 2 or top.n != short) {
                    for (frontier[0..n]) |visited| seen.set(visited.id);
                    continue;
                }
            }
            // Rerank without disturbing the approximate heap for the next
            // doubling. Include repeated refinement in adaptive cost.
            var result: [k]Score = undefined;
            var best: Heap = .{ .buf = &result };
            for (top.buf[0..top.n]) |item| best.offer(.{ .id = item.id, .distance = self.distance(q, item.id) });
            work.rescored += top.n;
            _ = best.sorted();
            if (end or stop == .shortlist) return result;
            if (previous) |prior| {
                if (common(&prior, &result) >= 98) return result;
            }
            previous = result;
        }
        return error.TooFewHits;
    }
};

fn common(a: []const Score, b: []const Score) usize {
    var n: usize = 0;
    for (a) |x| for (b) |y| {
        if (x.id == y.id) {
            n += 1;
            break;
        }
    };
    return n;
}

fn eligibleFrontier(dir: Directory, q: *const Vector, masks: []const u16, out: []Score) []Score {
    const norm = vec.norm(q);
    var top: Heap = .{ .buf = out };
    for (dir.centers, dir.norms, masks, 0..) |*v, n, mask, i| {
        if (mask != 0) top.offer(.{ .id = i, .distance = cosine(v, n, q, norm) });
    }
    return top.sorted();
}

const Stop = enum { fixed, exact_overlap, shortlist };
const Plan = enum { float, int8, refined, two_level, eligible, adaptive, int8_adaptive, int8_shortlist };

test "centroid routing budget and four bit recall" {
    for (std.enums.values(Spread)) |spread| try sweep(spread);
}

fn sweep(spread: Spread) !void {
    // Reset the seed so both spreads use the same centers, directions,
    // queries and filters. Only within-leaf dispersion differs.
    var rng = std.Random.DefaultPrng.init(37074);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const dir = try Directory.init(a, rng.random(), leaves_small);
    const corpus = try Corpus.init(a, rng.random(), dir, spread);
    const plans = std.enums.values(Plan);
    const scopes = std.enums.values(Scope);
    const scratch = try a.alloc(Score, limit);
    const refs = try a.alloc([k]Score, budgets.len);
    var questions: [trials]Vector = undefined;
    for (&questions, 0..) |*q, t| q.* = generate(rng.random(), if (t % 2 == 0) &dir.leaders[t] else null, 0.09);
    for (scopes) |scope| {
        var stats: [plans.len][budgets.len]Work = @splat(@splat(.{}));
        for (&questions, 0..) |*q, t| {
            var masks: [leaves_small]u16 = undefined;
            for (&masks, 0..) |*m, i| {
                const shift: u4 = @intCast((i * 5 + t) % 8);
                m.* = switch (scope) {
                    .scattered => @as(u16, 0x0101) << shift,
                    .clustered => if (i % 8 == t % 8) 0xffff else 0,
                };
            }
            const truth = corpus.oracle(q, &masks);
            // Independent, untimed reference. Rotate measured policy order.
            _ = try dir.route(q, .float, scratch);
            for (budgets, refs) |budget, *ref| {
                var ignored: Work = .{};
                ref.* = try corpus.search(dir, q, &masks, scratch[0..budget], .fixed, &ignored);
            }
            for (0..plans.len) |p| {
                const index = (p + t) % plans.len;
                const plan = plans[index];
                for (budgets, 0..) |budget, b| {
                    const stop: Stop = switch (plan) {
                        .adaptive, .int8_adaptive => .exact_overlap,
                        .int8_shortlist => .shortlist,
                        else => .fixed,
                    };
                    if (stop != .fixed and budget != limit) continue;
                    const work = &stats[index][b];
                    const start = now();
                    const ranked = scratch[0..budget];
                    const frontier = if (plan == .eligible) eligibleFrontier(dir, q, &masks, ranked) else blk: {
                        const mode: Mode = switch (plan) {
                            .float, .adaptive => .float,
                            .int8, .int8_adaptive, .int8_shortlist => .int8,
                            .refined => .refined,
                            .two_level => .two_level,
                            .eligible => unreachable,
                        };
                        _ = try dir.route(q, mode, ranked);
                        break :blk ranked;
                    };
                    const hits = try corpus.search(dir, q, &masks, frontier, stop, work);
                    work.timing.ns[t] = now() - start;
                    for (hits) |item| try std.testing.expect(masks[item.id / fanout] & (@as(u16, 1) << @intCast(item.id % fanout)) != 0);
                    if (plan == .float or plan == .refined or (plan == .eligible and scope == .scattered))
                        try std.testing.expectEqualSlices(Score, &refs[b], &hits);
                    if (!std.meta.eql(refs[b], hits)) work.changed += 1;
                    if (!std.meta.eql(refs[budgets.len - 1], hits)) work.changed_full += 1;
                    work.hits20 += common(truth[0..20], hits[0..20]);
                    work.hits100 += common(&truth, &hits);
                }
            }
        }
        for (plans, 0..) |plan, p| for (budgets, 0..) |budget, b| {
            const w = stats[p][b];
            if (w.probes == 0) continue;
            std.debug.print("centroid_search spread={s} scope={s} mode={s} budget={} queries={} p95_us={} probes={} fetched={} eligible={} rescored={} hits20={} hits100={} changed={} changed_full={}\n", .{
                @tagName(spread), @tagName(scope), @tagName(plan), budget,     trials,   w.timing.p95(),
                w.probes,         w.fetched,       w.eligible,     w.rescored, w.hits20, w.hits100,
                w.changed,        w.changed_full,
            });
        };
    }
}
