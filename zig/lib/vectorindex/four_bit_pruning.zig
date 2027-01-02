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

//! Standalone cost model. The database benchmark measures actual I/O.
//! Here every layout sees the same IDs, estimates, and source witnesses.
//! See scripts/bench/passage_layout.md for the invocation.
const std = @import("std");
const codec = @import("codec");
const grouping = @import("src/posting_subgroups.zig");
const dims = 768;
const leaf_rows = 256;
const leaves = 16;
const rows = leaves * leaf_rows;
const k = 100;
const Vector = [dims]f32;
const Packed = [dims / 2 + 16]u8;

fn dot(a: *const Vector, b: *const Vector) f64 {
    var result: f64 = 0;
    for (a, b) |x, y| result += @as(f64, x) * y;
    return result;
}

fn generate(random: std.Random, center: ?*const Vector) Vector {
    var x: Vector = undefined;
    for (&x) |*v| v.* = random.floatNorm(f32);
    if (center) |c| for (&x, c) |*v, u| {
        v.* = v.* * 0.007 + u;
    };
    const norm: f32 = @floatCast(@sqrt(dot(&x, &x)));
    for (&x) |*v| v.* /= norm;
    return x;
}

// The encoded factor a = cos(angle between residual and code) fixes
// the component parallel to the decoded direction. Cauchy-Schwarz
// bounds the unknown perpendicular component. Diagnostic f32 slack is
// empirical, not a replacement for an outward-rounded production proof.
fn geometricLower(c: codec.Codec, origin: *const Vector, row: *const Packed, query: *const Vector) f64 {
    const radius: f64 = c.rowResidualNorm(row);
    const cosine: f64 = @as(f32, @bitCast(std.mem.readInt(u32, row[dims / 2 + 8 ..][0..4], .little)));
    var direction: Vector = undefined;
    c.decode(origin, row, &direction);
    for (&direction, origin) |*d, v| d.* -= v;
    const squared = dot(&direction, &direction);
    if (squared <= 0 or cosine <= 0 or cosine > 1) return 0;
    const parallel = dot(query, &direction) / @sqrt(squared);
    const orth = @sqrt(@max(0, (1 - cosine * cosine) * (dot(query, query) - parallel * parallel)));
    return 1 - dot(query, origin) - radius * (cosine * parallel + orth) - 0.0001;
}

const Candidate = struct {
    id: usize,
    distance: f64,
    estimate: codec.Estimate,
    geometric: f64,
    witness: bool = false,

    fn estimated(_: void, a: Candidate, b: Candidate) bool {
        if (a.estimate.distance == b.estimate.distance) return a.id < b.id;
        return a.estimate.distance < b.estimate.distance;
    }
    fn exact(_: void, a: Candidate, b: Candidate) bool {
        if (a.distance == b.distance) return a.id < b.id;
        return a.distance < b.distance;
    }
};

const widths = [_]f32{ 1, 0.75, 0.5 };
const Stats = struct {
    eligible: usize = 0,
    angular_skips: usize = 0,
    group_skips: usize = 0,
    empty_skips: usize = 0,
    skips: [widths.len]usize = @splat(0),
    lost: [widths.len]usize = @splat(0),
};

fn run(alloc: std.mem.Allocator, clustered: bool, count: usize) !void {
    var random_state = std.Random.DefaultPrng.init(555123);
    const random = random_state.random();
    var centers: [8]Vector = undefined;
    for (&centers) |*center| center.* = generate(random, null);
    const vectors = try alloc.alloc(Vector, rows);
    defer alloc.free(vectors);
    const encoded = try alloc.alloc(Packed, rows);
    defer alloc.free(encoded);
    const c = try codec.Codec.init(dims, 4, .cosine);
    try std.testing.expectEqual(@sizeOf(Packed), c.rowBytes());
    var plans: [leaves]grouping.Plan = undefined;
    var initialized: usize = 0;
    defer for (plans[0..initialized]) |*plan| plan.deinit();
    var origins: [leaves]Vector = @splat(@splat(0));
    var metadata: usize = 0;
    const errors: [leaf_rows]grouping.Plan.SourceError = @splat(.{ .norm_error = 0, .decoded_norm_lower_bound = 0.99 });
    for (&plans, &origins, 0..) |*plan, *origin, l| {
        const slice = vectors[l * leaf_rows ..][0..leaf_rows];
        for (slice, 0..) |*vector, i| {
            vector.* = generate(random, if (clustered) &centers[i % centers.len] else null);
            for (origin, vector) |*v, u| v.* += u / leaf_rows;
        }
        for (slice, 0..) |*vector, i| try c.encodeAlloc(alloc, origin, vector, &encoded[l * leaf_rows + i]);
        const flat = std.mem.sliceAsBytes(slice);
        const data = std.mem.bytesAsSlice(f32, flat);
        plan.* = try grouping.Plan.build(alloc, data, dims, count, null);
        initialized += 1;
        try plan.certify(data, &errors);
        const bytes = try plan.view.encode(alloc);
        defer alloc.free(bytes);
        metadata += bytes.len;
    }

    const candidates = try alloc.alloc(Candidate, rows);
    defer alloc.free(candidates);
    var stats: [2]Stats = @splat(.{});
    const probes = 32;
    for (0..probes) |q| {
        const query = generate(random, if (clustered) &centers[q % centers.len] else null);
        var exact_cutoffs: [rows]f64 = undefined;
        const scale = grouping.View.queryScale(&query).?;
        for (plans, &origins, 0..) |plan, *origin, l| {
            var prepared = try c.prepare(alloc, origin, &query);
            defer prepared.deinit(alloc);
            for (0..count) |g| {
                const group = plan.view.range(g);
                const lower = plan.view.lowerBoundScaled(g, &query, scale) orelse return error.Uncertified;
                for (plan.view.rows[group.start..group.end]) |member| {
                    const id = l * leaf_rows + member;
                    const exact = 1 - dot(&query, &vectors[id]);
                    const angular = geometricLower(c, origin, &encoded[id], &query);
                    try std.testing.expect(lower <= exact and angular <= exact);
                    exact_cutoffs[id] = lower;
                    candidates[id] = .{ .id = id, .distance = exact, .estimate = c.estimate(&prepared, &encoded[id]), .geometric = angular };
                }
            }
        }

        for (&stats, [_]usize{ 1, 10 }) |*s, stride| {
            const selected = try alloc.alloc(Candidate, rows);
            defer alloc.free(selected);
            var n: usize = 0;
            for (candidates) |item| if (item.id % stride == q % stride) {
                selected[n] = item;
                n += 1;
            };
            s.eligible += n;
            std.mem.sort(Candidate, selected[0..n], {}, Candidate.estimated);
            var upper: f64 = 0;
            for (selected[0..k]) |*item| {
                upper = @max(upper, item.distance);
                item.witness = true;
            }
            std.mem.sort(Candidate, selected[0..n], {}, Candidate.exact);
            for (selected[0..n], 0..) |item, rank| {
                if (item.witness) continue;
                if (item.geometric > upper) {
                    try std.testing.expect(rank >= k);
                    s.angular_skips += 1;
                }
                if (exact_cutoffs[item.id] > upper) {
                    try std.testing.expect(rank >= k);
                    s.group_skips += 1;
                }
                for (widths, 0..) |w, j| if (item.estimate.distance - w * item.estimate.bound > upper) {
                    s.skips[j] += 1;
                    s.lost[j] += @intFromBool(rank < k);
                };
            }
            for (plans, 0..) |plan, l| for (0..count) |g| {
                const group = plan.view.range(g);
                for (plan.view.rows[group.start..group.end]) |id| {
                    if ((l * leaf_rows + id) % stride == q % stride) break;
                } else s.empty_skips += group.end - group.start;
            };
        }
    }
    for (stats, [_]usize{ 1, 10 }) |s, stride| {
        if (clustered and count >= 8 and stride == 1) try std.testing.expect(s.group_skips > 0);
        std.debug.print("four_bit clustered={} groups={} stride={} metadata={} truth={} {f}\n", .{ clustered, count, stride, metadata, probes * k, std.json.fmt(s, .{}) });
    }
}

test "four-bit threshold diagnostics preserve geometric witnesses" {
    for ([_]bool{ false, true }) |clustered| for ([_]usize{ 4, 8, 16 }) |n| {
        try run(std.heap.smp_allocator, clustered, n);
    };
}
