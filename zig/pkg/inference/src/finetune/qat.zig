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

//! Weight-only, reference GGUF for a graph linear with ordinary LoRA injection.
//! Matrices are in checkpoint order [out,in], [rank,in], [out,rank].
//! The graph computes X @ base.T + scale * (X @ A.T) @ B.T. Replace only
//! the frozen operand with stop_gradient(QDQ(W + D) - D), where D=sBA.
//! This preserves the identity STE for both factors and gives dX the
//! simulated weight. The subtraction and split GEMMs can differ from a
//! single dense GEMM by FP32 roundoff. Nothing here mutates a parameter.
const std = @import("std");
const codec = @import("../gguf/quant_codec.zig");
const lora = @import("lora.zig");
const ops = @import("../ops/ops.zig");
const graph = @import("ml").graph;

pub const Projection = struct {
    name: []const u8,
    rows: usize,
    cols: usize,
    rank: usize,
    alpha: f32,

    fn check(self: Projection, base: []const f32, a: []const f32, b: []const f32) !void {
        if (self.rows == 0 or self.cols == 0 or self.cols % 32 != 0 or self.rank == 0 or
            try std.math.mul(usize, self.rows, self.cols) != base.len or
            try std.math.mul(usize, self.rank, self.cols) != a.len or
            try std.math.mul(usize, self.rows, self.rank) != b.len) return error.InvalidQatShape;
        if (!(self.alpha > 0) or !std.math.isFinite(self.alpha)) return error.InvalidQatAlpha;
        for (a) |v| if (!std.math.isFinite(v)) return error.NonFiniteQatWeight;
        for (b) |v| if (!std.math.isFinite(v)) return error.NonFiniteQatWeight;
    }

    /// Each rank contributes in exactly the FP32 order of lora.mergeInto.
    /// When supplied, encoded receives the reference bytes before decoding.
    pub fn simulate(self: Projection, base: []f32, a: []const f32, b: []const f32, encoded: ?[]u8, subtract_update: bool) !void {
        return self.simulateFormat(.q8_0, base, a, b, encoded, subtract_update);
    }
    pub fn simulateFormat(self: Projection, format: ref.Format, base: []f32, a: []const f32, b: []const f32, encoded: ?[]u8, subtract_update: bool) !void {
        const n = format.width();
        const size = format.size();
        if (self.cols % n != 0) return error.InvalidQatShape;
        try self.check(base, a, b);
        if (encoded) |bytes| if (bytes.len != try format.encodedLen(base.len)) return error.InvalidQatShape;
        const scale = lora.effectiveScale(self.alpha, self.rank);
        for (0..base.len / n) |block| {
            const offset = block * n;
            const row = offset / self.cols;
            const col = offset % self.cols;
            const values = base[offset..][0..n];
            var buf: [256]f32 = undefined;
            const delta = buf[0..n];
            @memset(delta, 0);
            for (0..self.rank) |r| {
                const ar = a[r * self.cols + col ..][0..n];
                const br = b[row * self.rank + r];
                for (ar, values, delta) |x, *v, *d| {
                    const contribution = x * br * scale;
                    v.* += contribution;
                    d.* += contribution;
                }
            }
            const bytes = if (encoded) |out| out[block * size ..][0..size] else null;
            try format.simulate(values, .f32, bytes);
            for (values, delta) |*v, d| {
                if (subtract_update) v.* -= d;
                if (!std.math.isFinite(v.*)) return error.NonFiniteQatWeight;
            }
        }
    }
};

fn param(g: *const graph.Graph, name: []const u8, suffix: []const u8) !graph.NodeId {
    for (g.parameters.items) |id| {
        const n = g.node(id);
        if (n.op != .parameter) continue;
        const key = g.parameterName(n);
        if (key.len == name.len + suffix.len and std.mem.startsWith(u8, key, name) and std.mem.endsWith(u8, key, suffix)) return id;
    }
    return error.MissingQatParameter;
}

pub fn bind(format: ref.Format, targets: []const Projection, cb: *const ops.ComputeBackend, alloc: std.mem.Allocator, g: *const graph.Graph, rt: *std.AutoHashMapUnmanaged(graph.NodeId, ops.CT)) !void {
    for (targets) |p| {
        const id = try param(g, p.name, "");
        if (rt.contains(id)) return error.DuplicateQatWeight;
        const a = try cb.toFloat32(rt.get(try param(g, p.name, ".lora_A")) orelse return error.MissingQatParameter, alloc);
        defer alloc.free(a);
        const b = try cb.toFloat32(rt.get(try param(g, p.name, ".lora_B")) orelse return error.MissingQatParameter, alloc);
        defer alloc.free(b);
        const weight = try cb.acquireWeight(p.name);
        defer cb.free(weight);
        const value = try cb.toFloat32(weight, alloc);
        defer alloc.free(value);
        try p.simulateFormat(format, value, a, b, null, true);
        const bound = try cb.fromFloat32Shape(value, &.{ @intCast(p.rows), @intCast(p.cols) });
        errdefer cb.free(bound);
        try rt.put(alloc, id, bound);
    }
}

test "QAT Q8_0 block bytes, scale change and frozen STE residual" {
    const p = Projection{ .name = "probe", .rows = 2, .cols = 64, .rank = 2, .alpha = 3 };
    var base: [128]f32 = @splat(0);
    base[32..][0..6].* = .{ 127, -127, 0.5, -0.5, 1.49, -1.5 };
    base[64] = -10000;
    base[127] = 1;
    const original = base;
    var a: [128]f32 = @splat(0);
    a[63] = 5;
    a[64 + 62] = -1;
    const b = [_]f32{ 0, 0, 2, 1 };
    var decoded = base;
    var bytes: [4 * 34]u8 = undefined;
    try p.simulate(&decoded, &a, &b, &bytes, false);
    try std.testing.expectEqualSlices(u8, &.{ 0, 60 }, bytes[0..2]);
    try std.testing.expectEqualSlices(u8, &.{ 127, 129, 1, 255, 1, 254 }, bytes[36..42]);
    try std.testing.expectApproxEqAbs(@as(f32, 16), decoded[127], 0.01);
    try p.simulate(&base, &a, &b, null, true);
    try std.testing.expectApproxEqAbs(decoded[127], base[127] + 15, 1e-6);
    try std.testing.expectEqual(@as(f32, 1), original[127]);
    a[0] = std.math.nan(f32);
    try std.testing.expectError(error.NonFiniteQatWeight, p.simulate(&base, &a, &b, null, true));
    try std.testing.expectError(error.InvalidQatShape, p.simulate(base[1..], &a, &b, null, true));
}

test "QAT identity STE gives FP32 factor gradients and simulated input gradient" {
    const alloc = std.testing.allocator;
    var native = try @import("../plan/root.zig").TestBackend.init(alloc);
    defer native.deinit(alloc);
    const cb = &native.cb;
    var g = graph.Graph.init(alloc);
    defer g.deinit();
    var builder = graph.Builder.init(&g);
    const row = graph.Shape.init(.f32, &.{ 1, 32 });
    const x = try builder.parameter("x", row);
    const w = try builder.parameter("w", row);
    const a = try builder.parameter("a", row);
    const b = try builder.parameter("b", graph.Shape.init(.f32, &.{ 1, 1 }));
    const base = try builder.linearNoBias(x, w, 1, 32, 1);
    const low = try builder.linearNoBias(x, a, 1, 32, 1);
    const adapted = try builder.linearNoBias(low, b, 1, 1, 1);
    const y = try builder.add(base, try builder.mul(adapted, try builder.scalarConst(.f32, 2)));
    const loss = try builder.reduceSum(y, &.{ 0, 1 });
    try g.markOutput(loss);
    const p = Projection{ .name = "w", .rows = 1, .cols = 32, .rank = 1, .alpha = 2 };
    var xs: [32]f32 = @splat(0);
    xs[0] = 2;
    xs[1] = -1;
    var av: [32]f32 = @splat(0);
    av[0] = 0.125;
    av[1] = 0.75;
    const bv = [_]f32{0.5};
    var residual: [32]f32 = @splat(0.17);
    var decoded = residual;
    try p.simulate(&decoded, &av, &bv, null, false);
    try p.simulate(&residual, &av, &bv, null, true);
    var rt = std.AutoHashMapUnmanaged(graph.NodeId, ops.CT){};
    defer rt.deinit(alloc);
    for ([_]graph.NodeId{ x, w, a, b }, [_][]const f32{ &xs, &residual, &av, &bv }) |id, v| {
        try rt.put(alloc, id, try cb.fromFloat32Shape(v, &.{ 1, @intCast(v.len) }));
    }
    defer {
        var it = rt.valueIterator();
        while (it.next()) |v| cb.free(v.*);
    }
    var result = try @import("../graph/training.zig").trainStep(alloc, &g, loss, cb, rt, .{ .trainable_params = &.{ "a", "b", "x" } });
    defer result.deinit();
    try std.testing.expect(result.gradients.get("w") == null);
    try std.testing.expectApproxEqAbs(2 * decoded[0] - decoded[1], result.loss, 1e-6);
    try std.testing.expectEqualSlices(f32, &xs, result.gradients.get("a").?);
    try std.testing.expectApproxEqAbs(@as(f32, -1), result.gradients.get("b").?[0], 1e-6);
    for (result.gradients.get("x").?, decoded) |dx, wq| try std.testing.expectApproxEqAbs(wq, dx, 1e-6);
}

const ref = @import("qat_codec.zig");
pub const Precision = ref.Precision;
pub const Format = ref.Format;
pub const GraphSchedule = ref.GraphSchedule;
pub const Schedule = ref.Schedule;
pub const roundTrip = ref.roundTrip;
/// For resident trainers that merge with a single scaled FMA after the
/// rank reduction. Do not silently substitute per-rank FP32 accumulation.
pub fn mergedOperand(alloc: std.mem.Allocator, cb: *const ops.ComputeBackend, base: ops.CT, left: ops.CT, right: ops.CT, p: Projection, format: Format, precision: Precision, split: bool) !ops.CT {
    const w = try cb.toFloat32(base, alloc);
    defer alloc.free(w);
    const a = try cb.toFloat32(left, alloc);
    defer alloc.free(a);
    const b = try cb.toFloat32(right, alloc);
    defer alloc.free(b);
    try p.check(w, a, b);
    const scale = lora.effectiveScale(p.alpha, p.rank);
    const n = format.width();
    if (p.cols % n != 0) return error.InvalidQatShape;
    for (0..w.len / n) |i| {
        const row = i * n / p.cols;
        const col = i * n % p.cols;
        const values = w[i * n ..][0..n];
        var buf: [256]f32 = undefined;
        const delta = buf[0..n];
        @memset(delta, 0);
        for (0..p.rank) |r| {
            const br = b[row * p.rank + r];
            for (delta, a[r * p.cols + col ..][0..n]) |*d, x| d.* = @mulAdd(f32, br, x, d.*);
        }
        for (values, delta) |*v, d| v.* = precision.round(@mulAdd(f32, scale, d, precision.round(v.*)));
        try format.simulate(values, precision, null);
        if (split) for (values, delta) |*v, d| {
            v.* -= scale * d;
        };
    }
    return cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = w, .shape = &.{ @intCast(p.rows), @intCast(p.cols) } } }, .{});
}

test "QAT Q4_K merged bytes match GGUF weighted fit and reject crossing rows" {
    const alloc = std.testing.allocator;
    var base: [512]f32 = undefined;
    for (&base, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.1);
    const a: [256]f32 = @splat(0.125);
    const b = [_]f32{ 0, -2 };
    const p = Projection{ .name = "down_proj.weight", .rows = 2, .cols = 256, .rank = 1, .alpha = 2 };
    var dense = base;
    for (dense[256..]) |*v| v.* -= 0.5;
    const expected = try codec.quantizeQ4_KFromF32(alloc, &dense);
    defer alloc.free(expected);
    try codec.dequantizeToFloat32(.{ .known = .Q4_K }, expected, &dense);
    var bytes: [288]u8 = undefined;
    var decoded = base;
    try p.simulateFormat(.q4_k, &decoded, &a, &b, &bytes, false);
    try std.testing.expectEqualSlices(u8, expected, &bytes);
    try std.testing.expectEqualSlices(f32, &dense, &decoded);
    try p.simulateFormat(.q4_k, &base, &a, &b, null, true);
    for (base, dense, 0..) |v, d, i| try std.testing.expectApproxEqAbs(d, v - @as(f32, if (i < 256) 0 else 0.5), 1e-6);
    var short = p;
    short.cols = 128;
    try std.testing.expectError(error.InvalidQatShape, short.simulateFormat(.q4_k, base[0..256], a[0..128], &b, null, false));
    try std.testing.expectError(error.InvalidQatShape, p.simulateFormat(.q4_k, &base, &a, &b, bytes[0..287], false));
}
