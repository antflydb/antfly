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

//! Plan execution over `ComputeBackend`. See `compute.zig`.

const std = @import("std");
const ops = @import("../ops/ops.zig");

pub const compute = @import("compute.zig");
pub const memory = @import("memory.zig");
pub const traits = @import("traits.zig");

pub const PlanCompute = compute.PlanCompute;
pub const Options = compute.Options;
pub const Executor = compute.Executor;
pub const Stats = compute.Stats;

/// A key for `PlanCompute.begin` from a model tag and the input dimensions
/// that decide the forward's call sequence.
pub fn key(tag: []const u8, dims: []const usize) u64 {
    var hasher = std.hash.Wyhash.init(0);
    hasher.update(tag);
    hasher.update(std.mem.sliceAsBytes(dims));
    return hasher.final();
}

const TestBackend = struct {
    const native = @import("../ops/native_compute.zig");
    const compute_factory = @import("../backends/compute_factory.zig");
    store: *native.WeightStore,
    cb: ops.ComputeBackend,

    fn init(a: std.mem.Allocator) !TestBackend {
        const store = try a.create(native.WeightStore);
        errdefer a.destroy(store);
        store.* = .{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
        errdefer store.deinitOwned();
        return .{ .store = store, .cb = try compute_factory.createNative(a, store, null, null, .{ .prepare_native_weight_matrices = false }) };
    }

    fn deinit(self: *TestBackend, a: std.mem.Allocator) void {
        self.cb.deinit();
        self.store.deinitOwned();
        a.destroy(self.store);
    }
};

/// relu(linear(x)) twice over, with one branch never read.
fn tinyForward(cb: *const ops.ComputeBackend, a: std.mem.Allocator, input: []const f32, extra_relu: bool) ![]f32 {
    const x = try cb.fromFloat32Shape(input, &.{ 2, 3 });
    defer cb.free(x);
    const weight = try cb.fromFloat32Shape(&.{ 1, -1, 0.5, -2, 0.25, 1, 0, 1, -1, 3, -0.5, 0.5 }, &.{ 4, 3 });
    defer cb.free(weight);
    const bias = try cb.fromFloat32Shape(&.{ 0.1, -0.2, 0.3, -0.4 }, &.{4});
    defer cb.free(bias);
    const hidden = try cb.linear(x, weight, bias, 2, 3, 4);
    const active = blk: {
        defer cb.free(hidden);
        break :blk try cb.relu(hidden);
    };
    defer cb.free(active);
    // Never read: a pure chain the executor drops.
    {
        const unused = try cb.sigmoid(active);
        defer cb.free(unused);
        const also_unused = try cb.add(unused, unused);
        cb.free(also_unused);
    }
    if (!extra_relu) return cb.toFloat32(active, a);
    const again = try cb.relu(active);
    defer cb.free(again);
    return cb.toFloat32(again, a);
}

test "plan compute matches eager execution and drops unread work" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, false);
    defer a.free(expected);

    const plan = try PlanCompute.create(a, native.cb, .{ .capture_listing = true });
    defer plan.destroy();
    const cb = plan.backend();
    try std.testing.expectEqual(native.cb.kind(), cb.kind());

    plan.begin(key("tiny", &.{ 2, 3 }));
    const first = try tinyForward(&cb, a, &input, false);
    defer a.free(first);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, first);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.segments);
    try std.testing.expectEqual(@as(u64, 2), plan.stats.dead_nodes);
    try std.testing.expectEqual(@as(u64, 0), plan.stats.guided_forwards);
    try std.testing.expect(std.mem.indexOf(u8, plan.listing(), "= linear(") != null);
    try std.testing.expect(std.mem.indexOf(u8, plan.listing(), "= sigmoid(") != null);
    try std.testing.expect(std.mem.indexOf(u8, plan.listing(), ") dead") != null);
    // linear feeding only relu runs fused where the backend has the entry.
    if (native.cb.vtable.linearRelu != null) try std.testing.expectEqual(@as(u64, 1), plan.stats.fused_nodes);
    if (native.cb.vtable.tensorShape != null) {
        try std.testing.expect(plan.stats.peak_live_bytes > 0);
        try std.testing.expect(plan.stats.arena_bytes >= plan.stats.peak_live_bytes);
        try std.testing.expect(plan.stats.arena_bytes <= plan.stats.total_bytes);
    }

    // The same forward again follows its recorded call sequence.
    plan.begin(key("tiny", &.{ 2, 3 }));
    const second = try tinyForward(&cb, a, &input, false);
    defer a.free(second);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, second);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.guided_forwards);
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);

    // A different call sequence under the same key only turns the guide off.
    const expected_extra = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected_extra);
    plan.begin(key("tiny", &.{ 2, 3 }));
    const third = try tinyForward(&cb, a, &input, true);
    defer a.free(third);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected_extra, third);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.divergences);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.guided_forwards);
}

test "plan compute without rewrites runs every node" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    const plan = try PlanCompute.create(a, native.cb, .{ .fuse = false, .eliminate_dead = false });
    defer plan.destroy();
    const cb = plan.backend();
    plan.begin(1);
    const actual = try tinyForward(&cb, a, &input, true);
    defer a.free(actual);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, actual);
    try std.testing.expectEqual(@as(u64, 0), plan.stats.dead_nodes);
    try std.testing.expectEqual(@as(u64, 0), plan.stats.fused_nodes);
}

/// The native backend plus two optional entries it lacks, built from its
/// own operators: a fused `linearRelu` and `zeroTensor`. Stands in for an
/// accelerated backend's capability set.
const Capable = struct {
    var base: ops.ComputeBackend = undefined;
    var fused_calls: usize = 0;
    var decline_fusion: bool = false;

    fn linearRelu(ctx: *anyopaque, input: ops.CT, weight: ops.CT, bias: ops.CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?ops.CT {
        if (decline_fusion) return null;
        fused_calls += 1;
        const hidden = try base.vtable.linear(ctx, input, weight, bias, rows, in_dim, out_dim);
        defer base.vtable.freeTensor(ctx, hidden);
        return try base.vtable.relu(ctx, hidden);
    }

    fn zeroTensor(ctx: *anyopaque, rows: usize, dim: usize) anyerror!?ops.CT {
        const zeros = try std.testing.allocator.alloc(f32, rows * dim);
        defer std.testing.allocator.free(zeros);
        @memset(zeros, 0);
        return try base.vtable.fromFloat32Shape(ctx, zeros, &.{ @intCast(rows), @intCast(dim) });
    }

    fn backend(native: ops.ComputeBackend, vtable: *ops.ComputeBackend.VTable) ops.ComputeBackend {
        base = native;
        fused_calls = 0;
        decline_fusion = false;
        vtable.* = native.vtable.*;
        vtable.linearRelu = linearRelu;
        vtable.zeroTensor = zeroTensor;
        return .{ .ptr = native.ptr, .vtable = vtable };
    }
};

test "plan compute fuses operator pairs the backend accepts" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, false);
    defer a.free(expected);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const plan = try PlanCompute.create(a, capable, .{});
    defer plan.destroy();
    const cb = plan.backend();

    plan.begin(1);
    const fused = try tinyForward(&cb, a, &input, false);
    defer a.free(fused);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, fused);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.fused_nodes);
    try std.testing.expectEqual(@as(usize, 1), Capable.fused_calls);

    // A backend that declines the operands gets the two original nodes.
    Capable.decline_fusion = true;
    plan.begin(1);
    const plain = try tinyForward(&cb, a, &input, false);
    defer a.free(plain);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, plain);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.fused_nodes);
    try std.testing.expectEqual(@as(usize, 1), Capable.fused_calls);
}

test "plan compute brackets segments with the backend executor" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, false);
    defer a.free(expected);
    var vtable: ops.ComputeBackend.VTable = undefined;
    Capable.decline_fusion = false;
    const capable = Capable.backend(native.cb, &vtable);
    const before = Capable.fused_calls;
    const Hooks = struct {
        begun: usize = 0,
        ended: usize = 0,
        live: usize = 0,
        fn begin(ctx: ?*anyopaque, live_nodes: usize) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            // Segments never nest.
            try std.testing.expectEqual(self.begun, self.ended);
            self.begun += 1;
            self.live += live_nodes;
        }
        fn end(ctx: ?*anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.ended += 1;
        }
        fn noFusion(_: ?*anyopaque, _: compute.Op, _: compute.Op) bool {
            return false;
        }
    };
    var hooks: Hooks = .{};
    const plan = try PlanCompute.create(a, capable, .{ .executor = .{
        .ctx = &hooks,
        .begin_segment = Hooks.begin,
        .end_segment = Hooks.end,
        .allow_fusion = Hooks.noFusion,
    } });
    defer plan.destroy();
    const cb = plan.backend();
    plan.begin(1);
    const out = try tinyForward(&cb, a, &input, false);
    defer a.free(out);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, out);
    try std.testing.expect(hooks.begun > 0);
    try std.testing.expectEqual(hooks.begun, hooks.ended);
    try std.testing.expectEqual(plan.stats.segments, @as(u64, hooks.begun));
    try std.testing.expect(hooks.live > 0);
    // The executor vetoed the shared rule.
    try std.testing.expectEqual(@as(u64, 0), plan.stats.fused_nodes);
    try std.testing.expectEqual(before, Capable.fused_calls);
}

test "plan compute reuses recorded outcomes of optional operators" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const plan = try PlanCompute.create(a, capable, .{});
    defer plan.destroy();
    const cb = plan.backend();
    const Forward = struct {
        fn run(backend: *const ops.ComputeBackend, allocator: std.mem.Allocator) ![]f32 {
            const zeros = (try backend.zeroTensor(2, 3)) orelse return error.TestUnexpectedResult;
            defer backend.free(zeros);
            const ones = try backend.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6 }, &.{ 2, 3 });
            defer backend.free(ones);
            const sum = try backend.add(zeros, ones);
            defer backend.free(sum);
            return backend.toFloat32(sum, allocator);
        }
    };
    plan.begin(7);
    const first = try Forward.run(&cb, a);
    defer a.free(first);
    try plan.end();
    // Unguided, the optional operator ran at once to learn its outcome:
    // two segments' worth of eager calls (it and the readback).
    try std.testing.expectEqual(@as(u64, 2), plan.stats.eager_calls);
    plan.begin(7);
    const second = try Forward.run(&cb, a);
    defer a.free(second);
    try plan.end();
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 5, 6 }, first);
    try std.testing.expectEqualSlices(f32, first, second);
    // Guided, it is deferred; only the readback runs eagerly.
    try std.testing.expectEqual(@as(u64, 3), plan.stats.eager_calls);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.guided_forwards);
}

test "plan compute leaves entries it cannot represent absent or failing" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // An optional entry taking a request struct is hidden, so callers take
    // their ordinary fallback.
    try std.testing.expect(cb.vtable.convTranspose == null);
    // A tensor from the wrapped backend must be adopted first.
    const raw = try native.cb.fromFloat32Shape(&.{ 1, -2 }, &.{ 1, 2 });
    defer native.cb.free(raw);
    try std.testing.expectError(error.PlanForeignTensor, cb.relu(raw));
    const adopted = try plan.adopt(raw);
    defer cb.free(adopted);
    const active = try cb.relu(adopted);
    defer cb.free(active);
    const values = try cb.toFloat32(active, a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 1, 0 }, values);
}

test {
    _ = memory;
    _ = compute;
}
