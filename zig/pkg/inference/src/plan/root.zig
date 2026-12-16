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
const platform = @import("antfly_platform");

pub const compute = @import("compute.zig");
pub const memory = @import("memory.zig");
pub const layout = @import("layout.zig");
pub const rewrites = @import("rewrites.zig");
pub const arena = @import("arena.zig");
pub const Arena = arena.Arena;
pub const traits = @import("traits.zig");

pub const PlanCompute = compute.PlanCompute;
pub const Guides = compute.Guides;
pub const Options = compute.Options;
pub const RegionPolicy = compute.RegionPolicy;
pub const Executor = compute.Executor;
pub const Stats = compute.Stats;

/// A key for `PlanCompute.begin` from a model tag and the input dimensions
/// that decide the forward's call sequence.
/// The executor options a model should use on `backend`. WebGPU and WASM
/// command frames only mark where to submit, so every segment is one.
/// Metal frames restrict which entries may run inside them, so a model
/// opts in itself once its forward is known to be frame-safe.
/// Set by tests to turn plans on or off without the environment.
pub var test_override: ?bool = null;

/// Set by hosts without an environment (the browser build's
/// `inference_set_plans`); takes precedence over ANTFLY_INFERENCE_PLAN.
pub var host_override: ?bool = null;

/// Whether models that support plan execution use it. On by default;
/// `ANTFLY_INFERENCE_PLAN=0` runs their forwards eagerly.
pub fn requested() bool {
    if (@import("builtin").is_test) {
        if (test_override) |value| return value;
    }
    if (host_override) |value| return value;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN") orelse return true;
    return !std.mem.eql(u8, value, "0");
}

/// Frames on a backend whose frames hold buffers until submission (Metal).
/// A segment then is one command buffer, as a Metal encoder frame is; an
/// entry the frame refuses fails the segment, which reruns unframed. On by
/// default; `ANTFLY_INFERENCE_PLAN_METAL_FRAMES=0` runs segments unframed.
fn holdingFrames() bool {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_METAL_FRAMES") orelse return true;
    return !std.mem.eql(u8, value, "0");
}

pub fn optionsFor(backend: *const ops.ComputeBackend) Options {
    // A segment is one submission where the backend records it as one (a CUDA
    // graph) or batches command frames (WebGPU). Metal frames restrict which
    // entries may run inside them, so a model opts in itself.
    const segments = backend.vtable.regions.plan_segment.begin != null;
    const backend_traits = backend.traits();
    return .{
        .frames = segments or (backend_traits.command_frames and (!backend_traits.frames_hold_buffers or holdingFrames())),
        .rewrites = rewrites.forBackend(backend),
    };
}

/// A model's plan: the backend its forwards run on and the retry rules.
/// Without a plan, forwards run on the wrapped backend unchanged.
/// Reruns a forward allows for segments that decline their frame (each
/// segment tries a frame up to three times).
pub const max_frame_retries = 192;

pub const Session = struct {
    plan: ?*PlanCompute = null,
    eager: ops.ComputeBackend,
    forward: ops.ComputeBackend,
    views: std.AutoHashMapUnmanaged(ops.CT, ops.CT) = .empty,
    /// A forward needed an entry plans cannot represent.
    disabled: bool = false,
    /// Held by the forward running through the plan. A plan runs one
    /// forward at a time; a concurrent forward on the same model runs on the
    /// wrapped backend instead of waiting.
    lock: std.atomic.Mutex = .unlocked,
    /// Forwards that found the plan busy and ran on the wrapped backend.
    concurrent_eager: std.atomic.Value(usize) = .init(0),

    /// `host_arena` is the arena `backend` allocates from, when it was
    /// built on one.
    pub fn init(allocator: std.mem.Allocator, backend: ops.ComputeBackend, enabled: bool, host_arena: ?*Arena) Session {
        if (enabled) {
            var options = optionsFor(&backend);
            options.arena = host_arena;
            if (PlanCompute.create(allocator, backend, options)) |plan| {
                return .{ .plan = plan, .eager = backend, .forward = plan.backend() };
            } else |_| {}
        }
        return .{ .eager = backend, .forward = backend };
    }

    /// `tensor` of the wrapped backend as the forward backend sees it. The
    /// caller keeps `tensor`; the session drops the wrap when the plan goes,
    /// so ask again for each forward instead of keeping the result.
    /// The plan new forwards run through, if any.
    pub fn active(self: *const Session) ?*PlanCompute {
        return if (self.disabled) null else self.plan;
    }

    pub fn view(self: *Session, tensor: ops.CT) !ops.CT {
        const plan = self.active() orelse return tensor;
        if (self.views.get(tensor)) |wrapped| return wrapped;
        const wrapped = try plan.adopt(tensor);
        errdefer self.forward.free(wrapped);
        try self.views.put(plan.allocator, tensor, wrapped);
        return wrapped;
    }

    pub fn deinit(self: *Session) void {
        if (self.plan) |plan| {
            var it = self.views.valueIterator();
            while (it.next()) |wrapped| self.forward.free(wrapped.*);
            self.views.deinit(plan.allocator);
            self.views = .empty;
        }
        if (self.plan) |plan| plan.destroy();
        self.plan = null;
        self.forward = self.eager;
    }

    /// Whether `backend`, as handed to `Forward.run`, is the plan's.
    pub fn planned(self: *const Session, backend: *const ops.ComputeBackend) bool {
        return self.plan != null and backend.ptr == self.forward.ptr and backend.vtable == self.forward.vtable;
    }

    /// Run `Forward.run(context, backend)` as the forward named `plan_key`.
    /// `Forward.discard(context, result)` drops a result whose plan failed
    /// to finish. A dropped plan is rerun once; a forward that needs an
    /// entry plans cannot represent turns the plan off for later forwards
    /// and runs on the wrapped backend. So does a forward that finds another
    /// one in the plan, so concurrent callers never wait for each other.
    pub fn run(self: *Session, plan_key: u64, comptime Forward: type, context: anytype) !@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
        if (self.active() == null) return Forward.run(context, &self.eager);
        if (!self.lock.tryLock()) {
            _ = self.concurrent_eager.fetchAdd(1, .monotonic);
            return Forward.run(context, &self.eager);
        }
        defer self.lock.unlock();
        var attempt: usize = 0;
        while (self.active()) |plan| : (attempt += 1) {
            plan.begin(plan_key);
            const failure: anyerror = blk: {
                const result = Forward.run(context, &self.forward) catch |err| break :blk err;
                plan.end() catch |err| {
                    Forward.discard(context, result);
                    break :blk err;
                };
                return result;
            };
            plan.abandon();
            // A frame declined during this forward reruns it, whatever error
            // the forward ended with: model code that falls back on an error
            // can turn the declined segment's divergence into another one.
            // A genuine failure recurs on the rerun without a decline.
            if (plan.takeFrameDeclined() and attempt < max_frame_retries) continue;
            switch (failure) {
                error.PlanDiverged => if (attempt != 0) return failure,
                // Tensors a model cached through the plan stay valid until
                // `deinit`; only new forwards leave it.
                error.PlanUnsupportedOp => self.disabled = true,
                else => return failure,
            }
        }
        return Forward.run(context, &self.eager);
    }
};

/// Run `Forward.run(context, backend)` as the forward named `plan_key`
/// through a plan made for this call over `backend`, guided by what earlier
/// calls recorded in `guides`. For a backend made per request, where a
/// long-lived `Session` cannot hold the plan. Reruns follow `Session.run`.
/// Null when the forward needs an entry plans cannot represent: nothing of
/// it is kept, and the caller runs it eagerly. `regions` is what the forward
/// sees of the backend's regions: `hidden` for an architecture converted to
/// plans, `fallback` for one that may rely on a region's fast path.
pub fn runOnce(allocator: std.mem.Allocator, backend: ops.ComputeBackend, guides: *compute.Guides, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    var options = optionsFor(&backend);
    options.guides = guides;
    options.regions = regions;
    if (regions == .hidden) options.rewrites = rewrites.forConverted(&backend);
    const plan = try PlanCompute.create(allocator, backend, options);
    defer plan.destroy();
    var forward = plan.backend();
    forward.execution_control = backend.execution_control;
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.begin(plan_key);
        const failure: anyerror = blk: {
            const result = Forward.run(context, &forward) catch |err| break :blk err;
            plan.end() catch |err| {
                Forward.discard(context, result);
                break :blk err;
            };
            // A region the model relies on: its eager run keeps the fast path.
            if (plan.usedUnsupported() != null) {
                Forward.discard(context, result);
                break :blk error.PlanUnsupportedOp;
            }
            if (stats_requested()) logStats(plan);
            return result;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < max_frame_retries) continue;
        switch (failure) {
            error.PlanDiverged => if (attempt != 0) return failure,
            error.PlanUnsupportedOp => {
                if (stats_requested()) std.log.info("plan: unsupported entry {s}; running eagerly", .{plan.unsupported orelse "?"});
                return null;
            },
            else => return failure,
        }
    }
}

/// `runOnce` for a forward whose result is one tensor that outlives it (a
/// resident encoder output handed to later stages): the result comes back
/// as `backend`'s own tensor, detached from the plan, for the caller to free
/// on `backend`. Null when the forward needs an entry plans cannot
/// represent.
pub fn runDetached(allocator: std.mem.Allocator, backend: ops.ComputeBackend, guides: *compute.Guides, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype) !?ops.CT {
    var options = optionsFor(&backend);
    options.guides = guides;
    options.regions = regions;
    if (regions == .hidden) options.rewrites = rewrites.forConverted(&backend);
    const plan = try PlanCompute.create(allocator, backend, options);
    defer plan.destroy();
    var forward = plan.backend();
    forward.execution_control = backend.execution_control;
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.begin(plan_key);
        const failure: anyerror = blk: {
            const result = Forward.run(context, &forward) catch |err| break :blk err;
            plan.end() catch |err| {
                forward.free(result);
                break :blk err;
            };
            if (plan.usedUnsupported() != null) {
                forward.free(result);
                break :blk error.PlanUnsupportedOp;
            }
            const detached = plan.detach(result) catch |err| {
                forward.free(result);
                return err;
            };
            if (stats_requested()) logStats(plan);
            return detached;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < max_frame_retries) continue;
        switch (failure) {
            error.PlanDiverged => if (attempt != 0) return failure,
            error.PlanUnsupportedOp => {
                if (stats_requested()) std.log.info("plan: unsupported entry {s}; running eagerly", .{plan.unsupported orelse "?"});
                return null;
            },
            else => return failure,
        }
    }
}

/// `ANTFLY_INFERENCE_PLAN_STATS=1` logs each per-request plan's counts.
pub fn stats_requested() bool {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return false;
    return std.mem.eql(u8, value, "1");
}

pub fn logStats(plan: *const PlanCompute) void {
    const stats = plan.stats;
    std.log.info("plan: {d} forwards ({d} guided, {d} diverged), {d} segments, {d} nodes, {d} eager calls, {d} fused, {d} rewritten, {d} dead, {d} as one submission ({d} relaunched), {d} declined", .{ stats.forwards, stats.guided_forwards, stats.divergences, stats.segments, stats.nodes, stats.eager_calls, stats.fused_nodes, stats.rewritten_nodes, stats.dead_nodes, stats.frames, stats.relaunched, stats.declined_frames });
    if (plan.declined_error) |err| {
        std.log.info("plan: last declined frame: {s} at {s}", .{ @errorName(err), if (plan.declined_op) |op| @tagName(op) else "submit" });
    }
    if (plan.relaunch_blocked) |op| {
        std.log.info("plan: last segment kept from relaunch by {s} ({d} with changing host data)", .{ @tagName(op), stats.unstable_frames });
    }
    for (plan.eager_by_op, 0..) |calls, at| {
        if (calls != 0) std.log.info("plan: segment break {s} x{d}", .{ @tagName(@as(compute.Op, @fromBackingInt(@intCast(at)))), calls });
    }
}

pub fn key(tag: []const u8, dims: []const usize) u64 {
    var hasher = std.hash.Wyhash.init(0);
    hasher.update(tag);
    hasher.update(std.mem.sliceAsBytes(dims));
    return hasher.final();
}

pub const TestBackend = struct {
    const native = @import("../ops/native_compute.zig");
    const compute_factory = @import("../backends/compute_factory.zig");
    store: *native.WeightStore,
    cb: ops.ComputeBackend,

    pub fn init(a: std.mem.Allocator) !TestBackend {
        const store = try a.create(native.WeightStore);
        errdefer a.destroy(store);
        store.* = .{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
        errdefer store.deinitOwned();
        return .{ .store = store, .cb = try compute_factory.createNative(a, store, null, null, .{ .prepare_native_weight_matrices = false }) };
    }

    pub fn deinit(self: *TestBackend, a: std.mem.Allocator) void {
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

    var frames_begun: usize = 0;
    var frames_submitted: usize = 0;
    var frames_cancelled: usize = 0;
    var frame_open: bool = false;
    var request_calls: usize = 0;

    fn beginFrame(_: *anyopaque) anyerror!bool {
        frames_begun += 1;
        frame_open = true;
        return true;
    }

    fn hasActiveFrame(_: *anyopaque) bool {
        return frame_open;
    }

    /// Submits to fail before the next one succeeds, like a stream capture
    /// that recorded something it cannot replay.
    var failing_submits: usize = 0;

    fn submitAndWaitFrame(_: *anyopaque) anyerror!void {
        frame_open = false;
        if (failing_submits > 0) {
            failing_submits -= 1;
            return error.TestFrameRejected;
        }
        frames_submitted += 1;
    }

    fn cancelFrame(_: *anyopaque) anyerror!void {
        frames_cancelled += 1;
        frame_open = false;
    }

    fn beginSegment(ctx: *anyopaque, _: *const ops.ComputeBackend.PlanSegmentFrame) anyerror!bool {
        return beginFrame(ctx);
    }

    fn submitSegment(ctx: *anyopaque, _: ?[]const ops.CT) anyerror!void {
        return submitAndWaitFrame(ctx);
    }

    /// A request-struct entry. Callers build the request in a temporary,
    /// so a deferred call only works from the plan's own copy.
    fn takeRows(ctx: *anyopaque, request: *const ops.TakeRowsRequest) anyerror!?ops.CT {
        request_calls += 1;
        if (request.row_ids.len != 1 or request.row_ids[0] != 1 or request.rows != 2 or request.dim != 3) return error.TestUnexpectedResult;
        return try base.vtable.sliceRows2D.?(ctx, request.input, 1, 1, 3);
    }

    fn backend(native: ops.ComputeBackend, vtable: *ops.ComputeBackend.VTable) ops.ComputeBackend {
        base = native;
        fused_calls = 0;
        decline_fusion = false;
        frames_begun = 0;
        frames_submitted = 0;
        frames_cancelled = 0;
        frame_open = false;
        request_calls = 0;
        vtable.* = native.vtable.*;
        vtable.linearRelu = linearRelu;
        vtable.zeroTensor = zeroTensor;
        vtable.takeRows = takeRows;
        vtable.regions.commands = .{ .beginFrame = beginFrame, .hasActiveFrame = hasActiveFrame, .submitAndWaitFrame = submitAndWaitFrame, .cancelFrame = cancelFrame };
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

test "plan compute submits each segment as one backend command frame" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    // Frames belong to the executor: architecture code sees none.
    try std.testing.expect(!try cb.decoderRuntimeBeginFrame());
    plan.begin(1);
    const out = try tinyForward(&cb, a, &input, true);
    defer a.free(out);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, out);
    try std.testing.expect(plan.stats.frames > 0);
    try std.testing.expectEqual(@as(usize, @intCast(plan.stats.frames)), Capable.frames_begun);
    try std.testing.expectEqual(Capable.frames_begun, Capable.frames_submitted);
    try std.testing.expectEqual(@as(usize, 0), Capable.frames_cancelled);
    try std.testing.expect(!Capable.frame_open);
}

test "plan compute reruns a forward unframed where its frame failed" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    var session = Session{ .plan = plan, .eager = capable, .forward = plan.backend() };
    defer session.deinit();
    const Forward = struct {
        input: []const f32,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    Capable.frames_begun = 0;
    Capable.frames_submitted = 0;
    Capable.frames_cancelled = 0;
    defer Capable.failing_submits = 0;
    // One failed submit: the rerun runs the segment without a frame, and
    // the next forward frames it again.
    Capable.failing_submits = 1;
    const first = try session.run(7, Forward, Forward{ .input = &input });
    defer a.free(first);
    try std.testing.expectEqualSlices(f32, expected, first);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.declined_frames);
    try std.testing.expectEqual(@as(usize, 1), Capable.frames_begun);
    try std.testing.expectEqual(@as(usize, 0), Capable.frames_submitted);
    const next = try session.run(7, Forward, Forward{ .input = &input });
    defer a.free(next);
    try std.testing.expectEqualSlices(f32, expected, next);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.declined_frames);
    try std.testing.expectEqual(@as(usize, 1), Capable.frames_submitted);
    // Three failures with no success between: the segment runs without a
    // frame for good.
    Capable.failing_submits = 1000;
    for (0..3) |_| {
        const result = try session.run(8, Forward, Forward{ .input = &input });
        defer a.free(result);
        try std.testing.expectEqualSlices(f32, expected, result);
    }
    try std.testing.expect(session.active() != null);
    try std.testing.expectEqual(@as(u64, 4), plan.stats.declined_frames);
    try std.testing.expectEqual(@as(usize, 997), Capable.failing_submits);
    Capable.failing_submits = 0;
    const begun = Capable.frames_begun;
    const again = try session.run(8, Forward, Forward{ .input = &input });
    defer a.free(again);
    try std.testing.expectEqualSlices(f32, expected, again);
    try std.testing.expectEqual(begun, Capable.frames_begun);
    try std.testing.expectEqual(@as(u64, 4), plan.stats.declined_frames);
    try std.testing.expect(!Capable.frame_open);
    std.debug.print("frame retry: {d} segments per forward, {d} framed on the guided rerun\n", .{ plan.stats.segments / plan.stats.forwards, Capable.frames_begun - begun });
}

/// A backend that records each key's device allocations once, like the
/// CUDA arena: its first guided forward under a key is not ready for frames.
const Recording = struct {
    var recorded: std.AutoHashMapUnmanaged(u64, void) = .empty;
    var open_key: ?u64 = null;
    var begun: usize = 0;
    var forgotten: usize = 0;

    fn beginForward(_: *anyopaque, forward_key: u64) bool {
        begun += 1;
        open_key = forward_key;
        return recorded.contains(forward_key);
    }

    fn endForward(_: *anyopaque, keep: bool) void {
        if (keep) if (open_key) |open| recorded.put(std.testing.allocator, open, {}) catch {};
        open_key = null;
    }

    fn forgetForward(_: *anyopaque, forward_key: u64) void {
        forgotten += 1;
        _ = recorded.remove(forward_key);
    }
};

test "plan compute frames no segment while the backend records allocations" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    vtable.regions.commands = .{};
    vtable.regions.plan_segment = .{
        .begin = Capable.beginSegment,
        .submit = Capable.submitSegment,
        .cancel = Capable.cancelFrame,
        .begin_forward = Recording.beginForward,
        .end_forward = Recording.endForward,
        .forget_forward = Recording.forgetForward,
    };
    defer Recording.recorded.deinit(a);
    Recording.begun = 0;
    Recording.forgotten = 0;
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    var framed: [3]usize = @splat(0);
    for (&framed) |*count| {
        const before = Capable.frames_begun;
        plan.begin(5);
        const out = try tinyForward(&cb, a, &input, true);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
        count.* = Capable.frames_begun - before;
    }
    // Unguided first, then two guided forwards: one recorded, one replayed.
    // Only the replayed one is framed.
    try std.testing.expectEqual(@as(usize, 2), Recording.begun);
    try std.testing.expectEqual(@as(usize, 0), framed[0]);
    try std.testing.expectEqual(@as(usize, 0), framed[1]);
    try std.testing.expect(framed[2] > 0);
    try std.testing.expectEqual(Capable.frames_begun, Capable.frames_submitted);
    plan.forget(5);
    try std.testing.expectEqual(@as(usize, 1), Recording.forgotten);
    try std.testing.expect(!Recording.recorded.contains(5));
}

/// A backend that relaunches a static segment from the values its last
/// frame produced, as a device would rerun its recording.
const Relaunching = struct {
    var cb: ops.ComputeBackend = undefined;
    var saved: std.AutoHashMapUnmanaged(u64, [][]f32) = .empty;
    var saved_shapes: std.AutoHashMapUnmanaged(u64, [][]i32) = .empty;
    var open: ?u64 = null;
    var relaunches: usize = 0;
    var recorded_inputs: usize = 0;
    var last_step: ?ops.ComputeBackend.PlanStep = null;

    fn begin(_: *anyopaque, frame: *const ops.ComputeBackend.PlanSegmentFrame) anyerror!bool {
        open = if (frame.relaunchable) frame.key else null;
        if (frame.relaunchable) recorded_inputs = frame.inputs.len;
        return true;
    }

    fn submit(_: *anyopaque, outputs: ?[]const ops.CT) anyerror!void {
        const frame_key = open orelse return;
        open = null;
        const list = outputs orelse return;
        const a = std.testing.allocator;
        const values = try a.alloc([]f32, list.len);
        const shapes = try a.alloc([]i32, list.len);
        for (list, values, shapes) |tensor, *value, *shape| {
            value.* = try cb.toFloat32(tensor, a);
            shape.* = try a.dupe(i32, &.{@intCast(value.len)});
        }
        if (try saved.fetchPut(a, frame_key, values)) |old| freeAll(f32, old.value);
        if (try saved_shapes.fetchPut(a, frame_key, shapes)) |old| freeAll(i32, old.value);
    }

    fn cancel(_: *anyopaque) anyerror!void {
        open = null;
    }

    fn relaunch(_: *anyopaque, frame: *const ops.ComputeBackend.PlanSegmentFrame, outputs: []ops.CT) anyerror!bool {
        const values = saved.get(frame.key) orelse return false;
        const shapes = saved_shapes.get(frame.key).?;
        if (values.len != outputs.len) return false;
        for (values, shapes, outputs) |value, shape, *slot| slot.* = try cb.fromFloat32Shape(value, shape);
        relaunches += 1;
        last_step = frame.step;
        return true;
    }

    fn freeAll(comptime T: type, lists: [][]T) void {
        for (lists) |list| std.testing.allocator.free(list);
        std.testing.allocator.free(lists);
    }

    fn deinit() void {
        var values = saved.valueIterator();
        while (values.next()) |list| freeAll(f32, list.*);
        saved.deinit(std.testing.allocator);
        var shapes = saved_shapes.valueIterator();
        while (shapes.next()) |list| freeAll(i32, list.*);
        saved_shapes.deinit(std.testing.allocator);
        saved = .empty;
        saved_shapes = .empty;
        open = null;
        last_step = null;
    }
};

test "plan compute is never the direct backend of its kind" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // Reports the wrapped kind for policy, but its context is the plan's.
    try std.testing.expectEqual(native.cb.kind(), cb.kind());
    try std.testing.expect(native.cb.isDirect(native.cb.kind()));
    try std.testing.expect(!cb.isDirect(cb.kind()));
}

test "plan compute relaunches static segments and not dynamic ones" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    vtable.regions.plan_segment = .{
        .begin = Relaunching.begin,
        .submit = Relaunching.submit,
        .cancel = Relaunching.cancel,
        .relaunch = Relaunching.relaunch,
    };
    Relaunching.cb = native.cb;
    Relaunching.relaunches = 0;
    defer Relaunching.deinit();
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    // Unguided, then framed and recorded, then relaunched.
    for (0..4) |_| {
        plan.begin(5);
        const out = try tinyForward(&cb, a, &input, true);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expect(Relaunching.relaunches >= 2);
    try std.testing.expect(Relaunching.recorded_inputs > 0);
    try std.testing.expectEqual(Relaunching.relaunches, plan.stats.relaunched);
    // Under a dynamic scalar that its calls take (the row count), every
    // segment records again.
    const before = Relaunching.relaunches;
    for (0..3) |_| {
        plan.beginDynamic(6, &.{2});
        const out = try tinyForward(&cb, a, &input, true);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expectEqual(before, Relaunching.relaunches);
}

test "plan compute relaunches decode steps on a backend that runs them from device scalars" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    vtable.regions.plan_segment = .{
        .begin = Relaunching.begin,
        .submit = Relaunching.submit,
        .cancel = Relaunching.cancel,
        .relaunch = Relaunching.relaunch,
        .step_ops = &.{"linear"},
    };
    Relaunching.cb = native.cb;
    Relaunching.relaunches = 0;
    Relaunching.last_step = null;
    defer Relaunching.deinit();
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    // The row count (2) is the step's position: `linear` is a step entry,
    // so the segment is relaunched, and told which step it is.
    for (0..4) |step| {
        plan.beginStep(6, 2, 40 + step);
        const out = try tinyForward(&cb, a, &input, true);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expect(Relaunching.relaunches >= 2);
    try std.testing.expectEqual(ops.ComputeBackend.PlanStep{ .position = 2, .length = 43 }, Relaunching.last_step.?);
    // The same calls under dynamic scalars that are no step record again.
    const before = Relaunching.relaunches;
    for (0..3) |_| {
        plan.beginDynamic(7, &.{2});
        const out = try tinyForward(&cb, a, &input, true);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expectEqual(before, Relaunching.relaunches);
}

test "plan compute keys a relaunchable frame by the host data its calls took" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    vtable.regions.plan_segment = .{
        .begin = Relaunching.begin,
        .submit = Relaunching.submit,
        .cancel = Relaunching.cancel,
        .relaunch = Relaunching.relaunch,
    };
    Relaunching.cb = native.cb;
    Relaunching.relaunches = 0;
    defer Relaunching.deinit();
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    const Forward = struct {
        // The ids reach `embeddingLookup` as host data the signature holds
        // by length only.
        fn run(backend: *const ops.ComputeBackend, allocator: std.mem.Allocator, ids: []const i64) ![]f32 {
            const table = try backend.fromFloat32Shape(&.{ 1, -2, 3, 4, -5, 6, 7, 8 }, &.{ 4, 2 });
            defer backend.free(table);
            const rows = try backend.embeddingLookup(table, ids, 2, 2);
            defer backend.free(rows);
            const doubled = try backend.add(rows, rows);
            defer backend.free(doubled);
            const out = try backend.relu(doubled);
            defer backend.free(out);
            return backend.toFloat32(out, allocator);
        }
    };
    const ids = [_][2]i64{ .{ 0, 1 }, .{ 0, 1 }, .{ 0, 1 }, .{ 0, 1 }, .{ 3, 2 }, .{ 3, 2 }, .{ 3, 2 } };
    for (ids) |pair| {
        const want = try Forward.run(&native.cb, a, &pair);
        defer a.free(want);
        plan.beginDynamic(11, &.{});
        const got = try Forward.run(&cb, a, &pair);
        defer a.free(got);
        try plan.end();
        try std.testing.expectEqualSlices(f32, want, got);
    }
    // Both sets of ids were relaunched, each from its own recording.
    try std.testing.expect(Relaunching.relaunches >= 3);
}

test "plan compute takes dynamic slots from the guide once a forward is recorded" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, false);
    defer a.free(expected);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // `linear` takes 2, 3 and 4 as plain operands. Recorded where none is
    // the dynamic value, the forward stays guided where one equals it.
    for ([_]u64{ 10, 2, 3, 4, 11 }) |dynamic| {
        plan.beginDynamic(9, &.{dynamic});
        const out = try tinyForward(&cb, a, &input, false);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
    // Recorded where one does, the next forward records it again, once.
    for ([_]u64{ 2, 10, 3, 4, 11 }) |dynamic| {
        plan.beginDynamic(10, &.{dynamic});
        const out = try tinyForward(&cb, a, &input, false);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expectEqual(@as(u64, 1), plan.stats.divergences);
}

test "plan compute runs a forward that finds the plan busy on the wrapped backend" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var session = Session.init(a, native.cb, true, null);
    defer session.deinit();
    const Forward = struct {
        session: *Session,
        input: []const f32,
        /// Set by the outer forward: the forward that overlaps it.
        inner: ?*?[]f32 = null,
        planned: *bool,
        // Explicit: the forward runs the session again, so an inferred error
        // set would depend on itself.
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) anyerror![]f32 {
            f.planned.* = f.session.planned(cb);
            if (f.inner) |slot| {
                // Another caller on the same model while this one holds the plan.
                var inner_planned = true;
                slot.* = try f.session.run(2, @This(), @This(){ .session = f.session, .input = f.input, .planned = &inner_planned });
                try std.testing.expect(!inner_planned);
            }
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    var inner: ?[]f32 = null;
    defer if (inner) |result| a.free(result);
    var outer_planned = false;
    const outer = try session.run(1, Forward, Forward{ .session = &session, .input = &input, .inner = &inner, .planned = &outer_planned });
    defer a.free(outer);
    try std.testing.expect(outer_planned);
    try std.testing.expectEqualSlices(f32, expected, outer);
    try std.testing.expectEqualSlices(f32, expected, inner.?);
    try std.testing.expectEqual(@as(usize, 1), session.concurrent_eager.load(.monotonic));
    // Released: the next forward runs through the plan again.
    var next_planned = false;
    const next = try session.run(1, Forward, Forward{ .session = &session, .input = &input, .planned = &next_planned });
    defer a.free(next);
    try std.testing.expect(next_planned);
}

/// Rewrites over the native test backend, built from its own entries.
const TestRewrites = struct {
    var applied: usize = 0;
    var decline: bool = false;

    /// linear -> relu -> linear as one call.
    fn mlp(match: *const compute.Match) anyerror!?ops.CT {
        if (decline) return null;
        applied += 1;
        const cb = match.backend();
        const first = try match.args(.linear, 0);
        const last = try match.args(.linear, 2);
        try std.testing.expect(last[1] == compute.chain_value);
        const hidden = try cb.linear(first[1], first[2], first[3], first[4], first[5], first[6]);
        defer cb.free(hidden);
        const active = try cb.relu(hidden);
        defer cb.free(active);
        return try cb.linear(active, last[2], last[3], last[4], last[5], last[6]);
    }

    /// relu(linear(x) + linear(x)): two branches meeting in one node.
    fn branches(match: *const compute.Match) anyerror!?ops.CT {
        if (decline) return null;
        applied += 1;
        const cb = match.backend();
        const left = try match.args(.linear, 0);
        const right = try match.args(.linear, 1);
        const sum = try match.args(.add, 2);
        try std.testing.expect(sum[1] == compute.chain_value and sum[2] == compute.chain_value);
        const a = try cb.linear(left[1], left[2], left[3], left[4], left[5], left[6]);
        defer cb.free(a);
        const b = try cb.linear(right[1], right[2], right[3], right[4], right[5], right[6]);
        defer cb.free(b);
        const both = try cb.add(a, b);
        defer cb.free(both);
        return try cb.relu(both);
    }

    /// linear(x) + other, where `other` is a free operand.
    fn residual(match: *const compute.Match) anyerror!?ops.CT {
        if (decline) return null;
        applied += 1;
        const cb = match.backend();
        const projection = try match.args(.linear, 0);
        const sum = try match.args(.add, 1);
        try std.testing.expect(sum[1] == compute.chain_value and sum[2] != compute.chain_value);
        const a = try cb.linear(projection[1], projection[2], projection[3], projection[4], projection[5], projection[6]);
        defer cb.free(a);
        return try cb.add(a, sum[2]);
    }

    const rules = [_]compute.Rewrite{
        .{ .name = "mlp", .apply = mlp, .pattern = &.{
            .{ .op = .linear },
            .{ .op = .relu, .inputs = &.{.{ .from = 0 }} },
            .{ .op = .linear, .inputs = &.{.{ .from = 1 }} },
        } },
        .{ .name = "branches", .apply = branches, .pattern = &.{
            .{ .op = .linear },
            .{ .op = .linear },
            .{ .op = .add, .inputs = &.{ .{ .from = 0, .operand = 0 }, .{ .from = 1, .operand = 1 } } },
            .{ .op = .relu, .inputs = &.{.{ .from = 2 }} },
        } },
        .{ .name = "residual", .apply = residual, .pattern = &.{
            .{ .op = .linear },
            .{ .op = .add, .inputs = &.{.{ .from = 0, .operand = 0 }} },
        } },
    };

    /// An MLP, two branches meeting, and a residual whose other operand is
    /// computed between the pattern's two nodes.
    fn forward(cb: *const ops.ComputeBackend, a: std.mem.Allocator) ![]f32 {
        const x = try cb.fromFloat32Shape(&.{ 0.5, -1, 2, 3, 0.25, -0.75 }, &.{ 2, 3 });
        defer cb.free(x);
        const w = try cb.fromFloat32Shape(&.{ 1, -1, 0.5, -2, 0.25, 1, 0, 1, -1 }, &.{ 3, 3 });
        defer cb.free(w);
        const b = try cb.fromFloat32Shape(&.{ 0.1, -0.2, 0.3 }, &.{3});
        defer cb.free(b);
        const mlp_out = blk: {
            const hidden = try cb.linear(x, w, b, 2, 3, 3);
            const active = try cb.relu(hidden);
            cb.free(hidden);
            defer cb.free(active);
            break :blk try cb.linear(active, w, b, 2, 3, 3);
        };
        defer cb.free(mlp_out);
        const branch_out = blk: {
            const left = try cb.linear(mlp_out, w, b, 2, 3, 3);
            const right = try cb.linear(mlp_out, w, b, 2, 3, 3);
            const sum = try cb.add(left, right);
            cb.free(left);
            cb.free(right);
            defer cb.free(sum);
            break :blk try cb.relu(sum);
        };
        defer cb.free(branch_out);
        const projected = try cb.linear(branch_out, w, b, 2, 3, 3);
        const other = try cb.relu(branch_out);
        defer cb.free(other);
        const out = try cb.add(projected, other);
        cb.free(projected);
        defer cb.free(out);
        return cb.toFloat32(out, a);
    }
};

test "plan compute runs backend rewrites of chains and branching subgraphs" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const expected = try TestRewrites.forward(&native.cb, a);
    defer a.free(expected);
    for ([_]bool{ false, true }) |decline| {
        TestRewrites.applied = 0;
        TestRewrites.decline = decline;
        defer TestRewrites.decline = false;
        const plan = try PlanCompute.create(a, native.cb, .{ .fuse = true, .rewrites = &TestRewrites.rules });
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(9);
        const out = try TestRewrites.forward(&cb, a);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
        if (decline) {
            try std.testing.expectEqual(@as(usize, 0), TestRewrites.applied);
            try std.testing.expectEqual(@as(u64, 3), plan.stats.declined_rewrites);
            try std.testing.expectEqual(@as(u64, 0), plan.stats.rewritten_nodes);
        } else {
            try std.testing.expectEqual(@as(usize, 3), TestRewrites.applied);
            try std.testing.expectEqual(@as(u64, 3 + 4 + 2), plan.stats.rewritten_nodes);
        }
    }
}

/// One decode step: write this step's key and value rows into the caches,
/// then attend over every cached row. Nothing reads the writes' results:
/// only their order relative to the attention keeps them.
fn decodeStep(cb: *const ops.ComputeBackend, a: std.mem.Allocator, k_cache: ops.CT, v_cache: ops.CT, step: usize) ![]f32 {
    const heads = 2;
    const dim = 2;
    const width = heads * dim;
    var row: [width]f32 = undefined;
    for (&row, 0..) |*value, i| value.* = @as(f32, @floatFromInt(step + 1)) * 0.25 - @as(f32, @floatFromInt(i)) * 0.1;
    const k = try cb.fromFloat32Shape(&row, &.{ 1, width });
    defer cb.free(k);
    for (&row) |*value| value.* = -value.*;
    const v = try cb.fromFloat32Shape(&row, &.{ 1, width });
    defer cb.free(v);
    try cb.cacheWrite(k_cache, k, step, 1, width);
    try cb.cacheWrite(v_cache, v, step, 1, width);
    const q = try cb.fromFloat32Shape(&.{ 0.5, -0.25, 1, 0.75 }, &.{ 1, width });
    defer cb.free(q);
    const out = try cb.cacheAttention(a, q, k_cache, v_cache, step + 1, 1, heads, heads, dim, true, 0);
    defer cb.free(out);
    return cb.toFloat32(out, a);
}

test "plan compute keeps cache writes in order and leaves adopted caches to their owner" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const capacity = 4;
    const zeros: [capacity * 4]f32 = @splat(0);
    var expected: [3][]f32 = undefined;
    {
        const k_cache = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
        defer native.cb.free(k_cache);
        const v_cache = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
        defer native.cb.free(v_cache);
        for (&expected, 0..) |*slot, step| slot.* = try decodeStep(&native.cb, a, k_cache, v_cache, step);
    }
    defer for (expected) |values| a.free(values);

    // The caches belong to the caller, made on the wrapped backend.
    const k_cache = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
    defer native.cb.free(k_cache);
    const v_cache = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
    defer native.cb.free(v_cache);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    const k_view = try plan.adopt(k_cache);
    defer cb.free(k_view);
    const v_view = try plan.adopt(v_cache);
    defer cb.free(v_view);
    for (expected, 0..) |want, step| {
        const segments = plan.stats.segments;
        plan.begin(key("decode-step", &.{step}));
        const got = try decodeStep(&cb, a, k_view, v_view, step);
        defer a.free(got);
        try plan.end();
        try std.testing.expectEqualSlices(f32, want, got);
        // The writes and the attention are one segment, up to the readback.
        try std.testing.expectEqual(segments + 1, plan.stats.segments);
    }
    // Both caches hold every written row, read back through their owner.
    const k_rows = try native.cb.toFloat32(k_cache, a);
    defer a.free(k_rows);
    try std.testing.expectEqual(@as(f32, 0.75), k_rows[2 * 4]);
    try std.testing.expectEqual(@as(f32, 0), k_rows[3 * 4]);
}

test "plan compute shares recorded plans across plans made per call" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var guides = Guides.init(a);
    defer guides.deinit();
    const Forward = struct {
        input: []const f32,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    for (0..3) |_| {
        const out = (try runOnce(a, native.cb, &guides, 4, .fallback, Forward, Forward{ .input = &input })).?;
        defer a.free(out);
        try std.testing.expectEqualSlices(f32, expected, out);
        try std.testing.expectEqual(@as(usize, 1), guides.count());
    }
}

test "plan compute takes the wrapped backend's tensors with adopt_foreign" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const zeros: [16]f32 = @splat(0);
    const eager_k = try native.cb.fromFloat32Shape(&zeros, &.{ 4, 4 });
    defer native.cb.free(eager_k);
    const eager_v = try native.cb.fromFloat32Shape(&zeros, &.{ 4, 4 });
    defer native.cb.free(eager_v);
    const k_cache = try native.cb.fromFloat32Shape(&zeros, &.{ 4, 4 });
    defer native.cb.free(k_cache);
    const v_cache = try native.cb.fromFloat32Shape(&zeros, &.{ 4, 4 });
    defer native.cb.free(v_cache);
    // Without the option, a tensor that is not the plan's is refused.
    {
        const strict = try PlanCompute.create(a, native.cb, .{});
        defer strict.destroy();
        const cb = strict.backend();
        try std.testing.expectError(error.PlanForeignTensor, decodeStep(&cb, a, k_cache, v_cache, 0));
        strict.abandon();
    }
    const plan = try PlanCompute.create(a, native.cb, .{ .adopt_foreign = true });
    defer plan.destroy();
    const cb = plan.backend();
    for (0..3) |step| {
        const want = try decodeStep(&native.cb, a, eager_k, eager_v, step);
        defer a.free(want);
        plan.begin(key("foreign-step", &.{step}));
        const got = try decodeStep(&cb, a, k_cache, v_cache, step);
        defer a.free(got);
        try plan.end();
        try std.testing.expectEqualSlices(f32, want, got);
    }
}

test "plan compute guides decode steps whose position is a dynamic input" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const capacity = 16;
    const zeros: [capacity * 4]f32 = @splat(0);
    const eager_k = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
    defer native.cb.free(eager_k);
    const eager_v = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
    defer native.cb.free(eager_v);
    const k_cache = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
    defer native.cb.free(k_cache);
    const v_cache = try native.cb.fromFloat32Shape(&zeros, &.{ capacity, 4 });
    defer native.cb.free(v_cache);
    const plan = try PlanCompute.create(a, native.cb, .{ .adopt_foreign = true });
    defer plan.destroy();
    const cb = plan.backend();
    // Positions past the step's own widths (1, 2 and 4), so no unrelated
    // operand equals a dynamic value.
    for (0..12) |step| {
        const want = try decodeStep(&native.cb, a, eager_k, eager_v, step);
        defer a.free(want);
        if (step < 5) {
            plan.begin(key("prefix", &.{step}));
        } else {
            plan.beginDynamic(key("decode", &.{1}), &.{ step, step + 1 });
        }
        const got = try decodeStep(&cb, a, k_cache, v_cache, step);
        defer a.free(got);
        try plan.end();
        try std.testing.expectEqualSlices(f32, want, got);
    }
    // Steps 6 to 11 follow the plan step 5 recorded under one key.
    try std.testing.expectEqual(@as(u64, 6), plan.stats.guided_forwards);
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
}

test "plan compute cache attention with grouped key heads matches causal attention" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const cb = native.cb;
    const rows = 5;
    const heads = 4;
    const kv_heads = 2;
    const dim = 3;
    var q_values: [rows * heads * dim]f32 = undefined;
    var k_values: [rows * kv_heads * dim]f32 = undefined;
    var v_values: [rows * kv_heads * dim]f32 = undefined;
    for (&q_values, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.7);
    for (&k_values, 0..) |*x, i| x.* = @cos(@as(f32, @floatFromInt(i)) * 0.3);
    for (&v_values, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 1.1) + 0.5;
    const q = try cb.fromFloat32Shape(&q_values, &.{ rows, heads * dim });
    defer cb.free(q);
    const k = try cb.fromFloat32Shape(&k_values, &.{ rows, kv_heads * dim });
    defer cb.free(k);
    const v = try cb.fromFloat32Shape(&v_values, &.{ rows, kv_heads * dim });
    defer cb.free(v);
    const reference = try cb.gqaCausalAttention(q, k, v, null, 1, rows, heads, kv_heads, dim);
    defer cb.free(reference);
    const expected = try cb.toFloat32(reference, a);
    defer a.free(expected);
    // Prefill over the whole cache.
    const prefill = try cb.cacheAttention(a, q, k, v, rows, rows, heads, kv_heads, dim, true, 0);
    defer cb.free(prefill);
    const got = try cb.toFloat32(prefill, a);
    defer a.free(got);
    for (expected, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-5);
    // Each decode step: one query row over the rows cached so far.
    for (1..rows + 1) |length| {
        const row = length - 1;
        const q_row = try cb.fromFloat32Shape(q_values[row * heads * dim ..][0 .. heads * dim], &.{ 1, heads * dim });
        defer cb.free(q_row);
        const step = try cb.cacheAttention(a, q_row, k, v, length, 1, heads, kv_heads, dim, true, 0);
        defer cb.free(step);
        const step_values = try cb.toFloat32(step, a);
        defer a.free(step_values);
        for (expected[row * heads * dim ..][0 .. heads * dim], step_values) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-5);
    }
}

test "plan compute passes region attribution through under fallback" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const Attribution = struct {
        var pushes: usize = 0;
        fn push(_: *anyopaque, _: ops.DecoderRuntimeComputeRegion) anyerror!?usize {
            pushes += 1;
            return 0;
        }
        fn pop(_: *anyopaque, _: usize) anyerror!void {}
        fn parallelRows(_: *anyopaque, _: bool) void {}
    };
    vtable.regions.decoder.pushComputeRegion = Attribution.push;
    vtable.regions.decoder.popComputeRegion = Attribution.pop;
    vtable.regions.decoder.setParallelRowKernels = Attribution.parallelRows;
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var guides = Guides.init(a);
    defer guides.deinit();
    const Forward = struct {
        input: []const f32,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            // Model code that labels its stages and picks row kernels.
            var scope = try cb.decoderRuntimePushComputeRegion(.attention);
            defer scope.deinit();
            cb.decoderRuntimeSetParallelRowKernels(true);
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    Attribution.pushes = 0;
    const planned = (try runOnce(a, capable, &guides, 21, .fallback, Forward, Forward{ .input = &input })).?;
    defer a.free(planned);
    try std.testing.expectEqualSlices(f32, expected, planned);
    // The plan answered the attribution itself; the backend's entry was not called.
    try std.testing.expectEqual(@as(usize, 0), Attribution.pushes);
}

test "plan compute falls back to eager when a forward relies on a region" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var guides = Guides.init(a);
    defer guides.deinit();
    const Forward = struct {
        input: []const f32,
        ask_region: bool,
        saw_region: *bool,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            // Model code that takes a fast path when the backend has a frame.
            if (f.ask_region) if (cb.vtable.regions.commands.hasActiveFrame) |active| {
                f.saw_region.* = true;
                _ = active(cb.ptr);
            };
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    var saw = false;
    // A forward that never touches a region runs through the plan.
    const planned = (try runOnce(a, capable, &guides, 11, .fallback, Forward, Forward{ .input = &input, .ask_region = false, .saw_region = &saw })).?;
    defer a.free(planned);
    try std.testing.expectEqualSlices(f32, expected, planned);
    // One that relies on a region the backend has comes back for eager.
    try std.testing.expect((try runOnce(a, capable, &guides, 12, .fallback, Forward, Forward{ .input = &input, .ask_region = true, .saw_region = &saw })) == null);
    try std.testing.expect(saw);
    // Hidden regions (converted models): the same forward sees none and
    // runs through the plan.
    saw = false;
    const converted = (try runOnce(a, capable, &guides, 14, .hidden, Forward, Forward{ .input = &input, .ask_region = true, .saw_region = &saw })).?;
    defer a.free(converted);
    try std.testing.expectEqualSlices(f32, expected, converted);
    try std.testing.expect(!saw);
    const plan = try PlanCompute.create(a, capable, .{});
    defer plan.destroy();
    const cb = plan.backend();
    plan.begin(13);
    const hidden = try Forward.run(.{ .input = &input, .ask_region = true, .saw_region = &saw }, &cb);
    defer a.free(hidden);
    try plan.end();
    try std.testing.expect(!saw);
    try std.testing.expect(plan.usedUnsupported() == null);
}

test "plan compute defers request structs and outlives the caller's copy" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const plan = try PlanCompute.create(a, capable, .{});
    defer plan.destroy();
    const cb = plan.backend();
    const Forward = struct {
        fn second(backend: *const ops.ComputeBackend, hidden: ops.CT) !?ops.CT {
            var ids = [_]u32{1};
            const result = try backend.takeRows(hidden, &ids, 2, 3);
            // The plan holds its own copy from here on.
            ids[0] = 9;
            return result;
        }
        fn run(backend: *const ops.ComputeBackend, allocator: std.mem.Allocator) ![]f32 {
            const hidden = try backend.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6 }, &.{ 2, 3 });
            defer backend.free(hidden);
            const row = (try second(backend, hidden)) orelse return error.TestUnexpectedResult;
            defer backend.free(row);
            return backend.toFloat32(row, allocator);
        }
    };
    for (0..2) |round| {
        plan.begin(3);
        const out = try Forward.run(&cb, a);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, &.{ 4, 5, 6 }, out);
        try std.testing.expectEqual(round + 1, Capable.request_calls);
    }
    // The second forward deferred the request instead of asking at once.
    try std.testing.expectEqual(@as(u64, 1), plan.stats.guided_forwards);
    try std.testing.expectEqual(@as(u64, 3), plan.stats.nodes);
}

test "plan compute exports a plan another instance starts guided from" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);

    const recorder = try PlanCompute.create(a, capable, .{ .profile = true });
    defer recorder.destroy();
    const recorder_cb = recorder.backend();
    try std.testing.expect(try recorder.exportPlan(a, 5) == null);
    recorder.begin(5);
    const expected = try tinyForward(&recorder_cb, a, &input, true);
    defer a.free(expected);
    try recorder.end();
    const bytes = (try recorder.exportPlan(a, 5)).?;
    defer a.free(bytes);

    const timings = try recorder.profile(a);
    defer a.free(timings);
    var timed_nodes: u64 = 0;
    for (timings) |timing| timed_nodes += timing.calls;
    try std.testing.expect(timings.len > 0);
    try std.testing.expectEqual(recorder.stats.nodes - recorder.stats.dead_nodes - 2 * recorder.stats.fused_nodes, timed_nodes);

    const replayer = try PlanCompute.create(a, capable, .{});
    defer replayer.destroy();
    const replayer_cb = replayer.backend();
    try replayer.importPlan(5, bytes);
    replayer.begin(5);
    const out = try tinyForward(&replayer_cb, a, &input, true);
    defer a.free(out);
    try replayer.end();
    try std.testing.expectEqualSlices(f32, expected, out);
    try std.testing.expectEqual(@as(u64, 1), replayer.stats.guided_forwards);
    try std.testing.expectEqual(@as(u64, 0), replayer.stats.divergences);

    var damaged = try a.dupe(u8, bytes);
    defer a.free(damaged);
    damaged[16] ^= 1;
    try std.testing.expectError(error.PlanInterfaceChanged, replayer.importPlan(6, damaged));
    try std.testing.expectError(error.PlanFormat, replayer.importPlan(6, bytes[0 .. bytes.len - 1]));
    try std.testing.expectError(error.PlanFormat, replayer.importPlan(6, "nope"));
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

test "plan compute releases a failed segment's tensors once, after their last reader" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    // The wrapped backend's relu fails, so a segment can fail partway.
    const Failing = struct {
        fn relu(_: *anyopaque, _: ops.CT) anyerror!ops.CT {
            return error.TestInjectedFailure;
        }
    };
    var vtable = native.cb.vtable.*;
    vtable.relu = Failing.relu;
    const plan = try PlanCompute.create(a, .{ .ptr = native.cb.ptr, .vtable = &vtable }, .{});
    defer plan.destroy();
    const cb = plan.backend();
    const x = try cb.fromFloat32Shape(&.{ 1, -2, 3, -4, 5, -6, 7, -8 }, &.{ 2, 4 });
    defer cb.free(x);
    // The segment's first node fails when it runs.
    const failing = try cb.relu(x);
    defer cb.free(failing);
    // A later producer whose output the caller lets go of while a pending
    // consumer still reads it.
    const negated = try cb.sigmoid(x);
    const consumer = try cb.sigmoid(negated);
    defer cb.free(consumer);
    cb.free(negated);
    const joined = try cb.add(failing, consumer);
    defer cb.free(joined);
    // Running the segment fails; every handle is released exactly once.
    try std.testing.expectError(error.TestInjectedFailure, cb.toFloat32(joined, a));
}

test "plan compute asks state-dependent optional entries every time" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    // ensureDeviceResident declines a tensor that is already resident and
    // copies one that is not; here it declines only its first call.
    const State = struct {
        var calls: usize = 0;
        var inner: ops.ComputeBackend = undefined;
        fn ensureDeviceResident(_: *anyopaque, tensor: ops.CT) anyerror!?ops.CT {
            calls += 1;
            if (calls == 1) return null;
            return try inner.relu(tensor);
        }
    };
    State.calls = 0;
    State.inner = native.cb;
    var vtable = native.cb.vtable.*;
    vtable.ensureDeviceResident = State.ensureDeviceResident;
    const plan = try PlanCompute.create(a, .{ .ptr = native.cb.ptr, .vtable = &vtable }, .{});
    defer plan.destroy();
    const cb = plan.backend();
    plan.begin(key("state", &.{1}));
    const x = try cb.fromFloat32Shape(&.{ 1, 2 }, &.{ 1, 2 });
    defer cb.free(x);
    // Same shapes every call: a shape-keyed prediction would answer null.
    var answers: [3]bool = undefined;
    for (&answers) |*answered| {
        const result = try cb.ensureDeviceResident(x);
        answered.* = result != null;
        if (result) |copy| cb.free(copy);
    }
    try plan.end();
    std.debug.print("state-dependent entry: answers {any}, calls {d}\n", .{ answers, State.calls });
    try std.testing.expectEqualSlices(bool, &.{ false, true, true }, &answers);
    try std.testing.expectEqual(@as(usize, 3), State.calls);
}

test "plan compute leaves entries it cannot represent absent or failing" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // Optional entries with operands the plan cannot copy are absent, so
    // callers take their ordinary fallback.
    var absent: usize = 0;
    inline for (compute.unsupported_entries) |entry_name| {
        if (@typeInfo(@FieldType(ops.ComputeBackend.VTable, entry_name)) == .optional) {
            try std.testing.expect(@field(cb.vtable, entry_name) == null);
            absent += 1;
        }
    }
    try std.testing.expect(absent > 0);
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
    _ = layout;
    _ = rewrites;
    _ = arena;
    _ = compute;
}
