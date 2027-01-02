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
pub const Cache = @import("cache.zig").Cache;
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
/// `inference_set_plans`).
pub var host_override: ?bool = null;

/// Whether models that support plan execution use it. On unless a test or a
/// host turns it off.
pub fn requested() bool {
    if (@import("builtin").is_test) {
        if (test_override) |value| return value;
    }
    if (host_override) |value| return value;
    return true;
}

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
        // `ANTFLY_INFERENCE_PLAN_STATS=1` already pays for a request's
        // bookkeeping; timing each entry under the same flag turns `logStats`
        // into a per-op ns breakdown instead of counts alone.
        .profile = stats_requested(),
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
    /// Forwards run through the plan only (`initRequired`): a forward plans
    /// cannot represent fails with `PlanUnsupportedOp` instead of running on
    /// the wrapped backend.
    required: bool = false,
    /// Held by the forward running through the plan. A plan runs one
    /// forward at a time; a concurrent forward on the same model waits for
    /// it (the models that share a session already serialize their device
    /// work, so the wait costs nothing there).
    lock: std.atomic.Mutex = .unlocked,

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

    /// A session whose forwards always run through its plan, for models
    /// with no route off plans. Fails when the plan cannot be made.
    pub fn initRequired(allocator: std.mem.Allocator, backend: ops.ComputeBackend, host_arena: ?*Arena) !Session {
        var options = optionsFor(&backend);
        options.arena = host_arena;
        const plan = try PlanCompute.create(allocator, backend, options);
        return .{ .plan = plan, .eager = backend, .forward = plan.backend(), .required = true };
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
    /// and runs on the wrapped backend. A forward that finds another one in
    /// the plan waits for it: a forward never calls `run` of its own
    /// session.
    pub fn run(self: *Session, plan_key: u64, comptime Forward: type, context: anytype) !@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
        if (self.active() == null) return Forward.run(context, &self.eager);
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        var attempt: usize = 0;
        var taught: usize = if (self.active()) |plan| plan.mispredictions else 0;
        while (self.active()) |plan| : (attempt += 1) {
            plan.begin(plan_key);
            const failure: anyerror = blk: {
                const result = Forward.run(context, &self.forward) catch |err| break :blk err;
                plan.end() catch |err| {
                    Forward.discard(context, result);
                    break :blk err;
                };
                if (stats_requested()) logStats(plan);
                return result;
            };
            plan.abandon();
            // A frame declined during this forward reruns it, whatever error
            // the forward ended with: model code that falls back on an error
            // can turn the declined segment's divergence into another one.
            // A genuine failure recurs on the rerun without a decline.
            if (plan.takeFrameDeclined() and attempt < max_frame_retries) continue;
            switch (failure) {
                error.PlanDiverged => if (!rerunAfterDivergence(plan, &taught, attempt)) return failure,
                // Tensors a model cached through the plan stay valid until
                // `deinit`; only new forwards leave it.
                error.PlanUnsupportedOp => if (self.required) return failure else {
                    self.disabled = true;
                },
                else => return failure,
            }
        }
        return Forward.run(context, &self.eager);
    }
};

/// Run `Forward.run(context, backend)` as the forward named `plan_key`
/// through a plan from `cache` (an idle one kept from an earlier request
/// with the same key, rebound to `backend`, or a new one), guided by what
/// earlier requests recorded. For a backend made per request, where a
/// long-lived `Session` cannot hold the plan. Reruns follow `Session.run`.
/// Null when the forward needs an entry plans cannot represent: nothing of
/// it is kept, and the caller runs it eagerly. `regions` is what the forward
/// sees of the backend's regions: `hidden` for an architecture converted to
/// plans, `fallback` for one that may rely on a region's fast path.
pub fn runOnce(allocator: std.mem.Allocator, backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    const Finish = struct {
        fn keep(_: *PlanCompute, ctx: anytype, forward: *ops.ComputeBackend, result: anytype) !@TypeOf(result) {
            _ = ctx;
            _ = forward;
            return result;
        }
        fn drop(ctx: anytype, forward: *ops.ComputeBackend, result: anytype) void {
            _ = forward;
            Forward.discard(ctx, result);
        }
    };
    return runCached(allocator, backend, cache, plan_key, regions, Forward, context, Finish);
}

/// `runOnce` for a forward whose result is one tensor that outlives it (a
/// resident encoder output handed to later stages): the result comes back
/// as `backend`'s own tensor, detached from the plan, for the caller to free
/// on `backend`. Null when the forward needs an entry plans cannot
/// represent.
pub fn runDetached(allocator: std.mem.Allocator, backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype) !?ops.CT {
    const Finish = struct {
        fn keep(plan: *PlanCompute, ctx: anytype, forward: *ops.ComputeBackend, result: ops.CT) !ops.CT {
            _ = ctx;
            return plan.detach(result) catch |err| {
                forward.free(result);
                return err;
            };
        }
        fn drop(ctx: anytype, forward: *ops.ComputeBackend, result: ops.CT) void {
            _ = ctx;
            forward.free(result);
        }
    };
    return runCached(allocator, backend, cache, plan_key, regions, Forward, context, Finish);
}

/// `runOnce` without recorded segment frames (CUDA graphs): a forward of a
/// few long segments gains nothing from them, and entries that decline
/// inside a capture keep their device paths. Command frames that only batch
/// submissions (Metal) stay; the device arena still replays the forward's
/// allocations.
pub fn runOnceUncaptured(allocator: std.mem.Allocator, backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    const Finish = struct {
        fn keep(_: *PlanCompute, ctx: anytype, forward: *ops.ComputeBackend, result: anytype) !@TypeOf(result) {
            _ = ctx;
            _ = forward;
            return result;
        }
        fn drop(ctx: anytype, forward: *ops.ComputeBackend, result: anytype) void {
            _ = forward;
            Forward.discard(ctx, result);
        }
    };
    return runCachedFramed(allocator, backend, cache, plan_key, regions, Forward, context, Finish, false, false, false);
}

/// `runOnceUncaptured` for one long forward (a prefill of many layers):
/// besides carrying command frames across borrowed attention, it absorbs
/// the forward's `evalTensor` hints (`Options.absorb_eval_tensor`), so the
/// forward streams to the device instead of submitting and waiting per
/// layer.
pub fn runOnceStreamed(allocator: std.mem.Allocator, backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    const Finish = struct {
        fn keep(_: *PlanCompute, ctx: anytype, forward: *ops.ComputeBackend, result: anytype) !@TypeOf(result) {
            _ = ctx;
            _ = forward;
            return result;
        }
        fn drop(ctx: anytype, forward: *ops.ComputeBackend, result: anytype) void {
            _ = forward;
            Forward.discard(ctx, result);
        }
    };
    return runCachedFramed(allocator, backend, cache, plan_key, regions, Forward, context, Finish, false, true, false);
}

/// `runOnceStreamed` for a forward whose inputs are tensors the caller made
/// on `backend` (`Options.adopt_foreign`, named by the order it reads
/// them): a multimodal prompt's assembled embedding rows. The forward must
/// not free them; copy one first to consume it.
pub fn runOnceStreamedAdopting(allocator: std.mem.Allocator, backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    const Finish = struct {
        fn keep(_: *PlanCompute, ctx: anytype, forward: *ops.ComputeBackend, result: anytype) !@TypeOf(result) {
            _ = ctx;
            _ = forward;
            return result;
        }
        fn drop(ctx: anytype, forward: *ops.ComputeBackend, result: anytype) void {
            _ = forward;
            Forward.discard(ctx, result);
        }
    };
    return runCachedFramed(allocator, backend, cache, plan_key, regions, Forward, context, Finish, false, true, true);
}

/// `runDetached` with options the caller chose (from `optionsFor`): a
/// forward that takes the wrapped backend's tensors as inputs
/// (`adopt_foreign`) or brings its own rewrites.
pub fn runDetachedWith(backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, options: compute.Options, comptime Forward: type, context: anytype) !?ops.CT {
    const Finish = struct {
        fn keep(plan: *PlanCompute, ctx: anytype, forward: *ops.ComputeBackend, result: ops.CT) !ops.CT {
            _ = ctx;
            return plan.detach(result) catch |err| {
                forward.free(result);
                return err;
            };
        }
        fn drop(ctx: anytype, forward: *ops.ComputeBackend, result: ops.CT) void {
            _ = ctx;
            forward.free(result);
        }
    };
    return runCachedWith(backend, cache, plan_key, options, Forward, context, Finish, null);
}

/// Options for `runDetachedReplayable` over a long prefill whose
/// per-request inputs are tensors the caller made on `backend` (the
/// streamed, adopting forward of `runOnceStreamedAdopting`), with recorded
/// device frames kept where the backend has them (CUDA graphs), so the
/// forward can relaunch and replay. A backend without recorded frames
/// carries one command frame across the forward (Metal), as
/// `runOnceStreamed` does.
pub fn streamedReplayOptions(backend: *const ops.ComputeBackend) compute.Options {
    var options = optionsFor(backend);
    if (options.frames and backend.vtable.regions.plan_segment.begin == null) options.carry_frames = true;
    options.regions = .hidden;
    options.absorb_eval_tensor = true;
    options.adopt_foreign = true;
    options.foreign_by_order = true;
    options.parallel_row_kernels = false;
    options.share_entry_outcomes = true;
    options.rewrites = rewrites.forConverted(backend);
    return options;
}

/// What a forward replays with (`runDetachedReplayable`).
pub const Replay = struct {
    /// Every tensor of the wrapped backend the forward reads that changes
    /// between requests, in an order the caller keeps.
    inputs: []const ops.CT,
    /// A hash of every host value the forward reads that `plan_key` does
    /// not cover (span lengths, mask contents): a replay never sees them.
    host: u64,
};

/// `runDetachedWith` for a forward that can be replayed whole
/// (`PlanCompute.replay`): once a guided forward with every segment
/// relaunched has recorded a program under `plan_key` and `replay.host`,
/// later requests relaunch its frames over `replay.inputs` without running
/// `Forward.run`. The forward must read nothing per request but
/// `replay.inputs`, host data `replay.host` covers, and model constants.
pub fn runDetachedReplayable(backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, options: compute.Options, comptime Forward: type, context: anytype, replay: Replay) !?ops.CT {
    const Finish = struct {
        fn keep(plan: *PlanCompute, ctx: anytype, forward: *ops.ComputeBackend, result: ops.CT) !ops.CT {
            _ = ctx;
            const inner = plan.detach(result) catch |err| {
                forward.free(result);
                return err;
            };
            plan.finishReplayRecording(inner);
            return inner;
        }
        fn drop(ctx: anytype, forward: *ops.ComputeBackend, result: ops.CT) void {
            _ = ctx;
            forward.free(result);
        }
    };
    return runCachedWith(backend, cache, plan_key, options, Forward, context, Finish, replay);
}

fn runCached(allocator: std.mem.Allocator, backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype, comptime Finish: type) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    return runCachedFramed(allocator, backend, cache, plan_key, regions, Forward, context, Finish, true, false, false);
}

/// The options `runDetached(.hidden)` runs a converted architecture's
/// forward with, for callers that pass options themselves
/// (`runDetachedReplayable`).
pub fn convertedOptionsFor(backend: *const ops.ComputeBackend) Options {
    var options = optionsFor(backend);
    options.regions = .hidden;
    options.parallel_row_kernels = false;
    options.share_entry_outcomes = true;
    options.rewrites = rewrites.forConverted(backend);
    return options;
}

fn runCachedFramed(allocator: std.mem.Allocator, backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, regions: compute.RegionPolicy, comptime Forward: type, context: anytype, comptime Finish: type, frames: bool, streamed: bool, foreign: bool) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    _ = allocator;
    var options = optionsFor(&backend);
    if (!frames and backend.vtable.regions.plan_segment.begin != null) options.frames = false;
    // Without recorded segment frames, command frames carry across borrowed
    // attention (Metal): one frame streams the forward instead of one each
    // way around every attention layer.
    if (!frames and options.frames and backend.vtable.regions.plan_segment.begin == null) options.carry_frames = true;
    options.regions = regions;
    options.absorb_eval_tensor = streamed;
    // Inputs a caller made on the wrapped backend, named by the order the
    // forward reads them, so every request replays one recording.
    options.adopt_foreign = foreign;
    options.foreign_by_order = foreign;
    // The resident encoders run here, and their eager forwards take no
    // parallel row kernels: a planned one-text all-MiniLM-L6-v2 request on
    // Metal (15 rows) otherwise took the four-row GEMV and differed from the
    // eager embedding in the last bits.
    options.parallel_row_kernels = false;
    // A forward retries once after a wrong guess, so a new shape may defer
    // entries the model answered at every other shape.
    options.share_entry_outcomes = true;
    if (regions == .hidden) options.rewrites = rewrites.forConverted(&backend);
    return runCachedWith(backend, cache, plan_key, options, Forward, context, Finish, null);
}

fn runCachedWith(backend: ops.ComputeBackend, cache: *Cache, plan_key: u64, options: compute.Options, comptime Forward: type, context: anytype, comptime Finish: type, replay: ?Replay) !?@typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload {
    const timed = stats_requested();
    var marks: [4]u64 = @splat(0);
    if (timed) marks[0] = platform.time.monotonicNs();
    const plan = try cache.checkout(plan_key, backend, options);
    if (timed) marks[1] = platform.time.monotonicNs();
    // Kept for the next request only after a forward that finished through
    // it; a failed or unsupported forward drops the plan.
    var keep = false;
    defer {
        const before_checkin = if (timed) platform.time.monotonicNs() else 0;
        if (keep) cache.checkin(plan_key, plan) else cache.discard(plan);
        if (timed) {
            const now = platform.time.monotonicNs();
            std.log.info("plan request us: checkout={d} forward={d} end={d} checkin={d}", .{ (marks[1] -| marks[0]) / 1000, (marks[2] -| marks[1]) / 1000, (marks[3] -| marks[2]) / 1000, (now -| before_checkin) / 1000 });
        }
    }
    if (comptime @typeInfo(@typeInfo(@TypeOf(Forward.run)).@"fn".return_type.?).error_union.payload == ops.CT) if (replay) |given| {
        if (try plan.replay(plan_key, given.host, given.inputs)) |result| {
            if (timed) marks[2] = platform.time.monotonicNs();
            if (timed) marks[3] = marks[2];
            if (stats_requested()) logStats(plan);
            keep = true;
            return result;
        }
        plan.setReplayInputs(PlanCompute.replayKey(plan_key, given.host), given.inputs);
    };
    defer plan.clearReplayInputs();
    var forward = plan.backend();
    forward.execution_control = backend.execution_control;
    var attempt: usize = 0;
    var taught = plan.mispredictions;
    while (true) : (attempt += 1) {
        plan.begin(plan_key);
        const failure: anyerror = blk: {
            const result = Forward.run(context, &forward) catch |err| break :blk err;
            if (timed) marks[2] = platform.time.monotonicNs();
            plan.end() catch |err| {
                Finish.drop(context, &forward, result);
                break :blk err;
            };
            if (timed) marks[3] = platform.time.monotonicNs();
            // A region the model relies on: its eager run keeps the fast path.
            if (plan.usedUnsupported() != null) {
                Finish.drop(context, &forward, result);
                break :blk error.PlanUnsupportedOp;
            }
            const finished = try Finish.keep(plan, context, &forward, result);
            if (stats_requested()) {
                logStats(plan);
                std.log.info("plan cache: {d} hits, {d} misses, {d} evictions, {d} idle ({d} bytes), {d} guides ({d} bytes)", .{ cache.stats.hits, cache.stats.misses, cache.stats.evictions, cache.idleCount(), cache.idleBytes(), cache.guides.count(), cache.guides.bytes() });
            }
            keep = true;
            return finished;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < max_frame_retries) continue;
        switch (failure) {
            error.PlanDiverged => if (!rerunAfterDivergence(plan, &taught, attempt)) return failure,
            error.PlanUnsupportedOp => {
                cache.last_unsupported = plan.unsupported;
                if (stats_requested()) std.log.info("plan: unsupported entry {s}", .{plan.unsupported orelse "?"});
                return null;
            },
            else => return failure,
        }
    }
}

/// For a model with no route off plans: the result of a `runOnce` family
/// call, or `PlanUnsupportedOp` naming the entry the plan could not
/// represent, instead of running the forward on the wrapped backend.
pub fn requireSupported(cache: *const Cache, comptime what: []const u8, result: anytype) !@typeInfo(@TypeOf(result)).optional.child {
    if (result) |value| return value;
    std.log.warn("plan: " ++ what ++ " needs entry {s}, which plans cannot represent", .{cache.last_unsupported orelse "?"});
    return error.PlanUnsupportedOp;
}

/// Whether a forward that ended in `PlanDiverged` runs again: always after
/// its first attempt, and after a later one only when that attempt guessed
/// another optional entry wrong (`PlanCompute.mispredictions`). A new shape
/// can mispredict several entries (each declines at its own row bound), and
/// each is asked from then on, so every rerun gets further; a divergence
/// that taught nothing recurs and fails.
fn rerunAfterDivergence(plan: *const PlanCompute, taught: *usize, attempt: usize) bool {
    const learned = plan.mispredictions != taught.*;
    taught.* = plan.mispredictions;
    if (stats_requested()) std.log.info("plan: diverged on attempt {d} ({d} mispredictions, declined {s})", .{ attempt, plan.mispredictions, if (plan.declined_op) |op| @tagName(op) else "-" });
    return attempt == 0 or (learned and attempt < max_divergence_retries);
}

/// Reruns after divergences that each taught a new optional-entry outcome.
pub const max_divergence_retries = 64;

/// `ANTFLY_INFERENCE_PLAN_STATS=1` logs each per-request plan's counts.
pub fn stats_requested() bool {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return false;
    return std.mem.eql(u8, value, "1");
}

pub fn logStats(plan: *const PlanCompute) void {
    const stats = plan.stats;
    std.log.info("plan: {d} forwards ({d} guided, {d} diverged), {d} segments, {d} nodes, {d} eager calls, {d} fused, {d} rewritten, {d} dead, {d} as one submission ({d} relaunched), {d} declined, {d} shared answers", .{ stats.forwards, stats.guided_forwards, stats.divergences, stats.segments, stats.nodes, stats.eager_calls, stats.fused_nodes, stats.rewritten_nodes, stats.dead_nodes, stats.frames, stats.relaunched, stats.declined_frames, stats.shared_answers });
    if (stats.replay_programs != 0 or stats.replays != 0 or stats.replay_misses != 0 or stats.replay_refused != 0)
        std.log.info("plan replay: {d} programs, {d} replays, {d} misses, {d} refused (last: {s})", .{ stats.replay_programs, stats.replays, stats.replay_misses, stats.replay_refused, plan.replay_refusal });
    std.log.info("plan ML IR compiled={d} reused={d} tensor={d} groups={d} opaque={d}", .{ stats.ir_compilations, stats.ir_reuses, stats.ir_tensor_calls, stats.ir_group_calls, stats.ir_backend_calls });
    if (plan.options.profile) std.log.info("plan host us: forward={d} flush={d} prepare={d} match={d} rewrite={d} (slots {d}) submit={d} record={d} eager={d} exec={d} free={d} relaunch={d} frame_begin={d} pre={d} post={d}", .{ stats.forward_ns / 1000, stats.flush_ns / 1000, stats.prepare_ns / 1000, stats.match_ns / 1000, stats.rewrite_ns / 1000, stats.slot_ns / 1000, stats.submit_ns / 1000, stats.record_ns / 1000, stats.eager_ns / 1000, stats.exec_ns / 1000, stats.free_ns / 1000, stats.relaunch_ns / 1000, stats.frame_begin_ns / 1000, stats.pre_ns / 1000, stats.post_ns / 1000 });
    if (plan.declined_error) |err| {
        std.log.info("plan: last declined frame: {s} at {s}", .{ @errorName(err), if (plan.declined_op) |op| @tagName(op) else "submit" });
    }
    if (plan.relaunch_blocked) |op| {
        std.log.info("plan: last segment kept from relaunch by {s} ({d} with changing host data)", .{ @tagName(op), stats.unstable_frames });
    }
    for (plan.eager_by_op, 0..) |calls, at| {
        if (calls != 0) std.log.info("plan: segment break {s} x{d}", .{ @tagName(@as(compute.Op, @fromBackingInt(@intCast(at)))), calls });
    }
    if (plan.profile(plan.allocator)) |entries| {
        defer plan.allocator.free(entries);
        for (entries) |entry| std.log.info("plan: op {s} x{d} {d}ns", .{ @tagName(entry.op), entry.calls, entry.ns });
    } else |_| {}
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

/// A projection of row `start` of the input: the row is a declared step
/// operand of `sliceRows2D` (`traits.stepOperands`), every other scalar is
/// the same at each step.
fn stepForward(cb: *const ops.ComputeBackend, a: std.mem.Allocator, input: []const f32, start: usize) ![]f32 {
    const whole = try cb.fromFloat32Shape(input, &.{ 3, 2 });
    defer cb.free(whole);
    const x = try cb.sliceRows2D(a, whole, start, 1, 2);
    defer cb.free(x);
    const weight = try cb.fromFloat32Shape(&.{ 1, -1, 0.5, -2, 0.25, 1, 0, 1 }, &.{ 4, 2 });
    defer cb.free(weight);
    const bias = try cb.fromFloat32Shape(&.{ 0.1, -0.2, 0.3, -0.4 }, &.{4});
    defer cb.free(bias);
    const hidden = try cb.linear(x, weight, bias, 1, 2, 4);
    defer cb.free(hidden);
    const active = try cb.relu(hidden);
    defer cb.free(active);
    const again = try cb.relu(active);
    defer cb.free(again);
    return cb.toFloat32(again, a);
}

/// A readout-update-shaped step of tiny calls: an upload, a product, a host
/// read of it, a second upload, a contraction, an update of a foreign weight
/// and two small host reads. The work is negligible, so the time is the
/// host's per call.
fn overheadStep(cb: *const ops.ComputeBackend, a: std.mem.Allocator, weight: ops.CT, x: []const f32, rows: usize, width: usize, options: usize) !f32 {
    const r: i64 = @intCast(rows);
    const w: i64 = @intCast(width);
    const o: i64 = @intCast(options);
    const input = try cb.fromFloat32Shape(x, &.{ @intCast(rows), @intCast(width) });
    defer cb.free(input);
    const logits = try cb.primDotGeneral(input, weight, &.{ r, w }, &.{ o, w }, &.{1}, &.{1}, &.{}, &.{});
    defer cb.free(logits);
    const values = try cb.toFloat32(logits, a);
    defer a.free(values);
    for (values) |*v| v.* = 0.01 * v.*;
    const dy = try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(options) });
    defer cb.free(dy);
    const dw = try cb.primDotGeneral(dy, input, &.{ r, o }, &.{ r, w }, &.{0}, &.{0}, &.{}, &.{});
    defer cb.free(dw);
    const squared = try cb.multiply(dw, dw);
    defer cb.free(squared);
    const moved = try cb.add(weight, dw);
    defer cb.free(moved);
    const updated = try cb.relu(moved);
    defer cb.free(updated);
    const norm = try cb.toFloat32(squared, a);
    defer a.free(norm);
    const check = try cb.toFloat32(updated, a);
    defer a.free(check);
    return norm[0] + check[0];
}

test "plan compute overhead of a small training-shaped step" {
    if (!platform.env.getenvBoolDefault("ANTFLY_PLAN_OVERHEAD_BENCH", false)) return error.SkipZigTest;
    const a = std.heap.c_allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const rows = 8;
    const width = 16;
    const options = 4;
    var weight_values: [options * width]f32 = undefined;
    for (&weight_values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)));
    const weight = try native.cb.fromFloat32Shape(&weight_values, &.{ options, width });
    defer native.cb.free(weight);
    var x: [rows * width]f32 = undefined;
    const steps: usize = platform.env.getenvUsize("ANTFLY_PLAN_OVERHEAD_STEPS") orelse 2000;
    var options_plan = optionsFor(&native.cb);
    options_plan.adopt_foreign = true;
    options_plan.earlier_by_order = true;
    options_plan.frames = false;
    options_plan.device_arena = false;
    options_plan.profile = stats_requested();
    const plan = try PlanCompute.create(a, native.cb, options_plan);
    defer plan.destroy();
    const planned = plan.backend();
    var times: [2][3]u64 = undefined;
    var sums: [2]f32 = .{ 0, 0 };
    for (0..3) |rep| for (0..2) |arm| {
        const start = platform.time.monotonicNs();
        for (0..steps) |index| {
            for (&x, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i + index)));
            if (arm == 1) plan.beginHostInputs(0x6f76657268656164);
            const value = try overheadStep(if (arm == 1) &planned else &native.cb, a, weight, &x, rows, width, options);
            if (arm == 1) try plan.end();
            if (rep == 0) sums[arm] += value;
        }
        times[arm][rep] = platform.time.monotonicNs() - start;
    };
    try std.testing.expectEqual(@as(u32, @bitCast(sums[0])), @as(u32, @bitCast(sums[1])));
    for (&times) |*arm| std.mem.sort(u64, arm, {}, std.sort.asc(u64));
    const per = [2]f64{ @as(f64, @floatFromInt(times[0][1])) / @as(f64, @floatFromInt(steps)) / 1000, @as(f64, @floatFromInt(times[1][1])) / @as(f64, @floatFromInt(steps)) / 1000 };
    std.debug.print("plan_overhead_bench steps={d} direct_us={d:.2} planned_us={d:.2} overhead_us={d:.2} (11 calls, 4 host reads a step)\n", .{ steps, per[0], per[1], per[1] - per[0] });
    if (stats_requested()) printProfile(plan, 3 * steps);
}

/// The plan's host profile per forward, printed (test runners drop
/// `std.log.info`).
pub fn printProfile(plan: *const PlanCompute, forwards: usize) void {
    const st = plan.stats;
    const n: f64 = @floatFromInt(@max(forwards, 1));
    const us = struct {
        fn of(ns: u64, count: f64) f64 {
            return @as(f64, @floatFromInt(ns)) / count / 1000;
        }
    }.of;
    std.debug.print("plan_profile per forward (us): forward={d:.2} record={d:.2} eager={d:.2} flush={d:.2} (prepare={d:.2} match={d:.2} pre={d:.2} exec={d:.2} post={d:.2} free={d:.2}) segments={d:.2} nodes={d:.2} eager_calls={d:.2} guided={d}/{d} divergences={d} ir_compilations={d}\n", .{
        us(st.forward_ns, n),                     us(st.record_ns, n),                   us(st.eager_ns, n),                          us(st.flush_ns, n), us(st.prepare_ns, n), us(st.match_ns, n), us(st.pre_ns, n),   us(st.exec_ns, n), us(st.post_ns, n), us(st.free_ns, n),
        @as(f64, @floatFromInt(st.segments)) / n, @as(f64, @floatFromInt(st.nodes)) / n, @as(f64, @floatFromInt(st.eager_calls)) / n, st.guided_forwards, st.forwards,          st.divergences,     st.ir_compilations,
    });
}

test "plan compute abandon runs the calls made before the forward began" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // Recorded between forwards (a trainer's startup upload), then a forward
    // that reads it fails.
    const weight = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
    defer cb.free(weight);
    const doubled = try cb.add(weight, weight);
    defer cb.free(doubled);
    plan.begin(key("abandoned", &.{2}));
    const lost = try cb.relu(doubled);
    cb.free(lost);
    plan.abandon();
    const values = try cb.toFloat32(doubled, a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 2, 4, 6, 8 }, values);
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
    try std.testing.expectEqual(1, plan.stats.ir_compilations);
    try std.testing.expectEqual(1, plan.stats.ir_reuses);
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
    try std.testing.expectEqual(2, plan.stats.ir_compilations);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.divergences);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.guided_forwards);
}

test "plan compute leaves a consumed operand's tensor to the entry's result" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // Twice: the second forward follows the first one's recorded sequence.
    for (0..2) |_| {
        plan.begin(key("consume", &.{3}));
        const left = try cb.fromFloat32Shape(&.{ 1, 2, 3 }, &.{3});
        const right = try cb.fromFloat32Shape(&.{ 1, 1, 1 }, &.{3});
        // Native subtracts in place and returns its left operand.
        const difference = (try cb.subtractConsumeLeft(left, right)) orelse return error.SkipZigTest;
        // The caller frees its operand handles, as `qwen3RerankerDifferenceRows`
        // does when the result is not one of them.
        if (difference != left) cb.free(left);
        cb.free(right);
        const values = try cb.toFloat32(difference, a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 0, 1, 2 }, values);
        cb.free(difference);
        try plan.end();
    }
}

test "plan compute rebinds live tensor instructions and changes roots under one key" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{ .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    for (0..3) |i| {
        const x: f32 = @floatFromInt(i + 1);
        plan.begin(11);
        const input = try cb.fromFloat32Shape(&.{ -1, x }, &.{ 1, 2 });
        const w = try cb.fromFloat32Shape(&.{ 1, 2 }, &.{ 1, 2 });
        const y = try cb.linearNoBias(input, w, 1, 2, 1);
        cb.free(w);
        cb.free(input);
        const active = try cb.relu(y);
        cb.free(y);
        const doubled = try cb.add(active, active);
        if (i == 2) cb.free(doubled);
        const result = try cb.toFloat32(if (i == 2) active else doubled, a);
        defer a.free(result);
        try std.testing.expectEqual((2 * x - 1) * @as(f32, if (i == 2) 1 else 2), result[0]);
        cb.free(active);
        if (i != 2) cb.free(doubled);
        try plan.end();
    }
    try std.testing.expectEqual(1, plan.stats.ir_reuses);
    try std.testing.expectEqual(2, plan.stats.ir_compilations);
    try std.testing.expectEqual(8, plan.stats.ir_tensor_calls);
    try std.testing.expectEqual(1, plan.stats.dead_nodes);
}

test "plan compute binds resident weights and dynamic rows without capturing parameters" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{ .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    const data = [_]f32{ 1, 2, 3, 4, 5, 6 };
    for (1..4) |rows| {
        const v: f32 = @floatFromInt(rows);
        const dims = [_]i32{ @intCast(rows), 2 };
        const raw = try native.cb.fromFloat32Shape(data[0 .. 2 * rows], &dims);
        defer native.cb.free(raw);
        const w = try native.cb.fromFloat32Shape(&.{ 1, v, -1, 0 }, &.{ 2, 2 });
        defer native.cb.free(w);
        const scale = try native.cb.fromFloat32Shape(&.{ v, 1 }, &.{2});
        defer native.cb.free(scale);
        const y = try native.cb.linearNoBias(raw, w, rows, 2, 2);
        defer native.cb.free(y);
        const norm = try native.cb.rmsNorm(y, scale, 2, v * 0.01);
        defer native.cb.free(norm);
        const expected = try native.cb.toFloat32(norm, a);
        defer a.free(expected);
        plan.begin(39);
        const x = try plan.adopt(raw);
        const m = try plan.adopt(w);
        const gamma = try plan.adopt(scale);
        const projected = try cb.linearNoBias(x, m, rows, 2, 2);
        cb.free(x);
        cb.free(m);
        const result = try cb.rmsNorm(projected, gamma, 2, v * 0.01);
        cb.free(gamma);
        cb.free(projected);
        const output = try cb.toFloat32(result, a);
        defer a.free(output);
        cb.free(result);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, output);
    }
    try std.testing.expectEqual(1, plan.stats.ir_compilations);
    try std.testing.expectEqual(2, plan.stats.ir_reuses);
    try std.testing.expectEqual(6, plan.stats.ir_tensor_calls);
}

test "plan compute discards construction memory after a long unreachable chain" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    for (0..2) |_| {
        plan.begin(37);
        var value = try cb.fromFloat32Shape(&.{1}, &.{1});
        for (0..512) |_| {
            const next = try cb.relu(value);
            cb.free(value);
            value = next;
        }
        cb.free(value);
        try plan.end();
        try std.testing.expectEqual(0, plan.scratch.queryCapacity());
    }
    try std.testing.expectEqual(1026, plan.stats.dead_nodes);
    try std.testing.expectEqual(1, plan.stats.ir_reuses);
}

test "plan compute guards shared tensor schedules by arithmetic mode" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var guides = Guides.init(a);
    defer guides.deinit();
    for ([_]ops.GraphDType{ .f32, .bf16, .f16, .f64 }) |dtype| {
        var backend = native.cb;
        backend.arithmetic_publication_dtype = dtype;
        const typed = dtype != .f64;
        const plan = try PlanCompute.create(a, backend, .{ .guides = &guides, .capture_listing = true, .fuse = false });
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(43);
        const input = try cb.fromFloat32Shape(&.{ -1, 2 }, &.{2});
        const out = try cb.relu(input);
        cb.free(input);
        const values = try cb.toFloat32(out, a);
        defer a.free(values);
        cb.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, &.{ 0, 2 }, values);
        try std.testing.expectEqual(1, plan.stats.ir_compilations);
        try std.testing.expectEqual(0, plan.stats.ir_reuses);
        try std.testing.expectEqual(@as(u64, @intFromBool(typed)), plan.stats.ir_tensor_calls);
        try std.testing.expectEqual(if (typed) @as(u64, 0) else 2, plan.stats.ir_backend_calls);
        try std.testing.expect(std.mem.indexOf(u8, plan.listing(), if (typed) "fused_relu" else "fused_backend_call") != null);
    }
}

test "plan compute preserves explicit BF16 and FP16 rounding across rebinds" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{ .capture_listing = true, .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    for ([_]ops.GraphDType{ .bf16, .f16 }) |dtype| {
        for (0..4) |iteration| {
            plan.begin(8);
            const sign: f32 = if (iteration % 2 == 0) 1 else -1;
            const x = try cb.fromFloat32Shape(&.{sign * 1.002}, &.{1});
            defer cb.free(x);
            const y = (try cb.tryConvertDType(x, dtype)).?;
            defer cb.free(y);
            const z = (try cb.tryConvertDType(y, .f32)).?;
            defer cb.free(z);
            const values = try cb.toFloat32(z, a);
            defer a.free(values);
            try plan.end();
            try std.testing.expectEqual(sign * @as(f32, if (dtype == .bf16) 1 else 1.001953125), values[0]);
        }
        try std.testing.expectEqual(2, std.mem.count(u8, plan.listing(), "convert_dtype"));
    }
    try std.testing.expect(plan.stats.ir_reuses > 0);
}

test "plan compute rebinds paged requests synchronously and honors failed writes" {
    const Probe = struct {
        var calls: usize = 0;
        var inner: ops.ComputeBackend = undefined;
        fn run(_: *anyopaque, q: ops.CT, k: ops.CT, v: ops.CT, bias: ?ops.CT, ctx: ops.AttentionContext, b: usize, h: usize, kv: usize, d: usize) anyerror!ops.CT {
            const i = calls;
            calls += 1;
            try std.testing.expect(b == 1 and h == 2 and kv == 1 and d == 2);
            try std.testing.expect(ctx.layer_index == i and ctx.skip_kv_write == (i % 2 == 1));
            try std.testing.expect(ctx.mode == .paged_decode and ctx.kv_sequence_len == i + 3);
            try std.testing.expect(ctx.attn_or_mask.?[0] == i and ctx.sliding_window == i);
            try std.testing.expect(ctx.attention_sink.per_head_tensor.? == k and k == v and bias.? == q);
            if (i == 2) return error.InvalidPagedKvBatch;
            return inner.relu(q);
        }
    };
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    Probe.calls = 0;
    Probe.inner = native.cb;
    var vt = native.cb.vtable.*;
    vt.gqaPagedAttention = Probe.run;
    const planner = try PlanCompute.create(a, .{ .ptr = native.cb.ptr, .vtable = &vt }, .{ .capture_listing = true, .frames = true });
    defer planner.destroy();
    const cb = planner.backend();
    for (0..4) |i| {
        planner.begin(45);
        var mask = [_]u8{@intCast(i)};
        const q = try cb.fromFloat32Shape(&.{ 1, -2, 3, -4 }, &.{ 1, 4 });
        defer cb.free(q);
        const k = try cb.fromFloat32Shape(&.{ 1, 2 }, &.{ 1, 2 });
        defer cb.free(k);
        const result = cb.gqaPagedAttention(q, k, k, q, .{ .mode = .paged_decode, .attn_or_mask = &mask, .attention_sink = .{ .per_head_tensor = k }, .total_sequence_len = i + 3, .query_sequence_len = 1, .kv_sequence_len = i + 3, .skip_kv_write = i % 2 == 1, .layer_index = i, .sliding_window = i }, 1, 2, 1, 2);
        mask[0] = 255;
        try std.testing.expectEqual(i + 1, Probe.calls);
        if (i == 2) try std.testing.expectError(error.InvalidPagedKvBatch, result) else cb.free(try result);
        try planner.end();
        try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "gqaPagedAttention") != null);
        try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "fused_gqa_causal_attention") != null);
    }
    try std.testing.expectEqual(0, planner.stats.ir_backend_calls);
    try std.testing.expectEqual(6, planner.stats.ir_reuses);
}

test "plan compute segmented attention rebinds visibility and permits late declines" {
    const Probe = struct {
        var calls: usize = 0;
        var inner: ops.ComputeBackend = undefined;
        fn run(_: *anyopaque, q: ops.CT, _: ops.CT, v: ops.CT, request: *const ops.SegmentAttentionGrouped) anyerror!?ops.CT {
            const i = calls;
            calls += 1;
            try std.testing.expectEqual(@as(i32, @intCast(i)), request.visibility.query_positions[0]);
            try std.testing.expect(request.bf16_probability == (i % 2 == 0));
            try std.testing.expectEqual(@as(f32, @floatFromInt(i + 1)), request.score_scale);
            try std.testing.expect(request.metadata.? == v);
            if (i == 1) return null;
            if (i == 2) return error.InvalidAttentionShape;
            return inner.add(q, v);
        }
        fn decline(_: *anyopaque, _: ops.CT, _: ops.CT, _: ops.CT, _: *const ops.SegmentAttention) anyerror!?ops.CT {
            return null;
        }
    };
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    Probe.calls = 0;
    Probe.inner = native.cb;
    var vt = native.cb.vtable.*;
    vt.segmentAttentionGrouped = Probe.run;
    vt.segmentAttention = Probe.decline;
    const planner = try PlanCompute.create(a, .{ .ptr = native.cb.ptr, .vtable = &vt }, .{ .capture_listing = true, .frames = true });
    defer planner.destroy();
    const cb = planner.backend();
    for (0..4) |i| {
        planner.begin(46);
        const q = try cb.fromFloat32Shape(&.{ 1, 2 }, &.{ 1, 2 });
        defer cb.free(q);
        const kv = try cb.fromFloat32Shape(&.{ 3, 4 }, &.{ 1, 2 });
        defer cb.free(kv);
        var pos = [_]i32{@intCast(i)};
        const visibility = ops.SegmentAttention{ .ranges = &.{ 0, 1, 0, 0, 0, 0 }, .query_positions = &pos, .key_positions = &pos, .queries = 1, .keys = 1, .num_heads = 1, .head_dim = 2 };
        const result = cb.vtable.segmentAttentionGrouped.?(cb.ptr, q, kv, kv, &.{ .visibility = visibility, .metadata = kv, .num_kv_heads = 1, .score_scale = @floatFromInt(i + 1), .bf16_probability = i % 2 == 0 });
        pos[0] = 100;
        try std.testing.expectEqual(i + 1, Probe.calls);
        switch (i) {
            1 => try std.testing.expect((try result) == null),
            2 => try std.testing.expectError(error.InvalidAttentionShape, result),
            else => cb.free((try result).?),
        }
        const out = try cb.segmentAttention(a, q, kv, kv, &visibility);
        defer cb.free(out);
        const actual = try cb.toFloat32(out, a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, &.{ 3, 4 }, actual);
        try planner.end();
        try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "fused_segment_attention") != null);
    }
    try std.testing.expectEqual(8, planner.stats.ir_tensor_calls);
    try std.testing.expect(planner.stats.ir_reuses > 0);
}

test "plan compute schedules all six local relative attention operands" {
    const Run = struct {
        fn run(cb: *const ops.ComputeBackend) !ops.CT {
            const p = ops.Gemma4AudioLocalAttentionParams{ .rows = 5, .hidden = 4, .heads = 2, .head_dim = 2, .chunk = 2, .context_left = 3, .context = 4, .k_scale = 0.7, .logit_cap = 50, .invalid_value = -1e9, .exclude_farthest_key = true };
            const x = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20 }, &.{ 5, 4 });
            defer cb.free(x);
            const rel = try cb.fromFloat32Shape(&.{ 0.1, -0.2, 0.3, 0.4, -0.3, 0.2, -0.1, 0.1, 0.2, -0.4, 0.3, 0.1 }, &.{ 3, 4 });
            defer cb.free(rel);
            const scale = try cb.fromFloat32Shape(&.{ 0.7, 0.9 }, &.{2});
            defer cb.free(scale);
            const mask = try cb.fromFloat32Shape(&.{ 1, 1, 0, 1, 1 }, &.{5});
            defer cb.free(mask);
            return (try cb.gemma4AudioLocalAttention(x, x, x, rel, scale, mask, p)) orelse return error.UnsupportedPrimitiveOp;
        }
        fn eval(cb: *const ops.ComputeBackend) ![]f32 {
            const out = try run(cb);
            defer cb.free(out);
            return cb.toFloat32(out, std.testing.allocator);
        }
    };
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const expected = try Run.eval(&native.cb);
    defer a.free(expected);
    const planner = try PlanCompute.create(a, native.cb, .{ .capture_listing = true, .frames = false });
    defer planner.destroy();
    const cb = planner.backend();
    for (0..3) |_| {
        planner.begin(47);
        const actual = try Run.eval(&cb);
        defer a.free(actual);
        try planner.end();
        try std.testing.expectEqualSlices(f32, expected, actual);
    }
    try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "localRelativeAttention") != null);
    try std.testing.expect(planner.stats.ir_reuses > 0);

    // Semantic recording decomposes the same operation into graph math.
    var tracer = @import("../graph/tracing_compute.zig").TracingCompute.init(a);
    defer tracer.deinit();
    const recorder = try tracer.record(a, 47, null);
    defer recorder.destroy();
    const recording = recorder.backend();
    const output = try Run.run(&recording);
    defer recording.free(output);
    try recorder.end();
    const last = try tracer.markOutput(try recorder.borrow(output));
    const graph = tracer.getGraph();
    try std.testing.expect(graph.node(last).op == .where_select);
    for (0..graph.nodeCount()) |id| try std.testing.expect(graph.node(@intCast(id)).op != .fused_backend_call);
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

test "plan compute keeps a weight prefetch hint inside the pending segment" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    const Forward = struct {
        fn run(backend: *const ops.ComputeBackend, allocator: std.mem.Allocator) ![]f32 {
            const x = try backend.fromFloat32Shape(&.{ 1, -2, 3, -4 }, &.{ 2, 2 });
            defer backend.free(x);
            const first = try backend.relu(x);
            defer backend.free(first);
            // A decode layer hints its next weights between its calls.
            backend.prefetchWeightHint("model.layers.1.mlp.down_proj.weight", 64);
            const second = try backend.add(first, first);
            defer backend.free(second);
            return backend.toFloat32(second, allocator);
        }
    };
    plan.begin(3);
    const values = try Forward.run(&cb, a);
    defer a.free(values);
    try plan.end();
    try std.testing.expectEqualSlices(f32, &.{ 2, 0, 6, 0 }, values);
    // One segment, ended by the readback: the hint did not end one.
    try std.testing.expectEqual(@as(u64, 1), plan.stats.segments);
    try std.testing.expectEqual(@as(u64, 0), plan.eager_by_op[@backingInt(compute.Op.prefetchWeightHint)]);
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

test "plan compute hands a pipelined frame over before its predecessor is waited for" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    const Log = struct {
        var events: [32]u8 = undefined;
        var count: usize = 0;
        fn note(event: u8) void {
            if (count < events.len) events[count] = event;
            count += 1;
        }
        fn ahead(_: *anyopaque) void {
            note('a');
        }
        fn wait(_: *anyopaque) anyerror!void {
            note('w');
        }
        fn submit(ctx: *anyopaque) anyerror!void {
            note('s');
            return Capable.submitAndWaitFrame(ctx);
        }
    };
    Log.count = 0;
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    vtable.regions.commands.submitFrame = Log.submit;
    vtable.regions.commands.waitSubmittedFrame = Log.wait;
    vtable.regions.decoder.streamFrameAhead = Log.ahead;
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    defer plan.destroy();
    try plan.setPipelined(true);
    const cb = plan.backend();
    plan.begin(1);
    const out = try tinyForward(&cb, a, &input, true);
    defer a.free(out);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, out);
    try std.testing.expect(plan.stats.frames > 0);
    try std.testing.expect(Log.count <= Log.events.len);
    // Every frame is handed over, then its predecessor awaited, then it is
    // submitted.
    var submits: usize = 0;
    for (Log.events[0..Log.count], 0..) |event, index| {
        if (event != 's') continue;
        submits += 1;
        try std.testing.expect(index >= 2);
        try std.testing.expectEqualStrings("aw", Log.events[index - 2 .. index]);
    }
    try std.testing.expectEqual(@as(usize, @intCast(plan.stats.frames)), submits);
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

/// A backend whose device arena lays out each forward with a
/// `layout.Planner` that outlives the plans, like the CUDA arena, and whose
/// forwards allocate a scratch sized by the request's KV bound.
const SizedArena = struct {
    var planner: layout.Planner = undefined;
    var kv_bound: usize = 0;
    const Owner = struct {
        pub fn grow(_: Owner, _: usize) ?u64 {
            return 1 << 40;
        }
    };

    fn beginForward(_: *anyopaque, forward_key: u64) bool {
        planner.begin(forward_key, Owner{});
        const sizes = [_]usize{ 4096, kv_bound * 64 };
        for (sizes, 0..) |size, i| {
            if (planner.recording()) {
                const address: u64 = 0x2000_0000 + i * 0x100_0000;
                planner.record(address, size, 256);
                _ = planner.release(address);
            } else if (planner.place(size, 256)) |address| {
                _ = planner.release(address);
            }
        }
        return !planner.recording();
    }

    fn endForward(_: *anyopaque, keep: bool) void {
        planner.end(keep);
    }

    fn forgetForward(_: *anyopaque, forward_key: u64) void {
        planner.forget(forward_key);
    }
};

test "plan compute scoped by a request's KV bound replays its arena layout without a miss after a request of another bound" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    vtable.regions.commands = .{};
    vtable.regions.plan_segment = .{
        .begin = Capable.beginSegment,
        .submit = Capable.submitSegment,
        .cancel = Capable.cancelFrame,
        .begin_forward = SizedArena.beginForward,
        .end_forward = SizedArena.endForward,
        .forget_forward = SizedArena.forgetForward,
    };
    for ([_]bool{ false, true }) |scoped| {
        SizedArena.planner = layout.Planner.init(a, 256);
        defer SizedArena.planner.deinit();
        SizedArena.planner.relayout_on_miss = true;
        // Two requests of different KV bounds, then one of the first's
        // bound again, each with its own plan, as a server makes them.
        for ([_]usize{ 31808, 31792, 31808 }, 0..) |bound, request| {
            SizedArena.kv_bound = bound;
            const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
            defer plan.destroy();
            if (scoped) plan.setArenaScope(bound);
            const cb = plan.backend();
            const misses_before = SizedArena.planner.stats.misses;
            const replayed_before = SizedArena.planner.stats.replayed;
            for (0..3) |_| {
                plan.begin(5);
                const out = try tinyForward(&cb, a, &input, true);
                a.free(out);
                try plan.end();
            }
            const misses = SizedArena.planner.stats.misses - misses_before;
            const replayed = SizedArena.planner.stats.replayed - replayed_before;
            if (scoped) {
                try std.testing.expectEqual(@as(u64, 0), misses);
                // The first request records on its first guided forward and
                // replays the next; the bound seen before replays both.
                try std.testing.expectEqual(@as(u64, if (request == 2) 2 else 1), replayed);
            } else if (request == 1) {
                // Unscoped, the second request meets the first's layout.
                try std.testing.expect(misses > 0);
            }
        }
    }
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
    // Under a dynamic scalar that a declared operand takes (the sliced
    // row), every segment records again.
    const row = try stepForward(&native.cb, a, &input, 2);
    defer a.free(row);
    const before = Relaunching.relaunches;
    for (0..3) |_| {
        plan.beginDynamic(6, &.{2});
        const out = try stepForward(&cb, a, &input, 2);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, row, out);
    }
    try std.testing.expectEqual(before, Relaunching.relaunches);
}

test "plan compute relaunches decode steps on a backend that runs them from device scalars" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    vtable.regions.plan_segment = .{
        .begin = Relaunching.begin,
        .submit = Relaunching.submit,
        .cancel = Relaunching.cancel,
        .relaunch = Relaunching.relaunch,
        .step_ops = &.{"sliceRows2D"},
    };
    Relaunching.cb = native.cb;
    Relaunching.relaunches = 0;
    Relaunching.last_step = null;
    defer Relaunching.deinit();
    const plan = try PlanCompute.create(a, capable, .{ .frames = true, .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    // The sliced row (2) is the step's position: `sliceRows2D` is a step
    // entry, so the segment is relaunched, and told which step it is.
    const row = try stepForward(&native.cb, a, &input, 2);
    defer a.free(row);
    for (0..4) |step| {
        plan.beginStep(6, 2, 40 + step);
        const out = try stepForward(&cb, a, &input, 2);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, row, out);
    }
    try std.testing.expect(Relaunching.relaunches >= 2);
    try std.testing.expectEqual(ops.ComputeBackend.PlanStep{ .position = 2, .length = 43 }, Relaunching.last_step.?);
    // The same calls under dynamic scalars that are no step record again.
    const before = Relaunching.relaunches;
    for (0..3) |_| {
        plan.beginDynamic(7, &.{2});
        const out = try stepForward(&cb, a, &input, 2);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, row, out);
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

test "plan compute binds dynamic scalars to declared operands only" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, false);
    defer a.free(expected);
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // `linear` takes 2, 3 and 4 as plain operands and declares none as a
    // step operand: whichever of them a dynamic scalar equals, and in
    // whichever forward the plan is recorded, every later forward is
    // guided.
    for ([_]u64{ 2, 10, 3, 4, 11 }) |dynamic| {
        plan.beginDynamic(9, &.{dynamic});
        const out = try tinyForward(&cb, a, &input, false);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
    // A declared operand that follows the dynamic scalar stays guided as
    // both move; one that stops following it is a different call.
    var want: [3][]f32 = undefined;
    for (&want, 0..) |*slot, start| slot.* = try stepForward(&native.cb, a, &input, start);
    defer for (want) |slot| a.free(slot);
    for ([_]usize{ 0, 2, 1, 2 }) |start| {
        plan.beginDynamic(10, &.{start});
        const out = try stepForward(&cb, a, &input, start);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, want[start], out);
    }
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
    plan.beginDynamic(10, &.{7});
    const out = try stepForward(&cb, a, &input, 2);
    defer a.free(out);
    try plan.end();
    try std.testing.expectEqualSlices(f32, want[2], out);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.divergences);
}

test "plan compute queues a forward that finds the plan busy" {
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
        planned: *std.atomic.Value(usize),
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            if (f.session.planned(cb)) _ = f.planned.fetchAdd(1, .monotonic);
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    // A caller holds the plan; a second one started meanwhile waits for it
    // and then runs through the plan too.
    var planned: std.atomic.Value(usize) = .init(0);
    const Caller = struct {
        fn call(s: *Session, in: []const f32, count: *std.atomic.Value(usize), out: *?[]f32) void {
            out.* = s.run(1, Forward, Forward{ .session = s, .input = in, .planned = count }) catch null;
        }
    };
    platform.sync.lockYielding(&session.lock);
    var second: ?[]f32 = null;
    const thread = try std.Thread.spawn(.{}, Caller.call, .{ &session, &input, &planned, &second });
    platform.time.sleepNs(5 * std.time.ns_per_ms);
    const while_held = planned.load(.monotonic);
    session.lock.unlock();
    thread.join();
    try std.testing.expectEqual(@as(usize, 0), while_held);
    defer if (second) |result| a.free(result);
    try std.testing.expectEqualSlices(f32, expected, second.?);
    try std.testing.expectEqual(@as(usize, 1), planned.load(.monotonic));
}

test "plan compute in a required session fails a forward plans cannot represent instead of running it eagerly" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const Forward = struct {
        session: *Session,
        input: []const f32,
        unsupported: bool,
        eager: *usize,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            if (!f.session.planned(cb)) f.eager.* += 1;
            if (f.unsupported and f.session.planned(cb)) return error.PlanUnsupportedOp;
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    var eager: usize = 0;
    {
        var session = try Session.initRequired(a, native.cb, null);
        defer session.deinit();
        try std.testing.expectError(error.PlanUnsupportedOp, session.run(1, Forward, Forward{ .session = &session, .input = &input, .unsupported = true, .eager = &eager }));
        // The plan stays on: the next forward runs through it.
        try std.testing.expect(session.active() != null);
        const out = try session.run(2, Forward, Forward{ .session = &session, .input = &input, .unsupported = false, .eager = &eager });
        a.free(out);
        try std.testing.expectEqual(@as(usize, 0), eager);
    }
    // An ordinary session turns the plan off and runs the forward eagerly.
    var session = Session.init(a, native.cb, true, null);
    defer session.deinit();
    const out = try session.run(1, Forward, Forward{ .session = &session, .input = &input, .unsupported = true, .eager = &eager });
    a.free(out);
    try std.testing.expectEqual(@as(usize, 1), eager);
    try std.testing.expect(session.active() == null);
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

/// A rewrite with an exported intermediate: `h = linear(x)` stays read after
/// the pattern (as a residual stream does), `relu(h)` is the output. A
/// reader of `h` between the two nodes keeps the pattern from matching.
const TestExportRewrite = struct {
    var applied: usize = 0;

    fn apply(match: *const compute.Match) anyerror!?ops.CT {
        applied += 1;
        const cb = match.backend();
        const args = try match.args(.linear, 0);
        const h = try cb.linear(args[1], args[2], args[3], args[4], args[5], args[6]);
        match.exportResult(0, h);
        return try cb.relu(h);
    }

    const rules = [_]compute.Rewrite{.{ .name = "test-export", .apply = apply, .pattern = &.{
        .{ .op = .linear, .exported = true },
        .{ .op = .relu, .inputs = &.{.{ .from = 0 }} },
    } }};

    fn forward(cb: *const ops.ComputeBackend, a: std.mem.Allocator, reader_between: bool) ![]f32 {
        const x = try cb.fromFloat32Shape(&.{ 0.5, -1, 2, 3, 0.25, -0.75 }, &.{ 2, 3 });
        defer cb.free(x);
        const w = try cb.fromFloat32Shape(&.{ 1, -1, 0.5, -2, 0.25, 1, 0, 1, -1 }, &.{ 3, 3 });
        defer cb.free(w);
        const b = try cb.fromFloat32Shape(&.{ 0.1, -0.2, 0.3 }, &.{3});
        defer cb.free(b);
        const h = try cb.linear(x, w, b, 2, 3, 3);
        defer cb.free(h);
        const early: ?ops.CT = if (reader_between) try cb.add(h, x) else null;
        defer if (early) |t| cb.free(t);
        const n = try cb.relu(h);
        defer cb.free(n);
        const sum = try cb.add(n, h);
        defer cb.free(sum);
        const out = if (early) |t| try cb.add(sum, t) else try cb.add(sum, x);
        defer cb.free(out);
        return cb.toFloat32(out, a);
    }
};

test "plan compute rewrites with an exported intermediate keep it readable after the pattern" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    for ([_]bool{ false, true }) |between| {
        const expected = try TestExportRewrite.forward(&native.cb, a, between);
        defer a.free(expected);
        TestExportRewrite.applied = 0;
        const plan = try PlanCompute.create(a, native.cb, .{ .rewrites = &TestExportRewrite.rules });
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(11);
        const out = try TestExportRewrite.forward(&cb, a, between);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
        try std.testing.expectEqual(@as(usize, if (between) 0 else 1), TestExportRewrite.applied);
    }
}

/// A rewrite over a multi-output root (`linearTriple`'s Q/K/V): the one
/// case `Node.extra` matters to a rewrite's `apply`, which must fill it in
/// (`resident-linear-triple` over Metal's resident slots does the same).
const TestTripleRewrite = struct {
    var applied: usize = 0;

    fn qkv(match: *const compute.Match) anyerror!?ops.CT {
        applied += 1;
        const cb = match.backend();
        const args = try match.args(.linearTriple, 0);
        const rows: usize, const in_dim: usize, const out_dim: usize = .{ args[8], args[9], args[10] };
        const q = try cb.linear(args[1], args[2], args[3], rows, in_dim, out_dim);
        const k = try cb.linear(args[1], args[4], args[5], rows, in_dim, out_dim);
        const v = try cb.linear(args[1], args[6], args[7], rows, in_dim, out_dim);
        const root = match.nodes[match.nodes.len - 1];
        root.extra[0].inner = k;
        root.extra[1].inner = v;
        return q;
    }

    const rules = [_]compute.Rewrite{.{
        .name = "test-triple",
        .pattern = &.{.{ .op = .linearTriple }},
        .apply = qkv,
    }};

    fn forward(cb: *const ops.ComputeBackend, a: std.mem.Allocator) ![]f32 {
        const x = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6 }, &.{ 2, 3 });
        defer cb.free(x);
        const wq = try cb.fromFloat32Shape(&.{ 1, 0, 0, 0, 1, 0, 0, 0, 1 }, &.{ 3, 3 });
        defer cb.free(wq);
        const bq = try cb.fromFloat32Shape(&.{ 0.1, 0.2, 0.3 }, &.{3});
        defer cb.free(bq);
        const wk = try cb.fromFloat32Shape(&.{ 0, 1, 0, 0, 0, 1, 1, 0, 0 }, &.{ 3, 3 });
        defer cb.free(wk);
        const bk = try cb.fromFloat32Shape(&.{ -0.1, -0.2, -0.3 }, &.{3});
        defer cb.free(bk);
        const wv = try cb.fromFloat32Shape(&.{ 0.5, 0.5, 0, 0, 0.5, 0.5, 0.5, 0, 0.5 }, &.{ 3, 3 });
        defer cb.free(wv);
        const bv = try cb.fromFloat32Shape(&.{ 0, 0, 0 }, &.{3});
        defer cb.free(bv);
        const triple = try cb.linearTriple(x, wq, bq, wk, bk, wv, bv, 2, 3, 3);
        const qk = try cb.add(triple.first, triple.second);
        cb.free(triple.first);
        cb.free(triple.second);
        defer cb.free(qk);
        const out = try cb.add(qk, triple.third);
        cb.free(triple.third);
        defer cb.free(out);
        return cb.toFloat32(out, a);
    }
};

/// A backend whose resident slot for a weight is resolved by a counted
/// `ensureLinearSlot` and validated by a generation the test changes.
const TestSlotMemo = struct {
    var weight: ops.CT = undefined;
    var bias: ops.CT = undefined;
    var ensures: usize = 0;
    var generation: u64 = 1;

    fn getWeight(_: *anyopaque, name: []const u8) anyerror!ops.CT {
        return if (std.mem.endsWith(u8, name, "bias")) bias else weight;
    }

    fn ensure(_: *anyopaque, _: *const ops.DecoderRuntimeEnsureLinearSlotRequest) anyerror!?usize {
        ensures += 1;
        return 7;
    }

    fn slotGeneration(_: *anyopaque, kind: u32, slot: usize) u64 {
        return if (kind == 1 and slot == 7) generation else 0;
    }

    /// Resolves the slot, then declines: the linear runs as recorded.
    fn apply(match: *const compute.Match) anyerror!?ops.CT {
        const args = try match.args(.linear, 0);
        _ = (try match.linearSlot(&.{ .weight = args[2], .bias = args[3], .in_dim = args[5], .out_dim = args[6] })) orelse return null;
        return null;
    }

    const rules = [_]compute.Rewrite{.{ .name = "test-slot", .pattern = &.{.{ .op = .linear }}, .apply = apply }};

    fn forward(cb: *const ops.ComputeBackend, a: std.mem.Allocator, input: []const f32) ![]f32 {
        const x = try cb.fromFloat32Shape(input, &.{ 2, 3 });
        defer cb.free(x);
        const w = try cb.getWeight("dense.weight");
        defer cb.free(w);
        const b = try cb.getWeight("dense.bias");
        defer cb.free(b);
        const y = try cb.linear(x, w, b, 2, 3, 3);
        defer cb.free(y);
        const out = try cb.relu(y);
        defer cb.free(out);
        return cb.toFloat32(out, a);
    }
};

test "plan compute remembers resolved slots across rebinds while their generation holds" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    TestSlotMemo.weight = try native.cb.fromFloat32Shape(&.{ 1, -1, 0.5, -2, 0.25, 1, 0, 1, -1 }, &.{ 3, 3 });
    defer native.cb.free(TestSlotMemo.weight);
    TestSlotMemo.bias = try native.cb.fromFloat32Shape(&.{ 0.1, -0.2, 0.3 }, &.{3});
    defer native.cb.free(TestSlotMemo.bias);
    TestSlotMemo.ensures = 0;
    TestSlotMemo.generation = 1;
    var vt = native.cb.vtable.*;
    vt.getWeight = TestSlotMemo.getWeight;
    vt.regions.decoder.ensureLinearSlot = TestSlotMemo.ensure;
    vt.regions.decoder.preparedSlotGeneration = TestSlotMemo.slotGeneration;
    const capable: ops.ComputeBackend = .{ .ptr = native.cb.ptr, .vtable = &vt };
    var guides = Guides.init(a);
    defer guides.deinit();
    const plan = try PlanCompute.create(a, capable, .{ .guides = &guides, .rewrites = &TestSlotMemo.rules });
    defer plan.destroy();
    // Requests 1 and 2 share a slot; the slot is rebound before request 3.
    const expected_ensures = [_]usize{ 1, 1, 2, 2 };
    for (expected_ensures, 0..) |ensures, i| {
        if (i == 2) TestSlotMemo.generation = 2;
        const v: f32 = @floatFromInt(i);
        const input = [_]f32{ v, -1, 2, 3 - v, 0.25, -0.75 };
        const x = try native.cb.fromFloat32Shape(&input, &.{ 2, 3 });
        defer native.cb.free(x);
        const y = try native.cb.linear(x, TestSlotMemo.weight, TestSlotMemo.bias, 2, 3, 3);
        defer native.cb.free(y);
        const z = try native.cb.relu(y);
        defer native.cb.free(z);
        const expected = try native.cb.toFloat32(z, a);
        defer a.free(expected);
        // A new request: the plan drops its weight handles and is bound
        // again, as `plan.Cache` does between requests.
        plan.unbind();
        plan.rebind(capable);
        const cb = plan.backend();
        plan.begin(3);
        const out = try TestSlotMemo.forward(&cb, a, &input);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, out);
        try std.testing.expectEqual(ensures, TestSlotMemo.ensures);
    }
    // Without a generation to check against, nothing is remembered.
    vt.regions.decoder.preparedSlotGeneration = null;
    const unchecked = try PlanCompute.create(a, capable, .{ .rewrites = &TestSlotMemo.rules });
    defer unchecked.destroy();
    for (0..2) |_| {
        unchecked.unbind();
        unchecked.rebind(capable);
        const cb = unchecked.backend();
        unchecked.begin(3);
        a.free(try TestSlotMemo.forward(&cb, a, &.{ 1, 2, 3, 4, 5, 6 }));
        try unchecked.end();
    }
    try std.testing.expectEqual(@as(usize, 4), TestSlotMemo.ensures);
}

test "plan compute rewrites a linearTriple root and fills in its extra outputs" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const expected = try TestTripleRewrite.forward(&native.cb, a);
    defer a.free(expected);
    TestTripleRewrite.applied = 0;
    const plan = try PlanCompute.create(a, native.cb, .{ .fuse = true, .rewrites = &TestTripleRewrite.rules });
    defer plan.destroy();
    const cb = plan.backend();
    plan.begin(10);
    const out = try TestTripleRewrite.forward(&cb, a);
    defer a.free(out);
    try plan.end();
    try std.testing.expectEqualSlices(f32, expected, out);
    try std.testing.expectEqual(@as(usize, 1), TestTripleRewrite.applied);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.rewritten_nodes);
}

test "plan compute defers resident stages in order after a single-node rewrite" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const Probe = struct {
        var next: u32 = 0;

        fn rewrite(match: *const compute.Match) anyerror!?ops.CT {
            const args = try match.args(.relu, 0);
            return try match.backend().relu(args[1]);
        }

        fn stage(_: *anyopaque, model: u64, index: u32, _: ops.CT) anyerror!void {
            try std.testing.expectEqual(@as(u64, 17), model);
            try std.testing.expectEqual(next, index);
            next += 1;
        }
    };
    var table = native.cb.vtable.*;
    table.residentStage = Probe.stage;
    const plan = try PlanCompute.create(a, .{ .ptr = native.cb.ptr, .vtable = &table }, .{
        .fuse = true,
        .rewrites = &.{.{ .name = "single-relu", .apply = Probe.rewrite, .pattern = &.{.{ .op = .relu }} }},
    });
    defer plan.destroy();
    const cb = plan.backend();
    // The writes are the only consumers. Keep both on recording and replay.
    for (0..2) |_| {
        Probe.next = 0;
        plan.begin(9);
        const x = try cb.fromFloat32Shape(&.{ -1, 2 }, &.{ 1, 2 });
        defer cb.free(x);
        const state = try cb.relu(x);
        try cb.residentStage(17, 0, state);
        try cb.residentStage(17, 1, state);
        cb.free(state);
        try std.testing.expectEqual(@as(u32, 0), Probe.next);
        try plan.end();
        try std.testing.expectEqual(@as(u32, 2), Probe.next);
    }
    try std.testing.expectEqual(@as(u64, 2), plan.stats.rewritten_nodes);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.guided_forwards);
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
    var cache = Cache.init(a, .{});
    defer cache.deinit();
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
        const out = (try runOnce(a, native.cb, &cache, 4, .fallback, Forward, Forward{ .input = &input })).?;
        defer a.free(out);
        try std.testing.expectEqualSlices(f32, expected, out);
        try std.testing.expectEqual(@as(usize, 1), cache.guides.count());
    }
}

const CachedTinyForward = struct {
    input: []const f32,
    pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
        return tinyForward(cb, std.testing.allocator, f.input, true);
    }
    pub fn discard(_: @This(), result: []f32) void {
        std.testing.allocator.free(result);
    }
};

test "plan compute cache keeps a plan between requests and rebinds it to each request's backend" {
    const a = std.testing.allocator;
    var cache = Cache.init(a, .{});
    defer cache.deinit();
    for (0..4) |i| {
        // A backend per request, as the shared execution path makes them,
        // and different input values each time: the kept plan must read
        // this request's tensors, not the last one's.
        var native = try TestBackend.init(a);
        defer native.deinit(a);
        const v: f32 = @floatFromInt(i);
        const input = [_]f32{ v, -1, 2 * v, 3, 0.25, -0.75 + v };
        const expected = try tinyForward(&native.cb, a, &input, true);
        defer a.free(expected);
        const out = (try runOnce(a, native.cb, &cache, 4, .hidden, CachedTinyForward, CachedTinyForward{ .input = &input })).?;
        defer a.free(out);
        try std.testing.expectEqualSlices(f32, expected, out);
        try std.testing.expectEqual(@as(u64, i), cache.stats.hits);
        try std.testing.expectEqual(@as(usize, 1), cache.idleCount());
    }
    try std.testing.expectEqual(@as(u64, 1), cache.stats.misses);
    try std.testing.expectEqual(@as(usize, 1), cache.guides.count());
}

test "plan compute cache rebinds a detached result to the request's backend" {
    const a = std.testing.allocator;
    var cache = Cache.init(a, .{});
    defer cache.deinit();
    const Forward = struct {
        input: []const f32,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) !ops.CT {
            const x = try cb.fromFloat32Shape(f.input, &.{ 2, 3 });
            defer cb.free(x);
            const weight = try cb.fromFloat32Shape(&.{ 1, -1, 0.5, -2, 0.25, 1, 0, 1, -1, 3, -0.5, 0.5 }, &.{ 4, 3 });
            defer cb.free(weight);
            const bias = try cb.fromFloat32Shape(&.{ 0.1, -0.2, 0.3, -0.4 }, &.{4});
            defer cb.free(bias);
            const hidden = try cb.linear(x, weight, bias, 2, 3, 4);
            defer cb.free(hidden);
            return cb.relu(hidden);
        }
    };
    for (0..3) |i| {
        var native = try TestBackend.init(a);
        defer native.deinit(a);
        const v: f32 = @floatFromInt(i + 1);
        const input = [_]f32{ v, -1, 2, 3, 0.25 * v, -0.75 };
        const eager = try Forward.run(.{ .input = &input }, &native.cb);
        defer native.cb.free(eager);
        const expected = try native.cb.toFloat32(eager, a);
        defer a.free(expected);
        const hidden = (try runDetached(a, native.cb, &cache, 9, .hidden, Forward, Forward{ .input = &input })).?;
        defer native.cb.free(hidden);
        const out = try native.cb.toFloat32(hidden, a);
        defer a.free(out);
        try std.testing.expectEqualSlices(f32, expected, out);
    }
    try std.testing.expectEqual(@as(u64, 2), cache.stats.hits);
}

test "plan compute cache evicts the least recently used plan beyond its count" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var cache = Cache.init(a, .{ .max_idle = 2 });
    defer cache.deinit();
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    // Keys 1, 2, 1 (a hit), then 3 evicts 2, the least recently used.
    for ([_]u64{ 1, 2, 1, 3, 2 }) |plan_key| {
        const out = (try runOnce(a, native.cb, &cache, plan_key, .hidden, CachedTinyForward, CachedTinyForward{ .input = &input })).?;
        defer a.free(out);
        try std.testing.expectEqualSlices(f32, expected, out);
        try std.testing.expect(cache.idleCount() <= 2);
    }
    try std.testing.expectEqual(@as(u64, 1), cache.stats.hits);
    try std.testing.expectEqual(@as(u64, 4), cache.stats.misses);
    // 3 evicted 2; 2 coming back evicted 1.
    try std.testing.expectEqual(@as(u64, 2), cache.stats.evictions);
    try std.testing.expectEqual(@as(usize, 2), cache.idleCount());
}

test "plan compute cache stays within its byte limits and keeps no plan with retention off" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    {
        // Each plan is trimmed above 1 byte and none fits in 64: nothing kept.
        var cache = Cache.init(a, .{ .max_bytes = 64, .max_plan_bytes = 1 });
        defer cache.deinit();
        for (0..3) |_| {
            const out = (try runOnce(a, native.cb, &cache, 5, .hidden, CachedTinyForward, CachedTinyForward{ .input = &input })).?;
            defer a.free(out);
            try std.testing.expectEqualSlices(f32, expected, out);
        }
        try std.testing.expectEqual(@as(usize, 0), cache.idleCount());
        try std.testing.expectEqual(@as(u64, 3), cache.stats.trims);
        try std.testing.expectEqual(@as(u64, 0), cache.stats.hits);
        // The shared sequence still guides the plans made per request.
        try std.testing.expectEqual(@as(usize, 1), cache.guides.count());
    }
    {
        // Room for one trimmed plan, not two.
        var probe = Cache.init(a, .{ .max_plan_bytes = 1 });
        defer probe.deinit();
        const out = (try runOnce(a, native.cb, &probe, 6, .hidden, CachedTinyForward, CachedTinyForward{ .input = &input })).?;
        a.free(out);
        const one = probe.idleBytes();
        try std.testing.expect(one > 0);
        var cache = Cache.init(a, .{ .max_bytes = one + one / 2, .max_plan_bytes = 1 });
        defer cache.deinit();
        for ([_]u64{ 6, 7, 8 }) |plan_key| {
            const again = (try runOnce(a, native.cb, &cache, plan_key, .hidden, CachedTinyForward, CachedTinyForward{ .input = &input })).?;
            a.free(again);
            try std.testing.expect(cache.idleBytes() <= one + one / 2);
        }
        try std.testing.expectEqual(@as(usize, 1), cache.idleCount());
        try std.testing.expectEqual(@as(u64, 2), cache.stats.evictions);
    }
    {
        var cache = Cache.init(a, .{ .max_idle = 0 });
        defer cache.deinit();
        for (0..2) |_| {
            const out = (try runOnce(a, native.cb, &cache, 5, .hidden, CachedTinyForward, CachedTinyForward{ .input = &input })).?;
            a.free(out);
        }
        try std.testing.expectEqual(@as(usize, 0), cache.idleCount());
    }
}

test "plan compute guides keep the latest sequences and a running forward keeps its own copy" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var guides = Guides.init(a);
    defer guides.deinit();
    guides.max_plans = 2;
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, false);
    defer a.free(expected);
    const runner = try PlanCompute.create(a, native.cb, .{ .guides = &guides });
    defer runner.destroy();
    const other = try PlanCompute.create(a, native.cb, .{ .guides = &guides });
    defer other.destroy();
    const cb = runner.backend();
    const other_cb = other.backend();
    // Record key 1.
    runner.begin(1);
    a.free(try tinyForward(&cb, a, &input, false));
    try runner.end();
    // Key 1 is followed again, guided; meanwhile two other keys evict it.
    runner.begin(1);
    for ([_]u64{ 2, 3 }) |plan_key| {
        other.begin(plan_key);
        a.free(try tinyForward(&other_cb, a, &input, false));
        try other.end();
    }
    try std.testing.expectEqual(@as(usize, 2), guides.count());
    try std.testing.expectEqual(@as(u64, 1), guides.evictions);
    const out = try tinyForward(&cb, a, &input, false);
    defer a.free(out);
    try runner.end();
    try std.testing.expectEqualSlices(f32, expected, out);
    try std.testing.expectEqual(@as(u64, 1), runner.stats.guided_forwards);
    // A guided forward stores nothing, so key 1 stays evicted.
    try std.testing.expectEqual(@as(usize, 2), guides.count());
    try std.testing.expectEqual(@as(u64, 1), guides.evictions);
}

test "plan compute shares IR across independent recorders without retaining input values" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var guides = Guides.init(a);
    defer guides.deinit();
    for (0..3) |i| {
        const plan = try PlanCompute.create(a, native.cb, .{ .guides = &guides, .fuse = false });
        defer plan.destroy();
        const cb = plan.backend();
        const v: f32 = @floatFromInt(i);
        const values = [_]f32{ v, -1, 2, 3, 0.25, -0.75 };
        const expected = try tinyForward(&native.cb, a, &values, false);
        defer a.free(expected);
        plan.begin(32);
        const output = try tinyForward(&cb, a, &values, false);
        defer a.free(output);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, output);
        try std.testing.expectEqual(@as(u64, @intFromBool(i != 0)), plan.stats.ir_reuses);
        try std.testing.expectEqual(@as(u64, @intFromBool(i == 0)), plan.stats.ir_compilations);
        try std.testing.expect(plan.stats.ir_tensor_calls > 0);
    }
}

test "plan compute CUDA dispatches segmented attention with changing ranges and compact heads" {
    if (comptime !@import("build_options").enable_cuda) return;
    const a = std.testing.allocator;
    try @import("../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const device = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(a);
    device.decider.cuda = true;
    const eager = device.computeBackend();
    defer eager.deinit();
    const planner = try PlanCompute.create(a, eager, .{ .capture_listing = true });
    defer planner.destroy();
    const cb = planner.backend();
    const zeros: [512]f32 = @splat(0);
    for (0..4) |i| {
        planner.begin(99);
        const first: u32 = @intCast(i % 2);
        const ranges = [_]u32{ first, first + 1, 0, 0, 0, 0 };
        // CUDA serves segment attention through the grouped entry only (Decider,
        // EmbeddingGemma 2); its ungrouped entry went with GLiDE's encoder.
        try std.testing.expect(cb.vtable.segmentAttention == null);
        for ([_]usize{256}) |dim| {
            const heads: usize = 2;
            var values: [512]f32 = undefined;
            @memset(values[0..dim], 1);
            @memset(values[dim .. 2 * dim], -2);
            const q = try cb.fromFloat32Shape(zeros[0 .. dim * heads], &.{ 1, @intCast(dim * heads) });
            defer cb.free(q);
            const k = try cb.fromFloat32Shape(zeros[0 .. dim * 2], &.{ 2, @intCast(dim) });
            defer cb.free(k);
            const v = try cb.fromFloat32Shape(values[0 .. dim * 2], &.{ 2, @intCast(dim) });
            defer cb.free(v);
            const visibility = ops.SegmentAttention{ .ranges = &ranges, .query_positions = &.{0}, .key_positions = &.{ 0, 0 }, .queries = 1, .keys = 2, .num_heads = heads, .head_dim = dim };
            // Require the device entry to accept; the public call has a host
            // fallback that would mask a decline.
            const out = (try cb.vtable.segmentAttentionGrouped.?(cb.ptr, q, k, v, &.{ .visibility = visibility, .num_kv_heads = 1, .score_scale = 0.0625, .bf16_probability = i >= 2 })) orelse return error.UnsupportedBackendOp;
            defer cb.free(out);
            const actual = try cb.toFloat32(out, a);
            defer a.free(actual);
            try std.testing.expectEqual(dim * heads, actual.len);
            for (actual) |x| try std.testing.expectEqual(if (first == 0) @as(f32, 1) else -2, x);
        }
        try planner.end();
    }
    try std.testing.expectEqual(4, planner.stats.ir_tensor_calls);
    try std.testing.expect(planner.stats.ir_reuses > 0);
}

test "plan compute CUDA defers packed gated delta and head norm M-RoPE with the eager results" {
    if (comptime !@import("build_options").enable_cuda) return;
    const a = std.testing.allocator;
    try @import("../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const device = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(a);
    device.decider.cuda = true;
    device.lighton.cached_recurrent_gates = true;
    const eager = device.computeBackend();
    defer eager.deinit();
    const planner = try PlanCompute.create(a, eager, .{ .frames = false });
    defer planner.destroy();
    const kh: usize = 16;
    const vh: usize = 32;
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const lengths = [_]u32{ 300, 260 };
    const n: usize = lengths[0] + lengths[1];
    const segments = [_]u32{ 0, lengths[0], lengths[0], lengths[1] };
    var host: [8][]f32 = undefined;
    for (&host, [_]usize{ n * channels, n * width, n * vh, n * vh, channels * 4, vh, vh, 128 }, 0..) |*values, count, index| {
        values.* = try a.alloc(f32, count);
        for (values.*, 0..) |*v, i| v.* = switch (index) {
            4 => @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.25,
            5 => -1,
            6 => -2,
            7 => 1,
            else => @sin(@as(f32, @floatFromInt(i + index * 17)) * 0.031) * 0.3,
        };
    }
    defer for (host) |values| a.free(values);
    // Head norm M-RoPE over interleaved query/gate heads: 3 rows of 2 heads.
    const rows = 3;
    const qg = try a.alloc(f32, rows * 2 * 512);
    defer a.free(qg);
    for (qg, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.019);
    const positions = [_]u32{ 0, 1, 2, 0, 1, 2, 0, 1, 2 };
    var results: [2][2][]f32 = undefined;
    for (0..2) |pass| {
        const planned = pass == 1;
        const cb = if (planned) planner.backend() else eager;
        if (planned) planner.begin(91);
        var tensors: [8]ops.CT = undefined;
        for (&tensors, host, 0..) |*t, values, i| t.* = if (i < 4)
            try cb.fromFloat32Shape(values, &.{ @intCast(n), @intCast(values.len / n) })
        else
            try cb.fromFloat32Shape(values, &.{@intCast(values.len)});
        defer for (tensors) |t| cb.free(t);
        const core = (try cb.depthwiseGatedDelta(&.{
            .mixed = tensors[0],
            .z = tensors[1],
            .beta = tensors[2],
            .a = tensors[3],
            .conv_weight = tensors[4],
            .a_log = tensors[5],
            .dt_bias = tensors[6],
            .norm_weight = tensors[7],
            .geometry = .{ .rows = @intCast(n), .key_heads = kh, .value_heads = vh, .key_dim = 128, .value_dim = 128 },
            .kernel = 4,
            .eps = 1e-6,
            .segments = &segments,
        })) orelse return error.UnsupportedBackendOp;
        defer cb.free(core);
        const input = try cb.fromFloat32Shape(qg, &.{ rows, 2 * 512 });
        defer cb.free(input);
        var norm_values: [256]f32 = undefined;
        for (&norm_values, 0..) |*v, i| v.* = 0.5 + @as(f32, @floatFromInt(i % 7)) * 0.1;
        const norm = try cb.fromFloat32Shape(&norm_values, &.{256});
        defer cb.free(norm);
        const rotated = (try cb.headNormMrope(&.{ .input = input, .norm_weight = norm, .rows = rows, .heads = 2, .head_dim = 256, .stride = 512, .positions = &positions, .sections = .{ 11, 11, 10 }, .theta = 1e7, .eps = 1e-6, .offset = 1 })) orelse return error.UnsupportedBackendOp;
        defer cb.free(rotated);
        results[pass][0] = try cb.toFloat32(core, a);
        results[pass][1] = try cb.toFloat32(rotated, a);
        if (planned) try planner.end();
    }
    defer for (results) |pair| for (pair) |values| a.free(values);
    try std.testing.expectEqualSlices(f32, results[0][0], results[1][0]);
    try std.testing.expectEqualSlices(f32, results[0][1], results[1][1]);
    try std.testing.expect(planner.stats.nodes > 0);
}

test "plan compute CUDA rounds BF16 in FP32 transport across schedule reuse" {
    if (comptime !@import("build_options").enable_cuda) return;
    const a = std.testing.allocator;
    try @import("../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const device = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(a);
    const eager = device.computeBackend();
    defer eager.deinit();
    const planner = try PlanCompute.create(a, eager, .{ .capture_listing = true });
    defer planner.destroy();
    const cb = planner.backend();
    for (0..4) |i| {
        planner.begin(97);
        const sign: f32 = if (i % 2 == 0) 1 else -1;
        const x = try cb.fromFloat32Shape(&.{ sign * 1.002, sign * 1.006 }, &.{ 1, 2 });
        defer cb.free(x);
        const y = (try cb.tryRoundBf16F32(x)) orelse return error.UnsupportedBackendOp;
        defer cb.free(y);
        const values = try cb.toFloat32(y, a);
        defer a.free(values);
        try planner.end();
        try std.testing.expectEqualSlices(f32, &.{ sign, sign * 1.0078125 }, values);
    }
    try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "roundBf16F32") != null);
    try std.testing.expect(planner.stats.ir_reuses > 0);
    try std.testing.expectEqual(0, planner.stats.ir_backend_calls);
}

test "plan compute CUDA rebinds input data through the shared tensor executor" {
    if (comptime !@import("build_options").enable_cuda) return;
    const a = std.testing.allocator;
    try @import("../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const device = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(a);
    const eager = device.computeBackend();
    defer eager.deinit();
    const plan = try PlanCompute.create(a, eager, .{ .fuse = false });
    defer plan.destroy();
    const cb = plan.backend();
    for (0..3) |i| {
        const x: f32 = @floatFromInt(i);
        const values = [_]f32{ x, -1, 2, 3, 0.25, -0.75 };
        const expected = try tinyForward(&eager, a, &values, false);
        defer a.free(expected);
        plan.begin(98);
        const output = try tinyForward(&cb, a, &values, false);
        defer a.free(output);
        try plan.end();
        try std.testing.expectEqualSlices(f32, expected, output);
    }
    try std.testing.expectEqual(1, plan.stats.ir_compilations);
    try std.testing.expectEqual(2, plan.stats.ir_reuses);
    try std.testing.expectEqual(6, plan.stats.ir_tensor_calls);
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

test "plan compute names adopted tensors by first use with foreign_by_order" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const Forward = struct {
        fn run(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, x: ops.CT, w: ops.CT) ![]f32 {
            const sum = try cb.add(x, w);
            defer cb.free(sum);
            const product = try cb.multiply(sum, w);
            defer cb.free(product);
            return cb.toFloat32(product, allocator);
        }
    };
    // Each request brings new tensors (new addresses) under one key. Named by
    // address, every forward diverges from the recorded one; named by first
    // use, the second and third follow it.
    for ([_]bool{ false, true }) |by_order| {
        const plan = try PlanCompute.create(a, native.cb, .{ .adopt_foreign = true, .foreign_by_order = by_order });
        defer plan.destroy();
        const cb = plan.backend();
        for (0..3) |request| {
            const base: f32 = @floatFromInt(request + 1);
            const x = try native.cb.fromFloat32Shape(&.{ base, base + 1, base + 2, base + 3 }, &.{ 2, 2 });
            defer native.cb.free(x);
            const w = try native.cb.fromFloat32Shape(&.{ 2, 2, 2, 2 }, &.{ 2, 2 });
            defer native.cb.free(w);
            plan.begin(key("foreign-order", &.{}));
            const got = try Forward.run(&cb, a, x, w);
            defer a.free(got);
            try plan.end();
            plan.unbind();
            try std.testing.expectEqualSlices(f32, &.{ (base + 2) * 2, (base + 3) * 2, (base + 4) * 2, (base + 5) * 2 }, got);
        }
        try std.testing.expectEqual(@as(u64, if (by_order) 2 else 0), plan.stats.guided_forwards);
    }
}

test "plan compute names a foreign tensor by its role across plans that share guides" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const Forward = struct {
        fn run(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, x: ops.CT, w: ops.CT) ![]f32 {
            const sum = try cb.add(x, w);
            defer cb.free(sum);
            const product = try cb.multiply(sum, w);
            defer cb.free(product);
            return cb.toFloat32(product, allocator);
        }
    };
    // One weight every plan reads, and a per-plan tensor (a sequence's KV
    // view) at another address in each. Named by address, the second plan
    // diverges from the first's shared recording; named by role, it
    // follows it.
    const w = try native.cb.fromFloat32Shape(&.{ 2, 2, 2, 2 }, &.{ 2, 2 });
    defer native.cb.free(w);
    for ([_]bool{ false, true }) |by_role| {
        var guides = Guides.init(a);
        defer guides.deinit();
        for (0..2) |sequence| {
            const base: f32 = @floatFromInt(sequence + 1);
            const x = try native.cb.fromFloat32Shape(&.{ base, base + 1, base + 2, base + 3 }, &.{ 2, 2 });
            defer native.cb.free(x);
            const plan = try PlanCompute.create(a, native.cb, .{ .adopt_foreign = true, .guides = &guides });
            defer plan.destroy();
            if (by_role) try plan.nameForeign(x, key("foreign-role-view", &.{0}));
            const cb = plan.backend();
            plan.begin(key("foreign-role", &.{}));
            const got = try Forward.run(&cb, a, x, w);
            defer a.free(got);
            try plan.end();
            try std.testing.expectEqualSlices(f32, &.{ (base + 2) * 2, (base + 3) * 2, (base + 4) * 2, (base + 5) * 2 }, got);
            try std.testing.expectEqual(@as(u64, @intFromBool(by_role and sequence == 1)), plan.stats.guided_forwards);
        }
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

test "plan compute rebinds host embedding ids rotary offsets and attention masks through tensor IR" {
    const Forward = struct {
        fn run(cb: *const ops.ComputeBackend, a: std.mem.Allocator, offset: usize) ![]f32 {
            const w = try cb.fromFloat32Shape(&.{ 1, 2, 0, 1, 3, -1 }, &.{ 3, 2 });
            defer cb.free(w);
            const ids = [_]i64{ 0, @intCast(1 + offset) };
            const x = try cb.embeddingLookup(w, &ids, 2, 2);
            defer cb.free(x);
            const q = try cb.rope(x, 2, 2, 2, 10000, 1, offset, false);
            defer cb.free(q);
            const mask = [_]i64{ 1, @intCast(offset) };
            const y = try cb.scaledDotProductAttention(q, x, x, &mask, null, 1, 2, 1, 2);
            defer cb.free(y);
            const z = try cb.gqaCausalAttention(q, x, y, null, 1, 2, 1, 1, 2);
            defer cb.free(z);
            const out = try cb.causalSelfAttention(q, y, z, null, 1, 2, 1, 2);
            defer cb.free(out);
            return cb.toFloat32(out, a);
        }
    };
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const planner = try PlanCompute.create(a, native.cb, .{ .fuse = false, .capture_listing = true });
    defer planner.destroy();
    const cb = planner.backend();
    for (0..2) |i| {
        const expected = try Forward.run(&native.cb, a, i);
        defer a.free(expected);
        planner.begin(55);
        const result = try Forward.run(&cb, a, i);
        defer a.free(result);
        try planner.end();
        try std.testing.expectEqualSlices(f32, expected, result);
        for ([_][]const u8{ "fused_embedding_lookup", "fused_rope", "fused_sdpa", "fused_gqa_causal_attention", "fused_causal_self_attention" }) |name| try std.testing.expect(std.mem.indexOf(u8, planner.listing(), name) != null);
    }
    try std.testing.expectEqual(1, planner.stats.ir_compilations);
    try std.testing.expectEqual(1, planner.stats.ir_reuses);
    try std.testing.expectEqual(10, planner.stats.ir_tensor_calls);
    try std.testing.expectEqual(0, planner.stats.ir_backend_calls);
}

test "plan compute retains residual dimensions across readbacks" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const planner = try PlanCompute.create(a, native.cb, .{ .fuse = false });
    defer planner.destroy();
    const cb = planner.backend();
    for (1..3) |i| {
        const x: f32 = @floatFromInt(i);
        planner.begin(19);
        const input = try cb.fromFloat32Shape(&.{ x, 2 }, &.{ 1, 2 });
        const w = try cb.fromFloat32Shape(&.{ 1, 0, 0, 1 }, &.{ 2, 2 });
        const skip = try cb.linearNoBias(input, w, 1, 2, 2);
        const read = try cb.toFloat32(skip, a);
        defer a.free(read);
        const projected = try cb.linearNoBias(input, w, 1, 2, 2);
        cb.free(input);
        cb.free(w);
        const sum = try cb.add(skip, projected);
        cb.free(skip);
        cb.free(projected);
        const out = try cb.toFloat32(sum, a);
        defer a.free(out);
        cb.free(sum);
        try planner.end();
        try std.testing.expectEqualSlices(f32, &.{ 2 * x, 4 }, out);
    }
    try std.testing.expectEqual(6, planner.stats.ir_tensor_calls);
    try std.testing.expectEqual(0, planner.stats.ir_backend_calls);
    try std.testing.expectEqual(2, planner.stats.ir_reuses);
}

test "plan compute promotes an opaque residual when the preceding segment learns its shape" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const planner = try PlanCompute.create(a, native.cb, .{ .fuse = false, .capture_listing = true });
    defer planner.destroy();
    const cb = planner.backend();
    for (0..3) |i| {
        planner.begin(67);
        const x = try cb.fromFloat32Shape(&.{ 1, 2 }, &.{ 1, 2 });
        const residual = if (i == 0) x else blk: {
            const w = try cb.fromFloat32Shape(&.{ 1, 0, 0, 1 }, &.{ 2, 2 });
            defer cb.free(w);
            defer cb.free(x);
            break :blk try cb.linearNoBias(x, w, 1, 2, 2);
        };
        try planner.flush();
        const y = try cb.fromFloat32Shape(&.{ 2, 3 }, &.{ 1, 2 });
        const sum = try cb.add(residual, y);
        cb.free(residual);
        cb.free(y);
        const values = try cb.toFloat32(sum, a);
        defer a.free(values);
        cb.free(sum);
        try planner.end();
        try std.testing.expectEqualSlices(f32, &.{ 3, 5 }, values);
        try std.testing.expect(std.mem.indexOf(u8, planner.listing(), if (i == 0) "fused_backend_call" else "fused_elem_add") != null);
    }
    try std.testing.expectEqual(2, planner.stats.ir_reuses);
    const untyped = try planner.opaqueCalls(a);
    defer a.free(untyped);
    try std.testing.expectEqual(1, untyped.len);
    try std.testing.expectEqual(.add, untyped[0].op);
    try std.testing.expectEqual(1, untyped[0].calls);
}

fn arithmeticForward(cb: *const ops.ComputeBackend, input: f32) ![]f32 {
    const x = try cb.fromFloat32Shape(&.{ input, 2.25 }, &.{ 1, 2 });
    defer cb.free(x);
    const denominator = try cb.fromFloat32Shape(&.{ 1.5, 2 }, &.{ 1, 2 });
    defer cb.free(denominator);
    const negative = try cb.primNegate(x);
    defer cb.free(negative);
    const absolute = try cb.primAbs(negative);
    defer cb.free(absolute);
    const root = try cb.primSqrt(absolute);
    defer cb.free(root);
    const inv = try cb.primRsqrt(root);
    defer cb.free(inv);
    const logged = try cb.primLog(inv);
    defer cb.free(logged);
    const exponent = try cb.primExp(logged);
    defer cb.free(exponent);
    const sine = try cb.primSin(exponent);
    defer cb.free(sine);
    const cosine = try cb.primCos(exponent);
    defer cb.free(cosine);
    const delta = try cb.primSubtract(sine, cosine);
    defer cb.free(delta);
    const quotient = try cb.primDivide(delta, denominator);
    defer cb.free(quotient);
    const hyperbolic = try cb.primTanh(quotient);
    defer cb.free(hyperbolic);
    const erf = try cb.primErf(hyperbolic);
    defer cb.free(erf);
    const out = (try cb.geluExact(erf)) orelse return error.UnsupportedPrimitiveOp;
    defer cb.free(out);
    return cb.toFloat32(out, std.testing.allocator);
}

fn checkArithmetic(eager: ops.ComputeBackend) !void {
    const a = std.testing.allocator;
    const planner = try PlanCompute.create(a, eager, .{ .fuse = false, .capture_listing = true });
    defer planner.destroy();
    const cb = planner.backend();
    for ([_]f32{ 0.75, 1.25, 3.5 }) |x| {
        const expected = try arithmeticForward(&eager, x);
        defer a.free(expected);
        planner.begin(68);
        const actual = try arithmeticForward(&cb, x);
        defer a.free(actual);
        try planner.end();
        try std.testing.expectEqualSlices(f32, expected, actual);
    }
    try std.testing.expectEqual(39, planner.stats.ir_tensor_calls);
    try std.testing.expectEqual(0, planner.stats.ir_backend_calls);
    try std.testing.expect(planner.stats.ir_reuses > 0);
    try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "fused_gelu_exact") != null);
}

test "plan compute reuses primitive arithmetic IR with exact GELU" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    try checkArithmetic(native.cb);
    if (comptime @import("build_options").enable_cuda) {
        try @import("../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
        const device = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(a);
        const cuda = device.computeBackend();
        defer cuda.deinit();
        const window = try @import("../finetune/cuda_training_window.zig").Window.begin(&device.ctx);
        try checkArithmetic(cuda);
        try window.finish(&device.ctx, 1);
    }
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
    var cache = Cache.init(a, .{});
    defer cache.deinit();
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
    const planned = (try runOnce(a, capable, &cache, 21, .fallback, Forward, Forward{ .input = &input })).?;
    defer a.free(planned);
    try std.testing.expectEqualSlices(f32, expected, planned);
    // The plan answered the attribution itself; the backend's entry was not called.
    try std.testing.expectEqual(@as(usize, 0), Attribution.pushes);
}

test "plan compute runs a forward that frames its own work under fallback" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var vtable: ops.ComputeBackend.VTable = undefined;
    const capable = Capable.backend(native.cb, &vtable);
    const Frames = struct {
        var calls: usize = 0;
        fn begin(_: *anyopaque) anyerror!bool {
            calls += 1;
            return true;
        }
        fn flush(_: *anyopaque) anyerror!void {
            calls += 1;
        }
        fn active(_: *anyopaque) bool {
            calls += 1;
            return true;
        }
    };
    vtable.regions.commands.beginFrame = Frames.begin;
    vtable.regions.commands.submitAndWaitFrame = Frames.flush;
    vtable.regions.commands.flushActiveFrame = Frames.flush;
    vtable.regions.commands.hasActiveFrame = Frames.active;
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const expected = try tinyForward(&native.cb, a, &input, true);
    defer a.free(expected);
    var cache = Cache.init(a, .{});
    defer cache.deinit();
    const Forward = struct {
        input: []const f32,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            // Model code that frames its stages itself, as eager encoders do.
            const framed = try cb.decoderRuntimeBeginFrame();
            if (framed and !cb.decoderRuntimeHasActiveFrame()) return error.TestUnexpectedResult;
            const out = try tinyForward(cb, std.testing.allocator, f.input, true);
            try cb.decoderRuntimeFlushActiveFrame();
            try cb.decoderRuntimeSubmitAndWaitFrame();
            return out;
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    Frames.calls = 0;
    const planned = (try runOnce(a, capable, &cache, 22, .fallback, Forward, Forward{ .input = &input })).?;
    defer a.free(planned);
    try std.testing.expectEqualSlices(f32, expected, planned);
    // The plan's segments are the frames; the backend's entries were not called.
    try std.testing.expectEqual(@as(usize, 0), Frames.calls);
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
    var cache = Cache.init(a, .{});
    defer cache.deinit();
    const Forward = struct {
        input: []const f32,
        ask_region: bool,
        saw_region: *bool,
        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            // Model code that takes a fast path when the backend has a
            // prepared weight slot.
            if (f.ask_region) if (cb.vtable.regions.decoder.linearSlotPrepared) |prepared| {
                f.saw_region.* = true;
                _ = prepared(cb.ptr, 0, 2, 2);
            };
            return tinyForward(cb, std.testing.allocator, f.input, true);
        }
        pub fn discard(_: @This(), result: []f32) void {
            std.testing.allocator.free(result);
        }
    };
    const Slots = struct {
        fn prepared(_: *anyopaque, _: usize, _: usize, _: usize) bool {
            return true;
        }
    };
    vtable.regions.decoder.linearSlotPrepared = Slots.prepared;
    var saw = false;
    // A forward that never touches a region runs through the plan.
    const planned = (try runOnce(a, capable, &cache, 11, .fallback, Forward, Forward{ .input = &input, .ask_region = false, .saw_region = &saw })).?;
    defer a.free(planned);
    try std.testing.expectEqualSlices(f32, expected, planned);
    // One that relies on a region the backend has comes back for eager.
    try std.testing.expect((try runOnce(a, capable, &cache, 12, .fallback, Forward, Forward{ .input = &input, .ask_region = true, .saw_region = &saw })) == null);
    try std.testing.expect(saw);
    // Hidden regions (converted models): the same forward sees none and
    // runs through the plan.
    saw = false;
    const converted = (try runOnce(a, capable, &cache, 14, .hidden, Forward, Forward{ .input = &input, .ask_region = true, .saw_region = &saw })).?;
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

test "plan compute defers an optional entry at a new shape when the model's plans always saw it answer" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    // zeroTensor answers at two rows and declines at four.
    const Entry = struct {
        var inner: ops.ComputeBackend = undefined;
        var calls: usize = 0;
        fn zeroTensor(ctx: *anyopaque, rows: usize, dim: usize) anyerror!?ops.CT {
            calls += 1;
            if (rows == 4) return null;
            const zeros = try std.testing.allocator.alloc(f32, rows * dim);
            defer std.testing.allocator.free(zeros);
            @memset(zeros, 0);
            return try inner.vtable.fromFloat32Shape(ctx, zeros, &.{ @intCast(rows), @intCast(dim) });
        }
    };
    Entry.inner = native.cb;
    Entry.calls = 0;
    var vtable = native.cb.vtable.*;
    vtable.zeroTensor = Entry.zeroTensor;
    const wrapped: ops.ComputeBackend = .{ .ptr = native.cb.ptr, .vtable = &vtable };
    var guides = compute.Guides.init(a);
    defer guides.deinit();
    const Forward = struct {
        fn run(backend: *const ops.ComputeBackend, allocator: std.mem.Allocator, rows: usize) ![]f32 {
            const values = try allocator.alloc(f32, rows * 2);
            defer allocator.free(values);
            for (values, 0..) |*value, i| value.* = @floatFromInt(i + 1);
            const ones = try backend.fromFloat32Shape(values, &.{ @intCast(rows), 2 });
            defer backend.free(ones);
            const zeros = (try backend.zeroTensor(rows, 2)) orelse try backend.fromFloat32Shape(values, &.{ @intCast(rows), 2 });
            defer backend.free(zeros);
            const sum = try backend.add(zeros, ones);
            defer backend.free(sum);
            return backend.toFloat32(sum, allocator);
        }
    };
    const options: compute.Options = .{ .guides = &guides, .share_entry_outcomes = true };
    // Two rows, unguided: the entry is asked and answers.
    {
        const plan = try PlanCompute.create(a, wrapped, options);
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(key("shape", &.{2}));
        const out = try Forward.run(&cb, a, 2);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, out);
        try std.testing.expectEqual(@as(u64, 2), plan.stats.eager_calls);
        try std.testing.expectEqual(compute.Guides.EntryOutcome.answered, guides.entryOutcome(.zeroTensor, .many));
    }
    // Three rows in a new plan: deferred on the model's record, one fewer
    // eager call, same values.
    {
        const plan = try PlanCompute.create(a, wrapped, options);
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(key("shape", &.{3}));
        const out = try Forward.run(&cb, a, 3);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 5, 6 }, out);
        try std.testing.expectEqual(@as(u64, 1), plan.stats.eager_calls);
        try std.testing.expectEqual(@as(u64, 1), plan.stats.shared_answers);
    }
    // Four rows: the guess is wrong, the forward diverges, the entry is
    // marked and asked on the retry, which takes the fallback.
    {
        const plan = try PlanCompute.create(a, wrapped, options);
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(key("shape", &.{4}));
        try std.testing.expectError(error.PlanDiverged, Forward.run(&cb, a, 4));
        plan.abandon();
        try std.testing.expectEqual(compute.Guides.EntryOutcome.declined, guides.entryOutcome(.zeroTensor, .many));
        plan.begin(key("shape", &.{4}));
        const out = try Forward.run(&cb, a, 4);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, &.{ 2, 4, 6, 8, 10, 12, 14, 16 }, out);
    }
    // Off by default: a plan without the option asks at a new shape.
    {
        var fresh = compute.Guides.init(a);
        defer fresh.deinit();
        fresh.noteEntry(.zeroTensor, .many, false);
        const plan = try PlanCompute.create(a, wrapped, .{ .guides = &fresh });
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(key("shape", &.{5}));
        const out = try Forward.run(&cb, a, 5);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqual(@as(u64, 2), plan.stats.eager_calls);
        try std.testing.expectEqual(@as(u64, 0), plan.stats.shared_answers);
    }
}

test "plan compute absorbs evalTensor hints of a streamed forward" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var segments: [2]u64 = undefined;
    for ([_]bool{ false, true }, &segments) |absorb, *count| {
        const plan = try PlanCompute.create(a, native.cb, .{ .absorb_eval_tensor = absorb });
        defer plan.destroy();
        const cb = plan.backend();
        plan.begin(key("eval", &.{@intFromBool(absorb)}));
        const x = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
        defer cb.free(x);
        const once = try cb.add(x, x);
        defer cb.free(once);
        try cb.evalTensor(once);
        const twice = try cb.add(once, x);
        defer cb.free(twice);
        const out = try cb.toFloat32(twice, a);
        defer a.free(out);
        try plan.end();
        try std.testing.expectEqualSlices(f32, &.{ 3, 6, 9, 12 }, out);
        count.* = plan.stats.segments;
    }
    // Absorbed, the hint ends no segment: one fewer than without.
    try std.testing.expectEqual(segments[0] - 1, segments[1]);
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

test "plan compute learns an optional entry's outcome per row band" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    var guides = Guides.init(a);
    defer guides.deinit();
    try std.testing.expectEqual(compute.RowBand.one, compute.RowBand.of(1));
    try std.testing.expectEqual(compute.RowBand.few, compute.RowBand.of(32));
    try std.testing.expectEqual(compute.RowBand.many, compute.RowBand.of(33));
    // A fused triple norm that, like Metal's, takes a decode row and
    // declines a prompt chunk's rows: its plain operands (dim, eps) are the
    // same for both.
    const Triple = struct {
        var base: ops.ComputeBackend = undefined;
        var decline = false;
        var asked: usize = 0;
        fn triple(ctx: *anyopaque, input: ops.CT, _: ops.CT, _: ops.CT, _: ops.CT, _: usize, _: f32) anyerror!?ops.RmsNormTripleResult {
            asked += 1;
            if (decline) return null;
            return .{ .first = try base.vtable.relu(ctx, input), .second = try base.vtable.relu(ctx, input), .third = try base.vtable.relu(ctx, input) };
        }
    };
    Triple.base = native.cb;
    Triple.asked = 0;
    var vtable = native.cb.vtable.*;
    vtable.rmsNormTriple = Triple.triple;
    const wrapped: ops.ComputeBackend = .{ .ptr = native.cb.ptr, .vtable = &vtable };
    const Forward = struct {
        fn run(backend: *const ops.ComputeBackend, allocator: std.mem.Allocator) !bool {
            const x = try backend.fromFloat32Shape(&.{ 1, -2, 3 }, &.{ 1, 3 });
            defer backend.free(x);
            const fused = (try backend.rmsNormTriple(x, x, x, x, 3, 1e-6)) orelse return false;
            defer backend.free(fused.second);
            defer backend.free(fused.third);
            defer backend.free(fused.first);
            const values = try backend.toFloat32(fused.first, allocator);
            allocator.free(values);
            return true;
        }
    };
    const options: compute.Options = .{ .guides = &guides, .share_entry_outcomes = true };
    // One sequence's plan: its prompt chunk (896 rows) learns the entry
    // declines, and its decode step (one row) asks again and takes it.
    {
        const plan = try PlanCompute.create(a, wrapped, options);
        defer plan.destroy();
        const cb = plan.backend();
        Triple.decline = true;
        plan.beginStep(key("chunk", &.{896}), 0, 896);
        try std.testing.expect(!try Forward.run(&cb, a));
        try plan.end();
        try std.testing.expectEqual(@as(usize, 1), Triple.asked);
        Triple.decline = false;
        plan.beginStep(key("step", &.{}), 896, 897);
        try std.testing.expect(try Forward.run(&cb, a));
        try plan.end();
        try std.testing.expectEqual(@as(usize, 2), Triple.asked);
        try std.testing.expectEqual(compute.Guides.EntryOutcome.declined, guides.entryOutcome(.rmsNormTriple, .many));
        try std.testing.expectEqual(compute.Guides.EntryOutcome.answered, guides.entryOutcome(.rmsNormTriple, .one));
    }
    // Another sequence's plan, at keys no plan recorded (so no guide
    // answers): its chunk's band recorded a decline, so the chunk asks; its
    // decode step defers the entry on the one-row band's record and still
    // takes it.
    {
        const plan = try PlanCompute.create(a, wrapped, options);
        defer plan.destroy();
        const cb = plan.backend();
        Triple.decline = true;
        plan.beginStep(key("chunk", &.{1024}), 0, 1024);
        try std.testing.expect(!try Forward.run(&cb, a));
        try plan.end();
        try std.testing.expectEqual(@as(u64, 0), plan.stats.shared_answers);
        Triple.decline = false;
        plan.beginStep(key("step", &.{1}), 1024, 1025);
        try std.testing.expect(try Forward.run(&cb, a));
        try plan.end();
        try std.testing.expectEqual(@as(u64, 1), plan.stats.shared_answers);
    }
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

test "plan compute represents the training optimizer entries" {
    // Every optimizer entry is a plan operation: the writes are deferred
    // effects and the sum of squares an eager readback.
    // The resident programs' entries too: a caller's control is a `.control`
    // operand, the primitive's request a tagged union, the norm and
    // validation inputs records.
    inline for (.{ "trainingFreshF32", "trainingAccumulateF32", "trainingAdamWManyF32", "trainingAccumulateIntoManyF32", "trainingAdamWIntoManyF32", "trainingSumSquaresManyF32", "trainingGemmF32", "trainingVocabularyLossF32", "trainingNormsF32", "trainingAdamWStepF32", "trainingAllReduceF32", "residentTrainingPrimitive", "residentTrainingInstruction", "snapshotTensorShape", "residentTrainingNorm", "residentTrainingValidate", "boundaryDownload", "elementwiseLossGradient", "consistencyLossGradient", "listwiseLossGradient", "recordLossGradient" }) |name| {
        inline for (compute.unsupported_entries) |entry_name| {
            if (comptime std.mem.eql(u8, name, entry_name)) @compileError("unsupported plan entry: " ++ name);
        }
    }
    inline for (.{ "trainingAccumulateF32", "trainingAdamWManyF32", "trainingAccumulateIntoManyF32", "trainingAdamWIntoManyF32", "trainingGemmF32", "trainingVocabularyLossF32", "trainingNormsF32", "trainingAdamWStepF32", "trainingAllReduceF32" }) |name| {
        const behavior = comptime blk: {
            @setEvalBranchQuota(100_000);
            break :blk traits.entry(@field(traits.Op, name)).behavior;
        };
        try std.testing.expect(behavior == .write);
    }
}

/// One optimizer step run directly on `eager` and again through a plan over
/// it, from the same starting state: every written tensor must match bit for
/// bit. Covers accumulation, in-place AdamW, the out-of-place forms where
/// the backend has them, and the sum of squares.
pub fn expectPlannedTrainingStepMatchesDirect(a: std.mem.Allocator, eager: ops.ComputeBackend) !void {
    const count = 37;
    const shape = [_]i32{count};
    const Step = struct {
        fn make(cb: *const ops.ComputeBackend, data: []const f32, dims: []const i32) !ops.CT {
            if (cb.vtable.residentTrainingPrimitive != null) return cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = data, .shape = dims } }, .{});
            return cb.fromFloat32Shape(data, dims);
        }
        fn values(comptime seed: usize) [count]f32 {
            var out: [count]f32 = undefined;
            for (&out, 0..) |*x, i| x.* = (@as(f32, @floatFromInt((i * (seed * 2 + 7) + seed) % 23)) - 11) / 9;
            return out;
        }
        const names = [_][]const u8{ "w0", "w1", "g0", "g1", "m0", "m1", "v0", "v1", "acc", "flag", "wo", "mo", "vo", "acc2" };
        /// Runs the step on `cb` over `state` (wrapped for `cb`). Returns the
        /// sum of squares.
        fn run(cb: *const ops.ComputeBackend, state: []const ops.CT, into: bool) !f32 {
            const w0 = state[0];
            const w1 = state[1];
            const g0 = state[2];
            const g1 = state[3];
            try cb.trainingAccumulateF32(state[8], g0, count, 0.25, true);
            try cb.trainingAccumulateF32(state[8], g1, count, 0.5, false);
            const options = ops.TrainingAdamWBatchOptions{ .lr = 0.01, .beta1 = 0.9, .beta2 = 0.999, .eps = 1e-8, .weight_decay = 0.1, .grad_scale = 0.75 };
            try cb.trainingAdamWManyF32(&.{
                .weights = &.{ w0, w1 },
                .grads = &.{ state[8], g1 },
                .m = &.{ state[4], state[5] },
                .v = &.{ state[6], state[7] },
                .elem_counts = &.{ count, count },
                .bias_correction1 = &.{ 0.1, 0.19 },
                .bias_correction2 = &.{ 0.001, 0.002 },
                .options = options,
            });
            if (into) {
                try cb.trainingAccumulateIntoManyF32(&.{
                    .previous = &.{ g0, null },
                    .grads = &.{ g1, g0 },
                    .outputs = &.{ state[13], state[12] },
                    .elem_counts = &.{ count, count },
                    .divisor = 4,
                    .renormalize = 1.5,
                });
                try cb.trainingAdamWIntoManyF32(&.{
                    .weights = &.{w1},
                    .grads = &.{state[13]},
                    .m = &.{state[5]},
                    .v = &.{state[7]},
                    .elem_counts = &.{count},
                    .bias_correction1 = &.{0.271},
                    .bias_correction2 = &.{0.003},
                    .options = options,
                    .weight_out = &.{state[10]},
                    .m_out = &.{state[11]},
                    .v_out = &.{state[12]},
                    .flag = state[9],
                });
            }
            return cb.trainingSumSquaresManyF32(&.{ .tensors = &.{ w0, w1, state[4] }, .elem_counts = &.{ count, count, count } });
        }
    };
    const into = eager.vtable.trainingAdamWIntoManyF32 != null and eager.vtable.trainingAccumulateIntoManyF32 != null and eager.vtable.trainingFreshF32 != null;
    const zero: [count]f32 = @splat(0);
    const initial = [_][count]f32{ Step.values(1), Step.values(2), Step.values(3), Step.values(4), Step.values(5), Step.values(6), zero, zero, zero };
    // Arms: direct, a plan without frames, and a plan with the backend's
    // own options (`optionsFor`: Metal command frames, CUDA segments). Each
    // runs two steps over the same state; the second step of a framed plan
    // runs its segments in frames.
    const arms = 3;
    const steps = 2;
    var results: [arms][Step.names.len][]f32 = undefined;
    var sums: [arms]f32 = undefined;
    var made: [arms]usize = @splat(0);
    defer for (0..arms) |arm| for (results[arm][0..made[arm]]) |values| a.free(values);
    for (0..arms) |arm| {
        var raw: [Step.names.len]ops.CT = undefined;
        var live: usize = 0;
        defer for (raw[0..live]) |tensor| eager.free(tensor);
        for (&initial, 0..) |*values, i| {
            // v starts non-negative.
            var start = values.*;
            if (i == 6 or i == 7) for (&start, 0..) |*x, j| {
                x.* = @as(f32, @floatFromInt(j % 5)) / 100;
            };
            raw[i] = try Step.make(&eager, &start, &shape);
            live += 1;
        }
        raw[9] = try Step.make(&eager, &.{0}, &.{1});
        live += 1;
        for (10..14) |i| {
            raw[i] = if (into) try eager.trainingFreshF32(&shape) else try Step.make(&eager, &zero, &shape);
            live += 1;
        }
        if (arm == 0) {
            for (0..steps) |_| sums[arm] = try Step.run(&eager, &raw, into);
        } else {
            const options: Options = if (arm == 1) .{} else optionsFor(&eager);
            const plan = try PlanCompute.create(a, eager, options);
            defer plan.destroy();
            const cb = plan.backend();
            var wrapped: [Step.names.len]ops.CT = undefined;
            var adopted: usize = 0;
            defer for (wrapped[0..adopted]) |tensor| cb.free(tensor);
            for (raw, &wrapped) |tensor, *out| {
                out.* = try plan.adopt(tensor);
                adopted += 1;
            }
            for (0..steps) |_| {
                plan.begin(key("training-step", &.{count}));
                sums[arm] = try Step.run(&cb, &wrapped, into);
                try plan.end();
            }
            // The writes were recorded as segment nodes, not run eagerly.
            try std.testing.expect(plan.stats.nodes >= @as(u64, if (into) 5 else 3));
            if (arm == 2) {
                try std.testing.expectEqual(@as(u64, 0), plan.stats.declined_frames);
                std.debug.print("framed training plan on {s}: frames {d}, relaunched {d}, declined {d}\n", .{ @tagName(eager.kind()), plan.stats.frames, plan.stats.relaunched, plan.stats.declined_frames });
            }
        }
        try eager.synchronize();
        for (raw, 0..) |tensor, i| {
            results[arm][i] = try eager.toFloat32(tensor, a);
            made[arm] += 1;
        }
    }
    const last = if (into) Step.names.len else 9;
    for (1..arms) |arm| {
        for (0..last) |i| {
            for (results[0][i], results[arm][i]) |direct, planned| {
                if (@as(u32, @bitCast(direct)) != @as(u32, @bitCast(planned))) {
                    std.debug.print("{s}: planned training step (arm {d}) differs from direct: {d} vs {d}\n", .{ Step.names[i], arm, planned, direct });
                    return error.TestExpectedEqual;
                }
            }
        }
        try std.testing.expectEqual(@as(u32, @bitCast(sums[0])), @as(u32, @bitCast(sums[arm])));
    }
    // The step moved the weights.
    try std.testing.expect(@as(u32, @bitCast(results[0][0][0])) != @as(u32, @bitCast(initial[0][0])));
    std.debug.print("planned training step matches direct on {s} (out-of-place forms: {})\n", .{ @tagName(eager.kind()), into });
}

test "plan compute runs a native training step bit-identical to direct" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    try expectPlannedTrainingStepMatchesDirect(a, native.cb);
}

test "plan compute runs a Metal training step bit-identical to direct" {
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").Device.init(a);
    defer device.deinit();
    try expectPlannedTrainingStepMatchesDirect(a, device.backend.computeBackend());
}

test "plan compute runs a CUDA training step bit-identical to direct" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    try @import("../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const device = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(a);
    const eager = device.computeBackend();
    defer eager.deinit();
    try expectPlannedTrainingStepMatchesDirect(a, eager);
}

test "plan compute calls between forwards follow no guide" {
    // A trainer reads its state back between steps. The second forward
    // under a key is longer than the first, so `end` stores its trace in
    // place of the guide it followed; a call after it must not read that.
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{ .adopt_foreign = true });
    defer plan.destroy();
    const cb = plan.backend();
    const raw = try native.cb.fromFloat32Shape(&.{ 1, -2, 3 }, &.{3});
    defer native.cb.free(raw);
    for (1..3) |calls| {
        plan.begin(0x6265747765656e);
        for (0..calls) |_| cb.free(try cb.relu(raw));
        try plan.end();
        try std.testing.expect(plan.guide == null);
        const between = try cb.relu(raw);
        defer cb.free(between);
        const values = try cb.toFloat32(between, a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 1, 0, 3 }, values);
    }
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

test "plan compute binds projection pairs and unequal QKV ports as single launches" {
    const Probe = struct {
        var native: ops.ComputeBackend = undefined;
        var launches: usize = 0;
        fn qkv(_: *anyopaque, x: ops.CT, wq: ops.CT, wk: ops.CT, wv: ops.CT, rows: usize, dim: usize, q: usize, kv: usize) anyerror!?ops.LinearNoBiasTripleResult {
            launches += 1;
            return try native.linearNoBiasQkv(x, wq, wk, wv, rows, dim, q, kv);
        }
    };
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    Probe.native = native.cb;
    Probe.launches = 0;
    var table = native.cb.vtable.*;
    table.linearNoBiasQkv = Probe.qkv;
    var backend = native.cb;
    backend.vtable = &table;
    const planner = try PlanCompute.create(a, backend, .{ .capture_listing = true, .frames = false });
    defer planner.destroy();
    const cb = planner.backend();
    for (0..4) |i| {
        planner.begin(901);
        const value: f32 = @floatFromInt(i + 1);
        const x = try cb.fromFloat32Shape(&.{ value, 2 }, &.{ 1, 2 });
        defer cb.free(x);
        const q = try cb.fromFloat32Shape(&.{ 1, 0, 0, 1 }, &.{ 2, 2 });
        defer cb.free(q);
        const k = try cb.fromFloat32Shape(&.{ 2, 1 }, &.{ 1, 2 });
        defer cb.free(k);
        const v = try cb.fromFloat32Shape(&.{ 3, 4 }, &.{ 1, 2 });
        defer cb.free(v);
        const triple = try cb.linearNoBiasQkv(x, q, k, v, 1, 2, 2, 1);
        defer cb.free(triple.first);
        defer cb.free(triple.second);
        defer cb.free(triple.third);
        const pair = try cb.linearNoBiasPair(triple.first, k, v, 1, 2, 1);
        cb.free(pair.first);
        defer cb.free(pair.second);
        const total = try cb.add(pair.second, triple.second);
        defer cb.free(total);
        const data = try cb.toFloat32(total, a);
        defer a.free(data);
        const third = try cb.toFloat32(triple.third, a);
        defer a.free(third);
        try planner.end();
        try std.testing.expectEqualSlices(f32, &.{5 * value + 10}, data);
        try std.testing.expectEqualSlices(f32, &.{3 * value + 8}, third);
    }
    try std.testing.expectEqual(4, Probe.launches);
    try std.testing.expect(planner.stats.ir_group_calls >= 6);
    try std.testing.expect(planner.stats.ir_reuses > 0);
    try std.testing.expect(std.mem.count(u8, planner.listing(), "fused_linear_no_bias") >= 2);
}

test "plan compute CUDA projects rounded inputs with physical FP16 and BF16 weights" {
    if (comptime !@import("build_options").enable_cuda) return;
    const a = std.testing.allocator;
    try @import("../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const device = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(a);
    var eager = device.computeBackend();
    defer eager.deinit();
    const width = 128;
    const rows = 16;
    var shape = [_]i64{ width, width };
    var weights: [width * width]u16 = @splat(0);
    var values: [rows * width]f32 = undefined;
    // Each output selects one input. Both the coefficient and the
    // activation round differently in the two formats. Check the exact
    // FP32 product after both operands have been rounded.
    for ([_]ops.GraphDType{ .f16, .bf16 }) |dtype| {
        const half = dtype == .f16;
        const name = if (half) "half.weight" else "brain.weight";
        for (0..width) |i| weights[i * width + i] = if (half) 0x3c02 else 0x3f80;
        const tensor = @import("../backends/tensor.zig").Tensor{ .data = std.mem.sliceAsBytes(&weights), .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false, .dtype = if (half) .f16 else .bf16 };
        if (half) try device.insertF16WeightFromTensor(try a.dupe(u8, name), &tensor) else try device.insertBf16WeightFromTensor(try a.dupe(u8, name), &tensor);
        try device.ctx.synchronize();
        eager.arithmetic_publication_dtype = dtype;
        const graph = @import("ml").graph;
        var g = graph.Graph.init(a);
        defer g.deinit();
        var builder = graph.Builder.init(&g);
        const input = try builder.parameter("x", graph.Shape.init(.f32, &.{ rows, width }));
        const matrix = try builder.parameter(name, graph.Shape.init(dtype, &.{ width, width }));
        const narrowed = try builder.convertDtype(input, dtype);
        try g.markOutput(try builder.linearNoBias(narrowed, matrix, rows, width, width));
        const planner = try PlanCompute.create(a, eager, .{ .capture_listing = true, .frames = false });
        defer planner.destroy();
        const cb = planner.backend();
        for (0..4) |pass| {
            for (&values, 0..) |*v, i| v.* = (if ((i + pass) % 2 == 0) @as(f32, 1) else -1) * (if (i % 3 == 0) @as(f32, 1.002) else 2);
            planner.begin(405);
            const x = try cb.fromFloat32Shape(&values, &.{ rows, width });
            defer cb.free(x);
            const weight = try cb.getWeight(name);
            defer cb.free(weight);
            const rounded = (try cb.tryConvertDType(x, dtype)) orelse return error.UnsupportedTensorType;
            defer cb.free(rounded);
            const output = try cb.linearNoBias(rounded, weight, rows, width, width);
            defer cb.free(output);
            const got = try cb.toFloat32(output, a);
            defer a.free(got);
            try planner.end();
            const raw = try eager.fromFloat32Shape(&values, &.{ rows, width });
            defer eager.free(raw);
            var result = try @import("../graph/interpreter.zig").execute(a, &g, &eager, .{ .runtime_inputs = &.{.{ .node_id = input, .value = raw }} });
            defer result.deinit(&eager);
            const actual = try eager.toFloat32(result.outputs[0], a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(f32, got, actual);
            try std.testing.expectEqual(values.len, got.len);
            for (got, values, 0..) |y, v, i| {
                const sign: f32 = if (v < 0) -1 else 1;
                const scalar: f32 = if (half) 1.001953125 else 1;
                try std.testing.expectEqual(sign * (if (i % 3 == 0) scalar else @as(f32, 2)) * scalar, y);
            }
        }
        try std.testing.expect(planner.stats.ir_reuses > 0);
        try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "convert_dtype") != null);
        try std.testing.expect(std.mem.indexOf(u8, planner.listing(), "fused_linear_no_bias") != null);
    }
}

test "plan step values keep every extra a caller declares" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const plan = try PlanCompute.create(a, native.cb, .{ .adopt_foreign = true });
    defer plan.destroy();
    // Position, length and four extras (Inkling 2's local-layer window
    // start, full page count, local first page and local page count): the
    // last two were dropped once, so appends re-recorded at every position.
    plan.beginStepWithExtra(key("step-extras", &.{}), 2304, 4608, &.{ 1280, 288, 80, 208 });
    defer plan.abandon();
    try std.testing.expectEqual(@as(u8, 2 + PlanCompute.max_step_extras), plan.dynamic_len);
    try std.testing.expectEqualSlices(u64, &.{ 2304, 4608, 1280, 288, 80, 208 }, plan.dynamic[0..plan.dynamic_len]);
}

test "plan compute follows a forward whose step operand matched another step value when recorded" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    const input = [_]f32{ 0.5, -1, 2, 3, 0.25, -0.75 };
    const plan = try PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    // Step values (position, window start); the sliced row is the window
    // start. The first forward's two values are both 0, so its recording
    // names the row by the position's slot. The second parts from it and
    // must record the row by the window start's slot, so the third and
    // fourth follow the second's recording (each re-recorded before: the
    // second hashed the row through the first's guide, by value, and the
    // third parted from that).
    // (Values other than 1: the row count, also a declared operand, is 1.)
    const steps = [_][2]u64{ .{ 0, 0 }, .{ 5, 0 }, .{ 6, 2 }, .{ 7, 2 } };
    for (steps) |step| {
        const want = try stepForward(&native.cb, a, &input, step[1]);
        defer a.free(want);
        plan.beginDynamic(key("window-step", &.{}), &step);
        const got = try stepForward(&cb, a, &input, step[1]);
        defer a.free(got);
        try plan.end();
        try std.testing.expectEqualSlices(f32, want, got);
    }
    try std.testing.expectEqual(@as(u64, 2), plan.stats.guided_forwards);
}

test "a cached forward reruns past several optional entries that decline at a new shape" {
    const a = std.testing.allocator;
    var native = try TestBackend.init(a);
    defer native.deinit(a);
    // zeroTensor and siluMultiply both answer at two rows and decline at
    // four, as the Decider's staged projections and fused FFN decline below
    // their row bounds: a forward at four rows guided by two mispredicts
    // both, one per rerun.
    const Entries = struct {
        var inner: ops.ComputeBackend = undefined;
        fn zeroTensor(ctx: *anyopaque, rows: usize, dim: usize) anyerror!?ops.CT {
            if (rows == 4) return null;
            const zeros = try std.testing.allocator.alloc(f32, rows * dim);
            defer std.testing.allocator.free(zeros);
            @memset(zeros, 0);
            return try inner.vtable.fromFloat32Shape(ctx, zeros, &.{ @intCast(rows), @intCast(dim) });
        }
        fn siluMultiply(ctx: *anyopaque, gate: ops.CT, up: ops.CT) anyerror!?ops.CT {
            _ = gate;
            const rows = (try inner.vtable.toFloat32(ctx, up, std.testing.allocator));
            defer std.testing.allocator.free(rows);
            if (rows.len == 8) return null;
            return try inner.vtable.fromFloat32Shape(ctx, rows, &.{ @intCast(rows.len / 2), 2 });
        }
    };
    Entries.inner = native.cb;
    var vtable = native.cb.vtable.*;
    vtable.zeroTensor = Entries.zeroTensor;
    vtable.siluMultiply = Entries.siluMultiply;
    const wrapped: ops.ComputeBackend = .{ .ptr = native.cb.ptr, .vtable = &vtable };
    const Forward = struct {
        allocator: std.mem.Allocator,
        rows: usize,
        pub fn run(f: @This(), backend: *ops.ComputeBackend) ![]f32 {
            const values = try f.allocator.alloc(f32, f.rows * 2);
            defer f.allocator.free(values);
            for (values, 0..) |*value, i| value.* = @floatFromInt(i + 1);
            const ones = try backend.fromFloat32Shape(values, &.{ @intCast(f.rows), 2 });
            defer backend.free(ones);
            const zeros = (try backend.zeroTensor(f.rows, 2)) orelse try backend.fromFloat32Shape(values, &.{ @intCast(f.rows), 2 });
            defer backend.free(zeros);
            const product = (try backend.siluMultiply(zeros, ones)) orelse try backend.add(zeros, ones);
            defer backend.free(product);
            return backend.toFloat32(product, f.allocator);
        }
        pub fn discard(f: @This(), result: []f32) void {
            f.allocator.free(result);
        }
    };
    var cache = Cache.init(a, .{});
    defer cache.deinit();
    for ([_]usize{ 2, 2, 4, 4 }) |rows| {
        const out = (try runOnce(a, wrapped, &cache, key("shape", &.{rows}), .hidden, Forward, Forward{ .allocator = a, .rows = rows })).?;
        defer a.free(out);
        try std.testing.expectEqual(rows * 2, out.len);
        // Two rows: the product is `ones`; four rows: `values + values`.
        for (out, 0..) |value, i| try std.testing.expectEqual(@as(f32, @floatFromInt((i + 1) * @as(usize, if (rows == 4) 2 else 1))), value);
    }
}
