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

//! Plan segments as CUDA graphs: the CUDA backend's `regions.plan_segment`.
//!
//! The plan executor (`plan/compute.zig`) brackets each segment of a
//! planned forward with a frame. Opening one starts a stream capture, so the
//! segment's kernels are recorded instead of launched; submitting it ends the
//! capture and launches the graph. A graph with the shape of one captured
//! before updates that one's executable in place (`cuGraphExecUpdate`), so
//! each guided forward pays one launch per segment instead of one per
//! kernel, and instantiation only once.
//!
//! The capture marks the backend as capturing, so work that a graph cannot
//! hold (host copies, device allocation on a cache miss, synchronization)
//! fails instead of being recorded. The plan executor then runs that segment
//! without a frame from then on and reruns the forward.
//! `ANTFLY_INFERENCE_PLAN_CUDA_GRAPHS=0` turns frames off.
//!
//! A relaunchable frame (`ops.ComputeBackend.PlanSegmentFrame`) runs the
//! same calls on the same operands every time. Its recording also notes
//! what the segment did to the planned arena: each place taken and each
//! place freed, the inputs it freed, and where its results live. When two
//! recordings under one key agree on all of that, from the same arena
//! state, the frame keeps its own executable and later runs of the segment
//! are relaunched: the arena events are replayed, result headers made at
//! their places, and the executable launched, with no call run on the
//! host.
//!
//! A frame's staged inputs (`PlanSegmentFrame.staged`) are new tensors
//! every run that the segment only reads: a one-shot encoder's rows. The
//! frame records over its own copy of each (`Staging`), so a relaunch
//! copies the new input into that copy and launches, where an input at a
//! new address would otherwise refuse the relaunch.
//!
//! A decode step's frame (`PlanSegmentFrame.step`) is relaunched across
//! steps. Its kernels that take the step's position or length read them
//! from a small device buffer written before each launch, and get the same
//! arguments every step: rotary embeddings at the step's position, the KV
//! write of its one row and its attention. Any other launch with the step's
//! values leaves the recording unreplayable. The step's KV writes are done
//! for their bookkeeping before the graph is recorded or relaunched
//! (`settleStep`), so a layer grows outside the graph, and while a step
//! runs the layers cover their sequence's reserved blocks, so they keep
//! their size and the kernels their arguments until the next reservation.

const std = @import("std");
const platform = @import("antfly_platform");
const driver_mod = @import("driver.zig");
const graph_mod = @import("graph.zig");
const buffer_mod = @import("buffer.zig");
const ops = @import("../ops.zig");
const cuda_compute = @import("cuda_compute.zig");
const plan_arena = @import("plan_arena.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CudaTensor = cuda_compute.CudaTensor;
const CT = ops.CT;

const max_execs = 32;
/// Where the step bank's rotary words start, in words (32-byte aligned).
const rope_words = 8;
/// Words of one lane of a batched step (`PlanStep.lanes`): its own plain
/// and rotary words, lane after lane.
const lane_words = 2 * rope_words;
/// Where a multi-row step (a prompt chunk's) keeps the words of its last
/// row, as a one-row step's words read: the last lane's place, which only
/// a batched step of decode rows uses.
const last_row_words = (ops.ComputeBackend.max_step_lanes - 1) * lane_words;
const max_relaunchable = 64;
/// Moved inputs of one frame are staged together up to the larger of this
/// and a quarter of the planned arena; beyond that they are read in place
/// (and so refuse a relaunch). Staging is for per-request rows and masks,
/// not weights, which must sit at stable addresses: only inputs that moved
/// count. The bound follows the arena, so a forward whose activations are
/// large (a vision tower's 31 MB of rows at 1,120 image tokens beside an
/// arena of several hundred MB) stages its rows, while a small decode frame
/// never holds more than this much staging per key.
const min_staged_bytes: usize = 16 << 20;

fn stagingBound(self: *const CudaCompute) usize {
    return @max(min_staged_bytes, self.plan_arena.buffer.len / 4);
}

pub const Stats = struct {
    /// Frames recorded and launched as a graph.
    launched: u64 = 0,
    /// Launches that updated a cached executable, and new instantiations.
    updated: u64 = 0,
    instantiated: u64 = 0,
    /// Frames abandoned while recording, or whose graph failed to build.
    cancelled: u64 = 0,
    failed: u64 = 0,
    /// Frames relaunched without a recording, and frames whose two
    /// recordings agreed and so gained their own executable.
    relaunched: u64 = 0,
    verified: u64 = 0,
    /// Verified frames whose arena replay or KV layers no longer matched.
    refused: u64 = 0,
    /// Relaunchable recordings that did something a relaunch cannot repeat.
    broken: u64 = 0,
    /// Relaunchable recordings not kept: no results named, a graph node
    /// that cannot be fingerprinted, or a result not made in the frame.
    unkept_no_outputs: u64 = 0,
    unkept_fingerprint: u64 = 0,
    unkept_outputs: u64 = 0,
    /// Kept recordings that were the first under their key and arena
    /// state, and those that disagreed with the one before them.
    recordings_first: u64 = 0,
    recordings_disagreed: u64 = 0,
    /// Unframed segments run as their step's frame (`rehearse`).
    rehearsed: u64 = 0,
    /// Frames failed because a library plan (cuBLASLt) was not cached
    /// when the capture asked for it: plans are found in the unframed
    /// recording, so this counts the safety net.
    library_plan_misses: u64 = 0,
    /// Executable updates the driver refused, and the host time spent in
    /// updates and instantiations.
    update_failures: u64 = 0,
    update_ns: u64 = 0,
    instantiate_ns: u64 = 0,
};

/// What a relaunchable frame did to the planned arena, in order.
const Event = union(enum) {
    place: struct { len: usize, address: u64 },
    /// A place made inside the frame, freed inside it.
    release: u64,
    /// The input at this index, freed inside the frame.
    release_input: u32,
};

const Output = struct {
    /// The `place` event its storage came from.
    event: u32,
    dtype: @FieldType(CudaTensor, "dtype"),
    shape: []i64,
    elem_count: usize,
    /// A strict resident result (the boundary entries' tensors) is made
    /// again as one.
    strict_resident: bool = false,
    /// A result that views part of the tensor made over the place.
    view: ?View = null,
};

/// Where a result's storage sits in its parent's, and the parent's type.
pub const View = struct {
    /// The frame input the parent is, when it is one; else the parent is
    /// made over the output's place.
    input: ?u32 = null,
    offset: u64,
    len: u64,
    parent_dtype: @FieldType(CudaTensor, "dtype"),
    parent_elem_count: usize,
};

/// A relaunchable frame's recording.
const Log = struct {
    key: u64,
    planner_state: u64,
    inputs: []u64 = &.{},
    /// The inputs' element counts, lengths and types (`inputShapes`): a
    /// relaunch reads inputs of the sizes recorded, as a kernel planned
    /// from an input's size (a page table's length) launched with it.
    input_shapes: u64 = 0,
    dying: []bool = &.{},
    events: std.ArrayList(Event) = .empty,
    outputs: []Output = &.{},
    /// `fingerprint` of the recorded graph.
    launches: u64 = 0,
    /// Something the frame did cannot be replayed (an allocation outside
    /// the arena, a launch with the step's own values).
    broken: bool = false,
    /// A decode step's frame, and what its kernels take from the KV layers
    /// it writes (`settleStep`).
    step: bool = false,
    settled: u64 = 0,
    /// The first written layer's facts, to name what changed when a
    /// relaunch is refused.
    first_layer: [16]u64 = @splat(0),

    /// Whether a view result is made over `event`'s place.
    fn parentOf(self: *const Log, event: u32) bool {
        for (self.outputs) |output| {
            if (output.view != null and output.event == event) return true;
        }
        return false;
    }

    fn deinit(self: *Log, allocator: std.mem.Allocator) void {
        allocator.free(self.inputs);
        allocator.free(self.dying);
        self.events.deinit(allocator);
        for (self.outputs) |output| allocator.free(output.shape);
        allocator.free(self.outputs);
        self.* = undefined;
    }

    fn same(self: *const Log, other: *const Log) bool {
        if (self.launches != other.launches or self.step != other.step or self.settled != other.settled) {
            diagLog("launches/step/settled ({d}!={d} or {}!={} or {d}!={d})", .{ self.launches, other.launches, self.step, other.step, self.settled, other.settled });
            return false;
        }
        if (self.planner_state != other.planner_state or self.events.items.len != other.events.items.len or self.outputs.len != other.outputs.len) {
            diagLog("planner_state/events/outputs ({d}!={d} or {d}!={d} or {d}!={d})", .{ self.planner_state, other.planner_state, self.events.items.len, other.events.items.len, self.outputs.len, other.outputs.len });
            return false;
        }
        if (!std.mem.eql(u64, self.inputs, other.inputs) or !std.mem.eql(bool, self.dying, other.dying) or self.input_shapes != other.input_shapes) {
            diagLog("inputs/dying differ (lens {d}/{d}, {d}/{d})", .{ self.inputs.len, other.inputs.len, self.dying.len, other.dying.len });
            return false;
        }
        for (self.events.items, other.events.items, 0..) |a, b, i| if (!std.meta.eql(a, b)) {
            diagLog("event {d} differs", .{i});
            return false;
        };
        for (self.outputs, other.outputs, 0..) |a, b, i| {
            if (a.event != b.event or a.dtype != b.dtype or a.elem_count != b.elem_count or !std.mem.eql(i64, a.shape, b.shape) or !std.meta.eql(a.view, b.view)) {
                diagLog("output {d} differs", .{i});
                return false;
            }
        }
        return true;
    }
};

/// A relaunchable frame's own copies of its staged inputs, one per input
/// index (empty where an input is not staged), under its frame key.
const Staging = struct {
    buffers: []buffer_mod.DeviceBuffer = &.{},

    fn deinit(self: *Staging, owner: *CudaCompute) void {
        for (self.buffers) |*buffer| if (buffer.ptr != 0) buffer.free(&owner.ctx);
        owner.allocator.free(self.buffers);
        self.* = .{};
    }

    /// Give the copies back without waiting for the device: launches that
    /// read them may still be queued, so they go to the deferred frees.
    fn release(self: *Staging, owner: *CudaCompute) void {
        for (self.buffers) |*buffer| if (buffer.ptr != 0) cuda_compute.deferFreeWithoutWait(owner, buffer);
        owner.allocator.free(self.buffers);
        self.* = .{};
    }
};

/// Free the staging copies of `frame_key` unless another relaunchable entry
/// under that key (another arena state, `relaunchKey`) still holds an
/// executable: its recording reads the copies at their addresses.
fn releaseStagingUnlessShared(self: *CudaCompute, frame_key: u64) void {
    const state = &self.plan_frame;
    var others = state.relaunchable.valueIterator();
    while (others.next()) |other| {
        if (other.log.key == frame_key and other.exec != null) return;
    }
    if (state.staging.fetchRemove(frame_key)) |staged| {
        var copies = staged.value;
        copies.release(self);
    }
}

/// A staged input whose header reads its staging copy while the open frame
/// records, and the address it is put back to.
const Swap = struct { tensor: *CudaTensor, ptr: u64 };

const Relaunchable = struct {
    log: Log,
    /// Its own executable once a second recording agreed.
    exec: driver_mod.CUgraphExec = null,
    used: u64 = 0,
};

const Cached = struct {
    exec: driver_mod.CUgraphExec = null,
    nodes: usize = 0,
    used: u64 = 0,
    /// The frame key it was last launched for.
    key: u64 = 0,
};

/// Updates of a cached executable tried for one graph before a new one is
/// instantiated. Each refused update costs about as much as it saves, so a
/// workload with many shapes (a long transcription's windows) must not try
/// every cached executable of a matching node count for every frame.
/// `ANTFLY_INFERENCE_PLAN_CUDA_UPDATE_ATTEMPTS` sets it (32 tries every one).
const default_update_attempts = 2;

fn updateAttempts() usize {
    return platform.env.getenvUsize("ANTFLY_INFERENCE_PLAN_CUDA_UPDATE_ATTEMPTS") orelse default_update_attempts;
}

pub const State = struct {
    active: bool = false,
    /// The open frame's key.
    frame_key: u64 = 0,
    /// Whether segments of this backend's plans are captured as graphs; a
    /// model whose forwards come in many shapes may turn it off (see
    /// `native_parakeet.zig` `openCuda`).
    graphs: bool = true,
    execs: [max_execs]Cached = @splat(.{}),
    clock: u64 = 0,
    stats: Stats = .{},
    /// The open frame's recording, when it is relaunchable.
    log: ?Log = null,
    relaunchable: std.AutoHashMapUnmanaged(u64, Relaunchable) = .empty,
    /// Staged inputs' copies, by frame key (`Staging`).
    staging: std.AutoHashMapUnmanaged(u64, Staging) = .empty,
    /// The open frame's staged inputs, put back when it ends.
    swapped: std.ArrayListUnmanaged(Swap) = .empty,
    /// The open frame's decode step, and the device words its kernels read
    /// it from: position, position, length, length, 0.
    step: ?ops.ComputeBackend.PlanStep = null,
    step_bank: buffer_mod.DeviceBuffer = .{},
    /// The step's words: position, position, length, length, 0; then at
    /// `rope_words` the same with the rotary position (`PlanStep.rope_position`).
    /// A batched step's lane `l` has its words at `l * lane_words`; each
    /// lane's word 5 is its local window's first key.
    step_words: [ops.ComputeBackend.max_step_lanes * lane_words]u32 = @splat(0),
    /// A step's KV writes running for their bookkeeping only.
    settling: bool = false,
    /// The step of an unframed segment run as its frame would run
    /// (`rehearse`): its calls read the step's words as a recorded frame's
    /// do, so the arena layout recorded around them is the frames'.
    rehearsal: ?ops.ComputeBackend.PlanStep = null,
    /// cuBLASLt's capture plan misses when the open frame began.
    library_misses_at_begin: usize = 0,
    /// The first written layer's facts at the last settle.
    settled_first: [16]u64 = @splat(0),
    refusals_logged: u8 = 0,
    /// Pinned host slots a planned greedy step's token lands in
    /// (`stageToken`), each with the event that marks its copy done.
    token_host: ?[*]u32 = null,
    token_events: [token_slots]driver_mod.CUevent = @splat(null),
    token_integer: [token_slots]bool = @splat(false),
    /// A backend whose every frame under one key makes the same calls by
    /// construction (`resident_plan.Planner`): the first recording gets its
    /// executable, without waiting for a second that agrees.
    trust_first_recording: bool = false,
    /// The open frame's inputs, for the fingerprint trace to name what a
    /// moved kernel argument points into. Diagnostic only.
    trace_inputs: []const CT = &.{},
};

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, why a second recording under one
/// relaunchable key did not agree with the first, capped at 8 lines.
var same_diag_logged: u8 = 0;
fn diagLog(comptime fmt: []const u8, args: anytype) void {
    if (same_diag_logged >= 8) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    same_diag_logged += 1;
    std.log.info("plan: relaunchable recordings differ: " ++ fmt, args);
}

fn enabled() bool {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_CUDA_GRAPHS") orelse return true;
    return !std.mem.eql(u8, value, "0");
}

/// Cached executables `executableFor` keeps, at most `max_execs`.
/// `ANTFLY_INFERENCE_PLAN_CUDA_GRAPH_EXECS=<n>` keeps fewer (measuring what
/// their device memory costs).
fn execSlots() usize {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_CUDA_GRAPH_EXECS") orelse return max_execs;
    const count = std.fmt.parseInt(usize, value, 10) catch return max_execs;
    return std.math.clamp(count, 1, max_execs);
}

/// `ANTFLY_INFERENCE_PLAN_CUDA_RELAUNCH_LIMIT=<n>` relaunches at most `n`
/// frames, to find the relaunch that changes a result. Diagnostic only.
fn relaunchLimit() ?u64 {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_CUDA_RELAUNCH_LIMIT") orelse return null;
    return std.fmt.parseInt(u64, value, 10) catch null;
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first relaunches: the frame,
/// its step and what its results are.
var relaunches_logged: u8 = 0;
fn noteRelaunch(self: *const CudaCompute, log: *const Log, frame: *const ops.ComputeBackend.PlanSegmentFrame) void {
    if (relaunches_logged >= 96) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    relaunches_logged += 1;
    var input_views: usize = 0;
    var place_views: usize = 0;
    for (log.outputs) |output| if (output.view) |view| {
        if (view.input != null) input_views += 1 else place_views += 1;
    };
    const length: i64 = if (frame.step) |step| @intCast(step.length) else -1;
    std.log.info("cuda plan relaunch {d}: frame {x} step {d}, {d} inputs, {d} results ({d} views of inputs, {d} of places), {d} events", .{ self.plan_frame.stats.relaunched, frame.key, length, log.inputs.len, log.outputs.len, input_views, place_views, log.events.items.len });
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first instantiations of
/// cached executables: their node count and how many are cached.
var instantiations_logged: u8 = 0;
fn noteInstantiated(slots: []const Cached, nodes: usize) void {
    if (instantiations_logged >= 48) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    instantiations_logged += 1;
    var held: usize = 0;
    var held_nodes: usize = 0;
    for (slots) |cached| if (cached.exec != null) {
        held += 1;
        held_nodes += cached.nodes;
    };
    std.log.info("cuda plan frames: instantiated {d} nodes; {d} executables cached, {d} nodes", .{ nodes, held, held_nodes });
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first relaunchable frames
/// that gained their own executable: its node count and how many
/// relaunchable frames hold one.
var verified_logged: u8 = 0;
fn noteVerified(self: *CudaCompute, nodes: usize) void {
    if (verified_logged >= 48) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    verified_logged += 1;
    var held: usize = 0;
    var it = self.plan_frame.relaunchable.valueIterator();
    while (it.next()) |entry| if (entry.exec != null) {
        held += 1;
    };
    std.log.info("cuda plan frames: relaunchable executable of {d} nodes; {d} of {d} relaunchable frames hold one", .{ nodes, held, self.plan_frame.relaunchable.count() });
}

fn compute(ctx: *anyopaque) *CudaCompute {
    return @ptrCast(@alignCast(ctx));
}

pub fn beginFrame(ctx: *anyopaque, frame: *const ops.ComputeBackend.PlanSegmentFrame) anyerror!bool {
    const self = compute(ctx);
    if (!enabled() or !self.plan_frame.graphs or self.plan_frame.active or self.debug_cuda_graph_capture_active) return false;
    if (try self.ctx.streamCaptureActive()) return false;
    const relaunchable = frame.relaunchable;
    const step = if (relaunchable) frame.step else null;
    var settled: u64 = 0;
    if (step) |current| {
        // Unframed, the segment does these writes itself.
        settled = settleStep(self, frame, current) catch return false;
        uploadStep(self, current) catch return false;
    } else if (frame.step) |current| {
        // A step frame that will not relaunch (a prompt chunk's) still grows
        // its KV layers here: a layer's growth allocates, which a capture
        // refuses.
        _ = settleStep(self, frame, current) catch return false;
    }
    if (relaunchable) try stageInputs(self, frame);
    graph_mod.beginCapture(&self.ctx) catch |err| {
        restoreInputs(self);
        return err;
    };
    self.plan_frame.library_misses_at_begin = libraryPlanMisses(self);
    self.debug_cuda_graph_capture_active = true;
    self.plan_frame.active = true;
    self.plan_frame.frame_key = frame.key;
    self.plan_frame.step = step;
    if (relaunchable) startLog(self, frame, step != null, settled) catch dropLog(self);
    self.plan_frame.trace_inputs = frame.inputs;
    // No CUDA step entry reads a batched step's other lanes' words: their
    // calls would bake their lanes' values in.
    if (step) |current| if (current.lane_count > 1) breakStepFor(self, "batched step lanes");
    return true;
}

/// Point each staged input of `frame` that moved at the frame's copy of it,
/// filled from the input, so the recording reads the copy (`Staging`). An
/// input moved when the last recording under this frame's key read it at
/// another address, or it was staged before: a first recording stages
/// nothing, and inputs that keep their address (weights) are read in place.
/// Moved inputs larger than `stagingBound` together are not staged.
fn stageInputs(self: *CudaCompute, frame: *const ops.ComputeBackend.PlanSegmentFrame) !void {
    const state = &self.plan_frame;
    std.debug.assert(state.swapped.items.len == 0);
    if (frame.staged.len != frame.inputs.len) return;
    const arena_state = plan_arena.plannerState(self) orelse return;
    const last: ?*const Log = if (state.relaunchable.getPtr(relaunchKey(frame.key, arena_state))) |entry| &entry.log else null;
    const known = state.staging.getPtr(frame.key);
    const moved = try self.allocator.alloc(bool, frame.inputs.len);
    defer self.allocator.free(moved);
    var total: usize = 0;
    for (frame.inputs, frame.staged, moved, 0..) |ct, staged, *stage, index| {
        const tensor = cuda_compute.tensorFromCt(ct);
        const was_staged = if (known) |copies| index < copies.buffers.len and copies.buffers[index].len != 0 else false;
        const elsewhere = if (last) |log| log.inputs.len == frame.inputs.len and log.inputs[index] != tensor.buffer.ptr else false;
        stage.* = staged and tensor.buffer.len != 0 and (was_staged or elsewhere);
        if (!staged and elsewhere) noteUnstageable(frame, index, tensor);
        if (stage.*) total +|= tensor.buffer.len;
    }
    if (total > stagingBound(self)) {
        noteUnstaged(moved, frame, total);
        return;
    }
    if (total == 0) return;
    const slot = try state.staging.getOrPut(self.allocator, frame.key);
    if (!slot.found_existing) slot.value_ptr.* = .{};
    const staging = slot.value_ptr;
    if (staging.buffers.len != frame.inputs.len) {
        staging.deinit(self);
        staging.buffers = try self.allocator.alloc(buffer_mod.DeviceBuffer, frame.inputs.len);
        @memset(staging.buffers, .{});
    }
    try state.swapped.ensureTotalCapacity(self.allocator, frame.inputs.len);
    errdefer restoreInputs(self);
    for (frame.inputs, moved, staging.buffers, 0..) |ct, stage, *copy, index| {
        if (!stage) continue;
        const tensor = cuda_compute.tensorFromCt(ct);
        noteStaged(frame, index, tensor, copy.len != tensor.buffer.len);
        if (copy.len != tensor.buffer.len) {
            if (copy.ptr != 0) copy.free(&self.ctx);
            copy.* = .{};
            copy.* = try buffer_mod.DeviceBuffer.alloc(&self.ctx, tensor.buffer.len);
        }
        try copy.copyFromDevice(&self.ctx, tensor.buffer, tensor.buffer.len);
        state.swapped.appendAssumeCapacity(.{ .tensor = tensor, .ptr = tensor.buffer.ptr });
        tensor.buffer.ptr = copy.ptr;
    }
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first frames whose moved
/// inputs were too large to stage: how many moved and the largest.
var unstaged_logged: u8 = 0;
fn noteUnstaged(moved: []const bool, frame: *const ops.ComputeBackend.PlanSegmentFrame, total: usize) void {
    if (unstaged_logged >= 8) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    unstaged_logged += 1;
    var count: usize = 0;
    var largest: usize = 0;
    for (moved, frame.inputs) |stage, ct| if (stage) {
        count += 1;
        largest = @max(largest, cuda_compute.tensorFromCt(ct).buffer.len);
    };
    std.log.info("cuda plan frame {x}: {d} of {d} inputs moved, {d} bytes (largest {d}), over the staging bound: read in place", .{ frame.key, count, frame.inputs.len, total, largest });
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first staged inputs: which,
/// their size, and whether their copy had to be made again.
var staged_logged: u8 = 0;
fn noteStaged(frame: *const ops.ComputeBackend.PlanSegmentFrame, index: usize, tensor: *const CudaTensor, remade: bool) void {
    if (staged_logged >= 48) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    staged_logged += 1;
    std.log.info("cuda plan frame {x}: stages input {d} ({d} values, {d} bytes, {s}){s}", .{ frame.key, index, tensor.elem_count, tensor.buffer.len, @tagName(tensor.dtype), if (remade) ", copy made again" else "" });
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first inputs that moved since
/// the last recording but may not be staged (the plan reads them in place).
fn noteUnstageable(frame: *const ops.ComputeBackend.PlanSegmentFrame, index: usize, tensor: *const CudaTensor) void {
    if (staged_logged >= 48) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    staged_logged += 1;
    std.log.info("cuda plan frame {x}: input {d} ({d} values, {d} bytes) moved but is read in place", .{ frame.key, index, tensor.elem_count, tensor.buffer.len });
}

/// Put the open frame's staged inputs back at their own storage.
fn restoreInputs(self: *CudaCompute) void {
    for (self.plan_frame.swapped.items) |swap| swap.tensor.buffer.ptr = swap.ptr;
    self.plan_frame.swapped.clearRetainingCapacity();
}

/// The frame's copy of staged input `index` when the recording read it at
/// `address` and it has the input's length.
fn stagedCopy(self: *CudaCompute, frame: *const ops.ComputeBackend.PlanSegmentFrame, index: usize, address: u64) ?buffer_mod.DeviceBuffer {
    if (index >= frame.staged.len or !frame.staged[index]) return null;
    const staging = self.plan_frame.staging.getPtr(frame.key) orelse return null;
    if (index >= staging.buffers.len) return null;
    const copy = staging.buffers[index];
    if (copy.ptr != address or copy.len != cuda_compute.tensorFromCt(frame.inputs[index]).buffer.len) return null;
    return copy;
}

fn libraryPlanMisses(self: *const CudaCompute) usize {
    const blas = if (self.cublaslt) |*blas| blas else return 0;
    return @atomicLoad(usize, &blas.capture_plan_misses, .monotonic);
}

fn startLog(self: *CudaCompute, frame: *const ops.ComputeBackend.PlanSegmentFrame, step: bool, settled: u64) !void {
    dropLog(self);
    const planner_state = plan_arena.plannerState(self) orelse return;
    const inputs = try self.allocator.alloc(u64, frame.inputs.len);
    errdefer self.allocator.free(inputs);
    for (frame.inputs, inputs) |tensor, *address| address.* = cuda_compute.tensorFromCt(tensor).buffer.ptr;
    const dying = try self.allocator.dupe(bool, frame.dying);
    self.plan_frame.log = .{ .key = frame.key, .planner_state = planner_state, .inputs = inputs, .input_shapes = inputShapes(frame), .dying = dying, .step = step, .settled = settled, .first_layer = self.plan_frame.settled_first };
}

/// The step a decode step's frame records, or an unframed segment
/// rehearses.
fn currentStep(self: *const CudaCompute) ?ops.ComputeBackend.PlanStep {
    const state = &self.plan_frame;
    if (state.active) return state.step;
    return state.rehearsal;
}

/// The step's words, while a decode step's frame records or a segment
/// rehearses one.
fn stepBank(self: *const CudaCompute) ?buffer_mod.DeviceBuffer {
    const state = &self.plan_frame;
    if (currentStep(self) == null or state.step_bank.ptr == 0) return null;
    return state.step_bank;
}

/// Run the next segment unframed as a frame carrying `step` runs it, or
/// stop (`PlanSegmentRegion.rehearse`). The calls read the step's words and
/// KV layers cover their reserved blocks, as in the frame, so they choose
/// the same kernels and ask for the same scratch; the KV writes do their
/// own bookkeeping, there being no `settleStep`.
pub fn rehearse(ctx: *anyopaque, step: ?ops.ComputeBackend.PlanStep) anyerror!void {
    const self = compute(ctx);
    const state = &self.plan_frame;
    if (step) |current| {
        if (state.active) return error.InvalidCudaState;
        try uploadStep(self, current);
        state.rehearsal = current;
        state.stats.rehearsed += 1;
    } else state.rehearsal = null;
}

/// The step's words for a rotary embedding at `position_offset`, when that
/// is the step's position; the launch then passes position 0.
pub fn stepScalars(self: *CudaCompute, position_offset: usize) ?buffer_mod.DeviceBuffer {
    const bank = stepBank(self) orelse return null;
    const step = currentStep(self).?;
    if (position_offset == step.position) return bank;
    // A step whose rotary position is shifted from its cache row (M-RoPE
    // text after an image) reads it from the rotary words.
    if (step.rope_position) |rope| if (position_offset == rope)
        return bank.borrowRange(rope_words * @sizeOf(u32), rope_words * @sizeOf(u32)) catch null;
    if (position_offset == step.length) breakStepFor(self, "rotary at the step's length");
    return null;
}

/// Lane `lane`'s words of a batched step (`PlanCompute.beginStepLanes`) for
/// a call at that lane's cache row `position`: position, position, length,
/// length, 0, window start. A call names its lane in its request; outside
/// a batched step lane 0 is the step itself. Null when the call is at
/// another row (it takes no step value).
pub fn stepLaneScalars(self: *CudaCompute, lane: u2, position: usize) ?buffer_mod.DeviceBuffer {
    const bank = stepBank(self) orelse return null;
    const step = currentStep(self).?;
    const lane_position = if (step.lane_count == 0) (if (lane == 0) step.position else return null) else if (lane < step.lane_count) step.lanes[lane].position else return null;
    if (position != lane_position) return null;
    return bank.borrowRange(@as(usize, lane) * lane_words * @sizeOf(u32), lane_words * @sizeOf(u32)) catch null;
}

/// The step's words for a KV write of the step's one row; the launch then
/// passes a total of one row.
pub fn stepWriteScalars(self: *CudaCompute, total_tokens: usize, suffix_tokens: usize) ?buffer_mod.DeviceBuffer {
    const bank = stepBank(self) orelse return null;
    if (total_tokens == currentStep(self).?.length and suffix_tokens == 1) return bank;
    breakStepFor(self, "kv write shape");
    return null;
}

/// The step's words for attention over the step's whole sequence; the
/// launch then passes one key at position 0.
pub fn stepAttentionScalars(self: *CudaCompute, kv_tokens: usize, total_tokens: usize) ?buffer_mod.DeviceBuffer {
    const bank = stepBank(self) orelse return null;
    const step = currentStep(self).?;
    const length = step.length;
    if (kv_tokens == length and total_tokens == length) {
        // The kernels read the query's row from the words' position, which
        // is the step's own row only in a one-row step. A prompt chunk's
        // last-row attention (a shared-KV layer's) reads the last-row words
        // instead; with the chunk's first row there it attended from the
        // wrong row.
        if (step.position + 1 == length) return bank;
        if (step.lane_count == 0) return bank.borrowRange(last_row_words * @sizeOf(u32), lane_words * @sizeOf(u32)) catch null;
    }
    breakStepFor(self, "attention length");
    return null;
}

/// The step's words for a call over the step's whole sequence (a live
/// key count equal to the step's length), else null. Unlike
/// `stepAttentionScalars`, a call over another length (an encoder's keys)
/// leaves the recording replayable: such a call takes no step value.
pub fn stepLengthScalars(self: *CudaCompute, tokens: usize) ?buffer_mod.DeviceBuffer {
    const bank = stepBank(self) orelse return null;
    return if (tokens == currentStep(self).?.length) bank else null;
}

/// The step's words for a write of the step's one row at `row`, else null
/// (a write elsewhere takes no step value).
pub fn stepRowScalars(self: *CudaCompute, row: usize, rows: usize) ?buffer_mod.DeviceBuffer {
    const bank = stepBank(self) orelse return null;
    // The kernels write the row before the step's length (the words'
    // length - 1): only a one-row step's own row is that row.
    const step = currentStep(self).?;
    return if (rows == 1 and row == step.position and step.length == row + 1) bank else null;
}

/// Whether `value` is one of the step's own values while a decode step's
/// frame records or a segment rehearses one: a launch that bakes it in
/// must break the step (`breakStepFor`).
pub fn stepTakes(self: *const CudaCompute, value: usize) bool {
    const step = currentStep(self) orelse return false;
    return value == step.position or value == step.length;
}

/// A launch inside a decode step's frame took the step's own values: the
/// recording cannot run another step.
pub fn breakStep(self: *CudaCompute) void {
    breakStepFor(self, "step value");
}

pub fn breakStepFor(self: *CudaCompute, cause: []const u8) void {
    if (self.plan_frame.step == null) return;
    if (self.plan_frame.log) |*log| markBroken(log, cause);
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first reasons a recording
/// became unreplayable, capped at 32 lines.
var broken_diag_logged: u8 = 0;
fn markBroken(log: *Log, cause: []const u8) void {
    if (!log.broken and broken_diag_logged < 32) {
        if (platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS")) |value| if (std.mem.eql(u8, value, "1")) {
            broken_diag_logged += 1;
            std.log.info("cuda plan frame {x}: not replayable: {s} (after {d} events, in {s})", .{ log.key, cause, log.events.items.len, @import("../../plan/compute.zig").runningOpName() });
        };
    }
    log.broken = true;
}

/// KV layers cover their sequence's reserved blocks while a step is
/// settled or recorded.
pub fn coverReserved(self: *const CudaCompute) bool {
    const state = &self.plan_frame;
    return state.settling or currentStep(self) != null;
}

/// Do a decode step's KV writes for their bookkeeping, before its graph is
/// recorded or relaunched: a layer grows here, outside the graph. Returns a
/// hash of what the step's kernels take from the layers.
fn settleStep(self: *CudaCompute, frame: *const ops.ComputeBackend.PlanSegmentFrame, step: ops.ComputeBackend.PlanStep) !u64 {
    var hasher = std.hash.Wyhash.init(0);
    self.plan_frame.settling = true;
    defer self.plan_frame.settling = false;
    var first = true;
    for (frame.inputs) |ct| {
        const binding = cuda_compute.tensorFromCt(ct).paged_kv orelse continue;
        if (binding.request.plane != .keys) continue;
        const facts = try cuda_compute.settlePlanStepKv(self, binding.request, step.length, step.length -| step.position);
        if (first) self.plan_frame.settled_first = facts;
        first = false;
        hasher.update(std.mem.sliceAsBytes(&facts));
    }
    return hasher.final();
}

fn uploadStep(self: *CudaCompute, step: ops.ComputeBackend.PlanStep) !void {
    const state = &self.plan_frame;
    if (state.step_bank.ptr == 0) state.step_bank = try buffer_mod.DeviceBuffer.alloc(&self.ctx, state.step_words.len * @sizeOf(u32));
    const position = std.math.cast(u32, step.position) orelse return error.InvalidCudaState;
    const length = std.math.cast(u32, step.length) orelse return error.InvalidCudaState;
    const rope = std.math.cast(u32, step.rope_position orelse step.position) orelse return error.InvalidCudaState;
    state.step_words = @splat(0);
    state.step_words[0..5].* = .{ position, position, length, length, 0 };
    state.step_words[rope_words..][0..5].* = .{ rope, rope, length, length, 0 };
    if (step.lane_count == 0 and length > position + 1) state.step_words[last_row_words..][0..5].* = .{ length - 1, length - 1, length, length, 0 };
    for (step.lanes[0..step.lane_count], 0..) |lane, index| {
        const lane_position = std.math.cast(u32, lane.position) orelse return error.InvalidCudaState;
        const lane_length = std.math.cast(u32, lane.length) orelse return error.InvalidCudaState;
        const window = std.math.cast(u32, lane.window_start) orelse return error.InvalidCudaState;
        const words = state.step_words[index * lane_words ..][0..lane_words];
        // Lane 0 keeps its rotary words (a shifted position applies to it).
        words[0..6].* = .{ lane_position, lane_position, lane_length, lane_length, 0, window };
        if (index != 0) words[rope_words..][0..6].* = .{ lane_position, lane_position, lane_length, lane_length, 0, window };
    }
    try cuda_compute.uploadPlanStepScalars(self, state.step_bank, std.mem.sliceAsBytes(&state.step_words));
    // The RMS-norm q8_1 mirror ring hands out one of a few fixed slots in
    // round robin, so a kernel that writes or reads a slot captures that
    // slot's literal address. Pin the ring to the same starting slot every
    // step: otherwise a step whose live-mirror count is not a multiple of
    // the ring's size would leave the next step's capture starting one slot
    // further around than the step before it, and no two decode steps'
    // recordings would ever agree on a mirror-addressed kernel's arguments.
    cuda_compute.resetRmsQ8RingPhase(self);
}

fn dropLog(self: *CudaCompute) void {
    if (self.plan_frame.log) |*log| log.deinit(self.allocator);
    self.plan_frame.log = null;
}

pub fn notePlace(self: *CudaCompute, len: usize, address: u64) void {
    const log = if (self.plan_frame.log) |*log| log else return;
    log.events.append(self.allocator, .{ .place = .{ .len = len, .address = address } }) catch {
        markBroken(log, "event log allocation");
    };
}

pub fn notePlaceMissed(self: *CudaCompute, len: usize, miss: @import("../../plan/layout.zig").Planner.Miss) void {
    if (self.plan_frame.log) |*log| markBrokenBytes(log, switch (miss) {
        .none, .not_replaying, .fewer_allocations => "arena place missed",
        .past_recording => "arena place missed (past the recording)",
        .other_size => "arena place missed (recorded at another size)",
        .unplanned => "arena place missed (unplanned: the recording never released it)",
        .overlaps_live => "arena place missed (its place is still live)",
    }, len);
}

pub fn noteOrdinaryAllocation(self: *CudaCompute, len: usize) void {
    if (self.plan_frame.log) |*log| markBrokenBytes(log, "ordinary allocation", len);
}

pub fn noteOrdinaryRelease(self: *CudaCompute, len: usize) void {
    if (self.plan_frame.log) |*log| markBrokenBytes(log, "ordinary release", len);
}

fn markBrokenBytes(log: *Log, cause: []const u8, len: usize) void {
    if (!log.broken and broken_diag_logged < 32) {
        if (platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS")) |value| if (std.mem.eql(u8, value, "1")) {
            broken_diag_logged += 1;
            std.log.info("cuda plan frame {x}: not replayable: {s} of {d} bytes (after {d} events, in {s})", .{ log.key, cause, len, log.events.items.len, @import("../../plan/compute.zig").runningOpName() });
        };
    }
    log.broken = true;
}

pub fn noteRelease(self: *CudaCompute, address: u64) void {
    const log = if (self.plan_frame.log) |*log| log else return;
    // The arena reuses places, so an input's address can be placed and
    // freed again after the input itself was freed.
    var index = log.events.items.len;
    const placed_here = while (index > 0) {
        index -= 1;
        switch (log.events.items[index]) {
            .place => |place| if (place.address == address) break true,
            .release => |freed| if (freed == address) break false,
            .release_input => |input| if (log.inputs[input] == address) break false,
        }
    } else false;
    const event: Event = if (placed_here) .{ .release = address } else for (log.inputs, 0..) |input, at| {
        if (input == address) {
            if (!log.dying[at]) markBroken(log, "release of a live input");
            break .{ .release_input = @intCast(at) };
        }
    } else unnamed: {
        // A tensor the frame was not told about: a relaunch would leave
        // its header pointing at a freed place.
        markBroken(log, "release of an unnamed tensor");
        break :unnamed .{ .release = address };
    };
    log.events.append(self.allocator, event) catch {
        markBroken(log, "event log allocation");
    };
}

/// Every field but storage, type and shape at its default: a header that
/// `relaunchFrame` can make again.
/// A header the relaunch can make again from its storage: nothing but its
/// buffer, type and shape, or those of a strict resident tensor of this
/// backend (`resident_owner` and `strict_resident_training`).
fn plainHeader(self: *const CudaCompute, tensor: *const CudaTensor) bool {
    return headerDifference(self, tensor) == null;
}

/// The first field that keeps `tensor`'s header from being made again, or
/// null when it can be (`plainHeader`).
fn headerDifference(self: *const CudaCompute, tensor: *const CudaTensor) ?[]const u8 {
    return heldHeaderDifference(self, tensor, 1);
}

/// `headerDifference` for a header with `holders` references.
fn heldHeaderDifference(self: *const CudaCompute, tensor: *const CudaTensor, holders: usize) ?[]const u8 {
    const strict = tensor.strict_resident_training and tensor.resident_owner == self;
    const blank: CudaTensor = .{ .buffer = .{}, .dtype = tensor.dtype, .shape = &.{}, .elem_count = 0, .resident_owner = if (strict) tensor.resident_owner else null, .strict_resident_training = strict };
    const info = @typeInfo(CudaTensor).@"struct";
    inline for (info.field_names) |name| {
        const skip = comptime std.mem.eql(u8, name, "buffer") or std.mem.eql(u8, name, "dtype") or std.mem.eql(u8, name, "shape") or
            std.mem.eql(u8, name, "elem_count") or std.mem.eql(u8, name, "resident_references");
        if (!skip and !std.meta.eql(@field(tensor.*, name), @field(blank, name))) return name;
    }
    if (tensor.resident_references.load(.monotonic) != holders) return "resident_references";
    return null;
}

/// `headerDifference` for one of a frame's `results`. A result may view a
/// plain tensor the frame made (a reshape or a row range of it) when that
/// tensor's references are the results' views of it, and its own when it
/// is a result too: they own its storage as it would, and the relaunch
/// makes its header over its place again and the views over that
/// (`View`).
pub fn resultDifference(self: *const CudaCompute, tensor: *const CudaTensor, results: []const CT) ?[]const u8 {
    return frameResultDifference(self, tensor, results, &.{}, &.{});
}

/// The frame input (of `inputs`, the recorded addresses, that the frame
/// does not free) that `parent` is.
fn inputOf(parent: *const CudaTensor, inputs: []const u64, dying: []const bool) ?u32 {
    for (inputs, 0..) |address, index| {
        if (address == parent.buffer.ptr and !(index < dying.len and dying[index])) return @intCast(index);
    }
    return null;
}

/// `resultDifference` in a frame with `inputs`: a view of an input the
/// frame keeps holds it as any reader does, and is made again over it.
fn frameResultDifference(self: *const CudaCompute, tensor: *const CudaTensor, results: []const CT, inputs: []const u64, dying: []const bool) ?[]const u8 {
    const parent = tensor.resident_parent orelse return heldHeaderDifference(self, tensor, 1 + viewsOf(tensor, results));
    if (tensor.buffer.ptr < parent.buffer.ptr or tensor.buffer.ptr + tensor.buffer.len > parent.buffer.ptr + parent.buffer.len) return "resident_parent (storage outside its parent)";
    if (parent.resident_parent != null) return "resident_parent (a view of a view)";
    if (parent.dtype != tensor.dtype) return "resident_parent (of another type)";
    if (inputOf(parent, inputs, dying) == null) {
        const own: usize = for (results) |ct| {
            if (cuda_compute.tensorFromCt(ct) == parent) break 1;
        } else 0;
        if (heldHeaderDifference(self, parent, own + viewsOf(parent, results))) |field| return field;
    }
    var bare = tensor.*;
    bare.resident_parent = null;
    bare.owns_buffer = true;
    bare.owns_tc_quant = true;
    bare.owns_bf16_mirror = true;
    bare.owns_training_upload_host = true;
    return heldHeaderDifference(self, &bare, 1);
}

fn viewsOf(parent: *const CudaTensor, results: []const CT) usize {
    var count: usize = 0;
    for (results) |ct| {
        if (cuda_compute.tensorFromCt(ct).resident_parent == parent) count += 1;
    }
    return count;
}

/// The storage a result's header is made over: its own, or for a view
/// (`resultDifference`) its parent's.
pub fn resultStorage(tensor: *const CudaTensor) struct { buffer: buffer_mod.DeviceBuffer, view: ?View } {
    const parent = tensor.resident_parent orelse return .{ .buffer = tensor.buffer, .view = null };
    return .{ .buffer = parent.buffer, .view = .{ .offset = tensor.buffer.ptr - parent.buffer.ptr, .len = tensor.buffer.len, .parent_dtype = parent.dtype, .parent_elem_count = parent.elem_count } };
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, why the first frames' results
/// could not be made again.
var result_diag_logged: u8 = 0;
fn noteResult(index: usize, why: []const u8, len: usize) void {
    if (result_diag_logged >= 8) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    result_diag_logged += 1;
    std.log.info("cuda plan frame: result {d} ({d} bytes) not made in the frame: {s}", .{ index, len, why });
}

fn noteHolders(parent: *const CudaTensor, results: []const CT) void {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    var own = false;
    for (results) |ct| own = own or cuda_compute.tensorFromCt(ct) == parent;
    std.log.info("cuda plan frame: its parent ({d} bytes) has {d} references, {d} views among the {d} results, and is a result: {}", .{ parent.buffer.len, parent.resident_references.load(.monotonic), viewsOf(parent, results), results.len, own });
}

/// Note the frame's results; false when one cannot be made again.
fn finishLog(self: *CudaCompute, log: *Log, outputs: []const CT) !bool {
    const made = try self.allocator.alloc(Output, outputs.len);
    var count: usize = 0;
    defer if (count != outputs.len) {
        for (made[0..count]) |output| self.allocator.free(output.shape);
        self.allocator.free(made);
    };
    for (outputs, 0..) |ct, at| {
        const tensor = cuda_compute.tensorFromCt(ct);
        if (frameResultDifference(self, tensor, outputs, log.inputs, log.dying)) |field| {
            noteResult(at, field, tensor.buffer.len);
            if (result_diag_logged <= 8) if (tensor.resident_parent) |parent| noteHolders(parent, outputs);
            return false;
        }
        const storage = resultStorage(tensor);
        if (tensor.resident_parent) |parent| if (inputOf(parent, log.inputs, log.dying)) |input| {
            var view = storage.view.?;
            view.input = input;
            made[count] = .{ .event = 0, .dtype = tensor.dtype, .shape = try self.allocator.dupe(i64, tensor.shape), .elem_count = tensor.elem_count, .strict_resident = tensor.strict_resident_training, .view = view };
            count += 1;
            continue;
        };
        const event = for (log.events.items, 0..) |event, index| {
            if (event == .place and event.place.address == storage.buffer.ptr and event.place.len == storage.buffer.len) break index;
        } else {
            const inside = for (log.events.items) |event| {
                if (event == .place and storage.buffer.ptr >= event.place.address and storage.buffer.ptr < event.place.address + event.place.len) break true;
            } else false;
            noteResult(at, if (inside) "a view into a place of the frame" else "storage from outside the frame's places", tensor.buffer.len);
            return false;
        };
        made[count] = .{ .event = @intCast(event), .dtype = tensor.dtype, .shape = try self.allocator.dupe(i64, tensor.shape), .elem_count = tensor.elem_count, .strict_resident = tensor.strict_resident_training, .view = storage.view };
        count += 1;
    }
    log.outputs = made;
    return true;
}

/// Keep a finished recording. True when it agrees with the last one under
/// its key: the frame then gets its own executable from `graph`.
fn keepLog(self: *CudaCompute, log: Log, graph: driver_mod.CUgraph) !?driver_mod.CUgraphExec {
    const state = &self.plan_frame;
    var owned = log;
    const map_key = relaunchKey(owned.key, owned.planner_state);
    if (state.relaunchable.getPtr(map_key)) |entry| {
        if (entry.exec == null and entry.log.same(&owned)) {
            const exec = try self.ctx.instantiateGraph(graph);
            entry.exec = exec;
            entry.used = state.clock;
            owned.deinit(self.allocator);
            state.stats.verified += 1;
            noteVerified(self, nodeCount(self, graph));
            return exec;
        }
        if (entry.exec != null) self.ctx.destroyGraphExec(entry.exec);
        entry.log.deinit(self.allocator);
        entry.* = .{ .log = owned, .used = state.clock };
        state.stats.recordings_disagreed += 1;
        return null;
    }
    state.stats.recordings_first += 1;
    if (state.relaunchable.count() >= max_relaunchable) evictOne(self);
    const exec = if (state.trust_first_recording) try self.ctx.instantiateGraph(graph) else null;
    errdefer if (exec != null) self.ctx.destroyGraphExec(exec);
    try state.relaunchable.put(self.allocator, map_key, .{ .log = owned, .used = state.clock, .exec = exec });
    // A graph executable handle is itself nullable, so returning it as is
    // would wrap "no executable yet" as a present, null handle and the
    // caller would launch it.
    if (exec == null) return null;
    state.stats.verified += 1;
    return exec;
}

fn evictOne(self: *CudaCompute) void {
    const state = &self.plan_frame;
    var oldest: ?u64 = null;
    var oldest_used: u64 = std.math.maxInt(u64);
    var it = state.relaunchable.iterator();
    while (it.next()) |entry| if (entry.value_ptr.used < oldest_used) {
        oldest_used = entry.value_ptr.used;
        oldest = entry.key_ptr.*;
    };
    if (oldest) |key| if (state.relaunchable.fetchRemove(key)) |removed| {
        var entry = removed.value;
        if (entry.exec != null) self.ctx.destroyGraphExec(entry.exec);
        const frame_key = entry.log.key;
        entry.log.deinit(self.allocator);
        releaseStagingUnlessShared(self, frame_key);
    };
}

/// A relaunchable frame's recordings are compared, and relaunched, per
/// arena state as well as per frame key: a forward that alternates
/// between two arena states (an escaped result held by the next forward
/// under one key, `plan_arena` escapes) keeps one recording for each.
fn relaunchKey(frame_key: u64, planner_state: u64) u64 {
    return std.hash.Wyhash.hash(planner_state, std.mem.asBytes(&frame_key));
}

/// Run a verified frame again without its calls. Declines, before
/// anything happened, unless the arena is where the recordings started and
/// the inputs are the recorded tensors.
pub fn relaunchFrame(ctx: *anyopaque, frame: *const ops.ComputeBackend.PlanSegmentFrame, outputs: []CT) anyerror!bool {
    const self = compute(ctx);
    const state = &self.plan_frame;
    if (!enabled() or !state.graphs or state.active or self.debug_cuda_graph_capture_active) return false;
    const arena_state = plan_arena.plannerState(self) orelse return false;
    const entry = state.relaunchable.getPtr(relaunchKey(frame.key, arena_state)) orelse return false;
    if (entry.exec == null) return false;
    if (relaunchLimit()) |limit| if (state.stats.relaunched >= limit) return false;
    const log = &entry.log;
    if (frame.inputs.len != log.inputs.len or outputs.len != log.outputs.len or !std.mem.eql(bool, frame.dying, log.dying)) return false;
    var staged_inputs: usize = 0;
    for (frame.inputs, log.inputs, 0..) |tensor, address, index| {
        if (cuda_compute.tensorFromCt(tensor).buffer.ptr == address) continue;
        if (stagedCopy(self, frame, index, address) == null) return false;
        staged_inputs += 1;
    }
    if (inputShapes(frame) != log.input_shapes) {
        // A kernel planned from an input's size (a page table that grew a
        // page) would launch as recorded: record again.
        refuse(self, entry);
        return false;
    }
    if ((plan_arena.plannerState(self) orelse return false) != log.planner_state) return false;
    if (try self.ctx.streamCaptureActive()) return false;
    if ((frame.step != null) != log.step) return false;
    if (frame.step) |step| {
        const settled = settleStep(self, frame, step) catch null;
        if (settled == null or settled.? != log.settled or (plan_arena.plannerState(self) orelse 0) != log.planner_state) {
            noteRefusal(self, log, settled, step);
            refuse(self, entry);
            return false;
        }
        try uploadStep(self, step);
    }

    // The arena answers as it did for the recordings: its state is the
    // same. Should it not, the arena is put back and the frame recorded
    // again.
    const saved = plan_arena.replayCheckpoint(self) orelse return false;
    var done = false;
    defer if (done) plan_arena.replayKeep(self, saved) else plan_arena.replayRestore(self, saved);
    const replayed = for (log.events.items) |event| {
        switch (event) {
            .place => |place| if (plan_arena.replayPlace(self, place.len) != place.address) break false,
            .release => |address| if (!plan_arena.replayRelease(self, address)) break false,
            .release_input => |index| if (!plan_arena.replayRelease(self, log.inputs[index])) break false,
        }
    } else true;
    if (!replayed) {
        refuse(self, entry);
        return false;
    }
    var made: usize = 0;
    // Parents made for views; those that are not results themselves are
    // held by their views alone once all are made.
    var parents: std.ArrayList(struct { event: u32, tensor: CT, result: bool = false }) = .empty;
    defer {
        for (parents.items) |held| if (!held.result) cuda_compute.freeTensor(self, held.tensor);
        parents.deinit(self.allocator);
    }
    errdefer for (outputs[0..made]) |tensor| cuda_compute.freeTensor(self, tensor);
    for (log.outputs, outputs) |output, *slot| {
        if (output.view) |view| if (view.input) |input| {
            // A view of an input the frame keeps, at its recorded address.
            const shape = try self.allocator.dupe(i64, output.shape);
            slot.* = cuda_compute.makeRetainedTensorView(self, cuda_compute.tensorFromCt(frame.inputs[input]), .{ .ptr = log.inputs[input] + view.offset, .len = view.len, .borrowed = true }, shape, output.elem_count) catch |err| {
                self.allocator.free(shape);
                return err;
            };
            made += 1;
            continue;
        };
        const place = log.events.items[output.event].place;
        if (output.view) |view| {
            // The views of one place share the parent made over it (a
            // result itself, or else held by its views alone).
            const parent = for (parents.items) |shared| {
                if (shared.event == output.event) break shared.tensor;
            } else made_parent: {
                const parent_shape = try self.allocator.alloc(i64, 1);
                parent_shape[0] = @intCast(view.parent_elem_count);
                const parent = cuda_compute.createTensorWithDType(self, .{ .ptr = place.address, .len = place.len, .borrowed = true }, parent_shape, view.parent_elem_count, view.parent_dtype) catch |err| {
                    self.allocator.free(parent_shape);
                    return err;
                };
                parents.append(self.allocator, .{ .event = output.event, .tensor = parent }) catch |err| {
                    cuda_compute.freeTensor(self, parent);
                    return err;
                };
                break :made_parent parent;
            };
            const shape = try self.allocator.dupe(i64, output.shape);
            slot.* = cuda_compute.makeRetainedTensorView(self, cuda_compute.tensorFromCt(parent), .{ .ptr = place.address + view.offset, .len = view.len, .borrowed = true }, shape, output.elem_count) catch |err| {
                self.allocator.free(shape);
                return err;
            };
            made += 1;
            continue;
        }
        // A parent of views made over the same place is this result.
        if (log.parentOf(output.event)) {
            const shape = try self.allocator.dupe(i64, output.shape);
            const parent = for (parents.items) |*shared| {
                if (shared.event == output.event) break shared;
            } else null;
            if (parent) |shared| {
                // Made for an earlier view: reshape its header to this result.
                const tensor = cuda_compute.tensorFromCt(shared.tensor);
                self.allocator.free(tensor.shape);
                tensor.shape = shape;
                tensor.elem_count = output.elem_count;
                tensor.dtype = output.dtype;
                shared.result = true;
                slot.* = shared.tensor;
            } else {
                slot.* = cuda_compute.createTensorWithDType(self, .{ .ptr = place.address, .len = place.len, .borrowed = true }, shape, output.elem_count, output.dtype) catch |err| {
                    self.allocator.free(shape);
                    return err;
                };
                parents.append(self.allocator, .{ .event = output.event, .tensor = slot.*, .result = true }) catch |err| {
                    cuda_compute.freeTensor(self, slot.*);
                    return err;
                };
            }
            made += 1;
            continue;
        }
        const shape = try self.allocator.dupe(i64, output.shape);
        errdefer self.allocator.free(shape);
        slot.* = try cuda_compute.createTensorWithDType(self, .{ .ptr = place.address, .len = place.len, .borrowed = true }, shape, output.elem_count, output.dtype);
        if (output.strict_resident) {
            cuda_compute.tensorFromCt(slot.*).resident_owner = self;
            cuda_compute.tensorFromCt(slot.*).strict_resident_training = true;
        }
        made += 1;
    }
    // The recording reads the staged inputs from the frame's copies. They
    // are filled here, after every refusal above: a refusal after them would
    // only lose the copies' work (the copies stay valid for the next
    // recording, `releaseStagingUnlessShared`), but refusing first keeps a
    // declined relaunch free of device work.
    if (staged_inputs != 0) for (frame.inputs, log.inputs, 0..) |tensor, address, index| {
        const source = cuda_compute.tensorFromCt(tensor);
        if (source.buffer.ptr == address) continue;
        const copy = stagedCopy(self, frame, index, address).?;
        try copy.copyFromDevice(&self.ctx, source.buffer, source.buffer.len);
    };
    try self.ctx.launchGraph(entry.exec);
    done = true;
    // Freed in the arena; the plan frees the headers.
    for (log.events.items) |event| if (event == .release_input) {
        cuda_compute.tensorFromCt(frame.inputs[event.release_input]).buffer = .{};
    };
    state.clock += 1;
    entry.used = state.clock;
    state.stats.relaunched += 1;
    noteRelaunch(self, log, frame);
    return true;
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, why the first few step relaunches
/// were refused.
fn noteRefusal(self: *CudaCompute, log: *const Log, settled: ?u64, step: ops.ComputeBackend.PlanStep) void {
    const state = &self.plan_frame;
    if (state.refusals_logged >= 8) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    state.refusals_logged += 1;
    if (settled == null) return std.log.info("cuda plan step {d}: refused, settling failed", .{step.length});
    if (settled.? == log.settled) return std.log.info("cuda plan step {d}: refused, arena state changed", .{step.length});
    var named = false;
    for (log.first_layer, state.settled_first, 0..) |was, now, index| if (was != now) {
        std.log.info("cuda plan step {d}: refused, first layer fact {d} was {d}, now {d}", .{ step.length, index, was, now });
        named = true;
    };
    if (!named) std.log.info("cuda plan step {d}: refused, a later layer changed", .{step.length});
}

/// A hash of the frame's inputs' element counts, lengths and types.
fn inputShapes(frame: *const ops.ComputeBackend.PlanSegmentFrame) u64 {
    var hasher = std.hash.Wyhash.init(frame.inputs.len);
    for (frame.inputs) |ct| {
        const tensor = cuda_compute.tensorFromCt(ct);
        const facts = [_]u64{ tensor.elem_count, tensor.buffer.len, @backingInt(tensor.dtype) };
        hasher.update(std.mem.sliceAsBytes(&facts));
    }
    return hasher.final();
}

fn refuse(self: *CudaCompute, entry: *Relaunchable) void {
    self.ctx.destroyGraphExec(entry.exec);
    entry.exec = null;
    self.plan_frame.stats.refused += 1;
    // The next recording stages afresh; the copies are not held meanwhile,
    // unless a sibling entry's executable still reads them.
    releaseStagingUnlessShared(self, entry.log.key);
}

/// End the recording and launch it. Nothing of the segment has run when
/// this fails, so the caller may run it again without a frame.
pub fn submitFrame(ctx: *anyopaque, outputs: ?[]const CT) anyerror!void {
    const self = compute(ctx);
    if (!self.plan_frame.active) return;
    defer self.plan_frame.trace_inputs = &.{};
    self.plan_frame.active = false;
    self.plan_frame.step = null;
    self.debug_cuda_graph_capture_active = false;
    var log = self.plan_frame.log;
    self.plan_frame.log = null;
    defer if (log) |*open| open.deinit(self.allocator);
    if (log) |open| if (open.broken) {
        self.plan_frame.stats.broken += 1;
    };
    // A call that found no library plan in the capture recorded its
    // fallback kernel (cuBLASLt's portable F32 linear is about 50 times
    // slower). Nothing ran yet: the segment runs uncaptured instead, where
    // the plan is found and cached for the next capture.
    const library_missed = libraryPlanMisses(self) != self.plan_frame.library_misses_at_begin;
    var graph = graph_mod.endRecording(&self.ctx) catch |err| {
        restoreInputs(self);
        self.plan_frame.stats.failed += 1;
        return err;
    };
    // The recording reads the staged copies; the inputs' own headers go
    // back, so a result that views a staged input is not made again.
    restoreInputs(self);
    defer self.ctx.destroyGraphChecked(&graph) catch {};
    if (library_missed) {
        self.plan_frame.stats.library_plan_misses += 1;
        noteLibraryMiss(self);
        return error.CudaGraphCaptureLibraryPlanMiss;
    }
    noteNodeKinds(self, graph);
    if (log) |*open| if (outputs == null) {
        self.plan_frame.stats.unkept_no_outputs += 1;
    } else if (!open.broken) {
        const list = outputs.?;
        const launches = fingerprint(self, graph);
        if (launches == null) self.plan_frame.stats.unkept_fingerprint += 1;
        const finished = launches != null and (finishLog(self, open, list) catch false);
        if (launches != null and !finished) self.plan_frame.stats.unkept_outputs += 1;
        if (finished) {
            open.launches = launches.?;
            const kept = open.*;
            log = null;
            if (keepLog(self, kept, graph) catch null) |own| {
                try self.ctx.launchGraph(own);
                self.plan_frame.stats.launched += 1;
                return;
            }
        }
    };
    const exec = executableFor(self, graph) catch |err| {
        self.plan_frame.stats.failed += 1;
        return err;
    };
    try self.ctx.launchGraph(exec);
    self.plan_frame.stats.launched += 1;
}

pub fn cancelFrame(ctx: *anyopaque) anyerror!void {
    const self = compute(ctx);
    dropLog(self);
    self.plan_frame.trace_inputs = &.{};
    if (!self.plan_frame.active) return;
    self.plan_frame.active = false;
    self.plan_frame.step = null;
    self.debug_cuda_graph_capture_active = false;
    graph_mod.discardRecording(&self.ctx);
    restoreInputs(self);
    self.plan_frame.stats.cancelled += 1;
}

/// A hash of what `graph` launches: each node's kind, function, launch
/// dimensions and argument bytes, in node order. Arguments carry the
/// address of everything a call touched, so two recordings that hash alike
/// also agree on scratch the arena log never sees (a temporary ring, a
/// pooled upload). Null when a node cannot be read (an older driver, a node
/// kind frames do not make): the frame is then never relaunched.
/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, why the first graphs could not
/// be fingerprinted (their frames are never relaunched).
var unreadable_logged: u8 = 0;
fn unreadable(why: []const u8, kind: c_uint) ?u64 {
    if (unreadable_logged < 8) if (platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS")) |value| if (std.mem.eql(u8, value, "1")) {
        unreadable_logged += 1;
        std.log.info("cuda plan frame: graph not fingerprinted: {s} (node kind {d})", .{ why, kind });
    };
    return null;
}

/// `ANTFLY_INFERENCE_PLAN_FINGERPRINT_TRACE=1`: each node's kind, kernel
/// function and the bytes the fingerprint hashed for it (launch dimensions,
/// each argument padded to 8 bytes, a library launch's packed arguments, a
/// copy's or set's fields) of the last fingerprinted graph, to name the
/// first nodes where the next one differs (a recording that never agrees
/// with the one before it). Diagnostic only.
const TraceNode = struct { kind: c_uint = 0, func: usize = 0, len: u16 = 0, bytes: [trace_node_bytes]u8 = undefined };
const trace_node_bytes = 512;

/// One node's hashed bytes as the trace keeps them.
const TraceBuf = struct {
    bytes: [trace_node_bytes]u8 = undefined,
    len: usize = 0,

    fn add(self: *TraceBuf, data: []const u8) void {
        const padded = std.mem.alignForward(usize, data.len, 8);
        if (self.len + padded > self.bytes.len) return;
        @memcpy(self.bytes[self.len..][0..data.len], data);
        @memset(self.bytes[self.len + data.len ..][0 .. padded - data.len], 0);
        self.len += padded;
    }
};
var trace_nodes: [4096]TraceNode = undefined;
var trace_count: usize = 0;
var trace_logged: u16 = 0;

fn traceEnabled() bool {
    return platform.env.getenvBool("ANTFLY_INFERENCE_PLAN_FINGERPRINT_TRACE");
}

/// What `address` points into, for the trace: the planned arena, an
/// escaped slot's storage, one of the open frame's inputs (by the address
/// the recording reads, or a staged input's own storage), or none of them.
fn describeAddress(self: *const CudaCompute, address: u64, out: []u8) []const u8 {
    const arena = self.plan_arena.buffer;
    if (address >= arena.ptr and address < arena.ptr + arena.len) return std.fmt.bufPrint(out, "arena +{d}", .{address - arena.ptr}) catch "arena";
    for (self.plan_arena.escapes[0..self.plan_arena.escape_count], 0..) |escape, index| for (escape.buffers, 0..) |buffer, side| {
        if (address >= buffer.ptr and address < buffer.ptr + buffer.len) return std.fmt.bufPrint(out, "escape {d} side {d} +{d}", .{ index, side, address - buffer.ptr }) catch "escape";
    };
    for (self.plan_frame.trace_inputs, 0..) |ct, index| {
        const tensor = cuda_compute.tensorFromCt(ct);
        if (address >= tensor.buffer.ptr and address < tensor.buffer.ptr + @max(tensor.buffer.len, 1)) return std.fmt.bufPrint(out, "input {d} +{d} ({d} bytes)", .{ index, address - tensor.buffer.ptr, tensor.buffer.len }) catch "input";
    }
    if (self.plan_frame.staging.getPtr(self.plan_frame.frame_key)) |staging| for (staging.buffers, 0..) |buffer, index| {
        if (buffer.ptr != 0 and address >= buffer.ptr and address < buffer.ptr + buffer.len) return std.fmt.bufPrint(out, "staged copy of input {d} +{d}", .{ index, address - buffer.ptr }) catch "staged";
    };
    return "none of the arena, escapes or frame inputs";
}

fn kernelName(self: *const CudaCompute, func: driver_mod.CUfunction) []const u8 {
    const get_name = self.ctx.driver.fns.cuFuncGetName orelse return "?";
    var name: ?[*:0]const u8 = null;
    if (get_name(&name, func) != driver_mod.CUDA_SUCCESS) return "?";
    return std.mem.span(name orelse return "?");
}

fn traceNode(self: *const CudaCompute, at: usize, count: usize, kind: c_uint, func: driver_mod.CUfunction, buf: *const TraceBuf) void {
    if (at >= trace_nodes.len) return;
    const node = &trace_nodes[at];
    const func_word = @intFromPtr(func);
    const len: u16 = @intCast(buf.len);
    const bytes = buf.bytes[0..len];
    if (at < trace_count and trace_logged < 48) {
        if (node.kind != kind or node.func != func_word) {
            trace_logged += 1;
            std.log.info("cuda plan fingerprint: node {d} of {d}: another node (kind {d} was {d}, {s})", .{ at, count, kind, node.kind, if (func != null) kernelName(self, func) else "-" });
        } else if (!std.mem.eql(u8, node.bytes[0..node.len], bytes)) {
            trace_logged += 1;
            var word: usize = 0;
            while (word * 8 + 8 <= @min(len, node.len)) : (word += 1) {
                if (!std.mem.eql(u8, node.bytes[word * 8 ..][0..8], bytes[word * 8 ..][0..8])) break;
            }
            const was = if (word * 8 + 8 <= node.len) std.mem.readInt(u64, node.bytes[word * 8 ..][0..8], .little) else 0;
            const now = if (word * 8 + 8 <= len) std.mem.readInt(u64, bytes[word * 8 ..][0..8], .little) else 0;
            var where: [96]u8 = undefined;
            std.log.info("cuda plan fingerprint: node {d} of {d}: kind {d} {s} ({x}) word {d} of {d} was {x} now {x} ({s})", .{ at, count, kind, if (func != null) kernelName(self, func) else "-", func_word, word, len / 8, was, now, describeAddress(self, now, &where) });
        }
    }
    node.kind = kind;
    node.func = func_word;
    node.len = len;
    @memcpy(node.bytes[0..len], bytes);
}

fn fingerprint(self: *CudaCompute, graph: driver_mod.CUgraph) ?u64 {
    const fns = &self.ctx.driver.fns;
    const get_nodes = fns.cuGraphGetNodes orelse return null;
    const get_type = fns.cuGraphNodeGetType orelse return null;
    const kernel_params = fns.cuGraphKernelNodeGetParams orelse return null;
    const param_info = fns.cuFuncGetParamInfo orelse return null;
    const memcpy_params = fns.cuGraphMemcpyNodeGetParams orelse return null;
    const memset_params = fns.cuGraphMemsetNodeGetParams orelse return null;
    var count: usize = 0;
    if (get_nodes(graph, null, &count) != driver_mod.CUDA_SUCCESS or count == 0) return null;
    const nodes = self.allocator.alloc(driver_mod.CUgraphNode, count) catch return null;
    defer self.allocator.free(nodes);
    var listed = count;
    if (get_nodes(graph, nodes.ptr, &listed) != driver_mod.CUDA_SUCCESS or listed != count) return null;
    var hasher = std.hash.Wyhash.init(count);
    const tracing = traceEnabled();
    defer if (tracing) {
        trace_count = count;
    };
    for (nodes, 0..) |node, node_index| {
        var kind: c_uint = 0;
        if (get_type(node, &kind) != driver_mod.CUDA_SUCCESS) return null;
        hasher.update(std.mem.asBytes(&kind));
        var trace: TraceBuf = .{};
        var trace_func: driver_mod.CUfunction = null;
        defer if (tracing) traceNode(self, node_index, count, kind, trace_func, &trace);
        switch (kind) {
            driver_mod.CU_GRAPH_NODE_TYPE_KERNEL => {
                var params: driver_mod.CUDA_KERNEL_NODE_PARAMS = .{};
                if (kernel_params(node, &params) != driver_mod.CUDA_SUCCESS) return unreadable("kernel parameters unavailable", kind);
                hasher.update(std.mem.asBytes(&@intFromPtr(params.func)));
                const dims = [_]c_uint{ params.gridDimX, params.gridDimY, params.gridDimZ, params.blockDimX, params.blockDimY, params.blockDimZ, params.sharedMemBytes };
                hasher.update(std.mem.sliceAsBytes(&dims));
                trace_func = params.func;
                if (tracing) trace.add(std.mem.sliceAsBytes(&dims));
                // A library launch (cuBLASLt) packs its arguments into one
                // buffer (`CU_LAUNCH_PARAM_BUFFER_POINTER` / `_SIZE` pairs):
                // hash that buffer.
                if (params.extra) |extra| {
                    var buffer: ?[*]const u8 = null;
                    var size: ?usize = null;
                    var at: usize = 0;
                    while (at < 16) : (at += 2) {
                        const tag = @intFromPtr(extra[at]);
                        if (tag == 0) break;
                        const value = extra[at + 1] orelse return unreadable("packed kernel argument missing", kind);
                        switch (tag) {
                            1 => buffer = @ptrCast(value),
                            2 => size = @as(*const usize, @ptrCast(@alignCast(value))).*,
                            else => return unreadable("packed kernel arguments of an unknown kind", kind),
                        }
                    }
                    const bytes = buffer orelse return unreadable("packed kernel arguments without a buffer", kind);
                    const len = size orelse return unreadable("packed kernel arguments without a size", kind);
                    hasher.update(bytes[0..len]);
                    hasher.update(std.mem.asBytes(&len));
                    if (tracing) trace.add(bytes[0..len]);
                    continue;
                }
                var index: usize = 0;
                while (index < 256) : (index += 1) {
                    var offset: usize = 0;
                    var size: usize = 0;
                    // Past the last argument the driver reports an error.
                    if (param_info(params.func, index, &offset, &size) != driver_mod.CUDA_SUCCESS) break;
                    const args = params.kernelParams orelse return unreadable("kernel without arguments", kind);
                    const arg: [*]const u8 = @ptrCast(args[index] orelse return unreadable("kernel argument missing", kind));
                    hasher.update(arg[0..size]);
                    // Each argument padded to 8 bytes: after the four words
                    // of launch dimensions, word 4 + n is argument n while
                    // the arguments before it are at most 8 bytes each.
                    if (tracing) trace.add(arg[0..size]);
                }
                hasher.update(std.mem.asBytes(&index));
            },
            driver_mod.CU_GRAPH_NODE_TYPE_MEMCPY => {
                var params: driver_mod.CUDA_MEMCPY3D = .{};
                if (memcpy_params(node, &params) != driver_mod.CUDA_SUCCESS) return unreadable("copy parameters unavailable", kind);
                // A copy from or to host memory reads what the caller holds
                // at launch: not the same work twice.
                if (params.srcHost != null or params.dstHost != null) return unreadable("copy from or to host memory", kind);
                const fields = [_]u64{
                    params.srcXInBytes,   params.srcY,      params.srcZ,        params.srcMemoryType, params.srcDevice,
                    params.srcPitch,      params.srcHeight, params.dstXInBytes, params.dstY,          params.dstZ,
                    params.dstMemoryType, params.dstDevice, params.dstPitch,    params.dstHeight,     params.WidthInBytes,
                    params.Height,        params.Depth,
                };
                hasher.update(std.mem.sliceAsBytes(&fields));
                if (tracing) trace.add(std.mem.sliceAsBytes(&fields));
            },
            driver_mod.CU_GRAPH_NODE_TYPE_MEMSET => {
                var params: driver_mod.CUDA_MEMSET_NODE_PARAMS = .{};
                if (memset_params(node, &params) != driver_mod.CUDA_SUCCESS) return null;
                const fields = [_]u64{ params.dst, params.pitch, params.value, params.elementSize, params.width, params.height };
                hasher.update(std.mem.sliceAsBytes(&fields));
                if (tracing) trace.add(std.mem.sliceAsBytes(&fields));
            },
            driver_mod.CU_GRAPH_NODE_TYPE_EMPTY => {},
            else => return unreadable("node kind frames do not make", kind),
        }
    }
    return hasher.final();
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the captured graphs holding nodes
/// other than kernels, copies, sets and empties (a library's stream-ordered
/// allocation during capture is a memory node the graph owns), with their
/// kinds, capped at 16 lines.
var kinds_logged: u8 = 0;
fn noteNodeKinds(self: *CudaCompute, graph: driver_mod.CUgraph) void {
    if (kinds_logged >= 16) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    const fns = &self.ctx.driver.fns;
    const get_nodes = fns.cuGraphGetNodes orelse return;
    const get_type = fns.cuGraphNodeGetType orelse return;
    var count: usize = 0;
    if (get_nodes(graph, null, &count) != driver_mod.CUDA_SUCCESS or count == 0) return;
    const nodes = self.allocator.alloc(driver_mod.CUgraphNode, count) catch return;
    defer self.allocator.free(nodes);
    var listed = count;
    if (get_nodes(graph, nodes.ptr, &listed) != driver_mod.CUDA_SUCCESS) return;
    var kinds: [16]u32 = @splat(0);
    var other = false;
    for (nodes[0..listed]) |node| {
        var kind: c_uint = 0;
        if (get_type(node, &kind) != driver_mod.CUDA_SUCCESS) continue;
        kinds[@min(kind, 15)] += 1;
        switch (kind) {
            driver_mod.CU_GRAPH_NODE_TYPE_KERNEL, driver_mod.CU_GRAPH_NODE_TYPE_MEMCPY, driver_mod.CU_GRAPH_NODE_TYPE_MEMSET, driver_mod.CU_GRAPH_NODE_TYPE_EMPTY => {},
            else => other = true,
        }
    }
    if (!other) return;
    kinds_logged += 1;
    std.log.info("cuda plan frame: graph of {d} nodes holds other node kinds (count by kind 0..15): {any}", .{ listed, kinds });
}

var library_miss_logged: u8 = 0;
fn noteLibraryMiss(self: *const CudaCompute) void {
    if (library_miss_logged >= 8) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    library_miss_logged += 1;
    std.log.info("cuda plan frame {x}: failed, a cuBLASLt plan missed in the capture (its segment runs uncaptured)", .{self.plan_frame.frame_key});
}

fn nodeCount(self: *CudaCompute, graph: driver_mod.CUgraph) usize {
    const get_nodes = self.ctx.driver.fns.cuGraphGetNodes orelse return 0;
    var count: usize = 0;
    if (get_nodes(graph, null, &count) != driver_mod.CUDA_SUCCESS) return 0;
    return count;
}

/// An executable for `graph`: a cached one of the same shape updated in
/// place, else a new one in the least recently used slot. The executable
/// last launched for this frame's key is tried first, then the most
/// recently used others, at most `updateAttempts()` in all.
fn executableFor(self: *CudaCompute, graph: driver_mod.CUgraph) !driver_mod.CUgraphExec {
    const state = &self.plan_frame;
    state.clock += 1;
    const nodes = nodeCount(self, graph);
    var tried: [max_execs]bool = @splat(false);
    var attempts: usize = 0;
    const limit = updateAttempts();
    while (attempts < limit) : (attempts += 1) {
        // The same key first, else the most recently used of this shape.
        var pick: ?usize = null;
        for (&state.execs, 0..) |*cached, index| {
            if (tried[index] or cached.exec == null or cached.nodes != nodes) continue;
            if (pick == null) {
                pick = index;
                continue;
            }
            const best = &state.execs[pick.?];
            const same_key = cached.key == state.frame_key;
            if ((same_key and best.key != state.frame_key) or (same_key == (best.key == state.frame_key) and cached.used > best.used)) pick = index;
        }
        const index = pick orelse break;
        tried[index] = true;
        const cached = &state.execs[index];
        const started = platform.time.monotonicNs();
        const outcome = self.ctx.updateGraphExec(cached.exec, graph) catch null;
        state.stats.update_ns += platform.time.monotonicNs() -| started;
        if (outcome == null or !outcome.?.success()) {
            state.stats.update_failures += 1;
            continue;
        }
        cached.used = state.clock;
        cached.key = state.frame_key;
        state.stats.updated += 1;
        noteStats(self);
        return cached.exec;
    }
    const started = platform.time.monotonicNs();
    const exec = try self.ctx.instantiateGraph(graph);
    state.stats.instantiate_ns += platform.time.monotonicNs() -| started;
    const slots = state.execs[0..execSlots()];
    var slot = &slots[0];
    for (slots) |*cached| {
        if (cached.exec == null) {
            slot = cached;
            break;
        }
        if (cached.used < slot.used) slot = cached;
    }
    if (slot.exec != null) self.ctx.destroyGraphExec(slot.exec);
    slot.* = .{ .exec = exec, .nodes = nodes, .used = state.clock, .key = state.frame_key };
    state.stats.instantiated += 1;
    noteStats(self);
    noteInstantiated(slots, nodes);
    return exec;
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the frame counters every 2,048
/// updates or instantiations.
fn noteStats(self: *CudaCompute) void {
    const stats = self.plan_frame.stats;
    if ((stats.updated + stats.instantiated) % 2048 != 0) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    std.log.info("cuda plan frames so far: {d} launched, {d} updated ({d} refused, {d} ms), {d} instantiated ({d} ms), {d} verified, {d} relaunched", .{ stats.launched, stats.updated, stats.update_failures, stats.update_ns / std.time.ns_per_ms, stats.instantiated, stats.instantiate_ns / std.time.ns_per_ms, stats.verified, stats.relaunched });
}

const token_slots = 2;

/// Copy a planned step's chosen token into host slot `slot`, behind the
/// work already queued on the stream (the step's graph), so the host can
/// read it while the device runs the next step. A one-value I32 or F32
/// tensor; false while a stream capture is open or the slot is unusable.
pub fn stageToken(ctx: *anyopaque, tensor: ops.CT, slot: usize) bool {
    const self = compute(ctx);
    if (slot >= token_slots or self.plan_frame.active) return false;
    const source = cuda_compute.tensorFromCt(tensor);
    if ((source.dtype != .i32 and source.dtype != .f32) or source.buffer.ptr == 0 or source.buffer.len < @sizeOf(u32)) return false;
    if (self.ctx.streamCaptureActive() catch true) return false;
    const state = &self.plan_frame;
    if (state.token_host == null) {
        const alloc_host = self.ctx.driver.fns.cuMemAllocHost orelse return false;
        var raw: ?*anyopaque = null;
        self.ctx.makeCurrent() catch return false;
        if (alloc_host(&raw, token_slots * 16) != driver_mod.CUDA_SUCCESS or raw == null) return false;
        state.token_host = @ptrCast(@alignCast(raw.?));
    }
    if (state.token_events[slot] == null) state.token_events[slot] = self.ctx.createStreamEvent() catch return false;
    const host = state.token_host.? + slot * 4;
    self.ctx.makeCurrent() catch return false;
    if (self.ctx.driver.fns.cuMemcpyDtoHAsync(@ptrCast(host), source.buffer.ptr, @sizeOf(u32), self.ctx.stream) != driver_mod.CUDA_SUCCESS) return false;
    self.ctx.recordEvent(state.token_events[slot]) catch return false;
    state.token_integer[slot] = source.dtype == .i32;
    return true;
}

/// The token `stageToken` copied into `slot`, once its copy has finished.
pub fn stagedToken(ctx: *anyopaque, slot: usize) ?f32 {
    const self = compute(ctx);
    if (slot >= token_slots) return null;
    const state = &self.plan_frame;
    const host = state.token_host orelse return null;
    const event = state.token_events[slot] orelse return null;
    self.ctx.makeCurrent() catch return null;
    if (self.ctx.synchronizeEventResult(event) != driver_mod.CUDA_SUCCESS) return null;
    const word = host[slot * 4];
    if (state.token_integer[slot]) return @floatFromInt(@as(i32, @bitCast(word)));
    return @bitCast(word);
}

pub fn deinit(self: *CudaCompute) void {
    if (self.plan_frame.active) cancelFrame(self) catch {};
    for (&self.plan_frame.token_events) |*event| if (event.* != null) {
        self.ctx.destroyEvent(event.*);
        event.* = null;
    };
    if (self.plan_frame.token_host) |host| {
        if (self.ctx.driver.fns.cuMemFreeHost) |free_host| _ = free_host(@ptrCast(host));
        self.plan_frame.token_host = null;
    }
    dropLog(self);
    const stats = self.plan_frame.stats;
    if (stats.launched + stats.relaunched != 0) if (platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS")) |value| if (std.mem.eql(u8, value, "1")) {
        std.log.info("cuda plan frames: {d} recorded ({d} updated, {d} instantiated, {d} not replayable), {d} verified, {d} relaunched, {d} refused, {d} cancelled, {d} failed ({d} for a library plan); {d} segments rehearsed; recordings not kept: {d} without results, {d} unreadable graphs, {d} results not made in the frame; kept: {d} first, {d} disagreeing", .{ stats.launched, stats.updated, stats.instantiated, stats.broken, stats.verified, stats.relaunched, stats.refused, stats.cancelled, stats.failed, stats.library_plan_misses, stats.rehearsed, stats.unkept_no_outputs, stats.unkept_fingerprint, stats.unkept_outputs, stats.recordings_first, stats.recordings_disagreed });
    };
    var it = self.plan_frame.relaunchable.valueIterator();
    while (it.next()) |entry| {
        if (entry.exec != null) self.ctx.destroyGraphExec(entry.exec);
        entry.log.deinit(self.allocator);
    }
    self.plan_frame.relaunchable.deinit(self.allocator);
    var staged = self.plan_frame.staging.valueIterator();
    while (staged.next()) |copies| copies.deinit(self);
    self.plan_frame.staging.deinit(self.allocator);
    self.plan_frame.swapped.deinit(self.allocator);
    for (&self.plan_frame.execs) |*cached| {
        if (cached.exec != null) self.ctx.destroyGraphExec(cached.exec);
        cached.* = .{};
    }
    if (self.plan_frame.step_bank.ptr != 0) self.plan_frame.step_bank.free(&self.ctx);
    self.plan_frame.step_bank = .{};
}
