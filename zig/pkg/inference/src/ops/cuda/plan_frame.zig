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

const std = @import("std");
const platform = @import("antfly_platform");
const driver_mod = @import("driver.zig");
const graph_mod = @import("graph.zig");
const CudaCompute = @import("cuda_compute.zig").CudaCompute;

const max_execs = 32;

pub const Stats = struct {
    /// Frames recorded and launched as a graph.
    launched: u64 = 0,
    /// Launches that updated a cached executable, and new instantiations.
    updated: u64 = 0,
    instantiated: u64 = 0,
    /// Frames abandoned while recording, or whose graph failed to build.
    cancelled: u64 = 0,
    failed: u64 = 0,
};

const Cached = struct {
    exec: driver_mod.CUgraphExec = null,
    nodes: usize = 0,
    used: u64 = 0,
};

pub const State = struct {
    active: bool = false,
    execs: [max_execs]Cached = @splat(.{}),
    clock: u64 = 0,
    stats: Stats = .{},
};

fn enabled() bool {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_CUDA_GRAPHS") orelse return true;
    return !std.mem.eql(u8, value, "0");
}

fn compute(ctx: *anyopaque) *CudaCompute {
    return @ptrCast(@alignCast(ctx));
}

pub fn beginFrame(ctx: *anyopaque) anyerror!bool {
    const self = compute(ctx);
    if (!enabled() or self.plan_frame.active or self.debug_cuda_graph_capture_active) return false;
    if (try self.ctx.streamCaptureActive()) return false;
    try graph_mod.beginCapture(&self.ctx);
    self.debug_cuda_graph_capture_active = true;
    self.plan_frame.active = true;
    return true;
}

/// End the recording and launch it. Nothing of the segment has run when
/// this fails, so the caller may run it again without a frame.
pub fn submitFrame(ctx: *anyopaque) anyerror!void {
    const self = compute(ctx);
    if (!self.plan_frame.active) return;
    self.plan_frame.active = false;
    self.debug_cuda_graph_capture_active = false;
    var graph = graph_mod.endRecording(&self.ctx) catch |err| {
        self.plan_frame.stats.failed += 1;
        return err;
    };
    defer self.ctx.destroyGraphChecked(&graph) catch {};
    const exec = executableFor(self, graph) catch |err| {
        self.plan_frame.stats.failed += 1;
        return err;
    };
    try self.ctx.launchGraph(exec);
    self.plan_frame.stats.launched += 1;
}

pub fn cancelFrame(ctx: *anyopaque) anyerror!void {
    const self = compute(ctx);
    if (!self.plan_frame.active) return;
    self.plan_frame.active = false;
    self.debug_cuda_graph_capture_active = false;
    graph_mod.discardRecording(&self.ctx);
    self.plan_frame.stats.cancelled += 1;
}

fn nodeCount(self: *CudaCompute, graph: driver_mod.CUgraph) usize {
    const get_nodes = self.ctx.driver.fns.cuGraphGetNodes orelse return 0;
    var count: usize = 0;
    if (get_nodes(graph, null, &count) != driver_mod.CUDA_SUCCESS) return 0;
    return count;
}

/// An executable for `graph`: a cached one of the same shape updated in
/// place, else a new one in the least recently used slot.
fn executableFor(self: *CudaCompute, graph: driver_mod.CUgraph) !driver_mod.CUgraphExec {
    const state = &self.plan_frame;
    state.clock += 1;
    const nodes = nodeCount(self, graph);
    for (&state.execs) |*cached| {
        if (cached.exec == null or cached.nodes != nodes) continue;
        const outcome = self.ctx.updateGraphExec(cached.exec, graph) catch continue;
        if (!outcome.success()) continue;
        cached.used = state.clock;
        state.stats.updated += 1;
        return cached.exec;
    }
    const exec = try self.ctx.instantiateGraph(graph);
    var slot = &state.execs[0];
    for (&state.execs) |*cached| {
        if (cached.exec == null) {
            slot = cached;
            break;
        }
        if (cached.used < slot.used) slot = cached;
    }
    if (slot.exec != null) self.ctx.destroyGraphExec(slot.exec);
    slot.* = .{ .exec = exec, .nodes = nodes, .used = state.clock };
    state.stats.instantiated += 1;
    return exec;
}

pub fn deinit(self: *CudaCompute) void {
    if (self.plan_frame.active) cancelFrame(self) catch {};
    for (&self.plan_frame.execs) |*cached| {
        if (cached.exec != null) self.ctx.destroyGraphExec(cached.exec);
        cached.* = .{};
    }
}
