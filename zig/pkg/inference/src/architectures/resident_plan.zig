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

//! Steps of resident CUDA models (Qwen4, Inkling 2) through the plan
//! executor. A model keeps its own kernels and device state; a request
//! registers its step with a `CudaCompute` (`registerResidentStep`), and a
//! token runs as one planned forward of the step's stages through the
//! `residentStage` entry. The stages launch on the backend's stream, which
//! the plan's frames record; their kernels read positions and tokens from
//! the model's device state, so every step makes the same calls and the
//! plan relaunches the step as one graph.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const plan_mod = @import("../plan/root.zig");
const CudaCompute = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
const driver = @import("../ops/cuda/driver.zig");

pub const Planner = struct {
    compute: *CudaCompute,
    plan: *plan_mod.PlanCompute,
    /// The backend's own stream while it runs on a model's (`create`).
    own_stream: ?driver.CUstream = null,
    /// One planned step at a time: a step's launches go on the backend's
    /// single stream.
    gate: std.atomic.Mutex = .unlocked,

    /// With `adopt`, the backend runs on that stream (a model's own), so
    /// every launch a stage makes, library calls bound to the model's
    /// stream included, lands in the frames the plan records.
    pub fn create(allocator: std.mem.Allocator, adopt: ?driver.CUstream) !*Planner {
        const self = try allocator.create(Planner);
        errdefer allocator.destroy(self);
        const compute = try CudaCompute.create(allocator);
        // A resident step's stages make the same launches every token, so
        // its first recording needs no second one to agree before it is
        // relaunched (`ANTFLY_RESIDENT_PLAN_VERIFY=1` keeps the check).
        compute.plan_frame.trust_first_recording = !@import("antfly_platform").env.getenvBool("ANTFLY_RESIDENT_PLAN_VERIFY");
        var cb = compute.computeBackend();
        errdefer cb.deinit();
        var options = plan_mod.optionsFor(&cb);
        options.adopt_foreign = true;
        self.* = .{ .compute = compute, .plan = try plan_mod.PlanCompute.create(allocator, cb, options) };
        if (adopt) |model_stream| {
            self.own_stream = compute.ctx.stream;
            compute.ctx.stream = model_stream;
        }
        return self;
    }

    pub fn destroy(self: *Planner, allocator: std.mem.Allocator) void {
        if (plan_mod.stats_requested()) plan_mod.logStats(self.plan);
        self.plan.destroy();
        // The backend destroys its own stream, not the model's.
        if (self.own_stream) |own| self.compute.ctx.stream = own;
        var cb = self.compute.computeBackend();
        cb.deinit();
        allocator.destroy(self);
    }

    /// The stream the stages must launch on.
    pub fn stream(self: *const Planner) driver.CUstream {
        return self.compute.ctx.stream;
    }

    pub fn lock(self: *Planner) void {
        while (!self.gate.tryLock()) std.atomic.spinLoopHint();
    }

    pub fn unlock(self: *Planner) void {
        self.gate.unlock();
    }

    /// A request's step: `run(context, stage)` launches stage `stage`.
    pub fn register(self: *Planner, context: *anyopaque, stage: *const fn (*anyopaque, u32) anyerror!void, state: u64) !Step {
        const tensor = try self.compute.borrowDeviceBytes(state, @sizeOf(f32));
        errdefer self.compute.computeBackend().free(tensor);
        return .{ .id = try self.compute.registerResidentStep(.{ .context = context, .run = stage }), .state = tensor };
    }

    pub fn unregister(self: *Planner, step: Step) void {
        self.compute.unregisterResidentStep(step.id);
        self.compute.computeBackend().free(step.state);
    }

    /// Run stages 0 to `stages` of `step` as one planned forward under
    /// `key`. The caller holds the gate and has its launches on `stream()`.
    /// A frame the backend declined ran none of its stages, so it runs
    /// again.
    pub fn run(self: *Planner, step: Step, stages: u32, key: u64) !void {
        const plan = self.plan;
        const cb = plan.backend();
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            plan.begin(key);
            const failure: anyerror = blk: {
                for (0..stages) |stage| cb.residentStage(step.id, @intCast(stage), step.state) catch |err| break :blk err;
                plan.end() catch |err| break :blk err;
                if (plan_mod.stats_requested() and plan.stats.forwards % 64 == 0) plan_mod.logStats(plan);
                return;
            };
            plan.abandon();
            if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            return failure;
        }
    }
};

/// A request's registration with a planner.
pub const Step = struct {
    id: u64,
    /// A borrowed view of the request's device state, which orders the
    /// stages under the plan.
    state: ops.CT,
};
