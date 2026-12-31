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

//! Rebind a resident graph to PlanCompute for one invocation. Each
//! instruction is an ordered effect. The cached guide holds stage indices,
//! never closures, input pointers, saved activations, or a captured stream.
const std = @import("std");
const plan = @import("root.zig");
const CudaCompute = @import("../ops/cuda/cuda_compute.zig").CudaCompute;

pub fn run(cache: *plan.Cache, compute: *CudaCompute, key: u64, count: usize, context: anytype) !void {
    const Dispatch = struct {
        fn call(ptr: *anyopaque, index: u32) anyerror!void {
            const execution: @TypeOf(context) = @ptrCast(@alignCast(ptr));
            try execution.step(index);
        }
    };
    const cb = compute.computeBackend();
    const id = try compute.registerResidentStep(.{ .context = context, .run = Dispatch.call });
    defer compute.unregisterResidentStep(id);
    // The lowering owns its stream-ordered activation storage. A CUDA graph
    // replay would skip the host recording of the adjoint ranges. Never
    // retry an already applied effect on a failed invocation.
    const recorder = try cache.checkout(key, cb, .{ .frames = false, .device_arena = false });
    var success = false;
    defer if (success) cache.checkin(key, recorder) else cache.discard(recorder);
    recorder.begin(key);
    errdefer recorder.abandon();
    const backend = recorder.backend();
    const token = (try backend.zeroTensor(1, 1)) orelse return error.UnsupportedOperation;
    for (0..count) |i| try backend.residentStage(id, @intCast(i), token);
    backend.free(token);
    try recorder.end();
    try context.finish();
    success = true;
    if (plan.stats_requested()) {
        const stats = cache.snapshot();
        std.log.info("resident blocks key={x} stages={d} plan hits={d} misses={d}", .{ key, count, stats.hits, stats.misses });
    }
}
