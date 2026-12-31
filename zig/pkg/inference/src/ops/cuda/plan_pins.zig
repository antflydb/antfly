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

//! Model-resident tensors held for forward replay programs: the CUDA
//! backend's `regions.plan_segment.pin_input`, `pinned_input`,
//! `unpin_input` and `constant_generation`.
//!
//! A replay program (`plan/compute.zig`, `PlanCompute.replay`) relaunches a
//! forward's recorded frames without running the forward, so the model
//! constants its frames read (weights, rotary tables) are not looked up
//! again. The program lives in a plan that a process-wide cache can keep
//! after this backend is gone, so it cannot hold the tensors itself: the
//! backend holds a view of each under a token and frees them with itself.
//! Tokens come from one process-wide counter, so another backend instance,
//! even one made at the same address, never answers an old token.
//!
//! Only model constants pin: the root of the tensor's storage is a model
//! constant (a `modelConstantOp` snapshot or a published projector weight)
//! that no cache can retire or move, and the tensor covers all of it.

const std = @import("std");
const platform = @import("antfly_platform");
const cuda_compute = @import("cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CudaTensor = cuda_compute.CudaTensor;
const CT = @import("../ops.zig").CT;

pub const State = struct {
    held: std.AutoHashMapUnmanaged(u64, CT) = .empty,
};

var next_token: std.atomic.Value(u64) = .init(1);

fn compute(ctx: *anyopaque) *CudaCompute {
    return @ptrCast(@alignCast(ctx));
}

/// The model constant `tensor` reads whole, or null.
fn residentRoot(tensor: *const CudaTensor) ?*CudaTensor {
    const root: *CudaTensor = tensor.resident_parent orelse @constCast(tensor);
    if (root.resident_parent != null) return refuse(tensor, "a view of a view");
    if (!root.model_constant) return refuse(tensor, "not a model constant");
    if (root.storage_retirement != null or root.cache_retirement_slot != null or root.physical_lease != null) return refuse(tensor, "its root's storage can retire");
    if (tensor.storage_retirement != null or tensor.cache_retirement_slot != null or tensor.physical_lease != null) return refuse(tensor, "its storage can retire");
    if (root.paged_kv != null or tensor.paged_kv != null or root.buffer.ptr == 0) return refuse(tensor, "no storage of its own");
    if (tensor.buffer.ptr != root.buffer.ptr or tensor.buffer.len != root.buffer.len) return refuse(tensor, "part of its root");
    if (tensor.dtype != root.dtype or tensor.elem_count != root.elem_count) return refuse(tensor, "another type or size than its root");
    if (tensor.quant_type != null or tensor.tc_quant != null) return refuse(tensor, "quantized");
    return root;
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first tensors that could not
/// be pinned, and why.
var refusals_logged: u8 = 0;
fn refuse(tensor: *const CudaTensor, why: []const u8) ?*CudaTensor {
    if (refusals_logged < 16) if (platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS")) |value| if (std.mem.eql(u8, value, "1")) {
        refusals_logged += 1;
        std.log.info("cuda plan pins: {d} bytes ({s}, {d} values, view {}, model constant {}, retirement {} {}, lease {}) not pinned: {s}", .{
            tensor.buffer.len,                 @tagName(tensor.dtype),               tensor.elem_count,             tensor.resident_parent != null, tensor.model_constant,
            tensor.storage_retirement != null, tensor.cache_retirement_slot != null, tensor.physical_lease != null, why,
        });
    };
    return null;
}

pub fn pinInput(ctx: *anyopaque, tensor: CT) ?u64 {
    const self = compute(ctx);
    const source = cuda_compute.tensorFromCt(tensor);
    const root = residentRoot(source) orelse return null;
    self.plan_pins.held.ensureUnusedCapacity(self.allocator, 1) catch return null;
    const view = cuda_compute.borrowModelConstant(self, root) catch return null;
    const held = cuda_compute.tensorFromCt(view);
    if (!std.mem.eql(i64, held.shape, source.shape)) {
        const shape = self.allocator.dupe(i64, source.shape) catch {
            cuda_compute.freeTensor(self, view);
            return null;
        };
        self.allocator.free(held.shape);
        held.shape = shape;
    }
    const token = next_token.fetchAdd(1, .monotonic);
    self.plan_pins.held.putAssumeCapacity(token, view);
    return token;
}

pub fn pinnedInput(ctx: *anyopaque, token: u64) ?CT {
    return compute(ctx).plan_pins.held.get(token);
}

pub fn unpinInput(ctx: *anyopaque, token: u64) void {
    const self = compute(ctx);
    const removed = self.plan_pins.held.fetchRemove(token) orelse return;
    cuda_compute.freeTensor(self, removed.value);
}

pub fn constantGeneration(ctx: *anyopaque) u64 {
    return compute(ctx).embedding_gemma2.constant_generation;
}

/// Free every held view, before the constants they read go.
pub fn deinit(self: *CudaCompute) void {
    var it = self.plan_pins.held.valueIterator();
    while (it.next()) |view| cuda_compute.freeTensor(self, view.*);
    self.plan_pins.held.deinit(self.allocator);
    self.plan_pins.held = .empty;
}
