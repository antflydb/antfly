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

//! Greedy transducer decoding (`lib/tile` `transducer_step`) on Metal:
//! `transducerJointInput`, `transducerGreedyAdvance` and `lstmCellMasked`.
//! Written state (decode state, label log, LSTM state, next input) must be
//! device tensors the caller keeps; inputs may be any F32 tensor.

const std = @import("std");
const metal_runtime_mod = @import("../../backends/metal_runtime.zig");
const ops = @import("../ops.zig");
const metal_compute_mod = @import("../metal_compute.zig");
const transducer_step = @import("antfly_tile").transducer_step;
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const toBuf = MetalCompute.toBuf;

const Kernel = enum(u32) { joint = 0, advance = 1, cell = 2 };

/// A tensor the kernel writes in place: the caller's device buffer itself.
fn written(ct: CT, elements: usize) !*MetalTensor {
    const buf = toBuf(ct);
    const tensor = if (buf.metal_tensor) |*value| value else return error.UnsupportedTensorType;
    if (!tensor.isDevice() or tensor.dtype != .f32 or tensor.elemCount() < elements) return error.UnsupportedTensorType;
    tensor.invalidateHostMirror();
    return tensor;
}

fn dispatch(self: *MetalCompute, kernel: Kernel, tensors: []const *const MetalTensor, params: anytype, count: u32) !void {
    var handles: [8]?*anyopaque = undefined;
    var offsets: [8]usize = undefined;
    for (tensors, 0..) |tensor, i| {
        if (!tensor.isDevice() or tensor.dtype != .f32) return error.UnsupportedTensorType;
        handles[i] = tensor.deviceHandle();
        offsets[i] = tensor.deviceByteOffset();
    }
    const raw = self.provider_impl.raw_decode_runtime orelse return error.RuntimeUnavailable;
    const rc = metal_runtime_mod.antfly_metal_decode_runtime_transducer_step(raw, @backingInt(kernel), &handles, &offsets, @intCast(tensors.len), @ptrCast(params), @sizeOf(@TypeOf(params.*)), count);
    if (rc != 0) return error.TransducerStepMetalFailed;
}

pub fn jointInputOp(ctx: *anyopaque, request: *const ops.TransducerJointInputRequest) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (request.window == 0 or request.width == 0) return error.InvalidTensorShape;
    const runtime = self.provider_impl.raw_decode_runtime orelse return null;
    var projected = try self.ownedDeviceMetalTensorFromCt(request.projected);
    defer projected.deinit();
    var prediction = try self.ownedDeviceMetalTensorFromCt(request.prediction);
    defer prediction.deinit();
    var state = try self.ownedDeviceMetalTensorFromCt(request.state);
    defer state.deinit();
    if (prediction.elemCount() < request.width or state.elemCount() < transducer_step.State.len) return error.InvalidTensorShape;
    const total = request.window * request.width;
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, @ptrCast(runtime), total * 4, .private, &.{ @intCast(request.window), @intCast(request.width) });
    errdefer output.deinit();
    const params = transducer_step.JointParams{ .window = @intCast(request.window), .width = @intCast(request.width) };
    try dispatch(self, .joint, &.{ &projected, &prediction, &state, &output }, &params, @intCast(total));
    return try self.ctFromOwnedMetalTensor(output);
}

pub fn greedyAdvanceOp(ctx: *anyopaque, request: *const ops.TransducerAdvanceRequest) anyerror!bool {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (request.duration_count == 0 or request.duration_count > transducer_step.max_durations or request.outputs != request.vocab + request.duration_count) return error.InvalidTensorShape;
    var logits = try self.ownedDeviceMetalTensorFromCt(request.logits);
    defer logits.deinit();
    var table = try self.ownedDeviceMetalTensorFromCt(request.table);
    defer table.deinit();
    if (logits.elemCount() < request.window * request.outputs or table.elemCount() < request.vocab * request.width) return error.InvalidTensorShape;
    const state = try written(request.state, transducer_step.State.len);
    const log = try written(request.log, request.log_capacity * transducer_step.log_stride);
    const input = try written(request.input, request.width);
    const params = transducer_step.AdvanceParams{
        .window = @intCast(request.window),
        .vocab = @intCast(request.vocab),
        .outputs = @intCast(request.outputs),
        .blank = @intCast(request.blank),
        .max_symbols = @intCast(request.max_symbols),
        .duration_count = @intCast(request.duration_count),
        .width = @intCast(request.width),
        .log_capacity = @intCast(request.log_capacity),
        .durations = request.durations,
    };
    try dispatch(self, .advance, &.{ &logits, &table, state, log, input }, &params, 0);
    return true;
}

pub fn lstmCellMaskedOp(ctx: *anyopaque, request: *const ops.LstmCellMaskedRequest) anyerror!bool {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    var gates = try self.ownedDeviceMetalTensorFromCt(request.gates);
    defer gates.deinit();
    var bias = try self.ownedDeviceMetalTensorFromCt(request.bias);
    defer bias.deinit();
    var state = try self.ownedDeviceMetalTensorFromCt(request.state);
    defer state.deinit();
    if (gates.elemCount() < 4 * w or bias.elemCount() < 4 * w or state.elemCount() < transducer_step.State.len) return error.InvalidTensorShape;
    const cell = try written(request.cell, w);
    const hidden = try written(request.hidden, w);
    const params = transducer_step.CellParams{ .width = @intCast(w) };
    try dispatch(self, .cell, &.{ &gates, &bias, cell, hidden, &state }, &params, @intCast(w));
    return true;
}
