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
//! `lstmStepMasked`, `transducerJointInput`, `transducerGreedyAdvance`,
//! `transducerBiasedAdvance` and `transducerCheckpointRows`.
//! Weights and written state (decode state, label log, LSTM state, next
//! input) must be device tensors the caller keeps; activations may be any
//! F32 tensor. Inside a frame the programs share the planned encoder, with
//! their buffer ranges declared for its hazard tracking.

const std = @import("std");
const metal_runtime_mod = @import("../../backends/metal_runtime.zig");
const ops = @import("../ops.zig");
const metal_compute_mod = @import("../metal_compute.zig");
const transducer_step = @import("antfly_tile").transducer_step;
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const toBuf = MetalCompute.toBuf;

/// Program indices of `antfly_metal_decode_runtime_transducer_step`.
const Kernel = enum(u32) { step = 0, joint = 1, advance = 2, step_f16 = 3, joint_f16 = 4, advance_f16 = 5, head_f16 = 6, biased = 7, biased_f16 = 8, checkpoint = 9 };

/// A buffer the kernel reads or writes, and how many of its elements (F32,
/// or F16 for the F16 programs' weights).
const Binding = struct { tensor: *const MetalTensor, floats: usize, write: bool = false };

/// A caller-kept device tensor: weights and state are used in place.
fn kept(ct: CT, floats: usize, write: bool) !*MetalTensor {
    return keptTyped(ct, floats, write, .f32);
}

fn keptTyped(ct: CT, elements: usize, write: bool, dtype: metal_tensor_dtype) !*MetalTensor {
    const buf = toBuf(ct);
    const tensor = if (buf.metal_tensor) |*value| value else return error.UnsupportedTensorType;
    if (!tensor.isDevice() or tensor.dtype != dtype or tensor.elemCount() < elements) return error.UnsupportedTensorType;
    if (write) tensor.invalidateHostMirror();
    return tensor;
}

const metal_tensor_dtype = @import("../../backends/metal_tensor.zig").DType;

/// Whether `ct` is a caller-kept F16 device tensor (the F16 programs).
fn halfTensor(ct: CT) bool {
    const buf = toBuf(ct);
    const tensor = if (buf.metal_tensor) |*value| value else return false;
    return tensor.dtype == .f16 and tensor.isDevice();
}

fn dispatch(self: *MetalCompute, kernel: Kernel, bindings: []const Binding, params: anytype, groups: usize, threads: u32) !void {
    var handles: [8]?*anyopaque = undefined;
    var offsets: [8]usize = undefined;
    var lengths: [8]usize = undefined;
    var writes: [8]u8 = undefined;
    for (bindings, 0..) |binding, i| {
        const tensor = binding.tensor;
        if (!tensor.isDevice() or (tensor.dtype != .f32 and tensor.dtype != .f16) or tensor.elemCount() < binding.floats) return error.UnsupportedTensorType;
        handles[i] = tensor.deviceHandle();
        offsets[i] = tensor.deviceByteOffset();
        lengths[i] = binding.floats * tensor.dtype.byteSize();
        writes[i] = @intFromBool(binding.write);
    }
    const raw = self.provider_impl.raw_decode_runtime orelse return error.RuntimeUnavailable;
    const rc = metal_runtime_mod.antfly_metal_decode_runtime_transducer_step(raw, @backingInt(kernel), &handles, &offsets, &lengths, &writes, @intCast(bindings.len), @ptrCast(params), @sizeOf(@TypeOf(params.*)), @intCast(groups), threads);
    if (rc != 0) return error.TransducerStepMetalFailed;
}

pub fn lstmStepMaskedOp(ctx: *anyopaque, request: *const ops.LstmStepMaskedRequest) anyerror!bool {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const h = request.width;
    const n = request.input_width;
    const batch = request.batch;
    if (h == 0 or batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    var input = try self.ownedDeviceMetalTensorFromCt(request.input);
    defer input.deinit();
    const input_floats = batch * (if (request.projected_input) 4 * h else n);
    if (input.elemCount() < input_floats) return error.InvalidTensorShape;
    const half = halfTensor(request.state_weight);
    if (half and !transducer_step.halfShapes(h, n, 1)) return false;
    const weight_type: metal_tensor_dtype = if (half) .f16 else .f32;
    const input_weight = try keptTyped(request.input_weight, if (request.projected_input) 1 else 4 * h * n, false, weight_type);
    const state_weight = try keptTyped(request.state_weight, 4 * h * h, false, weight_type);
    const bias = try kept(request.bias, 4 * h, false);
    const cell = try kept(request.cell, batch * h, true);
    const hidden_in = try kept(request.hidden_in, batch * h, false);
    const hidden_out = try kept(request.hidden_out, batch * h, true);
    const state = try kept(request.state, batch * transducer_step.State.len, false);
    if (hidden_in.deviceHandle() == hidden_out.deviceHandle() and hidden_in.deviceByteOffset() == hidden_out.deviceByteOffset()) return error.InvalidTensorShape;
    const params = transducer_step.StepParams{ .width = @intCast(h), .input_width = @intCast(n), .projected_input = @intFromBool(request.projected_input), .batch = @intCast(batch) };
    try dispatch(self, if (half) .step_f16 else .step, &.{
        .{ .tensor = &input, .floats = input_floats },
        .{ .tensor = input_weight, .floats = if (request.projected_input) 1 else 4 * h * n },
        .{ .tensor = state_weight, .floats = 4 * h * h },
        .{ .tensor = bias, .floats = 4 * h },
        .{ .tensor = cell, .floats = batch * h, .write = true },
        .{ .tensor = hidden_in, .floats = batch * h },
        .{ .tensor = hidden_out, .floats = batch * h, .write = true },
        .{ .tensor = state, .floats = batch * transducer_step.State.len },
    }, &params, h * batch, 32);
    return true;
}

pub fn jointInputOp(ctx: *anyopaque, request: *const ops.TransducerJointInputRequest) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    const batch = request.batch;
    if (request.window == 0 or w == 0 or batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    const runtime = self.provider_impl.raw_decode_runtime orelse return null;
    const projected = try kept(request.projected, w, false);
    var hidden = try self.ownedDeviceMetalTensorFromCt(request.hidden);
    defer hidden.deinit();
    const half = halfTensor(request.projector_weight);
    if (half and !transducer_step.halfShapes(w, w, 1)) return null;
    const projector_weight = try keptTyped(request.projector_weight, w * w, false, if (half) .f16 else .f32);
    const projector_bias = try kept(request.projector_bias, w, false);
    const state = try kept(request.state, batch * transducer_step.State.len, false);
    if (hidden.elemCount() < batch * w) return error.InvalidTensorShape;
    const total = batch * request.window * w;
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, @ptrCast(runtime), total * 4, .private, &.{ @intCast(batch * request.window), @intCast(w) });
    errdefer output.deinit();
    const params = transducer_step.JointParams{ .window = @intCast(request.window), .width = @intCast(w), .batch = @intCast(batch), .frame_stride = @intCast(request.frame_stride) };
    try dispatch(self, if (half) .joint_f16 else .joint, &.{
        .{ .tensor = projected, .floats = projected.elemCount() },
        .{ .tensor = &hidden, .floats = batch * w },
        .{ .tensor = projector_weight, .floats = w * w },
        .{ .tensor = projector_bias, .floats = w },
        .{ .tensor = state, .floats = batch * transducer_step.State.len },
        .{ .tensor = &output, .floats = total, .write = true },
    }, &params, w * batch, 32);
    return try self.ctFromOwnedMetalTensor(output);
}

pub fn greedyAdvanceOp(ctx: *anyopaque, request: *const ops.TransducerAdvanceRequest) anyerror!bool {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const batch = request.batch;
    if (request.duration_count == 0 or request.duration_count > transducer_step.max_durations or request.outputs != request.vocab + request.duration_count or
        batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    var logits = try self.ownedDeviceMetalTensorFromCt(request.logits);
    defer logits.deinit();
    if (logits.elemCount() < batch * request.window * request.outputs) return error.InvalidTensorShape;
    const half = halfTensor(request.table);
    const table = try keptTyped(request.table, request.vocab * request.width, false, if (half) .f16 else .f32);
    const state = try kept(request.state, batch * transducer_step.State.len, true);
    const log = try kept(request.log, batch * request.log_capacity * transducer_step.log_stride, true);
    const input = try kept(request.input, batch * request.width, true);
    const params = transducer_step.AdvanceParams{
        .window = @intCast(request.window),
        .vocab = @intCast(request.vocab),
        .outputs = @intCast(request.outputs),
        .blank = @intCast(request.blank),
        .max_symbols = @intCast(request.max_symbols),
        .duration_count = @intCast(request.duration_count),
        .width = @intCast(request.width),
        .log_capacity = @intCast(request.log_capacity),
        .batch = @intCast(batch),
        .durations = request.durations,
    };
    try dispatch(self, if (half) .advance_f16 else .advance, &.{
        .{ .tensor = &logits, .floats = batch * request.window * request.outputs },
        .{ .tensor = table, .floats = request.vocab * request.width },
        .{ .tensor = state, .floats = batch * transducer_step.State.len, .write = true },
        .{ .tensor = log, .floats = batch * request.log_capacity * transducer_step.log_stride, .write = true },
        .{ .tensor = input, .floats = batch * request.width, .write = true },
    }, &params, batch, transducer_step.advance_threads);
    return true;
}

pub fn biasedAdvanceOp(ctx: *anyopaque, request: *const ops.TransducerBiasedAdvanceRequest) anyerror!bool {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const batch = request.batch;
    const capacity = request.phrase_capacity;
    const D = transducer_step.Dictionary;
    if (request.duration_count == 0 or request.duration_count > transducer_step.max_durations or request.outputs != request.vocab + request.duration_count or
        batch == 0 or batch > transducer_step.max_batch or capacity == 0 or capacity > D.max_phrases) return error.InvalidTensorShape;
    var logits = try self.ownedDeviceMetalTensorFromCt(request.logits);
    defer logits.deinit();
    if (logits.elemCount() < batch * request.window * request.outputs) return error.InvalidTensorShape;
    const half = halfTensor(request.table);
    const table = try keptTyped(request.table, request.vocab * request.width, false, if (half) .f16 else .f32);
    const state = try kept(request.state, batch * transducer_step.State.len, true);
    const log = try kept(request.log, batch * request.log_capacity * transducer_step.log_stride, true);
    const input = try kept(request.input, batch * request.width, true);
    const phrases = try kept(request.phrases, batch * capacity * D.stride, false);
    const block = try kept(request.block, batch * D.blockLen(capacity), true);
    const params = transducer_step.BiasedAdvanceParams{ .advance = .{
        .window = @intCast(request.window),
        .vocab = @intCast(request.vocab),
        .outputs = @intCast(request.outputs),
        .blank = @intCast(request.blank),
        .max_symbols = @intCast(request.max_symbols),
        .duration_count = @intCast(request.duration_count),
        .width = @intCast(request.width),
        .log_capacity = @intCast(request.log_capacity),
        .batch = @intCast(batch),
        .durations = request.durations,
    }, .phrase_capacity = @intCast(capacity) };
    try dispatch(self, if (half) .biased_f16 else .biased, &.{
        .{ .tensor = &logits, .floats = batch * request.window * request.outputs },
        .{ .tensor = table, .floats = request.vocab * request.width },
        .{ .tensor = state, .floats = batch * transducer_step.State.len, .write = true },
        .{ .tensor = log, .floats = batch * request.log_capacity * transducer_step.log_stride, .write = true },
        .{ .tensor = input, .floats = batch * request.width, .write = true },
        .{ .tensor = phrases, .floats = batch * capacity * D.stride },
        .{ .tensor = block, .floats = batch * D.blockLen(capacity), .write = true },
    }, &params, batch, transducer_step.advance_threads);
    return true;
}

pub fn checkpointRowsOp(ctx: *anyopaque, request: *const ops.TransducerCheckpointRowsRequest) anyerror!bool {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    const batch = request.batch;
    if (w == 0 or batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    const hidden = try kept(request.hidden, batch * w, true);
    const cell = try kept(request.cell, batch * w, true);
    const saved = try kept(request.saved, batch * 2 * w, true);
    const state = try kept(request.state, batch * transducer_step.State.len, false);
    const params = transducer_step.CheckpointParams{ .width = @intCast(w), .batch = @intCast(batch) };
    try dispatch(self, .checkpoint, &.{
        .{ .tensor = hidden, .floats = batch * w, .write = true },
        .{ .tensor = cell, .floats = batch * w, .write = true },
        .{ .tensor = saved, .floats = batch * 2 * w, .write = true },
        .{ .tensor = state, .floats = batch * transducer_step.State.len },
    }, &params, batch, transducer_step.advance_threads);
    return true;
}

pub fn jointHeadOp(ctx: *anyopaque, request: *const ops.TransducerJointHeadRequest) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    if (!halfTensor(request.weight) or !transducer_step.halfShapes(w, w, request.rows) or request.outputs == 0) return null;
    const runtime = self.provider_impl.raw_decode_runtime orelse return null;
    var joint = try self.ownedDeviceMetalTensorFromCt(request.joint);
    defer joint.deinit();
    if (joint.elemCount() < request.rows * w) return error.InvalidTensorShape;
    const weight = try keptTyped(request.weight, request.outputs * w, false, .f16);
    const bias = try kept(request.bias, request.outputs, false);
    const total = request.rows * request.outputs;
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, @ptrCast(runtime), total * 4, .private, &.{ @intCast(request.rows), @intCast(request.outputs) });
    errdefer output.deinit();
    const params = transducer_step.HeadParams{ .rows = @intCast(request.rows), .width = @intCast(w), .outputs = @intCast(request.outputs) };
    try dispatch(self, .head_f16, &.{
        .{ .tensor = &joint, .floats = request.rows * w },
        .{ .tensor = weight, .floats = request.outputs * w },
        .{ .tensor = bias, .floats = request.outputs },
        .{ .tensor = &output, .floats = total, .write = true },
    }, &params, std.math.divCeil(usize, request.outputs, transducer_step.head_outputs_per_group) catch unreachable, transducer_step.head_threads);
    return try self.ctFromOwnedMetalTensor(output);
}
