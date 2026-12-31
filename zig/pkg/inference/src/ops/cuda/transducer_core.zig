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

//! Greedy transducer decoding (`lib/tile` `transducer_step`) on CUDA:
//! `lstmStepMasked`, `transducerJointInput`, `transducerGreedyAdvance`,
//! `transducerBiasedAdvance` and `transducerCheckpointRows`
//! from the standalone `transducer_step` image. Written state is the
//! caller's F32 device tensors, updated in place.

const std = @import("std");
const ops = @import("../ops.zig");
const cuda_compute = @import("cuda_compute.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const transducer_step = @import("antfly_tile").transducer_step;
const CudaCompute = cuda_compute.CudaCompute;
const CT = cuda_compute.CT;
const tensorFromCt = cuda_compute.tensorFromCt;
const ensureF32 = cuda_compute.ensureF32;

pub const Program = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @import("embedded_module.zig").profile(catalog.transducer_step).image;
}, catalog.transducer_step_entries);

fn f32Tensor(ct: CT, elements: usize) !*cuda_compute.CudaTensor {
    const tensor = tensorFromCt(ct);
    try ensureF32(tensor);
    if (tensor.elem_count < elements or tensor.buffer.len < elements * 4) return error.InvalidTensorShape;
    return tensor;
}

/// Whether `ct` holds dense F16 storage (the F16 programs' weights).
fn halfTensor(ct: CT) bool {
    const tensor = tensorFromCt(ct);
    return tensor.dtype == .f16 and tensor.quant_type == null;
}

/// An F32 tensor, or with `half` an F16 one, of at least `elements`.
fn weightTensor(ct: CT, elements: usize, half: bool) !*cuda_compute.CudaTensor {
    if (!half) return f32Tensor(ct, elements);
    const tensor = tensorFromCt(ct);
    if (!halfTensor(ct) or tensor.elem_count < elements or tensor.buffer.len < elements * 2) return error.InvalidTensorShape;
    return tensor;
}

pub fn jointInputOp(ctx: *anyopaque, request: *const ops.TransducerJointInputRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    const batch = request.batch;
    if (request.window == 0 or w == 0 or batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    var projected = (try f32Tensor(request.projected, w)).buffer.ptr;
    var hidden = (try f32Tensor(request.hidden, batch * w)).buffer.ptr;
    const half = halfTensor(request.projector_weight);
    if (half and !transducer_step.halfShapes(w, w, 1)) return null;
    var projector_weight = (try weightTensor(request.projector_weight, w * w, half)).buffer.ptr;
    var projector_bias = (try f32Tensor(request.projector_bias, w)).buffer.ptr;
    var state = (try f32Tensor(request.state, batch * transducer_step.State.len)).buffer.ptr;
    const total = batch * request.window * w;
    var output = try cuda_compute.OwnedF32Output.alloc2(self, batch * request.window, w, total);
    defer output.deinit();
    try self.transducer_step.init(&self.ctx);
    var dst = output.buffer.ptr;
    var params = transducer_step.JointParams{ .window = @intCast(request.window), .width = @intCast(w), .batch = @intCast(batch), .frame_stride = @intCast(request.frame_stride) };
    var args = [_]?*anyopaque{ &projected, &hidden, &projector_weight, &projector_bias, &state, &dst, &params };
    try self.transducer_step.launch(&self.ctx, if (half) .joint_f16 else .joint, @intCast(w * batch), 1, 32, &args);
    return output.intoTensor();
}

pub fn greedyAdvanceOp(ctx: *anyopaque, request: *const ops.TransducerAdvanceRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const batch = request.batch;
    if (request.duration_count == 0 or request.duration_count > transducer_step.max_durations or request.outputs != request.vocab + request.duration_count or
        batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    var logits = (try f32Tensor(request.logits, batch * request.window * request.outputs)).buffer.ptr;
    const half = halfTensor(request.table);
    var table = (try weightTensor(request.table, request.vocab * request.width, half)).buffer.ptr;
    var state = (try f32Tensor(request.state, batch * transducer_step.State.len)).buffer.ptr;
    var log = (try f32Tensor(request.log, batch * request.log_capacity * transducer_step.log_stride)).buffer.ptr;
    var input = (try f32Tensor(request.input, batch * request.width)).buffer.ptr;
    var params = transducer_step.AdvanceParams{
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
    try self.transducer_step.init(&self.ctx);
    var args = [_]?*anyopaque{ &logits, &table, &state, &log, &input, &params };
    try self.transducer_step.launch(&self.ctx, if (half) .advance_f16 else .advance, @intCast(batch), 1, transducer_step.advance_threads, &args);
    return true;
}

pub fn lstmStepMaskedOp(ctx: *anyopaque, request: *const ops.LstmStepMaskedRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const h = request.width;
    const n = request.input_width;
    const batch = request.batch;
    if (h == 0 or batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    var input = (try f32Tensor(request.input, batch * (if (request.projected_input) 4 * h else n))).buffer.ptr;
    const half = halfTensor(request.state_weight);
    if (half and !transducer_step.halfShapes(h, n, 1)) return false;
    var input_weight = (try weightTensor(request.input_weight, if (request.projected_input) 1 else 4 * h * n, half)).buffer.ptr;
    var state_weight = (try weightTensor(request.state_weight, 4 * h * h, half)).buffer.ptr;
    var bias = (try f32Tensor(request.bias, 4 * h)).buffer.ptr;
    var cell = (try f32Tensor(request.cell, batch * h)).buffer.ptr;
    var hidden_in = (try f32Tensor(request.hidden_in, batch * h)).buffer.ptr;
    var hidden_out = (try f32Tensor(request.hidden_out, batch * h)).buffer.ptr;
    var state = (try f32Tensor(request.state, batch * transducer_step.State.len)).buffer.ptr;
    if (hidden_in == hidden_out) return error.InvalidTensorShape;
    var params = transducer_step.StepParams{ .width = @intCast(h), .input_width = @intCast(n), .projected_input = @intFromBool(request.projected_input), .batch = @intCast(batch) };
    try self.transducer_step.init(&self.ctx);
    var args = [_]?*anyopaque{ &input, &input_weight, &state_weight, &bias, &cell, &hidden_in, &hidden_out, &state, &params };
    try self.transducer_step.launch(&self.ctx, if (half) .step_f16 else .step, @intCast(h * batch), 1, 32, &args);
    return true;
}

pub fn biasedAdvanceOp(ctx: *anyopaque, request: *const ops.TransducerBiasedAdvanceRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const batch = request.batch;
    const capacity = request.phrase_capacity;
    const D = transducer_step.Dictionary;
    if (request.duration_count == 0 or request.duration_count > transducer_step.max_durations or request.outputs != request.vocab + request.duration_count or
        batch == 0 or batch > transducer_step.max_batch or capacity == 0 or capacity > D.max_phrases) return error.InvalidTensorShape;
    var logits = (try f32Tensor(request.logits, batch * request.window * request.outputs)).buffer.ptr;
    const half = halfTensor(request.table);
    var table = (try weightTensor(request.table, request.vocab * request.width, half)).buffer.ptr;
    var state = (try f32Tensor(request.state, batch * transducer_step.State.len)).buffer.ptr;
    var log = (try f32Tensor(request.log, batch * request.log_capacity * transducer_step.log_stride)).buffer.ptr;
    var input = (try f32Tensor(request.input, batch * request.width)).buffer.ptr;
    var phrases = (try f32Tensor(request.phrases, batch * capacity * D.stride)).buffer.ptr;
    var block = (try f32Tensor(request.block, batch * D.blockLen(capacity))).buffer.ptr;
    var params = transducer_step.BiasedAdvanceParams{ .advance = .{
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
    try self.transducer_step.init(&self.ctx);
    var args = [_]?*anyopaque{ &logits, &table, &state, &log, &input, &phrases, &block, &params };
    try self.transducer_step.launch(&self.ctx, if (half) .biased_f16 else .biased, @intCast(batch), 1, transducer_step.advance_threads, &args);
    return true;
}

pub fn checkpointRowsOp(ctx: *anyopaque, request: *const ops.TransducerCheckpointRowsRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    const batch = request.batch;
    if (w == 0 or batch == 0 or batch > transducer_step.max_batch) return error.InvalidTensorShape;
    var hidden = (try f32Tensor(request.hidden, batch * w)).buffer.ptr;
    var cell = (try f32Tensor(request.cell, batch * w)).buffer.ptr;
    var saved = (try f32Tensor(request.saved, batch * 2 * w)).buffer.ptr;
    var state = (try f32Tensor(request.state, batch * transducer_step.State.len)).buffer.ptr;
    var params = transducer_step.CheckpointParams{ .width = @intCast(w), .batch = @intCast(batch) };
    try self.transducer_step.init(&self.ctx);
    var args = [_]?*anyopaque{ &hidden, &cell, &saved, &state, &params };
    try self.transducer_step.launch(&self.ctx, .checkpoint, @intCast(batch), 1, transducer_step.advance_threads, &args);
    return true;
}

pub fn jointHeadOp(ctx: *anyopaque, request: *const ops.TransducerJointHeadRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    if (!halfTensor(request.weight) or !transducer_step.halfShapes(w, w, request.rows) or request.outputs == 0) return null;
    var joint = (try f32Tensor(request.joint, request.rows * w)).buffer.ptr;
    var weight = (try weightTensor(request.weight, request.outputs * w, true)).buffer.ptr;
    var bias = (try f32Tensor(request.bias, request.outputs)).buffer.ptr;
    var output = try cuda_compute.OwnedF32Output.alloc2(self, request.rows, request.outputs, request.rows * request.outputs);
    defer output.deinit();
    try self.transducer_step.init(&self.ctx);
    var dst = output.buffer.ptr;
    var params = transducer_step.HeadParams{ .rows = @intCast(request.rows), .width = @intCast(w), .outputs = @intCast(request.outputs) };
    var args = [_]?*anyopaque{ &joint, &weight, &bias, &dst, &params };
    const groups = std.math.divCeil(usize, request.outputs, transducer_step.head_outputs_per_group) catch unreachable;
    try self.transducer_step.launch(&self.ctx, .head_f16, @intCast(groups), 1, transducer_step.head_threads, &args);
    return output.intoTensor();
}
