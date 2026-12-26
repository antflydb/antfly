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
//! `transducerJointInput`, `transducerGreedyAdvance` and `lstmCellMasked`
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

pub fn jointInputOp(ctx: *anyopaque, request: *const ops.TransducerJointInputRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.window == 0 or request.width == 0) return error.InvalidTensorShape;
    const projected = try f32Tensor(request.projected, request.width);
    const prediction = try f32Tensor(request.prediction, request.width);
    const state = try f32Tensor(request.state, transducer_step.State.len);
    const total = request.window * request.width;
    var output = try cuda_compute.OwnedF32Output.alloc2(self, request.window, request.width, total);
    defer output.deinit();
    try self.transducer_step.init(&self.ctx);
    var dst = output.buffer.ptr;
    var projected_ptr = projected.buffer.ptr;
    var prediction_ptr = prediction.buffer.ptr;
    var state_ptr = state.buffer.ptr;
    var params = transducer_step.JointParams{ .window = @intCast(request.window), .width = @intCast(request.width) };
    var args = [_]?*anyopaque{ &projected_ptr, &prediction_ptr, &state_ptr, &dst, &params };
    try self.transducer_step.launch(&self.ctx, .joint, @intCast((total + 255) / 256), 1, 256, &args);
    return output.intoTensor();
}

pub fn greedyAdvanceOp(ctx: *anyopaque, request: *const ops.TransducerAdvanceRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.duration_count == 0 or request.duration_count > transducer_step.max_durations or request.outputs != request.vocab + request.duration_count) return error.InvalidTensorShape;
    var logits = (try f32Tensor(request.logits, request.window * request.outputs)).buffer.ptr;
    var table = (try f32Tensor(request.table, request.vocab * request.width)).buffer.ptr;
    var state = (try f32Tensor(request.state, transducer_step.State.len)).buffer.ptr;
    var log = (try f32Tensor(request.log, request.log_capacity * transducer_step.log_stride)).buffer.ptr;
    var input = (try f32Tensor(request.input, request.width)).buffer.ptr;
    var params = transducer_step.AdvanceParams{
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
    try self.transducer_step.init(&self.ctx);
    var args = [_]?*anyopaque{ &logits, &table, &state, &log, &input, &params };
    try self.transducer_step.launch(&self.ctx, .advance, 1, 1, transducer_step.advance_threads, &args);
    return true;
}

pub fn lstmCellMaskedOp(ctx: *anyopaque, request: *const ops.LstmCellMaskedRequest) anyerror!bool {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const w = request.width;
    var gates = (try f32Tensor(request.gates, 4 * w)).buffer.ptr;
    var bias = (try f32Tensor(request.bias, 4 * w)).buffer.ptr;
    var cell = (try f32Tensor(request.cell, w)).buffer.ptr;
    var hidden = (try f32Tensor(request.hidden, w)).buffer.ptr;
    var state = (try f32Tensor(request.state, transducer_step.State.len)).buffer.ptr;
    var params = transducer_step.CellParams{ .width = @intCast(w) };
    try self.transducer_step.init(&self.ctx);
    var args = [_]?*anyopaque{ &gates, &bias, &cell, &hidden, &state, &params };
    try self.transducer_step.launch(&self.ctx, .cell, @intCast((w + 255) / 256), 1, 256, &args);
    return true;
}
