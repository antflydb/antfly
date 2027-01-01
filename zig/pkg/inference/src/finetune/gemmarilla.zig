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

//! Both tuning modes own copies of the trainable parameters. The released
//! reader remains immutable for evidence distillation.
const std = @import("std");
const ml = @import("ml").graph;
const seeded = @import("../graph/seeded_training.zig");
const Readout = @import("gemmarilla_readout.zig").Readout;
const p = @import("../models/gemmarilla_projection.zig");
const ops = @import("../ops/ops.zig");
const CB = ops.ComputeBackend;
const CT = ops.CT;
const A = std.mem.Allocator;
const reader = @import("../pipelines/memorilla.zig");
const Reader = @import("../pipelines/gemmarilla.zig").Reader;

pub fn validateRows(variant: Reader, rows: []const f32) !void {
    if (variant == .qwen or rows.len % p.input != 0 or rows.len < 2 * p.input or rows.len > 4097 * p.input) return error.InvalidTrainingVectors;
    for (rows) |x| if (!std.math.isFinite(x)) return error.InvalidTrainingVectors;
}

pub fn features(a: A, cache: *@import("../plan/root.zig").Cache, cb: *const CB, variant: Reader, rows: []const f32) !CT {
    try validateRows(variant, rows);
    const n = rows.len / p.input - 1;
    const q = try cb.fromFloat32Shape(rows[0..p.input], &.{ 1, p.input });
    defer cb.free(q);
    const docs = try cb.fromFloat32Shape(rows[p.input..], &.{ @intCast(n), p.input });
    defer cb.free(docs);
    const mask = try a.alloc(bool, n);
    defer a.free(mask);
    @memset(mask, false);
    return reader.readSlots(cache, cb, a, variant.config(), .{ .question = q, .documents = docs, .padding_mask = mask, .batch = 1, .num_documents = n });
}

pub fn upload(cb: *const CB, values: []const f32, shape: []const i32) !CT {
    return cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = values, .shape = shape } }, .{});
}

pub fn parameterState(a: A, cb: *const CB, data: []const f32, shape: []const i32) !Param {
    const value = try upload(cb, data, shape);
    errdefer cb.free(value);
    const zeros = try a.alloc(f32, data.len);
    defer a.free(zeros);
    @memset(zeros, 0);
    const m = try upload(cb, zeros, shape);
    errdefer cb.free(m);
    return .{ .value = value, .m = m, .v = try upload(cb, zeros, shape), .count = data.len };
}

pub const ReductionDevice = @import("../ops/resident_program_ops.zig").CudaReduction.Device;

pub fn prepare(cb: *const CB) !ReductionDevice {
    if (cb.kind() != .cuda or cb.vtable.wraps) return error.CudaRequired;
    const gpu: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    try gpu.enableResidentTrainingBlas();
    try gpu.enableResidentTrainingMath();
    return gpu.training_math.?.reductionDevice();
}

/// The objective supplies one cotangent after seeing the predictions. Only
/// the explicitly bound trainable leaves get optimizer slots.
pub fn compile(a: A, graph: *ml.Graph, output: ml.NodeId, wrt: []const ml.NodeId, reduction: ?ReductionDevice) !seeded.Session {
    var builder = ml.Builder.init(graph);
    const seed = try builder.parameter("__output_gradient", graph.node(output).output_shape);
    return seeded.Session.init(a, graph, &.{.{ .output = output, .cotangent = seed }}, wrt, .{
        .execution = if (reduction == null) .native else .resident_cuda,
        .gradient = .{ .require_all_gradients = true },
        .resident = .{ .program = .{ .instruction = .{ .cuda_reduction = reduction, .cuda_row_warp_order = .descending } } },
    });
}

pub fn differentiate(tape: *seeded.Tape, labels: []const u8, wrt: []const ml.NodeId, g: Gradient) !seeded.BackwardResult {
    var decisions: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(labels, &decisions, .{});
    try tape.sealDecisions(decisions);
    var back = try tape.backward(tape.identity, decisions, g.loss, &.{g.dy}, null);
    errdefer back.deinit(tape.cb);
    if (!std.mem.eql(ml.NodeId, back.parameter_ids, wrt)) return error.InvalidGradientOrder;
    return back;
}

pub fn backward(tape: *seeded.Tape, labels: []const u8, wrt: []const ml.NodeId, params: []const Param, step: *u32, g: Gradient, lr: f32) !f32 {
    const cb = tape.cb;
    const session = tape.session;
    var back = try differentiate(tape, labels, wrt, g);
    defer back.deinit(cb);
    const norm = try updateParams(cb, params, back.gradients.outputs, step, g.scale, lr);
    try session.advanceParameterEpoch();
    return norm;
}

pub const Param = struct {
    value: CT,
    m: CT,
    v: CT,
    count: usize,

    pub fn init(a: A, cb: *const CB, name: []const u8, count: usize, shape: []const i32) !Param {
        const frozen = try cb.getWeight(name);
        defer cb.free(frozen);
        const param = try zeroParam(a, cb, count, shape);
        errdefer param.deinit(cb);
        try cb.trainingAccumulateF32(param.value, frozen, count, 1, true);
        return param;
    }

    pub fn deinit(self: Param, cb: *const CB) void {
        cb.free(self.value);
        cb.free(self.m);
        cb.free(self.v);
    }

    fn adam(self: Param, grad: CT, step: u32, opts: ops.TrainingAdamWBatchOptions) ops.TrainingAdamWBatchInput {
        const t: f32 = @floatFromInt(step);
        return .{ .weight = self.value, .m = self.m, .v = self.v, .grad = grad, .elem_count = self.count, .adam_step = step, .bias_correction1 = 1 - std.math.pow(f32, opts.beta1, t), .bias_correction2 = 1 - std.math.pow(f32, opts.beta2, t) };
    }
};

pub const Projection = struct {
    weight: Param,
    bias: Param,
    cb: *const CB,
    step: u32 = 0,

    readout: Readout,

    pub fn init(a: A, cb: *const CB) !Projection {
        const readout = try Readout.init(a, cb, .projection, p.input, p.output);
        const w = try Param.init(a, cb, p.weight_name, p.weights, &.{ p.output, p.input });
        errdefer w.deinit(cb);
        return .{ .cb = cb, .weight = w, .readout = readout, .bias = try Param.init(a, cb, p.bias_name, p.output, &.{p.output}) };
    }

    pub fn deinit(self: *Projection) void {
        self.readout.deinit();
        self.weight.deinit(self.cb);
        self.bias.deinit(self.cb);
    }

    pub fn warmStart(self: Projection, a: A, adapter: p.Adapter) !void {
        for ([_]Param{ self.weight, self.bias }, [_][]const u8{ p.weight_name, p.bias_name }) |param, name| {
            const data = try a.alloc(f32, param.count);
            defer a.free(data);
            try adapter.apply(name, data);
            const tensor = try self.cb.fromFloat32Shape(data, &.{@intCast(data.len)});
            defer self.cb.free(tensor);
            try self.cb.trainingAccumulateF32(param.value, tensor, param.count, 1, true);
        }
    }

    pub fn forward(self: *Projection, x: CT, rows: []const f32) !seeded.Tape {
        return self.readout.forward(p.slots, x, self.weight.value, self.bias.value, null, rows, self.step);
    }

    pub fn update(self: *Projection, tape: *seeded.Tape, line: []const u8, g: Gradient, lr: f32) !f32 {
        return self.readout.update(tape, line, &.{ self.weight, self.bias }, &self.step, g, lr);
    }

    pub fn encode(self: Projection, a: A, base: [64]u8) ![]u8 {
        const w = try self.cb.toFloat32(self.weight.value, a);
        defer a.free(w);
        const b = try self.cb.toFloat32(self.bias.value, a);
        defer a.free(b);
        return p.encode(a, base, w, b);
    }
};

// Split Q/K/V weights and biases turn 37 released tensors into 49.
pub const tensor_count = 49;

pub fn updateParams(cb: *const CB, params: []const Param, gradients: []const CT, step: *u32, scale: f32, lr: f32) !f32 {
    if (params.len != gradients.len or params.len > tensor_count) return error.InvalidGradientCount;
    var counts: [tensor_count]usize = undefined;
    var weights: [tensor_count]CT = undefined;
    var m: [tensor_count]CT = undefined;
    var v: [tensor_count]CT = undefined;
    var corrections1: [tensor_count]f32 = undefined;
    var corrections2: [tensor_count]f32 = undefined;
    var steps: [tensor_count]u32 = undefined;
    const n = params.len;
    for (params, 0..) |param, i| counts[i] = param.count;
    const norm = scale * @sqrt(try cb.trainingSumSquaresManyF32(&.{ .tensors = gradients, .elem_counts = counts[0..n] }));
    if (!std.math.isFinite(norm)) return error.NonfiniteGradient;
    const opts = ops.TrainingAdamWBatchOptions{ .lr = lr, .beta1 = 0.9, .beta2 = 0.999, .eps = 1e-8, .weight_decay = 0, .grad_scale = scale / @max(1, norm) };
    const next = try std.math.add(u32, step.*, 1);
    for (params, gradients, 0..) |param, grad, i| {
        const update = param.adam(grad, next, opts);
        weights[i] = update.weight;
        m[i] = update.m;
        v[i] = update.v;
        corrections1[i] = update.bias_correction1;
        corrections2[i] = update.bias_correction2;
        steps[i] = update.adam_step;
    }
    try cb.trainingAdamWManyF32(&.{
        .weights = weights[0..n],
        .grads = gradients,
        .m = m[0..n],
        .v = v[0..n],
        .elem_counts = counts[0..n],
        .bias_correction1 = corrections1[0..n],
        .bias_correction2 = corrections2[0..n],
        .adam_steps = steps[0..n],
        .options = opts,
    });
    step.* = next;
    return norm;
}

pub const Gradient = struct { loss: f32, dy: CT, scale: f32 };

pub fn evidenceRows(a: A, rows: []const f32, gold: []const usize) ![]f32 {
    if (rows.len < p.input * 2 or rows.len > p.input * 4097 or rows.len % p.input != 0) return error.InvalidTrainingVectors;
    if (gold.len == 0 or gold.len >= rows.len / p.input - 1) return error.InvalidEvidence;
    const docs = try a.alloc(f32, gold.len * p.input);
    errdefer a.free(docs);
    var seen: std.StaticBitSet(4096) = .empty;
    for (gold, 0..) |index, i| {
        if (index >= rows.len / p.input - 1 or seen.isSet(index)) return error.InvalidEvidence;
        seen.set(index);
        @memcpy(docs[i * p.input ..][0..p.input], rows[(index + 1) * p.input ..][0..p.input]);
    }
    return docs;
}

/// Regress onto the same frozen reader's memory for just the labeled passages.
pub fn distill(a: A, cache: *@import("../plan/root.zig").Cache, cb: *const CB, variant: Reader, rows: []const f32, gold: []const usize, prediction: CT) !Gradient {
    const docs = try evidenceRows(a, rows, gold);
    defer a.free(docs);
    const tensor = try variant.readTensor(cache, cb, a, docs, rows[0..p.input]);
    defer cb.free(tensor);
    const dy = try cb.primSubtract(prediction, tensor);
    errdefer cb.free(dy);
    const n = p.slots * p.output;
    const sum = try cb.trainingSumSquaresManyF32(&.{ .tensors = &.{dy}, .elem_counts = &.{n} });
    return .{ .loss = sum / n, .dy = dy, .scale = @as(f32, 2) / n };
}

test "Gemmarilla projection CUDA backward and Adam match sparse analytic update" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var gpu = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a);
    defer gpu.deinit();
    const cb = gpu.computeBackend();
    const w = try zeroParam(a, &cb, p.weights, &.{ p.output, p.input });
    defer w.deinit(&cb);
    const b = try zeroParam(a, &cb, p.output, &.{p.output});
    defer b.deinit(&cb);
    var model = Projection{ .cb = &cb, .weight = w, .bias = b, .readout = try Readout.init(a, &cb, .projection, p.input, p.output) };
    defer model.readout.deinit();
    const rows = try a.alloc(f32, p.slots * p.input);
    defer a.free(rows);
    @memset(rows, 0);
    rows[2] = 2;
    rows[p.input + 3] = 3;
    const grads = try a.alloc(f32, p.slots * p.output);
    defer a.free(grads);
    @memset(grads, 0);
    grads[7] = 1;
    grads[p.output + 7] = -2;
    const x = try cb.fromFloat32Shape(rows, &.{ p.slots, p.input });
    defer cb.free(x);
    const dy = try cb.fromFloat32Shape(grads, &.{ p.slots, p.output });
    defer cb.free(dy);
    var tape = try model.forward(x, rows);
    defer tape.deinit();
    const norm = try model.update(&tape, "sparse", .{ .loss = 1, .dy = dy, .scale = 0.125 }, 0.001);
    try std.testing.expectApproxEqAbs(@sqrt(@as(f32, 41)) / 8, norm, 1e-5);
    const updated = try cb.toFloat32(w.value, a);
    defer a.free(updated);
    try std.testing.expectApproxEqAbs(-0.001, updated[7 * p.input + 2], 1e-6);
    try std.testing.expectApproxEqAbs(0.001, updated[7 * p.input + 3], 1e-6);
    try std.testing.expectEqual(0, updated[7 * p.input + 4]);
    const biases = try cb.toFloat32(b.value, a);
    defer a.free(biases);
    try std.testing.expectApproxEqAbs(0.001, biases[7], 1e-6);
}

pub fn residentZeros(a: A, cb: *const CB, count: usize, shape: []const i32) !CT {
    const data = try a.alloc(f32, count);
    defer a.free(data);
    @memset(data, 0);
    return upload(cb, data, shape);
}

pub fn zeroParam(a: A, cb: *const CB, count: usize, shape: []const i32) !Param {
    const data = try a.alloc(f32, count);
    defer a.free(data);
    @memset(data, 0);
    return parameterState(a, cb, data, shape);
}
