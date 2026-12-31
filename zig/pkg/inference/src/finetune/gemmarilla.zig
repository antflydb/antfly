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

pub const Param = struct {
    value: CT,
    m: CT,
    v: CT,
    count: usize,

    pub fn init(cb: *const CB, name: []const u8, count: usize, shape: []const i32) !Param {
        const frozen = try cb.getWeight(name);
        defer cb.free(frozen);
        const param = try zeroParam(cb, count, shape);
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

    pub fn init(cb: *const CB) !Projection {
        if (cb.kind() != .cuda) return error.CudaRequired;
        const w = try Param.init(cb, p.weight_name, p.weights, &.{ p.output, p.input });
        errdefer w.deinit(cb);
        return .{ .cb = cb, .weight = w, .bias = try Param.init(cb, p.bias_name, p.output, &.{p.output}) };
    }

    pub fn deinit(self: Projection) void {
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

    pub fn project(self: Projection, x: CT) !CT {
        return self.cb.linear(x, self.weight.value, self.bias.value, p.slots, p.input, p.output);
    }

    pub fn update(self: *Projection, x: CT, dy: CT, scale: f32, lr: f32) !f32 {
        const cb = self.cb;
        // Y = X W^T + b. Sum over slots for both gradients.
        const dw = try cb.primDotGeneral(dy, x, &.{ p.slots, p.output }, &.{ p.slots, p.input }, &.{0}, &.{0}, &.{}, &.{});
        defer cb.free(dw);
        const db = try cb.primReduceSum(dy, &.{0}, &.{ p.slots, p.output });
        defer cb.free(db);
        return updateParams(cb, &.{ self.weight, self.bias }, &.{ dw, db }, &self.step, scale, lr);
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
    var squares: [tensor_count]ops.TrainingSumSquaresInput = undefined;
    var updates: [tensor_count]ops.TrainingAdamWBatchInput = undefined;
    for (params, gradients, 0..) |param, grad, i| squares[i] = .{ .tensor = grad, .elem_count = param.count };
    const norm = scale * @sqrt(try cb.trainingSumSquaresManyF32(squares[0..params.len]));
    if (!std.math.isFinite(norm)) return error.NonfiniteGradient;
    const opts = ops.TrainingAdamWBatchOptions{ .lr = lr, .beta1 = 0.9, .beta2 = 0.999, .eps = 1e-8, .weight_decay = 0, .grad_scale = scale / @max(1, norm) };
    const next = try std.math.add(u32, step.*, 1);
    for (params, gradients, 0..) |param, grad, i| updates[i] = param.adam(grad, next, opts);
    try cb.trainingAdamWManyF32(updates[0..params.len], opts);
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
    const sum = try cb.trainingSumSquaresManyF32(&.{.{ .tensor = dy, .elem_count = n }});
    return .{ .loss = sum / n, .dy = dy, .scale = @as(f32, 2) / n };
}

test "Gemmarilla projection CUDA backward and Adam match sparse analytic update" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var gpu = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a);
    defer gpu.deinit();
    const cb = gpu.computeBackend();
    const w = try zeroParam(&cb, p.weights, &.{ p.output, p.input });
    defer w.deinit(&cb);
    const b = try zeroParam(&cb, p.output, &.{p.output});
    defer b.deinit(&cb);
    var model = Projection{ .cb = &cb, .weight = w, .bias = b };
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
    const norm = try model.update(x, dy, 0.125, 0.001);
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

pub fn zeroParam(cb: *const CB, count: usize, shape: []const i32) !Param {
    const value = try cb.trainingZeroF32(count, shape);
    errdefer cb.free(value);
    const m = try cb.trainingZeroF32(count, shape);
    errdefer cb.free(m);
    return .{ .value = value, .m = m, .v = try cb.trainingZeroF32(count, shape), .count = count };
}
