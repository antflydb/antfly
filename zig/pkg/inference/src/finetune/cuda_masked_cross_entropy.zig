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

//! Fixed-order mini-batches for a frozen feature matrix and a trainable
//! classifier. Keep bounded inputs and targets resident across epochs. Larger
//! datasets stream one batch at a time through the same loss and VJP buffers.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const cuda = @import("../ops/cuda/cuda_compute.zig");
const resident = @import("../ops/cuda/resident_structured.zig");
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const Module = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;
const Hash = std.crypto.hash.sha2.Sha256;
const A = std.mem.Allocator;
const Frame = @import("../ops/cuda/bidirectional_delta_training.zig").Frame;
const regions = @import("ml").graph.training.regions;

pub const Label = struct {
    options: usize,
    target: usize,
    /// Empty for hard supervision. Otherwise in classifier column order.
    distribution: []const f64 = &.{},

    pub fn validate(self: Label, width: usize) !void {
        if (self.options < 2 or self.options > width or self.target >= self.options) return error.InvalidDeciderObjective;
        if (self.distribution.len == 0) return;
        if (self.distribution.len != self.options) return error.InvalidTeacherDistribution;
        var mass: f64 = 0;
        for (self.distribution) |p| {
            if (!std.math.isFinite(p) or p < 0 or p > 1) return error.InvalidTeacherDistribution;
            mass += p;
        }
        if (@abs(mass - 1) > 1e-10) return error.InvalidTeacherDistribution;
    }

    fn pack(self: Label, row: []f64) !void {
        try self.validate(row.len);
        @memset(row[self.options..], -1);
        if (self.distribution.len != 0) {
            @memcpy(row[0..self.options], self.distribution);
        } else {
            @memset(row[0..self.options], 0);
            row[self.target] = 1;
        }
    }
};

const Identity = struct { features: [32]u8, targets: [32]u8 };

/// Frozen classifier over resident features. The same readout plan serves
/// sparse vocabulary and masked dense labels. Only metrics cross the stream
/// boundary, except when the caller explicitly requests a logit capture.
pub const Frozen = struct {
    compute: *cuda.CudaCompute,
    cb: *const ops.ComputeBackend,
    weights: ops.CT,
    width: usize,
    hidden: usize,
    temperature: f64,
    plans: [2]regions.Program(regions.Readout),
    module: Module = .{},

    pub fn init(a: A, cb: *const ops.ComputeBackend, weights: []const f32, hidden: usize, temperature: f64) !Frozen {
        if (!cb.isDirect(.cuda)) return error.ExpectedCudaBackend;
        if (hidden == 0 or weights.len % hidden != 0 or weights.len / hidden < 2 or weights.len > std.math.maxInt(i32) or !std.math.isFinite(temperature) or temperature <= 0) return error.InvalidShape;
        const width = weights.len / hidden;
        const plans = [2]regions.Program(regions.Readout){ try regions.frozenReadoutPlan(a, false), try regions.frozenReadout(a) };
        return .{ .compute = @ptrCast(@alignCast(cb.ptr)), .cb = cb, .width = width, .hidden = hidden, .temperature = temperature, .plans = plans, .weights = try cb.fromFloat32Shape(weights, &.{ @intCast(width), @intCast(hidden) }) };
    }

    pub fn deinit(self: *Frozen) void {
        self.module.deinit(&self.compute.ctx);
        self.cb.free(self.weights);
    }

    pub const Result = struct {
        losses: []const f64,
        predictions: []const f64,
        /// Borrowed from the caller's device frame.
        dx: ?ops.CT,
        pub fn deinit(self: Result, a: A) void {
            a.free(self.losses.ptr[0 .. self.losses.len * 2]);
        }
    };

    pub fn apply(self: *Frozen, a: A, frame: *Frame, x: ops.CT, labels: []const Label, denominator: usize, capture: ?[]f32) !Result {
        const rows = labels.len;
        const backward = denominator != 0;
        if (frame.d.compute != self.compute or rows == 0 or rows > std.math.maxInt(i32) or denominator > std.math.maxInt(u32)) return error.InvalidShape;
        if (backward and denominator < rows) return error.InvalidShape;
        if (capture) |out| if (out.len != rows * self.width) return error.InvalidShape;
        var width: usize = 0;
        for (labels) |label| {
            try label.validate(self.width);
            width = @max(width, label.options);
        }
        const dense = try a.alloc(f64, rows * width);
        defer a.free(dense);
        for (labels, 0..) |label, i| try label.pack(dense[i * width ..][0..width]);
        const report = try a.alloc(f64, rows * 2);
        errdefer a.free(report);
        const c = self.compute;
        var targets = try cuda.allocDeviceBuffer(c, dense.len * 8);
        defer cuda.releaseDeviceBuffer(c, &targets);
        var metrics = try cuda.allocDeviceBuffer(c, report.len * 8);
        defer cuda.releaseDeviceBuffer(c, &metrics);
        try cuda.copyFromHostTracked(c, targets, std.mem.sliceAsBytes(dense));
        const w = try frame.own(try self.cb.sliceRows2D(a, self.weights, 0, width, self.hidden));
        var logits: ops.CT = undefined;
        var seed: ops.CT = undefined;
        var dx: ?ops.CT = null;
        for (self.plans[@intFromBool(backward)].steps()) |step| switch (step.op) {
            .frozen_projection => logits = try frame.publish(try frame.dot(x, w, rows, self.hidden, width, false, true)),
            // The masked loss overwrites every lane, including padding.
            .zeros_like => seed = try frame.alloc(rows, width),
            .vocabulary_loss_vjp => try self.module.maskedBatch(&c.ctx, cuda.tensorFromCt(seed).buffer, metrics, cuda.tensorFromCt(logits).buffer, targets, @intCast(rows), @intCast(width), self.temperature, @intCast(if (backward) denominator else rows)),
            .frozen_projection_vjp => dx = try frame.publish(try frame.dot(try frame.publish(seed), w, rows, width, self.hidden, false, false)),
            else => return error.InvalidTrainingGraph,
        };
        if (capture) |out| {
            const scores = try self.cb.toFloat32(logits, a);
            defer a.free(scores);
            for (labels, 0..) |label, i| @memcpy(out[i * self.width ..][0..label.options], scores[i * width ..][0..label.options]);
        }
        try cuda.copyToHostTrackedAndSync(c, metrics, std.mem.sliceAsBytes(report));
        for (report[0..rows], report[rows..], labels) |loss, best, label| {
            if (!std.math.isFinite(loss) or !(best >= 0 and best < @as(f64, @floatFromInt(label.options)))) return error.NonFiniteTrainingUpdate;
        }
        return .{ .losses = report[0..rows], .predictions = report[rows..], .dx = dx };
    }
};

pub const Batch = struct {
    x: ops.CT,
    dy: ops.CT,
    targets: Buffer,
    identity: Identity,
    rows: usize,

    pub fn deinit(self: Batch, cb: *const ops.ComputeBackend) void {
        cb.free(self.dy);
        cb.free(self.x);
    }
};

pub const Batches = struct {
    pub const cache_limit = 64 << 20;
    a: A,
    cb: *const ops.ComputeBackend,
    compute: *cuda.CudaCompute,
    features: []const f32,
    labels: []const Label,
    hidden: usize,
    width: usize,
    batch_size: usize,
    temperature: f64,
    input: ops.CT,
    gradient: ops.CT,
    targets: Buffer,
    losses: Buffer,
    host_losses: []f64,
    dense: []f64,
    identities: []Identity,
    module: Module = .{},

    pub fn init(a: A, cb: *const ops.ComputeBackend, features: []const f32, labels: []const Label, width: usize, batch_size: usize, temperature: f64, budget: usize) !Batches {
        if (cb.kind() != .cuda) return error.ExpectedCudaBackend;
        if (labels.len == 0 or features.len == 0 or features.len % labels.len != 0 or width < 2 or batch_size == 0 or !std.math.isFinite(temperature) or temperature <= 0) return error.InvalidShape;
        const hidden = features.len / labels.len;
        const rows = @min(batch_size, labels.len);
        if (@max(rows, hidden, width) > std.math.maxInt(i32)) return error.InvalidShape;
        const cached = labels.len <= @min(std.math.maxInt(i32), budget / (hidden * 4 + width * 8));
        const capacity = if (cached) labels.len else rows;
        const compute: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
        const input = try resident.matrixF32(compute, capacity, hidden);
        errdefer cb.free(input);
        const gradient = try resident.matrixF32(compute, rows, width);
        errdefer cb.free(gradient);
        const target_bytes = try std.math.mul(usize, capacity * width, 8);
        var targets = try cuda.allocDeviceBuffer(compute, target_bytes);
        errdefer cuda.releaseDeviceBuffer(compute, &targets);
        var losses = try cuda.allocDeviceBuffer(compute, rows * 8);
        errdefer cuda.releaseDeviceBuffer(compute, &losses);
        const host_losses = try a.alloc(f64, rows);
        errdefer a.free(host_losses);
        const dense = try a.alloc(f64, capacity * width);
        errdefer a.free(dense);
        const identities = try a.alloc(Identity, if (cached) std.math.divCeil(usize, labels.len, rows) catch unreachable else 0);
        errdefer a.free(identities);
        var self = Batches{ .a = a, .cb = cb, .compute = compute, .features = features, .labels = labels, .hidden = hidden, .width = width, .batch_size = rows, .temperature = temperature, .input = input, .gradient = gradient, .targets = targets, .losses = losses, .host_losses = host_losses, .dense = dense, .identities = identities };
        if (cached) {
            for (identities, 0..) |*id, i| {
                const start = i * rows;
                id.* = try self.prepare(start, @min(rows, labels.len - start), start);
            }
            try self.upload(0, capacity);
        }
        return self;
    }

    pub fn deinit(self: *Batches) void {
        self.module.deinit(&self.compute.ctx);
        self.a.free(self.identities);
        self.a.free(self.dense);
        self.a.free(self.host_losses);
        cuda.releaseDeviceBuffer(self.compute, &self.losses);
        cuda.releaseDeviceBuffer(self.compute, &self.targets);
        self.cb.free(self.gradient);
        self.cb.free(self.input);
    }

    fn prepare(self: *Batches, start: usize, rows: usize, offset: usize) !Identity {
        const dense = self.dense[offset * self.width ..][0 .. rows * self.width];
        for (self.labels[start..][0..rows], 0..) |label, i| try label.pack(dense[i * self.width ..][0..self.width]);
        // Bind the tape to the immutable supervision, including the padding
        // mask and temperature. No gradient download is needed to seal it.
        var id: Identity = undefined;
        Hash.hash(std.mem.sliceAsBytes(self.features[start * self.hidden ..][0 .. rows * self.hidden]), &id.features, .{});
        var hash = Hash.init(.{});
        hash.update(std.mem.asBytes(&self.temperature));
        hash.update(std.mem.sliceAsBytes(dense));
        id.targets = hash.finalResult();
        return id;
    }

    fn upload(self: *Batches, start: usize, rows: usize) !void {
        try cuda.copyFromHostTracked(self.compute, cuda.tensorFromCt(self.input).buffer, std.mem.sliceAsBytes(self.features[start * self.hidden ..][0 .. rows * self.hidden]));
        try cuda.copyFromHostTracked(self.compute, self.targets, std.mem.sliceAsBytes(self.dense[0 .. rows * self.width]));
    }

    /// The caller finishes backward before asking for the next batch.
    pub fn get(self: *Batches, start: usize) !Batch {
        if (start >= self.labels.len or start % self.batch_size != 0) return error.InvalidShape;
        const rows = @min(self.batch_size, self.labels.len - start);
        const cached = self.identities.len != 0;
        const offset = if (cached) start else 0;
        const identity = if (cached) self.identities[start / self.batch_size] else try self.prepare(start, rows, 0);
        if (!cached) try self.upload(start, rows);
        const x = try resident.matrixRowsF32(self.compute, self.input, offset, rows);
        errdefer self.cb.free(x);
        const targets = try self.targets.borrowRange(offset * self.width * 8, rows * self.width * 8);
        const dy = try resident.matrixRowsF32(self.compute, self.gradient, 0, rows);
        return .{ .x = x, .dy = dy, .targets = targets, .rows = rows, .identity = identity };
    }

    pub fn lossAndVjp(self: *Batches, batch: Batch, logits: ops.CT) !f64 {
        const scores = cuda.tensorFromCt(logits);
        try cuda.ensureF32(scores);
        if (scores.elem_count != batch.rows * self.width) return error.InvalidShape;
        try self.module.maskedDenseVjp(&self.compute.ctx, cuda.tensorFromCt(batch.dy).buffer, self.losses, scores.buffer, batch.targets, @intCast(batch.rows), @intCast(self.width), self.temperature);
        const values = self.host_losses[0..batch.rows];
        try cuda.copyToHostTrackedAndSync(self.compute, self.losses, std.mem.sliceAsBytes(values));
        var sum: f64 = 0;
        for (values) |v| sum += v;
        if (!std.math.isFinite(sum)) return error.NonFiniteTrainingUpdate;
        return sum / @as(f64, @floatFromInt(batch.rows));
    }
};
