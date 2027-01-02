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

//! Shape and binding adapter for the frozen-feature objectives. The plan
//! recorder and seeded session own the graph, differentiation and execution.
const std = @import("std");
const ml = @import("ml").graph;
const ops = @import("../ops/ops.zig");
const Tracer = @import("../graph/tracing_compute.zig").TracingCompute;
const seeded = @import("../graph/seeded_training.zig");
const Input = @import("../graph/interpreter.zig").RuntimeInput;
const scorer = @import("../pipelines/gemmarilla_reranker.zig");
const train = @import("gemmarilla.zig");
const A = std.mem.Allocator;
const CB = ops.ComputeBackend;
const CT = ops.CT;
const Kind = enum { projection, boundary, scorer };

const Forward = struct {
    kind: Kind,
    rows: usize,
    width: usize,
    channels: usize,

    fn shapes(f: Forward) [4]ml.Shape {
        return .{
            ml.Shape.init(.f32, &.{ @intCast(f.rows), @intCast(f.width) }),
            ml.Shape.init(.f32, &.{ @intCast(f.channels), @intCast(f.width) }),
            ml.Shape.init(.f32, &.{@intCast(f.channels)}),
            ml.Shape.init(.f32, &.{ 1, @intCast(f.channels) }),
        };
    }

    fn record(f: Forward, a: A, ids: *[4]ml.NodeId, count: usize, reduction: ?train.ReductionDevice) !seeded.Session {
        var tc = Tracer.init(a);
        defer tc.deinit();
        for ([_][]const u8{ "features", "weight", "bias", "output" }, f.shapes(), ids, 0..) |name, shape, *id, i| {
            if (i == 3 and f.kind != .scorer) break;
            id.* = try tc.bindRuntimeInputShape(name, shape);
        }
        const key = @import("../plan/root.zig").key("gemmarilla:training", &.{ @backingInt(f.kind), f.rows, f.width, f.channels });
        const output = try tc.captureTraining(key, null, f, .forward);
        return train.compile(a, tc.getGraphMut(), output, ids[1..][0..count], reduction);
    }

    pub fn forward(f: Forward, cb: *const CB) !CT {
        const dims = f.shapes();
        const x = try Tracer.namedRuntimeInput(cb, "features", dims[0]);
        defer cb.free(x);
        const w = try Tracer.namedRuntimeInput(cb, "weight", dims[1]);
        defer cb.free(w);
        const b = try Tracer.namedRuntimeInput(cb, "bias", dims[2]);
        defer cb.free(b);
        if (f.kind != .scorer) return cb.linear(x, w, b, f.rows, f.width, f.channels);
        const out = try Tracer.namedRuntimeInput(cb, "output", dims[3]);
        defer cb.free(out);
        const network = scorer.Network{ .cb = cb, .width = f.width, .input = w, .bias = b, .output = out };
        return network.logits(x, f.rows);
    }
};

const Plan = struct {
    rows: usize,
    ids: [4]ml.NodeId,
    session: seeded.Session,
    features: ?CT,
    seed: ?CT,

    fn init(model: *const Readout, rows: usize) !Plan {
        const f = Forward{ .rows = rows, .kind = model.kind, .width = model.width, .channels = model.channels };
        var ids: [4]ml.NodeId = @splat(ml.null_node);
        var session = try f.record(model.a, &ids, model.trainableCount(), model.reduction);
        errdefer session.deinit();
        // Inference tensors have a different ownership contract. Copy frozen
        // features and the external projection seed on-device into private
        // resident bindings, reused only after the previous tape is consumed.
        const features = if (f.kind == .scorer) null else try train.residentZeros(model.a, model.cb, rows * f.width, &.{ @intCast(rows), @intCast(f.width) });
        errdefer if (features) |x| model.cb.free(x);
        const seed = if (f.kind != .projection) null else try train.residentZeros(model.a, model.cb, rows * f.channels, &.{ @intCast(rows), @intCast(f.channels) });
        return .{ .session = session, .ids = ids, .rows = rows, .features = features, .seed = seed };
    }

    fn deinit(self: *Plan, cb: *const CB) void {
        self.session.deinit();
        if (self.features) |x| cb.free(x);
        if (self.seed) |dy| cb.free(dy);
    }
};

pub const Readout = struct {
    a: A,
    cb: *const CB,
    kind: Kind,
    width: usize,
    channels: usize,
    reduction: train.ReductionDevice,
    plan: ?Plan = null,

    pub fn init(a: A, cb: *const CB, kind: Kind, width: usize, channels: usize) !Readout {
        if (width == 0 or channels == 0 or (kind == .scorer and channels != scorer.units)) return error.InvalidTrainingShape;
        return .{ .a = a, .cb = cb, .kind = kind, .width = width, .channels = channels, .reduction = try train.prepare(cb) };
    }

    pub fn deinit(self: *Readout) void {
        if (self.plan) |*p| p.deinit(self.cb);
        self.plan = null;
    }

    fn trainableCount(self: *const Readout) usize {
        // A constant offset per boundary column cancels from its softmax.
        return switch (self.kind) {
            .boundary => 1,
            .projection => 2,
            .scorer => 3,
        };
    }

    pub fn forward(self: *Readout, rows: usize, x: ?CT, weight: CT, bias: CT, output: ?CT, features: []const f32, step: u32) !seeded.Tape {
        if (rows == 0 or (self.kind == .scorer) != (output != null) or (x == null) != (output != null)) return error.InvalidTrainingBinding;
        if (self.plan) |*p| {
            if (p.session.active_tape) return error.TrainingTapeStillLive;
            if (p.rows != rows) self.deinit();
        }
        if (self.plan == null) self.plan = try Plan.init(self, rows);
        const p = &self.plan.?;
        const input = p.features orelse try train.upload(self.cb, features, &.{ @intCast(rows), @intCast(self.width) });
        defer if (p.features == null) self.cb.free(input);
        if (x) |source| try self.cb.trainingAccumulateF32(input, source, rows * self.width, 1, true);
        var inputs: [4]Input = undefined;
        inputs[0] = .{ .node_id = p.ids[0], .value = input };
        inputs[1] = .{ .node_id = p.ids[1], .value = weight };
        inputs[2] = .{ .node_id = p.ids[2], .value = bias };
        if (output) |out| inputs[3] = .{ .node_id = p.ids[3], .value = out };
        var binding: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(features), &binding, .{});
        return p.session.forward(self.cb, inputs[0..@as(usize, if (output == null) 3 else 4)], .{ .binding = binding, .optimizer_step = step, .microbatch = step }, null);
    }

    pub fn update(self: *Readout, tape: *seeded.Tape, labels: []const u8, params: []const train.Param, step: *u32, g: train.Gradient, lr: f32) !f32 {
        const p = if (self.plan) |*p| p else return error.InvalidTrainingTape;
        if (tape.session != &p.session or tape.consumed or tape.identity.optimizer_step != step.* or params.len != self.trainableCount()) return error.InvalidTrainingTape;
        var grad = g;
        if (p.seed) |seed| {
            try self.cb.trainingAccumulateF32(seed, g.dy, p.rows * self.channels, 1, true);
            grad.dy = seed;
        }
        return train.backward(tape, labels, p.ids[1..][0..params.len], params, step, grad, lr);
    }
};

/// Fit the small, fixed-feature baselines on the native backend. Reuse the
/// recorded affine forward, with the objective supplying a logit cotangent.
/// Keep the standardized coefficients and regularization update in F64.
pub fn calibrate(a: A, features: []const f32, weights: []f64, intercept: ?*f64, objective: anytype, options: struct {
    steps: usize,
    rate: f64,
    regularization: f64,
    examples: usize,
}) !void {
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const rows = try std.math.divExact(usize, features.len, weights.len);
    const f = Forward{ .kind = if (intercept != null) .projection else .boundary, .rows = rows, .width = weights.len, .channels = 1 };
    var ids: [4]ml.NodeId = @splat(ml.null_node);
    const count: usize = if (intercept == null) 1 else 2;
    var session = try f.record(a, &ids, count, null);
    defer session.deinit();
    const x = try cb.fromFloat32Shape(features, &.{ @intCast(rows), @intCast(weights.len) });
    defer cb.free(x);
    var binding: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(features), &binding, .{});
    const values = try a.alloc(f32, weights.len);
    defer a.free(values);
    const n: f64 = @floatFromInt(options.examples);
    for (0..options.steps) |step| {
        for (weights, values) |w, *v| v.* = @floatCast(w);
        const w = try cb.fromFloat32Shape(values, &.{ 1, @intCast(weights.len) });
        defer cb.free(w);
        const b = try cb.fromFloat32Shape(&.{if (intercept) |v| @floatCast(v.*) else 0}, &.{1});
        defer cb.free(b);
        var tape = try session.forward(&cb, &.{
            .{ .node_id = ids[0], .value = x },
            .{ .node_id = ids[1], .value = w },
            .{ .node_id = ids[2], .value = b },
        }, .{ .binding = binding, .optimizer_step = step, .microbatch = step }, null);
        defer tape.deinit();
        const scores = try cb.toFloat32(try tape.logits(0), a);
        defer a.free(scores);
        const loss = try objective.gradient(scores);
        const dy = try cb.fromFloat32Shape(scores, &.{ @intCast(rows), 1 });
        defer cb.free(dy);
        var back = try train.differentiate(&tape, std.mem.sliceAsBytes(scores), ids[1..][0..count], .{ .dy = dy, .loss = @floatCast(loss / n), .scale = 1 });
        defer back.deinit(&cb);
        const dw = try cb.toFloat32(back.gradients.outputs[0], a);
        defer a.free(dw);
        for (weights, dw) |*v, grad| v.* -= options.rate * (grad / n + options.regularization * v.*);
        if (intercept) |v| {
            const db = try cb.toFloat32(back.gradients.outputs[1], a);
            defer a.free(db);
            v.* -= options.rate * db[0] / n;
        }
        try session.advanceParameterEpoch();
    }
}
