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

//! Differentiate the same reader used for serving. A session is specialized
//! to the document count. Keep only the last one to bound device memory.
const std = @import("std");
const ml = @import("ml").graph;
const ops = @import("../ops/ops.zig");
const tracing = @import("../graph/tracing_compute.zig");
const seeded = @import("../graph/seeded_training.zig");
const Input = @import("../graph/interpreter.zig").RuntimeInput;
const reader = @import("../pipelines/memorilla.zig");
const module = @import("../pipelines/gemmarilla.zig");
const train = @import("gemmarilla.zig");
const p = @import("../models/gemmarilla_projection.zig");
const checkpoint = @import("../models/gemmarilla_checkpoint.zig");
const count = train.tensor_count;
const A = std.mem.Allocator;
const CB = ops.ComputeBackend;
const CT = ops.CT;
const ReductionDevice = @import("../ops/resident_program_ops.zig").CudaReduction.Device;
const Tracer = tracing.TracingCompute;
const question = ml.Shape.init(.f32, &.{ 1, p.input });

const Forward = struct {
    a: A,
    variant: module.Reader,
    n: usize,

    fn documents(self: Forward) ml.Shape {
        return ml.Shape.init(.f32, &.{ @intCast(self.n), p.input });
    }

    pub fn forward(self: Forward, cb: *const CB) !CT {
        const q = try Tracer.namedRuntimeInput(cb, "__question", question);
        defer cb.free(q);
        const docs = try Tracer.namedRuntimeInput(cb, "__documents", self.documents());
        defer cb.free(docs);
        const mask = try self.a.alloc(bool, self.n);
        defer self.a.free(mask);
        @memset(mask, false);
        return reader.forward(cb, self.a, self.variant.config(), .{ .documents = docs, .question = q, .batch = 1, .num_documents = self.n, .padding_mask = mask }, null);
    }
};

const Plan = struct {
    n: usize,
    q: ml.NodeId,
    docs: ml.NodeId,
    wrt: [count]ml.NodeId,
    session: seeded.Session,

    fn init(f: Forward, weights: *const [count]tracing.WeightShape, reduction: ReductionDevice) !Plan {
        var tc = try Tracer.initWithWeights(f.a, weights);
        defer tc.deinit();
        const q = try tc.bindRuntimeInputShape("__question", question);
        const docs = try tc.bindRuntimeInputShape("__documents", f.documents());
        const output = try tc.captureTraining(f.n, null, f, .forward);
        const graph = tc.getGraphMut();
        var wrt: [count]ml.NodeId = undefined;
        for (weights, &wrt) |weight, *id| {
            for (graph.parameters.items) |node| {
                if (std.mem.eql(u8, graph.parameterName(graph.node(node)), weight.name)) {
                    id.* = node;
                    break;
                }
            } else return error.UnusedReaderWeight;
        }
        var b = ml.Builder.init(graph);
        const seed = try b.parameter("__memory_gradient", graph.node(output).output_shape);
        const session = try seeded.Session.init(f.a, graph, &.{.{ .output = output, .cotangent = seed }}, &wrt, .{
            .execution = .resident_cuda,
            .gradient = .{ .require_all_gradients = true },
            .resident = .{ .program = .{ .instruction = .{ .cuda_reduction = reduction, .cuda_row_warp_order = .descending } } },
        });
        return .{ .q = q, .docs = docs, .wrt = wrt, .n = f.n, .session = session };
    }
};

pub fn upload(cb: *const CB, values: []const f32, shape: []const i32) !CT {
    return cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = values, .shape = shape } }, .{});
}

pub fn parameterState(a: A, cb: *const CB, data: []const f32, shape: []const i32) !train.Param {
    const value = try upload(cb, data, shape);
    errdefer cb.free(value);
    const zeros = try a.alloc(f32, data.len);
    defer a.free(zeros);
    @memset(zeros, 0);
    const m = try upload(cb, zeros, shape);
    errdefer cb.free(m);
    return .{ .value = value, .m = m, .v = try upload(cb, zeros, shape), .count = data.len };
}

pub const Full = struct {
    cotangent: CT,
    a: A,
    cb: *const CB,
    reduction: ReductionDevice,
    variant: module.Reader,
    weights: [count]tracing.WeightShape,
    params: [count]train.Param,
    plan: ?Plan = null,
    step: u32 = 0,

    pub fn init(a: A, base: *@import("../server/gemmarilla_service.zig").Weights) !Full {
        if (base.cb.kind() != .cuda or base.reader == .qwen or base.store.resident_weights.count() != count) return error.ExpectedGemmarilla;
        try base.gpu.enableResidentTrainingBlas();
        try base.gpu.enableResidentTrainingMath();
        const zeros = try a.alloc(f32, p.slots * p.output);
        defer a.free(zeros);
        @memset(zeros, 0);
        const cotangent = try upload(&base.cb, zeros, &.{ p.slots, p.output });
        errdefer base.cb.free(cotangent);
        var self = Full{ .cotangent = cotangent, .a = a, .cb = &base.cb, .variant = base.reader, .reduction = base.gpu.training_math.?.reductionDevice(), .weights = undefined, .params = undefined };
        var initialized: usize = 0;
        errdefer for (self.params[0..initialized]) |param| param.deinit(self.cb);
        var it = base.store.resident_weights.iterator();
        while (it.next()) |entry| {
            const name = entry.key_ptr.*;
            const shape = entry.value_ptr.tensor.shape;
            // The released queries have a leading singleton batch axis.
            const dims = if (std.mem.eql(u8, name, "memory_queries")) shape[1..] else shape;
            self.weights[initialized] = .{ .name = name, .shape = ml.Shape.init(.f32, dims) };
            var sizes: [3]i32 = undefined;

            for (dims, 0..) |dim, i| {
                sizes[i] = @intCast(dim);
            }
            self.params[initialized] = try parameterState(a, self.cb, entry.value_ptr.tensor.asFloat32(), sizes[0..dims.len]);
            initialized += 1;
        }
        return self;
    }

    fn parameter(self: *const Full, name: []const u8, len: usize) !train.Param {
        for (self.weights, self.params) |w, param| {
            if (std.mem.eql(u8, name, w.name) and len == param.count) return param;
        }
        return error.InvalidReaderParameter;
    }

    const Restore = struct {
        model: *Full,
        pub fn put(self: Restore, name: []const u8, _: []const i64, values: []f32) !void {
            const m = self.model;
            const param = try m.parameter(name, values.len);
            const tensor = try m.cb.fromFloat32Shape(values, &.{@intCast(values.len)});
            defer m.cb.free(tensor);
            try m.cb.trainingAccumulateF32(param.value, tensor, param.count, 1, true);
            m.a.free(values);
        }
    };

    pub fn warmStart(self: *Full, base: []const u8, bytes: []const u8) !void {
        if (try module.loadWithCheckpoint(self.a, base, bytes, Restore{ .model = self }) != self.variant) return error.ReaderDigestMismatch;
    }

    const Save = struct {
        model: *const Full,
        data: []u8,
        pub fn writeRange(self: Save, name: []const u8, start: usize, len: usize) !void {
            const m = self.model;
            const param = try m.parameter(name, @divExact(len, 4));
            const values = try m.cb.toFloat32(param.value, m.a);
            defer m.a.free(values);
            for (values) |v| if (!std.math.isFinite(v)) return error.NonfiniteReaderWeight;
            @memcpy(self.data[start..][0..len], std.mem.sliceAsBytes(values));
        }
    };

    /// Reuse the scratch copy of the pinned release as a packing buffer.
    pub fn encode(self: *const Full, base: []u8) ![]u8 {
        if (try module.load(self.a, base, Save{ .model = self, .data = base }) != self.variant) return error.ReaderDigestMismatch;
        const offset: usize = 8 + @as(usize, @intCast(std.mem.readInt(u64, base[0..8], .little)));
        return checkpoint.encode(self.a, self.variant.checkpointDigest(), base[0..offset], base[offset..]);
    }

    pub fn deinit(self: *Full) void {
        if (self.plan) |*plan| plan.session.deinit();
        self.cb.free(self.cotangent);
        for (self.params) |param| param.deinit(self.cb);
    }

    pub fn forward(self: *Full, rows: []const f32) !seeded.Tape {
        try train.validateRows(self.variant, rows);
        const n = rows.len / p.input - 1;
        if (self.plan != null and self.plan.?.n != n) {
            self.plan.?.session.deinit();
            self.plan = null;
        }
        if (self.plan == null) self.plan = try Plan.init(.{ .a = self.a, .variant = self.variant, .n = n }, &self.weights, self.reduction);
        const plan = &self.plan.?;
        const q = try upload(self.cb, rows[0..p.input], &.{ 1, p.input });
        defer self.cb.free(q);
        const docs = try upload(self.cb, rows[p.input..], &.{ @intCast(n), p.input });
        defer self.cb.free(docs);
        var inputs: [count + 2]Input = undefined;
        inputs[count] = .{ .node_id = plan.q, .value = q };
        inputs[count + 1] = .{ .node_id = plan.docs, .value = docs };
        for (self.params, plan.wrt, 0..) |param, id, i| inputs[i] = .{ .node_id = id, .value = param.value };
        var binding: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(rows), &binding, .{});
        return plan.session.forward(self.cb, &inputs, .{ .binding = binding, .optimizer_step = self.step, .microbatch = self.step }, null);
    }

    pub fn update(self: *Full, tape: *seeded.Tape, line: []const u8, g: train.Gradient, lr: f32) !f32 {
        var decisions: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(line, &decisions, .{});
        try tape.sealDecisions(decisions);
        // Losses return ordinary device tensors. Bind a private resident
        // seed and apply the loss reduction once before reverse mode.
        try self.cb.trainingAccumulateF32(self.cotangent, g.dy, p.slots * p.output, g.scale, true);
        var back = try tape.backward(tape.identity, decisions, g.loss, &.{self.cotangent}, null);
        defer back.deinit(self.cb);
        const plan = &self.plan.?;
        if (!std.mem.eql(ml.NodeId, back.parameter_ids, &plan.wrt)) return error.InvalidGradientOrder;
        const norm = try train.updateParams(self.cb, &self.params, back.gradients.outputs, &self.step, 1, lr);
        try plan.session.advanceParameterEpoch();
        return norm;
    }
};

test "Gemmarilla full CUDA reverse pass updates early and late weights and reloads for serving" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const path = @import("antfly_platform").env.getenv("ANTFLY_TEST_GEMMARILLA_READER") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Weights = @import("../server/gemmarilla_service.zig").Weights;
    const base = try Weights.create(io, path, true);
    defer base.destroy();
    const cb = &base.cb;
    var m = try Full.init(a, base);
    defer m.deinit();
    var rows: [3 * p.input]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(71);
    for (&rows) |*v| v.* = (prng.random().float(f32) - 0.5) * 0.125;
    const frozen = try base.reader.read(&base.plan_cache, cb, a, rows[p.input..], rows[0..p.input]);
    defer a.free(frozen);
    var tape = try m.forward(&rows);
    defer tape.deinit();
    const prediction = try tape.logits(0);
    const captured = try cb.toFloat32(prediction, a);
    defer a.free(captured);
    for (frozen, captured) |x, y| try std.testing.expectApproxEqAbs(x, y, 0.001);
    const g = try train.distill(a, &base.plan_cache, cb, base.reader, &rows, &.{1}, prediction);
    defer cb.free(g.dy);
    const norm = try m.update(&tape, "second", g, 1e-5);
    try std.testing.expect(norm > 0);
    for ([_][]const u8{ "memory_queries", "cross_attn_layers.0.v_proj.weight", "ffn_layers.1.3.weight", p.weight_name }) |name| {
        const original = try cb.getWeight(name);
        defer cb.free(original);
        const before = try cb.toFloat32(original, a);
        defer a.free(before);
        const after = try cb.toFloat32((try m.parameter(name, before.len)).value, a);
        defer a.free(after);
        try std.testing.expect(!std.mem.eql(f32, before, after));
    }
    const template = try @import("../util/c_file.zig").readFileMax(a, path, checkpoint.max_size);
    defer a.free(template);
    const bytes = try m.encode(template);
    defer a.free(bytes);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "tuned.safetensors", .data = bytes });
    const saved = try tmp.dir.realPathFileAlloc(io, "tuned.safetensors", a);
    defer a.free(saved);
    const served = try Weights.createWithAdapter(io, path, true, null, saved);
    defer served.destroy();
    const reloaded = try served.reader.read(&served.plan_cache, &served.cb, a, rows[p.input..], rows[0..p.input]);
    defer a.free(reloaded);
    var second = try m.forward(&rows);
    defer second.deinit();
    const trained = try cb.toFloat32(try second.logits(0), a);
    defer a.free(trained);
    for (reloaded, trained) |x, y| try std.testing.expectApproxEqAbs(x, y, 0.001);
    const next = try train.distill(a, &base.plan_cache, cb, base.reader, &rows, &.{1}, try second.logits(0));
    defer cb.free(next.dy);
    try std.testing.expect(next.loss < g.loss);
}
