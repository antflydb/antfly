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

//! Differentiate the native span transformer. Contextual encoder features
//! enter as runtime inputs, so no gradient flows into EmbeddingGemma.
const std = @import("std");
const ml = @import("ml").graph;
const ops = @import("../ops/ops.zig");
const Tracer = @import("../graph/tracing_compute.zig").TracingCompute;
const seeded = @import("../graph/seeded_training.zig");
const Input = @import("../graph/interpreter.zig").RuntimeInput;
const span = @import("../pipelines/memorilla_span.zig");
const DeviceHead = @import("../pipelines/gemmarilla_span_device.zig").DeviceHead;
const train = @import("gemmarilla.zig");
const resident = @import("gemmarilla_full.zig");
const boundary = @import("gemmarilla_span.zig");
const ReductionDevice = @import("../ops/resident_program_ops.zig").CudaReduction.Device;
const A = std.mem.Allocator;
const CB = ops.ComputeBackend;
const CT = ops.CT;

// Two blocks with split Q/K/V. Biases shared by all positions in a
// boundary column cancel from the loss, so preserve out.bias verbatim.
const count = 10 + 2 * 16;
const Part = struct {
    name: []const u8,
    start: usize,
    source: []const f32,
    shape: ml.Shape,
};

const Forward = struct {
    a: A,
    rows: usize,
    head: *const span.Head,

    fn features(self: Forward) ml.Shape {
        return ml.Shape.init(.f32, &.{ @intCast(self.rows), @intCast(self.head.width) });
    }

    fn segments(self: Forward) ml.Shape {
        return ml.Shape.init(.f32, &.{ @intCast(self.rows + 1), 2 });
    }

    pub fn forward(self: Forward, cb: *const CB) !CT {
        const head = self.head;
        var device = try DeviceHead.init(self.a, cb, head);
        defer device.deinit();
        const x = try Tracer.namedRuntimeInput(cb, "__features", self.features());
        defer cb.free(x);
        const assignment = try Tracer.namedRuntimeInput(cb, "__segments", self.segments());
        defer cb.free(assignment);
        // The null row gets position zero and no document segment. Use a
        // runtime assignment so the split between documents can vary.
        const h = head.hidden;
        const table = try cb.fromFloat32Shape(head.position, &.{ @intCast(head.max_positions + 1), @intCast(h) });
        defer cb.free(table);
        const positions = try cb.sliceRows2D(self.a, table, 0, self.rows + 1, h);
        defer cb.free(positions);
        const segments_w = try cb.fromFloat32Shape(head.segment, &.{ 2, @intCast(h) });
        defer cb.free(segments_w);
        const wt = try cb.primTranspose(segments_w, &.{ 1, 0 }, &.{ 2, @intCast(h) });
        defer cb.free(wt);
        const offsets = try cb.linearNoBias(assignment, wt, self.rows + 1, 2, h);
        defer cb.free(offsets);
        const combined = try cb.add(positions, offsets);
        defer cb.free(combined);
        const states = try device.contextualize(cb, self.a, head, x, combined, self.rows);
        defer cb.free(states);
        return device.classify(cb, states, self.rows + 1, h);
    }
};

const Plan = struct {
    rows: usize,
    features: ml.NodeId,
    segments: ml.NodeId,
    wrt: [count]ml.NodeId,
    session: seeded.Session,

    fn init(f: Forward, parts: *const [count]Part, reduction: ReductionDevice) !Plan {
        var tc = Tracer.init(f.a);
        defer tc.deinit();
        var wrt: [count]ml.NodeId = undefined;
        for (parts, &wrt, 0..) |part, *id, i| {
            var buf: [32]u8 = undefined;
            const name = try std.fmt.bufPrint(&buf, "span_{d}", .{i});
            id.* = try tc.bindRuntimeInput(name, part.shape, std.mem.sliceAsBytes(part.source));
        }
        const features = try tc.bindRuntimeInputShape("__features", f.features());
        const segments = try tc.bindRuntimeInputShape("__segments", f.segments());
        const output = try tc.captureTraining(f.rows, null, f, .forward);
        const graph = tc.getGraphMut();
        var builder = ml.Builder.init(graph);
        const seed = try builder.parameter("__boundary_gradient", graph.node(output).output_shape);
        const session = try seeded.Session.init(f.a, graph, &.{.{ .output = output, .cotangent = seed }}, &wrt, .{
            .execution = .resident_cuda,
            .gradient = .{ .require_all_gradients = true },
            .resident = .{ .program = .{ .instruction = .{ .cuda_reduction = reduction, .cuda_row_warp_order = .descending } } },
        });
        return .{ .rows = f.rows, .features = features, .segments = segments, .wrt = wrt, .session = session };
    }
};

pub const Full = struct {
    a: A,
    cb: *const CB,
    head: *const span.Head,
    parts: [count]Part = undefined,
    params: [count]train.Param = undefined,
    used: usize = 0,
    reduction: ReductionDevice,
    plan: ?Plan = null,
    step: u32 = 0,

    fn add(self: *Full, name: []const u8, values: []const f32, cols: usize, start: usize) !void {
        const dims = [_]i32{ @intCast(if (cols == 0) values.len else @divExact(values.len, cols)), @intCast(cols) };
        const sizes = dims[0..@as(usize, if (cols == 0) 1 else 2)];
        const shape = if (cols == 0) ml.Shape.init(.f32, &.{dims[0]}) else ml.Shape.init(.f32, &.{ dims[0], dims[1] });
        const key = try self.a.dupe(u8, name);
        errdefer self.a.free(key);
        self.parts[self.used] = .{ .name = key, .start = start, .source = values, .shape = shape };
        self.params[self.used] = try resident.parameterState(self.a, self.cb, values, sizes);
        self.used += 1;
    }

    pub fn init(a: A, cb: *const CB, head: *const span.Head) !Full {
        if (cb.kind() != .cuda) return error.CudaRequired;
        if (head.blocks.len != 2 or head.max_documents != 2) return error.UnsupportedGemmarillaSpanProfile;
        const gpu: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        try gpu.enableResidentTrainingBlas();
        try gpu.enableResidentTrainingMath();
        var self = Full{ .a = a, .cb = cb, .head = head, .reduction = gpu.training_math.?.reductionDevice() };
        errdefer self.deinit();
        const h = head.hidden;
        try self.add("project.0.weight", head.project_w, head.width, 0);
        try self.add("project.0.bias", head.project_b, 0, 0);
        try self.add("project.1.weight", head.project_ln_w, 0, 0);
        try self.add("project.1.bias", head.project_ln_b, 0, 0);
        try self.add("segment.weight", head.segment, h, 0);
        try self.add("position.weight", head.position, h, 0);
        try self.add("null", head.null_row, h, 0);
        for (head.blocks, 0..) |b, i| {
            var buf: [96]u8 = undefined;
            for (0..3) |j| {
                try self.add(try std.fmt.bufPrint(&buf, "encoder.layers.{d}.self_attn.in_proj_weight", .{i}), b.in_w[j * h * h ..][0 .. h * h], h, j * h * h);
                try self.add(try std.fmt.bufPrint(&buf, "encoder.layers.{d}.self_attn.in_proj_bias", .{i}), b.in_b[j * h ..][0..h], 0, j * h);
            }
            const layers = [_]struct { key: []const u8, w: []const f32, bias: []const f32, cols: usize }{
                .{ .key = "self_attn.out_proj", .w = b.out_w, .bias = b.out_b, .cols = h },
                .{ .key = "linear1", .w = b.l1_w, .bias = b.l1_b, .cols = h },
                .{ .key = "linear2", .w = b.l2_w, .bias = b.l2_b, .cols = 4 * h },
                .{ .key = "norm1", .w = b.n1_w, .bias = b.n1_b, .cols = 0 },
                .{ .key = "norm2", .w = b.n2_w, .bias = b.n2_b, .cols = 0 },
            };
            for (layers) |layer| {
                try self.add(try std.fmt.bufPrint(&buf, "encoder.layers.{d}.{s}.weight", .{ i, layer.key }), layer.w, layer.cols, 0);
                try self.add(try std.fmt.bufPrint(&buf, "encoder.layers.{d}.{s}.bias", .{ i, layer.key }), layer.bias, 0, 0);
            }
        }
        try self.add("norm.weight", head.norm_w, 0, 0);
        try self.add("norm.bias", head.norm_b, 0, 0);
        try self.add("out.weight", head.out_w, h, 0);
        std.debug.assert(self.used == count);
        return self;
    }

    pub fn deinit(self: *Full) void {
        if (self.plan) |*plan| plan.session.deinit();
        for (self.parts[0..self.used], self.params[0..self.used]) |part, param| {
            self.a.free(part.name);
            param.deinit(self.cb);
        }
    }

    fn forward(self: *Full, features: []const f32, counts: []const usize) !seeded.Tape {
        if (counts.len == 0 or counts.len > 2) return error.InvalidMemorillaStates;
        var rows: usize = 0;
        for (counts) |n| {
            if (n == 0 or n > 512) return error.InvalidSpanDocumentLength;
            rows += n;
        }
        if (features.len != rows * self.head.width or rows > self.head.max_positions) return error.InvalidMemorillaStates;
        if (self.plan != null and self.plan.?.rows != rows) {
            self.plan.?.session.deinit();
            self.plan = null;
        }
        if (self.plan == null) self.plan = try Plan.init(.{ .a = self.a, .rows = rows, .head = self.head }, &self.parts, self.reduction);
        const plan = &self.plan.?;
        var assignment: [1025 * 2]f32 = @splat(0);
        var pos: usize = 1;
        for (counts, 0..) |n, i| {
            for (pos..pos + n) |r| assignment[2 * r + i] = 1;
            pos += n;
        }
        const x = try resident.upload(self.cb, features, &.{ @intCast(rows), @intCast(self.head.width) });
        defer self.cb.free(x);
        const segments = try resident.upload(self.cb, assignment[0 .. 2 * pos], &.{ @intCast(pos), 2 });
        defer self.cb.free(segments);
        var inputs: [count + 2]Input = undefined;
        inputs[count] = .{ .node_id = plan.features, .value = x };
        inputs[count + 1] = .{ .node_id = plan.segments, .value = segments };
        for (self.params, plan.wrt, 0..) |param, id, i| inputs[i] = .{ .node_id = id, .value = param.value };
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(std.mem.sliceAsBytes(counts));
        hash.update(std.mem.sliceAsBytes(features));
        return plan.session.forward(self.cb, &inputs, .{ .binding = hash.finalResult(), .optimizer_step = self.step, .microbatch = self.step }, null);
    }

    pub fn update(self: *Full, features: []const f32, counts: []const usize, target: [2]usize, lr: f32) !f64 {
        var tape = try self.forward(features, counts);
        defer tape.deinit();
        const data = try self.cb.toFloat32(try tape.logits(0), self.a);
        defer self.a.free(data);
        const rows = features.len / self.head.width + 1;
        var scores = try span.Logits.fromInterleaved(self.a, data, rows);
        defer scores.deinit();
        const grad = try self.a.alloc(f32, rows * 2);
        defer self.a.free(grad);
        const loss = try boundary.lossGradient(scores, target, grad);
        const dy = try resident.upload(self.cb, grad, &.{ @intCast(rows), 2 });
        defer self.cb.free(dy);
        var decisions: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.asBytes(&target), &decisions, .{});
        try tape.sealDecisions(decisions);
        var back = try tape.backward(tape.identity, decisions, @floatCast(loss), &.{dy}, null);
        defer back.deinit(self.cb);
        if (!std.mem.eql(ml.NodeId, back.parameter_ids, &self.plan.?.wrt)) return error.InvalidGradientOrder;
        _ = try train.updateParams(self.cb, &self.params, back.gradients.outputs, &self.step, 1, lr);
        try self.plan.?.session.advanceParameterEpoch();
        return loss;
    }

    pub fn pack(self: *Full, reader: *const @import("../models/safetensors.zig").MMapReader) !void {
        for (self.parts, self.params) |part, param| {
            var tensor = try reader.readTensor(part.name);
            defer tensor.deinit();
            const values = try self.cb.toFloat32(param.value, self.a);
            defer self.a.free(values);
            if (tensor.owns_data or values.len != part.source.len or part.start + values.len > tensor.data.len / 4) return error.InvalidSpanHeadTensor;
            for (values) |w| if (!std.math.isFinite(w)) return error.NonfiniteGradient;
            @memcpy(tensor.data[4 * part.start ..][0 .. 4 * values.len], std.mem.sliceAsBytes(values));
        }
    }
};

fn checkForward(model: *Full, expected: *const span.Head, features: []const f32, counts: []const usize) !void {
    const cb = model.cb;
    const a = model.a;
    var device = try DeviceHead.init(a, cb, expected);
    defer device.deinit();
    var cache = @import("../plan/root.zig").Cache.init(a, .{});
    defer cache.deinit();
    var served = try device.forward(&cache, a, expected, features, counts);
    defer served.deinit();
    var tape = try model.forward(features, counts);
    defer tape.deinit();
    const data = try cb.toFloat32(try tape.logits(0), a);
    defer a.free(data);
    for (served.start, served.end, 0..) |s, e, i| {
        try std.testing.expectApproxEqAbs(s, data[2 * i], 0.002);
        try std.testing.expectApproxEqAbs(e, data[2 * i + 1], 0.002);
    }
}

test "Gemmarilla full span CUDA reverse pass updates both blocks and reloads matching logits" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const root = @import("antfly_platform").env.getenv("ANTFLY_TEST_GEMMARILLA_SPAN") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    var bundle = try @import("../pipelines/gemmarilla_span.zig").Loaded.load(tmp, root, .learned);
    defer bundle.deinit();
    var gpu = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a);
    defer gpu.deinit();
    const cb = gpu.computeBackend();
    var model = try Full.init(a, &cb, &bundle.head);
    defer model.deinit();
    const features = try tmp.alloc(f32, 7 * bundle.head.width);
    var prng = std.Random.DefaultPrng.init(811);
    for (features) |*f| f.* = (prng.random().float(f32) - 0.5) * 0.15;
    const counts = [_]usize{ 3, 4 };
    try checkForward(&model, &bundle.head, features, &counts);
    try checkForward(&model, &bundle.head, features, &.{ 5, 2 });
    const loss = try model.update(features, &counts, .{ 5, 6 }, 1e-5);
    const bytes = try @import("../util/c_file.zig").readFileMax(tmp, try std.fs.path.join(tmp, &.{ root, "span-head.safetensors" }), 40 * 1024 * 1024);
    var reader = try @import("../models/safetensors.zig").MMapReader.fromBorrowedBytesLimited(a, bytes, 1024 * 1024);
    defer reader.deinit();
    try model.pack(&reader);
    var after = try span.Head.fromBytes(a, bytes, bundle.spec);
    defer after.deinit();
    try std.testing.expect(!std.mem.eql(f32, after.project_w, bundle.head.project_w));
    try std.testing.expect(!std.mem.eql(f32, after.null_row, bundle.head.null_row));
    try std.testing.expect(!std.mem.eql(f32, after.position, bundle.head.position));
    try std.testing.expectEqualSlices(f32, bundle.head.position[8 * bundle.head.hidden ..], after.position[8 * bundle.head.hidden ..]);
    try std.testing.expect(!std.mem.eql(f32, after.segment, bundle.head.segment));
    for (bundle.head.blocks, after.blocks) |before, block| {
        const size = bundle.head.hidden * bundle.head.hidden;
        for (0..3) |j| try std.testing.expect(!std.mem.eql(f32, before.in_w[j * size ..][0..size], block.in_w[j * size ..][0..size]));
        try std.testing.expect(!std.mem.eql(f32, before.l2_w, block.l2_w));
    }
    try std.testing.expect(!std.mem.eql(f32, after.out_w, bundle.head.out_w));
    try std.testing.expectEqualSlices(f32, after.out_b, bundle.head.out_b);
    try checkForward(&model, &after, features, &counts);
    try std.testing.expect(try model.update(features, &counts, .{ 5, 6 }, 1e-5) < loss);
    try std.testing.expect(std.math.isFinite(try model.update(features[0 .. 4 * bundle.head.width], &.{4}, .{ 0, 0 }, 1e-5)));
}
