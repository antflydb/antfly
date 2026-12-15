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

const std = @import("std");
const ml = @import("ml").graph;
const tracing = @import("graph/tracing_compute.zig");

test {
    _ = @import("graph/training.zig");
    _ = @import("graph/seeded_training_test.zig");
    _ = @import("graph/recomputed_training_test.zig");
    _ = @import("finetune/glide_adapters.zig");
    _ = @import("architectures/qwen2_graph.zig");
    _ = @import("graph/execution.zig");
    _ = @import("execution/capture.zig");
    _ = @import("execution/buffer_plan.zig");
    _ = @import("finetune/embedding_gemma2_cuda_tape.zig");
    _ = @import("finetune/embedding_gemma2_cuda_projection.zig");
    _ = @import("finetune/embedding_gemma2_cuda_objective.zig");
    _ = @import("finetune/embedding_gemma2_cuda_session.zig");
    _ = @import("ops/cuda/buffer.zig");
    _ = @import("plan/root.zig");
    _ = @import("plan/layout.zig");
}

test "plan compute graph differentiates a named runtime operand and a reused weight" {
    const a = std.testing.allocator;
    const shape = ml.Shape.init(.f32, &.{3});
    var tracer = try tracing.TracingCompute.initWithWeights(a, &.{.{ .name = "w", .shape = shape }});
    defer tracer.deinit();
    const input_id = try tracer.bindRuntimeInputShape("x", shape);
    const recorder = try tracer.record(a, 42, null);
    defer recorder.destroy();
    const cb = recorder.backend();
    const x = try tracing.TracingCompute.namedRuntimeInput(&cb, "x", shape);
    defer cb.free(x);
    const w = try cb.getWeight("w");
    defer cb.free(w);
    const w2 = try cb.getWeight("w");
    defer cb.free(w2);
    const y = try cb.multiply(w, x);
    defer cb.free(y);
    const z = try cb.residualAdd(y, w2);
    defer cb.free(z);
    const loss = try cb.primReduceSum(z, &.{0}, &.{3});
    defer cb.free(loss);
    try recorder.end();
    const output = try tracer.markOutput(try recorder.borrow(loss));
    const graph = tracer.getGraph();
    try std.testing.expectEqual(2, graph.parameters.items.len);
    const weight_id = graph.parameters.items[1];
    var gradient = try ml.autodiff.gradient(a, graph, output, &.{ input_id, weight_id });
    defer gradient.deinit();
    for (gradient.param_grads) |id| {
        try std.testing.expect(id != ml.null_node);
        try std.testing.expect(gradient.graph.node(id).output_shape.eq(shape));
    }
}

test "plan compute graph retains the tracer's optional operator coverage" {
    @setEvalBranchQuota(200_000);
    const a = std.testing.allocator;
    var tracer = tracing.TracingCompute.init(a);
    defer tracer.deinit();
    const recorder = try tracer.record(a, 1, null);
    defer recorder.destroy();
    const direct = tracer.backend().vtable;
    const wrapped = recorder.backend().vtable;
    try std.testing.expect(wrapped.regions.audio_attention.localRelative != null);
    inline for (@import("plan/compute.zig").unsupported_entries) |name| {
        const slot = @field(direct.*, name);
        if (@typeInfo(@TypeOf(slot)) != .optional) return error.RequiredTraceEntryUnsupported;
    }
    const fields = @typeInfo(@TypeOf(direct.*)).@"struct";
    inline for (fields.field_names, fields.field_types) |name, T| {
        if (@typeInfo(T) != .optional) continue;
        if (@field(direct, name) != null and @field(wrapped, name) == null) {
            std.debug.print("missing semantic lowering for {s}\n", .{name});
            return error.MissingTraceLowering;
        }
    }
}

test "plan compute graph captures grouped segment and paged attention after deferred producers" {
    const a = std.testing.allocator;
    var tracer = tracing.TracingCompute.init(a);
    defer tracer.deinit();
    tracer.require_resident_outputs = true;
    const shape = ml.Shape.init(.f32, &.{ 1, 4 });
    _ = try tracer.bindRuntimeInputShape("x", shape);
    const recorder = try tracer.record(a, 1, null);
    defer recorder.destroy();
    const cb = recorder.backend();
    const x = try tracing.TracingCompute.namedRuntimeInput(&cb, "x", shape);
    defer cb.free(x);
    const y = try cb.relu(x);
    defer cb.free(y);
    const paged = try cb.gqaPagedAttention(y, x, x, null, .{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .attention_sink = .{ .per_head_tensor = x } }, 1, 1, 1, 4);
    defer cb.free(paged);
    const grouped = (try cb.vtable.segmentAttentionGrouped.?(cb.ptr, paged, x, x, &.{
        .visibility = .{ .ranges = &.{ 0, 1, 0, 0, 0, 0 }, .query_positions = &.{0}, .key_positions = &.{0}, .queries = 1, .keys = 1, .num_heads = 1, .head_dim = 4 },
        .num_kv_heads = 1,
        .score_scale = 0.5,
    })).?;
    defer cb.free(grouped);
    try recorder.end();
    const last = try tracer.markOutput(try recorder.borrow(grouped));
    const graph = tracer.getGraph();
    try std.testing.expect(graph.node(last).op == .fused_segment_attention);
    try std.testing.expect(graph.node(graph.node(last).inputs[0]).op == .fused_gqa_causal_attention);
}

test "plan compute general optimizer shares a resident expansion across two distinct contractions" {
    const a = std.testing.allocator;
    var g = ml.Graph.init(a);
    defer g.deinit();
    var b = ml.Builder.init(&g);
    const bank = try b.parameter("expert", ml.Shape.init(.u8, &.{-1}));
    const x = try b.parameter("x", ml.Shape.init(.bf16, &.{ 3, 16 }));
    const dy = try b.parameter("dy", ml.Shape.init(.bf16, &.{ 3, 32 }));
    const record = ml.training.regions.append;
    const shape = ml.Shape.init(.bf16, &.{ 32, 16 });
    const w = try record(&g, .expand_block_scaled, &.{bank}, shape);
    const y = try record(&g, .project_bf16, &.{ x, w }, g.node(dy).output_shape);
    const replay = try record(&g, .expand_block_scaled, &.{bank}, shape);
    const dx = try record(&g, .project_input_vjp, &.{ dy, replay }, ml.Shape.init(.f32, &.{ 3, 16 }));
    const loss = try b.reduceSum(dx, &.{ 0, 1 });
    try g.markOutput(y);
    try g.markOutput(loss);
    var plan = try ml.passes.pipeline.Pipeline.default.run(a, &g);
    defer plan.deinit();
    const weight = plan.id_map[w];
    try std.testing.expect(weight != ml.null_node);
    try std.testing.expectEqual(weight, plan.id_map[replay]);
    try std.testing.expectEqual(weight, plan.graph.node(plan.id_map[dx]).inputs[1]);
    const last = try ml.passes.memory.computeLastUse(a, &plan.graph, .{ .validate_schedule = true });
    defer a.free(last);
    try std.testing.expectEqual(plan.id_map[dx], last[weight]);
    try std.testing.expectError(error.NoVjpRule, ml.autodiff.gradient(a, &g, loss, &.{dy}));
}

test "plan compute recorded training region preserves outer roots, shared inputs and their gradients" {
    const ops = @import("ops/ops.zig");
    const Region = struct {
        pub fn forward(_: @This(), cb: *const ops.ComputeBackend, args: []const ops.CT) !ops.CT {
            return cb.multiply(args[0], args[1]);
        }
    };
    const a = std.testing.allocator;
    var g = ml.Graph.init(a);
    defer g.deinit();
    var b = ml.Builder.init(&g);
    const x = try b.parameter("x", ml.Shape.init(.f32, &.{2}));
    try g.markOutput(x);
    try std.testing.expectError(error.InvalidProgramBinding, tracing.TracingCompute.appendTraining(&g, &.{ml.null_node}, Region{}));
    const y = try tracing.TracingCompute.appendTraining(&g, &.{ x, x }, Region{});
    const z = try tracing.TracingCompute.appendTraining(&g, &.{ y, x }, Region{});
    try std.testing.expectEqualSlices(ml.NodeId, &.{x}, g.outputs.items);
    try std.testing.expectEqual(1, g.parameters.items.len);
    const loss = try b.reduceSum(z, &.{0});
    try g.markOutput(loss);
    var grad = try ml.autodiff.gradient(a, &g, loss, &.{x});
    defer grad.deinit();
    try std.testing.expect(grad.param_grads[0] != ml.null_node);
}

test "plan compute recorded gated region matches native scalar loss and analytical VJP" {
    const training = @import("graph/training.zig");
    const native = @import("ops/native_compute.zig");
    const ops = @import("ops/ops.zig");
    const a = std.testing.allocator;
    var ws = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    var compute = native.NativeCompute.init(a, &ws, null);
    defer compute.deinit();
    const cb = compute.computeBackend();

    var g = ml.Graph.init(a);
    defer g.deinit();
    var b = ml.Builder.init(&g);
    const shape = ml.Shape.init(.f32, &.{ 1, 1 });
    var args: [4]ml.NodeId = undefined;
    const names = [_][]const u8{ "x", "gate", "up", "down" };
    var rt = std.AutoHashMapUnmanaged(ml.NodeId, ops.CT){};
    defer {
        var it = rt.valueIterator();
        while (it.next()) |tensor| cb.free(tensor.*);
        rt.deinit(a);
    }
    for (names, &args, [_]f32{ 1, 0.5, 2, 3 }) |name, *id, value| {
        id.* = try b.parameter(name, shape);
        const t = try cb.fromFloat32Shape(&.{value}, &.{ 1, 1 });
        errdefer cb.free(t);
        try rt.put(a, id.*, t);
    }
    const y = try tracing.TracingCompute.appendTraining(&g, &args, training.GatedMlp{ .rows = 1, .hidden = 1, .intermediate = 1 });
    const loss = try b.reduceSum(y, &.{ 0, 1 });
    try g.markOutput(loss);
    var session = try training.CompiledTrainSession.init(a, &g, loss, .{ .trainable_params = &names });
    defer session.deinit();
    var result = try session.execute(&cb, rt);
    defer result.deinit();
    const sigmoid: f32 = 1 / (1 + @exp(@as(f32, -0.5)));
    const silu = 0.5 * sigmoid;
    const dsilu = sigmoid + silu * (1 - sigmoid);
    try std.testing.expectApproxEqAbs(6 * silu, result.loss, 1e-5);
    for (names, [_]f32{ 3 * dsilu + 6 * silu, 6 * dsilu, 3 * silu, 2 * silu }) |name, expected| {
        try std.testing.expectApproxEqAbs(expected, result.gradients.get(name).?[0], 1e-5);
    }
}

test "plan compute resident vocabulary plans reuse LoRA products across decoder geometries" {
    const regions = ml.training.regions;
    const a = std.testing.allocator;
    const small = ml.training.LowRank{ .linear = .{ .rows = 1, .inputs = 32, .outputs = 128 }, .rank = 4 };
    const wide = ml.training.LowRank{ .linear = .{ .rows = 17, .inputs = 2048, .outputs = 131072 }, .rank = 8 };
    const projected = try regions.readout(a, .weights, true, small);
    const native = try regions.readout(a, .weights, false, wide);
    // A cached readout bypasses the base projection. Only the loss input
    // changes. Both routes must retain the exact same LoRA contractions.
    try std.testing.expectEqual(regions.Readout.base, native.steps()[0].dst);
    try std.testing.expectEqual(native.len - 1, projected.len);
    for (native.steps()[1..], projected.steps()) |live, cached| {
        var expected = live;
        if (live.dst == .seed) {
            try std.testing.expectEqual(regions.Readout.base, live.args[1]);
            try std.testing.expect(live.retire[1]);
            expected.args[1] = .cached;
            expected.retire[1] = false;
        }
        try std.testing.expectEqualDeep(expected, cached);
    }
    try std.testing.expect(small.product(.da).k != wide.product(.da).k);
    try std.testing.expect(small.product(.db).m != wide.product(.db).m);
}
