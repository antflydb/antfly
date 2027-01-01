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
    _ = @import("finetune/decider_adapters.zig");
    _ = @import("architectures/qwen2_graph.zig");
    _ = @import("graph/execution.zig");
    _ = @import("execution/capture.zig");
    _ = @import("execution/buffer_plan.zig");
    _ = @import("finetune/embedding_gemma2_cuda_tape.zig");
    _ = @import("finetune/embedding_gemma2_cuda_projection.zig");
    _ = @import("finetune/embedding_gemma2_cuda_objective.zig");
    _ = @import("finetune/embedding_gemma2_cuda_session.zig");
    _ = @import("finetune/embedding_gemma2_checkpoint.zig");
    _ = @import("finetune/checkpoint_publication.zig");
    _ = @import("finetune/packed_adam.zig");
    _ = @import("finetune/decider_adapters.zig");
    _ = @import("ops/cuda/buffer.zig");
    _ = @import("plan/root.zig");
    _ = @import("plan/layout.zig");
}

test "plan compute CUDA collective probe compiles against the training optimizer" {
    // The host partition tests never instantiate main. Check it here without
    // requiring a distributed launcher or loading NCCL during unit tests.
    if (comptime @import("build_options").enable_cuda)
        std.testing.refAllDecls(@import("cuda_collective_smoke.zig"));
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
    try std.testing.expect(wrapped.localRelativeAttention != null);
    inline for (@import("plan/compute.zig").unsupported_entries) |name| {
        const slot = @field(direct.*, name);
        if (@typeInfo(@TypeOf(slot)) != .optional) return error.RequiredTraceEntryUnsupported;
    }
    const traits = @import("plan/traits.zig");
    try std.testing.expectEqual(.pure, traits.entry(.linear).behavior);
    try std.testing.expectEqual(.write, traits.entry(.cacheWrite).behavior);
    try std.testing.expectEqual(.stateful, traits.entry(.ensureDeviceResident).behavior);
    try std.testing.expectEqual(.borrowed, traits.entry(.residual).behavior);
    try std.testing.expectEqualStrings("getWeight", traits.entry(.acquireWeight).trace.?);
    const fields = @typeInfo(@TypeOf(direct.*)).@"struct";
    inline for (fields.field_names, fields.field_types) |name, T| {
        if (@typeInfo(T) != .optional) continue;
        const declared = comptime traits.entry(@field(traits.Op, name)).trace != null;
        try std.testing.expectEqual(declared, @field(direct, name) != null);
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

test "plan compute recorded round-trips publish narrowed values on host and CUDA" {
    for ([_]ml.DType{ .bf16, .f16 }) |dtype| try recordedRoundTrip(dtype);
}

fn recordedRoundTrip(dtype: ml.DType) !void {
    const a = std.testing.allocator;
    const shape = ml.Shape.init(.f32, &.{ 1, 4 });
    var tracer = tracing.TracingCompute.init(a);
    defer tracer.deinit();
    const id = try tracer.bindRuntimeInputShape("x", shape);
    const recorder = try tracer.record(a, 81, null);
    defer recorder.destroy();
    const cb = recorder.backend();
    const x = try tracing.TracingCompute.namedRuntimeInput(&cb, "x", shape);
    defer cb.free(x);
    const y = if (dtype == .bf16) (try cb.tryRoundBf16F32(x)) orelse return error.UnsupportedBackendOp else blk: {
        const half = (try cb.tryConvertDType(x, .f16)) orelse return error.UnsupportedBackendOp;
        defer cb.free(half);
        break :blk (try cb.tryConvertDType(half, .f32)) orelse return error.UnsupportedBackendOp;
    };
    defer cb.free(y);
    try recorder.end();
    const output = try tracer.markOutput(try recorder.borrow(y));
    const g = tracer.getGraph();
    try std.testing.expectEqual(ml.DType.f32, g.node(output).op.convert_dtype.target);
    try std.testing.expectEqual(dtype, g.node(g.node(output).inputs[0]).op.convert_dtype.target);
    var native = try @import("plan/root.zig").TestBackend.init(a);
    defer native.deinit(a);
    try checkRounded(dtype, g, id, &native.cb);
    if (comptime @import("build_options").enable_cuda) {
        try @import("graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
        const device = try @import("ops/cuda/cuda_compute.zig").CudaCompute.create(a);
        const gpu = device.computeBackend();
        defer gpu.deinit();
        try checkRounded(dtype, g, id, &gpu);
    }
}

fn checkRounded(dtype: ml.DType, g: *const ml.Graph, id: ml.NodeId, cb: *const @import("ops/ops.zig").ComputeBackend) !void {
    const a = std.testing.allocator;
    const data = [_]f32{ 1.002, 1.006, -1.002, -1.006 };
    const input = try cb.fromFloat32Shape(&data, &.{ 1, 4 });
    defer cb.free(input);
    var result = try @import("graph/interpreter.zig").execute(a, g, cb, .{ .runtime_inputs = &.{.{ .node_id = id, .value = input }} });
    defer result.deinit(cb);
    const values = try cb.toFloat32(result.outputs[0], a);
    defer a.free(values);
    const expected: []const f32 = if (dtype == .bf16) &.{ 1, 1.0078125, -1, -1.0078125 } else &.{ 1.001953125, 1.005859375, -1.001953125, -1.005859375 };
    try std.testing.expectEqualSlices(f32, expected, values);
    const original = try cb.toFloat32(input, a);
    defer a.free(original);
    try std.testing.expectEqualSlices(f32, &data, original);
}

test "plan compute functional grouped attention ignores request cache and preserves window overrides" {
    const dispatch = @import("graph/tensor_dispatch.zig");
    const request = @import("ops/ops.zig").AttentionContext{ .mode = .paged_decode, .total_sequence_len = 88, .query_sequence_len = 1, .kv_sequence_len = 88, .sliding_window = 17 };
    var attrs = ml.node.AttentionAttrs{ .batch = 1, .seq_len = 3, .kv_seq_len = 3, .num_heads = 4, .num_kv_heads = 2, .head_dim = 16, .functional_kv = true };
    var layer: usize = 2;
    try std.testing.expectEqual(2, dispatch.causalMode(true, attrs, request, &layer).grouped);
    try std.testing.expectEqual(2, layer);
    attrs.kv_seq_len = 7;
    attrs.sliding_window = 0;
    const rectangle = dispatch.causalMode(true, attrs, request, &layer).paged;
    try std.testing.expect(rectangle.context.mode == .dense_causal);
    try std.testing.expectEqual(7, rectangle.context.kv_sequence_len);
    try std.testing.expectEqual(2, rectangle.context.layer_index);
    attrs.functional_kv = false;
    attrs.skip_kv_write = true;
    attrs.layer_index = 1;
    const donor = dispatch.causalMode(true, attrs, request, &layer).paged;
    try std.testing.expectEqual(0, donor.context.sliding_window);
    try std.testing.expectEqual(88, donor.context.kv_sequence_len);
    try std.testing.expect(donor.context.skip_kv_write);
    try std.testing.expectEqual(1, donor.context.layer_index);
    try std.testing.expectEqual(4, layer);
    try std.testing.expectEqual(17, request.sliding_window);
}
