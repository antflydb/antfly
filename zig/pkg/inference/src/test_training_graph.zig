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
