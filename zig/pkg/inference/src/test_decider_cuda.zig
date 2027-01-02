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

test "Decider CUDA focused test closure" {
    try built_architectures.skipUnless(.gpt);
    _ = @import("architectures/session_factory.zig");
    _ = @import("models/load_plan.zig");
    _ = @import("finetune/decider_training.zig");
    _ = @import("finetune/decider_adapters.zig");
    _ = @import("finetune/decider_features.zig");
    _ = @import("ops/cuda/cuda_compute.zig");
    _ = @import("ops/cuda/families/qwen35/decider/delta.zig");
}

// The adapter suite's filter drops the closure above; this one keeps the
// adapter trainer's tests.
test "Decider CUDA adapters focused test closure" {
    try built_architectures.skipUnless(.gpt);
    _ = @import("finetune/decider_adapters.zig");
}

// The suite's filters drop the closure above, and with it the imports'
// tests; this closure's name passes the LightOnOCR-3 suite's filter.
test "LightOnOCR3 focused test closure" {
    try built_architectures.skipUnless(.gpt);
    _ = @import("architectures/qwen3vl_projector.zig");
    _ = @import("architectures/gpt.zig");
    _ = @import("execution/planned_batch.zig");
    _ = @import("plan/root.zig");
    _ = @import("ops/cuda/cuda_compute.zig");
}

test "Decider CUDA decoder training row sums retain the small residual in the reference warp order" {
    try built_architectures.skipUnless(.gpt);
    const std = @import("std");
    const program = @import("ops/resident_program_ops.zig");
    const allocator = std.testing.allocator;
    var device = try @import("graph/resident_training_fixture.zig").CudaDevice.init(allocator);
    defer device.deinit();
    try device.backend.enableResidentTrainingMath();
    const cb = device.backend.computeBackend();

    // With four floats per lane, these terms enter lanes 0, 1 and 16.
    // Combining lanes 0 and 16 first cancels their large terms exactly.
    var values: [6 * 2048]f32 = @splat(0);
    for (0..6) |row| {
        values[row * 2048] = 33_554_432;
        values[row * 2048 + 4] = 1;
        values[row * 2048 + 64] = -33_554_432;
    }
    const input = try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = &values, .shape = &.{ 6, 2048 } } }, .{});
    defer cb.free(input);
    const shape = program.Shape.init(.f32, &.{ 6, 2048 });
    const instruction = program.Instruction{
        .op = .{ .reduce_mean = .{ .axes = .{ 1, 0, 0, 0, 0, 0, 0, 0 }, .num_axes = 1 } },
        .inputs = .{ shape, .{}, .{}, .{} },
        .num_inputs = 1,
        .output = program.Shape.init(.f32, &.{ 6, 1 }),
    };
    for ([_]program.CudaReduction.WarpOrder{ .ascending, .descending }) |order| {
        const output = try cb.residentTrainingInstruction(&instruction, &.{input}, .{
            .cuda_reduction = device.backend.training_math.?.reductionDevice(),
            .cuda_row_warp_order = order,
        });
        defer cb.free(output);
        var means: [6]f32 = undefined;
        try cb.boundaryDownload(output, &means);
        for (means) |m| try std.testing.expectEqual(@as(f32, if (order == .descending) 1.0 / 2048.0 else 0), m);
    }
}

test "Decider CUDA offloaded NF4 expansion and adapter widening match the host decoder" {
    try built_architectures.skipUnless(.gpt);
    const std = @import("std");
    const nf4 = @import("finetune/qlora_nf4.zig");
    const Tensor = @import("backends/tensor.zig").Tensor;
    const a = std.testing.allocator;
    var device = try @import("graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    if (!@import("ops/cuda/offloaded_nf4.zig").supportsDevice(&device.backend.ctx.info)) return error.SkipZigTest;
    const cb = device.backend.computeBackend();
    // Cross a device tile, a quantization block and the final half2 store.
    const n = 4 * 1024 * 1024 + 65;
    const source = try a.alloc(f32, n);
    defer a.free(source);
    const bf16 = try a.alloc(u16, n);
    defer a.free(bf16);
    for (source, bf16, 0..) |*v, *bits, i| {
        const scale: f32 = @floatFromInt(i / 64 % 7);
        bits.* = @truncate(@as(u32, @bitCast(scale * nf4.NF4_CODE[i % 16])) >> 16);
        v.* = @bitCast(@as(u32, bits.*) << 16);
    }
    const weight = Tensor{ .data = std.mem.sliceAsBytes(bf16), .dtype = .bf16, .shape = &.{ 1, n }, .name = "projection", .allocator = a, .owns_data = false, .owns_shape = false };
    const bytes = try device.backend.insertOffloadedNf4("projection", &weight);
    var reference = try nf4.quantize(a, source, .{ .double_quant = false });
    defer reference.deinit();
    const encoded = device.backend.offloaded_nf4.get("projection").?.compressed;
    try std.testing.expectEqualSlices(u8, reference.codes, encoded.codes);
    try std.testing.expectEqualSlices(f32, reference.scales, encoded.scales);
    const uploaded = device.backend.stats.h2d_bytes;
    const compact = try cb.getWeight("projection");
    defer cb.free(compact);
    try std.testing.expectEqual(bytes, device.backend.stats.h2d_bytes - uploaded);
    const downloaded = device.backend.stats.d2h_bytes;
    const widened = try @import("ops/cuda/resident_structured.zig").frozenWeightF32(device.backend, "projection", &.{ 1, n }, false);
    defer cb.free(widened);
    try std.testing.expectEqual(downloaded, device.backend.stats.d2h_bytes);
    try std.testing.expectEqual(2 * bytes, device.backend.stats.h2d_bytes - uploaded);
    const validation = try cb.residentTrainingValidate(&.{.{ .tensor = widened, .elem_count = n }}, .{});
    try std.testing.expect(validation.finite and !validation.all_zero);
    const result = try cb.toFloat32(widened, a);
    defer a.free(result);
    const expected = try a.alloc(f16, n);
    defer a.free(expected);
    nf4.dequantizeAs(f16, &reference, expected);
    for (result, expected) |got, want| try std.testing.expectEqual(@as(f32, want), got);

    for ([_]u16{ 0x7FC0, 0x7F80, 0x4780 }) |invalid| {
        bf16[0] = invalid;
        const bad = Tensor{ .data = std.mem.sliceAsBytes(bf16[0..1]), .dtype = .bf16, .shape = &.{ 1, 1 }, .name = "invalid", .allocator = a, .owns_data = false, .owns_shape = false };
        try std.testing.expectError(error.NonFiniteWeight, device.backend.insertOffloadedNf4("invalid", &bad));
        try std.testing.expect(!device.backend.offloaded_nf4.contains("invalid"));
    }
}

test "Decider CUDA NF4 uses host conversion with a CUDA 12 driver" {
    try built_architectures.skipUnless(.gpt);
    const std = @import("std");
    const a = std.testing.allocator;
    var device = try @import("graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    const driver_version = device.backend.ctx.info.driver_version;
    device.backend.ctx.info.driver_version = 12080;
    defer device.backend.ctx.info.driver_version = driver_version;
    const cb = device.backend.computeBackend();
    var raw = [_]u16{ 0xbf80, 0x0000, 0x3f80 };
    const tensor = @import("backends/tensor.zig").Tensor{
        .dtype = .bf16,
        .shape = &.{ 1, 3 },
        .name = "projection",
        .data = std.mem.sliceAsBytes(&raw),
        .allocator = a,
        .owns_data = false,
        .owns_shape = false,
    };
    const before = device.backend.stats.h2d_bytes;
    _ = try device.backend.insertOffloadedNf4("projection", &tensor);
    try std.testing.expectEqual(before, device.backend.stats.h2d_bytes);
    const expanded = try cb.getWeight("projection");
    defer cb.free(expanded);
    try std.testing.expectEqual(@sizeOf(@TypeOf(raw)), device.backend.stats.h2d_bytes - before);
    const actual = try cb.toFloat32(expanded, a);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, &.{ -1, 0, 1 }, actual);
}

test "Decider CUDA v1.2 joint token and probability parity" {
    try built_architectures.skipUnless(.gpt);
    try deciderParity(.cuda);
}

test "Decider CUDA frozen feature rows plan across examples of one shape" {
    try built_architectures.skipUnless(.gpt);
    try deciderFeatureRowsAcrossExamples(.cuda);
}

test "Decider Metal focused test closure" {
    try built_architectures.skipUnless(.gpt);
    _ = @import("ops/metal/gated_delta_core.zig");
}

test "Decider Metal v1.2 joint token and probability parity" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    try deciderParity(.metal);
}

/// The joint Decider on `backend` against an upstream fixture: token ids,
/// decision flips and the largest probability difference, then optional
/// timings (`ANTFLY_DECIDER_BENCH_RUNS`).
fn deciderParity(backend: @import("backends/backends.zig").BackendType) !void {
    const std = @import("std");
    const env = @import("antfly_platform").env;
    const dir = env.getenv("ANTFLY_DECIDER_CHECKPOINT") orelse return error.MissingDeciderCheckpoint;
    const fixture = env.getenv("ANTFLY_DECIDER_REFERENCE") orelse return error.MissingDeciderFixture;
    const pipeline = @import("pipelines/decider.zig");
    const decider = @import("models/decider.zig");
    const files = @import("util/c_file.zig");
    const backends = @import("backends/backends.zig");
    const gpa = std.heap.c_allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { request: std.json.Value, ids: []const i32, markers: []const usize, logits: []const []const f32 };
    const cases = try std.json.parseFromSliceLeaky([]Case, a, try files.readFileMax(a, fixture, 1 << 24), .{});
    try std.testing.expect(cases.len > 0);
    var config = try decider.loadDecisionConfig(a, dir);
    defer config.deinit(a);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(gpa, try files.readFileFromDir(a, dir, "tokenizer.json"));
    const tok = tokenizer.tokenizer();
    defer tok.deinitTokenizer();
    const questions = (try pipeline.prompt.parseSystemOne(a, cases[0].request)).questions;
    const states = try a.alloc([]const u8, cases.len);
    try pipeline.prompt.validateJointTokenizer(a, tok, &config);
    for (cases, states) |case, *state| {
        state.* = (try pipeline.prompt.parseSystemOne(a, case.request)).state;
        var text: std.ArrayList(u8) = .empty;
        try pipeline.prompt.renderJoint(a, &text, config.codes, state.*, questions);
        const ids = try tok.encode(a, text.items);
        try std.testing.expectEqualSlices(i32, case.ids, ids);
        try std.testing.expectEqual(questions.len, case.markers.len);
        for (case.markers) |marker| try std.testing.expectEqual(decider.marker_id, ids[marker]);
    }
    var manager = backends.SessionManager.initWithIo(gpa, std.testing.io);
    const preferred = [_]@TypeOf(backend){backend};
    manager.preferred_backends = &preferred;
    manager.required_backend = backend;
    const session = try manager.loadModel(dir);
    defer session.close();
    // Bisect three questions into [1,2] and keep both groups in request order.
    const split = try pipeline.execute(a, gpa, session, tok, &config, states[0..1], questions, null, .{ .max_input_tokens = cases[0].ids.len - 1 });
    try std.testing.expectEqual(2, split.execution_chunks);
    try std.testing.expectError(error.InferenceInputTokensExceeded, pipeline.prepare(a, gpa, session, tok, &config, states[0..1], questions, null, .{
        .max_input_tokens = cases[0].ids.len - 1,
        .split_joint = false,
    }));
    for (split.probabilities, questions) |probs, q| try std.testing.expectEqual(q.options.len, probs.len);
    try std.testing.expectError(error.InferenceInputTokensExceeded, pipeline.prepare(a, gpa, session, tok, &config, states, questions, null, .{ .max_input_tokens = 1 }));
    for ([_]usize{ 1, pipeline.default_token_budget }) |budget| {
        const result = try pipeline.execute(a, gpa, session, tok, &config, states, questions, null, .{ .token_budget = budget });
        var max_error: f64 = 0;
        var flips: usize = 0;
        for (cases, 0..) |case, i| {
            try std.testing.expectEqual(case.ids.len, result.item_tokens[i]);
            for (case.logits, questions, 0..) |values, question, j| {
                const expected = try a.alloc(f64, values.len);
                try decider.optionProbabilities(values, values.len, config.temperature, expected);
                if (question.kind == .noul) std.mem.reverse(f64, expected);
                const got = result.probabilities[i * questions.len + j];
                for (expected, got) |want, actual| max_error = @max(max_error, @abs(want - actual));
                if (std.mem.indexOfMax(f64, expected) != std.mem.indexOfMax(f64, got)) {
                    flips += 1;
                    std.debug.print("Decider item={d} q={d} expected={any} got={any}\n", .{ i, j, expected, got });
                }
            }
        }
        std.debug.print("Decider tokens={d} chunks={d} max_dprob={d:.6} flips={d}\n", .{ result.prompt_tokens, result.execution_chunks, max_error, flips });
        try std.testing.expectEqual(0, flips);
        try std.testing.expect(max_error < 0.05);
    }
    // Optional wall time from rendered request inputs to host probabilities.
    // Keep compilation, model load, token parity checks and warmup out of samples.
    if (env.getenv("ANTFLY_DECIDER_BENCH_RUNS")) |raw| {
        const runs = try std.fmt.parseInt(usize, raw, 10);
        if (runs == 0 or runs > 1000) return error.InvalidBenchmarkRuns;
        // Plan stats (`ANTFLY_INFERENCE_PLAN_STATS=1`) log at info.
        if (env.getenvBool("ANTFLY_DECIDER_TEST_LOG")) std.testing.log_level = .info;
        const samples = try a.alloc(u64, runs);
        const batches = if (states.len == 1) states.len else states.len + 1;
        for (0..batches) |i| {
            const batch = if (i == states.len) states else states[i..][0..1];
            var tokens: usize = 0;
            for (0..runs + 3) |iteration| {
                var output = std.heap.ArenaAllocator.init(gpa);
                defer output.deinit();
                // `ANTFLY_DECIDER_TRACE=1` prints each request's host stages.
                decider.trace.begin();
                const start = std.Io.Timestamp.now(std.testing.io, .awake);
                const result = try pipeline.execute(output.allocator(), gpa, session, tok, &config, batch, questions, null, .{});
                const elapsed = start.durationTo(std.Io.Timestamp.now(std.testing.io, .awake)).nanoseconds;
                tokens = result.prompt_tokens;
                try std.testing.expectEqual(1, result.execution_chunks);
                if (iteration >= 3) samples[iteration - 3] = @intCast(elapsed);
            }
            const json = try std.json.Stringify.valueAlloc(a, .{
                .engine = "antfly",
                .batch = batch.len,
                .tokens = tokens,
                .decisions = batch.len * questions.len,
                .ns = samples,
            }, .{});
            std.debug.print("DECIDER_BENCH {s}\n", .{json});
        }
    }
}

/// The frozen backbone's feature forwards (training's `decider-readout`
/// plans, with and without `last_ffn_input`) over examples that share a
/// plan key: the same length and marker count, then another length, then
/// the first example again, which must give its first rows back.
fn deciderFeatureRowsAcrossExamples(backend: @import("backends/backends.zig").BackendType) !void {
    const std = @import("std");
    const env = @import("antfly_platform").env;
    const dir = env.getenv("ANTFLY_DECIDER_CHECKPOINT") orelse return error.MissingDeciderCheckpoint;
    const fixture = env.getenv("ANTFLY_DECIDER_REFERENCE") orelse return error.MissingDeciderFixture;
    const files = @import("util/c_file.zig");
    const backends = @import("backends/backends.zig");
    const factory = @import("architectures/session_factory.zig");
    const gpa = std.heap.c_allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { ids: []const i32 };
    const cases = try std.json.parseFromSliceLeaky([]Case, a, try files.readFileMax(a, fixture, 1 << 24), .{ .ignore_unknown_fields = true });
    try std.testing.expect(cases.len > 0);
    var manager = backends.SessionManager.initWithIo(gpa, std.testing.io);
    const preferred = [_]@TypeOf(backend){backend};
    manager.preferred_backends = &preferred;
    manager.required_backend = backend;
    // The served session, then on CUDA the trainer's own session
    // (`createDeciderTrainingSession`, no run admission), which is where
    // Decider LoRA extracts its frozen features.
    const served = try manager.loadModel(dir);
    defer served.close();
    try featureRowsAcrossExamples(a, served, cases[0].ids, cases[cases.len - 1].ids);
    if (backend == .cuda) {
        const training = try factory.createDeciderTrainingSession(gpa, dir, false);
        defer training.close();
        try featureRowsAcrossExamples(a, training, cases[0].ids, cases[cases.len - 1].ids);
    }
}

fn featureRowsAcrossExamples(a: @import("std").mem.Allocator, session: @import("backends/backends.zig").Session, first: []const i32, last: []const i32) !void {
    const std = @import("std");
    const decider = @import("models/decider.zig");
    const factory = @import("architectures/session_factory.zig");
    var cb = try factory.getComputeBackend(session, std.heap.c_allocator);
    defer cb.deinit();
    // The same length and markers, other content: the same plan key.
    const other = try a.dupe(i32, first);
    for (other, 0..) |*id, i| {
        if (id.* != decider.marker_id and i > 8 and i % 3 == 0) id.* = 1000 + @as(i32, @intCast(i % 500));
    }
    // The same length with every marker one token earlier: the same shape,
    // other readout positions (the LoRA trainer's frozen features diverged
    // on these while the plan key ignored the positions).
    const shifted = try a.dupe(i32, first);
    for (1..shifted.len) |i| {
        if (shifted[i] == decider.marker_id and shifted[i - 1] != decider.marker_id) std.mem.swap(i32, &shifted[i], &shifted[i - 1]);
    }
    for ([_]bool{ true, false }) |last_ffn_input| {
        const rows = [_][]const i32{ first, other, shifted, last, first };
        var outputs: [rows.len][]f32 = undefined;
        for (rows, &outputs) |row, *out| out.* = try factory.deciderTrainingFeatureRows(session, &cb, a, &.{row}, 0, last_ffn_input);
        try std.testing.expectEqualSlices(f32, outputs[0], outputs[4]);
        try std.testing.expect(!std.mem.eql(f32, outputs[0], outputs[1]));
    }
}

const built_architectures = @import("architectures/built.zig");
