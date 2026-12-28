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

test "GLiDE CUDA delta adjoint replay admits only qualified expanded heads" {
    const testing = @import("std").testing;
    const schedule = @import("tile/cuda_standalone.zig").DeltaAdjoint;
    try testing.expect(!schedule.useReplay(false, 131, 32, 32));
    try testing.expect(!schedule.useReplay(true, 131, 16, 32));
    try testing.expect(!schedule.useReplay(true, 63, 32, 32));
    try testing.expect(schedule.useReplay(true, 64, 32, 32));
    try testing.expect(schedule.useReplay(true, 1461, 48, 48));
    try testing.expectEqual(8, schedule.channels);
    try testing.expectEqual(0, schedule.dim % schedule.channels);
    try testing.expectEqual(4, schedule.boundaries(64));
    try testing.expectEqual(4, schedule.boundaries(70));
    try testing.expectEqual(5, schedule.boundaries(71));
    try testing.expectEqual(104, schedule.boundaries(1461));
}

test "GLiDE CUDA BF16 delta fragment schedule accounts for tails and caps replay scratch" {
    const std = @import("std");
    const schedule = @import("tile/cuda_standalone.zig").DeltaTensor;
    const budget = 256 << 20;
    try std.testing.expect(schedule.select(false, 64, 1, budget) == null);
    try std.testing.expect(schedule.select(true, 63, 1, budget) == null);
    try std.testing.expect(schedule.select(true, 64, 0, budget) == null);
    try std.testing.expect(schedule.select(true, std.math.maxInt(usize), 48, budget) == null);
    try std.testing.expect(schedule.select(true, 64, std.math.maxInt(usize), budget) == null);
    try std.testing.expect(schedule.select(true, 64, 1, 0) == null);
    const p = schedule.select(true, 275, 32, budget).?;
    try std.testing.expectEqual(5, p.chunks);
    try std.testing.expectEqual(160, p.tiles);
    try std.testing.expectEqual(5 * 320 * 32 * 128 * 2 + 160 * 4, p.tapeBytes());
    try std.testing.expectEqual(p.tapeBytes(), schedule.select(true, 320, 32, budget).?.tapeBytes());
    try std.testing.expect(schedule.select(true, 275, 32, p.workspaceBytes() - 1) == null);
    try std.testing.expect(schedule.select(true, 275, 32, p.workspaceBytes()) != null);
    try std.testing.expect(schedule.select(true, 1024, 48, budget) != null);
    // 28 chunks at 32 independent heads used to fit the 18-plane
    // estimate but exceed the cap with FP32 staging.
    try std.testing.expect(schedule.select(true, 1792, 32, budget) == null);
    try std.testing.expect(schedule.select(true, 4096, 48, budget) == null);
}

test "GLiDE CUDA focused test closure" {
    _ = @import("architectures/session_factory.zig");
    _ = @import("models/load_plan.zig");
    _ = @import("finetune/glide_training.zig");
    _ = @import("finetune/glide_adapters.zig");
    _ = @import("finetune/decider_training.zig");
    _ = @import("pipelines/glide_images.zig");
    _ = @import("ops/cuda/cuda_compute.zig");
    _ = @import("ops/cuda/families/qwen35/glide/delta.zig");
}

// The suite's filters drop the closure above, and with it the imports'
// tests; this closure's name passes the LightOnOCR-3 suite's filter.
test "LightOnOCR3 focused test closure" {
    _ = @import("architectures/qwen3vl_projector.zig");
    _ = @import("architectures/gpt.zig");
    _ = @import("execution/planned_batch.zig");
    _ = @import("plan/root.zig");
    _ = @import("ops/cuda/cuda_compute.zig");
}

test "GLiDE CUDA decoder training row sums retain the small residual in the reference warp order" {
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
        try cb.glinerBoundaryDownload(output, &means);
        for (means) |m| try std.testing.expectEqual(@as(f32, if (order == .descending) 1.0 / 2048.0 else 0), m);
    }
}

test "GLiDE CUDA offloaded NF4 expansion and adapter widening match the host decoder" {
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
    var staging = try @import("ops/cuda/offloaded_nf4.zig").initStaging(device.backend);
    defer staging.deinit(device.backend);
    try std.testing.expectEqual(bytes, try device.backend.insertOffloadedNf4Staged("staged", &weight, &staging));
    const staged = device.backend.offloaded_nf4.get("staged").?.compressed;
    try std.testing.expectEqualSlices(u8, reference.codes, staged.codes);
    try std.testing.expectEqualSlices(f32, reference.scales, staged.scales);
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

test "GLiDE CUDA NF4 uses host conversion with a CUDA 12 driver" {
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

test "GLiDE CUDA cuDNN vision attention preserves BSHD positions and noncausal weights" {
    const std = @import("std");
    const a = std.testing.allocator;
    var device = try @import("graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    if (device.backend.ctx.info.compute_major != 12 or device.backend.ctx.info.compute_minor != 1) return error.SkipZigTest;
    device.backend.glide.gb10_vision_attention = true;
    const cb = device.backend.computeBackend();
    const rows = 288;
    const heads = 16;
    const dim = 72;
    const count = rows * heads * dim;
    const source = try a.alloc(f32, 3 * count);
    defer a.free(source);
    const q = source[0..count];
    const k = source[count .. 2 * count];
    const v = source[2 * count ..];
    for (0..rows) |row| for (0..heads) |head| for (0..dim) |lane| {
        const at = (row * heads + head) * dim + lane;
        q[at] = @as(f32, @floatFromInt((row * 7 + head * 3 + lane * 11) % 19)) / 8 - 1;
        k[at] = @as(f32, @floatFromInt((row * 13 + head + lane * 5) % 17)) / 8 - 1;
        v[at] = @as(f32, @floatFromInt(((row + lane) * (head + 3) + row / 9) % 23)) / 8 - 1;
    };
    const tq = try cb.fromFloat32Shape(q, &.{ rows, heads * dim });
    defer cb.free(tq);
    const tk = try cb.fromFloat32Shape(k, &.{ rows, heads * dim });
    defer cb.free(tk);
    const tv = try cb.fromFloat32Shape(v, &.{ rows, heads * dim });
    defer cb.free(tv);
    const out = try cb.scaledDotProductAttentionQwen3VlVision(tq, tk, tv, 1, rows, heads, dim);
    defer cb.free(out);
    const vendor = device.backend.embedding_gemma2.cudnn orelse {
        if (@import("antfly_platform").env.getenv("ANTFLY_INFERENCE_CUDA_CUDNN_LIBRARY") != null) return error.CudnnUnavailable;
        return error.SkipZigTest;
    };
    try std.testing.expectEqual(1, vendor.stats().vision_executes);
    const actual = try cb.toFloat32(out, a);
    defer a.free(actual);
    for ([_]usize{ 0, 135, rows - 1 }) |row| for ([_]usize{ 0, 7, heads - 1 }) |head| {
        const first = (row * heads + head) * dim;
        var result: [dim]f64 = @splat(0);
        var total: f64 = 0;
        for (0..rows) |other| {
            const next = (other * heads + head) * dim;
            var score: f64 = 0;
            for (0..dim) |lane| score += @as(f64, q[first + lane]) * k[next + lane];
            const weight = @exp(score / @sqrt(@as(f64, dim)));
            total += weight;
            for (0..dim) |lane| result[lane] += weight * v[next + lane];
        }
        for (result, actual[first..][0..dim]) |expected, value| try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected / total)), value, 0.004);
    };
}

test "Decider CUDA v1.2 joint token and probability parity" {
    try deciderParity(.cuda);
}

test "Decider Metal focused test closure" {
    _ = @import("ops/metal/gated_delta_core.zig");
}

test "Decider Metal v1.2 joint token and probability parity" {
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
    const fixture = env.getenv("ANTFLY_DECIDER_REFERENCE") orelse return error.MissingGlideFixture;
    const pipeline = @import("pipelines/glide.zig");
    const glide = @import("models/glide.zig");
    const files = @import("util/c_file.zig");
    const backends = @import("backends/backends.zig");
    const gpa = std.heap.c_allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { request: std.json.Value, ids: []const i32, markers: []const usize, logits: []const []const f32 };
    const cases = try std.json.parseFromSliceLeaky([]Case, a, try files.readFileMax(a, fixture, 1 << 24), .{});
    try std.testing.expect(cases.len > 0);
    var config = try glide.loadDecisionConfig(a, dir);
    defer config.deinit(a);
    try std.testing.expect(config.joint);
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
        for (case.markers) |marker| try std.testing.expectEqual(glide.marker_id, ids[marker]);
    }
    var manager = backends.SessionManager.initWithIo(gpa, std.testing.io);
    const preferred = [_]@TypeOf(backend){backend};
    manager.preferred_backends = &preferred;
    manager.required_backend = backend;
    const session = try manager.loadModel(dir);
    defer session.close();
    // Only the short middle state fits all three questions. The other two
    // split into [1,2] and sort in reverse item order within both groups.
    const split_states = [_][]const u8{ "Our servers crashed and all customers are offline. Please help now!", "Thanks!", "I need a refund." };
    try std.testing.expectEqual(3, questions.len);
    try std.testing.expectEqual(questions[0].options.len, questions[2].options.len);
    const short = try pipeline.execute(a, gpa, session, tok, &config, split_states[1..2], questions, null, .{});
    const split = try pipeline.execute(a, gpa, session, tok, &config, &split_states, questions, null, .{ .max_input_tokens = short.prompt_tokens });
    try std.testing.expectEqual(3, split.execution_chunks);
    try std.testing.expectEqual(split_states.len * questions.len, split.probabilities.len);
    // Compare each chunk with an independent request using exactly its own
    // questions. Unsplit logits can differ because full attention is joint.
    var total_tokens: usize = 0;
    for (0..split_states.len) |item| {
        var tokens: usize = 0;
        var start: usize = 0;
        while (start < questions.len) {
            const end = if (item != 1 and start == 0) @as(usize, 1) else questions.len;
            const reference = if (item == 1) short else try pipeline.execute(a, gpa, session, tok, &config, split_states[item..][0..1], questions[start..end], null, .{ .split_joint = false });
            tokens += reference.prompt_tokens;
            for (reference.probabilities, start..) |want, q| {
                const got = split.probabilities[item * questions.len + q];
                try std.testing.expectEqual(want.len, got.len);
                for (want, got) |p, actual| try std.testing.expectApproxEqAbs(p, actual, 0.01);
            }
            start = end;
        }
        try std.testing.expectEqual(tokens, split.item_tokens[item]);
        total_tokens += tokens;
    }
    try std.testing.expectEqual(total_tokens, split.prompt_tokens);
    try std.testing.expectError(error.InferenceInputTokensExceeded, pipeline.prepare(a, gpa, session, tok, &config, states[0..1], questions, null, .{
        .max_input_tokens = cases[0].ids.len - 1,
        .split_joint = false,
    }));
    try std.testing.expectError(error.InferenceInputTokensExceeded, pipeline.prepare(a, gpa, session, tok, &config, states, questions, null, .{ .max_input_tokens = 1 }));
    for ([_]usize{ 1, pipeline.default_token_budget }) |budget| {
        const result = try pipeline.execute(a, gpa, session, tok, &config, states, questions, null, .{ .token_budget = budget });
        // Joint serving must update the same geometry that retires idle
        // CUDA buffers when switching from single rows to a padded batch.
        if (budget == 1 or result.execution_chunks == 1) {
            var cb = try @import("architectures/session_factory.zig").getComputeBackend(session, gpa);
            defer cb.deinit();
            const compute: *@import("ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            const longest = std.mem.max(usize, result.item_tokens);
            const batch = if (budget == 1) @as(usize, 1) else states.len;
            const real = if (budget == 1) longest else result.prompt_tokens;
            try std.testing.expectEqual([3]usize{ batch, longest, real }, compute.glide.request_shape orelse return error.MissingReadoutShape);
        }
        var max_error: f64 = 0;
        var flips: usize = 0;
        for (cases, 0..) |case, i| {
            try std.testing.expectEqual(case.ids.len, result.item_tokens[i]);
            for (case.logits, questions, 0..) |values, question, j| {
                const expected = try a.alloc(f64, values.len);
                try glide.optionProbabilities(values, values.len, config.temperature, expected);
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
                // `ANTFLY_GLIDE_TRACE=1` prints each request's host stages.
                glide.trace.begin();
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

test "GLiDE CUDA resident masked cross entropy matches the host loss and gradients across batches" {
    const std = @import("std");
    const train = @import("finetune/glide_training.zig");
    const Batches = @import("finetune/cuda_masked_cross_entropy.zig").Batches;
    const a = std.testing.allocator;
    var device = try @import("graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    const cb = device.backend.computeBackend();
    const features = [_]f32{ 1, 2, 3, 4, 5, 6 };
    const temp = 0.73;
    for ([_]usize{ 3, 32, 33, 255 }) |width| {
        const labels = [_]train.Label{
            .{ .options = 2, .target = 0, .distribution = &.{ 0.75, 0.25 } },
            .{ .options = width, .target = width - 1 },
            .{ .options = 3, .target = 2, .distribution = &.{ 0, 0.125, 0.875 } },
        };
        const scores = try a.alloc(f32, 3 * width);
        defer a.free(scores);
        @memset(scores, std.math.nan(f32));
        scores[0] = 1000;
        scores[1] = -1000;
        for (scores[width .. 2 * width + 3], 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 19)) / 7;
        for ([_]usize{ 0, Batches.cache_limit }) |budget| {
            var batches = try Batches.init(a, &cb, &features, &labels, width, 2, temp, budget);
            defer batches.deinit();
            for ([_]usize{ 0, 2, 0 }) |start| {
                const batch = try batches.get(start);
                defer batch.deinit(&cb);
                const x = try cb.toFloat32(batch.x, a);
                defer a.free(x);
                try std.testing.expectEqualSlices(f32, features[start * 2 ..][0 .. batch.rows * 2], x);
                const values = scores[start * width ..][0 .. batch.rows * width];
                const logits = try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = values, .shape = &.{ @intCast(batch.rows), @intCast(width) } } }, .{});
                defer cb.free(logits);
                const expected = try a.alloc(f32, values.len);
                defer a.free(expected);
                const reference = try train.objective(values, width, labels[start..][0..batch.rows], temp, expected);
                const loss = try batches.lossAndVjp(batch, logits);
                try std.testing.expectApproxEqAbs(reference.nll, loss, 1e-11);
                const actual = try cb.toFloat32(batch.dy, a);
                defer a.free(actual);
                for (expected, actual) |e, v| {
                    if (e == 0) try std.testing.expectEqual(e, v) else try std.testing.expectApproxEqAbs(e, v, 1e-7);
                }
            }
        }
    }
    const labels = [_]train.Label{.{ .options = 2, .target = 1 }};
    var batches = try Batches.init(a, &cb, &features, &labels, 2, 1, temp, Batches.cache_limit);
    defer batches.deinit();
    const batch = try batches.get(0);
    defer batch.deinit(&cb);
    const bad = try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = &.{ 0, -std.math.inf(f32) }, .shape = &.{ 1, 2 } } }, .{});
    defer cb.free(bad);
    try std.testing.expectError(error.NonFiniteTrainingUpdate, batches.lossAndVjp(batch, bad));
    try std.testing.expectError(error.InvalidTeacherDistribution, Batches.init(a, &cb, &features, &.{.{ .options = 2, .target = 1, .distribution = &.{ 0.5, 0.9 } }}, 2, 1, temp, Batches.cache_limit));
}

test "GLiDE CUDA frozen training prefix excludes trainables and reuses only matching features" {
    const std = @import("std");
    const ml = @import("ml").graph;
    const ops = @import("ops/ops.zig");
    const Input = @import("graph/interpreter.zig").RuntimeInput;
    const Prefix = @import("graph/seeded_training.zig").FrozenPrefix;
    const a = std.testing.allocator;
    var g = ml.Graph.init(a);
    defer g.deinit();
    var b = ml.Builder.init(&g);
    const shape = ml.Shape.init(.f32, &.{1});
    const x = try b.parameter("x", shape);
    const w = try b.parameter("w", shape);
    const frozen = try b.add(x, x);
    const y = try b.mul(frozen, w);
    try g.markOutput(y);

    // Exercise the real lowering, runtime binding and cache accounting even
    // on workers without a GPU. Each tensor in this tiny program is a scalar.
    const Scalar = struct {
        adds: usize = 0,
        fn kind(_: *anyopaque) ops.BackendKind {
            return .cuda;
        }
        fn create(v: f32) !ops.CT {
            const ptr = try std.testing.allocator.create(f32);
            ptr.* = v;
            return @ptrCast(ptr);
        }
        fn value(t: ops.CT) f32 {
            return @as(*f32, @ptrCast(@alignCast(t))).*;
        }
        fn free(_: *anyopaque, t: ops.CT) void {
            std.testing.allocator.destroy(@as(*f32, @ptrCast(@alignCast(t))));
        }
        fn snapshot(_: *anyopaque, t: ops.CT, _: []const i32) anyerror!ops.CT {
            return create(value(t));
        }
        fn execute(raw: *anyopaque, op: *const ops.resident_program.Instruction, inputs: []const ops.CT, _: ops.resident_program.Limits, _: ?@import("execution_control.zig").InferenceExecutionControl) anyerror!ops.CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (op.op == .reshape) return create(value(inputs[0]));
            if (op.op != .add) return error.UnexpectedInstruction;
            self.adds += 1;
            return create(value(inputs[0]) + value(inputs[1]));
        }
    };
    var scalar = Scalar{};
    var vtable: ops.ComputeBackend.VTable = undefined;
    vtable.backendKind = Scalar.kind;
    vtable.residentTrainingInstruction = Scalar.execute;
    vtable.snapshotTensorShape = Scalar.snapshot;
    vtable.freeTensor = Scalar.free;
    const cb = ops.ComputeBackend{ .ptr = &scalar, .vtable = &vtable };
    const limits = @import("graph/resident_training_program.zig").Limits{ .max_batch_dispatches = 0 };
    try std.testing.expectError(error.TrainablePrefixDependency, Prefix.init(a, &cb, &g, &.{y}, &.{w}, limits, 8));
    var prefix = try Prefix.init(a, &cb, &g, &.{frozen}, &.{w}, limits, 8);
    defer prefix.deinit();
    for ([_]u8{ 1, 2, 1, 3, 2 }) |key| {
        var inputs: std.ArrayList(Input) = .empty;
        defer inputs.deinit(a);
        var feature: f32 = @floatFromInt(key);
        try inputs.append(a, .{ .node_id = x, .value = @ptrCast(&feature) });
        if (key == 3) {
            try std.testing.expectError(error.ResourceLimitExceeded, prefix.bind(@splat(key), &inputs));
            continue;
        }
        try prefix.bind(@splat(key), &inputs);
        try std.testing.expectEqual(1, inputs.items.len);
        try std.testing.expectEqual(prefix.parameters[0], inputs.items[0].node_id);
        try std.testing.expectEqual(2 * feature, Scalar.value(inputs.items[0].value));
    }
    try std.testing.expectEqual(2, scalar.adds);
}
