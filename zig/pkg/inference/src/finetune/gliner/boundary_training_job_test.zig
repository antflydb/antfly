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
const job = @import("boundary_training_job.zig");
const bundle = @import("../../models/gliner_boundary_bundle.zig");
const sources = @import("boundary_training_source.zig");
const files = @import("../../runtime/file_snapshot.zig");
const memory = @import("../../runtime/tier/memory.zig");
const compat = @import("../../io/compat.zig");
const Execution = @import("../seeded_gradient_trainer.zig").Execution;
const mib = 1024 * 1024;

fn pin(value: std.json.Value) !bundle.Digest {
    const size = value.object.get("size_bytes").?.integer;
    const digest = value.object.get("sha256").?.string;
    if (size < 0 or digest.len != 64) return error.InvalidTestFixture;
    return .{ .size_bytes = @intCast(size), .sha256 = digest[0..64].* };
}

test "boundary training job published small heads matches uninterrupted durable resume and portable source reload" {
    try built_architectures.skipUnless(.gliner);
    const source_path = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_TRAINING_JOB_MODEL_DIR") orelse return error.SkipZigTest;
    try publishedSmallHeads(source_path, .native);
}

test "boundary training job resident Metal published small heads matches uninterrupted durable resume and portable source reload" {
    try built_architectures.skipUnless(.gliner);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    const source_path = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_TRAINING_JOB_METAL_MODEL_DIR") orelse return error.SkipZigTest;
    try publishedSmallHeads(source_path, .resident_metal);
}

fn publishedSmallHeads(source_path: []const u8, execution: Execution) !void {
    return publishedSmall(source_path, execution, .heads);
}

fn publishedSmall(source_path: []const u8, execution: Execution, mode: @import("boundary_run.zig").Mode) !void {
    const a = std.testing.allocator;
    const io = compat.io();
    const manifest_bytes = try files.read(a, io, compat.cwd(), "testdata/gliner25/training_job_small_v1/manifest.json", 64 * 1024, null);
    defer a.free(manifest_bytes);
    var manifest = try std.json.parseFromSlice(std.json.Value, a, manifest_bytes, .{});
    defer manifest.deinit();
    const model_files = manifest.value.object.get("model_reference").?.object.get("files").?.object;
    const expected = bundle.Identity{ .backbone = .small, .precision = .fp32, .weight = try pin(model_files.get("model.safetensors").?), .sidecars = .{
        try pin(model_files.get("config.json").?), try pin(model_files.get("encoder_config/config.json").?), try pin(model_files.get("tokenizer.json").?), try pin(model_files.get("tokenizer_config.json").?),
    } };
    const train_path = try compat.cwd().realPathFileAlloc(io, "testdata/gliner25/training_job_small_v1/train.jsonl", a);
    defer a.free(train_path);
    const validation_path = try compat.cwd().realPathFileAlloc(io, "testdata/gliner25/training_job_small_v1/validation.jsonl", a);
    defer a.free(validation_path);
    var temporary = std.testing.tmpDir(.{});
    defer temporary.cleanup();
    const relative = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{temporary.sub_path});
    defer a.free(relative);
    const parent = try compat.cwd().realPathFileAlloc(io, relative, a);
    defer a.free(parent);
    const full_path = try std.fs.path.join(a, &.{ parent, "uninterrupted" });
    defer a.free(full_path);
    const pause_path = try std.fs.path.join(a, &.{ parent, "paused" });
    defer a.free(pause_path);
    const resume_path = try std.fs.path.join(a, &.{ parent, "resumed" });
    defer a.free(resume_path);
    const rejected_path = try std.fs.path.join(a, &.{ parent, "rejected" });
    defer a.free(rejected_path);
    var config = job.Config{
        .version = 1,
        .source_dir = source_path,
        .train_file = train_path,
        .calibration_file = validation_path,
        .output_dir = full_path,
        .expected_source = expected,
        .execution = execution,
        .run = .{ .mode = mode, .epochs = 2, .batch_size = 1, .accumulation = 2, .scheduler = .constant, .seed = 42, .shuffle = false, .warmup_steps = 0 },
        .memory = .{ .host_bytes = 512 * mib, .backend_bytes = 512 * mib, .combined_bytes = 2 * 1024 * mib, .optimizer_state_bytes = 256 * mib, .optimizer_transaction_bytes = 256 * mib },
        .source_limits = .{ .max_auxiliary_bytes = 128 * mib },
        .dataset_limits = .{ .max_file_bytes = mib, .max_host_bytes = 32 * mib },
        .timeout_seconds = 600,
    };
    if (execution.isResident()) {
        config.memory.backend_bytes = 1024 * mib;
        config.memory.backend_metadata_bytes = 64 * mib;
        config.memory.combined_bytes = 3 * 1024 * mib;
    }
    if (mode == .full) {
        config.memory = .{};
        // This fixture is the small model. Keep its host envelope below the
        // multilingual default, including when checkpoints use a RAM-backed
        // filesystem. The normal live-memory admission check still applies.
        // Atomic restore holds current state, staged state and checkpoint
        // bytes together; its measured host payload exceeds 3 GiB.
        config.memory.host_bytes = 5 * 1024 * mib;
        config.training_limits.differentiation.max_tape_bytes = 2 * 1024 * mib;
        config.training_limits.resident.program.max_working_bytes = 2 * 1024 * mib;
    }
    var admission = memory.AdmissionController{};
    defer admission.deinit();
    const uninterrupted = try job.execute(a, io, config, &admission, .{}, null);
    try std.testing.expectEqual(.complete, uninterrupted.status);
    try std.testing.expectEqual(@as(u64, 2), uninterrupted.identity.optimizer_step);
    try std.testing.expectEqual(@as(u64, 4), uninterrupted.identity.microbatch_step);
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().backendTotalBytes());
    // Only the result's immutable hashes/identity are needed for comparison.
    // Release the full-model reference files before creating the paused copy,
    // so RAM-backed checkpoint storage does not compete with atomic restore.
    if (mode == .full) try compat.cwd().deleteTree(io, full_path);
    config.output_dir = pause_path;
    const paused = try job.execute(a, io, config, &admission, .{ .stop_after_microbatches = 1 }, null);
    try std.testing.expectEqual(.paused, paused.status);
    try std.testing.expectEqual(@as(u32, 1), paused.accumulated_microbatches);
    try std.testing.expect(paused.portable_model == null);
    const paused_result_path = try std.fs.path.join(a, &.{ pause_path, "result.json" });
    defer a.free(paused_result_path);
    const paused_bytes = try files.read(a, io, compat.cwd(), paused_result_path, 64 * 1024, null);
    defer a.free(paused_bytes);
    var paused_disk = try std.json.parseFromSlice(job.Result, a, paused_bytes, .{});
    defer paused_disk.deinit();
    try std.testing.expectEqual(paused, paused_disk.value);
    const checkpoint_path = try std.fs.path.join(a, &.{ pause_path, "latest.safetensors" });
    defer a.free(checkpoint_path);
    config.resume_from = checkpoint_path;
    config.output_dir = rejected_path;
    config.expected_restore_state_sha256 = @splat(0);
    try std.testing.expectError(error.TrainingRestoreStateMismatch, job.execute(a, io, config, &admission, .{}, null));
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().backendTotalBytes());
    config.output_dir = resume_path;
    config.expected_restore_state_sha256 = paused.state_sha256;
    const resumed = try job.execute(a, io, config, &admission, .{}, null);
    try std.testing.expectEqual(.complete, resumed.status);
    try std.testing.expectEqual(uninterrupted.identity, resumed.identity);
    try std.testing.expectEqual(uninterrupted.run_fingerprint, resumed.run_fingerprint);
    try std.testing.expectEqual(uninterrupted.state_sha256, resumed.state_sha256);
    try std.testing.expectEqual(uninterrupted.portable_model.?.weights, resumed.portable_model.?.weights);
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), admission.snapshot().backendTotalBytes());
    const model_path = try std.fs.path.join(a, &.{ resume_path, "model" });
    defer a.free(model_path);
    const reloaded = try sources.Source.open(a, io, model_path, .{}, null);
    defer reloaded.deinit();
    try std.testing.expectEqual(resumed.portable_model.?.weights, reloaded.identity.weight);
    try std.testing.expectEqual(expected.sidecars, reloaded.identity.sidecars);
    try std.testing.expectEqual(@as(usize, 334), reloaded.parameters.len);
    try std.testing.expect(!std.meta.eql(expected.weight, reloaded.identity.weight));
    std.debug.print("boundary real small {s} job ({s}): four microbatches, two updates; resumed state/model exact; model_sha256={s}; state_sha256={s}\n", .{ @tagName(mode), @tagName(execution), resumed.portable_model.?.weights.sha256, std.fmt.bytesToHex(resumed.state_sha256, .lower) });
}

test "boundary training job regional numeric limits preserve semantics and enclosing admission" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const parsed = try std.json.parseFromSlice(job.Config, a,
        \\{"version":1,"source_dir":"/tmp/source","train_file":"/tmp/train.jsonl","output_dir":"/tmp/new-run","run":{"mode":"full"},"attention_profile":"replay_tiled_v1","activation_profile":"layer_recompute_v1","training_limits":{"max_recomputed_batch_scratch_bytes":33554432,"step":{"recomputation":{"max_plan_host_bytes":67108864,"max_compile_bytes":2147483648,"max_host_bytes":2147483648,"max_backend_bytes":4294967296},"replay":{"max_host_bytes":16777216,"max_mask_bytes":8388608,"max_explicit_bytes":134217728}}}}
    , .{});
    defer parsed.deinit();
    try job.validate(parsed.value);
    const mapped = try job.trainerLimits(parsed.value);
    try std.testing.expectEqual(@as(usize, 32 * mib), mapped.max_recomputed_batch_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 64 * mib), mapped.step.recomputation.max_plan_host_bytes);
    try std.testing.expectEqual(@as(usize, 2 * 1024 * mib), mapped.step.recomputation.max_compile_bytes);
    try std.testing.expectEqual(@as(usize, 8 * mib), mapped.step.replay.max_mask_bytes);
    try std.testing.expectEqual(parsed.value.memory.host_bytes, mapped.max_host_bytes);
    try std.testing.expectEqual(parsed.value.memory.backend_bytes, mapped.max_backend_bytes);
    try std.testing.expectEqual(parsed.value.memory.optimizer_transaction_bytes, mapped.optimizer.max_transaction_bytes);
    var defaults = parsed.value;
    defaults.training_limits = .{};
    const legacy = try job.trainerLimits(defaults);
    const native_defaults = @import("boundary_native_trainer.zig").Limits{};
    try std.testing.expectEqual(native_defaults.max_recomputed_batch_scratch_bytes, legacy.max_recomputed_batch_scratch_bytes);
    try std.testing.expectEqual(native_defaults.step.recomputation, legacy.step.recomputation);
    try std.testing.expectEqual(native_defaults.step.replay, legacy.step.replay);
    try std.testing.expectEqual(parsed.value.run, defaults.run);
    try std.testing.expectEqual(parsed.value.attention_profile, defaults.attention_profile);
    try std.testing.expectEqual(parsed.value.activation_profile, defaults.activation_profile);
    try std.testing.expectEqual(parsed.value.execution, defaults.execution);
    const admitted = try job.admissionBytes(parsed.value, 512 * mib);
    try std.testing.expectEqual(admitted, try job.admissionBytes(defaults, 512 * mib));
    var raised = parsed.value;
    raised.training_limits = @import("boundary_training_limits.zig").hard;
    try std.testing.expectEqual(admitted, try job.admissionBytes(raised, 512 * mib));
    raised.memory.combined_bytes = admitted - 1;
    try std.testing.expectError(error.BoundaryTrainingRunLimitExceeded, job.admissionBytes(raised, 512 * mib));
}

test "boundary training job CUDA published small heads durable resume and portable reload" {
    try built_architectures.skipUnless(.gliner);
    try @import("../../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const source = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_TRAINING_JOB_CUDA_MODEL_DIR") orelse return error.SkipZigTest;
    try publishedSmallHeads(source, .resident_cuda);
}

test "boundary training job CUDA published full small durable resume and portable reload" {
    try built_architectures.skipUnless(.gliner);
    try @import("../../graph/resident_training_fixture.zig").CudaDevice.requireAvailable();
    const source = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_TRAINING_JOB_CUDA_FULL_MODEL_DIR") orelse return error.SkipZigTest;
    try publishedSmall(source, .resident_cuda, .full);
}

// Opt-in (`ANTFLY_GLINER25_TRAINING_TIMING_MODEL_DIR`, the published small
// model): the heads and full jobs on the device backend directly and through a
// plan. Each arm runs the job at two lengths; the difference over the extra
// microbatches is the step time without source loading and export. Arms
// alternate and the planned run must end in the direct run's exact state.
// Device jobs now always run on a plan (`Execution.onPlan`), so the
// `resident_*` arm is a second planned arm; the direct numbers are recorded
// in plan-execution.md ("Training on plans, S2 round 5").
test "boundary training job small timing planned vs direct" {
    try built_architectures.skipUnless(.gliner);
    const source_path = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_TRAINING_TIMING_MODEL_DIR") orelse return error.SkipZigTest;
    const build_options = @import("build_options");
    const direct: Execution = if (build_options.enable_cuda) .resident_cuda else if (build_options.enable_metal) .resident_metal else return error.SkipZigTest;
    const planned: Execution = if (direct == .resident_cuda) .planned_cuda else .planned_metal;
    const long_epochs: u32 = @intCast(@import("antfly_platform").env.getenvUsize("ANTFLY_GLINER25_TRAINING_TIMING_EPOCHS") orelse 12);
    for ([_]@import("boundary_run.zig").Mode{ .heads, .full }) |mode| {
        var times: [2][2][3]u64 = undefined;
        var states: [2][2][32]u8 = undefined;
        for (0..3) |rep| for ([_]u32{ 2, long_epochs }, 0..) |epochs, length| for ([_]Execution{ direct, planned }, 0..) |execution, arm| {
            const start = @import("antfly_platform").time.monotonicNs();
            const result = try timedJob(source_path, execution, mode, epochs);
            times[length][arm][rep] = @import("antfly_platform").time.monotonicNs() - start;
            if (rep == 0) states[length][arm] = result;
        };
        for (0..2) |length| try std.testing.expectEqual(states[length][0], states[length][1]);
        var per: [2]f64 = undefined;
        for (0..2) |arm| {
            var deltas: [3]u64 = undefined;
            for (&deltas, 0..) |*d, rep| d.* = times[1][arm][rep] -| times[0][arm][rep];
            std.mem.sort(u64, &deltas, {}, std.sort.asc(u64));
            per[arm] = @as(f64, @floatFromInt(deltas[1])) / @as(f64, @floatFromInt(2 * (long_epochs - 2))) / 1e6;
        }
        std.debug.print("gliner25_training_timing mode={s} backend={s} microbatches={d}..{d} direct_ms_per_microbatch={d:.3} planned_ms_per_microbatch={d:.3} state={s}\n", .{ @tagName(mode), @tagName(direct.backendKind()), 4, 2 * long_epochs, per[0], per[1], std.fmt.bytesToHex(states[1][0], .lower) });
    }
}

fn timedJob(source_path: []const u8, execution: Execution, mode: @import("boundary_run.zig").Mode, epochs: u32) ![32]u8 {
    const a = std.testing.allocator;
    const io = compat.io();
    const manifest_bytes = try files.read(a, io, compat.cwd(), "testdata/gliner25/training_job_small_v1/manifest.json", 64 * 1024, null);
    defer a.free(manifest_bytes);
    var manifest = try std.json.parseFromSlice(std.json.Value, a, manifest_bytes, .{});
    defer manifest.deinit();
    const model_files = manifest.value.object.get("model_reference").?.object.get("files").?.object;
    const expected = bundle.Identity{ .backbone = .small, .precision = .fp32, .weight = try pin(model_files.get("model.safetensors").?), .sidecars = .{
        try pin(model_files.get("config.json").?), try pin(model_files.get("encoder_config/config.json").?), try pin(model_files.get("tokenizer.json").?), try pin(model_files.get("tokenizer_config.json").?),
    } };
    const train_path = try compat.cwd().realPathFileAlloc(io, "testdata/gliner25/training_job_small_v1/train.jsonl", a);
    defer a.free(train_path);
    var temporary = std.testing.tmpDir(.{});
    defer temporary.cleanup();
    const relative = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{temporary.sub_path});
    defer a.free(relative);
    const parent = try compat.cwd().realPathFileAlloc(io, relative, a);
    defer a.free(parent);
    const output = try std.fs.path.join(a, &.{ parent, "run" });
    defer a.free(output);
    var config = job.Config{
        .version = 1,
        .source_dir = source_path,
        .train_file = train_path,
        .output_dir = output,
        .expected_source = expected,
        .execution = execution,
        .run = .{ .mode = mode, .epochs = epochs, .batch_size = 1, .accumulation = 2, .scheduler = .constant, .seed = 42, .shuffle = false, .warmup_steps = 0 },
        .dataset_limits = .{ .max_file_bytes = mib, .max_host_bytes = 32 * mib },
        .timeout_seconds = 1800,
    };
    if (mode == .full) {
        config.training_limits.differentiation.max_tape_bytes = 2 * 1024 * mib;
        config.training_limits.resident.program.max_working_bytes = 2 * 1024 * mib;
    }
    var admission = memory.AdmissionController{};
    defer admission.deinit();
    const result = try job.execute(a, io, config, &admission, .{}, null);
    try std.testing.expectEqual(.complete, result.status);
    return result.state_sha256;
}

const built_architectures = @import("../../architectures/built.zig");
