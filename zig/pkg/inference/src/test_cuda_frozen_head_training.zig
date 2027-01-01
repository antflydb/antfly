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
const Context = @import("ops/cuda/context.zig").CudaContext;
const Blas = @import("ops/cuda/cublaslt.zig").CublasLt;
const cuda = @import("ops/cuda/buffer.zig");
const training = @import("finetune/frozen_head_lora_cuda.zig");
const Loss = @import("ops/cuda/softcapped_cross_entropy.zig").Module;

comptime {
    _ = @import("qwen4_train.zig");
}

const hidden = 16;
const vocab = 16;
const rank = 2;
const rows = 3;
const cap = 4.0;

fn putBf16(dst: *u16, value: f32) void {
    dst.* = @truncate(@as(u32, @bitCast(value)) >> 16);
}

fn bf16(value: u16) f64 {
    const bits: u32 = @as(u32, value) << 16;
    return @as(f32, @bitCast(bits));
}

fn nll(input: []const u16, head: []const u16, a: []const f32, b: []const f32, targets: []const u32, softcap: bool) f64 {
    var loss: f64 = 0;
    for (targets, 0..) |target, row| {
        var logits: [vocab]f64 = undefined;
        var z: [rank]f64 = @splat(0);
        for (&z, 0..) |*sum, r| {
            for (0..hidden) |i| sum.* += bf16(input[row * hidden + i]) * a[r * hidden + i];
        }
        for (&logits, 0..) |*logit, label| {
            var base: f64 = 0;
            for (0..hidden) |i| base += bf16(head[label * hidden + i]) * bf16(input[row * hidden + i]);
            for (z, 0..) |value, r| base += value * b[label * rank + r];
            logit.* = if (softcap) cap * std.math.tanh(base / cap) else base;
        }
        var total: f64 = 0;
        for (logits) |logit| total += @exp(logit);
        loss += @log(total) - logits[target];
    }
    return loss / @as(f64, @floatFromInt(targets.len));
}

test "CUDA frozen vocabulary LoRA gradients match finite differences" {
    try checkGradients(true);
    try checkGradients(false);
}

fn checkGradients(softcap: bool) !void {
    const allocator = std.testing.allocator;
    const compute = try @import("ops/cuda/cuda_compute.zig").CudaCompute.create(std.testing.allocator);
    var compute_backend = compute.computeBackend();
    defer compute_backend.deinit();
    const ctx = &compute.ctx;
    var blas = try Blas.openWithAllocator(allocator, ctx);
    defer blas.deinit();
    var input: [rows * hidden]u16 = undefined;
    var head: [vocab * hidden]u16 = undefined;
    for (&input, 0..) |*v, i| putBf16(v, @as(f32, @floatFromInt(@as(i32, @intCast(i % 11)) - 5)) / 8);
    for (&head, 0..) |*v, i| putBf16(v, @as(f32, @floatFromInt(@as(i32, @intCast(i % 13)) - 6)) / 16);
    var device_head = try cuda.DeviceBuffer.alloc(ctx, @sizeOf(@TypeOf(head)));
    defer device_head.free(ctx);
    var device_input = try cuda.DeviceBuffer.alloc(ctx, @sizeOf(@TypeOf(input)));
    defer device_input.free(ctx);
    try device_head.copyFromHost(ctx, std.mem.asBytes(&head));
    try device_input.copyFromHost(ctx, std.mem.asBytes(&input));
    try ctx.synchronize();
    var loss: Loss = .{};
    defer loss.deinit(ctx);
    const targets = [_]u32{ 1, 4, 9 };
    var batch = try training.Batch.init(ctx, &loss, device_input, &targets, hidden, vocab);
    defer batch.deinit(ctx);
    var widened: cuda.DeviceBuffer = .{};
    defer widened.free(ctx);
    if (!softcap) {
        widened = try cuda.DeviceBuffer.alloc(ctx, head.len * 4);
        try loss.convertBf16(ctx, widened, device_head, head.len);
    }
    var trainer = try training.Trainer.initWithProjection(allocator, compute, &blas, if (softcap) device_head else widened, hidden, vocab, rank, rows, if (softcap) .{ .softcapped_bf16 = cap } else .uncapped_f32, 7);
    defer trainer.deinit();

    // Norm reductions reuse the BLAS workspace. An extra gradient can
    // span several chunks, and must not overwrite the two head norms.
    const extra_values = try allocator.alloc(f32, 65537);
    defer allocator.free(extra_values);
    @memset(extra_values, 0);
    extra_values[0] = 3;
    extra_values[65536] = 4;
    var extra = try cuda.DeviceBuffer.alloc(ctx, extra_values.len * 4);
    defer extra.free(ctx);
    try extra.copyFromHost(ctx, std.mem.sliceAsBytes(extra_values));
    try trainer.a.gradient.copyFromHost(ctx, std.mem.sliceAsBytes(extra_values)[0..trainer.a.gradient.len]);
    try trainer.b.gradient.copyFromHost(ctx, std.mem.sliceAsBytes(extra_values)[0..trainer.b.gradient.len]);
    trainer.norm_plan.enabled = false;
    const initial_norms = try trainer.gradientNorms(extra);
    trainer.norm_plan.enabled = true;
    try std.testing.expectEqualDeep(initial_norms, try trainer.gradientNorms(extra));
    extra_values[0] = 0;
    try extra.copyFromHost(ctx, std.mem.sliceAsBytes(extra_values));
    try std.testing.expectEqual(@as(f64, 4), (try trainer.gradientNorms(extra)).extra);
    try std.testing.expectEqual(1, trainer.norm_plan.replays);
    try std.testing.expectEqual(@as(f64, 0), (try trainer.gradientNorms(try extra.borrowRange(0, 4))).extra);
    try std.testing.expectEqual(@as(f64, 4), (try trainer.gradientNorms(try extra.borrowRange(65536 * 4, 4))).extra);
    try std.testing.expectEqual(1, trainer.norm_plan.replays);
    try std.testing.expectError(error.InvalidShape, trainer.gradientNorms(try extra.borrowRange(0, 3)));
    try std.testing.expectApproxEqAbs(@sqrt(@as(f64, 18)), initial_norms.head, 1e-6);
    try std.testing.expectApproxEqAbs(@as(f64, 5), initial_norms.extra, 1e-6);
    try std.testing.expectEqual(initial_norms.head, try trainer.gradientNorm());

    var a: [rank * hidden]f32 = undefined;
    var b: [vocab * rank]f32 = undefined;
    for (&a, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 32;
    for (&b, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 9)) - 4)) / 16;
    try trainer.replaceWeights(std.mem.asBytes(&a), std.mem.asBytes(&b));
    try std.testing.expectError(error.InvalidOptimizerState, trainer.train(batch, 1, 1e-100));
    try std.testing.expectError(error.InvalidOptimizerState, trainer.train(batch, 1, 1e100));
    const result = try trainer.train(batch, 1, 0.01);
    try std.testing.expectApproxEqAbs(nll(&input, &head, &a, &b, &targets, softcap), result.loss, 0.000002);

    var grad_a: @TypeOf(a) = undefined;
    var grad_b: @TypeOf(b) = undefined;
    try trainer.a.gradient.copyToHost(ctx, std.mem.asBytes(&grad_a));
    try trainer.b.gradient.copyToHost(ctx, std.mem.asBytes(&grad_b));
    try ctx.synchronize();
    for ([_][]f32{ &a, &b }, [_][]const f32{ &grad_a, &grad_b }) |param, gradient| {
        for (param, gradient) |*entry, actual| {
            const saved = entry.*;
            const eps = 0.001;
            entry.* = saved + eps;
            const high = nll(&input, &head, &a, &b, &targets, softcap);
            entry.* = saved - eps;
            const low = nll(&input, &head, &a, &b, &targets, softcap);
            entry.* = saved;
            try std.testing.expectApproxEqAbs((high - low) / (2 * eps), @as(f64, actual), 0.00001);
        }
    }
    if (softcap) {
        // Reuse the raw projection from the first forward. The softcap and
        // adapter VJP must be identical for a quantized decoder's cached logits.
        var cached = try training.Trainer.init(allocator, compute, &blas, null, hidden, vocab, rank, rows, cap, 7);
        defer cached.deinit();
        try std.testing.expectEqual(0, cached.base_logits.len);
        try cached.replaceWeights(std.mem.asBytes(&a), std.mem.asBytes(&b));
        const projected: training.Batch = .{ .f32 = batch.f32, .projected = trainer.base_logits, .targets = batch.targets, .rows = rows };
        try std.testing.expectError(error.InvalidShape, cached.evaluate(batch));
        try std.testing.expectError(error.InvalidShape, trainer.evaluate(projected));
        const replay = try cached.train(projected, 1, 0.01);
        try std.testing.expectEqual(result.loss, replay.loss);
        var replay_a: @TypeOf(a) = undefined;
        var replay_b: @TypeOf(b) = undefined;
        try cached.a.gradient.copyToHost(ctx, std.mem.asBytes(&replay_a));
        try cached.b.gradient.copyToHost(ctx, std.mem.asBytes(&replay_b));
        try ctx.synchronize();
        try std.testing.expectEqualSlices(f32, &grad_a, &replay_a);
        try std.testing.expectEqualSlices(f32, &grad_b, &replay_b);
    }
    const new_loss = try trainer.evaluate(batch);
    try std.testing.expect(new_loss < result.loss);
    var frozen: @TypeOf(head) = undefined;
    try device_head.copyToHost(ctx, std.mem.asBytes(&frozen));
    try ctx.synchronize();
    try std.testing.expectEqualSlices(u16, &head, &frozen);
}

test "CUDA frozen vocabulary LoRA accumulates shared factors across visits" {
    const linear = @import("ops/cuda/linear_lora_f32.zig");
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.openWithAllocator(std.testing.allocator, &ctx);
    defer blas.deinit();
    var loss: Loss = .{};
    defer loss.deinit(&ctx);

    const lengths = [_]usize{ rows * hidden, rows * vocab, rows * rank, rank * hidden, vocab * rank, rows * rank, rank * hidden, vocab * rank, rank * hidden, vocab * rank };
    var dev: [lengths.len]cuda.DeviceBuffer = @splat(.{});
    defer for (&dev) |*item| item.free(&ctx);
    for (&dev, lengths) |*item, count| item.* = try cuda.DeviceBuffer.alloc(&ctx, count * 4);
    var workspace = try cuda.DeviceBuffer.alloc(&ctx, 8 * 1024 * 1024);
    defer workspace.free(&ctx);

    var a: [rank * hidden]f32 = undefined;
    var b: [vocab * rank]f32 = undefined;
    for (&a, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 16;
    for (&b, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 9)) - 4)) / 16;
    try dev[3].copyFromHost(&ctx, std.mem.asBytes(&a));
    try dev[4].copyFromHost(&ctx, std.mem.asBytes(&b));
    try ctx.synchronize();
    var expected_a: @TypeOf(a) = @splat(0);
    var expected_b: @TypeOf(b) = @splat(0);
    for (0..3) |visit| {
        var x: [rows * hidden]f32 = undefined;
        var dy: [rows * vocab]f32 = undefined;
        for (&x, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast((i + 3 * visit) % 11)) - 5)) / 16;
        for (&dy, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast((i + 2 * visit) % 13)) - 6)) / 16;

        var z: [rows * rank]f32 = @splat(0);
        for (0..rows) |row| for (0..rank) |r| {
            for (0..hidden) |i| z[row * rank + r] += x[row * hidden + i] * a[r * hidden + i];
            var dz: f32 = 0;
            for (0..vocab) |v| {
                const d = dy[row * vocab + v];
                dz += d * b[v * rank + r];
                expected_b[v * rank + r] += d * z[row * rank + r];
            }
            for (0..hidden) |i| expected_a[r * hidden + i] += dz * x[row * hidden + i];
        };
        for ([_][]const u8{ std.mem.asBytes(&x), std.mem.asBytes(&dy), std.mem.asBytes(&z) }, dev[0..3]) |host, image|
            try image.copyFromHost(&ctx, host);
        try linear.backward(&ctx, &blas, .{
            .shape = .{ .rows = rows, .input_width = hidden, .output_width = vocab, .rank = rank },
            .state = .{ .input = dev[0], .rank_values = dev[2], .a = dev[3], .b = dev[4] },
            .upstream = dev[1],
            .rank_gradient = dev[5],
            .workspace = workspace,
            .weights = .{ .a = dev[6], .b = dev[7] },
        });
        for (dev[6..8], dev[8..10]) |partial, total| {
            if (visit == 0)
                try total.copyFromDevice(&ctx, partial, total.len)
            else
                try loss.accumulateF32(&ctx, total, partial, @intCast(total.len / 4));
        }
        try ctx.synchronize();
    }
    var grad_a: @TypeOf(a) = undefined;
    var grad_b: @TypeOf(b) = undefined;
    try dev[8].copyToHost(&ctx, std.mem.asBytes(&grad_a));
    try dev[9].copyToHost(&ctx, std.mem.asBytes(&grad_b));
    try ctx.synchronize();
    for (expected_a, grad_a) |expected, got| try std.testing.expectApproxEqAbs(expected, got, 1e-7);
    for (expected_b, grad_b) |expected, got| try std.testing.expectApproxEqAbs(expected, got, 1e-7);
}

test "CUDA frozen vocabulary LoRA FP32 AdamW reproduces fused optimizer weights and moments across updates" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var optimizer: @import("ops/cuda/adamw_f32.zig").Module = .{};
    defer optimizer.deinit(&ctx);

    const initial = [4]f32{ 0, 1e-5, -3e-4, 1.25 };
    const gradients = [2][4]f32{ .{ 1e-9, -0.125, 3.125e-5, 0 }, .{ 3e-7, 0.0625, -2e-6, 0.117 } };
    // FP32 bit patterns from torch.optim.AdamW(fused=True), lr=0.0002.
    const expected_weights = [2][4]u32{
        .{ 0xb9288b3e, 0x398a071f, 0xba239b1c, 0x3f9ffb20 },
        .{ 0xb9288b3b, 0x398a0710, 0xba239b01, 0x3f9ffaf6 },
    };
    const expected_mean = [4]u32{ 0x33013c51, 0xbba3d70c, 0x362f526b, 0x3c3fb15e };
    const expected_variance = [4]u32{ 0x24cf8689, 0x37a3b4f2, 0x2b89dcda, 0x3765a90c };
    const slots = @import("finetune/cuda_adam_slots.zig");
    var plan = try slots.Update.init(std.testing.allocator);
    defer plan.deinit(&ctx);
    for ([_]f32{ 0, 0.01 }, expected_weights) |decay, weights| {
        var p = try training.Parameter.init(std.testing.allocator, &ctx, initial.len, &initial);
        defer p.deinit(&ctx);
        var window = try @import("finetune/cuda_gradient_window.zig").Window(1).init(std.testing.allocator, &ctx, .{p.gradient}, false, true);
        defer window.deinit(&ctx);
        // Reject aliasing across parameters before either slot is mutated.
        try std.testing.expectError(error.InvalidShape, plan.run(&ctx, 2, .{ p, p }, 1, 0.0002, null, 1));
        for (&gradients, 1..) |*gradient, step| {
            if (decay == 0) {
                const factor: f32 = if (step == 1) 0.5 else 1;
                var raw = gradient.*;
                for (&raw) |*v| v.* /= factor;
                try p.gradient.copyFromHost(&ctx, std.mem.asBytes(&raw));
                try plan.run(&ctx, 1, .{p}, @intCast(step), 0.0002, &window, factor);
                try ctx.synchronize();
                continue;
            }
            try p.gradient.copyFromHost(&ctx, std.mem.asBytes(gradient));
            try optimizer.update(&ctx, .{ p.values, p.gradient, p.first_moment, p.second_moment }, @intCast(step), 0.0002, .{ .weight_decay = decay });
        }
        for ([_]cuda.DeviceBuffer{ p.values, p.first_moment, p.second_moment }, [_][4]u32{ weights, expected_mean, expected_variance }) |tensor, expected| {
            var actual: [4]u32 = undefined;
            try tensor.copyToHost(&ctx, std.mem.asBytes(&actual));
            try ctx.synchronize();
            try std.testing.expectEqualSlices(u32, &expected, &actual);
        }
    }
}

test "CUDA frozen vocabulary LoRA checkpoint restores all slots and rejects a finite bit flip" {
    const state = @import("finetune/cuda_lora_state.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const file = try std.fs.path.join(a, &.{ dir, state.file_name });
    defer a.free(file);
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    const values = [_]f32{ -1, -2, 3, 4, 5, 6 };
    var device = try cuda.DeviceBuffer.alloc(&ctx, 24);
    defer device.free(&ctx);
    var slots: [6]cuda.DeviceBuffer = undefined;
    for (&slots, 0..) |*slot, i| slot.* = try device.borrowRange(i * 4, 4);
    try device.copyFromHost(&ctx, std.mem.asBytes(&values));
    const identity: state.Digest = @splat(7);
    try state.save(a, io, dir, &ctx, slots, 3, identity);
    var restored: [6]f32 = @splat(0);
    try device.copyFromHost(&ctx, std.mem.asBytes(&restored));
    try ctx.synchronize();
    try std.testing.expectError(error.InvalidLoraTrainingState, state.restore(a, io, file, &ctx, slots, 3, identity));
    try std.testing.expectError(error.LoraTrainingStateConfigurationMismatch, state.restore(a, io, file, &ctx, slots, 4, @splat(8)));
    try std.testing.expectEqual(3, try state.restore(a, io, file, &ctx, slots, 4, identity));
    try device.copyToHost(&ctx, std.mem.asBytes(&restored));
    try ctx.synchronize();
    try std.testing.expectEqualSlices(f32, &values, &restored);
    const bytes = try tmp.dir.readFileAlloc(io, state.file_name, a, .limited(8192));
    defer a.free(bytes);
    const offset = 8 + std.mem.readInt(u64, bytes[0..8], .little);
    bytes[offset + 4] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = state.file_name, .data = bytes });
    try std.testing.expectError(error.TrainingStateChecksumMismatch, state.restore(a, io, file, &ctx, slots, 4, identity));
}

test "CUDA frozen vocabulary LoRA validation history covers all optimizer slots" {
    const state = @import("finetune/cuda_lora_state.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const file = try std.fs.path.join(a, &.{ dir, state.file_name });
    defer a.free(file);
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    const values = [_]f32{ -1, -2, 3, 4, 5, 6, 7, 8, 9 };
    var device = try cuda.DeviceBuffer.alloc(&ctx, @sizeOf(@TypeOf(values)));
    defer device.free(&ctx);
    var slots: [9]cuda.DeviceBuffer = undefined;
    for (&slots, 0..) |*slot, i| slot.* = try device.borrowRange(i * 4, 4);
    try device.copyFromHost(&ctx, std.mem.asBytes(&values));
    const identity: state.Digest = @splat(7);
    const history: state.History = @splat(15);
    try state.saveProgress(a, io, dir, &ctx, slots, 3, identity, &history);
    var restored: state.History = undefined;
    try std.testing.expectEqual(3, try state.restoreProgress(a, io, file, &ctx, slots, 4, identity, &restored));
    try std.testing.expectEqual(history, restored);
    const bytes = try tmp.dir.readFileAlloc(io, state.file_name, a, .limited(8192));
    defer a.free(bytes);
    const offset = 8 + std.mem.readInt(u64, bytes[0..8], .little);
    // Corrupt the last moment, then a validation-history byte.
    for ([_]usize{ 8, 9 + 34 }) |idx| {
        bytes[offset + idx * 4] ^= 1;
        try tmp.dir.writeFile(io, .{ .sub_path = state.file_name, .data = bytes });
        try std.testing.expectError(error.TrainingStateChecksumMismatch, state.restoreProgress(a, io, file, &ctx, slots, 4, identity, &restored));
        bytes[offset + idx * 4] ^= 1;
    }
}

test "CUDA frozen vocabulary LoRA accumulation and clipping reuse the window" {
    const Window = @import("finetune/cuda_gradient_window.zig").Window(1);
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var grad = try cuda.DeviceBuffer.alloc(&ctx, 4 * 4);
    defer grad.free(&ctx);
    var window = try Window.init(std.testing.allocator, &ctx, .{grad}, true, true);
    defer window.deinit(&ctx);
    try std.testing.expectError(error.InvalidMicrobatch, window.add(&ctx, .{grad}, 3, 3));
    try std.testing.expectError(error.InvalidShape, window.add(&ctx, .{window.sums[0]}, 0, 2));
    try std.testing.expectError(error.InvalidShape, window.add(&ctx, .{try grad.borrowRange(0, 4)}, 0, 2));
    const gradients = [_][4]f32{ .{ 2, -2, 1, 2 }, .{ 1, -4, 4, 0 }, .{ 3, 3, -2, 4 } };
    for (0..2) |_| {
        for (&gradients, 0..) |*row, i| {
            try grad.copyFromHost(&ctx, std.mem.asBytes(row));
            try window.add(&ctx, .{grad}, i, 3);
        }
        try window.scale(&ctx, .{grad}, 0.5);
        var actual: [4]f32 = undefined;
        try grad.copyToHost(&ctx, std.mem.asBytes(&actual));
        try ctx.synchronize();
        try std.testing.expectEqualSlices(f32, &.{ 1, -0.5, 0.5, 1 }, &actual);
    }
}

test "CUDA frozen vocabulary LoRA merge applies scaled row-major factors and rounds to BF16" {
    const merge = @import("finetune/lora_merge_cuda.zig");
    var rt: merge.Runtime = undefined;
    try rt.init();
    defer rt.deinit();
    const factor_a = [_]f32{ 1, 2, 3, -1, 0, 2 };
    const factor_b = [_]f32{ 0.5, 1.0, 2.0, -2.0 };
    var projection = try merge.Projection.init(&rt, std.mem.asBytes(&factor_a), 2, 3, 512);
    defer projection.deinit();
    const base = [_]u16{ 0x3f80, 0x4000, 0x4040, 0x4080, 0x40a0, 0x40c0 };
    var out: [6]u16 = undefined;
    try projection.merge(std.mem.asBytes(&out), std.mem.asBytes(&base), std.mem.asBytes(&factor_b), 2, 3, 2, 0.5);
    const expected = [_]f32{ 0.75, 2.5, 4.75, 6, 7, 7 };
    for (out, expected) |bits, want| try std.testing.expectEqual(@as(f64, want), bf16(bits));
}

const PlannedShape = struct {
    hidden: u32,
    vocab: u32,
    rank: u32,
    rows: [2]u32,
    steps: u32,
    max_grad_norm: f32 = 0,
    group: ?*@import("ops/cuda/data_parallel.zig").Group = null,
};

fn plannedValue(i: usize, seed: usize, scale: f32) f32 {
    return @as(f32, @floatFromInt(@as(i32, @intCast((i * (2 * seed + 7) + seed) % 29)) - 14)) * scale;
}

/// Trains the same adapter with its entries issued eagerly on the backend
/// and as a planned step (recorded once, relaunched as frames) for
/// `shape.steps` steps over two alternating batches; every loss, norm and
/// final slot must match bit for bit. Returns the median step time of each
/// arm (ns).
fn expectPlannedHeadMatchesDirect(projection: enum { softcapped_bf16, uncapped_f32, cached }, shape: PlannedShape) ![2]u64 {
    const compute_mod = @import("ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    const owned = if (shared_compute == null) try compute_mod.CudaCompute.create(a) else null;
    const compute = shared_compute orelse owned.?;
    var eager = compute.computeBackend();
    defer if (owned != null) eager.deinit();
    const ctx = &compute.ctx;
    var blas = try Blas.openWithAllocator(a, ctx);
    defer blas.deinit();
    var loss: Loss = .{};
    defer loss.deinit(ctx);
    const max_rows = @max(shape.rows[0], shape.rows[1]);
    const head_count = @as(usize, shape.hidden) * shape.vocab;
    const head16 = try a.alloc(u16, head_count);
    defer a.free(head16);
    for (head16, 0..) |*v, i| putBf16(v, plannedValue(i, 3, 1.0 / 64.0));
    var head = try cuda.DeviceBuffer.alloc(ctx, head_count * 2);
    defer head.free(ctx);
    try head.copyFromHost(ctx, std.mem.sliceAsBytes(head16));
    var widened = try cuda.DeviceBuffer.alloc(ctx, head_count * 4);
    defer widened.free(ctx);
    try loss.convertBf16(ctx, widened, head, @intCast(head_count));
    var batches: [2]training.Batch = undefined;
    var made: usize = 0;
    defer for (batches[0..made]) |*batch| batch.deinit(ctx);
    for (&batches, shape.rows, 0..) |*batch, batch_rows, index| {
        const count = @as(usize, batch_rows) * shape.hidden;
        const input = try a.alloc(u16, count);
        defer a.free(input);
        for (input, 0..) |*v, i| putBf16(v, plannedValue(i, 5 + index, 1.0 / 8.0));
        var device_input = try cuda.DeviceBuffer.alloc(ctx, count * 2);
        defer device_input.free(ctx);
        try device_input.copyFromHost(ctx, std.mem.sliceAsBytes(input));
        const targets = try a.alloc(u32, batch_rows);
        defer a.free(targets);
        for (targets, 0..) |*t, i| t.* = @intCast((i * 37 + index * 11) % shape.vocab);
        batch.* = try training.Batch.init(ctx, &loss, device_input, targets, shape.hidden, shape.vocab);
        made += 1;
        if (projection == .cached) {
            batch.projected = try cuda.DeviceBuffer.alloc(ctx, @as(usize, batch_rows) * shape.vocab * 4);
            try blas.matmulBf16WeightF32Out(ctx, batch.projected, batch.bf16, head, .{}, batch_rows, shape.hidden, shape.vocab);
        }
    }
    try ctx.synchronize();
    const Arm = struct { losses: []u64, norms: []u64, slots: [6][]u32, times: []u64 };
    var arms: [2]Arm = undefined;
    var arm_made: usize = 0;
    defer for (arms[0..arm_made]) |arm| {
        a.free(arm.losses);
        a.free(arm.norms);
        a.free(arm.times);
        for (arm.slots) |slot| a.free(slot);
    };
    var stats: @import("plan/compute.zig").Stats = .{};
    for (&arms, 0..) |*arm, planned| {
        const frozen: ?cuda.DeviceBuffer = switch (projection) {
            .softcapped_bf16 => head,
            .uncapped_f32 => widened,
            .cached => null,
        };
        var trainer = try training.Trainer.initWithProjection(a, compute, &blas, frozen, shape.hidden, shape.vocab, shape.rank, max_rows, if (projection == .uncapped_f32) .uncapped_f32 else .{ .softcapped_bf16 = 30 }, 11);
        defer trainer.deinit();
        // Start B away from zero so both factors move from the first step.
        const b_init = try a.alloc(f32, trainer.b.values.len / 4);
        defer a.free(b_init);
        for (b_init, 0..) |*v, i| v.* = plannedValue(i, 9, 1.0 / 256.0);
        try trainer.b.values.copyFromHost(ctx, std.mem.sliceAsBytes(b_init));
        try ctx.synchronize();
        trainer.max_grad_norm = shape.max_grad_norm;
        trainer.group = shape.group;
        if (planned == 0) trainer.runUnplanned();
        arm.* = .{ .losses = try a.alloc(u64, shape.steps), .norms = try a.alloc(u64, shape.steps), .times = try a.alloc(u64, shape.steps), .slots = undefined };
        var slots_made: usize = 0;
        errdefer {
            a.free(arm.losses);
            a.free(arm.norms);
            a.free(arm.times);
            for (arm.slots[0..slots_made]) |slot| a.free(slot);
        }
        for (0..shape.steps) |i| {
            const start = @import("antfly_platform").time.monotonicNs();
            const result = try trainer.train(batches[i % 2], @intCast(i + 1), 0.002);
            arm.times[i] = @import("antfly_platform").time.monotonicNs() -| start;
            arm.losses[i] = @bitCast(result.loss);
            arm.norms[i] = @bitCast(result.gradient_norm);
        }
        try ctx.synchronize();
        for ([_]cuda.DeviceBuffer{ trainer.a.values, trainer.b.values, trainer.a.first_moment, trainer.b.first_moment, trainer.a.second_moment, trainer.b.second_moment }, &arm.slots) |buffer, *slot| {
            slot.* = try a.alloc(u32, buffer.len / 4);
            slots_made += 1;
            try buffer.copyToHost(ctx, std.mem.sliceAsBytes(slot.*));
        }
        try ctx.synchronize();
        if (planned == 1) stats = trainer.planned.?.plan.stats;
        arm_made += 1;
    }
    for (0..shape.steps) |i| {
        if (arms[0].losses[i] != arms[1].losses[i] or arms[0].norms[i] != arms[1].norms[i]) {
            std.debug.print("step {d}: planned loss {d} norm {d}, unplanned loss {d} norm {d}\n", .{ i + 1, @as(f64, @bitCast(arms[1].losses[i])), @as(f64, @bitCast(arms[1].norms[i])), @as(f64, @bitCast(arms[0].losses[i])), @as(f64, @bitCast(arms[0].norms[i])) });
            return error.TestExpectedEqual;
        }
    }
    for (arms[0].slots, arms[1].slots) |direct, planned| try std.testing.expectEqualSlices(u32, direct, planned);
    // The adapter moved.
    try std.testing.expect(arms[0].losses[0] != arms[0].losses[shape.steps - 1] or shape.steps == 1);
    var medians: [2]u64 = undefined;
    for (&arms, &medians) |arm, *median| {
        const tail = arm.times[@min(arm.times.len - 1, 10)..];
        std.mem.sort(u64, tail, {}, std.sort.asc(u64));
        median.* = tail[tail.len / 2];
    }
    std.debug.print("planned frozen head ({s}, hidden {d}, vocab {d}, rank {d}, rows {any}, clip {d}, group {}): {d} steps bit-identical; frames {d}, relaunched {d}, declined {d}; median step unplanned {d} us, planned {d} us\n", .{
        @tagName(projection), shape.hidden, shape.vocab, shape.rank, shape.rows, shape.max_grad_norm, shape.group != null, shape.steps, stats.frames, stats.relaunched, stats.declined_frames, medians[0] / 1000, medians[1] / 1000,
    });
    try std.testing.expectEqual(@as(u64, 0), stats.declined_frames);
    try std.testing.expect(stats.relaunched > 0);
    return medians;
}

test "CUDA frozen vocabulary LoRA planned step matches the unplanned step for 100 steps" {
    const shape = PlannedShape{ .hidden = 64, .vocab = 512, .rank = 4, .rows = .{ 8, 5 }, .steps = 100 };
    _ = try expectPlannedHeadMatchesDirect(.softcapped_bf16, shape);
    _ = try expectPlannedHeadMatchesDirect(.uncapped_f32, shape);
    _ = try expectPlannedHeadMatchesDirect(.cached, shape);
}

test "CUDA frozen vocabulary LoRA planned step clips the gradient on the device" {
    // The device clip matched the host clip (clipScale, then an in-place
    // scale) bit for bit before the host path was deleted.
    // Norms here run 0.05-0.5: 0.1 clips some steps and not others.
    const shape = PlannedShape{ .hidden = 64, .vocab = 512, .rank = 4, .rows = .{ 8, 5 }, .steps = 40, .max_grad_norm = 0.1 };
    _ = try expectPlannedHeadMatchesDirect(.softcapped_bf16, shape);
    _ = try expectPlannedHeadMatchesDirect(.uncapped_f32, shape);
    var tight = shape;
    tight.max_grad_norm = 1e-4;
    _ = try expectPlannedHeadMatchesDirect(.cached, tight);
}

test "CUDA frozen vocabulary LoRA planned step averages a data-parallel group through the plan" {
    // A one-rank NCCL group: the all-reduce is a plan write recorded in the
    // step's frames. Needs libnccl.so.2 on the library path.
    const parallel = @import("ops/cuda/data_parallel.zig");
    const compute_mod = @import("ops/cuda/cuda_compute.zig");
    var lib = std.DynLib.open("libnccl.so.2") catch return error.SkipZigTest;
    defer lib.close();
    const id = try parallel.uniqueId(&lib);
    const hex = std.fmt.bytesToHex(id.bytes, .lower);
    var hexz: [hex.len + 1]u8 = undefined;
    @memcpy(hexz[0..hex.len], &hex);
    hexz[hex.len] = 0;
    if (setenv("ANTFLY_NCCL_ID", @ptrCast(&hexz), 1) != 0) return error.SkipZigTest;
    defer _ = unsetenv("ANTFLY_NCCL_ID");
    // The group's stream must be the trainer's: both arms share one compute.
    const compute = try compute_mod.CudaCompute.create(std.testing.allocator);
    var eager = compute.computeBackend();
    defer eager.deinit();
    var group = (try parallel.Group.init(.{}, compute.ctx.stream)) orelse return error.SkipZigTest;
    defer group.deinit();
    shared_compute = compute;
    defer shared_compute = null;
    _ = try expectPlannedHeadMatchesDirect(.softcapped_bf16, .{ .hidden = 64, .vocab = 512, .rank = 4, .rows = .{ 8, 5 }, .steps = 30, .group = &group });
    _ = try expectPlannedHeadMatchesDirect(.cached, .{ .hidden = 64, .vocab = 512, .rank = 4, .rows = .{ 8, 5 }, .steps = 30, .group = &group, .max_grad_norm = 0.1 });
}

extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;
/// A compute (and its stream) a test shares across arms, e.g. with an NCCL group.
var shared_compute: ?*@import("ops/cuda/cuda_compute.zig").CudaCompute = null;

test "CUDA frozen vocabulary LoRA planned feature and joint readouts match the unplanned readouts" {
    const compute_mod = @import("ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    const compute = try compute_mod.CudaCompute.create(a);
    var eager = compute.computeBackend();
    defer eager.deinit();
    const ctx = &compute.ctx;
    var blas = try Blas.openWithAllocator(a, ctx);
    defer blas.deinit();
    var loss: Loss = .{};
    defer loss.deinit(ctx);
    const h: u32 = 64;
    const v: u32 = 512;
    const r: u32 = 4;
    const batch_rows = [2]u32{ 8, 5 };
    const head_count = @as(usize, h) * v;
    const head16 = try a.alloc(u16, head_count);
    defer a.free(head16);
    for (head16, 0..) |*value, i| putBf16(value, plannedValue(i, 3, 1.0 / 64.0));
    var head = try cuda.DeviceBuffer.alloc(ctx, head_count * 2);
    defer head.free(ctx);
    try head.copyFromHost(ctx, std.mem.sliceAsBytes(head16));
    var batches: [2]training.Batch = undefined;
    var made: usize = 0;
    defer for (batches[0..made]) |*batch| batch.deinit(ctx);
    for (&batches, batch_rows, 0..) |*batch, n, index| {
        const count = @as(usize, n) * h;
        const input = try a.alloc(u16, count);
        defer a.free(input);
        for (input, 0..) |*value, i| putBf16(value, plannedValue(i, 5 + index, 1.0 / 8.0));
        var device_input = try cuda.DeviceBuffer.alloc(ctx, count * 2);
        defer device_input.free(ctx);
        try device_input.copyFromHost(ctx, std.mem.sliceAsBytes(input));
        const targets = try a.alloc(u32, n);
        defer a.free(targets);
        for (targets, 0..) |*t, i| t.* = @intCast((i * 37 + index * 11) % v);
        batch.* = try training.Batch.init(ctx, &loss, device_input, targets, h, v);
        made += 1;
    }
    var outputs: [2]cuda.DeviceBuffer = .{ .{}, .{} };
    defer for (&outputs) |*o| o.free(ctx);
    for (&outputs) |*o| o.* = try cuda.DeviceBuffer.alloc(ctx, @as(usize, 8) * h * 4);
    var trainers: [2]training.Trainer = undefined;
    var trainers_made: usize = 0;
    defer for (trainers[0..trainers_made]) |*t| t.deinit();
    for (&trainers, 0..) |*t, planned| {
        t.* = try training.Trainer.init(a, compute, &blas, head, h, v, r, 8, 30, 11);
        trainers_made += 1;
        const b_init = try a.alloc(f32, t.b.values.len / 4);
        defer a.free(b_init);
        for (b_init, 0..) |*value, i| value.* = plannedValue(i, 9, 1.0 / 256.0);
        try t.b.values.copyFromHost(ctx, std.mem.sliceAsBytes(b_init));
        try ctx.synchronize();
        if (planned == 0) t.runUnplanned();
    }
    const read = struct {
        fn bits(allocator: std.mem.Allocator, c: *Context, buffer: cuda.DeviceBuffer, bytes: usize) ![]u32 {
            const out = try allocator.alloc(u32, bytes / 4);
            errdefer allocator.free(out);
            try buffer.copyToHost(c, std.mem.sliceAsBytes(out));
            try c.synchronize();
            return out;
        }
    };
    for (0..6) |i| {
        const batch = batches[i % 2];
        const bytes = @as(usize, batch.rows) * h * 4;
        var arms: [2][3][]u32 = undefined;
        var losses: [2][3]u64 = undefined;
        var arms_made: usize = 0;
        defer for (arms[0..arms_made]) |arm| for (arm) |slot| a.free(slot);
        for (&trainers, &outputs, &arms, &losses) |*t, output, *arm, *loss_bits| {
            loss_bits[0] = @bitCast(try t.evaluate(batch));
            loss_bits[1] = @bitCast(try t.seedFeatureGradient(batch, output));
            const features = try read.bits(a, ctx, output, bytes);
            errdefer a.free(features);
            loss_bits[2] = @bitCast(try t.seedTrainingGradient(batch, output));
            const joint = try read.bits(a, ctx, output, bytes);
            errdefer a.free(joint);
            const da = try read.bits(a, ctx, t.a.gradient, t.a.gradient.len);
            arm.* = .{ features, joint, da };
            arms_made += 1;
        }
        try std.testing.expectEqual(losses[0], losses[1]);
        for (arms[0], arms[1]) |direct, planned| try std.testing.expectEqualSlices(u32, direct, planned);
        // Move both adapters so later readouts see trained factors.
        for (&trainers) |*t| _ = try t.train(batch, @intCast(i + 1), 0.002);
    }
    const stats = trainers[1].planned.?.plan.stats;
    std.debug.print("planned frozen head feature/joint readouts: bit-identical over 6 rounds; frames {d}, relaunched {d}, declined {d}\n", .{ stats.frames, stats.relaunched, stats.declined_frames });
    try std.testing.expectEqual(@as(u64, 0), stats.declined_frames);
}

test "CUDA frozen vocabulary LoRA planned step timing at vocabulary-head size" {
    // Opt-in: ANTFLY_TEST_FROZEN_HEAD_TIMING=1 (Gemma 4 E2B head widths).
    const flag = @import("antfly_platform").env.getenv("ANTFLY_TEST_FROZEN_HEAD_TIMING") orelse return error.SkipZigTest;
    if (!std.mem.eql(u8, flag, "1")) return error.SkipZigTest;
    // Gemma 4 E2B head without QAT: cached logits, one supervised row per example.
    _ = try expectPlannedHeadMatchesDirect(.cached, .{ .hidden = 1536, .vocab = 262144, .rank = 16, .rows = .{ 1, 1 }, .steps = 100 });
    // Gemma 4 E2B head with the frozen BF16 projection.
    _ = try expectPlannedHeadMatchesDirect(.softcapped_bf16, .{ .hidden = 1536, .vocab = 262144, .rank = 16, .rows = .{ 64, 64 }, .steps = 100 });
    // Qwen4-sized uncapped F32 head, a batch of 64 supervised tokens.
    _ = try expectPlannedHeadMatchesDirect(.uncapped_f32, .{ .hidden = 2048, .vocab = 151936, .rank = 16, .rows = .{ 64, 64 }, .steps = 100 });
}
