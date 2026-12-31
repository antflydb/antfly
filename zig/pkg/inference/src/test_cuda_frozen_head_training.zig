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
    _ = @import("finetune/qwen4_live.zig");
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
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.openWithAllocator(allocator, &ctx);
    defer blas.deinit();
    var input: [rows * hidden]u16 = undefined;
    var head: [vocab * hidden]u16 = undefined;
    for (&input, 0..) |*v, i| putBf16(v, @as(f32, @floatFromInt(@as(i32, @intCast(i % 11)) - 5)) / 8);
    for (&head, 0..) |*v, i| putBf16(v, @as(f32, @floatFromInt(@as(i32, @intCast(i % 13)) - 6)) / 16);
    var device_head = try cuda.DeviceBuffer.alloc(&ctx, @sizeOf(@TypeOf(head)));
    defer device_head.free(&ctx);
    var device_input = try cuda.DeviceBuffer.alloc(&ctx, @sizeOf(@TypeOf(input)));
    defer device_input.free(&ctx);
    try device_head.copyFromHost(&ctx, std.mem.asBytes(&head));
    try device_input.copyFromHost(&ctx, std.mem.asBytes(&input));
    try ctx.synchronize();
    var loss: Loss = .{};
    defer loss.deinit(&ctx);
    const targets = [_]u32{ 1, 4, 9 };
    var batch = try training.Batch.init(&ctx, &loss, device_input, &targets, hidden, vocab);
    defer batch.deinit(&ctx);
    var widened: cuda.DeviceBuffer = .{};
    defer widened.free(&ctx);
    if (!softcap) {
        widened = try cuda.DeviceBuffer.alloc(&ctx, head.len * 4);
        try loss.convertBf16(&ctx, widened, device_head, head.len);
    }
    var trainer = try training.Trainer.initWithProjection(allocator, &ctx, &blas, if (softcap) device_head else widened, hidden, vocab, rank, rows, if (softcap) .{ .softcapped_bf16 = cap } else .uncapped_f32, 7);
    defer trainer.deinit();

    // Norm reductions reuse the BLAS workspace. An extra gradient can
    // span several chunks, and must not overwrite the two head norms.
    const extra_values = try allocator.alloc(f32, 65537);
    defer allocator.free(extra_values);
    @memset(extra_values, 0);
    extra_values[0] = 3;
    extra_values[65536] = 4;
    var extra = try cuda.DeviceBuffer.alloc(&ctx, extra_values.len * 4);
    defer extra.free(&ctx);
    try extra.copyFromHost(&ctx, std.mem.sliceAsBytes(extra_values));
    try trainer.a.gradient.copyFromHost(&ctx, std.mem.sliceAsBytes(extra_values)[0..trainer.a.gradient.len]);
    try trainer.b.gradient.copyFromHost(&ctx, std.mem.sliceAsBytes(extra_values)[0..trainer.b.gradient.len]);
    trainer.norm_plan.enabled = false;
    const initial_norms = try trainer.gradientNorms(extra);
    trainer.norm_plan.enabled = true;
    try std.testing.expectEqualDeep(initial_norms, try trainer.gradientNorms(extra));
    extra_values[0] = 0;
    try extra.copyFromHost(&ctx, std.mem.sliceAsBytes(extra_values));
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
    if (!softcap) {
        var x_batch = batch;
        x_batch.bf16 = .{};
        var dx = try cuda.DeviceBuffer.alloc(&ctx, rows * hidden * 4);
        defer dx.free(&ctx);
        var gradient: [rows * hidden]f32 = undefined;
        var joint: [rows * hidden]f32 = undefined;
        const scalar = try trainer.seedFeatureGradient(x_batch, dx);
        try dx.copyToHost(&ctx, std.mem.asBytes(&gradient));
        try std.testing.expectEqual(scalar, try trainer.seedTrainingGradient(x_batch, dx));
        try dx.copyToHost(&ctx, std.mem.asBytes(&joint));
        try ctx.synchronize();
        try std.testing.expectEqualDeep(gradient, joint);
        for (&input, gradient) |*value, actual| {
            const saved = value.*;
            const eps = 1.0 / 256.0;
            putBf16(value, @floatCast(bf16(saved) + eps));
            const hi = nll(&input, &head, &a, &b, &targets, false);
            putBf16(value, @floatCast(bf16(saved) - eps));
            const lo = nll(&input, &head, &a, &b, &targets, false);
            value.* = saved;
            try std.testing.expectApproxEqAbs((hi - lo) / (2 * eps), @as(f64, actual), 0.000002);
        }
    }
    try std.testing.expectError(error.InvalidOptimizerState, trainer.train(batch, 1, 1e-100));
    try std.testing.expectError(error.InvalidOptimizerState, trainer.train(batch, 1, 1e100));
    const result = try trainer.train(batch, 1, 0.01);
    try std.testing.expectApproxEqAbs(nll(&input, &head, &a, &b, &targets, softcap), result.loss, 0.000002);

    var grad_a: @TypeOf(a) = undefined;
    var grad_b: @TypeOf(b) = undefined;
    try trainer.a.gradient.copyToHost(&ctx, std.mem.asBytes(&grad_a));
    try trainer.b.gradient.copyToHost(&ctx, std.mem.asBytes(&grad_b));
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
    if (!softcap) {
        const stride = vocab * @sizeOf(f32);
        const n = rows + 1;
        const disabled = try training.ProjectionCache.init(allocator, &trainer, n, n * stride - 1);
        try std.testing.expectEqual(0, disabled.table.len);
        {
            var full_only = try training.ProjectionCache.init(allocator, &trainer, n, n * stride);
            defer full_only.deinit(allocator, &trainer);
            try std.testing.expectEqual(n * stride, full_only.table.len);
            try full_only.remember(&trainer, &.{0});
            try std.testing.expectEqual(0, (try full_only.gather(&trainer, &.{0})).len);
        }
        var cache = try training.ProjectionCache.init(allocator, &trainer, n, n * stride * 2);
        defer cache.deinit(allocator, &trainer);
        const order = [_]usize{ 0, 1, 2 };
        try std.testing.expectEqual(0, (try cache.gather(&trainer, &order)).len);
        try cache.remember(&trainer, &order);
        try std.testing.expectEqual(0, (try cache.gather(&trainer, &.{0})).len);
        try std.testing.expectEqual(0, (try cache.gather(&trainer, &.{ 0, 1, 3 })).len);
        try std.testing.expectError(error.InvalidShape, cache.gather(&trainer, &.{ 0, 1, n }));
        try std.testing.expectError(error.InvalidShape, cache.remember(&trainer, &.{n}));
        // Verify reordered device rows, with a different sentinel in the tail table.
        var expected: [rows][vocab]f32 = undefined;
        try trainer.base_logits.copyToHost(&ctx, std.mem.asBytes(&expected));
        try ctx.synchronize();
        try loss.zeroF32(&ctx, trainer.base_logits, rows * vocab);
        try cache.remember(&trainer, &.{0});
        const shuffled = try cache.gather(&trainer, &.{ 2, 0, 1 });
        var actual: @TypeOf(expected) = undefined;
        try shuffled.copyToHost(&ctx, std.mem.asBytes(&actual));
        try ctx.synchronize();
        try std.testing.expectEqualDeep([rows][vocab]f32{ expected[2], expected[0], expected[1] }, actual);
        const short = try cache.gather(&trainer, &.{0});
        try short.copyToHost(&ctx, std.mem.asBytes(&actual[0]));
        try ctx.synchronize();
        try std.testing.expectEqualDeep(@as([vocab]f32, @splat(0)), actual[0]);
        try trainer.replaceWeights(std.mem.asBytes(&a), std.mem.asBytes(&b));
        var replay = batch;
        replay.projected = try cache.gather(&trainer, &order);
        try std.testing.expectEqual(result.loss, (try trainer.train(replay, 1, 0.01)).loss);
        var replay_a: @TypeOf(a) = undefined;
        var replay_b: @TypeOf(b) = undefined;
        try trainer.a.gradient.copyToHost(&ctx, std.mem.asBytes(&replay_a));
        try trainer.b.gradient.copyToHost(&ctx, std.mem.asBytes(&replay_b));
        try ctx.synchronize();
        try std.testing.expectEqualDeep(grad_a, replay_a);
        try std.testing.expectEqualDeep(grad_b, replay_b);
    }
    if (softcap) {
        // Reuse the raw projection from the first forward. The softcap and
        // adapter VJP must be identical for a quantized decoder's cached logits.
        var cached = try training.Trainer.init(allocator, &ctx, &blas, null, hidden, vocab, rank, rows, cap, 7);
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
        try cached.a.gradient.copyToHost(&ctx, std.mem.asBytes(&replay_a));
        try cached.b.gradient.copyToHost(&ctx, std.mem.asBytes(&replay_b));
        try ctx.synchronize();
        try std.testing.expectEqualSlices(f32, &grad_a, &replay_a);
        try std.testing.expectEqualSlices(f32, &grad_b, &replay_b);
    }
    const new_loss = try trainer.evaluate(batch);
    try std.testing.expect(new_loss < result.loss);
    var frozen: @TypeOf(head) = undefined;
    try device_head.copyToHost(&ctx, std.mem.asBytes(&frozen));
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

test "CUDA frozen vocabulary LoRA wide sparse loss and low-rank split reduction match FP64 with strided rows" {
    const SplitK = @import("ops/cuda/linear_lora_f32.zig").SplitK;
    const a = std.testing.allocator;
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.openWithAllocator(a, &ctx);
    defer blas.deinit();
    var loss: Loss = .{};
    defer loss.deinit(&ctx);
    const k = 65536;
    const n = 8;
    const labels = [_]u32{ 0, k / 2 + 7, k - 1 };
    const x = try a.alloc(f32, rows * k);
    defer a.free(x);
    const b = try a.alloc(f32, k * n);
    defer a.free(b);
    var random = std.Random.DefaultPrng.init(5);
    for (x) |*v| v.* = random.random().float(f32) * 6 - 3;
    for (b) |*v| v.* = random.random().float(f32) * 2 - 1;
    var losses: [rows]f32 = undefined;
    var result: [rows * n]f32 = undefined;
    const Slot = enum { base, delta, b, targets, losses, ones, scratch, output };
    const layout = try cuda.WorkspaceLayout(Slot).initAligned(.init(.{
        .base = x.len * 4,
        .delta = x.len * 4,
        .b = b.len * 4,
        .targets = rows * 4,
        .losses = rows * 4,
        .ones = SplitK.bytes,
        .scratch = 1024 * 1024,
        .output = result.len * 4,
    }), 16);
    var storage = try cuda.DeviceBuffer.alloc(&ctx, layout.bytes);
    defer storage.free(&ctx);
    const buffers = try layout.bindNamed(storage);
    const split = try SplitK.init(&ctx, buffers.get(.ones));
    try buffers.get(.base).copyFromHost(&ctx, std.mem.sliceAsBytes(x));
    try buffers.get(.b).copyFromHost(&ctx, std.mem.sliceAsBytes(b));
    try buffers.get(.targets).copyFromHost(&ctx, std.mem.asBytes(&labels));
    try loss.zeroF32(&ctx, buffers.get(.delta), rows * k);
    try loss.lossAndVjp(&ctx, buffers.get(.delta), buffers.get(.losses), buffers.get(.base), buffers.get(.targets), rows, k, 1, .uncapped);
    const lowering = @import("ops/cuda/linear_lora_f32.zig").Lowering{
        .ctx = &ctx,
        .blas = &blas,
        .workspace = buffers.get(.scratch),
        .split_k = split,
    };
    try lowering.contract(.dz, .{ .m = rows, .n = n, .k = k, .transpose_left = false }, buffers.get(.output), buffers.get(.delta), buffers.get(.b));
    try buffers.get(.output).copyToHost(&ctx, std.mem.asBytes(&result));
    try buffers.get(.losses).copyToHost(&ctx, std.mem.asBytes(&losses));
    try ctx.synchronize();
    for (labels, 0..) |target, row| {
        var total: f64 = 0;
        var weighted: [n]f64 = @splat(0);
        for (0..k) |i| {
            const prob = @exp(@as(f64, x[row * k + i]));
            total += prob;
            for (0..n) |j| weighted[j] += prob * b[i * n + j];
        }
        try std.testing.expectApproxEqAbs(@log(total) - x[row * k + target], @as(f64, losses[row]), 2e-5);
        for (0..n) |j| {
            const expected = (weighted[j] / total - b[target * n + j]) / rows;
            try std.testing.expectApproxEqAbs(expected, @as(f64, result[row * n + j]), 2e-5);
        }
    }
}

const native = @import("ops/cuda/training_tape.zig");

fn fill(t: *native.Tape, b: cuda.DeviceBuffer, val: f32) !void {
    const data = try t.zeros(b.len / 4);
    @memset(data, val);
    try b.copyFromHost(t.e.ctx, std.mem.sliceAsBytes(data));
}
fn perturb(t: *native.Tape, n: usize, phase: usize, step: f32) !native.Row {
    const x = try t.zeros(n);
    for (x, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i + phase)) * 0.41) + step * direction(i, phase);
    return t.input(x);
}
fn direction(i: usize, phase: usize) f32 {
    return @cos(@as(f32, @floatFromInt(3 * i + phase)) * 0.13);
}
fn project(g: []const f32, phase: usize) f64 {
    var s: f64 = 0;
    for (g, 0..) |v, i| s += @as(f64, v) * direction(i, phase);
    return s;
}
const Path = enum { causal, vision, scan, long_scan };
fn directional(engine: *native.Engine, path: Path, step: f32, which: usize) !f64 {
    defer engine.finishInvocation();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var t = native.Tape{ .a = arena.allocator(), .e = engine, .record = step == 0 };
    const scan = path == .scan or path == .long_scan;
    const n: usize = if (path == .long_scan) 65 else 5;
    const x = try perturb(&t, if (scan) n * 512 else 5 * 8, 7, if (which == 0) step else 0);
    const y = try perturb(&t, if (scan) 2 * n else 5 * 4, 13, if (which == 1) step else 0);
    const z = try perturb(&t, y.n, 31, if (which == 2) step else 0);
    const o = if (scan) blk: {
        const w = try t.zeros(2048);
        for (w, 0..) |*v, i| v.* = 0.12 * @as(f32, @floatFromInt(1 + i % 4));
        break :blk try t.delta(x, y, z, w, &.{ -1.1, -0.4 }, &.{ 0.3, 0.1 });
    } else blk: {
        const angles = try t.read((try perturb(&t, 10, 2, 0)).v);
        const q = try t.rotate(x, angles, 5, 4);
        const k = try t.rotate(y, angles, 5, 4);
        const att = try t.attention(q, k, z, 5, 4, path == .causal);
        const h = try t.norm(try t.sum(x, att), &.{ 1.2, 1, 0.8, 0.95 }, if (path == .vision) &.{ 0.1, -0.1, 0, 0 } else null, 4, 0);
        break :blk try t.act(h, if (path == .vision) .gelu else .silu, 0.7);
    };
    if (step != 0) return project(try t.read(o.v), 29);
    const seed = try t.zeros(o.n);
    for (seed, 0..) |*v, i| v.* = direction(i, 29);
    try (try o.grad()).copyFromHost(engine.ctx, std.mem.sliceAsBytes(seed));
    try fill(&t, try y.grad(), 0.25);
    try t.backward();
    const dy = try t.read(try y.grad());
    for (dy) |*g| g.* -= 0.25;
    return switch (which) {
        0 => project(try t.read(try x.grad()), 7),
        1 => project(dy, 13),
        else => project(try t.read(try z.grad()), 31),
    };
}

test "CUDA frozen vocabulary LoRA native attention and recurrent adjoints match numerical derivatives" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var engine = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer engine.deinit();
    try engine.init();
    const eps = 0.001;
    for ([_]Path{ .causal, .vision, .scan, .long_scan }) |path| for (0..3) |index| {
        const g = try directional(&engine, path, 0, index);
        const ref = (try directional(&engine, path, eps, index) - try directional(&engine, path, -eps, index)) / (2 * eps);
        errdefer std.debug.print("path={s} input={d} analytic={d} reference={d}\n", .{ @tagName(path), index, g, ref });
        try std.testing.expectApproxEqAbs(ref, g, 0.002 + 0.002 * @abs(ref));
    };
    try std.testing.expectEqual(6, engine.metrics.retained_scan_vjps);
    const sm121 = ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
    try std.testing.expectEqual(@as(usize, if (sm121) 3 else 0), engine.metrics.chunked_scan_vjps);
    try std.testing.expectEqual(6, engine.metrics.attention_vjps);
}

test "CUDA frozen vocabulary LoRA grouped delta replay matches striped gradients across short final tiles and stripes" {
    const backend = @import("ops/cuda/bidirectional_delta_training.zig");
    const layout = backend.Adjoint.layout;
    try std.testing.expectError(error.InvalidShape, layout(true, 70, 1, 4, 0));
    try std.testing.expectError(error.InvalidShape, layout(true, 70, 2, 3, 0));
    try std.testing.expectError(error.InvalidShape, layout(true, 0, 1, 1, 0));
    try std.testing.expectEqual(0, (try layout(true, 63, 1, 2, 0)).edges);

    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var engine = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer engine.deinit();
    try engine.init();
    const keys = 3;
    for ([_]usize{ 1, 2, 2, 3 }, [_]usize{ 84, 64, 70, 71 }) |group, n| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        defer engine.finishInvocation();
        var t = native.Tape{ .a = arena.allocator(), .e = &engine, .record = false };
        const heads = keys * group;
        const width = (2 * keys + heads) * 128;
        const count = n * heads * 128;
        const qkv = try t.zeros(n * width);
        for (qkv, 0..) |*v, i| v.* = 0.06 * direction(i, 11);
        const gates = try t.zeros(n * heads * 2);
        for (gates, 0..) |*v, i| v.* = 0.51 + 0.48 * direction(i, 19);
        const residual = try t.row(count);
        const grad = try t.row(qkv.len);
        const decay = try t.row(count);
        const scan = backend.DeltaScan{
            .qkv = (try t.input(qkv)).v.ptr,
            .gates = (try t.input(gates)).v.ptr,
            .seed = (try perturb(&t, count, 13, 0)).v.ptr,
            .residual = residual.v.ptr,
            .grad = grad.v.ptr,
            .decay_grad = decay.v.ptr,
        };
        // The original innovation kernel supplies the striped oracle's
        // residual independently of the boundary scan.
        const core = try t.row(count);
        var args: struct { u64, u64, u64, u64, u32, u32, u32 } = .{ scan.qkv, scan.gates, core.v.ptr, scan.residual, @intCast(n), keys, @intCast(heads) };
        var refs = @import("ops/cuda/launch_abi.zig").fields(&args);
        try engine.program.launch(&ctx, .delta128_innovation_f32, @intCast(heads * 128), 1, 32, &refs);
        const serial = try layout(false, n, keys, heads, 0);
        const one = try layout(true, n, keys, heads, 0);
        const tiled = try layout(true, n, keys, heads, 2 * one.bytes);
        try std.testing.expectEqual(2, tiled.stripe);
        try std.testing.expect(tiled.edges > 0 and tiled.bytes < serial.bytes);
        const scratch = try t.row(serial.bytes / 4);
        try scan.backward(&engine.program, &ctx, serial, scratch.v);
        const expected = .{ try t.read(residual.v), try t.read(grad.v), try t.read(decay.v) };
        inline for (.{ residual, grad, decay }) |dst| try fill(&t, dst.v, std.math.nan(f32));
        try scan.backward(&engine.program, &ctx, tiled, try scratch.v.borrowRange(0, tiled.bytes));
        inline for (.{ residual, grad, decay }, 0..) |dst, i| {
            const actual = try t.read(dst.v);
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected[i]), std.mem.sliceAsBytes(actual));
        }
    }
}

test "CUDA frozen vocabulary LoRA native linear differentiates input and both factors" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var engine = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer engine.deinit();
    try engine.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var t = native.Tape{ .a = arena.allocator(), .e = &engine };
    var w: [256]u16 = @splat(0);
    for (0..16) |i| w[i * 17] = native.bf(2);
    const x = try t.input(&@as([16]f32, @splat(0.5)));
    const a = try t.input(&@as([16]f32, @splat(0.25)));
    const b = try t.input(&@as([16]f32, @splat(-1)));
    const f = native.Factors{ .values = .{ .a = a.v, .b = b.v }, .gradients = .{ .a = try a.grad(), .b = try b.grad() }, .rank = 1 };
    const matrix = native.Matrix{ .k = 16, .n = 16, .w = try engine.store(std.mem.asBytes(&w)) };
    const y = try t.linear(x, matrix, f);
    const sibling = try t.linear(x, matrix, f);
    try fill(&t, try y.grad(), 0.25);
    try fill(&t, try sibling.grad(), 0.75);
    try t.backward();
    try std.testing.expectEqual(0, engine.metrics.readbacks);
    try std.testing.expectError(error.RetiredTrainingGradient, y.grad());
    const result = try t.read(y.v);
    try std.testing.expectEqualSlices(f32, result, try t.read(sibling.v));
    for (result, try t.read(try x.grad()), try t.read(try a.grad()), try t.read(try b.grad())) |v, dx, da, db| {
        try std.testing.expectEqual(-1.0, v);
        try std.testing.expectEqual(-2.0, dx);
        try std.testing.expectEqual(-8.0, da);
        try std.testing.expectEqual(2.0, db);
    }
}

test "CUDA frozen vocabulary LoRA live bindings reject reordered modules, changed rank and scale" {
    const plans = @import("finetune/qwen4_plan.zig");
    const graph = @import("ml").graph.training.adapters;
    const plan = try graph.Plan.compile(std.testing.allocator, .text, .{ .decoder = true });
    const bound = plans.Bound{ .plan = plan, .projections = &.{
        .{ .module = "a", .role = .decoder, .inputs = 16, .outputs = 32 },
        .{ .module = "b", .role = .decoder, .inputs = 32, .outputs = 16 },
    }, .json = "compiled", .rank = 4 };
    var cfg = plans.Config{ .base_model_name_or_path = "model", .peft_type = "LORA", .task_type = "CAUSAL_LM", .inference_mode = true, .r = 4, .lora_alpha = 4, .lora_dropout = 0, .bias = "none", .target_modules = &.{ "a", "b" } };
    try bound.validate(cfg, "compiled");
    try std.testing.expectError(error.AdapterPlanMismatch, bound.validate(cfg, "other"));
    cfg.target_modules = &.{ "b", "a" };
    try std.testing.expectError(error.AdapterPlanMismatch, bound.validate(cfg, "compiled"));
    cfg.target_modules = &.{ "a", "b" };
    cfg.lora_alpha = 8;
    try std.testing.expectError(error.InvalidAdapterConfig, bound.validate(cfg, "compiled"));
    cfg.r = 8;
    try std.testing.expectError(error.InvalidAdapterConfig, bound.validate(cfg, "compiled"));
}

fn bfloat(x: f32) f32 {
    return native.widen(native.bf(x));
}

test "CUDA frozen vocabulary LoRA routed FFN retains projections through both adjoints" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tape = native.Tape{ .a = a, .e = &e };
    const ids = [_]u32{ 4, 1, 2, 4, 4, 2 };
    const plan = try @import("ml").graph.training.RoutedFeedForward.compile(a, &ids, 2, 6);
    const xv = try tape.zeros(48);
    const wv = [_]f32{ 0.25, 0.75, 0.5, 0.5, 0.875, 0.125 };
    for (xv, 0..) |*v, i| v.* = (@as(f32, @floatFromInt(i % 27)) - 11) * 0.0625;
    const x = try tape.input(xv);
    const weights = try tape.input(&wv);
    try fill(&tape, try x.grad(), 0.375);
    try fill(&tape, try weights.grad(), -0.25);
    var experts: [3]native.Expert = undefined;
    for (&experts, plan.groups) |*op, group| {
        const mat = try a.alloc(u16, 256);
        @memset(mat, 0);
        for (0..16) |j| mat[17 * j] = native.bf(@as(f32, @floatFromInt(group.expert)) * 0.25);
        const w = native.Matrix{ .k = 16, .n = 16, .w = try e.store(std.mem.sliceAsBytes(mat)) };
        op.* = .{ .gate = w, .up = w, .down = w };
    }
    const out = try tape.routed(x, weights, plan, &experts);
    const seed = try tape.zeros(out.n);
    for (seed, 0..) |*v, i| v.* = direction(i, 3);
    try (try out.grad()).copyFromHost(&ctx, std.mem.sliceAsBytes(seed));
    try tape.backward();
    var ref: [48]f32 = @splat(0);
    var dx: [48]f32 = @splat(0.375);
    var dw: [6]f32 = @splat(-0.25);
    for (ids, 0..) |id, i| {
        const w = @as(f32, @floatFromInt(id)) * 0.25;
        for (0..16) |j| {
            const col = (i / 2) * 16 + j;
            const u = w * bfloat(xv[col]);
            const sigmoid = 1 / (1 + @exp(-u));
            const act = u * sigmoid;
            const projected = w * bfloat(act * u);
            ref[col] += wv[i] * projected;
            dw[i] += seed[col] * projected;
            const adj = w * bfloat(seed[col] * wv[i]);
            dx[col] += w * (bfloat(adj * act) + bfloat(adj * (sigmoid * (1 + u * (1 - sigmoid)) * u)));
        }
    }
    try std.testing.expectEqual(0, e.metrics.readbacks);
    const result = try tape.read(out.v);
    for (ref, result, dx, try tape.read(try x.grad())) |yr, y, xr, g| {
        try std.testing.expectApproxEqAbs(yr, y, 1e-6);
        try std.testing.expectApproxEqAbs(xr, g, 1e-6);
    }
    for (dw, try tape.read(try weights.grad())) |expected, got| try std.testing.expectApproxEqAbs(expected, got, 1e-6);
    const peak = e.metrics.saved_bytes;
    e.finishInvocation();
    tape.record = false;
    const replay = try tape.routed(try tape.input(xv), try tape.input(&wv), plan, &experts);
    try std.testing.expectEqualSlices(f32, result, try tape.read(replay.v));
    try std.testing.expectEqual(peak, e.metrics.saved_bytes);
}

test "CUDA frozen vocabulary LoRA frozen readout publishes mean dX and total loss without logit readback" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var t = native.Tape{ .a = arena.allocator(), .e = &e };
    var w: [256]u16 = @splat(0);
    for (0..16) |i| w[17 * i] = native.bf(1);
    const m = native.Matrix{ .k = 16, .n = 16, .w = try e.store(std.mem.asBytes(&w)) };
    const values = try t.zeros(32);
    values[3] = 1;
    values[17] = -1;
    const x = try t.input(values);
    try fill(&t, try x.grad(), 0.25);
    try std.testing.expectError(error.InvalidTrainingLabel, t.seedReadout(x, m, &.{ -1, 2 }));
    const loss = try t.seedReadout(x, m, &.{ 3, 1 });
    const denom = [_]f64{ 15 + @exp(@as(f64, 1)), 15 + @exp(@as(f64, -1)) };
    try std.testing.expectApproxEqAbs(@log(denom[0]) + @log(denom[1]), loss, 1e-5);
    for (values, try t.read(try x.grad()), 0..) |v, g, i| {
        const target: f64 = if (i == 3 or i == 17) 1 else 0;
        const expected: f32 = @floatCast((@exp(@as(f64, v)) / denom[i / 16] - target) / 2);
        try std.testing.expectEqual(bfloat(expected) + 0.25, g);
    }
    try std.testing.expectEqual(1, e.metrics.label_readbacks);
}

test "CUDA frozen vocabulary LoRA routed SiLU and both adjoints respect BF16 midpoints" {
    const n = 262147;
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var routes = @import("ops/cuda/routed_block_scaled_projection.zig").Module{};
    defer routes.deinit(&ctx);
    try routes.program.init(&ctx);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const values = try a.alloc(f32, 3 * n);
    const got = try a.alloc(u16, 3 * n);
    var random = std.Random.DefaultPrng.init(237);
    for (values) |*v| v.* = 12 * random.random().float(f32) - 6;
    const layout = try cuda.WorkspaceLayout(6).init(.{ 4 * n, 4 * n, 4 * n, 2 * n, 2 * n, 2 * n });
    var scratch = try cuda.DeviceBuffer.alloc(&ctx, layout.bytes);
    defer scratch.free(&ctx);
    const gate, const up, const seed, const out, const dg, const du = try layout.bind(scratch);
    errdefer ctx.synchronize() catch unreachable;
    inline for (.{ gate, up, seed }, 0..) |buf, i| try buf.copyFromHost(&ctx, std.mem.sliceAsBytes(values[i * n ..][0..n]));
    inline for (.{ false, true }) |rev| {
        var args = [_]u64{ gate.ptr, up.ptr, if (rev) seed.ptr else 0, if (rev) dg.ptr else out.ptr, if (rev) du.ptr else 0, n };
        var refs: [6]?*anyopaque = undefined;
        for (&args, &refs) |*arg, *ref| ref.* = @ptrCast(arg);
        try routes.program.launch(&ctx, .training_silu_ordered, (n + 255) / 256, 1, 256, &refs);
    }
    inline for (.{ out, dg, du }, 0..) |buf, i| try buf.copyToHost(&ctx, std.mem.sliceAsBytes(got[i * n ..][0..n]));
    try ctx.synchronize();
    for (0..n) |i| {
        const g = values[i];
        const u = values[n + i];
        const v = values[2 * n + i];
        const s = 1 / (1 + @exp(-g));
        try std.testing.expectEqual(native.bf((g * s) * u), got[i]);
        try std.testing.expectEqual(native.bf((v * u) * (s * (1 + g * (1 - s)))), got[n + i]);
        try std.testing.expectEqual(native.bf(v * (g * s)), got[2 * n + i]);
    }
}
test "CUDA frozen vocabulary LoRA grouped gates reduce repeated rows and accumulate sibling gradients" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    var t = native.Tape{ .a = arena.allocator(), .e = &e };
    const x = try t.input(&.{ 1, 3, 2, -1 });
    const gate = try t.input(&.{ 2, 4, -1, 0.5 });
    const expanded = try t.repeat(x, 4, 2);
    const mixed = try t.product(expanded, gate, 4, 2);
    const out = try t.reduce(mixed, 4, 2, 1, 0.5);
    try fill(&t, try x.grad(), 1);
    try fill(&t, try out.grad(), 1);
    try t.backward();
    try std.testing.expectEqualSlices(f32, &.{ 3, 9, -0.5, 0.25 }, try t.read(out.v));
    try std.testing.expectEqualSlices(f32, &.{ 4, 4, 0.75, 0.75 }, try t.read(try x.grad()));
    try std.testing.expectEqualSlices(f32, &.{ 2, 2, 0.5, 0.5 }, try t.read(try gate.grad()));
}

test "CUDA frozen vocabulary LoRA scaled gates preserve ordered values and seeded adjoints" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var random = std.Random.DefaultPrng.init(913);
    var values: [16387]f32 = undefined;
    for (&values) |*v| v.* = 16 * random.random().float(f32) - 8;
    @memcpy(values[0..5], &[_]f32{ 0, 1e-10, -1e-10, 20, -20 });
    for ([_]native.Tape.Act{ .gelu_tanh, .gelu, .silu, .sigmoid }, [_]f32{ 1, 1, 0.25, 0.7 }) |kind, scale| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        defer e.finishInvocation();
        var t = native.Tape{ .a = arena.allocator(), .e = &e };
        const x = try t.input(&values);
        const y = try t.act(x, kind, scale);
        try fill(&t, try y.grad(), -0.75);
        try t.backward();
        const outputs = try t.read(y.v);
        const grads = try t.read(try x.grad());
        for (values, outputs, grads) |u, actual, grad| {
            const z = u * scale;
            const expected: f32, const derivative: f32 = switch (kind) {
                .gelu_tanh => blk: {
                    const h = std.math.tanh(0.79788456 * z * (1 + 0.044715 * z * z));
                    break :blk .{ 0.5 * z * (1 + h), 0.5 * scale * (1 + h + z * (1 - h * h) * 0.79788456 * (1 + 3 * 0.044715 * z * z)) };
                },
                .gelu => blk: {
                    const h = 0.5 * (1 + @as(f32, @floatCast(@import("antfly_tile").vmath.erfF64(z * 0.70710678))));
                    break :blk .{ z * h, scale * (h + z * 0.39894228 * @exp(-0.5 * z * z)) };
                },
                .sigmoid, .silu => blk: {
                    const h = 1 / (1 + @exp(-z));
                    break :blk .{ if (kind == .silu) z * h else h, scale * h * (if (kind == .silu) 1 + z * (1 - h) else 1 - h) };
                },
                else => unreachable,
            };
            try std.testing.expectEqual(expected, actual);
            try std.testing.expectEqual(-0.75 * derivative, grad);
        }
    }
}

test "CUDA frozen vocabulary LoRA selected gates keep stable ties and scatter softmax gradients" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    var t = native.Tape{ .a = arena.allocator(), .e = &e };
    const x = try t.input(&.{ 0, 1, 1, 1, 2, 3, 0, 3 });
    var ids: [4]u32 = undefined;
    const selection = try t.select(x, 4, 2);
    const out = selection.weights;
    try std.testing.expectEqual(0, e.metrics.readbacks);
    try selection.indices.copyToHost(&ctx, std.mem.sliceAsBytes(&ids));
    try ctx.synchronize();
    try std.testing.expectEqualSlices(u32, &.{ 1, 2, 1, 3 }, &ids);
    try (try out.grad()).copyFromHost(&ctx, std.mem.sliceAsBytes(&[_]f32{ 1, 3, -1, 3 }));
    try t.backward();
    try std.testing.expectEqualSlices(f32, &.{ 0, -0.5, 0.5, 0, 0, -1, 0, 1 }, try t.read(try x.grad()));
}

test "CUDA frozen vocabulary LoRA top-k uses ordered softmax and seed contraction" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    var t = native.Tape{ .a = arena.allocator(), .e = &e };
    const logits = [_]f32{ 2.7, 2.5, 1.22, 1, 0.91, 0.35, -0.17, -4.1, -5 };
    const seed = [_]f32{ 0.7, 2.1, -0.5, 3.02, -2.1, 0.9, -0.13, 4.6 };
    const x = try t.input(&logits);
    const y = (try t.select(x, logits.len, seed.len)).weights;
    try (try y.grad()).copyFromHost(&ctx, std.mem.sliceAsBytes(&seed));
    try t.backward();
    var p: [seed.len]f32 = undefined;
    var sum: f32 = 0;
    for (&p, logits[0..seed.len]) |*v, z| {
        v.* = @exp(z - logits[0]);
        sum += v.*;
    }
    var center: f32 = 0;
    for (&p, seed) |*v, g| {
        v.* /= sum;
        center = @mulAdd(f32, v.*, g, center);
    }
    try std.testing.expectEqualSlices(f32, &p, try t.read(y.v));
    const dx = try t.read(try x.grad());
    for (p, seed, dx[0..seed.len]) |v, g, actual| try std.testing.expectEqual(v * (g - center), actual);
    try std.testing.expectEqual(0, dx[seed.len]);
}

test "CUDA frozen vocabulary LoRA THD tails and grouped adjoints match dense float64 attention" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    const n = 17;
    const h = 2;
    for ([_]usize{ 72, 256 }) |width| {
        const causal = width == 256;
        const kv: usize = if (causal) 1 else h;
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        defer e.finishInvocation();
        const a = arena.allocator();
        var t = native.Tape{ .a = a, .e = &e };
        const q = try perturb(&t, n * h * width, 12, 0);
        const k = try perturb(&t, n * kv * width, 29, 0);
        const v = try perturb(&t, n * kv * width, 51, 0);
        const out = try t.attention(q, k, v, n, width, causal);
        const seed = try t.zeros(out.n);
        for (seed, 0..) |*g, i| g.* = direction(i, 7);
        try (try out.grad()).copyFromHost(&ctx, std.mem.sliceAsBytes(seed));
        try fill(&t, try k.grad(), 0.125);
        try t.backward();
        const qv = try t.read(q.v);
        const keys = try t.read(k.v);
        const values = try t.read(v.v);
        const y = try a.alloc(f64, out.n);
        const dq = try a.alloc(f64, q.n);
        const dk = try a.alloc(f64, k.n);
        const dv = try a.alloc(f64, v.n);
        @memset(y, 0);
        @memset(dq, 0);
        @memset(dk, 0.125);
        @memset(dv, 0);
        const scale = 1 / @sqrt(@as(f64, @floatFromInt(width)));
        for (0..n * h) |i| {
            const count = if (causal) i / h + 1 else n;
            const head = i % h / (h / kv);
            const base = i * width;
            var p: [n]f64 = @splat(0);
            var dp: [n]f64 = @splat(0);
            var denom: f64 = 0;
            for (0..count) |j| {
                const off = (j * kv + head) * width;
                for (0..width) |c| {
                    p[j] += @as(f64, qv[base + c]) * keys[off + c];
                    dp[j] += @as(f64, seed[base + c]) * values[off + c];
                }
                p[j] = @exp(p[j] * scale);
                denom += p[j];
            }
            var mean: f64 = 0;
            for (0..count) |j| {
                p[j] /= denom;
                mean += p[j] * dp[j];
            }
            for (0..count) |j| {
                const off = (j * kv + head) * width;
                const ds = p[j] * (dp[j] - mean) * scale;
                for (0..width) |c| {
                    y[base + c] += p[j] * values[off + c];
                    dq[base + c] += ds * keys[off + c];
                    dk[off + c] += ds * qv[base + c];
                    dv[off + c] += p[j] * seed[base + c];
                }
            }
        }
        inline for (.{ y, dq, dk, dv }, .{ out.v, try q.grad(), try k.grad(), try v.grad() }) |expected, b| {
            for (expected, try t.read(b)) |ref, z| try std.testing.expectApproxEqAbs(ref, @as(f64, z), 2e-5);
        }
    }
}
test "CUDA frozen vocabulary LoRA view gradients share backing and recycled storage clears every lane" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    var t = native.Tape{ .a = arena.allocator(), .e = &e };
    const first = try t.row(256);
    const gradients = try first.grad();
    try fill(&t, gradients, 7);
    try std.testing.expectError(error.InvalidGradientOwner, first.sub(1, 15).retireGradient());
    try first.retireGradient();
    try std.testing.expectError(error.RetiredTrainingGradient, first.sub(1, 15).grad());
    const second = try t.row(65);
    const tail = try second.sub(32, 33).sub(16, 17).grad();
    try fill(&t, tail, 3);
    const reused = try second.grad();
    try std.testing.expectEqual(gradients.ptr, reused.ptr);
    try std.testing.expectEqual(65 * 4, reused.len);
    for (try t.read(reused), 0..) |v, i| try std.testing.expectEqual(@as(f32, if (i < 48) 0 else 3), v);
    try std.testing.expectEqual(1, e.metrics.gradient_reuses);
}

test "CUDA frozen vocabulary LoRA expert schedule resolves before binding" {
    const Schedule = @import("ml").graph.training.RoutedFeedForward.Schedule;
    try std.testing.expectEqual(.grouped, try Schedule.auto.resolve(.grouped));
    try std.testing.expectEqual(.packed_tiles, try Schedule.auto.resolve(.packed_tiles));
    try std.testing.expectEqual(.grouped, try Schedule.grouped.resolve(.ordered_tiles));
    try std.testing.expectError(error.UnsupportedExpertSchedule, Schedule.packed_tiles.resolve(.grouped));
    try std.testing.expectError(error.UnsupportedExpertSchedule, Schedule.ordered_tiles.resolve(.packed_tiles));
    try std.testing.expectEqual(.ordered_tiles, try Schedule.auto.resolve(.ordered_tiles));
    try std.testing.expectEqual(.packed_tiles, try Schedule.packed_tiles.resolve(.ordered_tiles));
    try std.testing.expectEqual(.packed_tiles, try Schedule.auto.forAdapter(.auto, .ordered_tiles));
    try std.testing.expectEqual(.packed_tiles, try Schedule.auto.forAdapter(.packed_tiles, .ordered_tiles));
    try std.testing.expectEqual(.ordered_tiles, try Schedule.auto.forAdapter(.ordered_tiles, .ordered_tiles));
    try std.testing.expectEqual(.grouped, try Schedule.auto.forAdapter(.grouped, .ordered_tiles));
    try std.testing.expectEqual(.grouped, try Schedule.grouped.forAdapter(.ordered_tiles, .ordered_tiles));
}

test "CUDA frozen vocabulary LoRA device routes match grouped cuBLAS with tails and transposed packed weights" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor > 1) return error.SkipZigTest;
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    const a = arena.allocator();
    const n = 19;
    const k = 64;
    const h = 32;
    var experts: [4]native.Expert = undefined;
    var rand = std.Random.DefaultPrng.init(991);
    for (&experts, 0..) |*expert, id| {
        inline for (.{ &expert.gate, &expert.up, &expert.down }, 0..) |m, j| {
            const bytes = try a.alloc(u8, k * h / 2);
            rand.random().bytes(bytes);
            const scales = try a.alloc(u8, k * h / 16);
            for (scales, 0..) |*v, i| v.* = @intCast(44 + i % 9);
            const factor = try a.create(f32);
            factor.* = 0.013 * @as(f32, @floatFromInt(id + 1));
            m.* = .{ .w = try e.store(bytes), .scales = try e.store(scales), .factor = try e.store(std.mem.asBytes(factor)), .k = if (j == 2) h else k, .n = if (j == 2) k else h };
        }
    }
    const bank = try native.ExpertBank.init(a, &e, &experts);
    var logits: [n * 4]f32 = @splat(-2);

    for (0..n) |i| {
        const second = i % 3;

        logits[i * 4 + 3] = 1;
        logits[i * 4 + second] = 0.5;
    }
    const schedule = e.expert_schedule;
    try std.testing.expect(schedule != .grouped);
    e.expert_schedule = .grouped;
    const reference = try native.ExpertBank.init(a, &e, &experts);
    e.expert_schedule = schedule;
    try std.testing.expect(reference.host != null);
    try std.testing.expectEqual(0, reference.table.len);
    var input: [n * k]f32 = undefined;
    var seed: [n * k]f32 = undefined;
    for (&input, &seed, 0..) |*v, *s, i| {
        v.* = direction(i, 1);
        s.* = direction(i, 7);
    }
    var ref: [3][]const f32 = undefined;
    inline for (.{ false, true }) |device| {
        var t = native.Tape{ .a = a, .e = &e };
        const x = try t.input(&input);
        const router = try t.input(&logits);
        const sel = try t.select(router, 4, 2);
        const reads = e.metrics.readbacks;
        const y = try t.routedBank(x, sel, if (device) bank else reference);
        try (try y.grad()).copyFromHost(&ctx, std.mem.sliceAsBytes(&seed));
        try t.backward();
        try std.testing.expectEqual(reads + @as(usize, @intFromBool(!device)), e.metrics.readbacks);
        inline for (.{ y.v, try x.grad(), try router.grad() }, 0..) |b, i| {
            const got = try t.read(b);
            if (device) {
                var worst: f32 = 0;
                var changed: usize = 0;
                for (ref[i], got) |old, new| {
                    worst = @max(worst, @abs(old - new));
                    changed += @intFromBool(native.bf(old) != native.bf(new));
                    try std.testing.expect(std.math.isFinite(new));
                }
                errdefer std.debug.print(" projection={d} max={d} changed={d} ", .{ i, worst, changed });
                try std.testing.expect(worst < 1e-7);
                try std.testing.expectEqual(0, changed);
            } else ref[i] = got;
        }
        e.finishInvocation();
    }
    try std.testing.expectEqual(6, e.metrics.bank_products);
    try std.testing.expectEqual(n * 2, e.metrics.device_routes);
}

test "CUDA frozen vocabulary LoRA ordered expert products match grouped projections and adjoints" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    if (native.ExpertBank.support(&ctx) != .ordered_tiles) return error.SkipZigTest;
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    // Exact comparison depends on the grouped reference's selected
    // reduction trees. A library upgrade needs a fresh qualification.
    const exact = blas.version == 131100;
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    const a = arena.allocator();
    // Mix singleton, split-K, striped and serial groups. A tail of one
    // route in a longer group must keep the whole group's reduction.
    const counts = [_]usize{ 1, 2, 9, 16, 17, 25, 33, 60, 65, 73, 81, 97, 129, 161, 188, 193, 360, 361, 400, 401 };
    const n = comptime blk: {
        var total: usize = 0;
        for (counts) |count| total += count;
        break :blk total;
    };
    const k = 2048;
    const h = 512;
    var experts: [counts.len]native.Expert = undefined;
    var rand = std.Random.DefaultPrng.init(357);
    const ids = try a.alloc(u32, n);
    var start: usize = 0;
    for (&experts, counts, 0..) |*expert, count, id| {
        @memset(ids[start..][0..count], @intCast(id));
        start += count;
        inline for (.{ &expert.gate, &expert.up, &expert.down }, 0..) |m, j| {
            const bytes = try a.alloc(u8, k * h / 2);
            rand.random().bytes(bytes);
            const scales = try a.alloc(u8, k * h / 16);
            for (scales) |*v| v.* = 20 + rand.random().uintLessThan(u8, 40);
            const factor = try a.create(f32);
            factor.* = 0.017;
            m.* = .{ .w = try e.store(bytes), .scales = try e.store(scales), .factor = try e.store(std.mem.asBytes(factor)), .k = if (j == 2) h else k, .n = if (j == 2) k else h };
        }
    }
    const indices = try e.store(std.mem.sliceAsBytes(ids));
    const input = try a.alloc(f32, n * k);
    const seed = try a.alloc(f32, n * k);
    const weights = try a.alloc(f32, n);
    for ([_][]f32{ input, seed, weights }) |values| {
        for (values) |*v| v.* = rand.random().float(f32) - 0.5;
    }
    var ref: [3][]const f32 = undefined;
    const Schedule = @import("ml").graph.training.RoutedFeedForward.Schedule;
    for ([_]Schedule{ .grouped, .ordered_tiles }) |schedule| {
        e.expert_schedule = schedule;
        const bank = try native.ExpertBank.init(a, &e, &experts);
        var t = native.Tape{ .a = a, .e = &e };
        const x = try t.input(input);
        const gates = try t.input(weights);
        const reads = e.metrics.readbacks;
        const y = try t.routedBank(x, .{ .weights = gates, .indices = indices, .plan = try .init(n, 1, experts.len) }, bank);
        try (try y.grad()).copyFromHost(&ctx, std.mem.sliceAsBytes(seed));
        try t.backward();
        try std.testing.expectEqual(reads + @as(usize, @intFromBool(schedule == .grouped)), e.metrics.readbacks);
        for ([_]cuda.DeviceBuffer{ y.v, try x.grad(), try gates.grad() }, 0..) |b, i| {
            const got = try t.read(b);
            if (schedule == .grouped) {
                ref[i] = got;
                continue;
            }
            // Keep checking the complete tape across library upgrades,
            // allowing 0.1% relative L2 error for other reduction trees.
            var delta2: f64 = 0;
            var norm2: f64 = 0;
            for (ref[i], got, 0..) |expected, actual, ix| {
                errdefer std.debug.print("field {d}, group size {d}, index {d}\n", .{ i, counts[ids[ix / (got.len / n)]], ix });
                if (exact) try std.testing.expectEqual(expected, actual);
                const diff = @as(f64, expected) - actual;
                delta2 += diff * diff;
                norm2 += @as(f64, expected) * expected;
            }
            try std.testing.expect(norm2 > 0 and std.math.isFinite(norm2));
            try std.testing.expect(delta2 <= 1e-6 * norm2);
        }
        e.finishInvocation();
    }
    try std.testing.expectEqual(6, e.metrics.bank_products);
}

test "CUDA frozen vocabulary LoRA ordered vision normalization preserves BF16 midpoints" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    var t = native.Tape{ .a = arena.allocator(), .e = &e };
    const width = 1152;
    var input: [width * 7]f32 = undefined;
    var weight: [width]f32 = undefined;
    var bias: [width]f32 = undefined;
    for (&input, 0..) |*v, i| v.* = direction(i, 3) + 0.256;
    for (&weight, &bias, 0..) |*w, *b, i| {
        w.* = direction(i, 2);
        b.* = direction(i, 5);
    }
    const source = try t.input(&input);
    const y = try t.norm(source, &weight, &bias, width, 0);
    var seed: [width * 7]f32 = undefined;
    for (&seed, 0..) |*v, i| v.* = direction(i, 9);
    try (try y.grad()).copyFromHost(&ctx, std.mem.sliceAsBytes(&seed));
    // A sibling may have already seeded the input adjoint.
    try fill(&t, try source.grad(), 0.125);
    try t.backward();
    try std.testing.expectEqual(0, e.metrics.readbacks);
    const values = try t.read(y.v);
    const dx = try t.read(try source.grad());
    const scale: f32 = 1.0 / @as(f32, width);
    for (0..7) |row| {
        const x = input[row * width ..][0..width];
        var mean: f32 = 0;
        for (x) |v| mean += v;
        mean *= scale;
        var ss: f32 = 0;
        for (x) |v| ss += (v - mean) * (v - mean);
        const inv = 1 / @sqrt(ss * scale + 1e-6);
        var avg: f64 = 0;
        var dot: f64 = 0;
        var ordered_sum: f32 = 0;
        var ordered_dot: f32 = 0;
        for (x, 0..) |v, i| {
            const z = (v - mean) * inv;
            try std.testing.expectEqual(z * weight[i] + bias[i], values[row * width + i]);
            const d = @as(f64, seed[row * width + i]) * weight[i];
            const g = seed[row * width + i] * weight[i];
            ordered_sum += g;
            ordered_dot += g * z;
            avg += d;
            dot += d * z;
        }
        for (x, 0..) |v, i| {
            const d = @as(f64, seed[row * width + i]) * weight[i];
            const expected = 0.125 + inv * (d - (avg + dot * ((v - mean) * inv)) / width);
            const g = seed[row * width + i] * weight[i];
            const correction = (ordered_dot * ((v - mean) * inv) + ordered_sum) * scale;
            try std.testing.expectEqual(0.125 + inv * (g - correction), dx[row * width + i]);
            try std.testing.expectApproxEqAbs(expected, @as(f64, dx[row * width + i]), 1e-5);
        }
    }
}

test "CUDA frozen vocabulary LoRA checkpoint spans stop at shard, gap, overlap and upload limits" {
    const Upload = @import("finetune/adapter_bindings.zig").Bank.Upload;
    const Reader = @import("models/safetensors.zig").MMapReader;
    var files: [2]Reader = undefined;
    var parts = [_]Upload{
        .{ .reader = &files[0], .start = 4, .end = 8, .dst = undefined },
        .{ .reader = &files[0], .start = 12, .end = 16, .dst = undefined },
        .{ .reader = &files[1], .start = 16, .end = 20, .dst = undefined },
    };
    try std.testing.expectEqual(0, Upload.endOfSpan(&.{}));
    try std.testing.expectEqual(2, Upload.endOfSpan(&parts));
    parts[1].start = 7;
    try std.testing.expectEqual(1, Upload.endOfSpan(&parts));
    parts[1].start = 25;
    parts[1].end = 29;
    try std.testing.expectEqual(1, Upload.endOfSpan(&parts));
    parts[1].start = 8;
    parts[1].end = 4 + (64 << 20);
    try std.testing.expectEqual(2, Upload.endOfSpan(&parts));
    parts[1].end += 1;
    try std.testing.expectEqual(1, Upload.endOfSpan(&parts));
}

test "CUDA frozen vocabulary LoRA segmented clipping preserves chunk order and rejects invalid updates" {
    const adam = @import("ops/cuda/adamw_f32.zig");
    const slots = @import("finetune/cuda_adam_slots.zig");
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    const a = std.testing.allocator;
    var opt = try slots.Update.init(a);
    defer opt.deinit(&ctx);
    var reference = try @import("ops/cuda/training_math.zig").Module.init(&ctx);
    defer reference.deinit(&ctx);
    const ends = [_]u32{ 0, 65540, 65543, 131087, 131088 };
    const n = ends[4];
    try std.testing.expectError(error.InvalidShape, adam.Segments.init(&ctx, &.{ 0, 5, 5 }));
    var segments = try adam.Segments.init(&ctx, &ends);
    defer segments.deinit(&ctx);
    var parameter = try slots.Parameter.init(a, &ctx, n, null);
    defer parameter.deinit(&ctx);
    var scratch = try cuda.DeviceBuffer.alloc(&ctx, 4096);
    defer scratch.free(&ctx);
    var losses = try cuda.DeviceBuffer.alloc(&ctx, 8);
    defer losses.free(&ctx);
    const g = try a.alloc(f32, n);
    defer a.free(g);
    for (g, 0..) |*v, i| v.* = direction(i, 8);
    @memset(g[ends[1]..ends[2]], 0);
    const probe = try a.alloc(f32, n);
    defer a.free(probe);
    defer ctx.synchronize() catch unreachable;
    try parameter.gradient.copyFromHost(&ctx, std.mem.sliceAsBytes(g));
    var norms: [4]f32 = undefined;
    const partial = try scratch.borrowRange(256, 256);
    for (ends[1..], 0..) |end, i| {
        const len = end - ends[i];
        try reference.launchNorm(&ctx, .chunks, partial, try parameter.gradient.borrowRange(ends[i] * 4, len * 4), len);
        try reference.launchNorm(&ctx, .finish, try scratch.borrowRange(i * 4, 4), partial, (len - 1) / 65536 + 1);
    }
    try (try scratch.borrowRange(0, 16)).copyToHost(&ctx, std.mem.asBytes(&norms));
    try ctx.synchronize();
    var ss: f64 = 0;
    for (norms) |v| ss += @as(f64, v) * v;
    for (0..3) |i| {
        const labels = [_]f32{ 1, if (i == 0) std.math.nan(f32) else 3 };
        g[n - 1] = if (i == 1) std.math.inf(f32) else direction(n - 1, 8);
        try parameter.gradient.copyFromHost(&ctx, std.mem.sliceAsBytes(g));
        try losses.copyFromHost(&ctx, std.mem.asBytes(&labels));
        const token = try opt.module.reduceAndClip(&ctx, segments, parameter.gradient, losses, scratch, 1, 1e-6);
        try opt.runGuarded(&ctx, parameter, 1, 0.001, token);
        var result: adam.Report = undefined;
        try token.copyToHost(&ctx, std.mem.asBytes(&result));
        try ctx.synchronize();
        if (i < 2) {
            try std.testing.expect(result.scale < 0);
            for ([_]cuda.DeviceBuffer{ parameter.values, parameter.first_moment, parameter.second_moment }) |buf| {
                try buf.copyToHost(&ctx, std.mem.sliceAsBytes(probe));
                try ctx.synchronize();
                for (probe) |v| try std.testing.expectEqual(0, v);
            }
        } else {
            try std.testing.expectEqual(@sqrt(ss), result.norm);
            try std.testing.expectEqual(@as(f32, @floatCast(1 / (@sqrt(ss) + 1e-6))), result.scale);
            try std.testing.expectEqual(2, result.loss);
            try std.testing.expectEqual(2, result.active_a);
            try std.testing.expectEqual(1, result.active_b);
            try parameter.first_moment.copyToHost(&ctx, std.mem.sliceAsBytes(probe));
            try ctx.synchronize();
            for (g, probe) |v, m| {
                const scaled = v * result.scale;
                try std.testing.expectEqual(@mulAdd(f32, -0.9, scaled, scaled), m);
            }
        }
    }
}

test "CUDA frozen vocabulary LoRA checkpoint replay preserves mixed residual gradients across rewinds" {
    const Region = struct {
        pub fn forward(_: @This(), t: *native.Tape, x: native.Row) !native.Row {
            const h = try t.act(x, .sigmoid, 1);
            return t.sum(x, try t.product(h, x, 16, 1));
        }
    };
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const n = 1024;
    var input: [n]f32 = undefined;
    var seed: [n]f32 = undefined;
    for (&input, &seed, 0..) |*x, *v, i| {
        x.* = direction(i, 6);
        v.* = direction(i, 2);
    }
    var ref: [2][]const f32 = undefined;
    var previous: usize = 0;
    for (0..3) |pass| {
        defer e.finishInvocation();
        e.activations = if (pass == 0) .retained else .checkpointed;
        var t = native.Tape{ .a = arena.allocator(), .e = &e, .record = pass != 2 };
        const x = try t.input(&input);
        const y = try t.region(x, Region{});
        const z = try t.region(y, Region{});
        const out = try t.sum(x, z);
        if (pass == 0) previous = e.cursor else try std.testing.expect(e.cursor < previous);
        const values = try t.read(out.v);
        if (pass == 0) ref[0] = values else try std.testing.expectEqualSlices(f32, ref[0], values);
        if (pass == 2) break;
        try (try out.grad()).copyFromHost(&ctx, std.mem.asBytes(&seed));
        try t.backward();
        const dx = try t.read(try x.grad());
        if (pass == 0) ref[1] = dx else try std.testing.expectEqualSlices(f32, ref[1], dx);
    }
    try std.testing.expectEqual(2, e.metrics.replayed_regions);
}

test "CUDA frozen vocabulary LoRA ordered token attention preserves projection midpoints" {
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    var blas = try Blas.open(&ctx);
    defer blas.deinit();
    var e = native.Engine{ .a = std.testing.allocator, .ctx = &ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    defer e.finishInvocation();
    var t = native.Tape{ .e = &e, .a = arena.allocator() };
    const n = 129;
    const width = 72;
    const a = try t.zeros(n * width / 2);
    const input = try t.zeros(n * width);
    const values = try t.zeros(n * width);
    var rng = std.Random.DefaultPrng.init(54);
    for (input, values) |*x, *v| {
        x.* = rng.random().float(f32) * 3 - 1.5;
        v.* = rng.random().float(f32) * 3 - 1.5;
    }
    for (a, 0..) |*angle, i| angle.* = @as(f32, @floatFromInt(i % 128)) / 32;
    const rotated = try t.rotate(try t.input(input), a, n, width);
    const out = try t.attention(rotated, rotated, try t.input(values), n, width, false);
    const q = try t.read(rotated.v);
    const y = try t.read(out.v);
    const scale = 1 / @sqrt(@as(f32, width));
    for (0..n) |i| {
        const base = i * width;
        for (0..width / 2) |j| {
            const x = input[base + j];
            const v = input[base + j + width / 2];
            const angle = a[i * width / 2 + j];
            try std.testing.expectEqual(native.bf(x * @cos(angle) - v * @sin(angle)), native.bf(q[base + j]));
            try std.testing.expectEqual(native.bf(v * @cos(angle) + x * @sin(angle)), native.bf(q[base + j + width / 2]));
        }
        var prob: [n]f32 = undefined;
        var max: f32 = -std.math.inf(f32);
        for (&prob, 0..) |*p, j| {
            var sum: f32 = 0;
            for (0..width) |d| sum = @mulAdd(f32, q[base + d], q[j * width + d], sum);
            p.* = sum * scale;
            max = @max(max, p.*);
        }
        var total: f32 = 0;
        for (&prob) |*p| {
            p.* = @exp(p.* - max);
            total += p.*;
        }
        var expected: [width]f32 = @splat(0);
        for (prob, 0..) |p, j| for (&expected, values[j * width ..][0..width]) |*v, w| {
            v.* += w * (p / total);
        };
        try std.testing.expectEqualSlices(f32, &expected, y[base..][0..width]);
    }
}
