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

//! Exercise the training ABI and stream ordering before loading a checkpoint.
const std = @import("std");
const parallel = @import("ops/cuda/data_parallel.zig");
const Context = @import("ops/cuda/context.zig").CudaContext;
const Buffer = @import("ops/cuda/buffer.zig").DeviceBuffer;

pub fn main() !void {
    const world = try parallel.World.load();
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    if (ctx.info.device_count != 1) return error.ExpectedSingleVisibleDevice;
    var group = (try parallel.Group.init(world, ctx.stream)) orelse return error.RunWithDistributedLauncher;
    defer group.deinit();
    try group.agree(&ctx, @splat(23));
    if (world.size > 1) {
        if (group.agree(&ctx, @splat(@truncate(world.rank)))) |_| return error.UnnoticedReplicaMismatch else |err| {
            if (err != error.TrainingReplicaMismatch) return err;
        }
    }
    if (!try group.pause(&ctx, world.rank == 0)) return error.MissingRankZero;
    // Match serial validation bitwise, including an uneven last chunk.
    const expected_scores = [_]f64{ 1.0 / 3.0, 0.123456789012345, 1e-25, 0.0, 8.1 };
    var scores: [expected_scores.len]f64 = @splat(0);
    for (expected_scores, 0..) |value, row| {
        if (world.owns(row)) scores[row] = value;
    }
    try group.gatherScores(&ctx, &scores);
    if (!std.mem.eql(f64, &expected_scores, &scores)) return error.DistributedScoreMismatch;
    const rank: f32 = @floatFromInt(world.rank + 1);
    const size: f32 = @floatFromInt(world.size);
    var input = [_]f32{ rank, -rank, rank, rank };
    var output: [4]f32 = undefined;
    var buffer = try Buffer.alloc(&ctx, 16);
    defer buffer.free(&ctx);
    try buffer.copyFromHost(&ctx, std.mem.asBytes(&input));
    if (world.size > 1) {
        if (group.verifyState(&ctx, [_]Buffer{buffer})) |_| return error.UnnoticedOptimizerMismatch else |err| {
            if (err != error.TrainingReplicaMismatch) return err;
        }
    }
    try group.average([_]Buffer{ try buffer.borrowRange(0, 8), try buffer.borrowRange(8, 4) });
    try group.reduce(buffer.ptr + 12, 1, .sum);
    try buffer.copyToHost(&ctx, std.mem.asBytes(&output));
    try ctx.synchronize();
    const mean = (size + 1) / 2;
    for (output, [_]f32{ mean, -mean, mean, mean * size }) |value, expected| {
        if (!std.math.approxEqRel(f32, value, expected, 1e-5)) return error.CollectiveMismatch;
    }
    // Cross transport thresholds and include an unaligned final element.
    const count = 1024 * 1024 + 1;
    const payload = try std.heap.c_allocator.alloc(f32, count);
    defer std.heap.c_allocator.free(payload);
    var large = try Buffer.alloc(&ctx, count * 4);
    defer large.free(&ctx);
    @memset(payload, rank);
    try large.copyFromHost(&ctx, std.mem.sliceAsBytes(payload));
    try group.average([_]Buffer{large});
    try large.copyToHost(&ctx, std.mem.sliceAsBytes(payload));
    try ctx.synchronize();
    for (payload) |value| if (!std.math.approxEqRel(f32, value, mean, 1e-5)) return error.LargeCollectiveMismatch;
    for (0..world.size) |root| {
        const bytes = std.mem.sliceAsBytes(payload)[0 .. large.len - 1];
        const expected: u8 = @truncate(root +% 173);
        @memset(bytes, if (world.rank == root) expected else ~expected);
        try large.copyFromHost(&ctx, bytes);
        try group.broadcastBytes(large.ptr, bytes.len, root);
        try large.copyToHost(&ctx, bytes);
        try ctx.synchronize();
        if (!std.mem.allEqual(u8, bytes, expected)) return error.BroadcastMismatch;
    }

    // A local update could match the sign of a global update. Check moments
    // as well as weights to distinguish the gradient magnitudes.
    const Parameter = @import("finetune/frozen_head_lora_cuda.zig").Parameter;
    var optimizer: @import("ops/cuda/adamw_f32.zig").Module = .{};
    defer optimizer.deinit(&ctx);
    var param = try Parameter.init(std.heap.c_allocator, &ctx, 4, &.{ 0, 0, 0, 0 });
    defer param.deinit(&ctx);
    try param.gradient.copyFromDevice(&ctx, buffer, 16);
    try param.update(&ctx, &optimizer, 1, 0.01);
    var weights: [4]f32 = undefined;
    var first: [4]f32 = undefined;
    var second: [4]f32 = undefined;
    try param.values.copyToHost(&ctx, std.mem.asBytes(&weights));
    try param.first_moment.copyToHost(&ctx, std.mem.asBytes(&first));
    try param.second_moment.copyToHost(&ctx, std.mem.asBytes(&second));
    try ctx.synchronize();
    for (output, weights, first, second) |grad, w, m, v| {
        if (!std.math.approxEqRel(f32, m, 0.1 * grad, 1e-4) or
            !std.math.approxEqRel(f32, v, 0.001 * grad * grad, 1e-4) or
            !std.math.approxEqRel(f32, w, if (grad > 0) -0.01 else 0.01, 1e-4))
            return error.CollectiveOptimizerMismatch;
    }
    try group.verifyState(&ctx, [_]Buffer{ param.values, param.first_moment, param.second_moment });
    std.debug.print("NCCL rank {d}/{d} on {s} passed SUM, grouped AVG, MAX, byte broadcast, stream ordering and fused AdamW, including exact FP64 score gathering\n", .{ world.rank, world.size, ctx.info.nameSlice() });
}

// Keep the host-only partition tests runnable without the CUDA build graph.
test {
    _ = parallel;
}

test "data parallel disjoint replay preserves global contrastive gradients" {
    // Uneven assignment, including an idle rank when only one tile exists.
    const rows = [_]f32{ 1, -2, 3, 4, -1, 7, 8 };
    for (1..10) |size| {
        for (1..9) |micro| {
            var assembled: [rows.len]f32 = @splat(0);
            var contributions: [rows.len]usize = @splat(0);
            var gradient: f32 = 0;
            for (0..size) |rank| {
                const world = parallel.World{ .rank = rank, .size = size };
                for (rows, 0..) |value, i| {
                    if (!world.owns(i / micro)) continue;
                    assembled[i] += value;
                    contributions[i] += 1;
                }
            }
            try std.testing.expectEqualSlices(f32, &rows, &assembled);
            for (contributions) |n| try std.testing.expectEqual(1, n);
            // Each row's VJP depends on every candidate, including peers.
            for (0..size) |rank| {
                const world = parallel.World{ .rank = rank, .size = size };
                for (assembled, 0..) |value, i| {
                    if (!world.owns(i / micro)) continue;
                    for (assembled) |candidate| gradient += value * candidate;
                }
            }
            try std.testing.expectEqual(@as(f32, 400), gradient);
        }
    }
}
