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

test "GLiDE CUDA focused test closure" {
    _ = @import("architectures/session_factory.zig");
    _ = @import("finetune/glide_training.zig");
    _ = @import("ops/cuda/cuda_compute.zig");
    _ = @import("ops/cuda/families/qwen35/glide/delta.zig");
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
