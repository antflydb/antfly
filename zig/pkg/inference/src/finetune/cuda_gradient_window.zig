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

//! Accumulate rank-local FP32 gradients on device before one grouped average.
const std = @import("std");
const regions = @import("ml").graph.training.regions;
const cuda = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const Blas = @import("../ops/cuda/libraries.zig").Cublas;
const Math = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;

pub fn Window(comptime n: usize) type {
    return struct {
        const Self = @This();
        folds: [3]regions.Program(regions.Slot) = @splat(.{}),
        storage: Buffer = .{},
        sums: [n]Buffer = @splat(.{}),
        blas: ?Blas = null,
        math: Math = .{},

        pub fn init(allocator: std.mem.Allocator, ctx: *Context, gradients: [n]Buffer, accumulate: bool, clip: bool) !Self {
            var self = Self{};
            errdefer self.deinit(ctx);
            if (accumulate or clip) self.blas = try Blas.init(ctx.stream);
            if (accumulate) {
                for (&self.folds, [_]regions.SlotPhase{ .first, .middle, .last }) |*fold, phase| fold.* = try regions.slotProgram(allocator, phase);
                var lengths: [n]usize = undefined;
                for (&lengths, gradients) |*len, g| len.* = g.len;
                const plan = try @import("../ops/cuda/buffer.zig").WorkspaceLayout(n).initAligned(lengths, 16);
                self.storage = try Buffer.alloc(ctx, plan.bytes);
                self.sums = try plan.bind(self.storage);
            }
            return self;
        }

        pub fn deinit(self: *Self, ctx: *Context) void {
            if (self.blas) |*blas| {
                ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                blas.deinit();
            }
            self.math.deinit(ctx);
            self.storage.free(ctx);
        }

        fn validate(gradients: [n]Buffer) ![n]usize {
            var lengths: [n]usize = undefined;
            for (gradients, &lengths) |g, *len| {
                if (g.len == 0 or g.len % 4 != 0 or g.len / 4 > std.math.maxInt(u32)) return error.InvalidShape;
                len.* = g.len;
            }
            try cuda.validateRegions(n, gradients, lengths, @splat(4), 0);
            return lengths;
        }

        pub fn scale(self: *Self, ctx: *Context, gradients: [n]Buffer, factor: f32) !void {
            if (factor == 1) return;
            if (!std.math.isFinite(factor) or factor < 0 or self.blas == null) return error.InvalidGradientScale;
            _ = try validate(gradients);
            for (gradients) |g| try self.blas.?.scaleF32(ctx.stream, @ptrFromInt(g.ptr), g.len / 4, factor);
        }

        pub fn add(self: *Self, ctx: *Context, gradients: [n]Buffer, micro: usize, count: u32) !void {
            const phase = try regions.foldPhase(micro, count) orelse return;
            const index: usize = switch (phase) {
                .first => 0,
                .middle => 1,
                .last => 2,
                else => unreachable,
            };
            const program = &self.folds[index];
            if (program.len == 0) return error.MissingGradientWindow;
            const lengths = try validate(gradients);
            for (self.sums, lengths) |sum, len| if (sum.len != len) return error.InvalidShape;
            try cuda.validateRegions(2 * n, gradients ++ self.sums, lengths ++ lengths, @splat(4), n);
            for (program.steps()) |step| switch (step.op) {
                .gradient_copy => for (self.sums, gradients) |sum, g| try sum.copyFromDevice(ctx, g, g.len),
                .gradient_sum => {
                    const partial = step.args[0] == .partial;
                    const dest = if (partial) self.sums else gradients;
                    const src = if (partial) gradients else self.sums;
                    for (dest, src) |dst, value| try self.math.accumulateF32(ctx, dst, value, @intCast(dst.len / 4));
                },
                .gradient_scale => try self.scale(ctx, gradients, 1 / @as(f32, @floatFromInt(count))),
                else => unreachable,
            };
        }
    };
}
