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

//! Resident FP32 AdamW parameter slots. Each program runs over all
//! parameters in register order, with one synchronization by its owner.
const std = @import("std");
const cuda = @import("../ops/cuda/buffer.zig");
const Buffer = cuda.DeviceBuffer;
const Context = @import("../ops/cuda/context.zig").CudaContext;
const AdamW = @import("../ops/cuda/adamw_f32.zig").Module;
const regions = @import("ml").graph.training.regions;
const Window = @import("cuda_gradient_window.zig").Window;

pub fn validLearningRate(rate: f64) bool {
    const device_rate: f32 = @floatCast(rate);
    return std.math.isFinite(device_rate) and device_rate > 0;
}

pub const Parameter = struct {
    storage: Buffer = .{},
    values: Buffer = .{},
    gradient: Buffer = .{},
    first_moment: Buffer = .{},
    second_moment: Buffer = .{},

    pub fn init(allocator: std.mem.Allocator, ctx: *Context, count: usize, values: ?[]const f32) !Parameter {
        if (count == 0 or (values != null and values.?.len != count)) return error.InvalidShape;
        const bytes = try std.math.mul(usize, count, @sizeOf(f32));
        const Slot = enum { values, gradient, m, v };
        const plan = try cuda.WorkspaceLayout(Slot).initAligned(.init(.{ .values = bytes, .gradient = bytes, .m = bytes, .v = bytes }), 16);
        var p = Parameter{ .storage = try Buffer.alloc(ctx, plan.bytes) };
        errdefer p.deinit(ctx);
        const views = try plan.bindNamed(p.storage);
        p.values = views.get(.values);
        p.gradient = views.get(.gradient);
        p.first_moment = views.get(.m);
        p.second_moment = views.get(.v);
        const zeros = try allocator.alloc(f32, count);
        defer allocator.free(zeros);
        @memset(zeros, 0);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try p.values.copyFromHost(ctx, std.mem.sliceAsBytes(values orelse zeros));
        try p.first_moment.copyFromHost(ctx, std.mem.sliceAsBytes(zeros));
        try p.second_moment.copyFromHost(ctx, std.mem.sliceAsBytes(zeros));
        try ctx.synchronize();
        return p;
    }

    pub fn deinit(self: *Parameter, ctx: *Context) void {
        self.storage.free(ctx);
        self.* = .{};
    }

    fn operands(p: Parameter) [4]Buffer {
        return .{ p.values, p.gradient, p.first_moment, p.second_moment };
    }
};

pub const Update = struct {
    module: AdamW = .{},
    plain: regions.Program(regions.Slot),
    clipped: regions.Program(regions.Slot),

    pub fn init(a: std.mem.Allocator) !Update {
        return .{ .plain = try regions.slotProgram(a, .update), .clipped = try regions.slotProgram(a, .clipped_update) };
    }

    pub fn deinit(self: *Update, ctx: *Context) void {
        self.module.deinit(ctx);
    }

    /// Fuse the planner's scale into AdamW only for a single contiguous
    /// slot whose gradient has no remaining readers.
    pub fn runGuarded(self: *Update, ctx: *Context, p: Parameter, step: u32, rate: f32, report: Buffer) !void {
        if (!validLearningRate(rate)) return error.InvalidOptimizerState;
        const ops = self.clipped.steps();
        if (ops.len != 2 or ops[0].op != .gradient_scale or ops[1].op != .adamw_f32 or !ops[1].retire[1]) return error.InvalidTrainingGraph;
        try self.module.updateScaled(ctx, p.operands(), step, rate, .{ .weight_decay = 0 }, report);
    }

    /// Validate the whole group before the first in-place operation. The
    /// norm and reduction are already complete. Clipping must update all
    /// gradients before the first weight or moment can change.
    pub fn run(self: *Update, ctx: *Context, comptime n: usize, params: [n]Parameter, step: u32, rate: f64, window: ?*Window(n), scale: f32) !void {
        if (step == 0 or step > 1 << 24 or !validLearningRate(rate) or !std.math.isFinite(scale) or scale < 0 or scale > 1) return error.InvalidOptimizerState;
        const program = if (scale == 1) &self.plain else &self.clipped;
        var views: [4 * n]Buffer = undefined;
        var lengths: [4 * n]usize = undefined;
        var gradients: [n]Buffer = undefined;
        for (params, 0..) |p, i| {
            const bytes = p.values.len;
            if (bytes == 0 or bytes % 4 != 0 or bytes / 4 > std.math.maxInt(u32)) return error.InvalidShape;
            gradients[i] = p.gradient;
            for (p.operands(), 0..) |v, j| {
                if (v.len != bytes) return error.InvalidShape;
                views[4 * i + j] = v;
                lengths[4 * i + j] = bytes;
            }
        }
        try cuda.validateRegions(4 * n, views, lengths, @splat(4), 0);
        for (program.steps()) |instruction| switch (instruction.op) {
            .gradient_scale => try (window orelse return error.MissingGradientWindow).scale(ctx, gradients, scale),
            .adamw_f32 => for (params) |p| try self.module.update(ctx, p.operands(), step, @floatCast(rate), .{ .weight_decay = 0 }),
            else => unreachable,
        };
    }
};
