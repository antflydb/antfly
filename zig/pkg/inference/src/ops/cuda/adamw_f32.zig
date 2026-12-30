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

//! Fused AdamW with FP32 parameters, optimizer configuration and moment arithmetic.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const Config = @import("ml").graph.optimizers.AdamWConfig;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.adamw_f32).image;
}, catalog.adamw_f32_entries);

const Buffer = buffer.DeviceBuffer;
pub const Report = extern struct {
    loss: f64,
    norm: f64,
    scale: f32,
    active_a: u32,
    active_b: u32,
    reserved: u32,
};

/// Immutable prefix offsets split one contiguous gradient into A/B pairs.
/// Workspace holds the padded chunk grid, factor norms and the final guard.
pub const Segments = struct {
    offsets: Buffer,
    count: u32,
    stride: u32,
    elements: u32,

    pub fn init(ctx: *Context, offsets: []const u32) !Segments {
        if (offsets.len < 3 or offsets.len % 2 == 0 or offsets[0] != 0 or offsets.len > std.math.maxInt(i32)) return error.InvalidShape;
        var stride: u32 = 0;
        for (offsets[1..], 0..) |end, i| {
            if (end <= offsets[i]) return error.InvalidShape;
            stride = @max(stride, (end - offsets[i] - 1) / 65536 + 1);
        }
        if (stride > 65535 or offsets.len - 1 > std.math.maxInt(u32) / stride) return error.InvalidShape;
        var data = try Buffer.alloc(ctx, offsets.len * 4);
        errdefer data.free(ctx);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try data.copyFromHost(ctx, std.mem.sliceAsBytes(offsets));
        try ctx.synchronize();
        return .{ .offsets = data, .count = @intCast(offsets.len - 1), .stride = stride, .elements = offsets[offsets.len - 1] };
    }
    pub fn deinit(self: *Segments, ctx: *Context) void {
        self.offsets.free(ctx);
    }
};

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    pub fn update(self: *Module, ctx: *Context, tensors: [4]buffer.DeviceBuffer, step: u32, rate: f32, config: Config) !void {
        return self.updateScaled(ctx, tensors, step, rate, config, null);
    }

    pub fn reduceAndClip(self: *Module, ctx: *Context, segments: Segments, gradient: Buffer, losses: Buffer, workspace: Buffer, limit: f64, epsilon: f64) !Buffer {
        if (!std.math.isFinite(limit) or limit <= 0 or !std.math.isFinite(epsilon) or epsilon <= 0) return error.InvalidOptimizerState;
        if (losses.len == 0 or losses.len % 4 != 0 or losses.len / 4 > std.math.maxInt(u32) or gradient.len != @as(usize, segments.elements) * 4) return error.InvalidShape;
        const n: usize = segments.count;
        const layout = try buffer.WorkspaceLayout(3).init(.{ n * segments.stride * 4, n * 4, @sizeOf(Report) });
        try buffer.validateRegions(4, .{ segments.offsets, gradient, losses, workspace }, .{ (n + 1) * 4, gradient.len, losses.len, layout.bytes }, .{ 4, 4, 4, 8 }, 3);
        const partial, const norms, const result = try layout.bind(try workspace.borrowRange(0, layout.bytes));
        var ptrs = [_]u64{ partial.ptr, norms.ptr, result.ptr, segments.offsets.ptr, gradient.ptr, losses.ptr };
        var stride = segments.stride;
        var count = segments.count;
        var labels: u32 = @intCast(losses.len / 4);
        var threshold = limit;
        var eps = epsilon;
        var first = [_]?*anyopaque{ &ptrs[0], &ptrs[4], &ptrs[3] };
        var second = [_]?*anyopaque{ &ptrs[1], &ptrs[0], &ptrs[3], &stride };
        var last = [_]?*anyopaque{ &ptrs[2], &ptrs[1], &count, &ptrs[5], &labels, &threshold, &eps };
        try self.program.init(ctx);
        try self.program.launch(ctx, .chunks, count, stride, 512, &first);
        try self.program.launch(ctx, .finish, count, 1, 512, &second);
        try self.program.launch(ctx, .clip, 1, 1, 1, &last);
        return result;
    }

    pub fn updateScaled(self: *Module, ctx: *Context, tensors: [4]Buffer, step: u32, rate: f32, config: Config, report: ?Buffer) !void {
        if (step == 0 or step > 1 << 24 or !std.math.isFinite(rate) or rate < 0 or
            !std.math.isFinite(config.beta1) or config.beta1 < 0 or config.beta1 >= 1 or
            !std.math.isFinite(config.beta2) or config.beta2 < 0 or config.beta2 >= 1 or
            !std.math.isFinite(config.eps) or config.eps <= 0 or !std.math.isFinite(config.weight_decay)) return error.InvalidOptimizerState;
        const bytes = tensors[0].len;
        if (bytes == 0 or bytes % 4 != 0 or bytes / 4 > std.math.maxInt(u32)) return error.InvalidShape;
        try buffer.validateRegions(4, tensors, @splat(bytes), @splat(4), 0);
        var ptrs = [4]u64{ tensors[0].ptr, tensors[1].ptr, tensors[2].ptr, tensors[3].ptr };
        var count: u32 = @intCast(bytes / 4);
        var scalars = [5]f32{ rate, config.beta1, config.beta2, config.eps, config.weight_decay };
        var iteration = step;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &count, &scalars[0], &scalars[1], &scalars[2], &scalars[3], &scalars[4], &iteration };
        try self.program.init(ctx);
        if (report) |r| {
            try buffer.validateRegions(5, .{ r, tensors[0], tensors[1], tensors[2], tensors[3] }, .{ @sizeOf(Report), bytes, bytes, bytes, bytes }, .{ 8, 4, 4, 4, 4 }, 1);
            var scale = r.ptr + @offsetOf(Report, "scale");
            var guarded = args ++ [_]?*anyopaque{&scale};
            return self.program.launch(ctx, .guarded, (count - 1) / 256 + 1, 1, 256, &guarded);
        }
        try self.program.launch(ctx, .update, (count - 1) / 256 + 1, 1, 256, &args);
    }
};
