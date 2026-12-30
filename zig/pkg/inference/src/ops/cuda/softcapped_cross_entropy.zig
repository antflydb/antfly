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

//! Sparse and masked dense cross-entropy with fused F32 logit VJPs.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const Buffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.softcapped_cross_entropy).image;
}, catalog.softcapped_cross_entropy_entries);
const threads = 256;

pub const LossSchedule = enum { fused, wide_log_softmax, uncapped };

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    pub fn convertBf16(self: *Module, ctx: *Context, output: Buffer, input: Buffer, count: u32) !void {
        if (count == 0 or count > std.math.maxInt(u32) - threads) return error.InvalidShape;
        try buffer.validateRegions(2, .{ input, output }, .{ @as(usize, count) * 2, @as(usize, count) * 4 }, .{ 2, 4 }, 1);
        try self.program.init(ctx);
        var addresses = [_]u64{ output.ptr, input.ptr };
        var elements = count;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &elements };
        try self.program.launch(ctx, .convert, (count - 1) / threads + 1, 1, threads, &args);
    }

    pub fn convertF32(self: *Module, ctx: *Context, output: Buffer, input: Buffer, count: u32) !void {
        try self.elementwise(ctx, .to_bf16, output, input, count, 2);
    }

    pub fn accumulateF32(self: *Module, ctx: *Context, output: Buffer, input: Buffer, count: u32) !void {
        try self.elementwise(ctx, .accumulate, output, input, count, 4);
    }

    pub fn roundF32ThroughBf16(self: *Module, ctx: *Context, output: Buffer, input: Buffer, count: u32) !void {
        if (output.ptr != input.ptr) return self.elementwise(ctx, .round_bf16, output, input, count, 4);
        if (count == 0 or count > std.math.maxInt(u32) - threads) return error.InvalidShape;
        try buffer.validateRegions(2, .{ output, input }, @splat(@as(usize, count) * 4), .{ 4, 4 }, 2);
        var addresses = [_]u64{ output.ptr, input.ptr };
        var elements = count;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &elements };
        try self.program.init(ctx);
        try self.program.launch(ctx, .round_bf16, (count - 1) / threads + 1, 1, threads, &args);
    }

    pub fn zeroF32(self: *Module, ctx: *Context, output: Buffer, count: u32) !void {
        if (count == 0 or count > std.math.maxInt(u32) - threads) return error.InvalidShape;
        try buffer.validateRegions(1, .{output}, .{@as(usize, count) * 4}, .{4}, 0);
        var address = output.ptr;
        var elements = count;
        var args = [_]?*anyopaque{ &address, &elements };
        try self.program.init(ctx);
        try self.program.launch(ctx, .zero, (count - 1) / threads + 1, 1, threads, &args);
    }

    fn elementwise(self: *Module, ctx: *Context, comptime entry: Program.Entry, output: Buffer, input: Buffer, count: u32, comptime output_element_bytes: usize) !void {
        if (count == 0 or count > std.math.maxInt(u32) - threads) return error.InvalidShape;
        try buffer.validateRegions(2, .{ input, output }, .{ @as(usize, count) * 4, @as(usize, count) * output_element_bytes }, .{ 4, output_element_bytes }, 1);
        try self.program.init(ctx);
        var addresses = [_]u64{ output.ptr, input.ptr };
        var elements = count;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &elements };
        try self.program.launch(ctx, entry, (count - 1) / threads + 1, 1, threads, &args);
    }

    /// F32 logits and mean VJP, F64 targets and per-row losses. Negative
    /// targets mask padding. The caller validates unit mass before upload.
    pub fn maskedDenseVjp(self: *Module, ctx: *Context, gradient: Buffer, losses: Buffer, logits: Buffer, targets: Buffer, rows: u32, width: u32, temperature: f64) !void {
        return self.maskedBatch(ctx, gradient, losses, logits, targets, rows, width, temperature, null);
    }

    /// A microbatch contributes to a global mean. Publish the first maximum
    /// after the loss plane and scale the F32 seed by the global row count.
    pub fn maskedBatch(self: *Module, ctx: *Context, gradient: Buffer, losses: Buffer, logits: Buffer, targets: Buffer, rows: u32, width: u32, temperature: f64, global_rows: ?u32) !void {
        if (rows == 0 or rows > std.math.maxInt(i32) or width == 0 or width > std.math.maxInt(u32) - 32 or !std.math.isFinite(temperature) or temperature <= 0) return error.InvalidShape;
        if (global_rows) |total| if (total < rows) return error.InvalidShape;
        const bytes = try std.math.mul(usize, @as(usize, rows) * width, 8);
        const report_bytes = @as(usize, rows) * @as(usize, if (global_rows == null) 8 else 16);
        try buffer.validateRegions(4, .{ logits, targets, gradient, losses }, .{ bytes / 2, bytes, bytes / 2, report_bytes }, .{ 4, 8, 4, 8 }, 2);
        try self.program.init(ctx);
        var addresses = [_]u64{ gradient.ptr, losses.ptr, logits.ptr, targets.ptr };
        var columns = width;
        var scale = temperature;
        var denominator = global_rows orelse 0;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &columns, &scale, &denominator };
        try self.program.launch(ctx, .masked_vjp, rows, 1, 32, &args);
    }

    /// Writes per-row losses and replaces additive with the gradient of their mean.
    pub fn lossAndVjp(self: *Module, ctx: *Context, additive: Buffer, losses: Buffer, base: Buffer, targets: Buffer, rows: u32, width: u32, cap: f32, schedule: LossSchedule) !void {
        const plain_threads: u32 = if (ctx.info.compute_major == 12 and ctx.info.compute_minor == 1 and
            width >= 65536 and rows <= 64) 1024 else threads;
        if (rows == 0 or width == 0 or width > std.math.maxInt(u32) - plain_threads or !std.math.isFinite(cap) or cap <= 0)
            return error.InvalidShape;
        const bytes = try std.math.mul(usize, @as(usize, rows) * width, 4);
        const row_bytes = @as(usize, rows) * 4;
        try buffer.validateRegions(4, .{ base, targets, additive, losses }, .{ bytes, row_bytes, bytes, row_bytes }, @splat(4), 2);
        try self.program.init(ctx);
        var addresses = [_]u64{ additive.ptr, losses.ptr, base.ptr, targets.ptr };
        var vocab = width;
        var softcap = cap;
        var inverse_rows = 1.0 / @as(f32, @floatFromInt(rows));
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &vocab, &softcap, &inverse_rows };
        switch (schedule) {
            .uncapped => try self.program.launch(ctx, .plain_vjp, rows, 1, plain_threads, &args),
            .fused => try self.program.launch(ctx, .loss_vjp, rows, 1, threads, &args),
            .wide_log_softmax => try self.program.launch(ctx, .wide_log_softmax_vjp, rows, 1, 1024, &args),
        }
    }
};
