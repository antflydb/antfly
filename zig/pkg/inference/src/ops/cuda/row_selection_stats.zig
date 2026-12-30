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

//! F32 row selection. Argmax/LSE uses 1,024-column tiles. Wide greedy
//! selection publishes a value/index pair per 4,096 columns to the shared reducer.
const std = @import("std");
const context = @import("context.zig");
const driver = @import("driver.zig");
const ops = @import("../ops.zig");
const buffer = @import("buffer.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const Program = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @import("embedded_module.zig").profile(catalog.row_selection_stats_f32).image;
}, catalog.row_selection_stats_f32_entries);
/// Physically qualified on SM121 for the 248,320- and 262,144-column
/// vocabularies. The final short tile and the original scalar F32
/// tie/sentinel policy are exact.
pub const WideRows = struct {
    rows: u32,
    columns: u32,
    suppress_count: u32,

    pub fn select(major: i32, minor: i32, rows: usize, columns: usize, suppressed: usize) ?WideRows {
        if (major != 12 or minor != 1 or rows == 0 or rows > 32 or (columns != 248320 and columns != 262144) or suppressed > 3) return null;
        return .{ .rows = @intCast(rows), .columns = @intCast(columns), .suppress_count = @intCast(suppressed) };
    }

    fn tileCount(shape: WideRows) u32 {
        return std.math.divCeil(u32, shape.columns, 4096) catch unreachable;
    }

    pub fn bytes(shape: WideRows) usize {
        return @as(usize, shape.rows) * shape.tileCount() * (@sizeOf(f32) + @sizeOf(u32));
    }
};

pub const Module = struct {
    program: Program = .{},
    wide_submissions: u64 = 0,
    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinitChecked(ctx) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.* = .{};
    }
    pub fn init(self: *Module, ctx: *context.CudaContext) !void {
        try self.program.init(ctx);
    }
    /// Both reductions, the timestamp window read from `window` (three
    /// words: text_allowed, ts_min, ts_max); `params.mode` must be
    /// `whisper_logits_mode_device_window`.
    pub fn launch(self: *Module, ctx: *context.CudaContext, logits: driver.CUdeviceptr, ids: driver.CUdeviceptr, partials: driver.CUdeviceptr, output: driver.CUdeviceptr, params: ops.WhisperLogitsParams, window: driver.CUdeviceptr, count: u32) !void {
        if (window == 0 or params.mode != ops.whisper_logits_mode_device_window) return error.InvalidCudaState;
        var values = logits;
        var suppress = ids;
        var scratch = partials;
        var out = output;
        var p = params;
        // The window fields are read from the device; zero them so every
        // step's arguments are the same bytes.
        p.text_allowed = 0;
        p.ts_min = 0;
        p.ts_max = 0;
        var grammar = window;
        var blocks = count;
        var first = [_]?*anyopaque{ &values, &suppress, &scratch, &p, &grammar };
        try self.program.launch(ctx, .partials, count, 1, 256, &first);
        var finish = [_]?*anyopaque{ &scratch, &out, &blocks, &values, &p };
        try self.program.launch(ctx, .combine, 1, 1, 1, &finish);
    }
    /// Submit both reductions to the same stream. The caller retains scratch
    /// and logits through completion, including when the second launch fails.
    pub fn selectWide(self: *Module, ctx: *context.CudaContext, merge: driver.CUfunction, shape: WideRows, logits: buffer.DeviceBuffer, suppression: buffer.DeviceBuffer, scratch: buffer.DeviceBuffer, tokens: buffer.DeviceBuffer) !void {
        const stage = self.program.function(.wide_partials) orelse return error.CudaKernelUnavailable;
        const finish = merge orelse return error.CudaKernelUnavailable;
        const input_bytes = @as(usize, shape.rows) * shape.columns * @sizeOf(f32);
        try buffer.validateRegions(4, .{ logits, suppression, scratch, tokens }, .{ input_bytes, @as(usize, shape.suppress_count) * @sizeOf(i32), shape.bytes(), @as(usize, shape.rows) * @sizeOf(u32) }, @splat(4), 2);
        var values = scratch.ptr;
        var indices = (try scratch.borrowRange(shape.bytes() / 2, shape.bytes() / 2)).ptr;
        var input = logits.ptr;
        var ids = suppression.ptr;
        var output = tokens.ptr;
        var columns = shape.columns;
        var rows = shape.rows;
        var count = shape.suppress_count;
        var tiles = shape.tileCount();
        var partial_args = [_]?*anyopaque{ &values, &indices, &input, &ids, &columns, &count };
        var merge_args = [_]?*anyopaque{ &output, &values, &indices, &rows, &tiles };
        try ctx.makeCurrent();
        try ctx.launchKernel(stage, tiles, rows, 1, 256, 1, 1, 0, ctx.stream, &partial_args, null);
        ctx.noteKernelLaunch();
        try ctx.launchKernel(finish, rows, 1, 1, 256, 1, 1, 0, ctx.stream, &merge_args, null);
        ctx.noteKernelLaunch();
        self.wide_submissions +|= 1;
    }
};
