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

//! The BF16 patch transformer stages (`patch_transformer_bf16`, the tile
//! family `src/tile` renders for CUDA) behind
//! `ComputeBackend.patchTransformerStage` and the GELU of `bf16Linear`. The
//! entries take a fixed 1,024-wide row and 128-thread blocks; rotary,
//! residual and GELU update their first operand in place.

const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const launch_abi = @import("launch_abi.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.patch_transformer).image;
}, catalog.patch_transformer_entries);

/// The row width every entry is compiled for.
pub const width = 1024;
pub const patch_features = 20 * 20 * 3;
const threads = 128;

fn blocks(values: u32) u32 {
    return (values - 1) / threads + 1;
}

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    fn launch(self: *Module, ctx: *Context, comptime entry: Program.Entry, x: u32, y: u32, args: anytype) !void {
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        try self.program.init(ctx);
        var abi = launch_abi.addresses(args);
        try self.program.launch(ctx, entry, x, y, threads, &abi);
    }

    /// One row of 20x20x3 normalized values per patch of the grid.
    pub fn patches(self: *Module, ctx: *Context, output: DeviceBuffer, rgb: DeviceBuffer, image_x: u32, image_y: u32, grid_x: u32, grid_y: u32) !void {
        const rows = try std.math.mul(u32, grid_x, grid_y);
        try buffer.validateRegions(2, .{ output, rgb }, .{ @as(usize, rows) * patch_features * 2, @as(usize, image_x) * image_y * 3 }, .{ 2, 1 }, 1);
        var p = [_]u64{ output.ptr, rgb.ptr };
        var x = image_x;
        var y = image_y;
        var gx = grid_x;
        try self.launch(ctx, .patches, rows, 1, .{ &p[0], &p[1], &x, &y, &gx });
    }

    /// The class row and the patch rows with their grid positions.
    pub fn positions(self: *Module, ctx: *Context, output: DeviceBuffer, embedded_rows: DeviceBuffer, table: DeviceBuffer, class_row: DeviceBuffer, class_position: DeviceBuffer, grid_x: u32, grid_y: u32) !void {
        const rows = try std.math.mul(u32, grid_x, grid_y) + 1;
        const row_bytes = width * 2;
        try buffer.validateRegions(5, .{ output, embedded_rows, table, class_row, class_position }, .{ @as(usize, rows) * row_bytes, @as(usize, rows - 1) * row_bytes, 32 * 32 * row_bytes, row_bytes, row_bytes }, @splat(2), 1);
        var p = [_]u64{ output.ptr, embedded_rows.ptr, table.ptr, class_row.ptr, class_position.ptr };
        var gx = grid_x;
        var gy = grid_y;
        try self.launch(ctx, .positions, rows, 1, .{ &p[0], &p[1], &p[2], &p[3], &p[4], &gx, &gy });
    }

    pub fn norm(self: *Module, ctx: *Context, output: DeviceBuffer, input: DeviceBuffer, gamma: DeviceBuffer, beta: DeviceBuffer, rows: u32, epsilon: f32) !void {
        const bytes = @as(usize, rows) * width * 2;
        try buffer.validateRegions(4, .{ output, input, gamma, beta }, .{ bytes, bytes, width * 2, width * 2 }, @splat(2), 1);
        var p = [_]u64{ output.ptr, input.ptr, gamma.ptr, beta.ptr };
        var eps = epsilon;
        try self.launch(ctx, .norm, rows, 1, .{ &p[0], &p[1], &p[2], &p[3], &eps });
    }

    /// 2D rotary positions of the patch rows of `q` and `k`, in place.
    pub fn rotary(self: *Module, ctx: *Context, q: DeviceBuffer, k: DeviceBuffer, rows: u32, grid_x: u32) !void {
        const bytes = @as(usize, rows) * width * 2;
        try buffer.validateRegions(2, .{ q, k }, .{ bytes, bytes }, @splat(2), 2);
        var p = [_]u64{ q.ptr, k.ptr };
        var gx = grid_x;
        try self.launch(ctx, .rotary, rows, 1, .{ &p[0], &p[1], &gx });
    }

    pub fn attention(self: *Module, ctx: *Context, output: DeviceBuffer, q: DeviceBuffer, k: DeviceBuffer, v: DeviceBuffer, rows: u32) !void {
        const bytes = @as(usize, rows) * width * 2;
        try buffer.validateRegions(4, .{ output, q, k, v }, .{ bytes, bytes, bytes, bytes }, @splat(2), 1);
        var p = [_]u64{ output.ptr, q.ptr, k.ptr, v.ptr };
        var count = rows;
        try self.launch(ctx, .attention, (rows + 63) / 64, width / 64, .{ &p[0], &p[1], &p[2], &p[3], &count });
    }

    /// `hidden += update * gamma` per column, in place.
    pub fn residual(self: *Module, ctx: *Context, hidden: DeviceBuffer, update: DeviceBuffer, gamma: DeviceBuffer, values: u32) !void {
        if (values == 0 or values % width != 0) return error.InvalidShape;
        try buffer.validateRegions(3, .{ hidden, update, gamma }, .{ @as(usize, values) * 2, @as(usize, values) * 2, width * 2 }, @splat(2), 1);
        var p = [_]u64{ hidden.ptr, update.ptr, gamma.ptr };
        var count = values;
        try self.launch(ctx, .residual, blocks(values), 1, .{ &p[0], &p[1], &p[2], &count });
    }

    /// Exact GELU of `values` BF16 values, in place.
    pub fn gelu(self: *Module, ctx: *Context, storage: DeviceBuffer, values: u32) !void {
        if (values == 0) return error.InvalidShape;
        try buffer.validateRegions(1, .{storage}, .{@as(usize, values) * 2}, .{2}, 1);
        var ptr = storage.ptr;
        var count = values;
        try self.launch(ctx, .gelu, blocks(values), 1, .{ &ptr, &count });
    }

    /// 2x2 merge of the patch rows after the class row.
    pub fn merge(self: *Module, ctx: *Context, output: DeviceBuffer, hidden: DeviceBuffer, grid_x: u32, grid_y: u32) !void {
        const patch_rows = try std.math.mul(u32, grid_x, grid_y);
        if (grid_x % 2 != 0 or grid_y % 2 != 0) return error.InvalidShape;
        const merged_rows = patch_rows / 4;
        try buffer.validateRegions(2, .{ output, hidden }, .{ @as(usize, merged_rows) * 4 * width * 2, @as(usize, patch_rows + 1) * width * 2 }, @splat(2), 1);
        var p = [_]u64{ output.ptr, hidden.ptr };
        var gx = grid_x;
        try self.launch(ctx, .merge, merged_rows, 1, .{ &p[0], &p[1], &gx });
    }
};
