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

//! Routed-expert projections over BF16 expert banks (`lib/tile`
//! `quant_matmul.GroupedBf16`, standalone image `grouped_bf16_matmul`): the
//! grouped tile schedule of the quantized formats on BF16 tensor-core
//! fragments, reading the expert grouping `RouteGrouping` builds on the
//! device.

const std = @import("std");
const buffer = @import("buffer.zig");
const context = @import("context.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.grouped_bf16_matmul).image;
}, catalog.grouped_bf16_matmul_entries);

/// The embedded image targets SM80 (BF16 WMMA).
pub fn supportsDevice(info: *const context.DeviceInfo) bool {
    return info.compute_major >= 8;
}

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
    }

    pub const Request = struct {
        output: buffer.DeviceBuffer,
        input: buffer.DeviceBuffer,
        /// `[experts * source_out_dim, in_dim]` BF16.
        weight: buffer.DeviceBuffer,
        sorted: buffer.DeviceBuffer,
        tiles: buffer.DeviceBuffer,
        tile_count: buffer.DeviceBuffer,
        max_tiles: usize,
        routes_per_input: usize,
        in_dim: usize,
        out_dim: usize,
        source_out_dim: usize,
        row_offset: usize,
        /// The staged schedule (`quant_matmul.GroupedBf16.staged`).
        staged: bool = false,
    };

    /// Tile y of the grouping multiplies its gathered input rows (route /
    /// routes_per_input) by its expert's rows into output row `route`.
    pub fn run(self: *Module, ctx: *context.CudaContext, r: Request) !void {
        if (r.max_tiles == 0 or r.max_tiles > 65535 or r.in_dim == 0 or r.in_dim % 64 != 0 or r.out_dim == 0 or
            r.row_offset > r.source_out_dim or r.out_dim > r.source_out_dim - r.row_offset or
            r.in_dim > std.math.maxInt(u32) or r.source_out_dim > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (r.weight.ptr % 16 != 0 or r.input.ptr % 16 != 0) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var input_ptr = r.input.ptr;
        var weight_ptr = r.weight.ptr;
        var output_ptr = r.output.ptr;
        var sorted_ptr = r.sorted.ptr;
        var tiles_ptr = r.tiles.ptr;
        var count_ptr = r.tile_count.ptr;
        var in_u32: u32 = @intCast(r.in_dim);
        var out_u32: u32 = @intCast(r.out_dim);
        var source_u32: u32 = @intCast(r.source_out_dim);
        var offset_u32: u32 = @intCast(r.row_offset);
        var per_input_u32: u32 = @intCast(r.routes_per_input);
        var args = [_]?*anyopaque{ &input_ptr, &weight_ptr, &output_ptr, &sorted_ptr, &tiles_ptr, &count_ptr, &in_u32, &out_u32, &source_u32, &offset_u32, &per_input_u32 };
        try self.program.launch(ctx, if (r.staged) .bf16_staged else .bf16, @intCast((r.out_dim + 127) / 128), @intCast(r.max_tiles), 128, &args);
    }
};
