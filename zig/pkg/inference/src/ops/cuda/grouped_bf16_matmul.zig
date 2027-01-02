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
        /// The paired canvas schedule (`quant_matmul.GroupedBf16.paired`):
        /// two consecutive 64-row tiles of an expert a 256-thread block,
        /// bit-identical to the unstaged 64-row tiles. Ignored when staged.
        paired: bool = false,
        /// With `paired`: the input is BF16 route rows (`gatedPaired`'s
        /// output), read as the F32 entry's roundings of them.
        bf16_input: bool = false,
    };

    /// Tile y of the grouping multiplies its gathered input rows (route /
    /// routes_per_input) by its expert's rows into output row `route`.
    pub fn run(self: *Module, ctx: *context.CudaContext, r: Request) !void {
        if (r.max_tiles == 0 or r.max_tiles > 65535 or r.in_dim == 0 or r.in_dim % 64 != 0 or r.out_dim == 0 or
            r.row_offset > r.source_out_dim or r.out_dim > r.source_out_dim - r.row_offset or
            r.in_dim > std.math.maxInt(u32) or r.source_out_dim > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (r.weight.ptr % 16 != 0 or r.input.ptr % 16 != 0) return error.InvalidTensorShape;
        if (r.bf16_input and (r.staged or !r.paired)) return error.InvalidTensorShape;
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
        const entry: Program.Entry = if (r.staged) .bf16_staged else if (r.bf16_input) .bf16_paired_bf16_input else if (r.paired) .bf16_paired else .bf16;
        try self.program.launch(ctx, entry, @intCast((r.out_dim + 127) / 128), @intCast(r.max_tiles), if (entry == .bf16_paired or entry == .bf16_paired_bf16_input) 256 else 128, &args);
    }

    /// The tile schedule of `run` over a grouping, for the fused pair.
    pub const Grouping = struct {
        sorted: buffer.DeviceBuffer,
        tiles: buffer.DeviceBuffer,
        tile_count: buffer.DeviceBuffer,
        max_tiles: usize,
    };

    /// act(gate) * up of a stacked `[experts * 2 * inter, in_dim]` bank
    /// (each expert's gate rows, then its up rows) as BF16 route rows
    /// `[routes, inter]`; F32 input row `route / routes_per_input`.
    /// `activation` is 1 (tanh GELU) or 2 (SiLU).
    pub fn gated(self: *Module, ctx: *context.CudaContext, g: Grouping, output: buffer.DeviceBuffer, input: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, in_dim: usize, inter: usize, activation: u32, routes_per_input: usize) !void {
        if (g.max_tiles == 0 or g.max_tiles > 65535 or in_dim == 0 or in_dim % 64 != 0 or inter == 0 or inter % 64 != 0 or
            (activation != 1 and activation != 2) or in_dim > std.math.maxInt(u32) or inter > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (weight.ptr % 16 != 0 or input.ptr % 16 != 0) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var input_ptr = input.ptr;
        var weight_ptr = weight.ptr;
        var output_ptr = output.ptr;
        var sorted_ptr = g.sorted.ptr;
        var tiles_ptr = g.tiles.ptr;
        var count_ptr = g.tile_count.ptr;
        var in_u32: u32 = @intCast(in_dim);
        var inter_u32: u32 = @intCast(inter);
        var activation_u32: u32 = activation;
        var per_input_u32: u32 = @intCast(routes_per_input);
        var args = [_]?*anyopaque{ &input_ptr, &weight_ptr, &output_ptr, &sorted_ptr, &tiles_ptr, &count_ptr, &in_u32, &inter_u32, &activation_u32, &per_input_u32 };
        try self.program.launch(ctx, .gated, @intCast(inter / 64), @intCast(g.max_tiles), 128, &args);
    }

    /// `gated` on the paired canvas schedule: act(gate) * up of a stacked
    /// bank as BF16 route rows `[routes, inter]`, each gate and up sum the
    /// paired projection's and the activation the decoder activation
    /// kernel's (tanh GELU only, `activation` 1), so the rows are the F32
    /// chain's (two paired projections, `launchActivationMultiplyF32`)
    /// rounded to BF16.
    pub fn gatedPaired(self: *Module, ctx: *context.CudaContext, g: Grouping, output: buffer.DeviceBuffer, input: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, in_dim: usize, inter: usize, routes_per_input: usize) !void {
        if (g.max_tiles == 0 or g.max_tiles > 65535 or in_dim == 0 or in_dim % 64 != 0 or inter == 0 or inter % 64 != 0 or
            in_dim > std.math.maxInt(u32) or inter > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (weight.ptr % 16 != 0 or input.ptr % 16 != 0) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var input_ptr = input.ptr;
        var weight_ptr = weight.ptr;
        var output_ptr = output.ptr;
        var sorted_ptr = g.sorted.ptr;
        var tiles_ptr = g.tiles.ptr;
        var count_ptr = g.tile_count.ptr;
        var in_u32: u32 = @intCast(in_dim);
        var inter_u32: u32 = @intCast(inter);
        var activation_u32: u32 = 1;
        var per_input_u32: u32 = @intCast(routes_per_input);
        var args = [_]?*anyopaque{ &input_ptr, &weight_ptr, &output_ptr, &sorted_ptr, &tiles_ptr, &count_ptr, &in_u32, &inter_u32, &activation_u32, &per_input_u32 };
        try self.program.launch(ctx, .gated_paired, @intCast(inter / 64), @intCast(g.max_tiles), 256, &args);
    }

    /// route_weight * (row x down) as BF16 route rows `[routes, out_dim]`
    /// from the BF16 route rows `gated` wrote.
    pub fn weighted(self: *Module, ctx: *context.CudaContext, g: Grouping, output: buffer.DeviceBuffer, input: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, route_weights: buffer.DeviceBuffer, in_dim: usize, out_dim: usize) !void {
        if (g.max_tiles == 0 or g.max_tiles > 65535 or in_dim == 0 or in_dim % 64 != 0 or out_dim == 0 or
            in_dim > std.math.maxInt(u32) or out_dim > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (weight.ptr % 16 != 0 or input.ptr % 8 != 0) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var input_ptr = input.ptr;
        var weight_ptr = weight.ptr;
        var output_ptr = output.ptr;
        var sorted_ptr = g.sorted.ptr;
        var tiles_ptr = g.tiles.ptr;
        var count_ptr = g.tile_count.ptr;
        var weights_ptr = route_weights.ptr;
        var in_u32: u32 = @intCast(in_dim);
        var out_u32: u32 = @intCast(out_dim);
        var args = [_]?*anyopaque{ &input_ptr, &weight_ptr, &output_ptr, &sorted_ptr, &tiles_ptr, &count_ptr, &weights_ptr, &in_u32, &out_u32 };
        try self.program.launch(ctx, .weighted, @intCast((out_dim + 127) / 128), @intCast(g.max_tiles), 128, &args);
    }

    /// Each token's `top_k` BF16 route rows summed in route order into F32
    /// `[tokens, width]`.
    pub fn routeSum(self: *Module, ctx: *context.CudaContext, output: buffer.DeviceBuffer, rows: buffer.DeviceBuffer, tokens: usize, top_k: usize, width: usize) !void {
        const total = std.math.mul(usize, tokens, width) catch return error.InvalidTensorShape;
        if (total == 0 or tokens > std.math.maxInt(u32) or width > std.math.maxInt(u32) or top_k == 0) return error.InvalidTensorShape;
        const blocks = (total + 255) / 256;
        if (blocks > std.math.maxInt(u32)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var rows_ptr = rows.ptr;
        var output_ptr = output.ptr;
        var tokens_u32: u32 = @intCast(tokens);
        var k_u32: u32 = @intCast(top_k);
        var width_u32: u32 = @intCast(width);
        var args = [_]?*anyopaque{ &rows_ptr, &output_ptr, &tokens_u32, &k_u32, &width_u32 };
        try self.program.launch(ctx, .route_sum, @intCast(blocks), 1, 256, &args);
    }
};
