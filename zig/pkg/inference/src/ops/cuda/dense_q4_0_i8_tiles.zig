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

//! Dense Q4_0 projection over int8 activation tiles (`lib/tile`
//! `dense_q4_0_i8_projection`): F32 rows are quantized once into tensor-core
//! fragment records, and the projections read the GGUF Q4_0 blocks of the
//! weight in place, so a weight has no second copy on the device.
//! `scripts/check_cuda_dense_q4_0_i8.cpp` compares every entry with the
//! scalar reference on a device.

const std = @import("std");
const buffer = @import("buffer.zig");
const context = @import("context.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const tile = @import("antfly_tile").dense_q4_0_i8_projection;

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.dense_q4_0_i8_projection).image;
}, catalog.dense_q4_0_i8_projection_entries);

/// The embedded image targets SM80.
pub fn supportsDevice(info: *const context.DeviceInfo) bool {
    return info.compute_major >= 8;
}

/// Whether a projection shape and its weight placement are inside the
/// kernels' contract. The weight's blocks are read as aligned words.
pub fn accepts(rows: usize, in_dim: usize, out_dim: usize, weight: buffer.DeviceBuffer) bool {
    return tile.accepts(rows, in_dim, out_dim) and weight.ptr != 0 and weight.ptr % 4 == 0 and
        in_dim <= std.math.maxInt(u32) and out_dim <= std.math.maxInt(u32) and rows <= std.math.maxInt(u32) - 256 and
        (std.math.mul(usize, out_dim, in_dim / 32 * tile.weight_block_bytes) catch return false) <= weight.len;
}

pub fn tileBytes(rows: usize, width: usize) !usize {
    const records = try std.math.mul(usize, (rows + tile.tile_rows - 1) / tile.tile_rows, width / tile.block_values);
    return std.math.mul(usize, records, tile.record_bytes);
}

fn entryOf(comptime name: []const u8) Program.Entry {
    inline for (@typeInfo(@TypeOf(catalog.dense_q4_0_i8_projection_entries)).@"struct".field_names) |field|
        if (comptime std.mem.eql(u8, @field(catalog.dense_q4_0_i8_projection_entries, field), name)) return @field(Program.Entry, field);
    @compileError("no dense Q4_0 i8 entry named " ++ name);
}

fn entry(chosen: tile.Tile) Program.Entry {
    inline for (tile.projection_tiles ++ tile.gated_pair_tiles) |candidate|
        if (std.mem.eql(u8, candidate.name, chosen.name)) return entryOf(candidate.name);
    unreachable;
}

pub const Module = struct {
    program: Program = .{},
    quantize_calls: usize = 0,
    projection_calls: usize = 0,
    gated_pair_calls: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
    }

    /// `rows` F32 rows of `width` values into `tiles` (`tileBytes`).
    pub fn quantize(self: *Module, ctx: *context.CudaContext, tiles: buffer.DeviceBuffer, input: buffer.DeviceBuffer, rows: usize, width: usize) !void {
        if (rows == 0 or width == 0 or width % tile.block_values != 0 or rows > std.math.maxInt(u32) - 256 or width > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (tiles.len < try tileBytes(rows, width) or
            input.len < try std.math.mul(usize, try std.math.mul(usize, rows, width), @sizeOf(f32))) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var tiles_ptr = tiles.ptr;
        var input_ptr = input.ptr;
        var rows_u32: u32 = @intCast(rows);
        var width_u32: u32 = @intCast(width);
        var args = [_]?*anyopaque{ &tiles_ptr, &input_ptr, &rows_u32, &width_u32 };
        const records = tile.recordCount(rows, width);
        try self.program.launch(ctx, entryOf(tile.quantize_entry), @intCast((records + tile.quantize_warps - 1) / tile.quantize_warps), 1, 32 * tile.quantize_warps, &args);
        self.quantize_calls += 1;
    }

    /// `dst[rows, out_dim]` F32 from the tiles of `rows` rows of `in_dim`
    /// and `weight`, the GGUF Q4_0 blocks of `[out_dim, in_dim]`.
    pub fn project(self: *Module, ctx: *context.CudaContext, dst: buffer.DeviceBuffer, tiles: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) !void {
        if (!accepts(rows, in_dim, out_dim, weight)) return error.InvalidTensorShape;
        if (dst.len < try std.math.mul(usize, try std.math.mul(usize, rows, out_dim), @sizeOf(f32)) or
            tiles.len < try tileBytes(rows, in_dim)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        const chosen = tile.projectionTile(rows, in_dim, out_dim);
        var dst_ptr = dst.ptr;
        var tiles_ptr = tiles.ptr;
        var weight_ptr = weight.ptr;
        var rows_u32: u32 = @intCast(rows);
        var in_u32: u32 = @intCast(in_dim);
        var out_u32: u32 = @intCast(out_dim);
        var args = [_]?*anyopaque{ &dst_ptr, &tiles_ptr, &weight_ptr, &rows_u32, &in_u32, &out_u32 };
        const row_tiles = (rows + tile.tile_rows - 1) / tile.tile_rows;
        const column_tiles = (out_dim + chosen.columns() - 1) / chosen.columns();
        try self.program.launch(ctx, entry(chosen), @intCast((row_tiles + chosen.row_tiles - 1) / chosen.row_tiles), @intCast((column_tiles + chosen.warps - 1) / chosen.warps), chosen.threads(), &args);
        self.projection_calls += 1;
    }

    /// The tiles of `activation(gate x) * (up x)` (`tileBytes(rows,
    /// out_dim)`) from the tiles of `rows` rows of `in_dim`.
    pub fn gatedPair(self: *Module, ctx: *context.CudaContext, dst_tiles: buffer.DeviceBuffer, tiles: buffer.DeviceBuffer, gate: buffer.DeviceBuffer, up: buffer.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize, activation: u32) !void {
        if (!accepts(rows, in_dim, out_dim, gate) or !accepts(rows, in_dim, out_dim, up) or out_dim % tile.block_values != 0) return error.InvalidTensorShape;
        if (dst_tiles.len < try tileBytes(rows, out_dim) or tiles.len < try tileBytes(rows, in_dim)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        const chosen = tile.gatedPairTile(rows);
        var dst_ptr = dst_tiles.ptr;
        var tiles_ptr = tiles.ptr;
        var gate_ptr = gate.ptr;
        var up_ptr = up.ptr;
        var rows_u32: u32 = @intCast(rows);
        var in_u32: u32 = @intCast(in_dim);
        var out_u32: u32 = @intCast(out_dim);
        var activation_u32 = activation;
        var args = [_]?*anyopaque{ &dst_ptr, &tiles_ptr, &gate_ptr, &up_ptr, &rows_u32, &in_u32, &out_u32, &activation_u32 };
        const row_tiles = (rows + tile.tile_rows - 1) / tile.tile_rows;
        const blocks = out_dim / tile.block_values;
        try self.program.launch(ctx, entry(chosen), @intCast((row_tiles + chosen.row_tiles - 1) / chosen.row_tiles), @intCast((blocks + chosen.warps - 1) / chosen.warps), chosen.threads(), &args);
        self.gated_pair_calls += 1;
    }
};

test "dense Q4_0 i8 tiles size the records and reject unaligned weights" {
    try std.testing.expectEqual(@as(usize, 3 * 80 * 576), try tileBytes(35, 2560));
    const weight = buffer.DeviceBuffer{ .ptr = 0x1000, .len = 10240 * 80 * 18 };
    try std.testing.expect(accepts(35, 2560, 10240, weight));
    try std.testing.expect(!accepts(35, 2560, 10240, .{ .ptr = 0x1002, .len = weight.len }));
    try std.testing.expect(!accepts(35, 2560, 10240, .{ .ptr = 0x1000, .len = weight.len - 1 }));
    try std.testing.expect(!accepts(35, 2592, 10240, weight));
    try std.testing.expectEqual(entryOf("antfly_dense_q4_0_i8_projection_m48n64"), entry(tile.projectionTile(2048, 2560, 10240)));
    try std.testing.expectEqual(entryOf("antfly_gated_pair_q4_0_i8_row_tiles_m64"), entry(tile.gatedPairTile(64)));
}
