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

//! Dense Q4_0 and Q8_0 projections over int8 activation tiles (`lib/tile`
//! `dense_q4_0_i8_projection`): F32 rows are quantized once into tensor-core
//! fragment records, and the projections read the GGUF Q4_0 blocks of the
//! weight in place (Q8_0: its tensor-core layout, the one device copy), so a
//! weight has no second copy on the device.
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

/// Whether a Q8_0 projection shape and its tensor-core weight placement
/// (`q8_0_hmma`: block scales, then block values) are inside the kernels'
/// contract.
pub fn q8Accepts(rows: usize, in_dim: usize, out_dim: usize, weight: buffer.DeviceBuffer) bool {
    return tile.q8Accepts(rows, in_dim, out_dim) and weight.ptr != 0 and weight.ptr % 4 == 0 and
        in_dim <= std.math.maxInt(u32) and out_dim <= std.math.maxInt(u32) and rows <= std.math.maxInt(u32) - 256 and
        (std.math.mul(usize, out_dim, in_dim / 32 * (tile.q8_block_scale_bytes + tile.q8_block_values_bytes)) catch return false) <= weight.len;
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
    inline for (tile.projection_tiles ++ tile.gated_pair_tiles ++ tile.q8_projection_tiles ++ tile.routed_tiles) |candidate|
        if (std.mem.eql(u8, candidate.name, chosen.name)) return entryOf(candidate.name);
    unreachable;
}

pub const Module = struct {
    program: Program = .{},
    quantize_calls: usize = 0,
    projection_calls: usize = 0,
    q8_projection_calls: usize = 0,
    gated_pair_calls: usize = 0,
    routed_calls: usize = 0,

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

    /// `dst[rows, out_dim]` F32 from the tiles of `rows` rows of `in_dim`
    /// and `weight`, a `[out_dim, in_dim]` Q8_0 weight in the tensor-core
    /// layout.
    pub fn projectQ8(self: *Module, ctx: *context.CudaContext, dst: buffer.DeviceBuffer, tiles: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) !void {
        if (!q8Accepts(rows, in_dim, out_dim, weight)) return error.InvalidTensorShape;
        if (dst.len < try std.math.mul(usize, try std.math.mul(usize, rows, out_dim), @sizeOf(f32)) or
            tiles.len < try tileBytes(rows, in_dim)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        const chosen = tile.q8ProjectionTile(rows, in_dim, out_dim);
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
        self.q8_projection_calls += 1;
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

    /// Records of the routes' GGUF q8_1 rows (`routedRecordBytes`): `tags`
    /// are `tile_count` grouped 16-route tiles (`route << 8 | expert`, all
    /// ones padding); a route's row is `rows_q8_1` row `route`, or `route /
    /// top_k` with `per_token`.
    pub fn routedRecords(self: *Module, ctx: *context.CudaContext, records: buffer.DeviceBuffer, rows_q8_1: buffer.DeviceBuffer, tags: buffer.DeviceBuffer, tile_count: usize, width: usize, top_k: usize, per_token: bool) !void {
        if (tile_count == 0 or width == 0 or width % 64 != 0 or top_k == 0 or tile_count > std.math.maxInt(u32) / 16 or width > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (records.len < try routedRecordBytes(tile_count, width) or tags.len < try std.math.mul(usize, tile_count, 16 * @sizeOf(u32))) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var records_ptr = records.ptr;
        var rows_ptr = rows_q8_1.ptr;
        var tags_ptr = tags.ptr;
        var tiles_u32: u32 = @intCast(tile_count);
        var blocks_u32: u32 = @intCast(width / tile.block_values);
        var top_k_u32: u32 = @intCast(top_k);
        var per_token_u32: u32 = @intFromBool(per_token);
        var args = [_]?*anyopaque{ &records_ptr, &rows_ptr, &tags_ptr, &tiles_u32, &blocks_u32, &top_k_u32, &per_token_u32 };
        const count = try std.math.mul(usize, tile_count, width / tile.block_values);
        try self.program.launch(ctx, entryOf(tile.routed_records_entry), @intCast((count + tile.quantize_warps - 1) / tile.quantize_warps), 1, 32 * tile.quantize_warps, &args);
        self.quantize_calls += 1;
    }

    /// `dst[route, out_dim]` F32 of every route in the records, from the
    /// GGUF Q4_0 bank of its expert (`weight + expert * expert_stride`).
    /// Each expert's run of tags is padded to a multiple of 64 routes.
    pub fn routedProject(self: *Module, ctx: *context.CudaContext, dst: buffer.DeviceBuffer, records: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, tags: buffer.DeviceBuffer, expert_stride: usize, tile_count: usize, in_dim: usize, out_dim: usize) !void {
        const chosen = tile.routed_tiles[0];
        if (tile_count == 0 or tile_count % 4 != 0 or in_dim == 0 or in_dim % 64 != 0 or out_dim % chosen.columns() != 0 or weight.ptr % 4 != 0 or expert_stride % 4 != 0 or
            out_dim > std.math.maxInt(u32) or in_dim > std.math.maxInt(u32)) return error.InvalidTensorShape;
        if (records.len < try routedRecordBytes(tile_count, in_dim) or tags.len < try std.math.mul(usize, tile_count, 16 * @sizeOf(u32))) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var dst_ptr = dst.ptr;
        var records_ptr = records.ptr;
        var weight_ptr = weight.ptr;
        var tags_ptr = tags.ptr;
        var stride_u64: u64 = expert_stride;
        var blocks_u32: u32 = @intCast(in_dim / tile.block_values);
        var out_u32: u32 = @intCast(out_dim);
        var args = [_]?*anyopaque{ &dst_ptr, &records_ptr, &weight_ptr, &tags_ptr, &stride_u64, &blocks_u32, &out_u32 };
        const column_tiles = out_dim / chosen.columns();
        try self.program.launch(ctx, entry(chosen), @intCast(tile_count / chosen.row_tiles), @intCast((column_tiles + chosen.warps - 1) / chosen.warps), chosen.threads(), &args);
        self.routed_calls += 1;
    }
};

pub fn routedRecordBytes(tile_count: usize, width: usize) !usize {
    return std.math.mul(usize, try std.math.mul(usize, tile_count, width / tile.block_values), tile.record_bytes);
}

test "dense Q4_0 i8 tiles size the records and reject unaligned weights" {
    try std.testing.expectEqual(@as(usize, 3 * 80 * 576), try tileBytes(35, 2560));
    const weight = buffer.DeviceBuffer{ .ptr = 0x1000, .len = 10240 * 80 * 18 };
    try std.testing.expect(accepts(35, 2560, 10240, weight));
    try std.testing.expect(!accepts(35, 2560, 10240, .{ .ptr = 0x1002, .len = weight.len }));
    try std.testing.expect(!accepts(35, 2560, 10240, .{ .ptr = 0x1000, .len = weight.len - 1 }));
    try std.testing.expect(!accepts(35, 2592, 10240, weight));
    try std.testing.expectEqual(entryOf("antfly_dense_q4_0_i8_projection_m48n64"), entry(tile.projectionTile(2048, 2560, 10240)));
    try std.testing.expectEqual(entryOf("antfly_gated_pair_q4_0_i8_row_tiles_m64"), entry(tile.gatedPairTile(64)));
    try std.testing.expectEqual(entryOf("antfly_dense_q8_0_i8_projection_m48n64"), entry(tile.q8ProjectionTile(2048, 1024, 3072)));
    const q8_weight = buffer.DeviceBuffer{ .ptr = 0x1000, .len = 3072 * 32 * 34 };
    try std.testing.expect(q8Accepts(216, 1024, 3072, q8_weight));
    try std.testing.expect(!q8Accepts(216, 1024, 3072, .{ .ptr = 0x1000, .len = q8_weight.len - 1 }));
    try std.testing.expect(!q8Accepts(216, 1024, 3040, q8_weight));
}
