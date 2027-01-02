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

//! Dense Q4_0 projection over K16 tensor-core tiles (`lib/tile`
//! `dense_bf16_projection.cuda_k16_tiles`): BF16 activations against the
//! GGUF Q4_0 blocks of a weight, F32 sums. The sums equal the staged Q4_0
//! BF16 tile's (`antfly_linear_q4_0_f32_tc_hmma_bf16`) bit for bit;
//! `scripts/check_cuda_dense_bf16_k16.cpp` compares them on a device.

const std = @import("std");
const buffer = @import("buffer.zig");
const context = @import("context.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const tile = @import("antfly_tile").dense_bf16_projection;

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.dense_bf16_projection_k16).image;
}, catalog.dense_bf16_projection_k16_entries);

/// The embedded image targets SM80.
pub fn supportsDevice(info: *const context.DeviceInfo) bool {
    return info.compute_major >= 8;
}

/// Bytes of one GGUF Q4_0 block: an F16 scale and sixteen nibble bytes.
const block_bytes = 18;

/// Up to sixteen rows take the 16-row tile; more reuse each decoded weight
/// fragment across three row tiles.
fn schedule(rows: usize) struct { entry: Program.Entry, tile: tile.K16Tile } {
    return if (rows > 16)
        .{ .entry = .m48n32, .tile = tile.cuda_k16_tiles[1] }
    else
        .{ .entry = .m16n32, .tile = tile.cuda_k16_tiles[0] };
}

/// Whether a shape is inside the tiles' contract.
pub fn accepts(rows: usize, in_dim: usize, out_dim: usize) bool {
    return rows != 0 and in_dim != 0 and in_dim % 32 == 0 and out_dim >= 32 and
        in_dim <= std.math.maxInt(u32) and out_dim <= std.math.maxInt(u32) and rows <= std.math.maxInt(u32) - 64;
}

/// Activation rows the kernel reads for `rows` live ones.
pub fn inputRows(rows: usize) usize {
    const height: usize = schedule(rows).tile.rows();
    return (rows + height - 1) / height * height;
}

pub const Module = struct {
    program: Program = .{},
    calls: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
    }

    /// `dst[rows, out_dim]` F32 from `input` (BF16, `inputRows` rows of
    /// `in_dim`) and `weight`, the GGUF Q4_0 blocks of `[out_dim, in_dim]`.
    pub fn project(self: *Module, ctx: *context.CudaContext, dst: buffer.DeviceBuffer, input: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) !void {
        if (!accepts(rows, in_dim, out_dim)) return error.InvalidTensorShape;
        const chosen = schedule(rows);
        const blocks = try std.math.mul(usize, out_dim, in_dim / 32);
        if (dst.len < try std.math.mul(usize, try std.math.mul(usize, rows, out_dim), @sizeOf(f32)) or
            input.len < try std.math.mul(usize, try std.math.mul(usize, inputRows(rows), in_dim), @sizeOf(u16)) or
            weight.len < try std.math.mul(usize, blocks, block_bytes)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var dst_ptr = dst.ptr;
        var input_ptr = input.ptr;
        var scales_ptr = weight.ptr;
        var nibbles_ptr = weight.ptr + 2;
        var scale_stride: u32 = block_bytes;
        var nibble_stride: u32 = block_bytes;
        var rows_u32: u32 = @intCast(rows);
        var in_u32: u32 = @intCast(in_dim);
        var out_u32: u32 = @intCast(out_dim);
        var args = [_]?*anyopaque{ &dst_ptr, &input_ptr, &scales_ptr, &nibbles_ptr, &scale_stride, &nibble_stride, &rows_u32, &in_u32, &out_u32 };
        const column_tiles = (out_dim + chosen.tile.columns() - 1) / chosen.tile.columns();
        const grid_x = (column_tiles + chosen.tile.warps - 1) / chosen.tile.warps;
        const grid_y = (rows + chosen.tile.rows() - 1) / chosen.tile.rows();
        try self.program.launch(ctx, chosen.entry, @intCast(grid_x), @intCast(grid_y), chosen.tile.threads(), &args);
        self.calls += 1;
    }
};

test "dense Q4_0 K16 tiles pick the tile by rows and pad the activation rows" {
    try std.testing.expect(accepts(35, 2816, 2816));
    try std.testing.expect(accepts(2, 256, 32));
    try std.testing.expect(!accepts(35, 2832, 2816));
    try std.testing.expect(!accepts(35, 2816, 16));
    try std.testing.expectEqual(@as(usize, 16), inputRows(2));
    try std.testing.expectEqual(@as(usize, 16), inputRows(16));
    try std.testing.expectEqual(@as(usize, 48), inputRows(17));
    try std.testing.expectEqual(@as(usize, 48), inputRows(35));
    try std.testing.expectEqual(@as(usize, 96), inputRows(49));
}
