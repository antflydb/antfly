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

//! K-quant matrices dequantized into F16 planes (`lib/tile` `quant_matmul`
//! plane entries), the weight operand of a vendor GEMM over prompt-sized
//! rows.

const std = @import("std");
const buffer = @import("buffer.zig");
const context = @import("context.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.quant_plane_f16).image;
}, catalog.quant_plane_f16_entries);

pub const Format = Program.Entry;

/// The embedded image targets SM80.
pub fn supportsDevice(info: *const context.DeviceInfo) bool {
    return info.compute_major >= 8;
}

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
    }

    /// `plane[out_dim, in_dim]` (F16, row-major) from a packed
    /// `[out_dim, in_dim]` matrix; `in_dim` is a multiple of 256.
    pub fn dequantize(self: *Module, ctx: *context.CudaContext, format: Format, plane: buffer.DeviceBuffer, weight: buffer.DeviceBuffer, out_dim: usize, in_dim: usize) !void {
        const block_bytes: usize = switch (format) {
            .q4_k => 144,
            .q6_k => 210,
        };
        if (out_dim == 0 or in_dim == 0 or in_dim % 256 != 0 or in_dim > std.math.maxInt(u32) or out_dim > std.math.maxInt(u32)) return error.InvalidTensorShape;
        const values = try std.math.mul(usize, out_dim, in_dim);
        if (plane.len < try std.math.mul(usize, values, @sizeOf(u16)) or weight.len < values / 256 * block_bytes) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var weight_ptr = weight.ptr;
        var plane_ptr = plane.ptr;
        var out_u32: u32 = @intCast(out_dim);
        var in_u32: u32 = @intCast(in_dim);
        var args = [_]?*anyopaque{ &weight_ptr, &plane_ptr, &out_u32, &in_u32 };
        try self.program.launch(ctx, format, @intCast((out_dim + 63) / 64), @intCast(in_dim / 32), 128, &args);
    }
};
