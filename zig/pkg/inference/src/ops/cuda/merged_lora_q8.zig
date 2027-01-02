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

//! Each merge reads the immutable BF16 checkpoint and current FP32 masters.
//! A single status word covers every warp in one refresh.
const std = @import("std");
const cuda = @import("buffer.zig");
const Buffer = cuda.DeviceBuffer;
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
pub const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.merged_lora_q8).image;
}, catalog.merged_lora_q8_entries);

pub const Matrix = struct {
    base: Buffer,
    a: Buffer,
    b: Buffer,
    cols: u32,
    rows: u32,
    rank: u32,
    scale: f32,
    // Some checkpoints store additional rows outside the active vocabulary.
    padding: u32 = 0,
    format: @import("../../finetune/qat_codec.zig").Format = .q8_0,

    pub fn blocks(m: Matrix) !u32 {
        return @intCast(try m.elements() / m.format.width());
    }

    pub fn elements(m: Matrix) !u32 {
        if (m.rows <= m.padding or m.cols == 0 or m.cols % m.format.width() != 0 or m.rank == 0 or
            !std.math.isFinite(m.scale) or m.scale <= 0) return error.InvalidQatShape;
        const n = try std.math.mul(u32, m.rows, m.cols);
        const na = try std.math.mul(u32, m.rank, m.cols);
        const nb = try std.math.mul(u32, m.rows - m.padding, m.rank);
        _ = try cuda.validateRegion(m.base, @as(usize, n) * 2, 2);
        _ = try cuda.validateRegion(m.a, @as(usize, na) * 4, 4);
        _ = try cuda.validateRegion(m.b, @as(usize, nb) * 4, 4);
        return n;
    }

    pub fn merge(m: Matrix, ctx: *Context, program: *Program, dense: Buffer, status: Buffer, encoded: ?Buffer, first: u32, count: u32) !void {
        const n = try m.blocks();
        if (count == 0 or first >= n or count > n - first) return error.InvalidQatShape;
        _ = try cuda.validateRegion(dense, @as(usize, n) * m.format.width() * 2, 2);
        _ = try cuda.validateRegion(status, 4, 4);
        if (encoded) |out| _ = try cuda.validateRegion(out, @as(usize, count) * m.format.size(), 1);
        var ptrs = [_]u64{ m.base.ptr, m.a.ptr, m.b.ptr, dense.ptr, if (encoded) |out| out.ptr else 0, status.ptr };
        var dims = [_]u32{ m.cols, m.rows - m.padding, m.rank, first, count };
        var scale = m.scale;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &dims[0], &dims[1], &dims[2], &scale, &dims[3], &dims[4] };
        switch (m.format) {
            .q8_0 => try program.launch(ctx, .merge, (count + 7) / 8, 1, 256, &args),
            .q4_k => try program.launch(ctx, .merge_q4_k, (count + 15) / 16, 1, 128, &args),
        }
    }
};
