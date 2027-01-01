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

//! Two-row Q6_K x Q8_1 vocabulary head at K 2,560 (`lib/tile`
//! `q6_k_q8_1_pair_head`): each weight tile is read and dequantized once for
//! two independent activation rows, and every row keeps the singleton DP4A
//! product and warp-reduction order.
const std = @import("std");
const context = @import("context.zig");
const Buffer = @import("buffer.zig").DeviceBuffer;
const catalog = @import("../../tile/cuda_standalone.zig");
const embedded = @import("embedded_module.zig");

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.q6_k_pair_head).image;
}, catalog.q6_k_pair_head_entries);

pub fn supported(major: i32, version: i32, rows: usize, columns: usize, width: usize) bool {
    return major >= 8 and version >= 13000 and rows == 2 and columns == 2560 and width >= 32768 and width % 8 == 0;
}

pub const Module = struct {
    program: Program = .{},
    calls: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
        self.* = .{};
    }

    pub fn run(self: *Module, ctx: *context.CudaContext, dst: Buffer, input: Buffer, weight: Buffer, rows: usize, columns: usize, width: usize) !bool {
        if (!supported(ctx.info.compute_major, ctx.info.driver_version, rows, columns, width)) return false;
        const output_bytes = try std.math.mul(usize, try std.math.mul(usize, rows, width), 4);
        const weight_bytes = try std.math.mul(usize, width, 2100);
        if (dst.len < output_bytes or input.len < 5760 or weight.len < weight_bytes or width > std.math.maxInt(u32)) return error.InvalidShape;
        try self.program.init(ctx);
        var output = dst.ptr;
        var source = input.ptr;
        var weights = weight.ptr;
        var n: u32 = @intCast(width);
        var args = [_]?*anyopaque{ &output, &source, &weights, &n };
        try self.program.launch(ctx, .pair, n / 8, 1, 160, &args);
        self.calls += 1;
        return true;
    }
};

test "cooperative decode batches paired head requires its exact supported layout" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(supported(12, 13020, 2, 2560, 262144));
    try std.testing.expect(supported(8, 13020, 2, 2560, 262144));
    try std.testing.expect(!supported(8, 12900, 2, 2560, 262144));
    try std.testing.expect(!supported(7, 13020, 2, 2560, 262144));
    try std.testing.expect(!supported(12, 13020, 1, 2560, 262144));
    try std.testing.expect(!supported(12, 13020, 3, 2560, 262144));
    try std.testing.expect(!supported(12, 13020, 2, 3840, 262144));
    try std.testing.expect(!supported(12, 13020, 2, 2560, 262145));
}

const built_architectures = @import("../../architectures/built.zig");
