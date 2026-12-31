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

const std = @import("std");
const standalone_catalog = @import("../../../../../tile/cuda_standalone.zig");
const standalone_image = @import("../../../embedded_module.zig").profile;
const context = @import("../../../context.zig");
const driver = @import("../../../driver.zig");
pub const Params = extern struct {
    conv: u64,
    gates: u64,
    w: u64,
    attention: u64,
    scaled_k: u64,
    u: u64,
    decay: u64,
    state: u64,
    out: u64,
    tokens: u32,
    heads: u32,
};
comptime {
    if (@sizeOf(Params) != 80 or @offsetOf(Params, "tokens") != 72)
        @compileError("Decider DeltaNet CUDA parameter ABI changed");
}
pub const Layout = struct { offsets: [5]usize, sizes: [5]usize, total: usize };
pub fn layout(tokens: usize, heads: usize) !Layout {
    if (tokens == 0 or (heads != 32 and heads != 48)) return error.InvalidShape;
    // The prefix convolution before it bounds the tokens (16 key heads).
    if (tokens > @import("../../../gated_delta.zig").maxPrefixTokens((2 * 16 + heads) * 128)) return error.InvalidShape;
    const rows = try std.math.mul(usize, std.mem.alignForward(usize, tokens, 32), heads);
    var result = Layout{ .offsets = undefined, .sizes = .{ rows * 256, rows * 64, rows * 256, rows * 512, rows * 4 }, .total = 0 };
    for (&result.offsets, result.sizes) |*offset, size| {
        result.total = std.mem.alignForward(usize, result.total, 256);
        offset.* = result.total;
        result.total = try std.math.add(usize, result.total, size);
    }
    return result;
}

test "Decider CUDA chunk workspace bounds and aligned nonoverlapping regions" {
    try built_architectures.skipUnless(.gpt);
    for ([_]usize{ 1, 31, 32, 33, 256, 5129, 40000, 65535, 65536, 262144 }) |tokens| {
        const value = try layout(tokens, 32);
        try std.testing.expect(value.total <= std.mem.alignForward(usize, tokens, 32) * 34944 + 1280);
        for (value.offsets, value.sizes, 0..) |offset, size, i| {
            try std.testing.expectEqual(@as(usize, 0), offset % 256);
            try std.testing.expect(offset + size <= value.total);
            if (i > 0) try std.testing.expect(offset >= value.offsets[i - 1] + value.sizes[i - 1]);
        }
    }
    try std.testing.expectError(error.InvalidShape, layout(0, 32));
    try std.testing.expectError(error.InvalidShape, layout(256, 16));
    try std.testing.expectError(error.InvalidShape, layout(262145, 32));
    try std.testing.expectError(error.InvalidShape, layout(256, 8));
}
pub const Module = struct {
    module: driver.CUmodule = null,
    functions: [6]driver.CUfunction = @splat(null),
    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        if (self.module != null) {
            ctx.makeCurrent() catch return;
            _ = ctx.driver.fns.cuModuleUnload(self.module);
        }
        self.* = .{};
    }
    pub fn run(self: *Module, ctx: *context.CudaContext, parameters: Params, fused: bool) !void {
        try ctx.makeCurrent();
        if (self.module == null) {
            var module: driver.CUmodule = null;
            const image = standalone_image(standalone_catalog.grouped_delta_chunk).image;
            try ctx.driver.check(ctx.driver.fns.cuModuleLoadDataEx(&module, image.ptr, 0, null, null));
            errdefer _ = ctx.driver.fns.cuModuleUnload(module);
            var functions: [6]driver.CUfunction = @splat(null);
            for (&functions, blk: {
                const e = standalone_catalog.grouped_delta_chunk_entries;
                break :blk [_][:0]const u8{ e.prepare_g2, e.scan_g2, e.prepare_g3, e.scan_g3, e.fused_g2, e.fused_g3 };
            }) |*fun, name|
                try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(fun, module, name));
            self.module = module;
            self.functions = functions;
        }
        var p = parameters;
        var args = [_]?*anyopaque{&p};
        if (fused) {
            const index: usize = switch (p.heads) {
                32 => 4,
                48 => 5,
                else => return error.InvalidShape,
            };
            try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(self.functions[index], 1, p.heads, 1, 512, 1, 1, 0, ctx.stream, &args, null));
            ctx.noteKernelLaunch();
            return;
        }
        const first: usize = switch (p.heads) {
            32 => 0,
            48 => 2,
            else => return error.InvalidShape,
        };
        for (self.functions[first..][0..2], [_]u32{ (p.tokens + 31) / 32, 4 }, [_]u32{ 128, 256 }) |function, x, threads| {
            try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(function, x, p.heads, 1, threads, 1, 1, 0, ctx.stream, &args, null));
            ctx.noteKernelLaunch();
        }
    }
};

const built_architectures = @import("../../../../../architectures/built.zig");
