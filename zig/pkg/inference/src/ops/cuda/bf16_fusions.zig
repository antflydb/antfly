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

const context = @import("context.zig");
const driver = @import("driver.zig");

// Native export names remain the compatibility ABI of the qualified PTX.
const catalog = @import("../../tile/cuda_standalone.zig");
const Program = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @import("embedded_module.zig").profile(catalog.activation_bf16).image;
}, catalog.activation_bf16_entries);

pub const Module = struct {
    program: Program = .{},
    calls: usize = 0,
    separate_calls: usize = 0,
    norm_calls: usize = 0,

    pub fn init(self: *Module, ctx: *context.CudaContext) !void {
        try self.program.init(ctx);
    }
    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinitChecked(ctx) catch return;
        self.* = .{};
    }
    pub fn runSeparate(self: *Module, ctx: *context.CudaContext, pointers: [3]driver.CUdeviceptr, count: u32) !void {
        var p = pointers;
        var n = count;
        var args = [_]?*anyopaque{ &p[0], &p[1], &p[2], &n };
        try self.program.launch(ctx, .silu_product_f32, (count + 255) / 256, 1, 256, &args);
        self.calls += 1;
        self.separate_calls += 1;
    }
    pub fn runStridedF16(self: *Module, ctx: *context.CudaContext, pointers: [3]driver.CUdeviceptr, rows: u32, cols: u32, stride: u32) !void {
        if (cols == 0 or cols > stride or rows == 0 or rows > 65535 or @as(u64, rows) * stride > 0xffffffff) return error.InvalidShape;
        var p = pointers;
        var n = cols;
        var ld = stride;
        var args = [_]?*anyopaque{ &p[0], &p[1], &p[2], &n, &ld };
        try self.program.launch(ctx, .silu_product_strided_f16, (cols - 1) / 256 + 1, rows, 256, &args);
        self.calls += 1;
    }
    pub fn runSeparateBf16Inputs(self: *Module, ctx: *context.CudaContext, pointers: [3]driver.CUdeviceptr, count: u32) !void {
        try self.runThreePointers(ctx, .silu_product_bf16, pointers, count);
        self.calls += 1;
        self.separate_calls += 1;
    }
    pub fn runBf16Residual(self: *Module, ctx: *context.CudaContext, pointers: [3]driver.CUdeviceptr, count: u32) !void {
        try self.runThreePointers(ctx, .residual_f32, pointers, count);
    }
    fn runThreePointers(self: *Module, ctx: *context.CudaContext, entry: Program.Entry, pointers: [3]driver.CUdeviceptr, count: u32) !void {
        var p = pointers;
        var n = count;
        var args = [_]?*anyopaque{ &p[0], &p[1], &p[2], &n };
        try self.program.launch(ctx, entry, (count + 255) / 256, 1, 256, &args);
    }
    pub fn runJoined(self: *Module, ctx: *context.CudaContext, pointers: [2]driver.CUdeviceptr, rows: u32, dim: u32) !void {
        var p = pointers;
        var r = rows;
        var d = dim;
        var args = [_]?*anyopaque{ &p[0], &p[1], &r, &d };
        try self.program.launch(ctx, .packed_silu_product_f32, (rows * dim + 255) / 256, 1, 256, &args);
        self.calls += 1;
    }
    pub fn headRmsSiluF16(self: *Module, ctx: *context.CudaContext, pointers: [4]driver.CUdeviceptr, heads: u32, eps: f32) !void {
        var p = pointers;
        var e = eps;
        var args = [_]?*anyopaque{ &p[0], &p[1], &p[2], &p[3], &e };
        try self.program.launch(ctx, .head_rms_silu_f16, heads, 1, 128, &args);
        self.norm_calls += 1;
    }
    pub fn headSigmoidF16(self: *Module, ctx: *context.CudaContext, pointers: [3]driver.CUdeviceptr, heads: u32) !void {
        var p = pointers;
        var args = [_]?*anyopaque{ &p[0], &p[1], &p[2] };
        try self.program.launch(ctx, .head_sigmoid_product_f16, heads, 1, 256, &args);
        self.calls += 1;
    }
    pub fn headRmsRope(self: *Module, ctx: *context.CudaContext, pointers: [4]driver.CUdeviceptr, sizes: [6]u32, scales: [3]f32) !void {
        var p = pointers;
        var n = sizes;
        var s = scales;
        var args = [_]?*anyopaque{ &p[0], &p[1], &p[2], &p[3], &n[0], &n[1], &n[2], &n[3], &n[4], &n[5], &s[0], &s[1], &s[2] };
        try self.program.launch(ctx, .head_rms_partial_rope, n[0] * n[1], 1, 256, &args);
        self.norm_calls += 1;
    }
    pub fn softmaxF16(self: *Module, ctx: *context.CudaContext, dst: driver.CUdeviceptr, scores: driver.CUdeviceptr, rows: u32, keys: u32, stride: u32, scale: f32) !void {
        if (rows == 0 or keys == 0 or keys > stride or stride > 8192 or @as(u64, rows) * stride > 0xffffffff) return error.InvalidShape;
        var p = [_]driver.CUdeviceptr{ dst, scores };
        var n = [_]u32{ keys, stride };
        var s = scale;
        var args = [_]?*anyopaque{ &p[0], &p[1], &n[0], &n[1], &s };
        if (stride <= 4096)
            try self.program.launch(ctx, .softmax_strided_f16, rows, 1, 256, &args)
        else
            try self.program.launch(ctx, .softmax_strided_f16_8192, rows, 1, 256, &args);
        self.calls += 1;
    }
    pub fn runRms(self: *Module, ctx: *context.CudaContext, pointers: [3]driver.CUdeviceptr, rows: u32, dim: u32, eps: f32, offset: f32) !void {
        return self.runRmsTo(ctx, .rms_f32, pointers, rows, dim, eps, offset);
    }
    pub fn runRmsF16(self: *Module, ctx: *context.CudaContext, pointers: [3]driver.CUdeviceptr, rows: u32, dim: u32, eps: f32, offset: f32) !void {
        return self.runRmsTo(ctx, .rms_f32_to_f16, pointers, rows, dim, eps, offset);
    }
    fn runRmsTo(self: *Module, ctx: *context.CudaContext, entry: Program.Entry, pointers: [3]driver.CUdeviceptr, rows: u32, dim: u32, eps: f32, offset: f32) !void {
        var p = pointers;
        var r = rows;
        var d = dim;
        var e = eps;
        var o = offset;
        var args = [_]?*anyopaque{ &p[0], &p[1], &p[2], &r, &d, &e, &o };
        try self.program.launch(ctx, entry, rows, 1, 256, &args);
        self.norm_calls += 1;
    }
};
