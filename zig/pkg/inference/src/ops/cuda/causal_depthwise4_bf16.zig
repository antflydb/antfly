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

//! Four-tap BF16 causal stencil with caller-owned committed and staged state.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.causal_depthwise4_bf16).image;
}, catalog.causal_depthwise4_bf16_entries);

pub const Request = struct {
    input: DeviceBuffer,
    weight: DeviceBuffer,
    history: DeviceBuffer,
    dynamic_taps: DeviceBuffer = .{},
    output: DeviceBuffer,
    next_history: DeviceBuffer,
    rows: u32,
    channels: u32,
    head_size: u32,
    valid_history: u32,
    output_scale: f32,
};

fn stencilAddresses(ctx: *const Context, r: Request) ![6]u64 {
    if (r.rows == 0 or r.rows > 65535 or r.channels == 0 or r.channels > (1 << 20) or
        r.head_size == 0 or r.channels % r.head_size != 0 or r.valid_history > 3 or
        !std.math.isFinite(r.output_scale) or r.output_scale <= 0)
        return error.InvalidShape;
    const row_bytes = @as(usize, r.channels) * 2;
    const io_bytes = try std.math.mul(usize, r.rows, row_bytes);
    const dynamic_bytes = if (r.dynamic_taps.ptr != 0)
        try std.math.mul(usize, r.rows, @as(usize, r.channels / r.head_size) * 8)
    else
        0;
    const history_bytes = 3 * row_bytes;
    try buffer.validateRegions(6, .{
        r.input, r.weight, r.history, r.dynamic_taps, r.output, r.next_history,
    }, .{
        io_bytes, 4 * row_bytes, if (r.valid_history != 0) history_bytes else 0, dynamic_bytes, io_bytes, history_bytes,
    }, @splat(2), 4);
    if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
    return .{ r.output.ptr, r.next_history.ptr, r.input.ptr, r.history.ptr, r.weight.ptr, r.dynamic_taps.ptr };
}

pub const Module = struct {
    reference_arithmetic: bool = false,
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    pub fn run(self: *Module, ctx: *Context, r: Request) !void {
        var addresses = try stencilAddresses(ctx, r);
        try self.program.init(ctx);
        var channels = r.channels;
        var head_size = r.head_size;
        var rows = r.rows;
        var valid_history = r.valid_history;
        var scale = r.output_scale;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &addresses[5], &channels, &head_size, &rows, &valid_history, &scale };
        const threads = 128;
        try self.program.launch(ctx, if (self.reference_arithmetic) .run_training else .run, (r.channels - 1) / threads + 1, r.rows, threads, &args);
    }

    /// Full-sequence VJP of the frozen stencil, including the optional
    /// per-token dynamic taps. Upstream and both outputs are F32.
    pub fn inputVjp(self: *Module, ctx: *Context, r: Request, upstream: DeviceBuffer, dx: DeviceBuffer, dtaps: DeviceBuffer, published_dynamic: bool) !void {
        _ = try stencilAddresses(ctx, r);
        const dynamic = r.dynamic_taps.ptr != 0;
        if (r.valid_history != 0 or (dtaps.ptr != 0) != dynamic or (published_dynamic and !dynamic)) return error.InvalidShape;
        const values = @as(usize, r.rows) * r.channels;
        const tap_count = if (dynamic) @as(usize, r.rows) * (r.channels / r.head_size) * 4 else 0;
        try buffer.validateRegions(6, .{ r.input, r.weight, r.dynamic_taps, upstream, dx, dtaps }, .{
            values * 2, @as(usize, r.channels) * 8, tap_count * 2, values * 4, values * 4, tap_count * 4,
        }, .{ 2, 2, 2, 4, 4, 4 }, 4);
        try self.program.init(ctx);
        var ptr = [_]u64{ dx.ptr, upstream.ptr, r.weight.ptr, r.dynamic_taps.ptr, dtaps.ptr, r.input.ptr };
        var rows = r.rows;
        var channels = r.channels;
        var head_size = r.head_size;
        var scale = r.output_scale;
        var args = [_]?*anyopaque{ &ptr[0], &ptr[1], &ptr[2], &ptr[3], &rows, &channels, &head_size, &scale };
        const threads = 128;
        try self.program.launch(ctx, if (published_dynamic) .dynamic_published_input_vjp else .input_vjp, (channels - 1) / threads + 1, rows, threads, &args);
        if (dynamic) {
            var dynamic_args = [_]?*anyopaque{ &ptr[4], &ptr[1], &ptr[5], &channels, &head_size, &scale };
            try self.program.launch(ctx, if (published_dynamic) .dynamic_published_tap_vjp else .dynamic_vjp, channels / head_size, rows, if (published_dynamic) 16 else 32, &dynamic_args);
        }
    }

    /// A frozen static stencil needs only its taps and output cotangent.
    /// The BF16 publication schedule rounds both sides of the F32 adjoint
    /// while keeping the input and output buffers in F32 storage.
    pub fn staticInputVjp(self: *Module, ctx: *Context, rows: u32, channels: u32, scale: f32, weight: DeviceBuffer, upstream: DeviceBuffer, output: DeviceBuffer, publish_bf16: bool) !void {
        if (rows == 0 or rows > 65535 or channels == 0 or channels > (1 << 20) or
            !std.math.isFinite(scale) or scale <= 0) return error.InvalidShape;
        const bytes = @as(usize, rows) * channels * 4;
        try buffer.validateRegions(3, .{ weight, upstream, output }, .{ @as(usize, channels) * 8, bytes, bytes }, .{ 2, 4, 4 }, 2);
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        try self.program.init(ctx);
        var pointers = [4]u64{ output.ptr, upstream.ptr, weight.ptr, 0 };
        var row_count = rows;
        var width = channels;
        var head_width = channels;
        var output_scale = scale;
        const threads = 128;
        if (publish_bf16) {
            var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &row_count, &width, &output_scale };
            return self.program.launch(ctx, .static_published_input_vjp, (channels - 1) / threads + 1, rows, threads, &args);
        }
        var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &pointers[3], &row_count, &width, &head_width, &output_scale };
        try self.program.launch(ctx, .input_vjp, (channels - 1) / threads + 1, rows, threads, &args);
    }

    /// Apply L2 clipping or RMS normalization after rounding each stencil output to BF16.
    pub fn runHeadNorm(self: *Module, ctx: *Context, r: Request, clip: f32, eps: f32) !void {
        const dim = 128;
        if (r.head_size != dim or !std.math.isFinite(clip) or clip < 0 or
            !std.math.isFinite(eps) or eps <= 0)
            return error.InvalidShape;
        var addresses = try stencilAddresses(ctx, r);
        try self.program.init(ctx);
        var channels = r.channels;
        var rows = r.rows;
        var valid_history = r.valid_history;
        var scale = r.output_scale;
        var clip_threshold = clip;
        var epsilon = eps;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &addresses[5], &channels, &rows, &valid_history, &scale, &clip_threshold, &epsilon };
        const heads = r.channels / dim;
        if (r.rows >= 512 and ctx.info.compute_major == 12 and ctx.info.compute_minor == 1) {
            try self.program.launch(ctx, if (self.reference_arithmetic) .head_norm_d128_warp2_training else .head_norm_d128_warp2, (heads - 1) / 2 + 1, r.rows, 64, &args);
        } else {
            try self.program.launch(ctx, if (self.reference_arithmetic) .head_norm_d128_training else .head_norm_d128, heads, r.rows, dim, &args);
        }
    }
};
