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

//! Compact token rows (`compact_rows.cu`, described by
//! `antfly_tile.compact_rows`): head preparation at explicit positions over
//! packed projection rows, segment and masked means, and prefix truncation
//! with L2 normalization. F32 throughout. The program is PTX for compute
//! 8.0, compiled by the driver at load.

const std = @import("std");
const context = @import("context.zig");
const driver = @import("driver.zig");
const Buffer = @import("buffer.zig").DeviceBuffer;

const Entry = enum(u2) { heads, segment_mean, masked_mean, prefix_l2 };
const names = [_][*:0]const u8{ "antfly_head_rms_rope_rows_f32_sg32", "antfly_segment_mean_rows_f32", "antfly_masked_mean_rows_f32", "antfly_rows_prefix_l2_f32" };

/// `antfly_head_rows_params`, by value.
pub const HeadParams = extern struct {
    rows: u32,
    heads: u32,
    source_heads: u32,
    dim: u32,
    stride: u32,
    start: u32,
    sequence: u32,
    rotate: u32,
    gather: u32,
    weighted: u32,
    eps: f32,
    theta: f32,
    scale: f32,
};

pub const Module = struct {
    module: driver.CUmodule = null,
    functions: [names.len]driver.CUfunction = @splat(null),
    calls: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        if (self.module != null) {
            ctx.makeCurrent() catch {};
            _ = ctx.driver.fns.cuModuleUnload(self.module);
            self.* = .{};
        }
    }

    fn function(self: *Module, ctx: *context.CudaContext, entry: Entry) !driver.CUfunction {
        if (self.module == null) {
            var loaded: driver.CUmodule = null;
            const image = @embedFile("compact_rows.ptx") ++ "\x00";
            try ctx.driver.check(ctx.driver.fns.cuModuleLoadDataEx(&loaded, image.ptr, 0, null, null));
            self.module = loaded;
        }
        const index = @backingInt(entry);
        if (self.functions[index] == null) {
            var found: driver.CUfunction = null;
            try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(&found, self.module, names[index]));
            self.functions[index] = found;
        }
        return self.functions[index];
    }

    fn launch(self: *Module, ctx: *context.CudaContext, entry: Entry, blocks: usize, threads: c_uint, args: []?*anyopaque) !void {
        if (blocks == 0) return;
        if (blocks > std.math.maxInt(c_int)) return error.InvalidShape;
        try ctx.makeCurrent();
        const f = try self.function(ctx, entry);
        try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(f, @intCast(blocks), 1, 1, threads, 1, 1, 0, ctx.stream, args.ptr, null));
        ctx.noteKernelLaunch();
        self.calls += 1;
    }

    /// `out` [rows * heads, dim] from `input` [source rows, stride]; `ids`
    /// holds one i32 per row when `p.gather != 0`.
    pub fn heads(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, weight: ?Buffer, ids: ?Buffer, p: HeadParams) !void {
        if (p.dim == 0 or p.dim % 2 != 0 or p.heads == 0 or p.source_heads == 0 or p.heads % p.source_heads != 0 or p.sequence == 0 or
            (p.gather != 0) != (ids != null) or (p.weighted != 0) != (weight != null)) return error.InvalidShape;
        const pairs = try std.math.mul(usize, p.rows, p.heads);
        if (pairs > std.math.maxInt(u32) or out.len < try std.math.mul(usize, pairs, p.dim * @sizeOf(f32))) return error.InvalidShape;
        if (ids) |b| if (b.len < @as(usize, p.rows) * @sizeOf(i32)) return error.InvalidShape;
        if (weight) |b| if (b.len < @as(usize, p.dim) * @sizeOf(f32)) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var w: driver.CUdeviceptr = if (weight) |b| b.ptr else 0;
        var g: driver.CUdeviceptr = if (ids) |b| b.ptr else 0;
        var params = p;
        var args = [_]?*anyopaque{ &i, &w, &g, &o, &params };
        try self.launch(ctx, .heads, std.math.divCeil(usize, pairs, 4) catch unreachable, 128, &args);
    }

    /// `out` [items, width]: the mean of rows [offsets[i], offsets[i + 1]).
    pub fn segmentMean(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, offsets: Buffer, items: usize, width: usize) !void {
        if (items > std.math.maxInt(u32) or width > std.math.maxInt(u32) or out.len < try std.math.mul(usize, items, width * @sizeOf(f32)) or
            offsets.len < (items + 1) * @sizeOf(u32)) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var f = offsets.ptr;
        var n: u32 = @intCast(items);
        var w: u32 = @intCast(width);
        var args = [_]?*anyopaque{ &o, &i, &f, &n, &w };
        try self.launch(ctx, .segment_mean, items, 256, &args);
    }

    /// `out` [batch, width]: the mean of each sequence's unmasked rows
    /// (`mask` i64 [batch, sequence], or every row).
    pub fn maskedMean(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, mask: ?Buffer, batch: usize, sequence: usize, width: usize) !void {
        if (batch > std.math.maxInt(u32) or sequence > std.math.maxInt(u32) or width > std.math.maxInt(u32) or
            out.len < try std.math.mul(usize, batch, width * @sizeOf(f32))) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var m: driver.CUdeviceptr = if (mask) |b| b.ptr else 0;
        var n: u32 = @intCast(batch);
        var s: u32 = @intCast(sequence);
        var w: u32 = @intCast(width);
        var args = [_]?*anyopaque{ &o, &i, &m, &n, &s, &w };
        try self.launch(ctx, .masked_mean, batch, 256, &args);
    }

    /// `out` [rows, dims]: each row's first `dims` of `width`, L2-normalized
    /// when `normalize`.
    pub fn prefixL2(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, rows: usize, width: usize, dims: usize, normalize: bool) !void {
        if (dims == 0 or dims > width or rows > std.math.maxInt(u32) or width > std.math.maxInt(u32) or
            out.len < try std.math.mul(usize, rows, dims * @sizeOf(f32))) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var n: u32 = @intCast(rows);
        var w: u32 = @intCast(width);
        var d: u32 = @intCast(dims);
        var l: u32 = @intFromBool(normalize);
        var args = [_]?*anyopaque{ &o, &i, &n, &w, &d, &l };
        try self.launch(ctx, .prefix_l2, rows, 256, &args);
    }
};

test "compact rows artifact matches its CUDA source" {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(@embedFile("compact_rows.cu"), &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    const artifact = @embedFile("compact_rows.ptx");
    const marker = "// source-sha256: ";
    const offset = std.mem.indexOf(u8, artifact, marker) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings(&hex, artifact[offset + marker.len ..][0..64]);
    for (names) |name| try std.testing.expect(std.mem.indexOf(u8, artifact, std.mem.span(name)) != null);
}
