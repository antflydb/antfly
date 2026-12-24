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

//! A frozen block-scaled expert's BF16 forward and F32 input adjoint.
//! Each submission uses one bounded expansion buffer on the caller's stream.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const Blas = @import("cublaslt.zig").CublasLt;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const projection = @import("routed_block_scaled_projection.zig");
const Buffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.block_scaled_weight_decode).image;
}, catalog.block_scaled_weight_decode_entries);
const threads = 256;

pub const Direction = enum { forward, input_gradient };

pub const Geometry = struct {
    format: projection.Format,
    experts: u32,
    in_dim: u32,
    out_dim: u32,
    split_pairs: bool = false,

    fn elements(self: Geometry) !u32 {
        if (self.in_dim == 0 or self.in_dim % 32 != 0 or self.out_dim == 0 or self.experts == 0 or
            (self.split_pairs and self.out_dim % 2 != 0)) return error.InvalidShape;
        if (self.format == .q8_0) return error.UnsupportedWeightFormat;
        const count = try std.math.mul(u32, self.in_dim, self.out_dim);
        if (count > std.math.maxInt(u32) - threads * 4) return error.InvalidShape;
        return count;
    }

    pub fn expansionBytes(self: Geometry) !usize {
        return @as(usize, try self.elements()) * 2;
    }
};

pub const Request = struct {
    geometry: Geometry,
    weight: projection.PackedWeights,
    expert: u32,
    rows: u32,
    input: Buffer,
    output: Buffer,
    expansion: Buffer,
    workspace: Buffer,
};

/// A borrowed expert expansion that remains usable until its scratch is
/// reused. The forward and its input adjoint read the same BF16 weights.
pub const Expanded = struct {
    geometry: Geometry,
    packed_weights: projection.PackedWeights,
    rows: u32,
    expansion: Buffer,
    workspace: Buffer,

    pub fn inputGradient(self: Expanded, ctx: *Context, blas: *Blas, input: Buffer, output: Buffer, classic: ?Blas.ClassicBf16Schedule) !void {
        const g = self.geometry;
        const weight = self.packed_weights;
        const input_bytes = try std.math.mul(usize, @as(usize, self.rows) * g.out_dim, 2);
        const output_bytes = try std.math.mul(usize, @as(usize, self.rows) * g.in_dim, 4);
        const workspace = if (classic) |schedule| schedule.workspace else self.workspace;
        try buffer.validateRegions(8, .{
            weight.values, weight.scales, weight.amax, weight.denominator, input, self.expansion, output, workspace,
        }, .{
            weight.values.len, weight.scales.len,      weight.amax.len, weight.denominator.len,
            input_bytes,       try g.expansionBytes(), output_bytes,    workspace.len,
        }, .{ 4, 1, 4, 4, 2, 4, 4, 16 }, 6);
        if (classic) |schedule| {
            try schedule.blas.linearBf16(ctx.stream, @ptrFromInt(output.ptr), @ptrFromInt(input.ptr), @ptrFromInt(self.expansion.ptr), self.rows, g.out_dim, g.in_dim, schedule.arithmetic, @ptrFromInt(workspace.ptr), workspace.len, ctx.info.compute_major, .{ .weight_layout = .column_major, .output_type = .f32 });
        } else {
            _ = try blas.matmulBf16WeightInputGradientF32OutWithTuning(ctx, output, input, self.expansion, workspace, self.rows, g.in_dim, g.out_dim, .{});
        }
    }
};

/// A validated projection whose expanded bank is live on this stream.
/// Keep the validated input and output views together across dispatches.
pub const Prepared = struct {
    request: Request,
    direction: Direction,

    pub fn project(self: *const Prepared, ctx: *Context, blas: *Blas) !void {
        const r = self.request;
        const g = r.geometry;
        switch (self.direction) {
            .forward => try blas.matmulBf16WeightBf16Out(ctx, r.output, r.input, r.expansion, r.workspace, r.rows, g.in_dim, g.out_dim),
            .input_gradient => _ = try blas.matmulBf16WeightInputGradientF32OutWithTuning(ctx, r.output, r.input, r.expansion, r.workspace, r.rows, g.in_dim, g.out_dim, .{}),
        }
    }

    pub fn weight(self: *const Prepared) Expanded {
        const r = self.request;
        return .{ .geometry = r.geometry, .packed_weights = r.weight, .rows = r.rows, .expansion = r.expansion, .workspace = r.workspace };
    }
};

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    pub const Nf4Conversion = enum { encode_bf16, decode_f16 };

    pub fn convertNf4Block64(self: *Module, ctx: *Context, direction: Nf4Conversion, dense: Buffer, codes: Buffer, scales: Buffer, count: u32, levels: [16]f32) !void {
        if (count == 0) return error.InvalidShape;
        const pairs = (count - 1) / 2 + 1;
        const blocks = (count - 1) / 64 + 1;
        const dense_bytes = @as(usize, count) * 2;
        const scale_bytes = @as(usize, blocks) * 4;
        switch (direction) {
            .encode_bf16 => try buffer.validateRegions(3, .{ dense, codes, scales }, .{ dense_bytes, pairs, scale_bytes }, .{ 2, 1, 4 }, 1),
            .decode_f16 => try buffer.validateRegions(3, .{ codes, scales, dense }, .{ pairs, scale_bytes, dense_bytes }, .{ 1, 4, 4 }, 2),
        }
        try self.program.init(ctx);
        var pointers: [3]u64 = switch (direction) {
            .encode_bf16 => .{ codes.ptr, scales.ptr, dense.ptr },
            .decode_f16 => .{ dense.ptr, codes.ptr, scales.ptr },
        };
        var elements = count;
        var codebook = levels;
        var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &elements, &codebook };
        try self.program.launch(ctx, if (direction == .decode_f16) .nf4 else .encode_nf4, (pairs - 1) / threads + 1, 1, threads, &args);
    }

    pub fn run(self: *Module, ctx: *Context, blas: *Blas, r: Request, direction: Direction) !void {
        const prepared = try self.expand(ctx, r, direction);
        try prepared.project(ctx, blas);
    }

    pub fn expand(self: *Module, ctx: *Context, r: Request, direction: Direction) !Prepared {
        if (r.rows == 0) return error.InvalidShape;
        try self.decodeRequest(ctx, r, direction);
        return .{ .request = r, .direction = direction };
    }

    /// Materialize an immutable training base without scheduling a projection.
    pub fn decode(self: *Module, ctx: *Context, geometry: Geometry, bank: projection.PackedWeights, expert: u32, dst: Buffer) !void {
        try self.decodeRequest(ctx, .{ .geometry = geometry, .weight = bank, .expert = expert, .expansion = dst, .rows = 0, .input = .{}, .output = .{}, .workspace = .{} }, .forward);
    }

    fn decodeRequest(self: *Module, ctx: *Context, r: Request, direction: Direction) !void {
        const g = r.geometry;
        const elements = try g.elements();
        if (r.weight.interleaved or r.expert >= g.experts) return error.InvalidShape;
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        const nvfp4 = g.format == .nvfp4;
        const value_stride: usize = if (nvfp4) elements / 2 else elements;
        const scale_stride: usize = elements / @as(usize, if (nvfp4) 16 else 32);
        const values = try r.weight.values.borrowRange(@as(usize, r.expert) * value_stride, value_stride);
        const scales = try r.weight.scales.borrowRange(@as(usize, r.expert) * scale_stride, scale_stride);
        const amax = if (nvfp4) try r.weight.amax.borrowRange(@as(usize, r.expert) * 4, 4) else Buffer{};
        const scale_bytes: usize = if (nvfp4) 4 else 0;
        const backward = direction == .input_gradient;
        if (backward and r.output.ptr % 4 != 0) return error.InvalidShape;
        const input_bytes = try std.math.mul(usize, @as(usize, r.rows) * (if (backward) g.out_dim else g.in_dim), 2);
        const output_bytes = try std.math.mul(usize, @as(usize, r.rows) * (if (backward) g.in_dim else g.out_dim), if (backward) 4 else 2);
        try buffer.validateRegions(8, .{ values, scales, amax, r.weight.denominator, r.input, r.output, r.expansion, r.workspace }, .{
            value_stride, scale_stride, scale_bytes, scale_bytes, input_bytes, output_bytes, @as(usize, elements) * 2, r.workspace.len,
        }, .{ 4, 1, 4, 4, 2, 2, 4, 16 }, 5);
        // The writable regions must avoid the entire packed bank, including
        // experts other than the one currently being expanded.
        try buffer.validateRegions(7, .{ r.weight.values, r.weight.scales, r.weight.amax, r.weight.denominator, r.output, r.expansion, r.workspace }, .{
            r.weight.values.len, r.weight.scales.len, r.weight.amax.len, r.weight.denominator.len, output_bytes, @as(usize, elements) * 2, r.workspace.len,
        }, .{ 4, 1, 4, 4, 2, 4, 16 }, 4);
        try self.program.init(ctx);
        var pointers = [_]u64{ r.expansion.ptr, values.ptr, scales.ptr, amax.ptr, r.weight.denominator.ptr };
        var rows = g.out_dim;
        var columns = g.in_dim;
        var split: u32 = @intFromBool(g.split_pairs);
        var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &rows, &columns, &split };
        const grid = (elements - 1) / (threads * 4) + 1;
        if (nvfp4) {
            var fp4_args = args[0..3].* ++ [_]?*anyopaque{ &pointers[3], &pointers[4] } ++ args[3..].*;
            try self.program.launch(ctx, .nvfp4, grid, 1, threads, &fp4_args);
        } else try self.program.launch(ctx, .mxfp8, grid, 1, threads, &args);
    }
};
