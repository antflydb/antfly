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

//! F32 low-rank linear residuals and adjoints. Matrix storage is row-major.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const Blas = @import("cublaslt.zig").CublasLt;
const Math = @import("softcapped_cross_entropy.zig").Module;
const Buffer = buffer.DeviceBuffer;

pub const Shape = struct {
    rows: u32,
    input_width: u32,
    output_width: u32,
    rank: u32,
};

pub const Factors = struct { a: Buffer, b: Buffer };

pub const ForwardScratch = struct {
    rank: u32,
    input: Buffer,
    rank_values: Buffer,
    base: Buffer,
    residual: Buffer,
    blas: Buffer,

    /// Add the F32 low-rank contribution to the frozen BF16 projection,
    /// then publish its combined output in BF16.
    pub fn add(self: ForwardScratch, ctx: *Context, blas: *Blas, math: *Math, rows: u32, input_width: u32, output_width: u32, input: Buffer, output: Buffer, factors: Factors) !void {
        if (self.rank == 0 or rows == 0 or input_width == 0 or output_width == 0) return error.InvalidShape;
        const inputs = try std.math.mul(u32, rows, input_width);
        const outputs = try std.math.mul(u32, rows, output_width);
        try buffer.validateRegions(9, .{
            input, factors.a, factors.b, self.input, self.rank_values, self.base, self.residual, self.blas, output,
        }, .{
            @as(usize, inputs) * 2,
            try matrixBytes(self.rank, input_width),
            try matrixBytes(output_width, self.rank),
            @as(usize, inputs) * 4,
            try matrixBytes(rows, self.rank),
            @as(usize, outputs) * 4,
            @as(usize, outputs) * 4,
            self.blas.len,
            @as(usize, outputs) * 2,
        }, .{ 2, 4, 4, 4, 4, 4, 4, 16, 2 }, 3);
        try math.convertBf16(ctx, self.input, input, inputs);
        try blas.matmulF32WeightF32OutWithWorkspace(ctx, self.rank_values, self.input, factors.a, self.blas, rows, input_width, self.rank);
        try blas.matmulF32WeightF32OutWithWorkspace(ctx, self.residual, self.rank_values, factors.b, self.blas, rows, self.rank, output_width);
        try math.convertBf16(ctx, self.base, output, outputs);
        try math.accumulateF32(ctx, self.base, self.residual, outputs);
        try math.convertF32(ctx, output, self.base, outputs);
    }
};

pub const ForwardState = struct {
    input: Buffer,
    rank_values: Buffer,
    a: Buffer,
    b: Buffer,
};

pub const ParameterGradients = struct {
    a: Buffer,
    b: Buffer,
};

pub const Adjoint = struct {
    shape: Shape,
    state: ForwardState,
    upstream: Buffer,
    rank_gradient: Buffer,
    workspace: Buffer,
    weights: ?ParameterGradients = null,
    input: Buffer = .{},
};

pub fn validate(r: Adjoint) !graph.LowRank {
    const s = r.shape;
    if (s.rows == 0 or s.input_width == 0 or s.output_width == 0 or s.rank == 0 or
        (r.weights == null and r.input.ptr == 0)) return error.InvalidShape;
    const input_bytes = try matrixBytes(s.rows, s.input_width);
    const output_bytes = try matrixBytes(s.rows, s.output_width);
    const rank_bytes = try matrixBytes(s.rows, s.rank);
    const a_bytes = try matrixBytes(s.rank, s.input_width);
    const b_bytes = try matrixBytes(s.output_width, s.rank);
    const weight_grads = r.weights orelse ParameterGradients{ .a = .{}, .b = .{} };
    try buffer.validateRegions(10, .{
        r.state.input, r.state.rank_values, r.state.a,      r.state.b,      r.upstream,
        r.workspace,   r.rank_gradient,     weight_grads.a, weight_grads.b, r.input,
    }, .{
        if (r.weights != null) input_bytes else 0,
        if (r.weights != null) rank_bytes else 0,
        a_bytes,
        b_bytes,
        output_bytes,
        r.workspace.len,
        rank_bytes,
        if (r.weights != null) a_bytes else 0,
        if (r.weights != null) b_bytes else 0,
        if (r.input.ptr != 0) input_bytes else 0,
    }, .{ 4, 4, 4, 4, 4, 16, 4, 4, 4, 4 }, 5);

    const rule = graph.LowRank{ .linear = .{ .rows = s.rows, .inputs = s.input_width, .outputs = s.output_width }, .rank = s.rank };
    return rule;
}

/// For Z = X A^T and Y = Z B^T, compute the requested gradients of
/// Y. Each visit writes its own partials, which the caller can sum into
/// shared parameter gradients before updating either LoRA factor.
pub fn backward(ctx: *Context, blas: *Blas, r: Adjoint) !void {
    const rule = try validate(r);
    try rule.backward(.rank_first, .{
        .x = r.state.input,
        .z = r.state.rank_values,
        .a = r.state.a,
        .b = r.state.b,
        .dy = r.upstream,
        .dz = r.rank_gradient,
        .weights = r.weights,
        .dx = if (r.input.ptr != 0) r.input else @as(?Buffer, null),
    }, Lowering{ .ctx = ctx, .blas = blas, .workspace = r.workspace });
}

const graph = @import("ml").graph.training;

/// Tall reduction for dZ = dY @ B. With few rows and a small rank the
/// ordinary SM121 SGEMM launches only a handful of blocks. Split the K
/// dimension into independent, interleaved views of the original rows,
/// then sum their contiguous partial products in a second FP32 GEMM.
pub const SplitK = struct {
    const parts = 128;
    const ones: [parts]f32 = @splat(1);
    pub const bytes = @sizeOf(@TypeOf(ones));
    weights: Buffer = .{},

    pub fn eligible(ctx: *const Context, k: usize, rank: usize) bool {
        return ctx.info.compute_major == 12 and ctx.info.compute_minor == 1 and
            k >= 65536 and k % (parts * 4) == 0 and rank <= 32;
    }

    pub fn init(ctx: *Context, weights: Buffer) !SplitK {
        try weights.copyFromHost(ctx, std.mem.asBytes(&ones));
        return .{ .weights = weights };
    }

    fn run(self: SplitK, ctx: *Context, blas: *Blas, scratch: Buffer, p: graph.Linear.Product, dst: Buffer, lhs: Buffer, rhs: Buffer) !bool {
        if (self.weights.len == 0 or p.transpose_left or p.m > 64 or !eligible(ctx, p.k, p.n)) return false;
        const count = p.m * p.n;
        const size = count * parts * @sizeOf(f32);
        if (scratch.len < size) return false;
        const partial = try scratch.borrowRange(0, size);
        const chunk = p.k / parts;
        try blas.matmulAttentionStridedTyped(ctx, partial, lhs, rhs, .{}, p.m, p.n, chunk, p.k, p.n, p.n, parts, chunk, chunk * p.n, count, false, false, true, 1, .f32);
        try blas.matmulAttentionStridedTyped(ctx, dst, self.weights, partial, .{}, 1, count, parts, parts, count, count, 1, 0, 0, 0, false, false, true, 1, .f32);
        return true;
    }
};

pub const Lowering = struct {
    split_k: SplitK = .{},
    ctx: *Context,
    blas: *Blas,
    workspace: Buffer,
    pub fn contract(self: @This(), comptime target: graph.LowRank.Target, p: graph.Linear.Product, dst: Buffer, lhs: Buffer, rhs: Buffer) !void {
        if (target == .dz and (self.split_k.run(self.ctx, self.blas, self.workspace, p, dst, lhs, rhs) catch |err| switch (err) {
            error.CublasLtUnsupported => false,
            else => return err,
        })) return;
        const stride = if (p.transpose_left) p.m else p.k;
        try self.blas.matmulAttentionStridedTyped(self.ctx, dst, lhs, rhs, self.workspace, p.m, p.n, p.k, stride, p.n, p.n, 1, 0, 0, 0, p.transpose_left, false, true, 1, .f32);
    }
};

/// Shared STE for a merged BF16 projection. The dense input VJP is already
/// handled by the projection using its decoded weights. Only factor gradients
/// are needed here. Accumulate over all visits to a tied parameter.
pub const MergedBackward = struct {
    const Temp = enum { x, dy, z, dz, da, db };
    storage: Buffer = .{},
    temps: std.EnumArray(Temp, Buffer) = undefined,

    pub fn init(ctx: *Context, s: Shape) !MergedBackward {
        const layout = try buffer.WorkspaceLayout(Temp).init(std.EnumArray(Temp, usize).init(.{
            .x = try matrixBytes(s.rows, s.input_width),
            .dy = try matrixBytes(s.rows, s.output_width),
            .z = try matrixBytes(s.rows, s.rank),
            .dz = try matrixBytes(s.rows, s.rank),
            .da = try matrixBytes(s.rank, s.input_width),
            .db = try matrixBytes(s.rank, s.output_width),
        }));
        var storage = try Buffer.alloc(ctx, layout.bytes);
        errdefer storage.free(ctx);
        return .{ .storage = storage, .temps = try layout.bindNamed(storage) };
    }

    pub fn run(self: *const MergedBackward, ctx: *Context, blas: *Blas, math: *Math, workspace: Buffer, s: Shape, input: Buffer, upstream: Buffer, factors: Factors, total: ParameterGradients) !void {
        const x = self.temps.get(.x);
        const dy = self.temps.get(.dy);
        const z = self.temps.get(.z);
        const da = self.temps.get(.da);
        const db = self.temps.get(.db);
        try math.convertBf16(ctx, x, input, try std.math.mul(u32, s.rows, s.input_width));
        try math.convertBf16(ctx, dy, upstream, try std.math.mul(u32, s.rows, s.output_width));
        try blas.matmulF32WeightF32OutWithWorkspace(ctx, z, x, factors.a, workspace, s.rows, s.input_width, s.rank);
        try backward(ctx, blas, .{
            .shape = s,
            .state = .{ .input = x, .rank_values = z, .a = factors.a, .b = factors.b },
            .upstream = dy,
            .rank_gradient = self.temps.get(.dz),
            .workspace = workspace,
            .weights = .{ .a = da, .b = db },
        });
        try math.accumulateF32(ctx, total.a, da, try std.math.mul(u32, s.input_width, s.rank));
        try math.accumulateF32(ctx, total.b, db, try std.math.mul(u32, s.output_width, s.rank));
    }
};

fn matrixBytes(rows: u32, columns: u32) !usize {
    return std.math.mul(usize, @as(usize, rows) * columns, @sizeOf(f32));
}
