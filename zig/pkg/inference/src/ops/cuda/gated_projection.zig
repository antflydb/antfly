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

//! Column-blocked SiLU(gate) * up. The two F32 planes are reused after
//! each epilogue. The down projection still sees one complete row-major
//! F16 operand, so its reduction order and residual remain independent.
const std = @import("std");
const Buffer = @import("buffer.zig").DeviceBuffer;
const blas = @import("cublaslt.zig");
const Context = @import("context.zig").CudaContext;
const Activation = @import("bf16_fusions.zig").Module;

pub fn supported(ctx: *const Context, lt: *const blas.CublasLt) bool {
    return ctx.info.compute_major == 12 and ctx.info.compute_minor == 1 and
        (lt.version == 130101 or lt.version == 130401);
}

/// Repeat a cache-sized panel schedule across row tiles. For wide,
/// unblocked FFNs, halve the 680 MiB scratch allocation when it competes
/// with the attention and recurrent buffers in a 1 GiB cache.
pub fn rowLimit(rows: usize, hidden: usize, intermediate: usize, budget: usize) usize {
    if (panelWidth(2048, hidden, intermediate) != intermediate) return 2048;
    if (rows >= 4096 and intermediate == 17408 and budget <= 1 << 30) return 2048;
    return 4096;
}

test "CUDA gated projection row limit respects wide scratch and available cache" {
    try std.testing.expectEqual(2048, rowLimit(6144, 2560, 9216, 4 << 30));
    try std.testing.expectEqual(2048, rowLimit(4096, 5120, 17408, 1 << 30));
    try std.testing.expectEqual(2048, rowLimit(6144, 5120, 17408, 1 << 30));
    try std.testing.expectEqual(4096, rowLimit(6144, 5120, 17408, 4 << 30));
    try std.testing.expectEqual(4096, rowLimit(2049, 5120, 17408, 1 << 30));
}

/// SM121 has 24 MiB of L2. Bound both output planes and leave room for
/// input and weight traffic. Very narrow panels lose GEMM parallelism.
/// A full-width return preserves the original scratch and vendor policy.
pub fn panelWidth(rows: usize, hidden: usize, intermediate: usize) usize {
    if (rows < 256 or hidden < 2048 or hidden > 5120) return intermediate;
    const width: usize = if (hidden > 2560)
        (if (rows <= 1024) 1024 else return intermediate)
    else if (rows <= 512)
        1536
    else if (rows <= 1024)
        768
    else if (rows <= 2048)
        512
    else
        return intermediate;
    return if (intermediate % width == 0) width else intermediate;
}

pub const Panels = struct {
    rows: usize,
    hidden: usize,
    intermediate: usize,
    columns: usize,
    input: Buffer,
    output: Buffer,
    weights: [2]Buffer,
    projections: [2]Buffer,

    fn invocation(self: Panels, index: usize, column: usize) !blas.TensorCoreInvocation {
        const step = self.hidden * @sizeOf(f16);
        return .{
            .weight = try self.weights[index].borrowRange(column * step, self.columns * step),
            .input = self.input,
            .dst = self.projections[index],
            .workspace = .{},
        };
    }

    pub fn run(self: Panels, ctx: *Context, lt: *blas.CublasLt, activation: *Activation) !void {
        const count = try std.math.mul(usize, self.rows, self.intermediate);
        if (self.columns == 0 or self.intermediate % self.columns != 0 or count > std.math.maxInt(u32) or
            self.rows == 0 or self.rows > 65535 or self.intermediate == 0 or self.hidden == 0 or self.hidden > std.math.maxInt(u32)) return error.InvalidShape;
        const output = try self.output.borrowRange(0, count * @sizeOf(f16));
        const bytes = try std.math.mul(usize, self.intermediate, self.hidden * @sizeOf(f16));
        for (self.weights) |weight| _ = try weight.borrowRange(0, bytes);
        const request = blas.CublasLt.DenseRequest{ .precision = .f16, .rows = self.rows, .in_dim = self.hidden, .out_dim = self.columns };
        var series = try lt.borrowDenseSeries(ctx, request, try self.invocation(0, 0));
        defer series.deinit();
        var col: usize = 0;
        while (col < self.intermediate) : (col += self.columns) {
            for (0..2) |index| try series.submit(ctx, try self.invocation(index, col));
            try activation.runStridedF16(ctx, .{ output.ptr + col * @sizeOf(f16), self.projections[0].ptr, self.projections[1].ptr }, @intCast(self.rows), @intCast(self.columns), @intCast(self.intermediate));
        }
    }
};

test "CUDA gated projection column schedules preserve complete GEMM reductions and equal panels" {
    try std.testing.expectEqual(@as(usize, 9216), panelWidth(255, 2560, 9216));
    try std.testing.expectEqual(@as(usize, 1536), panelWidth(363, 2560, 9216));
    try std.testing.expectEqual(@as(usize, 768), panelWidth(753, 2048, 6144));
    try std.testing.expectEqual(@as(usize, 512), panelWidth(2048, 2560, 9216));
    try std.testing.expectEqual(@as(usize, 1024), panelWidth(363, 5120, 17408));
    try std.testing.expectEqual(@as(usize, 17408), panelWidth(2048, 5120, 17408));
    try std.testing.expectEqual(@as(usize, 3584), panelWidth(1024, 1024, 3584));
    try std.testing.expectEqual(@as(usize, 9215), panelWidth(512, 2560, 9215));
}

const cuda = @import("cuda_compute.zig");
const ops = @import("../ops.zig");
const CT = ops.CT;

fn f32Buffer(value: CT, count: usize) !Buffer {
    const tensor = cuda.tensorFromCt(value);
    try cuda.ensureF32(tensor);
    try cuda.ensureCount(tensor, count);
    if (tensor.buffer.ptr == 0 or tensor.buffer.len < count * 4) return error.InvalidShape;
    return tensor.buffer;
}

/// Width-256 heads: RMS norm then partial M-RoPE in one kernel, reading the
/// query half of interleaved query/gate heads when `interleaved`.
pub fn headNormRopeRows(c: *cuda.CudaCompute, rows: usize, input: CT, norm: CT, heads: usize, interleaved: bool, positions: []const u32, sections: [3]u32, theta: f32, eps: f32, offset: f32) !CT {
    const stride: usize = if (interleaved) 512 else 256;
    const pairs = @as(u64, sections[0]) + sections[1] + sections[2];
    if (pairs == 0 or pairs > 128 or heads == 0 or heads > 64 or positions.len != rows * 3 or !(eps > 0) or !(theta > 0)) return error.InvalidShape;
    const x = try f32Buffer(input, rows * heads * stride);
    const w = try f32Buffer(norm, 256);
    try c.lighton.activation.init(&c.ctx);
    const ids = try cuda.uploadTempU32(c, positions);
    var out = try cuda.OwnedF32Output.alloc2(c, rows, heads * 256, rows * heads * 256);
    defer out.deinit();
    try c.lighton.activation.headRmsRope(&c.ctx, .{ out.buffer.ptr, x.ptr, w.ptr, ids.ptr }, .{ @intCast(rows), @intCast(heads), @intCast(stride), @intCast(pairs * 2), sections[1], sections[2] }, .{ theta, eps, offset });
    c.stats.launch_norm += 1;
    c.stats.launch_norm_rms += 1;
    return out.intoTensor();
}

/// `ComputeBackend.headNormMrope` for width-256 heads of a Decider context.
pub fn headNormMropeOp(ctx: *anyopaque, request: *const ops.HeadNormMropeRequest) anyerror!?CT {
    const c: *cuda.CudaCompute = @ptrCast(@alignCast(ctx));
    if (!c.decider.cuda or request.head_dim != 256 or request.rows == 0 or request.rows > std.math.maxInt(u32)) return null;
    const norm = cuda.tensorFromCt(request.norm_weight);
    if (norm.dtype != .f32 or norm.quant_type != null or norm.elem_count != 256) return null;
    if (c.debug_cuda_graph_capture_active or c.ctx.debug_graph_capture_active) return null;
    return try headNormRopeRows(c, request.rows, request.input, request.norm_weight, request.heads, request.stride == 512, request.positions, request.sections, request.theta, request.eps, request.offset);
}

/// `ComputeBackend.interleavedGateProjection` through `Residual`: the gated
/// product staged once in F16, one GEMM with the residual epilogue.
pub fn interleavedGateProjectionOp(ctx: *anyopaque, request: *const ops.InterleavedGateProjectionRequest) anyerror!?CT {
    const c: *cuda.CudaCompute = @ptrCast(@alignCast(ctx));
    if (!c.decider.cuda or request.head_dim != 256) return null;
    const cb = c.computeBackend();
    const plan = (try Residual.bind(&cb, request.residual, request.weight, request.rows, request.heads * request.head_dim, request.hidden)) orelse return null;
    return try plan.run(request.input, .{ .interleaved_sigmoid = request.gates });
}

/// Two attention layouts share the same compact operand and F32 residual
/// GEMM. A binding is local to a single request, with no retained pointers.
pub const Residual = struct {
    compute: *cuda.CudaCompute,
    weight: Buffer,
    residual: Buffer,
    rows: usize,
    width: usize,
    hidden: usize,

    pub const Gate = union(enum) {
        interleaved_sigmoid: CT,
        rms_silu: struct { z: CT, norm: Buffer, eps: f32 },
    };

    pub fn bind(cb: *const ops.ComputeBackend, input: CT, matrix: CT, rows: usize, width: usize, hidden: usize) !?Residual {
        if (!cb.isDirect(.cuda) or rows < 1024 or rows > @import("families/qwen35/decider/compute.zig").sharedRowLimit() or width == 0 or width > 16384 or width % 128 != 0 or hidden == 0 or hidden > 16384) return null;
        const self: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
        if (self.strict_f32_weights or self.cublaslt == null or !supported(&self.ctx, &self.cublaslt.?) or
            self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or self.resident_training_cache) return null;
        const w = cuda.tensorFromCt(matrix);
        if (w.dtype != .f16 or w.quant_type != null or w.strict_resident_training or cuda.tensorFromCt(input).strict_resident_training) return null;
        try cuda.ensureCount(w, width * hidden);
        if (w.buffer.ptr == 0 or w.buffer.len < width * hidden * 2) return error.InvalidShape;
        const residual = try f32Buffer(input, rows * hidden);
        try self.lighton.activation.init(&self.ctx);
        return .{ .compute = self, .weight = w.buffer, .residual = residual, .rows = rows, .width = width, .hidden = hidden };
    }

    pub fn headNormRope(self: Residual, input: CT, norm: CT, heads: usize, interleaved: bool, positions: []const u32, sections: [3]u32, theta: f32, eps: f32, offset: f32) !CT {
        return headNormRopeRows(self.compute, self.rows, input, norm, heads, interleaved, positions, sections, theta, eps, offset);
    }

    pub fn run(self: Residual, input: CT, gate: Gate) !CT {
        const c = self.compute;
        const elements = self.rows * self.width;
        const x = try f32Buffer(input, elements);
        var staged = try cuda.allocDecoderOperationScratch(c, self.rows, elements * 2);
        defer cuda.releaseDeviceBuffer(c, &staged);
        var out = try cuda.OwnedF32Output.alloc2(c, self.rows, self.hidden, self.rows * self.hidden);
        defer out.deinit();
        switch (gate) {
            .interleaved_sigmoid => |pair| {
                if (self.width % 256 != 0) return error.InvalidShape;
                const gates = try f32Buffer(pair, elements * 2);
                try c.lighton.activation.headSigmoidF16(&c.ctx, .{ staged.ptr, x.ptr, gates.ptr }, @intCast(elements / 256));
                c.stats.launch_elementwise += 1;
            },
            .rms_silu => |rms| {
                const z = try f32Buffer(rms.z, elements);
                if (rms.norm.len < 128 * 4 or rms.norm.ptr == 0 or !(rms.eps > 0)) return error.InvalidShape;
                try c.lighton.activation.headRmsSiluF16(&c.ctx, .{ staged.ptr, x.ptr, z.ptr, rms.norm.ptr }, @intCast(elements / 128), rms.eps);
                c.stats.launch_norm += 1;
                c.stats.launch_norm_rms += 1;
            },
        }
        try c.cublaslt.?.matmulF16WeightResidualF32Out(&c.ctx, out.buffer, staged, self.weight, self.residual, cuda.cublasLtWorkspace(c), self.rows, self.width, self.hidden);
        c.stats.f16_cublaslt_activation_staging_calls += 1;
        c.stats.f16_cublaslt_linear_calls += 1;
        return out.intoTensor();
    }
};
