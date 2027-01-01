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

//! Merge BF16 projection rows with alpha/r * B @ A using bounded CUDA storage.
const std = @import("std");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const Math = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;

pub const Runtime = struct {
    ctx: Context,
    blas: Blas,
    math: Math = .{},
    workspace: Buffer,

    pub fn init(self: *Runtime) !void {
        self.ctx = try Context.initDefault();
        errdefer self.ctx.deinit();
        self.blas = try Blas.open(&self.ctx);
        errdefer self.blas.deinit();
        self.math = .{};
        self.workspace = try Buffer.alloc(&self.ctx, 8 << 20);
    }
    pub fn deinit(self: *Runtime) void {
        self.workspace.free(&self.ctx);
        self.math.deinit(&self.ctx);
        self.blas.deinit();
        self.ctx.deinit();
    }
};

pub const Projection = struct {
    rt: *Runtime,
    factor_a: Buffer = .{},
    factor_b: Buffer = .{},
    rounded: Buffer = .{},
    base: Buffer = .{},
    delta: Buffer = .{},

    pub fn init(rt: *Runtime, af: []const u8, rank: usize, width: usize, chunk: usize) !Projection {
        var p: Projection = .{ .rt = rt };
        errdefer p.deinit();
        p.factor_a = try Buffer.alloc(&rt.ctx, af.len);
        p.factor_b = try Buffer.alloc(&rt.ctx, chunk * rank * 4);
        p.rounded = try Buffer.alloc(&rt.ctx, chunk * width * 2);
        p.base = try Buffer.alloc(&rt.ctx, chunk * width * 4);
        p.delta = try Buffer.alloc(&rt.ctx, p.base.len);
        try p.factor_a.copyFromHost(&rt.ctx, af);
        return p;
    }

    pub fn deinit(self: *Projection) void {
        self.rt.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        for ([_]*Buffer{ &self.factor_a, &self.factor_b, &self.rounded, &self.base, &self.delta }) |buf| buf.free(&self.rt.ctx);
    }

    pub fn merge(self: *Projection, out: []u8, weights: []const u8, bf: []const u8, rows: usize, width: usize, rank: usize, scale: f32) !void {
        const ctx = &self.rt.ctx;
        const count: u32 = @intCast(rows * width);
        try self.rounded.copyFromHost(ctx, weights);
        try self.factor_b.copyFromHost(ctx, bf);
        try self.rt.math.convertBf16(ctx, self.base, self.rounded, count);
        try self.rt.blas.matmulAttentionStridedTyped(ctx, self.delta, self.factor_b, self.factor_a, self.rt.workspace, rows, width, rank, rank, width, width, 1, 0, 0, 0, false, false, true, scale, .f32);
        try self.rt.math.accumulateF32(ctx, self.base, self.delta, count);
        try self.rt.math.convertF32(ctx, self.rounded, self.base, count);
        try self.rounded.copyToHost(ctx, out);
        try ctx.synchronize();
    }
};
