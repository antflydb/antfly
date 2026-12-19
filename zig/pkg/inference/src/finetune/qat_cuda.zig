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

//! Resident frozen operands for native BF16 LoRA training. Refresh once per
//! optimizer boundary, reuse across accumulation, replay and shared layers.
//! Never cache factor pointers across an optimizer commit or state restore.
const std = @import("std");
const cuda = @import("../ops/cuda/buffer.zig");
const Buffer = cuda.DeviceBuffer;
const Context = @import("../ops/cuda/context.zig").CudaContext;
const kernel = @import("../ops/cuda/merged_lora_q8.zig");
const codec = @import("qat_codec.zig");
const Overlay = codec.Overlay;
pub const Matrix = kernel.Matrix;
const chunk_blocks = 65536;
pub const chunk_bytes = chunk_blocks * 34;
pub const Resident = struct {
    ctx: *Context,
    program: kernel.Program = .{},
    weights: []Buffer,
    status: Buffer = .{},

    pub fn init(a: std.mem.Allocator, ctx: *Context, matrices: []const Matrix) !Resident {
        if (matrices.len == 0) return error.InvalidQatShape;
        var self = Resident{ .ctx = ctx, .weights = try a.alloc(Buffer, matrices.len) };
        @memset(self.weights, .{});
        errdefer self.deinit(a);
        try self.program.init(ctx);
        self.status = try Buffer.alloc(ctx, 4);
        for (matrices, self.weights) |matrix, *weight| weight.* = try Buffer.alloc(ctx, @as(usize, try matrix.elements()) * 2);
        return self;
    }

    pub fn deinit(self: *Resident, a: std.mem.Allocator) void {
        self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        for (self.weights) |*weight| weight.free(self.ctx);
        a.free(self.weights);
        self.status.free(self.ctx);
        self.program.deinit(self.ctx);
    }

    fn check(self: *Resident) !void {
        var status: u32 = undefined;
        try self.status.copyToHost(self.ctx, std.mem.asBytes(&status));
        try self.ctx.synchronize();
        if (status != 0) return error.NonFiniteQatWeight;
    }

    pub fn refresh(self: *Resident, matrices: []const Matrix) !void {
        if (matrices.len != self.weights.len) return error.InvalidQatShape;
        try self.status.copyFromHost(self.ctx, &.{ 0, 0, 0, 0 });
        for (matrices, self.weights) |m, w| try m.merge(self.ctx, &self.program, w, self.status, null, 0, try m.blocks());
        try self.check();
    }

    /// Use the same kernel as training, streaming even vocabulary-sized
    /// matrices in bounded chunks. Only publish the complete projection set.
    pub fn save(self: *Resident, a: std.mem.Allocator, io: std.Io, path: []const u8, matrices: []const Matrix, names: []const []const u8) !void {
        if (matrices.len != names.len or matrices.len != self.weights.len) return error.InvalidQatShape;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const specs = try tmp.alloc(Overlay.Matrix, names.len);
        for (specs, names, matrices) |*spec, name, m| spec.* = .{ .name = name, .format = m.format, .cols = m.cols, .rows = m.rows };
        var dir = try std.Io.Dir.cwd().openDir(io, path, .{});
        defer dir.close(io);
        try dir.createDir(io, ".qat-stage", .default_dir);
        defer dir.deleteTree(io, ".qat-stage") catch {};
        var stage = try dir.openDir(io, ".qat-stage", .{});
        defer stage.close(io);
        const overlay = try Overlay.create(tmp, io, stage, specs);
        defer overlay.file.close(io);
        if (overlay.offsets.count() != specs.len) return error.DuplicateQatWeight;
        var device = try Buffer.alloc(self.ctx, chunk_bytes);
        defer device.free(self.ctx);
        const host = try tmp.alloc(u8, chunk_bytes);
        try self.status.copyFromHost(self.ctx, &.{ 0, 0, 0, 0 });
        for (matrices, self.weights, names) |m, w, name| {
            const blocks = try m.blocks();
            var start: u32 = 0;
            while (start < blocks) {
                const count: u32 = @min(blocks - start, chunk_bytes / m.format.size());
                try m.merge(self.ctx, &self.program, w, self.status, device, start, count);
                const bytes = host[0 .. @as(usize, count) * m.format.size()];
                try device.copyToHost(self.ctx, bytes);
                try self.ctx.synchronize();
                try overlay.file.writePositionalAll(io, bytes, overlay.offsets.get(name).? + @as(u64, start) * m.format.size());
                start += count;
            }
        }
        try self.check();
        try overlay.file.sync(io);
        try stage.rename("qat", dir, "qat", io);
    }
};
