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

//! Named projections shared by native live adapter plans.
const std = @import("std");
const A = std.mem.Allocator;
const native = @import("../ops/cuda/training_tape.zig");
const st = @import("../models/safetensors.zig");
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const slots = @import("cuda_adam_slots.zig");
const Window = @import("cuda_gradient_window.zig").Window(1);
const Norm = @import("../ops/cuda/training_math.zig");
const Projection = @import("ml").graph.training.adapters.Projection;
const writer = @import("safetensors_checkpoint.zig");
pub const Bank = struct {
    a: A,
    reader: *st.ShardedReader,
    engine: *native.Engine,
    sequential: std.AutoHashMapUnmanaged(*st.MMapReader, void) = .empty,
    matrices: std.StringHashMapUnmanaged(native.Matrix) = .empty,
    params: std.StringHashMapUnmanaged(native.Factors) = .empty,
    values: []f32,
    parameter: slots.Parameter = .{},
    optimizer: slots.Update,
    window: Window = .{},
    reduction: Norm.Module,
    norms: []f32,
    gradients: []Buffer,
    tensors: []writer.NamedTensor,
    pub fn init(a: A, reader: *st.ShardedReader, engine: *native.Engine, list: []const Projection, rank: usize, seed: u64) !Bank {
        var count: usize = 0;
        for (list) |p| count += (@as(usize, p.inputs) + p.outputs) * rank;
        var bank = Bank{ .a = a, .reader = reader, .engine = engine, .values = try a.alloc(f32, count), .tensors = try a.alloc(writer.NamedTensor, list.len * 2), .norms = try a.alloc(f32, list.len * 2), .gradients = try a.alloc(Buffer, list.len * 2), .optimizer = try slots.Update.init(a), .reduction = try Norm.Module.init(engine.ctx) };
        errdefer bank.deinit();
        @memset(bank.values, 0);
        @memset(bank.norms, 0);
        var rng = std.Random.DefaultPrng.init(seed);
        var start: usize = 0;
        for (list, 0..) |p, i| {
            inline for (.{ "A", "B" }, 0..) |letter, j| {
                const shape = try a.alloc(usize, 2);
                shape[0] = if (j == 0) rank else p.outputs;
                shape[1] = if (j == 0) p.inputs else rank;
                const size = shape[0] * shape[1];
                const data = bank.values[start..][0..size];
                if (j == 0) {
                    const scale = 1 / @sqrt(@as(f32, @floatFromInt(p.inputs)));
                    for (data) |*x| x.* = (2 * rng.random().float(f32) - 1) * scale;
                }
                bank.tensors[2 * i + j] = .{ .name = try std.fmt.allocPrint(a, "base_model.model.{s}.lora_" ++ letter ++ ".weight", .{p.module}), .data = data, .shape = shape };
                start += size;
            }
        }
        bank.parameter = try slots.Parameter.init(engine.a, engine.ctx, count, bank.values);
        bank.window = try Window.init(a, engine.ctx, .{bank.parameter.gradient}, false, true);
        var offset: usize = 0;
        for (list, 0..) |p, i| {
            var pair: [2]Buffer = undefined;
            for (0..2) |j| {
                const n = bank.tensors[2 * i + j].data.len * 4;
                pair[j] = try bank.parameter.values.borrowRange(offset, n);
                bank.gradients[2 * i + j] = try bank.parameter.gradient.borrowRange(offset, n);
                offset += n;
            }
            try bank.params.put(a, p.module, .{ .values = .{ .a = pair[0], .b = pair[1] }, .gradients = .{ .a = bank.gradients[2 * i], .b = bank.gradients[2 * i + 1] }, .rank = @intCast(rank) });
        }
        return bank;
    }
    pub fn deinit(b: *Bank) void {
        const ctx = b.engine.ctx;
        ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        b.window.deinit(ctx);
        b.optimizer.deinit(ctx);
        b.parameter.deinit(ctx);
        b.reduction.deinit(ctx);
    }
    pub fn raw(b: *Bank, name: []const u8, size: usize) ![]const u8 {
        const found = try b.reader.findTensorMeta(name);
        const bytes = try found.reader.rawTensorBytes(name);
        if (bytes.len != size) return error.InvalidTensorShape;
        return bytes;
    }
    pub fn floats(b: *Bank, a: A, name: []const u8, n: usize) ![]f32 {
        const data = try b.raw(name, 2 * n);
        const v = try a.alloc(f32, n);
        for (v, 0..) |*p, i| p.* = native.widen(std.mem.readInt(u16, data[i * 2 ..][0..2], .little));
        return v;
    }
    pub fn matrix(b: *Bank, a: A, name: []const u8, k: usize, n: usize, quantized: bool) !native.Matrix {
        if (b.matrices.get(name)) |mat| {
            if (mat.k != k or mat.n != n or (mat.scales.len > 0) != quantized) return error.InvalidTensorShape;
            return mat;
        }
        const weight = try std.mem.concat(a, u8, &.{ name, ".weight" });
        const found = try b.reader.findTensorMeta(weight);
        if (!(try b.sequential.getOrPut(b.a, found.reader)).found_existing) {
            if (found.reader.mmap_region) |mapping| @import("../util/c_file.zig").MmapRegion.adviseBytesSequential(mapping.data);
        }
        const dims = found.meta.shape;
        if (dims.len < 2 or dims[0] != n or (if (quantized) found.meta.dtype != .u8 else found.meta.dtype != .bf16)) return error.InvalidTensorShape;
        var cols: usize = 1;
        for (dims[1..]) |dim| cols = try std.math.mul(usize, cols, std.math.cast(usize, dim) orelse return error.InvalidShape);
        if (cols != (if (quantized) k / 2 else k)) return error.InvalidTensorShape;
        var mat = native.Matrix{ .k = k, .n = n, .w = try b.engine.store(try b.raw(weight, if (quantized) k * n / 2 else k * n * 2)) };
        if (quantized) {
            mat.scales = try b.engine.store(try b.raw(try std.mem.concat(a, u8, &.{ weight, "_scale" }), k * n / 16));
            mat.factor = try b.engine.store(try b.raw(try std.mem.concat(a, u8, &.{ weight, "_scale_2" }), 4));
        }
        try b.matrices.put(b.a, try b.a.dupe(u8, name), mat);
        return mat;
    }
    pub fn zero(b: *Bank) !void {
        try b.engine.math.zeroF32(b.engine.ctx, b.parameter.gradient, @intCast(b.values.len));
    }

    // Retain the individual norm scalars for coverage reporting. This readback
    // is independent of rank. Gradients and moments stay device-resident.
    pub fn norm(b: *Bank) !f64 {
        const e = b.engine;
        const bytes = b.norms.len * 4;
        const offset = std.mem.alignForward(usize, bytes, 256);
        if (offset >= e.workspace.len) return error.InvalidShape;
        const results = try e.workspace.borrowRange(0, bytes);
        const partial = try e.workspace.borrowRange(offset, e.workspace.len - offset);
        for (b.gradients, 0..) |g, i| {
            const n = g.len / 4;
            try b.reduction.launchNorm(e.ctx, .chunks, partial, g, n);
            try b.reduction.launchNorm(e.ctx, .finish, try results.borrowRange(i * 4, 4), partial, (n - 1) / 65536 + 1);
        }
        try results.copyToHost(e.ctx, std.mem.sliceAsBytes(b.norms));
        try e.ctx.synchronize();
        var ss: f64 = 0;
        for (b.norms) |v| ss += @as(f64, v) * v;
        return @sqrt(ss);
    }
    pub fn update(b: *Bank, step: usize, lr: f32, clip: f32) !void {
        try b.optimizer.run(b.engine.ctx, 1, .{b.parameter}, @intCast(step), lr, &b.window, clip);
    }
    pub fn active(b: *Bank, comptime factor: enum { a, b }) usize {
        var n: usize = 0;
        for (0..b.norms.len / 2) |i| if (b.norms[2 * i + @intFromBool(factor == .b)] > 0) {
            n += 1;
        };
        return n;
    }
    pub fn download(b: *Bank) !void {
        try b.parameter.values.copyToHost(b.engine.ctx, std.mem.sliceAsBytes(b.values));
        try b.engine.ctx.synchronize();
        for (b.values) |v| if (!std.math.isFinite(v)) return error.InvalidUpdate;
    }
    pub fn checkpoint(b: *Bank, io: std.Io, path: []const u8, steps: u32, identity: [32]u8, restore: bool) !u32 {
        const state = @import("cuda_lora_state.zig");
        const p = b.parameter;
        const views = [_]Buffer{ p.values, p.first_moment, p.second_moment };
        if (restore) return state.restore(b.engine.a, io, path, b.engine.ctx, views, steps, identity);
        try state.save(b.engine.a, io, path, b.engine.ctx, views, steps, identity);
        return steps;
    }
    pub fn read(b: *Bank, io: std.Io, dir: []const u8, check: bool) !void {
        const api = @import("../architectures/inkling2_adapter_metal.zig");
        var folder = try std.Io.Dir.cwd().openDir(io, dir, .{});
        defer folder.close(io);
        const file = try folder.realPathFileAlloc(io, "adapter_model.safetensors", b.a);
        var reader = try st.MMapReader.openFileAbsolute(b.engine.a, file);
        defer reader.deinit();
        try st.validateReader(b.engine.a, &reader);
        if (reader.header.tensors.count() != b.tensors.len) return error.InvalidAdapterConfig;
        var off: usize = 0;
        for (b.tensors) |tensor| {
            const src = try api.factor(&reader, tensor.name, .{ tensor.shape[0], tensor.shape[1] });
            const dest = std.mem.sliceAsBytes(b.values[off..][0..tensor.data.len]);
            if (check) {
                if (!std.mem.eql(u8, dest, src)) return error.AdapterReloadMismatch;
            } else @memcpy(dest, src);
            off += tensor.data.len;
        }
        if (!check) {
            try b.parameter.values.copyFromHost(b.engine.ctx, std.mem.sliceAsBytes(b.values));
            try b.engine.ctx.synchronize();
        }
    }
};
