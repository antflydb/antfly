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
const Context = @import("context.zig").CudaContext;
const driver = @import("driver.zig");
const Buffer = @import("buffer.zig").DeviceBuffer;
const Blas = @import("libraries.zig").Cublas;
const embedded = @import("embedded_module.zig");
const programs = @import("../../tile/cuda_standalone.zig");
pub const dense_bf16 = @import("dense_bf16_matvec.zig");
const Op = @import("hybrid_decode_ops.zig").Op;

pub const workspace_bytes = 32 << 20;

pub const Device = struct {
    allocator: std.mem.Allocator,
    ctx: Context,
    blas: Blas,
    modules: [4]driver.CUmodule = @splat(null),
    functions: std.EnumArray(Op, driver.CUfunction) = undefined,
    dense_staging: u64 = 0,
    packed_dense: dense_bf16.Module = .{},
    allocations: std.AutoHashMapUnmanaged(u64, Buffer) = .empty,
    memset: *const fn (u64, u8, usize, driver.CUstream) callconv(.c) driver.CUresult,

    pub fn init(d: *Device, a: std.mem.Allocator) !void {
        return d.initWithNvfp4(a, false);
    }

    pub fn initWithNvfp4(d: *Device, a: std.mem.Allocator, nvfp4: bool) !void {
        d.* = .{ .allocator = a, .ctx = try Context.initDefault(), .blas = undefined, .memset = undefined };
        errdefer d.ctx.deinit();
        if (d.ctx.info.compute_major != 12 or d.ctx.info.compute_minor != 1) return error.UnsupportedCudaCapability;
        d.memset = d.ctx.driver.lib.lookup(@FieldType(Device, "memset"), "cuMemsetD8Async") orelse return error.CudaSymbolMissing;
        d.blas = try Blas.init(d.ctx.stream);
        errdefer d.blas.deinit();
        if (!d.blas.supportsBf16Linears() or !d.blas.supportsWorkspace()) return error.UnsupportedCublasWorkspace;
        errdefer d.releaseResources();
        const images = [_][]const u8{
            @embedFile("hybrid_decode_sm121a.cubin"),
            embedded.profile(programs.stream_gates).image,
            embedded.profile(programs.paged_causal_prefill).image,
            embedded.profile(programs.routed_block_scaled_matvec).image,
        };
        inline for (images, 0..) |image, i| {
            if (i != 3 or nvfp4) try d.ctx.driver.check(d.ctx.driver.fns.cuModuleLoadDataEx(&d.modules[i], image.ptr, 0, null, null));
        }
        if (nvfp4) try d.packed_dense.program.initCurrent(&d.ctx.driver);
        inline for (std.enums.values(Op)) |op| {
            if (op == .packed_bf16_f32_rows_2048 or op == .unpack_bf16_exponent_tiles or op == .shared_expert_f32 or op == .indexed_bf16_matvec_f32) {
                d.functions.set(op, d.packed_dense.program.function(@field(dense_bf16.Module.Entry, @tagName(op))));
                continue;
            }
            const module = switch (op) {
                .mean, .add => 1,
                .tiled_attention => 2,
                .pack_uniform_e2m1, .routed_nvfp4_pair, .pack_calibrated_e2m1, .pack_nvfp4_tiles, .routed_nvfp4, .group_rows8_count, .group_rows8_scatter, .nvfp4_routes8, .group_rows64_count, .group_rows64_scatter, .nvfp4_routes64_cols32 => 3,
                else => 0,
            };
            const symbol = switch (op) {
                .mean => programs.stream_gates_entries.mean,
                .add => programs.stream_gates_entries.add_strided,
                .tiled_attention => programs.paged_causal_prefill.entry,
                .pack_calibrated_e2m1 => programs.routed_block_scaled_matvec_entries.quantize_nvfp4_calibrated,
                .pack_nvfp4_tiles => programs.routed_block_scaled_matvec_entries.pack,
                .pack_uniform_e2m1, .routed_nvfp4_pair, .group_rows8_count, .group_rows8_scatter, .nvfp4_routes8, .group_rows64_count, .group_rows64_scatter, .nvfp4_routes64_cols32 => @field(programs.routed_block_scaled_matvec_entries, @tagName(op)),
                .routed_nvfp4 => programs.routed_block_scaled_matvec_entries.nvfp4,
                else => @tagName(op),
            };
            if (module != 3 or nvfp4) try d.ctx.driver.check(d.ctx.driver.fns.cuModuleGetFunction(d.functions.getPtr(op), d.modules[module], symbol));
        }
        const attr = d.ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaSymbolMissing;
        try d.ctx.driver.check(attr(d.functions.get(.tiled_attention), 8, programs.paged_causal_prefill.shared));
        try d.blas.bindWorkspace(d.ctx.stream, @ptrFromInt(try d.allocateWithPurpose(workspace_bytes, .command_workspace)), workspace_bytes);
    }

    fn releaseResources(d: *Device) void {
        d.packed_dense.deinit(&d.ctx);
        var buffers = d.allocations.valueIterator();
        while (buffers.next()) |buf| buf.free(&d.ctx);
        d.allocations.deinit(d.allocator);
        for (d.modules) |module| if (module != null) {
            _ = d.ctx.driver.fns.cuModuleUnload(module);
        };
    }
    pub fn deinit(d: *Device) void {
        d.ctx.makeCurrent() catch {};
        d.sync() catch {};
        d.blas.deinit();
        d.releaseResources();
        d.ctx.deinit();
    }
    pub fn allocate(d: *Device, bytes: usize) !u64 {
        return d.allocateWithPurpose(bytes, .model_cache);
    }
    pub fn allocateWithPurpose(d: *Device, bytes: usize, purpose: Buffer.Purpose) !u64 {
        try d.allocations.ensureUnusedCapacity(d.allocator, 1);
        const buf = try Buffer.allocWithPurpose(&d.ctx, bytes, purpose);
        d.allocations.putAssumeCapacityNoClobber(buf.ptr, buf);
        return buf.ptr;
    }
    pub fn tryPackQ8Dot(d: *Device, raw: u64, k: u32, n: u32) !?dense_bf16.Packed {
        var matrix = try d.packed_dense.tryPackQ8Dot(&d.ctx, d.allocations.get(raw).?, k, n);
        if (matrix.storage.ptr == 0) return null;
        errdefer matrix.deinit(&d.ctx);
        try d.allocations.put(d.allocator, matrix.storage.ptr, matrix.storage);
        d.free(raw);
        // The allocation ledger, not the descriptor, owns the packed bytes.
        matrix.storage.borrowed = true;
        return matrix;
    }

    pub fn tryPackBf16Weights(d: *Device, raw: u64, k: u32, n: u32) !?dense_bf16.PackedPointers {
        var matrix = try d.packed_dense.tryPack(&d.ctx, d.allocations.get(raw).?, k, n, .f32);
        if (matrix.storage.ptr == 0) return null;
        errdefer matrix.deinit(&d.ctx);
        try d.allocations.put(d.allocator, matrix.storage.ptr, matrix.storage);
        d.free(raw);
        return matrix.pointers(0);
    }
    pub fn free(d: *Device, ptr: u64) void {
        var buf = d.allocations.fetchRemove(ptr).?.value;
        buf.free(&d.ctx);
    }
    pub fn freeChecked(d: *Device, ptr: u64) !void {
        const buf = d.allocations.getPtr(ptr).?;
        _ = try buf.freeChecked(&d.ctx);
        _ = d.allocations.remove(ptr);
    }
    pub fn upload(d: *Device, ptr: u64, data: []const u8) !void {
        const dst: Buffer = .{ .ptr = ptr, .len = data.len };
        try dst.copyFromHost(&d.ctx, data);
        try d.sync();
    }
    pub fn sync(d: *Device) !void {
        try d.ctx.synchronize();
    }
    pub fn drainOrRestart(d: *Device) void {
        d.sync() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    }
    pub fn beginCapture(d: *Device) !void {
        try d.ctx.beginStreamCapture(1);
    }
    pub fn abortCapture(d: *Device) void {
        const graph = d.ctx.endStreamCapture() catch return;
        d.ctx.destroyGraph(graph);
    }
    pub fn endCapture(d: *Device) !driver.CUgraphExec {
        const graph = try d.ctx.endStreamCapture();
        defer d.ctx.destroyGraph(graph);
        return d.ctx.instantiateGraph(graph);
    }
    pub fn call(d: *Device, op: Op, x: u32, y: u32, z: u32, threads: u32, sm: u32, args: []const u64, shape: []const u32) !void {
        var params: [20]?*anyopaque = undefined;
        for (args, 0..) |*v, i| params[i] = @ptrCast(@constCast(v));
        if (shape.len != 0) params[args.len] = @ptrCast(@constCast(shape.ptr));
        try d.ctx.driver.check(d.ctx.driver.fns.cuLaunchKernel(d.functions.get(op), x, y, z, threads, 1, 1, sm, d.ctx.stream, &params, null));
    }
    pub fn run(d: *Device, op: Op, x: u32, y: u32, threads: u32, args: []const u64) !void {
        try d.call(op, x, y, 1, threads, 0, args, &.{});
    }
    pub fn project(d: *Device, n: u32, rows: u32, k: u32, w: u64, input: u64, out: u64, kind: c_int) !void {
        const one: f32 = 1;
        const zero: f32 = 0;
        if (d.blas.library.fns.gemmEx.?(d.blas.handle, 1, 0, @intCast(n), @intCast(rows), @intCast(k), &one, @ptrFromInt(w), kind, @intCast(k), @ptrFromInt(input), kind, @intCast(k), &zero, @ptrFromInt(out), 0, @intCast(n), 68, -1) != 0) return error.CublasFailure;
    }
    /// Debug only: wait for the stream and read `out.len` floats at `ptr`.
    pub fn debugRead(d: *Device, ptr: u64, out: []f32) !void {
        try d.sync();
        const src: Buffer = .{ .ptr = ptr, .len = out.len * @sizeOf(f32) };
        try src.copyToHost(&d.ctx, std.mem.sliceAsBytes(out));
    }
    pub fn clear(d: *Device, ptr: u64, bytes: usize) !void {
        try d.ctx.driver.check(d.memset(ptr, 0, bytes, d.ctx.stream));
    }
    pub fn readToken(d: *Device, ptr: u64, result: *i32) !void {
        const src: Buffer = .{ .ptr = ptr, .len = @sizeOf(i32) };
        try src.copyIndexMetadataToHost(&d.ctx, std.mem.asBytes(result));
    }
    pub fn awaitToken(d: *Device, ptr: u64) !i32 {
        var result: i32 = undefined;
        errdefer d.drainOrRestart();
        try d.readToken(ptr, &result);
        try d.sync();
        return result;
    }
    pub fn token(d: *Device, graph: driver.CUgraphExec, ptr: u64) !i32 {
        try d.ctx.launchGraph(graph);
        return d.awaitToken(ptr);
    }
};
