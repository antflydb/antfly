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

//! Explicit CUDA 12.8 activation arithmetic for resident training. The small
//! checked-in PTX module needs only the existing CUDA driver at runtime.
const std = @import("std");
const driver = @import("driver.zig");
const Context = @import("context.zig").CudaContext;
const Buffer = @import("buffer.zig").DeviceBuffer;
const Scan = @import("ml").graph.node.PrefixScanAttrs;
const SpanFeatures = @import("ml").graph.node.FrozenSpanFeaturesAttrs;
const reduction = @import("reduction_plan.zig");
// This image is part of GLiNER2.5 training checkpoint identity: its digest
// enters the run fingerprint that optimizer-state restore checks. It keeps
// its original termite_ entry points so checkpoints resume across upgrades;
// regenerating or renaming it would make every saved checkpoint unresumable.
const ptx = @embedFile("artifacts/gliner25_training_math.ptx");

pub fn artifactHash() [32]u8 {
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(ptx, &hash, .{});
    return hash;
}

const Program = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = ptx;
}, .{
    .gelu = "termite_gliner25_gelu_f32_cuda128",
    .silu = "termite_gliner25_silu_f32_cuda128",
    .norm_chunks = "termite_gliner25_norm_chunks_v1",
    .norm_finish = "termite_gliner25_norm_finish_v1",
    .norm_total = "termite_gliner25_norm_total_v1",
    .consistency_prepare = "termite_gliner25_consistency_prepare_v1",
    .consistency_boundary = "termite_gliner25_consistency_boundary_v1",
    .consistency_pair = "termite_gliner25_consistency_pair_v1",
    .adamw = "termite_gliner25_adamw_pytorch_v1",
    .log_softmax_warp = "termite_gliner25_log_softmax_warp_f32",
    .log_softmax_block = "termite_gliner25_log_softmax_block_f32",
    .record_prepare = "termite_gliner25_record_target_exp_v1",
    .record_vjp = "termite_gliner25_record_logp_vjp_v1",
    .record_mask = "termite_gliner25_record_mask_vjp_v1",
    .sigmoid = "termite_gliner25_sigmoid_f32_cuda128",
    .scan_outer = "termite_gliner25_scan_outer_v1",
    .scan_inner = "termite_gliner25_scan_inner_v1",
    .scan_vector = "termite_gliner25_scan_vector_v1",
    .scan_vector_sums = "termite_gliner25_scan_vector_sums_v1",
    .reduce_part = "termite_gliner25_reduce_part_v1",
    .reduce_finish = "termite_gliner25_reduce_finish_v1",
    .span_features = "termite_gliner25_frozen_span_features_v1",
    .scatter = "termite_gliner25_scatter_gather_v1",
    .embedding_scatter = "termite_gliner25_scatter_embedding_v1",
    .elementwise_vjp = "termite_gliner25_elementwise_vjp_v1",
    .listwise_prepare = "termite_gliner25_listwise_prepare_v1",
    .listwise_vjp = "termite_gliner25_listwise_vjp_v1",
});

const RowReduction = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @embedFile("artifacts/reduce_contiguous_rows_f32.ptx");
}, .{ .part = "antfly_reduce_contiguous_rows_vec4_descending_f32" });

pub const Module = struct {
    program: Program,
    descending_rows: RowReduction = .{},
    shared_memory_per_block: u32,
    multiprocessors: u32,
    max_threads_per_multiprocessor: u32,

    pub fn init(ctx: *Context) !Module {
        try ctx.makeCurrent();
        if (try ctx.streamCaptureActive()) return error.ResidentTrainingExternalFrame;
        var program: Program = .{};
        try program.initCurrent(&ctx.driver);
        errdefer program.deinitCurrent(&ctx.driver) catch {};
        const get_attribute = ctx.driver.fns.cuDeviceGetAttribute orelse return error.CudaSymbolMissing;
        var multiprocessors: c_int = 0;
        try ctx.driver.check(get_attribute(&multiprocessors, 16, ctx.device)); // MULTIPROCESSOR_COUNT
        if (multiprocessors <= 0 or multiprocessors > 1024) return error.CudaKernelUnavailable;
        var max_threads: c_int = 0;
        try ctx.driver.check(get_attribute(&max_threads, 39, ctx.device)); // MAX_THREADS_PER_MULTIPROCESSOR
        if (max_threads < 512 or max_threads > 4096) return error.CudaKernelUnavailable;
        var shared_memory: c_int = 0;
        try ctx.driver.check(get_attribute(&shared_memory, 8, ctx.device));
        if (shared_memory < 4096) return error.CudaKernelUnavailable;
        return .{ .program = program, .shared_memory_per_block = @intCast(shared_memory), .multiprocessors = @intCast(multiprocessors), .max_threads_per_multiprocessor = @intCast(max_threads) };
    }

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.descending_rows.deinit(ctx);
        self.program.deinit(ctx);
    }

    pub fn reductionDevice(self: *const Module) reduction.Device {
        return .{ .multiprocessors = self.multiprocessors, .max_threads_per_multiprocessor = self.max_threads_per_multiprocessor };
    }

    pub fn launchReduction(self: *Module, ctx: *Context, plan: reduction.Plan, output: Buffer, input: Buffer, scratch: Buffer) !void {
        var config = plan.config;
        const input_bytes = try std.math.mul(usize, try std.math.mul(usize, config.inputs, config.outputs), 4);
        const output_bytes = try std.math.mul(usize, config.outputs, 4);
        // Vector plans group loads by the input's 16-byte alignment, as the
        // reference kernel does. Scalar plans need only float alignment.
        const input_alignment: usize = if (config.vector_input != 0) 16 else @alignOf(f32);
        if (input.ptr == 0 or input.ptr % input_alignment != 0 or input.len < input_bytes or output.ptr == 0 or output.len < output_bytes or
            scratch.len < plan.scratch_bytes or (plan.scratch_bytes != 0 and scratch.ptr == 0)) return error.InvalidCudaState;
        var out = output.ptr;
        var in = input.ptr;
        var staging = scratch.ptr;
        var params = [_]?*anyopaque{ @ptrCast(&out), @ptrCast(&in), @ptrCast(&staging), @ptrCast(&config) };
        try ctx.makeCurrent();
        const part = (if (plan.row_warp_order == .descending) blk: {
            try self.descending_rows.initCurrent(&ctx.driver);
            break :blk self.descending_rows.function(.part);
        } else self.program.function(.reduce_part)) orelse return error.CudaKernelUnavailable;
        try ctx.launchKernel(part, plan.grid, config.ctas, 1, plan.block[0], plan.block[1], 1, 0, ctx.stream, &params, null);
        ctx.noteKernelLaunch();
        if (config.ctas > 1) {
            var finish = [_]?*anyopaque{ @ptrCast(&out), @ptrCast(&staging), @ptrCast(&config) };
            try launch(ctx, self.program.function(.reduce_finish), plan.grid, plan.block, &finish);
        }
    }

    pub fn launchGelu(self: *const Module, ctx: *Context, output: Buffer, input: Buffer, upstream: Buffer, count: usize, backward: bool) !void {
        return launchActivation(self.program.function(.gelu), ctx, output, input, upstream, count, backward);
    }

    pub fn launchSpanFeatures(self: *const Module, ctx: *Context, attrs: SpanFeatures, output: Buffer, lengths: Buffer, counts: Buffer) !void {
        var rows = try attrs.rows();
        var capacity = attrs.capacity;
        const row_bytes = try std.math.mul(usize, rows, 4);
        if (output.ptr == 0 or output.len < try std.math.mul(usize, row_bytes, 3) or
            lengths.ptr == 0 or lengths.len < row_bytes or
            counts.ptr == 0 or counts.len < try std.math.mul(usize, attrs.batch, 4)) return error.InvalidCudaState;
        var out = output.ptr;
        var lens = lengths.ptr;
        var ns = counts.ptr;
        var params = [_]?*anyopaque{ @ptrCast(&out), @ptrCast(&lens), @ptrCast(&ns), @ptrCast(&rows), @ptrCast(&capacity) };
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.span_features), (rows + 255) / 256, .{ 256, 1 }, &params);
    }

    /// Backward consumes the saved forward output, not the original logits.
    pub fn launchSigmoid(self: *const Module, ctx: *Context, output: Buffer, input: Buffer, upstream: Buffer, count: usize, backward: bool) !void {
        return launchActivation(self.program.function(.sigmoid), ctx, output, input, upstream, count, backward);
    }

    pub fn launchSilu(self: *const Module, ctx: *Context, output: Buffer, input: Buffer, upstream: Buffer, count: usize, backward: bool) !void {
        return launchActivation(self.program.function(.silu), ctx, output, input, upstream, count, backward);
    }

    pub fn launchAdamW(self: *const Module, ctx: *Context, buffers: [4]Buffer, count: usize, step: u32, rate: f64, config: @import("ml").graph.optimizers.AdamWConfig64) !void {
        if (count == 0 or count > std.math.maxInt(u32) or step == 0 or step > 16777216) return error.InvalidCudaState;
        const bytes = try std.math.mul(usize, count, 4);
        for (buffers) |buffer| if (buffer.ptr == 0 or buffer.len < bytes) return error.InvalidCudaState;
        if (!std.math.isFinite(rate) or rate < 0 or !std.math.isFinite(config.beta1) or config.beta1 < 0 or config.beta1 >= 1 or !std.math.isFinite(config.beta2) or config.beta2 < 0 or config.beta2 >= 1 or !std.math.isFinite(config.eps) or config.eps <= 0 or !std.math.isFinite(config.weight_decay) or config.weight_decay < 0) return error.InvalidOptimizerState;
        var pointers = [_]driver.CUdeviceptr{ buffers[0].ptr, buffers[1].ptr, buffers[2].ptr, buffers[3].ptr };
        var n: u32 = @intCast(count);
        var adam_step = step;
        var scalars = [_]f64{ rate, config.beta1, config.beta2, config.eps, config.weight_decay };
        var params: [11]?*anyopaque = undefined;
        for (&pointers, 0..) |*value, i| params[i] = @ptrCast(value);
        params[4] = @ptrCast(&n);
        for (&scalars, 0..) |*value, i| params[5 + i] = @ptrCast(value);
        params[10] = @ptrCast(&adam_step);
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.adamw), @intCast((@as(u64, n) + 255) / 256), .{ 256, 1 }, &params);
    }

    pub fn launchScatter(self: *const Module, ctx: *Context, output: Buffer, values: Buffer, rows: Buffer, offsets: Buffer, order: Buffer, group_count: usize, width: usize, value_rows: usize, output_rows: usize, reduction_profile: @import("ml").graph.node.ScatterReduction, padding_index: ?u32) !void {
        const elements = try std.math.mul(usize, group_count, width);
        const value_count = try std.math.mul(usize, value_rows, width);
        const output_count = try std.math.mul(usize, output_rows, width);
        if (group_count == 0 or width == 0 or group_count > @min(value_rows, output_rows) or
            elements > std.math.maxInt(u32) or value_count > std.math.maxInt(u32) or output_count > std.math.maxInt(u32)) return error.InvalidCudaState;
        const buffers = [_]Buffer{ output, values, rows, offsets, order };
        const counts = [_]usize{ output_count, value_count, group_count, try std.math.add(usize, group_count, 1), value_rows };
        for (buffers, counts) |buffer, count| if (buffer.ptr == 0 or buffer.len < try std.math.mul(usize, count, 4)) return error.InvalidCudaState;
        var ptrs = [_]driver.CUdeviceptr{ output.ptr, values.ptr, rows.ptr, offsets.ptr, order.ptr };
        var groups_u32: u32 = @intCast(group_count);
        var width_u32: u32 = @intCast(width);
        var params: [9]?*anyopaque = undefined;
        for (&ptrs, 0..) |*ptr, i| params[i] = @ptrCast(ptr);
        params[5] = @ptrCast(&groups_u32);
        params[6] = @ptrCast(&width_u32);
        const embedding = reduction_profile == .pytorch_embedding_v1;
        if ((!embedding and reduction_profile != .pytorch_gather_v1) or (padding_index != null and !embedding)) return error.InvalidCudaState;
        if (padding_index) |index| if (index >= output_rows or index > std.math.maxInt(i32)) return error.InvalidCudaState;
        var value_rows_u32: u32 = @intCast(value_rows);
        var padding_i32: i32 = if (padding_index) |index| @intCast(index) else -1;
        params[7] = @ptrCast(&value_rows_u32);
        params[8] = @ptrCast(&padding_i32);
        try ctx.makeCurrent();
        const per_block: u32 = if (embedding) 256 else 8;
        try launch(ctx, if (embedding) self.program.function(.embedding_scatter) else self.program.function(.scatter), @intCast((@as(u64, elements) + per_block - 1) / per_block), .{ 256, 1 }, &params);
    }

    pub const NormPart = enum { chunks, finish, total };

    pub fn launchNorm(self: *const Module, ctx: *Context, comptime part: NormPart, output: Buffer, input: Buffer, n: usize) !void {
        if (n == 0 or n > std.math.maxInt(i32) or (part == .total and n > 16384)) return error.InvalidCudaState;
        const out_count = if (part == .chunks) (n + 65535) / 65536 else 1;
        if (input.ptr == 0 or input.len < try std.math.mul(usize, n, 4) or
            output.ptr == 0 or output.len < try std.math.mul(usize, out_count, 4)) return error.InvalidCudaState;
        var out = output.ptr;
        var in = input.ptr;
        var count: u32 = @intCast(n);
        var params = [_]?*anyopaque{ @ptrCast(&out), @ptrCast(&in), @ptrCast(&count) };
        const block: u32 = if (part == .total) blk: {
            const width: u32 = @intCast(if (n > 128) n / 4 else n);
            break :blk @min(512, @as(u32, 1) << @intCast(31 - @clz(width)));
        } else 512;
        const func = switch (part) {
            .chunks => self.program.function(.norm_chunks),
            .finish => self.program.function(.norm_finish),
            .total => self.program.function(.norm_total),
        };
        try ctx.makeCurrent();
        try launch(ctx, func, @intCast(out_count), .{ block, 1 }, &params);
    }

    pub fn launchConsistencyPrepare(self: *const Module, ctx: *Context, buffers: [4]Buffer, n: usize) !void {
        if (n == 0 or n > std.math.maxInt(i32)) return error.InvalidCudaState;
        var ptrs: [4]driver.CUdeviceptr = undefined;
        var params: [5]?*anyopaque = undefined;
        for (buffers, 0..) |buffer, i| {
            if (buffer.ptr == 0 or buffer.len < try std.math.mul(usize, n, 4)) return error.InvalidCudaState;
            ptrs[i] = buffer.ptr;
            params[i] = @ptrCast(&ptrs[i]);
        }
        var count: u32 = @intCast(n);
        params[4] = @ptrCast(&count);
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.consistency_prepare), @intCast((n + 255) / 256), .{ 256, 1 }, &params);
    }

    pub fn launchConsistencyBoundary(self: *const Module, ctx: *Context, buffers: [5]Buffer, m: usize, kept: usize, weight: f32) !void {
        if (m == 0 or m > std.math.maxInt(i32) or kept > m or !std.math.isFinite(weight) or weight < 0) return error.InvalidCudaState;
        var ptrs: [5]driver.CUdeviceptr = undefined;
        var params: [8]?*anyopaque = undefined;
        for (buffers, 0..) |buffer, i| {
            if (buffer.ptr == 0 or buffer.len < try std.math.mul(usize, m, 4)) return error.InvalidCudaState;
            ptrs[i] = buffer.ptr;
            params[i] = @ptrCast(&ptrs[i]);
        }
        var count: u32 = @intCast(m);
        var valid_count: u32 = @intCast(kept);
        var seed = weight;
        params[5] = @ptrCast(&count);
        params[6] = @ptrCast(&valid_count);
        params[7] = @ptrCast(&seed);
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.consistency_boundary), @intCast((m + 255) / 256), .{ 256, 1 }, &params);
    }

    pub fn launchConsistencyPair(self: *const Module, ctx: *Context, buffers: [7]Buffer, n: usize, m: usize) !void {
        if (n == 0 or m == 0 or @max(n, m) > std.math.maxInt(i32)) return error.InvalidCudaState;
        const counts = [_]usize{ n, n, m, m, n, n, n };
        var ptrs: [7]driver.CUdeviceptr = undefined;
        var params: [8]?*anyopaque = undefined;
        for (buffers, counts, 0..) |buffer, count, i| {
            if (buffer.ptr == 0 or buffer.len < try std.math.mul(usize, count, 4)) return error.InvalidCudaState;
            ptrs[i] = buffer.ptr;
            params[i] = @ptrCast(&ptrs[i]);
        }
        var count: u32 = @intCast(n);
        params[7] = @ptrCast(&count);
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.consistency_pair), @intCast((n + 255) / 256), .{ 256, 1 }, &params);
    }

    pub fn launchListwisePrepare(self: *const Module, ctx: *Context, buffers: [6]Buffer, rows: usize, cols: usize, queries: usize, candidate_major: bool) !void {
        const n = try std.math.mul(usize, rows, cols);
        if (n == 0 or n > std.math.maxInt(i32) or queries == 0 or rows % queries != 0) return error.InvalidCudaState;
        const counts = [_]usize{ n, n, n, n, try std.math.mul(usize, rows, 2), rows };
        var ptrs: [6]driver.CUdeviceptr = undefined;
        var params: [10]?*anyopaque = undefined;
        for (buffers, counts, 0..) |buffer, count, i| {
            if (buffer.ptr == 0 or buffer.len < try std.math.mul(usize, count, 4)) return error.InvalidCudaState;
            ptrs[i] = buffer.ptr;
            params[i] = @ptrCast(&ptrs[i]);
        }
        var scalars = [_]u32{ @intCast(rows), @intCast(cols), @intCast(queries), @intFromBool(candidate_major) };
        for (&scalars, 0..) |*value, i| params[6 + i] = @ptrCast(value);
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.listwise_prepare), @intCast((n + 255) / 256), .{ 256, 1 }, &params);
    }

    pub fn launchListwiseVjp(self: *const Module, ctx: *Context, buffers: [7]Buffer, rows: usize, cols: usize, queries: usize, candidate_major: bool, canonical_output: bool) !void {
        const n = try std.math.mul(usize, rows, cols);
        if (n == 0 or n > std.math.maxInt(i32) or queries == 0 or rows % queries != 0) return error.InvalidCudaState;
        const counts = [_]usize{ n, n, n, try std.math.mul(usize, rows, 2), rows, rows, rows };
        var ptrs: [7]driver.CUdeviceptr = undefined;
        var params: [12]?*anyopaque = undefined;
        for (buffers, counts, 0..) |buffer, count, i| {
            if (buffer.ptr == 0 or buffer.len < try std.math.mul(usize, count, 4)) return error.InvalidCudaState;
            ptrs[i] = buffer.ptr;
            params[i] = @ptrCast(&ptrs[i]);
        }
        var scalars = [_]u32{ @intCast(rows), @intCast(cols), @intCast(queries), @intFromBool(candidate_major), @intFromBool(canonical_output) };
        for (&scalars, 0..) |*value, i| params[7 + i] = @ptrCast(value);
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.listwise_vjp), @intCast((n + 255) / 256), .{ 256, 1 }, &params);
    }

    pub fn launchLogSoftmax(self: *const Module, ctx: *Context, output: Buffer, input: Buffer, logp: Buffer, rows: usize, width: usize, backward: bool) !void {
        const n = try std.math.mul(usize, rows, width);
        if (n == 0 or n > std.math.maxInt(i32)) return error.InvalidCudaState;
        const bytes = try std.math.mul(usize, n, 4);
        for ([_]Buffer{ output, input, logp }) |buffer| if (buffer.ptr == 0 or buffer.len < bytes) return error.InvalidCudaState;
        var pointers = [_]driver.CUdeviceptr{ output.ptr, input.ptr, logp.ptr };
        var scalars: [3]u32 = undefined;
        var block: [2]u32 = undefined;
        var grid: u32 = undefined;
        var kernel: driver.CUfunction = undefined;
        if (width <= @as(usize, if (backward) 1024 else 2048)) {
            const padded = try std.math.ceilPowerOfTwo(u32, @intCast(width));
            const lanes: u32 = @min(padded, 32);
            const batches: u32 = if (padded <= 128) 2 else 1;
            block = .{ lanes, 128 / lanes };
            grid = @intCast((rows + block[1] * batches - 1) / (block[1] * batches));
            scalars = .{ @intCast(rows), @intCast(width), @intFromBool(backward) };
            kernel = self.program.function(.log_softmax_warp);
        } else {
            block = .{ if (backward) @max(32, try std.math.ceilPowerOfTwo(u32, @intCast(@min(width / 4, 1024) / 2))) else 1024, 1 };
            grid = @intCast(rows);
            const shared_rows = (self.shared_memory_per_block - block[0] / 32 * 4) / 4;
            const warp_reduce = width % 4 == 0 and width < shared_rows and output.ptr % 16 == 0 and input.ptr % 16 == 0 and logp.ptr % 16 == 0;
            scalars = .{ @intCast(width), @intFromBool(backward), @intFromBool(warp_reduce) };
            kernel = self.program.function(.log_softmax_block);
        }
        var params: [6]?*anyopaque = undefined;
        for (&pointers, 0..) |*value, i| params[i] = @ptrCast(value);
        for (&scalars, 3..) |*value, i| params[i] = @ptrCast(value);
        try ctx.makeCurrent();
        try launch(ctx, kernel, grid, block, &params);
    }

    pub const RecordPart = enum { prepare, vjp, mask };
    pub fn launchRecord(self: *const Module, ctx: *Context, comptime part: RecordPart, buffers: []const Buffer, rows: usize, width: usize) !void {
        const n = try std.math.mul(usize, rows, width);
        if (n == 0 or n > std.math.maxInt(i32)) return error.InvalidCudaState;
        const buffer_count = switch (part) {
            .prepare => 4,
            .vjp => 7,
            .mask => 3,
        };
        const counts: [buffer_count]usize = switch (part) {
            .prepare => .{ n, n, n, rows },
            .vjp => .{ n, rows, n, n, rows, rows, rows },
            .mask => .{ n, n, rows },
        };
        if (buffers.len != counts.len) return error.InvalidCudaState;
        var pointers: [counts.len]driver.CUdeviceptr = undefined;
        var params: [counts.len + 2]?*anyopaque = undefined;
        for (buffers, counts, 0..) |buffer, count, i| {
            if (buffer.ptr == 0 or buffer.len < try std.math.mul(usize, count, 4)) return error.InvalidCudaState;
            pointers[i] = buffer.ptr;
            params[i] = @ptrCast(&pointers[i]);
        }
        var scalars = [_]u32{ @intCast(n), @intCast(width) };
        for (&scalars, counts.len..) |*value, i| params[i] = @ptrCast(value);
        try ctx.makeCurrent();
        try launch(ctx, switch (part) {
            .prepare => self.program.function(.record_prepare),
            .vjp => self.program.function(.record_vjp),
            .mask => self.program.function(.record_mask),
        }, @intCast((n + 255) / 256), .{ 256, 1 }, &params);
    }

    pub fn launchElementwiseVjp(self: *const Module, ctx: *Context, output: Buffer, logits: Buffer, targets: Buffer, seeds: Buffer, count: usize, settings: @import("../elementwise_loss_math.zig").Settings) !void {
        if (count == 0 or count > std.math.maxInt(i32)) return error.InvalidCudaState;
        const bytes = try std.math.mul(usize, count, 4);
        for ([_]Buffer{ output, logits, targets, seeds }) |b| if (b.ptr == 0 or b.len < bytes) return error.InvalidCudaState;
        var ptrs = [_]driver.CUdeviceptr{ output.ptr, logits.ptr, targets.ptr, seeds.ptr };
        var n: u32 = @intCast(count);
        var kind: u32 = @backingInt(settings.kind);
        var scalars = [_]f32{ settings.gamma_positive, settings.gamma_negative, settings.clip, settings.negative_weight, settings.positive_backward_power, settings.negative_backward_power };
        var params: [12]?*anyopaque = undefined;
        for (&ptrs, 0..) |*ptr, i| params[i] = @ptrCast(ptr);
        params[4] = @ptrCast(&n);
        params[5] = @ptrCast(&kind);
        for (&scalars, 6..) |*scalar, i| params[i] = @ptrCast(scalar);
        try ctx.makeCurrent();
        try launch(ctx, self.program.function(.elementwise_vjp), (n + 255) / 256, .{ 256, 1 }, &params);
    }

    fn launch(ctx: *Context, kernel: driver.CUfunction, grid: u32, block: [2]u32, params: []?*anyopaque) !void {
        const f = kernel orelse return error.CudaKernelUnavailable;
        try ctx.launchKernel(f, grid, 1, 1, block[0], block[1], 1, 0, ctx.stream, params.ptr, null);
        ctx.noteKernelLaunch();
    }

    pub fn launchScan(self: *const Module, ctx: *Context, attrs: Scan, output: Buffer, input: Buffer, scratch: Buffer) !void {
        const count = try attrs.elements();
        const bytes = try std.math.mul(usize, count, 4);
        for ([_]Buffer{ output, input }) |buffer| if (buffer.len < bytes or buffer.ptr == 0) return error.InvalidCudaState;
        const scratch_bytes = try attrs.scratchBytes();
        if (scratch.len < scratch_bytes or (scratch_bytes != 0 and scratch.ptr == 0)) return error.InvalidCudaState;
        try ctx.makeCurrent();
        var out = output.ptr;
        var in = input.ptr;
        var b = attrs.batch;
        var width = attrs.width;
        var channels = attrs.channels;
        var reverse: u32 = @intFromBool(attrs.reverse);
        if (attrs.singleVector()) {
            if (self.multiprocessors == 0 or self.multiprocessors > 1024) return error.InvalidCudaState;
            const tiles: u32 = (width + 8191) / 8192;
            const grid = @min(tiles, self.multiprocessors);
            var iterations = (tiles + self.multiprocessors - 1) / self.multiprocessors;
            var sums = scratch.ptr;
            var sum_params = [_]?*anyopaque{ @ptrCast(&sums), @ptrCast(&in), @ptrCast(&width), @ptrCast(&iterations), @ptrCast(&reverse) };
            try launch(ctx, self.program.function(.scan_vector_sums), grid, .{ 512, 1 }, &sum_params);
            var params = [_]?*anyopaque{ @ptrCast(&out), @ptrCast(&in), @ptrCast(&sums), @ptrCast(&width), @ptrCast(&iterations), @ptrCast(&reverse) };
            try launch(ctx, self.program.function(.scan_vector), grid, .{ 512, 1 }, &params);
        } else if (attrs.reference == .inner) {
            const log_width: i32 = @intCast(std.math.log2_int_ceil(u32, width));
            const log_rows: i32 = @intCast(std.math.log2_int_ceil(u32, b));
            var log_x: u32 = @intCast(std.math.clamp(@divTrunc(9 + log_width - log_rows, 2), 4, 9));
            const tx: u32 = @as(u32, 1) << @intCast(log_x);
            const ty = 512 / tx;
            var params = [_]?*anyopaque{ @ptrCast(&out), @ptrCast(&in), @ptrCast(&b), @ptrCast(&width), @ptrCast(&log_x), @ptrCast(&reverse) };
            try launch(ctx, self.program.function(.scan_inner), (b + ty - 1) / ty, .{ tx, ty }, &params);
        } else {
            var params = [_]?*anyopaque{ @ptrCast(&out), @ptrCast(&in), @ptrCast(&b), @ptrCast(&width), @ptrCast(&channels), @ptrCast(&reverse) };
            try launch(ctx, self.program.function(.scan_outer), (b * channels + 255) / 256, .{ 256, 1 }, &params);
        }
    }

    fn launchActivation(kernel: driver.CUfunction, ctx: *Context, output: Buffer, input: Buffer, upstream: Buffer, count: usize, backward: bool) !void {
        const f = kernel orelse return error.CudaKernelUnavailable;
        const n = std.math.cast(u32, count) orelse return error.InvalidCudaState;
        const bytes = std.math.mul(usize, count, 4) catch return error.InvalidCudaState;
        for ([_]Buffer{ output, input, if (backward) upstream else input }) |buffer| {
            if (buffer.len < bytes or (bytes != 0 and buffer.ptr == 0)) return error.InvalidCudaState;
        }
        if (n == 0) return;
        var out_ptr = output.ptr;
        var in_ptr = input.ptr;
        var dy_ptr = if (backward) upstream.ptr else input.ptr;
        var count_u32 = n;
        var backward_u32: u32 = @intFromBool(backward);
        var parameters = [_]?*anyopaque{ @ptrCast(&out_ptr), @ptrCast(&in_ptr), @ptrCast(&dy_ptr), @ptrCast(&count_u32), @ptrCast(&backward_u32) };
        try ctx.makeCurrent();
        try ctx.launchKernel(f, @intCast((@as(u64, n) + 255) / 256), 1, 1, 256, 1, 1, 0, ctx.stream, &parameters, null);
        ctx.noteKernelLaunch();
    }
};

/// One stream-local norm schedule per trainer. Revalidate every binding on
/// entry, including the optional third gradient. Only kernel launches enter
/// capture. Callers synchronize after reading the results and before teardown.
pub const NormPlan = struct {
    const Key = struct {
        inputs: [3]u64 = @splat(0),
        lengths: [3]usize = @splat(0),
        workspace: u64,
        workspace_len: usize,
    };
    enabled: bool = false,
    exec: driver.CUgraphExec = null,
    key: ?Key = null,
    replays: usize = 0,

    pub fn deinit(self: *NormPlan, ctx: *Context) void {
        ctx.destroyGraphExecChecked(&self.exec) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.* = .{};
    }

    fn enqueue(math: *const Module, ctx: *Context, gradients: []const Buffer, results: Buffer, partial: Buffer) !void {
        for (gradients, 0..) |g, i| {
            const count = g.len / 4;
            try math.launchNorm(ctx, .chunks, partial, g, count);
            try math.launchNorm(ctx, .finish, try results.borrowRange(i * 4, 4), partial, (count - 1) / 65536 + 1);
        }
    }

    fn capture(math: *const Module, ctx: *Context, gradients: []const Buffer, results: Buffer, partial: Buffer) !driver.CUgraph {
        try ctx.beginStreamCapture(driver.CU_STREAM_CAPTURE_MODE_THREAD_LOCAL);
        enqueue(math, ctx, gradients, results, partial) catch |err| {
            if (ctx.endStreamCapture()) |aborted| ctx.destroyGraph(aborted) else |_| {}
            return err;
        };
        return ctx.endStreamCapture();
    }

    pub fn run(self: *NormPlan, math: *const Module, ctx: *Context, gradients: []const Buffer, workspace: Buffer) !Buffer {
        if (gradients.len == 0 or gradients.len > 3 or workspace.len <= 256) return error.InvalidShape;
        const results = try workspace.borrowRange(0, gradients.len * 4);
        const partial = try workspace.borrowRange(256, workspace.len - 256);
        var key = Key{ .workspace = workspace.ptr, .workspace_len = workspace.len };
        for (gradients, 0..) |g, i| {
            const count = g.len / 4;
            if (count == 0 or g.len % 4 != 0 or count > std.math.maxInt(i32) or (count - 1) / 65536 + 1 > partial.len / 4) return error.InvalidShape;
            try @import("buffer.zig").validateRegions(2, .{ g, workspace }, .{ g.len, workspace.len }, .{ 4, 4 }, 1);
            key.inputs[i] = g.ptr;
            key.lengths[i] = g.len;
        }
        if (!self.enabled) {
            try enqueue(math, ctx, gradients, results, partial);
        } else if (self.exec != null and std.meta.eql(self.key.?, key)) {
            try ctx.launchGraph(self.exec);
            self.replays += 1;
        } else {
            try ctx.destroyGraphExecChecked(&self.exec);
            self.key = null;
            const graph = try capture(math, ctx, gradients, results, partial);
            defer ctx.destroyGraph(graph);
            self.exec = try ctx.instantiateGraph(graph);
            self.key = key;
            try ctx.launchGraph(self.exec);
        }
        return results;
    }
};
