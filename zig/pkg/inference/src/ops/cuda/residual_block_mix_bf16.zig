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
const buffer = @import("buffer.zig");
const Cublas = @import("libraries.zig").Cublas;
const Convert = @import("softcapped_cross_entropy.zig").Module;
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.residual_block_mix).image;
}, catalog.residual_block_mix_entries);
const block_dim = 128;

/// Threads of a row in the row-of-eight schedule (`residual.cuda_row8_source`):
/// one per eight values, rounded up to whole warps. Null where a row is not
/// whole 16-byte groups or exceeds 8,192 values.
pub fn row8Threads(width: u32) ?u32 {
    if (width == 0 or width % 8 != 0 or width > 8192) return null;
    return std.mem.alignForward(u32, width / 8, 32);
}

/// Every buffer starts on a 16-byte boundary (unset buffers pass).
fn aligned16(buffers: []const DeviceBuffer) bool {
    for (buffers) |b| if (b.ptr % 16 != 0) return false;
    return true;
}

/// `ANTFLY_CUDA_RESIDUAL_ROW8=0` keeps the 128-thread residual kernels
/// for A/B comparison.
fn row8Enabled() bool {
    return @import("antfly_platform").env.getenvBoolDefault("ANTFLY_CUDA_RESIDUAL_ROW8", true);
}

pub const Shape = struct {
    rows: u32 = 1,
    width: u32,

    fn values(self: Shape) !u32 {
        if (self.rows == 0 or self.width == 0) return error.InvalidShape;
        return std.math.mul(u32, self.rows, self.width);
    }
};

pub const RowGroup = struct {
    width: u32,
    broadcast_destination: bool,

    fn stride(self: RowGroup) u32 {
        return if (self.broadcast_destination) 0 else self.width;
    }
};

pub const Module = struct {
    training_schedule: ?TrainingSchedule = null,
    /// False keeps the 128-thread kernels (tests compare the two orders).
    row8: bool = true,
    training_convert: Convert = .{},
    program: Program = .{},

    pub const TrainingSchedule = struct {
        blas: *Cublas,
        scratch: DeviceBuffer,
    };

    fn reductionThreads(outputs: u32) u32 {
        return 512 / std.math.floorPowerOfTwo(u32, @min(outputs, 16));
    }

    fn takeF32(scratch: *DeviceBuffer, elements: usize) !DeviceBuffer {
        const bytes = try std.math.mul(usize, elements, @sizeOf(f32));
        const section = try scratch.borrowRange(0, bytes);
        scratch.* = try scratch.borrowRange(bytes, scratch.len - bytes);
        return section;
    }

    const TrainingMix = struct {
        shape: Shape,
        sources: u32,
        blocks: DeviceBuffer,
        last: DeviceBuffer,
        addend: DeviceBuffer = .{},
        queries: DeviceBuffer,
        query_count: u32,
    };

    fn trainingMix(self: *Module, ctx: *Context, params: TrainingMix, raw: ?DeviceBuffer, available: DeviceBuffer) !DeviceBuffer {
        const stage = self.training_schedule orelse return error.InvalidInkling2TrainingState;
        const shape = params.shape;
        const values: usize = try shape.values();
        const width: usize = shape.width;
        const score_width: usize = @as(usize, params.sources) * params.query_count;
        const scores_count = shape.rows * score_width;
        if (params.sources == 0 or params.sources > 8) return error.InvalidShape;
        var scratch = available;
        const normalized = try takeF32(&scratch, values * params.sources);
        const scores = try takeF32(&scratch, scores_count);
        const weights = try takeF32(&scratch, scores_count);
        const mixed = raw orelse try takeF32(&scratch, values * params.query_count);
        try buffer.validateRegions(5, .{ params.blocks, params.last, params.addend, params.queries, mixed }, .{
            values * (params.sources - 1) * 2, values * 2, if (params.addend.ptr != 0) values * 2 else 0, width * params.query_count * 4, values * params.query_count * 4,
        }, .{ 2, 2, 2, 4, 4 }, 4);

        try self.program.init(ctx);
        var pointers = [_]u64{ normalized.ptr, params.blocks.ptr, params.last.ptr, params.addend.ptr };
        var rows = shape.rows;
        var channels = shape.width;
        var sources = params.sources;
        var epsilon: f32 = 1e-6;
        var normalize_args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &pointers[3], &rows, &channels, &sources, &epsilon };
        const source_rows = shape.rows * params.sources;
        try self.program.launch(ctx, .training_normalized_sources, source_rows, 1, reductionThreads(source_rows), &normalize_args);
        try stage.blas.stridedBatchedF32BroadcastB(ctx.stream, @ptrFromInt(scores.ptr), @ptrFromInt(normalized.ptr), @ptrFromInt(params.queries.ptr), .{
            .m = params.sources,
            .n = params.query_count,
            .k = width,
            .batches = shape.rows,
            .transpose_a = true,
            .lda = width,
            .ldb = width,
            .ldc = params.sources,
            .stride_a = width * params.sources,
            .stride_b = 0,
            .stride_c = score_width,
            .a_elements = normalized.len / 4,
            .b_elements = params.queries.len / 4,
            .c_elements = scores.len / 4,
        });

        var softmax_ptrs = [_]u64{ weights.ptr, scores.ptr };
        var scale = 1.0 / @sqrt(@as(f32, @floatFromInt(shape.width)));
        var softmax_args = [_]?*anyopaque{ &softmax_ptrs[0], &softmax_ptrs[1], &sources, &scale };
        try self.program.launch(ctx, .training_scaled_softmax, shape.rows * params.query_count, 1, 32, &softmax_args);
        try stage.blas.stridedBatchedF32(ctx.stream, @ptrFromInt(mixed.ptr), @ptrFromInt(normalized.ptr), @ptrFromInt(weights.ptr), .{
            .m = width,
            .n = params.query_count,
            .k = params.sources,
            .batches = shape.rows,
            .lda = width,
            .ldb = params.sources,
            .ldc = width,
            .stride_a = width * params.sources,
            .stride_b = score_width,
            .stride_c = width * params.query_count,
            .a_elements = normalized.len / 4,
            .b_elements = weights.len / 4,
            .c_elements = mixed.len / 4,
        });
        return mixed;
    }

    fn trainingNormMixed(self: *Module, ctx: *Context, shape: Shape, input: DeviceBuffer, gamma: DeviceBuffer, epsilon: f32, output: DeviceBuffer) !void {
        try self.program.init(ctx);
        var ptrs = [_]u64{ output.ptr, input.ptr, gamma.ptr };
        var width = shape.width;
        var eps = epsilon;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &width, &eps };
        try self.program.launch(ctx, .training_mixed_rms, shape.rows, 1, reductionThreads(shape.rows), &args);
    }

    pub fn trainingThree(self: *Module, ctx: *Context, shape: Shape, blocks: DeviceBuffer, last: DeviceBuffer, sources: u32, queries: DeviceBuffer, gammas: ?[3]DeviceBuffer, epsilon: f32, channel: u32, output: DeviceBuffer) !void {
        const stage = self.training_schedule orelse return error.InvalidInkling2TrainingState;
        const values = try shape.values();
        if (gammas) |g| {
            const row_bytes = @as(usize, shape.width) * 2;
            try buffer.validateRegions(4, g ++ [_]DeviceBuffer{output}, .{ row_bytes, row_bytes, row_bytes, @as(usize, values) * 6 }, @splat(2), 3);
        } else {
            if (channel >= 3) return error.InvalidShape;
            try buffer.validateRegions(1, .{output}, .{@as(usize, values) * 4}, .{4}, 0);
        }
        const mixed = try self.trainingMix(ctx, .{
            .shape = shape,
            .sources = sources,
            .blocks = blocks,
            .last = last,
            .queries = queries,
            .query_count = 3,
        }, null, stage.scratch);
        var rows = shape.rows;
        var width = shape.width;
        if (gammas) |g| {
            var ptrs = [_]u64{ output.ptr, mixed.ptr, g[0].ptr, g[1].ptr, g[2].ptr };
            var eps = epsilon;
            var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &rows, &width, &eps };
            try self.program.launch(ctx, .training_group_rms, rows, 3, reductionThreads(rows), &args);
        } else {
            var ptrs = [_]u64{ output.ptr, mixed.ptr };
            var index = channel;
            var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &rows, &width, &index };
            try self.program.launch(ctx, .training_select_three, (values - 1) / 256 + 1, 1, 256, &args);
        }
    }

    pub fn groupInputVjp(self: *Module, comptime lanes: u32, ctx: *Context, shape: Shape, blocks: DeviceBuffer, last: DeviceBuffer, count: u32, queries: DeviceBuffer, gammas: [lanes]DeviceBuffer, incoming: [lanes]DeviceBuffer, output: DeviceBuffer, epsilon: f32) !void {
        const stage = self.training_schedule orelse return error.InvalidInkling2TrainingState;
        const mixed = try self.trainingMix(ctx, .{ .shape = shape, .sources = count, .blocks = blocks, .last = last, .queries = queries, .query_count = lanes }, null, stage.scratch);
        const values = try shape.values();
        var planes = stage.scratch;
        const normalized = try takeF32(&planes, values * count);
        const score_grad = try takeF32(&planes, shape.rows * lanes * count);
        const weights = try takeF32(&planes, shape.rows * lanes * count);
        var auxiliary = try DeviceBuffer.alloc(ctx, @as(usize, values) * (lanes + 2 * count) * 4);
        defer auxiliary.free(ctx);
        var scratch = auxiliary;
        const expanded = try takeF32(&scratch, values * lanes);
        const direct = try takeF32(&scratch, values * count);
        const indirect = try takeF32(&scratch, values * count);
        var rows = shape.rows;
        var width = shape.width;
        var sources = count;
        var eps = epsilon;
        var channels: u32 = lanes;
        var ptrs = [_]u64{ mixed.ptr, expanded.ptr, queries.ptr, incoming[0].ptr, incoming[1].ptr, incoming[2].ptr, if (lanes == 4) incoming[3].ptr else 0, gammas[0].ptr, gammas[1].ptr, gammas[2].ptr };
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &ptrs[6], &ptrs[7], &ptrs[8], &ptrs[9], &width, &eps, &channels };
        try self.program.launch(ctx, .three_normalized_vjp, rows * lanes, 1, reductionThreads(rows), &args);
        try stage.blas.batched(ctx.stream, @ptrFromInt(score_grad.ptr), @ptrFromInt(mixed.ptr), @ptrFromInt(normalized.ptr), rows, lanes, width, sources, false, true);
        var score_ptrs = [_]u64{ score_grad.ptr, weights.ptr };
        var scale = 1.0 / @sqrt(@as(f32, @floatFromInt(width)));
        var softmax = [_]?*anyopaque{ &score_ptrs[0], &score_ptrs[1], &sources, &scale };
        try self.program.launch(ctx, .scaled_softmax_vjp, rows * lanes, 1, 32, &softmax);
        try stage.blas.batched(ctx.stream, @ptrFromInt(direct.ptr), @ptrFromInt(weights.ptr), @ptrFromInt(mixed.ptr), rows, sources, lanes, width, true, false);
        try stage.blas.batched(ctx.stream, @ptrFromInt(indirect.ptr), @ptrFromInt(score_grad.ptr), @ptrFromInt(expanded.ptr), rows, sources, lanes, width, true, false);
        var dst = [_]u64{ output.ptr, blocks.ptr, last.ptr, direct.ptr, indirect.ptr };
        var write = [_]?*anyopaque{ &dst[0], &dst[1], &dst[2], &dst[3], &dst[4], &rows, &width, &sources };
        try self.program.launch(ctx, .joint_source_vjp, rows * sources, 1, reductionThreads(rows * sources), &write);
    }

    pub fn trainingControllerPair(self: *Module, ctx: *Context, shape: Shape, sources: [2]DeviceBuffer, queries: [2]DeviceBuffer, stream: u32, input: DeviceBuffer, message: DeviceBuffer, pair: DeviceBuffer) !void {
        const stage = self.training_schedule orelse return error.InvalidInkling2TrainingState;
        const bytes = @as(usize, try shape.values()) * 4;
        const query_bytes = @as(usize, shape.width) * 4;
        if (stream >= 4) return error.InvalidShape;
        try buffer.validateRegions(5, queries ++ [_]DeviceBuffer{ input, message, pair }, .{ 2 * query_bytes, 2 * query_bytes, bytes, bytes, bytes }, .{ 4, 4, 4, 4, 2 }, 3);
        var scratch = stage.scratch;
        const ordered = try takeF32(&scratch, 4 * @as(usize, shape.width));
        try ordered.copyFromDevice(ctx, queries[0], query_bytes);
        try (try ordered.borrowRange(query_bytes, 2 * query_bytes)).copyFromDevice(ctx, queries[1], 2 * query_bytes);
        try (try ordered.borrowRange(3 * query_bytes, query_bytes)).copyFromDevice(ctx, try queries[0].borrowRange(query_bytes, query_bytes), query_bytes);
        const mixed = try self.trainingMix(ctx, .{
            .shape = shape,
            .sources = 2,
            .blocks = sources[0],
            .last = sources[1],
            .queries = ordered,
            .query_count = 4,
        }, null, scratch);
        var ptrs = [_]u64{ pair.ptr, message.ptr, input.ptr, mixed.ptr };
        var rows = shape.rows;
        var width = shape.width;
        var lane = stream;
        var epsilon: f32 = 1e-6;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &rows, &width, &lane, &epsilon };
        try self.program.launch(ctx, .training_normalize_controller_pair, rows, 2, reductionThreads(rows), &args);
    }

    pub fn trainingControllerGate(self: *Module, ctx: *Context, shape: Shape, rank: u32, hidden: DeviceBuffer, weights: DeviceBuffer, output: DeviceBuffer) !void {
        const stage = self.training_schedule orelse return error.InvalidInkling2TrainingState;
        const values: usize = try shape.values();
        const input_count = @as(usize, shape.rows) * rank;
        const weight_count = @as(usize, shape.width) * rank;
        try buffer.validateRegions(3, .{ hidden, weights, output }, .{ input_count * 2, weight_count * 4, values * 8 }, .{ 2, 2, 4 }, 2);
        var scratch = stage.scratch;
        const input_f32 = try takeF32(&scratch, input_count);
        const weight_f32 = try takeF32(&scratch, weight_count);
        try self.training_convert.convertBf16(ctx, input_f32, hidden, @intCast(input_count));
        for (0..2) |plane| {
            const weight = try weights.borrowRange(plane * weight_count * 2, weight_count * 2);
            const dest = try output.borrowRange(plane * values * 4, values * 4);
            try self.training_convert.convertBf16(ctx, weight_f32, weight, @intCast(weight_count));
            try stage.blas.linear(ctx.stream, @ptrFromInt(dest.ptr), @ptrFromInt(input_f32.ptr), @ptrFromInt(weight_f32.ptr), shape.rows, rank, shape.width, false);
        }
    }

    fn trainingPlainNorm(self: *Module, ctx: *Context, shape: Shape, input: DeviceBuffer, input_f32: bool, gamma: DeviceBuffer, ids: DeviceBuffer, table_rows: u32, epsilon: f32, output: DeviceBuffer) !void {
        try self.program.init(ctx);
        var ptrs = [_]u64{ output.ptr, input.ptr, gamma.ptr, ids.ptr };
        var width = shape.width;
        var vocabulary = table_rows;
        var eps = epsilon;
        var dtype: u32 = @intFromBool(input_f32);
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &vocabulary, &width, &eps, &dtype };
        try self.program.launch(ctx, .training_plain_rms, shape.rows, 1, reductionThreads(shape.rows), &args);
    }

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.training_convert.deinit(ctx);
        self.program.deinit(ctx);
    }

    pub fn mix(self: *Module, ctx: *Context, shape: Shape, blocks: DeviceBuffer, last: DeviceBuffer, addend: DeviceBuffer, sources: u32, query: DeviceBuffer, output: DeviceBuffer) !void {
        const count: usize = try shape.values();
        if (sources == 0 or sources > 8) return error.InvalidShape;
        try buffer.validateRegions(5, .{ blocks, last, addend, query, output }, .{
            (sources - 1) * count * 2, count * 2, if (addend.ptr == 0) 0 else count * 2, @as(usize, shape.width) * 4, count * 4,
        }, .{ 2, 2, 2, 4, 4 }, 4);
        if (self.training_schedule) |stage| {
            _ = try self.trainingMix(ctx, .{ .shape = shape, .sources = sources, .blocks = blocks, .last = last, .addend = addend, .queries = query, .query_count = 1 }, output, stage.scratch);
            return;
        }
        try self.program.init(ctx);
        if (self.mixRow8(ctx, shape, blocks, last, addend, sources, query, .{}, 0, output)) return;
        var addresses = [5]u64{ output.ptr, blocks.ptr, last.ptr, addend.ptr, query.ptr };
        var rows = shape.rows;
        var width = shape.width;
        var source_count = sources;
        var eps: f32 = 1e-6;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &rows, &width, &source_count, &eps };
        try self.program.launch(ctx, .mix, rows, 1, block_dim, &args);
    }

    pub fn mixAndNorm(self: *Module, ctx: *Context, shape: Shape, blocks: DeviceBuffer, last: DeviceBuffer, addend: DeviceBuffer, sources: u32, query: DeviceBuffer, gamma: DeviceBuffer, epsilon: f32, output: DeviceBuffer) !void {
        const count: usize = try shape.values();
        if (sources == 0 or sources > 8 or shape.width > 4096 or !std.math.isFinite(epsilon) or epsilon <= 0) return error.InvalidShape;
        try buffer.validateRegions(6, .{ blocks, last, addend, query, gamma, output }, .{
            (sources - 1) * count * 2,   count * 2,                   if (addend.ptr == 0) 0 else count * 2,
            @as(usize, shape.width) * 4, @as(usize, shape.width) * 2, count * 2,
        }, .{ 2, 2, 2, 4, 2, 2 }, 5);
        if (self.training_schedule) |stage| {
            const mixed = try self.trainingMix(ctx, .{ .shape = shape, .sources = sources, .blocks = blocks, .last = last, .addend = addend, .queries = query, .query_count = 1 }, null, stage.scratch);
            return self.trainingNormMixed(ctx, shape, mixed, gamma, epsilon, output);
        }
        try self.program.init(ctx);
        if (self.mixRow8(ctx, shape, blocks, last, addend, sources, query, gamma, epsilon, output)) return;
        var ptrs = [_]u64{ output.ptr, blocks.ptr, last.ptr, addend.ptr, query.ptr, gamma.ptr };
        var rows = shape.rows;
        var width = shape.width;
        var source_count = sources;
        var mix_epsilon: f32 = 1e-6;
        var norm_epsilon = epsilon;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &rows, &width, &source_count, &mix_epsilon, &norm_epsilon };
        try self.program.launch(ctx, .mix_norm, rows, 1, block_dim, &args);
    }

    /// The row-of-eight depth mix: F32 out, or RMS-normalized BF16 out with
    /// `gamma`. False where the schedule does not admit the row.
    fn mixRow8(self: *Module, ctx: *Context, shape: Shape, blocks: DeviceBuffer, last: DeviceBuffer, addend: DeviceBuffer, sources: u32, query: DeviceBuffer, gamma: DeviceBuffer, epsilon: f32, output: DeviceBuffer) bool {
        const threads = row8Threads(shape.width) orelse return false;
        if (!self.row8 or !row8Enabled() or !aligned16(&.{ blocks, last, addend, query, gamma, output })) return false;
        var ptrs = [_]u64{ output.ptr, blocks.ptr, last.ptr, addend.ptr, query.ptr, gamma.ptr };
        var rows = shape.rows;
        var width = shape.width;
        var source_count = sources;
        var mix_epsilon: f32 = 1e-6;
        var norm_epsilon = epsilon;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &rows, &width, &source_count, &mix_epsilon, &norm_epsilon };
        self.program.launch(ctx, .mix_row8, rows, 1, threads, &args) catch return false;
        return true;
    }

    /// A gated low-rank controller in three launches of the row-of-eight
    /// schedule: the bank mix, its RMS pair and the rank projection; the
    /// gain and forget projections with the blend; the RMS norm.
    pub const Controller = struct {
        shape: Shape,
        rank: u32,
        first: DeviceBuffer,
        second: DeviceBuffer,
        query: DeviceBuffer,
        /// F32 rows.
        destination: DeviceBuffer,
        /// `[rank, 2 * width]` BF16.
        down: DeviceBuffer,
        /// `[2, width, rank]` BF16.
        gates: DeviceBuffer,
        gamma: DeviceBuffer,
        epsilon: f32,
        /// Scratch: BF16 `[rows, rank]`, F32 `[rows, width]` twice.
        rank_rows: DeviceBuffer,
        message: DeviceBuffer,
        blended: DeviceBuffer,
        /// BF16 rows.
        output: DeviceBuffer,
    };

    const pair_outputs = 2;
    const gate_threads = 256;

    pub fn controllerAdmits(width: u32, rank: u32) bool {
        if (!row8Enabled() or row8Threads(width) == null) return false;
        if (rank == 0 or rank % 8 != 0) return false;
        const lanes = rank / 8;
        return lanes <= 32 and std.math.isPowerOfTwo(lanes);
    }

    pub fn controller(self: *Module, ctx: *Context, c: Controller) !void {
        const count: usize = try c.shape.values();
        if (!controllerAdmits(c.shape.width, c.rank) or !std.math.isFinite(c.epsilon) or c.epsilon <= 0) return error.InvalidShape;
        const rank_values = @as(usize, c.shape.rows) * c.rank;
        const row_bytes = @as(usize, c.shape.width) * 2;
        try buffer.validateRegions(11, .{ c.first, c.second, c.query, c.destination, c.down, c.gates, c.gamma, c.rank_rows, c.message, c.blended, c.output }, .{
            count * 2, count * 2,       @as(usize, c.shape.width) * 4, count * 4, @as(usize, c.rank) * row_bytes * 2, @as(usize, c.rank) * row_bytes * 2,
            row_bytes, rank_values * 2, count * 4,                     count * 4, count * 2,
        }, .{ 2, 2, 4, 4, 2, 2, 2, 2, 4, 4, 2 }, 7);
        if (!aligned16(&.{ c.first, c.second, c.query, c.destination, c.down, c.gates, c.gamma, c.rank_rows, c.message, c.blended, c.output })) return error.InvalidShape;
        try self.program.init(ctx);
        const threads = row8Threads(c.shape.width).?;
        var rows = c.shape.rows;
        var width = c.shape.width;
        var rank = c.rank;
        var pair_epsilon: f32 = 1e-6;
        var pair_ptrs = [_]u64{ c.rank_rows.ptr, c.message.ptr, 0, c.destination.ptr, c.first.ptr, c.second.ptr, c.query.ptr, c.down.ptr };
        var pair_args = [_]?*anyopaque{ &pair_ptrs[0], &pair_ptrs[1], &pair_ptrs[2], &pair_ptrs[3], &pair_ptrs[4], &pair_ptrs[5], &pair_ptrs[6], &pair_ptrs[7], &rows, &width, &rank, &pair_epsilon };
        try self.program.launch(ctx, .pair_down_row8, std.math.divCeil(u32, rank, pair_outputs) catch unreachable, rows, threads, &pair_args);
        var gate_ptrs = [_]u64{ c.blended.ptr, c.rank_rows.ptr, c.gates.ptr, c.destination.ptr, c.message.ptr };
        var gate_args = [_]?*anyopaque{ &gate_ptrs[0], &gate_ptrs[1], &gate_ptrs[2], &gate_ptrs[3], &gate_ptrs[4], &rows, &width, &rank };
        const columns_per_block = gate_threads / (rank / 8);
        try self.program.launch(ctx, .gates_blend, std.math.divCeil(u32, width, columns_per_block) catch unreachable, 1, gate_threads, &gate_args);
        var norm_ptrs = [_]u64{ c.output.ptr, c.blended.ptr, c.gamma.ptr };
        var norm_epsilon = c.epsilon;
        var norm_args = [_]?*anyopaque{ &norm_ptrs[0], &norm_ptrs[1], &norm_ptrs[2], &width, &norm_epsilon };
        try self.program.launch(ctx, .norm_row8_f32, rows, 1, threads, &norm_args);
    }

    /// Three one-row controllers over one bank row and one destination row,
    /// each computing the bits `controller` gives it alone, in three
    /// launches for all three.
    pub const ControllerThree = struct {
        width: u32,
        rank: u32,
        first: DeviceBuffer,
        second: DeviceBuffer,
        destination: DeviceBuffer,
        queries: [3]DeviceBuffer,
        downs: [3]DeviceBuffer,
        gates: [3]DeviceBuffer,
        gammas: [3]DeviceBuffer,
        epsilon: f32,
        /// Scratch: BF16 `[3, rank]`, F32 `[3, width]` twice.
        rank_rows: DeviceBuffer,
        messages: DeviceBuffer,
        blended: DeviceBuffer,
        /// BF16 `[3, width]`.
        output: DeviceBuffer,
    };

    pub fn controllerThree(self: *Module, ctx: *Context, c: ControllerThree) !void {
        if (!controllerAdmits(c.width, c.rank) or !std.math.isFinite(c.epsilon) or c.epsilon <= 0) return error.InvalidShape;
        const width: usize = c.width;
        const matrix_bytes = @as(usize, c.rank) * width * 4;
        inline for (0..3) |i| {
            try buffer.validateRegions(4, .{ c.queries[i], c.downs[i], c.gates[i], c.gammas[i] }, .{ width * 4, matrix_bytes, matrix_bytes, width * 2 }, .{ 4, 2, 2, 2 }, 4);
            if (!aligned16(&.{ c.queries[i], c.downs[i], c.gates[i], c.gammas[i] })) return error.InvalidShape;
        }
        try buffer.validateRegions(7, .{ c.first, c.second, c.destination, c.rank_rows, c.messages, c.blended, c.output }, .{
            width * 2, width * 2, width * 4, @as(usize, c.rank) * 6, width * 12, width * 12, width * 6,
        }, .{ 2, 2, 4, 2, 4, 4, 2 }, 3);
        if (!aligned16(&.{ c.first, c.second, c.destination, c.rank_rows, c.messages, c.blended, c.output })) return error.InvalidShape;
        try self.program.init(ctx);
        const threads = row8Threads(c.width).?;
        var w = c.width;
        var rank = c.rank;
        var pair_epsilon: f32 = 1e-6;
        var queries = [3]u64{ c.queries[0].ptr, c.queries[1].ptr, c.queries[2].ptr };
        var downs = [3]u64{ c.downs[0].ptr, c.downs[1].ptr, c.downs[2].ptr };
        var gates = [3]u64{ c.gates[0].ptr, c.gates[1].ptr, c.gates[2].ptr };
        var gammas = [3]u64{ c.gammas[0].ptr, c.gammas[1].ptr, c.gammas[2].ptr };
        var pair_ptrs = [_]u64{ c.rank_rows.ptr, c.messages.ptr, c.destination.ptr, c.first.ptr, c.second.ptr };
        var pair_args = [_]?*anyopaque{ &pair_ptrs[0], &pair_ptrs[1], &pair_ptrs[2], &pair_ptrs[3], &pair_ptrs[4], &queries, &downs, &w, &rank, &pair_epsilon };
        try self.program.launch(ctx, .pair_down_three_row8, std.math.divCeil(u32, rank, pair_outputs) catch unreachable, 3, threads, &pair_args);
        var gate_ptrs = [_]u64{ c.blended.ptr, c.rank_rows.ptr, c.destination.ptr, c.messages.ptr };
        var gate_args = [_]?*anyopaque{ &gate_ptrs[0], &gate_ptrs[1], &gates, &gate_ptrs[2], &gate_ptrs[3], &w, &rank };
        const columns_per_block = gate_threads / (rank / 8);
        try self.program.launch(ctx, .gates_blend_three, std.math.divCeil(u32, w, columns_per_block) catch unreachable, 3, gate_threads, &gate_args);
        var norm_ptrs = [_]u64{ c.output.ptr, c.blended.ptr };
        var norm_epsilon = c.epsilon;
        var norm_args = [_]?*anyopaque{ &norm_ptrs[0], &norm_ptrs[1], &gammas, &w, &norm_epsilon };
        try self.program.launch(ctx, .norm_three_row8_f32, 3, 1, threads, &norm_args);
    }

    pub const InputAdjoint = struct {
        shape: Shape,
        blocks: DeviceBuffer,
        last: DeviceBuffer,
        addend: DeviceBuffer = .{},
        sources: u32,
        query: DeviceBuffer,
        gamma: DeviceBuffer = .{},
        epsilon: f32 = 1e-6,
        upstream: DeviceBuffer,
        output: DeviceBuffer,
    };

    /// Writes one F32 plane per source. The last plane also supplies the
    /// cotangent for the optional addend, which enters through the same sum.
    pub fn mixInputVjp(self: *Module, ctx: *Context, r: InputAdjoint) !void {
        const count: usize = try r.shape.values();
        if (r.sources == 0 or r.sources > 8 or r.shape.width > 4096 or
            !std.math.isFinite(r.epsilon) or r.epsilon <= 0) return error.InvalidShape;
        try buffer.validateRegions(7, .{ r.blocks, r.last, r.addend, r.query, r.gamma, r.upstream, r.output }, .{
            (r.sources - 1) * count * 2,                                count * 2, if (r.addend.ptr == 0) 0 else count * 2, @as(usize, r.shape.width) * 4,
            if (r.gamma.ptr == 0) 0 else @as(usize, r.shape.width) * 2, count * 4, r.sources * count * 4,
        }, .{ 2, 2, 2, 4, 2, 4, 4 }, 6);
        try self.program.init(ctx);
        var ptrs = [_]u64{ r.output.ptr, r.blocks.ptr, r.last.ptr, r.addend.ptr, r.query.ptr, r.gamma.ptr, r.upstream.ptr };
        var rows = r.shape.rows;
        var width = r.shape.width;
        var sources = r.sources;
        if (self.training_schedule) |stage| {
            const mixed = try self.trainingMix(ctx, .{ .shape = r.shape, .sources = sources, .blocks = r.blocks, .last = r.last, .addend = r.addend, .queries = r.query, .query_count = 1 }, null, stage.scratch);
            const scores = @as(usize, rows) * sources;
            var planes = stage.scratch;
            const normalized = try takeF32(&planes, count * sources);
            const score_grad = try takeF32(&planes, scores);
            const weights = try takeF32(&planes, scores);
            var incoming = r.upstream;
            if (r.gamma.ptr != 0) {
                var ptr = mixed.ptr;
                var eps = r.epsilon;
                var args = [_]?*anyopaque{ &ptr, &ptrs[6], &ptrs[5], &width, &eps };
                try self.program.launch(ctx, .row_rms_scaled_vjp, rows, 1, reductionThreads(rows), &args);
                incoming = mixed;
            }
            try stage.blas.stridedBatchedF32(ctx.stream, @ptrFromInt(score_grad.ptr), @ptrFromInt(normalized.ptr), @ptrFromInt(incoming.ptr), .{
                .m = sources,
                .n = 1,
                .k = width,
                .batches = rows,
                .transpose_a = true,
                .lda = width,
                .ldb = width,
                .ldc = sources,
                .stride_a = @as(usize, width) * sources,
                .stride_b = width,
                .stride_c = sources,
                .a_elements = normalized.len / 4,
                .b_elements = incoming.len / 4,
                .c_elements = score_grad.len / 4,
            });
            var temp = [_]u64{ score_grad.ptr, weights.ptr, incoming.ptr };
            var scale = 1.0 / @sqrt(@as(f32, @floatFromInt(width)));
            var softmax_args = [_]?*anyopaque{ &temp[0], &temp[1], &sources, &scale };
            try self.program.launch(ctx, .scaled_softmax_vjp, rows, 1, 32, &softmax_args);
            var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &temp[2], &temp[1], &temp[0], &rows, &width, &sources };
            return self.program.launch(ctx, .weighted_source_vjp, rows * sources, 1, reductionThreads(rows * sources), &args);
        }
        var mix_epsilon: f32 = 1e-6;
        var norm_epsilon = r.epsilon;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &ptrs[6], &rows, &width, &sources, &mix_epsilon, &norm_epsilon };
        // The adjoint of the forward `mixRow8` takes, in its order.
        if (row8Threads(width)) |threads| if (self.row8 and row8Enabled() and aligned16(&.{ r.blocks, r.last, r.addend, r.query, r.gamma, r.upstream, r.output }))
            return self.program.launch(ctx, .mix_input_vjp_row8, rows, 1, threads, &args);
        try self.program.launch(ctx, .mix_input_vjp, rows, 1, block_dim, &args);
    }

    pub fn mixPair(self: *Module, ctx: *Context, shape: Shape, first: DeviceBuffer, second: DeviceBuffer, query: DeviceBuffer, destination: DeviceBuffer, message: DeviceBuffer, pair_output: DeviceBuffer) !void {
        const count: usize = try shape.values();
        try buffer.validateRegions(6, .{ first, second, query, destination, message, pair_output }, .{
            count * 2, count * 2, @as(usize, shape.width) * 4, count * 4, count * 4, count * 4,
        }, .{ 2, 2, 4, 4, 4, 2 }, 4);
        try self.program.init(ctx);
        var rows = shape.rows;
        var width = shape.width;
        var epsilon: f32 = 1e-6;
        if (row8Threads(width)) |threads| if (self.row8 and row8Enabled() and aligned16(&.{ first, second, query, destination, message, pair_output })) {
            var rank: u32 = 0;
            var pair_ptrs = [_]u64{ 0, message.ptr, pair_output.ptr, destination.ptr, first.ptr, second.ptr, query.ptr, 0 };
            var pair_args = [_]?*anyopaque{ &pair_ptrs[0], &pair_ptrs[1], &pair_ptrs[2], &pair_ptrs[3], &pair_ptrs[4], &pair_ptrs[5], &pair_ptrs[6], &pair_ptrs[7], &rows, &width, &rank, &epsilon };
            return self.program.launch(ctx, .pair_down_row8, 1, rows, threads, &pair_args);
        };
        var ptrs = [_]u64{ pair_output.ptr, message.ptr, destination.ptr, first.ptr, second.ptr, query.ptr };
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &rows, &width, &epsilon };
        try self.program.launch(ctx, .mix_pair, rows, 1, block_dim, &args);
    }

    pub fn mixThreePairs(self: *Module, ctx: *Context, group: RowGroup, first: DeviceBuffer, second: DeviceBuffer, queries: [3]DeviceBuffer, destination: DeviceBuffer, messages: DeviceBuffer, pairs: DeviceBuffer) !void {
        if (group.width == 0) return error.InvalidShape;
        const row_values: usize = group.width;
        try buffer.validateRegions(8, .{ first, second, queries[0], queries[1], queries[2], destination, messages, pairs }, .{
            row_values * 2,                                    row_values * 2,  row_values * 4,  row_values * 4, row_values * 4,
            (@as(usize, group.stride()) * 2 + row_values) * 4, row_values * 12, row_values * 12,
        }, .{ 2, 2, 4, 4, 4, 4, 4, 2 }, 6);
        try self.program.init(ctx);
        var ptrs = [_]u64{ pairs.ptr, messages.ptr, destination.ptr, first.ptr, second.ptr };
        var query_ptrs = [_]u64{ queries[0].ptr, queries[1].ptr, queries[2].ptr };
        var dest_stride = group.stride();
        var width = group.width;
        var epsilon: f32 = 1e-6;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &dest_stride, &ptrs[3], &ptrs[4], &query_ptrs, &width, &epsilon };
        try self.program.launch(ctx, .mix_three_pairs, 3, 1, block_dim, &args);
    }

    pub fn blend(self: *Module, ctx: *Context, shape: Shape, input: DeviceBuffer, message: DeviceBuffer, gain: DeviceBuffer, forget: DeviceBuffer, gamma: DeviceBuffer, epsilon: f32, output: DeviceBuffer) !void {
        const count: usize = try shape.values();
        if (!std.math.isFinite(epsilon) or epsilon <= 0) return error.InvalidShape;
        try buffer.validateRegions(6, .{ input, message, gain, forget, gamma, output }, .{
            count * 4, count * 4, count * 4, count * 4, @as(usize, shape.width) * 2, count * 2,
        }, .{ 4, 4, 4, 4, 2, 2 }, 5);
        if (self.training_schedule) |stage| {
            const mixed = try stage.scratch.borrowRange(0, count * 4);
            try self.program.init(ctx);
            var ptrs = [_]u64{ mixed.ptr, input.ptr, message.ptr, gain.ptr, forget.ptr };
            var values = count;
            var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &values };
            try self.program.launch(ctx, .training_controller_value, @intCast((count - 1) / 256 + 1), 1, 256, &args);
            return self.trainingNormMixed(ctx, shape, mixed, gamma, epsilon, output);
        }
        try self.program.init(ctx);
        var addresses = [6]u64{ output.ptr, input.ptr, message.ptr, gain.ptr, forget.ptr, gamma.ptr };
        var width = shape.width;
        var eps = epsilon;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &addresses[5], &width, &eps };
        if (row8Threads(width)) |threads| if (self.row8 and row8Enabled() and aligned16(&.{ output, input, message, gain, forget, gamma }))
            return self.program.launch(ctx, .blend_row8, shape.rows, 1, threads, &args);
        const entry: Program.Entry = if (shape.width == 2304 and shape.rows >= 128 and
            ctx.info.compute_major == 12 and ctx.info.compute_minor == 1) .blend_w2304 else .blend;
        try self.program.launch(ctx, entry, shape.rows, 1, block_dim, &args);
    }

    pub const BlendAdjoint = struct {
        shape: Shape,
        input: DeviceBuffer,
        message: DeviceBuffer,
        gain: DeviceBuffer,
        forget: DeviceBuffer,
        gamma: DeviceBuffer,
        epsilon: f32,
        upstream: DeviceBuffer,
        /// F32 input, message, gain, and forget gradients.
        output: [4]DeviceBuffer,
    };

    pub fn blendInputVjp(self: *Module, ctx: *Context, r: BlendAdjoint) !void {
        const bytes = @as(usize, try r.shape.values()) * 4;
        if (!std.math.isFinite(r.epsilon) or r.epsilon <= 0) return error.InvalidShape;
        try buffer.validateRegions(10, [_]DeviceBuffer{ r.input, r.message, r.gain, r.forget, r.gamma, r.upstream } ++ r.output, .{ bytes, bytes, bytes, bytes, @as(usize, r.shape.width) * 2, bytes, bytes, bytes, bytes, bytes }, .{ 4, 4, 4, 4, 2, 4, 4, 4, 4, 4 }, 6);
        var dst = [4]u64{ r.output[0].ptr, r.output[1].ptr, r.output[2].ptr, r.output[3].ptr };
        var src = [6]u64{ r.input.ptr, r.message.ptr, r.gain.ptr, r.forget.ptr, r.gamma.ptr, r.upstream.ptr };
        var width = r.shape.width;
        var epsilon = r.epsilon;
        var args = [_]?*anyopaque{ &dst[0], &dst[1], &dst[2], &dst[3], &src[0], &src[1], &src[2], &src[3], &src[4], &src[5], &width, &epsilon };
        try self.program.init(ctx);
        const training = self.training_schedule != null;
        if (!training) if (row8Threads(width)) |threads| if (self.row8 and row8Enabled() and aligned16(&([_]DeviceBuffer{ r.input, r.message, r.gain, r.forget, r.gamma, r.upstream } ++ r.output)))
            return self.program.launch(ctx, .blend_input_vjp_row8, r.shape.rows, 1, threads, &args);
        try self.program.launch(ctx, if (training) .blend_input_vjp_training else .blend_input_vjp, r.shape.rows, 1, if (training) reductionThreads(r.shape.rows) else block_dim, &args);
    }

    /// Add the adjoints of the two normalized F32 sources. The incoming pair
    /// is interleaved as [rows, 2, width], just like mixPair.
    pub fn accumulatePairInputVjp(self: *Module, ctx: *Context, shape: Shape, input: [2]DeviceBuffer, upstream: DeviceBuffer, output: [2]DeviceBuffer) !void {
        const bytes = @as(usize, try shape.values()) * 4;
        try buffer.validateRegions(5, input ++ [_]DeviceBuffer{upstream} ++ output, .{ bytes, bytes, 2 * bytes, bytes, bytes }, @splat(4), 3);
        var dst = [2]u64{ output[0].ptr, output[1].ptr };
        var src = [3]u64{ input[0].ptr, input[1].ptr, upstream.ptr };
        var width = shape.width;
        var epsilon: f32 = 1e-6;
        var args = [_]?*anyopaque{ &dst[0], &dst[1], &src[0], &src[1], &src[2], &width, &epsilon };
        try self.program.init(ctx);
        const training = self.training_schedule != null;
        if (!training) if (row8Threads(width)) |threads| if (self.row8 and row8Enabled() and aligned16(&(input ++ [_]DeviceBuffer{upstream} ++ output)))
            return self.program.launch(ctx, .pair_input_vjp_row8, shape.rows, 2, threads, &args);
        try self.program.launch(ctx, if (training) .pair_input_vjp_training else .pair_input_vjp, shape.rows, 2, if (training) reductionThreads(shape.rows) else block_dim, &args);
    }

    pub fn blendThree(self: *Module, ctx: *Context, group: RowGroup, destination: DeviceBuffer, messages: DeviceBuffer, gates: DeviceBuffer, gammas: [3]DeviceBuffer, epsilon: f32, output: DeviceBuffer) !void {
        if (group.width == 0 or !std.math.isFinite(epsilon) or epsilon <= 0) return error.InvalidShape;
        const row_values: usize = group.width;
        try buffer.validateRegions(7, .{ destination, messages, gates, gammas[0], gammas[1], gammas[2], output }, .{
            (@as(usize, group.stride()) * 2 + row_values) * 4, row_values * 12, row_values * 24,
            row_values * 2,                                    row_values * 2,  row_values * 2,
            row_values * 6,
        }, .{ 4, 4, 4, 2, 2, 2, 2 }, 6);
        try self.program.init(ctx);
        var ptrs = [_]u64{ output.ptr, destination.ptr, messages.ptr, gates.ptr };
        var gamma_ptrs = [_]u64{ gammas[0].ptr, gammas[1].ptr, gammas[2].ptr };
        var dest_stride = group.stride();
        var width = group.width;
        var eps = epsilon;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &dest_stride, &ptrs[2], &ptrs[3], &gamma_ptrs, &width, &eps };
        try self.program.launch(ctx, .blend_three, 3, 1, block_dim, &args);
    }

    pub fn norm(self: *Module, ctx: *Context, shape: Shape, input: DeviceBuffer, dtype: enum { bf16, f32 }, gamma: DeviceBuffer, epsilon: f32, output: DeviceBuffer) !void {
        const count: usize = try shape.values();
        if (!std.math.isFinite(epsilon) or epsilon <= 0) return error.InvalidShape;
        const input_size: usize = if (dtype == .f32) 4 else 2;
        if (input.ptr % input_size != 0) return error.InvalidShape;
        try buffer.validateRegions(3, .{ input, gamma, output }, .{ count * input_size, @as(usize, shape.width) * 2, count * 2 }, @splat(2), 2);
        if (self.training_schedule != null)
            return self.trainingPlainNorm(ctx, shape, input, dtype == .f32, gamma, .{}, 0, epsilon, output);
        try self.program.init(ctx);
        var addresses = [3]u64{ output.ptr, input.ptr, gamma.ptr };
        var width = shape.width;
        var input_f32: u32 = @intFromBool(dtype == .f32);
        var eps = epsilon;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &width, &input_f32, &eps };
        try self.program.launch(ctx, .norm, shape.rows, 1, block_dim, &args);
    }

    pub fn gatherNorm(self: *Module, ctx: *Context, shape: Shape, table: DeviceBuffer, table_rows: u32, ids: DeviceBuffer, gamma: DeviceBuffer, epsilon: f32, output: DeviceBuffer) !void {
        const count: usize = try shape.values();
        if (table_rows == 0 or !std.math.isFinite(epsilon) or epsilon <= 0) return error.InvalidShape;
        const row_bytes = @as(usize, shape.width) * @sizeOf(u16);
        try buffer.validateRegions(4, .{ table, ids, gamma, output }, .{
            try std.math.mul(usize, table_rows, row_bytes), @as(usize, shape.rows) * @sizeOf(u32), row_bytes, count * @sizeOf(u16),
        }, .{ 2, 4, 2, 2 }, 3);
        if (self.training_schedule != null)
            return self.trainingPlainNorm(ctx, shape, table, false, gamma, ids, table_rows, epsilon, output);
        try self.program.init(ctx);
        var addresses = [_]u64{ output.ptr, table.ptr, ids.ptr, gamma.ptr };
        var width = shape.width;
        var rows = table_rows;
        var eps = epsilon;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &width, &rows, &eps };
        try self.program.launch(ctx, .gather_norm, shape.rows, 1, block_dim, &args);
    }

    pub fn sum(self: *Module, ctx: *Context, shape: Shape, previous: DeviceBuffer, a: DeviceBuffer, b: DeviceBuffer, output: DeviceBuffer) !void {
        var count = try shape.values();
        const bytes = @as(usize, count) * 2;
        // The kernel reads each element before storing it, including when the
        // destination is the previous partial block.
        const alias_previous = previous.ptr == output.ptr;
        if (alias_previous and previous.len < bytes) return error.InvalidShape;
        try buffer.validateRegions(4, .{ previous, a, b, output }, .{ if (previous.ptr == 0 or alias_previous) 0 else bytes, bytes, bytes, bytes }, @splat(2), 3);
        try self.program.init(ctx);
        var addresses = [4]u64{ output.ptr, previous.ptr, a.ptr, b.ptr };
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &count };
        try self.program.launch(ctx, .sum, std.math.divCeil(u32, count, block_dim) catch unreachable, 1, block_dim, &args);
    }

    pub fn softcap(self: *Module, ctx: *Context, logits: DeviceBuffer, values: u32, cap: f32) !void {
        if (values == 0 or !std.math.isFinite(cap) or cap <= 0) return error.InvalidShape;
        try buffer.validateRegions(1, .{logits}, .{@as(usize, values) * 4}, .{4}, 0);
        try self.program.init(ctx);
        var dst = logits.ptr;
        var count = values;
        var limit = cap;
        var args = [_]?*anyopaque{ &dst, &count, &limit };
        try self.program.launch(ctx, .softcap, std.math.divCeil(u32, count, block_dim) catch unreachable, 1, block_dim, &args);
    }
};
