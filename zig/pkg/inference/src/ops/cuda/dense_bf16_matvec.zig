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
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.dense_bf16_matvec).image;
}, catalog.dense_bf16_matvec_entries);
const threads = 128;
const stream_threads = 64;
const tile_values = 256;
const tiles_per_block = threads / 32;
const Result = enum { bf16, f32 };
const shortlist_width = 2304;
const shortlist_warps = 8;
const shortlist_threads = shortlist_warps * 32;
const norm_bytes = 16;

const ShortlistPointers = extern struct { low: u64, bounds: u64 };

pub const Shortlist = struct {
    storage: DeviceBuffer = .{},
    rows: u32 = 0,

    pub fn deinit(self: *Shortlist, ctx: *Context) void {
        self.storage.free(ctx);
        self.* = .{};
    }

    fn pointers(self: Shortlist) ShortlistPointers {
        const elements = @as(usize, self.rows) * shortlist_width;
        const base = self.storage.ptr;
        return .{ .low = base, .bounds = base + elements / 2 };
    }

    fn blocks(self: Shortlist) u32 {
        return (self.rows - 1) / shortlist_warps + 1;
    }

    pub fn workspaceBytes(self: Shortlist) usize {
        if (self.rows == 0) return 0;
        return self.partialsOffset() + @as(usize, self.blocks()) * 8;
    }

    fn partialsOffset(self: Shortlist) usize {
        return std.mem.alignForward(usize, shortlist_width + norm_bytes + 8 + @as(usize, self.rows) * 4, 8);
    }
};

pub const PackedPointers = extern struct {
    low: u64,
    high: u64,
    tiles: u64,
    spill: u64,
};

const Int8Pointers = extern struct { codes: u64, scales: u64 };
const Q8BlockPointers = extern struct { first: u64, second: u64, scales: u64 };
/// `q8_blocks` is the GGUF Q8_0 arithmetic (32 INT8 codes per F16 scale)
/// and the only resident copy: prefill restores BF16 products through
/// `restoreBf16`.
pub const PackMode = enum { lossless_bf16, int8, q8_blocks };
const q8_block_values = 32;

const InputSegments = extern struct {
    first: u64,
    second: u64,
    third: u64,
    first_end: u32,
    second_end: u32,
};

pub const Packed = struct {
    storage: DeviceBuffer = .{},
    k: u32 = 0,
    n: u32 = 0,
    lanes_per_row: u32 = 32,
    mode: PackMode = .lossless_bf16,

    pub fn deinit(self: *Packed, ctx: *Context) void {
        self.storage.free(ctx);
        self.* = .{};
    }

    fn spillOffset(elements: usize) usize {
        return std.mem.alignForward(usize, elements + elements / 2 + elements / tile_values * 4, 16);
    }

    pub fn pointers(self: Packed, first_row: u32) PackedPointers {
        const elements = @as(usize, self.k) * self.n;
        const offset = @as(usize, self.k) * first_row;
        const base = self.storage.ptr;
        return .{
            .low = base + offset,
            .high = base + elements + offset / 2,
            .tiles = base + elements + elements / 2 + offset / tile_values * 4,
            .spill = base + spillOffset(elements),
        };
    }

    fn q8Pointers(self: Packed, first_row: u32) Q8BlockPointers {
        const elements = @as(usize, self.k) * self.n;
        const blocks = @as(usize, self.k) / q8_block_values * first_row;
        return .{
            .first = self.storage.ptr + blocks * 16,
            .second = self.storage.ptr + elements / 2 + blocks * 16,
            .scales = self.storage.ptr + elements + blocks * 2,
        };
    }

    fn int8Pointers(self: Packed, first_row: u32) Int8Pointers {
        const elements = @as(usize, self.k) * self.n;
        const offset = @as(usize, self.k) * first_row;
        return .{
            .codes = self.storage.ptr + offset,
            .scales = self.storage.ptr + elements + offset / tile_values * @sizeOf(f32),
        };
    }
};

const PackedSlice = struct { matrix: Packed, first_row: u32 };
const Weight = union(enum) { raw: DeviceBuffer, encoded: PackedSlice };

fn supported(ctx: *Context) bool {
    return ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1;
}

pub const Module = struct {
    pub const Entry = Program.Entry;
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    /// The packed BF16 matrix remains the source for all final scores.
    pub fn tryPrepareShortlist(self: *Module, ctx: *Context, raw: DeviceBuffer, exact: Packed) !Shortlist {
        if (!supported(ctx) or exact.storage.ptr == 0 or exact.k != shortlist_width or exact.lanes_per_row != 32) return .{};
        const n = exact.n;
        if (n < 1024) return .{};
        const elements = @as(usize, n) * shortlist_width;
        try buffer.validateRegions(1, .{raw}, .{elements * 2}, .{16}, 1);
        var shortlist: Shortlist = .{
            .storage = DeviceBuffer.allocWithPurpose(ctx, elements / 2 + @as(usize, n) * norm_bytes, .model_cache) catch |err| switch (err) {
                error.CudaMemoryLimitExceeded => return .{},
                else => return err,
            },
            .rows = n,
        };
        errdefer shortlist.deinit(ctx);
        var flag = try DeviceBuffer.allocWithPurpose(ctx, 4, .command_workspace);
        defer flag.free(ctx);
        var host = try buffer.HostBuffer.alloc(ctx, 4);
        defer host.free(ctx);
        errdefer ctx.synchronize() catch {};
        @memset(host.bytes(), 0);
        try flag.copyFromHost(ctx, host.constBytes());
        try self.program.init(ctx);
        var raw_address = raw.ptr;
        var weights = shortlist.pointers();
        var args = [_]?*anyopaque{ &raw_address, &weights, &flag.ptr };
        try self.program.launch(ctx, .pack_shortlist, n, 1, threads, &args);
        try flag.copyToHost(ctx, host.bytes());
        try ctx.synchronize();
        if (std.mem.readInt(u32, host.constBytes()[0..4], .little) != 0) shortlist.deinit(ctx);
        return shortlist;
    }

    pub fn runGreedy(self: *Module, ctx: *Context, input: DeviceBuffer, exact: Packed, shortlist: Shortlist, scratch: DeviceBuffer, result: []u8, cap: f32) !void {
        if (!supported(ctx) or exact.k != shortlist_width or exact.lanes_per_row != 32 or shortlist.rows == 0 or
            shortlist.rows != exact.n or result.len != 4 or !std.math.isFinite(cap) or cap < 0x1p-16 or cap > 0x1p16)
            return error.InvalidShape;
        try buffer.validateRegions(4, .{ input, exact.storage, shortlist.storage, scratch }, .{
            shortlist_width * 2, exact.storage.len, shortlist.storage.len, shortlist.workspaceBytes(),
        }, .{ 16, 16, 16, 16 }, 3);
        try self.program.init(ctx);
        var n = shortlist.rows;
        var blocks = shortlist.blocks();
        var refine_blocks = (n - 1) / shortlist_threads + 1;
        var limit = cap;
        var exact_weights = exact.pointers(0);
        var coarse_weights = shortlist.pointers();
        var activation = input.ptr;
        var quantized = scratch.ptr;
        var norms = quantized + shortlist_width;
        var cutoff = norms + norm_bytes;
        var index = cutoff + 4;
        var upper = index + 4;
        var partials = scratch.ptr + shortlist.partialsOffset();
        var quantize_args = [_]?*anyopaque{ &activation, &quantized, &norms };
        try self.program.launch(ctx, .quantize_shortlist, 1, 1, threads, &quantize_args);
        var bound_args = [_]?*anyopaque{ &upper, &partials, &quantized, &norms, &coarse_weights, &n };
        try self.program.launch(ctx, .shortlist_bounds, blocks, 1, shortlist_threads, &bound_args);
        var seed_args = [_]?*anyopaque{ &cutoff, &partials, &blocks, &activation, &exact_weights, &limit };
        try self.program.launch(ctx, .shortlist_seed, 1, 1, shortlist_threads, &seed_args);
        var refine_args = [_]?*anyopaque{ &partials, &activation, &exact_weights, &upper, &cutoff, &n, &limit };
        try self.program.launch(ctx, .shortlist_refine, refine_blocks, 1, shortlist_threads, &refine_args);
        var index_args = [_]?*anyopaque{ &index, &partials, &refine_blocks };
        try self.program.launch(ctx, .greedy_index, 1, 1, shortlist_threads, &index_args);
        const chosen: DeviceBuffer = .{ .ptr = index, .len = 4, .borrowed = true };
        try chosen.copyToHost(ctx, result);
    }

    /// Repack immutable row-major BF16 weights. The source remains available
    /// to cuBLAS and other customers of the raw layout.
    pub fn tryPack(self: *Module, ctx: *Context, raw: DeviceBuffer, k: u32, n: u32, result: Result) !Packed {
        if (!supported(ctx) or (k != 2304 and k != 3072 and !(k == 2048 and result == .f32)) or n < 1024) return .{};
        var lanes: u32 = if (result == .f32) 32 else if (k == 2304) 8 else 16;
        if (n % (32 / lanes) != 0) return .{};
        const elements = @as(usize, k) * n;
        const raw_bytes = elements * 2;
        if (raw.ptr == 0 or raw.ptr % 16 != 0 or raw.len < raw_bytes) return error.InvalidShape;
        var tiles = std.math.cast(u32, elements / tile_values) orelse return error.InvalidShape;
        const blocks = (tiles - 1) / tiles_per_block + 1;
        var host = try buffer.HostBuffer.alloc(ctx, 4);
        defer host.free(ctx);
        var count = try DeviceBuffer.allocWithPurpose(ctx, 4, .command_workspace);
        defer count.free(ctx);
        errdefer ctx.synchronize() catch {};
        try self.program.init(ctx);
        @memset(host.bytes(), 0);
        try count.copyFromHost(ctx, host.constBytes());
        var pointers = [_]u64{ raw.ptr, count.ptr };
        var count_args = [_]?*anyopaque{ &pointers[0], &tiles, &pointers[1] };
        try self.program.launch(ctx, if (k == 2048) .count_adaptive_spills else .count_spills, blocks, 1, threads, &count_args);
        try count.copyToHost(ctx, host.bytes());
        try ctx.synchronize();
        var spill_count = std.mem.readInt(u32, host.constBytes()[0..4], .little);
        if (spill_count > tiles) return error.InvalidCudaState;
        const packed_bytes = Packed.spillOffset(elements) + @as(usize, spill_count) * tile_values * 2;
        if (packed_bytes >= raw_bytes - raw_bytes / 16) return .{};
        var matrix: Packed = .{
            .storage = DeviceBuffer.allocWithPurpose(ctx, packed_bytes, .model_cache) catch |err| switch (err) {
                error.CudaMemoryLimitExceeded => return .{},
                else => return err,
            },
            .k = k,
            .n = n,
            .lanes_per_row = lanes,
        };
        errdefer matrix.deinit(ctx);
        errdefer ctx.synchronize() catch {};
        @memset(host.bytes(), 0);
        try count.copyFromHost(ctx, host.constBytes());
        var encoded = matrix.pointers(0);
        var row_vectors = k / 8;
        var pack_args = [_]?*anyopaque{ &pointers[0], &encoded, &tiles, &pointers[1], &spill_count, &row_vectors, &lanes };
        try self.program.launch(ctx, if (k == 2048) .pack_adaptive else .pack, blocks, 1, threads, &pack_args);
        try count.copyToHost(ctx, host.bytes());
        try ctx.synchronize();
        if (std.mem.readInt(u32, host.constBytes()[0..4], .little) != spill_count) return error.InvalidCudaState;
        return matrix;
    }

    pub fn tryRun(self: *Module, ctx: *Context, dst: DeviceBuffer, input: DeviceBuffer, weight: DeviceBuffer, k: u32, n: u32, result: Result) !bool {
        return self.run(ctx, dst, input, .{ .raw = weight }, k, n, result);
    }

    pub fn tryPackInt8(self: *Module, ctx: *Context, raw: DeviceBuffer, k: u32, n: u32) !Packed {
        if (!supported(ctx) or ctx.info.compute_minor != 1 or n < 1024 or (k != 2304 and k != 3072))
            return .{};
        var lanes: u32 = if (k == 2304) 8 else 16;
        if (n % (32 / lanes) != 0) return .{};
        const elements = @as(usize, k) * n;
        try buffer.validateRegions(1, .{raw}, .{elements * 2}, .{16}, 1);
        const tiles = std.math.cast(u32, elements / tile_values) orelse return error.InvalidShape;
        var matrix: Packed = .{
            .storage = try DeviceBuffer.allocWithPurpose(ctx, elements + @as(usize, tiles) * @sizeOf(f32), .model_cache),
            .k = k,
            .n = n,
            .lanes_per_row = lanes,
            .mode = .int8,
        };
        errdefer matrix.deinit(ctx);
        var invalid = try DeviceBuffer.allocWithPurpose(ctx, 4, .command_workspace);
        defer invalid.free(ctx);
        var host = try buffer.HostBuffer.alloc(ctx, 4);
        defer host.free(ctx);
        errdefer ctx.synchronize() catch {};
        @memset(host.bytes(), 0);
        try invalid.copyFromHost(ctx, host.constBytes());
        try self.program.init(ctx);
        var raw_address = raw.ptr;
        var codes = matrix.int8Pointers(0);
        var rows = n;
        var width = k;
        var args = [_]?*anyopaque{ &raw_address, &codes, &rows, &width, &lanes, &invalid.ptr };
        try self.program.launch(ctx, .pack_int8, (tiles - 1) / tiles_per_block + 1, 1, threads, &args);
        try invalid.copyToHost(ctx, host.bytes());
        try ctx.synchronize();
        if (std.mem.readInt(u32, host.bytes()[0..4], .little) != 0) return error.InvalidMatvecWeight;
        return matrix;
    }

    /// Quantize row-major BF16 weights to Q8 blocks in the matvec's packet
    /// order. Fails on non-finite weights or a scale F16 cannot hold.
    pub fn tryPackQ8Blocks(self: *Module, ctx: *Context, raw: DeviceBuffer, k: u32, n: u32) !Packed {
        if (!supported(ctx) or n < 1024 or (k != 2304 and k != 3072)) return .{};
        return self.packBlocks(ctx, raw, k, n, if (k == 2304) 8 else 16);
    }

    // The dot-product schedule assigns whole output groups to each warp.
    // Its interleaving differs from the BF16-input schedule above.
    pub fn tryPackQ8Dot(self: *Module, ctx: *Context, raw: DeviceBuffer, k: u32, n: u32) !Packed {
        if (!supported(ctx)) return .{};
        return self.packBlocks(ctx, raw, k, n, dotLanes(k, n) orelse return .{});
    }

    fn packBlocks(self: *Module, ctx: *Context, raw: DeviceBuffer, k: u32, n: u32, lanes: u32) !Packed {
        if (n % (32 / lanes) != 0) return .{};
        const elements = @as(usize, k) * n;
        try buffer.validateRegions(1, .{raw}, .{elements * 2}, .{16}, 1);
        const blocks = std.math.cast(u32, elements / q8_block_values) orelse return error.InvalidShape;
        var matrix: Packed = .{
            .storage = try DeviceBuffer.allocWithPurpose(ctx, elements + @as(usize, blocks) * 2, .model_cache),
            .k = k,
            .n = n,
            .lanes_per_row = lanes,
            .mode = .q8_blocks,
        };
        errdefer matrix.deinit(ctx);
        var invalid = try DeviceBuffer.allocWithPurpose(ctx, 4, .command_workspace);
        defer invalid.free(ctx);
        var host = try buffer.HostBuffer.alloc(ctx, 4);
        defer host.free(ctx);
        errdefer ctx.synchronize() catch {};
        @memset(host.bytes(), 0);
        try invalid.copyFromHost(ctx, host.constBytes());
        try self.program.init(ctx);
        var raw_address = raw.ptr;
        var weights = matrix.q8Pointers(0);
        var rows = n;
        var width = k;
        var lane_count = lanes;
        var args = [_]?*anyopaque{ &raw_address, &weights, &rows, &width, &lane_count, &invalid.ptr };
        try self.program.launch(ctx, .pack_q8_blocks, (blocks - 1) / threads + 1, 1, threads, &args);
        try invalid.copyToHost(ctx, host.bytes());
        try ctx.synchronize();
        if (std.mem.readInt(u32, host.bytes()[0..4], .little) != 0) return error.InvalidMatvecWeight;
        return matrix;
    }

    pub fn dotLanes(k: u32, n: u32) ?u32 {
        if (n == 0 or n > std.math.maxInt(u32) / 4) return null;
        const lanes: u32 = switch (k) {
            256 => 8,
            2048, 4096, 8192 => 32,
            else => return null,
        };
        if (n % (32 / lanes) != 0 or @as(u64, n) * k / q8_block_values > std.math.maxInt(u32)) return null;
        return lanes;
    }

    /// Row-major symmetric I8 activations, one F32 scale per 32 values.
    /// One to four rows share weights while keeping the same reduction tree.
    pub fn runQ8Dot(self: *Module, ctx: *Context, matrix: Packed, n: u32, codes: DeviceBuffer, scales: DeviceBuffer, dst: DeviceBuffer, rows: u32) !void {
        const lanes = dotLanes(matrix.k, matrix.n) orelse return error.InvalidShape;
        if (n == 0 or n > matrix.n or n % (32 / lanes) != 0 or rows == 0 or rows > 4 or matrix.mode != .q8_blocks or matrix.lanes_per_row != lanes) return error.InvalidShape;
        const blocks = matrix.k / q8_block_values;
        try buffer.validateRegions(4, .{ matrix.storage, codes, scales, dst }, .{
            @as(usize, matrix.n) * blocks * 34, rows * matrix.k, rows * blocks * 4, @as(usize, rows) * n * 4,
        }, .{ 16, 16, 4, 4 }, 3);
        var weights = matrix.q8Pointers(0);
        var addresses = [_]u64{ codes.ptr, scales.ptr, dst.ptr };
        var shape = [_]u32{ n, blocks, rows };
        var args = [_]?*anyopaque{ &weights, &addresses[0], &addresses[1], &addresses[2], &shape[0], &shape[1], &shape[2] };
        const outputs = threads / lanes;
        try self.program.launch(ctx, .q8_blocks_dp4a_rows_f32, (n - 1) / outputs + 1, 1, threads, &args);
    }

    /// Write rows [first_row, first_row + rows) of a Q8 block matrix to `dst`
    /// as row-major BF16 products of code and scale.
    pub fn restoreBf16(self: *Module, ctx: *Context, dst: DeviceBuffer, matrix: Packed, first_row: u32, rows: u32) !void {
        if (matrix.mode != .q8_blocks or matrix.storage.ptr == 0 or rows == 0) return error.InvalidShape;
        if (first_row > matrix.n or rows > matrix.n - first_row) return error.InvalidShape;
        const bytes = @as(usize, rows) * matrix.k * 2;
        try buffer.validateRegions(1, .{dst}, .{bytes}, .{16}, 1);
        try self.program.init(ctx);
        var weights = matrix.q8Pointers(0);
        var address = dst.ptr;
        var first = first_row;
        var count = rows;
        var k = matrix.k;
        var lanes = matrix.lanes_per_row;
        const blocks = @as(u32, @intCast(@as(usize, rows) * matrix.k / q8_block_values));
        var args = [_]?*anyopaque{ &weights, &address, &first, &count, &k, &lanes };
        try self.program.launch(ctx, .restore_q8_blocks, (blocks - 1) / threads + 1, 1, threads, &args);
    }

    pub fn runThreeF32x64(self: *Module, ctx: *Context, dst: DeviceBuffer, input: DeviceBuffer, weights: [3]DeviceBuffer, n: u32) !void {
        if (!supported(ctx) or n == 0) return error.InvalidShape;
        const row_bytes = 64 * 2;
        const weight_bytes = @as(usize, n) * row_bytes;
        try buffer.validateRegions(5, .{ input, weights[0], weights[1], weights[2], dst }, .{
            row_bytes * 3, weight_bytes, weight_bytes, weight_bytes, @as(usize, n) * 12,
        }, .{ 16, 16, 16, 16, 4 }, 4);
        try self.program.init(ctx);
        var addresses = [_]u64{ dst.ptr, input.ptr };
        var weight_ptrs = [_]u64{ weights[0].ptr, weights[1].ptr, weights[2].ptr };
        var count = n;
        const columns = threads / 4;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &weight_ptrs, &count };
        try self.program.launch(ctx, .three_f32_64, (n - 1) / columns + 1, 3, threads, &args);
    }

    pub fn tryRunPacked(self: *Module, ctx: *Context, dst: DeviceBuffer, input: DeviceBuffer, matrix: Packed, first_row: u32, n: u32, result: Result) !bool {
        if (matrix.storage.ptr == 0) return false;
        if (matrix.mode != .lossless_bf16 and result != .bf16) return false;
        if (first_row > matrix.n or n > matrix.n - first_row) return error.InvalidShape;
        const expected_lanes: u32 = if (result == .f32) 32 else if (matrix.k == 2304) 8 else 16;
        if (matrix.lanes_per_row != expected_lanes or first_row % (32 / expected_lanes) != 0) return false;
        return self.run(ctx, dst, input, .{ .encoded = .{ .matrix = matrix, .first_row = first_row } }, matrix.k, n, result);
    }

    pub fn tryRunPackedBatch(self: *Module, ctx: *Context, dst: DeviceBuffer, input: DeviceBuffer, matrix: Packed, rows: u32) !bool {
        if (!supported(ctx) or matrix.storage.ptr == 0 or matrix.mode == .int8 or
            matrix.k != 3072 or matrix.lanes_per_row != 16 or matrix.n < 1024 or rows < 2 or rows > 4)
            return false;
        try buffer.validateRegions(3, .{ input, matrix.storage, dst }, .{
            @as(usize, rows) * matrix.k * 2, matrix.storage.len, @as(usize, rows) * matrix.n * 2,
        }, .{ 16, 16, 2 }, 2);
        try self.program.init(ctx);
        var output_address = dst.ptr;
        var input_address = input.ptr;
        var encoded = matrix.pointers(0);
        var encoded_q8 = matrix.q8Pointers(0);
        const q8 = matrix.mode == .q8_blocks;
        var n = matrix.n;
        var count = rows;
        const columns = threads / 16;
        var args = [_]?*anyopaque{ &output_address, &input_address, if (q8) @ptrCast(&encoded_q8) else @ptrCast(&encoded), &n, &count };
        try self.program.launch(ctx, if (q8) .packed_q8_batch_bf16_3072 else .packed_batch_bf16_3072, (n - 1) / columns + 1, 1, threads, &args);
        return true;
    }

    pub fn tryRunSegmented(self: *Module, ctx: *Context, dst: DeviceBuffer, inputs: [3]DeviceBuffer, matrix: Packed, output_widths: [3]u32) !bool {
        if (!supported(ctx) or matrix.storage.ptr == 0 or matrix.k != 2304 or matrix.lanes_per_row != 8) return false;
        const second_end = try std.math.add(u32, output_widths[0], output_widths[1]);
        var n = try std.math.add(u32, second_end, output_widths[2]);
        if (n != matrix.n or output_widths[0] == 0 or output_widths[1] == 0 or output_widths[2] == 0) return error.InvalidShape;
        const input_bytes = @as(usize, matrix.k) * 2;
        try buffer.validateRegions(5, inputs ++ .{ matrix.storage, dst }, .{
            input_bytes, input_bytes, input_bytes, matrix.storage.len, @as(usize, n) * 2,
        }, .{ 16, 16, 16, 16, 2 }, 4);
        try self.program.init(ctx);
        var address = dst.ptr;
        var encoded = matrix.pointers(0);
        var segments: InputSegments = .{
            .first = inputs[0].ptr,
            .second = inputs[1].ptr,
            .third = inputs[2].ptr,
            .first_end = output_widths[0],
            .second_end = second_end,
        };
        const stream = ctx.info.compute_minor == 1;
        const q8 = matrix.mode == .q8_blocks;
        const block_threads: u32 = if (stream and !q8) stream_threads else threads;
        const columns = block_threads / 8;
        const entry: Program.Entry = switch (matrix.mode) {
            .int8 => .segmented_int8_bf16_2304,
            .q8_blocks => .segmented_q8_bf16_2304,
            .lossless_bf16 => if (stream) .segmented_stream_bf16_2304 else .segmented_bf16_2304,
        };
        var encoded_int8 = matrix.int8Pointers(0);
        var encoded_q8 = matrix.q8Pointers(0);
        const weights: *anyopaque = switch (matrix.mode) {
            .int8 => &encoded_int8,
            .q8_blocks => &encoded_q8,
            .lossless_bf16 => &encoded,
        };
        var args = [_]?*anyopaque{ &address, &segments, weights, &n };
        try self.program.launch(ctx, entry, (n - 1) / columns + 1, 1, block_threads, &args);
        return true;
    }

    fn run(self: *Module, ctx: *Context, dst: DeviceBuffer, input: DeviceBuffer, weight: Weight, k: u32, n: u32, result: Result) !bool {
        if (!supported(ctx) or n < 1024 or input.ptr % 16 != 0) return false;
        const int8 = weight == .encoded and weight.encoded.matrix.mode == .int8;
        const q8 = weight == .encoded and weight.encoded.matrix.mode == .q8_blocks;
        const stream = result == .bf16 and weight == .encoded and ctx.info.compute_minor == 1 and !q8;
        const block_threads: u32 = if (stream) stream_threads else threads;
        const entry: Program.Entry = switch (result) {
            .f32 => if (k == 64 and weight == .raw) .f32_64 else if (k == 2304 and n >= 32768)
                if (weight == .encoded) .packed_f32_2304 else .f32_2304
            else
                return false,
            .bf16 => switch (k) {
                2304 => if (q8) .packed_q8_bf16_2304 else if (int8) .packed_int8_bf16_2304 else if (stream) .packed_stream_bf16_2304 else if (weight == .encoded) .packed_bf16_2304 else .bf16_2304,
                3072 => if (q8) .packed_q8_bf16_3072 else if (int8) .packed_int8_bf16_3072 else if (stream) .packed_stream_bf16_3072 else if (weight == .encoded) .packed_bf16_3072 else .bf16_3072,
                else => return false,
            },
        };
        const lanes: u32 = switch (entry) {
            .f32_2304, .packed_f32_2304 => 32,
            .f32_64 => 4,
            .bf16_2304, .packed_bf16_2304, .packed_stream_bf16_2304, .packed_int8_bf16_2304, .packed_q8_bf16_2304 => 8,
            .bf16_3072, .packed_bf16_3072, .packed_stream_bf16_3072, .packed_int8_bf16_3072, .packed_q8_bf16_3072 => 16,
            else => unreachable,
        };
        const columns = block_threads / lanes;
        const input_bytes = @as(usize, k) * 2;
        const output_bytes: usize = if (result == .bf16) 2 else 4;
        if (dst.ptr % output_bytes != 0) return error.InvalidShape;
        const backing, const bytes = switch (weight) {
            .raw => |raw| .{ raw, @as(usize, n) * input_bytes },
            .encoded => |slice| .{ slice.matrix.storage, slice.matrix.storage.len },
        };
        if (backing.ptr % 16 != 0) return false;
        try buffer.validateRegions(3, .{ input, backing, dst }, .{ input_bytes, bytes, @as(usize, n) * output_bytes }, .{ 16, 16, 2 }, 2);
        try self.program.init(ctx);
        var addresses = [_]u64{ dst.ptr, input.ptr, backing.ptr };
        var encoded: PackedPointers = if (weight == .encoded) weight.encoded.matrix.pointers(weight.encoded.first_row) else undefined;
        var encoded_int8: Int8Pointers = if (int8) weight.encoded.matrix.int8Pointers(weight.encoded.first_row) else undefined;
        var encoded_q8: Q8BlockPointers = if (q8) weight.encoded.matrix.q8Pointers(weight.encoded.first_row) else undefined;
        const argument: *anyopaque = if (q8) &encoded_q8 else if (int8) &encoded_int8 else if (weight == .encoded) &encoded else &addresses[2];
        var count = n;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], argument, &count };
        try self.program.launch(ctx, entry, (n - 1) / columns + 1, 1, block_threads, &args);
        return true;
    }
};
