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

//! Grouped-query flash attention for head widths 256 and 512
//! (`unmasked_gqa_flash.cu`): token-major F32 queries, F16 key and value rows
//! (contiguous or in 16-row pages), F32 output. Unmasked, every query row
//! sees every key (a square segment, or query rows over a longer key span);
//! causal, each row sees the keys up to its position, optionally the last
//! `window` of them. The program is PTX for
//! compute 8.0 (cp.async, ldmatrix, m16n8k16), so the driver compiles it for
//! the device at load.

const std = @import("std");
const context = @import("context.zig");
const driver = @import("driver.zig");
const Buffer = @import("buffer.zig").DeviceBuffer;

const Width = struct {
    dim: usize,
    entry: [:0]const u8,
    /// Query rows (or row, head pairs) a CTA takes.
    tile: usize,
    threads: c_uint,
    shared_bytes: usize,
    /// Width 512 packs the query heads of a KV head into a CTA's rows.
    packs_heads: bool,
};

/// Width 512 with 64 rows (row, query head pairs) a CTA over sixteen warps:
/// the same per-row arithmetic, so outputs are bit-identical, and each staged
/// key and value tile serves twice the rows. Taken where the 64-row CTAs still
/// fill `wide_rows_waves` waves of the device's multiprocessors.
pub const wide_rows: Width = .{ .dim = 512, .entry = "antfly_unmasked_gqa_flash_hd512_r64_f16kv_f32", .tile = 64, .threads = 512, .shared_bytes = 2 * 2 * 16 * (512 + 8) * @sizeOf(u16) + 4 * 4 * 256 * @sizeOf(f32), .packs_heads = true };
pub const wide_rows_waves: usize = 3;

/// Whether a width-512 launch of `pairs` rows a KV head over `kv_heads` KV
/// heads takes the 64-row entry on a device of `multiprocessors`.
pub fn takesWideRows(pairs: usize, kv_heads: usize, multiprocessors: i32) bool {
    if (multiprocessors <= 0) return false;
    const ctas = (std.math.divCeil(usize, pairs, wide_rows.tile) catch unreachable) * kv_heads;
    return ctas >= wide_rows_waves * @as(usize, @intCast(multiprocessors));
}

pub const widths = [_]Width{
    // Two stages of 32 key rows and 32 value rows, 264 halves a row.
    .{ .dim = 256, .entry = "antfly_unmasked_gqa_flash_hd256_f16kv_f32", .tile = 128, .threads = 256, .shared_bytes = 2 * 2 * 32 * (256 + 8) * @sizeOf(u16), .packs_heads = false },
    // Two stages of 16 key and 16 value rows of 520 halves, and the
    // 2 x 4 partial score planes of 16 x 16 F32.
    .{ .dim = 512, .entry = "antfly_unmasked_gqa_flash_hd512_f16kv_f32", .tile = 32, .threads = 256, .shared_bytes = 2 * 2 * 16 * (512 + 8) * @sizeOf(u16) + 2 * 4 * 256 * @sizeOf(f32), .packs_heads = true },
};

fn widthIndex(dim: usize) ?usize {
    for (widths, 0..) |width, i| if (width.dim == dim) return i;
    return null;
}

pub fn supported(major: i32, driver_version: i32, heads: usize, kv_heads: usize, dim: usize) bool {
    return major >= 8 and driver_version >= 13000 and widthIndex(dim) != null and kv_heads != 0 and heads % kv_heads == 0 and
        heads <= std.math.maxInt(u16);
}

pub const Module = struct {
    module: driver.CUmodule = null,
    functions: [widths.len]driver.CUfunction = @splat(null),
    /// The ranged F16-query, BF16-output entries, by width.
    compact_functions: [widths.len]driver.CUfunction = @splat(null),
    convert: driver.CUfunction = null,
    wide_rows_function: driver.CUfunction = null,
    /// Tests only: force (true) or refuse (false) the 64-row entry.
    wide_rows_override: ?bool = null,
    calls: usize = 0,
    wide_rows_calls: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        if (self.module != null) {
            ctx.makeCurrent() catch {};
            _ = ctx.driver.fns.cuModuleUnload(self.module);
            self.* = .{};
        }
    }

    /// Head-major F32 rows [kv_heads][rows][width] into token-major F16 rows
    /// of `kv_heads * width` at token row `first` of `dst`.
    pub fn headMajorToTokenF16(self: *Module, ctx: *context.CudaContext, dst: Buffer, src: Buffer, rows: usize, kv_heads: usize, width: usize, first: usize) !void {
        if (rows == 0) return;
        if (width % 8 != 0 or kv_heads == 0 or rows > std.math.maxInt(u32) or first > std.math.maxInt(u32) - rows) return error.InvalidShape;
        const count = try std.math.mul(usize, rows, kv_heads * width);
        if (src.len < count * @sizeOf(f32) or dst.len < try std.math.mul(usize, first + rows, kv_heads * width * @sizeOf(u16)) or
            (src.ptr | dst.ptr) % 16 != 0) return error.InvalidShape;
        try ctx.makeCurrent();
        try self.ensureModule(ctx);
        if (self.convert == null) try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(&self.convert, self.module, "antfly_head_major_f32_to_token_f16"));
        var out = dst.ptr;
        var in = src.ptr;
        var n: u32 = @intCast(rows);
        var h: u32 = @intCast(kv_heads);
        var w: u32 = @intCast(width);
        var f: u32 = @intCast(first);
        var args = [_]?*anyopaque{ &out, &in, &n, &h, &w, &f };
        const blocks: c_uint = @intCast(std.math.divCeil(usize, rows * width / 8, 256) catch unreachable);
        try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(self.convert, blocks, @intCast(kv_heads), 1, 256, 1, 1, 0, ctx.stream, &args, null));
        ctx.noteKernelLaunch();
    }

    fn ensureModule(self: *Module, ctx: *context.CudaContext) !void {
        if (self.module != null) return;
        var loaded: driver.CUmodule = null;
        const image = @import("embedded_module.zig").profile(@import("../../tile/cuda_standalone.zig").unmasked_gqa_flash).image;
        try ctx.driver.check(ctx.driver.fns.cuModuleLoadDataEx(&loaded, image.ptr, 0, null, null));
        self.module = loaded;
    }

    fn function(self: *Module, ctx: *context.CudaContext, index: usize) !driver.CUfunction {
        try self.ensureModule(ctx);
        if (self.functions[index] == null) {
            var found: driver.CUfunction = null;
            try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(&found, self.module, widths[index].entry.ptr));
            // CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE_BYTES = 8.
            const set_attribute = ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaKernelUnavailable;
            try ctx.driver.check(set_attribute(found, 8, @intCast(widths[index].shared_bytes)));
            self.functions[index] = found;
        }
        return self.functions[index];
    }

    fn wideRowsFunction(self: *Module, ctx: *context.CudaContext) !driver.CUfunction {
        try self.ensureModule(ctx);
        if (self.wide_rows_function == null) {
            var found: driver.CUfunction = null;
            try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(&found, self.module, wide_rows.entry.ptr));
            const set_attribute = ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaKernelUnavailable;
            try ctx.driver.check(set_attribute(found, 8, @intCast(wide_rows.shared_bytes)));
            self.wide_rows_function = found;
        }
        return self.wide_rows_function;
    }

    pub const CompactRequest = struct {
        /// `rows` rows of `heads * dim` BF16 values.
        out: Buffer,
        /// `rows` rows of `heads * dim` F16 values.
        q: Buffer,
        /// `keys` rows of `kv_heads * dim` F16 values each.
        k: Buffer,
        v: Buffer,
        rows: usize,
        keys: usize,
        heads: usize,
        kv_heads: usize,
        dim: usize,
        scale: f32,
        /// Device u32s, six per query row, as `Request.ranges`.
        ranges: Buffer,
    };

    /// The ranged form of `run` with F16 queries and a BF16 output
    /// (`antfly_unmasked_gqa_flash_hd*_f16qkv_bf16`): the same schedule and
    /// arithmetic, so the output is `run`'s F32 output rounded once to BF16
    /// when the queries are `run`'s F32 queries rounded to F16. Returns false
    /// when the device or the geometry is not supported, before any launch.
    pub fn runCompact(self: *Module, ctx: *context.CudaContext, r: CompactRequest) !bool {
        if (!supported(ctx.info.compute_major, ctx.info.driver_version, r.heads, r.kv_heads, r.dim) or r.rows == 0 or r.keys == 0) return false;
        const index = widthIndex(r.dim).?;
        const width = widths[index];
        const pairs = try std.math.mul(usize, r.rows, r.heads / r.kv_heads);
        if (pairs > std.math.maxInt(u32) or r.keys > std.math.maxInt(u32) or !std.math.isFinite(r.scale)) return error.InvalidShape;
        const query_bytes = try std.math.mul(usize, try std.math.mul(usize, r.rows, r.heads * r.dim), @sizeOf(u16));
        const key_bytes = try std.math.mul(usize, try std.math.mul(usize, r.keys, r.kv_heads * r.dim), @sizeOf(u16));
        if (r.out.len < query_bytes or r.q.len < query_bytes or r.k.len < key_bytes or r.v.len < key_bytes or
            r.ranges.len < try std.math.mul(usize, r.rows, 6 * @sizeOf(u32)) or
            (r.q.ptr | r.k.ptr | r.v.ptr | r.out.ptr) % 16 != 0 or r.ranges.ptr % 4 != 0) return error.InvalidShape;
        try ctx.makeCurrent();
        try self.ensureModule(ctx);
        if (self.compact_functions[index] == null) {
            const names = [_][*:0]const u8{ "antfly_unmasked_gqa_flash_hd256_f16qkv_bf16", "antfly_unmasked_gqa_flash_hd512_f16qkv_bf16" };
            var found: driver.CUfunction = null;
            try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(&found, self.module, names[index]));
            const set_attribute = ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaKernelUnavailable;
            try ctx.driver.check(set_attribute(found, 8, @intCast(width.shared_bytes)));
            self.compact_functions[index] = found;
        }
        var output = r.out.ptr;
        var query = r.q.ptr;
        var key = r.k.ptr;
        var value = r.v.ptr;
        var n: u32 = @intCast(r.rows);
        var m: u32 = @intCast(r.keys);
        var h: u32 = @intCast(r.heads);
        var kvh: u32 = @intCast(r.kv_heads);
        var s = r.scale;
        var ranges = r.ranges.ptr;
        var args = [_]?*anyopaque{ &output, &query, &key, &value, &n, &m, &h, &kvh, &s, &ranges };
        const grid_x: c_uint = @intCast(std.math.divCeil(usize, if (width.packs_heads) pairs else r.rows, width.tile) catch unreachable);
        const grid_y: c_uint = @intCast(if (width.packs_heads) r.kv_heads else r.heads);
        try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(self.compact_functions[index], grid_x, grid_y, 1, width.threads, 1, 1, @intCast(width.shared_bytes), ctx.stream, &args, null));
        ctx.noteKernelLaunch();
        self.calls += 1;
        return true;
    }

    pub const Request = struct {
        /// `rows` rows of `heads * dim` F32 values each.
        out: Buffer,
        q: Buffer,
        /// Storage rows of `kv_heads * dim` F16 values: the logical key rows,
        /// or 16-row pages named by `table`.
        k: Buffer,
        v: Buffer,
        table: ?Buffer = null,
        rows: usize,
        keys: usize,
        heads: usize,
        kv_heads: usize,
        dim: usize,
        scale: f32,
        /// Causal: query row r sits at position `query_offset + r` and sees
        /// keys up to it, the last `window` of them when `window` is set.
        causal: bool = false,
        query_offset: usize = 0,
        window: usize = 0,
        /// Causal only: device u32s, a count then disjoint (first, end)
        /// position pairs; a row inside a span also sees the span's later
        /// rows (an image's soft tokens attending to each other).
        spans: ?Buffer = null,
        /// The first `prefix` logical keys come from these dense rows of
        /// `kv_heads * dim` F16 values (a constant prefix converted once);
        /// `k`, `v` and `table` then hold the keys after it.
        k_prefix: ?Buffer = null,
        v_prefix: ?Buffer = null,
        prefix: usize = 0,
        /// Unmasked only: device u32s, six per query row, row r seeing keys
        /// [ranges[6r], ranges[6r + 1]); starts and ends non-decreasing over
        /// rows, every interval non-empty and inside `keys`.
        ranges: ?Buffer = null,
    };

    /// Returns false when the device or the geometry is not supported,
    /// before any launch.
    pub fn run(self: *Module, ctx: *context.CudaContext, r: Request) !bool {
        if (!supported(ctx.info.compute_major, ctx.info.driver_version, r.heads, r.kv_heads, r.dim) or r.rows == 0 or r.keys == 0) return false;
        const index = widthIndex(r.dim).?;
        const width = widths[index];
        const pairs = try std.math.mul(usize, r.rows, r.heads / r.kv_heads);
        if (pairs > std.math.maxInt(u32) or r.keys > std.math.maxInt(u32) or !std.math.isFinite(r.scale) or
            r.query_offset > std.math.maxInt(u32) - r.rows or r.window > std.math.maxInt(u32)) return error.InvalidShape;
        if (r.causal and r.query_offset + r.rows > r.keys) return error.InvalidShape;
        const row_bytes = r.kv_heads * r.dim * @sizeOf(u16);
        const query_bytes = try std.math.mul(usize, try std.math.mul(usize, r.rows, r.heads * r.dim), @sizeOf(f32));
        const capacity = @min(r.k.len, r.v.len) / row_bytes;
        if (r.prefix > r.keys) return error.InvalidShape;
        const later = r.keys - r.prefix;
        var prefix_k: driver.CUdeviceptr = 0;
        var prefix_v: driver.CUdeviceptr = 0;
        if (r.prefix != 0) {
            const pk = r.k_prefix orelse return error.InvalidShape;
            const pv = r.v_prefix orelse return error.InvalidShape;
            const prefix_bytes = try std.math.mul(usize, r.prefix, row_bytes);
            if (pk.len < prefix_bytes or pv.len < prefix_bytes or (pk.ptr | pv.ptr) % 16 != 0) return error.InvalidShape;
            prefix_k = pk.ptr;
            prefix_v = pv.ptr;
        }
        if (r.table) |table| {
            if (table.len < (std.math.divCeil(usize, later, 16) catch unreachable) * @sizeOf(u32) or table.ptr % 4 != 0) return error.InvalidShape;
        } else if (capacity < later) return error.InvalidShape;
        if (r.out.len < query_bytes or r.q.len < query_bytes or (capacity == 0 and later != 0) or
            (r.q.ptr | r.k.ptr | r.v.ptr | r.out.ptr) % 16 != 0) return error.InvalidShape;
        try ctx.makeCurrent();
        const wide = width.dim == wide_rows.dim and (self.wide_rows_override orelse takesWideRows(pairs, r.kv_heads, ctx.info.multiprocessor_count));
        const schedule = if (wide) wide_rows else width;
        const entry = if (wide) try self.wideRowsFunction(ctx) else try self.function(ctx, index);
        var output = r.out.ptr;
        var query = r.q.ptr;
        var key = r.k.ptr;
        var value = r.v.ptr;
        var table: driver.CUdeviceptr = if (r.table) |t| t.ptr else 0;
        var rows_capacity: u32 = @intCast(@min(capacity, std.math.maxInt(u32)));
        var n: u32 = @intCast(r.rows);
        var m: u32 = @intCast(r.keys);
        var h: u32 = @intCast(r.heads);
        var kvh: u32 = @intCast(r.kv_heads);
        var s = r.scale;
        var offset: u32 = @intCast(r.query_offset);
        var window: u32 = @intCast(r.window);
        var causal: u32 = @intFromBool(r.causal);
        if (r.spans) |spans| if (!r.causal or spans.len < @sizeOf(u32) or spans.ptr % 4 != 0) return error.InvalidShape;
        var spans: driver.CUdeviceptr = if (r.spans) |b| b.ptr else 0;
        if (r.ranges) |ranges| if (r.causal or ranges.len < try std.math.mul(usize, r.rows, 6 * @sizeOf(u32)) or ranges.ptr % 4 != 0) return error.InvalidShape;
        var ranges: driver.CUdeviceptr = if (r.ranges) |b| b.ptr else 0;
        var prefix_rows: u32 = @intCast(r.prefix);
        var args = [_]?*anyopaque{ &output, &query, &key, &value, &table, &rows_capacity, &n, &m, &h, &kvh, &s, &offset, &window, &causal, &spans, &prefix_k, &prefix_v, &prefix_rows, &ranges };
        const grid_x: c_uint = @intCast(std.math.divCeil(usize, if (schedule.packs_heads) pairs else r.rows, schedule.tile) catch unreachable);
        const grid_y: c_uint = @intCast(if (schedule.packs_heads) r.kv_heads else r.heads);
        try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(entry, grid_x, grid_y, 1, schedule.threads, 1, 1, @intCast(schedule.shared_bytes), ctx.stream, &args, null));
        ctx.noteKernelLaunch();
        self.calls += 1;
        if (wide) self.wide_rows_calls += 1;
        return true;
    }
};

test "unmasked GQA flash attention takes widths 256 and 512 on compute 8.0 with CUDA 13 drivers" {
    try std.testing.expect(supported(12, 13020, 16, 4, 256));
    try std.testing.expect(supported(12, 13020, 16, 2, 512));
    try std.testing.expect(widths[1].shared_bytes <= 99 * 1024);
    try std.testing.expect(wide_rows.shared_bytes <= 99 * 1024);
    // 48 multiprocessors: 256 canvas rows over 2 KV heads keep 32-row CTAs;
    // an 8,192-row prefill chunk takes 64.
    try std.testing.expect(!takesWideRows(256 * 8, 2, 48));
    try std.testing.expect(takesWideRows(8192 * 8, 2, 48));
    try std.testing.expect(!takesWideRows(8192 * 8, 2, 0));
    try std.testing.expect(supported(8, 13000, 8, 8, 256));
    try std.testing.expect(!supported(7, 13020, 16, 4, 256));
    try std.testing.expect(!supported(12, 12900, 16, 4, 256));
    try std.testing.expect(!supported(12, 13020, 16, 4, 128));
    try std.testing.expect(!supported(12, 13020, 16, 3, 256));
}
