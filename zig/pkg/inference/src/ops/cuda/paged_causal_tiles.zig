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

//! Causal prefill attention over a token-major paged F16 cache as
//! tensor-core tiles (`lib/tile` `prefill_attention.PagedCausal`).

const std = @import("std");
const buffer = @import("buffer.zig");
const context = @import("context.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.paged_causal_tiles_f16).image;
}, catalog.paged_causal_tiles_entries);

const description = @import("antfly_tile").prefill_attention;

/// The embedded image targets SM80.
pub fn supportsDevice(info: *const context.DeviceInfo) bool {
    return info.compute_major >= 8;
}

pub const Request = struct {
    output: buffer.DeviceBuffer,
    query: buffer.DeviceBuffer,
    keys: buffer.DeviceBuffer,
    values: buffer.DeviceBuffer,
    /// Empty for the identity page table.
    page_ids: buffer.DeviceBuffer = .{},
    page_count: usize = 0,
    rows: usize,
    heads: usize,
    kv_heads: usize,
    head_dim: usize,
    /// Physical tokens the cache buffers hold.
    capacity: usize,
    /// Position of the first query row; keys are `[0, query_start + rows)`.
    query_start: usize,
    /// Sequences of this shape in one launch, each `rows` query rows and
    /// `capacity` cache tokens after the previous one (identity table only).
    batch: usize = 1,
};

pub fn eligible(r: *const Request) bool {
    if ((r.head_dim != 128 and r.head_dim != 256) or r.rows == 0 or r.kv_heads == 0 or r.heads % r.kv_heads != 0) return false;
    const group = r.heads / r.kv_heads;
    if (group > 16 or !std.math.isPowerOfTwo(group)) return false;
    const limit = std.math.maxInt(u32);
    if (r.rows > limit or r.heads > limit or r.capacity > limit or r.page_count > limit or r.query_start > limit - r.rows) return false;
    const row_values = std.math.mul(usize, r.heads, r.head_dim) catch return false;
    const query_bytes = std.math.mul(usize, std.math.mul(usize, r.rows, row_values) catch return false, @sizeOf(f32)) catch return false;
    const cache_bytes = std.math.mul(usize, std.math.mul(usize, r.capacity, r.kv_heads * r.head_dim) catch return false, @sizeOf(u16)) catch return false;
    const visible = r.query_start + r.rows;
    if (r.batch == 0 or r.batch > 65535 or (r.batch > 1 and r.page_count != 0)) return false;
    const batch_query_bytes = std.math.mul(usize, query_bytes, r.batch) catch return false;
    const batch_cache_bytes = std.math.mul(usize, cache_bytes, r.batch) catch return false;
    if (r.page_count == 0) {
        if (visible > r.capacity) return false;
    } else if (r.page_ids.ptr == 0 or r.page_ids.len < r.page_count * @sizeOf(u32) or r.page_count * 16 < visible) return false;
    return r.output.len >= batch_query_bytes and r.query.len >= batch_query_bytes and r.keys.len >= batch_cache_bytes and r.values.len >= batch_cache_bytes and
        (r.keys.ptr | r.values.ptr) & 15 == 0 and r.output.ptr != 0 and r.query.ptr != 0 and r.keys.ptr != 0 and r.values.ptr != 0;
}

/// Packed causal prompts (`antfly_paged_causal_prefill_f16_*_varlen`):
/// sequence `i` is rows `[starts[i], starts[i + 1])` of every buffer, each
/// from position zero. `max_rows` bounds every sequence's length (the grid).
pub const VarlenRequest = struct {
    output: buffer.DeviceBuffer,
    query: buffer.DeviceBuffer,
    keys: buffer.DeviceBuffer,
    values: buffer.DeviceBuffer,
    /// `[sequences + 1]` U32 row offsets, ascending, the last `rows`.
    starts: buffer.DeviceBuffer,
    sequences: usize,
    rows: usize,
    max_rows: usize,
    heads: usize,
    kv_heads: usize,
    head_dim: usize,
    /// F16 queries and BF16 output rows (the F32 entry's values rounded as
    /// it rounds the queries, and to nearest even): two-byte rows.
    half_rows: bool = false,
};

pub fn varlenEligible(r: *const VarlenRequest) bool {
    if ((r.head_dim != 128 and r.head_dim != 256) or r.rows == 0 or r.max_rows == 0 or r.max_rows > r.rows or r.kv_heads == 0 or r.heads % r.kv_heads != 0) return false;
    const group = r.heads / r.kv_heads;
    if (group > 16 or !std.math.isPowerOfTwo(group)) return false;
    if (r.sequences == 0 or r.sequences > 65535 or r.rows > std.math.maxInt(u32) or r.heads > std.math.maxInt(u32)) return false;
    const query_bytes = std.math.mul(usize, std.math.mul(usize, r.rows, r.heads * r.head_dim) catch return false, if (r.half_rows) @as(usize, 2) else @sizeOf(f32)) catch return false;
    const cache_bytes = std.math.mul(usize, std.math.mul(usize, r.rows, r.kv_heads * r.head_dim) catch return false, @sizeOf(u16)) catch return false;
    return r.output.len >= query_bytes and r.query.len >= query_bytes and r.keys.len >= cache_bytes and r.values.len >= cache_bytes and
        r.starts.len >= (r.sequences + 1) * @sizeOf(u32) and (r.keys.ptr | r.values.ptr) & 15 == 0 and
        r.output.ptr != 0 and r.query.ptr != 0 and r.keys.ptr != 0 and r.values.ptr != 0 and r.starts.ptr != 0;
}

pub const Module = struct {
    program: Program = .{},
    /// The wide schedule's shared memory is above the default limit.
    wide_shared_opted_in: bool = false,
    wide_varlen_shared_opted_in: bool = false,
    wide_half_shared_opted_in: bool = false,

    /// Whether a launch needs a driver call a stream capture cannot record.
    pub fn needsPreparation(self: *const Module, head_dim: usize) bool {
        return self.program.module == null or (description.pagedCausalSharedBytes(head_dim) != 0 and !self.wide_shared_opted_in);
    }

    /// `needsPreparation` for the packed (varlen) entries.
    pub fn needsVarlenPreparation(self: *const Module, head_dim: usize, half_rows: bool) bool {
        return self.program.module == null or (description.pagedCausalSharedBytes(head_dim) != 0 and
            !(if (half_rows) self.wide_half_shared_opted_in else self.wide_varlen_shared_opted_in));
    }

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
    }

    pub fn launchVarlen(self: *Module, ctx: *context.CudaContext, r: *const VarlenRequest) !void {
        if (!varlenEligible(r)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var output = r.output.ptr;
        var query = r.query.ptr;
        var keys = r.keys.ptr;
        var values = r.values.ptr;
        var starts = r.starts.ptr;
        var heads: u32 = @intCast(r.heads);
        var kv_heads: u32 = @intCast(r.kv_heads);
        var scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(r.head_dim)));
        var args = [_]?*anyopaque{ &output, &query, &keys, &values, &starts, &heads, &kv_heads, &scale };
        const entry: Program.Entry = if (r.head_dim == 128)
            (if (r.half_rows) .d128_varlen_f16q_bf16o else .d128_varlen)
        else if (r.half_rows) .d256_varlen_f16q_bf16o else .d256_varlen;
        const shared = description.pagedCausalSharedBytes(r.head_dim);
        const opted = if (r.half_rows) &self.wide_half_shared_opted_in else &self.wide_varlen_shared_opted_in;
        if (shared != 0 and !opted.*) {
            const set_attribute = ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaKernelUnavailable;
            // CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE_BYTES
            try ctx.driver.check(set_attribute(self.program.function(entry), 8, @intCast(shared)));
            opted.* = true;
        }
        const tile_rows = description.pagedCausalBlockRows(r.head_dim) / (r.heads / r.kv_heads);
        try ctx.launchKernel(self.program.function(entry), @intCast((r.max_rows + tile_rows - 1) / tile_rows), @intCast(r.kv_heads), @intCast(r.sequences), @intCast(description.pagedCausalThreads(r.head_dim)), 1, 1, @intCast(shared), ctx.stream, &args, null);
        ctx.noteKernelLaunch();
    }

    pub fn launch(self: *Module, ctx: *context.CudaContext, r: *const Request) !void {
        if (!eligible(r)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var output = r.output.ptr;
        var query = r.query.ptr;
        var keys = r.keys.ptr;
        var values = r.values.ptr;
        var page_ids = r.page_ids.ptr;
        var rows: u32 = @intCast(r.rows);
        var heads: u32 = @intCast(r.heads);
        var kv_heads: u32 = @intCast(r.kv_heads);
        var capacity: u32 = @intCast(r.capacity);
        var page_count: u32 = @intCast(r.page_count);
        var query_start: u32 = @intCast(r.query_start);
        var scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(r.head_dim)));
        var args = [_]?*anyopaque{ &output, &query, &keys, &values, &page_ids, &rows, &heads, &kv_heads, &capacity, &page_count, &query_start, &scale };
        const entry: Program.Entry = if (r.head_dim == 128) .d128 else .d256;
        const shared = description.pagedCausalSharedBytes(r.head_dim);
        if (shared != 0 and !self.wide_shared_opted_in) {
            const set_attribute = ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaKernelUnavailable;
            // CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE_BYTES
            try ctx.driver.check(set_attribute(self.program.function(entry), 8, @intCast(shared)));
            self.wide_shared_opted_in = true;
        }
        const tile_rows = description.pagedCausalBlockRows(r.head_dim) / (r.heads / r.kv_heads);
        try ctx.launchKernel(self.program.function(entry), @intCast((r.rows + tile_rows - 1) / tile_rows), @intCast(r.kv_heads), @intCast(r.batch), @intCast(description.pagedCausalThreads(r.head_dim)), 1, 1, @intCast(shared), ctx.stream, &args, null);
        ctx.noteKernelLaunch();
    }
};

test "CUDA paged causal tiles run a right-padded batch in one launch as one launch per sequence" {
    var ctx = context.CudaContext.initDefault() catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer ctx.deinit();
    if (!supportsDevice(&ctx.info)) return error.SkipZigTest;
    var module: Module = .{};
    defer module.deinit(&ctx);
    const batch = 3;
    const rows = 70;
    const heads = 16;
    const kv_heads = 8;
    const dim = 128;
    const q_values = batch * rows * heads * dim;
    const kv_values = batch * rows * kv_heads * dim;
    var prng = std.Random.DefaultPrng.init(0x7061636b);
    const random = prng.random();
    const query_host = try std.testing.allocator.alloc(f32, q_values);
    defer std.testing.allocator.free(query_host);
    for (query_host) |*v| v.* = random.float(f32) * 2 - 1;
    const cache_host = try std.testing.allocator.alloc(f16, 2 * kv_values);
    defer std.testing.allocator.free(cache_host);
    for (cache_host) |*v| v.* = @floatCast(random.float(f32) * 2 - 1);
    var query = try buffer.DeviceBuffer.alloc(&ctx, q_values * 4);
    defer query.free(&ctx);
    var cache = try buffer.DeviceBuffer.alloc(&ctx, 2 * kv_values * 2);
    defer cache.free(&ctx);
    var batched = try buffer.DeviceBuffer.alloc(&ctx, q_values * 4);
    defer batched.free(&ctx);
    var single = try buffer.DeviceBuffer.alloc(&ctx, q_values * 4);
    defer single.free(&ctx);
    try query.copyFromHost(&ctx, std.mem.sliceAsBytes(query_host));
    try cache.copyFromHost(&ctx, std.mem.sliceAsBytes(cache_host));
    const keys = buffer.DeviceBuffer{ .ptr = cache.ptr, .len = kv_values * 2 };
    const values = buffer.DeviceBuffer{ .ptr = cache.ptr + kv_values * 2, .len = kv_values * 2 };
    try module.launch(&ctx, &.{ .output = batched, .query = query, .keys = keys, .values = values, .rows = rows, .heads = heads, .kv_heads = kv_heads, .head_dim = dim, .capacity = rows, .query_start = 0, .batch = batch });
    const q_bytes = rows * heads * dim * 4;
    const kv_bytes = rows * kv_heads * dim * 2;
    for (0..batch) |item| try module.launch(&ctx, &.{
        .output = .{ .ptr = single.ptr + item * q_bytes, .len = q_bytes },
        .query = .{ .ptr = query.ptr + item * q_bytes, .len = q_bytes },
        .keys = .{ .ptr = keys.ptr + item * kv_bytes, .len = kv_bytes },
        .values = .{ .ptr = values.ptr + item * kv_bytes, .len = kv_bytes },
        .rows = rows,
        .heads = heads,
        .kv_heads = kv_heads,
        .head_dim = dim,
        .capacity = rows,
        .query_start = 0,
    });
    try ctx.synchronize();
    const a = try std.testing.allocator.alloc(f32, q_values);
    defer std.testing.allocator.free(a);
    const b = try std.testing.allocator.alloc(f32, q_values);
    defer std.testing.allocator.free(b);
    try batched.copyToHost(&ctx, std.mem.sliceAsBytes(a));
    try single.copyToHost(&ctx, std.mem.sliceAsBytes(b));
    try std.testing.expectEqualSlices(u32, @ptrCast(b), @ptrCast(a));
    // A paged table never takes a batch.
    try std.testing.expect(!eligible(&.{ .output = batched, .query = query, .keys = keys, .values = values, .page_ids = cache, .page_count = 5, .rows = rows, .heads = heads, .kv_heads = kv_heads, .head_dim = dim, .capacity = 80, .query_start = 0, .batch = 2 }));
}

test "CUDA paged causal tiles run packed prompts of different lengths as one launch per prompt" {
    var ctx = context.CudaContext.initDefault() catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer ctx.deinit();
    if (!supportsDevice(&ctx.info)) return error.SkipZigTest;
    var module: Module = .{};
    defer module.deinit(&ctx);
    const a = std.testing.allocator;
    const heads = 16;
    const kv_heads = 8;
    for ([_]usize{ 128, 256 }) |dim| {
        const lengths = [_]u32{ 70, 3, 129, 1, 64 };
        var starts: [lengths.len + 1]u32 = undefined;
        starts[0] = 0;
        for (lengths, 0..) |length, i| starts[i + 1] = starts[i] + length;
        const rows: usize = starts[lengths.len];
        const q_values = rows * heads * dim;
        const kv_values = rows * kv_heads * dim;
        var prng = std.Random.DefaultPrng.init(0x7661726c);
        const random = prng.random();
        const query_host = try a.alloc(f32, q_values);
        defer a.free(query_host);
        for (query_host) |*v| v.* = random.float(f32) * 2 - 1;
        const cache_host = try a.alloc(f16, 2 * kv_values);
        defer a.free(cache_host);
        for (cache_host) |*v| v.* = @floatCast(random.float(f32) * 2 - 1);
        var query = try buffer.DeviceBuffer.alloc(&ctx, q_values * 4);
        defer query.free(&ctx);
        var cache = try buffer.DeviceBuffer.alloc(&ctx, 2 * kv_values * 2);
        defer cache.free(&ctx);
        var offsets = try buffer.DeviceBuffer.alloc(&ctx, starts.len * 4);
        defer offsets.free(&ctx);
        var packed_out = try buffer.DeviceBuffer.alloc(&ctx, q_values * 4);
        defer packed_out.free(&ctx);
        var single = try buffer.DeviceBuffer.alloc(&ctx, q_values * 4);
        defer single.free(&ctx);
        try query.copyFromHost(&ctx, std.mem.sliceAsBytes(query_host));
        try cache.copyFromHost(&ctx, std.mem.sliceAsBytes(cache_host));
        try offsets.copyFromHost(&ctx, std.mem.sliceAsBytes(&starts));
        const keys = buffer.DeviceBuffer{ .ptr = cache.ptr, .len = kv_values * 2 };
        const values = buffer.DeviceBuffer{ .ptr = cache.ptr + kv_values * 2, .len = kv_values * 2 };
        try module.launchVarlen(&ctx, &.{ .output = packed_out, .query = query, .keys = keys, .values = values, .starts = offsets, .sequences = lengths.len, .rows = rows, .max_rows = 129, .heads = heads, .kv_heads = kv_heads, .head_dim = dim });
        for (lengths, 0..) |length, item| {
            const q_at = starts[item] * heads * dim * 4;
            const kv_at = starts[item] * kv_heads * dim * 2;
            const q_bytes = length * heads * dim * 4;
            const kv_bytes = length * kv_heads * dim * 2;
            try module.launch(&ctx, &.{
                .output = .{ .ptr = single.ptr + q_at, .len = q_bytes },
                .query = .{ .ptr = query.ptr + q_at, .len = q_bytes },
                .keys = .{ .ptr = keys.ptr + kv_at, .len = kv_bytes },
                .values = .{ .ptr = values.ptr + kv_at, .len = kv_bytes },
                .rows = length,
                .heads = heads,
                .kv_heads = kv_heads,
                .head_dim = dim,
                .capacity = length,
                .query_start = 0,
            });
        }
        try ctx.synchronize();
        const got = try a.alloc(f32, q_values);
        defer a.free(got);
        const want = try a.alloc(f32, q_values);
        defer a.free(want);
        try packed_out.copyToHost(&ctx, std.mem.sliceAsBytes(got));
        try single.copyToHost(&ctx, std.mem.sliceAsBytes(want));
        try std.testing.expectEqualSlices(u32, @ptrCast(want), @ptrCast(got));
        // F16 queries in, BF16 rows out: the F32 entry's output rounded to
        // nearest even.
        const half_query = try a.alloc(f16, q_values);
        defer a.free(half_query);
        for (half_query, query_host) |*h, f| h.* = @floatCast(f);
        var query_f16 = try buffer.DeviceBuffer.alloc(&ctx, q_values * 2);
        defer query_f16.free(&ctx);
        var out_bf16 = try buffer.DeviceBuffer.alloc(&ctx, q_values * 2);
        defer out_bf16.free(&ctx);
        try query_f16.copyFromHost(&ctx, std.mem.sliceAsBytes(half_query));
        try module.launchVarlen(&ctx, &.{ .output = out_bf16, .query = query_f16, .keys = keys, .values = values, .starts = offsets, .sequences = lengths.len, .rows = rows, .max_rows = 129, .heads = heads, .kv_heads = kv_heads, .head_dim = dim, .half_rows = true });
        try ctx.synchronize();
        const narrow = try a.alloc(u16, q_values);
        defer a.free(narrow);
        try out_bf16.copyToHost(&ctx, std.mem.sliceAsBytes(narrow));
        for (want, narrow) |value, bits| {
            const raw: u32 = @bitCast(value);
            try std.testing.expectEqual(@as(u16, @truncate((raw +% 0x7fff +% ((raw >> 16) & 1)) >> 16)), bits);
        }
    }
}
