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
    if (r.page_count == 0) {
        if (visible > r.capacity) return false;
    } else if (r.page_ids.ptr == 0 or r.page_ids.len < r.page_count * @sizeOf(u32) or r.page_count * 16 < visible) return false;
    return r.output.len >= query_bytes and r.query.len >= query_bytes and r.keys.len >= cache_bytes and r.values.len >= cache_bytes and
        (r.keys.ptr | r.values.ptr) & 15 == 0 and r.output.ptr != 0 and r.query.ptr != 0 and r.keys.ptr != 0 and r.values.ptr != 0;
}

pub const Module = struct {
    program: Program = .{},
    /// The wide schedule's shared memory is above the default limit.
    wide_shared_opted_in: bool = false,

    /// Whether a launch needs a driver call a stream capture cannot record.
    pub fn needsPreparation(self: *const Module, head_dim: usize) bool {
        return self.program.module == null or (description.pagedCausalSharedBytes(head_dim) != 0 and !self.wide_shared_opted_in);
    }

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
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
        try ctx.launchKernel(self.program.function(entry), @intCast((r.rows + tile_rows - 1) / tile_rows), @intCast(r.kv_heads), 1, @intCast(description.pagedCausalThreads(r.head_dim)), 1, 1, @intCast(shared), ctx.stream, &args, null);
        ctx.noteKernelLaunch();
    }
};
