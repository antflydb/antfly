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

//! BF16 staged paged GQA with query-relative additive logits, zero-valued
//! sink logits, and an output sigmoid gate. The prep caller owns clipping
//! and positional scaling; physical pages remain in the resident KV banks.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const cache = @import("hybrid_paged_kv.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.paged_relative_attention).image;
}, catalog.paged_relative_attention_entries);

const head_dim = 128;
const partial_width = head_dim + 2;
const keys_per_split = 128;
/// Two to this many rows without a replay position split each row's keys
/// as the row's own one-row call does (`key_tile` zero tells the kernel),
/// so a speculative verifier's rows equal one-row decode steps bit for bit.
const per_row_max_rows = 8;
/// One block per KV head shares each key with its three query heads; the
/// per-head `parallel_chunks` reads it three times. Both give the same
/// partial bits, and on a GB10 the shared program is level at 136 keys and
/// about twice as fast from 512 (measured), so eager decode takes it from
/// 256 keys.
const shared_decode_min_position = 256;
pub const shared_decode_window = 1024;
/// A rolling replay graph (captured at or past the window) records the
/// shared program, which takes any key tile; `parallel_chunks` needs tiles
/// of at most 128 keys.
pub const shared_decode_replay_min_position = shared_decode_window;
/// Whether a one-row decode at `start` keys takes the shared program
/// (given the other shape conditions in `Module.run`).
pub fn sharedDecodePosition(start: u32, replay: bool) bool {
    return start >= @as(u32, if (replay) shared_decode_replay_min_position else shared_decode_min_position);
}

test "paged relative decode shares each key across its query heads from 256 keys and replays it past the window" {
    try std.testing.expect(!sharedDecodePosition(255, false));
    try std.testing.expect(sharedDecodePosition(256, false));
    try std.testing.expect(sharedDecodePosition(3858, false));
    try std.testing.expect(!sharedDecodePosition(1023, true));
    try std.testing.expect(sharedDecodePosition(1024, true));
    try std.testing.expect(sharedDecodePosition(3858, true));
}

const shared_query_rows = 4;
const shared_query_min_position = 8192;
const page_rows_min_queries = 16;
const page_rows_min_position = 1024;

pub const Query = @import("../paged_relative_attention.zig").Query;
pub const Range = @import("../../runtime/kv/hybrid_paged.zig").StagedRange;
pub const Replayed = struct { query: Query, range: Range };

pub const relative_width = 16;
pub const wide_query_rows = 128;
const global_query_rows = 192;
const global_prefill_min_queries = 2048;
const global_prefill_min_position = 32768;

pub const RelativeProjection = struct {
    query: DeviceBuffer,
    basis: DeviceBuffer,
};

pub const Request = struct {
    use_native_prefill: bool = false,
    geometry: Query,
    kv: cache.StagedView,
    device_page_ids: DeviceBuffer,
    replay_position: DeviceBuffer = .{},
    query: DeviceBuffer,
    relative: DeviceBuffer,
    relative_projection: ?RelativeProjection = null,
    sinks: DeviceBuffer,
    gate: DeviceBuffer,
    scratch: DeviceBuffer,
    output: DeviceBuffer,
};

const Plan = struct {
    rows_by_heads: u32,
    splits: u32,
    key_tile: u32,
    scratch_bytes: usize,
};

fn plan(query: Query, visible_start: usize, visible_end: usize) !Plan {
    const coverage = try query.coverage(visible_start, visible_end);
    const row_heads = coverage.row_heads;
    const live = coverage.live_keys;
    // Up to `per_row_max_rows` rows split like a one-row call (see `run`).
    const splits = @min(if (query.rows > per_row_max_rows) @as(u32, 16) else 64, (live - 1) / keys_per_split + 1);
    const records = try std.math.mul(usize, row_heads, splits);
    return .{
        .rows_by_heads = row_heads,
        .splits = splits,
        .key_tile = (live - 1) / splits + 1,
        .scratch_bytes = try std.math.mul(usize, records, partial_width * @sizeOf(f32)),
    };
}

pub fn scratchBytes(query: Query, visible_start: usize, visible_end: usize) !usize {
    return (try plan(query, visible_start, visible_end)).scratch_bytes;
}

/// The most scratch a call of up to `per_row_max_rows` rows can need at any
/// visible range: every head of every row at the most splits such a row
/// takes. A planned forward asks for this, so its recorded layout fits every
/// later step (`cuda_compute.takeOpScratch`); wider calls split at most 16
/// ways and are sized from their range.
pub fn narrowScratchBound(query: Query) usize {
    if (query.rows > per_row_max_rows) return 0;
    return @as(usize, query.rows) * query.q_heads * 64 * partial_width * @sizeOf(f32);
}

const Params = extern struct {
    query: u64,
    keys: u64,
    values: u64,
    relative: u64,
    sinks: u64,
    gate: u64,
    page_ids: u64,
    partials: u64,
    output: u64,
    replay_position: u64,
    query_start: u32,
    visible_start: u32,
    page_size: u32,
    first_page: u32,
    page_count: u32,
    physical_pages: u32,
    q_heads: u32,
    kv_heads: u32,
    window: u32,
    relative_extent: u32,
    splits: u32,
    key_tile: u32,
    score_scale: f32,
};

comptime {
    if (@sizeOf(Params) != 136) @compileError("paged relative attention ABI mismatch");
}

/// `Module.replayPlan` for a device that does (`tuned`) or does not run
/// the shared decode program.
fn replayRange(q: Query, range: Range, table_pages: usize, tuned: bool) ?Replayed {
    if (q.rows != 1 or q.start < 3 or range.page_tokens == 0 or range.visible_end != @as(usize, q.start) + 1) return null;
    if (q.window == 0 and range.first_page != 0) return null;
    if (table_pages < range.page_count) return null;
    const end = std.math.mul(usize, table_pages, range.page_tokens) catch return null;
    if (end < range.visible_end or end > std.math.maxInt(u32)) return null;
    var query = q;
    query.start = @intCast(end - 1);
    var replay = range;
    replay.visible_end = end;
    const shared = tuned and sharedDecodePosition(query.start, true) and range.page_tokens == 16 and
        q.q_heads / q.kv_heads == 3 and (q.window == 0 or q.window == shared_decode_window);
    if (q.window != 0 and shared) {
        replay.visible_start = end - 1 - q.window;
        replay.first_page = replay.visible_start / range.page_tokens;
        replay.page_count = (end - 1) / range.page_tokens + 1 - replay.first_page;
    } else {
        // Past the window only the shared program takes a replayed
        // position (`run`).
        if (range.visible_start != 0) return null;
        replay.page_count = table_pages;
    }
    _ = plan(query, replay.visible_start, replay.visible_end) catch return null;
    return .{ .query = query, .range = replay };
}

test "a windowed decode step records the same replayed launch before and past its window" {
    const table_pages = 2240; // 35,840 tokens
    const at = struct {
        fn step(position: u32, window: u32) Replayed {
            const visible_start: usize = if (window == 0) 0 else position -| window;
            const first_page = visible_start / 16;
            const range: Range = .{
                .first_page = first_page,
                .page_count = position / 16 + 1 - first_page,
                .physical_pages = 4096,
                .page_tokens = 16,
                .visible_start = visible_start,
                .visible_end = position + 1,
            };
            const q: Query = .{ .rows = 1, .start = position, .q_heads = 24, .kv_heads = 8, .window = window, .relative_extent = 1024, .score_scale = 0.088 };
            return replayRange(q, range, table_pages, true).?;
        }
    }.step;
    for ([_]u32{ 0, shared_decode_window }) |window| {
        const first = at(600, window);
        for ([_]u32{ 1023, 1024, 1025, 1039, 1040, 3858, 3859, 35_223 }) |position| {
            const later = at(position, window);
            try std.testing.expectEqual(first.query.start, later.query.start);
            try std.testing.expectEqual(first.range, later.range);
            // The window the kernels derive from the position lies inside
            // the replayed table bound.
            const origin = (position - @min(position, window)) / 16;
            try std.testing.expect(position / 16 - origin < later.range.page_count);
        }
    }
    // Without the shared program only steps before the window replay.
    const before: Range = .{ .first_page = 0, .page_count = 38, .physical_pages = 4096, .page_tokens = 16, .visible_start = 0, .visible_end = 601 };
    const q: Query = .{ .rows = 1, .start = 600, .q_heads = 24, .kv_heads = 8, .window = 1024, .relative_extent = 1024, .score_scale = 0.088 };
    try std.testing.expect(replayRange(q, before, table_pages, false) != null);
    const past: Range = .{ .first_page = 177, .page_count = 65, .physical_pages = 4096, .page_tokens = 16, .visible_start = 2835, .visible_end = 3860 };
    var deep = q;
    deep.start = 3859;
    try std.testing.expect(replayRange(deep, past, table_pages, false) == null);
}

pub const Module = struct {
    program: Program = .{},
    use_serial_chunks: bool = false,
    use_page_rows: bool = true,
    pipeline_shared_memory: bool = false,
    relative_shared_memory: bool = false,
    pipeline_relative_shared_memory: bool = false,
    global_relative_shared_memory: bool = false,

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
        self.pipeline_shared_memory = false;
        self.relative_shared_memory = false;
        self.pipeline_relative_shared_memory = false;
        self.global_relative_shared_memory = false;
    }

    /// The geometry and range a one-row decode step at `q.start` records
    /// with when the kernels read its position from the device (`run` and
    /// `appendReplay` with a `replay_position`): planned from the end of
    /// the page table, `table_pages` long, as
    /// `hybrid_paged_kv.Cache.replayBinding` plans from its capture bound,
    /// so every step reading the same table launches the same grid, splits
    /// and scratch. A windowed layer on the shared program derives its live
    /// keys and the window's first page from the position, so its range is
    /// the window ending at the table's end, not the step's own window: the
    /// step's window start and first page would be baked into the launch and
    /// past the window no two steps would record alike. Null where `run`
    /// would refuse a replayed launch.
    pub fn replayPlan(self: *const Module, ctx: *const Context, q: Query, range: Range, table_pages: usize) ?Replayed {
        const tuned = !self.use_serial_chunks and ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
        return replayRange(q, range, table_pages, tuned);
    }

    pub fn appendReplay(self: *Module, ctx: *Context, binding: cache.StagedView, positions: DeviceBuffer, ids: DeviceBuffer, source: cache.Planes, kv_heads: u32, window: u32) !void {
        const bytes = @as(usize, kv_heads) * head_dim * 2;
        if (bytes == 0 or binding.range.page_tokens == 0 or binding.range.page_count == 0 or
            (window == 0 and binding.range.first_page != 0)) return error.InvalidAttentionGeometry;
        const plane_bytes = try std.math.mul(usize, bytes, try binding.range.physicalRows());
        try buffer.validateRegions(6, .{ source.key, source.value, ids, positions, binding.planes.key, binding.planes.value }, .{
            bytes, bytes, binding.range.page_count * 4, 4, plane_bytes, plane_bytes,
        }, @splat(4), 4);
        try self.program.init(ctx);
        var pointers = [_]u64{ binding.planes.key.ptr, binding.planes.value.ptr, source.key.ptr, source.value.ptr, ids.ptr, positions.ptr };
        var tokens: u32 = binding.range.page_tokens;
        var pairs: u32 = @intCast(bytes / 4);
        var pages: u32 = @intCast(binding.range.physical_pages);
        var page_count: u32 = @intCast(binding.range.page_count);
        var window_tokens = window;
        var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &pointers[3], &pointers[4], &pointers[5], &tokens, &pairs, &pages, &page_count, &window_tokens };
        try self.program.launch(ctx, .append, (pairs - 1) / 128 + 1, 1, 128, &args);
    }

    pub fn appendStaged(self: *Module, ctx: *Context, destination: cache.StagedView, ids: DeviceBuffer, source: cache.Planes, start: usize, row_bytes: usize) !void {
        const range = destination.range;
        if (range.page_tokens == 0 or range.visible_start > start or start >= range.visible_end or
            range.visible_end > std.math.maxInt(u32) or range.physical_pages == 0 or range.physical_pages > std.math.maxInt(u32) or
            row_bytes == 0 or row_bytes % 16 != 0 or row_bytes / 16 > std.math.maxInt(u32))
            return error.InvalidAttentionGeometry;
        const rows = range.visible_end - start;
        if (range.first_page != range.visible_start / range.page_tokens or
            range.page_count != (range.visible_end - 1) / range.page_tokens + 1 - range.first_page)
            return error.InvalidAttentionGeometry;
        const plane_rows = try range.physicalRows();
        const plane_bytes = try std.math.mul(usize, plane_rows, row_bytes);
        const input_bytes = try std.math.mul(usize, rows, row_bytes);
        try buffer.validateRegions(5, .{ source.key, source.value, ids, destination.planes.key, destination.planes.value }, .{
            input_bytes, input_bytes, range.page_count * 4, plane_bytes, plane_bytes,
        }, .{ 16, 16, 4, 16, 16 }, 3);
        try self.program.init(ctx);
        var ptrs = [_]u64{ destination.planes.key.ptr, destination.planes.value.ptr, source.key.ptr, source.value.ptr, ids.ptr };
        var token: u32 = @intCast(start);
        var page_tokens: u32 = range.page_tokens;
        var first_page: u32 = @intCast(range.first_page);
        var page_count: u32 = @intCast(range.page_count);
        var physical_pages: u32 = @intCast(range.physical_pages);
        var vectors: u32 = @intCast(row_bytes / 16);
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &token, &page_tokens, &first_page, &page_count, &physical_pages, &vectors };
        try self.program.launch(ctx, .append_rows, @intCast(rows), 1, 128, &args);
    }

    /// Split count the tensor-core prefill tiles use for this shape, or
    /// null when the shape takes another path. The tiles combine at most
    /// two splits, so their partials need far less scratch than `plan`.
    fn mmaSplits(self: *const Module, ctx: *const Context, q: Query, g: Plan, page_tokens: usize, use_native_prefill: bool, replay: bool) ?u32 {
        const tuned = !self.use_serial_chunks and ctx.info.compute_major == 12 and ctx.info.compute_minor == 1 and !replay;
        if (!(use_native_prefill and tuned and page_tokens == 16 and q.rows >= wide_query_rows)) return null;
        const max_splits: u32 = if (q.rows < 512) 2 else 1;
        return if (q.window != 0) 1 else @min(g.splits, max_splits);
    }

    /// Scratch `run` needs for this shape: zero when the prefill tiles take
    /// one split, their two-split partials, or the split-key partials.
    pub fn scratchBytesFor(self: *const Module, ctx: *const Context, query: Query, range: @FieldType(cache.StagedView, "range"), use_native_prefill: bool) !usize {
        const g = try plan(query, range.visible_start, range.visible_end);
        const splits = self.mmaSplits(ctx, query, g, range.page_tokens, use_native_prefill, false) orelse return g.scratch_bytes;
        if (splits == 1) return 0;
        return try std.math.mul(usize, @as(usize, g.rows_by_heads) * splits, partial_width * @sizeOf(f32));
    }

    pub fn supportsRelativeProjection(self: *const Module, ctx: *const Context, rows: u32, query_heads: u32, kv_heads: u32) bool {
        return !self.use_serial_chunks and ctx.info.compute_major == 12 and
            ctx.info.compute_minor == 1 and rows >= wide_query_rows and kv_heads != 0 and query_heads / kv_heads >= 2;
    }

    fn launchWithShared(ctx: *Context, function: @import("driver.zig").CUfunction, grid_x: u32, grid_y: u32, threads: u32, shared_bytes: u32, configured: *bool, args: []?*anyopaque) !void {
        if (!configured.*) {
            const set_attribute = ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaKernelUnavailable;
            const max_dynamic_shared_size_bytes = 8;
            try ctx.driver.check(set_attribute(function, max_dynamic_shared_size_bytes, @intCast(shared_bytes)));
            configured.* = true;
        }
        try ctx.launchKernel(function, grid_x, grid_y, 1, threads, 1, 1, shared_bytes, ctx.stream, args.ptr, null);
        ctx.noteKernelLaunch();
    }

    /// Queue attention on the same stream as the staged K/V and page upload.
    pub fn run(self: *Module, ctx: *Context, r: Request) !void {
        const q = r.geometry;
        const range = r.kv.range;
        const g = try plan(q, range.visible_start, range.visible_end);
        const page_tokens = range.page_tokens;
        const physical_rows = try range.physicalRows();
        const kv_bytes = try std.math.mul(usize, physical_rows, q.kv_heads * head_dim * 2);
        const q_bytes = @as(usize, g.rows_by_heads) * head_dim * 2;
        const projection = r.relative_projection orelse RelativeProjection{ .query = .{}, .basis = .{} };
        const fuse_relative = r.relative_projection != null;
        const relative_bytes = if (fuse_relative) 0 else try std.math.mul(usize, g.rows_by_heads, @as(usize, q.relative_extent) * 2);
        const relative_query_bytes = if (fuse_relative) @as(usize, g.rows_by_heads) * relative_width * 2 else 0;
        const relative_basis_bytes = if (fuse_relative) @as(usize, q.relative_extent) * relative_width * 2 else 0;
        const replay_bytes: usize = if (r.replay_position.ptr == 0) 0 else 4;
        if (replay_bytes != 0 and q.rows != 1) return error.InvalidAttentionGeometry;
        const aligned = (r.query.ptr | r.kv.planes.key.ptr | r.kv.planes.value.ptr) % 16 == 0;
        const mma_splits = if (aligned) self.mmaSplits(ctx, q, g, page_tokens, r.use_native_prefill, replay_bytes != 0) else null;
        const scratch_bytes: usize = if (mma_splits) |splits|
            (if (splits == 1) 0 else @as(usize, g.rows_by_heads) * splits * partial_width * @sizeOf(f32))
        else
            g.scratch_bytes;
        try buffer.validateRegions(12, .{
            r.query,           r.kv.planes.key,   r.kv.planes.value, r.relative, projection.query, projection.basis, r.sinks, r.gate,
            r.device_page_ids, r.replay_position, r.scratch,         r.output,
        }, .{
            q_bytes,              kv_bytes,     kv_bytes,      relative_bytes, relative_query_bytes, relative_basis_bytes, @as(usize, g.rows_by_heads) * 2, q_bytes,
            range.page_count * 4, replay_bytes, scratch_bytes, q_bytes,
        }, .{ 2, 2, 2, 2, 4, 4, 2, 2, 4, 4, 4, 2 }, 10);
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        try self.program.init(ctx);
        var params: Params = .{
            .query = r.query.ptr,
            .keys = r.kv.planes.key.ptr,
            .values = r.kv.planes.value.ptr,
            .relative = r.relative.ptr,
            .sinks = r.sinks.ptr,
            .gate = r.gate.ptr,
            .page_ids = r.device_page_ids.ptr,
            .partials = r.scratch.ptr,
            .output = r.output.ptr,
            .replay_position = r.replay_position.ptr,
            .query_start = q.start,
            .visible_start = @intCast(range.visible_start),
            .page_size = page_tokens,
            .first_page = @intCast(range.first_page),
            .page_count = @intCast(range.page_count),
            .physical_pages = @intCast(range.physical_pages),
            .q_heads = q.q_heads,
            .kv_heads = q.kv_heads,
            .window = q.window,
            .relative_extent = q.relative_extent,
            .splits = g.splits,
            .key_tile = g.key_tile,
            .score_scale = q.score_scale,
        };
        var args = [_]?*anyopaque{&params};
        const tuned = !self.use_serial_chunks and ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1;
        const per_row = replay_bytes == 0 and !fuse_relative and q.rows > 1 and q.rows <= per_row_max_rows;
        if (per_row) {
            params.key_tile = 0;
            const parallel_rows = tuned and g.key_tile <= keys_per_split;
            try self.program.launch(ctx, if (parallel_rows) .parallel_chunks else .chunks, g.splits, g.rows_by_heads, if (parallel_rows) 256 else 32, &args);
            return self.program.launch(ctx, .combine, g.rows_by_heads, 1, 32, &args);
        }
        const parallel = tuned and q.rows == 1 and g.key_tile <= keys_per_split;
        const eager_sm121 = tuned and ctx.info.compute_minor == 1 and replay_bytes == 0;
        // Initial-window capture plans from the window bound. At replay the
        // kernel still derives the live key range from the device position.
        const initial_shared_replay = replay_bytes != 0 and range.visible_start == 0 and
            q.start < shared_decode_window and q.start + 1 >= shared_decode_window / 2;
        const shared_decode = tuned and ctx.info.compute_minor == 1 and q.rows == 1 and
            (initial_shared_replay or sharedDecodePosition(q.start, replay_bytes != 0)) and
            page_tokens == 16 and q.q_heads / q.kv_heads == 3 and (q.window == 0 or q.window == shared_decode_window);
        if (replay_bytes != 0 and !shared_decode and range.visible_start != 0) return error.InvalidAttentionGeometry;
        const page_rows = eager_sm121 and self.use_page_rows and page_tokens == 16 and q.rows >= page_rows_min_queries and q.start >= page_rows_min_position and
            q.rows % shared_query_rows == 0;
        const share_rows = eager_sm121 and q.window == 0 and q.start >= shared_query_min_position and q.rows % shared_query_rows == 0;
        const mma = mma_splits != null;
        std.debug.assert(!mma or eager_sm121);
        if (fuse_relative and (!mma or q.relative_extent == 0 or
            !self.supportsRelativeProjection(ctx, q.rows, q.q_heads, q.kv_heads))) return error.InvalidAttentionGeometry;
        if (mma) {
            params.splits = mma_splits.?;
            const wide_global = fuse_relative and q.window == 0 and params.splits == 1 and
                q.q_heads == 24 and q.kv_heads == 8 and q.relative_extent == 1024 and
                q.rows >= global_prefill_min_queries and q.start >= global_prefill_min_position;
            const matrix_rows: u32 = if (wide_global) global_query_rows else wide_query_rows;
            const tile_rows = matrix_rows / (q.q_heads / q.kv_heads);
            var query_rows = q.rows;
            var mma_args = [_]?*anyopaque{ &params, &query_rows };
            const grid_x = (q.rows - 1) / tile_rows + 1;
            const grid_y = q.kv_heads * params.splits;
            if (fuse_relative) {
                var addresses = [_]u64{ projection.query.ptr, projection.basis.ptr };
                var fused_args = mma_args ++ [_]?*anyopaque{ &addresses[0], &addresses[1] };
                const global = q.window == 0;
                const kv_tiles: u32 = if (global) 4 else 2;
                const shared_bytes = (kv_tiles * 64 * head_dim + matrix_rows * 72) * @sizeOf(u16);
                const entry: Program.Entry = if (wide_global)
                    .page16_m192n64_pipeline_fused_relative
                else if (global)
                    .page16_m128n64_pipeline_fused_relative
                else
                    .page16_m128n64_fused_relative;
                const configured = if (wide_global)
                    &self.global_relative_shared_memory
                else if (global)
                    &self.pipeline_relative_shared_memory
                else
                    &self.relative_shared_memory;
                try launchWithShared(ctx, self.program.function(entry), grid_x, grid_y, matrix_rows * 2, shared_bytes, configured, &fused_args);
            } else if (q.window == 0) {
                const shared_bytes = 4 * 64 * head_dim * @sizeOf(u16);
                try launchWithShared(ctx, self.program.function(.page16_m128n64_pipeline), grid_x, grid_y, wide_query_rows * 2, shared_bytes, &self.pipeline_shared_memory, &mma_args);
            } else {
                try self.program.launch(ctx, .page16_m128n64_chunks, grid_x, grid_y, wide_query_rows * 2, &mma_args);
            }
            if (params.splits == 1) return;
        } else if (page_rows) {
            const entry: Program.Entry = if (q.window == 0) .page16_global_rows4_chunks else .page16_sliding_rows4_chunks;
            try self.program.launch(ctx, entry, g.splits, g.rows_by_heads / shared_query_rows, 32, &args);
        } else if (share_rows) {
            try self.program.launch(ctx, .global_rows4_chunks, g.splits, g.rows_by_heads / shared_query_rows, 32, &args);
        } else if (shared_decode) {
            if (q.window == 0) {
                try self.program.launch(ctx, .page16_global_decode_chunks, q.kv_heads, g.splits, 384, &args);
            } else {
                try self.program.launch(ctx, .page16_sliding_decode_chunks, g.splits, q.kv_heads, 768, &args);
            }
        } else {
            try self.program.launch(ctx, if (parallel) .parallel_chunks else .chunks, g.splits, g.rows_by_heads, if (parallel) 256 else 32, &args);
        }
        try self.program.launch(ctx, .combine, g.rows_by_heads, 1, 32, &args);
    }
};
