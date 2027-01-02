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

//! Context-owned ragged attention dispatch. The serving owner must serialize
//! mutation, dispatch and retirement; creating this runner does not install KV.
const std = @import("std");

/// Kept rows one split partial covers (`AM_TILE` in
/// attention_match_decode_kernels.cuh). 64-row splits give a decode step
/// enough blocks: a 512-row sliding window is eight per query head.
pub const split_rows: usize = 64;

pub fn splitCount(rows: usize) usize {
    return (rows + split_rows - 1) / split_rows;
}
const checkpoint = @import("../../runtime/kv/attention_match_checkpoint.zig");
const Context = @import("context.zig").CudaContext;
const Buffer = @import("buffer.zig").DeviceBuffer;
const driver = @import("driver.zig");
const storage = @import("attention_match_storage.zig");
const Control = @import("../../runtime/kv/attention_match.zig").Control;

const Descriptor = extern struct {
    keys: u64,
    values: u64,
    bias: u64,
    positions: u64,
    coverage_ends: u64,
    rows: u64,
    capacity: u64,
    start: u64,
    encoded_keys: u64,
    encoded_values: u64,
    spans: u64,
    compressed_rows: u64,
    span_count: u64,
};
comptime {
    if (@sizeOf(Descriptor) != 104 or @offsetOf(Descriptor, "rows") != 40) @compileError("CUDA head ABI mismatch");
}

pub const Request = struct {
    heads: []const storage.Head,
    precision: storage.Precision,
    queries: Buffer,
    output: Buffer,
    log_mass: ?Buffer = null,
    query_rows: usize,
    query_heads: usize,
    first_query_position: u64,
    scale: f32,
    softcap: f32 = 0,
};

const Program = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @embedFile("artifacts/attention_match_decode.fatbin");
}, .{
    .partial_f16 = "attention_match_partial_f16",
    .partial_f32 = "attention_match_partial_f32",
    .append_f16 = "attention_match_append_f16",
    .append_f32 = "attention_match_append_f32",
    .merge = "attention_match_merge",
    .rotated_f16 = "attention_match_rotated_f16",
    .rotated_f32 = "attention_match_rotated_f32",
    .rotate_queries = "attention_match_rotate_queries",
    .partial_word_f16 = "attention_match_partial_word_f16",
    .partial_word_f32 = "attention_match_partial_word_f32",
    .rotated_word_f16 = "attention_match_rotated_word_f16",
    .rotated_word_f32 = "attention_match_rotated_word_f32",
    .append_word_f16 = "attention_match_append_word_f16",
    .append_word_f32 = "attention_match_append_word_f32",
});

/// One donor layer's planned slot in the runner's device table
/// (`Runner.settle`): its descriptors before and after the settled append,
/// and the device word holding the append's first position.
pub const Slot = struct {
    layer: u32,
    /// Byte offset of the layer's region in `Runner.table`.
    offset: usize,
    heads: usize,
    dim: usize,
    window: u32,
    /// The append this slot was last settled for: first position and rows.
    first: u64 = 0,
    rows: usize = 0,
    settled: bool = false,
    /// Partial launches per query row: one per `split_rows` kept rows
    /// after the append. A launch argument, so a change records the frame again.
    splits: usize = 0,
    /// The most splits the slot's attention can take, which sizes its
    /// scratch: a planned forward's arena layout then holds at every split
    /// count, so a step past `split_rows` more rows records its frame again without
    /// missing an arena place.
    max_splits: usize = 0,
    compressed: bool = false,
};

/// Where a planned attention's scratch goes and how it is chunked.
pub const AttendScratch = struct { chunk_rows: usize, partial_bytes: usize, rotated_bytes: usize };

pub const PlannedAttend = struct {
    queries: Buffer,
    output: Buffer,
    log_mass: ?Buffer = null,
    query_rows: usize,
    query_heads: usize,
    /// Query position minus the slot's settled first position: fixed for a
    /// chunk shape, so a recording that takes it serves every step.
    position_offset: u64,
    scale: f32,
    softcap: f32 = 0,
    partials: Buffer,
    rotated: Buffer = .{},
    chunk_rows: usize,
};

pub const Runner = struct {
    context: *Context,
    program: Program,
    rotated_queries: Buffer = .{},
    descriptors: Buffer = .{},
    partials: Buffer = .{},
    status: Buffer = .{},
    max_device_bytes: usize,
    max_scratch_bytes: usize = 64 * 1024 * 1024,
    /// Planned dispatch (`settle`): every donor layer's descriptors before
    /// and after its settled append and its position word, in persistent
    /// device memory a recorded frame reads; the slots that place them; and
    /// a sticky non-finite status that frames never read back.
    table: Buffer = .{},
    slots: []Slot = &.{},
    slots_allocator: ?std.mem.Allocator = null,
    planned_status: Buffer = .{},
    /// Pinned copy of `planned_status`, refreshed asynchronously at each
    /// settle of the first slot and read at the next one.
    status_host: ?*anyopaque = null,

    pub fn init(context: *Context, max_device_bytes: usize) !Runner {
        try context.makeCurrent();
        if (try context.streamCaptureActive()) return error.CompactionDuringGraphCapture;
        var program: Program = .{};
        try program.initCurrent(&context.driver);
        return .{ .context = context, .program = program, .max_device_bytes = max_device_bytes };
    }

    pub fn deinit(self: *Runner) void {
        self.context.makeCurrent() catch {};
        self.context.synchronize() catch {};
        self.descriptors.free(self.context);
        self.partials.free(self.context);
        self.status.free(self.context);
        self.rotated_queries.free(self.context);
        self.table.free(self.context);
        self.planned_status.free(self.context);
        if (self.status_host) |host| if (self.context.driver.fns.cuMemFreeHost) |free_host| {
            _ = free_host(host);
        };
        if (self.slots_allocator) |allocator| allocator.free(self.slots);
        self.program.deinitCurrent(&self.context.driver) catch return;
        self.* = undefined;
    }

    fn reserve(self: *Runner, buffer: *Buffer, required: usize) !void {
        if (buffer.len >= required) return;
        const live = self.context.device_allocations.snapshot().live;
        if (required > self.max_device_bytes or live > self.max_device_bytes - required) return error.CudaMemoryLimitExceeded;
        // Admit the overlap before allocation; allocation failure leaves the
        // previous workspace usable. Every dispatch is fenced before return.
        const replacement = try Buffer.alloc(self.context, required);
        buffer.free(self.context);
        buffer.* = replacement;
    }

    /// Append post-RoPE token-major f32 K/V to one donor. Writes only reserved
    /// tail rows; finite-value validation, fence and cancellation precede
    /// publication. Existing rows remain semantically unchanged on failure.
    /// A forward pass must append each donor exactly once and finish attention
    /// before trimming its local window. Do not export a partially run pass.
    pub fn append(self: *Runner, state: *storage.DeviceState, layer: u32, keys: Buffer, values: Buffer, rows: usize, first_position: u64, control: Control) !void {
        try control.check();
        if (state.context != self.context) return error.InvalidCudaState;
        try self.context.makeCurrent();
        if (try self.context.streamCaptureActive()) return error.CompactionDuringGraphCapture;
        if (rows == 0 or rows > 512 or first_position != state.logical_length or first_position < state.initial_logical_length)
            return error.InvalidAttentionShape;
        const end = std.math.add(u64, first_position, rows) catch return error.InvalidAttentionShape;
        // Resume admission bounds the prompt suffix to 8192 tokens. Decode
        // appends share this runner but have an independent output allowance;
        // both phases are bounded by the admitted logical context ceiling.
        if (end > checkpoint.max_context_tokens) return error.CompactionAppendLimit;
        const heads = try state.layer(layer);
        if (heads.len == 0 or heads.len > 64 or heads[0].dim == 0 or heads[0].dim > 1024) return error.InvalidAttentionShape;
        const dim: usize = heads[0].dim;
        const count = rows * heads.len * dim;
        if (keys.ptr == 0 or values.ptr == 0 or keys.len < count * 4 or values.len < count * 4) return error.InvalidAttentionShape;
        for (heads, 0..) |head, i| {
            try storage.validateCompressed(head);
            if (head.head != i or head.dim != dim or head.logical_length != first_position or head.rows > head.capacity or
                head.capacity == 0 or head.capacity > 262144 or head.start >= head.capacity or head.window > 131072)
                return error.InvalidAttentionShape;
            for ([_]Buffer{ head.keys, head.values, head.bias, head.positions, head.coverage_ends, head.encoded_keys, head.encoded_values, head.spans }) |source|
                if (overlaps(keys, source) or overlaps(values, source)) return error.InvalidAttentionShape;
        }
        var descriptors: [64]Descriptor = undefined;
        for (heads, 0..) |*head, i| {
            const required = head.rows + rows;
            const capacity = if (head.window == 0) ((required + 255) / 256) * 256 else @max(required, @as(usize, head.window) + 512);
            try state.grow(head, capacity, self.max_device_bytes, control);
            descriptors[i] = .{ .keys = head.keys.ptr, .values = head.values.ptr, .bias = head.bias.ptr, .positions = head.positions.ptr, .coverage_ends = head.coverage_ends.ptr, .rows = head.rows, .capacity = head.capacity, .start = head.start, .encoded_keys = head.encoded_keys.ptr, .encoded_values = head.encoded_values.ptr, .spans = head.spans.ptr, .compressed_rows = head.compressed_rows, .span_count = head.span_count };
        }
        try self.reserve(&self.descriptors, heads.len * @sizeOf(Descriptor));
        try self.reserve(&self.status, @sizeOf(c_int));
        var status: c_int = 0;
        errdefer self.context.synchronize() catch {};
        try self.descriptors.copyFromHost(self.context, std.mem.sliceAsBytes(descriptors[0..heads.len]));
        try self.status.copyFromHost(self.context, std.mem.asBytes(&status));
        try self.launch(if (state.precision == .f16) self.program.function(.append_f16) else self.program.function(.append_f32), (count + 255) / 256, 1, .{ keys.ptr, values.ptr, self.descriptors.ptr, int(heads.len), int(dim), int(rows), first_position, self.status.ptr });
        try self.status.copyToHost(self.context, std.mem.asBytes(&status));
        try self.context.synchronize();
        if (status != 0) return error.NonFiniteAttention;
        try control.check();
        for (heads) |*head| {
            head.rollback_floor = first_position;
            head.rows += rows;
            head.logical_length = end;
        }
        for (state.heads) |head| if (head.logical_length != end) return;
        state.logical_length = end;
    }

    /// Synchronous, bounded dispatch. No source buffers are mutated. A failed
    /// request may have partially written its private output, which is invalid.
    pub fn attend(self: *Runner, request: Request, control: Control) !void {
        try control.check();
        try self.context.makeCurrent();
        if (try self.context.streamCaptureActive()) return error.CompactionDuringGraphCapture;
        if (request.heads.len == 0 or request.heads.len > 64 or request.query_heads == 0 or request.query_heads > 256 or
            request.query_heads % request.heads.len != 0 or request.query_rows == 0 or request.query_rows > checkpoint.max_context_tokens or
            !std.math.isFinite(request.scale) or request.scale <= 0 or !std.math.isFinite(request.softcap) or request.softcap < 0)
            return error.InvalidAttentionShape;
        _ = std.math.add(u64, request.first_query_position, request.query_rows - 1) catch return error.InvalidAttentionShape;
        const dim: usize = request.heads[0].dim;
        if (dim == 0 or dim > 1024) return error.InvalidAttentionShape;
        const count = request.query_rows * request.query_heads * dim;
        if (request.queries.ptr == 0 or request.output.ptr == 0 or request.queries.len < count * 4 or request.output.len < count * 4)
            return error.InvalidAttentionShape;
        if (overlaps(request.queries, request.output)) return error.InvalidAttentionShape;
        if (request.log_mass) |mass| if (mass.ptr == 0 or mass.len < request.query_rows * request.query_heads * 4 or
            overlaps(mass, request.queries) or overlaps(mass, request.output)) return error.InvalidAttentionShape;
        var descriptors: [64]Descriptor = undefined;
        var max_rows: usize = 0;
        var compressed = false;
        for (request.heads, 0..) |head, i| {
            if (head.dim != dim or head.layer != request.heads[0].layer or head.window != request.heads[0].window or
                head.head != i or head.rows == 0 or head.rows > head.capacity or head.capacity > 262144 or
                head.start >= head.capacity or head.bias.ptr == 0 or
                head.positions.ptr == 0 or head.coverage_ends.ptr == 0)
                return error.InvalidAttentionShape;
            try storage.validateCompressed(head);
            compressed = compressed or head.compressed_rows != 0;
            const kv_bytes = (head.capacity - head.compressed_rows) * dim * @as(usize, if (request.precision == .f16) 2 else 4);
            if (kv_bytes != 0 and (head.keys.ptr == 0 or head.values.ptr == 0)) return error.InvalidAttentionShape;
            if (head.keys.len < kv_bytes or head.values.len < kv_bytes or head.bias.len < head.capacity * 4 or
                head.positions.len < head.capacity * 8 or head.coverage_ends.len < head.capacity * 8) return error.InvalidAttentionShape;
            for ([_]Buffer{ head.keys, head.values, head.bias, head.positions, head.coverage_ends, head.encoded_keys, head.encoded_values, head.spans }) |source| {
                if (overlaps(request.output, source)) return error.InvalidAttentionShape;
                if (request.log_mass) |mass| if (overlaps(mass, source)) return error.InvalidAttentionShape;
            }
            max_rows = @max(max_rows, head.rows);
            descriptors[i] = .{ .keys = head.keys.ptr, .values = head.values.ptr, .bias = head.bias.ptr, .positions = head.positions.ptr, .coverage_ends = head.coverage_ends.ptr, .rows = head.rows, .capacity = head.capacity, .start = head.start, .encoded_keys = head.encoded_keys.ptr, .encoded_values = head.encoded_values.ptr, .spans = head.spans.ptr, .compressed_rows = head.compressed_rows, .span_count = head.span_count };
        }
        const splits = splitCount(max_rows);
        const per_row = request.query_heads * splits * (dim + 2) * 4;
        const rotation_per_row = if (compressed) request.query_heads * dim * 4 else 0;
        const chunk_rows = @min(@as(usize, 16), self.max_scratch_bytes / (per_row + rotation_per_row));
        if (chunk_rows == 0) return error.CompactionWorkspaceLimit;
        try self.reserve(&self.descriptors, @sizeOf(Descriptor) * request.heads.len);
        try self.reserve(&self.partials, @min(request.query_rows, chunk_rows) * per_row);
        if (compressed) try self.reserve(&self.rotated_queries, @min(request.query_rows, chunk_rows) * rotation_per_row);
        // Keep stack descriptors alive on all paths, including launch/cancel
        // failures after an asynchronous copy was queued.
        errdefer self.context.synchronize() catch {};
        try self.descriptors.copyFromHost(self.context, std.mem.sliceAsBytes(descriptors[0..request.heads.len]));
        var offset: usize = 0;
        while (offset < request.query_rows) {
            try control.check();
            const rows = @min(chunk_rows, request.query_rows - offset);
            const q = request.queries.ptr + offset * request.query_heads * dim * 4;
            const out = request.output.ptr + offset * request.query_heads * dim * 4;
            const mass = if (request.log_mass) |buffer| buffer.ptr + offset * request.query_heads * 4 else @as(usize, 0);
            const position = request.first_query_position + offset;
            if (compressed) {
                try self.launch(self.program.function(.rotate_queries), rows * request.query_heads, 1, .{ q, self.rotated_queries.ptr, int(dim) });
                try self.launch(if (request.precision == .f16) self.program.function(.rotated_f16) else self.program.function(.rotated_f32), splits, rows * request.query_heads, .{ q, self.rotated_queries.ptr, self.descriptors.ptr, self.partials.ptr, int(request.query_heads), int(request.heads.len), int(dim), int(splits), position, request.scale, request.softcap, @as(u64, request.heads[0].window) });
            } else {
                try self.launch(if (request.precision == .f16) self.program.function(.partial_f16) else self.program.function(.partial_f32), splits, rows * request.query_heads, .{ q, self.descriptors.ptr, self.partials.ptr, int(request.query_heads), int(request.heads.len), int(dim), int(splits), position, request.scale, request.softcap, @as(u64, request.heads[0].window) });
            }
            try self.launch(self.program.function(.merge), rows * request.query_heads, 1, .{ self.partials.ptr, out, mass, int(dim), int(splits) });
            // Bound cancellation latency and retire scratch before reuse.
            try self.context.synchronize();
            offset += rows;
        }
        try control.check();
    }

    /// Lay out the planned table for `state`'s donor layers once.
    fn preparePlanned(self: *Runner, state: *storage.DeviceState) !void {
        if (self.slots_allocator != null) return;
        var layers: usize = 0;
        var max_heads: usize = 0;
        var index: usize = 0;
        while (index < state.heads.len) {
            const first = state.heads[index].layer;
            var end = index + 1;
            while (end < state.heads.len and state.heads[end].layer == first) : (end += 1) {}
            layers += 1;
            max_heads = @max(max_heads, end - index);
            index = end;
        }
        if (layers == 0 or layers > 256 or max_heads == 0 or max_heads > 64) return error.InvalidAttentionShape;
        const stride = std.mem.alignForward(usize, 2 * max_heads * @sizeOf(Descriptor) + @sizeOf(u64), 256);
        const slots = try state.allocator.alloc(Slot, layers);
        errdefer state.allocator.free(slots);
        index = 0;
        for (slots, 0..) |*slot, at| {
            const head = state.heads[index];
            var end = index + 1;
            while (end < state.heads.len and state.heads[end].layer == head.layer) : (end += 1) {}
            // A local window keeps at most its window plus one append; a
            // full-history layer at most the admitted context.
            var kept: usize = if (head.window != 0) @as(usize, head.window) + 512 else checkpoint.max_context_tokens;
            for (state.heads[index..end]) |member| kept = @max(kept, member.capacity);
            slot.* = .{ .layer = head.layer, .offset = at * stride, .heads = end - index, .dim = head.dim, .window = head.window, .max_splits = splitCount(kept) };
            index = end;
        }
        try self.reserve(&self.table, layers * stride);
        try self.reserve(&self.planned_status, @sizeOf(c_int));
        const zero: c_int = 0;
        try self.planned_status.copyFromHost(self.context, std.mem.asBytes(&zero));
        const alloc_host = self.context.driver.fns.cuMemAllocHost orelse return error.CudaSymbolMissing;
        var host: ?*anyopaque = null;
        if (alloc_host(&host, @sizeOf(c_int)) != driver.CUDA_SUCCESS or host == null) return error.CudaHostAllocationFailed;
        @as(*c_int, @ptrCast(@alignCast(host.?))).* = 0;
        self.status_host = host;
        self.slots = slots;
        self.slots_allocator = state.allocator;
    }

    fn slotFor(self: *Runner, layer: u32) !*Slot {
        for (self.slots) |*slot| if (slot.layer == layer) return slot;
        return error.UnsupportedKvSnapshotLayout;
    }

    /// The layer's slot when it is settled for the append of `rows` rows at
    /// `first_position` and its heads still stand there, else null.
    pub fn settledSlot(self: *Runner, state: *storage.DeviceState, layer: u32, first_position: u64, rows: usize) ?*const Slot {
        if (self.slots_allocator == null) return null;
        const slot = self.slotFor(layer) catch return null;
        if (!slot.settled or slot.first != first_position or slot.rows != rows) return null;
        const heads = state.layer(layer) catch return null;
        for (heads) |head| if (head.logical_length != first_position + rows) return null;
        return slot;
    }

    /// The layer's slot when its settled append ends at `end` and its heads
    /// stand there: what a layer reading this donor's rows attends.
    pub fn settledThrough(self: *Runner, state: *storage.DeviceState, layer: u32, end: u64) ?*const Slot {
        if (self.slots_allocator == null) return null;
        const slot = self.slotFor(layer) catch return null;
        if (!slot.settled or slot.first + slot.rows != end) return null;
        return self.settledSlot(state, layer, slot.first, slot.rows);
    }

    /// Do the host side of one donor layer's append of `rows` rows at
    /// `first_position` before any kernel runs: trim the local window of the
    /// preceding completed append, grow, write the descriptors before and
    /// after the append and the position word into the layer's table
    /// region (stream-ordered after every earlier launch), and advance the
    /// rows and logical lengths. The append and attention kernels then take
    /// only device addresses and fixed shapes, so a recorded frame repeats
    /// them at any step. Settling again for the same append is a no-op: a
    /// frame that is refused or declined after it runs unframed with the
    /// same table. Nothing changes on failure.
    pub fn settle(self: *Runner, state: *storage.DeviceState, layer: u32, first_position: u64, rows: usize, control: Control) !*const Slot {
        try control.check();
        if (state.context != self.context) return error.InvalidCudaState;
        try self.context.makeCurrent();
        if (try self.context.streamCaptureActive()) return error.CompactionDuringGraphCapture;
        try self.preparePlanned(state);
        if (self.settledSlot(state, layer, first_position, rows)) |slot| return slot;
        const slot = try self.slotFor(layer);
        // Once per pass: the first donor layer settles first in every pass.
        if (slot == &self.slots[0]) try self.pollPlannedStatus();
        if (rows == 0 or rows > 512 or first_position < state.initial_logical_length) return error.InvalidAttentionShape;
        const end = std.math.add(u64, first_position, rows) catch return error.InvalidAttentionShape;
        if (end > checkpoint.max_context_tokens) return error.CompactionAppendLimit;
        const heads = try state.layer(layer);
        if (heads.len != slot.heads or heads[0].dim != slot.dim) return error.InvalidAttentionShape;
        for (heads, 0..) |head, i| {
            try storage.validateCompressed(head);
            if (head.head != i or head.dim != slot.dim or head.logical_length != first_position or head.rows > head.capacity or
                head.capacity == 0 or head.capacity > 262144 or head.start >= head.capacity or head.window > 131072)
                return error.InvalidAttentionShape;
        }
        // The trim and growth change no logical row; the append's
        // bookkeeping is committed only once the table is written.
        for (heads) |*head| if (head.window != 0 and head.rows > head.window) {
            const drop = head.rows - head.window;
            head.start = (head.start + drop) % head.capacity;
            head.rows -= drop;
            head.rollback_floor = head.logical_length;
        };
        for (heads) |*head| {
            const required = head.rows + rows;
            const capacity = if (head.window == 0) ((required + 255) / 256) * 256 else @max(required, @as(usize, head.window) + 512);
            try state.grow(head, capacity, self.max_device_bytes, control);
        }
        var region: [2 * 64 * @sizeOf(Descriptor) + @sizeOf(u64)]u8 align(8) = undefined;
        const before: []Descriptor = @as([*]Descriptor, @ptrCast(&region))[0..heads.len];
        const after: []Descriptor = @as([*]Descriptor, @ptrCast(&region))[heads.len .. 2 * heads.len];
        var max_rows: usize = 0;
        var compressed = false;
        for (heads, before, after) |head, *pre, *post| {
            pre.* = descriptor(head);
            post.* = pre.*;
            post.rows = head.rows + rows;
            max_rows = @max(max_rows, head.rows + rows);
            compressed = compressed or head.compressed_rows != 0;
        }
        const position_at = 2 * heads.len * @sizeOf(Descriptor);
        std.mem.writeInt(u64, region[position_at..][0..8], first_position, .little);
        const target = try self.table.borrowRange(slot.offset, position_at + @sizeOf(u64));
        try target.copyFromHost(self.context, region[0 .. position_at + @sizeOf(u64)]);
        for (heads) |*head| {
            head.rollback_floor = first_position;
            head.rows += rows;
            head.logical_length = end;
        }
        var all = true;
        for (state.heads) |head| all = all and head.logical_length == end;
        if (all) state.logical_length = end;
        slot.first = first_position;
        slot.rows = rows;
        slot.splits = splitCount(max_rows);
        slot.compressed = compressed;
        slot.settled = true;
        return slot;
    }

    /// The layer's descriptors as they stand now, as its slot's "after"
    /// table, for an attention with no append of its own at `position` (a
    /// shared layer reading a donor that was not settled this pass).
    pub fn settleCurrent(self: *Runner, state: *storage.DeviceState, layer: u32, position: u64, control: Control) !*const Slot {
        try control.check();
        try self.context.makeCurrent();
        if (try self.context.streamCaptureActive()) return error.CompactionDuringGraphCapture;
        try self.preparePlanned(state);
        const slot = try self.slotFor(layer);
        const heads = try state.layer(layer);
        if (heads.len != slot.heads) return error.InvalidAttentionShape;
        var region: [2 * 64 * @sizeOf(Descriptor) + @sizeOf(u64)]u8 align(8) = undefined;
        const after: []Descriptor = @as([*]Descriptor, @ptrCast(&region))[heads.len .. 2 * heads.len];
        var max_rows: usize = 0;
        var compressed = false;
        for (heads, after) |head, *post| {
            try storage.validateCompressed(head);
            post.* = descriptor(head);
            max_rows = @max(max_rows, head.rows);
            compressed = compressed or head.compressed_rows != 0;
        }
        const position_at = 2 * heads.len * @sizeOf(Descriptor);
        std.mem.writeInt(u64, region[position_at..][0..8], position, .little);
        const from = heads.len * @sizeOf(Descriptor);
        const target = try self.table.borrowRange(slot.offset + from, position_at + @sizeOf(u64) - from);
        try target.copyFromHost(self.context, region[from .. position_at + @sizeOf(u64)]);
        // Not an append: a later settle of this layer writes both tables.
        slot.settled = false;
        slot.first = position;
        slot.splits = splitCount(max_rows);
        slot.compressed = compressed;
        return slot;
    }

    fn descriptor(head: storage.Head) Descriptor {
        return .{ .keys = head.keys.ptr, .values = head.values.ptr, .bias = head.bias.ptr, .positions = head.positions.ptr, .coverage_ends = head.coverage_ends.ptr, .rows = head.rows, .capacity = head.capacity, .start = head.start, .encoded_keys = head.encoded_keys.ptr, .encoded_values = head.encoded_values.ptr, .spans = head.spans.ptr, .compressed_rows = head.compressed_rows, .span_count = head.span_count };
    }

    fn beforeTable(self: *const Runner, slot: *const Slot) u64 {
        return self.table.ptr + slot.offset;
    }
    fn afterTable(self: *const Runner, slot: *const Slot) u64 {
        return self.table.ptr + slot.offset + slot.heads * @sizeOf(Descriptor);
    }
    fn positionWord(self: *const Runner, slot: *const Slot) u64 {
        return self.table.ptr + slot.offset + 2 * slot.heads * @sizeOf(Descriptor);
    }

    /// What a recorded frame bakes in from the slot: a change records it
    /// again (`settlePlanStepKv`).
    pub fn slotFacts(self: *const Runner, slot: *const Slot) [6]u64 {
        return .{ self.table.ptr + slot.offset, self.planned_status.ptr, slot.splits, slot.heads, slot.dim, @intFromBool(slot.compressed) };
    }

    /// Launch the settled append of `rows` rows. No synchronization; its
    /// non-finite status is sticky (`checkPlannedStatus`).
    pub fn launchAppend(self: *Runner, precision: storage.Precision, slot: *const Slot, keys: Buffer, values: Buffer, rows: usize) !void {
        if (!slot.settled or rows != slot.rows) return error.InvalidAttentionMatchCache;
        const count = rows * slot.heads * slot.dim;
        if (keys.ptr == 0 or values.ptr == 0 or keys.len < count * 4 or values.len < count * 4) return error.InvalidAttentionShape;
        try self.launch(if (precision == .f16) self.program.function(.append_word_f16) else self.program.function(.append_word_f32), (count + 255) / 256, 1, .{ keys.ptr, values.ptr, self.beforeTable(slot), int(slot.heads), int(slot.dim), int(rows), self.positionWord(slot), self.planned_status.ptr });
    }

    /// Scratch a planned attention of `query_rows` rows takes from the slot.
    pub fn attendScratch(self: *const Runner, slot: *const Slot, query_rows: usize, query_heads: usize) !AttendScratch {
        if (query_rows == 0 or query_heads == 0 or query_heads > 256 or query_heads % slot.heads != 0 or slot.splits == 0) return error.InvalidAttentionShape;
        const per_row = query_heads * @max(slot.splits, slot.max_splits) * (slot.dim + 2) * 4;
        const rotation_per_row = if (slot.compressed) query_heads * slot.dim * 4 else 0;
        const chunk_rows = @min(@as(usize, 16), self.max_scratch_bytes / (per_row + rotation_per_row));
        if (chunk_rows == 0) return error.CompactionWorkspaceLimit;
        const rows = @min(query_rows, chunk_rows);
        return .{ .chunk_rows = chunk_rows, .partial_bytes = rows * per_row, .rotated_bytes = rows * rotation_per_row };
    }

    /// Launch the attention over the slot's settled "after" table. Chunks
    /// of query rows reuse the scratch in stream order; nothing synchronizes.
    pub fn launchAttend(self: *Runner, precision: storage.Precision, slot: *const Slot, request: PlannedAttend) !void {
        const dim = slot.dim;
        const count = request.query_rows * request.query_heads * dim;
        if (request.queries.ptr == 0 or request.output.ptr == 0 or request.queries.len < count * 4 or request.output.len < count * 4 or
            !std.math.isFinite(request.scale) or request.scale <= 0 or !std.math.isFinite(request.softcap) or request.softcap < 0)
            return error.InvalidAttentionShape;
        if (overlaps(request.queries, request.output)) return error.InvalidAttentionShape;
        const per_row = request.query_heads * slot.splits * (dim + 2) * 4;
        if (request.chunk_rows == 0 or request.partials.len < @min(request.query_rows, request.chunk_rows) * per_row) return error.CompactionWorkspaceLimit;
        if (slot.compressed and request.rotated.len < @min(request.query_rows, request.chunk_rows) * request.query_heads * dim * 4) return error.CompactionWorkspaceLimit;
        const table = self.afterTable(slot);
        const word = self.positionWord(slot);
        var offset: usize = 0;
        while (offset < request.query_rows) {
            const rows = @min(request.chunk_rows, request.query_rows - offset);
            const q = request.queries.ptr + offset * request.query_heads * dim * 4;
            const out = request.output.ptr + offset * request.query_heads * dim * 4;
            const mass = if (request.log_mass) |buffer| buffer.ptr + offset * request.query_heads * 4 else @as(usize, 0);
            const position_offset = request.position_offset + offset;
            if (slot.compressed) {
                try self.launch(self.program.function(.rotate_queries), rows * request.query_heads, 1, .{ q, request.rotated.ptr, int(dim) });
                try self.launch(if (precision == .f16) self.program.function(.rotated_word_f16) else self.program.function(.rotated_word_f32), slot.splits, rows * request.query_heads, .{ q, request.rotated.ptr, table, request.partials.ptr, int(request.query_heads), int(slot.heads), int(dim), int(slot.splits), word, @as(u64, position_offset), request.scale, request.softcap, @as(u64, slot.window) });
            } else {
                try self.launch(if (precision == .f16) self.program.function(.partial_word_f16) else self.program.function(.partial_word_f32), slot.splits, rows * request.query_heads, .{ q, @as(u64, 0), table, request.partials.ptr, int(request.query_heads), int(slot.heads), int(dim), int(slot.splits), word, @as(u64, position_offset), request.scale, request.softcap, @as(u64, slot.window) });
            }
            try self.launch(self.program.function(.merge), rows * request.query_heads, 1, .{ request.partials.ptr, out, mass, int(dim), int(slot.splits) });
            offset += rows;
        }
    }

    /// Read the sticky planned status, fenced: after every planned launch so
    /// far. Use where the host waits anyway (eager calls, export).
    pub fn checkPlannedStatus(self: *Runner) !void {
        if (self.planned_status.ptr == 0) return;
        try self.context.makeCurrent();
        if (try self.context.streamCaptureActive()) return error.CompactionDuringGraphCapture;
        var status: c_int = 0;
        try self.planned_status.copyToHost(self.context, std.mem.asBytes(&status));
        try self.context.synchronize();
        if (status != 0) return error.NonFiniteAttention;
    }

    /// Read the pinned status copy the last settle queued and queue a new
    /// one: a frame's non-finite append is reported a step or two later,
    /// with no wait.
    fn pollPlannedStatus(self: *Runner) !void {
        const host = self.status_host orelse return;
        if (@as(*volatile c_int, @ptrCast(@alignCast(host))).* != 0) return error.NonFiniteAttention;
        const copy = self.context.driver.fns.cuMemcpyDtoHAsync;
        if (copy(host, self.planned_status.ptr, @sizeOf(c_int), self.context.stream) != driver.CUDA_SUCCESS) return error.CudaDriverError;
    }

    fn launch(self: *Runner, function: driver.CUfunction, x: usize, y: usize, args: anytype) !void {
        const names = @typeInfo(@TypeOf(args)).@"struct".field_names;
        const Types = comptime blk: {
            var types: [names.len]type = undefined;
            for (names, 0..) |name, i| types[i] = @FieldType(@TypeOf(args), name);
            break :blk types;
        };
        var values: @Tuple(&Types) = undefined;
        var params: [names.len]?*anyopaque = undefined;
        inline for (0..names.len) |i| {
            values[i] = args[i];
            params[i] = @ptrCast(&values[i]);
        }
        try self.context.launchKernel(function, @intCast(x), @intCast(y), 1, 256, 1, 1, 0, self.context.stream, &params, null);
    }
};

fn int(value: usize) c_int {
    return @intCast(value);
}

fn overlaps(a: Buffer, b: Buffer) bool {
    // Difference comparison avoids wrapping a pointer plus its buffer length.
    return if (a.ptr >= b.ptr) a.ptr - b.ptr < b.len else b.ptr - a.ptr < a.len;
}
