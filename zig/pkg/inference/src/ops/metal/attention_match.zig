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

//! A fitted (attention matched) KV cache on Metal: a restored checkpoint's
//! rows, their positions, coverage and bias, appended to and attended over
//! by the programs of `attention_match_decode.metal`.
//!
//! A layer's heads share one ring capacity in five planes (keys, values,
//! bias, positions, coverage ends). Each head keeps its own row count and
//! ring start on the host; they reach the kernels by value in the launch
//! parameters (`setBytes`), so a frame the host encodes ahead of the one the
//! GPU runs reads its own copy and no table is shared between frames.
//! Capacity is fixed at upload: a local layer keeps its window plus one
//! append of at most 512 rows, a full-history layer its rows plus the
//! request's admitted appends. Nothing grows inside an open frame.
//!
//! Settling an append (`DeviceState.settle`) is host bookkeeping done at
//! encode time, before the append's kernel: trim the local window of the
//! previous append, then advance rows and logical lengths. A non-finite
//! appended value sets a sticky status word the host reads at the next
//! pass, or fenced at activity and export checks.
//!
//! Rotated (rotated4) rows of a full-history head keep their packed bytes:
//! such a layer adds an index plane (packed row or exact row per physical
//! row) and packed key and value planes, and its exact planes hold only the
//! exact rows. Its attention rotates the queries first.
//!
//! The planes are Shared storage. Cloning (`DeviceState.clone`), snapshots
//! (`DeviceState.download`) and installs fence submitted frames and then
//! work on the host, so a shadow can copy a fitted cache and a resumed
//! checkpoint can be exported again.
const std = @import("std");
const build_options = @import("build_options");
const metal_runtime = @import("../../backends/metal_runtime.zig");
const MetalTensor = @import("../../backends/metal_tensor.zig").MetalTensor;
const checkpoint = @import("../../runtime/kv/attention_match_checkpoint.zig");
const device_bytes = @import("../../runtime/kv/attention_match_device_bytes.zig");
const half_exact = @import("../../runtime/kv/half_exact.zig");
const Control = @import("../../runtime/kv/attention_match.zig").Control;
const storage_runtime = @import("../../runtime/kv/storage_runtime.zig");
const packed_storage = @import("../../runtime/kv/attention_match_packed.zig");
const rotated = @import("../../runtime/kv/turboquant_rotated.zig");
const attention_match_snapshot = @import("../../runtime/kv/attention_match_snapshot.zig");

pub const Precision = device_bytes.Precision;
pub const max_heads = 64;
/// Kept rows one split partial covers (`antfly_attention_match_tile`).
pub const split_rows: usize = 64;

pub fn splitCount(rows: usize) usize {
    return (rows + split_rows - 1) / split_rows;
}

/// Rows one append or one attention call takes.
pub const max_call_rows = 512;
/// Bound on a call's split partials; longer query runs are chunked.
const max_scratch_bytes: usize = 64 * 1024 * 1024;

extern fn antfly_metal_buffer_contents(handle: *anyopaque) ?*anyopaque;

/// Launch parameters shared by every program (`antfly_attention_match_params`).
pub const Params = extern struct {
    query_heads: u32 = 0,
    kv_heads: u32 = 0,
    dim: u32 = 0,
    splits: u32 = 0,
    capacity: u32 = 0,
    rows: u32 = 0,
    first_position: u32 = 0,
    window: u32 = 0,
    scale: f32 = 0,
    softcap: f32 = 0,
    reserved0: u32 = 0,
    reserved1: u32 = 0,
    head_rows: [max_heads]u32 = @splat(0),
    head_start: [max_heads]u32 = @splat(0),
    /// Exact key/value row of physical row r is head_exact_base[h] + r
    /// (appends; every row of a layer without rotated rows).
    head_exact_base: [max_heads]i32 = @splat(0),
};
comptime {
    if (@sizeOf(Params) != 48 + 3 * 4 * max_heads) @compileError("attention match params ABI");
}

/// Program indices of `antfly_metal_decode_runtime_attention_match_step`.
pub const Kernel = enum(u32) {
    partial_f16 = 0,
    partial_f32 = 1,
    merge = 2,
    append_f16 = 3,
    append_f32 = 4,
    rotate_queries = 5,
    packed_f16 = 6,
    packed_f32 = 7,
    append_indexed_f16 = 8,
    append_indexed_f32 = 9,
};

pub const Head = struct {
    rows: usize = 0,
    start: usize = 0,
    logical_length: u64 = 0,
    compacted_until: u64 = 0,
    /// Earliest position recoverable without restoring evicted local rows.
    rollback_floor: u64 = 0,
    /// Rotated (compressed) rows: the checkpoint's span table (owned by the
    /// device state) and the head's first row in the layer's packed planes.
    compressed_rows: usize = 0,
    spans: []const packed_storage.Span = &.{},
    packed_base: usize = 0,
    /// First exact row of this head in the layer's key and value planes.
    exact_start: usize = 0,
};

pub const Layer = struct {
    layer: u32 = 0,
    window: u32 = 0,
    dim: u32 = 0,
    capacity: usize = 0,
    heads: []Head = &.{},
    keys: ?MetalTensor = null,
    values: ?MetalTensor = null,
    bias: ?MetalTensor = null,
    positions: ?MetalTensor = null,
    coverage_ends: ?MetalTensor = null,
    /// A layer with rotated rows: per-row codes (packed row p >= 0, exact
    /// row -e - 1) and the packed key and value rows of all its heads.
    row_index: ?MetalTensor = null,
    packed_keys: ?MetalTensor = null,
    packed_values: ?MetalTensor = null,
    /// Rows of the key and value planes (capacity per head less each head's
    /// compressed rows) and of the packed planes.
    exact_rows: usize = 0,
    packed_rows: usize = 0,

    fn maxRows(self: *const Layer) usize {
        var rows: usize = 0;
        for (self.heads) |head| rows = @max(rows, head.rows);
        return rows;
    }

    fn isPacked(self: *const Layer) bool {
        return self.row_index != null;
    }

    fn exactBase(self: *const Layer, h: usize) i64 {
        const head = self.heads[h];
        return @as(i64, @intCast(head.exact_start)) - @as(i64, @intCast(head.compressed_rows));
    }

    fn params(self: *const Layer) Params {
        var result: Params = .{ .kv_heads = @intCast(self.heads.len), .dim = self.dim, .capacity = @intCast(self.capacity), .window = self.window };
        for (self.heads, 0..) |head, i| {
            result.head_rows[i] = @intCast(head.rows);
            result.head_start[i] = @intCast(head.start);
            result.head_exact_base[i] = @intCast(self.exactBase(i));
        }
        return result;
    }

    /// Bytes of a per-row plane (bias, positions, coverage, index).
    fn planeBytes(self: *const Layer, width: usize) usize {
        return self.capacity * self.heads.len * width;
    }

    fn exactBytes(self: *const Layer, element: usize) usize {
        return self.exact_rows * @as(usize, self.dim) * element;
    }

    /// Lay out the planes for `capacity` rows a head: each head's exact rows
    /// follow the previous head's, less its compressed rows.
    fn layOut(self: *Layer, capacity: usize) void {
        self.capacity = capacity;
        var exact: usize = 0;
        var packed_rows: usize = 0;
        for (self.heads) |*head| {
            head.exact_start = exact;
            head.packed_base = packed_rows;
            exact += capacity - head.compressed_rows;
            packed_rows += head.compressed_rows;
        }
        self.exact_rows = exact;
        self.packed_rows = packed_rows;
    }

    fn allocate(self: *Layer, allocator: std.mem.Allocator, raw: *anyopaque, element: usize) !usize {
        const dim: usize = self.dim;
        self.keys = try allocShared(allocator, raw, self.exactBytes(element));
        self.values = try allocShared(allocator, raw, self.exactBytes(element));
        self.bias = try allocShared(allocator, raw, self.planeBytes(4));
        self.positions = try allocShared(allocator, raw, self.planeBytes(4));
        self.coverage_ends = try allocShared(allocator, raw, self.planeBytes(4));
        var bytes = 2 * self.exactBytes(element) + self.planeBytes(12);
        if (self.packed_rows != 0) {
            self.row_index = try allocShared(allocator, raw, self.planeBytes(4));
            self.packed_keys = try allocShared(allocator, raw, self.packed_rows * rotated.rowBytes(dim));
            self.packed_values = try allocShared(allocator, raw, self.packed_rows * packed_storage.valueBytes(self.dim));
            bytes += self.planeBytes(4) + self.packed_rows * (rotated.rowBytes(dim) + packed_storage.valueBytes(self.dim));
        }
        return bytes;
    }

    fn deinitPlanes(self: *Layer) void {
        inline for (.{ "keys", "values", "bias", "positions", "coverage_ends", "row_index", "packed_keys", "packed_values" }) |name| {
            if (@field(self, name)) |*tensor| tensor.deinit();
            @field(self, name) = null;
        }
    }
};

/// Host views of a layer's Shared planes. Valid only while no submitted
/// frame can write them (callers fence first).
const LayerView = struct {
    layer: *const Layer,
    element: usize,
    keys: [*]u8,
    values: [*]u8,
    bias: [*]f32,
    positions: [*]u32,
    ends: [*]u32,
    index: ?[*]i32 = null,
    packed_keys: ?[*]u8 = null,
    packed_values: ?[*]u8 = null,

    fn of(item: *const Layer, precision: Precision) !LayerView {
        var view: LayerView = .{
            .layer = item,
            .element = if (precision == .f16) 2 else 4,
            .keys = @ptrCast(try contents(&item.keys.?)),
            .values = @ptrCast(try contents(&item.values.?)),
            .bias = @ptrCast(@alignCast(try contents(&item.bias.?))),
            .positions = @ptrCast(@alignCast(try contents(&item.positions.?))),
            .ends = @ptrCast(@alignCast(try contents(&item.coverage_ends.?))),
        };
        if (item.row_index) |*tensor| {
            view.index = @ptrCast(@alignCast(try contents(tensor)));
            view.packed_keys = @ptrCast(try contents(&item.packed_keys.?));
            view.packed_values = @ptrCast(try contents(&item.packed_values.?));
        }
        return view;
    }

    /// The exact plane row of head `h`'s physical row, or null for a
    /// packed row (then `packed` receives its packed row).
    fn exactRow(self: LayerView, h: usize, physical: usize, packed_row: *usize) ?usize {
        if (self.index) |index| {
            const code = index[h * self.layer.capacity + physical];
            if (code >= 0) {
                packed_row.* = @intCast(code);
                return null;
            }
            return @intCast(-(@as(i64, code) + 1));
        }
        return @intCast(self.layer.exactBase(h) + @as(i64, @intCast(physical)));
    }

    fn readRow(self: LayerView, plane: [*]u8, row: usize, output: []f32) void {
        const dim: usize = self.layer.dim;
        if (self.element == 2) {
            const halves: [*]const f16 = @ptrCast(@alignCast(plane));
            for (output, halves[row * dim ..][0..dim]) |*out, value| out.* = half_exact.decode(value);
        } else {
            const floats: [*]const f32 = @ptrCast(@alignCast(plane));
            @memcpy(output, floats[row * dim ..][0..dim]);
        }
    }
};

pub const DeviceState = struct {
    allocator: std.mem.Allocator,
    runtime: *metal_runtime.RawMetalDecodeRuntime,
    precision: Precision,
    layers: []Layer = &.{},
    head_storage: []Head = &.{},
    logical_length: u64,
    initial_logical_length: u64,
    allocated_bytes: usize = 0,
    /// Sticky non-finite append status (one u32, Shared storage).
    status: ?MetalTensor = null,

    fn elementBytes(self: *const DeviceState) usize {
        return if (self.precision == .f16) 2 else 4;
    }

    /// Upload a validated checkpoint. `append_tokens` is the request's
    /// admitted appends (prompt suffix plus generated tokens): a
    /// full-history layer's capacity. Rows stay in their checkpoint order,
    /// ring start zero. Rotated (compressed) rows keep their packed bytes
    /// and span table; they occur only in full-history heads.
    pub fn upload(allocator: std.mem.Allocator, runtime: *metal_runtime.RawMetalDecodeRuntime, state: checkpoint.State, precision: Precision, limits: checkpoint.Limits, append_tokens: usize, control: Control) !DeviceState {
        if (comptime !build_options.enable_metal) return error.UnsupportedAttentionMatchRoute;
        try control.check();
        _ = try device_bytes.allocationBytesWithControl(state, precision, limits, control);
        if (state.logical_length > std.math.maxInt(u32) or append_tokens > checkpoint.max_context_tokens or
            state.logical_length + append_tokens > checkpoint.max_context_tokens) return error.KvCheckpointAppendLimit;
        var head_count: usize = 0;
        for (state.donors) |donor| {
            if (donor.heads.len == 0 or donor.heads.len > max_heads) return error.UnsupportedAttentionMatchRoute;
            for (donor.heads) |head| if (head.compressed.rows() != 0 and (donor.window != 0 or head.compressed.version != rotated.version or !rotated.supported(head.dim)))
                return error.UnsupportedAttentionMatchRoute;
            head_count += donor.heads.len;
        }
        var result: DeviceState = .{ .allocator = allocator, .runtime = runtime, .precision = precision, .logical_length = state.logical_length, .initial_logical_length = state.logical_length };
        errdefer result.deinit();
        result.layers = try allocator.alloc(Layer, state.donors.len);
        @memset(result.layers, .{});
        result.head_storage = try allocator.alloc(Head, head_count);
        @memset(result.head_storage, .{});
        const raw: *anyopaque = @ptrCast(runtime);
        result.status = try allocShared(allocator, raw, 4);
        @as(*u32, @ptrCast(@alignCast(try contents(&result.status.?)))).* = 0;
        var cursor: usize = 0;
        for (state.donors, result.layers) |donor, *item| {
            try control.check();
            item.* = .{ .layer = donor.layer, .window = donor.window, .dim = donor.heads[0].dim, .heads = result.head_storage[cursor..][0..donor.heads.len] };
            cursor += donor.heads.len;
            var max_rows: usize = 0;
            for (donor.heads, item.heads) |source, *head| {
                head.* = .{ .rows = source.positions.len, .logical_length = state.logical_length, .rollback_floor = state.logical_length, .compacted_until = source.compacted_until, .compressed_rows = source.compressed.rows() };
                if (head.compressed_rows != 0) head.spans = try allocator.dupe(packed_storage.Span, source.compressed.spans);
                max_rows = @max(max_rows, source.positions.len);
            }
            const capacity = if (donor.window != 0)
                @as(usize, donor.window) + max_call_rows
            else
                std.mem.alignForward(usize, max_rows + append_tokens + 1, 16);
            if (capacity > std.math.maxInt(u32) / 2) return error.KvCheckpointAppendLimit;
            item.layOut(capacity);
            if (item.exact_rows > std.math.maxInt(i32) / 2) return error.KvCheckpointAppendLimit;
            result.allocated_bytes += try item.allocate(allocator, raw, result.elementBytes());
            const view = try LayerView.of(item, precision);
            const dim: usize = item.dim;
            for (donor.heads, item.heads, 0..) |source, head, h| {
                try control.check();
                const base = h * capacity;
                for (source.positions, source.coverage_ends, source.bias, 0..) |position, end, b, row| {
                    view.positions[base + row] = @intCast(position);
                    view.ends[base + row] = @intCast(end);
                    view.bias[base + row] = b;
                    var exact: usize = undefined;
                    if (view.index) |index| switch (source.compressed.index(row)) {
                        .compressed => |packed_row| {
                            index[base + row] = @intCast(head.packed_base + packed_row);
                            continue;
                        },
                        .exact => |offset| {
                            exact = head.exact_start + offset;
                            index[base + row] = -@as(i32, @intCast(exact)) - 1;
                        },
                    } else exact = head.exact_start + row;
                    const keys = source.keys[row * dim ..][0..dim];
                    const values = source.values[row * dim ..][0..dim];
                    if (precision == .f16) {
                        const k: [*]f16 = @ptrCast(@alignCast(view.keys));
                        const v: [*]f16 = @ptrCast(@alignCast(view.values));
                        for (keys, values, 0..) |key, value, d| {
                            k[exact * dim + d] = half_exact.encode(key);
                            v[exact * dim + d] = half_exact.encode(value);
                        }
                    } else {
                        const k: [*]f32 = @ptrCast(@alignCast(view.keys));
                        const v: [*]f32 = @ptrCast(@alignCast(view.values));
                        @memcpy(k[exact * dim ..][0..dim], keys);
                        @memcpy(v[exact * dim ..][0..dim], values);
                    }
                }
                if (head.compressed_rows != 0) {
                    const key_width = rotated.rowBytes(dim);
                    const value_width = packed_storage.valueBytes(item.dim);
                    @memcpy(view.packed_keys.?[head.packed_base * key_width ..][0 .. head.compressed_rows * key_width], source.compressed.keys[0 .. head.compressed_rows * key_width]);
                    @memcpy(view.packed_values.?[head.packed_base * value_width ..][0 .. head.compressed_rows * value_width], source.compressed.values[0 .. head.compressed_rows * value_width]);
                }
            }
        }
        try control.check();
        return result;
    }

    pub fn deinit(self: *DeviceState) void {
        for (self.layers) |*item| item.deinitPlanes();
        for (self.head_storage) |head| self.allocator.free(head.spans);
        if (self.status) |*tensor| tensor.deinit();
        self.allocator.free(self.layers);
        self.allocator.free(self.head_storage);
        self.* = undefined;
    }

    pub fn layer(self: *DeviceState, index: u32) !*Layer {
        for (self.layers) |*item| if (item.layer == index) return item;
        return error.UnsupportedKvSnapshotLayout;
    }

    /// Host side of one donor layer's append of `rows` rows at
    /// `first_position`: trim the local window of the previous append,
    /// check the fixed capacity, then advance rows and logical lengths.
    /// Returns the layer's parameters before the append (what the append
    /// kernel writes after). Nothing changes on failure.
    pub fn settle(self: *DeviceState, index: u32, first_position: u64, rows: usize) !Params {
        const target = try self.layer(index);
        if (rows == 0 or rows > max_call_rows or first_position < self.initial_logical_length) return error.InvalidAttentionShape;
        const end = std.math.add(u64, first_position, rows) catch return error.InvalidAttentionShape;
        if (end > checkpoint.max_context_tokens) return error.CompactionAppendLimit;
        for (target.heads) |head| {
            if (head.logical_length != first_position or head.rows > target.capacity or head.start >= target.capacity) return error.InvalidAttentionMatchCache;
            const kept = if (target.window != 0) @min(head.rows, @as(usize, target.window)) else head.rows;
            if (kept + rows > target.capacity) return error.CompactionAppendLimit;
        }
        for (target.heads) |*head| if (target.window != 0 and head.rows > target.window) {
            const drop = head.rows - target.window;
            head.start = (head.start + drop) % target.capacity;
            head.rows -= drop;
            head.rollback_floor = head.logical_length;
        };
        var before = target.params();
        before.rows = @intCast(rows);
        before.first_position = @intCast(first_position);
        for (target.heads) |*head| {
            head.rollback_floor = first_position;
            head.rows += rows;
            head.logical_length = end;
        }
        var all = true;
        for (self.head_storage) |head| all = all and head.logical_length == end;
        if (all) self.logical_length = end;
        return before;
    }

    /// Roll back only the most recent appends, before local history is
    /// evicted. All heads are checked before any row count changes.
    pub fn truncate(self: *DeviceState, retained: u64) !void {
        if (retained < self.initial_logical_length or retained > self.logical_length) return error.UnsupportedAttentionMatchRollback;
        const removed: usize = @intCast(self.logical_length - retained);
        if (removed == 0) return;
        for (self.layers) |item| for (item.heads) |head| {
            if (head.logical_length != self.logical_length or retained < head.rollback_floor or head.rows <= removed or
                head.rows - removed < head.compressed_rows or
                (item.window > 0 and head.rows - removed < @min(@as(u64, item.window), retained))) return error.UnsupportedAttentionMatchRollback;
        };
        for (self.head_storage) |*head| {
            head.rows -= removed;
            head.logical_length = retained;
        }
        self.logical_length = retained;
    }

    /// The sticky status as the host sees it now (unfenced).
    pub fn statusSet(self: *DeviceState) bool {
        const tensor = if (self.status) |*value| value else return false;
        const raw = contents(tensor) catch return true;
        return @as(*volatile u32, @ptrCast(@alignCast(raw))).* != 0;
    }

    /// Wait for any submitted frame so the host may read or copy the
    /// Shared planes. Refused inside an open frame.
    pub fn fence(self: *DeviceState) !void {
        if (metal_runtime.hasActiveFrame(self.runtime)) return error.CompactionDuringGraphCapture;
        if (metal_runtime.hasSubmittedFrame(self.runtime)) {
            if (metal_runtime.antfly_metal_decode_runtime_wait_frame(self.runtime) != 0) return error.MetalFrameFailed;
        }
    }

    /// An independent copy at the same logical length whose full-history
    /// layers admit `append_tokens` more rows (local layers keep their
    /// window plus one call). Rows are linearized (ring start zero); packed
    /// rows and span tables are copied unchanged. The copy cannot roll back
    /// below its current length.
    pub fn clone(self: *DeviceState, allocator: std.mem.Allocator, append_tokens: usize, control: Control) !DeviceState {
        try control.check();
        try self.fence();
        if (self.statusSet()) return error.NonFiniteAttention;
        if (append_tokens > checkpoint.max_context_tokens or self.logical_length + append_tokens > checkpoint.max_context_tokens) return error.KvCheckpointAppendLimit;
        var result: DeviceState = .{ .allocator = allocator, .runtime = self.runtime, .precision = self.precision, .logical_length = self.logical_length, .initial_logical_length = self.logical_length };
        errdefer result.deinit();
        result.layers = try allocator.alloc(Layer, self.layers.len);
        @memset(result.layers, .{});
        result.head_storage = try allocator.alloc(Head, self.head_storage.len);
        @memset(result.head_storage, .{});
        const raw: *anyopaque = @ptrCast(self.runtime);
        result.status = try allocShared(allocator, raw, 4);
        var cursor: usize = 0;
        for (self.layers, result.layers) |*source, *item| {
            try control.check();
            item.* = .{ .layer = source.layer, .window = source.window, .dim = source.dim, .heads = result.head_storage[cursor..][0..source.heads.len] };
            cursor += source.heads.len;
            for (source.heads, item.heads) |from, *head| {
                if (from.logical_length != self.logical_length) return error.InvalidAttentionMatchCache;
                head.* = .{ .rows = from.rows, .logical_length = from.logical_length, .rollback_floor = from.logical_length, .compacted_until = from.compacted_until, .compressed_rows = from.compressed_rows };
                if (from.compressed_rows != 0) head.spans = try allocator.dupe(packed_storage.Span, from.spans);
            }
            const capacity = if (source.window != 0) source.capacity else std.mem.alignForward(usize, source.maxRows() + append_tokens + 1, 16);
            if (capacity > std.math.maxInt(u32) / 2) return error.KvCheckpointAppendLimit;
            item.layOut(capacity);
            result.allocated_bytes += try item.allocate(allocator, raw, result.elementBytes());
            const from_view = try LayerView.of(source, self.precision);
            const view = try LayerView.of(item, self.precision);
            const row_bytes = @as(usize, item.dim) * view.element;
            for (source.heads, item.heads, 0..) |from, head, h| {
                try control.check();
                for (0..from.rows) |i| {
                    const physical = (from.start + i) % source.capacity;
                    const at = h * capacity + i;
                    view.positions[at] = from_view.positions[h * source.capacity + physical];
                    view.ends[at] = from_view.ends[h * source.capacity + physical];
                    view.bias[at] = from_view.bias[h * source.capacity + physical];
                    var packed_row: usize = 0;
                    const exact = from_view.exactRow(h, physical, &packed_row);
                    if (exact) |row| {
                        // A row lands at its linearized physical row. Rotated
                        // heads never wrap (i == physical), so their exact rows
                        // keep their offset within the head past its packed rows.
                        const target: usize = if (view.index != null) head.exact_start + (row - from.exact_start) else @intCast(item.exactBase(h) + @as(i64, @intCast(i)));
                        @memcpy(view.keys[target * row_bytes ..][0..row_bytes], from_view.keys[row * row_bytes ..][0..row_bytes]);
                        @memcpy(view.values[target * row_bytes ..][0..row_bytes], from_view.values[row * row_bytes ..][0..row_bytes]);
                        if (view.index) |index| index[at] = -@as(i32, @intCast(target)) - 1;
                    } else view.index.?[at] = @intCast(packed_row - from.packed_base + head.packed_base);
                }
            }
            if (source.packed_rows != 0) {
                const key_bytes = source.packed_rows * rotated.rowBytes(source.dim);
                const value_bytes = source.packed_rows * packed_storage.valueBytes(source.dim);
                @memcpy(view.packed_keys.?[0..key_bytes], from_view.packed_keys.?[0..key_bytes]);
                @memcpy(view.packed_values.?[0..value_bytes], from_view.packed_values.?[0..value_bytes]);
            }
        }
        try control.check();
        return result;
    }

    /// Read the cache as a checkpoint at its current length. Local heads
    /// keep their last window of rows. `metadata` names the identity,
    /// tokens, logits and geometry; the result is validated.
    pub fn download(self: *DeviceState, allocator: std.mem.Allocator, metadata: checkpoint.State, limits: checkpoint.Limits, max_host_bytes: usize, control: Control) !checkpoint.Owned {
        try control.check();
        try self.fence();
        if (metadata.logical_length != self.logical_length or metadata.tokens.len != self.logical_length or
            metadata.logical_length > limits.max_tokens or metadata.logits.len == 0 or metadata.logits.len > limits.max_vocab or
            metadata.layer_donors.len == 0 or metadata.layer_donors.len > limits.max_layers or metadata.donors.len == 0 or
            metadata.donors.len != self.layers.len) return error.InvalidKvCheckpoint;
        var required = try std.math.mul(usize, metadata.tokens.len + metadata.logits.len + metadata.layer_donors.len, 4);
        for (metadata.donors) |donor| {
            const item = try self.layer(donor.layer);
            if (item.heads.len != donor.heads.len or item.window != donor.window or item.heads.len > limits.max_kv_heads) return error.InvalidKvCheckpoint;
            for (item.heads) |head| {
                const rows = snapshotRows(item, head);
                if (head.logical_length != self.logical_length or rows == 0) return error.InvalidKvCheckpoint;
                required = try std.math.add(usize, required, try std.math.mul(usize, rows, 20 + @as(usize, item.dim) * 8));
                required = try std.math.add(usize, required, head.compressed_rows * (rotated.rowBytes(item.dim) + packed_storage.valueBytes(item.dim)) + head.spans.len * @sizeOf(packed_storage.Span));
            }
        }
        if (required > limits.max_state_bytes) return error.KvCheckpointLimit;
        if (required > max_host_bytes) return error.CompactionWorkspaceLimit;
        var result = try checkpoint.cloneMetadata(allocator, metadata);
        errdefer result.deinit();
        for (result.state.donors) |donor| {
            const item = try self.layer(donor.layer);
            const view = try LayerView.of(item, self.precision);
            const dim: usize = item.dim;
            for (item.heads, @constCast(donor.heads), 0..) |stored, *head, h| {
                try control.check();
                const rows = snapshotRows(item, stored);
                const start = (stored.start + stored.rows - rows) % item.capacity;
                head.dim = item.dim;
                head.compacted_until = stored.compacted_until;
                head.positions = try allocator.alloc(u64, rows);
                head.coverage_ends = try allocator.alloc(u64, rows);
                head.bias = try allocator.alloc(f32, rows);
                head.keys = try allocator.alloc(f32, rows * dim);
                head.values = try allocator.alloc(f32, rows * dim);
                if (stored.compressed_rows != 0) {
                    const key_width = rotated.rowBytes(dim);
                    const value_width = packed_storage.valueBytes(item.dim);
                    head.compressed.version = rotated.version;
                    head.compressed.spans = try allocator.dupe(packed_storage.Span, stored.spans);
                    head.compressed.keys = try allocator.dupe(u8, view.packed_keys.?[stored.packed_base * key_width ..][0 .. stored.compressed_rows * key_width]);
                    head.compressed.values = try allocator.dupe(u8, view.packed_values.?[stored.packed_base * value_width ..][0 .. stored.compressed_rows * value_width]);
                }
                for (0..rows) |i| {
                    const physical = (start + i) % item.capacity;
                    const at = h * item.capacity + physical;
                    @constCast(head.positions)[i] = view.positions[at];
                    @constCast(head.coverage_ends)[i] = view.ends[at];
                    @constCast(head.bias)[i] = view.bias[at];
                    const keys = @constCast(head.keys[i * dim ..][0..dim]);
                    const values = @constCast(head.values[i * dim ..][0..dim]);
                    var packed_row: usize = 0;
                    if (view.exactRow(h, physical, &packed_row)) |row| {
                        view.readRow(view.keys, row, keys);
                        view.readRow(view.values, row, values);
                    } else try head.compressed.decodeRow(item.dim, packed_row - stored.packed_base, keys, values);
                }
            }
        }
        try control.check();
        try result.state.validateWithControl(limits, control);
        return result;
    }
};

/// Rows a checkpoint of this head holds: a local head its last window.
fn snapshotRows(item: *const Layer, head: Head) usize {
    return if (item.window != 0) @min(head.rows, @as(usize, item.window)) else head.rows;
}

fn allocShared(allocator: std.mem.Allocator, runtime: *anyopaque, bytes: usize) !MetalTensor {
    const rounded = std.mem.alignForward(usize, @max(bytes, 4), 4);
    var tensor = try MetalTensor.deviceAllocateFreshWithAllocator(allocator, runtime, rounded, .shared, &.{@intCast(rounded / 4)});
    errdefer tensor.deinit();
    @memset(@as([*]u8, @ptrCast(try contents(&tensor)))[0..rounded], 0);
    return tensor;
}

fn contents(tensor: *const MetalTensor) !*anyopaque {
    const handle = tensor.deviceHandle() orelse return error.InvalidPhysicalAllocation;
    const raw = antfly_metal_buffer_contents(handle) orelse return error.InvalidPhysicalAllocation;
    return @ptrFromInt(@intFromPtr(raw) + tensor.deviceByteOffset());
}

/// The restored cache a request's KV owner serves from. Counters are the
/// evidence the server logs when the sequence is released.
pub const Binding = struct {
    sequence: storage_runtime.SequenceId,
    device: DeviceState,
    diagnostic_only: bool = false,
    invalid: bool = false,
    attention_calls: usize = 0,
    donor_appends: usize = 0,
    rollback_tokens: usize = 0,

    pub fn destroy(self: *Binding, allocator: std.mem.Allocator) void {
        std.log.info("{s} backend=metal source_tokens={d} logical_tokens={d} attention_calls={d} donor_appends={d} allocated_device_bytes={d} invalid={d} rollback_tokens={d}", .{ if (self.diagnostic_only) @as([]const u8, "attention_match_shadow_serving") else "attention_match_serving", self.device.initial_logical_length, self.device.logical_length, self.attention_calls, self.donor_appends, self.device.allocated_bytes, @intFromBool(self.invalid), self.rollback_tokens });
        self.device.deinit();
        allocator.destroy(self);
    }

    /// Read the sticky status; fenced when `fence` and no frame is open.
    pub fn checkStatus(self: *Binding, fence: bool) !void {
        if (self.invalid) return;
        if (fence and !metal_runtime.hasActiveFrame(self.device.runtime) and metal_runtime.hasSubmittedFrame(self.device.runtime)) {
            if (metal_runtime.antfly_metal_decode_runtime_wait_frame(self.device.runtime) != 0) return error.MetalFrameFailed;
        }
        if (self.device.statusSet()) self.invalid = true;
    }

    /// Settle a donor append and count it. The first donor layer polls the
    /// status once per pass.
    pub fn settle(self: *Binding, layer: u32, first_position: u64, rows: usize) !Params {
        if (self.invalid) return error.InvalidAttentionMatchCache;
        if (self.device.layers.len != 0 and self.device.layers[0].layer == layer) {
            if (self.device.statusSet()) {
                self.invalid = true;
                return error.NonFiniteAttention;
            }
        }
        const before = try self.device.settle(layer, first_position, rows);
        self.donor_appends += 1;
        return before;
    }
};

/// A buffer range a program reads or writes.
pub const Range = struct { handle: *anyopaque, offset: usize, length: usize, write: bool = false };

pub fn rangeOf(tensor: *const MetalTensor, offset: usize, length: usize, writes: bool) !Range {
    const handle = tensor.deviceHandle() orelse return error.UnsupportedTensorType;
    if (!tensor.isDevice() or offset > tensor.deviceByteLen() or length > tensor.deviceByteLen() - offset) return error.InvalidAttentionShape;
    return .{ .handle = handle, .offset = tensor.deviceByteOffset() + offset, .length = length, .write = writes };
}

pub fn dispatch(runtime: *metal_runtime.RawMetalDecodeRuntime, kernel: Kernel, ranges: []const Range, params: *const Params, groups_x: usize, groups_y: usize) !void {
    var handles: [12]?*anyopaque = undefined;
    var offsets: [12]usize = undefined;
    var lengths: [12]usize = undefined;
    var writes: [12]u8 = undefined;
    if (ranges.len == 0 or ranges.len > 12 or groups_x == 0 or groups_y == 0 or groups_x > std.math.maxInt(u32) or groups_y > std.math.maxInt(u32)) return error.InvalidAttentionShape;
    for (ranges, 0..) |range, i| {
        handles[i] = range.handle;
        offsets[i] = range.offset;
        lengths[i] = range.length;
        writes[i] = @intFromBool(range.write);
    }
    const rc = metal_runtime.antfly_metal_decode_runtime_attention_match_step(runtime, @backingInt(kernel), &handles, &offsets, &lengths, &writes, @intCast(ranges.len), @ptrCast(params), @sizeOf(Params), @intCast(groups_x), @intCast(groups_y));
    if (rc != 0) return error.AttentionMatchMetalFailed;
}

/// Append `rows` token-major F32 rows (`keys`, `values`: rows x heads x
/// dim) after the layer's settled `before` parameters.
pub fn launchAppend(state: *DeviceState, index: u32, before: Params, keys: *const MetalTensor, values: *const MetalTensor) !void {
    const target = try state.layer(index);
    const count = @as(usize, before.rows) * target.heads.len * target.dim;
    const element = state.elementBytes();
    var ranges: [9]Range = .{
        try rangeOf(keys, 0, count * 4, false),
        try rangeOf(values, 0, count * 4, false),
        try rangeOf(&target.keys.?, 0, target.exactBytes(element), true),
        try rangeOf(&target.values.?, 0, target.exactBytes(element), true),
        try rangeOf(&target.bias.?, 0, target.planeBytes(4), true),
        try rangeOf(&target.positions.?, 0, target.planeBytes(4), true),
        try rangeOf(&target.coverage_ends.?, 0, target.planeBytes(4), true),
        try rangeOf(&state.status.?, 0, 4, true),
        undefined,
    };
    if (target.row_index) |*row_index| {
        ranges[8] = try rangeOf(row_index, 0, target.planeBytes(4), true);
        return dispatch(state.runtime, if (state.precision == .f16) .append_indexed_f16 else .append_indexed_f32, &ranges, &before, (count + 255) / 256, 1);
    }
    try dispatch(state.runtime, if (state.precision == .f16) .append_f16 else .append_f32, ranges[0..8], &before, (count + 255) / 256, 1);
}

pub const Attend = struct {
    queries: *const MetalTensor,
    output: *const MetalTensor,
    query_rows: usize,
    query_heads: usize,
    first_query_position: u64,
    scale: f32,
    softcap: f32 = 0,
};

/// Split partials per query row of an attention over the layer as it
/// stands now, and for a layer with rotated rows the rotated queries after
/// them.
pub fn attendScratchRows(state: *DeviceState, index: u32, query_rows: usize, query_heads: usize) !struct { chunk_rows: usize, bytes: usize } {
    const target = try state.layer(index);
    const splits = @max(1, splitCount(target.maxRows()));
    const rotated_row = if (target.isPacked()) query_heads * @as(usize, target.dim) * 4 else 0;
    const per_row = query_heads * splits * (@as(usize, target.dim) + 2) * 4 + rotated_row;
    const chunk_rows = @min(query_rows, @max(1, max_scratch_bytes / per_row));
    return .{ .chunk_rows = chunk_rows, .bytes = chunk_rows * per_row };
}

/// Attend over the layer's current rows. `partials` holds at least one
/// chunk of rows (`attendScratchRows`); chunks reuse it in encode order.
pub fn launchAttend(state: *DeviceState, index: u32, request: Attend, partials: *const MetalTensor, chunk_rows: usize) !void {
    const target = try state.layer(index);
    const heads = target.heads.len;
    if (request.query_rows == 0 or request.query_heads == 0 or request.query_heads > 256 or request.query_heads % heads != 0 or
        !std.math.isFinite(request.scale) or request.scale <= 0 or !std.math.isFinite(request.softcap) or request.softcap < 0 or
        chunk_rows == 0) return error.InvalidAttentionShape;
    const dim: usize = target.dim;
    const splits = @max(1, splitCount(target.maxRows()));
    const width = request.query_heads * dim;
    const element = state.elementBytes();
    var params = target.params();
    params.query_heads = @intCast(request.query_heads);
    params.splits = @intCast(splits);
    params.scale = request.scale;
    params.softcap = request.softcap;
    const partial_bytes = request.query_heads * splits * (dim + 2) * 4;
    const rotated_at = chunk_rows * partial_bytes;
    var offset: usize = 0;
    while (offset < request.query_rows) {
        const rows = @min(chunk_rows, request.query_rows - offset);
        params.first_position = @intCast(request.first_query_position + offset);
        const query_range = try rangeOf(request.queries, offset * width * 4, rows * width * 4, false);
        const common = [_]Range{
            query_range,
            try rangeOf(&target.keys.?, 0, target.exactBytes(element), false),
            try rangeOf(&target.values.?, 0, target.exactBytes(element), false),
            try rangeOf(&target.bias.?, 0, target.planeBytes(4), false),
            try rangeOf(&target.positions.?, 0, target.planeBytes(4), false),
            try rangeOf(&target.coverage_ends.?, 0, target.planeBytes(4), false),
            try rangeOf(partials, 0, rows * partial_bytes, true),
        };
        if (target.row_index) |*row_index| {
            const rotated_range = try rangeOf(partials, rotated_at, rows * width * 4, true);
            try dispatch(state.runtime, .rotate_queries, &.{ query_range, rotated_range }, &params, rows * request.query_heads, 1);
            var rotated_read = rotated_range;
            rotated_read.write = false;
            const ranges = common ++ [_]Range{
                try rangeOf(row_index, 0, target.planeBytes(4), false),
                try rangeOf(&target.packed_keys.?, 0, target.packed_rows * rotated.rowBytes(dim), false),
                try rangeOf(&target.packed_values.?, 0, target.packed_rows * packed_storage.valueBytes(target.dim), false),
                rotated_read,
            };
            try dispatch(state.runtime, if (state.precision == .f16) .packed_f16 else .packed_f32, &ranges, &params, splits, rows * request.query_heads);
        } else {
            try dispatch(state.runtime, if (state.precision == .f16) .partial_f16 else .partial_f32, &common, &params, splits, rows * request.query_heads);
        }
        const merge_ranges = [_]Range{
            try rangeOf(partials, 0, rows * partial_bytes, false),
            try rangeOf(request.output, offset * width * 4, rows * width * 4, true),
        };
        try dispatch(state.runtime, .merge, &merge_ranges, &params, rows * request.query_heads, 1);
        offset += rows;
    }
}

// ---------------------------------------------------------------------------
// ComputeBackend entry points. A sequence bound to a fitted cache reaches
// these from the two places its paged views write or attend
// (`MetalCompute.kvCacheWriteOp`, `MetalCompute.gqaPagedAttentionIntoOp`);
// every other route over its owner refuses (`MetalKvStorage`).

const ops = @import("../ops.zig");
const metal_compute_mod = @import("../metal_compute.zig");
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = ops.CT;
const MetalKvStorage = @import("../../backends/metal_kv_storage.zig").MetalKvStorage;

/// The binding `storage` serves from, or null for an ordinary owner.
pub fn bindingFor(storage: ?*storage_runtime.KvStorageRuntime) ?struct { owner: *MetalKvStorage, binding: *Binding } {
    const value = storage orelse return null;
    const owner = MetalKvStorage.fromStorage(value) orelse return null;
    return .{ .owner = owner, .binding = owner.attention_match orelse return null };
}

fn runtimeOf(self: *MetalCompute, binding: *Binding) !*metal_runtime.RawMetalDecodeRuntime {
    const runtime = self.provider_impl.raw_decode_runtime orelse return error.UnsupportedAttentionMatchRoute;
    if (runtime != binding.device.runtime) return error.UnsupportedAttentionMatchRoute;
    return runtime;
}

/// Unframed, the append ran to completion: read its status now.
fn checkUnframed(binding: *Binding) !void {
    if (metal_runtime.hasActiveFrame(binding.device.runtime)) return;
    if (binding.device.statusSet()) {
        binding.invalid = true;
        return error.NonFiniteAttention;
    }
}

/// `kvCacheWrite` of `rows` rows at `row` into a layer of a bound sequence.
pub fn write(self: *MetalCompute, owner: *MetalKvStorage, binding: *Binding, sequence_id: storage_runtime.SequenceId, layer_index: usize, row: usize, rows: usize, k_ct: CT, v_ct: CT, kv_heads: usize, head_dim: usize) !void {
    if (binding.invalid) return error.InvalidAttentionMatchCache;
    // A failed forward must be discarded: nothing falls back to pages.
    errdefer binding.invalid = true;
    _ = try runtimeOf(self, binding);
    if (sequence_id != binding.sequence or layer_index > std.math.maxInt(u32) or rows == 0 or rows > max_call_rows) return error.UnsupportedAttentionMatchRoute;
    const layer: u32 = @intCast(layer_index);
    const target = try binding.device.layer(layer);
    if (target.heads.len != kv_heads or target.dim != head_dim) return error.InvalidAttentionShape;
    var k = try self.ownedDeviceMetalTensorFromCt(k_ct);
    defer self.retireTemporaryWorkspaceValue(&k);
    var v = try self.ownedDeviceMetalTensorFromCt(v_ct);
    defer self.retireTemporaryWorkspaceValue(&v);
    const count = rows * kv_heads * head_dim;
    if (k.dtype != .f32 or v.dtype != .f32 or k.elemCount() != count or v.elemCount() != count) return error.InvalidAttentionShape;
    const before = try binding.settle(layer, row, rows);
    owner.attention_match_revision +%= 1;
    try launchAppend(&binding.device, layer, before, &k, &v);
    try checkUnframed(binding);
}

/// Attention of a bound sequence: settle and append this call's rows (or,
/// for a layer reading a donor's rows, take the donor as it stands), then
/// attend over the fitted cache. Batch 1, no mask, bias or sink, at most
/// 512 query rows, the layer's window, scale 1/sqrt(head_dim), no softcap:
/// the contract the CUDA route serves.
pub fn attend(self: *MetalCompute, owner: *MetalKvStorage, binding: *Binding, q_ct: CT, k_ct: CT, v_ct: CT, bias: ?CT, attention: ops.AttentionContext, batch: usize, heads: usize, kv_heads: usize, head_dim: usize, destination: ?MetalTensor) !CT {
    if (binding.invalid) return error.InvalidAttentionMatchCache;
    errdefer binding.invalid = true;
    const runtime = try runtimeOf(self, binding);
    const kv = attention.kv_cache orelse return error.UnsupportedAttentionMatchRoute;
    if (batch != 1 or attention.kv_batch != null or kv.sequence_id != binding.sequence or bias != null or attention.attn_or_mask != null or
        attention.attention_sink.hasMetadata() or attention.total_sequence_len < attention.query_sequence_len or attention.query_sequence_len == 0 or
        attention.query_sequence_len > max_call_rows or attention.layer_index > std.math.maxInt(u32) or heads == 0 or kv_heads == 0 or heads % kv_heads != 0)
        return error.UnsupportedAttentionMatchRoute;
    const layer: u32 = @intCast(attention.layer_index);
    const target = try binding.device.layer(layer);
    if (target.heads.len != kv_heads or target.dim != head_dim or target.window != attention.sliding_window) return error.InvalidAttentionShape;
    const q_rows = attention.query_sequence_len;
    const first_position = attention.total_sequence_len - q_rows;
    const width = heads * head_dim;
    var q = try self.ownedDeviceMetalTensorFromCt(q_ct);
    defer self.retireTemporaryWorkspaceValue(&q);
    if (q.dtype != .f32 or q.elemCount() != q_rows * width) return error.InvalidAttentionShape;
    if (!attention.skip_kv_write) {
        var k = try self.ownedDeviceMetalTensorFromCt(k_ct);
        defer self.retireTemporaryWorkspaceValue(&k);
        var v = try self.ownedDeviceMetalTensorFromCt(v_ct);
        defer self.retireTemporaryWorkspaceValue(&v);
        const count = q_rows * kv_heads * head_dim;
        if (k.dtype != .f32 or v.dtype != .f32 or k.elemCount() != count or v.elemCount() != count) return error.InvalidAttentionShape;
        const before = try binding.settle(layer, first_position, q_rows);
        owner.attention_match_revision +%= 1;
        try launchAppend(&binding.device, layer, before, &k, &v);
    } else {
        // A layer reading a donor's rows (or the last rows of a chunk the
        // donor wrote through `kvCacheWrite`): the donor as it stands,
        // which is its state after its append this pass.
        for (target.heads) |head| if (head.logical_length != attention.total_sequence_len) return error.InvalidAttentionMatchCache;
    }
    const scratch = try attendScratchRows(&binding.device, layer, q_rows, heads);
    var partials = try MetalTensor.deviceAllocateWithAllocator(self.allocator, @ptrCast(runtime), scratch.bytes, .private, &.{@intCast(scratch.bytes / 4)});
    defer self.retireTemporaryWorkspaceValue(&partials);
    const shape = [_]i32{ @intCast(q_rows), @intCast(width) };
    var output = if (destination) |target_tensor| blk: {
        if (!target_tensor.isDevice() or target_tensor.dtype != .f32 or target_tensor.elemCount() != q_rows * width) return error.InvalidAttentionShape;
        break :blk try target_tensor.retainedView(0, target_tensor.deviceByteLen(), &shape);
    } else try MetalTensor.deviceAllocateWithAllocator(self.allocator, @ptrCast(runtime), q_rows * width * 4, .private, &shape);
    errdefer output.deinit();
    try launchAttend(&binding.device, layer, .{
        .queries = &q,
        .output = &output,
        .query_rows = q_rows,
        .query_heads = heads,
        .first_query_position = first_position,
        .scale = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim))),
    }, &partials, scratch.chunk_rows);
    binding.attention_calls += 1;
    try checkUnframed(binding);
    return self.ctFromOwnedMetalTensor(output);
}

/// `gqaPagedAttentionIntoOp`'s fitted route: the attention when its
/// sequence is bound, an error when a batch holds a bound sequence, else
/// null.
pub fn route(self: *MetalCompute, q: CT, k: CT, v: CT, bias: ?CT, attention: ops.AttentionContext, batch: usize, heads: usize, kv_heads: usize, head_dim: usize, destination: ?MetalTensor) !?CT {
    if (attention.kv_batch) |views| {
        for (views) |view| if (bindingFor(view.kv_storage) != null) return error.UnsupportedAttentionMatchRoute;
    }
    const found = bindingFor(attention.kv_storage) orelse return null;
    return try attend(self, found.owner, found.binding, q, k, v, bias, attention, batch, heads, kv_heads, head_dim, destination);
}

/// Install an uploaded cache on a fresh request owner: `storage` holds
/// exactly `sequence`, active, uncompacted, at `expected_length` tokens,
/// with no page bound and no other fitted cache, at `expected_revision`.
/// Ownership of `candidate` moves only on success.
pub fn restore(storage: *storage_runtime.KvStorageRuntime, sequence: storage_runtime.SequenceId, candidate: *?DeviceState, expected_length: usize, expected_revision: u64, control: Control, diagnostic_only: bool) !void {
    try control.check();
    const owner = MetalKvStorage.fromStorage(storage) orelse return error.UnsupportedAttentionMatchRoute;
    try validateFreshOwner(owner, storage, sequence, expected_length, expected_revision);
    const next = if (candidate.*) |*value| value else return error.InvalidKvCheckpoint;
    if (next.runtime != owner.runtime or next.logical_length != expected_length or next.initial_logical_length != expected_length or next.layers.len == 0 or
        (owner.format == .f16) != (next.precision == .f16) or (owner.format != .f16 and owner.format != .raw_f32)) return error.UnsupportedAttentionMatchRoute;
    for (next.head_storage) |head| if (head.logical_length != expected_length) return error.InvalidKvCheckpoint;
    const binding = try owner.allocator.create(Binding);
    errdefer owner.allocator.destroy(binding);
    try control.check();
    // A cancellation callback can expose a stale owner or sequence.
    if (MetalKvStorage.fromStorage(storage) != owner) return error.StaleKvCompaction;
    try validateFreshOwner(owner, storage, sequence, expected_length, expected_revision);
    binding.* = .{ .sequence = sequence, .device = next.*, .diagnostic_only = diagnostic_only };
    owner.attention_match = binding;
    candidate.* = null;
    owner.attention_match_revision +%= 1;
}

fn validateFreshOwner(owner: *MetalKvStorage, storage: *const storage_runtime.KvStorageRuntime, sequence: storage_runtime.SequenceId, expected_length: usize, expected_revision: u64) !void {
    if (expected_length == 0 or expected_revision == std.math.maxInt(u64) or owner.attention_match_revision != expected_revision or
        owner.attention_match != null or owner.slot_map.count() != 0 or owner.cold_bank != null or storage.sequences.items.len != 1) return error.StaleKvCompaction;
    const current = &storage.sequences.items[0];
    if (!current.active or current.compacted or current.id != sequence or
        (storage.tokenCount(sequence) orelse return error.StaleKvCompaction) != expected_length) return error.StaleKvCompaction;
}

/// Install a fitted candidate on a live owner of `sequence` (diagnostic
/// installs and the cycle probe's private shadows): either replacing the
/// owner's previous fitted cache, which must describe the same layers at
/// the same length with no more rows, or retiring the sequence's exact
/// paged rows. Ownership of `candidate` moves only on success.
pub fn install(storage: *storage_runtime.KvStorageRuntime, sequence: storage_runtime.SequenceId, candidate: *?DeviceState, expected_length: usize, expected_revision: u64, control: Control, diagnostic_only: bool) !void {
    try control.check();
    const owner = MetalKvStorage.fromStorage(storage) orelse return error.UnsupportedAttentionMatchRoute;
    if (owner.attention_match_revision != expected_revision or expected_revision == std.math.maxInt(u64)) return error.StaleKvCompaction;
    const previous = owner.attention_match;
    const next = if (candidate.*) |*value| value else return error.InvalidKvCheckpoint;
    if (next.runtime != owner.runtime or next.logical_length != expected_length or next.initial_logical_length != expected_length or next.layers.len == 0 or
        (owner.format == .f16) != (next.precision == .f16) or (owner.format != .f16 and owner.format != .raw_f32)) return error.UnsupportedAttentionMatchRoute;
    for (next.head_storage) |head| if (head.logical_length != expected_length) return error.InvalidKvCheckpoint;
    if (previous) |old| {
        if (old.invalid or old.sequence != sequence or old.device.logical_length != expected_length or
            old.device.precision != next.precision or old.device.layers.len != next.layers.len) return error.StaleKvCompaction;
        for (old.device.layers, next.layers) |before_layer, after_layer| {
            if (before_layer.layer != after_layer.layer or before_layer.window != after_layer.window or before_layer.dim != after_layer.dim or
                before_layer.heads.len != after_layer.heads.len) return error.StaleKvCompaction;
            for (before_layer.heads, after_layer.heads) |before, after| {
                if (before.logical_length != expected_length or after.compacted_until < before.compacted_until or after.rows > before.rows)
                    return error.StaleKvCompaction;
            }
        }
    } else {
        if (owner.cold_bank != null or storage.sequences.items.len != 1 or storage.sequences.items[0].id != sequence or
            (storage.tokenCount(sequence) orelse return error.StaleKvCompaction) != expected_length) return error.StaleKvCompaction;
        var bindings = owner.slot_map.keyIterator();
        var donors: usize = 0;
        while (bindings.next()) |key| {
            if (key.sequence_id != sequence) return error.UnsupportedAttentionMatchRoute;
            _ = next.layer(key.layer_index) catch return error.StaleKvCompaction;
            donors += 1;
        }
        if (donors != next.layers.len) return error.StaleKvCompaction;
    }
    try next.fence();
    const binding = try owner.allocator.create(Binding);
    errdefer owner.allocator.destroy(binding);
    try control.check();
    if (MetalKvStorage.fromStorage(storage) != owner or owner.attention_match_revision != expected_revision or owner.attention_match != previous) return error.StaleKvCompaction;
    if (previous) |old| if (old.invalid) return error.StaleKvCompaction;
    // No fallible work follows publication.
    binding.* = .{ .sequence = sequence, .device = next.*, .diagnostic_only = diagnostic_only };
    owner.attention_match = binding;
    candidate.* = null;
    owner.attention_match_revision +%= 1;
    if (previous) |old| old.destroy(owner.allocator) else owner.releaseSequenceSlots(sequence);
}

/// Clone the fitted cache of `source_storage` into the empty private owner
/// `destination_storage` (a shadow on the same runtime), with room for the
/// request's extra capacity. Null for a source without a fitted cache, so
/// the caller can take the exact paged clone.
pub fn cloneInstalled(destination_storage: *storage_runtime.KvStorageRuntime, source_storage: *storage_runtime.KvStorageRuntime, request: storage_runtime.device_clone.Request) !?storage_runtime.device_clone.Result {
    try request.check();
    const source = MetalKvStorage.fromStorage(source_storage) orelse return error.UnsupportedAttentionMatchRoute;
    const binding = source.attention_match orelse return null;
    if (binding.sequence != request.source_sequence) return error.StaleKvCompaction;
    try binding.checkStatus(true);
    const destination = MetalKvStorage.fromStorage(destination_storage) orelse return error.UnsupportedAttentionMatchRoute;
    if (source == destination or binding.invalid or binding.device.logical_length != request.tokens or source.format != destination.format or
        source.runtime != destination.runtime or destination.attention_match != null or destination.slot_map.count() != 0 or destination.cold_bank != null or
        request.capacity < request.tokens or destination_storage.sequences.items.len != 1 or destination_storage.sequences.items[0].id != request.destination_sequence or
        (destination_storage.tokenCount(request.destination_sequence) orelse return error.InvalidDeviceKvClone) != request.tokens or
        source.attention_match_revision == std.math.maxInt(u64) or destination.attention_match_revision == std.math.maxInt(u64)) return error.InvalidDeviceKvClone;
    const extra = request.capacity - request.tokens;
    if (extra > 8192) return error.DeviceKvCloneBudgetExceeded;
    var heads: usize = 0;
    for (request.donors) |donor| {
        const item = binding.device.layer(donor.layer) catch return error.InvalidDeviceKvClone;
        if (item.heads.len != donor.heads or item.dim != donor.dim) return error.InvalidDeviceKvClone;
        heads += item.heads.len;
    }
    if (request.donors.len != binding.device.layers.len or heads != binding.device.head_storage.len) return error.InvalidDeviceKvClone;
    const source_revision = source.attention_match_revision;
    const destination_revision = destination.attention_match_revision;
    const control: Control = .{ .context = request.check_ctx, .check_fn = request.check_fn };
    var device = try binding.device.clone(destination.allocator, extra, control);
    errdefer device.deinit();
    if (device.allocated_bytes > request.max_bytes) return error.DeviceKvCloneBudgetExceeded;
    const staged = try destination.allocator.create(Binding);
    errdefer destination.allocator.destroy(staged);
    try request.check();
    if (source.attention_match_revision != source_revision or source.attention_match != binding or binding.invalid or
        destination.attention_match_revision != destination_revision or destination.attention_match != null or destination.slot_map.count() != 0) return error.StaleKvCompaction;
    staged.* = .{ .sequence = request.destination_sequence, .device = device, .diagnostic_only = true };
    destination.attention_match = staged;
    destination.attention_match_revision +%= 1;
    return .{ .allocation_bound_bytes = device.allocated_bytes, .copied_bytes = device.allocated_bytes, .donors = request.donors.len };
}

/// Read the fitted cache bound to `storage` as a checkpoint at a completed
/// forward boundary (re-export of a resumed checkpoint). Null for an
/// ordinary owner, so the caller takes the exact snapshot path. Identity
/// and resume metadata come from the caller's trusted model and request.
pub fn snapshotInstalled(storage: *storage_runtime.KvStorageRuntime, allocator: std.mem.Allocator, request: attention_match_snapshot.Request) !?checkpoint.Owned {
    try request.control.check();
    const owner = MetalKvStorage.fromStorage(storage) orelse return error.UnsupportedAttentionMatchRoute;
    const binding = owner.attention_match orelse return null;
    try binding.checkStatus(true);
    if (binding.invalid or binding.sequence != request.sequence or binding.device.logical_length != request.tokens.len) return error.StaleKvCompaction;
    if (request.donors.len == 0 or request.donors.len > 256) return error.InvalidKvCheckpoint;
    var donors: [256]checkpoint.Donor = undefined;
    const empty_heads: [max_heads]checkpoint.Head = @splat(.{});
    for (request.donors, donors[0..request.donors.len]) |geometry, *donor| {
        if (geometry.heads == 0 or geometry.heads > max_heads) return error.InvalidKvCheckpoint;
        const item = try binding.device.layer(geometry.layer);
        if (item.heads.len != geometry.heads or item.dim != geometry.dim or item.window != geometry.window) return error.InvalidKvCheckpoint;
        donor.* = .{ .layer = geometry.layer, .window = geometry.window, .heads = empty_heads[0..geometry.heads] };
    }
    const before = owner.attention_match_revision;
    var result = try binding.device.download(allocator, .{ .identity = request.identity, .logical_length = request.tokens.len, .tokens = request.tokens, .logits = request.logits, .layer_donors = request.layer_donors, .donors = donors[0..request.donors.len] }, request.limits, request.max_host_bytes, request.control);
    errdefer result.deinit();
    if (owner.attention_match_revision != before or owner.attention_match != binding or binding.invalid) return error.StaleKvCompaction;
    return result;
}

pub fn revision(storage: *storage_runtime.KvStorageRuntime) !u64 {
    const owner = MetalKvStorage.fromStorage(storage) orelse return error.UnsupportedAttentionMatchRoute;
    return owner.attention_match_revision;
}

pub const Activity = struct { attention_calls: usize, donor_appends: usize, invalid: bool };

/// The bound cache's counters, its status read fenced; null for an
/// ordinary owner.
pub fn activity(storage: *storage_runtime.KvStorageRuntime, sequence: storage_runtime.SequenceId) !?Activity {
    const owner = MetalKvStorage.fromStorage(storage) orelse return error.UnsupportedAttentionMatchRoute;
    const binding = owner.attention_match orelse return null;
    if (binding.sequence != sequence) return error.StaleKvCompaction;
    try binding.checkStatus(true);
    return .{ .attention_calls = binding.attention_calls, .donor_appends = binding.donor_appends, .invalid = binding.invalid };
}

// ---------------------------------------------------------------------------
// Tests

/// Two donors, as the CUDA fixtures: layer 0 holds a compacted head (two
/// fitted rows, bias ln 2) and an exact head over full history; layer 1 a
/// local window of three rows.
const test_fixture: checkpoint.State = .{
    .identity = .{ .weights = @splat(1), .tokenizer = @splat(2), .template = @splat(3), .layout = @splat(4) },
    .logical_length = 4,
    .tokens = &.{ 0, 0, 0, 0 },
    .logits = &.{0},
    .layer_donors = &.{ 0, 1 },
    .donors = &.{
        .{ .layer = 0, .heads = &.{
            .{ .dim = 1, .compacted_until = 4, .positions = &.{ 0, 2 }, .coverage_ends = &.{ 2, 4 }, .bias = &.{ @log(@as(f32, 2)), @log(@as(f32, 2)) }, .keys = &.{ 0, 0 }, .values = &.{ 2, 4 } },
            .{ .dim = 1, .positions = &.{ 0, 1, 2, 3 }, .coverage_ends = &.{ 1, 2, 3, 4 }, .bias = &.{ 0, 0, 0, 0 }, .keys = &.{ 0, 0, 0, 0 }, .values = &.{ 1, 2, 3, 4 } },
        } },
        .{ .layer = 1, .window = 3, .heads = &.{.{ .dim = 1, .positions = &.{ 1, 2, 3 }, .coverage_ends = &.{ 2, 3, 4 }, .keys = &.{ 0, 0, 0 }, .values = &.{ 1, 2, 3 }, .bias = &.{ 0, 0, 0 } }} },
    },
};

/// Host oracle rows of one head: every row ever held, with the visibility
/// rule applied at attention time (rows a window trimmed are invisible).
const OracleHead = struct {
    positions: std.ArrayList(u64) = .empty,
    ends: std.ArrayList(u64) = .empty,
    bias: std.ArrayList(f64) = .empty,
    keys: std.ArrayList(f64) = .empty,
    values: std.ArrayList(f64) = .empty,

    fn deinit(self: *OracleHead, allocator: std.mem.Allocator) void {
        self.positions.deinit(allocator);
        self.ends.deinit(allocator);
        self.bias.deinit(allocator);
        self.keys.deinit(allocator);
        self.values.deinit(allocator);
    }

    fn append(self: *OracleHead, allocator: std.mem.Allocator, position: u64, end: u64, bias: f64, key: f64, value: f64) !void {
        try self.positions.append(allocator, position);
        try self.ends.append(allocator, end);
        try self.bias.append(allocator, bias);
        try self.keys.append(allocator, key);
        try self.values.append(allocator, value);
    }

    /// dim 1: scale * q * k + bias softmax over visible rows.
    fn attend(self: *const OracleHead, query: f64, qp: u64, window: u64, scale: f64) f64 {
        const first: u64 = if (window != 0 and qp >= window - 1) qp - (window - 1) else 0;
        var maximum: f64 = -std.math.inf(f64);
        for (self.positions.items, self.ends.items, self.keys.items, self.bias.items) |position, end, key, bias| {
            if (end == 0 or end - 1 > qp or position > qp or (window != 0 and position < first)) continue;
            maximum = @max(maximum, scale * query * key + bias);
        }
        if (maximum == -std.math.inf(f64)) return 0;
        var mass: f64 = 0;
        var sum: f64 = 0;
        for (self.positions.items, self.ends.items, self.keys.items, self.bias.items, self.values.items) |position, end, key, bias, value| {
            if (end == 0 or end - 1 > qp or position > qp or (window != 0 and position < first)) continue;
            const p = @exp(scale * query * key + bias - maximum);
            mass += p;
            sum += p * value;
        }
        return sum / mass;
    }
};

fn testSharedF32(runtime: *anyopaque, values: []const f32) !MetalTensor {
    var tensor = try allocShared(std.testing.allocator, runtime, values.len * 4);
    errdefer tensor.deinit();
    @memcpy(@as([*]f32, @ptrCast(@alignCast(try contents(&tensor))))[0..values.len], values);
    return tensor;
}

fn testRead(tensor: *const MetalTensor, comptime n: usize) ![n]f32 {
    return @as(*const [n]f32, @ptrCast(@alignCast(try contents(tensor)))).*;
}

test "attention match Metal fitted attention per step matches the host oracle" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = metal_compute_mod.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const runtime = compute.provider_impl.raw_decode_runtime orelse return error.SkipZigTest;
    const raw: *anyopaque = @ptrCast(runtime);
    const steps = 600;
    for ([_]Precision{ .f16, .f32 }) |precision| {
        var state = try DeviceState.upload(a, runtime, test_fixture, precision, checkpoint.serving_limits, steps, .{});
        defer state.deinit();
        try std.testing.expectEqual(@as(usize, 3 + max_call_rows), (try state.layer(1)).capacity);
        var oracle: [3]OracleHead = .{ .{}, .{}, .{} };
        defer for (&oracle) |*head| head.deinit(a);
        for (test_fixture.donors, 0..) |donor, d| for (donor.heads, 0..) |head, h| {
            for (head.positions, head.coverage_ends, head.bias, head.keys, head.values) |position, end, b, k, v|
                try oracle[d * 2 + h].append(a, position, end, b, k, v);
        };
        var partials = try allocShared(a, raw, 64 * 1024);
        defer partials.deinit();
        var out0 = try allocShared(a, raw, 8);
        defer out0.deinit();
        var out1 = try allocShared(a, raw, 4);
        defer out1.deinit();
        var max_error: f64 = 0;
        for (4..4 + steps) |position| {
            const step: f32 = @floatFromInt(position);
            const k_rows: [2]f32 = .{ @sin(step * 0.37), @cos(step * 0.11) };
            const v_rows: [2]f32 = .{ @as(f32, @floatFromInt(position % 16)), @as(f32, @floatFromInt(position % 7)) - 3 };
            const q_rows: [2]f32 = .{ 0.5 + @cos(step * 0.23), @sin(step * 0.05) };
            var keys = try testSharedF32(raw, &k_rows);
            defer keys.deinit();
            var values = try testSharedF32(raw, &v_rows);
            defer values.deinit();
            var queries = try testSharedF32(raw, &q_rows);
            defer queries.deinit();
            for ([_]u32{ 0, 1 }, [_]*MetalTensor{ &out0, &out1 }, [_]usize{ 2, 1 }) |layer_index, out, heads| {
                const before = try state.settle(layer_index, position, 1);
                try launchAppend(&state, layer_index, before, &keys, &values);
                const scratch = try attendScratchRows(&state, layer_index, 1, heads);
                try std.testing.expect(scratch.bytes <= 64 * 1024);
                try launchAttend(&state, layer_index, .{ .queries = &queries, .output = out, .query_rows = 1, .query_heads = heads, .first_query_position = position, .scale = 1 }, &partials, scratch.chunk_rows);
            }
            try std.testing.expect(!state.statusSet());
            // The oracle appends the rows as the planes store them.
            for (0..3) |h| {
                const kv_head = if (h == 2) 0 else h;
                const k: f64 = if (precision == .f16) @as(f16, @floatCast(k_rows[kv_head])) else k_rows[kv_head];
                const v: f64 = if (precision == .f16) @as(f16, @floatCast(v_rows[kv_head])) else v_rows[kv_head];
                try oracle[h].append(a, position, position + 1, 0, k, v);
            }
            const got0 = try testRead(&out0, 2);
            const got1 = try testRead(&out1, 1);
            const want = [3]f64{ oracle[0].attend(q_rows[0], position, 0, 1), oracle[1].attend(q_rows[1], position, 0, 1), oracle[2].attend(q_rows[0], position, 3, 1) };
            const got = [3]f64{ got0[0], got0[1], got1[0] };
            for (want, got) |w, g| {
                max_error = @max(max_error, @abs(w - g));
                try std.testing.expectApproxEqAbs(w, g, 2e-4 * (1 + @abs(w)));
            }
            // The local layer keeps its window plus this step's row.
            try std.testing.expectEqual(@as(usize, 4), (try state.layer(1)).heads[0].rows);
        }
        try std.testing.expectEqual(@as(u64, 4 + steps), state.logical_length);
        // Layer 0 grew past 256 and 512 rows: three split counts served.
        try std.testing.expect((try state.layer(0)).heads[1].rows > 512);
        // A full-history layer past its admitted appends is refused.
        const full = try state.layer(0);
        try std.testing.expectError(error.CompactionAppendLimit, state.settle(0, 4 + steps, full.capacity - full.maxRows() + 1));
        // A non-finite row sets the sticky status.
        var bad_state = try DeviceState.upload(a, runtime, test_fixture, precision, checkpoint.serving_limits, 1, .{});
        defer bad_state.deinit();
        var bad = try testSharedF32(raw, &.{ std.math.nan(f32), 0 });
        defer bad.deinit();
        var zeros = try testSharedF32(raw, &.{ 0, 0 });
        defer zeros.deinit();
        const before = try bad_state.settle(0, 4, 1);
        try launchAppend(&bad_state, 0, before, &bad, &zeros);
        try std.testing.expect(bad_state.statusSet());
        std.log.debug("attention match Metal {s}: max error {d}", .{ @tagName(precision), max_error });
    }
}

test "attention match Metal fresh restore validates the sequence and preserves the candidate on failure" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = metal_compute_mod.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const raw_runtime = compute.provider_impl.raw_decode_runtime orelse return error.SkipZigTest;
    const head: checkpoint.Head = .{ .dim = 1, .compacted_until = 4, .positions = &.{ 0, 2 }, .coverage_ends = &.{ 2, 4 }, .keys = &.{ 0, 0 }, .values = &.{ 2, 4 }, .bias = &.{ @log(@as(f32, 2)), @log(@as(f32, 2)) } };
    const fixture: checkpoint.State = .{ .identity = .{ .weights = @splat(1), .tokenizer = @splat(2), .template = @splat(3), .layout = @splat(4) }, .logical_length = 4, .tokens = &.{ 0, 0, 0, 0 }, .logits = &.{0}, .layer_donors = &.{0}, .donors = &.{.{ .layer = 0, .heads = &.{head} }} };
    const kv_pool = @import("../../runtime/kv/pool.zig");
    for ([_]Precision{ .f16, .f32 }) |precision| {
        const dtype: kv_pool.KvDType = if (precision == .f16) .f16 else .f32;
        var runtime = try storage_runtime.KvStorageRuntime.init(a, .{ .backend = .metal, .dtype = dtype, .page_size_tokens = 16, .num_kv_heads = 1, .head_dim = 1 });
        defer runtime.deinit();
        const owner = try MetalKvStorage.create(a, raw_runtime, dtype, 1, 1, 16);
        runtime.setDeviceWriteHook(owner.deviceWriteHook());
        const sequence = try runtime.attachSequence(runtime.storage.pool_id);
        try runtime.appendTokens(sequence, 4);
        var candidate: ?DeviceState = try DeviceState.upload(a, raw_runtime, fixture, precision, checkpoint.serving_limits, 8, .{});
        defer if (candidate) |*value| value.deinit();
        const candidate_keys = candidate.?.layers[0].keys.?.deviceHandle();
        const rev = owner.attention_match_revision;
        try std.testing.expectError(error.StaleKvCompaction, restore(&runtime, sequence + 1, &candidate, 4, rev, .{}, false));
        try std.testing.expectError(error.StaleKvCompaction, restore(&runtime, sequence, &candidate, 5, rev, .{}, false));
        try std.testing.expectError(error.StaleKvCompaction, restore(&runtime, sequence, &candidate, 4, rev + 1, .{}, false));
        try std.testing.expectError(error.StaleKvCompaction, restore(&runtime, sequence, &candidate, 4, std.math.maxInt(u64), .{}, false));
        const format = owner.format;
        owner.format = if (format == .f16) .raw_f32 else .f16;
        try std.testing.expectError(error.UnsupportedAttentionMatchRoute, restore(&runtime, sequence, &candidate, 4, rev, .{}, false));
        owner.format = format;
        candidate.?.initial_logical_length = 3;
        try std.testing.expectError(error.UnsupportedAttentionMatchRoute, restore(&runtime, sequence, &candidate, 4, rev, .{}, false));
        candidate.?.initial_logical_length = 4;
        try runtime.sequences.append(a, .{ .id = sequence + 1 });
        try std.testing.expectError(error.StaleKvCompaction, restore(&runtime, sequence, &candidate, 4, rev, .{}, false));
        runtime.sequences.items.len -= 1; // The synthetic sequence owns no blocks.
        const Mutation = struct {
            calls: usize = 0,
            kind: enum { cancel, revision, length, active, compacted },
            owner: *MetalKvStorage,
            runtime: *storage_runtime.KvStorageRuntime,
            fn check(raw: ?*anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw.?));
                self.calls += 1;
                if (self.calls != 2) return;
                switch (self.kind) {
                    .cancel => return error.CompactionCancelled,
                    .revision => self.owner.attention_match_revision += 1,
                    .length => self.runtime.sequences.items[0].block_table.tail_tokens += 1,
                    .active => self.runtime.sequences.items[0].active = false,
                    .compacted => self.runtime.sequences.items[0].compacted = true,
                }
            }
        };
        for ([_]@FieldType(Mutation, "kind"){ .cancel, .revision, .length, .active, .compacted }) |kind| {
            var mutation: Mutation = .{ .kind = kind, .owner = owner, .runtime = &runtime };
            const expected: anyerror = if (kind == .cancel) error.CompactionCancelled else error.StaleKvCompaction;
            try std.testing.expectError(expected, restore(&runtime, sequence, &candidate, 4, rev, .{ .context = &mutation, .check_fn = Mutation.check }, false));
            try std.testing.expectEqual(@as(usize, 2), mutation.calls);
            try std.testing.expect(owner.attention_match == null);
            try std.testing.expectEqual(candidate_keys, candidate.?.layers[0].keys.?.deviceHandle());
            owner.attention_match_revision = rev;
            runtime.sequences.items[0].block_table.tail_tokens = 4;
            runtime.sequences.items[0].active = true;
            runtime.sequences.items[0].compacted = false;
        }
        {
            var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
            owner.allocator = failing.allocator();
            defer owner.allocator = a;
            try std.testing.expectError(error.OutOfMemory, restore(&runtime, sequence, &candidate, 4, rev, .{}, false));
            try std.testing.expect(owner.attention_match == null);
            try std.testing.expectEqual(candidate_keys, candidate.?.layers[0].keys.?.deviceHandle());
        }
        try restore(&runtime, sequence, &candidate, 4, rev, .{}, true);
        try std.testing.expect(candidate == null);
        try std.testing.expectEqual(rev + 1, owner.attention_match_revision);
        try std.testing.expectEqual(candidate_keys, owner.attention_match.?.device.layers[0].keys.?.deviceHandle());
        // The paged routes refuse while the cache is bound.
        try std.testing.expect(bindingFor(&runtime) != null);
        const activity_now = (try activity(&runtime, sequence)).?;
        try std.testing.expect(!activity_now.invalid);
        try std.testing.expectError(error.StaleKvCompaction, activity(&runtime, sequence + 1));
        // A second restore into a bound owner is refused.
        candidate = try DeviceState.upload(a, raw_runtime, fixture, precision, checkpoint.serving_limits, 8, .{});
        try std.testing.expectError(error.StaleKvCompaction, restore(&runtime, sequence, &candidate, 4, owner.attention_match_revision, .{}, false));
        try runtime.releaseSequence(sequence);
        try std.testing.expect(owner.attention_match == null);
    }
}

test "attention match Metal upload bounds appends to the admitted context and rolls back recent appends" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = metal_compute_mod.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const runtime = compute.provider_impl.raw_decode_runtime orelse return error.SkipZigTest;
    try std.testing.expectError(error.KvCheckpointAppendLimit, DeviceState.upload(a, runtime, test_fixture, .f16, checkpoint.serving_limits, checkpoint.max_context_tokens, .{}));
    var state = try DeviceState.upload(a, runtime, test_fixture, .f16, checkpoint.serving_limits, 2, .{});
    defer state.deinit();
    // Rollback stays within the appends since the last local trim.
    _ = try state.settle(0, 4, 1);
    _ = try state.settle(1, 4, 1);
    try state.truncate(4);
    try std.testing.expectEqual(@as(u64, 4), state.logical_length);
    try std.testing.expectError(error.UnsupportedAttentionMatchRollback, state.truncate(3));
}

/// One head of dim 64 with two rotated rows (1 and 3) among six, and its
/// decoded keys and values, as a rotated4 checkpoint holds them.
const PackedFixture = struct {
    keys: [6 * 64]f32,
    values: [6 * 64]f32,
    compressed: packed_storage.Packed,

    fn init(a: std.mem.Allocator) !PackedFixture {
        var result: PackedFixture = .{ .keys = undefined, .values = undefined, .compressed = .{} };
        for (&result.keys, &result.values, 0..) |*k, *v, i| {
            const x: f32 = @floatFromInt(i);
            // Exact rows hold half-exact values, as an F16 upload requires.
            k.* = @as(f16, @floatCast(0.5 * @sin(x * 0.37) + 0.1 * @cos(x * 1.3)));
            v.* = @as(f16, @floatCast(@cos(x * 0.21) * 2 - 0.25));
        }
        var first = try (packed_storage.Packed{}).append(a, 1, 64, result.keys[64..128], result.values[64..128], .{});
        defer first.deinit(a);
        result.compressed = try first.append(a, 3, 64, result.keys[192..256], result.values[192..256], .{});
        try result.compressed.decodeRow(64, 0, result.keys[64..128], result.values[64..128]);
        try result.compressed.decodeRow(64, 1, result.keys[192..256], result.values[192..256]);
        return result;
    }

    fn state(self: *const PackedFixture) checkpoint.State {
        return .{
            .identity = test_fixture.identity,
            .logical_length = 6,
            .tokens = &.{ 0, 0, 0, 0, 0, 0 },
            .logits = &.{0},
            .layer_donors = &.{0},
            .donors = &.{.{ .layer = 0, .heads = &.{.{ .dim = 64, .compacted_until = 4, .positions = &.{ 0, 1, 2, 3, 4, 5 }, .coverage_ends = &.{ 1, 2, 3, 4, 5, 6 }, .keys = &self.keys, .values = &self.values, .bias = &.{ 0, 0.5, 0, -0.25, 0, 0 }, .compressed = self.compressed }} }},
        };
    }
};

/// Softmax attention of one query vector over `rows` of width `dim`, F64.
fn oracleAttend(dim: usize, query: []const f64, keys: []const f64, values: []const f64, bias: []const f64, scale: f64, output: []f64) void {
    const rows = bias.len;
    var maximum: f64 = -std.math.inf(f64);
    for (0..rows) |r| {
        var dot: f64 = 0;
        for (0..dim) |d| dot += query[d] * keys[r * dim + d];
        maximum = @max(maximum, scale * dot + bias[r]);
    }
    var mass: f64 = 0;
    @memset(output, 0);
    for (0..rows) |r| {
        var dot: f64 = 0;
        for (0..dim) |d| dot += query[d] * keys[r * dim + d];
        const p = @exp(scale * dot + bias[r] - maximum);
        mass += p;
        for (0..dim) |d| output[d] += p * values[r * dim + d];
    }
    for (output) |*o| o.* /= mass;
}

test "attention match Metal serves rotated rows against the decoded oracle" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = metal_compute_mod.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const runtime = compute.provider_impl.raw_decode_runtime orelse return error.SkipZigTest;
    const raw: *anyopaque = @ptrCast(runtime);
    var fixture = try PackedFixture.init(a);
    defer fixture.compressed.deinit(a);
    const dim = 64;
    const steps = 300;
    for ([_]Precision{ .f16, .f32 }) |precision| {
        var state = try DeviceState.upload(a, runtime, fixture.state(), precision, checkpoint.serving_limits, steps, .{});
        defer state.deinit();
        const item = try state.layer(0);
        try std.testing.expect(item.isPacked());
        try std.testing.expectEqual(@as(usize, 2), item.packed_rows);
        try std.testing.expectEqual(item.capacity - 2, item.exact_rows);
        // The oracle keeps every row as the planes store it.
        var keys: std.ArrayList(f64) = .empty;
        defer keys.deinit(a);
        var values: std.ArrayList(f64) = .empty;
        defer values.deinit(a);
        var bias: std.ArrayList(f64) = .empty;
        defer bias.deinit(a);
        const source = fixture.state().donors[0].heads[0];
        for (0..6) |row| {
            const packed_row = row == 1 or row == 3;
            for (0..dim) |d| {
                const k = source.keys[row * dim + d];
                const v = source.values[row * dim + d];
                try keys.append(a, if (packed_row or precision == .f32) k else @as(f16, @floatCast(k)));
                try values.append(a, if (packed_row or precision == .f32) v else @as(f16, @floatCast(v)));
            }
            try bias.append(a, source.bias[row]);
        }
        var partials = try allocShared(a, raw, 256 * 1024);
        defer partials.deinit();
        var out = try allocShared(a, raw, 2 * dim * 4);
        defer out.deinit();
        var k_rows: [dim]f32 = undefined;
        var v_rows: [dim]f32 = undefined;
        var q_rows: [2 * dim]f32 = undefined;
        var want: [dim]f64 = undefined;
        var query: [dim]f64 = undefined;
        for (6..6 + steps) |position| {
            const step: f32 = @floatFromInt(position);
            for (0..dim) |d| {
                const x: f32 = @floatFromInt(d);
                k_rows[d] = 0.4 * @sin(step * 0.13 + x * 0.7);
                v_rows[d] = @cos(step * 0.05 + x * 0.3);
                q_rows[d] = 0.8 * @cos(step * 0.31 + x * 0.11);
                q_rows[dim + d] = 0.6 * @sin(step * 0.07 - x * 0.19);
            }
            var key_tensor = try testSharedF32(raw, &k_rows);
            defer key_tensor.deinit();
            var value_tensor = try testSharedF32(raw, &v_rows);
            defer value_tensor.deinit();
            var query_tensor = try testSharedF32(raw, &q_rows);
            defer query_tensor.deinit();
            const before = try state.settle(0, position, 1);
            try launchAppend(&state, 0, before, &key_tensor, &value_tensor);
            const scratch = try attendScratchRows(&state, 0, 1, 2);
            try std.testing.expect(scratch.bytes <= 256 * 1024);
            try launchAttend(&state, 0, .{ .queries = &query_tensor, .output = &out, .query_rows = 1, .query_heads = 2, .first_query_position = position, .scale = 0.125 }, &partials, scratch.chunk_rows);
            for (0..dim) |d| {
                try keys.append(a, if (precision == .f16) @as(f16, @floatCast(k_rows[d])) else k_rows[d]);
                try values.append(a, if (precision == .f16) @as(f16, @floatCast(v_rows[d])) else v_rows[d]);
            }
            try bias.append(a, 0);
            const got = try testRead(&out, 2 * dim);
            try std.testing.expect(!state.statusSet());
            for (0..2) |qh| {
                for (0..dim) |d| query[d] = q_rows[qh * dim + d];
                oracleAttend(dim, &query, keys.items, values.items, bias.items, 0.125, &want);
                for (0..dim) |d| try std.testing.expectApproxEqAbs(want[d], got[qh * dim + d], 2e-4 * (1 + @abs(want[d])));
            }
        }
        // Rows past 256 took several split partials; the snapshot keeps
        // the packed bytes and the decoded rows.
        try std.testing.expect(item.heads[0].rows > 256);
        var tokens: [6 + steps]u32 = @splat(0);
        var snapshot = try state.download(a, .{ .identity = test_fixture.identity, .logical_length = 6 + steps, .tokens = &tokens, .logits = &.{0}, .layer_donors = &.{0}, .donors = &.{.{ .layer = 0, .heads = &.{.{}} }} }, checkpoint.serving_limits, 1 << 30, .{});
        defer snapshot.deinit();
        const head = snapshot.state.donors[0].heads[0];
        try std.testing.expectEqualSlices(u8, fixture.compressed.keys, head.compressed.keys);
        try std.testing.expectEqualSlices(u8, fixture.compressed.values, head.compressed.values);
        try std.testing.expectEqualSlices(f32, fixture.keys[64..128], head.keys[64..128]);
        for (keys.items, head.keys) |w, g| try std.testing.expectEqual(@as(f32, @floatCast(w)), g);
    }
}

test "attention match Metal clone and snapshot of a fitted cache continue identically" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = metal_compute_mod.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const runtime = compute.provider_impl.raw_decode_runtime orelse return error.SkipZigTest;
    const raw: *anyopaque = @ptrCast(runtime);
    for ([_]Precision{ .f16, .f32 }) |precision| {
        var state = try DeviceState.upload(a, runtime, test_fixture, precision, checkpoint.serving_limits, 64, .{});
        defer state.deinit();
        var partials = try allocShared(a, raw, 64 * 1024);
        defer partials.deinit();
        var out_a = try allocShared(a, raw, 8);
        defer out_a.deinit();
        var out_b = try allocShared(a, raw, 8);
        defer out_b.deinit();
        const Step = struct {
            fn run(s: *DeviceState, r: *anyopaque, position: usize, p: *const MetalTensor, out0: *const MetalTensor) !void {
                const step: f32 = @floatFromInt(position);
                var keys = try testSharedF32(r, &.{ @sin(step * 0.37), @cos(step * 0.11) });
                defer keys.deinit();
                var values = try testSharedF32(r, &.{ @as(f32, @floatFromInt(position % 16)), @as(f32, @floatFromInt(position % 7)) - 3 });
                defer values.deinit();
                var queries = try testSharedF32(r, &.{ 0.5 + @cos(step * 0.23), @sin(step * 0.05) });
                defer queries.deinit();
                for ([_]u32{ 0, 1 }, [_]usize{ 2, 1 }) |layer_index, heads| {
                    const before = try s.settle(layer_index, position, 1);
                    try launchAppend(s, layer_index, before, &keys, &values);
                    const scratch = try attendScratchRows(s, layer_index, 1, heads);
                    try launchAttend(s, layer_index, .{ .queries = &queries, .output = out0, .query_rows = 1, .query_heads = heads, .first_query_position = position, .scale = 1 }, p, scratch.chunk_rows);
                }
            }
        };
        // Wrap the local ring before cloning.
        for (4..24) |position| try Step.run(&state, raw, position, &partials, &out_a);
        var copy = try state.clone(a, 16, .{});
        defer copy.deinit();
        try std.testing.expectEqual(@as(u64, 24), copy.initial_logical_length);
        try std.testing.expectEqual((try state.layer(1)).capacity, (try copy.layer(1)).capacity);
        try std.testing.expectEqual(@as(usize, 0), (try copy.layer(1)).heads[0].start);
        const metadata = struct {
            fn of(length: usize, tokens: []const u32) checkpoint.State {
                return .{ .identity = test_fixture.identity, .logical_length = length, .tokens = tokens, .logits = &.{0}, .layer_donors = &.{ 0, 1 }, .donors = &.{ .{ .layer = 0, .heads = &.{ .{}, .{} } }, .{ .layer = 1, .window = 3, .heads = &.{.{}} } } };
            }
        }.of;
        const tokens: [64]u32 = @splat(0);
        var from_state = try state.download(a, metadata(24, tokens[0..24]), checkpoint.serving_limits, 1 << 30, .{});
        defer from_state.deinit();
        var from_copy = try copy.download(a, metadata(24, tokens[0..24]), checkpoint.serving_limits, 1 << 30, .{});
        defer from_copy.deinit();
        for (from_state.state.donors, from_copy.state.donors) |x, y| for (x.heads, y.heads) |hx, hy| {
            try std.testing.expectEqualSlices(u64, hx.positions, hy.positions);
            try std.testing.expectEqualSlices(f32, hx.keys, hy.keys);
            try std.testing.expectEqualSlices(f32, hx.values, hy.values);
            try std.testing.expectEqualSlices(f32, hx.bias, hy.bias);
        };
        // The local head snapshot holds its window; the fitted head its bias.
        try std.testing.expectEqual(@as(usize, 3), from_state.state.donors[1].heads[0].positions.len);
        try std.testing.expectEqual(@log(@as(f32, 2)), from_state.state.donors[0].heads[0].bias[0]);
        // The snapshot uploads again; all three continue bit for bit.
        var again = try DeviceState.upload(a, runtime, from_state.state, precision, checkpoint.serving_limits, 16, .{});
        defer again.deinit();
        var out_c = try allocShared(a, raw, 8);
        defer out_c.deinit();
        for (24..40) |position| {
            try Step.run(&state, raw, position, &partials, &out_a);
            try Step.run(&copy, raw, position, &partials, &out_b);
            try Step.run(&again, raw, position, &partials, &out_c);
            try std.testing.expectEqual(try testRead(&out_a, 2), try testRead(&out_b, 2));
            try std.testing.expectEqual(try testRead(&out_a, 2), try testRead(&out_c, 2));
        }
        // The copy cannot roll back below its cloned length.
        try std.testing.expectError(error.UnsupportedAttentionMatchRollback, copy.truncate(23));
        try std.testing.expectError(error.CompactionAppendLimit, copy.settle(0, 40, (try copy.layer(0)).capacity));
    }
}

test "attention match Metal install replaces a fitted cache only with a compatible one" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = metal_compute_mod.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const raw_runtime = compute.provider_impl.raw_decode_runtime orelse return error.SkipZigTest;
    const kv_pool = @import("../../runtime/kv/pool.zig");
    var runtime = try storage_runtime.KvStorageRuntime.init(a, .{ .backend = .metal, .dtype = .f16, .page_size_tokens = 16, .num_kv_heads = 2, .head_dim = 1 });
    defer runtime.deinit();
    const owner = try MetalKvStorage.create(a, raw_runtime, kv_pool.KvDType.f16, 2, 1, 16);
    runtime.setDeviceWriteHook(owner.deviceWriteHook());
    const sequence = try runtime.attachSequence(runtime.storage.pool_id);
    try runtime.appendTokens(sequence, 4);
    // No exact rows to retire and no fitted cache: refused.
    var candidate: ?DeviceState = try DeviceState.upload(a, raw_runtime, test_fixture, .f16, checkpoint.serving_limits, 8, .{});
    defer if (candidate) |*value| value.deinit();
    try std.testing.expectError(error.StaleKvCompaction, install(&runtime, sequence, &candidate, 4, owner.attention_match_revision, .{}, true));
    try restore(&runtime, sequence, &candidate, 4, owner.attention_match_revision, .{}, true);
    // A replacement with more rows than the installed cache is refused.
    var wider_heads = [_]checkpoint.Head{ test_fixture.donors[0].heads[1], test_fixture.donors[0].heads[1] };
    var wider = test_fixture;
    var wider_donors = [_]checkpoint.Donor{ .{ .layer = 0, .heads = &wider_heads }, test_fixture.donors[1] };
    wider.donors = &wider_donors;
    candidate = try DeviceState.upload(a, raw_runtime, wider, .f16, checkpoint.serving_limits, 8, .{});
    const rev = owner.attention_match_revision;
    try std.testing.expectError(error.StaleKvCompaction, install(&runtime, sequence, &candidate, 4, rev, .{}, true));
    try std.testing.expectError(error.StaleKvCompaction, install(&runtime, sequence, &candidate, 4, rev + 1, .{}, true));
    candidate.?.deinit();
    candidate = try DeviceState.upload(a, raw_runtime, test_fixture, .f16, checkpoint.serving_limits, 8, .{});
    try std.testing.expectError(error.StaleKvCompaction, install(&runtime, sequence + 1, &candidate, 4, rev, .{}, true));
    const keys = candidate.?.layers[0].keys.?.deviceHandle();
    try install(&runtime, sequence, &candidate, 4, rev, .{}, true);
    try std.testing.expect(candidate == null);
    try std.testing.expectEqual(rev + 1, owner.attention_match_revision);
    try std.testing.expectEqual(keys, owner.attention_match.?.device.layers[0].keys.?.deviceHandle());
    // A shadow clone of the installed cache, and its snapshot.
    var shadow = try storage_runtime.KvStorageRuntime.init(a, .{ .backend = .metal, .dtype = .f16, .page_size_tokens = 16, .num_kv_heads = 2, .head_dim = 1 });
    defer shadow.deinit();
    const shadow_owner = try MetalKvStorage.create(a, raw_runtime, kv_pool.KvDType.f16, 2, 1, 16);
    shadow.setDeviceWriteHook(shadow_owner.deviceWriteHook());
    const shadow_sequence = try shadow.attachSequence(shadow.storage.pool_id);
    try shadow.appendTokens(shadow_sequence, 4);
    const blocks = [_]u32{0};
    const donors = [_]storage_runtime.device_clone.Donor{ .{ .layer = 0, .heads = 2, .dim = 1 }, .{ .layer = 1, .heads = 1, .dim = 1 } };
    const request: storage_runtime.device_clone.Request = .{ .source_sequence = sequence, .destination_sequence = shadow_sequence, .tokens = 4, .capacity = 16, .page_size = 16, .source_blocks = &blocks, .destination_blocks = &blocks, .donors = &donors, .max_bytes = 1 << 30 };
    try std.testing.expect((try cloneInstalled(&shadow, &runtime, request)) != null);
    try std.testing.expectError(error.InvalidDeviceKvClone, cloneInstalled(&shadow, &runtime, request));
    const snapshot_donors = [_]attention_match_snapshot.Donor{ .{ .layer = 0, .window = 0, .heads = 2, .dim = 1 }, .{ .layer = 1, .window = 3, .heads = 1, .dim = 1 } };
    var snapshot = (try snapshotInstalled(&shadow, a, .{ .identity = test_fixture.identity, .sequence = shadow_sequence, .tokens = &.{ 0, 0, 0, 0 }, .logits = &.{0}, .layer_donors = &.{ 0, 1 }, .donors = &snapshot_donors, .max_host_bytes = 1 << 20, .limits = checkpoint.serving_limits })).?;
    defer snapshot.deinit();
    try std.testing.expectEqualSlices(u64, test_fixture.donors[0].heads[0].positions, snapshot.state.donors[0].heads[0].positions);
    try std.testing.expectEqualSlices(f32, test_fixture.donors[0].heads[0].values, snapshot.state.donors[0].heads[0].values);
    try runtime.releaseSequence(sequence);
    try shadow.releaseSequence(shadow_sequence);
}
