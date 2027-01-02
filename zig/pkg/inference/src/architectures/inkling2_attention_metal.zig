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

//! Resident Metal attention weights in the shared Inkling checkpoint layout.
const std = @import("std");
const checkpoint = @import("inkling2_checkpoint.zig");
const GgufModel = @import("inkling2_gguf.zig").Model;
const layout = @import("inkling2_attention_weights.zig");
const metal = @import("../backends/metal_runtime.zig");
const Tensor = @import("../backends/metal_tensor.zig").MetalTensor;
const Weight = layout.Weight;
const key_weights = [_]Weight{ .k, .k_dynamic };
const value_weights = [_]Weight{ .v, .v_dynamic };
const dynamic_projection_weights = layout.query_weights ++ key_weights ++ value_weights;

pub const Layer = struct {
    prefer_matrix: bool = false,
    local: bool,
    projections: Tensor,
    adapter_numerics: bool = false,
    adapters: [4]?@import("inkling2_adapter_metal.zig").Factors = @splat(null),
    kv_groups: ?[2]Tensor = null,
    weights: [@typeInfo(Weight).@"enum".field_names.len]?Tensor = @splat(null),

    /// `q8_blocks` stores the BF16 checkpoint's projections as GGUF Q8_0
    /// blocks (`layout.quantizeQ8Blocks`), their only resident copy, and
    /// takes the same Q8 projection programs as a GGUF load.
    pub fn load(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, source: *const checkpoint.Checkpoint, layer: usize, q8_blocks: bool) !Layer {
        return loadFrom(a, runtime, source, source.config.value.text_config, layer, q8_blocks);
    }

    pub fn loadTensors(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, source: anytype, text: checkpoint.TextConfig, layer: usize) !Layer {
        return loadFrom(a, runtime, source, text, layer, false);
    }

    pub fn loadGguf(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, source: *const GgufModel, layer: usize) !Layer {
        return loadFrom(a, runtime, source, source.text, layer, false);
    }

    fn loadFrom(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, source: anytype, text: checkpoint.TextConfig, layer: usize, quantize: bool) !Layer {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const local = try layout.isLocal(text, layer);
        const hidden: usize = text.hidden_size;
        const keys: []const Weight = if (local) &layout.projection_weights else &dynamic_projection_weights;
        const elements = try std.math.mul(usize, hidden, layout.projectionSize(text, keys));
        const q8_0 = if (@TypeOf(source) == *const GgufModel) check: {
            for (keys) |key| if ((try source.attentionView(layer, key)).conversion != .q8_to_bf16) break :check false;
            break :check true;
        } else quantize;
        var result: Layer = .{ .local = local, .projections = try allocateProjection(a, runtime, elements, q8_0) };
        errdefer result.deinit();
        var offset: usize = 0;
        for (keys) |key| {
            const count = hidden * layout.projectionWidth(text, key);
            const bytes = projectionBytes(count, q8_0);
            var destination = try result.projections.retainedView(offset, bytes, &.{@intCast(if (q8_0) bytes else count)});
            errdefer destination.deinit();
            try destination.uploadBytes(if (@TypeOf(source) == *const GgufModel and q8_0)
                try (try source.attentionView(layer, key)).metalProjection(scratch.allocator(), hidden)
            else if (q8_0)
                try quantizedProjection(scratch.allocator(), try payload(source, scratch.allocator(), layer, key, local), hidden)
            else
                try payload(source, scratch.allocator(), layer, key, local));
            result.weights[@backingInt(key)] = destination;
            offset += bytes;
            _ = scratch.reset(.free_all);
        }
        if (!local) {
            const query_bytes = projectionBytes(hidden * layout.projectionSize(text, &layout.query_weights), q8_0);
            const key_elements = hidden * layout.projectionSize(text, &key_weights);
            const value_elements = hidden * layout.projectionSize(text, &value_weights);
            const key_bytes = projectionBytes(key_elements, q8_0);
            const value_bytes = projectionBytes(value_elements, q8_0);
            var key_group = try result.projections.retainedView(query_bytes, key_bytes, &.{@intCast(if (q8_0) key_bytes else key_elements)});
            errdefer key_group.deinit();
            const value_group = try result.projections.retainedView(query_bytes + key_bytes, value_bytes, &.{@intCast(if (q8_0) value_bytes else value_elements)});
            result.kv_groups = .{ key_group, value_group };
        }
        for ([_]Weight{ .out, .q_scale, .r_scale, .k_taps, .v_taps }) |key| {
            if (@TypeOf(source) != *const GgufModel and key == .out and quantize) {
                const bf16 = try payload(source, scratch.allocator(), layer, key, local);
                var weight = try allocateProjection(a, runtime, bf16.len / 2, true);
                errdefer weight.deinit();
                try weight.uploadBytes(try quantizedProjection(scratch.allocator(), bf16, layout.projectionWidth(text, .q)));
                _ = scratch.reset(.free_all);
                result.weights[@backingInt(key)] = weight;
                continue;
            }
            if (@TypeOf(source) == *const GgufModel and key == .out) {
                const view = try source.attentionView(layer, key);
                if (view.conversion == .q8_to_bf16) {
                    var weight = try allocateProjection(a, runtime, view.raw.len / 34 * 32, true);
                    errdefer weight.deinit();
                    try weight.uploadBytes(try view.metalProjection(scratch.allocator(), layout.projectionWidth(text, .q)));
                    _ = scratch.reset(.free_all);
                    result.weights[@backingInt(key)] = weight;
                    continue;
                }
            }
            result.weights[@backingInt(key)] = try upload(a, runtime, try payload(source, scratch.allocator(), layer, key, local));
            _ = scratch.reset(.free_all);
        }
        const basis = try payload(source, scratch.allocator(), layer, .relative_basis, local);
        const output_major = if (@TypeOf(source) == *const GgufModel) basis else try layout.transposeRelative(scratch.allocator(), basis, text.d_rel, text.rel_extent);
        result.weights[@backingInt(Weight.relative_basis)] = try upload(a, runtime, output_major);
        return result;
    }

    fn payload(source: anytype, scratch: std.mem.Allocator, layer: usize, key: Weight, local: bool) ![]const u8 {
        if (@TypeOf(source) == *const GgufModel) return source.attentionWeight(scratch, layer, key, local);
        return source.layerTensor(layer, layout.tensorName(key, local));
    }

    pub const Inputs = struct { adapter_scratch: ?*const Tensor = null, logical_rows: u32 = 0, query: *const Tensor, key: *const Tensor, value: *const Tensor };
    pub const Projections = struct {
        query: *Tensor,
        relative: *Tensor,
        gate: *Tensor,
        sink: *Tensor,
        key: *Tensor,
        value: *Tensor,
        key_taps: ?*Tensor = null,
        value_taps: ?*Tensor = null,
        packed_projection: ?*Tensor = null,
        packed_kv: ?[2]*Tensor = null,
    };

    /// Project normalized visit inputs into the operands for paged attention.
    pub fn projectInputs(self: *const Layer, runtime: *metal.RawMetalDecodeRuntime, text: checkpoint.TextConfig, rows: u32, inputs: Inputs, outputs: Projections) !void {
        if (self.local != (outputs.key_taps == null) or self.local != (outputs.value_taps == null))
            return error.InvalidShape;
        const destinations = [_]*Tensor{ outputs.query, outputs.relative, outputs.gate, outputs.sink, outputs.key, outputs.value };
        const sources = [_]*const Tensor{ inputs.query, inputs.query, inputs.query, inputs.query, inputs.key, inputs.value };
        var projected: usize = 0;
        const adapted = self.adapters[0] != null or self.adapters[1] != null or self.adapters[2] != null;
        const split_planes = for (layout.projection_weights) |key| {
            if (metal.DenseBf16Projection.reductionChunk(@max(rows, inputs.logical_rows), text.hidden_size, layout.projectionWidth(text, key)) != 0) break true;
        } else false;
        if (if (adapted or (self.adapter_numerics and split_planes)) null else outputs.packed_projection) |packed_output| {
            const shared_input = inputs.query == inputs.key and inputs.query == inputs.value;
            projected = if (self.local and shared_input) layout.projection_weights.len else layout.query_weights.len;
            try self.projectGroup(runtime, text, rows, layout.projection_weights[0..projected], inputs.query, &self.projections, packed_output);
            if (!self.local) {
                const destinations_kv = outputs.packed_kv orelse return error.InvalidShape;
                const groups = if (self.kv_groups) |*groups| groups else return error.MissingWeight;
                try self.projectGroup(runtime, text, rows, &key_weights, inputs.key, &groups[0], destinations_kv[0]);
                try self.projectGroup(runtime, text, rows, &value_weights, inputs.value, &groups[1], destinations_kv[1]);
                return;
            }
        }
        for (layout.projection_weights[projected..], sources[projected..], destinations[projected..]) |key, input, output| {
            try self.project(inputs.adapter_scratch, runtime, key, rows, inputs.logical_rows, text.hidden_size, layout.projectionWidth(text, key), input, output);
        }
        if (!self.local) {
            const width = @as(u32, text.num_key_value_heads) * text.sconv_kernel_size;
            try self.project(null, runtime, .k_dynamic, rows, inputs.logical_rows, text.hidden_size, width, inputs.key, outputs.key_taps.?);
            try self.project(null, runtime, .v_dynamic, rows, inputs.logical_rows, text.hidden_size, width, inputs.value, outputs.value_taps.?);
        }
    }

    fn projectGroup(self: *const Layer, runtime: *metal.RawMetalDecodeRuntime, text: checkpoint.TextConfig, rows: u32, keys: []const Weight, input: *const Tensor, weights: *const Tensor, output: *Tensor) !void {
        var ends: [layout.projection_weights.len]u32 = undefined;
        var width: u32 = 0;
        for (keys, ends[0..keys.len]) |key, *end| {
            width += layout.projectionWidth(text, key);
            end.* = width;
        }
        const projection: metal.DenseBf16Projection = .{
            .ordered_dot = self.adapter_numerics,
            .rows = rows,
            .input_width = text.hidden_size,
            .prefer_matrix = self.prefer_matrix,
            .interleaved_q8_0 = weights.dtype == .u8 and text.hidden_size % 128 == 0,
            .output_width = width,
            .plane_ends = if (rows == 1) &.{} else ends[0..keys.len],
        };
        try projection.encode(runtime, input, weights, output);
    }

    pub fn normalizeHeads(self: *const Layer, runtime: *metal.RawMetalDecodeRuntime, text: checkpoint.TextConfig, rows: u32, position: u32, query: *const Tensor, relative: *const Tensor, output_query: *Tensor, output_relative: *Tensor) !void {
        var norm: metal.HeadNormBf16 = .{
            .ordered = self.adapter_numerics,
            .rows = rows,
            .heads = text.num_attention_heads,
            .dim = text.head_dim,
            .position = position,
            .log_floor = if (self.local) 0 else text.log_scaling_n_floor,
            .clip = text.qk_l2_clip_threshold,
            .epsilon = text.rms_norm_eps,
            .log_alpha = text.log_scaling_alpha,
        };
        try norm.encode(runtime, query, self.get(.q_scale) orelse return error.MissingWeight, output_query);
        norm.dim = text.d_rel;
        norm.clip = text.rel_l2_clip_threshold;
        try norm.encode(runtime, relative, self.get(.r_scale) orelse return error.MissingWeight, output_relative);
    }

    pub fn projectRelative(self: *const Layer, runtime: *metal.RawMetalDecodeRuntime, text: checkpoint.TextConfig, rows: u32, input: *const Tensor, output: *Tensor) !void {
        const head_rows = try std.math.mul(u32, rows, text.num_attention_heads);
        try self.project(null, runtime, .relative_basis, head_rows, head_rows, text.d_rel, text.rel_extent, input, output);
    }

    pub fn projectOutput(self: *const Layer, runtime: *metal.RawMetalDecodeRuntime, text: checkpoint.TextConfig, rows: u32, input: *const Tensor, output: *Tensor) !void {
        try self.project(null, runtime, .out, rows, rows, layout.projectionWidth(text, .q), text.hidden_size, input, output);
    }

    const kv = @import("../runtime/kv/hybrid_paged.zig");

    pub const History = struct {
        key: ?*const Tensor,
        value: ?*const Tensor,
        next_key: *Tensor,
        next_value: *Tensor,
    };

    pub const Workspace = struct {
        full_relative_logits: bool = false,
        projected: Projections,
        normalized_query: *Tensor,
        normalized_relative: *Tensor,
        relative_logits: *Tensor,
        attention_scratch: ?*Tensor,
        heads: *Tensor,
    };

    /// Encodes a complete attention visit from already normalized hidden rows.
    /// The caller owns admission, the frame fence and history publication.
    pub fn encode(
        self: *const Layer,
        runtime: *metal.RawMetalDecodeRuntime,
        text: checkpoint.TextConfig,
        append: *kv.Append,
        inputs: Inputs,
        page_ids: *const Tensor,
        planes: metal.PagedRelativeBf16Attention.Planes,
        history: History,
        workspace: Workspace,
        output: *Tensor,
    ) !void {
        if (text.head_dim != 128 or text.sconv_kernel_size != 4) return error.InvalidShape;
        const group: kv.Group = if (self.local) .sliding else .full;
        const range = try append.stagedRange(group);
        const start = std.math.cast(u32, append.sequence.committed_tokens) orelse return error.InvalidShape;
        const rows = std.math.cast(u32, range.visible_end - start) orelse return error.InvalidShape;
        const q = workspace.projected;
        try self.projectInputs(runtime, text, rows, inputs, q);
        try self.normalizeHeads(runtime, text, rows, start, q.query, q.relative, workspace.normalized_query, workspace.normalized_relative);
        // No causal query reads a relative distance outside this staged range.
        // Preserve the full plane for diagnostics and calibrated reductions.
        const visible = range.visible_end - range.visible_start;
        const relative_extent: u32 = if (workspace.full_relative_logits or self.adapter_numerics)
            text.rel_extent
        else
            @intCast(@min(text.rel_extent, if (rows == 1) visible else std.mem.alignForward(usize, visible, 32)));
        const head_rows = try std.math.mul(u32, rows, text.num_attention_heads);
        try self.project(null, runtime, .relative_basis, head_rows, head_rows, text.d_rel, relative_extent, workspace.normalized_relative, workspace.relative_logits);
        try metal.CausalPagedRelativeBf16.encode(runtime, append, group, .{
            .rows = rows,
            .start = start,
            .q_heads = text.num_attention_heads,
            .kv_heads = text.num_key_value_heads,
            .window = if (self.local) text.sliding_window_size else 0,
            .relative_extent = relative_extent,
            .round_probabilities = self.adapter_numerics and planes.format == .bf16,
            .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(text.head_dim))),
        }, .{
            .query = workspace.normalized_query,
            .relative = workspace.relative_logits,
            .page_ids = page_ids,
            .sinks = q.sink,
            .gates = q.gate,
        }, planes, .{
            .input = .{ .values = q.key, .weight = self.get(.k_taps) orelse return error.MissingWeight, .history = history.key, .dynamic_taps = q.key_taps },
            .next_history = history.next_key,
        }, .{
            .input = .{ .values = q.value, .weight = self.get(.v_taps) orelse return error.MissingWeight, .history = history.value, .dynamic_taps = q.value_taps },
            .next_history = history.next_value,
        }, .{
            .channels = @as(u32, text.num_key_value_heads) * text.head_dim,
            .ordered = self.adapter_numerics,
            .rows = rows,
            .valid_history = @min(3, start),
            .output_divisor = if (self.adapter_numerics) (if (self.local) @sqrt(@as(f32, 5.0)) else 3.0) else 0,
            .output_scale = if (self.local) 1.0 / @sqrt(@as(f32, 5.0)) else 1.0 / 3.0,
            .clip = text.qk_l2_clip_threshold,
            .epsilon = text.rms_norm_eps,
        }, workspace.attention_scratch, workspace.heads);
        try self.project(inputs.adapter_scratch, runtime, .out, rows, inputs.logical_rows, layout.projectionWidth(text, .q), text.hidden_size, workspace.heads, output);
    }

    fn project(self: *const Layer, scratch: ?*const Tensor, runtime: *metal.RawMetalDecodeRuntime, key: Weight, rows: u32, logical_rows: u32, in: u32, out: u32, input: *const Tensor, output: *Tensor) !void {
        if (output.dtype != .i16) return error.UnsupportedTensorType;
        for (layout.lora_projection_weights, &self.adapters) |kind, *slot| {
            if (kind == key) if (slot.*) |*f| return f.apply(runtime, input, self.get(key) orelse return error.MissingWeight, output, rows, logical_rows, 0, scratch);
        }
        const weight = self.get(key) orelse return error.MissingWeight;
        const projection: metal.DenseBf16Projection = .{
            .ordered_dot = self.adapter_numerics,
            .rows = rows,
            .logical_rows = logical_rows,
            .input_width = in,
            .output_width = out,
            .prefer_matrix = self.prefer_matrix,
            .interleaved_q8_0 = weight.dtype == .u8 and in % 128 == 0,
        };
        try projection.encode(runtime, input, weight, output);
    }

    pub fn residentBytes(self: *const Layer) usize {
        var bytes = self.projections.allocatedDeviceBytes() orelse self.projections.deviceByteLen();
        for ([_]Weight{ .out, .q_scale, .r_scale, .k_taps, .v_taps, .relative_basis }) |key| {
            if (self.get(key)) |weight| bytes += weight.allocatedDeviceBytes() orelse weight.deviceByteLen();
        }
        for (&self.adapters) |*slot| if (slot.*) |*f| {
            bytes += f.bytes();
        };
        return bytes;
    }

    pub fn deinit(self: *Layer) void {
        for (&self.adapters) |*slot| if (slot.*) |*f| {
            f.deinit();
        };
        if (self.kv_groups) |*groups| for (groups) |*group| group.deinit();
        for (&self.weights) |*entry| {
            if (entry.*) |*weight| weight.deinit();
        }
        self.projections.deinit();
    }

    pub fn get(self: *const Layer, key: Weight) ?*const Tensor {
        return if (self.weights[@backingInt(key)]) |*weight| weight else null;
    }
};

/// One BF16 arena and one reduction plane, reusable across all visits.
pub const RequestWorkspace = struct {
    pub const max_rows = 512;
    const Plane = enum {
        query,
        relative,
        gate,
        sink,
        key,
        key_taps,
        value,
        value_taps,
        normalized_query,
        normalized_relative,
        relative_logits,
        heads,
    };
    const plane_count = @typeInfo(Plane).@"enum".field_names.len;
    backing: Tensor,
    views: [plane_count]Tensor,
    kv_groups: [2]Tensor,
    local_value: Tensor,
    reduction: ?Tensor,

    pub const Plan = struct {
        offsets: [plane_count]usize,
        elements: [plane_count]i32,
        bytes: usize,
        reduction_elements: i32,

        pub fn init(text: checkpoint.TextConfig, rows: u32, max_tokens: u32, reduction_rows: u32) !Plan {
            if (rows == 0 or rows > max_tokens or rows > RequestWorkspace.max_rows or reduction_rows == 0 or reduction_rows > rows)
                return error.InvalidShape;
            const query = layout.projectionWidth(text, .q);
            const key = layout.projectionWidth(text, .k);
            const relative = layout.projectionWidth(text, .r);
            const tap_width = @as(u32, text.num_key_value_heads) * text.sconv_kernel_size;
            const widths: [plane_count]u32 = .{
                query, relative, query,                                                text.num_attention_heads, key, tap_width, key, tap_width,
                query, relative, @as(u32, text.num_attention_heads) * text.rel_extent, query,
            };
            const attention: metal.PagedRelativeBf16Attention = .{
                .query = .{
                    .rows = reduction_rows,
                    .start = max_tokens - reduction_rows,
                    .q_heads = text.num_attention_heads,
                    .kv_heads = text.num_key_value_heads,
                    .relative_extent = text.rel_extent,
                    .score_scale = 1,
                },
                .range = .{
                    .first_page = 0,
                    .page_count = max_tokens,
                    .physical_pages = max_tokens,
                    .page_tokens = 1,
                    .visible_start = 0,
                    .visible_end = max_tokens,
                },
            };
            var result: Plan = .{
                .offsets = undefined,
                .elements = undefined,
                .bytes = 0,
                .reduction_elements = try attention.scratchElements(),
            };
            for (widths, &result.offsets, &result.elements, 0..) |width, *offset, *elements, index| {
                if (width == 0) return error.InvalidShape;
                const count = @as(usize, rows) * width;
                elements.* = std.math.cast(i32, count) orelse return error.InvalidShape;
                offset.* = if (index < dynamic_projection_weights.len)
                    result.bytes
                else
                    std.mem.alignForward(usize, result.bytes, 256);
                result.bytes = offset.* + count * 2;
            }
            return result;
        }
    };

    pub const Storage = struct { arena: *const Tensor, offset: usize };

    pub fn init(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, plan: Plan, supplied: ?Storage, supplied_reduction: ?Storage) !RequestWorkspace {
        const size = std.math.cast(i32, plan.bytes / 2) orelse return error.InvalidShape;
        var backing = if (supplied) |storage|
            try storage.arena.retainedTypedView(storage.offset, &.{size}, .i16)
        else
            try Tensor.deviceAllocateTyped(a, runtime, .i16, .private, &.{size});
        errdefer backing.deinit();
        var reduction: ?Tensor = if (plan.reduction_elements == 0)
            null
        else if (supplied_reduction) |storage|
            try storage.arena.retainedTypedView(storage.offset, &.{plan.reduction_elements}, .f32)
        else
            try Tensor.deviceAllocateTyped(a, runtime, .f32, .private, &.{plan.reduction_elements});
        errdefer if (reduction) |*storage| storage.deinit();
        var views: [plane_count]Tensor = undefined;
        var count: usize = 0;
        errdefer for (views[0..count]) |*view| view.deinit();
        for (&views, plan.offsets, plan.elements) |*view, offset, elements| {
            view.* = try backing.retainedView(offset, @as(usize, @intCast(elements)) * 2, &.{elements});
            count += 1;
        }
        const key = @backingInt(Plane.key);
        const key_taps = @backingInt(Plane.key_taps);
        const value = @backingInt(Plane.value);
        const value_taps = @backingInt(Plane.value_taps);
        var key_group = try backing.retainedTypedView(plan.offsets[key], &.{plan.elements[key] + plan.elements[key_taps]}, .i16);
        errdefer key_group.deinit();
        var value_group = try backing.retainedTypedView(plan.offsets[value], &.{plan.elements[value] + plan.elements[value_taps]}, .i16);
        errdefer value_group.deinit();
        // Local layers have static taps. Their value plane starts directly
        // after K so a shared input publishes all six projections together.
        const local_value = try backing.retainedTypedView(plan.offsets[key_taps], &.{plan.elements[value]}, .i16);
        return .{ .backing = backing, .views = views, .kv_groups = .{ key_group, value_group }, .local_value = local_value, .reduction = reduction };
    }

    pub fn deinit(self: *RequestWorkspace) void {
        self.local_value.deinit();
        for (&self.kv_groups) |*group| group.deinit();
        for (&self.views) |*view| view.deinit();
        if (self.reduction) |*storage| storage.deinit();
        self.backing.deinit();
    }

    fn plane(self: *RequestWorkspace, key: Plane) *Tensor {
        return &self.views[@backingInt(key)];
    }

    pub fn bind(self: *RequestWorkspace, local: bool) Layer.Workspace {
        return .{
            .projected = .{
                .query = self.plane(.query),
                .relative = self.plane(.relative),
                .gate = self.plane(.gate),
                .sink = self.plane(.sink),
                .key = self.plane(.key),
                .value = if (local) &self.local_value else self.plane(.value),
                .key_taps = if (local) null else self.plane(.key_taps),
                .value_taps = if (local) null else self.plane(.value_taps),
                // Output width limits the write to the contiguous projection
                // prefix, leaving downstream work planes alone.
                .packed_projection = &self.backing,
                .packed_kv = if (local) null else .{ &self.kv_groups[0], &self.kv_groups[1] },
            },
            .normalized_query = self.plane(.normalized_query),
            .normalized_relative = self.plane(.normalized_relative),
            .relative_logits = self.plane(.relative_logits),
            .heads = self.plane(.heads),
            .attention_scratch = if (self.reduction) |*storage| storage else null,
        };
    }
};

fn quantizedProjection(a: std.mem.Allocator, bf16: []const u8, width: usize) ![]const u8 {
    const blocks = try a.alloc(u8, bf16.len / (layout.q8_block_values * 2) * layout.q8_block_bytes);
    try layout.quantizeQ8Blocks(bf16, blocks);
    return @import("inkling2_gguf.zig").interleaveQ8Blocks(a, blocks, width);
}

fn projectionBytes(elements: usize, q8_0: bool) usize {
    return if (q8_0) elements / 32 * 34 else elements * 2;
}

fn allocateProjection(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, elements: usize, q8_0: bool) !Tensor {
    if (!q8_0) return allocate(a, runtime, elements);
    const bytes = std.math.cast(i32, projectionBytes(elements, true)) orelse return error.InvalidShape;
    return Tensor.deviceAllocateTyped(a, runtime, .u8, .shared, &.{bytes});
}

fn allocate(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, elements: usize) !Tensor {
    if (elements == 0) return error.InvalidShape;
    const extent = std.math.cast(i32, elements) orelse return error.InvalidShape;
    return Tensor.deviceAllocateTyped(a, runtime, .i16, .shared, &.{extent});
}

fn upload(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, bytes: []const u8) !Tensor {
    if (bytes.len % 2 != 0) return error.InvalidShape;
    var result = try allocate(a, runtime, bytes.len / 2);
    errdefer result.deinit();
    try result.uploadBytes(bytes);
    return result;
}

test "Inkling Metal attention weights preserve packed offsets and local/global layout" {
    try built_architectures.skipUnless(.inkling2);
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    var provider = try @import("../backends/metal_native_provider.zig").MetalNativeProvider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime orelse return error.SkipZigTest;
    const Fixture = struct {
        const data_a = [_]u8{ 0x80, 0x3f };
        const data_b = [_]u8{ 0x00, 0x40 };

        fn layerTensor(_: @This(), layer: usize, name: []const u8) ![]const u8 {
            if (std.mem.eql(u8, name, "attn.k_sconv.weight_proj")) {
                if (layer == 0) return error.UnexpectedDynamicWeight;
                return &data_b;
            }
            return if (std.mem.eql(u8, name, "attn.wq_du.weight")) &data_b else &data_a;
        }
    };
    var text: checkpoint.TextConfig = undefined;
    text.hidden_size = 1;
    text.num_attention_heads = 1;
    text.num_key_value_heads = 1;
    text.head_dim = 1;
    text.d_rel = 1;
    text.rel_extent = 1;
    text.sconv_kernel_size = 1;
    text.log_scaling_n_floor = 1;
    text.log_scaling_alpha = 1;
    text.qk_l2_clip_threshold = 1;
    text.rel_l2_clip_threshold = 1;
    text.rms_norm_eps = 0.000001;
    @memset(&text.local_layer_ids, 0);
    for ([_]usize{ 0, 1 }) |index| {
        var layer = try Layer.loadTensors(std.testing.allocator, runtime, Fixture{}, text, index);
        defer layer.deinit();
        const q = layer.get(.q) orelse return error.MissingWeight;
        const k = layer.get(.k) orelse return error.MissingWeight;
        try std.testing.expectEqual(q.deviceHandle(), k.deviceHandle());
        try std.testing.expectEqual(@as(usize, 8), k.deviceByteOffset() - q.deviceByteOffset());
        var bytes: [2]u8 = undefined;
        try q.downloadBytesInto(&bytes);
        try std.testing.expectEqual(Fixture.data_b, bytes);
        try k.downloadBytesInto(&bytes);
        try std.testing.expectEqual(Fixture.data_a, bytes);
        try std.testing.expectEqual(index == 0, layer.local);
        try std.testing.expectEqual(index == 1, layer.get(.k_dynamic) != null);

        var source = try upload(std.testing.allocator, runtime, &Fixture.data_b);
        defer source.deinit();
        var projected: [12]Tensor = undefined;
        var count: usize = 0;
        defer for (projected[0..count]) |*output| output.deinit();
        for (&projected) |*output| {
            output.* = try allocate(std.testing.allocator, runtime, 1);
            count += 1;
        }
        try metal.beginFrame(runtime);
        errdefer metal.cancelFrame(runtime) catch {};
        try layer.projectInputs(runtime, text, 1, .{ .query = &source, .key = &source, .value = &source }, .{
            .query = &projected[0],
            .relative = &projected[1],
            .gate = &projected[2],
            .sink = &projected[3],
            .key = &projected[4],
            .value = &projected[5],
            .key_taps = if (layer.local) null else &projected[6],
            .value_taps = if (layer.local) null else &projected[7],
        });
        try layer.normalizeHeads(runtime, text, 1, 1, &projected[0], &projected[1], &projected[10], &projected[11]);
        try layer.projectRelative(runtime, text, 1, &projected[11], &projected[8]);
        try layer.projectOutput(runtime, text, 1, &projected[0], &projected[9]);
        try metal.submitFrame(runtime);
        try metal.waitFrame(runtime);
        const normalized: u16 = if (layer.local) 0x3f80 else 0x3fd9;
        const expected = [_]u16{ 0x4080, 0x4000, 0x4000, 0x4000, 0x4000, 0x4000, 0x4080, 0x4000, normalized, 0x4080, normalized, normalized };
        for (&projected, expected, 0..) |*output, bits, slot| {
            if (layer.local and (slot == 6 or slot == 7)) continue;
            var actual: u16 = undefined;
            try output.downloadBytesInto(std.mem.asBytes(&actual));
            try std.testing.expectEqual(bits, actual);
        }

        // The second row uses a different input so the packed ABI must
        // publish separate feature planes, each with row-major values.
        const payload = Fixture.data_b ++ Fixture.data_a;
        for ([_]u32{ 1, 2 }) |rows| {
            var batch_source = try upload(std.testing.allocator, runtime, payload[0 .. rows * 2]);
            defer batch_source.deinit();
            var separate_source = try upload(std.testing.allocator, runtime, payload[0 .. rows * 2]);
            defer separate_source.deinit();
            var work = try RequestWorkspace.init(std.testing.allocator, runtime, try .init(text, rows, 2, rows), null, null);
            defer work.deinit();
            for ([_]*const Tensor{ &batch_source, &separate_source }) |kv_source| {
                var counters = @import("../execution/runtime_observation.zig").Scope.init();
                defer counters.deinit();
                try metal.beginFrame(runtime);
                errdefer metal.cancelFrame(runtime) catch {};
                try layer.projectInputs(runtime, text, rows, .{ .query = &batch_source, .key = kv_source, .value = kv_source }, work.bind(layer.local).projected);
                try metal.submitFrame(runtime);
                try metal.waitFrame(runtime);
                const projection_dispatches: u64 = if (layer.local and kv_source == &batch_source) 1 else 3;
                try std.testing.expectEqual(projection_dispatches, counters.snapshot().metal_encoded_dispatches.?);
                const planes = work.bind(layer.local).projected;
                const actual_planes = [_]?*Tensor{ planes.query, planes.relative, planes.gate, planes.sink, planes.key, planes.value, planes.key_taps, planes.value_taps };
                for (actual_planes, expected[0..actual_planes.len]) |maybe_output, bits| {
                    const output = maybe_output orelse continue;
                    var actual: [2]u16 = undefined;
                    try output.downloadBytesInto(std.mem.sliceAsBytes(actual[0..rows]));
                    try std.testing.expectEqual(bits, actual[0]);
                    if (rows == 2) try std.testing.expectEqual(bits - 0x80, actual[1]);
                }
            }
        }
    }
}

test "Inkling Metal attention weights drive local and global visits across committed pages" {
    try built_architectures.skipUnless(.inkling2);
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const kv = @import("../runtime/kv/hybrid_paged.zig");
    const State = @import("inkling2_state_metal.zig").State;
    var provider = try @import("../backends/metal_native_provider.zig").MetalNativeProvider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime orelse return error.SkipZigTest;
    const Fixture = struct {
        const zeros: [512]u16 = @splat(0);
        const ones: [128]u16 = @splat(0x3f80);
        const dynamic = [4]u16{ 0x3f00, 0, 0, 0 };

        fn layerTensor(_: @This(), _: usize, name: []const u8) ![]const u8 {
            if (std.mem.eql(u8, name, "attn.wv_dv.weight") or std.mem.eql(u8, name, "attn.wo_ud.weight"))
                return std.mem.asBytes(&ones);
            if (std.mem.endsWith(u8, name, "sconv.weight") or std.mem.endsWith(u8, name, "sconv.static_w"))
                return std.mem.asBytes(&zeros);
            if (std.mem.endsWith(u8, name, "sconv.weight_proj")) return std.mem.asBytes(&dynamic);
            if (std.mem.eql(u8, name, "attn.wq_du.weight") or std.mem.eql(u8, name, "attn.wk_dv.weight") or
                std.mem.eql(u8, name, "attn.gate_attn.weight") or std.mem.eql(u8, name, "attn.q_l2_clip.scale"))
                return std.mem.sliceAsBytes(zeros[0..128]);
            return std.mem.sliceAsBytes(zeros[0..1]);
        }
    };
    var text: checkpoint.TextConfig = undefined;
    text.hidden_size = 1;
    text.num_attention_heads = 1;
    text.num_key_value_heads = 1;
    text.head_dim = 128;
    text.d_rel = 1;
    text.rel_extent = 1;
    text.sconv_kernel_size = 4;
    text.sliding_window_size = 1;
    text.log_scaling_alpha = 1;
    text.log_scaling_n_floor = 1;
    text.qk_l2_clip_threshold = 1;
    text.rel_l2_clip_threshold = 1;
    text.rms_norm_eps = 0.000001;
    @memset(&text.local_layer_ids, 0);
    for ([_]usize{ 0, 1 }) |index| {
        var layer = try Layer.loadTensors(a, runtime, Fixture{}, text, index);
        defer layer.deinit();
        const group: kv.Group = if (layer.local) .sliding else .full;
        var state: State = undefined;
        try state.init(a, runtime, .{
            .layout = .{ .page_tokens = 1, .max_tokens = 2, .window_tokens = 1, .max_append_tokens = 1 },
            .full_slots = 1,
            .sliding_slots = 1,
            .kv_heads = 1,
            .head_dim = 128,
        }, 128);
        defer state.deinit();

        var source = try allocate(a, runtime, 1);
        defer source.deinit();
        var workspace = try RequestWorkspace.init(a, runtime, try .init(text, 1, 2, 1), null, null);
        defer workspace.deinit();
        var output = try allocate(a, runtime, 1);
        defer output.deinit();
        var residual_input = try upload(a, runtime, std.mem.asBytes(&Fixture.ones));
        defer residual_input.deinit();
        var residual_weight = try upload(a, runtime, std.mem.asBytes(&Fixture.zeros));
        defer residual_weight.deinit();
        var residual_output = try allocate(a, runtime, 128);
        defer residual_output.deinit();
        for ([_]u16{ 0x3f80, 0xbf80 }, 0..) |activation, position| {
            var append = try state.prepare(1);
            defer append.abort();
            const binding = try state.binding(&append, .{ .group = group, .slot = 0 });
            if (position == 0) {
                try std.testing.expectEqual(null, binding.attention_residual.committed);
                try std.testing.expectEqual(null, binding.expert_residual.committed);
            } else {
                try std.testing.expect(binding.attention_residual.committed.? != binding.attention_residual.next);
                try std.testing.expect(binding.expert_residual.committed.? != binding.expert_residual.next);
            }
            try source.uploadBytes(std.mem.asBytes(&activation));
            try metal.beginFrame(runtime);
            errdefer metal.cancelFrame(runtime) catch {};
            try layer.encode(runtime, text, &append, .{ .query = &source, .key = &source, .value = &source }, binding.page_ids, binding.planes, binding.history, workspace.bind(layer.local), &output);
            try state.convolveResidual(&append, 128, &residual_input, &residual_weight, binding.attention_residual, false, &residual_output);
            try state.convolveResidual(&append, 128, &residual_input, &residual_weight, binding.expert_residual, false, &residual_output);
            try metal.submitFrame(runtime);
            try state.publish(&append);
            var next_history: [384]u16 = undefined;
            try binding.expert_residual.next.downloadBytesInto(std.mem.asBytes(&next_history));
            for (next_history[0 .. (2 - position) * 128]) |element| try std.testing.expectEqual(@as(u16, 0), element);
            for (next_history[(2 - position) * 128 ..]) |element| try std.testing.expectEqual(@as(u16, 0x3f80), element);
            try std.testing.expectEqual(position + 1, state.sequence.committed_tokens);
            var result: u16 = undefined;
            try output.downloadBytesInto(std.mem.asBytes(&result));
            // Global retains +1 and -1 values, while the one-token window sees only -1.
            const expected: u16 = if (position == 0) 0x4200 else if (layer.local) 0xc200 else 0;
            try std.testing.expectEqual(expected, result);
        }
    }
}

test "Inkling Metal grouped decoder projections match separate released weights" {
    try built_architectures.skipUnless(.inkling2);
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    const dir = @import("antfly_platform").env.getenv("ANTFLY_INKLING2_METAL_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var source = try checkpoint.Checkpoint.open(a, dir);
    defer source.deinit();
    var provider = try @import("../backends/metal_native_provider.zig").MetalNativeProvider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime orelse return error.SkipZigTest;
    const text = source.config.value.text_config;

    const rows = 5;
    const columns: usize = text.hidden_size;
    const input_values = try a.alloc(u16, rows * columns);
    defer a.free(input_values);
    var input: [3]Tensor = undefined;
    var initialized: usize = 0;
    defer for (input[0..initialized]) |*tensor| tensor.deinit();
    for (&input, 0..) |*tensor, stream| {
        for (input_values, 0..) |*value, i| {
            const x = @as(f32, @floatFromInt((i * 19 + stream * 7) % 31)) / 16.0 - 1.0;
            value.* = @truncate(@as(u32, @bitCast(x)) >> 16);
        }
        tensor.* = try upload(a, runtime, std.mem.sliceAsBytes(input_values));
        initialized += 1;
    }

    // Q8 block projections (the serving default) and the BF16 bits.
    for ([_]bool{ true, false }) |q8_blocks| for ([_]bool{ true, false }) |local| {
        const index = for (0..checkpoint.layer_count) |i| {
            if ((try layout.isLocal(text, i)) == local) break i;
        } else return error.InvalidInkling2Layer;
        var layer = try Layer.load(a, runtime, &source, index, q8_blocks);
        defer layer.deinit();

        const plan = try RequestWorkspace.Plan.init(text, rows, rows, rows);
        var grouped = try RequestWorkspace.init(a, runtime, plan, null, null);
        defer grouped.deinit();
        var separate = try RequestWorkspace.init(a, runtime, plan, null, null);
        defer separate.deinit();
        const packed_outputs = grouped.bind(local).projected;
        var separate_outputs = separate.bind(local).projected;
        separate_outputs.packed_projection = null;
        separate_outputs.packed_kv = null;
        const inputs: Layer.Inputs = .{
            .query = &input[0],
            .key = if (local) &input[0] else &input[1],
            .value = if (local) &input[0] else &input[2],
        };
        try metal.beginFrame(runtime);
        errdefer metal.cancelFrame(runtime) catch {};
        try layer.projectInputs(runtime, text, rows, inputs, separate_outputs);
        try layer.projectInputs(runtime, text, rows, inputs, packed_outputs);
        try metal.submitFrame(runtime);
        try metal.waitFrame(runtime);

        const planes = [_][]const u8{ "query", "relative", "gate", "sink", "key", "value", "key_taps", "value_taps" };
        inline for (planes) |name| {
            const Pair = struct { expected: *Tensor, actual: *Tensor };
            const pair: ?Pair = if (comptime @TypeOf(@field(separate_outputs, name)) == ?*Tensor)
                if (@field(separate_outputs, name)) |expected| .{ .expected = expected, .actual = @field(packed_outputs, name).? } else null
            else
                .{ .expected = @field(separate_outputs, name), .actual = @field(packed_outputs, name) };
            if (pair) |view| {
                const expected = try a.alloc(u8, view.expected.deviceByteLen());
                defer a.free(expected);
                const actual = try a.alloc(u8, view.actual.deviceByteLen());
                defer a.free(actual);
                try view.expected.downloadBytesInto(expected);
                try view.actual.downloadBytesInto(actual);
                try std.testing.expectEqualSlices(u8, expected, actual);
            }
        }
        if (!local and !q8_blocks) {
            const key_taps = layer.get(.k_dynamic) orelse return error.MissingWeight;
            const raw = try source.layerTensor(index, layout.tensorName(.k_dynamic, false));
            const actual = try a.alloc(u8, raw.len);
            defer a.free(actual);
            try key_taps.downloadBytesInto(actual);
            try std.testing.expectEqualSlices(u8, raw, actual);
        }
    };
}

const built_architectures = @import("built.zig");
