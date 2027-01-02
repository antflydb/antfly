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

// A bounded host instruction tape. Prepared plans retain model-owned bindings
// and an admitted activation arena, never request tensors, allocators, or pins.
// Replay binds current inputs and frees temporary wrappers at last use.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const memory = @import("ml").graph.passes.memory;
const CT = ops.CT;
/// Two stride-two convolution stages produce one row per four input frames.
pub fn subsampledRows(frames: usize) usize {
    return frames / 4 + @intFromBool(frames % 4 != 0);
}

/// Exact compacted row boundaries shared by admission and the projector.
pub const GroupedRows = struct {
    pub const max_clips = 4;

    /// An existing compacted bank must be split into nonempty, exhaustive rows.
    pub fn validatePartition(spans: []const usize, rows: usize) error{InvalidAudioPartition}!void {
        if (spans.len > max_clips) return error.InvalidAudioPartition;
        @import("../ops/kernel_geometry.zig").validateRowPartition(spans, rows) catch return error.InvalidAudioPartition;
    }

    spans: [max_clips]usize = @splat(0),
    offsets: [max_clips]usize = @splat(0),
    total: usize = 0,

    pub fn resolve(frames: []const usize) !GroupedRows {
        if (frames.len > max_clips) return error.InvalidPreparedAudioRecipe;
        var result: GroupedRows = .{};
        for (frames, result.spans[0..frames.len], result.offsets[0..frames.len]) |count, *span, *offset| {
            offset.* = result.total;
            span.* = subsampledRows(count);
            result.total = try std.math.add(usize, result.total, span.*);
        }
        return result;
    }
};

pub fn attentionContextRows(chunk: usize, left: usize, right: usize) !usize {
    if (chunk == 0 or left == 0) return error.InvalidPreparedAudioRecipe;
    const left_and_chunk = std.math.add(usize, chunk - 1, left) catch return error.InvalidPreparedAudioRecipe;
    return std.math.add(usize, left_and_chunk, right) catch error.InvalidPreparedAudioRecipe;
}

/// CUDA attention can retain the unsegmented kernel or its left-context grouped variant.
pub fn supportsCudaAudioGraph(clips: usize, right_context: usize) bool {
    return clips >= 1 and clips <= GroupedRows.max_clips and right_context == 0;
}

/// Ordered inputs shared by audio projection and workspace admission.
pub const ExecutionInputs = struct {
    pub const hidden = 0;
    pub const valid = 1;
    pub const segment_start = 2;
    pub const segment_valid = 3;
    pub const scales = segment_valid + 1;
    pub const scale_count = 12;
    pub const relative = scales + scale_count;
    pub const count = relative + 1;

    /// CUDA borrows model constants and uses starts for depthwise convolution.
    pub const cuda_count = segment_valid;

    pub fn cudaCount(clips: usize) usize {
        return if (clips == 1) valid + 1 else cuda_count;
    }

    pub const Metadata = struct {
        shape: []const i64,
        elements: usize,

        pub fn f32Bytes(self: Metadata) !usize {
            var element_count: usize = 1;
            for (self.shape) |extent| {
                const width = std.math.cast(usize, extent) orelse return error.InvalidShape;
                element_count = try std.math.mul(usize, element_count, width);
            }
            if (element_count != self.elements) return error.InvalidShape;
            return std.math.mul(usize, element_count, @sizeOf(f32));
        }
    };

    pub fn describe(shapes: *[count][2]i64, rows: usize, width: usize, context_left: usize, heads: usize) ![count]Metadata {
        const row_dim = std.math.cast(i64, rows) orelse return error.InvalidPreparedAudioRecipe;
        const hidden_dim = std.math.cast(i64, width) orelse return error.InvalidPreparedAudioRecipe;
        const context_dim = std.math.cast(i64, context_left) orelse return error.InvalidPreparedAudioRecipe;
        if (heads == 0 or width % heads != 0) return error.InvalidPreparedAudioRecipe;
        const head_dim = width / heads;
        shapes[hidden] = .{ row_dim, hidden_dim };
        shapes[relative] = .{ context_dim, hidden_dim };
        var inputs: [count]Metadata = undefined;
        inputs[hidden] = .{ .shape = &shapes[hidden], .elements = try std.math.mul(usize, rows, width) };
        inputs[relative] = .{ .shape = &shapes[relative], .elements = try std.math.mul(usize, context_left, width) };
        for (valid..relative) |slot| {
            const elements = if (slot < scales) rows else head_dim;
            shapes[slot][0] = @intCast(elements);
            inputs[slot] = .{ .shape = shapes[slot][0..1], .elements = elements };
        }
        return inputs;
    }
};

pub const WorkspaceDeclaration = struct {
    const Workspace = @import("stream_workspace.zig");
    const Event = Workspace.Plan.Declaration;

    /// Events remain immutable throughout the synchronous Stage lifetime.
    events: []const Event,
    published_slot: u15,
    fingerprint: u64,

    pub fn init(events: []const Event, published_slot: u15) WorkspaceDeclaration {
        var hash = std.hash.Wyhash.init(0);
        hash.update("declared-audio-workspace-v1");
        std.hash.autoHash(&hash, published_slot);
        for (events) |event| {
            std.hash.autoHash(&hash, std.meta.activeTag(event));
            switch (event) {
                .allocate, .allocate_scratch => |bytes| std.hash.autoHash(&hash, bytes),
                .release => |slot| std.hash.autoHash(&hash, slot),
            }
        }
        return .{ .events = events, .published_slot = published_slot, .fingerprint = hash.final() };
    }

    pub fn cacheKey(self: WorkspaceDeclaration, seed: u64) u64 {
        return std.hash.Wyhash.hash(seed, std.mem.asBytes(&self.fingerprint));
    }
};

/// Copied operation geometry only. The actual Stage certifies the model and
/// rebuilds mutable backend policy/learned-layout requests after every yield.
pub const AudioRecipe = struct {
    workspace: ?WorkspaceDeclaration = null,
    source_bf16: bool = false,
    gradient_clipping_bits: u32 = 0,
    frames: [GroupedRows.max_clips]usize = @splat(0),
    count: u3,
    hidden: usize,
    output_hidden: usize,
    intermediate: usize,
    blocks: usize,
    heads: usize,
    mel_bins: usize,
    conv_kernel: usize,
    norm_eps_bits: u32,
    residual_bits: u32,
    chunk: usize,
    context_left: usize,
    context_right: usize = 0,
    logit_cap_bits: u32,
    invalid_logits_bits: u32,
    exclude_farthest: bool,
    frontend_device: bool,
    force_dft: bool,
    force_unfused: bool,
    host_ops_empty: bool,
    graph_allowed: bool,
    packed_layers: u16,
    depthwise_cached: bool = false,

    pub fn validate(self: AudioRecipe) !void {
        if (self.count == 0 or self.count > GroupedRows.max_clips or self.hidden == 0 or self.heads == 0 or self.hidden % self.heads != 0 or
            self.output_hidden == 0 or self.intermediate == 0 or self.blocks != 12 or self.mel_bins != 128 or
            self.conv_kernel == 0 or self.packed_layers >> 12 != 0)
            return error.InvalidPreparedAudioRecipe;
        const context = try attentionContextRows(self.chunk, self.context_left, self.context_right);
        for (self.frames[0..self.count]) |frames| if (frames == 0) return error.InvalidPreparedAudioRecipe;
        for (self.frames[self.count..]) |frames| if (frames != 0) return error.InvalidPreparedAudioRecipe;
        for ([_]usize{ self.hidden, self.output_hidden, self.intermediate, self.conv_kernel, context, try self.rows() }) |extent|
            if (std.math.cast(i64, extent) == null) return error.InvalidPreparedAudioRecipe;
    }
    pub fn rows(self: AudioRecipe) !usize {
        return self.rowsAndSegments(null);
    }

    pub fn groupedRows(self: AudioRecipe) !GroupedRows {
        if (self.count > self.frames.len) return error.InvalidPreparedAudioRecipe;
        return GroupedRows.resolve(self.frames[0..self.count]);
    }

    pub fn rowsAndSegments(self: AudioRecipe, segments: ?[]usize) !usize {
        if (segments) |output| if (output.len != self.count) return error.InvalidPreparedAudioRecipe;
        const grouping = try self.groupedRows();
        if (segments) |output| @memcpy(output, grouping.spans[0..self.count]);
        return grouping.total;
    }
    /// A singleton executes without segment metadata, even when admission
    /// computed its one span to size operation scratch.
    pub fn dispatchSegments(self: AudioRecipe, grouping: *const GroupedRows) []const usize {
        return if (self.count == 1) &.{} else grouping.spans[0..self.count];
    }

    pub fn key(self: AudioRecipe, segments: []const usize, start: usize, end: usize) u64 {
        var hash = std.hash.Wyhash.init(0x616e74666c796175);
        hash.update(std.mem.sliceAsBytes(segments));
        std.hash.autoHash(&hash, .{ start, end });
        std.hash.autoHash(&hash, .{ self.hidden, self.intermediate, self.heads, self.conv_kernel, self.norm_eps_bits, self.residual_bits, self.chunk, self.context_left, self.logit_cap_bits, self.invalid_logits_bits, self.exclude_farthest });
        if (self.context_right != 0) {
            hash.update("audio-right-context");
            std.hash.autoHash(&hash, self.context_right);
        }
        if (self.source_bf16) {
            hash.update("bf16-source-audio-v1");
            std.hash.autoHash(&hash, self.gradient_clipping_bits);
        }
        return hash.final();
    }
    pub fn allowsCudaAudioGraph(self: AudioRecipe) bool {
        return self.graph_allowed and self.host_ops_empty and supportsCudaAudioGraph(self.count, self.context_right);
    }

    /// Observed and declared plans both bind the full grouped encoder.
    pub fn matchesCudaDispatch(self: AudioRecipe, dispatch_key: u64, segments: []const usize, row_count: usize, start: usize, end: usize) !bool {
        if (!self.allowsCudaAudioGraph() or start != 0 or end != self.blocks) return false;
        const grouping = try self.groupedRows();
        const spans = self.dispatchSegments(&grouping);
        return grouping.total == row_count and
            std.mem.eql(usize, spans, segments) and self.key(spans, start, end) == dispatch_key;
    }

    pub fn frontendKey(buffer: []u8, kind: []const u8, fft: usize, frame: usize, mel: usize) ![]const u8 {
        return std.fmt.bufPrint(buffer, "audio_tower.prepared.frontend.f32.v1.{s}.{d}.{d}.{d}", .{ kind, fft, frame, mel });
    }
    pub fn depthwiseWeightName(buffer: []u8, layer: usize) ![]const u8 {
        if (layer >= 12) return error.InvalidPreparedAudioRecipe;
        return std.fmt.bufPrint(buffer, "a.blk.{d}.conv_dw.weight", .{layer});
    }
    pub fn depthwiseKey(buffer: []u8, name: []const u8, kernel: usize, hidden: usize) ![]const u8 {
        return std.fmt.bufPrint(buffer, "audio_tower.prepared.depthwise.v1.{s}.{d}.{d}", .{ name, kernel, hidden });
    }
    pub const DepthwiseSource = struct {
        elements: usize,
        layout: enum { kernel_first, hidden_first },
    };

    /// Actual accepted source layouts, shared before cold quota and before
    /// the original CPU transpose/upload. No numerical work or allocation.
    pub fn depthwiseSource(shape: []const i64, kernel: usize, hidden: usize, allow_hidden_3d: bool) !DepthwiseSource {
        if (shape.len < 2 or kernel == 0 or hidden == 0) return error.InvalidTensorShape;
        const elements = try std.math.mul(usize, kernel, hidden);
        var count: usize = 1;
        for (shape) |extent| {
            if (extent <= 0) return error.InvalidTensorShape;
            count = try std.math.mul(usize, count, std.math.cast(usize, extent) orelse return error.InvalidTensorShape);
        }
        if (count != elements) return error.InvalidTensorShape;
        const k = std.math.cast(i64, kernel) orelse return error.InvalidTensorShape;
        const h = std.math.cast(i64, hidden) orelse return error.InvalidTensorShape;
        if (allow_hidden_3d and shape.len == 3 and shape[0] == h and shape[1] == 1 and shape[2] == k) return .{ .elements = elements, .layout = .hidden_first };
        if (shape[0] == k and shape[1] == h) return .{ .elements = elements, .layout = .kernel_first };
        if (shape[0] == h and shape[1] == k) return .{ .elements = elements, .layout = .hidden_first };
        return error.InvalidTensorShape;
    }
    pub const Constant = enum { relative, ones, query_scale, relative_key, depthwise };
    pub fn towerKey(self: AudioRecipe, buffer: []u8, kind: AudioRecipe.Constant, layer: usize) ![]const u8 {
        // Depthwise filters are the same transposed F32 constants in both
        // arithmetic modes. Their admission key must match the weight loader.
        if (self.source_bf16 and kind != .depthwise) {
            var historical = self;
            historical.source_bf16 = false;
            var scratch: [192]u8 = undefined;
            const historical_key = try historical.towerKey(&scratch, kind, layer);
            return std.fmt.bufPrint(buffer, "{s}.bf16-source-v1", .{historical_key});
        }
        return switch (kind) {
            .relative => std.fmt.bufPrint(buffer, "audio_tower.prepared.relative.v1.{d}.{d}", .{ self.context_left, self.hidden }),
            .ones => std.fmt.bufPrint(buffer, "audio_tower.prepared.ones.v1.{d}", .{self.output_hidden}),
            .query_scale => std.fmt.bufPrint(buffer, "audio_tower.prepared.query_scale.v1.{d}.{d}", .{ layer, self.hidden / self.heads }),
            .relative_key => std.fmt.bufPrint(buffer, "audio_tower.prepared.relative_key.v1.{d}.{d}.{d}", .{ layer, self.context_left, self.hidden }),
            .depthwise => blk: {
                var name: [128]u8 = undefined;
                break :blk depthwiseKey(buffer, try depthwiseWeightName(&name, layer), self.conv_kernel, self.hidden);
            },
        };
    }
    pub fn qkvWeightName(buffer: []u8, layer: usize, component: usize) ![]const u8 {
        const names = [_][]const u8{ "q_proj", "k_proj", "v_proj" };
        if (layer >= 12 or component >= names.len) return error.InvalidPreparedAudioRecipe;
        return std.fmt.bufPrint(buffer, "audio_tower.layers.{d}.self_attn.{s}.linear.weight", .{ layer, names[component] });
    }
};
