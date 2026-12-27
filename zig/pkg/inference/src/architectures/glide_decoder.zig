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

//! Shared GLiDE and Decider decoder. The full-attention layers attend
//! bidirectionally over the row's real tokens; the Gated-DeltaNet layers keep
//! their causal recurrence. Pad positions are zeroed before every linear layer
//! in the reference, so each row equals its unpadded forward.
//!
//! Rows are packed without padding into one [N, hidden] activation: every
//! dense projection and FFN runs once over all N real tokens, attention is
//! segment-restricted to each row's own keys, and each DeltaNet recurrence
//! runs over its row's contiguous token range from a zero history. Metal uses
//! one packed-core dispatch; CUDA launches each independent row. The
//! final layer computes queries, attention and FFN only for the readout rows.
//! Activations stay F32 end to end. CUDA stores projection weights and tensor
//! core operands in F16 with F32 accumulation; Metal preserves BF16 weights.
//!
//! Debug knobs: ANTFLY_GLIDE_DECODER_PROFILE (timings),
//! ANTFLY_GLIDE_DECODER_DUMP=<file> (per-layer readout rows, raw f32),
//! ANTFLY_GLIDE_DECODER_ATTENTION=gemm|auto|flash,
//! ANTFLY_GLIDE_DECODER_FRAME_LAYERS=<n>, ANTFLY_GLIDE_DECODER_SERIAL_CORE,
//! ANTFLY_GLIDE_DECODER_NO_PRUNE.

const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const gpt_mod = @import("../models/gpt.zig");
const gpt_arch = @import("gpt.zig");
const metal_compute_mod = @import("../ops/metal_compute.zig");
const CudaLinearState = if (build_options.enable_cuda) @import("../ops/cuda/gated_delta.zig").State else struct {
    fn deinit(_: *@This()) void {}
};

const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const Config = gpt_mod.Config;
const glide = @import("../models/glide.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
const projector = @import("qwen3vl_projector.zig");
const image_plan = @import("qwen3vl_plan.zig");

pub const image_limits = projector.Limits{ .resize_policy = .glide, .max_merged_tokens = 1024 };
pub const image_names = [_][]const u8{ "image_patches.0", "image_patches.1", "image_patches.2", "image_patches.3", "image_patches.4", "image_patches.5", "image_patches.6", "image_patches.7" };

pub fn imageGeometry(config: Config, dtype: @import("../backends/tensor.zig").DType, shape: []const i64) !projector.Geometry {
    if (dtype != .f32 or shape.len != 3 or shape[2] != 3 * @as(i64, config.vision_patch_size) * config.vision_patch_size)
        return error.InvalidInputShape;
    return projector.patchTensorGeometryWithLimit(config, shape[0..2], image_limits.max_merged_tokens);
}

/// Final-norm hidden states in row-major marker order, [readout_index.len, hidden].
pub fn readoutHidden(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
    readout_index: []const i64,
) ![]f32 {
    return featureRows(cb, allocator, config, input_ids, attention_mask, batch, seq_len, readout_index, false, false);
}

pub fn featureRows(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
    readout_index: []const i64,
    last_ffn_input: bool,
    midloop: bool,
) ![]f32 {
    return textForward(cb, allocator, config, input_ids, attention_mask, batch, seq_len, readout_index, last_ffn_input, midloop, false);
}

/// For joint decisions keep all marker states resident through the final
/// projection. The forward is written against backend ops only, so it runs
/// under a plan (`PlanCompute`) on every backend with the ops; the caller
/// passes the plan's backend. `ANTFLY_GLIDE_DECODER_HAND_BUILT=1` runs the
/// earlier CUDA forward, with its direct backend calls, on a direct CUDA
/// backend (measurement only).
/// `readout` is the head's `[max_options, hidden]` projection, uploaded
/// where the backend holds no resident copy.
pub fn jointLogits(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input_ids: []const i64, mask: []const i64, batch: usize, seq_len: usize, markers: []const i64, readout: []const f32) ![]f32 {
    const hand_built = handBuilt();
    if (hand_built and !cb.isDirect(.cuda)) return error.UnsupportedGlideBackend;
    if (!config.isQwen35() or !config.qwen35_has_linear_attention) return error.UnsupportedGlideBackbone;
    if (batch == 0 or seq_len == 0 or input_ids.len != batch * seq_len or mask.len != batch * seq_len or
        readout.len != glide.max_options * @as(usize, config.hidden_size)) return error.InvalidInputShape;
    var plan = try Plan.init(allocator, input_ids, mask, batch, seq_len, markers);
    defer plan.deinit(allocator);
    var forward = Forward{ .cb = cb, .allocator = allocator, .config = config, .plan = &plan, .project = true, .readout = readout, .hand_built = hand_built };
    return forward.run();
}

/// The earlier forward with direct CUDA and Metal calls; see `jointLogits`.
pub fn handBuilt() bool {
    return platform.env.getenvBool("ANTFLY_GLIDE_DECODER_HAND_BUILT");
}

fn textForward(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input_ids: []const i64, attention_mask: []const i64, batch: usize, seq_len: usize, readout_index: []const i64, last_ffn_input: bool, midloop: bool, project: bool) ![]f32 {
    return textForwardWith(cb, allocator, config, input_ids, attention_mask, batch, seq_len, readout_index, last_ffn_input, midloop, project, true);
}

fn textForwardWith(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input_ids: []const i64, attention_mask: []const i64, batch: usize, seq_len: usize, readout_index: []const i64, last_ffn_input: bool, midloop: bool, project: bool, hand_built: bool) ![]f32 {
    if (!config.isQwen35() or !config.qwen35_has_linear_attention) return error.UnsupportedGlideBackbone;
    if (batch == 0 or seq_len == 0 or (midloop and readout_index.len != batch) or
        input_ids.len != batch * seq_len or attention_mask.len != batch * seq_len) return error.InvalidInputShape;

    var plan = try Plan.init(allocator, input_ids, attention_mask, batch, seq_len, readout_index);
    defer plan.deinit(allocator);

    var forward = Forward{ .cb = cb, .allocator = allocator, .config = config, .plan = &plan, .last_ffn_input = last_ffn_input, .midloop = midloop, .project = project, .hand_built = hand_built };
    return forward.run();
}

/// All questions about the same state share one vision-tower result per image.
pub fn imageFeatureRows(cb: *const ComputeBackend, a: std.mem.Allocator, config: Config, ids: []const i64, mask: []const i64, readout_index: []const i64, images: []const Tensor, last_ffn_input: bool, midloop: bool) ![]f32 {
    if (cb.kind() != .cuda or !config.hasQwen35VisionArchitectureContract()) return error.UnsupportedGlideImages;
    const batch = readout_index.len;
    if (images.len == 0 or images.len > image_names.len or ids.len == 0 or mask.len != ids.len or batch == 0 or ids.len % batch != 0)
        return error.InvalidInputShape;
    var plan = try Plan.init(a, ids, mask, batch, ids.len / batch, readout_index);
    defer plan.deinit(a);
    var grids: [image_names.len]image_plan.VisionGrid = undefined;
    var geometries: [image_names.len]projector.Geometry = undefined;
    for (images, 0..) |image, i| {
        if (!std.mem.eql(u8, image.name, image_names[i])) return error.UnexpectedGlideInput;
        const geometry = try imageGeometry(config, image.dtype, image.shape);
        if (!image.isAlignedFor(f32) or image.data.len != geometry.patchCount() * @as(usize, @intCast(image.shape[2])) * @sizeOf(f32)) return error.InvalidInputShape;
        grids[i] = .{ .temporal = 1, .height = @intCast(geometry.grid_y), .width = @intCast(geometry.grid_x) };
        geometries[i] = geometry;
    }
    const modalities = try a.alloc(u8, plan.tokens);
    defer a.free(modalities);
    for (modalities, plan.ids) |*dest, id| dest.* = if (id == config.image_token_index) image_plan.image_modality else image_plan.text_modality;
    const span_starts = try a.alloc(usize, images.len * batch);
    defer a.free(span_starts);
    for (plan.starts, plan.lengths, 0..) |start, len, row| {
        var positions = try image_plan.buildRequestPlan(a, modalities[start..][0..len], grids[0..images.len], config.vision_spatial_merge_size, .{
            .max_input_tokens = len,
            .max_images = images.len,
            .max_visual_tokens = len,
        });
        defer positions.deinit();
        for (0..3) |axis| {
            const coords = positions.axis(axis);
            @memcpy(plan.mrope_positions[axis * plan.tokens + start ..][0..len], coords);
            plan.readout_mrope[axis * batch + row] = coords[@intCast(readout_index[row])];
        }
        for (positions.visual_spans, 0..) |span, i| span_starts[i * batch + row] = start + span.token_offset;
    }

    const weight = try gpt_arch.getEmbeddingWeight(cb, config);
    defer cb.free(weight);
    const hidden = try cb.embeddingLookup(weight, plan.ids, plan.tokens, config.hidden_size);
    // Forward.run consumes its initial hidden state.
    var owns_hidden = true;
    defer if (owns_hidden) cb.free(hidden);
    for (images, geometries[0..images.len], 0..) |image, geometry, i| {
        try cb.checkExecutionControl();
        const patches = try cb.fromFloat32Shape(image.asFloat32(), &.{ @intCast(geometry.patchCount()), @intCast(image.shape[2]) });
        defer cb.free(patches);
        const projected = try projector.encodeNamedPatchTensorResident(cb, a, config, patches, geometry);
        defer cb.free(projected);
        for (span_starts[i * batch ..][0..batch]) |offset| {
            if (!try cb.copyRows2D(a, hidden, offset, projected, 0, geometry.tokenCount(), config.hidden_size)) return error.UnsupportedResidentQwenVision;
        }
    }
    var forward = Forward{ .cb = cb, .allocator = a, .config = config, .plan = &plan, .initial_hidden = hidden, .last_ffn_input = last_ffn_input, .midloop = midloop };
    owns_hidden = false;
    return forward.run();
}

/// Packed-row layout: real tokens of every row concatenated in row order.
const Plan = struct {
    batch: usize,
    tokens: usize,
    lengths: []usize,
    starts: []usize,
    ids: []i64,
    /// Axis-major [3, tokens] text M-RoPE positions (identical axes).
    mrope_positions: []u32,
    /// Segment-attention visibility: each query sees its own row's keys.
    ranges: []u32,
    positions: []i32,
    readout_rows: []u32,
    /// Readout-row query set for the pruned final layer.
    readout_mrope: []u32,
    readout_ranges: []u32,
    readout_positions: []i32,
    /// Packed DeltaNet metadata: each token's row position, then every row's
    /// (start, length).
    core_meta: []u32,

    /// Every row's (start, length) in the packed tokens.
    fn segments(self: *const Plan) []const u32 {
        return self.core_meta[self.tokens..];
    }

    fn all(self: *const Plan) Queries {
        return .{ .count = self.tokens, .mrope_positions = self.mrope_positions, .ranges = self.ranges, .positions = self.positions };
    }

    fn readout(self: *const Plan) Queries {
        return .{ .count = self.readout_rows.len, .mrope_positions = self.readout_mrope, .ranges = self.readout_ranges, .positions = self.readout_positions };
    }

    fn init(allocator: std.mem.Allocator, input_ids: []const i64, mask: []const i64, batch: usize, seq_len: usize, readout_index: []const i64) !Plan {
        const count = readout_index.len;
        if (batch == 0 or count == 0 or count % batch != 0 or count / batch > seq_len) return error.InvalidInputShape;
        const per_row = count / batch;
        const lengths = try allocator.alloc(usize, batch);
        errdefer allocator.free(lengths);
        const starts = try allocator.alloc(usize, batch);
        errdefer allocator.free(starts);
        var tokens: usize = 0;
        for (0..batch) |row| {
            var len: usize = 0;
            for (mask[row * seq_len ..][0..seq_len]) |m| {
                if (m != 0) len += 1;
            }
            // Right padding: the row's real tokens are its prefix.
            for (mask[row * seq_len ..][0..len]) |m| if (m == 0) return error.InvalidAttentionMask;
            if (len == 0) return error.InvalidAttentionMask;
            var previous: i64 = -1;
            for (readout_index[row * per_row ..][0..per_row]) |index| {
                if (index <= previous or index >= len) return error.InvalidGlideReadoutIndex;
                previous = index;
            }
            lengths[row] = len;
            starts[row] = tokens;
            tokens += len;
        }
        if (tokens > std.math.maxInt(u32) / 8) return error.InvalidInputShape;
        const ids = try allocator.alloc(i64, tokens);
        errdefer allocator.free(ids);
        const mrope = try allocator.alloc(u32, tokens * 3);
        errdefer allocator.free(mrope);
        const ranges = try allocator.alloc(u32, tokens * 6);
        errdefer allocator.free(ranges);
        const positions = try allocator.alloc(i32, tokens);
        errdefer allocator.free(positions);
        const readout_rows = try allocator.alloc(u32, count);
        errdefer allocator.free(readout_rows);
        const readout_mrope = try allocator.alloc(u32, count * 3);
        errdefer allocator.free(readout_mrope);
        const readout_ranges = try allocator.alloc(u32, count * 6);
        errdefer allocator.free(readout_ranges);
        const readout_positions = try allocator.alloc(i32, count);
        errdefer allocator.free(readout_positions);
        const core_meta = try allocator.alloc(u32, tokens + batch * 2);
        errdefer allocator.free(core_meta);
        for (0..batch) |row| {
            const start = starts[row];
            const len = lengths[row];
            @memcpy(ids[start..][0..len], input_ids[row * seq_len ..][0..len]);
            for (0..len) |t| {
                const at = start + t;
                for (0..3) |axis| mrope[axis * tokens + at] = @intCast(t);
                ranges[at * 6 ..][0..6].* = .{ @intCast(start), @intCast(start + len), 0, 0, 0, 0 };
                positions[at] = @intCast(t);
                core_meta[at] = @intCast(t);
            }
            core_meta[tokens + row * 2] = @intCast(start);
            core_meta[tokens + row * 2 + 1] = @intCast(len);
            for (row * per_row..(row + 1) * per_row) |r| {
                const index: usize = @intCast(readout_index[r]);
                readout_rows[r] = @intCast(start + index);
                for (0..3) |axis| readout_mrope[axis * count + r] = @intCast(index);
                readout_ranges[r * 6 ..][0..6].* = .{ @intCast(start), @intCast(start + len), 0, 0, 0, 0 };
                readout_positions[r] = @intCast(index);
            }
        }
        return .{
            .batch = batch,
            .tokens = tokens,
            .lengths = lengths,
            .starts = starts,
            .ids = ids,
            .mrope_positions = mrope,
            .ranges = ranges,
            .positions = positions,
            .readout_rows = readout_rows,
            .readout_mrope = readout_mrope,
            .readout_ranges = readout_ranges,
            .readout_positions = readout_positions,
            .core_meta = core_meta,
        };
    }

    fn deinit(self: *Plan, allocator: std.mem.Allocator) void {
        allocator.free(self.lengths);
        allocator.free(self.starts);
        allocator.free(self.ids);
        allocator.free(self.mrope_positions);
        allocator.free(self.ranges);
        allocator.free(self.positions);
        allocator.free(self.readout_rows);
        allocator.free(self.readout_mrope);
        allocator.free(self.readout_ranges);
        allocator.free(self.readout_positions);
        allocator.free(self.core_meta);
    }
};

/// Attention query rows: every packed token, or only the readout rows.
/// Keys always span every packed token of the query's own row.
const Queries = struct {
    count: usize,
    /// Axis-major [3, count] M-RoPE positions.
    mrope_positions: []const u32,
    /// [count * 6] segment ranges into the packed keys.
    ranges: []const u32,
    positions: []const i32,
};

const Profile = struct {
    enabled: bool,
    linear_ns: u64 = 0,
    full_ns: u64 = 0,
    embed_ns: u64 = 0,
    tail_ns: u64 = 0,
    wait_ns: u64 = 0,
    started: u64 = 0,

    fn now() u64 {
        if (comptime @import("builtin").os.tag == .freestanding) return 0;
        var ts: std.posix.timespec = undefined;
        switch (std.posix.errno(std.posix.system.clock_gettime(std.posix.CLOCK.MONOTONIC, &ts))) {
            .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
            else => return 0,
        }
    }
};

/// Dense GEMM-softmax-GEMM attention is several times faster than the flash
/// kernel on long bidirectional rows (5k tokens: 290 vs 650 ms per layer on
/// an M4), and matches it on short rows. Overridable for qualification.
fn attentionStrategy() @FieldType(ops.SegmentAttentionGrouped, "metal_strategy") {
    const raw = platform.env.getenv("ANTFLY_GLIDE_DECODER_ATTENTION") orelse return .gemm;
    if (std.mem.eql(u8, raw, "auto")) return .automatic;
    if (std.mem.eql(u8, raw, "flash")) return .flash;
    return .gemm;
}

/// Mirrors the Metal grouped-attention planner: one query tile of scores
/// over the widest row, packed K/V copies, and the query/output tiles.
pub const gemm_attention_workspace_cap: usize = 256 * 1024 * 1024;

/// Packed token count above which a controlled forward submits its Metal frame
/// every `long_forward_layers_per_frame` layers (an 8k-token 0.8B forward
/// takes several seconds on an M4).
const long_forward_frame_tokens: usize = 8192;
const long_forward_layers_per_frame: usize = 4;

pub fn gemmAttentionWorkspace(tile: usize, span: usize, keys: usize, heads: usize, kv_heads: usize, head_dim: usize) usize {
    return (tile * span * heads + keys * kv_heads * head_dim * 2 + tile * heads * head_dim * 2) * @sizeOf(f32);
}

/// Past its workspace, Metal's grouped GEMM planner attends one KV head at a
/// time. CUDA plans its own workspace, and its flash graph needs the whole
/// grouped call: a split call has one KV head and never qualifies.
pub fn attendsPerKvHead(kind: @import("../graph/backend_contracts.zig").BackendKind, strategy: @FieldType(ops.SegmentAttentionGrouped, "metal_strategy"), tile: usize, span: usize, keys: usize, heads: usize, kv_heads: usize, head_dim: usize) bool {
    return kind == .metal and strategy == .gemm and kv_heads > 1 and
        gemmAttentionWorkspace(tile, span, keys, heads, kv_heads, head_dim) > gemm_attention_workspace_cap and
        gemmAttentionWorkspace(tile, span, keys, heads / kv_heads, 1, head_dim) <= gemm_attention_workspace_cap;
}

test "only Metal attends a long Decider segment one KV head at a time" {
    // Decider's full-attention layers: 16 query heads over 4 KV heads of 256.
    // At 16,384 tokens the grouped call outgrows the 256 MiB GEMM workspace.
    try std.testing.expect(!attendsPerKvHead(.metal, .gemm, 128, 8192, 8192, 16, 4, 256));
    try std.testing.expect(attendsPerKvHead(.metal, .gemm, 128, 16384, 16384, 16, 4, 256));
    // CUDA split this call too, so its cuDNN flash graph never ran past 8,192 keys.
    try std.testing.expect(!attendsPerKvHead(.cuda, .gemm, 128, 16384, 16384, 16, 4, 256));
    try std.testing.expect(!attendsPerKvHead(.metal, .flash, 128, 16384, 16384, 16, 4, 256));
}

const LayerStep = struct { layer: usize, save_input: bool = false, interpolate: bool = false };

/// Logical visits to the physical layers. Each Euler pass captures its own
/// input and blends it with the result of the entire inclusive block.
pub fn layerStep(visit: usize, midloop: bool) LayerStep {
    var layer = visit;
    if (midloop) for (glide.midloop_blocks) |block| {
        const start, const end = block;
        const len = end - start + 1;
        if (layer < start) break;
        if (layer < start + 2 * len) {
            layer = start + (layer - start) % len;
            return .{ .layer = layer, .save_input = layer == start, .interpolate = layer == end };
        }
        layer -= len;
    };
    return .{ .layer = layer };
}

test "GLiDE CUDA 27B repeats complete middle blocks and interpolates twice per block" {
    const expected = [_][2]usize{ .{ 0, 23 }, .{ 24, 35 }, .{ 24, 35 }, .{ 36, 47 }, .{ 36, 47 }, .{ 48, 63 } };
    var visit: usize = 0;
    for (expected, 0..) |range, i| for (range[0]..range[1] + 1) |layer| {
        const step = layerStep(visit, true);
        const in_block = i > 0 and i + 1 < expected.len;
        try std.testing.expectEqual(layer, step.layer);
        try std.testing.expectEqual(in_block and layer == range[0], step.save_input);
        try std.testing.expectEqual(in_block and layer == range[1], step.interpolate);
        visit += 1;
    };
    try std.testing.expectEqual(@as(usize, 88), visit);
}

const Forward = struct {
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    plan: *const Plan,
    last_ffn_input: bool = false,
    midloop: bool = false,
    project: bool = false,
    initial_hidden: ?CT = null,
    /// Host copy of the joint readout projection.
    readout: []const f32 = &.{},
    /// The earlier forward: direct CUDA and Metal calls that only a direct
    /// backend serves. Off, every call is a backend op.
    hand_built: bool = true,
    name_buf: [256]u8 = undefined,

    fn weight(self: *Forward, layer: usize, comptime suffix: []const u8) !CT {
        const name = std.fmt.bufPrint(&self.name_buf, "model.layers.{d}." ++ suffix, .{layer}) catch return error.NameTooLong;
        return gpt_arch.getModelWeight(self.cb, self.config, name);
    }

    /// Qwen3.5 decoder RMSNorm scales by (1 + weight).
    fn normPlusOne(self: *Forward, input: CT, base: CT, dim: usize) !CT {
        const adjusted = try gpt_arch.maybeAdjustNormWeight(self.cb, self.allocator, self.config, base, dim);
        defer if (adjusted != base) self.cb.free(adjusted);
        return self.cb.rmsNorm(input, adjusted, dim, self.config.norm_eps);
    }

    fn layerNorm(self: *Forward, input: CT, layer: usize, comptime suffix: []const u8) !CT {
        const w = try self.weight(layer, suffix);
        defer self.cb.free(w);
        return self.normPlusOne(input, w, self.config.hidden_size);
    }

    /// The tuned F32 projection kernels qualify at most this many rows;
    /// longer packed inputs run as row chunks written into one output.
    const max_projection_rows = 16384;

    fn linear(self: *Forward, input: CT, rows: usize, layer: usize, comptime suffix: []const u8, in_dim: usize, out_dim: usize) !CT {
        const w = try self.weight(layer, suffix);
        defer self.cb.free(w);
        return self.linearWith(input, rows, w, in_dim, out_dim);
    }

    fn linearWith(self: *Forward, input: CT, rows: usize, w: CT, in_dim: usize, out_dim: usize) !CT {
        const cb = self.cb;
        if (rows <= max_projection_rows) return cb.linearNoBias(input, w, rows, in_dim, out_dim);
        const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(out_dim) })) orelse
            return cb.linearNoBias(input, w, rows, in_dim, out_dim);
        errdefer cb.free(output);
        var start: usize = 0;
        while (start < rows) : (start += max_projection_rows) {
            const len = @min(max_projection_rows, rows - start);
            const in_view = try cb.sliceRows2D(self.allocator, input, start, len, in_dim);
            defer cb.free(in_view);
            const out_view = try cb.sliceRows2D(self.allocator, output, start, len, out_dim);
            defer cb.free(out_view);
            try cb.linearNoBiasInto(self.allocator, in_view, w, out_view, len, in_dim, out_dim);
        }
        return output;
    }

    fn gatherReadout(self: *Forward, input: CT, width: usize) !CT {
        const cb = self.cb;
        const rows = self.plan.readout_rows.len;
        if (try cb.takeRows(input, self.plan.readout_rows, rows, width)) |gathered| return gathered;
        const ids = try self.allocator.alloc(i64, rows);
        defer self.allocator.free(ids);
        for (ids, self.plan.readout_rows) |*id, row| id.* = row;
        return cb.embeddingLookup(input, ids, rows, width);
    }

    fn run(self: *Forward) ![]f32 {
        const cb = self.cb;
        const n = self.plan.tokens;
        const hidden_size: usize = self.config.hidden_size;
        var profile = Profile{ .enabled = platform.env.getenvBool("ANTFLY_GLIDE_DECODER_PROFILE") };
        const run_started = Profile.now();

        var hidden = self.initial_hidden orelse blk: {
            const embed_w = try gpt_arch.getEmbeddingWeight(cb, self.config);
            defer cb.free(embed_w);
            break :blk try cb.embeddingLookup(embed_w, self.plan.ids, n, hidden_size);
        };
        defer cb.free(hidden);
        if (profile.enabled) profile.embed_ns = Profile.now() - run_started;

        var linear_states: [64]metal_compute_mod.MetalRecurrentState = @splat(.{});
        defer for (&linear_states) |*state| state.deinit();
        var cuda_states: [64]CudaLinearState = @splat(.{});
        defer for (&cuda_states) |*state| state.deinit();
        if (self.config.num_hidden_layers > linear_states.len) return error.UnsupportedGlideBackbone;

        // One command-buffer frame for the whole stack: per-layer submit/wait
        // lets the GPU drop clocks between layers (2-4x slower, erratic).
        // Long packed batches (seconds per forward) under an execution control
        // submit every few layers instead, so cancellation and deadlines are
        // observed mid-forward; the extra submits are noise at that size.
        const default_layers_per_frame: usize = if (cb.execution_control != null and n >= long_forward_frame_tokens)
            long_forward_layers_per_frame
        else
            self.config.num_hidden_layers;
        const layers_per_frame = platform.env.getenvUsize("ANTFLY_GLIDE_DECODER_FRAME_LAYERS") orelse default_layers_per_frame;
        const Submission = @import("../execution/submission.zig").Scope;
        var frame: Submission = .{ .backend = cb };
        defer frame.deinit();
        // Debug: append the first row's readout hidden state after every layer
        // (raw f32) for layer-by-layer comparison against the reference.
        const dump_file: ?*std.c.FILE = if (comptime !@import("builtin").link_libc) null else if (platform.env.getenvZ("ANTFLY_GLIDE_DECODER_DUMP")) |path| std.c.fopen(path, "ab") else null;
        defer if (dump_file) |file| {
            _ = std.c.fclose(file);
        };
        var hidden_rows = n;
        if (dump_file) |file| try self.dumpRow(file, hidden, hidden_rows);

        if (self.midloop and self.config.num_hidden_layers != 64) return error.UnsupportedGlideLoopedCheckpoint;
        const visits: usize = self.config.num_hidden_layers + @as(usize, if (self.midloop) 24 else 0);
        var block_input: ?CT = null;
        defer if (block_input) |saved| cb.free(saved);
        for (0..visits) |visit| {
            const step = layerStep(visit, self.midloop);
            const layer = step.layer;
            try cb.checkExecutionControl();
            const layer_started = if (profile.enabled) Profile.now() else 0;
            if (cb.kind() == .metal and !frame.owns and layers_per_frame != 0) {
                frame = try Submission.begin(cb);
                if (frame.owns) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
            }
            const last = layer + 1 == self.config.num_hidden_layers;
            // The readout needs only the final layer's readout rows: its
            // keys/values (or recurrence) still span every token.
            const prune = last and !platform.env.getenvBool("ANTFLY_GLIDE_DECODER_NO_PRUNE");
            const next = try self.decoderLayer(hidden, layer, &linear_states[layer], &cuda_states[layer], prune);
            if (step.save_input) block_input = hidden else cb.free(hidden);
            hidden = next;
            if (step.interpolate) {
                const saved = block_input.?;
                const difference = try cb.primSubtract(hidden, saved);
                defer cb.free(difference);
                const blended = (try cb.addWeightedScalars(saved, difference, 1, 0.5)) orelse blk: {
                    const half = (try cb.multiplyScalar(difference, 0.5)) orelse return error.UnsupportedOperation;
                    defer cb.free(half);
                    break :blk try cb.add(saved, half);
                };
                cb.free(hidden);
                cb.free(saved);
                hidden = blended;
                block_input = null;
            }
            hidden_rows = if (prune) self.plan.readout_rows.len else n;
            if (frame.owns and (last or (layer + 1) % layers_per_frame == 0)) {
                const wait_started = if (profile.enabled) Profile.now() else 0;
                try frame.finish();
                if (profile.enabled) profile.wait_ns += Profile.now() - wait_started;
                if (!last) try cb.checkExecutionControl();
            }
            if (dump_file) |file| try self.dumpRow(file, hidden, hidden_rows);
            if (profile.enabled) {
                if (!frame.owns) {
                    const elapsed = Profile.now() - layer_started;
                    if (self.config.layerUsesQwen35LinearAttention(layer)) profile.linear_ns += elapsed else profile.full_ns += elapsed;
                }
            }
        }

        const tail_started = Profile.now();
        const rows = self.plan.readout_rows.len;
        const gathered = if (hidden_rows == rows and rows != n) hidden else try self.gatherReadout(hidden, hidden_size);
        defer if (gathered != hidden) cb.free(gathered);
        if (self.last_ffn_input) return cb.toFloat32(gathered, self.allocator);
        const final = blk: {
            const w = try gpt_arch.getModelWeight(cb, self.config, "model.norm.weight");
            defer cb.free(w);
            break :blk try self.normPlusOne(gathered, w, hidden_size);
        };
        defer cb.free(final);
        if (self.project) {
            // CUDA loads the projection as a resident weight; other
            // backends take the head's host copy.
            const weight_ct = cb.getWeight(glide.readout_weight) catch |err| blk: {
                if (err == error.OutOfMemory or self.readout.len == 0) return err;
                break :blk try cb.fromFloat32Shape(self.readout, &.{ glide.max_options, @intCast(hidden_size) });
            };
            defer cb.free(weight_ct);
            const logits = try cb.linearNoBias(final, weight_ct, rows, hidden_size, glide.max_options);
            defer cb.free(logits);
            return cb.toFloat32(logits, self.allocator);
        }
        const out = try cb.toFloat32(final, self.allocator);
        if (dump_file) |file| {
            const bytes = std.mem.sliceAsBytes(out[0..hidden_size]);
            _ = std.c.fwrite(bytes.ptr, 1, bytes.len, file);
        }
        if (profile.enabled) {
            profile.tail_ns = Profile.now() - tail_started;
            std.debug.print("glide_decoder_profile: rows={d} tokens={d} embed_ms={d:.2} linear_ms={d:.2} full_ms={d:.2} wait_ms={d:.2} tail_ms={d:.2} total_ms={d:.2}\n", .{
                rows,
                n,
                @as(f64, @floatFromInt(profile.embed_ns)) / 1e6,
                @as(f64, @floatFromInt(profile.linear_ns)) / 1e6,
                @as(f64, @floatFromInt(profile.full_ns)) / 1e6,
                @as(f64, @floatFromInt(profile.wait_ns)) / 1e6,
                @as(f64, @floatFromInt(profile.tail_ns)) / 1e6,
                @as(f64, @floatFromInt(Profile.now() - run_started)) / 1e6,
            });
        }
        return out;
    }

    fn dumpRow(self: *Forward, file: *std.c.FILE, hidden: CT, hidden_rows: usize) !void {
        const cb = self.cb;
        const hidden_size: usize = self.config.hidden_size;
        if (cb.decoderRuntimeHasActiveFrame()) try cb.decoderRuntimeFlushActiveFrame();
        const first = [_]u32{0};
        const index = if (hidden_rows == self.plan.tokens) self.plan.readout_rows[0..1] else first[0..];
        const row = (try cb.takeRows(hidden, index, 1, hidden_size)) orelse return error.UnsupportedOperation;
        defer cb.free(row);
        const values = try cb.toFloat32(row, self.allocator);
        defer self.allocator.free(values);
        const bytes = std.mem.sliceAsBytes(values);
        _ = std.c.fwrite(bytes.ptr, 1, bytes.len, file);
    }

    /// One decoder layer over all packed tokens. With `prune`, only the
    /// readout rows leave the token mixer: the result is [batch, hidden].
    fn decoderLayer(self: *Forward, hidden: CT, layer: usize, state: *metal_compute_mod.MetalRecurrentState, cuda_state: *CudaLinearState, prune: bool) !CT {
        const cb = self.cb;
        const hidden_size: usize = self.config.hidden_size;
        const intermediate: usize = self.config.intermediate_size;
        const rows = if (prune) self.plan.readout_rows.len else self.plan.tokens;

        var fused = false;
        const residual = if (prune) null else &fused;
        const mixed = blk: {
            if (!self.config.layerUsesQwen35LinearAttention(layer)) {
                break :blk try self.fullAttention(hidden, residual, layer, if (prune) self.plan.readout() else self.plan.all());
            }
            if (!self.hand_built) break :blk try self.linearAttentionOps(hidden, layer, residual, prune);
            const all_rows = try self.linearAttention(hidden, layer, state, cuda_state, residual);
            if (!prune) break :blk all_rows;
            defer cb.free(all_rows);
            break :blk try self.gatherReadout(all_rows, hidden_size);
        };
        const Gather = struct {
            forward: *Forward,
            width: usize,

            pub fn call(gather: @This(), input: CT) !CT {
                return gather.forward.gatherReadout(input, gather.width);
            }
        };
        const attn_res = if (fused) mixed else try @import("glide_residual.zig").add(cb, mixed, hidden, prune, Gather{ .forward = self, .width = hidden_size });
        if (self.last_ffn_input and layer + 1 == self.config.num_hidden_layers) return attn_res;
        defer cb.free(attn_res);

        const ffn_in = normalized: {
            if (self.hand_built and cb.kind() != .cuda) break :normalized try self.layerNorm(attn_res, layer, "post_attention_layernorm.weight");
            const norm = try self.weight(layer, "post_attention_layernorm.weight");
            defer cb.free(norm);
            const gate_weight = try self.weight(layer, "mlp.gate_proj.weight");
            defer cb.free(gate_weight);
            const up_weight = try self.weight(layer, "mlp.up_proj.weight");
            defer cb.free(up_weight);
            const down_weight = try self.weight(layer, "mlp.down_proj.weight");
            defer cb.free(down_weight);
            var request = ops.GatedFfnNoBiasRequest{
                .input = attn_res,
                .pre_norm_weight = norm,
                .pre_norm_eps = self.config.norm_eps,
                .pre_norm_offset = self.config.norm_weight_offset,
                .gate_weight = gate_weight,
                .up_weight = up_weight,
                .down_weight = down_weight,
                .rows = rows,
                .hidden_size = hidden_size,
                .intermediate_size = intermediate,
                .activation = .silu,
            };
            if (try cb.gatedFfnNoBias(&request)) |output| return output;
            request.input = try self.normPlusOne(attn_res, norm, hidden_size);
            errdefer cb.free(request.input);
            request.setPreNormResidual(null);
            if (try cb.gatedFfnNoBias(&request)) |output| {
                defer cb.free(output);
                const result = try cb.add(output, attn_res);
                cb.free(request.input);
                return result;
            }
            break :normalized request.input;
        };
        defer cb.free(ffn_in);
        const activated = blk: {
            const gate = try self.linear(ffn_in, rows, layer, "mlp.gate_proj.weight", hidden_size, intermediate);
            defer cb.free(gate);
            const up = try self.linear(ffn_in, rows, layer, "mlp.up_proj.weight", hidden_size, intermediate);
            defer cb.free(up);
            if (try cb.siluMultiply(gate, up)) |product| break :blk product;
            const act = try cb.silu(gate);
            defer cb.free(act);
            break :blk try cb.multiply(act, up);
        };
        const down = blk: {
            defer cb.free(activated);
            break :blk try self.linear(activated, rows, layer, "mlp.down_proj.weight", intermediate, hidden_size);
        };
        defer cb.free(down);
        return cb.add(down, attn_res);
    }

    /// Bidirectional full attention over each row's tokens. `queries` selects
    /// every packed token or only the readout rows (keys always span all).
    fn fullAttention(self: *Forward, hidden: CT, fused: ?*bool, layer: usize, queries: Queries) !CT {
        const cb = self.cb;
        const n = self.plan.tokens;
        const m = queries.count;
        const hidden_size: usize = self.config.hidden_size;
        const heads: usize = self.config.num_attention_heads;
        const kv_heads: usize = self.config.effectiveKVHeads();
        const head_dim: usize = self.config.headDim();
        const q_dim = heads * head_dim;
        const kv_dim = kv_heads * head_dim;
        const sections = self.config.mrope_section;
        const rotary_dim = 2 * (@as(usize, sections[0]) + sections[1] + sections[2]);
        const expected_rotary: usize = @intFromFloat(@as(f32, @floatFromInt(head_dim)) * self.config.rope_partial_factor);
        if (rotary_dim == 0 or rotary_dim != expected_rotary) return error.UnsupportedGlideRope;

        if (comptime build_options.enable_cuda) {
            if (self.hand_built and fused != null and cb.isDirect(.cuda) and head_dim == 256 and m == n and n >= 1024) {
                if (try self.fullAttentionCuda(hidden, layer, queries, heads, kv_heads)) |out| {
                    fused.?.* = true;
                    return out;
                }
            }
        }
        const normed = try self.layerNorm(hidden, layer, "input_layernorm.weight");
        defer cb.free(normed);
        const query_input = if (m == n) normed else try self.gatherReadout(normed, hidden_size);
        defer if (query_input != normed) cb.free(query_input);
        // Every query row: one staged input for Q, K and V where the
        // backend shares it (`linearNoBiasQkv` declines otherwise).
        const shared: ?ops.LinearNoBiasTripleResult = if (self.hand_built or m != n) null else blk: {
            const op = cb.vtable.linearNoBiasQkv orelse break :blk null;
            const qw = try self.weight(layer, "self_attn.q_proj.weight");
            defer cb.free(qw);
            const kw = try self.weight(layer, "self_attn.k_proj.weight");
            defer cb.free(kw);
            const vw = try self.weight(layer, "self_attn.v_proj.weight");
            defer cb.free(vw);
            break :blk try op(cb.ptr, normed, qw, kw, vw, n, hidden_size, q_dim * 2, kv_dim);
        };
        var k_raw: ?CT = if (shared) |r| r.second else null;
        defer if (k_raw) |t| cb.free(t);
        var v_shared: ?CT = if (shared) |r| r.third else null;
        defer if (v_shared) |t| cb.free(t);
        // Query and gate interleave per head: [q_h | g_h] for every head.
        const projected = if (shared) |r| r.first else try self.linear(query_input, m, layer, "self_attn.q_proj.weight", hidden_size, q_dim * 2);
        defer cb.free(projected);
        var gate: ?CT = null;
        defer if (gate) |g| cb.free(g);
        const q = blk: {
            if (!self.hand_built) if (try self.headNormMrope(projected, layer, "self_attn.q_norm.weight", m, heads, head_dim, 2 * head_dim, queries.mrope_positions)) |fused_q| break :blk fused_q;
            const split = try cb.splitPerHeadGate(projected, m, heads, head_dim);
            gate = split.gate;
            defer cb.free(split.query);
            break :blk try self.headNormRope(split.query, layer, "self_attn.q_norm.weight", heads, head_dim, m, queries.mrope_positions);
        };
        defer cb.free(q);
        const k = blk: {
            const raw = k_raw orelse try self.linear(normed, n, layer, "self_attn.k_proj.weight", hidden_size, kv_dim);
            k_raw = null;
            defer cb.free(raw);
            if (!self.hand_built) if (try self.headNormMrope(raw, layer, "self_attn.k_norm.weight", n, kv_heads, head_dim, head_dim, self.plan.mrope_positions)) |fused_k| break :blk fused_k;
            break :blk try self.headNormRope(raw, layer, "self_attn.k_norm.weight", kv_heads, head_dim, n, self.plan.mrope_positions);
        };
        defer cb.free(k);
        const v = v_shared orelse try self.linear(normed, n, layer, "self_attn.v_proj.weight", hidden_size, kv_dim);
        v_shared = null;
        defer cb.free(v);

        const attended = try self.segmentAttention(q, k, v, heads, kv_heads, head_dim, queries);
        // Every query row with its residual: the gate, the output
        // projection and the residual in one backend call where it has one.
        if (!self.hand_built and fused != null and m == n) {
            const ow = try self.weight(layer, "self_attn.o_proj.weight");
            defer cb.free(ow);
            if (try cb.interleavedGateProjection(&.{ .input = attended, .gates = projected, .weight = ow, .residual = hidden, .rows = m, .heads = heads, .head_dim = head_dim, .hidden = hidden_size })) |out| {
                cb.free(attended);
                fused.?.* = true;
                return out;
            }
        }
        const gated = blk: {
            defer cb.free(attended);
            const g = gate orelse split: {
                const split = try cb.splitPerHeadGate(projected, m, heads, head_dim);
                cb.free(split.query);
                gate = split.gate;
                break :split split.gate;
            };
            const sig = try cb.sigmoid(g);
            defer cb.free(sig);
            break :blk try cb.multiply(attended, sig);
        };
        defer cb.free(gated);
        return self.linear(gated, m, layer, "self_attn.o_proj.weight", q_dim, hidden_size);
    }

    fn fullAttentionCuda(self: *Forward, hidden: CT, layer: usize, queries: Queries, heads: usize, kv_heads: usize) !?CT {
        const cb = self.cb;
        const n = self.plan.tokens;
        const cfg = self.config;
        const ow = try self.weight(layer, "self_attn.o_proj.weight");
        defer cb.free(ow);
        const plan = (try @import("../ops/cuda/gated_projection.zig").Residual.bind(cb, hidden, ow, n, heads * 256, cfg.hidden_size)) orelse return null;
        const norm = try self.weight(layer, "input_layernorm.weight");
        defer cb.free(norm);
        const qkv = blk: {
            const names = .{ "self_attn.q_proj.weight", "self_attn.k_proj.weight", "self_attn.v_proj.weight" };
            var weights: [3]CT = undefined;
            var loaded: usize = 0;
            defer for (weights[0..loaded]) |matrix| cb.free(matrix);
            inline for (names, 0..) |name, i| {
                weights[i] = try self.weight(layer, name);
                loaded += 1;
            }
            const project = @import("../ops/cuda/families/qwen35/glide/compute.zig").sharedProjections;
            break :blk (try project(3, cb, hidden, .{ .weight = norm, .eps = cfg.norm_eps, .offset = cfg.norm_weight_offset }, weights, .{ heads * 512, kv_heads * 256, kv_heads * 256 }, n, cfg.hidden_size)) orelse return null;
        };
        defer for (qkv) |value| cb.free(value);
        // Read each interleaved query in place and leave its gate available
        // for the output projection. K has no adjacent gate.
        const qw = try self.weight(layer, "self_attn.q_norm.weight");
        defer cb.free(qw);
        const kw = try self.weight(layer, "self_attn.k_norm.weight");
        defer cb.free(kw);
        const q = try plan.headNormRope(qkv[0], qw, heads, true, queries.mrope_positions, cfg.mrope_section, cfg.rope_theta, cfg.norm_eps, cfg.norm_weight_offset);
        defer cb.free(q);
        const k = try plan.headNormRope(qkv[1], kw, kv_heads, false, self.plan.mrope_positions, cfg.mrope_section, cfg.rope_theta, cfg.norm_eps, cfg.norm_weight_offset);
        defer cb.free(k);
        const attended = try self.segmentAttention(q, k, qkv[2], heads, kv_heads, 256, queries);
        defer cb.free(attended);
        return try plan.run(attended, .{ .interleaved_sigmoid = qkv[0] });
    }

    /// `headNormRope` as one backend call over the first `head_dim` values
    /// of every `stride`-wide head, or null where the backend has none.
    fn headNormMrope(self: *Forward, input: CT, layer: usize, comptime norm_suffix: []const u8, rows: usize, heads: usize, head_dim: usize, stride: usize, mrope_positions: []const u32) !?CT {
        const cfg = self.config;
        const w = try self.weight(layer, norm_suffix);
        defer self.cb.free(w);
        return self.cb.headNormMrope(&.{
            .input = input,
            .norm_weight = w,
            .rows = rows,
            .heads = heads,
            .head_dim = head_dim,
            .stride = stride,
            .positions = mrope_positions,
            .sections = cfg.mrope_section,
            .theta = cfg.rope_theta,
            .eps = cfg.norm_eps,
            .offset = cfg.norm_weight_offset,
        });
    }

    /// Per-head (1 + w) RMSNorm, then partial M-RoPE over the rotary prefix
    /// (text positions restart at zero in every packed row).
    fn headNormRope(self: *Forward, input: CT, layer: usize, comptime norm_suffix: []const u8, heads: usize, head_dim: usize, n: usize, mrope_positions: []const u32) !CT {
        const cb = self.cb;
        const per_head = (try cb.reshape2d(input, n * heads, head_dim)) orelse return error.UnsupportedOperation;
        const normed = blk: {
            defer cb.free(per_head);
            const w = try self.weight(layer, norm_suffix);
            defer cb.free(w);
            break :blk try self.normPlusOne(per_head, w, head_dim);
        };
        const flat = blk: {
            defer cb.free(normed);
            break :blk (try cb.reshape2d(normed, n, heads * head_dim)) orelse return error.UnsupportedOperation;
        };
        defer cb.free(flat);
        return (try cb.partialMrope(flat, n, heads, head_dim, self.config.rope_theta, 1.0, mrope_positions, self.config.mrope_section)) orelse
            error.UnsupportedGlideRope;
    }

    fn segmentAttention(self: *Forward, q: CT, k: CT, v: CT, heads: usize, kv_heads: usize, head_dim: usize, queries: Queries) !CT {
        const cb = self.cb;
        const n = self.plan.tokens;
        const visibility = ops.SegmentAttention{
            .ranges = queries.ranges,
            .query_positions = queries.positions,
            .key_positions = self.plan.positions,
            .window = std.math.maxInt(u32),
            .queries = queries.count,
            .keys = n,
            .num_heads = heads,
            .head_dim = head_dim,
        };
        var grouped = ops.SegmentAttentionGrouped{
            .visibility = visibility,
            .num_kv_heads = kv_heads,
            .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim))),
            .metal_strategy = attentionStrategy(),
            .control = cb.execution_control,
        };
        // Keep the dense route inside its 256 MiB workspace: a 128-query tile
        // halves the score block (rows up to ~32k tokens), and splitting by
        // KV head halves it again (~64k). Beyond that the flash route, which
        // needs no N^2 workspace, covers any key span.
        var span: usize = 0;
        for (self.plan.lengths) |len| span = @max(span, len);
        const default_tile: usize = if (queries.count <= 512) 512 else 256;
        const narrow_tile = @min(queries.count, 128);
        if (gemmAttentionWorkspace(@min(queries.count, default_tile), span, n, heads, kv_heads, head_dim) > gemm_attention_workspace_cap)
            grouped.metal_query_tile = 128;
        const op = cb.vtable.segmentAttentionGrouped orelse return error.GlideAttentionUnavailable;
        if (attendsPerKvHead(cb.kind(), grouped.metal_strategy, narrow_tile, span, n, heads, kv_heads, head_dim)) {
            if (try self.attentionPerKvHead(op, q, k, v, grouped, heads, kv_heads, head_dim)) |result| return result;
        }
        if (try op(cb.ptr, q, k, v, &grouped)) |result| return result;
        // The GEMM route declines when a row's score tile exceeds its
        // workspace budget; the flash route covers any key span.
        if (grouped.metal_strategy == .gemm) {
            grouped.metal_strategy = .automatic;
            grouped.metal_query_tile = null;
            if (try op(cb.ptr, q, k, v, &grouped)) |result| return result;
        }
        return error.GlideAttentionUnavailable;
    }

    /// Dense attention one KV head at a time: each call scores only that
    /// head's query group, so its workspace is 1/kv_heads of the full call.
    fn attentionPerKvHead(
        self: *Forward,
        op: @typeInfo(@FieldType(ComputeBackend.VTable, "segmentAttentionGrouped")).optional.child,
        q: CT,
        k: CT,
        v: CT,
        base: ops.SegmentAttentionGrouped,
        heads: usize,
        kv_heads: usize,
        head_dim: usize,
    ) !?CT {
        const cb = self.cb;
        const rows = base.visibility.queries;
        const group = heads / kv_heads;
        const group_width = group * head_dim;
        var joined: ?CT = null;
        errdefer if (joined) |tensor| cb.free(tensor);
        for (0..kv_heads) |g| {
            const q_g = try cb.sliceLastDim(q, g * group_width, (g + 1) * group_width);
            defer cb.free(q_g);
            const k_g = try cb.sliceLastDim(k, g * head_dim, (g + 1) * head_dim);
            defer cb.free(k_g);
            const v_g = try cb.sliceLastDim(v, g * head_dim, (g + 1) * head_dim);
            defer cb.free(v_g);
            var request = base;
            request.visibility.num_heads = group;
            request.num_kv_heads = 1;
            request.metal_query_tile = 128;
            const part = (try op(cb.ptr, q_g, k_g, v_g, &request)) orelse {
                if (joined) |tensor| cb.free(tensor);
                joined = null;
                return null;
            };
            if (joined) |previous| {
                defer cb.free(part);
                const wider = try cb.concat(previous, part, rows, g * group_width, group_width);
                cb.free(previous);
                joined = wider;
            } else joined = part;
        }
        return joined;
    }

    fn linearAttention(self: *Forward, hidden: CT, layer: usize, state: *metal_compute_mod.MetalRecurrentState, cuda_state: *CudaLinearState, fused: ?*bool) !CT {
        const cb = self.cb;
        const hidden_size: usize = self.config.hidden_size;
        const key_heads: usize = self.config.qwen35_linear_num_key_heads;
        const value_heads: usize = self.config.qwen35_linear_num_value_heads;
        const key_head_dim: usize = self.config.qwen35_linear_key_head_dim;
        const value_head_dim: usize = self.config.qwen35_linear_value_head_dim;
        const conv_kernel: usize = self.config.qwen35_linear_conv_kernel_dim;
        const key_dim = key_heads * key_head_dim;
        const value_dim = value_heads * value_head_dim;
        const conv_dim = key_dim * 2 + value_dim;

        if (comptime build_options.enable_metal) {
            if (cb.kind() == .metal) {
                const normed = try self.layerNorm(hidden, layer, "input_layernorm.weight");
                defer cb.free(normed);
                return self.linearAttentionMetal(normed, layer, state, .{
                    .hidden_size = hidden_size,
                    .key_heads = key_heads,
                    .value_heads = value_heads,
                    .key_head_dim = key_head_dim,
                    .value_head_dim = value_head_dim,
                    .conv_kernel = conv_kernel,
                    .value_dim = value_dim,
                    .conv_dim = conv_dim,
                });
            }
        }
        if (comptime build_options.enable_cuda) {
            if (cb.kind() == .cuda) return self.linearAttentionCuda(hidden, layer, cuda_state, .{
                .hidden_size = hidden_size,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .key_head_dim = key_head_dim,
                .value_head_dim = value_head_dim,
                .conv_kernel = conv_kernel,
                .value_dim = value_dim,
                .conv_dim = conv_dim,
            }, fused);
        }
        return error.GlideDecoderRequiresGpu;
    }

    /// The Gated DeltaNet token mixer as backend ops: the four input
    /// projections (one staged input where the backend shares it), then
    /// `depthwiseGatedDelta` over every packed row. Unpruned, the op also
    /// takes the output projection and the residual (`fused` is set); pruned,
    /// only the readout rows are projected.
    fn linearAttentionOps(self: *Forward, hidden: CT, layer: usize, fused: ?*bool, prune: bool) !CT {
        const cb = self.cb;
        const cfg = self.config;
        const n = self.plan.tokens;
        const hidden_size: usize = cfg.hidden_size;
        const key_heads: usize = cfg.qwen35_linear_num_key_heads;
        const value_heads: usize = cfg.qwen35_linear_num_value_heads;
        const value_dim = value_heads * @as(usize, cfg.qwen35_linear_value_head_dim);
        const conv_dim = key_heads * @as(usize, cfg.qwen35_linear_key_head_dim) * 2 + value_dim;
        const names = .{ "linear_attn.in_proj_qkv.weight", "linear_attn.in_proj_z.weight", "linear_attn.in_proj_b.weight", "linear_attn.in_proj_a.weight" };
        const widths = [_]usize{ conv_dim, value_dim, value_heads, value_heads };
        const normed = try self.layerNorm(hidden, layer, "input_layernorm.weight");
        defer cb.free(normed);
        var projections: [4]CT = undefined;
        var made: usize = 0;
        defer for (projections[0..made]) |t| cb.free(t);
        {
            var weights: [4]CT = undefined;
            var loaded: usize = 0;
            defer for (weights[0..loaded]) |w| cb.free(w);
            inline for (names, 0..) |name, i| {
                weights[i] = try self.weight(layer, name);
                loaded += 1;
            }
            if (try cb.linearNoBiasQuad(normed, &weights, n, hidden_size, &widths)) |r| {
                projections = .{ r.first, r.second, r.third, r.fourth };
                made = 4;
            } else for (weights, widths) |w, width| {
                projections[made] = try self.linearWith(normed, n, w, hidden_size, width);
                made += 1;
            }
        }
        const conv_w = try self.weight(layer, "linear_attn.conv1d.weight");
        defer cb.free(conv_w);
        const a_log = try self.weight(layer, "linear_attn.A_log");
        defer cb.free(a_log);
        const dt_bias = try self.weight(layer, "linear_attn.dt_bias");
        defer cb.free(dt_bias);
        const norm_w = try self.weight(layer, "linear_attn.norm.weight");
        defer cb.free(norm_w);
        const out_w = try self.weight(layer, "linear_attn.out_proj.weight");
        defer cb.free(out_w);
        const project = fused != null and !prune;
        const result = (try cb.depthwiseGatedDelta(&.{
            .mixed = projections[0],
            .z = projections[1],
            .beta = projections[2],
            .a = projections[3],
            .conv_weight = conv_w,
            .a_log = a_log,
            .dt_bias = dt_bias,
            .norm_weight = norm_w,
            .geometry = .{
                .rows = @intCast(n),
                .key_heads = @intCast(key_heads),
                .value_heads = @intCast(value_heads),
                .key_dim = @intCast(cfg.qwen35_linear_key_head_dim),
                .value_dim = @intCast(cfg.qwen35_linear_value_head_dim),
            },
            .kernel = @intCast(cfg.qwen35_linear_conv_kernel_dim),
            .eps = cfg.norm_eps,
            .segments = self.plan.segments(),
            .projection = if (project) out_w else null,
            .residual = if (project) hidden else null,
            .hidden = if (project) hidden_size else 0,
            .consume_mixed = true,
        })) orelse return error.GlideDeltaNetCoreUnavailable;
        if (project) {
            fused.?.* = true;
            return result;
        }
        const rows_in = if (prune) blk: {
            defer cb.free(result);
            break :blk try self.gatherReadout(result, value_dim);
        } else result;
        defer cb.free(rows_in);
        return self.linearWith(rows_in, if (prune) self.plan.readout_rows.len else n, out_w, value_dim, hidden_size);
    }

    const LinearDims = struct {
        hidden_size: usize,
        key_heads: usize,
        value_heads: usize,
        key_head_dim: usize,
        value_head_dim: usize,
        conv_kernel: usize,
        value_dim: usize,
        conv_dim: usize,
    };

    fn linearAttentionCudaProjections(self: *Forward, hidden: CT, layer: usize, dims: LinearDims) ![4]CT {
        const names = .{ "linear_attn.in_proj_qkv.weight", "linear_attn.in_proj_z.weight", "linear_attn.in_proj_b.weight", "linear_attn.in_proj_a.weight" };
        const widths = [_]usize{ dims.conv_dim, dims.value_dim, dims.value_heads, dims.value_heads };
        const n = self.plan.tokens;
        const norm = try self.weight(layer, "input_layernorm.weight");
        defer self.cb.free(norm);
        const normed = normalized: {
            if (n > max_projection_rows or (n < 256 and dims.hidden_size != 5120 and !(dims.hidden_size == 2560 and n >= 128)))
                break :normalized try self.normPlusOne(hidden, norm, dims.hidden_size);
            var weights: [4]CT = undefined;
            var loaded: usize = 0;
            defer for (weights[0..loaded]) |weight_ct| self.cb.free(weight_ct);
            inline for (names, 0..) |name, i| {
                weights[i] = try self.weight(layer, name);
                loaded += 1;
            }
            const project = @import("../ops/cuda/cuda_compute.zig").CudaCompute.glideDeltaProjections;
            if (try project(self.cb, hidden, .{ .weight = norm, .eps = self.config.norm_eps, .offset = self.config.norm_weight_offset }, weights, widths, n, dims.hidden_size)) |result| return result;
            const value = try self.normPlusOne(hidden, norm, dims.hidden_size);
            errdefer self.cb.free(value);
            if (try project(self.cb, value, null, weights, widths, n, dims.hidden_size)) |result| {
                self.cb.free(value);
                return result;
            }
            break :normalized value;
        };
        defer self.cb.free(normed);
        var result: [4]CT = undefined;
        var initialized: usize = 0;
        errdefer for (result[0..initialized]) |value| self.cb.free(value);
        inline for (names, 0..) |name, i| {
            result[i] = try self.linear(normed, n, layer, name, dims.hidden_size, widths[i]);
            initialized += 1;
        }
        return result;
    }

    fn linearAttentionCuda(self: *Forward, hidden: CT, layer: usize, state: *CudaLinearState, dims: LinearDims, fused: ?*bool) !CT {
        const cb = self.cb;
        const n = self.plan.tokens;
        const projections = try self.linearAttentionCudaProjections(hidden, layer, dims);
        defer for (0..projections.len) |i| cb.free(projections[projections.len - 1 - i]);
        const mixed, const z, const beta, const a = projections;
        const conv_w = try self.weight(layer, "linear_attn.conv1d.weight");
        defer cb.free(conv_w);
        const a_log = try self.weight(layer, "linear_attn.A_log");
        defer cb.free(a_log);
        const dt_bias = try self.weight(layer, "linear_attn.dt_bias");
        defer cb.free(dt_bias);
        const norm_w = try self.weight(layer, "linear_attn.norm.weight");
        defer cb.free(norm_w);
        const Residual = @import("../ops/cuda/gated_projection.zig").Residual;
        const matrix = if (fused != null and n >= 1024) try self.weight(layer, "linear_attn.out_proj.weight") else null;
        defer if (matrix) |weight_ct| cb.free(weight_ct);
        const projection: ?Residual = opt: {
            const plan = (try Residual.bind(cb, hidden, matrix orelse break :opt null, n, dims.value_dim, dims.hidden_size)) orelse break :opt null;
            for (self.plan.lengths) |len| {
                if (!@import("../ops/cuda/gated_delta_core.zig").canStartChunk(plan.compute, len, dims.key_heads, dims.value_heads)) break :opt null;
            }
            break :opt plan;
        };
        const core = (try cb.allocUninitF32Shape(&.{ @intCast(n), @intCast(dims.value_dim) })) orelse return error.GlideDeltaNetCoreUnavailable;
        defer cb.free(core);
        for (self.plan.starts, self.plan.lengths) |start, len| {
            try cb.checkExecutionControl();
            const mixed_row = try cb.sliceRows2D(self.allocator, mixed, start, len, dims.conv_dim);
            defer cb.free(mixed_row);
            const z_row = try cb.sliceRows2D(self.allocator, z, start, len, dims.value_dim);
            defer cb.free(z_row);
            const beta_row = try cb.sliceRows2D(self.allocator, beta, start, len, dims.value_heads);
            defer cb.free(beta_row);
            const a_row = try cb.sliceRows2D(self.allocator, a, start, len, dims.value_heads);
            defer cb.free(a_row);
            const destination = try cb.sliceRows2D(self.allocator, core, start, len, dims.value_dim);
            defer cb.free(destination);
            // Packed sequences are independent, including their convolution
            // history and DeltaNet state. A previous row must never leak in.
            state.reset();
            const out = (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.gatedDeltaLinearCore(cb, state, .{
                .destination = @as(?CT, destination),
                // This row's QKV projection has no readers after its prefix
                // convolution; the chunk workspace may consume that storage.
                .glide_consume_mixed = true,
                .defer_chunk_norm = projection != null,
                .mixed = mixed_row,
                .z = z_row,
                .beta = beta_row,
                .a = a_row,
                .conv_weight = conv_w,
                .a_log = a_log,
                .dt_bias = dt_bias,
                .norm_weight = norm_w,
                .seq_len = len,
                .key_heads = dims.key_heads,
                .value_heads = dims.value_heads,
                .dim = dims.key_head_dim,
                .value_dim = dims.value_head_dim,
                .conv_kernel = dims.conv_kernel,
                .eps = self.config.norm_eps,
            })) orelse return error.GlideDeltaNetCoreUnavailable;
            cb.free(out);
        }
        if (projection) |plan| {
            fused.?.* = true;
            return plan.run(core, .{ .rms_silu = .{ .z = z, .norm = state.weights[3], .eps = self.config.norm_eps } });
        }
        return self.linear(core, n, layer, "linear_attn.out_proj.weight", dims.value_dim, dims.hidden_size);
    }

    fn linearAttentionMetal(self: *Forward, normed: CT, layer: usize, state: *metal_compute_mod.MetalRecurrentState, dims: LinearDims) !CT {
        const cb = self.cb;
        const n = self.plan.tokens;
        const hidden_size = dims.hidden_size;
        const key_heads = dims.key_heads;
        const value_heads = dims.value_heads;
        const key_head_dim = dims.key_head_dim;
        const value_head_dim = dims.value_head_dim;
        const conv_kernel = dims.conv_kernel;
        const value_dim = dims.value_dim;
        const conv_dim = dims.conv_dim;

        const mixed = try self.linear(normed, n, layer, "linear_attn.in_proj_qkv.weight", hidden_size, conv_dim);
        defer cb.free(mixed);
        const z = try self.linear(normed, n, layer, "linear_attn.in_proj_z.weight", hidden_size, value_dim);
        defer cb.free(z);
        const beta = try self.linear(normed, n, layer, "linear_attn.in_proj_b.weight", hidden_size, value_heads);
        defer cb.free(beta);
        const a = try self.linear(normed, n, layer, "linear_attn.in_proj_a.weight", hidden_size, value_heads);
        defer cb.free(a);

        const conv_w = try self.weight(layer, "linear_attn.conv1d.weight");
        defer cb.free(conv_w);
        const a_log = try self.weight(layer, "linear_attn.A_log");
        defer cb.free(a_log);
        const dt_bias = try self.weight(layer, "linear_attn.dt_bias");
        defer cb.free(dt_bias);
        const norm_w = try self.weight(layer, "linear_attn.norm.weight");
        defer cb.free(norm_w);

        // All rows in one dispatch per stage; the per-row path remains for
        // devices without the packed kernels.
        if (!platform.env.getenvBool("ANTFLY_GLIDE_DECODER_SERIAL_CORE")) {
            if (try metal_compute_mod.MetalCompute.glidePackedCore(cb, .{
                .mixed = mixed,
                .z = z,
                .beta = beta,
                .a = a,
                .conv_weight = conv_w,
                .a_log = a_log,
                .dt_bias = dt_bias,
                .norm_weight = norm_w,
                .meta = @as([]const u32, self.plan.core_meta),
                .tokens = n,
                .rows = self.plan.batch,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .dim = key_head_dim,
                .value_dim = value_head_dim,
                .conv_kernel = conv_kernel,
                .eps = self.config.norm_eps,
            })) |packed_core| {
                defer cb.free(packed_core);
                return self.linear(packed_core, n, layer, "linear_attn.out_proj.weight", value_dim, hidden_size);
            }
        }
        const core = (try cb.allocUninitF32Shape(&.{ @intCast(n), @intCast(value_dim) })) orelse return error.GlideDecoderRequiresMetal;
        defer cb.free(core);
        for (self.plan.starts, self.plan.lengths) |start, len| {
            const mixed_row = try cb.sliceRows2D(self.allocator, mixed, start, len, conv_dim);
            defer cb.free(mixed_row);
            const z_row = try cb.sliceRows2D(self.allocator, z, start, len, value_dim);
            defer cb.free(z_row);
            const beta_row = try cb.sliceRows2D(self.allocator, beta, start, len, value_heads);
            defer cb.free(beta_row);
            const a_row = try cb.sliceRows2D(self.allocator, a, start, len, value_heads);
            defer cb.free(a_row);
            const destination = try cb.sliceRows2D(self.allocator, core, start, len, value_dim);
            defer cb.free(destination);
            // Every row starts from a zero history.
            state.reset();
            const out = (try metal_compute_mod.MetalCompute.gatedDeltaLinearCore(cb, state, .{
                .destination = @as(?CT, destination),
                .mixed = mixed_row,
                .z = z_row,
                .beta = beta_row,
                .a = a_row,
                .conv_weight = conv_w,
                .a_log = a_log,
                .dt_bias = dt_bias,
                .norm_weight = norm_w,
                .seq_len = len,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .dim = key_head_dim,
                .value_dim = value_head_dim,
                .conv_kernel = conv_kernel,
                .eps = self.config.norm_eps,
            })) orelse return error.GlideDeltaNetCoreUnavailable;
            cb.free(out);
        }
        return self.linear(core, n, layer, "linear_attn.out_proj.weight", value_dim, hidden_size);
    }
};

test "GLiDE decoder plan packs right-padded rows without padding" {
    const allocator = std.testing.allocator;
    const ids = [_]i64{ 5, 6, 7, 0, 8, 9, 0, 0 };
    const mask = [_]i64{ 1, 1, 1, 0, 1, 1, 0, 0 };
    const readout = [_]i64{ 2, 1 };
    var plan = try Plan.init(allocator, &ids, &mask, 2, 4, &readout);
    defer plan.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 5), plan.tokens);
    try std.testing.expectEqualSlices(i64, &.{ 5, 6, 7, 8, 9 }, plan.ids);
    try std.testing.expectEqualSlices(u32, &.{ 2, 4 }, plan.readout_rows);
    // Positions restart at zero in every row, on all three M-RoPE axes.
    try std.testing.expectEqualSlices(i32, &.{ 0, 1, 2, 0, 1 }, plan.positions);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 0, 1, 0, 1, 2, 0, 1, 0, 1, 2, 0, 1 }, plan.mrope_positions);
    try std.testing.expectEqualSlices(u32, &.{ 2, 1, 2, 1, 2, 1 }, plan.readout_mrope);
    // Each query sees exactly its own row's keys (bidirectional).
    try std.testing.expectEqualSlices(u32, &.{ 0, 3, 0, 0, 0, 0 }, plan.ranges[0..6]);
    try std.testing.expectEqualSlices(u32, &.{ 3, 5, 0, 0, 0, 0 }, plan.ranges[4 * 6 ..][0..6]);
    try std.testing.expectEqualSlices(u32, &.{ 3, 5, 0, 0, 0, 0 }, plan.readout_ranges[6..12]);
    // DeltaNet metadata: token positions, then (start, length) per row.
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 0, 1, 0, 3, 3, 2 }, plan.core_meta);
}

test "GLiDE decoder plan rejects left padding and out-of-row readouts" {
    const allocator = std.testing.allocator;
    const ids = [_]i64{ 0, 6, 7, 8 };
    try std.testing.expectError(error.InvalidAttentionMask, Plan.init(allocator, &ids, &.{ 0, 1, 1, 1 }, 1, 4, &.{3}));
    try std.testing.expectError(error.InvalidGlideReadoutIndex, Plan.init(allocator, &ids, &.{ 1, 1, 0, 0 }, 1, 4, &.{2}));
}

test "GLiDE dense attention workspace stays within the Metal cap for long rows" {
    // 8 query heads, 2 KV heads, head_dim 256 (GLiDE-0.8B).
    try std.testing.expect(gemmAttentionWorkspace(256, 20000, 20000, 8, 2, 256) <= gemm_attention_workspace_cap);
    try std.testing.expect(gemmAttentionWorkspace(256, 30000, 30000, 8, 2, 256) > gemm_attention_workspace_cap);
    try std.testing.expect(gemmAttentionWorkspace(128, 30000, 30000, 8, 2, 256) <= gemm_attention_workspace_cap);
    try std.testing.expect(gemmAttentionWorkspace(128, 40000, 40000, 8, 2, 256) > gemm_attention_workspace_cap);
}

test "GLiDE CUDA joint marker queries keep original positions and only their own keys" {
    const a = std.testing.allocator;
    const ids = [_]i64{ 1, 2, 3, 4, 0, 5, 6, 7, 0, 0 };
    const mask = [_]i64{ 1, 1, 1, 1, 0, 1, 1, 1, 0, 0 };
    var plan = try Plan.init(a, &ids, &mask, 2, 5, &.{ 1, 3, 0, 2 });
    defer plan.deinit(a);
    try std.testing.expectEqual(4, plan.readout().count);
    try std.testing.expectEqualSlices(u32, &.{ 1, 3, 4, 6 }, plan.readout_rows);
    try std.testing.expectEqualSlices(u32, &.{ 1, 3, 0, 2, 1, 3, 0, 2, 1, 3, 0, 2 }, plan.readout_mrope);
    try std.testing.expectEqualSlices(i32, &.{ 1, 3, 0, 2 }, plan.readout_positions);
    for (0..4) |r| try std.testing.expectEqualSlices(u32, if (r < 2) &.{ 0, 4, 0, 0, 0, 0 } else &.{ 4, 7, 0, 0, 0, 0 }, plan.readout_ranges[r * 6 ..][0..6]);
    try std.testing.expectError(error.InvalidInputShape, Plan.init(a, &ids, &mask, 2, 5, &.{ 1, 2, 3 }));
    try std.testing.expectError(error.InvalidGlideReadoutIndex, Plan.init(a, &ids, &mask, 2, 5, &.{ 1, 1, 0, 1 }));
    try std.testing.expectError(error.InvalidGlideReadoutIndex, Plan.init(a, &ids, &mask, 2, 5, &.{ 1, 2, 0, 3 }));
}
