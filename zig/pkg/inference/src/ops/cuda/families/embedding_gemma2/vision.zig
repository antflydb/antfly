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

//! Typed execution plan for the official EmbeddingGemma2 vision tower.
//! CUDA owns device allocation and launches; this module keeps the admitted
//! topology and immutable Hugging Face weight contract reviewable and pure.
const std = @import("std");

const buffer_mod = @import("../../buffer.zig");
const Buffer = buffer_mod.DeviceBuffer;

pub const hidden_size: usize = 768;
pub const intermediate_size: usize = 3072;
pub const layer_count: usize = 16;
pub const head_count: usize = 12;
pub const head_dim: usize = 64;
pub const rms_norm_eps: f32 = 1e-6;
pub const rope_theta: f32 = 100.0;
pub const q_attention_scale: f32 = 8.0;
pub const max_output_tokens: usize = 280;
pub const spatial_merge_size: usize = 3;
pub const max_patches: usize = max_output_tokens * spatial_merge_size * spatial_merge_size;

pub const Plan = struct {
    sequence: usize,
    grid_x: usize,
    grid_y: usize,
    source_sequence: ?usize = null,

    pub fn physicalSequence(self: Plan) !usize {
        return (try @import("../../../kernel_geometry.zig").SourceGemmRows.resolve(self.sequence, self.source_sequence)).physical;
    }

    pub fn validate(self: Plan) !void {
        if (self.sequence == 0 or self.sequence > max_patches) return error.InvalidEmbeddingGemma2VisionShape;
        if (self.grid_x == 0 or self.grid_y == 0) return error.InvalidEmbeddingGemma2VisionShape;
        const patches = std.math.mul(usize, self.grid_x, self.grid_y) catch return error.InvalidEmbeddingGemma2VisionShape;
        if (patches != self.sequence) return error.InvalidEmbeddingGemma2VisionShape;
        if (self.sequence > std.math.maxInt(u32)) return error.InvalidEmbeddingGemma2VisionShape;
        const physical = try self.physicalSequence();
        if (physical > max_patches) return error.InvalidEmbeddingGemma2VisionShape;
        _ = std.math.mul(usize, physical, intermediate_size) catch return error.InvalidEmbeddingGemma2VisionShape;
    }
};

/// Stable scratch ABI for both eager and captured towers. `a` never holds
/// intermediate-width FFN rows; only b/c/d need the larger width.
pub fn scratchSizes(rows: usize, want_packed: bool, rotary: bool) ![11]usize {
    if (rows == 0) return error.InvalidEmbeddingGemma2VisionShape;
    const hidden = try std.math.mul(usize, try std.math.mul(usize, rows, hidden_size), 2);
    const intermediate = try std.math.mul(usize, try std.math.mul(usize, rows, intermediate_size), 2);
    const positions = try std.math.mul(usize, rows, head_count * 2 * 3 * 4);
    return .{ hidden, hidden, intermediate, intermediate, intermediate, if (want_packed) try std.math.mul(usize, intermediate, 2) else 0, if (rotary) hidden else 0, if (rotary) hidden else 0, positions, 0, 0 };
}

/// Kernels on the tower stream consume packed projection output before QK.
/// The attention bank is free again before output projection and the FFN.
pub const Workspace = struct {
    sizes: [11]usize,
    joined: buffer_mod.ByteSpan,
    matmul: buffer_mod.ByteSpan,
    attention_bytes: usize,

    pub fn resolve(rows: usize, want_packed: bool, rotary: bool, matmul_bytes: usize, attention_bytes: usize) !Workspace {
        var sizes = try scratchSizes(rows, want_packed, rotary);
        sizes[9] = matmul_bytes;
        var end: usize = 0;
        const joined = try buffer_mod.ByteSpan.append(&end, sizes[5], Buffer.allocation_alignment);
        const matmul: buffer_mod.ByteSpan = if (matmul_bytes == 0) .{} else try .append(&end, matmul_bytes, Buffer.allocation_alignment);
        if (attention_bytes != 0) {
            sizes[5] = 0;
            sizes[9] = 0;
            sizes[10] = @max(end, attention_bytes);
        }
        return .{ .sizes = sizes, .joined = joined, .matmul = matmul, .attention_bytes = attention_bytes };
    }

    /// Only the physical banks own allocations. Overlapping logical views
    /// are confined to different stream phases and cannot retire the backing.
    pub fn bind(self: Workspace, physical: [11]Buffer) ![11]Buffer {
        var views: [11]Buffer = undefined;
        for (&views, physical, self.sizes) |*view, bank, bytes| {
            const span: buffer_mod.ByteSpan = .{ .bytes = bytes };
            view.* = try span.view(bank);
        }
        if (self.attention_bytes != 0) {
            const bank = views[10];
            views[5] = try self.joined.view(bank);
            views[9] = try self.matmul.view(bank);
            views[10] = try bank.borrowRange(0, self.attention_bytes);
        }
        return views;
    }
};

test "vision projection and attention share only disjoint stream phases" {
    try built_architectures.skipUnless(.embedding_gemma2);
    for ([_]usize{ 1024, 256 * 1024 }) |attention| {
        const plan = try Workspace.resolve(3, true, true, 1024, attention);
        const separate = try Workspace.resolve(3, true, true, 1024, 0);
        try std.testing.expectEqual(0, plan.sizes[5]);
        try std.testing.expectEqual(0, plan.sizes[9]);
        try std.testing.expectEqual(@max(attention, separate.sizes[5] + 1024), plan.sizes[10]);
        const layout = try @import("../../prepared_cache.zig").Arena.privateLayout(plan.sizes);
        const physical = try layout.bind(.{ .ptr = 0x10000, .len = layout.bytes });
        const views = try plan.bind(physical);
        try std.testing.expectEqual(views[5].ptr, views[10].ptr);
        try std.testing.expectEqual(separate.sizes[5], views[5].len);
        try std.testing.expect(views[9].ptr >= views[5].ptr + views[5].len);
        try std.testing.expectEqual(1024, views[9].len);
        try std.testing.expectEqual(attention, views[10].len);
        var short = physical;
        short[10].len -= 1;
        try std.testing.expectError(error.InvalidShape, plan.bind(short));
    }
    try std.testing.expectError(error.Overflow, Workspace.resolve(1, true, true, std.math.maxInt(usize), 1));
}

test "embeddinggemma2 vision scratch admits four 480 square frames without increasing the arena cap" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const sizes = try scratchSizes(4 * 30 * 30, true, true);
    var bytes: usize = 0;
    for (sizes) |size| bytes += size;
    try std.testing.expectEqual(@as(usize, 133747200), bytes);
    try std.testing.expect(bytes <= 128 * 1024 * 1024);
    try std.testing.expectEqual(sizes[0], sizes[1]);
    try std.testing.expectError(error.Overflow, scratchSizes(std.math.maxInt(usize), true, true));
}

pub const LayerWeights = struct {
    input_norm: []const u8,
    q: []const u8,
    q_norm: []const u8,
    k: []const u8,
    k_norm: []const u8,
    v: []const u8,
    out: []const u8,
    post_attention_norm: []const u8,
    pre_ffn_norm: []const u8,
    gate: []const u8,
    up: []const u8,
    down: []const u8,
    post_ffn_norm: []const u8,
};

pub const WeightNameStorage = struct {
    values: [13][128]u8 = undefined,
};

pub fn layerWeights(storage: *WeightNameStorage, layer: usize) !LayerWeights {
    if (layer >= layer_count) return error.InvalidEmbeddingGemma2VisionLayer;
    const prefix = "vision_tower.encoder.layers";
    return .{
        .input_norm = try name(&storage.values[0], prefix, layer, "input_layernorm.weight"),
        .q = try name(&storage.values[1], prefix, layer, "self_attn.q_proj.linear.weight"),
        .q_norm = try name(&storage.values[2], prefix, layer, "self_attn.q_norm.weight"),
        .k = try name(&storage.values[3], prefix, layer, "self_attn.k_proj.linear.weight"),
        .k_norm = try name(&storage.values[4], prefix, layer, "self_attn.k_norm.weight"),
        .v = try name(&storage.values[5], prefix, layer, "self_attn.v_proj.linear.weight"),
        .out = try name(&storage.values[6], prefix, layer, "self_attn.o_proj.linear.weight"),
        .post_attention_norm = try name(&storage.values[7], prefix, layer, "post_attention_layernorm.weight"),
        .pre_ffn_norm = try name(&storage.values[8], prefix, layer, "pre_feedforward_layernorm.weight"),
        .gate = try name(&storage.values[9], prefix, layer, "mlp.gate_proj.linear.weight"),
        .up = try name(&storage.values[10], prefix, layer, "mlp.up_proj.linear.weight"),
        .down = try name(&storage.values[11], prefix, layer, "mlp.down_proj.linear.weight"),
        .post_ffn_norm = try name(&storage.values[12], prefix, layer, "post_feedforward_layernorm.weight"),
    };
}

fn name(buffer: []u8, prefix: []const u8, layer: usize, suffix: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buffer, "{s}.{d}.{s}", .{ prefix, layer, suffix });
}

test "official vision plan rejects inconsistent and overflowing geometry" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try (Plan{ .sequence = 2394, .grid_x = 57, .grid_y = 42 }).validate();
    try std.testing.expectError(error.InvalidEmbeddingGemma2VisionShape, (Plan{ .sequence = 2394, .grid_x = 42, .grid_y = 42 }).validate());
    try std.testing.expectError(error.InvalidEmbeddingGemma2VisionShape, (Plan{ .sequence = max_patches + 1, .grid_x = max_patches + 1, .grid_y = 1 }).validate());
}

test "official vision weights use exact immutable Hugging Face names" {
    try built_architectures.skipUnless(.embedding_gemma2);
    var storage: WeightNameStorage = .{};
    const weights = try layerWeights(&storage, 15);
    try std.testing.expectEqualStrings("vision_tower.encoder.layers.15.self_attn.q_proj.linear.weight", weights.q);
    try std.testing.expectEqualStrings("vision_tower.encoder.layers.15.mlp.down_proj.linear.weight", weights.down);
    try std.testing.expectError(error.InvalidEmbeddingGemma2VisionLayer, layerWeights(&storage, layer_count));
}

test "vision source phase keeps physical rows distinct from valid key geometry" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const phase = Plan{ .sequence = 2340, .source_sequence = 2520, .grid_x = 60, .grid_y = 39 };
    try phase.validate();
    try std.testing.expectEqual(@as(usize, 2520), try phase.physicalSequence());
    const sizes = try scratchSizes(try phase.physicalSequence(), false, false);
    try std.testing.expectEqual(@as(usize, 2520 * hidden_size * 2), sizes[0]);
    try std.testing.expectEqual(@as(usize, 2520 * intermediate_size * 2), sizes[2]);
    const legacy = Plan{ .sequence = 2340, .grid_x = 60, .grid_y = 39 };
    try legacy.validate();
    try std.testing.expectEqual(@as(usize, 2340), try legacy.physicalSequence());
    try std.testing.expectError(error.InvalidShape, (Plan{ .sequence = 2340, .source_sequence = 2339, .grid_x = 60, .grid_y = 39 }).validate());
    try std.testing.expectError(error.InvalidEmbeddingGemma2VisionShape, (Plan{ .sequence = 2340, .source_sequence = max_patches + 1, .grid_x = 60, .grid_y = 39 }).validate());
    try std.testing.expectError(error.InvalidEmbeddingGemma2VisionShape, (Plan{ .sequence = 2339, .source_sequence = 2520, .grid_x = 60, .grid_y = 39 }).validate());
}

const built_architectures = @import("../../../../architectures/built.zig");
