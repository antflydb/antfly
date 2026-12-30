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

//! Checkpoint layout shared by the resident attention providers.
const std = @import("std");
const model = @import("inkling2_checkpoint.zig");

pub const Weight = enum { q, k, v, r, sink, gate, out, q_scale, r_scale, k_taps, v_taps, k_dynamic, v_dynamic, relative_basis };
pub const lora_projection_weights = [_]Weight{ .q, .k, .v, .out };
pub const query_weights = [_]Weight{ .q, .r, .gate, .sink };
pub const projection_weights = query_weights ++ [_]Weight{ .k, .v };

pub fn projectionWidth(text: model.TextConfig, weight: Weight) u32 {
    return switch (weight) {
        .q, .gate => @as(u32, text.num_attention_heads) * text.head_dim,
        .r => @as(u32, text.num_attention_heads) * text.d_rel,
        .sink => text.num_attention_heads,
        .k, .v => @as(u32, text.num_key_value_heads) * text.head_dim,
        .k_dynamic, .v_dynamic => @as(u32, text.num_key_value_heads) * text.sconv_kernel_size,
        else => unreachable,
    };
}

pub const adapter_count = model.layer_count * lora_projection_weights.len + 1;
pub const AdapterProjection = struct {
    module: []const u8,
    native: []const u8,
    input: usize,
    output: usize,
};

/// PEFT factors and their unpadded native checkpoint range.
pub fn adapterProjection(arena: std.mem.Allocator, text: model.TextConfig, index: usize) !AdapterProjection {
    if (index >= adapter_count) return error.InvalidShape;
    if (index == adapter_count - 1) return .{ .module = "lm_head", .native = "model.llm.unembed.weight", .input = text.hidden_size, .output = text.unpadded_vocab_size };
    const layer = index / 4;
    const key = lora_projection_weights[index % 4];
    const width = projectionWidth(text, if (key == .out) .q else key);
    const name = ([_][]const u8{ "q_proj", "k_proj", "v_proj", "o_proj" })[index % 4];
    return .{ .module = try std.fmt.allocPrint(arena, "model.language_model.layers.{d}.self_attn.{s}.linear", .{ layer, name }), .native = try std.fmt.allocPrint(arena, "model.llm.layers.{d}.{s}", .{ layer, tensorName(key, false) }), .input = if (key == .out) width else text.hidden_size, .output = if (key == .out) text.hidden_size else width };
}

pub fn projectionSize(text: model.TextConfig, weights: []const Weight) u32 {
    var width: u32 = 0;
    for (weights) |weight| width += projectionWidth(text, weight);
    return width;
}

pub fn tensorName(weight: Weight, local: bool) []const u8 {
    return switch (weight) {
        .q => "attn.wq_du.weight",
        .k => "attn.wk_dv.weight",
        .v => "attn.wv_dv.weight",
        .r => "attn.wr_du.weight",
        .sink => "attn.attn_sink_proj.weight",
        .gate => "attn.gate_attn.weight",
        .out => "attn.wo_ud.weight",
        .q_scale => "attn.q_l2_clip.scale",
        .r_scale => "attn.rel_l2_clip.scale",
        .k_taps => if (local) "attn.k_sconv.weight" else "attn.k_sconv.static_w",
        .v_taps => if (local) "attn.v_sconv.weight" else "attn.v_sconv.static_w",
        .k_dynamic => "attn.k_sconv.weight_proj",
        .v_dynamic => "attn.v_sconv.weight_proj",
        .relative_basis => "attn.rel_logits_proj.proj",
    };
}

pub fn isLocal(text: model.TextConfig, layer: usize) !bool {
    if (layer >= model.layer_count) return error.InvalidInkling2Layer;
    return std.mem.indexOfScalar(u8, &text.local_layer_ids, @intCast(layer)) != null;
}

/// Convert the checkpoint's [relative_dim, extent] to output-major BF16.
pub fn transposeRelative(allocator: std.mem.Allocator, basis: []const u8, dim: usize, extent: usize) ![]u8 {
    const bytes = try std.math.mul(usize, try std.math.mul(usize, dim, extent), 2);
    if (basis.len != bytes) return error.InvalidShape;
    const result = try allocator.alloc(u8, bytes);
    for (0..dim) |d| for (0..extent) |relative_index| {
        const from = (d * extent + relative_index) * 2;
        const to = (relative_index * dim + d) * 2;
        @memcpy(result[to..][0..2], basis[from..][0..2]);
    };
    return result;
}

/// Serving keeps the attention projections as Q8 blocks, their only
/// resident copy, on both backends (llama.cpp's Q8_0 storage of the same
/// tensors). `ANTFLY_INKLING2_LOSSLESS_ATTENTION=1` keeps the checkpoint's
/// BF16 bits instead.
pub fn servingKeepsBf16Attention() bool {
    return @import("antfly_platform").env.getenvBoolDefault("ANTFLY_INKLING2_LOSSLESS_ATTENTION", false);
}

pub const q8_block_values = 32;
pub const q8_block_bytes = 34;

/// Quantize row-major BF16 to GGUF Q8_0 blocks (an F16 scale, then 32 INT8
/// codes): the scale is the block's absolute maximum over 127 rounded to
/// F16, and each code is the weight over that rounded scale, rounded to
/// nearest even and clamped to 127. CUDA's `antfly_pack_interleaved_q8_
/// block_matvec_tiles` computes the same codes and scales.
pub fn quantizeQ8Blocks(bf16: []const u8, out: []u8) !void {
    if (bf16.len % (q8_block_values * 2) != 0 or out.len != bf16.len / (q8_block_values * 2) * q8_block_bytes) return error.InvalidShape;
    var block: usize = 0;
    while (block * q8_block_values * 2 < bf16.len) : (block += 1) {
        var values: [q8_block_values]f32 = undefined;
        var max_value: f32 = 0;
        for (&values, 0..) |*value, i| {
            const bits = std.mem.readInt(u16, bf16[(block * q8_block_values + i) * 2 ..][0..2], .little);
            value.* = @bitCast(@as(u32, bits) << 16);
            if (!std.math.isFinite(value.*)) return error.InvalidShape;
            max_value = @max(max_value, @abs(value.*));
        }
        const scale_half: f16 = @floatCast(max_value / 127.0);
        const scale: f32 = scale_half;
        if (!std.math.isFinite(scale) or (max_value != 0 and scale == 0)) return error.InvalidShape;
        const dst = out[block * q8_block_bytes ..][0..q8_block_bytes];
        std.mem.writeInt(u16, dst[0..2], @bitCast(scale_half), .little);
        for (values, dst[2..]) |value, *code| {
            const ratio = if (scale == 0) 0 else value / scale;
            const nearest = if (@abs(ratio - @trunc(ratio)) == 0.5) 2 * @round(ratio / 2) else @round(ratio);
            code.* = @bitCast(@as(i8, @intFromFloat(std.math.clamp(nearest, -127, 127))));
        }
    }
}

test "Inkling Q8 attention blocks take an F16 scale and clamp codes to 127" {
    try built_architectures.skipUnless(.inkling2);
    var input: [64]u8 = undefined;
    // 127 * 0.5 / 127 makes the scale exactly 2^-1 / 127 in F16; 1.25 and
    // 0.75 multiples of half a step exercise both tie directions.
    const pattern = [_]f32{ 0.5, -0.5, 0, 0.25 };
    for (0..32) |i| {
        const bits: u32 = @bitCast(pattern[i % 4]);
        std.mem.writeInt(u16, input[i * 2 ..][0..2], @intCast(bits >> 16), .little);
    }
    var blocks: [34]u8 = undefined;
    try quantizeQ8Blocks(&input, &blocks);
    const scale: f16 = @bitCast(std.mem.readInt(u16, blocks[0..2], .little));
    try std.testing.expectEqual(@as(f16, @floatCast(@as(f32, 0.5) / 127.0)), scale);
    try std.testing.expectEqual(@as(i8, 127), @as(i8, @bitCast(blocks[2])));
    try std.testing.expectEqual(@as(i8, -127), @as(i8, @bitCast(blocks[3])));
    try std.testing.expectEqual(@as(i8, 0), @as(i8, @bitCast(blocks[4])));
    const quarter = @as(f32, 0.25) / @as(f32, scale);
    try std.testing.expectEqual(@as(i8, @intFromFloat(@round(quarter))), @as(i8, @bitCast(blocks[5])));
    var zero: [64]u8 = @splat(0);
    try quantizeQ8Blocks(&zero, &blocks);
    const zero_blocks: [34]u8 = @splat(0);
    try std.testing.expectEqualSlices(u8, &zero_blocks, &blocks);
    try std.testing.expectError(error.InvalidShape, quantizeQ8Blocks(input[0..62], blocks[0..34]));
}

test "Inkling attention weights transpose BF16 without changing bits" {
    try built_architectures.skipUnless(.inkling2);
    const input = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    const got = try transposeRelative(std.testing.allocator, &input, 2, 3);
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualSlices(u8, &.{ 1, 2, 7, 8, 3, 4, 9, 10, 5, 6, 11, 12 }, got);
    try std.testing.expectError(error.InvalidShape, transposeRelative(std.testing.allocator, &input, 3, 3));
}

const built_architectures = @import("built.zig");
