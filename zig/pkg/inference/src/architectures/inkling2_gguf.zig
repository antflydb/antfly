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

//! Map the released Inkling 2 Mini GGUF tensors to the native decoder and vision layouts.
const std = @import("std");
const checkpoint = @import("inkling2_checkpoint.zig");
const c_file = @import("../util/c_file.zig");
const attention = @import("inkling2_attention_weights.zig");
const gguf = @import("../gguf/root.zig");

const block_width = 64;
const block_bytes = 36;
const subblock_width = 16;
const unit_denominator: [1]f32 = .{1};

pub const Projection = struct {
    allocator: std.mem.Allocator,
    values: []u8,
    scales: []u8,
    // Borrows the mapped GGUF tensor until the weights have been uploaded.
    outer_scale: ?[]const u8,

    pub fn deinit(self: *Projection) void {
        self.allocator.free(self.values);
        self.allocator.free(self.scales);
    }

    pub fn weights(self: *const Projection) checkpoint.ExpertWeights {
        return .{
            .format = if (self.outer_scale != null) .nvfp4 else .q8_0,
            .weights = self.values,
            .block_scales = self.scales,
            .outer_amax = self.outer_scale,
            .outer_denominator = if (self.outer_scale != null) std.mem.asBytes(&unit_denominator) else null,
        };
    }
};

pub const Reader = struct {
    allocator: std.mem.Allocator,
    mapped: c_file.MmapRegion,
    file: gguf.format.File,

    pub fn open(allocator: std.mem.Allocator, path: []const u8) !Reader {
        return openArchitecture(allocator, path, checkpoint.architecture);
    }

    pub fn openArchitecture(allocator: std.mem.Allocator, path: []const u8, architecture: []const u8) !Reader {
        var mapped = try c_file.MmapRegion.init(allocator, path);
        errdefer mapped.deinit();
        var parsed = try gguf.format.parseWithExternalTokenizer(allocator, mapped.data);
        errdefer parsed.deinit(allocator);
        try gguf.format.validateTensorDataRanges(&parsed, mapped.data.len);
        const metadata = gguf.metadata.View.init(&parsed);
        const arch = metadata.getString("general.architecture") orelse return error.UnsupportedInkling2Checkpoint;
        if (!std.mem.eql(u8, arch, architecture))
            return error.UnsupportedInkling2Checkpoint;
        return .{ .allocator = allocator, .mapped = mapped, .file = parsed };
    }

    pub fn deinit(self: *Reader) void {
        self.file.deinit(self.allocator);
        self.mapped.deinit();
    }

    pub fn tensor(self: *const Reader, name: []const u8, dtype: gguf.tensor_types.KnownTensorType, dimensions: []const u64) ![]const u8 {
        const expected: gguf.tensor_types.TensorType = .{ .known = dtype };
        for (self.file.tensors) |entry| {
            if (!std.mem.eql(u8, entry.name, name)) continue;
            if (!entry.tensor_type.eql(expected) or !std.mem.eql(u64, entry.dimensions, dimensions))
                return error.UnsupportedInkling2Checkpoint;
            const size = gguf.tensor_types.byteLen(expected, dimensions) orelse return error.UnsupportedInkling2Checkpoint;
            const offset = std.math.cast(usize, entry.data_offset) orelse return error.UnsupportedInkling2Checkpoint;
            const length = std.math.cast(usize, size) orelse return error.UnsupportedInkling2Checkpoint;
            if (offset > self.mapped.data.len or length > self.mapped.data.len - offset) return error.TruncatedTensorData;
            return self.mapped.data[offset..][0..length];
        }
        return error.MissingInkling2Weight;
    }

    /// Return BF16 bytes in GGUF storage order, borrowing an already-BF16 tensor.
    pub fn bf16(self: *const Reader, a: std.mem.Allocator, name: []const u8, dimensions: []const u64) ![]const u8 {
        for (self.file.tensors) |entry| {
            if (!std.mem.eql(u8, entry.name, name)) continue;
            const dtype = switch (entry.tensor_type) {
                .known => |kind| kind,
                else => return error.UnsupportedInkling2Checkpoint,
            };
            const raw = try self.tensor(name, dtype, dimensions);
            if (dtype == .BF16) return raw;
            if (dtype == .Q8_0 and (dimensions.len == 0 or dimensions[0] % 32 != 0))
                return error.UnsupportedInkling2Checkpoint;
            var count: usize = 1;
            for (dimensions) |dim| count = try std.math.mul(usize, count, @intCast(dim));
            const output = try a.alloc(u16, count);
            errdefer a.free(output);
            switch (dtype) {
                .F32 => for (output, 0..) |*word, i| {
                    word.* = toBf16(@bitCast(std.mem.readInt(u32, raw[i * 4 ..][0..4], .little)));
                },
                .Q8_0 => for (0..count / 32) |block| {
                    const data = raw[block * 34 ..][0..34];
                    const scale: f16 = @bitCast(std.mem.readInt(u16, data[0..2], .little));
                    for (output[block * 32 ..][0..32], data[2..]) |*word, byte| {
                        const value: i8 = @bitCast(byte);
                        word.* = toBf16(@as(f32, scale) * @as(f32, @floatFromInt(value)));
                    }
                },
                else => return error.UnsupportedInkling2Checkpoint,
            }
            return std.mem.sliceAsBytes(output);
        }
        return error.MissingInkling2Weight;
    }

    pub fn projection(self: *const Reader, layer: usize, kind: checkpoint.Projection, text: checkpoint.TextConfig) !Projection {
        if (layer >= checkpoint.layer_count) return error.InvalidInkling2Layer;
        const nvfp4 = layer < checkpoint.nvfp4_layers;
        const width: usize = if (nvfp4) block_width else 32;
        const encoded_bytes: usize = if (nvfp4) block_bytes else 34;
        const is_gate_up = kind == .w13;
        const input: usize = if (is_gate_up) text.hidden_size else text.intermediate_size;
        const output: usize = if (is_gate_up) @as(usize, text.intermediate_size) * 2 else text.hidden_size;
        const experts: usize = text.n_routed_experts;
        if (input == 0 or input % width != 0 or output == 0 or experts == 0)
            return error.UnsupportedInkling2Checkpoint;
        const key = if (is_gate_up) "ffn_gate_up_exps" else "ffn_down_exps";
        var name: [80]u8 = undefined;
        const raw = try self.tensor(try std.fmt.bufPrint(&name, "blk.{d}.{s}.weight", .{ layer, key }), if (nvfp4) .NVFP4 else .Q8_0, &.{ input, output, experts });
        const outer_scale = if (nvfp4) try self.tensor(try std.fmt.bufPrint(&name, "blk.{d}.{s}.scale", .{ layer, key }), .F32, &.{experts}) else null;
        if (outer_scale) |scales| {
            for (0..experts) |expert| {
                const scale: f32 = @bitCast(std.mem.readInt(u32, scales[expert * 4 ..][0..4], .little));
                if (scale < 0 or !std.math.isFinite(scale)) return error.UnsupportedInkling2Checkpoint;
            }
        }
        const format: checkpoint.ExpertFormat = if (nvfp4) .nvfp4 else .q8_0;
        const row = try format.row(input);
        const all_rows = try std.math.mul(usize, output, experts);
        const values = try self.allocator.alloc(u8, try std.math.mul(usize, all_rows, row.values_bytes));
        errdefer self.allocator.free(values);
        const scales = try self.allocator.alloc(u8, try std.math.mul(usize, all_rows, row.scales_bytes));
        errdefer self.allocator.free(scales);
        const blocks = input / width;
        for (0..all_rows) |source_row| {
            const column = source_row % output;
            // GGUF has contiguous gate and up planes. The Inkling activation
            // kernel consumes adjacent gate/up pairs within each expert.
            const row_in_expert = if (is_gate_up)
                (column % (output / 2)) * 2 + column / (output / 2)
            else
                column;
            const destination_row = source_row - column + row_in_expert;
            for (0..blocks) |block| {
                const data = raw[(source_row * blocks + block) * encoded_bytes ..][0..encoded_bytes];
                const scale_bytes = row.scales_bytes / blocks;
                const dest_values = values[destination_row * row.values_bytes + block * 32 ..][0..32];
                const dest_scales = scales[destination_row * row.scales_bytes + block * scale_bytes ..][0..scale_bytes];
                if (nvfp4) {
                    try splitBlock(data[0..block_bytes], dest_values, dest_scales[0..4]);
                } else {
                    @memcpy(dest_scales, data[0..2]);
                    @memcpy(dest_values, data[2..]);
                }
            }
        }
        return .{ .allocator = self.allocator, .values = values, .scales = scales, .outer_scale = outer_scale };
    }
};

pub const LoadStorage = struct {
    expansion_bytes: usize = 0,
    staging_bytes: usize = 0,
};

/// Size the BF16 expansions and the largest conversion held by the uploader.
pub fn loadStorage(a: std.mem.Allocator, path: []const u8) !LoadStorage {
    var mapped = try c_file.MmapRegion.init(a, path);
    defer mapped.deinit();
    mapped.preserveFileCacheOnDeinit();
    var file = try gguf.format.parseStructure(a, mapped.data);
    defer file.deinit(a);
    var result: LoadStorage = .{};
    var largest_expert: usize = 0;
    var second_expert: usize = 0;
    for (file.tensors) |entry| {
        if (entry.dimensions.len == 3 and
            (entry.tensor_type.eql(.{ .known = .Q8_0 }) or entry.tensor_type.eql(.{ .known = .NVFP4 })))
        {
            // The adapter holds one gate/up and down pair. Splitting their
            // packed values from the scales preserves the encoded byte size.
            const encoded = gguf.tensor_types.byteLen(entry.tensor_type, entry.dimensions) orelse return error.InvalidShape;
            const size = std.math.cast(usize, encoded) orelse return error.InvalidShape;
            if (size >= largest_expert) {
                second_expert = largest_expert;
                largest_expert = size;
            } else second_expert = @max(second_expert, size);
        }
        const is_q8 = entry.tensor_type.eql(.{ .known = .Q8_0 });
        const is_f32 = entry.tensor_type.eql(.{ .known = .F32 });
        if (!(is_q8 and entry.dimensions.len == 2) and !is_f32) continue;
        var count: usize = 1;
        for (entry.dimensions) |dim|
            count = try std.math.mul(usize, count, std.math.cast(usize, dim) orelse return error.InvalidShape);
        const converted = try std.math.mul(usize, count, @sizeOf(u16));
        // Patch filters need a second buffer during the CHW-to-HWC reorder.
        const staging = if (std.mem.eql(u8, entry.name, "v.patch_embd.weight"))
            try std.math.mul(usize, converted, 2)
        else
            converted;
        result.staging_bytes = @max(result.staging_bytes, staging);
        if (is_q8) {
            // Two BF16 bytes replace 34 encoded bytes per 32 values.
            const extra = try std.math.mul(usize, count / 32, 30);
            result.expansion_bytes = try std.math.add(usize, result.expansion_bytes, extra);
        }
    }
    const experts = try std.math.add(usize, largest_expert, second_expert);
    result.staging_bytes = @max(result.staging_bytes, experts);
    return result;
}

pub const Model = struct {
    reader: Reader,
    text: checkpoint.TextConfig,
    eos: u32,

    pub fn open(a: std.mem.Allocator, path: []const u8) !Model {
        var reader = try Reader.open(a, path);
        errdefer reader.deinit();
        const meta = gguf.metadata.View.init(&reader.file);
        const pattern = meta.find("inkling2_loop.attention.sliding_window_pattern") orelse return error.UnsupportedInkling2Checkpoint;
        if (pattern.value != .array or pattern.value.array.values.len != checkpoint.layer_count)
            return error.UnsupportedInkling2Checkpoint;
        var local: [20]u8 = undefined;
        var count: usize = 0;
        for (pattern.value.array.values, 0..) |entry, layer| {
            if (entry != .bool_) return error.UnsupportedInkling2Checkpoint;
            if (!entry.bool_) continue;
            if (count == local.len) return error.UnsupportedInkling2Checkpoint;
            local[count] = @intCast(layer);
            count += 1;
        }
        if (count != local.len) return error.UnsupportedInkling2Checkpoint;
        const eos = meta.getU64("tokenizer.ggml.eos_token_id") orelse return error.UnsupportedInkling2Checkpoint;
        if (meta.getBool("inkling2_loop.loop.varying") != false) return error.UnsupportedInkling2Checkpoint;
        const text: checkpoint.TextConfig = .{
            .model_type = "inkling2_loop_text",
            .model_max_length = try integer(u32, meta, "context_length"),
            .hidden_size = try integer(u16, meta, "embedding_length"),
            .num_hidden_layers = try integer(u8, meta, "block_count"),
            .vocab_size = try integer(u32, meta, "vocab_size"),
            .unpadded_vocab_size = try integer(u32, meta, "vocab_size_unpadded"),
            .num_attention_heads = try integer(u8, meta, "attention.head_count"),
            .num_key_value_heads = try integer(u8, meta, "attention.head_count_kv"),
            .head_dim = try integer(u16, meta, "attention.key_length"),
            .d_rel = try integer(u16, meta, "attention.relative_length"),
            .rel_extent = try integer(u16, meta, "attention.relative_extent"),
            .q_bias = false,
            .o_bias = false,
            .log_scaling_n_floor = try integer(u32, meta, "attention.log_scale_floor"),
            .log_scaling_alpha = try scalar(meta, "attention.log_scale_alpha"),
            .rms_norm_eps = try scalar(meta, "attention.layer_norm_rms_epsilon"),
            .use_value_norm_no_gamma = true,
            .qk_l2_clip_threshold = try scalar(meta, "attention.qk_clip"),
            .rel_l2_clip_threshold = try scalar(meta, "attention.relative_clip"),
            .local_layer_ids = local,
            .sconv_kernel_size = try integer(u8, meta, "shortconv.l_cache"),
            .final_logit_softcapping = try scalar(meta, "final_logit_softcapping"),
            .swa_head_dim = try integer(u16, meta, "attention.key_length_swa"),
            .swa_num_attention_heads = try integer(u8, meta, "attention.head_count"),
            .swa_num_key_value_heads = try integer(u8, meta, "attention.head_count_kv"),
            .sliding_window_size = try integer(u16, meta, "attention.sliding_window"),
            .n_layers_per_attn_res_block = try integer(u8, meta, "attn_res.block_size"),
            .attn_res_normalize_values = true,
            .n_routed_experts = try integer(u16, meta, "expert_count"),
            .num_experts_per_tok = try integer(u8, meta, "expert_used_count"),
            .n_shared_experts = 0,
            .intermediate_size = try integer(u16, meta, "expert_feed_forward_length"),
            .mlp_gate_softcap = try scalar(meta, "activation.situ_beta"),
            .mlp_up_softcap = try scalar(meta, "activation.situ_linear_beta"),
            .route_scale = try scalar(meta, "expert_weights_scale"),
            .use_gate_bias = true,
            .loop_config = .{
                .core_start = try integer(u8, meta, "loop.start"),
                .core_end = try integer(u8, meta, "loop.end"),
                .num_passes = try integer(u8, meta, "loop.count"),
                .gate_rank = try integer(u16, meta, "loop.gate_rank"),
                .is_varloop = false,
            },
        };
        _ = try checkpoint.compileVisits(text);
        if (eos >= text.unpadded_vocab_size) return error.UnsupportedInkling2Checkpoint;
        return .{ .reader = reader, .text = text, .eos = @intCast(eos) };
    }

    pub fn deinit(self: *Model) void {
        self.reader.deinit();
    }

    fn integer(comptime T: type, meta: gguf.metadata.View, comptime key: []const u8) !T {
        const entry = meta.find("inkling2_loop." ++ key) orelse return error.UnsupportedInkling2Checkpoint;
        if (entry.value == .array) {
            const items = entry.value.array.values;
            if (items.len != checkpoint.layer_count) return error.UnsupportedInkling2Checkpoint;
            const first = try unsigned(T, items[0]);
            for (items[1..]) |item| {
                if (try unsigned(T, item) != first) return error.UnsupportedInkling2Checkpoint;
            }
            return first;
        }
        return unsigned(T, entry.value);
    }

    fn unsigned(comptime T: type, value: gguf.format.MetadataValue) !T {
        return switch (value) {
            .u32 => |n| std.math.cast(T, n) orelse error.UnsupportedInkling2Checkpoint,
            .i32 => |n| std.math.cast(T, n) orelse error.UnsupportedInkling2Checkpoint,
            else => error.UnsupportedInkling2Checkpoint,
        };
    }

    fn scalar(meta: gguf.metadata.View, comptime key: []const u8) !f32 {
        return meta.getF32("inkling2_loop." ++ key) orelse error.UnsupportedInkling2Checkpoint;
    }

    pub fn layerBf16(self: *const Model, a: std.mem.Allocator, layer: usize, suffix: []const u8, dims: []const u64) ![]const u8 {
        var name: [96]u8 = undefined;
        return self.reader.bf16(a, try std.fmt.bufPrint(&name, "blk.{d}.{s}", .{ layer, suffix }), dims);
    }

    fn layerF32(self: *const Model, layer: usize, suffix: []const u8, dims: []const u64) ![]const u8 {
        var name: [96]u8 = undefined;
        return self.reader.tensor(try std.fmt.bufPrint(&name, "blk.{d}.{s}", .{ layer, suffix }), .F32, dims);
    }

    pub fn endpoint(self: *const Model, a: std.mem.Allocator, index: usize) ![]const u8 {
        const text = self.text;
        const w = text.hidden_size;
        return switch (index) {
            0 => self.reader.bf16(a, "token_embd.weight", &.{ w, text.vocab_size }),
            1 => self.reader.bf16(a, "token_embd_norm.weight", &.{w}),
            2 => self.reader.tensor("output_res_query.weight", .F32, &.{w}),
            3 => self.reader.bf16(a, "output_norm.weight", &.{w}),
            4 => self.reader.bf16(a, "output.weight", &.{ w, text.vocab_size }),
            else => unreachable,
        };
    }

    pub fn attentionWeight(self: *const Model, a: std.mem.Allocator, layer: usize, key: attention.Weight, local: bool) ![]const u8 {
        const text = self.text;
        const suffix: []const u8 = switch (key) {
            .q => "attn_q.weight",
            .k => "attn_k.weight",
            .v => "attn_v.weight",
            .r => "attn_rel.weight",
            .sink => "attn_sink_proj.weight",
            .gate => "attn_gate.weight",
            .out => "attn_output.weight",
            .q_scale => "attn_q_clip.weight",
            .r_scale => "attn_rel_clip.weight",
            .k_taps => "attn_k_conv.weight",
            .v_taps => "attn_v_conv.weight",
            .k_dynamic => "attn_k_conv_proj.weight",
            .v_dynamic => "attn_v_conv_proj.weight",
            .relative_basis => "attn_rel_bias.weight",
        };
        const taps = text.sconv_kernel_size;
        const kv_width = @as(u64, text.num_key_value_heads) * text.head_dim;
        const dims: [2]u64 = switch (key) {
            .out => .{ attention.projectionWidth(text, .q), text.hidden_size },
            .q_scale => .{ text.head_dim, text.num_attention_heads },
            .r_scale => .{ text.d_rel, text.num_attention_heads },
            .k_taps, .v_taps => .{ taps, kv_width },
            .relative_basis => .{ text.d_rel, text.rel_extent },
            else => .{ text.hidden_size, attention.projectionWidth(text, key) },
        };
        const bytes = try self.layerBf16(a, layer, suffix, &dims);
        if ((key == .k_taps or key == .v_taps) and !local) {
            const restored = try a.alloc(u8, bytes.len);
            for (0..taps) |tap| {
                for (0..kv_width) |channel| {
                    const from = 2 * (channel * taps + taps - 1 - tap);
                    const to = 2 * (tap * kv_width + channel);
                    @memcpy(restored[to..][0..2], bytes[from..][0..2]);
                }
            }
            return restored;
        }
        return bytes;
    }

    pub fn residualWeight(self: *const Model, a: std.mem.Allocator, layer: usize, local: bool, key: checkpoint.ResidualWeight) !?[]const u8 {
        const text = self.text;
        const w = text.hidden_size;
        const taps = text.sconv_kernel_size;
        return switch (key) {
            .q_norm => try self.layerBf16(a, layer, if (local) "attn_norm.weight" else "attn_q_inp_norm.weight", &.{w}),
            .k_norm => if (local) null else try self.layerBf16(a, layer, "attn_k_inp_norm.weight", &.{w}),
            .v_norm => if (local) null else try self.layerBf16(a, layer, "attn_v_inp_norm.weight", &.{w}),
            .mlp_norm => try self.layerBf16(a, layer, "ffn_norm.weight", &.{w}),
            .attn_taps => try self.layerBf16(a, layer, "attn_post_conv.weight", &.{ taps, w }),
            .mlp_taps => try self.layerBf16(a, layer, "ffn_post_conv.weight", &.{ taps, w }),
            .attn_query => if (layer == 0) null else try self.layerF32(layer, "attn_res_query.weight", if (local) &.{w} else &.{ w, 3 }),
            .mlp_query => try self.layerF32(layer, "ffn_res_query.weight", &.{w}),
        };
    }

    pub fn router(self: *const Model, a: std.mem.Allocator, layer: usize) !checkpoint.RouterWeights {
        const text = self.text;
        return .{
            .weight = try self.layerBf16(a, layer, "ffn_gate_inp.weight", &.{ text.hidden_size, text.n_routed_experts }),
            .bias = try self.layerF32(layer, "exp_probs_b.bias", &.{text.n_routed_experts}),
        };
    }

    pub fn controller(self: *const Model, a: std.mem.Allocator, layer: usize, stream: checkpoint.ControllerStream) !checkpoint.ControllerWeights {
        const prefix = switch (stream) {
            .attn => "q",
            .k => "k",
            .v => "v",
            .mlp => "ffn",
        };
        const text = self.text;
        const rank = text.loop_config.gate_rank;
        const w: u64 = text.hidden_size;
        var name: [64]u8 = undefined;
        return .{
            .down = try self.layerBf16(a, layer, try std.fmt.bufPrint(&name, "loop_{s}_ctrl_down.weight", .{prefix}), &.{ 2 * w, rank }),
            .gain = try self.layerBf16(a, layer, try std.fmt.bufPrint(&name, "loop_{s}_ctrl_gain.weight", .{prefix}), &.{ rank, w }),
            .forget = try self.layerBf16(a, layer, try std.fmt.bufPrint(&name, "loop_{s}_ctrl_forget.weight", .{prefix}), &.{ rank, w }),
        };
    }

    pub fn queryBank(self: *const Model, a: std.mem.Allocator, kv: bool) ![]const u8 {
        const text = self.text;
        const start = text.loop_config.core_start;
        const end = text.loop_config.core_end;
        const row_bytes = @as(usize, text.hidden_size) * @sizeOf(f32);
        const result = try a.alloc(u8, (end - start) * 2 * row_bytes);
        errdefer a.free(result);
        for (start..end, 0..) |layer, i| {
            const src = try self.layerF32(layer, "loop_msg_query.weight", &.{ text.hidden_size, 4 });
            const dest = result[i * row_bytes * 2 ..][0 .. row_bytes * 2];
            const first: usize = if (kv) 1 else 0;
            const second: usize = if (kv) 2 else 3;
            @memcpy(dest[0..row_bytes], src[first * row_bytes ..][0..row_bytes]);
            @memcpy(dest[row_bytes..], src[second * row_bytes ..][0..row_bytes]);
        }
        return result;
    }
};

fn toBf16(value: f32) u16 {
    const bits: u32 = @bitCast(value);
    if (std.math.isNan(value)) return @as(u16, @truncate(bits >> 16)) | 0x40;
    return @truncate((bits +% (0x7fff + ((bits >> 16) & 1))) >> 16);
}

fn splitBlock(block_data: *const [block_bytes]u8, values: *[32]u8, scales: *[4]u8) !void {
    for (0..4) |sub| {
        const scale = block_data[sub];
        if (scale >= 0x80) return error.UnsupportedInkling2Checkpoint;
        scales[sub] = if (scale == 0x7f) 0 else scale;
        const src = block_data[4 + sub * 8 ..][0..8];
        const dst = values[sub * 8 ..][0..8];
        for (0..4) |i| {
            const even = src[2 * i];
            const odd = src[2 * i + 1];
            dst[i] = (even & 0x0f) | (odd << 4);
            dst[i + 4] = (even >> 4) | (odd & 0xf0);
        }
    }
}

test "Inkling GGUF NVFP4 split blocks retain the decoded weights" {
    var block_data: [block_bytes]u8 = undefined;
    block_data[0..4].* = .{ 0x01, 0x38, 0x7e, 0x7f };
    for (block_data[4..], 0..) |*byte, i| byte.* = @truncate(i * 29);
    var reference: [block_width]f32 = undefined;
    try gguf.quant_codec.dequantizeToFloat32(.{ .known = .NVFP4 }, &block_data, &reference);
    var values: [32]u8 = undefined;
    var scales: [4]u8 = undefined;
    try splitBlock(&block_data, &values, &scales);
    for (reference, 0..) |expected, index| {
        const nibble: u4 = @truncate(values[index / 2] >> @as(u3, @intCast(4 * (index % 2))));
        const magnitude: f32 = @floatFromInt(gguf.quant_codec.mxfp4_values[nibble]);
        const scaled = magnitude * gguf.quant_codec.decodeUE4M3Half(scales[index / subblock_width]);
        try std.testing.expectEqual(expected, scaled);
    }
    block_data[0] = 0x80;
    try std.testing.expectError(error.UnsupportedInkling2Checkpoint, splitBlock(&block_data, &values, &scales));
}
