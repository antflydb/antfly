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

const std = @import("std");
const config = @import("laya_config.zig");
pub const QuestionType = config.QuestionType;
pub const max_options = config.max_options;
pub const max_packed_options = config.max_packed_options;
pub const max_packed_len_limit = config.max_packed_len_limit;
pub const max_fuse_layers = config.max_fuse_layers;
pub const PackingMode = config.PackingMode;
pub const TwoStage = config.TwoStage;
pub const Packing = config.Packing;
pub const WeightQuantization = config.WeightQuantization;
pub const quantizedLinear = config.quantizedLinear;
pub const DecisionHead = config.DecisionHead;
pub const Format = config.Format;
pub const Config = config.Config;

/// Validate the complete source checkpoint before a backend can execute it.
/// Initial support intentionally accepts one dense safetensors artifact.
pub fn validateWeights(store: @import("tensor_store.zig").TensorStore, cfg: Config, encoder: anytype) !void {
    const reader = store.singleSafetensorsReader() orelse return error.UnsupportedLayaArtifact;
    return validateReader(reader, cfg, encoder);
}

pub fn validateReader(reader: *const @import("safetensors.zig").MMapReader, cfg: Config, encoder: anytype) !void {
    return validateTensorInventory(reader, cfg, encoder);
}

/// Shared inventory checks for native readers and browser-owned tensor metadata.
pub fn validateTensorInventory(reader: anytype, cfg: Config, encoder: anytype) !void {
    const Validator = struct {
        source: @TypeOf(reader),

        pub fn tensor(self: @This(), name: []const u8, shape: []const i64) !void {
            const meta = self.source.header.tensors.get(name) orelse return error.InvalidLayaWeights;
            if (!std.mem.eql(i64, meta.shape, shape)) return error.InvalidLayaWeights;
            switch (meta.dtype) {
                .f32, .f16, .bf16 => {},
                else => return error.InvalidLayaWeights,
            }
        }
    };
    return visitTensorInventory(Validator{ .source = reader }, cfg, encoder);
}

/// The actual checkpoint roles, shared by validation and cold physical planning.
/// Visitors borrow names and shapes only for the synchronous callback.
pub fn visitTensorInventory(visitor: anytype, cfg: Config, encoder: anytype) !void {
    const Check = struct {
        fn tensor(r: @TypeOf(visitor), name: []const u8, shape: []const i64) !void {
            try r.tensor(name, shape);
        }
        fn pair(r: @TypeOf(visitor), prefix: []const u8, input: i64, output: i64) !void {
            var buf: [256]u8 = undefined;
            try tensor(r, try std.fmt.bufPrint(&buf, "{s}.weight", .{prefix}), &.{ output, input });
            try tensor(r, try std.fmt.bufPrint(&buf, "{s}.bias", .{prefix}), &.{output});
        }
        fn norm(r: @TypeOf(visitor), prefix: []const u8, dim: i64, bias: bool) !void {
            var buf: [256]u8 = undefined;
            try tensor(r, try std.fmt.bufPrint(&buf, "{s}.weight", .{prefix}), &.{dim});
            if (bias) try tensor(r, try std.fmt.bufPrint(&buf, "{s}.bias", .{prefix}), &.{dim});
        }
    };
    const d: i64 = encoder.hidden_size;
    const f: i64 = encoder.intermediate_size;
    try Check.tensor(visitor, "encoder.embeddings.tok_embeddings.weight", &.{ encoder.vocab_size, d });
    try Check.norm(visitor, "encoder.embeddings.norm", d, false);
    try Check.norm(visitor, "encoder.final_norm", d, false);
    var name: [128]u8 = undefined;
    for (0..encoder.num_hidden_layers) |layer| {
        if (layer > 0) try Check.norm(visitor, try std.fmt.bufPrint(&name, "encoder.layers.{d}.attn_norm", .{layer}), d, false);
        try Check.norm(visitor, try std.fmt.bufPrint(&name, "encoder.layers.{d}.mlp_norm", .{layer}), d, false);
        try Check.tensor(visitor, try std.fmt.bufPrint(&name, "encoder.layers.{d}.attn.Wqkv.weight", .{layer}), &.{ d * 3, d });
        try Check.tensor(visitor, try std.fmt.bufPrint(&name, "encoder.layers.{d}.attn.Wo.weight", .{layer}), &.{ d, d });
        try Check.tensor(visitor, try std.fmt.bufPrint(&name, "encoder.layers.{d}.mlp.Wi.weight", .{layer}), &.{ f * 2, d });
        try Check.tensor(visitor, try std.fmt.bufPrint(&name, "encoder.layers.{d}.mlp.Wo.weight", .{layer}), &.{ d, f });
    }
    if (cfg.format == .opendecider) {
        try Check.pair(visitor, "scorer.0", d, d);
        try Check.norm(visitor, "scorer.2", d, true);
        try Check.pair(visitor, "scorer.3", d, 1);
        return;
    }
    try Check.tensor(visitor, "type_emb.weight", &.{ 3, d });
    try Check.norm(visitor, "scorer.0", d, true);
    try Check.pair(visitor, "scorer.1", d, d);
    try Check.pair(visitor, "scorer.3", d, 1);
    if (cfg.decision_head == .pointer) {
        try Check.norm(visitor, "pointer.norm", d, true);
        try Check.pair(visitor, "pointer.q", d, @intCast(cfg.pointer_dim));
        try Check.pair(visitor, "pointer.k", d, @intCast(cfg.pointer_dim));
    }
    try Check.pair(visitor, "act_head.0", d + 4, 256);
    try Check.pair(visitor, "act_head.2", 256, @intCast(cfg.n_act));
    for (0..cfg.head_layers) |layer| {
        try Check.tensor(visitor, try std.fmt.bufPrint(&name, "head.layers.{d}.self_attn.in_proj_weight", .{layer}), &.{ d * 3, d });
        try Check.tensor(visitor, try std.fmt.bufPrint(&name, "head.layers.{d}.self_attn.in_proj_bias", .{layer}), &.{d * 3});
        try Check.pair(visitor, try std.fmt.bufPrint(&name, "head.layers.{d}.self_attn.out_proj", .{layer}), d, d);
        try Check.pair(visitor, try std.fmt.bufPrint(&name, "head.layers.{d}.linear1", .{layer}), d, d * 4);
        try Check.pair(visitor, try std.fmt.bufPrint(&name, "head.layers.{d}.linear2", .{layer}), d * 4, d);
        try Check.norm(visitor, try std.fmt.bufPrint(&name, "head.layers.{d}.norm1", .{layer}), d, true);
        try Check.norm(visitor, try std.fmt.bufPrint(&name, "head.layers.{d}.norm2", .{layer}), d, true);
    }
}

/// One synchronous dequantization span reused by the unpacked encoder/head.
/// This is a MAX over the same reachable checkpoint roles, never a layer sum.
/// Actual receiver/storage attestation remains the caller's responsibility.
pub const MatrixScratchGeometry = @import("../ops/kernel_descriptor.zig").NativeMatrixScratchGeometry;
pub const MatrixScratchWork = struct {
    encoder: bool,
    head: bool,
};

/// SAME checkpoint inventory; only actual positive-work transformer phases
/// contribute a Q8 dequantization matrix. Scorer/action/pointer are F32.
pub fn visitMatrixScratchRoles(visitor: anytype, cfg: Config, encoder: anytype, work: MatrixScratchWork) !void {
    const Selected = struct {
        target: @TypeOf(visitor),
        work: MatrixScratchWork,
        pub fn tensor(self: *@This(), name: []const u8, shape: []const i64) !void {
            if (!quantizedLinear(name)) return;
            if (std.mem.startsWith(u8, name, "encoder.layers.") and !self.work.encoder) return;
            if (std.mem.startsWith(u8, name, "head.layers.") and !self.work.head) return;
            try self.target.tensor(name, shape);
        }
    };
    var selected = Selected{ .target = visitor, .work = work };
    try visitTensorInventory(&selected, cfg, encoder);
}

/// Byte geometry follows selected original matrix layouts, independent of row
/// count. The caller proves positive work before declaring or using this MAX.
pub fn selectedMatrixScratchGeometry(cfg: Config, encoder: anytype, work: MatrixScratchWork) !?MatrixScratchGeometry {
    if (cfg.weight_quantization != .q8_0 or encoder.lora_rank != 0 or encoder.checkpoint_layout != .huggingface_fused_qkv_no_bias or encoder.hidden_size < 64 or encoder.hidden_size % 64 != 0 or encoder.num_hidden_layers == 0 or (!work.encoder and !work.head)) return null;
    const Count = struct {
        value: MatrixScratchGeometry = .{},
        pub fn tensor(self: *@This(), name: []const u8, shape: []const i64) !void {
            if (!quantizedLinear(name)) return;
            if (shape.len != 2 or shape[0] <= 0 or shape[1] <= 0) return error.InvalidLayaWeights;
            const rows = std.math.cast(usize, shape[0]) orelse return error.ResourceLimitExceeded;
            const columns = std.math.cast(usize, shape[1]) orelse return error.ResourceLimitExceeded;
            const elements = std.math.mul(usize, rows, columns) catch return error.ResourceLimitExceeded;
            const bytes = std.math.mul(usize, elements, @sizeOf(f32)) catch return error.ResourceLimitExceeded;
            self.value.bytes = @max(self.value.bytes, bytes);
            self.value.matrix_roles = std.math.add(usize, self.value.matrix_roles, 1) catch return error.ResourceLimitExceeded;
        }
    };
    var count = Count{};
    try visitMatrixScratchRoles(&count, cfg, encoder, work);
    return if (count.value.bytes == 0) null else count.value;
}

pub fn unpackedMatrixScratchGeometry(cfg: Config, encoder: anytype, batch: usize, sequence: usize) !?MatrixScratchGeometry {
    if (cfg.packing.enabled() or batch == 0 or sequence == 0 or sequence > cfg.max_len) return null;
    return selectedMatrixScratchGeometry(cfg, encoder, .{ .encoder = true, .head = true });
}

test "laya unpacked matrix MAX uses actual checkpoint roles and positive work" {
    const encoder = @import("../architectures/modern_bert_config.zig").Config{
        .hidden_size = 64,
        .intermediate_size = 192,
        .num_hidden_layers = 2,
        .num_attention_heads = 4,
        .checkpoint_layout = .huggingface_fused_qkv_no_bias,
    };
    var cfg = Config{ .weight_quantization = .q8_0, .head_layers = 2 };
    const selected = (try unpackedMatrixScratchGeometry(cfg, encoder, 1, 3)).?;
    try std.testing.expectEqual(@as(usize, 16), selected.matrix_roles);
    try std.testing.expectEqual(@as(usize, 2 * 192 * 64 * 4), selected.bytes);
    try std.testing.expectEqualDeep(selected, (try unpackedMatrixScratchGeometry(cfg, encoder, 8, 512)).?);
    try std.testing.expectEqual(@as(?MatrixScratchGeometry, null), try unpackedMatrixScratchGeometry(cfg, encoder, 0, 3));
    try std.testing.expectEqual(@as(?MatrixScratchGeometry, null), try unpackedMatrixScratchGeometry(cfg, encoder, 1, 0));
    cfg.format = .opendecider;
    cfg.head_layers = 0;
    try std.testing.expectEqual(@as(usize, 8), (try unpackedMatrixScratchGeometry(cfg, encoder, 1, 3)).?.matrix_roles);
    cfg.weight_quantization = .none;
    try std.testing.expectEqual(@as(?MatrixScratchGeometry, null), try unpackedMatrixScratchGeometry(cfg, encoder, 1, 3));
    cfg.weight_quantization = .q8_0;
    cfg.packing.mode = .question;
    try std.testing.expectEqual(@as(?MatrixScratchGeometry, null), try unpackedMatrixScratchGeometry(cfg, encoder, 1, 3));
}

test "laya weight quantization covers encoder and head linears only" {
    for ([_][]const u8{ "encoder.layers.0.attn.Wqkv.weight", "encoder.layers.27.mlp.Wo.weight", "head.layers.1.self_attn.in_proj_weight", "head.layers.0.linear2.weight" }) |name|
        try std.testing.expect(quantizedLinear(name));
    for ([_][]const u8{ "encoder.embeddings.tok_embeddings.weight", "encoder.layers.0.mlp_norm.weight", "head.layers.0.self_attn.in_proj_bias", "head.layers.0.linear1.bias", "scorer.1.weight", "act_head.0.weight", "type_emb.weight" }) |name|
        try std.testing.expect(!quantizedLinear(name));
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, "{\"weight_quantization\":\"q8_0\"}", .{});
    defer parsed.deinit();
    try std.testing.expectEqual(WeightQuantization.q8_0, (try Config.parse(parsed.value)).weight_quantization);
    const bad = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, "{\"weight_quantization\":\"q4\"}", .{});
    defer bad.deinit();
    try std.testing.expectError(error.InvalidLayaConfig, Config.parse(bad.value));
}

test "laya selected packed MAX includes positive branch and head roles but no zero-work phase" {
    const encoder = @import("../architectures/modern_bert_config.zig").Config{
        .hidden_size = 64,
        .intermediate_size = 192,
        .num_hidden_layers = 2,
        .num_attention_heads = 4,
        .checkpoint_layout = .huggingface_fused_qkv_no_bias,
    };
    const cfg = Config{ .weight_quantization = .q8_0, .head_layers = 2, .packing = .{ .mode = .question } };
    const both = (try selectedMatrixScratchGeometry(cfg, encoder, .{ .encoder = true, .head = true })).?;
    const encoder_only = (try selectedMatrixScratchGeometry(cfg, encoder, .{ .encoder = true, .head = false })).?;
    const head_only = (try selectedMatrixScratchGeometry(cfg, encoder, .{ .encoder = false, .head = true })).?;
    try std.testing.expectEqual(@as(usize, 16), both.matrix_roles);
    try std.testing.expectEqual(@as(usize, 8), encoder_only.matrix_roles);
    try std.testing.expectEqual(@as(usize, 8), head_only.matrix_roles);
    try std.testing.expectEqual(@max(encoder_only.bytes, head_only.bytes), both.bytes);
    try std.testing.expectEqual(@as(?MatrixScratchGeometry, null), try selectedMatrixScratchGeometry(cfg, encoder, .{ .encoder = false, .head = false }));
    // Packed is no longer blanket-declined by the positive-work helper. Actual
    // seven-input validation and cache/full branch selection belong to adapter.
    try std.testing.expectEqual(@as(?MatrixScratchGeometry, null), try unpackedMatrixScratchGeometry(cfg, encoder, 1, 32));
}
