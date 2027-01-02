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

// NomicBERT encoder architecture using abstract ComputeBackend ops.
//
// `nomic-ai/nomic-embed-text-v1.5` uses a NomicBERT encoder rather than a
// conventional BERT block. Its HuggingFace checkpoint has no position table:
// it adds word and type embeddings, applies an embedding layer norm, then
// performs full split-half RoPE attention followed by post-norm SwiGLU blocks.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const plan_mod = @import("../plan/root.zig");

const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;

pub const Config = struct {
    vocab_size: u32 = 30528,
    hidden_size: u32 = 768,
    num_hidden_layers: u32 = 12,
    num_attention_heads: u32 = 12,
    intermediate_size: u32 = 3072,
    max_position_embeddings: u32 = 8192,
    type_vocab_size: u32 = 2,
    rope_theta: f32 = 1000.0,
    layer_norm_eps: f32 = 1e-12,
};

pub fn isNomicBertModel(model_type: []const u8) bool {
    return std.mem.eql(u8, model_type, "nomic_bert") or
        std.mem.eql(u8, model_type, "nomic-bert");
}

pub fn parseConfig(allocator: std.mem.Allocator, json_bytes: []const u8) !Config {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    const obj = parsed.value.object;
    var config = Config{};
    if (obj.get("vocab_size")) |value| config.vocab_size = jsonU32(value) orelse config.vocab_size;
    if (obj.get("hidden_size")) |value| config.hidden_size = jsonU32(value) orelse config.hidden_size;
    if (obj.get("n_embd")) |value| config.hidden_size = jsonU32(value) orelse config.hidden_size;
    if (obj.get("num_hidden_layers")) |value| config.num_hidden_layers = jsonU32(value) orelse config.num_hidden_layers;
    if (obj.get("n_layer")) |value| config.num_hidden_layers = jsonU32(value) orelse config.num_hidden_layers;
    if (obj.get("num_attention_heads")) |value| config.num_attention_heads = jsonU32(value) orelse config.num_attention_heads;
    if (obj.get("n_head")) |value| config.num_attention_heads = jsonU32(value) orelse config.num_attention_heads;
    if (obj.get("intermediate_size")) |value| config.intermediate_size = jsonU32(value) orelse config.intermediate_size;
    if (obj.get("n_inner")) |value| config.intermediate_size = jsonU32(value) orelse config.intermediate_size;
    if (obj.get("max_position_embeddings")) |value| config.max_position_embeddings = jsonU32(value) orelse config.max_position_embeddings;
    // Nomic Embed Text keeps GPT-2's `max_position_embeddings` training
    // horizon (2048) alongside its actual supported sequence limit (8192) in
    // `n_positions`. RoPE has no learned position table to constrain it, so
    // honor the latter when present.
    if (obj.get("n_positions")) |value| config.max_position_embeddings = jsonU32(value) orelse config.max_position_embeddings;
    if (obj.get("type_vocab_size")) |value| config.type_vocab_size = jsonU32(value) orelse config.type_vocab_size;
    if (obj.get("layer_norm_eps")) |value| config.layer_norm_eps = jsonF32(value) orelse config.layer_norm_eps;
    if (obj.get("layer_norm_epsilon")) |value| config.layer_norm_eps = jsonF32(value) orelse config.layer_norm_eps;
    if (obj.get("rotary_emb_base")) |value| config.rope_theta = jsonF32(value) orelse config.rope_theta;
    if (obj.get("rope_parameters")) |value| {
        if (value == .object) {
            if (value.object.get("rope_theta")) |theta| config.rope_theta = jsonF32(theta) orelse config.rope_theta;
        }
    }
    return config;
}

fn jsonU32(value: std.json.Value) ?u32 {
    return switch (value) {
        .integer => |integer| std.math.cast(u32, integer),
        else => null,
    };
}

fn jsonF32(value: std.json.Value) ?f32 {
    return switch (value) {
        .float => |float| @floatCast(float),
        .integer => |integer| @floatFromInt(integer),
        else => null,
    };
}

pub fn validateInputs(
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    token_type_ids: ?[]const i64,
    batch: usize,
    seq_len: usize,
) !usize {
    const hidden: usize = config.hidden_size;
    const intermediate: usize = config.intermediate_size;
    const heads: usize = config.num_attention_heads;
    if (batch == 0 or seq_len == 0 or seq_len > config.max_position_embeddings or
        hidden == 0 or intermediate == 0 or heads == 0 or hidden % heads != 0)
    {
        return error.InvalidShape;
    }
    const total = std.math.mul(usize, batch, seq_len) catch return error.InvalidShape;
    if (total > std.math.maxInt(i32) or input_ids.len != total or attention_mask.len != total) return error.InvalidShape;
    _ = std.math.mul(usize, total, hidden) catch return error.InvalidShape;
    _ = std.math.mul(usize, total, intermediate) catch return error.InvalidShape;
    for (input_ids) |token_id| if (token_id < 0 or token_id >= config.vocab_size) return error.InvalidTokenId;
    for (attention_mask) |value| if (value != 0 and value != 1) return error.InvalidAttentionMask;
    if (token_type_ids) |ids| {
        if (ids.len != total or config.type_vocab_size == 0) return error.InvalidShape;
        for (ids) |id| if (id < 0 or id >= config.type_vocab_size) return error.InvalidTokenTypeId;
    }
    return total;
}

pub fn forward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    token_type_ids: ?[]const i64,
    batch: usize,
    seq_len: usize,
) ![]f32 {
    const hidden = try forwardCT(cb, allocator, config, input_ids, attention_mask, token_type_ids, batch, seq_len);
    defer cb.free(hidden);
    return cb.toFloat32(hidden, allocator);
}

pub fn forwardCT(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    token_type_ids: ?[]const i64,
    batch: usize,
    seq_len: usize,
) !CT {
    const total = try validateInputs(config, input_ids, attention_mask, token_type_ids, batch, seq_len);
    var hidden = try embeddings(cb, allocator, config, input_ids, token_type_ids, total);
    errdefer cb.free(hidden);
    for (0..config.num_hidden_layers) |layer| {
        try cb.checkExecutionControl();
        const next = try encoderLayer(cb, config, hidden, attention_mask, batch, seq_len, layer);
        cb.free(hidden);
        hidden = next;
    }
    try cb.checkExecutionControl();
    return hidden;
}

/// The Nomic v1.5 embedding with the encoder through a plan over `cb` (regions
/// hidden, so the layers are plain ops and every call plans), its rows
/// detached back to `cb`, then the backend's masked mean and L2 norm over
/// them. Null when the forward reached an entry plans cannot represent or
/// `cb` has no masked-mean kernel; nothing has run on `cb` then.
pub fn forwardEmbeddingPlanned(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    cache: *plan_mod.Cache,
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    token_type_ids: ?[]const i64,
    batch: usize,
    seq_len: usize,
    normalize: bool,
) !?CT {
    if (cb.vtable.maskedMeanNormalize == null) return null;
    _ = try validateInputs(config, input_ids, attention_mask, token_type_ids, batch, seq_len);
    const Forward = struct {
        allocator: std.mem.Allocator,
        config: Config,
        input_ids: []const i64,
        attention_mask: []const i64,
        token_type_ids: ?[]const i64,
        batch: usize,
        seq_len: usize,

        pub fn run(f: @This(), backend: *ops.ComputeBackend) !CT {
            return forwardCT(backend, f.allocator, f.config, f.input_ids, f.attention_mask, f.token_type_ids, f.batch, f.seq_len);
        }
    };
    const encoder = Forward{ .allocator = allocator, .config = config, .input_ids = input_ids, .attention_mask = attention_mask, .token_type_ids = token_type_ids, .batch = batch, .seq_len = seq_len };
    const key = plan_mod.key("nomic_bert:encoder", &.{ batch, seq_len, @intFromBool(token_type_ids != null), config.hidden_size, config.num_hidden_layers });
    // A converted forward's options, with every projection weight dense:
    // the bias-free linears and the gated pair take the resident slots too,
    // where the backend's own `linearNoBias` copies each weight into a
    // request slot every forward (62 against the resident encoder's 6.8 ms
    // for one short text on an M4 Max).
    var options = plan_mod.convertedOptionsFor(cb);
    options.rewrites = plan_mod.rewrites.forConvertedDense(cb);
    const hidden = (try plan_mod.runDetachedWith(cb.*, cache, key, options, Forward, encoder)) orelse return null;
    defer cb.free(hidden);
    // The Metal masked mean appends to an active command frame and declines
    // outside one; the plan's frames have all finished by now.
    const Submission = @import("../execution/submission.zig").Scope;
    var frame = try Submission.beginIfNeeded(cb, cb.kind() == .metal);
    errdefer frame.deinit();
    const pooled = (try cb.nomicBertPoolNormalize(&.{
        .hidden = hidden,
        .attention_mask = attention_mask,
        .batch = batch,
        .seq_len = seq_len,
        .hidden_size = config.hidden_size,
        .normalize = normalize,
    })) orelse return error.NomicBertPoolNormalizeUnavailable;
    errdefer cb.free(pooled);
    try frame.finish();
    return pooled;
}

fn embeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    token_type_ids: ?[]const i64,
    total: usize,
) !CT {
    const H: usize = config.hidden_size;
    const word = try cb.getWeight("embeddings.word_embeddings.weight");
    defer cb.free(word);
    var hidden = try cb.embeddingLookup(word, input_ids, total, H);

    if (config.type_vocab_size > 0) {
        const types = try cb.getWeight("embeddings.token_type_embeddings.weight");
        defer cb.free(types);
        const ids = try allocator.alloc(i64, total);
        defer allocator.free(ids);
        if (token_type_ids) |provided| @memcpy(ids, provided) else @memset(ids, 0);
        const lookup = try cb.embeddingLookup(types, ids, total, H);
        defer cb.free(lookup);
        const with_types = try cb.add(hidden, lookup);
        cb.free(hidden);
        hidden = with_types;
    }

    const weight = try cb.getWeight("emb_ln.weight");
    defer cb.free(weight);
    const bias = try cb.getWeight("emb_ln.bias");
    defer cb.free(bias);
    const normalized = try cb.layerNorm(hidden, weight, bias, H, config.layer_norm_eps);
    cb.free(hidden);
    return normalized;
}

fn encoderLayer(
    cb: *const ComputeBackend,
    config: Config,
    hidden: CT,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
    layer: usize,
) !CT {
    const H: usize = config.hidden_size;
    const heads: usize = config.num_attention_heads;
    const head_dim = H / heads;
    const intermediate: usize = config.intermediate_size;
    const total = batch * seq_len;
    var name_buf: [128]u8 = undefined;

    const qkv_w = try getLayerWeight(cb, layer, "attn.Wqkv.weight", &name_buf);
    defer cb.free(qkv_w);
    const qkv = try cb.linearNoBias(hidden, qkv_w, total, H, H * 3);
    defer cb.free(qkv);
    const q = try cb.sliceLastDim(qkv, 0, H);
    defer cb.free(q);
    const k = try cb.sliceLastDim(qkv, H, H * 2);
    defer cb.free(k);
    const v = try cb.sliceLastDim(qkv, H * 2, H * 3);
    defer cb.free(v);
    const rope_q = try cb.rope(q, seq_len, head_dim, head_dim, config.rope_theta, 1.0, 0, false);
    defer cb.free(rope_q);
    const rope_k = try cb.rope(k, seq_len, head_dim, head_dim, config.rope_theta, 1.0, 0, false);
    defer cb.free(rope_k);
    const attended = try cb.scaledDotProductAttention(rope_q, rope_k, v, attention_mask, null, batch, seq_len, heads, head_dim);
    defer cb.free(attended);

    const attn_out_w = try getLayerWeight(cb, layer, "attn.out_proj.weight", &name_buf);
    defer cb.free(attn_out_w);
    const norm1_w = try getLayerWeight(cb, layer, "norm1.weight", &name_buf);
    defer cb.free(norm1_w);
    const norm1_b = try getLayerWeight(cb, layer, "norm1.bias", &name_buf);
    defer cb.free(norm1_b);
    const after_attn = blk: {
        const attn_out = try cb.linearNoBias(attended, attn_out_w, total, H, H);
        defer cb.free(attn_out);
        if (try cb.addLayerNorm(attn_out, hidden, norm1_w, norm1_b, H, config.layer_norm_eps)) |fused| break :blk fused;
        const residual_attn = try cb.add(attn_out, hidden);
        defer cb.free(residual_attn);
        break :blk try cb.layerNorm(residual_attn, norm1_w, norm1_b, H, config.layer_norm_eps);
    };
    defer cb.free(after_attn);

    const fc11_w = try getLayerWeight(cb, layer, "mlp.fc11.weight", &name_buf);
    defer cb.free(fc11_w);
    const fc12_w = try getLayerWeight(cb, layer, "mlp.fc12.weight", &name_buf);
    defer cb.free(fc12_w);
    const pair = try cb.linearNoBiasPair(after_attn, fc11_w, fc12_w, total, H, intermediate);
    defer cb.free(pair.first);
    defer cb.free(pair.second);
    // Nomic's gated MLP computes fc11(x) * SiLU(fc12(x)).
    const gated = (try cb.activationMultiply(pair.second, pair.first, .silu)) orelse blk: {
        const activated = try cb.silu(pair.second);
        defer cb.free(activated);
        break :blk try cb.multiply(pair.first, activated);
    };
    defer cb.free(gated);

    const fc2_w = try getLayerWeight(cb, layer, "mlp.fc2.weight", &name_buf);
    defer cb.free(fc2_w);
    const ffn_out = try cb.linearNoBias(gated, fc2_w, total, intermediate, H);
    defer cb.free(ffn_out);
    const norm2_w = try getLayerWeight(cb, layer, "norm2.weight", &name_buf);
    defer cb.free(norm2_w);
    const norm2_b = try getLayerWeight(cb, layer, "norm2.bias", &name_buf);
    defer cb.free(norm2_b);
    if (try cb.addLayerNorm(ffn_out, after_attn, norm2_w, norm2_b, H, config.layer_norm_eps)) |fused| {
        return fused;
    }
    const residual_ffn = try cb.add(ffn_out, after_attn);
    defer cb.free(residual_ffn);
    return cb.layerNorm(residual_ffn, norm2_w, norm2_b, H, config.layer_norm_eps);
}

fn getLayerWeight(cb: *const ComputeBackend, layer: usize, suffix: []const u8, buf: *[128]u8) !CT {
    const name = std.fmt.bufPrint(buf, "encoder.layers.{d}.{s}", .{ layer, suffix }) catch return error.NameTooLong;
    return cb.getWeight(name);
}

test "NomicBERT config parses the public embed-text architecture" {
    try built_architectures.skipUnless(.nomic_bert);
    const config = try parseConfig(std.testing.allocator,
        \\{"model_type":"nomic_bert","n_embd":768,"n_layer":12,"n_head":12,"n_inner":3072,"n_positions":8192,"vocab_size":30528,"type_vocab_size":2,"layer_norm_eps":1e-12,"rotary_emb_base":1000}
    );
    try std.testing.expectEqual(@as(u32, 768), config.hidden_size);
    try std.testing.expectEqual(@as(u32, 12), config.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 3072), config.intermediate_size);
    try std.testing.expectEqual(@as(u32, 8192), config.max_position_embeddings);
    try std.testing.expectEqual(@as(f32, 1000.0), config.rope_theta);
}

const built_architectures = @import("built.zig");
