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

//! The DSpark block drafter of the released Inkling 2 Mini checkpoint
//! (`mtp.safetensors`) on `ComputeBackend` ops, following the resident CUDA
//! drafter (`inkling2_dspark_cuda.zig`) step for step, so any backend with
//! the ops drafts for `inkling2_ops.zig`'s target.
//!
//! - Context: each committed target row contributes four features (the open
//!   residual block entering visits `target_layer_ids[0..3]` and the final
//!   normalized hidden state, `inkling2_ops.Features`). Every draft layer
//!   mixes them with its own softmaxed `fuse_weight` row, normalizes, and
//!   projects context keys (normed and rotated) and values into its cache.
//! - Proposal: an eight-row block, the anchor token's normalized embedding
//!   then seven `mask_embed` rows, runs three dense layers (rotary GQA over
//!   the context plus the whole block, unmasked within it; SwiGLU). Rows
//!   1..k project through the target's vocabulary head.
//! - Markov head: a rank-256 recurrence over `[state, previous token's
//!   markov_w1 row, row hidden, last context feature]` corrects each row's
//!   logits by `latent @ (unembed @ hidden_out)^T + unembed @ hidden_bias`
//!   (folded once at load); each argmax feeds the next row's previous token
//!   on the device, and the block's tokens come back in one read.
//!
//! The drafter only proposes. Whatever it proposes, the target's greedy
//! verification (`inkling2_ops.stepRows`) decides what is kept.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const safetensors = @import("../models/safetensors.zig");
const target = @import("inkling2_ops.zig");
const plan_mod = @import("../plan/root.zig");
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

pub const block_rows = 8;
pub const proposal_rows = block_rows - 1;
const width = 2304;
const q_heads = 24;
const kv_heads = 8;
const dim = 128;
const q_width = q_heads * dim;
const kv_width = kv_heads * dim;
const inner = 9216;
const rank = 256;
const rnn_input_width = 2 * (rank + width);
const num_layers = 3;

const LayerWeight = enum { context_norm, input_norm, post_norm, q_norm, k_norm, context_k_norm, q, k, v, context_k, context_v, attention_out, gate, up, down };

const Tensor = struct { name: []const u8, shape: []const i64 };

const layer_tensors: std.EnumArray(LayerWeight, Tensor) = .init(.{
    .context_norm = .{ .name = "dflare_norm.weight", .shape = &.{width} },
    .input_norm = .{ .name = "input_layernorm.weight", .shape = &.{width} },
    .post_norm = .{ .name = "post_attention_layernorm.weight", .shape = &.{width} },
    .q_norm = .{ .name = "self_attn.q_norm.weight", .shape = &.{dim} },
    .k_norm = .{ .name = "self_attn.k_norm.weight", .shape = &.{dim} },
    .context_k_norm = .{ .name = "self_attn.k_norm_ctx.weight", .shape = &.{dim} },
    .q = .{ .name = "self_attn.q_proj.weight", .shape = &.{ q_width, width } },
    .k = .{ .name = "self_attn.k_proj.weight", .shape = &.{ kv_width, width } },
    .v = .{ .name = "self_attn.v_proj.weight", .shape = &.{ kv_width, width } },
    .context_k = .{ .name = "self_attn.k_proj_ctx.weight", .shape = &.{ kv_width, width } },
    .context_v = .{ .name = "self_attn.v_proj_ctx.weight", .shape = &.{ kv_width, width } },
    .attention_out = .{ .name = "self_attn.o_proj.weight", .shape = &.{ width, q_width } },
    .gate = .{ .name = "mlp.gate_proj.weight", .shape = &.{ inner, width } },
    .up = .{ .name = "mlp.up_proj.weight", .shape = &.{ inner, width } },
    .down = .{ .name = "mlp.down_proj.weight", .shape = &.{ width, inner } },
});

fn tensorBytes(reader: *const safetensors.MMapReader, tensor: Tensor) ![]const u8 {
    const info = reader.header.tensors.get(tensor.name) orelse return error.MissingInkling2DraftWeight;
    if (info.dtype != .bf16 or info.encoding != .dense or !std.mem.eql(i64, info.shape, tensor.shape))
        return error.InvalidInkling2DraftWeight;
    return reader.rawTensorBytes(tensor.name);
}

fn decodeBf16(bytes: []const u8, i: usize) f32 {
    return @bitCast(@as(u32, std.mem.readInt(u16, bytes[i * 2 ..][0..2], .little)) << 16);
}

fn uploadBf16(cb: *const ComputeBackend, bytes: []const u8, rows: usize, cols: usize) !CT {
    if (bytes.len != rows * cols * 2) return error.InvalidInkling2DraftWeight;
    return (try cb.fromConstantBytes(bytes, .i16, &.{ @intCast(rows), @intCast(cols) })) orelse error.UnsupportedTensorType;
}

fn zerosBf16(cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: usize, cols: usize) !CT {
    // A device fill where the backend has one (each upload of zeros
    // synchronizes the stream; `beginRequest` makes these per request).
    if (try cb.zerosBf16(@intCast(rows), @intCast(cols))) |zeros| return zeros;
    const bytes = try allocator.alloc(u8, rows * cols * 2);
    defer allocator.free(bytes);
    @memset(bytes, 0);
    return uploadBf16(cb, bytes, rows, cols);
}

/// Device bytes of the drafter's own BF16 weights for a target vocabulary
/// of `padded_vocab` rows: the layers, the Markov head's recurrence and
/// previous-token table and the folded head (the embedding and vocabulary
/// head are the target's).
pub fn weightBytes(padded_vocab: usize) usize {
    var elements: usize = 0;
    for (std.enums.values(LayerWeight)) |key| {
        var count: usize = 1;
        for (layer_tensors.get(key).shape) |d| count *= @intCast(d);
        elements += num_layers * count;
    }
    elements += rnn_input_width * 3 * rank + 3 * rank + 2 * padded_vocab * rank + padded_vocab;
    elements += (block_rows + 3) * width;
    return elements * 2;
}

/// Bytes of the drafter's per-request state for a context of `capacity`
/// tokens: three layers' contiguous BF16 keys and values (with room for one
/// block past the context) and four feature planes of `max_rows`.
pub fn requestBytes(capacity: u32, max_rows: u32) usize {
    const kv = (@as(usize, capacity) + block_rows) * kv_width * 2 * num_layers * 2;
    return kv + 4 * @as(usize, max_rows) * width * 2 + rnn_input_width * 2 + block_rows * width * 2;
}

pub const Draft = struct {
    allocator: std.mem.Allocator,
    eps: f32,
    theta: f32,
    window: u32,
    local: [num_layers]bool,
    taps: [3]u8,
    max_capacity: u32,
    vocab: u32,
    padded_vocab: u32,
    logit_cap: f32,
    mix_weights: [4][4]f32,
    /// Borrowed from the target model, whose host embedding table gives the
    /// anchor row (`target.Model.tokenRows`).
    model: *const target.Model,
    embed_norm: CT,
    unembed: CT,
    /// The target's head storage (`Model.unembed_format`): a GGUF's Q8_0
    /// head or a head packed for F32 outputs serves the drafter's base
    /// logits and folds as it is.
    unembed_format: ops.DenseWeightFormat = .bf16,
    layers: [num_layers][@typeInfo(LayerWeight).@"enum".field_names.len]CT,
    /// The anchor's embedding row `[1, width]`: each proposal uploads it
    /// from the host table on the raw backend and copies it here, so a
    /// recorded block always reads this one tensor.
    anchor_row: CT,
    /// The last upload, kept until the next proposal's so its copy completes.
    anchor_upload: ?CT,
    final_norm: CT,
    context_norm: CT,
    rnn: CT,
    rnn_bias: CT,
    /// `markov_w1`, `[padded_vocab, rank]`.
    previous: CT,
    /// `unembed @ hidden_out`, `[vocab, rank]`, and `unembed @
    /// hidden_bias`, `[1, vocab]`.
    folded: CT,
    fold_bias: CT,
    /// The block template: row 0 is rewritten with each anchor's embedding,
    /// rows 1..7 hold `mask_embed`.
    block: CT,
    zero_state: CT,
    loaded: usize = 0,

    // Request state.
    capacity: u32 = 0,
    position: u32 = 0,
    kv: [num_layers][2]?CT = @splat(@splat(null)),
    features: ?target.Features = null,
    context_rnn: ?CT = null,
    rnn_input: ?CT = null,
    /// F32 words holding the block's U32 token ids.
    tokens: ?CT = null,

    /// Load `mtp.safetensors` from the checkpoint directory, sharing the
    /// target's embedding, embedding norm and vocabulary head.
    pub fn load(cb: *const ComputeBackend, allocator: std.mem.Allocator, dir: []const u8, config: checkpoint.DraftConfig, model: *const target.Model) !Draft {
        const text = model.text;
        if (config.hidden_size != width or config.num_hidden_layers != num_layers or config.num_attention_heads != q_heads or
            config.num_key_value_heads != kv_heads or config.head_dim != dim or config.intermediate_size != inner or
            config.block_size != block_rows or config.markov_rank != rank or !std.mem.eql(u8, config.markov_head_type, "rnn_hidden") or
            config.sliding_window_size == 0 or !std.math.isFinite(config.rms_norm_eps) or config.rms_norm_eps <= 0 or
            !std.math.isFinite(config.rope_theta) or config.rope_theta <= 0 or
            config.target_layer_ids[3] != checkpoint.visit_count or text.hidden_size != width or
            text.vocab_size < text.unpadded_vocab_size or !std.math.isFinite(text.final_logit_softcapping) or text.final_logit_softcapping <= 0)
            return error.UnsupportedInkling2DraftConfig;
        for (config.target_layer_ids[0..3], config.target_layer_ids[1..4]) |a, b| {
            if (a >= b) return error.UnsupportedInkling2DraftConfig;
        }
        var local: [num_layers]bool = @splat(false);
        for (config.local_layer_ids) |i| {
            if (i >= num_layers or local[i]) return error.UnsupportedInkling2DraftConfig;
            local[i] = true;
        }
        const path = try std.fs.path.join(allocator, &.{ dir, checkpoint.draft_name });
        defer allocator.free(path);
        var reader = try safetensors.MMapReader.openFileAbsoluteWithOptions(allocator, path, 1024 * 1024 * 1024, safetensors.max_header_size, .{});
        defer reader.deinit();
        try safetensors.validateReader(allocator, &reader);

        var self: Draft = undefined;
        self.allocator = allocator;
        self.eps = config.rms_norm_eps;
        self.theta = config.rope_theta;
        self.window = config.sliding_window_size;
        self.local = local;
        self.taps = config.target_layer_ids[0..3].*;
        self.max_capacity = config.max_position_embeddings;
        self.vocab = text.unpadded_vocab_size;
        self.padded_vocab = text.vocab_size;
        self.logit_cap = text.final_logit_softcapping;
        self.model = model;
        self.anchor_upload = null;
        self.embed_norm = model.embed_norm;
        self.unembed = model.unembed;
        self.unembed_format = model.unembed_format;
        self.loaded = 0;
        self.capacity = 0;
        self.position = 0;
        self.kv = @splat(@splat(null));
        self.features = null;
        self.context_rnn = null;
        self.rnn_input = null;
        self.tokens = null;

        const mix_raw = try tensorBytes(&reader, .{ .name = "fuse_weight", .shape = &.{ 4, 4 } });
        for (&self.mix_weights, 0..) |*weights, i| {
            for (weights, 0..) |*alpha, j| {
                alpha.* = decodeBf16(mix_raw, i * 4 + j);
                if (!std.math.isFinite(alpha.*)) return error.InvalidInkling2DraftWeight;
            }
            const max = @max(@max(weights[0], weights[1]), @max(weights[2], weights[3]));
            var total: f32 = 0;
            for (weights) |*alpha| {
                alpha.* = @exp(alpha.* - max);
                total += alpha.*;
            }
            for (weights) |*alpha| alpha.* /= total;
        }

        var owned: std.ArrayList(CT) = .empty;
        defer owned.deinit(allocator);
        errdefer for (owned.items) |t| cb.free(t);
        const S = struct {
            fn keep(list: *std.ArrayList(CT), a: std.mem.Allocator, t: CT) !CT {
                try list.append(a, t);
                return t;
            }
        };
        for (&self.layers, 0..) |*layer, i| {
            var name_buf: [96]u8 = undefined;
            for (std.enums.values(LayerWeight)) |key| {
                var tensor = layer_tensors.get(key);
                tensor.name = try std.fmt.bufPrint(&name_buf, "layers.{d}.{s}", .{ i, tensor.name });
                const rows: usize = if (tensor.shape.len == 2) @intCast(tensor.shape[0]) else 1;
                const cols: usize = @intCast(tensor.shape[tensor.shape.len - 1]);
                layer[@backingInt(key)] = try S.keep(&owned, allocator, try uploadBf16(cb, try tensorBytes(&reader, tensor), rows, cols));
            }
        }
        const padded: usize = self.padded_vocab;
        self.final_norm = try S.keep(&owned, allocator, try uploadBf16(cb, try tensorBytes(&reader, .{ .name = "norm.weight", .shape = &.{width} }), 1, width));
        self.context_norm = try S.keep(&owned, allocator, try uploadBf16(cb, try tensorBytes(&reader, .{ .name = "markov_head.dflare_norm.weight", .shape = &.{width} }), 1, width));
        self.rnn = try S.keep(&owned, allocator, try uploadBf16(cb, try tensorBytes(&reader, .{ .name = "markov_head.rnn_proj.weight", .shape = &.{ 3 * rank, rnn_input_width } }), 3 * rank, rnn_input_width));
        self.rnn_bias = try S.keep(&owned, allocator, try uploadBf16(cb, try tensorBytes(&reader, .{ .name = "markov_head.rnn_proj.bias", .shape = &.{3 * rank} }), 1, 3 * rank));
        self.previous = try S.keep(&owned, allocator, try uploadBf16(cb, try tensorBytes(&reader, .{ .name = "markov_head.markov_w1.weight", .shape = &.{ @intCast(padded), rank } }), padded, rank));

        // `hidden_out` is `[width, rank]`; its transpose is the weight of
        // the fold `unembed @ hidden_out`.
        const latent_out = try tensorBytes(&reader, .{ .name = "markov_head.hidden_out.weight", .shape = &.{ width, rank } });
        const transposed = try allocator.alloc(u8, latent_out.len);
        defer allocator.free(transposed);
        for (0..width) |w| for (0..rank) |r| {
            @memcpy(transposed[(r * width + w) * 2 ..][0..2], latent_out[(w * rank + r) * 2 ..][0..2]);
        };
        const latent_weight = try uploadBf16(cb, transposed, rank, width);
        defer cb.free(latent_weight);
        const latent_bias = try uploadBf16(cb, try tensorBytes(&reader, .{ .name = "markov_head.hidden_out.bias", .shape = &.{width} }), 1, width);
        defer cb.free(latent_bias);
        // Only the unpadded vocabulary's logits are chosen from, so the
        // folds and the base logits cover `vocab` rows.
        const vocab: usize = self.vocab;
        self.folded = try S.keep(&owned, allocator, switch (self.unembed_format) {
            .bf16 => (try cb.bf16Linear(&.{ .input = self.unembed, .weight = latent_weight, .rows = @intCast(vocab), .in_width = width, .out_width = rank })) orelse return error.UnsupportedOperation,
            // A Q8_0 or packed head is only a weight operand: project
            // `hidden_out^T` by it (`[rank, vocab]`) and transpose its rows
            // on the host.
            .q8_0, .bf16_packed => try foldThroughWeight(cb, allocator, latent_weight, self.unembed, self.unembed_format, vocab),
        });
        self.fold_bias = try S.keep(&owned, allocator, (try cb.bf16Linear(&.{ .input = latent_bias, .weight = self.unembed, .weight_format = self.unembed_format, .rows = 1, .in_width = width, .out_width = @intCast(vocab) })) orelse return error.UnsupportedOperation);

        const mask = try tensorBytes(&reader, .{ .name = "mask_embed", .shape = &.{width} });
        const template = try allocator.alloc(u8, block_rows * width * 2);
        defer allocator.free(template);
        @memset(template[0 .. width * 2], 0);
        for (1..block_rows) |r| @memcpy(template[r * width * 2 ..][0 .. width * 2], mask);
        self.block = try S.keep(&owned, allocator, try uploadBf16(cb, template, block_rows, width));
        self.zero_state = try S.keep(&owned, allocator, try zerosBf16(cb, allocator, 1, rank));
        self.anchor_row = try S.keep(&owned, allocator, try zerosBf16(cb, allocator, 1, width));
        owned.clearRetainingCapacity();
        // The folds' temporaries (and their inputs) are freed to the
        // backend's temporary cache; give them back.
        try cb.trimTemporaries();
        return self;
    }

    /// `unembed @ hidden_out` (`[vocab, rank]` BF16) for a head that is
    /// only a weight operand: `latent_weight` (`hidden_out^T`, `[rank, width]`)
    /// projected by the head, then transposed.
    fn bf16Bits(value: f32) u16 {
        const bits: u32 = @bitCast(value);
        if (std.math.isNan(value)) return @truncate((bits >> 16) | 0x40);
        const rounded = bits +% (0x7fff + ((bits >> 16) & 1));
        return @truncate(rounded >> 16);
    }

    fn foldThroughWeight(cb: *const ComputeBackend, allocator: std.mem.Allocator, latent_weight: CT, head: CT, format: ops.DenseWeightFormat, padded: usize) !CT {
        // F32 output: a backend reads back F32 tensors (Metal's BF16
        // outputs carry no BF16 tag). Rounded to BF16 here as a BF16 store
        // rounds (to nearest, ties to even).
        const across = (try cb.bf16Linear(&.{ .input = latent_weight, .weight = head, .weight_format = format, .rows = rank, .in_width = width, .out_width = @intCast(padded), .f32_output = true })) orelse return error.UnsupportedOperation;
        defer cb.free(across);
        const values = try cb.toFloat32(across, allocator);
        defer allocator.free(values);
        const bytes = try allocator.alloc(u8, padded * rank * 2);
        defer allocator.free(bytes);
        for (0..rank) |r| for (0..padded) |v| {
            std.mem.writeInt(u16, bytes[(v * rank + r) * 2 ..][0..2], bf16Bits(values[r * padded + v]), .little);
        };
        return uploadBf16(cb, bytes, padded, rank);
    }

    pub fn deinit(self: *Draft, cb: *const ComputeBackend) void {
        self.endRequest(cb);
        if (self.anchor_upload) |t| cb.free(t);
        for (self.layers) |layer| for (layer) |t| cb.free(t);
        for ([_]CT{ self.final_norm, self.context_norm, self.rnn, self.rnn_bias, self.previous, self.folded, self.fold_bias, self.block, self.zero_state, self.anchor_row }) |t| cb.free(t);
    }

    /// Reserve a request's caches for `capacity` tokens and feature planes
    /// for target steps of up to `max_rows` rows.
    pub fn beginRequest(self: *Draft, cb: *const ComputeBackend, capacity: u32, max_rows: u32) !void {
        if (self.capacity != 0) return error.InvalidInkling2DraftContext;
        if (capacity == 0 or capacity > self.max_capacity or max_rows == 0) return error.InvalidInkling2Context;
        errdefer self.endRequest(cb);
        for (&self.kv) |*layer| for (layer) |*plane| {
            plane.* = try zerosBf16(cb, self.allocator, @as(usize, capacity) + block_rows, kv_width);
        };
        var planes: [4]CT = undefined;
        var made: usize = 0;
        errdefer for (planes[0..made]) |t| cb.free(t);
        for (&planes) |*plane| {
            plane.* = try zerosBf16(cb, self.allocator, max_rows, width);
            made += 1;
        }
        self.features = .{ .taps = self.taps, .planes = planes };
        made = 0;
        self.context_rnn = try zerosBf16(cb, self.allocator, 1, width);
        self.rnn_input = try zerosBf16(cb, self.allocator, 1, rnn_input_width);
        const zeros: [block_rows]f32 = @splat(0);
        self.tokens = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&zeros, &.{block_rows}));
        self.capacity = capacity;
        self.position = 0;
    }

    pub fn endRequest(self: *Draft, cb: *const ComputeBackend) void {
        for (&self.kv) |*layer| for (layer) |*plane| if (plane.*) |t| {
            cb.free(t);
            plane.* = null;
        };
        if (self.features) |f| for (f.planes) |t| cb.free(t);
        self.features = null;
        for ([_]*?CT{ &self.context_rnn, &self.rnn_input, &self.tokens }) |slot| if (slot.*) |t| {
            cb.free(t);
            slot.* = null;
        };
        self.capacity = 0;
        self.position = 0;
    }

    fn layerWeight(self: *const Draft, i: usize, key: LayerWeight) CT {
        return self.layers[i][@backingInt(key)];
    }

    /// Temporaries of one drafter call, freed together.
    const Temps = struct {
        cb: *const ComputeBackend,
        list: std.ArrayList(CT) = .empty,
        allocator: std.mem.Allocator,

        fn need(self: *Temps, t: ?CT) !CT {
            return self.needAt(@src(), t);
        }

        /// `need`, naming the call site of a declined op.
        fn needAt(self: *Temps, comptime src: std.builtin.SourceLocation, t: ?CT) !CT {
            const tensor = t orelse {
                std.log.err("inkling2 dspark: declined op at {s}:{d}", .{ src.file, src.line });
                return error.UnsupportedOperation;
            };
            errdefer self.cb.free(tensor);
            try self.list.append(self.allocator, tensor);
            return tensor;
        }

        fn deinit(self: *Temps) void {
            for (self.list.items) |t| self.cb.free(t);
            self.list.deinit(self.allocator);
        }

        fn rows(self: *Temps, tensor: CT, first: usize, count: usize, cols: usize) !CT {
            return self.need(try self.cb.elementView(&.{ .tensor = tensor, .first = first * cols, .rows = @intCast(count), .cols = @intCast(cols) }));
        }

        /// Rows by index, so a cache row or a token's table row is a plan
        /// step operand rather than part of the call's identity.
        fn copyRows(self: *Temps, dst: CT, dst_row: u32, src: CT, src_row: u32, count: u32, cols: u32) !void {
            if (!try self.cb.copyRows(&.{ .dst = dst, .dst_row = dst_row, .src = src, .src_row = src_row, .rows = count, .width = cols }))
                return declined(@src());
        }

        fn copy(self: *Temps, dst: CT, dst_first: usize, src: CT, src_first: usize, count: usize) !void {
            if (!try self.cb.copyElements(&.{ .dst = dst, .dst_first = dst_first, .src = src, .src_first = src_first, .count = count }))
                return declined(@src());
        }

        fn linear(self: *Temps, input: CT, weight: CT, count: usize, in_width: usize, out_width: usize) !CT {
            return self.need(try self.cb.bf16Linear(&.{ .input = input, .weight = weight, .rows = @intCast(count), .in_width = @intCast(in_width), .out_width = @intCast(out_width) }));
        }
    };

    fn mix(self: *const Draft, temps: *Temps, first: usize, count: u32, weights_row: usize, gamma: CT) !CT {
        const f = self.features.?;
        var planes: [4]CT = undefined;
        for (&planes, f.planes) |*slot, plane| slot.* = if (first == 0) plane else try temps.rows(plane, first, count, width);
        return temps.needAt(@src(), try temps.cb.weightedRowsRms(&.{ .plane0 = planes[0], .plane1 = planes[1], .plane2 = planes[2], .plane3 = planes[3], .weights = self.mix_weights[weights_row], .gamma = gamma, .rows = count, .width = width, .epsilon = self.eps }));
    }

    /// The target committed `count` rows starting at `start` (the draft's
    /// own position) with their features in the planes: project them into
    /// each layer's context cache and keep the last one's head feature.
    pub fn stageContext(self: *Draft, cb: *const ComputeBackend, start: u32, count: u32) !void {
        if (start != self.position or count == 0 or count > self.capacity - start) return error.InvalidInkling2DraftContext;
        var temps: Temps = .{ .cb = cb, .allocator = self.allocator };
        defer temps.deinit();
        for (0..num_layers) |i| {
            const mixed = try self.mix(&temps, 0, count, i, self.layerWeight(i, .context_norm));
            const k = try temps.linear(mixed, self.layerWeight(i, .context_k), count, width, kv_width);
            const v = try temps.linear(mixed, self.layerWeight(i, .context_v), count, width, kv_width);
            const k_rot = try temps.needAt(@src(), try cb.headRmsRope(&.{ .input = k, .gamma = self.layerWeight(i, .context_k_norm), .rows = count, .heads = kv_heads, .start = start, .theta = self.theta, .epsilon = self.eps }));
            try temps.copyRows(self.kv[i][0].?, start, k_rot, 0, count, kv_width);
            try temps.copyRows(self.kv[i][1].?, start, v, 0, count, kv_width);
        }
        const last = try self.mix(&temps, count - 1, 1, num_layers, self.context_norm);
        try temps.copy(self.context_rnn.?, 0, last, 0, width);
        self.position += count;
    }

    /// Draft `count` (at most seven) tokens after `anchor`, the target's
    /// token at the draft's position. Device work only; `readProposal`
    /// returns the tokens once the backend has run it.
    /// `raw_cb` is the unplanned backend `cb` wraps (or `cb` itself): the
    /// anchor's embedding row is uploaded there, outside any recording.
    pub fn propose(self: *Draft, cb: *const ComputeBackend, raw_cb: *const ComputeBackend, anchor: u32, count: u32) !void {
        if (anchor >= self.vocab or self.position == 0 or self.position >= self.capacity or count > proposal_rows or count == 0)
            return error.InvalidInkling2DraftContext;
        var temps: Temps = .{ .cb = cb, .allocator = self.allocator };
        defer temps.deinit();
        const position = self.position;
        // The block: the anchor's normalized embedding, then the masks.
        const fresh = try self.model.tokenRows(raw_cb, &.{anchor});
        if (self.anchor_upload) |old| raw_cb.free(old);
        self.anchor_upload = fresh;
        if (!try raw_cb.copyElements(&.{ .dst = self.anchor_row, .dst_first = 0, .src = fresh, .src_first = 0, .count = width }))
            return error.UnsupportedOperation;
        const source = if (plan_mod.PlanCompute.fromBackend(cb)) |plan| try temps.need(try plan.adoptAs(self.anchor_row, plan_mod.key("inkling2-dspark-anchor-row", &.{}))) else self.anchor_row;
        const anchor_row = try temps.needAt(@src(), try cb.indexedRowRms(&.{ .table = source, .gamma = self.embed_norm, .ids = &.{0}, .table_rows = 1, .width = width, .epsilon = self.eps }));
        try temps.copy(self.block, 0, anchor_row, 0, width);
        var residual = self.block;
        var normed = try temps.needAt(@src(), try cb.weightedRowsRms(&.{ .plane0 = residual, .plane1 = residual, .plane2 = residual, .plane3 = residual, .weights = .{ 1, 0, 0, 0 }, .gamma = self.layerWeight(0, .input_norm), .rows = block_rows, .width = width, .epsilon = self.eps }));
        for (0..num_layers) |i| {
            const q = try temps.linear(normed, self.layerWeight(i, .q), block_rows, width, q_width);
            const k = try temps.linear(normed, self.layerWeight(i, .k), block_rows, width, kv_width);
            const v = try temps.linear(normed, self.layerWeight(i, .v), block_rows, width, kv_width);
            const q_rot = try temps.needAt(@src(), try cb.headRmsRope(&.{ .input = q, .gamma = self.layerWeight(i, .q_norm), .rows = block_rows, .heads = q_heads, .start = position, .theta = self.theta, .epsilon = self.eps }));
            const k_rot = try temps.needAt(@src(), try cb.headRmsRope(&.{ .input = k, .gamma = self.layerWeight(i, .k_norm), .rows = block_rows, .heads = kv_heads, .start = position, .theta = self.theta, .epsilon = self.eps }));
            const keys_plane = self.kv[i][0].?;
            const values_plane = self.kv[i][1].?;
            try temps.copyRows(keys_plane, position, k_rot, 0, block_rows, kv_width);
            try temps.copyRows(values_plane, position, v, 0, block_rows, kv_width);
            const first: u32 = if (self.local[i]) position -| self.window else 0;
            const keys = position + block_rows - first;
            const attended = try temps.needAt(@src(), try cb.blockGqaAttention(&.{
                .query = q_rot,
                .keys = keys_plane,
                .values = values_plane,
                .rows = block_rows,
                .q_heads = q_heads,
                .kv_heads = kv_heads,
                .key_count = keys,
                .first_key = first,
            }));
            const attention_update = try temps.linear(attended, self.layerWeight(i, .attention_out), block_rows, q_width, width);
            const after_attention = (try cb.residualAddRms(&.{ .residual = residual, .update = attention_update, .gamma = self.layerWeight(i, .post_norm), .rows = block_rows, .width = width, .epsilon = self.eps })) orelse return declined(@src());
            residual = try temps.needAt(@src(), after_attention.sum);
            normed = try temps.needAt(@src(), after_attention.normed);
            const gate = try temps.linear(normed, self.layerWeight(i, .gate), block_rows, width, inner);
            const up = try temps.linear(normed, self.layerWeight(i, .up), block_rows, width, inner);
            const activated = try temps.needAt(@src(), try cb.swigluBf16(&.{ .gate = gate, .up = up, .values = block_rows * inner }));
            const ffn_update = try temps.linear(activated, self.layerWeight(i, .down), block_rows, inner, width);
            const next_gamma = if (i + 1 == num_layers) self.final_norm else self.layerWeight(i + 1, .input_norm);
            const after_ffn = (try cb.residualAddRms(&.{ .residual = residual, .update = ffn_update, .gamma = next_gamma, .rows = block_rows, .width = width, .epsilon = self.eps })) orelse return declined(@src());
            residual = try temps.needAt(@src(), after_ffn.sum);
            normed = try temps.needAt(@src(), after_ffn.normed);
        }
        const vocab: usize = self.vocab;
        const base = try temps.need(try cb.bf16Linear(&.{ .input = try temps.rows(normed, 1, count, width), .weight = self.unembed, .weight_format = self.unembed_format, .rows = @intCast(count), .in_width = width, .out_width = @intCast(vocab) }));
        // Markov head input: [state | previous token row | row hidden | context feature].
        const input = self.rnn_input.?;
        try temps.copy(input, 0, self.zero_state, 0, rank);
        try temps.copyRows(input, 1, self.previous, anchor, 1, rank);
        try temps.copy(input, 2 * rank + width, self.context_rnn.?, 0, width);
        const tokens = self.tokens.?;
        for (0..count) |i| {
            if (i != 0) {
                const prev = try temps.needAt(@src(), try cb.indexedRowGather(&.{ .table = self.previous, .index = tokens, .index_element = @intCast(i - 1), .row_count = self.vocab, .width = rank }));
                try temps.copy(input, rank, prev, 0, rank);
            }
            try temps.copy(input, 2 * rank, normed, (i + 1) * width, width);
            const raw = try temps.needAt(@src(), try cb.bf16Linear(&.{ .input = input, .weight = self.rnn, .bias = self.rnn_bias, .rows = 1, .in_width = rnn_input_width, .out_width = 3 * rank, .f32_output = true }));
            const state = try temps.rows(input, 0, 1, rank);
            const gated = (try cb.lowRankRecurrentGate(&.{ .state = state, .raw = raw, .rank = rank })) orelse return declined(@src());
            _ = try temps.needAt(@src(), gated.state);
            const latent = try temps.needAt(@src(), gated.latent);
            try temps.copy(input, 0, gated.state, 0, rank);
            const correction = try temps.needAt(@src(), try cb.bf16Linear(&.{ .input = latent, .weight = self.folded, .bias = self.fold_bias, .rows = 1, .in_width = rank, .out_width = @intCast(vocab) }));
            if (!try cb.softcappedSumArgmax(&.{ .base = try temps.rows(base, i, 1, vocab), .bias = correction, .count = self.vocab, .cap = self.logit_cap, .destination = tokens, .destination_index = @intCast(i) }))
                return declined(@src());
        }
    }

    /// `stageContext` in one frame of `cb`, or through `plan` (keyed by the
    /// row count, the position as the step value).
    pub fn stageContextOn(self: *Draft, cb: *const ComputeBackend, plan: ?*plan_mod.PlanCompute, start: u32, count: u32) !void {
        const p = plan orelse {
            // One frame for the context's projections rather than one per op.
            const framed = try cb.decoderRuntimeBeginFrame();
            errdefer if (framed) cb.decoderRuntimeCancelFrame() catch {};
            try self.stageContext(cb, start, count);
            if (framed) try cb.decoderRuntimeSubmitAndWaitFrame();
            return;
        };
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            // `stageContext` advances the draft's position only on success.
            const before = self.position;
            p.beginStepWithExtra(plan_mod.key("inkling2-dspark-context", &.{count}), start, start + count, &.{});
            var forward = p.backend();
            const failure: anyerror = blk: {
                self.stageContext(&forward, start, count) catch |err| break :blk err;
                p.end() catch |err| {
                    self.position = before;
                    break :blk err;
                };
                return;
            };
            p.abandon();
            if ((p.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) or (failure == error.PlanDiverged and attempt == 0)) continue;
            return failure;
        }
    }

    /// `propose` then `readProposal`: in one frame of `cb`, or through
    /// `plan`, whose step values are the draft's position (rotary start,
    /// live keys, cache rows), the local layers' first key and the anchor's
    /// Markov table row.
    pub fn proposeOn(self: *Draft, cb: *const ComputeBackend, plan: ?*plan_mod.PlanCompute, anchor: u32, count: u32) ![proposal_rows]u32 {
        if (plan) |p| {
            const at: usize = self.position;
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                p.beginStepWithExtra(plan_mod.key("inkling2-dspark-propose", &.{count}), at, at + block_rows, &.{ at -| self.window, anchor });
                var forward = p.backend();
                const failure: anyerror = blk: {
                    self.propose(&forward, cb, anchor, count) catch |err| break :blk err;
                    p.end() catch |err| break :blk err;
                    break;
                };
                p.abandon();
                if ((p.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) or (failure == error.PlanDiverged and attempt == 0)) continue;
                return failure;
            }
        } else {
            const framed = try cb.decoderRuntimeBeginFrame();
            errdefer if (framed) cb.decoderRuntimeCancelFrame() catch {};
            try self.propose(cb, cb, anchor, count);
            if (framed) try cb.decoderRuntimeSubmitAndWaitFrame();
        }
        return self.readProposal(cb, count);
    }

    /// The tokens of the last `propose` (one read of the device indices).
    pub fn readProposal(self: *Draft, cb: *const ComputeBackend, count: u32) ![proposal_rows]u32 {
        const values = try cb.toFloat32(self.tokens.?, self.allocator);
        defer self.allocator.free(values);
        if (values.len < count) return error.InvalidInkling2DraftContext;
        var ids: [proposal_rows]u32 = @splat(0);
        for (ids[0..count], values[0..count]) |*id, word| {
            id.* = @bitCast(word);
            if (id.* >= self.vocab) return error.NonFiniteInkling2DraftLogit;
        }
        return ids;
    }
};

// The block decoder ops against host references on small shapes. BF16
// results are read back through an identity projection (exact in F32).
const testing = std.testing;

fn testBf16(value: f32) u16 {
    const bits: u32 = @bitCast(value);
    return @intCast((bits + 0x7fff + ((bits >> 16) & 1)) >> 16);
}

fn testRound(value: f32) f32 {
    return @bitCast(@as(u32, testBf16(value)) << 16);
}

fn testUpload(cb: *const ComputeBackend, values: []const f32, rows: usize, cols: usize) !CT {
    const bytes = try testing.allocator.alloc(u8, values.len * 2);
    defer testing.allocator.free(bytes);
    for (values, 0..) |v, i| std.mem.writeInt(u16, bytes[i * 2 ..][0..2], testBf16(v), .little);
    return uploadBf16(cb, bytes, rows, cols);
}

fn testRead(cb: *const ComputeBackend, tensor: CT, rows: usize, cols: usize) ![]f32 {
    const identity = try testing.allocator.alloc(f32, cols * cols);
    defer testing.allocator.free(identity);
    @memset(identity, 0);
    for (0..cols) |i| identity[i * cols + i] = 1;
    const eye = try testUpload(cb, identity, cols, cols);
    defer cb.free(eye);
    const widened = (try cb.bf16Linear(&.{ .input = tensor, .weight = eye, .rows = @intCast(rows), .in_width = @intCast(cols), .out_width = @intCast(cols), .f32_output = true })) orelse return declined(@src());
    defer cb.free(widened);
    return cb.toFloat32(widened, testing.allocator);
}

fn testFill(values: []f32, seed: u32, scale: f32) void {
    var state: u32 = seed;
    for (values) |*v| {
        state = state *% 1664525 +% 1013904223;
        v.* = testRound((@as(f32, @floatFromInt(state >> 8)) / 16777216.0 - 0.5) * scale);
    }
}

fn testClose(expected: []const f32, got: []const f32, tolerance: f32) !void {
    try testing.expectEqual(expected.len, got.len);
    for (expected, got) |e, g| {
        if (@abs(e - g) > tolerance * @max(1, @abs(e))) {
            std.debug.print("expected {d} got {d}\n", .{ e, g });
            return error.TestExpectedApproxEqRel;
        }
    }
}

fn checkBlockDecoderOps(backend: ComputeBackend, _: ComputeBackend) !void {
    const cb = &backend;
    const a = testing.allocator;
    const w = 256;
    const rows = 2;
    var planes_host: [4][rows * w]f32 = undefined;
    for (&planes_host, 0..) |*p, i| testFill(p, @intCast(11 + i), 4);
    var gamma_host: [w]f32 = undefined;
    testFill(&gamma_host, 5, 2);
    var planes: [4]CT = undefined;
    for (&planes, &planes_host) |*t, *p| t.* = try testUpload(cb, p, rows, w);
    defer for (planes) |t| cb.free(t);
    const gamma = try testUpload(cb, &gamma_host, 1, w);
    defer cb.free(gamma);
    const weights = [4]f32{ 0.1, 0.2, 0.3, 0.4 };

    // Weighted rows RMS.
    {
        const out = (try cb.weightedRowsRms(&.{ .plane0 = planes[0], .plane1 = planes[1], .plane2 = planes[2], .plane3 = planes[3], .weights = weights, .gamma = gamma, .rows = rows, .width = w, .epsilon = 1e-6 })) orelse return error.SkipZigTest;
        defer cb.free(out);
        const got = try testRead(cb, out, rows, w);
        defer a.free(got);
        var expected: [rows * w]f32 = undefined;
        for (0..rows) |r| {
            var mixed: [w]f32 = undefined;
            var squares: f32 = 0;
            for (&mixed, 0..) |*x, i| {
                x.* = 0;
                for (0..4) |t| x.* += weights[t] * planes_host[t][r * w + i];
                squares += x.* * x.*;
            }
            const scale = 1 / @sqrt(squares / w + 1e-6);
            for (mixed, 0..) |x, i| expected[r * w + i] = testRound(x * scale * gamma_host[i]);
        }
        try testClose(&expected, got, 1e-2);
    }
    // Residual add with RMS.
    {
        const result = (try cb.residualAddRms(&.{ .residual = planes[0], .update = planes[1], .gamma = gamma, .rows = rows, .width = w, .epsilon = 1e-6 })) orelse return error.SkipZigTest;
        defer cb.free(result.sum);
        defer cb.free(result.normed);
        const sum = try testRead(cb, result.sum, rows, w);
        defer a.free(sum);
        const normed = try testRead(cb, result.normed, rows, w);
        defer a.free(normed);
        var expected_sum: [rows * w]f32 = undefined;
        var expected_norm: [rows * w]f32 = undefined;
        for (0..rows) |r| {
            var squares: f32 = 0;
            for (0..w) |i| {
                const x = planes_host[0][r * w + i] + planes_host[1][r * w + i];
                expected_sum[r * w + i] = testRound(x);
                squares += x * x;
            }
            const scale = 1 / @sqrt(squares / w + 1e-6);
            for (0..w) |i| expected_norm[r * w + i] = testRound((planes_host[0][r * w + i] + planes_host[1][r * w + i]) * scale * gamma_host[i]);
        }
        try testClose(&expected_sum, sum, 1e-2);
        try testClose(&expected_norm, normed, 1e-2);
    }
    // Head RMS with NeoX rotary: two rows of two heads, positions 5 and 6.
    {
        const out = (try cb.headRmsRope(&.{ .input = planes[2], .gamma = gamma, .rows = rows, .heads = 2, .start = 5, .theta = 10000, .epsilon = 1e-6 })) orelse return error.SkipZigTest;
        defer cb.free(out);
        const got = try testRead(cb, out, rows, w);
        defer a.free(got);
        var expected: [rows * w]f32 = undefined;
        for (0..rows) |r| for (0..2) |h| {
            const base = r * w + h * 128;
            var squares: f32 = 0;
            for (0..128) |i| squares += planes_host[2][base + i] * planes_host[2][base + i];
            const scale = 1 / @sqrt(squares / 128 + 1e-6);
            for (0..64) |i| {
                const x = testRound(planes_host[2][base + i] * scale * gamma_host[i]);
                const y = testRound(planes_host[2][base + i + 64] * scale * gamma_host[i + 64]);
                const angle: f64 = @as(f64, @floatFromInt(5 + r)) * std.math.pow(f64, 10000, -@as(f64, @floatFromInt(i)) / 64.0);
                const c: f32 = @floatCast(@cos(angle));
                const s: f32 = @floatCast(@sin(angle));
                expected[base + i] = testRound(x * c - y * s);
                expected[base + i + 64] = testRound(y * c + x * s);
            }
        };
        try testClose(&expected, got, 2e-2);
    }
    // SwiGLU.
    {
        const out = (try cb.swigluBf16(&.{ .gate = planes[0], .up = planes[1], .values = rows * w })) orelse return error.SkipZigTest;
        defer cb.free(out);
        const got = try testRead(cb, out, rows, w);
        defer a.free(got);
        var expected: [rows * w]f32 = undefined;
        for (&expected, planes_host[0], planes_host[1]) |*e, g, u| e.* = testRound(g / (1 + @exp(-g)) * u);
        try testClose(&expected, got, 1e-2);
    }
    // Unmasked grouped attention: two rows of four query heads over 37 keys
    // of two KV heads.
    {
        const keys_count = 37;
        var q_host: [rows * 4 * 128]f32 = undefined;
        testFill(&q_host, 21, 1);
        var k_host: [keys_count * 2 * 128]f32 = undefined;
        testFill(&k_host, 22, 1);
        var v_host: [keys_count * 2 * 128]f32 = undefined;
        testFill(&v_host, 23, 2);
        const q = try testUpload(cb, &q_host, rows, 4 * 128);
        defer cb.free(q);
        const k = try testUpload(cb, &k_host, keys_count, 2 * 128);
        defer cb.free(k);
        const v = try testUpload(cb, &v_host, keys_count, 2 * 128);
        defer cb.free(v);
        const out = (try cb.blockGqaAttention(&.{ .query = q, .keys = k, .values = v, .rows = rows, .q_heads = 4, .kv_heads = 2, .key_count = keys_count })) orelse return error.SkipZigTest;
        defer cb.free(out);
        const got = try testRead(cb, out, rows, 4 * 128);
        defer a.free(got);
        var expected: [rows * 4 * 128]f32 = undefined;
        for (0..rows) |r| for (0..4) |h| {
            const kv = h / 2;
            var scores: [keys_count]f64 = undefined;
            var maximum: f64 = -std.math.inf(f64);
            for (&scores, 0..) |*s, j| {
                var dot: f64 = 0;
                for (0..128) |d| dot += q_host[(r * 4 + h) * 128 + d] * k_host[(j * 2 + kv) * 128 + d];
                s.* = dot / @sqrt(128.0);
                maximum = @max(maximum, s.*);
            }
            var total: f64 = 0;
            for (&scores) |*s| {
                s.* = @exp(s.* - maximum);
                total += s.*;
            }
            for (0..128) |d| {
                var acc: f64 = 0;
                for (scores, 0..) |s, j| acc += s * v_host[(j * 2 + kv) * 128 + d];
                expected[(r * 4 + h) * 128 + d] = testRound(@floatCast(acc / total));
            }
        };
        try testClose(&expected, got, 2e-2);
    }
    // Low-rank recurrence from F32 pre-activations.
    {
        const r = 64;
        var raw_host: [3 * r]f32 = undefined;
        testFill(&raw_host, 31, 6);
        var state_host: [r]f32 = undefined;
        testFill(&state_host, 32, 2);
        const raw = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&raw_host, &.{ 1, 3 * r }));
        defer cb.free(raw);
        const state = try testUpload(cb, &state_host, 1, r);
        defer cb.free(state);
        const result = (try cb.lowRankRecurrentGate(&.{ .state = state, .raw = raw, .rank = r })) orelse return error.SkipZigTest;
        defer cb.free(result.state);
        defer cb.free(result.latent);
        const next = try testRead(cb, result.state, 1, r);
        defer a.free(next);
        const latent = try testRead(cb, result.latent, 1, r);
        defer a.free(latent);
        var expected_state: [r]f32 = undefined;
        var expected_latent: [r]f32 = undefined;
        for (0..r) |i| {
            const gain = testRound(1 / (1 + @exp(-testRound(raw_host[i]))));
            const candidate = testRound(std.math.tanh(testRound(raw_host[r + i])));
            expected_state[i] = testRound(testRound(gain * state_host[i]) + testRound(testRound(1 - gain) * candidate));
            expected_latent[i] = testRound(std.math.tanh(testRound(raw_host[2 * r + i])));
        }
        try testClose(&expected_state, next, 2e-2);
        try testClose(&expected_latent, latent, 2e-2);
    }
    // Argmax of a softcapped sum into an index slot, then a gather by it.
    {
        const count = 5000;
        const base_host = try a.alloc(f32, count);
        defer a.free(base_host);
        testFill(base_host, 41, 10);
        const bias_host = try a.alloc(f32, count);
        defer a.free(bias_host);
        testFill(bias_host, 42, 10);
        base_host[4321] = 40;
        const base = try testUpload(cb, base_host, 1, count);
        defer cb.free(base);
        const bias = try testUpload(cb, bias_host, 1, count);
        defer cb.free(bias);
        const zeros: [4]f32 = @splat(0);
        const index = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&zeros, &.{4}));
        defer cb.free(index);
        if (!try cb.softcappedSumArgmax(&.{ .base = base, .bias = bias, .count = count, .cap = 30, .destination = index, .destination_index = 2 })) return error.SkipZigTest;
        const words = try cb.toFloat32(index, a);
        defer a.free(words);
        try testing.expectEqual(@as(u32, 4321), @as(u32, @bitCast(words[2])));
        var table_host: [4400 * 8]f32 = undefined;
        testFill(&table_host, 43, 3);
        const table = try testUpload(cb, &table_host, 4400, 8);
        defer cb.free(table);
        const row = (try cb.indexedRowGather(&.{ .table = table, .index = index, .index_element = 2, .row_count = 4400, .width = 8 })) orelse return error.SkipZigTest;
        defer cb.free(row);
        const got = try testRead(cb, row, 1, 8);
        defer a.free(got);
        try testing.expectEqualSlices(f32, table_host[4321 * 8 ..][0..8], got);
    }
    // bf16Linear with a bias, F32 and BF16 outputs.
    {
        var bias_host: [w]f32 = undefined;
        testFill(&bias_host, 51, 3);
        const bias = try testUpload(cb, &bias_host, 1, w);
        defer cb.free(bias);
        for ([_]bool{ true, false }) |f32_output| {
            const out = (try cb.bf16Linear(&.{ .input = planes[0], .weight = planes[3], .bias = bias, .rows = rows, .in_width = w, .out_width = rows, .f32_output = f32_output })) orelse return error.SkipZigTest;
            cb.free(out);
        }
        // Values: F32 outputs against their host dots.
        const bias_rows = try testUpload(cb, bias_host[0..rows], 1, rows);
        defer cb.free(bias_rows);
        const out = (try cb.bf16Linear(&.{ .input = planes[0], .weight = planes[3], .bias = bias_rows, .rows = rows, .in_width = w, .out_width = rows, .f32_output = true })) orelse return error.SkipZigTest;
        defer cb.free(out);
        const got = try cb.toFloat32(out, a);
        defer a.free(got);
        for (0..rows) |r| for (0..rows) |c| {
            var dot: f32 = 0;
            for (0..w) |i| dot += planes_host[0][r * w + i] * planes_host[3][c * w + i];
            try testing.expectApproxEqAbs(dot + bias_host[c], got[r * rows + c], 1e-2 * @max(1, @abs(dot)));
        };
    }
}

test "block decoder ops match host references on Metal" {
    try built_architectures.skipUnless(.inkling2);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkBlockDecoderOps);
}

test "block decoder ops match host references on CUDA" {
    try built_architectures.skipUnless(.inkling2);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkBlockDecoderOps);
}

fn declined(comptime src: std.builtin.SourceLocation) error{UnsupportedOperation} {
    std.log.err("inkling2 dspark: declined op at {s}:{d}", .{ src.file, src.line });
    return error.UnsupportedOperation;
}

const built_architectures = @import("built.zig");
