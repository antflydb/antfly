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

//! Nemotron 3 Diarization (streaming Sortformer) over `ComputeBackend`.
//! NVIDIA's Sortformer checkpoints (`config.encoder == .sortformer`) route
//! to `sortformer.zig`, which shares the speaker cache and head contract.
//!
//! - Embedder: `subsampling_factor` consecutive log-mel frames stacked and
//!   projected to the encoder width (one encoder frame per 80 ms).
//! - Encoder: an input LayerNorm, pre-norm Transformer layers with rotary
//!   positions (rotate-half), exact GELU MLPs, and a closing LayerNorm.
//! - Head: a projection to the head width, a sub-pixel `Conv1d` upsampler
//!   back to the spectrogram frame rate, and a ReLU classifier producing one
//!   logit per speaker slot per 10 ms frame.
//!
//! The streaming state (the Arrival-Order Speaker Cache) lives on the host in
//! `pipelines/speaker_diarization.zig`; this file runs one encoder step over
//! the embeddings that state assembles. Two checkpoint layouts load: the
//! Hugging Face `transformers` checkpoint (`model.safetensors`) and NVIDIA's
//! NeMo-named GGUF export, whose attention has one fused QKV projection.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const platform = @import("antfly_platform");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const model = @import("../models/nemotron3_diarization.zig");
const sortformer = @import("sortformer.zig");

pub const Config = model.Config;

const layer_norm_eps: f32 = 1e-5;

pub const Layout = model.Layout;

/// Tensor names of one checkpoint layout, without `.weight`/`.bias`; `#`
/// stands for the encoder layer index.
const Names = struct {
    embed: []const u8,
    input_norm: []const u8,
    final_norm: []const u8,
    ln1: []const u8,
    ln2: []const u8,
    fc1: []const u8,
    fc2: []const u8,
    o_proj: []const u8,
    /// Fused `[q; k; v]` projection, or null for separate ones.
    qkv: ?[]const u8,
    q: []const u8 = "",
    k: []const u8 = "",
    v: []const u8 = "",
    proj: []const u8,
    upsampler: []const u8,
    cls_dense: []const u8,
    cls_out: []const u8,
    silence: []const u8,
};

const transformers_names = Names{
    .embed = "model.audio_tower.embedder.projection",
    .input_norm = "model.audio_tower.input_layer_norm",
    .final_norm = "model.audio_tower.layer_norm",
    .ln1 = "model.audio_tower.layers.#.layer_norm1",
    .ln2 = "model.audio_tower.layers.#.layer_norm2",
    .fc1 = "model.audio_tower.layers.#.mlp.fc1",
    .fc2 = "model.audio_tower.layers.#.mlp.fc2",
    .o_proj = "model.audio_tower.layers.#.self_attn.o_proj",
    .qkv = null,
    .q = "model.audio_tower.layers.#.self_attn.q_proj",
    .k = "model.audio_tower.layers.#.self_attn.k_proj",
    .v = "model.audio_tower.layers.#.self_attn.v_proj",
    .proj = "model.proj",
    .upsampler = "model.upsampler.conv",
    .cls_dense = "classifier.dense",
    .cls_out = "classifier.out_proj",
    .silence = "silence_embeds",
};

const nemo_names = Names{
    .embed = "encoder.pre_encode.proj",
    .input_norm = "encoder.embed_norm",
    .final_norm = "encoder.final_norm",
    .ln1 = "encoder.layers.#.norm1",
    .ln2 = "encoder.layers.#.norm2",
    .fc1 = "encoder.layers.#.ffn.net.0",
    .fc2 = "encoder.layers.#.ffn.net.3",
    .o_proj = "encoder.layers.#.attn.out_proj",
    .qkv = "encoder.layers.#.attn.w_qkv",
    .proj = "encoder_proj",
    .upsampler = "subpixel_upsample",
    .cls_dense = "head.first_hidden_to_hidden",
    .cls_out = "head.single_hidden_to_spks",
    .silence = "learnable_sil_emb",
};

fn namesFor(layout: Layout) *const Names {
    return switch (layout) {
        .transformers => &transformers_names,
        .nemo => &nemo_names,
    };
}

/// `pattern` with `#` replaced by `layer`, then `suffix`.
fn tensorName(buf: []u8, pattern: []const u8, layer: usize, suffix: []const u8) ![]const u8 {
    var w: std.Io.Writer = .fixed(buf);
    for (pattern) |c| {
        if (c == '#') w.print("{d}", .{layer}) catch return error.NameTooLong else w.writeByte(c) catch return error.NameTooLong;
    }
    w.writeAll(suffix) catch return error.NameTooLong;
    return w.buffered();
}

/// The layout a checkpoint's tensor names follow.
pub fn detectLayout(context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) Layout {
    return if (contains(context, "encoder.layers.0.attn.w_qkv.weight")) .nemo else .transformers;
}

const Weights = struct {
    cb: *const ComputeBackend,
    names: *const Names,
    buf: [256]u8 = undefined,

    fn get(self: *Weights, pattern: []const u8, layer: usize, suffix: []const u8) !CT {
        return self.cb.getWeight(try tensorName(&self.buf, pattern, layer, suffix));
    }

    fn resident(self: *Weights, input: CT) !?CT {
        return if (self.cb.traits().prefers_resident_inputs) try self.cb.ensureDeviceResident(input) else null;
    }

    fn linear(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, bias: bool, pattern: []const u8, layer: usize) !CT {
        const w = try self.get(pattern, layer, ".weight");
        defer self.cb.free(w);
        const uploaded = try self.resident(input);
        defer if (uploaded) |value| self.cb.free(value);
        const activation = uploaded orelse input;
        if (!bias) return self.cb.linearNoBias(activation, w, rows, in_dim, out_dim);
        const b = try self.get(pattern, layer, ".bias");
        defer self.cb.free(b);
        return self.cb.linear(activation, w, b, rows, in_dim, out_dim);
    }

    fn layerNorm(self: *Weights, input: CT, dim: usize, pattern: []const u8, layer: usize) !CT {
        const g = try self.get(pattern, layer, ".weight");
        defer self.cb.free(g);
        const b = try self.get(pattern, layer, ".bias");
        defer self.cb.free(b);
        const uploaded = try self.resident(input);
        defer if (uploaded) |value| self.cb.free(value);
        return self.cb.layerNorm(uploaded orelse input, g, b, dim, layer_norm_eps);
    }
};

/// Verify the checkpoint contains every tensor the forward reads, in the
/// layout `config` names.
pub fn validateWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    if (config.encoder == .sortformer) return sortformer.validateWeights(config, context, contains);
    const names = namesFor(config.layout);
    const Check = struct {
        fn pair(ctx: @TypeOf(context), pattern: []const u8, layer: usize, bias: bool) !void {
            var buf: [160]u8 = undefined;
            if (!contains(ctx, try tensorName(&buf, pattern, layer, ".weight"))) return error.MissingWeight;
            if (bias and !contains(ctx, try tensorName(&buf, pattern, layer, ".bias"))) return error.MissingWeight;
        }
    };
    try Check.pair(context, names.embed, 0, false);
    try Check.pair(context, names.input_norm, 0, true);
    try Check.pair(context, names.final_norm, 0, true);
    for (0..config.num_hidden_layers) |layer| {
        for ([_][]const u8{ names.ln1, names.ln2, names.fc1, names.fc2, names.o_proj }) |pattern| try Check.pair(context, pattern, layer, true);
        if (names.qkv) |qkv| {
            try Check.pair(context, qkv, layer, false);
        } else for ([_][]const u8{ names.q, names.k, names.v }) |pattern| try Check.pair(context, pattern, layer, false);
    }
    try Check.pair(context, names.proj, 0, true);
    try Check.pair(context, names.upsampler, 0, true);
    try Check.pair(context, names.cls_dense, 0, true);
    try Check.pair(context, names.cls_out, 0, true);
    if (!contains(context, names.silence)) return error.MissingWeight;
}

fn shapeI64(dims: anytype) [dims.len]i64 {
    var out: [dims.len]i64 = undefined;
    inline for (dims, 0..) |d, i| out[i] = @intCast(d);
    return out;
}

/// Number of encoder frames for `frames` spectrogram frames: the last
/// incomplete group is zero-padded.
pub fn embedFrames(config: Config, frames: usize) usize {
    if (config.encoder == .sortformer) return sortformer.embedFrames(config, frames);
    const factor: usize = config.subsampling_factor;
    return (frames + factor - 1) / factor;
}

/// Stack and project time-major log-mel features `[frames, n_mels]` into
/// host encoder embeddings `[embedFrames(frames), hidden]`. Caller frees.
pub fn embed(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize) ![]f32 {
    if (config.encoder == .sortformer) return sortformer.embed(cb, allocator, config, features, frames);
    const mels: usize = config.num_mel_bins;
    if (frames == 0 or features.len != frames * mels) return error.InvalidInputShape;
    const factor: usize = config.subsampling_factor;
    const rows = embedFrames(config, frames);
    const stacked = try allocator.alloc(f32, rows * factor * mels);
    defer allocator.free(stacked);
    @memcpy(stacked[0..features.len], features);
    @memset(stacked[features.len..], 0);
    var w = Weights{ .cb = cb, .names = namesFor(config.layout) };
    const input = try cb.fromFloat32Shape(stacked, &.{ @intCast(rows), @intCast(factor * mels) });
    defer cb.free(input);
    const projected = try w.linear(input, rows, factor * mels, config.hidden_size, false, w.names.embed, 0);
    defer cb.free(projected);
    return cb.toFloat32(projected, allocator);
}

/// `embed` over features already on the backend, `[frames, n_mels]`
/// (`pipelines/log_mel_graph.zig`). The tensor stays the caller's.
pub fn embedTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: CT, frames: usize) ![]f32 {
    if (config.encoder == .sortformer) return sortformer.embedTensor(cb, allocator, config, features, frames);
    const mels: usize = config.num_mel_bins;
    if (frames == 0) return error.InvalidInputShape;
    const factor: usize = config.subsampling_factor;
    const rows = embedFrames(config, frames);
    // Zero frames complete the last stack.
    const missing = rows * factor - frames;
    const full = if (missing == 0) features else blk: {
        const tail = if (try cb.zeroTensor(missing, mels)) |zeroed| zeroed else upload: {
            const zeros = try allocator.alloc(f32, missing * mels);
            defer allocator.free(zeros);
            @memset(zeros, 0);
            break :upload try cb.fromFloat32Shape(zeros, &.{ @intCast(missing), @intCast(mels) });
        };
        defer cb.free(tail);
        break :blk try cb.concatRows2D(allocator, features, tail, frames, missing, mels);
    };
    defer if (missing != 0) cb.free(full);
    var w = Weights{ .cb = cb, .names = namesFor(config.layout) };
    const input = try cb.primReshape(full, &.{ @intCast(rows), @intCast(factor * mels) });
    defer cb.free(input);
    const projected = try w.linear(input, rows, factor * mels, config.hidden_size, false, w.names.embed, 0);
    defer cb.free(projected);
    return cb.toFloat32(projected, allocator);
}

/// The learned embedding that fills the reserved silence slots of a
/// compressed speaker cache. Caller frees.
pub fn silenceEmbedding(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config) ![]f32 {
    // Sortformer learns no silence embedding: the speaker cache keeps a
    // running mean of silent frames, starting from zero.
    if (config.encoder == .sortformer) {
        const zero = try allocator.alloc(f32, config.hidden_size);
        @memset(zero, 0);
        return zero;
    }
    const tensor = try cb.getWeight(namesFor(config.layout).silence);
    defer cb.free(tensor);
    return cb.toFloat32(tensor, allocator);
}

/// One encoder step over host embeddings `[rows, hidden]` (cached frames,
/// look-back, chunk and look-ahead, positions restarting at 0). Returns the
/// speaker logits of every input frame at the spectrogram rate,
/// `[rows * subsampling_factor, num_speakers]`, on the host. Caller frees.
/// The encoder's checkpoint-only state between steps (Sortformer's
/// FastConformer; the rotary encoder keeps none).
pub const EncoderCaches = sortformer.Caches;

/// Fill `caches` for steps of up to `rows` embedded frames.
pub fn warmEncoderCaches(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, rows: usize, caches: *EncoderCaches) !void {
    if (config.encoder == .sortformer) try sortformer.warmCaches(cb, allocator, config, rows, caches);
}

pub fn stepLogits(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, embeds: []const f32, rows: usize, caches: ?*EncoderCaches) ![]f32 {
    if (config.encoder == .sortformer) return sortformer.stepLogits(cb, allocator, config, embeds, rows, caches);
    const d: usize = config.hidden_size;
    if (rows == 0 or embeds.len != rows * d) return error.InvalidInputShape;
    var w = Weights{ .cb = cb, .names = namesFor(config.layout) };

    const input = try cb.fromFloat32Shape(embeds, &.{ @intCast(rows), @intCast(d) });
    defer cb.free(input);
    var x = try w.layerNorm(input, d, w.names.input_norm, 0);
    errdefer cb.free(x);
    for (0..config.num_hidden_layers) |layer| {
        const next = try encoderLayer(cb, config, &w, layer, x, rows);
        cb.free(x);
        x = next;
    }
    const encoded = try w.layerNorm(x, d, w.names.final_norm, 0);
    cb.free(x);
    defer cb.free(encoded);

    const logits = try head(cb, config, &w, encoded, rows);
    defer cb.free(logits);
    return cb.toFloat32(logits, allocator);
}

fn encoderLayer(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, input: CT, rows: usize) !CT {
    const d: usize = config.hidden_size;
    const normed = try w.layerNorm(input, d, w.names.ln1, layer);
    defer cb.free(normed);
    const attn = try selfAttention(cb, config, w, layer, normed, rows);
    defer cb.free(attn);
    // The projection is the first operand of each residual add, where a
    // plan can fold the add into the projection's store.
    const x = try cb.add(attn, input);
    defer cb.free(x);

    const normed2 = try w.layerNorm(x, d, w.names.ln2, layer);
    defer cb.free(normed2);
    const up = try w.linear(normed2, rows, d, config.intermediate_size, true, w.names.fc1, layer);
    defer cb.free(up);
    const act = if (try cb.geluExact(up)) |exact| exact else try cb.gelu(up);
    defer cb.free(act);
    const down = try w.linear(act, rows, config.intermediate_size, d, true, w.names.fc2, layer);
    defer cb.free(down);
    return cb.add(down, x);
}

fn selfAttention(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, input: CT, rows: usize) !CT {
    const d: usize = config.hidden_size;
    const heads: usize = config.num_attention_heads;
    const head_dim: usize = config.headDim();
    var q: CT = undefined;
    var k: CT = undefined;
    var v: CT = undefined;
    if (w.names.qkv) |fused| {
        const qkv = try w.linear(input, rows, d, 3 * d, false, fused, layer);
        defer cb.free(qkv);
        q = try cb.sliceLastDim(qkv, 0, d);
        errdefer cb.free(q);
        k = try cb.sliceLastDim(qkv, d, 2 * d);
        errdefer cb.free(k);
        v = try cb.sliceLastDim(qkv, 2 * d, 3 * d);
    } else {
        q = try w.linear(input, rows, d, d, false, w.names.q, layer);
        errdefer cb.free(q);
        k = try w.linear(input, rows, d, d, false, w.names.k, layer);
        errdefer cb.free(k);
        v = try w.linear(input, rows, d, d, false, w.names.v, layer);
    }
    defer cb.free(q);
    defer cb.free(k);
    defer cb.free(v);
    // Rotate-half RoPE over the full head; positions restart at every step.
    const q_rot = try cb.rope(q, rows, head_dim, head_dim, config.rope_theta, 1.0, 0, false);
    defer cb.free(q_rot);
    const k_rot = try cb.rope(k, rows, head_dim, head_dim, config.rope_theta, 1.0, 0, false);
    defer cb.free(k_rot);
    const context = try unmaskedAttention(cb, q_rot, k_rot, v, rows, heads, head_dim);
    defer cb.free(context);
    return w.linear(context, rows, d, d, true, w.names.o_proj, layer);
}

/// `ANTFLY_DIARIZATION_TILE_ATTENTION=0` keeps the one-query-row attention
/// for every step length.
fn tileAttention() bool {
    const value = platform.env.getenv("ANTFLY_DIARIZATION_TILE_ATTENTION") orelse return true;
    return !std.mem.eql(u8, value, "0");
}

/// `ANTFLY_DIARIZATION_TILE_ATTENTION_MIN_ROWS` moves the step length above
/// which the query-tile schedule applies (default 256).
fn tileAttentionMinRows() usize {
    const value = platform.env.getenv("ANTFLY_DIARIZATION_TILE_ATTENTION_MIN_ROWS") orelse return 256;
    return std.fmt.parseInt(usize, value, 10) catch 256;
}

/// Unmasked attention of one step. Past 256 rows a Metal step takes the
/// backend's F32 query-tile schedule, which shares each key tile across 32
/// queries; the one-row kernel recomputes every score per output channel
/// and was two thirds of a long step's GPU time. Operands, probabilities
/// and accumulation stay F32, so activity probabilities move by rounding
/// only (1.5e-6 at most on three minutes of speech). A CUDA step takes the
/// backend's query-tile schedule (`unmaskedAttentionQueryTiles`): its dense
/// kernel holds at most 512 scores, and longer steps (every step once the
/// speaker cache fills, 684 rows) fell to one thread per output element.
fn unmaskedAttention(cb: *const ComputeBackend, q: CT, k: CT, v: CT, rows: usize, heads: usize, head_dim: usize) !CT {
    if (rows > tileAttentionMinRows() and tileAttention()) {
        if (cb.traits().tiled_unmasked_attention)
            return cb.scaledDotProductAttentionEmbeddingGemma2Vision(q, k, v, 1, rows, heads, head_dim);
        if (try cb.scaledDotProductAttentionUnmaskedQueryTiles(q, k, v, 1, rows, heads, head_dim)) |output| return output;
    }
    return cb.scaledDotProductAttention(q, k, v, &.{}, null, 1, rows, heads, head_dim);
}

/// Projection, sub-pixel upsampling and the speaker classifier:
/// `[rows, hidden]` encoder output to `[rows * factor, speakers]` logits.
fn head(cb: *const ComputeBackend, config: Config, w: *Weights, encoded: CT, rows: usize) !CT {
    const d: usize = config.hidden_size;
    const h: usize = config.head_hidden_size;
    const factor: usize = config.subsampling_factor;
    const projected = try w.linear(encoded, rows, d, h, true, w.names.proj, 0);
    defer cb.free(projected);

    // Conv1d over time: [rows, h] -> NCT [1, h, rows] -> [1, h * factor, rows].
    const channels_first = try cb.primTranspose(projected, &.{ 1, 0 }, &shapeI64(.{ rows, h }));
    defer cb.free(channels_first);
    const conv_in = try cb.primReshape(channels_first, &shapeI64(.{ 1, h, rows }));
    defer cb.free(conv_in);
    const conv_w = try w.get(w.names.upsampler, 0, ".weight");
    defer cb.free(conv_w);
    const conv_b = try w.get(w.names.upsampler, 0, ".bias");
    defer cb.free(conv_b);
    const conv = try cb.conv1d(conv_in, conv_w, conv_b, 1, h, h * factor, rows, 3, 1, 1);
    defer cb.free(conv);
    // [1, h * factor, rows] -> [rows, h * factor] -> [rows * factor, h]: the
    // output channels of each frame are `factor` consecutive sub-frames.
    const conv_rows = try cb.primReshape(conv, &shapeI64(.{ h * factor, rows }));
    defer cb.free(conv_rows);
    const time_major = try cb.primTranspose(conv_rows, &.{ 1, 0 }, &shapeI64(.{ h * factor, rows }));
    defer cb.free(time_major);
    const frames = rows * factor;
    const upsampled = try cb.primReshape(time_major, &shapeI64(.{ frames, h }));
    defer cb.free(upsampled);

    const act1 = try cb.relu(upsampled);
    defer cb.free(act1);
    const dense = try w.linear(act1, frames, h, h, true, w.names.cls_dense, 0);
    defer cb.free(dense);
    const act2 = try cb.relu(dense);
    defer cb.free(act2);
    return w.linear(act2, frames, h, config.num_speakers, true, w.names.cls_out, 0);
}
