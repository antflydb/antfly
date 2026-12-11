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
//! the embeddings that state assembles. Tensor names follow the Hugging Face
//! `transformers` checkpoint.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const model = @import("../models/nemotron3_diarization.zig");

pub const Config = model.Config;

const layer_norm_eps: f32 = 1e-5;

const Weights = struct {
    cb: *const ComputeBackend,
    buf: [256]u8 = undefined,

    fn get(self: *Weights, comptime fmt: []const u8, args: anytype) !CT {
        return self.cb.getWeight(std.fmt.bufPrint(&self.buf, fmt, args) catch return error.NameTooLong);
    }

    fn resident(self: *Weights, input: CT) !?CT {
        return if (self.cb.kind() == .metal) try self.cb.ensureDeviceResident(input) else null;
    }

    fn linear(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, bias: bool, comptime fmt: []const u8, args: anytype) !CT {
        const w = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(w);
        const uploaded = try self.resident(input);
        defer if (uploaded) |value| self.cb.free(value);
        const activation = uploaded orelse input;
        if (!bias) return self.cb.linearNoBias(activation, w, rows, in_dim, out_dim);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        return self.cb.linear(activation, w, b, rows, in_dim, out_dim);
    }

    fn layerNorm(self: *Weights, input: CT, dim: usize, comptime fmt: []const u8, args: anytype) !CT {
        const g = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(g);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        const uploaded = try self.resident(input);
        defer if (uploaded) |value| self.cb.free(value);
        return self.cb.layerNorm(uploaded orelse input, g, b, dim, layer_norm_eps);
    }
};

/// Verify the checkpoint contains every tensor the forward reads.
pub fn validateWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    const Check = struct {
        fn one(ctx: @TypeOf(context), name: []const u8) !void {
            if (!contains(ctx, name)) return error.MissingWeight;
        }

        fn pair(ctx: @TypeOf(context), comptime prefix: []const u8, args: anytype, bias: bool) !void {
            var buf: [160]u8 = undefined;
            try one(ctx, try std.fmt.bufPrint(&buf, prefix ++ ".weight", args));
            if (bias) try one(ctx, try std.fmt.bufPrint(&buf, prefix ++ ".bias", args));
        }
    };
    try Check.pair(context, "model.audio_tower.embedder.projection", .{}, false);
    try Check.pair(context, "model.audio_tower.input_layer_norm", .{}, true);
    try Check.pair(context, "model.audio_tower.layer_norm", .{}, true);
    for (0..config.num_hidden_layers) |layer| {
        inline for (.{ "layer_norm1", "layer_norm2", "mlp.fc1", "mlp.fc2", "self_attn.o_proj" }) |name| {
            try Check.pair(context, "model.audio_tower.layers.{d}." ++ name, .{layer}, true);
        }
        inline for (.{ "self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj" }) |name| {
            try Check.pair(context, "model.audio_tower.layers.{d}." ++ name, .{layer}, false);
        }
    }
    try Check.pair(context, "model.proj", .{}, true);
    try Check.pair(context, "model.upsampler.conv", .{}, true);
    try Check.pair(context, "classifier.dense", .{}, true);
    try Check.pair(context, "classifier.out_proj", .{}, true);
    try Check.one(context, "silence_embeds");
}

fn shapeI64(dims: anytype) [dims.len]i64 {
    var out: [dims.len]i64 = undefined;
    inline for (dims, 0..) |d, i| out[i] = @intCast(d);
    return out;
}

/// Number of encoder frames for `frames` spectrogram frames: the last
/// incomplete group is zero-padded.
pub fn embedFrames(config: Config, frames: usize) usize {
    const factor: usize = config.subsampling_factor;
    return (frames + factor - 1) / factor;
}

/// Stack and project time-major log-mel features `[frames, n_mels]` into
/// host encoder embeddings `[embedFrames(frames), hidden]`. Caller frees.
pub fn embed(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize) ![]f32 {
    const mels: usize = config.num_mel_bins;
    if (frames == 0 or features.len != frames * mels) return error.InvalidInputShape;
    const factor: usize = config.subsampling_factor;
    const rows = embedFrames(config, frames);
    const stacked = try allocator.alloc(f32, rows * factor * mels);
    defer allocator.free(stacked);
    @memcpy(stacked[0..features.len], features);
    @memset(stacked[features.len..], 0);
    var w = Weights{ .cb = cb };
    const input = try cb.fromFloat32Shape(stacked, &.{ @intCast(rows), @intCast(factor * mels) });
    defer cb.free(input);
    const projected = try w.linear(input, rows, factor * mels, config.hidden_size, false, "model.audio_tower.embedder.projection", .{});
    defer cb.free(projected);
    return cb.toFloat32(projected, allocator);
}

/// The learned embedding that fills the reserved silence slots of a
/// compressed speaker cache. Caller frees.
pub fn silenceEmbedding(cb: *const ComputeBackend, allocator: std.mem.Allocator) ![]f32 {
    const tensor = try cb.getWeight("silence_embeds");
    defer cb.free(tensor);
    return cb.toFloat32(tensor, allocator);
}

/// One encoder step over host embeddings `[rows, hidden]` (cached frames,
/// look-back, chunk and look-ahead, positions restarting at 0). Returns the
/// speaker logits of every input frame at the spectrogram rate,
/// `[rows * subsampling_factor, num_speakers]`, on the host. Caller frees.
pub fn stepLogits(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, embeds: []const f32, rows: usize) ![]f32 {
    const d: usize = config.hidden_size;
    if (rows == 0 or embeds.len != rows * d) return error.InvalidInputShape;
    var w = Weights{ .cb = cb };

    const input = try cb.fromFloat32Shape(embeds, &.{ @intCast(rows), @intCast(d) });
    defer cb.free(input);
    var x = try w.layerNorm(input, d, "model.audio_tower.input_layer_norm", .{});
    errdefer cb.free(x);
    for (0..config.num_hidden_layers) |layer| {
        const next = try encoderLayer(cb, config, &w, layer, x, rows);
        cb.free(x);
        x = next;
    }
    const encoded = try w.layerNorm(x, d, "model.audio_tower.layer_norm", .{});
    cb.free(x);
    defer cb.free(encoded);

    const logits = try head(cb, config, &w, encoded, rows);
    defer cb.free(logits);
    return cb.toFloat32(logits, allocator);
}

fn encoderLayer(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, input: CT, rows: usize) !CT {
    const d: usize = config.hidden_size;
    const normed = try w.layerNorm(input, d, "model.audio_tower.layers.{d}.layer_norm1", .{layer});
    defer cb.free(normed);
    const attn = try selfAttention(cb, config, w, layer, normed, rows);
    defer cb.free(attn);
    const x = try cb.add(input, attn);
    defer cb.free(x);

    const normed2 = try w.layerNorm(x, d, "model.audio_tower.layers.{d}.layer_norm2", .{layer});
    defer cb.free(normed2);
    const up = try w.linear(normed2, rows, d, config.intermediate_size, true, "model.audio_tower.layers.{d}.mlp.fc1", .{layer});
    defer cb.free(up);
    const act = if (try cb.geluExact(up)) |exact| exact else try cb.gelu(up);
    defer cb.free(act);
    const down = try w.linear(act, rows, config.intermediate_size, d, true, "model.audio_tower.layers.{d}.mlp.fc2", .{layer});
    defer cb.free(down);
    return cb.add(x, down);
}

fn selfAttention(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, input: CT, rows: usize) !CT {
    const d: usize = config.hidden_size;
    const heads: usize = config.num_attention_heads;
    const head_dim: usize = config.headDim();
    const q = try w.linear(input, rows, d, d, false, "model.audio_tower.layers.{d}.self_attn.q_proj", .{layer});
    defer cb.free(q);
    const k = try w.linear(input, rows, d, d, false, "model.audio_tower.layers.{d}.self_attn.k_proj", .{layer});
    defer cb.free(k);
    const v = try w.linear(input, rows, d, d, false, "model.audio_tower.layers.{d}.self_attn.v_proj", .{layer});
    defer cb.free(v);
    // Rotate-half RoPE over the full head; positions restart at every step.
    const q_rot = try cb.rope(q, rows, head_dim, head_dim, config.rope_theta, 1.0, 0, false);
    defer cb.free(q_rot);
    const k_rot = try cb.rope(k, rows, head_dim, head_dim, config.rope_theta, 1.0, 0, false);
    defer cb.free(k_rot);
    const context = try cb.scaledDotProductAttention(q_rot, k_rot, v, &.{}, null, 1, rows, heads, head_dim);
    defer cb.free(context);
    return w.linear(context, rows, d, d, true, "model.audio_tower.layers.{d}.self_attn.o_proj", .{layer});
}

/// Projection, sub-pixel upsampling and the speaker classifier:
/// `[rows, hidden]` encoder output to `[rows * factor, speakers]` logits.
fn head(cb: *const ComputeBackend, config: Config, w: *Weights, encoded: CT, rows: usize) !CT {
    const d: usize = config.hidden_size;
    const h: usize = config.head_hidden_size;
    const factor: usize = config.subsampling_factor;
    const projected = try w.linear(encoded, rows, d, h, true, "model.proj", .{});
    defer cb.free(projected);

    // Conv1d over time: [rows, h] -> NCT [1, h, rows] -> [1, h * factor, rows].
    const channels_first = try cb.primTranspose(projected, &.{ 1, 0 }, &shapeI64(.{ rows, h }));
    defer cb.free(channels_first);
    const conv_in = try cb.primReshape(channels_first, &shapeI64(.{ 1, h, rows }));
    defer cb.free(conv_in);
    const conv_w = try w.get("model.upsampler.conv.weight", .{});
    defer cb.free(conv_w);
    const conv_b = try w.get("model.upsampler.conv.bias", .{});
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
    const dense = try w.linear(act1, frames, h, h, true, "classifier.dense", .{});
    defer cb.free(dense);
    const act2 = try cb.relu(dense);
    defer cb.free(act2);
    return w.linear(act2, frames, h, config.num_speakers, true, "classifier.out_proj", .{});
}
