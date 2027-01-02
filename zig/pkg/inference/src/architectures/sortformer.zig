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

//! NVIDIA streaming Sortformer (`diar_streaming_sortformer_4spk-v2` and
//! `-v2.1`) over `ComputeBackend`, as NeMo's `SortformerEncLabelModel` runs
//! it, from the GGUF layout of NVIDIA's export (NeMo tensor names):
//!
//! - Embedder: the FastConformer's convolutional subsampling (one frame per
//!   80 ms), unscaled; the streaming state caches these.
//! - Encoder: the FastConformer layers (input scaled by sqrt(d_model),
//!   relative positions over the step), a projection to the Transformer
//!   width, and post-norm Transformer layers without positions.
//! - Head: ReLU, a dense layer, ReLU and one logit per speaker slot.
//!
//! Logits are per 80 ms frame; `stepLogits` repeats each `subsampling_factor`
//! times so the shared pipeline, which averages sub-frame probabilities back
//! to the encoder rate, sees exactly the model's probabilities.
//!
//! The FastConformer is `architectures/parakeet.zig`'s, which reads the
//! `transformers` Parakeet tensor names under `encoder.`; `storeName` maps
//! them to the checkpoint's NeMo names for a `RenamedStore`.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const model = @import("../models/nemotron3_diarization.zig");
const parakeet = @import("parakeet.zig");
const parakeet_model = @import("../models/parakeet.zig");
const parakeet_nemo_names = @import("../models/parakeet_nemo_names.zig");

pub const Config = model.Config;

const layer_norm_eps: f32 = 1e-5;

/// Tensor names outside the FastConformer, without `.weight`/`.bias`; `#`
/// stands for the Transformer layer index.
const names = struct {
    const proj = "encoder_proj";
    const q = "transformer.layers.#.first_sub_layer.query_net";
    const k = "transformer.layers.#.first_sub_layer.key_net";
    const v = "transformer.layers.#.first_sub_layer.value_net";
    const o = "transformer.layers.#.first_sub_layer.out_projection";
    const ln1 = "transformer.layers.#.layer_norm_1";
    const fc1 = "transformer.layers.#.second_sub_layer.dense_in";
    const fc2 = "transformer.layers.#.second_sub_layer.dense_out";
    const ln2 = "transformer.layers.#.layer_norm_2";
    const hidden = "head.first_hidden_to_hidden";
    const speakers = "head.single_hidden_to_spks";
};

/// Whether the checkpoint has the Transformer's key bias (NeMo's has).
pub fn hasKeyBias(context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) bool {
    return contains(context, "transformer.layers.0.first_sub_layer.key_net.bias");
}

/// Checkpoint name of a FastConformer tensor the Parakeet encoder reads
/// (`encoder.…` in `transformers` Parakeet naming), or null when the name is
/// the checkpoint's own.
pub fn storeName(buf: []u8, name: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, name, "encoder.")) return null;
    return parakeet_nemo_names.toStore(buf, name);
}

/// The name the forward reads a checkpoint tensor under (the inverse of
/// `storeName`), or null when it is the checkpoint's own.
pub fn modelName(buf: []u8, store_name: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, store_name, "encoder.")) return null;
    return parakeet_nemo_names.toModel(buf, store_name);
}

/// Checkpoint tensors the forward never reads: NeMo's mel filterbank and
/// sinusoidal table are recomputed.
pub fn unused(name: []const u8) bool {
    return parakeet_nemo_names.unused(name);
}

fn tensorName(buf: []u8, pattern: []const u8, layer: usize, suffix: []const u8) ![]const u8 {
    var w: std.Io.Writer = .fixed(buf);
    for (pattern) |c| {
        if (c == '#') w.print("{d}", .{layer}) catch return error.NameTooLong else w.writeByte(c) catch return error.NameTooLong;
    }
    w.writeAll(suffix) catch return error.NameTooLong;
    return w.buffered();
}

/// The FastConformer as Parakeet's encoder sees it. Scaling stays with the
/// encoder step, so cached embeddings are the raw subsampled frames.
pub fn fastConformer(config: Config) parakeet_model.Config {
    return .{
        .hidden_size = config.hidden_size,
        .intermediate_size = config.intermediate_size,
        .num_hidden_layers = config.num_hidden_layers,
        .num_attention_heads = config.num_attention_heads,
        .num_mel_bins = config.num_mel_bins,
        .conv_kernel_size = config.sortformer.conv_kernel_size,
        .subsampling_conv_channels = config.sortformer.subsampling_conv_channels,
        .subsampling_factor = config.subsampling_factor,
        .scale_input = false,
        .attention_bias = config.sortformer.use_bias,
        .convolution_bias = config.sortformer.use_bias,
        .sampling_rate = config.sampling_rate,
        .n_fft = config.n_fft,
        .win_length = config.win_length,
        .hop_length = config.hop_length,
        .preemphasis = config.preemphasis,
    };
}

/// Verify the checkpoint holds every tensor the forward reads. `contains`
/// sees the checkpoint's own names.
pub fn validateWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    const Renamed = struct {
        inner: @TypeOf(context),
        fn has(self: @This(), name: []const u8) bool {
            var buf: [256]u8 = undefined;
            return contains(self.inner, storeName(&buf, name) orelse name);
        }
    };
    try parakeet.validateEncoderWeights(fastConformer(config), Renamed{ .inner = context }, Renamed.has);
    var buf: [160]u8 = undefined;
    const Check = struct {
        fn pair(ctx: @TypeOf(context), b: []u8, pattern: []const u8, layer: usize, bias: bool) !void {
            if (!contains(ctx, try tensorName(b, pattern, layer, ".weight"))) return error.MissingWeight;
            if (bias and !contains(ctx, try tensorName(b, pattern, layer, ".bias"))) return error.MissingWeight;
        }
    };
    try Check.pair(context, &buf, names.proj, 0, true);
    for (0..config.sortformer.transformer_layers) |layer| {
        for ([_][]const u8{ names.q, names.v, names.o, names.ln1, names.fc1, names.fc2, names.ln2 }) |pattern| try Check.pair(context, &buf, pattern, layer, true);
        try Check.pair(context, &buf, names.k, layer, false);
    }
    try Check.pair(context, &buf, names.hidden, 0, true);
    try Check.pair(context, &buf, names.speakers, 0, true);
}

const Weights = struct {
    cb: *const ComputeBackend,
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

    /// `relu(x · wᵀ + bias)`, fused when the backend can.
    fn linearRelu(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, pattern: []const u8, layer: usize) !CT {
        if (self.cb.vtable.linearRelu != null) {
            const w = try self.get(pattern, layer, ".weight");
            defer self.cb.free(w);
            const b = try self.get(pattern, layer, ".bias");
            defer self.cb.free(b);
            if (try self.cb.linearRelu(input, w, b, rows, in_dim, out_dim)) |out| return out;
        }
        const linear_out = try self.linear(input, rows, in_dim, out_dim, true, pattern, layer);
        defer self.cb.free(linear_out);
        return self.cb.relu(linear_out);
    }

    /// `LayerNorm(a + b)`, fused when the backend can.
    fn addLayerNorm(self: *Weights, a: CT, b: CT, dim: usize, pattern: []const u8, layer: usize) !CT {
        const g = try self.get(pattern, layer, ".weight");
        defer self.cb.free(g);
        const beta = try self.get(pattern, layer, ".bias");
        defer self.cb.free(beta);
        if (try self.cb.addLayerNormSum(a, b, g, beta, dim, layer_norm_eps)) |fused| {
            self.cb.free(fused.sum);
            return fused.normed;
        }
        const sum = try self.cb.add(a, b);
        defer self.cb.free(sum);
        const uploaded = try self.resident(sum);
        defer if (uploaded) |value| self.cb.free(value);
        return self.cb.layerNorm(uploaded orelse sum, g, beta, dim, layer_norm_eps);
    }
};

/// Encoder frames for `frames` spectrogram frames, as NeMo's subsampling
/// lengths count them (each stride-2 stage rounds up).
pub fn embedFrames(config: Config, frames: usize) usize {
    const factor: usize = config.subsampling_factor;
    return (frames + factor - 1) / factor;
}

/// Subsample time-major log-mel features `[frames, n_mels]` into host
/// embeddings `[embedFrames(frames), hidden]`. Caller frees.
pub fn embed(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize) ![]f32 {
    const sub = try parakeet.subsample(cb, fastConformer(config), features, frames);
    defer cb.free(sub.hidden);
    if (sub.frames != embedFrames(config, frames)) return error.InvalidInputShape;
    return cb.toFloat32(sub.hidden, allocator);
}

/// `embed` over features already on the backend, `[frames, n_mels]`.
pub fn embedTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: CT, frames: usize) ![]f32 {
    const sub = try parakeet.subsampleTensor(cb, fastConformer(config), features, frames);
    defer cb.free(sub.hidden);
    if (sub.frames != embedFrames(config, frames)) return error.InvalidInputShape;
    return cb.toFloat32(sub.hidden, allocator);
}

/// One encoder step over host embeddings `[rows, hidden]` (cache, FIFO,
/// look-back, chunk and look-ahead). Returns speaker logits
/// `[rows * subsampling_factor, num_speakers]`, each frame's repeated per
/// sub-frame, on the host. Caller frees.
/// The FastConformer's checkpoint-only state between steps: projected
/// relative positions and folded depthwise convolutions, on the backend that
/// runs the steps.
pub const Caches = struct {
    positions: parakeet.PositionCache,
    convolutions: parakeet.ConvolutionCache,

    pub fn init(allocator: std.mem.Allocator) Caches {
        return .{ .positions = .{ .allocator = allocator }, .convolutions = .{ .owner_allocator = allocator } };
    }

    pub fn deinit(self: *Caches, cb: *const ComputeBackend, allocator: std.mem.Allocator) void {
        self.convolutions.deinit(cb, allocator);
        self.positions.deinit(cb);
    }
};

/// Fill `caches` for steps of up to `rows` embedded frames, so a step makes
/// the same backend calls on its first run as on every later one.
pub fn warmCaches(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, rows: usize, caches: *Caches) !void {
    try parakeet.warmEncoderCaches(cb, allocator, fastConformer(config), rows, &caches.positions, &caches.convolutions);
}

pub fn stepLogits(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, embeds: []const f32, rows: usize, caches: ?*Caches) ![]f32 {
    const d: usize = config.hidden_size;
    if (rows == 0 or embeds.len != rows * d) return error.InvalidInputShape;
    var w = Weights{ .cb = cb };

    const scaled = try allocator.dupe(f32, embeds);
    defer allocator.free(scaled);
    if (config.sortformer.xscaling) {
        const factor = @sqrt(@as(f32, @floatFromInt(d)));
        for (scaled) |*value| value.* *= factor;
    }
    // The first conformer block reads the step input several times; move it
    // to the device once.
    const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(scaled, &.{ @intCast(rows), @intCast(d) }));
    const encoded = try parakeet.encodeLayers(cb, allocator, fastConformer(config), input, rows, if (caches) |value| &value.positions else null, if (caches) |value| &value.convolutions else null);
    defer cb.free(encoded);

    const h: usize = config.head_hidden_size;
    var x = try w.linear(encoded, rows, d, h, true, names.proj, 0);
    errdefer cb.free(x);
    for (0..config.sortformer.transformer_layers) |layer| {
        const next = try transformerLayer(cb, config, &w, layer, x, rows);
        cb.free(x);
        x = next;
    }
    defer cb.free(x);

    const act1 = try cb.relu(x);
    defer cb.free(act1);
    const act2 = try w.linearRelu(act1, rows, h, h, names.hidden, 0);
    defer cb.free(act2);
    const logits = try w.linear(act2, rows, h, config.num_speakers, true, names.speakers, 0);
    defer cb.free(logits);
    const frame_logits = try cb.toFloat32(logits, allocator);
    defer allocator.free(frame_logits);
    return repeatFrames(allocator, frame_logits, rows, config.num_speakers, config.subsampling_factor);
}

/// `[rows, speakers]` to `[rows * factor, speakers]`, each row repeated.
fn repeatFrames(allocator: std.mem.Allocator, logits: []const f32, rows: usize, speakers: usize, factor: usize) ![]f32 {
    const out = try allocator.alloc(f32, rows * factor * speakers);
    for (0..rows) |row| {
        for (0..factor) |sub| @memcpy(out[(row * factor + sub) * speakers ..][0..speakers], logits[row * speakers ..][0..speakers]);
    }
    return out;
}

/// Post-norm Transformer layer: x = LN1(x + MHA(x)); x = LN2(x + FFN(x)).
fn transformerLayer(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, input: CT, rows: usize) !CT {
    const h: usize = config.head_hidden_size;
    const heads: usize = config.sortformer.transformer_heads;
    const q = try w.linear(input, rows, h, h, true, names.q, layer);
    defer cb.free(q);
    const k = try w.linear(input, rows, h, h, config.sortformer.key_bias, names.k, layer);
    defer cb.free(k);
    const v = try w.linear(input, rows, h, h, true, names.v, layer);
    defer cb.free(v);
    const context = try cb.scaledDotProductAttention(q, k, v, &.{}, null, 1, rows, heads, h / heads);
    defer cb.free(context);
    const attn = try w.linear(context, rows, h, h, true, names.o, layer);
    defer cb.free(attn);
    const x1 = try w.addLayerNorm(input, attn, h, names.ln1, layer);
    defer cb.free(x1);

    const inner: usize = config.sortformer.transformer_inner_size;
    const act = try w.linearRelu(x1, rows, h, inner, names.fc1, layer);
    defer cb.free(act);
    const down = try w.linear(act, rows, inner, h, true, names.fc2, layer);
    defer cb.free(down);
    return w.addLayerNorm(x1, down, h, names.ln2, layer);
}

test "sortformer store names reach the FastConformer tensors" {
    var buf: [256]u8 = undefined;
    try std.testing.expectEqualStrings("encoder.layers.3.self_attn.linear_q.weight", storeName(&buf, "encoder.layers.3.self_attn.q_proj.weight").?);
    try std.testing.expectEqualStrings("encoder.pre_encode.out.bias", storeName(&buf, "encoder.subsampling.linear.bias").?);
    try std.testing.expectEqualStrings("encoder.layers.0.conv.batch_norm.running_var", storeName(&buf, "encoder.layers.0.conv.norm.running_var").?);
    try std.testing.expect(storeName(&buf, "encoder_proj.weight") == null);
    try std.testing.expectEqualStrings("encoder.layers.2.conv.norm.bias", modelName(&buf, "encoder.layers.2.conv.batch_norm.bias").?);
    try std.testing.expect(modelName(&buf, "transformer.layers.0.layer_norm_1.weight") == null);
    const repeated = try repeatFrames(std.testing.allocator, &.{ 1, 2, 3, 4 }, 2, 2, 2);
    defer std.testing.allocator.free(repeated);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 1, 2, 3, 4, 3, 4 }, repeated);
}
