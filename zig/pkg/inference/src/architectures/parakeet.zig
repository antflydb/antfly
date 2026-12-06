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

//! Parakeet speech recognition (NVIDIA FastConformer) over `ComputeBackend`.
//!
//! - Encoder: a stride-8 Conv2d subsampling stack (one dense conv, then
//!   depthwise-separable convs), then Conformer blocks: half-step FFN,
//!   Transformer-XL relative-position self-attention, a convolution module
//!   (pointwise conv + GLU, depthwise conv, batch norm, SiLU, pointwise conv),
//!   a second half-step FFN and a closing LayerNorm.
//! - CTC head: a 1x1 conv to vocabulary logits, greedy collapse.
//! - TDT head: an LSTM prediction network, an additive ReLU joint network
//!   that predicts a token and a frame duration, and greedy duration-aware
//!   decoding.
//!
//! The model is composed from portable backend operations only, so the same
//! code serves native CPU and WASM. Tensor names follow the Hugging Face
//! `transformers` checkpoint layout; the GGUF variants written by
//! `parakeet-export` keep those names.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const parakeet = @import("../models/parakeet.zig");

pub const Config = parakeet.Config;

const layer_norm_eps: f32 = 1e-5;
const batch_norm_eps: f32 = 1e-5;

// ---------------------------------------------------------------------------
// Small helpers

const Weights = struct {
    cb: *const ComputeBackend,
    buf: [256]u8 = undefined,

    fn name(self: *Weights, comptime fmt: []const u8, args: anytype) ![]const u8 {
        return std.fmt.bufPrint(&self.buf, fmt, args) catch error.NameTooLong;
    }

    fn get(self: *Weights, comptime fmt: []const u8, args: anytype) !CT {
        return self.cb.getWeight(try self.name(fmt, args));
    }

    fn host(self: *Weights, allocator: std.mem.Allocator, comptime fmt: []const u8, args: anytype) ![]f32 {
        const tensor = try self.get(fmt, args);
        defer self.cb.free(tensor);
        return self.cb.toFloat32(tensor, allocator);
    }

    /// `prefix.weight` (+ `prefix.bias` when `bias`) applied to `rows`.
    fn linear(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, bias: bool, comptime fmt: []const u8, args: anytype) !CT {
        const w = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(w);
        if (!bias) return self.cb.linearNoBias(input, w, rows, in_dim, out_dim);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        return self.cb.linear(input, w, b, rows, in_dim, out_dim);
    }

    fn layerNorm(self: *Weights, input: CT, dim: usize, comptime fmt: []const u8, args: anytype) !CT {
        const g = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(g);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        return self.cb.layerNorm(input, g, b, dim, layer_norm_eps);
    }
};

fn shapeI32(dims: anytype) [dims.len]i32 {
    var out: [dims.len]i32 = undefined;
    inline for (dims, 0..) |d, i| out[i] = @intCast(d);
    return out;
}

fn shapeI64(dims: anytype) [dims.len]i64 {
    var out: [dims.len]i64 = undefined;
    inline for (dims, 0..) |d, i| out[i] = @intCast(d);
    return out;
}

fn scale(cb: *const ComputeBackend, input: CT, factor: f32, count: usize) !CT {
    if (try cb.multiplyScalar(input, factor)) |scaled| return scaled;
    const shape = [_]i64{@intCast(count)};
    const one = [_]f32{factor};
    const scalar = try cb.fromFloat32Shape(&one, &.{1});
    defer cb.free(scalar);
    const broadcast = try cb.primBroadcastInDim(scalar, &shape, &.{0}, &.{1});
    defer cb.free(broadcast);
    return cb.multiply(input, broadcast);
}

/// `input [rows, dim] + vector [dim]` broadcast over rows.
fn addRowVector(cb: *const ComputeBackend, input: CT, vector: CT, rows: usize, dim: usize) !CT {
    const broadcast = try cb.primBroadcastInDim(vector, &shapeI64(.{ rows, dim }), &.{1}, &shapeI64(.{dim}));
    defer cb.free(broadcast);
    return cb.add(input, broadcast);
}

/// `[rows, heads * head_dim]` to `[heads, rows, head_dim]`.
fn splitHeads(cb: *const ComputeBackend, input: CT, rows: usize, heads: usize, head_dim: usize) !CT {
    const reshaped = try cb.primReshape(input, &shapeI64(.{ rows, heads, head_dim }));
    defer cb.free(reshaped);
    return cb.primTranspose(reshaped, &.{ 1, 0, 2 }, &shapeI64(.{ rows, heads, head_dim }));
}

/// `[heads, rows, head_dim]` to `[rows, heads * head_dim]`.
fn mergeHeads(cb: *const ComputeBackend, input: CT, rows: usize, heads: usize, head_dim: usize) !CT {
    const transposed = try cb.primTranspose(input, &.{ 1, 0, 2 }, &shapeI64(.{ heads, rows, head_dim }));
    defer cb.free(transposed);
    return cb.primReshape(transposed, &shapeI64(.{ rows, heads * head_dim }));
}

/// Batched `a [b, m, k] x b [b, n, k]^T -> [b, m, n]`.
fn batchedScores(cb: *const ComputeBackend, a: CT, b: CT, batch: usize, m: usize, n: usize, k: usize) !CT {
    return cb.primDotGeneral(a, b, &shapeI64(.{ batch, m, k }), &shapeI64(.{ batch, n, k }), &.{2}, &.{2}, &.{0}, &.{0});
}

/// Relative-position scores `raw [H, T, 2T-1]` (position index `k` holds
/// relative distance `T-1-k`) to `[H, T, T]` with `out[h,i,j] = raw[h,i,T-1-i+j]`.
/// This is the Transformer-XL pad/reshape shift, expressed with portable
/// primitives so the scores never leave the backend.
fn relShift(cb: *const ComputeBackend, allocator: std.mem.Allocator, raw: CT, heads: usize, t: usize) !CT {
    const positions = 2 * t - 1;
    const zeros = try allocator.alloc(f32, heads * t);
    defer allocator.free(zeros);
    @memset(zeros, 0);
    const pad = try cb.fromFloat32Shape(zeros, &shapeI32(.{ heads, t, 1 }));
    defer cb.free(pad);
    const padded = try cb.primConcatPrim(pad, raw, 2, &shapeI64(.{ heads, t, 1 }), &shapeI64(.{ heads, t, positions }));
    defer cb.free(padded);
    const folded = try cb.primReshape(padded, &shapeI64(.{ heads, 2 * t, t }));
    defer cb.free(folded);
    const dropped = try cb.primSlice(folded, &shapeI64(.{ 0, 1, 0 }), &shapeI64(.{ heads, 2 * t, t }), &.{ 1, 1, 1 }, &shapeI64(.{ heads, 2 * t, t }));
    defer cb.free(dropped);
    const unfolded = try cb.primReshape(dropped, &shapeI64(.{ heads, t, positions }));
    defer cb.free(unfolded);
    return cb.primSlice(unfolded, &.{ 0, 0, 0 }, &shapeI64(.{ heads, t, t }), &.{ 1, 1, 1 }, &shapeI64(.{ heads, t, positions }));
}

/// Sinusoidal relative positions `[2T-1, D]` for distances `T-1 .. -(T-1)`,
/// sin and cos interleaved per frequency.
pub fn relativePositions(allocator: std.mem.Allocator, t: usize, dim: usize) ![]f32 {
    const positions = 2 * t - 1;
    const out = try allocator.alloc(f32, positions * dim);
    for (0..positions) |p| {
        const distance: f32 = @as(f32, @floatFromInt(t)) - 1.0 - @as(f32, @floatFromInt(p));
        var i: usize = 0;
        while (i < dim) : (i += 2) {
            const exponent = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(dim));
            const inv_freq = 1.0 / std.math.pow(f32, 10000.0, exponent);
            const angle = distance * inv_freq;
            out[p * dim + i] = @sin(angle);
            if (i + 1 < dim) out[p * dim + i + 1] = @cos(angle);
        }
    }
    return out;
}

// ---------------------------------------------------------------------------
// Encoder

/// Run the encoder over time-major log-mel features `[frames, n_mels]` and
/// return the hidden states `[enc_frames, hidden]` resident on the backend.
pub fn encoderForward(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize, sections: ?*Sections) !CT {
    const mels: usize = config.num_mel_bins;
    if (frames == 0 or features.len != frames * mels) return error.InvalidInputShape;
    const d: usize = config.hidden_size;
    var w = Weights{ .cb = cb };
    var clock = Clock.init(cb, sections);

    // 1. Subsampling: treat features as a one-channel [frames, mels] image.
    const channels: usize = config.subsampling_conv_channels;
    const kernel: usize = config.subsampling_conv_kernel_size;
    const stride: usize = config.subsampling_conv_stride;
    const padding = (kernel - 1) / 2;
    var height = frames;
    var width = mels;
    const image = try cb.fromFloat32Shape(features, &shapeI32(.{ 1, 1, frames, mels }));
    defer cb.free(image);
    var hidden = blk: {
        const cw = try w.get("encoder.subsampling.layers.0.weight", .{});
        defer cb.free(cw);
        const cbias = try w.get("encoder.subsampling.layers.0.bias", .{});
        defer cb.free(cbias);
        const conv = try cb.conv2d(image, cw, cbias, 1, 1, channels, height, width, kernel, kernel, stride, stride, padding, padding, 1);
        defer cb.free(conv);
        height = convOut(height, kernel, stride, padding);
        width = convOut(width, kernel, stride, padding);
        break :blk try cb.relu(conv);
    };
    for (1..config.subsamplingLayers()) |stage| {
        const previous = hidden;
        defer cb.free(previous);
        const dw_index = 2 + 3 * (stage - 1);
        const dw_w = try w.get("encoder.subsampling.layers.{d}.weight", .{dw_index});
        defer cb.free(dw_w);
        const dw_b = try w.get("encoder.subsampling.layers.{d}.bias", .{dw_index});
        defer cb.free(dw_b);
        const depthwise = try cb.conv2d(previous, dw_w, dw_b, 1, channels, channels, height, width, kernel, kernel, stride, stride, padding, padding, channels);
        defer cb.free(depthwise);
        height = convOut(height, kernel, stride, padding);
        width = convOut(width, kernel, stride, padding);
        const pw_w = try w.get("encoder.subsampling.layers.{d}.weight", .{dw_index + 1});
        defer cb.free(pw_w);
        const pw_b = try w.get("encoder.subsampling.layers.{d}.bias", .{dw_index + 1});
        defer cb.free(pw_b);
        const pointwise = try cb.conv2d(depthwise, pw_w, pw_b, 1, channels, channels, height, width, 1, 1, 1, 1, 0, 0, 1);
        defer cb.free(pointwise);
        hidden = try cb.relu(pointwise);
    }
    const t = height;
    if (t == 0) return error.AudioTooShort;
    if (width != config.subsampledMelBins()) return error.InvalidInputShape;
    // [1, C, T, F] -> [T, C * F]
    var x = blk: {
        defer cb.free(hidden);
        const time_major = try cb.primTranspose(hidden, &.{ 0, 2, 1, 3 }, &shapeI64(.{ 1, channels, t, width }));
        defer cb.free(time_major);
        const rows = try cb.primReshape(time_major, &shapeI64(.{ t, channels * width }));
        defer cb.free(rows);
        const projected = try w.linear(rows, t, channels * width, d, true, "encoder.subsampling.linear", .{});
        if (!config.scale_input) break :blk projected;
        defer cb.free(projected);
        break :blk try scale(cb, projected, @sqrt(@as(f32, @floatFromInt(d))), t * d);
    };
    errdefer cb.free(x);
    try clock.lap("subsampling_ns");

    // 2. Relative positions, shared by every layer.
    const positions_host = try relativePositions(allocator, t, d);
    defer allocator.free(positions_host);
    const positions = try cb.fromFloat32Shape(positions_host, &shapeI32(.{ 2 * t - 1, d }));
    defer cb.free(positions);

    // 3. Conformer blocks.
    for (0..config.num_hidden_layers) |layer| {
        const next = try conformerBlock(cb, allocator, config, &w, layer, x, positions, t, &clock);
        cb.free(x);
        x = next;
    }
    return x;
}

fn convOut(length: usize, kernel: usize, stride: usize, padding: usize) usize {
    if (length + 2 * padding < kernel) return 0;
    return (length + 2 * padding - kernel) / stride + 1;
}

fn conformerBlock(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, positions: CT, t: usize, clock: *Clock) !CT {
    const d: usize = config.hidden_size;
    const count = t * d;

    const ff1 = try feedForward(cb, config, w, layer, 1, input, t);
    defer cb.free(ff1);
    const x1 = try cb.add(input, ff1);
    defer cb.free(x1);
    try clock.lap("feed_forward_ns");

    const attn_in = try w.layerNorm(x1, d, "encoder.layers.{d}.norm_self_att", .{layer});
    defer cb.free(attn_in);
    const attn = try selfAttention(cb, allocator, config, w, layer, attn_in, positions, t);
    defer cb.free(attn);
    const x2 = try cb.add(x1, attn);
    defer cb.free(x2);
    try clock.lap("attention_ns");

    const conv_in = try w.layerNorm(x2, d, "encoder.layers.{d}.norm_conv", .{layer});
    defer cb.free(conv_in);
    const conv = try convolutionModule(cb, allocator, config, w, layer, conv_in, t);
    defer cb.free(conv);
    const x3 = try cb.add(x2, conv);
    defer cb.free(x3);
    try clock.lap("convolution_ns");

    const ff2 = try feedForward(cb, config, w, layer, 2, x3, t);
    defer cb.free(ff2);
    const x4 = try cb.add(x3, ff2);
    defer cb.free(x4);
    try clock.lap("feed_forward_ns");
    _ = count;
    const out = try w.layerNorm(x4, d, "encoder.layers.{d}.norm_out", .{layer});
    errdefer cb.free(out);
    try clock.lap("norm_ns");
    return out;
}

/// Half-step macaron FFN: `0.5 * W2(silu(W1(LN(x))))`.
fn feedForward(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, comptime which: u8, input: CT, t: usize) !CT {
    const d: usize = config.hidden_size;
    const ff: usize = config.intermediate_size;
    const which_name = std.fmt.comptimePrint("{d}", .{which});
    const normed = try w.layerNorm(input, d, "encoder.layers.{d}.norm_feed_forward" ++ which_name, .{layer});
    defer cb.free(normed);
    const up = try w.linear(normed, t, d, ff, config.attention_bias, "encoder.layers.{d}.feed_forward" ++ which_name ++ ".linear1", .{layer});
    defer cb.free(up);
    const act = try cb.silu(up);
    defer cb.free(act);
    const down = try w.linear(act, t, ff, d, config.attention_bias, "encoder.layers.{d}.feed_forward" ++ which_name ++ ".linear2", .{layer});
    defer cb.free(down);
    return scale(cb, down, 0.5, t * d);
}

fn selfAttention(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, positions: CT, t: usize) !CT {
    const d: usize = config.hidden_size;
    const heads: usize = config.num_attention_heads;
    const head_dim: usize = config.headDim();
    const bias = config.attention_bias;
    const p = 2 * t - 1;

    const q = try w.linear(input, t, d, d, bias, "encoder.layers.{d}.self_attn.q_proj", .{layer});
    defer cb.free(q);
    const k = try w.linear(input, t, d, d, bias, "encoder.layers.{d}.self_attn.k_proj", .{layer});
    defer cb.free(k);
    const v = try w.linear(input, t, d, d, bias, "encoder.layers.{d}.self_attn.v_proj", .{layer});
    defer cb.free(v);
    const r = try w.linear(positions, p, d, d, false, "encoder.layers.{d}.self_attn.relative_k_proj", .{layer});
    defer cb.free(r);

    const bias_u = try w.get("encoder.layers.{d}.self_attn.bias_u", .{layer});
    defer cb.free(bias_u);
    const bias_v = try w.get("encoder.layers.{d}.self_attn.bias_v", .{layer});
    defer cb.free(bias_v);
    const bias_u_flat = try cb.primReshape(bias_u, &shapeI64(.{d}));
    defer cb.free(bias_u_flat);
    const bias_v_flat = try cb.primReshape(bias_v, &shapeI64(.{d}));
    defer cb.free(bias_v_flat);
    const q_u = try addRowVector(cb, q, bias_u_flat, t, d);
    defer cb.free(q_u);
    const q_v = try addRowVector(cb, q, bias_v_flat, t, d);
    defer cb.free(q_v);

    const qu_h = try splitHeads(cb, q_u, t, heads, head_dim);
    defer cb.free(qu_h);
    const qv_h = try splitHeads(cb, q_v, t, heads, head_dim);
    defer cb.free(qv_h);
    const k_h = try splitHeads(cb, k, t, heads, head_dim);
    defer cb.free(k_h);
    const v_h = try splitHeads(cb, v, t, heads, head_dim);
    defer cb.free(v_h);
    const r_h = try splitHeads(cb, r, p, heads, head_dim);
    defer cb.free(r_h);

    const content = try batchedScores(cb, qu_h, k_h, heads, t, t, head_dim);
    defer cb.free(content);
    const position_raw = try batchedScores(cb, qv_h, r_h, heads, t, p, head_dim);
    defer cb.free(position_raw);
    const position = try relShift(cb, allocator, position_raw, heads, t);
    defer cb.free(position);
    const summed = try cb.add(content, position);
    defer cb.free(summed);
    const scaled = try scale(cb, summed, 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim))), heads * t * t);
    defer cb.free(scaled);
    const probs = try cb.primSoftmax(scaled, @intCast(t));
    defer cb.free(probs);
    const context = try cb.primDotGeneral(probs, v_h, &shapeI64(.{ heads, t, t }), &shapeI64(.{ heads, t, head_dim }), &.{2}, &.{1}, &.{0}, &.{0});
    defer cb.free(context);
    const merged = try mergeHeads(cb, context, t, heads, head_dim);
    defer cb.free(merged);
    return w.linear(merged, t, d, d, bias, "encoder.layers.{d}.self_attn.o_proj", .{layer});
}

fn convolutionModule(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, t: usize) !CT {
    const d: usize = config.hidden_size;
    const kernel: usize = config.conv_kernel_size;
    const bias = config.convolution_bias;

    // Pointwise conv to 2D channels, then GLU over the channel halves.
    const expanded = try w.linear(input, t, d, 2 * d, bias, "encoder.layers.{d}.conv.pointwise_conv1", .{layer});
    defer cb.free(expanded);
    const wide = shapeI64(.{ t, 2 * d });
    const value = try cb.primSlice(expanded, &.{ 0, 0 }, &shapeI64(.{ t, d }), &.{ 1, 1 }, &wide);
    defer cb.free(value);
    const gate_pre = try cb.primSlice(expanded, &shapeI64(.{ 0, d }), &wide, &.{ 1, 1 }, &wide);
    defer cb.free(gate_pre);
    const gate = try cb.sigmoid(gate_pre);
    defer cb.free(gate);
    const glu = try cb.multiply(value, gate);
    defer cb.free(glu);

    // Depthwise conv over time with batch norm folded into its weights.
    const folded = try foldedDepthwise(cb, allocator, config, w, layer);
    defer {
        cb.free(folded.weight);
        cb.free(folded.bias);
    }
    const channel_major = try cb.primTranspose(glu, &.{ 1, 0 }, &shapeI64(.{ t, d }));
    defer cb.free(channel_major);
    const channel_image = try cb.primReshape(channel_major, &shapeI64(.{ 1, d, t, 1 }));
    defer cb.free(channel_image);
    const depthwise = try cb.conv2d(channel_image, folded.weight, folded.bias, 1, d, d, t, 1, kernel, 1, 1, 1, (kernel - 1) / 2, 0, d);
    defer cb.free(depthwise);
    const activated = try cb.silu(depthwise);
    defer cb.free(activated);
    const channel_rows = try cb.primReshape(activated, &shapeI64(.{ d, t }));
    defer cb.free(channel_rows);
    const time_major = try cb.primTranspose(channel_rows, &.{ 1, 0 }, &shapeI64(.{ d, t }));
    defer cb.free(time_major);
    return w.linear(time_major, t, d, d, bias, "encoder.layers.{d}.conv.pointwise_conv2", .{layer});
}

const Folded = struct { weight: CT, bias: CT };

/// `BN(conv(x, w) + b)` as one depthwise conv: `w' = w * s` and
/// `b' = (b - mean) * s + beta` with `s = gamma / sqrt(var + eps)`.
fn foldedDepthwise(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize) !Folded {
    const d: usize = config.hidden_size;
    const kernel: usize = config.conv_kernel_size;
    const weight = try w.host(allocator, "encoder.layers.{d}.conv.depthwise_conv.weight", .{layer});
    defer allocator.free(weight);
    if (weight.len != d * kernel) return error.InvalidWeightShape;
    const gamma = try w.host(allocator, "encoder.layers.{d}.conv.norm.weight", .{layer});
    defer allocator.free(gamma);
    const beta = try w.host(allocator, "encoder.layers.{d}.conv.norm.bias", .{layer});
    defer allocator.free(beta);
    const mean = try w.host(allocator, "encoder.layers.{d}.conv.norm.running_mean", .{layer});
    defer allocator.free(mean);
    const variance = try w.host(allocator, "encoder.layers.{d}.conv.norm.running_var", .{layer});
    defer allocator.free(variance);
    const conv_bias: ?[]f32 = if (config.convolution_bias) try w.host(allocator, "encoder.layers.{d}.conv.depthwise_conv.bias", .{layer}) else null;
    defer if (conv_bias) |b| allocator.free(b);
    for ([_][]const f32{ gamma, beta, mean, variance }) |vector| if (vector.len != d) return error.InvalidWeightShape;

    const bias = try allocator.alloc(f32, d);
    defer allocator.free(bias);
    for (0..d) |c| {
        const s = gamma[c] / @sqrt(variance[c] + batch_norm_eps);
        for (weight[c * kernel ..][0..kernel]) |*value| value.* *= s;
        const b = if (conv_bias) |cbias| cbias[c] else 0;
        bias[c] = (b - mean[c]) * s + beta[c];
    }
    const weight_ct = try cb.fromFloat32Shape(weight, &shapeI32(.{ d, 1, kernel, 1 }));
    errdefer cb.free(weight_ct);
    const bias_ct = try cb.fromFloat32Shape(bias, &shapeI32(.{d}));
    return .{ .weight = weight_ct, .bias = bias_ct };
}

// ---------------------------------------------------------------------------
// Decoding

pub const Token = struct {
    id: u32,
    /// Encoder frame the token was emitted at.
    frame: u32,
    /// TDT duration in encoder frames; 1 for CTC.
    duration: u32 = 1,
};

pub const Timing = struct {
    features_ns: u64 = 0,
    encoder_ns: u64 = 0,
    sections: Sections = .{},
    decode_ns: u64 = 0,
    encoder_frames: usize = 0,
    decode_steps: usize = 0,
};

/// Encoder time by section, measured on the submitting thread after a
/// backend synchronize, so it includes queued device work.
pub const Sections = struct {
    subsampling_ns: u64 = 0,
    feed_forward_ns: u64 = 0,
    attention_ns: u64 = 0,
    convolution_ns: u64 = 0,
    norm_ns: u64 = 0,

    pub fn add(self: *Sections, other: Sections) void {
        self.subsampling_ns += other.subsampling_ns;
        self.feed_forward_ns += other.feed_forward_ns;
        self.attention_ns += other.attention_ns;
        self.convolution_ns += other.convolution_ns;
        self.norm_ns += other.norm_ns;
    }
};

const Clock = struct {
    cb: *const ComputeBackend,
    sections: ?*Sections,
    last: u64,

    fn init(cb: *const ComputeBackend, sections: ?*Sections) Clock {
        return .{ .cb = cb, .sections = sections, .last = if (sections != null) now() else 0 };
    }

    fn now() u64 {
        return @import("antfly_platform").time.monotonicNs();
    }

    /// Charge the time since the previous lap to `field`.
    fn lap(self: *Clock, comptime field: []const u8) !void {
        const sections = self.sections orelse return;
        try self.cb.synchronize();
        const t = now();
        @field(sections, field) += t -| self.last;
        self.last = t;
    }
};

/// Seconds per encoder frame.
pub fn frameSeconds(config: Config) f64 {
    return @as(f64, @floatFromInt(config.hop_length * config.subsampling_factor)) / @as(f64, @floatFromInt(config.sampling_rate));
}

/// Greedy CTC: argmax per frame, collapse repeats, drop blanks.
pub fn ctcGreedy(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoded: CT, t: usize) ![]Token {
    const v: usize = config.vocab_size;
    var w = Weights{ .cb = cb };
    const logits_ct = try w.linear(encoded, t, config.hidden_size, v, true, "ctc_head", .{});
    defer cb.free(logits_ct);
    const logits = try cb.toFloat32(logits_ct, allocator);
    defer allocator.free(logits);
    if (logits.len != t * v) return error.InvalidOutputShape;
    var tokens: std.ArrayListUnmanaged(Token) = .empty;
    errdefer tokens.deinit(allocator);
    var previous: u32 = config.blank_token_id;
    for (0..t) |frame| {
        const id: u32 = @intCast(argmax(logits[frame * v ..][0..v]));
        if (id != config.blank_token_id and id != previous) try tokens.append(allocator, .{ .id = id, .frame = @intCast(frame) });
        previous = id;
    }
    return tokens.toOwnedSlice(allocator);
}

fn argmax(values: []const f32) usize {
    var best: usize = 0;
    for (values, 0..) |value, i| {
        if (value > values[best]) best = i;
    }
    return best;
}

/// LSTM prediction network state plus the projected output for the last
/// emitted token.
const Predictor = struct {
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: []f32,
    cell: []f32,
    output: []f32,
    gates: []f32,

    fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config) !Predictor {
        const h: usize = config.decoder_hidden_size;
        const layers: usize = config.num_decoder_layers;
        const hidden = try allocator.alloc(f32, layers * h);
        errdefer allocator.free(hidden);
        const cell = try allocator.alloc(f32, layers * h);
        errdefer allocator.free(cell);
        const output = try allocator.alloc(f32, h);
        errdefer allocator.free(output);
        const gates = try allocator.alloc(f32, 4 * h);
        @memset(hidden, 0);
        @memset(cell, 0);
        return .{ .cb = cb, .allocator = allocator, .config = config, .hidden = hidden, .cell = cell, .output = output, .gates = gates };
    }

    fn deinit(self: *Predictor) void {
        self.allocator.free(self.hidden);
        self.allocator.free(self.cell);
        self.allocator.free(self.output);
        self.allocator.free(self.gates);
    }

    /// Advance the LSTM by one token and refresh `output`.
    fn step(self: *Predictor, token: u32) !void {
        const cb = self.cb;
        const h: usize = self.config.decoder_hidden_size;
        var w = Weights{ .cb = cb };
        const table = try w.get("decoder.embedding.weight", .{});
        defer cb.free(table);
        var x = try cb.embeddingLookup(table, &.{@as(i64, token)}, 1, h);
        defer cb.free(x);
        for (0..self.config.num_decoder_layers) |layer| {
            const state = try cb.fromFloat32Shape(self.hidden[layer * h ..][0..h], &shapeI32(.{ 1, h }));
            defer cb.free(state);
            const w_ih = try w.get("decoder.lstm.weight_ih_l{d}", .{layer});
            defer cb.free(w_ih);
            const from_input = try cb.linearNoBias(x, w_ih, 1, h, 4 * h);
            defer cb.free(from_input);
            const w_hh = try w.get("decoder.lstm.weight_hh_l{d}", .{layer});
            defer cb.free(w_hh);
            const from_state = try cb.linearNoBias(state, w_hh, 1, h, 4 * h);
            defer cb.free(from_state);
            const total = try cb.add(from_input, from_state);
            defer cb.free(total);
            const pre = try cb.toFloat32(total, self.allocator);
            defer self.allocator.free(pre);
            const b_ih = try w.host(self.allocator, "decoder.lstm.bias_ih_l{d}", .{layer});
            defer self.allocator.free(b_ih);
            const b_hh = try w.host(self.allocator, "decoder.lstm.bias_hh_l{d}", .{layer});
            defer self.allocator.free(b_hh);
            if (pre.len != 4 * h or b_ih.len != 4 * h or b_hh.len != 4 * h) return error.InvalidWeightShape;
            // PyTorch gate order: input, forget, cell, output.
            const hidden = self.hidden[layer * h ..][0..h];
            const cell = self.cell[layer * h ..][0..h];
            for (0..h) |j| {
                const i_gate = sigmoid(pre[j] + b_ih[j] + b_hh[j]);
                const f_gate = sigmoid(pre[h + j] + b_ih[h + j] + b_hh[h + j]);
                const g_gate = std.math.tanh(pre[2 * h + j] + b_ih[2 * h + j] + b_hh[2 * h + j]);
                const o_gate = sigmoid(pre[3 * h + j] + b_ih[3 * h + j] + b_hh[3 * h + j]);
                cell[j] = f_gate * cell[j] + i_gate * g_gate;
                hidden[j] = o_gate * std.math.tanh(cell[j]);
            }
            const next = try cb.fromFloat32Shape(hidden, &shapeI32(.{ 1, h }));
            cb.free(x);
            x = next;
        }
        const projected = try w.linear(x, 1, h, h, true, "decoder.decoder_projector", .{});
        defer cb.free(projected);
        const out = try cb.toFloat32(projected, self.allocator);
        defer self.allocator.free(out);
        if (out.len != h) return error.InvalidOutputShape;
        @memcpy(self.output, out);
    }
};

fn sigmoid(x: f32) f32 {
    return 1.0 / (1.0 + @exp(-x));
}

/// Greedy token-and-duration transducer decoding.
pub fn tdtGreedy(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoded: CT, t: usize, steps_out: ?*usize) ![]Token {
    const h: usize = config.decoder_hidden_size;
    const v: usize = config.vocab_size;
    const outputs: usize = config.jointOutputs();
    var w = Weights{ .cb = cb };

    const projected_ct = try w.linear(encoded, t, config.hidden_size, h, true, "encoder_projector", .{});
    defer cb.free(projected_ct);
    const projected = try cb.toFloat32(projected_ct, allocator);
    defer allocator.free(projected);
    if (projected.len != t * h) return error.InvalidOutputShape;

    const head_w = try w.get("joint.head.weight", .{});
    defer cb.free(head_w);
    const head_b = try w.get("joint.head.bias", .{});
    defer cb.free(head_b);

    var predictor = try Predictor.init(cb, allocator, config);
    defer predictor.deinit();
    try predictor.step(config.blank_token_id);

    const joint = try allocator.alloc(f32, h);
    defer allocator.free(joint);
    var tokens: std.ArrayListUnmanaged(Token) = .empty;
    errdefer tokens.deinit(allocator);
    var frame: usize = 0;
    var symbols: u32 = 0;
    var steps: usize = 0;
    while (frame < t) {
        steps += 1;
        const enc_row = projected[frame * h ..][0..h];
        for (joint, enc_row, predictor.output) |*out, e, p| out.* = @max(e + p, 0);
        const joint_ct = try cb.fromFloat32Shape(joint, &shapeI32(.{ 1, h }));
        defer cb.free(joint_ct);
        const logits_ct = try cb.linear(joint_ct, head_w, head_b, 1, h, outputs);
        defer cb.free(logits_ct);
        const logits = try cb.toFloat32(logits_ct, allocator);
        defer allocator.free(logits);
        if (logits.len != outputs) return error.InvalidOutputShape;
        const id: u32 = @intCast(argmax(logits[0..v]));
        var duration = config.durations[argmax(logits[v..outputs])];
        if (id != config.blank_token_id) {
            try tokens.append(allocator, .{ .id = id, .frame = @intCast(frame), .duration = duration });
            try predictor.step(id);
            symbols += 1;
        } else if (duration == 0) duration = 1;
        if (duration == 0 and symbols >= config.max_symbols_per_step) duration = 1;
        if (duration > 0) symbols = 0;
        frame += duration;
    }
    if (steps_out) |out| out.* = steps;
    return tokens.toOwnedSlice(allocator);
}

pub const Transcript = struct {
    tokens: []Token,
    timing: Timing,

    pub fn deinit(self: *Transcript, allocator: std.mem.Allocator) void {
        allocator.free(self.tokens);
    }
};

/// Encoder plus head decode over precomputed features.
pub fn transcribeFeatures(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize) !Transcript {
    const platform = @import("antfly_platform");
    var timing = Timing{};
    const start = platform.time.monotonicNs();
    const encoded = try encoderForward(cb, allocator, config, features, frames, &timing.sections);
    defer cb.free(encoded);
    const t = config.encoderFrames(frames);
    try cb.synchronize();
    const encoded_ns = platform.time.monotonicNs();
    timing.encoder_ns = encoded_ns -| start;
    timing.encoder_frames = t;
    const tokens = switch (config.head) {
        .ctc => try ctcGreedy(cb, allocator, config, encoded, t),
        .tdt => try tdtGreedy(cb, allocator, config, encoded, t, &timing.decode_steps),
    };
    timing.decode_ns = platform.time.monotonicNs() -| encoded_ns;
    if (config.head == .ctc) timing.decode_steps = t;
    return .{ .tokens = tokens, .timing = timing };
}

test "relative positions interleave sin and cos from T-1 down to -(T-1)" {
    const a = std.testing.allocator;
    const table = try relativePositions(a, 3, 4);
    defer a.free(table);
    try std.testing.expectEqual(@as(usize, 5 * 4), table.len);
    // Row 0 is distance +2, row 2 distance 0, row 4 distance -2.
    try std.testing.expectApproxEqAbs(@sin(@as(f32, 2.0)), table[0], 1e-6);
    try std.testing.expectApproxEqAbs(@cos(@as(f32, 2.0)), table[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0), table[2 * 4], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 1), table[2 * 4 + 1], 1e-6);
    try std.testing.expectApproxEqAbs(@sin(@as(f32, -2.0) / 100.0), table[4 * 4 + 2], 1e-6);
}
