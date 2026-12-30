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
pub const ExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;

pub const TranscribeOptions = struct {
    control: ?ExecutionControl = null,
    max_tokens: ?usize = null,
    /// `DictionaryBias.sequences` in this model's token ids: names to prefer. Empty for none. TDT only.
    dictionary_sequences: []const i32 = &.{},
    /// The audio this caller transcribes next, if it knows: its encoder
    /// forward runs while this audio decodes
    /// (`native_parakeet.Model.transcribePcmWithOptions`). Only the encoder
    /// reads it, and only during this call.
    next: ?[]const f32 = null,
    /// The windows this caller transcribes next, in order: their encoder
    /// forwards run in this call and they decode in one batch with its own,
    /// the results kept for the calls that carry them (`ahead_owner`).
    /// Takes the place of `next`. Read only during this call.
    next_windows: []const []const f32 = &.{},
    /// Names the caller across calls so a prepared encoder forward is handed
    /// only to the caller that asked for it. Zero prepares nothing.
    ahead_owner: u64 = 0,
    /// Whether a chunk's decode overlaps the next chunk's encoder
    /// forward; null takes `ANTFLY_PARAKEET_ENCODE_AHEAD`, else true.
    encode_ahead: ?bool = null,

    fn checkToken(self: TranscribeOptions, count: usize) !void {
        if (self.max_tokens) |limit| if (count >= limit) return error.InferenceOutputTokensExceeded;
    }
};
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const parakeet = @import("../models/parakeet.zig");
const parakeet_dictionary = @import("parakeet_dictionary.zig");

pub const Config = parakeet.Config;

const layer_norm_eps: f32 = 1e-5;
const batch_norm_eps: f32 = 1e-5;

// ---------------------------------------------------------------------------
// Small helpers

/// The resident tensor to go on with in place of `input`, or null to keep
/// `input`. Through `residentInput` the backend answers a tensor either way,
/// which a plan records without ending its segment: a forward recorded for a
/// new length otherwise stops at each of these calls.
/// `ANTFLY_PARAKEET_DEFERRED_RESIDENCY=0` asks `ensureDeviceResident`.
fn residentHandle(cb: *const ComputeBackend, input: CT) !?CT {
    if (@import("antfly_platform").env.getenvBoolDefault("ANTFLY_PARAKEET_DEFERRED_RESIDENCY", true)) return cb.residentInput(input);
    return cb.ensureDeviceResident(input);
}

/// `residentHandle` for a tensor this call owns, like
/// `ensureDeviceResidentOwned`.
fn residentOwned(cb: *const ComputeBackend, tensor: CT) !CT {
    const resident = residentHandle(cb, tensor) catch |err| {
        cb.free(tensor);
        return err;
    };
    if (resident) |value| {
        cb.free(tensor);
        return value;
    }
    return tensor;
}

const Weights = struct {
    cb: *const ComputeBackend,
    /// When set, time spent in `linear` is also charged to `linear_ns`.
    clock: ?*Clock = null,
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
        var span = if (self.clock) |clock| try clock.start() else null;
        const out = try self.linearUntimed(input, rows, in_dim, out_dim, bias, fmt, args);
        errdefer self.cb.free(out);
        if (span) |*value| try value.charge("linear_ns");
        return out;
    }

    fn linearUntimed(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, bias: bool, comptime fmt: []const u8, args: anytype) !CT {
        const w = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(w);
        const uploaded = if (self.cb.traits().prefers_resident_inputs) try residentHandle(self.cb, input) else null;
        defer if (uploaded) |value| self.cb.free(value);
        const activation = uploaded orelse input;
        if (!bias) return self.cb.linearNoBias(activation, w, rows, in_dim, out_dim);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        return self.cb.linear(activation, w, b, rows, in_dim, out_dim);
    }

    pub const Fused = enum { silu, relu, scale };

    /// `prefix.weight` and `prefix.bias` with an activation or scale in one
    /// backend operation, or null when the backend has none.
    fn linearFused(self: *Weights, input: CT, rows: usize, in_dim: usize, out_dim: usize, comptime fmt: []const u8, args: anytype, fused: Fused, scale_value: f32) !?CT {
        const slot = switch (fused) {
            .silu => self.cb.vtable.linearSilu != null,
            .relu => self.cb.vtable.linearRelu != null,
            .scale => self.cb.vtable.linearScaled != null,
        };
        if (!slot) return null;
        var span = if (self.clock) |clock| try clock.start() else null;
        const w = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(w);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        const out = switch (fused) {
            .silu => try self.cb.linearSilu(input, w, b, rows, in_dim, out_dim),
            .relu => try self.cb.linearRelu(input, w, b, rows, in_dim, out_dim),
            .scale => try self.cb.linearScaled(input, w, b, rows, in_dim, out_dim, scale_value),
        };
        if (out != null) if (span) |*value| try value.charge("linear_ns");
        return out;
    }

    fn layerNorm(self: *Weights, input: CT, dim: usize, comptime fmt: []const u8, args: anytype) !CT {
        const g = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(g);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        return self.normalize(input, g, b, dim);
    }

    /// Residual `a + b` and its layer norm, fused when the backend can.
    fn addLayerNorm(self: *Weights, a: CT, b: CT, dim: usize, comptime fmt: []const u8, args: anytype) !AddNorm {
        const g = try self.get(fmt ++ ".weight", args);
        defer self.cb.free(g);
        const beta = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(beta);
        if (try self.cb.addLayerNormSum(a, b, g, beta, dim, layer_norm_eps)) |fused| return .{ .sum = fused.sum, .normed = fused.normed };
        const sum = try self.cb.add(a, b);
        errdefer self.cb.free(sum);
        return .{ .sum = sum, .normed = try self.normalize(sum, g, beta, dim) };
    }

    fn normalize(self: *Weights, input: CT, gamma: CT, beta: CT, dim: usize) !CT {
        const uploaded = if (self.cb.traits().prefers_resident_inputs) try residentHandle(self.cb, input) else null;
        defer if (uploaded) |value| self.cb.free(value);
        return self.cb.layerNorm(uploaded orelse input, gamma, beta, dim, layer_norm_eps);
    }
};

const AddNorm = struct { sum: CT, normed: CT };

/// Verify the checkpoint contains the tensors the configured encoder and
/// decoder will read. Backends retain ownership of their weight stores.
pub fn validateWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    try validateEncoderWeights(config, context, contains);
    try validateHeadWeights(config, context, contains);
}

/// The FastConformer encoder's tensors alone.
pub fn validateEncoderWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    const Check = checks(@TypeOf(context), contains);
    try Check.pair(context, "encoder.subsampling.layers.0", .{}, true);
    for (1..config.subsamplingLayers()) |stage| {
        const depthwise = 2 + 3 * (stage - 1);
        try Check.pair(context, "encoder.subsampling.layers.{d}", .{depthwise}, true);
        try Check.pair(context, "encoder.subsampling.layers.{d}", .{depthwise + 1}, true);
    }
    try Check.pair(context, "encoder.subsampling.linear", .{}, true);
    for (0..config.num_hidden_layers) |layer| {
        inline for (.{ "norm_feed_forward1", "norm_self_att", "norm_conv", "norm_feed_forward2", "norm_out", "conv.norm" }) |name| {
            try Check.pair(context, "encoder.layers.{d}." ++ name, .{layer}, true);
        }
        inline for (.{ "feed_forward1.linear1", "feed_forward1.linear2", "feed_forward2.linear1", "feed_forward2.linear2", "self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.o_proj" }) |name| {
            try Check.pair(context, "encoder.layers.{d}." ++ name, .{layer}, config.attention_bias);
        }
        inline for (.{ "conv.pointwise_conv1", "conv.depthwise_conv", "conv.pointwise_conv2" }) |name| {
            try Check.pair(context, "encoder.layers.{d}." ++ name, .{layer}, config.convolution_bias);
        }
        try Check.pair(context, "encoder.layers.{d}.self_attn.relative_k_proj", .{layer}, false);
        var buf: [128]u8 = undefined;
        for ([_][]const u8{ "self_attn.bias_u", "self_attn.bias_v", "conv.norm.running_mean", "conv.norm.running_var" }) |name| {
            try Check.one(context, try std.fmt.bufPrint(&buf, "encoder.layers.{d}.{s}", .{ layer, name }));
        }
    }
}

fn checks(comptime Context: type, comptime contains: fn (Context, []const u8) bool) type {
    return struct {
        fn one(ctx: Context, name: []const u8) !void {
            if (!contains(ctx, name)) return error.MissingWeight;
        }

        fn pair(ctx: Context, comptime prefix: []const u8, args: anytype, bias: bool) !void {
            var buf: [128]u8 = undefined;
            try one(ctx, try std.fmt.bufPrint(&buf, prefix ++ ".weight", args));
            if (bias) try one(ctx, try std.fmt.bufPrint(&buf, prefix ++ ".bias", args));
        }
    };
}

fn validateHeadWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    const Check = checks(@TypeOf(context), contains);
    switch (config.head) {
        .ctc => try Check.pair(context, "ctc_head", .{}, true),
        .tdt => {
            try Check.pair(context, "encoder_projector", .{}, true);
            try Check.one(context, "decoder.embedding.weight");
            try Check.pair(context, "decoder.decoder_projector", .{}, true);
            try Check.pair(context, "joint.head", .{}, true);
            for (0..config.num_decoder_layers) |layer| {
                var buf: [128]u8 = undefined;
                for ([_][]const u8{ "weight_ih", "weight_hh", "bias_ih", "bias_hh" }) |name| {
                    try Check.one(context, try std.fmt.bufPrint(&buf, "decoder.lstm.{s}_l{d}", .{ name, layer }));
                }
            }
        },
    }
}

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

/// Sinusoidal relative positions `[2T-1, D]` for distances `T-1 .. -(T-1)`,
/// sin and cos interleaved per frequency.
pub fn relativePositions(allocator: std.mem.Allocator, t: usize, dim: usize) ![]f32 {
    const positions = 2 * t - 1;
    const frequencies = try allocator.alloc(f32, dim / 2 + dim % 2);
    defer allocator.free(frequencies);
    for (frequencies, 0..) |*frequency, pair| {
        const exponent = @as(f32, @floatFromInt(pair * 2)) / @as(f32, @floatFromInt(dim));
        frequency.* = 1.0 / std.math.pow(f32, 10000.0, exponent);
    }
    const out = try allocator.alloc(f32, positions * dim);
    for (0..positions) |p| {
        const distance: f32 = @as(f32, @floatFromInt(t)) - 1.0 - @as(f32, @floatFromInt(p));
        for (frequencies, 0..) |frequency, pair| {
            const i = pair * 2;
            const angle = distance * frequency;
            out[p * dim + i] = @sin(angle);
            if (i + 1 < dim) out[p * dim + i + 1] = @cos(angle);
        }
    }
    return out;
}

/// One resident projection per layer. The table for a shorter request is the
/// center of the cached longer table, on the same backend as the encoder.
pub const PositionCache = struct {
    allocator: std.mem.Allocator,
    max_bytes: usize = 256 << 20,
    /// Precompute the model's immutable short-clip position bank at load.
    warm_frames: usize = 0,
    frames: usize = 0,
    layers: []?CT = &.{},
    pending: bool = false,

    pub fn deinit(self: *PositionCache, cb: *const ComputeBackend) void {
        for (self.layers) |layer| if (layer) |value| cb.free(value);
        self.allocator.free(self.layers);
        self.layers = &.{};
        self.frames = 0;
        self.pending = false;
    }

    fn store(self: *PositionCache, layer: usize, projection: CT) void {
        self.layers[layer] = projection;
        self.pending = true;
    }

    fn finish(self: *PositionCache, cb: *const ComputeBackend) !void {
        if (!self.pending) return;
        try cb.synchronize();
        self.pending = false;
    }

    fn rollback(self: *PositionCache, cb: *const ComputeBackend) void {
        if (self.pending) self.deinit(cb);
    }

    fn reserve(self: *PositionCache, cb: *const ComputeBackend, t: usize, layers: usize, dim: usize) !bool {
        if (t <= self.frames and self.layers.len == layers) return true;
        const per_frame = std.math.mul(usize, dim, @sizeOf(f32)) catch return false;
        const all_layers = std.math.mul(usize, per_frame, layers) catch return false;
        if (t == 0 or all_layers == 0) return false;
        const available_rows = self.max_bytes / all_layers;
        const max_frames = available_rows / 2 + available_rows % 2;
        if (t > max_frames) return false;
        const backend_traits = cb.traits();
        const capacity = if (backend_traits.cache_warm_rows)
            @min(max_frames, std.mem.alignForward(usize, @max(t, self.warm_frames), backend_traits.cache_row_alignment))
        else
            t;
        const slots = try self.allocator.alloc(?CT, layers);
        @memset(slots, null);
        self.deinit(cb);
        self.layers = slots;
        self.frames = capacity;
        return true;
    }

    fn rows(self: *const PositionCache, cb: *const ComputeBackend, layer: usize, t: usize, dim: usize) !?PositionProjection {
        const value = self.layers[layer] orelse return null;
        if (t == self.frames) return .{ .tensor = value, .owned = false };
        return .{ .tensor = try cb.sliceRows2D(self.allocator, value, self.frames - t, 2 * t - 1, dim), .owned = true };
    }
};

const PositionProjection = struct {
    tensor: CT,
    owned: bool,

    fn deinit(self: PositionProjection, cb: *const ComputeBackend) void {
        if (self.owned) cb.free(self.tensor);
    }
};

// ---------------------------------------------------------------------------
// Encoder

/// Run the encoder over time-major log-mel features `[frames, n_mels]` and
/// return the hidden states `[enc_frames, hidden]` resident on the backend.
pub fn encoderForward(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize, sections: ?*Sections, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) !CT {
    var clock = Clock.init(cb, sections);
    const sub = try subsampleClocked(cb, config, .{ .host = features }, frames, &clock);
    return encodeLayersClocked(cb, allocator, config, sub.hidden, sub.frames, &clock, sections == null, position_cache, convolution_cache, control);
}

/// The subsampled, projected (and, with `scale_input`, scaled) input of the
/// Conformer layers, `[frames, hidden]` resident on the backend.
pub const Subsampled = struct { hidden: CT, frames: usize };

/// Stage one of `encoderForward`: the convolutional subsampling of
/// time-major log-mel features `[frames, n_mels]`.
pub fn subsample(cb: *const ComputeBackend, config: Config, features: []const f32, frames: usize) !Subsampled {
    var clock = Clock.init(cb, null);
    return subsampleClocked(cb, config, .{ .host = features }, frames, &clock);
}

/// `subsample` over features already on the backend, `[frames, n_mels]`
/// (`pipelines/log_mel_graph.zig`). The tensor stays the caller's.
pub fn subsampleTensor(cb: *const ComputeBackend, config: Config, features: CT, frames: usize) !Subsampled {
    var clock = Clock.init(cb, null);
    return subsampleClocked(cb, config, .{ .tensor = features }, frames, &clock);
}

/// Log-mel features on the host or on the backend.
pub const FeatureSource = union(enum) { host: []const f32, tensor: CT };

/// Stage two of `encoderForward`: the Conformer layers over `input`
/// `[frames, hidden]`, with relative positions over those frames. Takes
/// ownership of `input`.
pub fn encodeLayers(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input: CT, frames: usize) !CT {
    var clock = Clock.init(cb, null);
    return encodeLayersClocked(cb, allocator, config, input, frames, &clock, true, null, null, null);
}

fn subsampleClocked(cb: *const ComputeBackend, config: Config, features: FeatureSource, frames: usize, clock: *Clock) !Subsampled {
    const mels: usize = config.num_mel_bins;
    if (frames == 0) return error.InvalidInputShape;
    switch (features) {
        .host => |data| if (data.len != frames * mels) return error.InvalidInputShape,
        .tensor => {},
    }
    const d: usize = config.hidden_size;
    var w = Weights{ .cb = cb, .clock = clock };

    // 1. Subsampling: treat features as a one-channel [frames, mels] image.
    const channels: usize = config.subsampling_conv_channels;
    const kernel: usize = config.subsampling_conv_kernel_size;
    const stride: usize = config.subsampling_conv_stride;
    const padding = (kernel - 1) / 2;
    var height = frames;
    var width = mels;
    const x = subsample: {
        var hidden = blk: {
            const image = switch (features) {
                .host => |data| try cb.fromFloat32Shape(data, &shapeI32(.{ 1, 1, frames, mels })),
                .tensor => |rows| try cb.primReshape(rows, &shapeI64(.{ 1, 1, frames, mels })),
            };
            defer cb.free(image);
            const cw = try w.get("encoder.subsampling.layers.0.weight", .{});
            defer cb.free(cw);
            const cbias = try w.get("encoder.subsampling.layers.0.bias", .{});
            defer cb.free(cbias);
            const conv = try cb.conv2d(image, cw, cbias, 1, 1, channels, height, width, kernel, kernel, stride, stride, padding, padding, 1);
            defer cb.free(conv);
            height = convOut(height, kernel, stride, padding);
            width = convOut(width, kernel, stride, padding);
            break :blk try reluImage(cb, conv, channels, height, width);
        };
        defer cb.free(hidden);
        for (1..config.subsamplingLayers()) |stage| {
            const dw_index = 2 + 3 * (stage - 1);
            const dw_w = try w.get("encoder.subsampling.layers.{d}.weight", .{dw_index});
            defer cb.free(dw_w);
            const dw_b = try w.get("encoder.subsampling.layers.{d}.bias", .{dw_index});
            defer cb.free(dw_b);
            const depthwise = try cb.conv2d(hidden, dw_w, dw_b, 1, channels, channels, height, width, kernel, kernel, stride, stride, padding, padding, channels);
            defer cb.free(depthwise);
            height = convOut(height, kernel, stride, padding);
            width = convOut(width, kernel, stride, padding);
            const pw_w = try w.get("encoder.subsampling.layers.{d}.weight", .{dw_index + 1});
            defer cb.free(pw_w);
            const pw_b = try w.get("encoder.subsampling.layers.{d}.bias", .{dw_index + 1});
            defer cb.free(pw_b);
            const next = if (cb.traits().pointwise_conv_as_linear and pointwiseLinear())
                try pointwiseRelu(cb, depthwise, pw_w, pw_b, channels, height, width)
            else direct: {
                const pointwise = try cb.conv2d(depthwise, pw_w, pw_b, 1, channels, channels, height, width, 1, 1, 1, 1, 0, 0, 1);
                defer cb.free(pointwise);
                break :direct try reluImage(cb, pointwise, channels, height, width);
            };
            cb.free(hidden);
            hidden = next;
        }
        const t = height;
        if (t == 0) return error.AudioTooShort;
        if (width != config.subsampledMelBins()) return error.InvalidInputShape;
        // [1, C, T, F] -> [T, C * F]
        const time_major = try cb.primTranspose(hidden, &.{ 0, 2, 1, 3 }, &shapeI64(.{ 1, channels, t, width }));
        defer cb.free(time_major);
        const rows = try cb.primReshape(time_major, &shapeI64(.{ t, channels * width }));
        defer cb.free(rows);
        const projected = try w.linear(rows, t, channels * width, d, true, "encoder.subsampling.linear", .{});
        if (!config.scale_input) break :subsample projected;
        defer cb.free(projected);
        break :subsample try scale(cb, projected, @sqrt(@as(f32, @floatFromInt(d))), t * d);
    };
    errdefer cb.free(x);
    try clock.lap("subsampling_ns");
    return .{ .hidden = x, .frames = height };
}

/// ReLU of `[1, channels, height, width]` through a two-dimensional view.
/// A backend whose device activation takes rows would otherwise read the
/// image back and run it on the host. `ANTFLY_PARAKEET_FLAT_RELU=0` applies
/// it to the image as is.
fn reluImage(cb: *const ComputeBackend, image: CT, channels: usize, height: usize, width: usize) !CT {
    if (!@import("antfly_platform").env.getenvBoolDefault("ANTFLY_PARAKEET_FLAT_RELU", true)) return cb.relu(image);
    const flat = try cb.primReshape(image, &shapeI64(.{ channels, height * width }));
    defer cb.free(flat);
    const active = try cb.relu(flat);
    defer cb.free(active);
    return cb.primReshape(active, &shapeI64(.{ 1, channels, height, width }));
}

/// `ANTFLY_PARAKEET_POINTWISE_LINEAR=0` keeps the subsampling 1x1
/// convolutions on `conv2d`.
fn pointwiseLinear() bool {
    return @import("antfly_platform").env.getenvBoolDefault("ANTFLY_PARAKEET_POINTWISE_LINEAR", true);
}

/// A 1x1 convolution and ReLU over `[1, channels, height, width]` as one
/// linear over channel-last rows `[height * width, channels]`: the same
/// products as `conv2d`, summed in the linear's order.
fn pointwiseRelu(cb: *const ComputeBackend, input: CT, weight: CT, bias: CT, channels: usize, height: usize, width: usize) !CT {
    const pixels = height * width;
    const planes = try cb.primReshape(input, &shapeI64(.{ channels, pixels }));
    defer cb.free(planes);
    const rows = try cb.primTranspose(planes, &.{ 1, 0 }, &shapeI64(.{ channels, pixels }));
    defer cb.free(rows);
    // A lazy weight handle cannot be reshaped in place.
    const resident = try residentHandle(cb, weight);
    defer if (resident) |value| cb.free(value);
    const matrix = try cb.primReshape(resident orelse weight, &shapeI64(.{ channels, channels }));
    defer cb.free(matrix);
    const projected = try cb.linear(rows, matrix, bias, pixels, channels, channels);
    defer cb.free(projected);
    const active = try cb.relu(projected);
    defer cb.free(active);
    const back = try cb.primTranspose(active, &.{ 1, 0 }, &shapeI64(.{ pixels, channels }));
    defer cb.free(back);
    return cb.primReshape(back, &shapeI64(.{ 1, channels, height, width }));
}

fn encodeLayersClocked(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input: CT, t: usize, clock: *Clock, unprofiled: bool, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) !CT {
    return encodeSequencesClocked(cb, allocator, config, input, &.{t}, clock, unprofiled, position_cache, convolution_cache, control);
}

/// The conformer layers over sequences of `lengths` frames, stacked as
/// `[sum(lengths), hidden]` rows: the projections, norms and feed-forward
/// networks take every sequence's rows at once (the weights read once for
/// all), the attention core and the depthwise convolution run per sequence
/// over its own rows, so no sequence is padded or masked. More than one
/// sequence needs `position_cache`.
fn encodeSequencesClocked(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input: CT, lengths: []const usize, clock: *Clock, unprofiled: bool, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) !CT {
    const d: usize = config.hidden_size;
    var w = Weights{ .cb = cb, .clock = clock };
    var x = input;
    errdefer cb.free(x);
    var t: usize = 0;
    var rows: usize = 0;
    for (lengths) |length| {
        t = @max(t, length);
        rows += length;
    }

    // 2. Relative positions, shared by every layer, projected per layer
    // unless the cache already holds that layer's projection.
    var cache: ?*PositionCache = position_cache;
    if (cache) |value| if (!try value.reserve(cb, t, config.num_hidden_layers, d)) {
        cache = null;
    };
    errdefer if (cache) |value| value.rollback(cb);
    var positions = Positions{ .cache = cache, .t = t, .dim = d };
    defer positions.deinit(cb);

    // 3. Conformer blocks.
    // Keep several layers in flight on Metal without retaining the scratch for
    // the full encoder; on WebGPU each frame's end submits its layers. The
    // first run fills the immutable convolution cache outside a frame because
    // folding needs host readback.
    const layers_per_frame = metalLayersPerFrame(rows, config.num_hidden_layers);
    const batch_commands = cb.traits().command_frames and unprofiled and
        if (convolution_cache) |value| value.ready(config.num_hidden_layers) else false;
    if (batch_commands and (cache == null or std.mem.indexOfScalar(?CT, cache.?.layers, null) != null)) {
        try positions.ensureTable(cb, allocator);
    }
    var frame = false;
    positions.command_frame = if (batch_commands) &frame else null;
    errdefer if (frame) cb.decoderRuntimeCancelFrame() catch {};
    for (0..config.num_hidden_layers) |layer| {
        if (control) |active| try active.check();
        if (batch_commands and layer % layers_per_frame == 0) {
            frame = try cb.decoderRuntimeBeginFrame();
            if (frame) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
        }
        const next = try conformerBlock(cb, allocator, config, &w, layer, x, &positions, convolution_cache, lengths, rows, clock);
        cb.free(x);
        x = next;
        if (frame and ((layer + 1) % layers_per_frame == 0 or layer + 1 == config.num_hidden_layers)) {
            try cb.decoderRuntimeSubmitAndWaitFrame();
            frame = false;
        }
    }
    if (cache) |value| try value.finish(cb);
    return x;
}

/// Projected relative positions for one input: from the cache when it holds
/// a layer, otherwise projected from the sinusoidal table (built on first
/// use) and stored when there is a cache.
const Positions = struct {
    cache: ?*PositionCache,
    t: usize,
    dim: usize,
    table: ?CT = null,
    command_frame: ?*bool = null,
    /// Without a cache, one layer's projection over `t` frames, which a
    /// shorter sequence of a batch reads the center of (`layer`'s).
    uncached: ?CT = null,
    uncached_layer: usize = 0,

    fn deinit(self: *Positions, cb: *const ComputeBackend) void {
        if (self.table) |table| cb.free(table);
        if (self.uncached) |value| cb.free(value);
    }

    fn ensureTable(self: *Positions, cb: *const ComputeBackend, allocator: std.mem.Allocator) !void {
        if (self.table != null) return;
        const frames = if (self.cache) |cache| cache.frames else self.t;
        const host = try relativePositions(allocator, frames, self.dim);
        defer allocator.free(host);
        self.table = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(host, &shapeI32(.{ 2 * frames - 1, self.dim })));
    }

    fn projected(self: *Positions, cb: *const ComputeBackend, allocator: std.mem.Allocator, w: *Weights, layer: usize) !PositionProjection {
        return self.projectedFor(cb, allocator, w, layer, self.t);
    }

    /// The projection for a sequence of `t` frames, at most `self.t` (a
    /// shorter one needs the cache: the center of its table).
    fn projectedFor(self: *Positions, cb: *const ComputeBackend, allocator: std.mem.Allocator, w: *Weights, layer: usize, t: usize) !PositionProjection {
        if (t > self.t) return error.InvalidInputShape;
        if (self.cache) |cache| if (try cache.rows(cb, layer, t, self.dim)) |cached| return cached;
        if (self.cache == null) {
            // Without a cache (a batch longer than the cache holds), each
            // sequence reads the center of the layer's projection over the
            // longest, as the cache would serve it.
            if (self.uncached == null or self.uncached_layer != layer) {
                if (self.uncached) |old| cb.free(old);
                self.uncached = null;
                try self.ensureTable(cb, allocator);
                self.uncached = try w.linear(self.table.?, 2 * self.t - 1, self.dim, self.dim, false, "encoder.layers.{d}.self_attn.relative_k_proj", .{layer});
                self.uncached_layer = layer;
            }
            if (t == self.t) return .{ .tensor = self.uncached.?, .owned = false };
            return .{ .tensor = try cb.sliceRows2D(allocator, self.uncached.?, self.t - t, 2 * t - 1, self.dim), .owned = true };
        }
        try self.ensureTable(cb, allocator);
        const frames = if (self.cache) |cache| cache.frames else self.t;
        const r = try w.linear(self.table.?, 2 * frames - 1, self.dim, self.dim, false, "encoder.layers.{d}.self_attn.relative_k_proj", .{layer});
        if (self.cache) |cache| {
            cache.store(layer, r);
            return (try cache.rows(cb, layer, t, self.dim)).?;
        }
        return .{ .tensor = r, .owned = true };
    }
};

fn convOut(length: usize, kernel: usize, stride: usize, padding: usize) usize {
    if (length + 2 * padding < kernel) return 0;
    return (length + 2 * padding - kernel) / stride + 1;
}

fn conformerBlock(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, positions: *Positions, convolution_cache: ?*ConvolutionCache, lengths: []const usize, t: usize, clock: *Clock) !CT {
    const d: usize = config.hidden_size;

    const ff1_in = try w.layerNorm(input, d, "encoder.layers.{d}.norm_feed_forward1", .{layer});
    defer cb.free(ff1_in);
    const ff1 = try feedForward(cb, config, w, layer, 1, ff1_in, t);
    defer cb.free(ff1);
    const x1 = try w.addLayerNorm(input, ff1, d, "encoder.layers.{d}.norm_self_att", .{layer});
    defer cb.free(x1.sum);
    defer cb.free(x1.normed);
    try clock.lap("feed_forward_ns");

    const attn = try selfAttention(cb, allocator, config, w, layer, x1.normed, positions, lengths, t);
    defer cb.free(attn);
    const x2 = try w.addLayerNorm(x1.sum, attn, d, "encoder.layers.{d}.norm_conv", .{layer});
    defer cb.free(x2.sum);
    defer cb.free(x2.normed);
    try clock.lap("attention_ns");

    const conv = try convolutionModule(cb, allocator, config, w, layer, x2.normed, lengths, t, convolution_cache);
    defer cb.free(conv);
    const x3 = try w.addLayerNorm(x2.sum, conv, d, "encoder.layers.{d}.norm_feed_forward2", .{layer});
    defer cb.free(x3.sum);
    defer cb.free(x3.normed);
    try clock.lap("convolution_ns");

    const ff2 = try feedForward(cb, config, w, layer, 2, x3.normed, t);
    defer cb.free(ff2);
    const x4 = try w.addLayerNorm(x3.sum, ff2, d, "encoder.layers.{d}.norm_out", .{layer});
    cb.free(x4.sum);
    errdefer cb.free(x4.normed);
    try clock.lap("feed_forward_ns");
    return x4.normed;
}

/// Half-step macaron FFN on an already normalized input:
/// `0.5 * W2(silu(W1(x)))`.
fn feedForward(cb: *const ComputeBackend, config: Config, w: *Weights, layer: usize, comptime which: u8, normed: CT, t: usize) !CT {
    const d: usize = config.hidden_size;
    const ff: usize = config.intermediate_size;
    const which_name = std.fmt.comptimePrint("{d}", .{which});
    const first = "encoder.layers.{d}.feed_forward" ++ which_name ++ ".linear1";
    const second = "encoder.layers.{d}.feed_forward" ++ which_name ++ ".linear2";
    // Backends with fused epilogues run each projection in one operation.
    if (config.attention_bias) fused: {
        const act = try w.linearFused(normed, t, d, ff, first, .{layer}, .silu, 0) orelse break :fused;
        defer cb.free(act);
        if (try w.linearFused(act, t, ff, d, second, .{layer}, .scale, 0.5)) |out| return out;
        const down = try w.linear(act, t, ff, d, true, second, .{layer});
        defer cb.free(down);
        return scale(cb, down, 0.5, t * d);
    }
    const up = try w.linear(normed, t, d, ff, config.attention_bias, first, .{layer});
    defer cb.free(up);
    const act = try cb.silu(up);
    defer cb.free(act);
    const down = try w.linear(act, t, ff, d, config.attention_bias, second, .{layer});
    defer cb.free(down);
    return scale(cb, down, 0.5, t * d);
}

/// `t` is the rows of every sequence (`lengths`) together.
fn selfAttention(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, positions: *Positions, lengths: []const usize, t: usize) !CT {
    const d: usize = config.hidden_size;
    const bias = config.attention_bias;

    const q = try w.linear(input, t, d, d, bias, "encoder.layers.{d}.self_attn.q_proj", .{layer});
    defer cb.free(q);
    const k = try w.linear(input, t, d, d, bias, "encoder.layers.{d}.self_attn.k_proj", .{layer});
    defer cb.free(k);
    const v = try w.linear(input, t, d, d, bias, "encoder.layers.{d}.self_attn.v_proj", .{layer});
    defer cb.free(v);

    // Metal's lazy weight handles pin checkpoint storage and cannot be
    // reshaped into independent aliases. Materialize them before flattening.
    const bias_u = try residentOwned(cb, try w.get("encoder.layers.{d}.self_attn.bias_u", .{layer}));
    defer cb.free(bias_u);
    const bias_v = try residentOwned(cb, try w.get("encoder.layers.{d}.self_attn.bias_v", .{layer}));
    defer cb.free(bias_v);
    const bias_u_flat = try cb.primReshape(bias_u, &shapeI64(.{d}));
    defer cb.free(bias_u_flat);
    const bias_v_flat = try cb.primReshape(bias_v, &shapeI64(.{d}));
    defer cb.free(bias_v_flat);
    const q_u = try addRowVector(cb, q, bias_u_flat, t, d);
    defer cb.free(q_u);
    const q_v = try addRowVector(cb, q, bias_v_flat, t, d);
    defer cb.free(q_v);

    const context = if (lengths.len == 1) try attentionCore(cb, allocator, config, w, layer, positions, q_u, q_v, k, v, t) else stacked: {
        const out = (try cb.allocUninitF32Shape(&shapeI32(.{ t, d }))) orelse return error.UnsupportedOperation;
        errdefer cb.free(out);
        var offset: usize = 0;
        for (lengths) |length| {
            var views: [4]CT = undefined;
            var made: usize = 0;
            defer for (views[0..made]) |view| cb.free(view);
            for ([_]CT{ q_u, q_v, k, v }) |whole| {
                views[made] = try cb.sliceRows2D(allocator, whole, offset, length, d);
                made += 1;
            }
            const one = try attentionCore(cb, allocator, config, w, layer, positions, views[0], views[1], views[2], views[3], length);
            defer cb.free(one);
            try cb.cacheWrite(out, one, offset, length, d);
            offset += length;
        }
        break :stacked out;
    };
    defer cb.free(context);
    return w.linear(context, t, d, d, bias, "encoder.layers.{d}.self_attn.o_proj", .{layer});
}

/// softmax(((q + u) k^T + shift((q + v) r^T)) / sqrt(dh)) v for one
/// sequence of `t` frames: the content term runs inside dense attention,
/// the position term is its additive bias. The caller owns the context.
fn attentionCore(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, positions: *Positions, q_u: CT, q_v: CT, k: CT, v: CT, t: usize) !CT {
    const heads: usize = config.num_attention_heads;
    const head_dim: usize = config.headDim();
    const projection = try positions.projectedFor(cb, allocator, w, layer, t);
    defer projection.deinit(cb);
    const r = projection.tensor;
    var span = if (w.clock) |clock| try clock.start() else null;
    const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    if (try cb.relativeShiftAttention(q_u, q_v, k, v, r, t, heads, head_dim, factor)) |fused| {
        if (span) |*value| try value.charge("attention_core_ns");
        return fused;
    }
    const context = switch (cb.traits().batched_relative_attention) {
        true => try relativeAttentionBatched(cb, allocator, q_u, q_v, k, v, r, t, heads, head_dim, if (span) |*value| value else null, positions.command_frame),
        false => blk: {
            const position = try positionBias(cb, allocator, q_v, r, t, heads, head_dim);
            defer cb.free(position);
            if (span) |*value| try value.charge("position_bias_ns");
            break :blk try cb.scaledDotProductAttention(q_u, k, v, &.{}, position, 1, t, heads, head_dim);
        },
    };
    if (span) |*value| try value.charge("attention_core_ns");
    return context;
}

fn headMajor(cb: *const ComputeBackend, tensor: CT, rows: usize, heads: usize, head_dim: usize) !CT {
    const shape = shapeI64(.{ rows, heads, head_dim });
    const view = try cb.primReshape(tensor, &shape);
    defer cb.free(view);
    return cb.primTranspose(view, &.{ 1, 0, 2 }, &shape);
}

const relative_attention_key_tile = 512;

pub fn metalLayersPerFrame(rows: usize, layers: usize) usize {
    return if (rows <= relative_attention_key_tile) @min(layers, 4) else 1;
}

/// Small inputs use one vendor batch. With longer sequences, bound both
/// score dimensions and combine key tiles with an online softmax.
fn relativeAttentionBatched(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_u: CT, q_v: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, span: ?*Clock.Span, command_frame: ?*bool) !CT {
    const tile = relativeAttentionTile(t, heads);
    return relativeAttentionTiled(cb, allocator, q_u, q_v, k, v, r, t, heads, head_dim, tile.queries, tile.keys, span, command_frame);
}

pub fn relativeAttentionTile(t: usize, heads: usize) struct { queries: usize, keys: usize } {
    // The dense path has two square F32 score banks and one relative bank
    // with fewer than twice as many columns. Bound those three live banks.
    const score_budget = 80 << 20;
    if (score_budget / (@sizeOf(f32) * 4) / heads / t >= t) return .{ .queries = t, .keys = t };
    return .{ .queries = @min(t, 256), .keys = @min(t, relative_attention_key_tile) };
}

fn relativeAttentionTiled(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_u: CT, q_v: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, query_tile: usize, key_tile: usize, span: ?*Clock.Span, command_frame: ?*bool) !CT {
    const k_heads = try headMajor(cb, k, t, heads, head_dim);
    defer cb.free(k_heads);
    const v_heads = try headMajor(cb, v, t, heads, head_dim);
    defer cb.free(v_heads);
    const output_dim = heads * head_dim;
    var context: ?CT = null;
    errdefer if (context) |output| cb.free(output);
    var start: usize = 0;
    while (start < t) {
        const queries = @min(query_tile, t - start);
        const rows = try relativeQueryTile(cb, allocator, q_u, q_v, k_heads, v_heads, r, t, heads, head_dim, start, queries, key_tile, span, command_frame);
        if (context) |previous| {
            defer cb.free(rows);
            context = try cb.concatRows2D(allocator, previous, rows, start, queries, output_dim);
            cb.free(previous);
        } else context = rows;
        start += queries;
    }
    return context orelse error.InvalidShape;
}

const RelativeTile = struct {
    context: CT,
    log_mass: ?CT,

    fn deinit(self: RelativeTile, cb: *const ComputeBackend) void {
        cb.free(self.context);
        if (self.log_mass) |value| cb.free(value);
    }
};

fn relativeQueryTile(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_u: CT, q_v: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, start: usize, queries: usize, key_tile: usize, span: ?*Clock.Span, command_frame: ?*bool) !CT {
    const qu = try sliceRowHeads(cb, allocator, q_u, start, queries, t, heads, head_dim);
    defer cb.free(qu);
    const qv = try sliceRowHeads(cb, allocator, q_v, start, queries, t, heads, head_dim);
    defer cb.free(qv);
    const query_shape = shapeI64(.{ heads, queries, head_dim });
    var running: ?RelativeTile = null;
    defer if (running) |tile| tile.deinit(cb);
    var next_key: usize = 0;
    while (next_key < t) {
        // Metal commands retain their buffers until submission. Complete each
        // key tile before accumulating the next one's score intermediates.
        const outer = if (command_frame) |active| active.* else false;
        var frame = !outer and cb.traits().frames_hold_buffers and key_tile < t and span == null and try cb.decoderRuntimeBeginFrame();
        errdefer if (frame) cb.decoderRuntimeCancelFrame() catch {};
        if (frame) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
        const keys = @min(key_tile, t - next_key);
        const tile = try relativeKeyTile(cb, allocator, qu, qv, k, v, r, t, heads, head_dim, start, queries, next_key, keys, key_tile < t, span);
        if (running) |previous| {
            defer tile.deinit(cb);
            running = try mergeRelativeTiles(cb, previous, tile, heads, queries, head_dim);
            previous.deinit(cb);
        } else running = tile;
        next_key += keys;
        if (frame) {
            try cb.decoderRuntimeSubmitAndWaitFrame();
            frame = false;
        } else if (outer and key_tile < t and (next_key < t or start + queries < t)) {
            const active = command_frame.?;
            try cb.decoderRuntimeSubmitAndWaitFrame();
            active.* = false;
            active.* = try cb.decoderRuntimeBeginFrame();
            if (active.*) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
        }
    }
    const result = running orelse return error.InvalidShape;
    const rows = try cb.primTranspose(result.context, &.{ 1, 0, 2 }, &query_shape);
    defer cb.free(rows);
    const output = try cb.primReshape(rows, &shapeI64(.{ queries, heads * head_dim }));
    errdefer cb.free(output);
    if (span) |value| try value.charge("attention_core_ns");
    return output;
}

fn relativeKeyTile(cb: *const ComputeBackend, allocator: std.mem.Allocator, qu: CT, qv: CT, k: CT, v: CT, r: CT, t: usize, heads: usize, head_dim: usize, query_start: usize, queries: usize, key_start: usize, keys: usize, publish_mass: bool, span: ?*Clock.Span) !RelativeTile {
    const rel_count = queries + keys - 1;
    const rel_start = t - (query_start + queries) + key_start;
    const query_shape = shapeI64(.{ heads, queries, head_dim });
    const key_shape = shapeI64(.{ heads, keys, head_dim });
    const score_shape = shapeI64(.{ heads, queries, keys });
    const softmax = blk: {
        const raw = position: {
            const positions = try sliceRowHeads(cb, allocator, r, rel_start, rel_count, 2 * t - 1, heads, head_dim);
            defer cb.free(positions);
            break :position try cb.primDotGeneral(qv, positions, &query_shape, &shapeI64(.{ heads, rel_count, head_dim }), &.{2}, &.{2}, &.{0}, &.{0});
        };
        defer cb.free(raw);
        if (span) |value| try value.charge("position_bias_ns");

        const key_rows = try sliceAttentionKeys(cb, k, key_start, keys, t, heads, head_dim);
        defer if (key_rows) |value| cb.free(value);
        const dot = try cb.primDotGeneral(qu, key_rows orelse k, &query_shape, &key_shape, &.{2}, &.{2}, &.{0}, &.{0});
        defer cb.free(dot);
        const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
        if (try cb.relativeScoreSoftmax(dot, raw, queries, keys, heads, factor, publish_mass)) |fused| break :blk fused;
        const zero = try positionPadding(cb, allocator, queries, heads);
        defer cb.free(zero);
        const bias = try shiftPositionBias(cb, raw, zero, queries, keys, heads, factor);
        defer cb.free(bias);
        const content = try scale(cb, dot, factor, heads * queries * keys);
        defer cb.free(content);
        const scores = try cb.add(content, bias);
        defer cb.free(scores);
        const probabilities = try cb.primSoftmax(scores, @intCast(keys));
        errdefer cb.free(probabilities);
        break :blk @import("../ops/ops.zig").RelativeScoreSoftmax{
            .probabilities = probabilities,
            .log_mass = if (publish_mass) try scoreLogMass(cb, scores, heads, queries, keys) else null,
        };
    };
    errdefer softmax.deinit(cb);
    const value_rows = try sliceAttentionKeys(cb, v, key_start, keys, t, heads, head_dim);
    defer if (value_rows) |value| cb.free(value);
    const context = try cb.primDotGeneral(softmax.probabilities, value_rows orelse v, &score_shape, &key_shape, &.{2}, &.{1}, &.{0}, &.{0});
    errdefer cb.free(context);
    if (span) |value| try value.charge("attention_core_ns");
    cb.free(softmax.probabilities);
    return .{ .context = context, .log_mass = softmax.log_mass };
}

fn sliceAttentionKeys(cb: *const ComputeBackend, input: CT, start: usize, keys: usize, t: usize, heads: usize, dim: usize) !?CT {
    if (start == 0 and keys == t) return null;
    return try cb.primSlice(input, &shapeI64(.{ 0, start, 0 }), &shapeI64(.{ heads, start + keys, dim }), &.{ 1, 1, 1 }, &shapeI64(.{ heads, t, dim }));
}

fn scoreLogMass(cb: *const ComputeBackend, scores: CT, heads: usize, queries: usize, keys: usize) !CT {
    const shape = shapeI64(.{ heads, queries, keys });
    const mass_shape = shapeI64(.{ heads, queries });
    const maximum_raw = try cb.primReduceMax(scores, &.{2}, &shape);
    defer cb.free(maximum_raw);
    const maximum = try cb.primReshape(maximum_raw, &mass_shape);
    defer cb.free(maximum);
    const wide = try cb.primBroadcastInDim(maximum, &shape, &.{ 0, 1 }, &mass_shape);
    defer cb.free(wide);
    const diff = try cb.primSubtract(scores, wide);
    defer cb.free(diff);
    const exp = try cb.primExp(diff);
    defer cb.free(exp);
    const sum_raw = try cb.primReduceSum(exp, &.{2}, &shape);
    defer cb.free(sum_raw);
    const sum = try cb.primReshape(sum_raw, &mass_shape);
    defer cb.free(sum);
    const log = try cb.primLog(sum);
    defer cb.free(log);
    return cb.add(maximum, log);
}

/// Online softmax over key tiles. Each tile's context is normalized locally.
/// Scale both contexts by their mass relative to the largest log-mass, then
/// normalize their sum. This bounds state to one mass and one value per row.
fn mergeRelativeTiles(cb: *const ComputeBackend, previous: RelativeTile, tile: RelativeTile, heads: usize, queries: usize, dim: usize) !RelativeTile {
    const a = previous.log_mass orelse return error.InvalidShape;
    const b = tile.log_mass orelse return error.InvalidShape;
    if (try cb.mergeRelativeAttention(
        .{ .context = previous.context, .log_mass = a },
        .{ .context = tile.context, .log_mass = b },
        heads,
        queries,
        dim,
    )) |merged| return .{ .context = merged.context, .log_mass = merged.log_mass };
    const choose_b = try cb.primLessThan(a, b);
    defer cb.free(choose_b);
    const maximum = try cb.primWhereSelect(choose_b, b, a);
    defer cb.free(maximum);
    const diff_a = try cb.primSubtract(a, maximum);
    defer cb.free(diff_a);
    const diff_b = try cb.primSubtract(b, maximum);
    defer cb.free(diff_b);
    const weight_a = try cb.primExp(diff_a);
    defer cb.free(weight_a);
    const weight_b = try cb.primExp(diff_b);
    defer cb.free(weight_b);
    const sum = try cb.add(weight_a, weight_b);
    defer cb.free(sum);
    const log = try cb.primLog(sum);
    defer cb.free(log);
    const mass = try cb.add(maximum, log);
    errdefer cb.free(mass);
    const scale_a = try cb.primDivide(weight_a, sum);
    defer cb.free(scale_a);
    const scale_b = try cb.primDivide(weight_b, sum);
    defer cb.free(scale_b);
    const scaled_a = try scaleAttentionRows(cb, previous.context, scale_a, heads, queries, dim);
    defer cb.free(scaled_a);
    const scaled_b = try scaleAttentionRows(cb, tile.context, scale_b, heads, queries, dim);
    defer cb.free(scaled_b);
    return .{ .context = try cb.add(scaled_a, scaled_b), .log_mass = mass };
}

fn scaleAttentionRows(cb: *const ComputeBackend, context: CT, weights: CT, heads: usize, queries: usize, dim: usize) !CT {
    const broadcast = try cb.primBroadcastInDim(weights, &shapeI64(.{ heads, queries, dim }), &.{ 0, 1 }, &shapeI64(.{ heads, queries }));
    defer cb.free(broadcast);
    return cb.multiply(context, broadcast);
}

fn sliceRowHeads(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, start: usize, rows: usize, total: usize, heads: usize, head_dim: usize) !CT {
    if (start == 0 and rows == total) return headMajor(cb, input, total, heads, head_dim);
    const width = heads * head_dim;
    const sliced = try cb.sliceRows2D(allocator, input, start, rows, width);
    defer cb.free(sliced);
    return headMajor(cb, sliced, rows, heads, head_dim);
}

/// Padding to width R+1 and dropping the first Q values selects column
/// Q-1-i+j from unshifted query row i, with R=Q+K-1.
fn shiftPositionBias(cb: *const ComputeBackend, raw: CT, zero: CT, queries: usize, keys: usize, heads: usize, factor: f32) !CT {
    const p = queries + keys - 1;
    const padded = try cb.primConcatPrim(zero, raw, 2, &shapeI64(.{ heads, queries, 1 }), &shapeI64(.{ heads, queries, p }));
    defer cb.free(padded);
    const wide = shapeI64(.{ heads, p + 1, queries });
    const padded_rows = try cb.primReshape(padded, &wide);
    defer cb.free(padded_rows);
    const shifted = try cb.primSlice(padded_rows, &.{ 0, 1, 0 }, &wide, &.{ 1, 1, 1 }, &wide);
    defer cb.free(shifted);
    const shifted_shape = shapeI64(.{ heads, queries, p });
    const shifted_rows = try cb.primReshape(shifted, &shifted_shape);
    defer cb.free(shifted_rows);
    const bias = try cb.primSlice(shifted_rows, &.{ 0, 0, 0 }, &shapeI64(.{ heads, queries, keys }), &.{ 1, 1, 1 }, &shifted_shape);
    defer cb.free(bias);
    return scale(cb, bias, factor, heads * queries * keys);
}

fn positionPadding(cb: *const ComputeBackend, allocator: std.mem.Allocator, t: usize, heads: usize) !CT {
    const zero = try allocator.alloc(f32, heads * t);
    defer allocator.free(zero);
    @memset(zero, 0);
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(zero, &shapeI32(.{ heads, t, 1 })));
}

/// Scaled relative-position scores `[H, T, T]` with
/// `out[h,i,j] = (q_v[i,h] . r[T-1-i+j,h]) / sqrt(dh)`: one `[T, dh] x
/// [2T-1, dh]^T` product per head, then the Transformer-XL shift on the host
/// while copying into the bias.
fn positionBias(cb: *const ComputeBackend, allocator: std.mem.Allocator, q_v: CT, r: CT, t: usize, heads: usize, head_dim: usize) !CT {
    const d = heads * head_dim;
    const p = 2 * t - 1;
    const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const q_host = try cb.toFloat32(q_v, allocator);
    defer allocator.free(q_host);
    const r_host = try cb.toFloat32(r, allocator);
    defer allocator.free(r_host);
    if (q_host.len != t * d or r_host.len != p * d) return error.InvalidInputShape;
    const q_head = try allocator.alloc(f32, t * head_dim);
    defer allocator.free(q_head);
    const r_head = try allocator.alloc(f32, p * head_dim);
    defer allocator.free(r_head);
    const out = try allocator.alloc(f32, heads * t * t);
    defer allocator.free(out);
    for (0..heads) |h| {
        for (0..t) |i| @memcpy(q_head[i * head_dim ..][0..head_dim], q_host[i * d + h * head_dim ..][0..head_dim]);
        for (0..p) |i| @memcpy(r_head[i * head_dim ..][0..head_dim], r_host[i * d + h * head_dim ..][0..head_dim]);
        const q_ct = try cb.fromFloat32Shape(q_head, &shapeI32(.{ t, head_dim }));
        defer cb.free(q_ct);
        const r_ct = try cb.fromFloat32Shape(r_head, &shapeI32(.{ p, head_dim }));
        defer cb.free(r_ct);
        const raw_ct = try cb.linearNoBias(q_ct, r_ct, t, head_dim, p);
        defer cb.free(raw_ct);
        const raw = try cb.toFloat32(raw_ct, allocator);
        defer allocator.free(raw);
        if (raw.len != t * p) return error.InvalidOutputShape;
        const head = out[h * t * t ..][0 .. t * t];
        for (0..t) |i| {
            const row = raw[i * p + (t - 1 - i) ..][0..t];
            for (head[i * t ..][0..t], row) |*dst, value| dst.* = value * factor;
        }
    }
    return cb.fromFloat32Shape(out, &shapeI32(.{ heads, t, t }));
}

/// `t` is the rows of every sequence (`lengths`) together.
fn convolutionModule(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, input: CT, lengths: []const usize, t: usize, cache: ?*ConvolutionCache) !CT {
    const d: usize = config.hidden_size;
    const bias = config.convolution_bias;

    // Pointwise conv to 2D channels, then GLU over the channel halves.
    const expanded = try w.linear(input, t, d, 2 * d, bias, "encoder.layers.{d}.conv.pointwise_conv1", .{layer});
    defer cb.free(expanded);
    const activated = if (lengths.len == 1) try depthwiseCore(cb, allocator, config, w, layer, expanded, t, cache) else stacked: {
        const out = (try cb.allocUninitF32Shape(&shapeI32(.{ t, d }))) orelse return error.UnsupportedOperation;
        errdefer cb.free(out);
        var offset: usize = 0;
        for (lengths) |length| {
            const view = try cb.sliceRows2D(allocator, expanded, offset, length, 2 * d);
            defer cb.free(view);
            const one = try depthwiseCore(cb, allocator, config, w, layer, view, length, cache);
            defer cb.free(one);
            try cb.cacheWrite(out, one, offset, length, d);
            offset += length;
        }
        break :stacked out;
    };
    defer cb.free(activated);
    return w.linear(activated, t, d, d, bias, "encoder.layers.{d}.conv.pointwise_conv2", .{layer});
}

/// GLU, the depthwise conv over time with batch norm folded into its
/// weights, and SiLU, for one sequence of `t` frames `[t, 2 * hidden]`.
fn depthwiseCore(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize, expanded: CT, t: usize, cache: ?*ConvolutionCache) !CT {
    const d: usize = config.hidden_size;
    var span = if (w.clock) |clock| try clock.start() else null;
    const folded = if (cache) |owner| try owner.get(cb, allocator, config, w, layer) else try prepareDepthwise(cb, allocator, config, w, layer);
    defer if (cache == null) folded.deinit(cb);
    // GLU, depthwise conv, batch norm and SiLU in one backend operation.
    if (try cb.gatedDepthwiseSilu(expanded, folded.channel_major, folded.bias, t, d, folded.kernel)) |activated| {
        if (span) |*value| try value.charge("depthwise_ns");
        return activated;
    }
    const glu = (try cb.gluRows(expanded, t, d)) orelse try gluSlices(cb, expanded, t, d);
    defer cb.free(glu);
    const padding = if (folded.time_major == null or folded.kernel == 1) null else if (cache) |owner|
        try owner.getPadding(cb, allocator, folded.kernel, d)
    else
        try depthwisePadding(cb, allocator, folded.kernel, d);
    defer if (cache == null) if (padding) |value| cb.free(value);
    const activated = (try depthwiseTimeMajor(cb, allocator, folded, glu, padding, t, d)) orelse try depthwiseChannelMajor(cb, folded, glu, t, d);
    if (span) |*value| try value.charge("depthwise_ns");
    return activated;
}

/// The symmetric depthwise conv on time-major `[t, d]` rows through the
/// backend's causal depthwise conv: with `pad = (kernel - 1) / 2` trailing
/// zero rows appended, causal output row `i + pad` is the centered output
/// for row `i`.
fn depthwiseTimeMajor(cb: *const ComputeBackend, allocator: std.mem.Allocator, folded: PreparedDepthwise, glu: CT, padding: ?CT, t: usize, d: usize) !?CT {
    const weight = folded.time_major orelse return null;
    const kernel = folded.kernel;
    const pad = (kernel - 1) / 2;
    const padded = if (padding) |tail| try cb.concatRows2D(allocator, glu, tail, t, pad, d) else null;
    defer if (padded) |value| cb.free(value);
    const conv = (try cb.depthwiseCausalConv1d(padded orelse glu, weight, t + pad, d, kernel)) orelse return null;
    defer cb.free(conv);
    const centered = if (pad == 0) null else try cb.primSlice(conv, &shapeI64(.{ pad, 0 }), &shapeI64(.{ t + pad, d }), &.{ 1, 1 }, &shapeI64(.{ t + pad, d }));
    defer if (centered) |value| cb.free(value);
    const biased = try addRowVector(cb, centered orelse conv, folded.bias, t, d);
    defer cb.free(biased);
    return try cb.silu(biased);
}

/// The same conv as a grouped conv2d over the channel-major `[1, d, t, 1]`
/// image, for backends without a causal depthwise conv.
fn depthwiseChannelMajor(cb: *const ComputeBackend, folded: PreparedDepthwise, glu: CT, t: usize, d: usize) !CT {
    const kernel = folded.kernel;
    const channel_major = try cb.primTranspose(glu, &.{ 1, 0 }, &shapeI64(.{ t, d }));
    defer cb.free(channel_major);
    const channel_image = try cb.primReshape(channel_major, &shapeI64(.{ 1, d, t, 1 }));
    defer cb.free(channel_image);
    const depthwise = try cb.conv2d(channel_image, folded.channel_major, folded.bias, 1, d, d, t, 1, kernel, 1, 1, 1, (kernel - 1) / 2, 0, d);
    defer cb.free(depthwise);
    const activated = try cb.silu(depthwise);
    defer cb.free(activated);
    const channel_rows = try cb.primReshape(activated, &shapeI64(.{ d, t }));
    defer cb.free(channel_rows);
    return cb.primTranspose(channel_rows, &.{ 1, 0 }, &shapeI64(.{ d, t }));
}

/// `value * sigmoid(gate)` over the halves of `[t, 2d]` rows, for backends
/// without a fused gated linear unit.
fn gluSlices(cb: *const ComputeBackend, expanded: CT, t: usize, d: usize) !CT {
    const wide = shapeI64(.{ t, 2 * d });
    const value = try cb.primSlice(expanded, &.{ 0, 0 }, &shapeI64(.{ t, d }), &.{ 1, 1 }, &wide);
    defer cb.free(value);
    const gate_pre = try cb.primSlice(expanded, &shapeI64(.{ 0, d }), &wide, &.{ 1, 1 }, &wide);
    defer cb.free(gate_pre);
    const gate = try cb.sigmoid(gate_pre);
    defer cb.free(gate);
    return cb.multiply(value, gate);
}

/// Host depthwise kernel `[d, kernel]` and bias `[d]`.
const Folded = struct {
    weight: []f32,
    bias: []f32,
    kernel: usize,

    fn deinit(self: *Folded, allocator: std.mem.Allocator) void {
        allocator.free(self.weight);
        allocator.free(self.bias);
    }
};

const PreparedDepthwise = struct {
    time_major: ?CT,
    channel_major: CT,
    bias: CT,
    kernel: usize,

    fn deinit(self: PreparedDepthwise, cb: *const ComputeBackend) void {
        if (self.time_major) |weight| cb.free(weight);
        cb.free(self.channel_major);
        cb.free(self.bias);
    }
};

/// Batch norm and its convolution weights depend only on the checkpoint.
/// Retain their folded values on the same backend between transcriptions.
pub const ConvolutionCache = struct {
    owner_allocator: ?std.mem.Allocator = null,
    layers: []?PreparedDepthwise = &.{},
    padding: ?CT = null,

    fn ready(self: *const ConvolutionCache, count: usize) bool {
        if (self.layers.len != count) return false;
        for (self.layers) |entry| if (entry == null) return false;
        return true;
    }

    fn get(self: *ConvolutionCache, cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, weights: *Weights, layer: usize) !PreparedDepthwise {
        if (self.layers.len == 0) {
            self.layers = try (self.owner_allocator orelse allocator).alloc(?PreparedDepthwise, config.num_hidden_layers);
            @memset(self.layers, null);
        }
        if (self.layers[layer]) |value| return value;
        const prepared = try prepareDepthwise(cb, allocator, config, weights, layer);
        self.layers[layer] = prepared;
        return prepared;
    }

    fn getPadding(self: *ConvolutionCache, cb: *const ComputeBackend, allocator: std.mem.Allocator, kernel: usize, dim: usize) !CT {
        if (self.padding == null) self.padding = try depthwisePadding(cb, allocator, kernel, dim);
        return self.padding.?;
    }

    pub fn deinit(self: *ConvolutionCache, cb: *const ComputeBackend, allocator: std.mem.Allocator) void {
        for (self.layers) |entry| if (entry) |value| value.deinit(cb);
        (self.owner_allocator orelse allocator).free(self.layers);
        if (self.padding) |value| cb.free(value);
        self.* = .{};
    }
};

fn depthwisePadding(cb: *const ComputeBackend, allocator: std.mem.Allocator, kernel: usize, dim: usize) !CT {
    const pad = (kernel - 1) / 2;
    const zeros = try allocator.alloc(f32, pad * dim);
    defer allocator.free(zeros);
    @memset(zeros, 0);
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(zeros, &shapeI32(.{ pad, dim })));
}

fn prepareDepthwise(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, weights: *Weights, layer: usize) !PreparedDepthwise {
    const d = config.hidden_size;
    var folded = try foldedDepthwise(allocator, config, weights, layer);
    defer folded.deinit(allocator);
    const kernel = folded.kernel;
    const bias = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(folded.bias, &shapeI32(.{d})));
    errdefer cb.free(bias);
    const channel_major = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(folded.weight, &shapeI32(.{ d, 1, kernel, 1 })));
    errdefer cb.free(channel_major);
    const time_major = if (cb.vtable.depthwiseCausalConv1d == null) null else blk: {
        const taps = try allocator.alloc(f32, kernel * d);
        defer allocator.free(taps);
        for (0..d) |c| for (0..kernel) |j| {
            taps[j * d + c] = folded.weight[c * kernel + j];
        };
        break :blk try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(taps, &shapeI32(.{ kernel, d })));
    };
    return .{ .time_major = time_major, .channel_major = channel_major, .bias = bias, .kernel = kernel };
}

/// `BN(conv(x, w) + b)` as one depthwise conv: `w' = w * s` and
/// `b' = (b - mean) * s + beta` with `s = gamma / sqrt(var + eps)`.
fn foldedDepthwise(allocator: std.mem.Allocator, config: Config, w: *Weights, layer: usize) !Folded {
    const d: usize = config.hidden_size;
    const kernel: usize = config.conv_kernel_size;
    const weight = try w.host(allocator, "encoder.layers.{d}.conv.depthwise_conv.weight", .{layer});
    errdefer allocator.free(weight);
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
    if (conv_bias) |b| if (b.len != d) return error.InvalidWeightShape;

    const bias = try allocator.alloc(f32, d);
    errdefer allocator.free(bias);
    for (0..d) |c| {
        const s = gamma[c] / @sqrt(variance[c] + batch_norm_eps);
        for (weight[c * kernel ..][0..kernel]) |*value| value.* *= s;
        const b = if (conv_bias) |cbias| cbias[c] else 0;
        bias[c] = (b - mean[c]) * s + beta[c];
    }
    return .{ .weight = weight, .bias = bias, .kernel = kernel };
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
    /// Parts of `decode_ns`: the joint network and the prediction network.
    joint_ns: u64 = 0,
    predictor_ns: u64 = 0,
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
    /// Parts of the sections above: every encoder linear, the relative
    /// position scores, the attention core, and the depthwise conv with its
    /// activation.
    linear_ns: u64 = 0,
    position_bias_ns: u64 = 0,
    attention_core_ns: u64 = 0,
    depthwise_ns: u64 = 0,

    pub fn add(self: *Sections, other: Sections) void {
        inline for (@typeInfo(Sections).@"struct".field_names) |name| @field(self, name) += @field(other, name);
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

    /// A span inside the current lap, charged separately; null when timing
    /// is off.
    fn start(self: *Clock) !?Span {
        const sections = self.sections orelse return null;
        try self.cb.synchronize();
        return .{ .cb = self.cb, .sections = sections, .begin = now() };
    }

    const Span = struct {
        cb: *const ComputeBackend,
        sections: *Sections,
        begin: u64,

        fn charge(self: *Span, comptime field: []const u8) !void {
            try self.cb.synchronize();
            const t = now();
            @field(self.sections, field) += t -| self.begin;
            self.begin = t;
        }
    };
};

/// Seconds per encoder frame.
pub fn frameSeconds(config: Config) f64 {
    return @as(f64, @floatFromInt(config.hop_length * config.subsampling_factor)) / @as(f64, @floatFromInt(config.sampling_rate));
}

/// Greedy CTC: argmax per frame, collapse repeats, drop blanks.
pub fn ctcGreedy(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoded: CT, t: usize, options: TranscribeOptions) ![]Token {
    const v: usize = config.vocab_size;
    var w = Weights{ .cb = cb };
    const logits_ct = try w.linear(encoded, t, config.hidden_size, v, true, "ctc_head", .{});
    defer cb.free(logits_ct);
    const ids = try rowArgmax(cb, allocator, logits_ct, t, v);
    defer allocator.free(ids);
    var tokens: std.ArrayListUnmanaged(Token) = .empty;
    errdefer tokens.deinit(allocator);
    var previous: u32 = config.blank_token_id;
    for (0..t) |frame| {
        if (frame % 32 == 0) if (options.control) |active| try active.check();
        const id = ids[frame];
        if (id != config.blank_token_id and id != previous) {
            try options.checkToken(tokens.items.len);
            try tokens.append(allocator, .{ .id = id, .frame = @intCast(frame) });
        }
        previous = id;
    }
    return tokens.toOwnedSlice(allocator);
}

/// The index of each row's largest value. With a backend argmax (`argmaxOp`)
/// it runs on the device, inside the forward's plan, and only `rows`
/// indices are read back instead of every logit. Ties take the first index
/// either way. Caller frees.
pub fn rowArgmax(cb: *const ComputeBackend, allocator: std.mem.Allocator, logits: CT, rows: usize, cols: usize) ![]u32 {
    const ids = try allocator.alloc(u32, rows);
    errdefer allocator.free(ids);
    if (cb.vtable.argmaxOp != null) {
        const indices = try cb.primArgMax(logits, 1, false, &.{ @intCast(rows), @intCast(cols) });
        defer cb.free(indices);
        const values = try cb.toFloat32(indices, allocator);
        defer allocator.free(values);
        if (values.len != rows) return error.InvalidOutputShape;
        for (ids, values) |*id, value| {
            if (!(value >= 0 and value < @as(f32, @floatFromInt(cols)))) return error.InvalidOutputShape;
            id.* = @intFromFloat(value);
        }
        return ids;
    }
    const values = try cb.toFloat32(logits, allocator);
    defer allocator.free(values);
    if (values.len != rows * cols) return error.InvalidOutputShape;
    for (ids, 0..) |*id, row| id.* = @intCast(argmax(values[row * cols ..][0..cols]));
    return ids;
}

/// Index of the first largest value. A block none of whose values exceeds
/// the best so far is passed over in one vector comparison, which is most
/// of a vocabulary row; the result is the scalar loop's.
fn argmax(values: []const f32) usize {
    const lanes = 16;
    const Block = @Vector(lanes, f32);
    var best: usize = 0;
    var i: usize = 0;
    while (i + lanes <= values.len) : (i += lanes) {
        const block: Block = values[i..][0..lanes].*;
        if (!@reduce(.Or, block > @as(Block, @splat(values[best])))) continue;
        for (values[i..][0..lanes], i..) |value, j| {
            if (value > values[best]) best = j;
        }
    }
    for (values[i..], i..) |value, j| {
        if (value > values[best]) best = j;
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
    /// `bias_ih + bias_hh` per layer, `[layers, 4h]`.
    biases: []f32,

    fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config) !Predictor {
        const h: usize = config.decoder_hidden_size;
        const layers: usize = config.num_decoder_layers;
        const hidden = try allocator.alloc(f32, layers * h);
        errdefer allocator.free(hidden);
        const cell = try allocator.alloc(f32, layers * h);
        errdefer allocator.free(cell);
        const output = try allocator.alloc(f32, h);
        errdefer allocator.free(output);
        const biases = try allocator.alloc(f32, layers * 4 * h);
        errdefer allocator.free(biases);
        var w = Weights{ .cb = cb };
        for (0..layers) |layer| {
            const b_ih = try w.host(allocator, "decoder.lstm.bias_ih_l{d}", .{layer});
            defer allocator.free(b_ih);
            const b_hh = try w.host(allocator, "decoder.lstm.bias_hh_l{d}", .{layer});
            defer allocator.free(b_hh);
            if (b_ih.len != 4 * h or b_hh.len != 4 * h) return error.InvalidWeightShape;
            for (biases[layer * 4 * h ..][0 .. 4 * h], b_ih, b_hh) |*sum, x, y| sum.* = x + y;
        }
        @memset(hidden, 0);
        @memset(cell, 0);
        return .{ .cb = cb, .allocator = allocator, .config = config, .hidden = hidden, .cell = cell, .output = output, .biases = biases };
    }

    fn deinit(self: *Predictor) void {
        self.allocator.free(self.hidden);
        self.allocator.free(self.cell);
        self.allocator.free(self.output);
        self.allocator.free(self.biases);
    }

    /// Advance the LSTM by one token and refresh `output`.
    fn step(self: *Predictor, token: u32) !void {
        const cb = self.cb;
        const h: usize = self.config.decoder_hidden_size;
        var w = Weights{ .cb = cb };
        var x: CT = embed: {
            const table = try w.get("decoder.embedding.weight", .{});
            defer cb.free(table);
            break :embed try cb.embeddingLookup(table, &.{@as(i64, token)}, 1, h);
        };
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
            if (pre.len != 4 * h) return error.InvalidOutputShape;
            const b = self.biases[layer * 4 * h ..][0 .. 4 * h];
            // PyTorch gate order: input, forget, cell, output.
            const hidden = self.hidden[layer * h ..][0..h];
            const cell = self.cell[layer * h ..][0..h];
            for (0..h) |j| {
                const i_gate = sigmoid(pre[j] + b[j]);
                const f_gate = sigmoid(pre[h + j] + b[h + j]);
                const g_gate = std.math.tanh(pre[2 * h + j] + b[2 * h + j]);
                const o_gate = sigmoid(pre[3 * h + j] + b[3 * h + j]);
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

/// One speculative phrase, not a general beam. Save the predictor only at
/// the first change, then rerun from the original token if no phrase ends.
const DictionarySearch = struct {
    const max_span_frames = 18;
    const max_speculative_tokens = 32;
    const max_rejected_decoder_steps = 12;

    const Checkpoint = struct {
        frame: usize,
        symbols: u32,
        token_count: usize,
        plain: u32,
        duration: u32,
        step: usize,
    };

    state: parakeet_dictionary.State = .{},
    saved_state: parakeet_dictionary.State = .{},
    saved_predictor: ?[]f32 = null,
    pending: ?Checkpoint = null,
    rewind: bool = false,
    rejected_steps: usize = 0,

    fn deinit(self: *DictionarySearch, allocator: std.mem.Allocator) void {
        self.state.deinit(allocator);
        self.saved_state.deinit(allocator);
        if (self.saved_predictor) |memory| allocator.free(memory);
    }

    fn begin(self: *DictionarySearch, allocator: std.mem.Allocator, predictor: *const Predictor, saved: Checkpoint) !void {
        const n = predictor.hidden.len;
        if (self.saved_predictor == null) self.saved_predictor = try allocator.alloc(f32, 2 * n + predictor.output.len);
        const memory = self.saved_predictor.?;
        @memcpy(memory[0..n], predictor.hidden);
        @memcpy(memory[n..][0..n], predictor.cell);
        @memcpy(memory[2 * n ..], predictor.output);
        try self.saved_state.matches.resize(allocator, self.state.matches.items.len);
        @memcpy(self.saved_state.matches.items, self.state.matches.items);
        self.pending = saved;
    }

    fn rollback(self: *DictionarySearch, predictor: *Predictor, steps: usize) Checkpoint {
        const saved = self.pending.?;
        const n = predictor.hidden.len;
        const memory = self.saved_predictor.?;
        @memcpy(predictor.hidden, memory[0..n]);
        @memcpy(predictor.cell, memory[n..][0..n]);
        @memcpy(predictor.output, memory[2 * n ..]);
        std.mem.swap(parakeet_dictionary.State, &self.state, &self.saved_state);
        self.rejected_steps += steps - saved.step;
        self.pending = null;
        self.rewind = false;
        return saved;
    }
};

/// Greedy token-and-duration transducer decoding, one joint row per step with
/// the prediction network's state on the host. With a dictionary, confirm a
/// changed token against the rest of its phrase before committing it. Models
/// decode through `DeviceDecoder` where the backend runs its programs; this
/// step loop serves dictionary biasing and the backends that do not.
pub fn tdtGreedy(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoded: CT, t: usize, timing: ?*Timing, options: TranscribeOptions) ![]Token {
    const now = @import("antfly_platform").time.monotonicNs;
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
    var mark = now();
    try predictor.step(config.blank_token_id);
    var predictor_ns: u64 = now() -| mark;
    var joint_ns: u64 = 0;

    const joint = try allocator.alloc(f32, h);
    defer allocator.free(joint);
    var tokens: std.ArrayListUnmanaged(Token) = .empty;
    errdefer tokens.deinit(allocator);
    var frame: usize = 0;
    var symbols: u32 = 0;
    var steps: usize = 0;
    var dictionary: DictionarySearch = .{};
    defer dictionary.deinit(allocator);
    const blank = config.blank_token_id;
    const sequences = options.dictionary_sequences;
    while (frame < t or dictionary.pending != null) {
        if (options.control) |active| try active.check();
        var id: u32 = undefined;
        var duration: u32 = undefined;
        if (dictionary.rewind or frame >= t) {
            const saved = dictionary.rollback(&predictor, steps);
            tokens.shrinkRetainingCapacity(saved.token_count);
            frame = saved.frame;
            symbols = saved.symbols;
            id = saved.plain;
            duration = saved.duration;
            if (id != blank and dictionary.rejected_steps < DictionarySearch.max_rejected_decoder_steps) {
                _ = try dictionary.state.advance(allocator, sequences, id, 0, true);
            }
        } else {
            steps += 1;
            mark = now();
            const enc_row = projected[frame * h ..][0..h];
            for (joint, enc_row, predictor.output) |*out, e, p| out.* = @max(e + p, 0);
            const joint_ct = try cb.fromFloat32Shape(joint, &shapeI32(.{ 1, h }));
            defer cb.free(joint_ct);
            const logits_ct = try cb.linear(joint_ct, head_w, head_b, 1, h, outputs);
            defer cb.free(logits_ct);
            const logits = try cb.toFloat32(logits_ct, allocator);
            defer allocator.free(logits);
            if (logits.len != outputs) return error.InvalidOutputShape;
            const plain: u32 = @intCast(argmax(logits[0..v]));
            id = plain;
            duration = config.durations[argmax(logits[v..outputs])];
            if (sequences.len != 0 and dictionary.rejected_steps < DictionarySearch.max_rejected_decoder_steps) {
                var complete = false;
                id = dictionary.state.choose(sequences, logits[0..v], plain, blank);
                if (id != blank) {
                    const tentative = plain != id and dictionary.pending == null;
                    if (tentative) try dictionary.begin(allocator, &predictor, .{
                        .frame = frame,
                        .symbols = symbols,
                        .token_count = tokens.items.len,
                        .plain = plain,
                        .duration = duration,
                        .step = steps,
                    });
                    complete = try dictionary.state.advance(allocator, sequences, id, logits[plain] - logits[id], dictionary.pending == null);
                }
                if (dictionary.pending) |saved| {
                    if (complete) {
                        dictionary.pending = null;
                        dictionary.state.matches.clearRetainingCapacity();
                    } else if (dictionary.state.matches.items.len == 0 or
                        frame - saved.frame >= DictionarySearch.max_span_frames or
                        tokens.items.len - saved.token_count >= DictionarySearch.max_speculative_tokens)
                    {
                        dictionary.rewind = true;
                        joint_ns += now() -| mark;
                        continue;
                    }
                }
            }
            joint_ns += now() -| mark;
        }
        if (id != blank) {
            // Speculative tokens skip the cap because a rollback discards them.
            // A confirming token clears `pending` first, so the cap still
            // counts the whole committed phrase.
            if (dictionary.pending == null) try options.checkToken(tokens.items.len);
            try tokens.append(allocator, .{ .id = id, .frame = @intCast(frame), .duration = duration });
            mark = now();
            try predictor.step(id);
            predictor_ns += now() -| mark;
            symbols += 1;
        } else if (duration == 0) duration = 1;
        if (duration == 0 and symbols >= config.max_symbols_per_step) duration = 1;
        if (duration > 0) symbols = 0;
        frame += duration;
    }
    if (timing) |out| {
        out.decode_steps = steps;
        out.joint_ns = joint_ns;
        out.predictor_ns = predictor_ns;
    }
    return tokens.toOwnedSlice(allocator);
}

/// Frames whose joint network one `DeviceDecoder` iteration evaluates. A
/// blank leaves the prediction network unchanged, so every frame a run of
/// blanks can reach shares its output. `ANTFLY_PARAKEET_TDT_WINDOW` sets it
/// (default 1: in speech nearly every step emits a label, and an iteration
/// without one skips the LSTM layers; a batch of eight windows' 180 s took
/// 55 ms at 1 against 63 at 2).
fn tdtWindow() usize {
    const value = @import("antfly_platform").env.getenv("ANTFLY_PARAKEET_TDT_WINDOW") orelse return 1;
    return std.fmt.parseInt(usize, value, 10) catch 1;
}

const transducer_step = @import("antfly_tile").transducer_step;

/// Decoder steps a window's dictionary edits may discard before its
/// biasing stops.
pub const max_rejected_dictionary_steps = transducer_step.Dictionary.max_rejected_steps;

/// Windows one `DeviceDecoder` batch holds at most.
pub const max_tdt_batch = transducer_step.max_batch;

/// A weight as an F32 tensor of `cb` that its programs read in place, or
/// with `half` an F16 one.
fn deviceCopy(cb: *const ComputeBackend, allocator: std.mem.Allocator, w: *Weights, comptime fmt: []const u8, args: anytype, dims: []const usize, half: bool) !CT {
    const values = try w.host(allocator, fmt, args);
    defer allocator.free(values);
    var count: usize = 1;
    for (dims) |dim| count *= dim;
    if (values.len != count) return error.InvalidWeightShape;
    return deviceValues(cb, allocator, values, dims, half);
}

/// Host values as an F32 device tensor, or with `half` rounded to F16.
fn deviceValues(cb: *const ComputeBackend, allocator: std.mem.Allocator, values: []const f32, dims: []const usize, half: bool) !CT {
    var shape: [2]i32 = undefined;
    var wide: [2]i64 = undefined;
    for (dims, 0..) |dim, i| {
        shape[i] = @intCast(dim);
        wide[i] = @intCast(dim);
    }
    if (!half) return cb.fromFloat32Shape(values, shape[0..dims.len]);
    const halves = try allocator.alloc(f16, values.len);
    defer allocator.free(halves);
    for (halves, values) |*out, value| out.* = @floatCast(value);
    return (try cb.fromConstantBytes(std.mem.sliceAsBytes(halves), .f16, wide[0..dims.len])) orelse error.UnsupportedOperation;
}

/// Greedy TDT decoding as device iterations under a plan, with no host
/// decision per token (`lib/tile` `transducer_step`), for up to `capacity`
/// windows at once. The prediction network's state, the decode state, the
/// label log and the projected encoder rows live in device tensors this
/// decoder keeps, one row (or block of rows) per window; one planned forward
/// runs `k` loop iterations for every window of the batch (each LSTM layer,
/// the joint input over `window` rows, the joint head and the greedy walk)
/// and the host reads the decode state once per forward. The weights are
/// read once per iteration for the whole batch, so windows decoded together
/// cost little more than one. Iterations past a window's end change nothing,
/// so a forward may run more than a window needs. A window with a
/// dictionary (`Window.dictionary`) walks with the dictionary rules
/// (`transducer_step.biasedAdvance`): its edits and rewinds happen on the
/// device too, and biased and unbiased windows share a batch.
///
/// A decoder serves one caller at a time. Its tensors belong to `cb`; the
/// forwards run through `plan` (one recording per iteration count and batch
/// width, relaunched where the backend can), or eagerly with
/// `ANTFLY_INFERENCE_PLAN=0` or `Options.planned = false`.
pub const DeviceDecoder = struct {
    pub const Window = struct {
        /// Encoder hidden states `[frames, hidden]`.
        hidden: []const f32,
        frames: usize,
        max_tokens: ?usize = null,
        /// Dictionary phrases (`parakeet_dictionary.compile`), `[length,
        /// token ids...]` each; empty for none.
        dictionary: []const i32 = &.{},
    };

    pub const Result = struct {
        tokens: anyerror![]Token = error.Unexpected,
        steps: usize = 0,
        /// Decoder steps dictionary edits discarded.
        rejected_steps: usize = 0,
    };

    pub const Options = struct {
        /// Forwards run through a plan; default `plan.requested()`. Off runs
        /// the same programs eagerly (the dev CLI's `--decoder-eager`).
        planned: ?bool = null,
        /// Keep each label's first-layer input products (`input_table`);
        /// default on unless `ANTFLY_PARAKEET_TDT_INPUT_TABLE=0`.
        input_table: ?bool = null,
    };

    cb: ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    window: usize,
    /// Windows a batch holds at most (`ANTFLY_PARAKEET_TDT_BATCH`, default
    /// `transducer_step.max_batch`).
    capacity: usize,
    table: CT,
    blank_row: []f32,
    /// `table` holds each label's first-layer input projection
    /// (`weight_ih_l0 * embedding`, `[labels, 4h]`) instead of its
    /// embedding, so a step reads one row instead of a 4h x h product.
    /// `ANTFLY_PARAKEET_TDT_INPUT_TABLE=0` keeps the embedding.
    input_table: bool = false,
    zeros: []f32,
    /// With `ANTFLY_PARAKEET_TDT_F16=1` the decoder weights (LSTM, output
    /// projection, joint head) and the label table are F16 copies, read by
    /// the F16 programs with F32 sums and activations: half the weight
    /// traffic of each loop iteration. Off by default: on one 60 min
    /// recording of the eighteen qualified, one window lost eleven words
    /// that the F32 weights (and the reference text) keep (see
    /// plan-execution.md, "Parakeet's TDT decode in F16").
    half: bool = false,
    /// Device copies of each layer's input and state weights, `[4h, in]`
    /// and `[4h, h]`, read in place by `lstmStepMasked`. With `input_table`
    /// the first layer's input weight is a placeholder (never read).
    input_weights: []CT,
    state_weights: []CT,
    biases: []CT,
    projector_w: CT,
    projector_b: CT,
    head_w: CT,
    head_b: CT,
    encoder_w: CT,
    encoder_b: CT,
    /// `[capacity, State.len]`.
    state: CT,
    /// `[capacity * log_capacity, log_stride]`.
    log: CT = undefined,
    /// `[capacity, input width]`.
    input: CT,
    /// Each layer's hidden states `[capacity, h]` in two buffers: an
    /// iteration reads one and writes the other (`hidden[2 * layer + parity]`).
    hidden: []CT,
    cell: []CT,
    /// `[capacity * max_frames, h]`.
    projected: ?CT = null,
    max_frames: usize = 0,
    log_capacity: usize = 0,
    plan: ?*@import("../plan/root.zig").PlanCompute = null,
    planned: bool = true,
    /// Dictionary biasing (`transducer_step.Dictionary`), made for the first
    /// biased batch: each window's phrase table `[capacity, phrase_capacity
    /// * stride]` and block `[capacity, blockLen(phrase_capacity)]`, and each
    /// layer's checkpoint rows `[capacity, 2h]`.
    phrases: ?CT = null,
    blocks: ?CT = null,
    checkpoints: []CT = &.{},
    phrase_capacity: usize = 0,
    /// Iterations per encoder frame the windows decoded so far took (their
    /// steps over their frames, an exponential average): how many
    /// iterations a batch is issued before its state is first read.
    iterations_per_frame: f64 = 0.55,

    /// Whether `cb` runs the decode programs.
    pub fn supported(cb: *const ComputeBackend) bool {
        const vt = cb.vtable;
        return vt.transducerJointInput != null and vt.transducerGreedyAdvance != null and vt.lstmStepMasked != null and
            vt.transducerBiasedAdvance != null and vt.transducerCheckpointRows != null;
    }

    /// Labels whose first-layer input products one load-time product makes.
    const table_block = 1024;

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, options: Options) !DeviceDecoder {
        if (!supported(cb)) return error.UnsupportedOperation;
        if (config.duration_count > transducer_step.max_durations) return error.InvalidWeightShape;
        const env = @import("antfly_platform").env;
        const h: usize = config.decoder_hidden_size;
        const layers: usize = config.num_decoder_layers;
        const capacity = std.math.clamp(env.getenvUsize("ANTFLY_PARAKEET_TDT_BATCH") orelse transducer_step.max_batch, 1, transducer_step.max_batch);
        var w = Weights{ .cb = cb };
        // Load-time temporaries (the label table on the host, F32 and F16
        // copies of each weight) come from pages returned at once: from the
        // general allocator, freed large blocks stayed in the process
        // footprint (about 160 MB, measured).
        const scratch = std.heap.page_allocator;
        var table_host = try w.host(scratch, "decoder.embedding.weight", .{});
        defer scratch.free(table_host);
        if (table_host.len < (@as(usize, config.blank_token_id) + 1) * h) return error.InvalidWeightShape;
        const labels = table_host.len / h;
        const input_table = layers != 0 and (options.input_table orelse env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_INPUT_TABLE", true));
        const window = @max(tdtWindow(), 1);
        const half = env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_F16", false) and cb.vtable.transducerJointHead != null and
            transducer_step.halfShapes(h, h, capacity * window);
        if (input_table) {
            // Each label's first-layer input products, `[labels, 4h]`, a
            // block of labels per product so the backend's temporaries stay
            // small.
            const weight = try w.get("decoder.lstm.weight_ih_l0", .{});
            defer cb.free(weight);
            const values = try scratch.alloc(f32, labels * 4 * h);
            errdefer scratch.free(values);
            var start: usize = 0;
            while (start < labels) : (start += table_block) {
                const count: usize = @min(table_block, labels - start);
                const embeddings = try cb.fromFloat32Shape(table_host[start * h ..][0 .. count * h], &shapeI32(.{ count, h }));
                defer cb.free(embeddings);
                const projected = try cb.linearNoBias(embeddings, weight, count, h, 4 * h);
                defer cb.free(projected);
                const block = try cb.toFloat32(projected, scratch);
                defer scratch.free(block);
                if (block.len != count * 4 * h) return error.InvalidWeightShape;
                @memcpy(values[start * 4 * h ..][0 .. count * 4 * h], block);
            }
            scratch.free(table_host);
            table_host = values;
        }
        const width = table_host.len / labels;
        const zeros = try allocator.alloc(f32, capacity * @max(width, transducer_step.State.len));
        errdefer allocator.free(zeros);
        @memset(zeros, 0);
        const blank_row = try allocator.dupe(f32, table_host[@as(usize, config.blank_token_id) * width ..][0..width]);
        errdefer allocator.free(blank_row);
        var self: DeviceDecoder = .{
            .cb = cb.*,
            .allocator = allocator,
            .config = config,
            .window = window,
            .capacity = capacity,
            .table = try deviceValues(cb, scratch, table_host, &.{ labels, width }, half),
            .blank_row = blank_row,
            .input_table = input_table,
            .half = half,
            .zeros = zeros,
            .input_weights = try allocator.alloc(CT, layers),
            .state_weights = try allocator.alloc(CT, layers),
            .biases = try allocator.alloc(CT, layers),
            .projector_w = try deviceCopy(cb, scratch, &w, "decoder.decoder_projector.weight", .{}, &.{ h, h }, half),
            .projector_b = try deviceCopy(cb, scratch, &w, "decoder.decoder_projector.bias", .{}, &.{h}, false),
            .head_w = if (half) try deviceCopy(cb, scratch, &w, "joint.head.weight", .{}, &.{ config.jointOutputs(), h }, true) else try w.get("joint.head.weight", .{}),
            .head_b = if (half) try deviceCopy(cb, scratch, &w, "joint.head.bias", .{}, &.{config.jointOutputs()}, false) else try w.get("joint.head.bias", .{}),
            .encoder_w = try w.get("encoder_projector.weight", .{}),
            .encoder_b = try w.get("encoder_projector.bias", .{}),
            .state = try cb.fromFloat32Shape(zeros[0 .. capacity * transducer_step.State.len], &shapeI32(.{ capacity, transducer_step.State.len })),
            .input = try cb.fromFloat32Shape(zeros[0 .. capacity * width], &shapeI32(.{ capacity, width })),
            .hidden = try allocator.alloc(CT, 2 * layers),
            .cell = try allocator.alloc(CT, layers),
            .planned = options.planned orelse @import("../plan/root.zig").requested(),
        };
        for (0..layers) |layer| {
            self.input_weights[layer] = if (layer == 0 and input_table)
                try cb.fromFloat32Shape(zeros[0..1], &shapeI32(.{1}))
            else
                try deviceCopy(cb, scratch, &w, "decoder.lstm.weight_ih_l{d}", .{layer}, &.{ 4 * h, h }, half);
            self.state_weights[layer] = try deviceCopy(cb, scratch, &w, "decoder.lstm.weight_hh_l{d}", .{layer}, &.{ 4 * h, h }, half);
            const b_ih = try w.host(scratch, "decoder.lstm.bias_ih_l{d}", .{layer});
            defer scratch.free(b_ih);
            const b_hh = try w.host(scratch, "decoder.lstm.bias_hh_l{d}", .{layer});
            defer scratch.free(b_hh);
            if (b_ih.len != 4 * h or b_hh.len != 4 * h) return error.InvalidWeightShape;
            for (b_ih, b_hh) |*x, y| x.* += y;
            self.biases[layer] = try cb.fromFloat32Shape(b_ih, &shapeI32(.{4 * h}));
            for (self.hidden[2 * layer ..][0..2]) |*buffer| buffer.* = try cb.fromFloat32Shape(zeros[0 .. capacity * h], &shapeI32(.{ capacity, h }));
            self.cell[layer] = try cb.fromFloat32Shape(zeros[0 .. capacity * h], &shapeI32(.{ capacity, h }));
        }
        try self.reserve(384);
        // The joint head's few rows reduce across a SIMD group (Metal). Its
        // tokens are checked against the step loop's (`native_parakeet`
        // tests). `ANTFLY_PARAKEET_TDT_PARALLEL_ROWS=0` keeps the ordered
        // kernels.
        if (env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_PARALLEL_ROWS", true)) cb.decoderRuntimeSetParallelRowKernels(true);
        try self.ensurePlan();
        return self;
    }

    pub fn deinit(self: *DeviceDecoder) void {
        const cb = &self.cb;
        if (self.plan) |plan| plan.destroy();
        for (self.input_weights) |x| cb.free(x);
        for (self.state_weights) |x| cb.free(x);
        for (self.biases) |x| cb.free(x);
        for (self.hidden) |x| cb.free(x);
        for (self.cell) |x| cb.free(x);
        inline for (.{ "input_weights", "state_weights", "biases", "hidden", "cell" }) |field| self.allocator.free(@field(self, field));
        inline for (.{ "table", "projector_w", "projector_b", "head_w", "head_b", "encoder_w", "encoder_b", "state", "input" }) |field| cb.free(@field(self, field));
        if (self.projected) |tensor| cb.free(tensor);
        if (self.max_frames != 0) cb.free(self.log);
        if (self.phrases) |tensor| cb.free(tensor);
        if (self.blocks) |tensor| cb.free(tensor);
        for (self.checkpoints) |x| cb.free(x);
        if (self.checkpoints.len != 0) self.allocator.free(self.checkpoints);
        self.allocator.free(self.blank_row);
        self.allocator.free(self.zeros);
    }

    /// Room for windows of `frames` encoder frames and `labels` labels each.
    fn reserve(self: *DeviceDecoder, frames: usize) !void {
        if (frames <= self.max_frames) return;
        try self.resize(std.mem.alignForward(usize, @max(frames, 1), 128), 0);
    }

    fn resize(self: *DeviceDecoder, frames: usize, labels: usize) !void {
        const h: usize = self.config.decoder_hidden_size;
        const capacity = @max(frames, self.max_frames);
        // A label per frame and then some: a window that emits more grows
        // the log and runs again.
        const log_capacity = @max(@max(2 * capacity, self.log_capacity), std.mem.alignForward(usize, labels + labels / 2, 128));
        const rows = self.capacity * @max(capacity * h, log_capacity * transducer_step.log_stride);
        const values = try std.heap.page_allocator.alloc(f32, rows);
        defer std.heap.page_allocator.free(values);
        @memset(values, 0);
        const projected = try self.cb.fromFloat32Shape(values[0 .. self.capacity * capacity * h], &shapeI32(.{ self.capacity * capacity, h }));
        errdefer self.cb.free(projected);
        const log = try self.cb.fromFloat32Shape(values[0 .. self.capacity * log_capacity * transducer_step.log_stride], &shapeI32(.{ self.capacity * log_capacity, transducer_step.log_stride }));
        if (self.projected) |old| self.cb.free(old);
        if (self.max_frames != 0) self.cb.free(self.log);
        self.projected = projected;
        self.log = log;
        self.max_frames = capacity;
        self.log_capacity = log_capacity;
        // Recorded forwards name the old tensors.
        if (self.plan) |plan| plan.destroy();
        self.plan = null;
    }

    /// Run the forwards through a plan, or eagerly (the dev CLI's eager arm).
    pub fn setPlanned(self: *DeviceDecoder, planned: bool) !void {
        self.planned = planned;
        if (!planned) {
            if (self.plan) |plan| plan.destroy();
            self.plan = null;
        }
        try self.ensurePlan();
    }

    /// Room for windows of `phrases` dictionary phrases each.
    fn reserveDictionary(self: *DeviceDecoder, phrases: usize) !void {
        const D = transducer_step.Dictionary;
        if (phrases <= self.phrase_capacity) return;
        if (phrases > D.max_phrases) return error.InvalidInputShape;
        const capacity: usize = @min(std.mem.alignForward(usize, phrases, 16), D.max_phrases);
        const h: usize = self.config.decoder_hidden_size;
        const block = D.blockLen(capacity);
        const values = try std.heap.page_allocator.alloc(f32, self.capacity * @max(block, 2 * h));
        defer std.heap.page_allocator.free(values);
        @memset(values, 0);
        const table = try self.cb.fromFloat32Shape(values[0 .. self.capacity * capacity * D.stride], &shapeI32(.{ self.capacity, capacity * D.stride }));
        errdefer self.cb.free(table);
        const blocks = try self.cb.fromFloat32Shape(values[0 .. self.capacity * block], &shapeI32(.{ self.capacity, block }));
        errdefer self.cb.free(blocks);
        if (self.checkpoints.len == 0) {
            const checkpoints = try self.allocator.alloc(CT, self.cell.len);
            var made: usize = 0;
            errdefer {
                for (checkpoints[0..made]) |x| self.cb.free(x);
                self.allocator.free(checkpoints);
            }
            for (checkpoints) |*x| {
                x.* = try self.cb.fromFloat32Shape(values[0 .. self.capacity * 2 * h], &shapeI32(.{ self.capacity, 2 * h }));
                made += 1;
            }
            self.checkpoints = checkpoints;
        }
        if (self.phrases) |old| self.cb.free(old);
        if (self.blocks) |old| self.cb.free(old);
        self.phrases = table;
        self.blocks = blocks;
        self.phrase_capacity = capacity;
        // Recorded forwards name the old tensors.
        if (self.plan) |plan| plan.destroy();
        self.plan = null;
    }

    fn ensurePlan(self: *DeviceDecoder) !void {
        if (self.plan != null or !self.planned) return;
        const plan_mod = @import("../plan/root.zig");
        var options = plan_mod.optionsFor(&self.cb);
        options.adopt_foreign = true;
        self.plan = try plan_mod.PlanCompute.create(self.allocator, self.cb, options);
    }

    /// Reset the state of `batch` windows' rows from host hidden states;
    /// rows past `windows` decode nothing.
    fn prepare(self: *DeviceDecoder, cb: *const ComputeBackend, windows: []const Window, batch: usize, biased: bool) !void {
        const h: usize = self.config.decoder_hidden_size;
        if (biased) try self.prepareDictionary(cb, windows, batch);
        for (windows, 0..) |window, b| {
            if (window.frames == 0) continue;
            const encoded = try cb.fromFloat32Shape(window.hidden, &shapeI32(.{ window.frames, self.config.hidden_size }));
            defer cb.free(encoded);
            const projected = try cb.linear(encoded, self.encoder_w, self.encoder_b, window.frames, self.config.hidden_size, h);
            defer cb.free(projected);
            try cb.cacheWrite(self.projected.?, projected, b * self.max_frames, window.frames, h);
        }
        const zeros = try cb.fromFloat32Shape(self.zeros[0 .. batch * h], &shapeI32(.{ batch, h }));
        defer cb.free(zeros);
        for (self.hidden) |hidden_state| try cb.cacheWrite(hidden_state, zeros, 0, batch, h);
        for (self.cell) |cell_state| try cb.cacheWrite(cell_state, zeros, 0, batch, h);
        const width = self.blank_row.len;
        const blanks = try self.allocator.alloc(f32, batch * width);
        defer self.allocator.free(blanks);
        for (0..batch) |b| @memcpy(blanks[b * width ..][0..width], self.blank_row);
        const blank = try cb.fromFloat32Shape(blanks, &shapeI32(.{ batch, width }));
        defer cb.free(blank);
        try cb.cacheWrite(self.input, blank, 0, batch, width);
        var initial: [transducer_step.max_batch * transducer_step.State.len]f32 = @splat(0);
        for (windows, 0..) |window, b| {
            initial[b * transducer_step.State.len + transducer_step.State.frames] = @floatFromInt(window.frames);
            // The first iteration steps the prediction network on the blank.
            initial[b * transducer_step.State.len + transducer_step.State.emitted] = 1;
        }
        const state = try cb.fromFloat32Shape(initial[0 .. batch * transducer_step.State.len], &shapeI32(.{ batch, transducer_step.State.len }));
        defer cb.free(state);
        try cb.cacheWrite(self.state, state, 0, batch, transducer_step.State.len);
    }

    /// Each window's phrase table and an empty block with its phrase count.
    fn prepareDictionary(self: *DeviceDecoder, cb: *const ComputeBackend, windows: []const Window, batch: usize) !void {
        const D = transducer_step.Dictionary;
        const stride = self.phrase_capacity * D.stride;
        const block = D.blockLen(self.phrase_capacity);
        const tables = try self.allocator.alloc(f32, batch * stride);
        defer self.allocator.free(tables);
        @memset(tables, 0);
        const blocks = try self.allocator.alloc(f32, batch * block);
        defer self.allocator.free(blocks);
        @memset(blocks, 0);
        for (windows, 0..) |window, b| {
            const count = try dictionaryPhrases(window.dictionary, tables[b * stride ..][0..stride], self.config.blank_token_id);
            blocks[b * block + D.phrases] = @floatFromInt(count);
        }
        const table_ct = try cb.fromFloat32Shape(tables, &shapeI32(.{ batch, stride }));
        defer cb.free(table_ct);
        try cb.cacheWrite(self.phrases.?, table_ct, 0, batch, stride);
        const block_ct = try cb.fromFloat32Shape(blocks, &shapeI32(.{ batch, block }));
        defer cb.free(block_ct);
        try cb.cacheWrite(self.blocks.?, block_ct, 0, batch, block);
    }

    /// `k` loop iterations of `batch` windows; `k` is even, so the hidden
    /// states end in the buffers they started in. A biased batch walks with
    /// the dictionary rules and copies the LSTM rows around its edits.
    fn iterate(self: *DeviceDecoder, cb: *const ComputeBackend, k: usize, batch: usize, biased: bool) !void {
        const h: usize = self.config.decoder_hidden_size;
        const outputs: usize = self.config.jointOutputs();
        const layers = self.cell.len;
        if (k % 2 != 0) return error.InvalidInputShape;
        for (0..k) |iteration| {
            const parity = iteration % 2;
            for (self.cell, 0..) |cell_state, layer| {
                const projected_input = layer == 0 and self.input_table;
                const input = if (layer == 0) self.input else self.hidden[2 * (layer - 1) + 1 - parity];
                if (!try cb.lstmStepMasked(&.{
                    .input = input,
                    .input_weight = if (projected_input) self.state_weights[layer] else self.input_weights[layer],
                    .state_weight = self.state_weights[layer],
                    .bias = self.biases[layer],
                    .cell = cell_state,
                    .hidden_in = self.hidden[2 * layer + parity],
                    .hidden_out = self.hidden[2 * layer + 1 - parity],
                    .state = self.state,
                    .width = h,
                    .input_width = h,
                    .projected_input = projected_input,
                    .batch = batch,
                })) return error.UnsupportedOperation;
            }
            const last = if (layers == 0) self.input else self.hidden[2 * (layers - 1) + 1 - parity];
            const joint = (try cb.transducerJointInput(&.{
                .projected = self.projected.?,
                .hidden = last,
                .projector_weight = self.projector_w,
                .projector_bias = self.projector_b,
                .state = self.state,
                .window = self.window,
                .width = h,
                .batch = batch,
                .frame_stride = self.max_frames,
            })) orelse return error.UnsupportedOperation;
            defer cb.free(joint);
            const logits = if (self.half)
                (try cb.transducerJointHead(&.{ .joint = joint, .weight = self.head_w, .bias = self.head_b, .rows = batch * self.window, .width = h, .outputs = outputs })) orelse return error.UnsupportedOperation
            else
                try cb.linear(joint, self.head_w, self.head_b, batch * self.window, h, outputs);
            defer cb.free(logits);
            if (biased) {
                if (!try cb.transducerBiasedAdvance(&.{
                    .logits = logits,
                    .table = self.table,
                    .state = self.state,
                    .log = self.log,
                    .input = self.input,
                    .phrases = self.phrases.?,
                    .block = self.blocks.?,
                    .window = self.window,
                    .vocab = self.config.vocab_size,
                    .outputs = outputs,
                    .blank = self.config.blank_token_id,
                    .max_symbols = self.config.max_symbols_per_step,
                    .width = self.blank_row.len,
                    .log_capacity = self.log_capacity,
                    .duration_count = self.config.duration_count,
                    .durations = self.config.durations,
                    .phrase_capacity = self.phrase_capacity,
                    .batch = batch,
                })) return error.UnsupportedOperation;
                // The rows this iteration's LSTM steps wrote are the current
                // ones; the next iteration reads them.
                for (self.cell, self.checkpoints, 0..) |cell_state, saved, layer| {
                    if (!try cb.transducerCheckpointRows(&.{
                        .hidden = self.hidden[2 * layer + 1 - parity],
                        .cell = cell_state,
                        .saved = saved,
                        .state = self.state,
                        .width = h,
                        .batch = batch,
                    })) return error.UnsupportedOperation;
                }
                continue;
            }
            if (!try cb.transducerGreedyAdvance(&.{
                .logits = logits,
                .table = self.table,
                .state = self.state,
                .log = self.log,
                .input = self.input,
                .window = self.window,
                .vocab = self.config.vocab_size,
                .outputs = outputs,
                .blank = self.config.blank_token_id,
                .max_symbols = self.config.max_symbols_per_step,
                .width = self.blank_row.len,
                .log_capacity = self.log_capacity,
                .duration_count = self.config.duration_count,
                .durations = self.config.durations,
                .batch = batch,
            })) return error.UnsupportedOperation;
        }
    }

    /// Run `body` as one planned forward under `tag` and `dims`, or directly.
    fn run(self: *DeviceDecoder, comptime tag: []const u8, dims: []const usize, context: anytype, comptime body: fn (@TypeOf(context), *const ComputeBackend) anyerror!void) !void {
        const plan = self.plan orelse return body(context, &self.cb);
        const plan_mod = @import("../plan/root.zig");
        var forward = plan.backend();
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            plan.beginDynamic(plan_mod.key(tag, dims), &.{});
            const failure: anyerror = blk: {
                body(context, &forward) catch |err| break :blk err;
                plan.end() catch |err| break :blk err;
                return;
            };
            plan.abandon();
            // A declined frame runs no node, so its rerun starts from the
            // state the last forward left.
            if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt == 0) continue;
            return failure;
        }
    }

    /// Greedy TDT over one window of host hidden states `[t, hidden]`.
    pub fn decode(self: *DeviceDecoder, allocator: std.mem.Allocator, hidden: []const f32, t: usize, timing: ?*Timing, options: TranscribeOptions) ![]Token {
        var result: [1]Result = .{.{}};
        try self.decodeBatch(allocator, &.{.{ .hidden = hidden, .frames = t, .max_tokens = options.max_tokens, .dictionary = options.dictionary_sequences }}, &result, options.control);
        const tokens = try result[0].tokens;
        if (timing) |out| out.decode_steps = result[0].steps;
        return tokens;
    }

    /// Greedy TDT over up to `capacity` windows at once; `results[i]` gets
    /// window `i`'s tokens (allocated with `allocator`) or its error.
    pub fn decodeBatch(self: *DeviceDecoder, allocator: std.mem.Allocator, windows: []const Window, results: []Result, control: ?ExecutionControl) !void {
        const S = transducer_step.State;
        if (windows.len == 0) return;
        if (windows.len > self.capacity or results.len != windows.len) return error.InvalidInputShape;
        var frames_max: usize = 0;
        var phrases_max: usize = 0;
        for (windows) |window| {
            if (window.hidden.len != window.frames * self.config.hidden_size) return error.InvalidInputShape;
            frames_max = @max(frames_max, window.frames);
            phrases_max = @max(phrases_max, try dictionaryPhrases(window.dictionary, null, self.config.blank_token_id));
        }
        const biased = phrases_max != 0;
        try self.reserve(frames_max);
        if (biased) try self.reserveDictionary(phrases_max);
        try self.ensurePlan();
        // Batch widths are powers of two, so few forwards are recorded.
        const batch = @min(std.math.ceilPowerOfTwo(usize, windows.len) catch self.capacity, self.capacity);
        const Prepare = struct {
            decoder: *DeviceDecoder,
            windows: []const Window,
            batch: usize,
            biased: bool,
            fn body(c: @This(), cb: *const ComputeBackend) anyerror!void {
                return c.decoder.prepare(cb, c.windows, c.batch, c.biased);
            }
        };
        const Iterate = struct {
            decoder: *DeviceDecoder,
            k: usize,
            batch: usize,
            biased: bool,
            fn body(c: @This(), cb: *const ComputeBackend) anyerror!void {
                return c.decoder.iterate(cb, c.k, c.batch, c.biased);
            }
        };
        var dims: [transducer_step.max_batch + 2]usize = undefined;
        dims[0] = batch;
        // The phrase capacity a biased batch's tables have, else 0.
        dims[1] = if (biased) self.phrase_capacity else 0;
        for (windows, 2..) |window, i| dims[i] = window.frames;
        try self.run("parakeet-tdt-prepare", dims[0 .. windows.len + 2], Prepare{ .decoder = self, .windows = windows, .batch = batch, .biased = biased }, Prepare.body);
        var state: [transducer_step.max_batch * S.len]f32 = @splat(0);
        var iterations: usize = 0;
        var forwards: usize = 0;
        const trace = @import("antfly_platform").env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_TRACE", false);
        const started = @import("antfly_platform").time.monotonicNs();
        defer if (trace) std.debug.print("parakeet tdt batch: windows={d} width={d} forwards={d} iterations={d} ms={d:.2}\n", .{ windows.len, batch, forwards, iterations, @as(f64, @floatFromInt(@import("antfly_platform").time.monotonicNs() -| started)) / 1e6 });
        // Iterations to issue before the state is read: the windows' frames
        // left at the iterations per frame seen so far, a little over. They
        // go out as forwards of 128, 64, ... 4 iterations back to back, with
        // no readback between them.
        var target: usize = 0;
        for (windows) |window| target = @max(target, @as(usize, @intFromFloat(@ceil(@as(f64, @floatFromInt(window.frames)) * self.iterations_per_frame * 1.03))));
        while (true) {
            if (control) |active| try active.check();
            var left = std.mem.alignForward(usize, @max(target -| iterations, 4), 4);
            while (left != 0) {
                const k: usize = if (left >= 128) 128 else std.math.floorPowerOfTwo(usize, left);
                if (biased) {
                    try self.run("parakeet-tdt-biased-iterations", &.{ k, self.window, batch, self.phrase_capacity }, Iterate{ .decoder = self, .k = k, .batch = batch, .biased = true }, Iterate.body);
                } else try self.run("parakeet-tdt-iterations", &.{ k, self.window, batch }, Iterate{ .decoder = self, .k = k, .batch = batch, .biased = false }, Iterate.body);
                iterations += k;
                forwards += 1;
                left -= k;
            }
            const values = try self.cb.toFloat32(self.state, self.allocator);
            defer self.allocator.free(values);
            if (values.len < batch * S.len) return error.InvalidOutputShape;
            @memcpy(state[0 .. batch * S.len], values[0 .. batch * S.len]);
            // Unfinished windows: their frames left at their own rate so far.
            // A window past its end with an edit pending rewinds next.
            var more: usize = 0;
            for (windows, 0..) |window, b| {
                const frame: usize = @intFromFloat(state[b * S.len + S.frame]);
                if (state[b * S.len + S.pending] != 0) more = @max(more, 1);
                if (frame >= window.frames) continue;
                const rate = @max(self.iterations_per_frame, @as(f64, @floatFromInt(iterations)) / @as(f64, @floatFromInt(@max(frame, 1))));
                more = @max(more, @as(usize, @intFromFloat(@ceil(@as(f64, @floatFromInt(window.frames - frame)) * rate))));
            }
            if (more == 0) break;
            target = iterations + more;
        }
        var steps_total: usize = 0;
        var frames_total: usize = 0;
        for (windows, 0..) |window, b| {
            steps_total += @intFromFloat(state[b * S.len + S.steps]);
            frames_total += window.frames;
        }
        // With a window of one frame an iteration decides one step, so steps
        // per frame are the iterations per frame a window needs.
        if (frames_total != 0 and self.window == 1) {
            const seen = @as(f64, @floatFromInt(steps_total)) / @as(f64, @floatFromInt(frames_total));
            self.iterations_per_frame = 0.75 * self.iterations_per_frame + 0.25 * seen;
        }
        var most: usize = 0;
        for (windows, 0..) |_, b| most = @max(most, @as(usize, @intFromFloat(state[b * S.len + S.count])));
        if (most > self.log_capacity) {
            // More labels than the log holds: grow it and decode again.
            try self.resize(self.max_frames, most);
            return self.decodeBatch(allocator, windows, results, control);
        }
        const log = try self.cb.toFloat32(self.log, self.allocator);
        defer self.allocator.free(log);
        var rejected: [transducer_step.max_batch]usize = @splat(0);
        if (biased) {
            const D = transducer_step.Dictionary;
            const blocks = try self.cb.toFloat32(self.blocks.?, self.allocator);
            defer self.allocator.free(blocks);
            for (rejected[0..windows.len], 0..) |*value, b| value.* = @intFromFloat(blocks[b * D.blockLen(self.phrase_capacity) + D.rejected]);
        }
        for (windows, results, 0..) |window, *result, b| {
            const count: usize = @intFromFloat(state[b * S.len + S.count]);
            result.steps = @intFromFloat(state[b * S.len + S.steps]);
            result.rejected_steps = rejected[b];
            if (window.max_tokens) |limit| if (count > limit) {
                result.tokens = error.InferenceOutputTokensExceeded;
                continue;
            };
            const tokens = allocator.alloc(Token, count) catch |err| {
                result.tokens = err;
                continue;
            };
            for (tokens, 0..) |*token, i| {
                const entry = log[(b * self.log_capacity + i) * transducer_step.log_stride ..][0..3];
                token.* = .{ .id = @intFromFloat(entry[0]), .frame = @intFromFloat(entry[1]), .duration = @intFromFloat(entry[2]) };
            }
            result.tokens = tokens;
        }
    }
};

/// The phrases of `sequences` (`[length, token ids...]` each, as
/// `parakeet_dictionary.compile` makes them), written to `table` as rows of
/// `transducer_step.Dictionary.stride` floats when given.
/// Token ids are below `blank`.
fn dictionaryPhrases(sequences: []const i32, table: ?[]f32, blank: u32) !usize {
    const D = transducer_step.Dictionary;
    var count: usize = 0;
    var at: usize = 0;
    while (at < sequences.len) : (count += 1) {
        const len = sequences[at];
        if (len < 2 or len > D.max_tokens or at + 1 + @as(usize, @intCast(len)) > sequences.len or count >= D.max_phrases) return error.InvalidDictionaryEntry;
        const tokens = sequences[at + 1 ..][0..@intCast(len)];
        for (tokens) |id| if (id < 0 or id >= blank) return error.InvalidDictionaryEntry;
        if (table) |out| {
            const row = out[count * D.stride ..][0..D.stride];
            row[0] = @floatFromInt(len);
            for (tokens, row[1..][0..tokens.len]) |id, *x| x.* = @floatFromInt(id);
        }
        at += 1 + tokens.len;
    }
    return count;
}

pub const Transcript = struct {
    tokens: []Token,
    timing: Timing,

    pub fn deinit(self: *Transcript, allocator: std.mem.Allocator) void {
        allocator.free(self.tokens);
    }
};

/// Encoder plus head decode over precomputed features.
/// The encoder alone, from features on the host or on the backend, to host
/// hidden states `[config.encoderFrames(frames), hidden]`. This is the part
/// of a transcription that makes no host decision, so it is what a plan
/// (`plan/compute.zig`) covers. Caller frees.
pub fn encodeHidden(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: FeatureSource, frames: usize, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) ![]f32 {
    var clock = Clock.init(cb, null);
    const sub = try subsampleClocked(cb, config, features, frames, &clock);
    const encoded = try encodeLayersClocked(cb, allocator, config, sub.hidden, sub.frames, &clock, true, position_cache, convolution_cache, control);
    defer cb.free(encoded);
    return cb.toFloat32(encoded, allocator);
}

/// Fill the caches an encoder forward over `frames` feature frames reads,
/// so the first forward makes the same backend calls as every later one.
/// Encoder hidden states of several inputs in one forward: each input's
/// subsampling on its own, then the conformer layers over every input's
/// rows stacked (`encodeSequencesClocked`), `[sum(frames), hidden]` rows on
/// the host, input after input. `frames[i]` is input `i`'s feature frames;
/// `out_frames[i]` gets its encoder frames.
pub fn encodeHiddenBatch(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, inputs: []const FeatureSource, frames: []const usize, out_frames: []usize, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) ![]f32 {
    if (inputs.len == 0 or inputs.len != frames.len or out_frames.len != inputs.len) return error.InvalidInputShape;
    var clock = Clock.init(cb, null);
    const d: usize = config.hidden_size;
    var subs: [max_encoder_batch]CT = undefined;
    var made: usize = 0;
    defer for (subs[0..made]) |value| cb.free(value);
    if (inputs.len > max_encoder_batch) return error.InvalidInputShape;
    var rows: usize = 0;
    for (inputs, frames, out_frames) |input, count, *out| {
        const sub = try subsampleClocked(cb, config, input, count, &clock);
        subs[made] = sub.hidden;
        made += 1;
        out.* = sub.frames;
        rows += sub.frames;
    }
    const stacked = if (inputs.len == 1) subs[0] else blk: {
        const value = (try cb.allocUninitF32Shape(&shapeI32(.{ rows, d }))) orelse return error.UnsupportedOperation;
        var offset: usize = 0;
        for (subs[0..made], out_frames) |sub, count| {
            cb.cacheWrite(value, sub, offset, count, d) catch |err| {
                cb.free(value);
                return err;
            };
            offset += count;
        }
        break :blk value;
    };
    // The layers consume (free) their input.
    if (inputs.len == 1) made = 0;
    const encoded = try encodeSequencesClocked(cb, allocator, config, stacked, out_frames, &clock, true, position_cache, convolution_cache, control);
    defer cb.free(encoded);
    return cb.toFloat32(encoded, allocator);
}

/// Inputs one batched encoder forward takes at most.
pub const max_encoder_batch = 8;

pub fn warmCaches(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, frames: usize, position_cache: *PositionCache, convolution_cache: *ConvolutionCache) !void {
    const d: usize = config.hidden_size;
    const t = config.encoderFrames(frames);
    var w = Weights{ .cb = cb };
    if (t != 0 and try position_cache.reserve(cb, t, config.num_hidden_layers, d)) {
        errdefer position_cache.rollback(cb);
        var positions = Positions{ .cache = position_cache, .t = t, .dim = d };
        defer positions.deinit(cb);
        for (0..config.num_hidden_layers) |layer| {
            if (position_cache.layers[layer] != null) continue;
            const projection = try positions.projected(cb, allocator, &w, layer);
            projection.deinit(cb);
        }
        try position_cache.finish(cb);
    }
    for (0..config.num_hidden_layers) |layer| {
        const folded = try convolution_cache.get(cb, allocator, config, &w, layer);
        if (folded.time_major != null and folded.kernel != 1) _ = try convolution_cache.getPadding(cb, allocator, folded.kernel, d);
    }
}

/// Greedy decoding of host hidden states `[t, hidden]` from `encodeHidden`:
/// CTC on `cb`, TDT on `decoder` (which may run on another backend).
pub fn decodeHidden(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden: []const f32, t: usize, timing: *Timing, options: TranscribeOptions, decoder: ?*DeviceDecoder) ![]Token {
    const platform = @import("antfly_platform");
    if (hidden.len != t * config.hidden_size) return error.InvalidInputShape;
    const start = platform.time.monotonicNs();
    const tokens = switch (config.head) {
        .ctc => blk: {
            const encoded = try cb.fromFloat32Shape(hidden, &shapeI32(.{ t, config.hidden_size }));
            defer cb.free(encoded);
            break :blk try ctcGreedy(cb, allocator, config, encoded, t, options);
        },
        .tdt => try (decoder orelse return error.UnsupportedOperation).decode(allocator, hidden, t, timing, options),
    };
    timing.decode_ns += platform.time.monotonicNs() -| start;
    if (config.head == .ctc) timing.decode_steps += t;
    return tokens;
}

/// The encoder over host features on `cb`, then the head: CTC on `cb`, TDT
/// on `decoder` (the encoder result moves to the host once).
pub fn transcribeFeaturesWithOptions(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, profile_sections: bool, decoder: ?*DeviceDecoder, options: TranscribeOptions) !Transcript {
    const platform = @import("antfly_platform");
    var timing = Timing{};
    const start = platform.time.monotonicNs();
    const encoded = try encoderForward(cb, allocator, config, features, frames, if (profile_sections) &timing.sections else null, position_cache, convolution_cache, options.control);
    defer cb.free(encoded);
    const t = config.encoderFrames(frames);
    try cb.synchronize();
    if (options.control) |active| try active.check();
    const encoded_ns = platform.time.monotonicNs();
    timing.encoder_ns = encoded_ns -| start;
    timing.encoder_frames = t;
    const tokens = switch (config.head) {
        .ctc => try ctcGreedy(cb, allocator, config, encoded, t, options),
        .tdt => blk: {
            const device = decoder orelse return error.UnsupportedOperation;
            const host = try cb.toFloat32(encoded, allocator);
            defer allocator.free(host);
            break :blk try device.decode(allocator, host, t, &timing, options);
        },
    };
    timing.decode_ns = platform.time.monotonicNs() -| encoded_ns;
    if (config.head == .ctc) timing.decode_steps = t;
    return .{ .tokens = tokens, .timing = timing };
}

test "parakeet argmax matches the scalar scan with ties, NaN and ragged lengths" {
    try built_architectures.skipUnless(.parakeet);
    const Scalar = struct {
        fn argmax(values: []const f32) usize {
            var best: usize = 0;
            for (values, 0..) |value, i| {
                if (value > values[best]) best = i;
            }
            return best;
        }
    };
    var values: [8198]f32 = undefined;
    var seed: u32 = 7;
    for ([_]usize{ 1, 5, 15, 16, 17, 31, 32, 33, 640, 8192, 8198 }) |len| {
        const row = values[0..len];
        for (0..24) |round| {
            for (row) |*value| {
                seed = seed *% 1664525 +% 1013904223;
                // Few distinct values: ties in most rows.
                value.* = @floatFromInt(@as(i32, @intCast((seed >> 16) % 23)) - 11);
            }
            switch (round % 6) {
                0 => {},
                1 => row[0] = std.math.nan(f32),
                2 => row[len / 2] = std.math.nan(f32),
                3 => row[len - 1] = 100,
                4 => for (row, 0..) |*value, i| {
                    value.* = @floatFromInt(i);
                },
                else => row[len / 3] = std.math.inf(f32),
            }
            try std.testing.expectEqual(Scalar.argmax(row), argmax(row));
        }
    }
}

test "row argmax on the device matches the host, ties included, inside a plan" {
    try built_architectures.skipUnless(.parakeet);
    const plan_mod = @import("../plan/root.zig");
    const a = std.testing.allocator;
    var native = try plan_mod.TestBackend.init(a);
    defer native.deinit(a);
    const rows = 5;
    const cols = 7;
    var values: [rows * cols]f32 = undefined;
    for (&values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 1.7);
    // A tie: the first index wins.
    values[2 * cols + 1] = 3;
    values[2 * cols + 4] = 3;
    var expected: [rows]u32 = undefined;
    for (&expected, 0..) |*id, row| id.* = @intCast(argmax(values[row * cols ..][0..cols]));
    try std.testing.expectEqual(@as(u32, 1), expected[2]);
    {
        const logits = try native.cb.fromFloat32Shape(&values, &.{ rows, cols });
        defer native.cb.free(logits);
        const ids = try rowArgmax(&native.cb, a, logits, rows, cols);
        defer a.free(ids);
        try std.testing.expectEqualSlices(u32, &expected, ids);
    }
    const plan = try plan_mod.PlanCompute.create(a, native.cb, .{});
    defer plan.destroy();
    const cb = plan.backend();
    plan.begin(plan_mod.key("ctc-argmax", &.{rows}));
    const logits = try cb.fromFloat32Shape(&values, &.{ rows, cols });
    defer cb.free(logits);
    const ids = try rowArgmax(&cb, a, logits, rows, cols);
    defer a.free(ids);
    try plan.end();
    try std.testing.expectEqualSlices(u32, &expected, ids);
    // The upload and the argmax ran as one segment ending at the readback
    // of `rows` indices.
    try std.testing.expectEqual(@as(u64, 1), plan.stats.segments);
}

test "relative positions interleave sin and cos from T-1 down to -(T-1)" {
    try built_architectures.skipUnless(.parakeet);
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

test "parakeet uses online tiles above the dense score budget" {
    try built_architectures.skipUnless(.parakeet);
    const dense = relativeAttentionTile(750, 8);
    try std.testing.expectEqual(@as(usize, 750), dense.queries);
    try std.testing.expectEqual(@as(usize, 750), dense.keys);
    const tiled = relativeAttentionTile(950, 8);
    try std.testing.expectEqual(@as(usize, 256), tiled.queries);
    try std.testing.expectEqual(@as(usize, 512), tiled.keys);
    const many_heads = relativeAttentionTile(750, 16);
    try std.testing.expectEqual(@as(usize, 512), many_heads.keys);
}

test "parakeet batched relative shift matches per-head reference" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer store.deinitOwned();
    var compute = native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    try checkRelativeAttention(&cb);
}

test "parakeet Metal relative tiling works without generated score kernels" {
    try built_architectures.skipUnless(.parakeet);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const metal = @import("../ops/metal_compute.zig");
    const a = std.testing.allocator;
    var store = metal.testMetalWeightStoreInit(a);
    defer store.lazy_weights.deinit(a);
    var compute = try metal.MetalCompute.init(a, &store, null);
    defer compute.deinit();
    compute.upload_f32_inputs = true;
    compute.prefer_vendor_batched_f32 = true;
    var cb = compute.computeBackend();
    var vtable = cb.vtable.*;
    vtable.relativeScoreSoftmaxF32 = null;
    vtable.mergeRelativeAttentionF32 = null;
    cb.vtable = &vtable;
    try checkRelativeAttention(&cb);
}

fn checkRelativeAttention(cb: *const ComputeBackend) !void {
    const a = std.testing.allocator;
    const heads = 2;
    const width = 3;
    for ([_]usize{ 1, 5, 9 }) |t| {
        const p = 2 * t - 1;
        const q_values = try a.alloc(f32, t * heads * width);
        defer a.free(q_values);
        const r_values = try a.alloc(f32, p * heads * width);
        defer a.free(r_values);
        for (q_values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)));
        for (r_values, 0..) |*value, i| value.* = @cos(@as(f32, @floatFromInt(i)) * 0.3);
        const q = try cb.fromFloat32Shape(q_values, &shapeI32(.{ t, heads * width }));
        defer cb.free(q);
        const r = try cb.fromFloat32Shape(r_values, &shapeI32(.{ p, heads * width }));
        defer cb.free(r);
        const oracle = try positionBias(cb, a, q, r, t, heads, width);
        defer cb.free(oracle);
        const want = try cb.scaledDotProductAttention(q, q, q, &.{}, oracle, 1, t, heads, width);
        defer cb.free(want);
        const want_values = try cb.toFloat32(want, a);
        defer a.free(want_values);
        for ([_][2]usize{ .{ t, t }, .{ 3, t }, .{ 3, 4 } }) |tile| {
            const got = try relativeAttentionTiled(cb, a, q, q, q, q, r, t, heads, width, tile[0], tile[1], null, null);
            defer cb.free(got);
            const got_values = try cb.toFloat32(got, a);
            defer a.free(got_values);
            try std.testing.expectEqual(want_values.len, got_values.len);
            for (want_values, got_values) |expected, value| try std.testing.expectApproxEqAbs(expected, value, 1e-6);
        }
    }
}

test "position cache preserves resident shorter views and its byte budget" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer store.deinitOwned();
    var compute = native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var cache = PositionCache{ .allocator = a };
    defer cache.deinit(&cb);
    try std.testing.expect(try cache.reserve(&cb, 5, 2, 4));
    try std.testing.expect(try cache.rows(&cb, 0, 5, 4) == null);
    const long = try relativePositions(a, 5, 4);
    defer a.free(long);
    cache.store(1, try cb.fromFloat32Shape(long, &.{ 9, 4 }));
    try cache.finish(&cb);
    const entire = (try cache.rows(&cb, 1, 5, 4)).?;
    try std.testing.expect(!entire.owned);
    try std.testing.expectEqual(cache.layers[1], entire.tensor);

    try std.testing.expect(try cache.reserve(&cb, 3, 2, 4));
    const slice = (try cache.rows(&cb, 1, 3, 4)).?;
    defer slice.deinit(&cb);
    const values = try cb.toFloat32(slice.tensor, a);
    defer a.free(values);
    const short = try relativePositions(a, 3, 4);
    defer a.free(short);
    try std.testing.expectEqualSlices(f32, short, values);

    cache.max_bytes = 0;
    try std.testing.expect(!try cache.reserve(&cb, 6, 2, 4));
    try std.testing.expectEqual(@as(usize, 5), cache.frames);

    // A failed frame may never have written a newly cached device projection.
    // Existing completed projections survive an unrelated request failure.
    cache.rollback(&cb);
    try std.testing.expectEqual(@as(usize, 5), cache.frames);
    cache.store(0, try cb.fromFloat32Shape(long, &.{ 9, 4 }));
    cache.rollback(&cb);
    try std.testing.expectEqual(@as(usize, 0), cache.frames);
    try std.testing.expectEqual(@as(usize, 0), cache.layers.len);
}

const built_architectures = @import("built.zig");

/// A stand-in prediction network for the dictionary walk tests: its state is
/// a 20-bit hash of the labels it consumed, and a joint row is a function of
/// the state and the frame.
const FakeDecoder = struct {
    const vocab = 12;
    const blank = vocab - 1;
    const durations = [_]u32{ 0, 1, 2, 3, 4 };
    const outputs = vocab + durations.len;

    fn mix(state: u32, token: u32) u32 {
        var x = state *% 0x9e3779b1 +% token *% 0x85ebca6b +% 0x632be5ab;
        x ^= x >> 15;
        x *%= 0x2c1b3c6d;
        x ^= x >> 12;
        return x & 0xfffff;
    }

    /// Labels near each other in score, so dictionary edits come often.
    fn row(seed: u32, state: u32, frame: u32, out: *[outputs]f32) void {
        var x = mix(mix(seed, state), frame);
        for (out, 0..) |*value, i| {
            x = mix(x, @intCast(i));
            value.* = @as(f32, @floatFromInt(x % 1000)) / 100.0;
        }
        // Blank wins about a third of the time.
        if (x % 3 == 0) out[blank] += 6;
    }
};

const StepLoopToken = struct { id: u32, frame: u32, duration: u32 };

/// The step loop's dictionary rules over `FakeDecoder` (the host loop the
/// device walk replaced, kept as the walk's oracle): tokens, steps and
/// rejected steps.
fn fakeStepLoop(a: std.mem.Allocator, seed: u32, frames: u32, sequences: []const i32, out: *std.ArrayListUnmanaged(StepLoopToken)) !struct { steps: usize, rejected: usize } {
    const F = FakeDecoder;
    const D = transducer_step.Dictionary;
    const Checkpoint = struct { frame: u32, symbols: u32, count: usize, plain: u32, duration: u32, step: usize, predictor: u32 };
    var state: parakeet_dictionary.State = .{};
    defer state.deinit(a);
    var saved_state: parakeet_dictionary.State = .{};
    defer saved_state.deinit(a);
    var pending: ?Checkpoint = null;
    var rewind = false;
    var rejected: usize = 0;
    var predictor = F.mix(0, F.blank);
    var frame: u32 = 0;
    var symbols: u32 = 0;
    var steps: usize = 0;
    var logits: [F.outputs]f32 = undefined;
    while (frame < frames or pending != null) {
        var id: u32 = undefined;
        var duration: u32 = undefined;
        if (rewind or frame >= frames) {
            const saved = pending.?;
            predictor = saved.predictor;
            std.mem.swap(parakeet_dictionary.State, &state, &saved_state);
            rejected += steps - saved.step;
            pending = null;
            rewind = false;
            out.shrinkRetainingCapacity(saved.count);
            frame = saved.frame;
            symbols = saved.symbols;
            id = saved.plain;
            duration = saved.duration;
            if (id != F.blank and rejected < D.max_rejected_steps) _ = try state.advance(a, sequences, id, 0, true);
        } else {
            steps += 1;
            F.row(seed, predictor, frame, &logits);
            const plain: u32 = @intCast(argmax(logits[0..F.vocab]));
            id = plain;
            duration = F.durations[argmax(logits[F.vocab..])];
            if (sequences.len != 0 and rejected < D.max_rejected_steps) {
                var complete = false;
                id = state.choose(sequences, logits[0..F.vocab], plain, F.blank);
                if (id != F.blank) {
                    if (plain != id and pending == null) {
                        try saved_state.matches.resize(a, state.matches.items.len);
                        @memcpy(saved_state.matches.items, state.matches.items);
                        pending = .{ .frame = frame, .symbols = symbols, .count = out.items.len, .plain = plain, .duration = duration, .step = steps, .predictor = predictor };
                    }
                    complete = try state.advance(a, sequences, id, logits[plain] - logits[id], pending == null);
                }
                if (pending) |saved| {
                    if (complete) {
                        pending = null;
                        state.matches.clearRetainingCapacity();
                    } else if (state.matches.items.len == 0 or frame - saved.frame >= D.max_span_frames or out.items.len - saved.count >= D.max_speculative_tokens) {
                        rewind = true;
                        continue;
                    }
                }
            }
        }
        if (id != F.blank) {
            try out.append(a, .{ .id = id, .frame = frame, .duration = duration });
            predictor = F.mix(predictor, id);
            symbols += 1;
        } else if (duration == 0) duration = 1;
        if (duration == 0 and symbols >= 3) duration = 1;
        if (duration > 0) symbols = 0;
        frame += duration;
    }
    return .{ .steps = steps, .rejected = rejected };
}

/// What `checkBiasedWalk` saw over its rounds.
pub const BiasedWalkSeen = struct { rewinds: usize = 0, limits: usize = 0, unedited: usize = 0 };

/// Random dictionaries over `FakeDecoder` windows, each walked as
/// `DeviceDecoder` iterates (the biased advance, then the checkpoint copy of
/// a one-wide LSTM row holding the stand-in state), against the step loop's
/// rules (`fakeStepLoop`): the same tokens, steps and rejected steps. With
/// `cb` the walk runs its `transducerBiasedAdvance` and
/// `transducerCheckpointRows`, else the `lib/tile` reference.
pub fn checkBiasedWalk(cb: ?*const ComputeBackend, a: std.mem.Allocator, rounds: usize) !BiasedWalkSeen {
    const F = FakeDecoder;
    const D = transducer_step.Dictionary;
    const S = transducer_step.State;
    var expected: std.ArrayListUnmanaged(StepLoopToken) = .empty;
    defer expected.deinit(a);
    var seen: BiasedWalkSeen = .{};
    for (0..rounds) |round| {
        const seed: u32 = @intCast(round);
        // Up to six phrases of two to five labels, from a few labels so they
        // overlap and share prefixes.
        var sequences: std.ArrayListUnmanaged(i32) = .empty;
        defer sequences.deinit(a);
        var x = F.mix(seed, 77);
        const phrase_count = 1 + x % 6;
        for (0..phrase_count) |_| {
            x = F.mix(x, 1);
            const len = 2 + x % 4;
            try sequences.append(a, @intCast(len));
            for (0..len) |_| {
                x = F.mix(x, 2);
                try sequences.append(a, @intCast(x % 5));
            }
        }
        const frames: u32 = 40 + seed % 60;
        expected.clearRetainingCapacity();
        const reference = try fakeStepLoop(a, seed, frames, sequences.items, &expected);

        var phrases: [8 * D.stride]f32 = @splat(0);
        const count = try dictionaryPhrases(sequences.items, &phrases, F.blank);
        var block: [D.blockLen(8)]f32 = @splat(0);
        block[D.phrases] = @floatFromInt(count);
        var state: [S.len]f32 = @splat(0);
        state[S.frames] = @floatFromInt(frames);
        state[S.emitted] = 1;
        const log_capacity = 1024;
        var log: [log_capacity * transducer_step.log_stride]f32 = @splat(0);
        var table: [F.vocab]f32 = undefined;
        for (&table, 0..) |*value, i| value.* = @floatFromInt(i);
        var input = [_]f32{F.blank};
        var hidden = [_]f32{0};
        var cell = [_]f32{0};
        var saved: [2]f32 = @splat(0);
        var p = transducer_step.AdvanceParams{ .window = 1, .vocab = F.vocab, .outputs = F.outputs, .blank = F.blank, .max_symbols = 3, .duration_count = F.durations.len, .width = 1, .log_capacity = log_capacity, .batch = 1, .durations = @splat(0) };
        for (F.durations, 0..) |d, i| p.durations[i] = d;
        // The backend's copies of the walk's tensors.
        const Device = struct { state: CT, log: CT, input: CT, table: CT, phrases: CT, block: CT, hidden: CT, cell: CT, saved: CT };
        var device: ?Device = null;
        if (cb) |backend| device = .{
            .state = try backend.fromFloat32Shape(&state, &shapeI32(.{ 1, S.len })),
            .log = try backend.fromFloat32Shape(&log, &shapeI32(.{ log_capacity, transducer_step.log_stride })),
            .input = try backend.fromFloat32Shape(&input, &shapeI32(.{ 1, 1 })),
            .table = try backend.fromFloat32Shape(&table, &shapeI32(.{ F.vocab, 1 })),
            .phrases = try backend.fromFloat32Shape(&phrases, &shapeI32(.{ 1, phrases.len })),
            .block = try backend.fromFloat32Shape(&block, &shapeI32(.{ 1, block.len })),
            .hidden = try backend.fromFloat32Shape(&hidden, &shapeI32(.{ 1, 1 })),
            .cell = try backend.fromFloat32Shape(&cell, &shapeI32(.{ 1, 1 })),
            .saved = try backend.fromFloat32Shape(&saved, &shapeI32(.{ 1, 2 })),
        };
        defer if (device) |d| inline for (@typeInfo(Device).@"struct".field_names) |name| cb.?.free(@field(d, name));
        var logits: [F.outputs]f32 = undefined;
        var iterations: usize = 0;
        var rewinds: usize = 0;
        while (state[S.frame] < state[S.frames] or state[S.pending] != 0) : (iterations += 1) {
            if (iterations >= 100_000) return error.TestUnexpectedResult;
            if (state[S.emitted] != 0) hidden[0] = @floatFromInt(F.mix(@intFromFloat(hidden[0]), @intFromFloat(input[0])));
            F.row(seed, @intFromFloat(hidden[0]), @intFromFloat(@min(state[S.frame], state[S.frames] - 1)), &logits);
            if (device) |d| {
                const backend = cb.?;
                const row = try backend.fromFloat32Shape(&hidden, &shapeI32(.{ 1, 1 }));
                defer backend.free(row);
                try backend.cacheWrite(d.hidden, row, 0, 1, 1);
                const logits_ct = try backend.fromFloat32Shape(&logits, &shapeI32(.{ 1, F.outputs }));
                defer backend.free(logits_ct);
                if (!try backend.transducerBiasedAdvance(&.{
                    .logits = logits_ct,
                    .table = d.table,
                    .state = d.state,
                    .log = d.log,
                    .input = d.input,
                    .phrases = d.phrases,
                    .block = d.block,
                    .window = 1,
                    .vocab = F.vocab,
                    .outputs = F.outputs,
                    .blank = F.blank,
                    .max_symbols = 3,
                    .width = 1,
                    .log_capacity = log_capacity,
                    .duration_count = F.durations.len,
                    .durations = p.durations,
                    .phrase_capacity = 8,
                })) return error.UnsupportedOperation;
                if (!try backend.transducerCheckpointRows(&.{ .hidden = d.hidden, .cell = d.cell, .saved = d.saved, .state = d.state, .width = 1 })) return error.UnsupportedOperation;
                inline for (.{ .{ "state", &state }, .{ "input", &input }, .{ "hidden", &hidden } }) |pair| {
                    const values = try backend.toFloat32(@field(d, pair[0]), a);
                    defer a.free(values);
                    @memcpy(pair[1], values[0..pair[1].len]);
                }
            } else {
                transducer_step.biasedAdvance(f32, &logits, &table, &state, &log, &input, &phrases, &block, .{ .advance = p, .phrase_capacity = 8 });
                transducer_step.checkpointRows(&hidden, &cell, &saved, &state, .{ .width = 1, .batch = 1 });
            }
            if (state[S.checkpoint] == transducer_step.Checkpoint.restore) rewinds += 1;
        }
        if (device) |d| {
            inline for (.{ .{ "log", &log }, .{ "block", &block } }) |pair| {
                const values = try cb.?.toFloat32(@field(d, pair[0]), a);
                defer a.free(values);
                @memcpy(pair[1], values[0..pair[1].len]);
            }
        }
        const tokens: usize = @intFromFloat(state[S.count]);
        try std.testing.expectEqual(expected.items.len, tokens);
        for (expected.items, 0..) |token, i| {
            const entry = log[i * transducer_step.log_stride ..][0..3];
            try std.testing.expectEqual(token.id, @as(u32, @intFromFloat(entry[0])));
            try std.testing.expectEqual(token.frame, @as(u32, @intFromFloat(entry[1])));
            try std.testing.expectEqual(token.duration, @as(u32, @intFromFloat(entry[2])));
        }
        try std.testing.expectEqual(reference.steps, @as(usize, @intFromFloat(state[S.steps])));
        try std.testing.expectEqual(reference.rejected, @as(usize, @intFromFloat(block[D.rejected])));
        seen.rewinds += rewinds;
        if (reference.rejected >= D.max_rejected_steps) seen.limits += 1;
        if (rewinds == 0 and reference.rejected == 0) seen.unedited += 1;
    }
    return seen;
}

test "biased TDT walk and checkpoint rows give the step loop's tokens, rewinds and rejected-step limit" {
    try built_architectures.skipUnless(.parakeet);
    const seen = try checkBiasedWalk(null, std.testing.allocator, 200);
    // The rounds exercised rewinds, the rejected-step limit and edit-free
    // windows.
    try std.testing.expect(seen.rewinds > 0);
    try std.testing.expect(seen.limits > 0);
    try std.testing.expect(seen.unedited > 0);
}

test "biased TDT walk on the native backend's ops gives the step loop's tokens" {
    try built_architectures.skipUnless(.parakeet);
    const plan_mod = @import("../plan/root.zig");
    const a = std.testing.allocator;
    var native = try plan_mod.TestBackend.init(a);
    defer native.deinit(a);
    const seen = try checkBiasedWalk(&native.cb, a, 200);
    try std.testing.expect(seen.rewinds > 0 and seen.limits > 0);
}
