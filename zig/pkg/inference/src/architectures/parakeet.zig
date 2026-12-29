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

const conformer = @import("conformer_ops.zig");

pub const PositionCache = conformer.PositionCache;
pub const ConvolutionCache = conformer.ConvolutionCache;
pub const Sections = conformer.Sections;
pub const FeatureSource = conformer.FeatureSource;
pub const Subsampled = conformer.Subsampled;
pub const relativeAttentionTile = conformer.relativeAttentionTile;
pub const metalLayersPerFrame = conformer.layersPerFrame;
const Clock = conformer.Clock;
const shapeI32 = conformer.shapeI32;

// ---------------------------------------------------------------------------
// Encoder: the shared conformer (`conformer_ops.zig`) over the Hugging Face
// `transformers` FastConformer tensor names.

/// The shared conformer's geometry and names for this checkpoint.
pub fn encoderConfig(config: Config) conformer.Config {
    return .{
        .width = config.hidden_size,
        .heads = config.num_attention_heads,
        .inner = config.intermediate_size,
        .layers = config.num_hidden_layers,
        .projection_bias = config.attention_bias,
        .convolution_bias = config.convolution_bias,
        .conv_kernel = config.conv_kernel_size,
        .subsampling = .{
            .mel_bins = config.num_mel_bins,
            .channels = config.subsampling_conv_channels,
            .kernel = config.subsampling_conv_kernel_size,
            .stride = config.subsampling_conv_stride,
            .stages = config.subsamplingLayers(),
            .out_bins = config.subsampledMelBins(),
            .scale_input = config.scale_input,
        },
        .names = .{ .layer = layerName, .subsampling = subsamplingName },
    };
}

fn layerName(buf: []u8, layer: usize, role: conformer.Role) conformer.NameError![]const u8 {
    const suffix = switch (role) {
        .feed_forward1_norm => "norm_feed_forward1",
        .feed_forward1_up => "feed_forward1.linear1",
        .feed_forward1_down => "feed_forward1.linear2",
        .attention_norm => "norm_self_att",
        .query => "self_attn.q_proj",
        .key => "self_attn.k_proj",
        .value => "self_attn.v_proj",
        .attention_out => "self_attn.o_proj",
        .position => "self_attn.relative_k_proj",
        .position_bias_u => "self_attn.bias_u",
        .position_bias_v => "self_attn.bias_v",
        .convolution_norm => "norm_conv",
        .convolution_up => "conv.pointwise_conv1",
        .depthwise => "conv.depthwise_conv",
        .depthwise_norm => "conv.norm",
        .convolution_down => "conv.pointwise_conv2",
        .feed_forward2_norm => "norm_feed_forward2",
        .feed_forward2_up => "feed_forward2.linear1",
        .feed_forward2_down => "feed_forward2.linear2",
        .out_norm => "norm_out",
    };
    return std.fmt.bufPrint(buf, "encoder.layers.{d}.{s}", .{ layer, suffix }) catch error.NameTooLong;
}

/// The subsampling `Sequential`: the dense conv at 0, then per stage a
/// depthwise conv, a pointwise conv and a ReLU.
fn subsamplingName(buf: []u8, stage: usize, part: conformer.SubsamplingPart) conformer.NameError![]const u8 {
    const index = switch (part) {
        .dense => 0,
        .depthwise => 2 + 3 * (stage - 1),
        .pointwise => 3 + 3 * (stage - 1),
        .projection => return std.fmt.bufPrint(buf, "encoder.subsampling.linear", .{}) catch error.NameTooLong,
    };
    return std.fmt.bufPrint(buf, "encoder.subsampling.layers.{d}", .{index}) catch error.NameTooLong;
}

/// Decoder weights by formatted name.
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
        const uploaded = if (self.cb.traits().prefers_resident_inputs) try conformer.residentHandle(self.cb, input) else null;
        defer if (uploaded) |value| self.cb.free(value);
        const activation = uploaded orelse input;
        if (!bias) return self.cb.linearNoBias(activation, w, rows, in_dim, out_dim);
        const b = try self.get(fmt ++ ".bias", args);
        defer self.cb.free(b);
        return self.cb.linear(activation, w, b, rows, in_dim, out_dim);
    }
};

/// Verify the checkpoint contains the tensors the configured encoder and
/// decoder will read. Backends retain ownership of their weight stores.
pub fn validateWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    try validateEncoderWeights(config, context, contains);
    try validateHeadWeights(config, context, contains);
}

/// The FastConformer encoder's tensors alone.
pub fn validateEncoderWeights(config: Config, context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) !void {
    return encoderConfig(config).validateWeights(context, contains);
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

/// Run the encoder over time-major log-mel features `[frames, n_mels]` and
/// return the hidden states `[enc_frames, hidden]` resident on the backend.
pub fn encoderForward(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize, sections: ?*Sections, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, control: ?ExecutionControl) !CT {
    const encoder = encoderConfig(config);
    var clock = Clock.init(cb, sections);
    const sub = try conformer.subsample(cb, encoder, .{ .host = features }, frames, &clock);
    return conformer.encode(cb, allocator, encoder, sub.hidden, sub.frames, &clock, sections == null, position_cache, convolution_cache, control);
}

/// Stage one of `encoderForward`: the convolutional subsampling of
/// time-major log-mel features `[frames, n_mels]`.
pub fn subsample(cb: *const ComputeBackend, config: Config, features: []const f32, frames: usize) !Subsampled {
    var clock = Clock.init(cb, null);
    return conformer.subsample(cb, encoderConfig(config), .{ .host = features }, frames, &clock);
}

/// `subsample` over features already on the backend, `[frames, n_mels]`
/// (`pipelines/log_mel_graph.zig`). The tensor stays the caller's.
pub fn subsampleTensor(cb: *const ComputeBackend, config: Config, features: CT, frames: usize) !Subsampled {
    var clock = Clock.init(cb, null);
    return conformer.subsample(cb, encoderConfig(config), .{ .tensor = features }, frames, &clock);
}

/// Stage two of `encoderForward`: the conformer layers over `input`
/// `[frames, hidden]`, with relative positions over those frames. Takes
/// ownership of `input`. The caches may be null.
pub fn encodeLayers(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, input: CT, frames: usize, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache) !CT {
    var clock = Clock.init(cb, null);
    return conformer.encode(cb, allocator, encoderConfig(config), input, frames, &clock, true, position_cache, convolution_cache, null);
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
/// so a forward may run more than a window needs. The walk follows the step
/// loop (`tdtGreedy`) rule for rule; its tokens and step counts equal the
/// step loop's.
///
/// A decoder serves one caller at a time. Its tensors belong to `cb`; the
/// forwards run through `plan` (one recording per iteration count and batch
/// width, relaunched where the backend can) unless
/// `ANTFLY_PARAKEET_TDT_PLAN=0`.
pub const DeviceDecoder = struct {
    pub const Window = struct {
        /// Encoder hidden states `[frames, hidden]`.
        hidden: []const f32,
        frames: usize,
        max_tokens: ?usize = null,
    };

    pub const Result = struct {
        tokens: anyerror![]Token = error.Unexpected,
        steps: usize = 0,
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
    /// Iterations per encoder frame the windows decoded so far took (their
    /// steps over their frames, an exponential average): how many
    /// iterations a batch is issued before its state is first read.
    iterations_per_frame: f64 = 0.55,

    /// Whether `cb` runs the decode programs.
    pub fn supported(cb: *const ComputeBackend) bool {
        return cb.vtable.transducerJointInput != null and cb.vtable.transducerGreedyAdvance != null and cb.vtable.lstmStepMasked != null;
    }

    /// Labels whose first-layer input products one load-time product makes.
    const table_block = 1024;

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config) !DeviceDecoder {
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
        const input_table = layers != 0 and env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_INPUT_TABLE", true);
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

    fn ensurePlan(self: *DeviceDecoder) !void {
        if (self.plan != null or !@import("antfly_platform").env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_PLAN", true)) return;
        const plan_mod = @import("../plan/root.zig");
        var options = plan_mod.optionsFor(&self.cb);
        options.adopt_foreign = true;
        self.plan = try plan_mod.PlanCompute.create(self.allocator, self.cb, options);
    }

    /// Reset the state of `batch` windows' rows from host hidden states;
    /// rows past `windows` decode nothing.
    fn prepare(self: *DeviceDecoder, cb: *const ComputeBackend, windows: []const Window, batch: usize) !void {
        const h: usize = self.config.decoder_hidden_size;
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

    /// `k` loop iterations of `batch` windows; `k` is even, so the hidden
    /// states end in the buffers they started in.
    fn iterate(self: *DeviceDecoder, cb: *const ComputeBackend, k: usize, batch: usize) !void {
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
        try self.decodeBatch(allocator, &.{.{ .hidden = hidden, .frames = t, .max_tokens = options.max_tokens }}, &result, options.control);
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
        for (windows) |window| {
            if (window.hidden.len != window.frames * self.config.hidden_size) return error.InvalidInputShape;
            frames_max = @max(frames_max, window.frames);
        }
        try self.reserve(frames_max);
        try self.ensurePlan();
        // Batch widths are powers of two, so few forwards are recorded.
        const batch = @min(std.math.ceilPowerOfTwo(usize, windows.len) catch self.capacity, self.capacity);
        const Prepare = struct {
            decoder: *DeviceDecoder,
            windows: []const Window,
            batch: usize,
            fn body(c: @This(), cb: *const ComputeBackend) anyerror!void {
                return c.decoder.prepare(cb, c.windows, c.batch);
            }
        };
        const Iterate = struct {
            decoder: *DeviceDecoder,
            k: usize,
            batch: usize,
            fn body(c: @This(), cb: *const ComputeBackend) anyerror!void {
                return c.decoder.iterate(cb, c.k, c.batch);
            }
        };
        var dims: [transducer_step.max_batch + 1]usize = undefined;
        dims[0] = batch;
        for (windows, 1..) |window, i| dims[i] = window.frames;
        try self.run("parakeet-tdt-prepare", dims[0 .. windows.len + 1], Prepare{ .decoder = self, .windows = windows, .batch = batch }, Prepare.body);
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
                try self.run("parakeet-tdt-iterations", &.{ k, self.window, batch }, Iterate{ .decoder = self, .k = k, .batch = batch }, Iterate.body);
                iterations += k;
                forwards += 1;
                left -= k;
            }
            const values = try self.cb.toFloat32(self.state, self.allocator);
            defer self.allocator.free(values);
            if (values.len < batch * S.len) return error.InvalidOutputShape;
            @memcpy(state[0 .. batch * S.len], values[0 .. batch * S.len]);
            // Unfinished windows: their frames left at their own rate so far.
            var more: usize = 0;
            for (windows, 0..) |window, b| {
                const frame: usize = @intFromFloat(state[b * S.len + S.frame]);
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
        for (windows, results, 0..) |window, *result, b| {
            const count: usize = @intFromFloat(state[b * S.len + S.count]);
            result.steps = @intFromFloat(state[b * S.len + S.steps]);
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
    const encoder = encoderConfig(config);
    var clock = Clock.init(cb, null);
    const sub = try conformer.subsample(cb, encoder, features, frames, &clock);
    const encoded = try conformer.encode(cb, allocator, encoder, sub.hidden, sub.frames, &clock, true, position_cache, convolution_cache, control);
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
    const encoder = encoderConfig(config);
    var clock = Clock.init(cb, null);
    const d: usize = config.hidden_size;
    var subs: [max_encoder_batch]CT = undefined;
    var made: usize = 0;
    defer for (subs[0..made]) |value| cb.free(value);
    if (inputs.len > max_encoder_batch) return error.InvalidInputShape;
    var rows: usize = 0;
    for (inputs, frames, out_frames) |input, count, *out| {
        const sub = try conformer.subsample(cb, encoder, input, count, &clock);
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
    const encoded = try conformer.encodeSequences(cb, allocator, encoder, stacked, out_frames, &clock, true, position_cache, convolution_cache, control);
    defer cb.free(encoded);
    return cb.toFloat32(encoded, allocator);
}

/// Inputs one batched encoder forward takes at most.
pub const max_encoder_batch = conformer.max_sequences;

pub fn warmCaches(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, frames: usize, position_cache: *PositionCache, convolution_cache: *ConvolutionCache) !void {
    return conformer.warmCaches(cb, allocator, encoderConfig(config), config.encoderFrames(frames), position_cache, convolution_cache);
}

/// `warmCaches` for encoder inputs of `rows` subsampled frames.
pub fn warmEncoderCaches(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, rows: usize, position_cache: *PositionCache, convolution_cache: *ConvolutionCache) !void {
    return conformer.warmCaches(cb, allocator, encoderConfig(config), rows, position_cache, convolution_cache);
}

/// Greedy decoding of host hidden states `[t, hidden]` from `encodeHidden`
/// on `cb`, which may be a different backend than the encoder's.
pub fn decodeHidden(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden: []const f32, t: usize, timing: *Timing, options: TranscribeOptions) ![]Token {
    const platform = @import("antfly_platform");
    if (hidden.len != t * config.hidden_size) return error.InvalidInputShape;
    const start = platform.time.monotonicNs();
    const encoded = try cb.fromFloat32Shape(hidden, &shapeI32(.{ t, config.hidden_size }));
    defer cb.free(encoded);
    const tokens = switch (config.head) {
        .ctc => try ctcGreedy(cb, allocator, config, encoded, t, options),
        .tdt => try tdtGreedy(cb, allocator, config, encoded, t, timing, options),
    };
    timing.decode_ns += platform.time.monotonicNs() -| start;
    if (config.head == .ctc) timing.decode_steps += t;
    return tokens;
}

pub fn transcribeFeatures(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, profile_sections: bool, decoder: ?*const ComputeBackend) !Transcript {
    return transcribeFeaturesWithOptions(cb, allocator, config, features, frames, position_cache, convolution_cache, profile_sections, decoder, .{});
}

pub fn transcribeFeaturesWithOptions(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, features: []const f32, frames: usize, position_cache: ?*PositionCache, convolution_cache: ?*ConvolutionCache, profile_sections: bool, decoder_backend: ?*const ComputeBackend, options: TranscribeOptions) !Transcript {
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
            // The backend that holds the decoder weights, when the encoder's
            // does not (a Metal decoder lane): the encoder result moves once.
            const decoder = decoder_backend orelse break :blk try tdtGreedy(cb, allocator, config, encoded, t, &timing, options);
            const host = try cb.toFloat32(encoded, allocator);
            defer allocator.free(host);
            const copied = try decoder.fromFloat32Shape(host, &shapeI32(.{ t, config.hidden_size }));
            defer decoder.free(copied);
            break :blk try tdtGreedy(decoder, allocator, config, copied, t, &timing, options);
        },
    };
    timing.decode_ns = platform.time.monotonicNs() -| encoded_ns;
    if (config.head == .ctc) timing.decode_steps = t;
    return .{ .tokens = tokens, .timing = timing };
}

test "parakeet argmax matches the scalar scan with ties, NaN and ragged lengths" {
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
