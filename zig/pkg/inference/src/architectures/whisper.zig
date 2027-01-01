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

// Whisper encoder-decoder architecture using abstract ComputeBackend ops.
//
// Whisper is a speech-to-text model with:
// - Conv1d frontend for mel spectrogram processing
// - Sinusoidal position embeddings in encoder
// - Learned position embeddings in decoder
// - Standard transformer encoder/decoder with cross-attention
// - Pre-norm LayerNorm (applied before attention/FFN)

const std = @import("std");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const whisper_config = @import("../models/whisper.zig");
const plan_mod = @import("../plan/root.zig");

pub const Config = whisper_config.Config;

/// `[batch, d_model, enc_time]` (conv layout) to `[batch * enc_time, d_model]`
/// (token rows). On backends with a device transpose the data never leaves
/// the accelerator; otherwise it goes through the host.
fn timeMajorHidden(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    conv_out: CT,
    batch: usize,
    d_model: usize,
    enc_time: usize,
) !CT {
    const total = batch * enc_time;
    const conv_shape = [_]i64{ @intCast(batch), @intCast(d_model), @intCast(enc_time) };
    const perm = [_]u8{ 0, 2, 1 };
    if (cb.primTranspose(conv_out, &perm, &conv_shape)) |transposed| {
        const rows_shape = [_]i64{ @intCast(total), @intCast(d_model) };
        if (cb.primReshape(transposed, &rows_shape)) |rows| {
            cb.free(transposed);
            return rows;
        } else |_| {}
        cb.free(transposed);
    } else |err| switch (err) {
        error.OutOfMemory => return err,
        else => {},
    }

    // CUDA's dense seq2seq contract requires a device layout transform.
    // Missing kernels/errors must fail rather than silently running transpose
    // on the CPU and reuploading an intermediate during encoder execution.
    if (cb.kind() == .cuda) return error.CudaResidentLayoutRequired;
    const conv_data = try cb.toFloat32(conv_out, allocator);
    defer allocator.free(conv_data);
    const transposed = try allocator.alloc(f32, total * d_model);
    defer allocator.free(transposed);
    for (0..batch) |b| {
        for (0..enc_time) |t| {
            for (0..d_model) |d| {
                transposed[(b * enc_time + t) * d_model + d] = conv_data[(b * d_model + d) * enc_time + t];
            }
        }
    }
    const hidden_shape = [_]i32{ @intCast(total), @intCast(d_model) };
    const host = try cb.fromFloat32Shape(transposed, &hidden_shape);
    return residentProjection(cb, host);
}

/// Positions `0..sequence` for each of `batch` rows.
fn rowPositionIds(allocator: std.mem.Allocator, batch: usize, sequence: usize, maximum: usize) ![]i64 {
    if (batch == 0 or sequence == 0) return error.InvalidInputShape;
    if (sequence > maximum) return error.SequenceTooLong;
    const total = std.math.mul(usize, batch, sequence) catch return error.ResourceLimitExceeded;
    const ids = try allocator.alloc(i64, total);
    for (ids, 0..) |*id, index| id.* = @intCast(index % sequence);
    return ids;
}

test "tensor microbatch Whisper encoder and decoder rows retain independent position IDs beyond the old stack ceiling" {
    try built_architectures.skipUnless(.whisper);
    const a = std.testing.allocator;
    const one = try rowPositionIds(a, 1, 1500, 1500);
    defer a.free(one);
    for ([_]usize{ 2, 3, 4, 8 }) |rows| {
        const ids = try rowPositionIds(a, rows, 1500, 1500);
        defer a.free(ids);
        for (0..rows) |row| try std.testing.expectEqualSlices(i64, one, ids[row * 1500 ..][0..1500]);
    }
    const decoder_ids = try rowPositionIds(a, 8, 448, 448);
    defer a.free(decoder_ids);
    for (0..8) |row| for (0..448) |position| try std.testing.expectEqual(@as(i64, @intCast(position)), decoder_ids[row * 448 + position]);
    try std.testing.expectError(error.OutOfMemory, rowPositionIds(std.testing.failing_allocator, 8, 448, 448));
    try std.testing.expectError(error.SequenceTooLong, rowPositionIds(std.testing.failing_allocator, 4, 1501, 1500));
    try std.testing.expectError(error.ResourceLimitExceeded, rowPositionIds(std.testing.failing_allocator, std.math.maxInt(usize), 1500, 1500));
}

/// The Whisper encoder forward on mel spectrogram features
/// (`[batch * num_mel_bins * time_steps]`, channels first): hidden states
/// `[batch * ceil(time_steps / 2), d_model]` on `cb`. Callers run it through
/// a plan (`plannedEncoder`); tests run it directly as the reference.
pub fn encoderForwardTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    mel_features: CT,
    batch: usize,
    time_steps: usize,
) !CT {
    return encoderForwardOutput(cb, allocator, config, mel_features, batch, time_steps, null);
}

/// `encoderForwardTensor` reading its position embeddings at `position_ids`,
/// I32 `[batch * ceil(time_steps / 2)]` already on the device
/// (`encoderPositionIds`). A planned encoder takes them made before its
/// forward, so the forward holds no upload and can be replayed whole.
pub fn encoderForwardTensorPositioned(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    mel_features: CT,
    batch: usize,
    time_steps: usize,
    position_ids: CT,
) !CT {
    return encoderForwardOutput(cb, allocator, config, mel_features, batch, time_steps, position_ids);
}

/// The encoder's position ids for `batch` rows of `time_steps` mel frames,
/// uploaded to `cb` as I32, where a plan's frames are device recordings
/// (CUDA: `embeddingLookup` would otherwise upload them inside the forward).
/// Null elsewhere: those backends keep the host ids.
pub fn encoderPositionIds(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, batch: usize, time_steps: usize) !?CT {
    if (!cb.traits().frames_are_recordings or cb.vtable.embeddingLookupTensor == null) return null;
    const enc_time = time_steps / 2 + time_steps % 2;
    const ids = try rowPositionIds(allocator, batch, enc_time, config.max_source_positions);
    defer allocator.free(ids);
    const narrow = try allocator.alloc(i32, ids.len);
    defer allocator.free(narrow);
    for (narrow, ids) |*out, id| out.* = @intCast(id);
    return cb.fromInt32Shape(narrow, &.{std.math.cast(i32, narrow.len) orelse return error.ResourceLimitExceeded});
}

/// Whisper's encoder through a plan from `cache` (one per input shape), its
/// output detached back to `cb` for the caller to free. The forward is
/// ComputeBackend ops end to end, so any backend can take the plan. The
/// features (`shape` is `[batch, num_mel_bins, time_steps]`) are uploaded
/// before the forward and are its one per-request input, so a backend that
/// relaunches recorded frames (CUDA) replays the whole encoder over a new
/// clip without running its calls. It is the only encoder route: the
/// server's sessions, the raw session forward and the browser runtime all
/// take it. Null when the forward needs an entry plans cannot represent.
pub fn plannedEncoder(cb: *ComputeBackend, cache: *plan_mod.Cache, allocator: std.mem.Allocator, config: Config, mel: []const f32, shape: [3]i32) !?CT {
    const Forward = struct {
        allocator: std.mem.Allocator,
        config: Config,
        features: CT,
        positions: ?CT,
        shape: [3]i32,

        pub fn run(f: @This(), backend: *ComputeBackend) !CT {
            if (f.positions) |ids| return encoderForwardTensorPositioned(backend, f.allocator, f.config, f.features, @intCast(f.shape[0]), @intCast(f.shape[2]), ids);
            return encoderForwardTensor(backend, f.allocator, f.config, f.features, @intCast(f.shape[0]), @intCast(f.shape[2]));
        }
    };
    const features = try cb.fromFloat32Shape(mel, &shape);
    defer cb.free(features);
    // The position ids go up here too, so the forward holds no upload.
    const positions = try encoderPositionIds(cb, allocator, config, @intCast(shape[0]), @intCast(shape[2]));
    defer if (positions) |ids| cb.free(ids);
    const key = plan_mod.key("whisper-encoder", &[_]usize{ @intCast(shape[0]), @intCast(shape[1]), @intCast(shape[2]) });
    const forward = Forward{ .allocator = allocator, .config = config, .features = features, .positions = positions, .shape = shape };
    const replay_inputs = [2]CT{ features, positions orelse features };
    // The options `runDetached(.hidden)` gives a converted architecture:
    // regions hidden, so the backend's rewrites fuse the forward (Metal's
    // planned encoder is 52 against 189 ms on small without them), and the
    // eager forward's row kernels.
    var options = plan_mod.convertedOptionsFor(cb);
    // Every encoder weight is dense, so the bias-free K projection takes
    // the resident slots too instead of a request copy per window.
    options.rewrites = plan_mod.rewrites.forConvertedDense(cb);
    // The features are a new tensor each request: named by first use.
    options.adopt_foreign = true;
    options.foreign_by_order = true;
    return plan_mod.runDetachedReplayable(cb.*, cache, key, options, Forward, forward, .{ .inputs = replay_inputs[0..if (positions != null) 2 else 1], .host = 0 });
}

fn ForwardOutput(comptime resident: bool) type {
    return if (resident) CT else []f32;
}

fn encoderForwardOutput(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    mel_features: CT,
    batch: usize,
    time_steps: usize,
    position_ids: ?CT,
) !CT {
    const d_model = config.d_model;
    const num_heads = config.encoder_attention_heads;
    const head_dim = config.encoderHeadDim();
    const ffn_dim = config.encoder_ffn_dim;
    // Context belongs to each audio row. A fixed buffer sized for flattened
    // positions accidentally rejected three or four ordinary 30-second rows.
    const enc_time = time_steps / 2 + time_steps % 2;
    const pos_ids = try rowPositionIds(allocator, batch, enc_time, config.max_source_positions);
    defer allocator.free(pos_ids);
    const total = pos_ids.len;

    var fetcher = WeightFetcher{ .cb = cb, .allocator = allocator, .prefix = "model.encoder.layers" };
    defer fetcher.release(cb);
    var buf: [256]u8 = undefined;

    // The caller hands mel features as a host tensor; move them once.
    const mel_device = try cb.ensureDeviceResident(mel_features);
    defer if (mel_device) |t| cb.free(t);
    const mel = mel_device orelse mel_features;

    // 1. Conv1d frontend: [batch, num_mel_bins, time] -> [batch, d_model, enc_time].
    // Preferred route: unfold on the device and run each conv as one dense
    // matmul, which also leaves the result in token-row order so no
    // transpose is needed. Falls back to the direct conv kernels.
    const conv1_w = try fetcher.fetch("model.encoder.conv1.weight");
    const conv1_b = try fetcher.fetch("model.encoder.conv1.bias");
    const conv2_w = try fetcher.fetch("model.encoder.conv2.weight");
    const conv2_b = try fetcher.fetch("model.encoder.conv2.bias");
    var hidden: CT = undefined;
    var hidden_live = false;
    if (try convViaIm2col(cb, conv1_w, conv1_b, mel, batch, config.num_mel_bins, d_model, time_steps, 3, 1, 1, false)) |conv1_out| {
        defer cb.free(conv1_out);
        const conv1_act = try cb.gelu(conv1_out);
        defer cb.free(conv1_act);
        if (try convViaIm2col(cb, conv2_w, conv2_b, conv1_act, batch, d_model, d_model, time_steps, 3, 2, 1, true)) |conv2_out| {
            defer cb.free(conv2_out);
            hidden = try cb.gelu(conv2_out);
            hidden_live = true;
        } else {
            // Back to the channel-major kernels for the second conv.
            const rows_shape = [_]i64{ @intCast(batch), @intCast(time_steps), @intCast(d_model) };
            const perm = [_]u8{ 0, 2, 1 };
            const channel_major = try cb.primTranspose(conv1_act, &perm, &rows_shape);
            defer cb.free(channel_major);
            const conv2_out = try cb.conv1d(channel_major, conv2_w, conv2_b, batch, d_model, d_model, time_steps, 3, 2, 1);
            defer cb.free(conv2_out);
            const conv2_act = try cb.gelu(conv2_out);
            defer cb.free(conv2_act);
            hidden = try timeMajorHidden(cb, allocator, conv2_act, batch, d_model, enc_time);
            hidden_live = true;
        }
    } else {
        const conv1_out = try cb.conv1d(mel, conv1_w, conv1_b, batch, config.num_mel_bins, d_model, time_steps, 3, 1, 1);
        defer cb.free(conv1_out);
        const conv1_act = try cb.gelu(conv1_out);
        defer cb.free(conv1_act);
        const conv2_out = try cb.conv1d(conv1_act, conv2_w, conv2_b, batch, d_model, d_model, time_steps, 3, 2, 1);
        defer cb.free(conv2_out);
        const conv2_act = try cb.gelu(conv2_out);
        defer cb.free(conv2_act);
        hidden = try timeMajorHidden(cb, allocator, conv2_act, batch, d_model, enc_time);
        hidden_live = true;
    }
    defer if (hidden_live) cb.free(hidden);

    const pos_w = try fetcher.fetch("model.encoder.embed_positions.weight");
    const pos_emb = (if (position_ids) |ids| try cb.embeddingLookupTensor(pos_w, ids, total, d_model) else null) orelse
        try cb.embeddingLookup(pos_w, pos_ids, total, d_model);
    defer cb.free(pos_emb);
    var stream = ResidualStream{ .sum = try cb.add(hidden, pos_emb) };
    defer stream.deinit(cb);
    cb.free(hidden);
    hidden_live = false;

    // 3. Encoder blocks.
    for (0..config.encoder_layers) |layer| {
        const w = EncoderLayerWeights{
            .self_ln = try fetcher.norm(layer, "self_attn_layer_norm", &buf),
            .q = try fetcher.linear(layer, "self_attn.q_proj", &buf),
            .k = try fetcher.linear(layer, "self_attn.k_proj", &buf),
            .v = try fetcher.linear(layer, "self_attn.v_proj", &buf),
            .o = try fetcher.linear(layer, "self_attn.out_proj", &buf),
            .ffn_ln = try fetcher.norm(layer, "final_layer_norm", &buf),
            .fc1 = try fetcher.linear(layer, "fc1", &buf),
            .fc2 = try fetcher.linear(layer, "fc2", &buf),
        };
        const normed = try stream.normalize(cb, w.self_ln, d_model, null);
        defer cb.free(normed);
        const residual = stream.sum;

        // One entry for Q, K and V over the shared input: a backend that
        // stages it once (CUDA's F16 projections) does so for all three.
        const proj = try cb.linearQkv(normed, w.q.w, w.q.b, w.k.w, w.k.b, w.v.w, w.v.b, total, d_model, d_model, d_model);
        defer {
            cb.free(proj.first);
            cb.free(proj.second);
            cb.free(proj.third);
        }
        // The shared unmasked route can use Metal flash for 64-wide heads.
        const attn_out = try cb.scaledDotProductAttentionUnmaskedTensorCore(proj.first, proj.second, proj.third, batch, enc_time, num_heads, head_dim);
        defer cb.free(attn_out);
        const projected = try w.o.apply(cb, attn_out, total, d_model, d_model);
        defer cb.free(projected);
        const after_attn = try addNorm(cb, projected, residual, w.ffn_ln, d_model, null);
        var after_attn_sum_live = true;
        defer if (after_attn_sum_live) cb.free(after_attn.sum);
        defer cb.free(after_attn.normed);

        // CUDA adds the bias and applies the GELU in one pass over the
        // projection (the same F32 arithmetic as the two passes).
        const fused_fc1 = if (cb.kind() == .cuda and w.fc1.b != null) try cb.linearGelu(after_attn.normed, w.fc1.w, w.fc1.b.?, total, d_model, ffn_dim) else null;
        const activated = fused_fc1 orelse activated: {
            const fc1_out = try w.fc1.apply(cb, after_attn.normed, total, d_model, ffn_dim);
            defer cb.free(fc1_out);
            break :activated try cb.gelu(fc1_out);
        };
        defer cb.free(activated);
        const fc2_out = try w.fc2.apply(cb, activated, total, ffn_dim, d_model);

        cb.free(stream.sum);
        stream.sum = after_attn.sum;
        after_attn_sum_live = false;
        stream.pending = fc2_out;
    }

    // 4. Final layer norm, then read the hidden states back.
    const final_ln = Norm{
        .w = try fetcher.fetch("model.encoder.layer_norm.weight"),
        .b = try fetcher.fetch("model.encoder.layer_norm.bias"),
    };
    return stream.normalize(cb, final_ln, d_model, null);
}

/// A 1-D convolution as im2col plus one dense linear over the backend's
/// matmul path. Output rows are `[batch * out_time, out_channels]`
/// (time-major). Null when the backend lacks the pieces.
fn convViaIm2col(
    cb: *const ComputeBackend,
    weight: CT,
    bias: CT,
    input: CT,
    batch: usize,
    in_channels: usize,
    out_channels: usize,
    time_steps: usize,
    kernel_size: usize,
    stride: usize,
    padding: usize,
    time_major: bool,
) !?CT {
    const availability = try cb.conv1dIm2colAvailability(&.{ .batch = batch, .channels = in_channels, .time = time_steps, .kernel = kernel_size, .stride = stride, .padding = padding, .time_major = time_major });
    const certified = availability orelse false;
    if (availability == false) return null;
    const cols = try cb.conv1dIm2col(input, batch, in_channels, time_steps, kernel_size, stride, padding, time_major) orelse {
        if (certified) return error.PreparedConvolutionCapabilityChanged;
        return null;
    };
    defer cb.free(cols);
    // Keep the unfolded rows resident through the stem.
    return try cb.linear(cols, weight, bias, batch * ((time_steps + 2 * padding - kernel_size) / stride + 1), in_channels * kernel_size, out_channels);
}

const EncoderLayerWeights = struct {
    self_ln: Norm,
    q: Linear,
    k: Linear,
    v: Linear,
    o: Linear,
    ffn_ln: Norm,
    fc1: Linear,
    fc2: Linear,
};

/// Run the Whisper decoder forward pass.
/// Returns logits: [batch * dec_seq * vocab_size] as f32.
/// The decoder over whole token prefixes with logits on the host, run
/// directly on `cb`. Callers run it through a plan (`plannedDecoderLogits`);
/// tests run it directly as the reference.
pub fn decoderForward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    decoder_input_ids: []const i64,
    encoder_hidden: CT,
    encoder_mask: []const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
) ![]f32 {
    return decoderForwardOutput(false, cb, allocator, config, decoder_input_ids, encoder_hidden, encoder_mask, batch, dec_seq, enc_seq);
}

pub fn decoderForwardTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    decoder_input_ids: []const i64,
    encoder_hidden: CT,
    encoder_mask: []const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
) !CT {
    return decoderForwardOutput(true, cb, allocator, config, decoder_input_ids, encoder_hidden, encoder_mask, batch, dec_seq, enc_seq);
}

/// The decoder over whole token prefixes (`decoderForwardTensor`) as a
/// forward of a plan from `cache`, one per shape: logits
/// `[batch * dec_seq * vocab_size]` on the host. `encoder_hidden` is the
/// caller's tensor on `cb` and enters the plan as a foreign input. It is the
/// raw decoder route of the session and the browser runtime. Null when the
/// forward needs an entry plans cannot represent.
pub fn plannedDecoderLogits(
    cb: *ComputeBackend,
    cache: *plan_mod.Cache,
    allocator: std.mem.Allocator,
    config: Config,
    decoder_input_ids: []const i64,
    encoder_hidden: CT,
    encoder_mask: []const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
) !?[]f32 {
    const Forward = struct {
        allocator: std.mem.Allocator,
        config: Config,
        ids: []const i64,
        encoder_hidden: CT,
        mask: []const i64,
        batch: usize,
        dec_seq: usize,
        enc_seq: usize,

        pub fn run(f: @This(), backend: *ComputeBackend) !CT {
            return decoderForwardTensor(backend, f.allocator, f.config, f.ids, f.encoder_hidden, f.mask, f.batch, f.dec_seq, f.enc_seq);
        }
    };
    const key = plan_mod.key("whisper-decoder-prefix", &.{ batch, dec_seq, enc_seq });
    var options = plan_mod.convertedOptionsFor(cb);
    options.adopt_foreign = true;
    options.foreign_by_order = true;
    const forward = Forward{ .allocator = allocator, .config = config, .ids = decoder_input_ids, .encoder_hidden = encoder_hidden, .mask = encoder_mask, .batch = batch, .dec_seq = dec_seq, .enc_seq = enc_seq };
    const logits = (try plan_mod.runDetachedWith(cb.*, cache, key, options, Forward, forward)) orelse return null;
    defer cb.free(logits);
    return try cb.toFloat32(logits, allocator);
}

/// Runtime learned positions for compiled incremental execution. The ordinary
/// full-prefix path uses the same body with row-local generated positions.
pub fn decoderForwardTensorAtPositions(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, ids: []const i64, positions: []const i64, encoder_hidden: CT, mask: []const i64, batch: usize, rows: usize, encoder_rows: usize) !CT {
    return decoderForwardOutputWithPositions(true, cb, allocator, config, ids, encoder_hidden, mask, batch, rows, encoder_rows, positions);
}

fn decoderForwardOutput(
    comptime resident: bool,
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    decoder_input_ids: []const i64,
    encoder_hidden: CT,
    encoder_mask: []const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
) !ForwardOutput(resident) {
    return decoderForwardOutputWithPositions(resident, cb, allocator, config, decoder_input_ids, encoder_hidden, encoder_mask, batch, dec_seq, enc_seq, null);
}

fn decoderForwardOutputWithPositions(
    comptime resident: bool,
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    decoder_input_ids: []const i64,
    encoder_hidden: CT,
    encoder_mask: []const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
    supplied_positions: ?[]const i64,
) !ForwardOutput(resident) {
    const d_model = config.d_model;
    const dec_total = try std.math.mul(usize, batch, dec_seq);
    if (batch == 0 or dec_seq == 0 or dec_seq > config.max_target_positions) return error.SequenceTooLong;

    // 1. Token embeddings
    const embed_w = try cb.getWeight("model.decoder.embed_tokens.weight");
    defer cb.free(embed_w);
    var hidden = try cb.embeddingLookup(embed_w, decoder_input_ids, dec_total, d_model);
    var hidden_live = true;
    defer if (hidden_live) cb.free(hidden);

    // 2. Learned position embeddings
    const owned_positions = if (supplied_positions == null) try rowPositionIds(allocator, batch, dec_seq, config.max_target_positions) else null;
    defer if (owned_positions) |values| allocator.free(values);
    const pos_ids = supplied_positions orelse owned_positions.?;
    if (pos_ids.len != dec_total) return error.InvalidInputShape;
    for (pos_ids) |position| if (position < 0 or position >= config.max_target_positions) return error.InvalidInputShape;

    const pos_w = try cb.getWeight("model.decoder.embed_positions.weight");
    defer cb.free(pos_w);
    const pos_emb = try cb.embeddingLookup(pos_w, pos_ids, dec_total, d_model);
    defer cb.free(pos_emb);

    const with_pos = try cb.add(hidden, pos_emb);
    cb.free(hidden);
    hidden = with_pos;

    var name_buf: [256]u8 = undefined;

    // 3. Decoder blocks
    for (0..config.decoder_layers) |layer| {
        const new_hidden = try decoderBlock(cb, config, hidden, encoder_hidden, encoder_mask, batch, dec_seq, enc_seq, layer, &name_buf);
        cb.free(hidden);
        hidden = new_hidden;
    }

    // 4. Final layer norm
    const ln_w = try cb.getWeight("model.decoder.layer_norm.weight");
    defer cb.free(ln_w);
    const ln_b = try cb.getWeight("model.decoder.layer_norm.bias");
    defer cb.free(ln_b);
    const normed = try cb.layerNorm(hidden, ln_w, ln_b, d_model, 1e-5);
    cb.free(hidden);
    hidden_live = false;
    defer cb.free(normed);

    // 5. LM head: project to vocab
    const lm_w = cb.getWeight("proj_out.weight") catch blk: {
        break :blk cb.getWeight("model.decoder.embed_tokens.weight") catch return error.MissingLMHead;
    };
    defer cb.free(lm_w);
    const logits = try cb.linearNoBias(normed, lm_w, dec_total, d_model, config.vocab_size);
    if (comptime resident) return logits;
    defer cb.free(logits);
    return cb.toFloat32(logits, allocator);
}

// --- Decoder block ---

fn decoderBlock(
    cb: *const ComputeBackend,
    config: Config,
    hidden: CT,
    encoder_hidden: CT,
    encoder_mask: []const i64,
    batch: usize,
    dec_seq: usize,
    enc_seq: usize,
    layer: usize,
    buf: *[256]u8,
) !CT {
    const d_model = config.d_model;
    const num_heads = config.decoder_attention_heads;
    const head_dim = config.decoderHeadDim();
    const ffn_dim = config.decoder_ffn_dim;
    const dec_total = batch * dec_seq;
    const enc_total = batch * enc_seq;

    // --- Causal self-attention sublayer ---
    const ln0_w = try getDecoderWeight(cb, layer, "self_attn_layer_norm.weight", buf);
    defer cb.free(ln0_w);
    const ln0_b = try getDecoderWeight(cb, layer, "self_attn_layer_norm.bias", buf);
    defer cb.free(ln0_b);
    const normed = try cb.layerNorm(hidden, ln0_w, ln0_b, d_model, 1e-5);
    defer cb.free(normed);

    const Q_self = try linearWithBias(cb, normed, layer, "decoder", "self_attn.q_proj", dec_total, d_model, d_model, buf);
    defer cb.free(Q_self);
    const K_self = try linearWithBias(cb, normed, layer, "decoder", "self_attn.k_proj", dec_total, d_model, d_model, buf);
    defer cb.free(K_self);
    const V_self = try linearWithBias(cb, normed, layer, "decoder", "self_attn.v_proj", dec_total, d_model, d_model, buf);
    defer cb.free(V_self);

    const self_attn = try cb.causalSelfAttention(Q_self, K_self, V_self, null, batch, dec_seq, num_heads, head_dim);
    defer cb.free(self_attn);

    const self_proj = try linearWithBias(cb, self_attn, layer, "decoder", "self_attn.out_proj", dec_total, d_model, d_model, buf);
    defer cb.free(self_proj);

    const self_res = try cb.add(self_proj, hidden);

    // --- Cross-attention sublayer ---
    const ln1_w = try getDecoderWeight(cb, layer, "encoder_attn_layer_norm.weight", buf);
    defer cb.free(ln1_w);
    const ln1_b = try getDecoderWeight(cb, layer, "encoder_attn_layer_norm.bias", buf);
    defer cb.free(ln1_b);
    const cross_normed = try cb.layerNorm(self_res, ln1_w, ln1_b, d_model, 1e-5);
    defer cb.free(cross_normed);

    const Q_cross = try linearWithBias(cb, cross_normed, layer, "decoder", "encoder_attn.q_proj", dec_total, d_model, d_model, buf);
    defer cb.free(Q_cross);
    const K_cross = try linearWithBias(cb, encoder_hidden, layer, "decoder", "encoder_attn.k_proj", enc_total, d_model, d_model, buf);
    defer cb.free(K_cross);
    const V_cross = try linearWithBias(cb, encoder_hidden, layer, "decoder", "encoder_attn.v_proj", enc_total, d_model, d_model, buf);
    defer cb.free(V_cross);

    const cross_attn = try cb.crossAttention(Q_cross, K_cross, V_cross, encoder_mask, batch, dec_seq, enc_seq, num_heads, head_dim);
    defer cb.free(cross_attn);

    const cross_proj = try linearWithBias(cb, cross_attn, layer, "decoder", "encoder_attn.out_proj", dec_total, d_model, d_model, buf);
    defer cb.free(cross_proj);

    const cross_res = try cb.add(cross_proj, self_res);
    cb.free(self_res);

    // --- FFN sublayer ---
    const ln2_w = try getDecoderWeight(cb, layer, "final_layer_norm.weight", buf);
    defer cb.free(ln2_w);
    const ln2_b = try getDecoderWeight(cb, layer, "final_layer_norm.bias", buf);
    defer cb.free(ln2_b);
    const ffn_normed = try cb.layerNorm(cross_res, ln2_w, ln2_b, d_model, 1e-5);
    defer cb.free(ffn_normed);

    const fc1_out = try linearWithBias(cb, ffn_normed, layer, "decoder", "fc1", dec_total, d_model, ffn_dim, buf);
    defer cb.free(fc1_out);
    const activated = try cb.gelu(fc1_out);
    defer cb.free(activated);
    const fc2_out = try linearWithBias(cb, activated, layer, "decoder", "fc2", dec_total, ffn_dim, d_model, buf);
    defer cb.free(fc2_out);

    const result = try cb.add(fc2_out, cross_res);
    cb.free(cross_res);

    return result;
}

// --- Weight helpers ---

fn linearWithBias(
    cb: *const ComputeBackend,
    input: CT,
    layer: usize,
    stack: []const u8,
    proj: []const u8,
    rows: usize,
    in_dim: u32,
    out_dim: u32,
    buf: *[256]u8,
) !CT {
    const prefix = if (std.mem.eql(u8, stack, "encoder")) "model.encoder.layers" else "model.decoder.layers";
    const w_name = std.fmt.bufPrint(buf, "{s}.{d}.{s}.weight", .{ prefix, layer, proj }) catch return error.NameTooLong;
    const w = try cb.getWeight(w_name);
    defer cb.free(w);
    const b_name = std.fmt.bufPrint(buf, "{s}.{d}.{s}.bias", .{ prefix, layer, proj }) catch return error.NameTooLong;
    const maybe_b = cb.getWeight(b_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => null,
        else => return err,
    };
    if (maybe_b) |b| {
        defer cb.free(b);
        return cb.linear(input, w, b, rows, in_dim, out_dim);
    }
    return cb.linearNoBias(input, w, rows, in_dim, out_dim);
}

fn getDecoderWeight(cb: *const ComputeBackend, layer: usize, suffix: []const u8, buf: *[256]u8) !CT {
    const name = std.fmt.bufPrint(buf, "model.decoder.layers.{d}.{s}", .{ layer, suffix }) catch return error.NameTooLong;
    return cb.getWeight(name);
}

// --- Incremental decoding ---

fn whisperMetalFramesEnabled() bool {
    return !platform.env.getenvBool("ANTFLY_WHISPER_METAL_DISABLE_FRAMES");
}

/// Every Whisper geometry publishes its projections as model slots and packs
/// its Q/K/V triples at load. What decides each slot is the provider: a
/// weight it cannot alias from the checkpoint, a pack its cache has no room
/// for, or a slot table that is full leaves that projection on the request.
pub fn metalPackedPrefillEnabled() bool {
    return whisperMetalFramesEnabled();
}

/// Layers a decoder frame encodes between hand-offs to the device.
/// `ANTFLY_WHISPER_METAL_STREAM_LAYERS` overrides it; 0 keeps each frame
/// whole until it is submitted.
fn whisperMetalStreamLayers() usize {
    const default_layers: usize = 2;
    const value = platform.env.getenv("ANTFLY_WHISPER_METAL_STREAM_LAYERS") orelse return default_layers;
    return std.fmt.parseInt(usize, value, 10) catch default_layers;
}

/// A pipelined decoder step leaves its frame running when it returns
/// (`ANTFLY_WHISPER_METAL_DISABLE_DEFERRED_ENCODER_WAIT=1` waits for it).
fn whisperMetalDeferEncoderWait() bool {
    return !platform.env.getenvBool("ANTFLY_WHISPER_METAL_DISABLE_DEFERRED_ENCODER_WAIT");
}

/// `ANTFLY_WHISPER_METAL_DISABLE_PARALLEL_ROW_KERNELS=1` keeps the ordered
/// one-row kernels in decoder frames.
pub fn whisperMetalParallelRowKernels() bool {
    return !platform.env.getenvBool("ANTFLY_WHISPER_METAL_DISABLE_PARALLEL_ROW_KERNELS");
}

pub const DecoderHostNormScope = if (@import("build_options").enable_metal) ?@import("../ops/metal_compute.zig").MetalCompute.HostVisibleLayerNormScope else void;

/// A decoder step's layer norms take request slots in host-visible storage,
/// as the encoder's do. A private slot is filled by a blit the caller waits
/// for, and the wait drains the open frame: a float16 checkpoint's prompt
/// made its 97 slots that way, one wait each, and spent 35 of its 50 ms
/// (large-v3) waiting. ANTFLY_WHISPER_METAL_DISABLE_DECODER_HOST_NORM_SLOTS=1
/// keeps private slots.
pub fn beginDecoderHostNormScope(cb: *const ComputeBackend) DecoderHostNormScope {
    if (comptime !@import("build_options").enable_metal) return {};
    if (platform.env.getenvBool("ANTFLY_WHISPER_METAL_DISABLE_DECODER_HOST_NORM_SLOTS")) return null;
    return @import("../ops/metal_compute.zig").MetalCompute.beginHostVisibleLayerNormScope(cb);
}

pub fn endDecoderHostNormScope(scope: DecoderHostNormScope) void {
    if (comptime !@import("build_options").enable_metal) return;
    if (scope) |value| value.deinit();
}

fn whisperMetalProfileEnabled() bool {
    return platform.env.getenvBool("ANTFLY_WHISPER_METAL_PROFILE");
}

/// Per-op GPU accounting for one decoder step, enabled with
/// ANTFLY_WHISPER_METAL_PROFILE=1. Each mark flushes the open frame so the
/// elapsed time attributes to the ops issued since the previous mark; it
/// serializes the step and is for diagnosis only.
const StepProfile = struct {
    const Bucket = enum {
        embed,
        self_norm,
        qkv,
        kv_append,
        self_attn,
        self_out,
        cross_norm_q,
        cross_attn,
        cross_out,
        ffn_norm,
        fc1,
        gelu,
        fc2,
        final_norm,
        lm_head,
        readback,
    };
    enabled: bool,
    frame_active: *bool,
    last_ns: u64 = 0,
    /// How many fused kernels the step used, to confirm the fast paths.
    fused_qkv: u32 = 0,
    fused_add_norm: u32 = 0,
    /// K/V projections written straight into the cache slabs (no copy).
    in_place_kv: u32 = 0,
    device_choice: bool = false,
    planned_scope: bool = false,
    /// ANTFLY_WHISPER_METAL_HOST_PROFILE=1: the marks do not flush, so each
    /// bucket is the host's time encoding its ops while the device runs.
    host_only: bool = false,
    totals: [std.enums.values(Bucket).len]u64 = @as([std.enums.values(Bucket).len]u64, @splat(0)),

    fn start(self: *StepProfile) void {
        if (self.enabled) self.last_ns = platform.time.monotonicNs();
    }

    fn mark(self: *StepProfile, cb: *const ComputeBackend, bucket: Bucket) void {
        if (!self.enabled) return;
        if (self.frame_active.* and !self.host_only) cb.decoderRuntimeFlushActiveFrame() catch {};
        const now = platform.time.monotonicNs();
        self.totals[@backingInt(bucket)] += now -| self.last_ns;
        self.last_ns = now;
    }

    fn report(self: *const StepProfile, step: usize, rows: usize) void {
        if (!self.enabled) return;
        std.debug.print("whisper_metal_step host_only={} position={d} rows={d} fused_qkv={d} fused_add_norm={d} in_place_kv={d} device_choice={} planned_scope={}", .{ self.host_only, step, rows, self.fused_qkv, self.fused_add_norm, self.in_place_kv, self.device_choice, self.planned_scope });
        for (std.enums.values(Bucket), 0..) |bucket, i| {
            std.debug.print(" {s}={d}us", .{ @tagName(bucket), self.totals[i] / std.time.ns_per_us });
        }
        std.debug.print("\n", .{});
    }
};

const Submission = @import("../execution/submission.zig").Scope;

/// Host-side accounting of one decoder construction, enabled with
/// ANTFLY_WHISPER_TRACE_SETUP=1. Each mark prints the time since the
/// previous one; diagnosis only.
pub const SetupTrace = struct {
    enabled: bool,
    last_ns: u64,

    pub fn begin() SetupTrace {
        const enabled = platform.env.getenvBool("ANTFLY_WHISPER_TRACE_SETUP");
        return .{ .enabled = enabled, .last_ns = if (enabled) platform.time.monotonicNs() else 0 };
    }

    pub fn mark(self: *SetupTrace, comptime label: []const u8) void {
        if (!self.enabled) return;
        const now = platform.time.monotonicNs();
        std.debug.print("whisper_setup: " ++ label ++ " us={d}\n", .{(now -| self.last_ns) / std.time.ns_per_us});
        self.last_ns = now;
    }
};

fn beginWhisperMetalFrame(cb: *const ComputeBackend, regime: ops.DecoderRuntimeFrameRegime, pipelined: bool, planned_compute: bool) !Submission {
    // Metal's decoder frames: a backend whose frames hold buffers until
    // submission. A plan's backend has no frames of its own.
    if (!cb.traits().frames_hold_buffers or cb.vtable.regions.commands.beginFrame == null or !whisperMetalFramesEnabled()) return .{ .backend = cb };
    return Submission.beginDecoder(cb, regime, pipelined, planned_compute);
}

/// Replace `tensor` with a device-resident copy when the backend can make
/// one; otherwise return it unchanged. Consumes `tensor`.
fn residentProjection(cb: *const ComputeBackend, tensor: CT) !CT {
    const resident = cb.ensureDeviceResident(tensor) catch |err| {
        cb.free(tensor);
        return err;
    };
    if (resident) |device| {
        cb.free(tensor);
        return device;
    }
    return tensor;
}

/// A projection with an optional bias.
pub const Linear = struct {
    w: CT,
    b: ?CT,

    fn apply(self: Linear, cb: *const ComputeBackend, input: CT, rows: usize, in_dim: usize, out_dim: usize) !CT {
        if (self.b) |b| return cb.linear(input, self.w, b, rows, in_dim, out_dim);
        return cb.linearNoBias(input, self.w, rows, in_dim, out_dim);
    }
};

pub const Norm = struct {
    w: CT,
    b: CT,

    fn apply(self: Norm, cb: *const ComputeBackend, input: CT, dim: usize) !CT {
        return cb.layerNorm(input, self.w, self.b, dim, 1e-5);
    }
};

/// Decoder weights resolved once per transcription. Fetching them per op
/// per token cost a name lookup and a handle churn each time, and on Metal
/// it kept the linear slot cache from being reused between steps.
pub const LayerWeights = struct {
    self_ln: Norm,
    q: Linear,
    k: Linear,
    v: Linear,
    o: Linear,
    cross_ln: Norm,
    cross_q: Linear,
    cross_o: Linear,
    ffn_ln: Norm,
    fc1: Linear,
    fc2: Linear,
};

pub const DecoderWeights = struct {
    embed: CT,
    positions: CT,
    final_ln: Norm,
    lm_head: CT,
    layers: []LayerWeights,
};

/// Collects every weight handle taken from the backend so they can be
/// released together, whatever partial state a failed load leaves behind.
/// The backend pointer is passed per call rather than stored: the cache
/// outlives the stack frame that built it, and its owner moves the backend.
const WeightFetcher = struct {
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    handles: std.ArrayListUnmanaged(CT) = .empty,
    /// Layer weight name prefix (`model.decoder.layers` or `model.encoder.layers`).
    prefix: []const u8 = "model.decoder.layers",

    fn lookup(self: *WeightFetcher, name: []const u8) !CT {
        return self.cb.getWeight(name);
    }

    fn record(self: *WeightFetcher, name: []const u8, tensor: CT) !CT {
        _ = name;
        errdefer self.cb.free(tensor);
        try self.handles.append(self.allocator, tensor);
        return tensor;
    }

    fn fetch(self: *WeightFetcher, name: []const u8) !CT {
        return self.record(name, try self.lookup(name));
    }

    fn fetchOptional(self: *WeightFetcher, name: []const u8) !?CT {
        const tensor = self.lookup(name) catch |err| switch (err) {
            error.MissingWeight, error.WeightNotFound => return null,
            else => return err,
        };
        return try self.record(name, tensor);
    }

    fn linear(self: *WeightFetcher, layer: usize, proj: []const u8, buf: *[256]u8) !Linear {
        const w_name = std.fmt.bufPrint(buf, "{s}.{d}.{s}.weight", .{ self.prefix, layer, proj }) catch return error.NameTooLong;
        const w = try self.fetch(w_name);
        const b_name = std.fmt.bufPrint(buf, "{s}.{d}.{s}.bias", .{ self.prefix, layer, proj }) catch return error.NameTooLong;
        const b = try self.fetchOptional(b_name);
        return .{ .w = w, .b = b };
    }

    fn norm(self: *WeightFetcher, layer: usize, name: []const u8, buf: *[256]u8) !Norm {
        const w_name = std.fmt.bufPrint(buf, "{s}.{d}.{s}.weight", .{ self.prefix, layer, name }) catch return error.NameTooLong;
        const w = try self.fetch(w_name);
        const b_name = std.fmt.bufPrint(buf, "{s}.{d}.{s}.bias", .{ self.prefix, layer, name }) catch return error.NameTooLong;
        const b = try self.fetch(b_name);
        return .{ .w = w, .b = b };
    }

    fn release(self: *WeightFetcher, cb: *const ComputeBackend) void {
        for (self.handles.items) |tensor| cb.free(tensor);
        self.handles.deinit(self.allocator);
        self.cb = undefined;
    }
};

/// Per-transcription decoder state. Cross-attention keys and values are
/// projected from the encoder output once per layer; self-attention keys
/// and values grow by one row per generated token. Without this, every
/// decode step re-ran the decoder over the whole prefix and re-projected
/// all encoder positions, which made decoding quadratic and dominated
/// transcription latency.
///
/// On backends that can hand out uninitialized device slabs, the self
/// cache is preallocated to `max_target_positions` rows per layer and each
/// token is blitted into place, so the cache never reallocates and the
/// attention kernel reads a zero-copy view of the live prefix. Elsewhere the
/// cache grows by concatenation.
/// Canonical allocation geometry shared by cache construction and admission.
/// Prepared destinations and self-cache slabs use F32. Opaque preparation keeps
/// the existing model/static workspace floor until its selected-route bound is
/// available. No private cache is mislabeled as a published output tensor.
pub const CacheGeometry = struct {
    layers: usize,
    width: usize,
    encoder_rows: usize,
    capacity: usize,
    cross_tensor_bytes: usize,
    self_tensor_bytes: usize,
    known_metadata_bytes: usize,

    pub fn init(config: Config, encoder_rows: usize) !CacheGeometry {
        const mul = cacheMul;
        const width: usize = config.d_model;
        const capacity = @max(@as(usize, 1), config.max_target_positions);
        if (encoder_rows == 0 or width == 0) return error.InvalidInputShape;
        const cross_bytes = try mul(usize, try mul(usize, encoder_rows, width), @sizeOf(f32));
        const self_bytes = try mul(usize, try mul(usize, capacity, width), @sizeOf(f32));
        const vectors = try mul(usize, config.decoder_layers, @sizeOf(DecodeCache.LayerCache) + @sizeOf(LayerWeights));
        return .{ .layers = config.decoder_layers, .width = width, .encoder_rows = encoder_rows, .capacity = capacity, .cross_tensor_bytes = cross_bytes, .self_tensor_bytes = self_bytes, .known_metadata_bytes = vectors };
    }

    pub fn cacheAmounts(self: CacheGeometry, cb: *const ComputeBackend) !@import("../runtime/tier/memory.zig").AdmissionAmounts {
        return self.cacheAmountsWithCrossPair(cb, if (self.layers == 0) null else try CachePair.reservation(cb, self.cross_tensor_bytes));
    }

    pub fn eagerCacheAmounts(self: CacheGeometry, cb: *const ComputeBackend) !@import("../runtime/tier/memory.zig").AdmissionAmounts {
        const pair = if (self.layers != 0) if (cb.vtable.regions.sequence_projection.crossKvPairReservationBytes) |query|
            try query(cb.ptr, self.cross_tensor_bytes / @sizeOf(f32))
        else
            null else null;
        return self.cacheAmountsWithCrossPair(cb, pair);
    }

    fn cacheReservationBytes(cb: *const ComputeBackend, bytes: usize) !usize {
        const reserved = if (cb.vtable.kernels) |table| if (table.physical_storage_policy != null)
            try ops.physical_storage.reservationBytes(cb.*, .{ .byte_size = bytes })
        else
            bytes else bytes;
        if (reserved < bytes) return error.InvalidPhysicalStorageReservation;
        return reserved;
    }

    fn cacheAmountsWithCrossPair(self: CacheGeometry, cb: *const ComputeBackend, prepared_pair: ?usize) !@import("../runtime/tier/memory.zig").AdmissionAmounts {
        if (self.layers == 0) return .{ .host_scratch_bytes = self.known_metadata_bytes };
        const cross_pair = prepared_pair orelse try cacheMul(usize, 2, try cacheReservationBytes(cb, self.cross_tensor_bytes));
        const self_pair = try CachePair.reservation(cb, self.self_tensor_bytes);
        const bytes = try cacheMul(usize, self.layers, try cacheAdd(usize, cross_pair, self_pair));
        var result = @import("../runtime/tier/memory.zig").AdmissionAmounts{ .host_scratch_bytes = self.known_metadata_bytes };
        switch (cb.kind()) {
            .native => result.host_kv_bytes = bytes,
            .metal, .cuda => result.backend_kv_bytes = bytes,
            .pjrt, .wasm, .webgpu, .graph => return error.UnsupportedIncrementalDecoderBackend,
        }
        return result;
    }

    pub fn workspaceBytes(self: CacheGeometry, config: Config, initial_rows: usize) !usize {
        const mul = cacheMul;
        const add = cacheAdd;
        const keys = @max(self.encoder_rows, self.capacity);
        const attention = try mul(usize, try mul(usize, keys, config.decoder_attention_heads), 3);
        const activations = try add(usize, try mul(usize, self.width, 6), try mul(usize, config.decoder_ffn_dim, 3));
        const context = try mul(usize, try mul(usize, keys, self.width), 6);
        const constructor = try mul(usize, try mul(usize, self.encoder_rows, self.width), 6);
        const head = try add(usize, self.width, config.vocab_size);
        const decode_peak = @max(constructor, head, attention, activations, context);
        if (initial_rows <= 1) return mul(usize, decode_peak, @sizeOf(f32));

        // Initial self-attention has no preceding keys. Cross-attention
        // sees the encoder rows. The logits head consumes only the last row.
        const prefill_keys = @max(initial_rows, self.encoder_rows);
        const prefill_attention = try mul(usize, try mul(usize, try mul(usize, initial_rows, prefill_keys), config.decoder_attention_heads), 3);
        const prefill_activations = try mul(usize, initial_rows, activations);
        return mul(usize, @max(decode_peak, prefill_attention, prefill_activations), @sizeOf(f32));
    }

    /// Largest initial causal block covered by the reservation taken before
    /// entering the provider. Remaining rows use the admitted decode schedule.
    pub fn admittedPrefix(self: CacheGeometry, config: Config, requested: usize, budget: usize) !usize {
        if (try self.workspaceBytes(config, requested) <= budget) return requested;
        if (try self.workspaceBytes(config, 1) > budget) return error.ResourceLimitExceeded;
        var low: usize = 1;
        var high = requested;
        while (high - low > 1) {
            const middle = low + (high - low) / 2;
            if (try self.workspaceBytes(config, middle) <= budget) low = middle else high = middle;
        }
        return low;
    }
};

/// K and V have identical lifetimes. Their shaped handles each retain the
/// bank, including when a row view survives the handle that produced it.
const CachePair = struct {
    fn request(cb: *const ComputeBackend, plane_bytes: usize) ?ops.physical_storage.Request {
        switch (cb.kind()) {
            .native, .metal, .cuda => {},
            else => return null,
        }
        const kernels = cb.vtable.kernels orelse return null;
        if (!kernels.accepts(cb.vtable) or kernels.physical_storage_policy == null or kernels.physicalTensorView == null) return null;
        return ops.physical_storage.KvPair.request(plane_bytes);
    }

    fn reservation(cb: *const ComputeBackend, plane_bytes: usize) !usize {
        if (request(cb, plane_bytes)) |pair| return ops.physical_storage.reservationBytes(cb.*, pair);
        return cacheMul(usize, 2, try CacheGeometry.cacheReservationBytes(cb, plane_bytes));
    }

    fn allocate(cb: *const ComputeBackend, allocator: std.mem.Allocator, shape: [2]i32, plane_bytes: usize) !?ops.physical_storage.KvPair {
        if (request(cb, plane_bytes)) |pair| return ops.physical_storage.KvPair.allocate(allocator, cb.*, &shape, .f32, pair);
        return allocateF32(cb, shape);
    }

    fn allocateF32(cb: *const ComputeBackend, shape: [2]i32) !?ops.physical_storage.KvPair {
        const k = (try cb.allocUninitF32Shape(&shape)) orelse return null;
        errdefer cb.free(k);
        const v = (try cb.allocUninitF32Shape(&shape)) orelse {
            cb.free(k);
            return null;
        };
        return .{ .k = k, .v = v };
    }
};

fn cacheMul(comptime T: type, left: T, right: T) !T {
    return std.math.mul(T, left, right) catch error.ResourceLimitExceeded;
}
fn cacheAdd(comptime T: type, left: T, right: T) !T {
    return std.math.add(T, left, right) catch error.ResourceLimitExceeded;
}

/// Cold retained weight inputs for one request. No encoder projection or KV
/// mutation happens here; the same actual backend must consume this owner.
pub const PreparedDecoderWeights = struct {
    allocator: std.mem.Allocator,
    backend: ComputeBackend,
    weights: DecoderWeights,
    fetcher: WeightFetcher,
    cross: ?[]Cross,
    // Captured by the original lookup, never inferred from a later witness.
    lm_head_source: enum { projection, tied_embedding } = .projection,

    pub const Cross = struct {
        k: Linear,
        v: Linear,
    };

    fn ensureQkvSlots(cb: *const ComputeBackend, projections: [3]Linear, width: usize, model_slot: ops.DecoderRuntimeEnsureLinearSlotRequest.ModelSlot) !?[3]usize {
        var slots: [3]usize = undefined;
        for (projections, 0..) |projection, index| {
            const slot = (try cb.decoderRuntimeEnsureLinearSlot(&.{ .weight = projection.w, .bias = projection.b, .in_dim = width, .out_dim = width, .model_slot = model_slot })) orelse return null;
            if (std.mem.indexOfScalar(usize, slots[0..index], slot) != null) return null;
            slots[index] = slot;
        }
        return slots;
    }

    pub fn prepareModelQkvSlots(cb: *const ComputeBackend, allocator: std.mem.Allocator, width: usize, groups: [][3]usize) !usize {
        var fetcher = WeightFetcher{ .cb = cb, .allocator = allocator };
        defer fetcher.release(cb);
        var name: [256]u8 = undefined;
        var count: usize = 0;
        for (0..groups.len) |layer| {
            const projections = [3]Linear{
                try fetcher.linear(layer, "self_attn.q_proj", &name),
                try fetcher.linear(layer, "self_attn.k_proj", &name),
                try fetcher.linear(layer, "self_attn.v_proj", &name),
            };
            const exact = beginExactF16DecoderScope(cb);
            defer endExactF16DecoderScope(exact);
            groups[count] = (try ensureQkvSlots(cb, projections, width, .publish)) orelse break;
            count += 1;
        }
        return count;
    }

    const ExactF16DecoderScope = if (@import("build_options").enable_metal) ?@import("../ops/metal_compute.zig").MetalCompute.ExactF16LinearScope else void;

    /// A decode step reads every decoder projection once per token and is
    /// bound by the bytes it reads. A checkpoint whose weights are exact F16
    /// values (the released Whisper checkpoints are) is published at half the
    /// bytes with unchanged results. ANTFLY_WHISPER_METAL_DISABLE_EXACT_F16_DECODER=1
    /// keeps F32 slots. The self Q/K/V slots are half too: the planned step
    /// projects Q/K/V through the same row kernels as every other slot. The
    /// cross K/V slots stay F32 (see `prepareModelScheduleSlots`).
    fn beginExactF16DecoderScope(cb: *const ComputeBackend) ExactF16DecoderScope {
        if (comptime !@import("build_options").enable_metal) return {};
        if (platform.env.getenvBool("ANTFLY_WHISPER_METAL_DISABLE_EXACT_F16_DECODER")) return null;
        return @import("../ops/metal_compute.zig").MetalCompute.beginExactF16LinearScope(cb);
    }

    fn endExactF16DecoderScope(scope: ExactF16DecoderScope) void {
        if (comptime !@import("build_options").enable_metal) return;
        if (scope) |active| active.deinit();
    }

    /// Publish the decode schedule's remaining projections (attention
    /// outputs, cross Q/K/V, the FFN pair and the token head) as model slots,
    /// so a request aliases them instead of copying the decoder's weights
    /// into request slots for every audio window. A projection the model
    /// cache declines stays a request slot. Returns the number published.
    pub fn prepareModelScheduleSlots(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config) !usize {
        var fetcher = WeightFetcher{ .cb = cb, .allocator = allocator };
        defer fetcher.release(cb);
        var name: [256]u8 = undefined;
        const width = config.d_model;
        var count: usize = 0;
        for (0..config.decoder_layers) |layer| {
            {
                const exact = beginExactF16DecoderScope(cb);
                defer endExactF16DecoderScope(exact);
                for ([_][]const u8{ "self_attn.out_proj", "encoder_attn.q_proj", "encoder_attn.out_proj" }) |suffix| {
                    if (!try prepareScheduleLinear(cb, try fetcher.linear(layer, suffix, &name), width, width, .publish)) return count;
                    count += 1;
                }
            }
            // The cross K/V projections run once per window over every
            // encoder row and never on a single decode row. They stay F32,
            // read from the checkpoint's mapping: an exact F16 copy would be
            // resident memory the mapped slot does not cost (measured on
            // medium: 100 MB more peak), for a projection that runs once a
            // window.
            const many_rows = !platform.env.getenvBool("ANTFLY_WHISPER_METAL_DISABLE_CROSS_KV_MATRIX_PRODUCT");
            for ([_][]const u8{ "encoder_attn.k_proj", "encoder_attn.v_proj" }) |suffix| {
                const linear = try fetcher.linear(layer, suffix, &name);
                if ((try cb.decoderRuntimeEnsureLinearSlot(&.{ .weight = linear.w, .bias = linear.b, .in_dim = width, .out_dim = width, .model_slot = .publish, .many_rows = many_rows })) == null) return count;
                count += 1;
            }
            const exact = beginExactF16DecoderScope(cb);
            defer endExactF16DecoderScope(exact);
            if (!try prepareScheduleLinear(cb, try fetcher.linear(layer, "fc1", &name), width, config.decoder_ffn_dim, .publish)) return count;
            if (!try prepareScheduleLinear(cb, try fetcher.linear(layer, "fc2", &name), config.decoder_ffn_dim, width, .publish)) return count + 1;
            count += 2;
        }
        const head = fetcher.fetch("proj_out.weight") catch |err| switch (err) {
            error.MissingWeight, error.WeightNotFound => try fetcher.fetch("model.decoder.embed_tokens.weight"),
            else => return err,
        };
        const exact = beginExactF16DecoderScope(cb);
        defer endExactF16DecoderScope(exact);
        if (try prepareScheduleLinear(cb, .{ .w = head, .b = null }, width, config.vocab_size, .publish)) count += 1;
        return count;
    }

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, resolve_cross: bool) !PreparedDecoderWeights {
        var fetcher = WeightFetcher{ .cb = cb, .allocator = allocator };
        errdefer fetcher.release(cb);
        var buf: [256]u8 = undefined;

        const layer_weights = try allocator.alloc(LayerWeights, config.decoder_layers);
        errdefer allocator.free(layer_weights);
        for (0..config.decoder_layers) |layer| {
            layer_weights[layer] = .{
                .self_ln = try fetcher.norm(layer, "self_attn_layer_norm", &buf),
                .q = try fetcher.linear(layer, "self_attn.q_proj", &buf),
                .k = try fetcher.linear(layer, "self_attn.k_proj", &buf),
                .v = try fetcher.linear(layer, "self_attn.v_proj", &buf),
                .o = try fetcher.linear(layer, "self_attn.out_proj", &buf),
                .cross_ln = try fetcher.norm(layer, "encoder_attn_layer_norm", &buf),
                .cross_q = try fetcher.linear(layer, "encoder_attn.q_proj", &buf),
                .cross_o = try fetcher.linear(layer, "encoder_attn.out_proj", &buf),
                .ffn_ln = try fetcher.norm(layer, "final_layer_norm", &buf),
                .fc1 = try fetcher.linear(layer, "fc1", &buf),
                .fc2 = try fetcher.linear(layer, "fc2", &buf),
            };
        }
        const embed = try fetcher.fetch("model.decoder.embed_tokens.weight");
        var lm_head_source: @FieldType(PreparedDecoderWeights, "lm_head_source") = .projection;
        const weights = DecoderWeights{
            .embed = embed,
            .positions = try fetcher.fetch("model.decoder.embed_positions.weight"),
            .final_ln = .{
                .w = try fetcher.fetch("model.decoder.layer_norm.weight"),
                .b = try fetcher.fetch("model.decoder.layer_norm.bias"),
            },
            .lm_head = fetcher.fetch("proj_out.weight") catch |err| switch (err) {
                error.MissingWeight, error.WeightNotFound => tied: {
                    lm_head_source = .tied_embedding;
                    break :tied embed;
                },
                else => return err,
            },
            .layers = layer_weights,
        };

        const cross = if (resolve_cross) try allocator.alloc(Cross, config.decoder_layers) else null;
        errdefer if (cross) |values| allocator.free(values);
        if (cross) |values| {
            for (values, 0..) |*entry, layer| entry.* = .{
                .k = try fetcher.linear(layer, "encoder_attn.k_proj", &buf),
                .v = try fetcher.linear(layer, "encoder_attn.v_proj", &buf),
            };
        }
        fetcher.cb = undefined;
        return .{ .allocator = allocator, .backend = cb.withoutSynchronousBorrows(), .weights = weights, .fetcher = fetcher, .cross = cross, .lm_head_source = lm_head_source };
    }

    fn prepareScheduleLinear(cb: *const ComputeBackend, linear: Linear, in_dim: usize, out_dim: usize, model_slot: ops.DecoderRuntimeEnsureLinearSlotRequest.ModelSlot) !bool {
        if ((try cb.decoderRuntimeEnsureLinearSlot(&.{ .weight = linear.w, .bias = linear.b, .in_dim = in_dim, .out_dim = out_dim, .model_slot = model_slot })) != null) return true;
        if (platform.env.getenvBool("ANTFLY_WHISPER_TRACE_SETUP")) std.debug.print("whisper_setup: no linear slot in={d} out={d} model_slot={s}\n", .{ in_dim, out_dim, @tagName(model_slot) });
        return false;
    }

    pub fn deinit(self: *PreparedDecoderWeights) void {
        self.fetcher.release(&self.backend);
        self.allocator.free(self.weights.layers);
        if (self.cross) |values| self.allocator.free(values);
        self.* = undefined;
    }
};

pub const DecodeCache = struct {
    allocator: std.mem.Allocator,
    layers: []LayerCache,
    weights: DecoderWeights,
    fetcher: WeightFetcher,
    /// Tokens already folded into the self-attention cache.
    positions: usize = 0,
    enc_seq: usize,
    /// All-ones mask covering `max_target_positions` cached keys.
    /// Rows per preallocated self-cache slab; 0 when the cache grows by
    /// concatenation instead.
    capacity: usize = 0,

    pub const LayerCache = struct {
        k_cross: CT,
        v_cross: CT,
        k_self: ?CT = null,
        v_self: ?CT = null,
    };

    pub fn init(
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        config: Config,
        encoder_hidden: CT,
        enc_seq: usize,
    ) !DecodeCache {
        _ = try CacheGeometry.init(config, enc_seq);
        var prepared = try PreparedDecoderWeights.init(cb, allocator, config, false);
        defer prepared.deinit();
        return initPrepared(cb, allocator, config, encoder_hidden, enc_seq, &prepared);
    }

    /// `init` with the cross-attention K/V projections run as a keyed
    /// forward of `plan`, the decoder's step plan over `cb`
    /// (`decoderPlanOptions`): the encoder output and the weights enter it
    /// as foreign tensors and the projections come back as `cb`'s tensors.
    pub fn initPlanned(plan: *plan_mod.PlanCompute, cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoder_hidden: CT, enc_seq: usize) !DecodeCache {
        _ = try CacheGeometry.init(config, enc_seq);
        var prepared = try PreparedDecoderWeights.init(cb, allocator, config, false);
        defer prepared.deinit();
        return initWith(cb, allocator, config, encoder_hidden, enc_seq, &prepared, plan);
    }

    /// Consumption is explicit: on error the caller still owns all cold weights.
    /// Numerical encoder projections remain at the original execution boundary.
    pub fn initPrepared(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoder_hidden: CT, enc_seq: usize, prepared: *PreparedDecoderWeights) !DecodeCache {
        return initWith(cb, allocator, config, encoder_hidden, enc_seq, prepared, null);
    }

    fn crossLinears(prepared: *PreparedDecoderWeights, cb: *const ComputeBackend, layer: usize) !PreparedDecoderWeights.Cross {
        if (prepared.cross) |values| return values[layer];
        prepared.fetcher.cb = cb;
        var buf: [256]u8 = undefined;
        return .{
            .k = try prepared.fetcher.linear(layer, "encoder_attn.k_proj", &buf),
            .v = try prepared.fetcher.linear(layer, "encoder_attn.v_proj", &buf),
        };
    }

    /// Every layer's cross K and V projection (`[2 * layers]`, K then V) as
    /// one forward of `plan`, handed back as `cb`'s tensors. A forward that
    /// diverged from its key's recording runs once more, unguided.
    fn crossThroughPlan(plan: *plan_mod.PlanCompute, cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoder_hidden: CT, enc_seq: usize, prepared: *PreparedDecoderWeights) ![]CT {
        const out = try allocator.alloc(CT, 2 * config.decoder_layers);
        errdefer allocator.free(out);
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            crossForward(plan, cb, config, encoder_hidden, enc_seq, prepared, out) catch |err| {
                if (err == error.PlanDiverged and attempt == 0) continue;
                return err;
            };
            return out;
        }
    }

    fn crossForward(plan: *plan_mod.PlanCompute, cb: *const ComputeBackend, config: Config, encoder_hidden: CT, enc_seq: usize, prepared: *PreparedDecoderWeights, out: []CT) !void {
        const d_model = config.d_model;
        var forward = plan.backend();
        forward.execution_control = cb.execution_control;
        var made: usize = 0;
        var detached: usize = 0;
        var open = true;
        plan.begin(plan_mod.key("whisper-cross", &.{enc_seq}));
        errdefer {
            for (out[0..detached]) |tensor| cb.free(tensor);
            for (out[detached..made]) |tensor| forward.free(tensor);
            if (open) plan.abandon();
        }
        for (0..config.decoder_layers) |layer| {
            try cb.checkExecutionControl();
            const cross = try crossLinears(prepared, cb, layer);
            out[made] = try cross.k.apply(&forward, encoder_hidden, enc_seq, d_model, d_model);
            made += 1;
            out[made] = try cross.v.apply(&forward, encoder_hidden, enc_seq, d_model, d_model);
            made += 1;
        }
        // The first detach runs every pending projection as one segment.
        for (out) |*tensor| {
            tensor.* = try plan.detach(tensor.*);
            detached += 1;
        }
        open = false;
        try plan.end();
    }

    fn initWith(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, encoder_hidden: CT, enc_seq: usize, prepared: *PreparedDecoderWeights, plan: ?*plan_mod.PlanCompute) !DecodeCache {
        try cb.checkExecutionControl();
        if (cb.ptr != prepared.backend.ptr or cb.vtable != prepared.backend.vtable or prepared.weights.layers.len != config.decoder_layers) return error.PreparedDecoderWeightOwnerChanged;
        const geometry = try CacheGeometry.init(config, enc_seq);
        const d_model = config.d_model;
        const weights = prepared.weights;
        const layers = try allocator.alloc(LayerCache, config.decoder_layers);
        var built: usize = 0;
        errdefer {
            for (layers[0..built]) |layer| {
                cb.free(layer.k_cross);
                cb.free(layer.v_cross);
                if (layer.k_self) |k| cb.free(k);
                if (layer.v_self) |v| cb.free(v);
            }
            allocator.free(layers);
        }
        // With a plan the projections run as one planned forward;
        // `consumed` of them have moved into `layers`.
        const planned: ?[]CT = if (plan) |active| try crossThroughPlan(active, cb, allocator, config, encoder_hidden, enc_seq, prepared) else null;
        var consumed: usize = 0;
        defer if (planned) |values| {
            for (values[consumed..]) |tensor| cb.free(tensor);
            allocator.free(values);
        };
        // The cross projections are one batched pass over the encoder
        // output; on Metal they share a single submission.
        var frame = try beginWhisperMetalFrame(cb, .prefill, false, false);
        errdefer frame.deinit();
        for (0..config.decoder_layers) |layer| {
            try cb.checkExecutionControl();
            const projected_k, const projected_v = if (planned) |values| pair: {
                consumed += 2;
                break :pair .{ values[2 * layer], values[2 * layer + 1] };
            } else pair: {
                const cross = try crossLinears(prepared, cb, layer);
                const k = try cross.k.apply(cb, encoder_hidden, enc_seq, d_model, d_model);
                errdefer cb.free(k);
                break :pair .{ k, try cross.v.apply(cb, encoder_hidden, enc_seq, d_model, d_model) };
            };
            // Every later step reads these from the device; keep them there
            // rather than re-uploading megabytes per layer per token.
            var k_cross = residentProjection(cb, projected_k) catch |err| {
                cb.free(projected_v);
                return err;
            };
            errdefer cb.free(k_cross);
            var v_cross = try residentProjection(cb, projected_v);
            errdefer cb.free(v_cross);
            // The half caches' split attention stages are for 64-wide heads.
            if (config.decoderHeadDim() == 64) {
                if (try cb.prepareCrossAttentionKv(k_cross, v_cross)) |converted| {
                    cb.free(k_cross);
                    cb.free(v_cross);
                    k_cross = converted.first;
                    v_cross = converted.second;
                }
            }
            layers[layer] = .{ .k_cross = k_cross, .v_cross = v_cross };
            built += 1;
        }
        try cb.checkExecutionControl();
        // Behind an encoder frame whose wait was deferred, hand the
        // projections over now: the device prepares their fresh destination
        // buffers while the encoder still runs.
        if (frame.owns and whisperMetalDeferEncoderWait() and pipelinedStreamAhead()) {
            setStreamAhead(cb, true);
            cb.decoderRuntimeStreamFrame();
            setStreamAhead(cb, false);
        }
        try frame.finish();

        // Preallocated self-cache slabs, when the backend supports them.
        var capacity: usize = 0;
        const slab_rows = geometry.capacity;
        if (slab_rows <= std.math.maxInt(i32) and d_model <= std.math.maxInt(i32)) {
            const shape = [_]i32{ @intCast(slab_rows), @intCast(d_model) };
            var all_allocated = true;
            for (layers) |*layer| {
                try cb.checkExecutionControl();
                const pair = (try CachePair.allocate(cb, allocator, shape, geometry.self_tensor_bytes)) orelse {
                    all_allocated = false;
                    break;
                };
                layer.k_self = pair.k;
                layer.v_self = pair.v;
            }
            if (all_allocated) {
                capacity = slab_rows;
            } else {
                for (layers) |*layer| {
                    if (layer.k_self) |k| cb.free(k);
                    if (layer.v_self) |v| cb.free(v);
                    layer.k_self = null;
                    layer.v_self = null;
                }
            }
        }

        try cb.checkExecutionControl();
        var fetcher = prepared.fetcher;
        prepared.fetcher.handles = .empty;
        prepared.weights.layers = &.{};
        fetcher.cb = undefined;
        return .{
            .allocator = allocator,
            .layers = layers,
            .weights = weights,
            .fetcher = fetcher,
            .enc_seq = enc_seq,
            .capacity = capacity,
        };
    }

    pub fn deinit(self: *DecodeCache, cb: *const ComputeBackend) void {
        self.deinitWithCleanup(cb, .{});
    }
    pub fn deinitWithCleanup(self: *DecodeCache, cb: *const ComputeBackend, current: @import("../execution/cleanup_context.zig").Context) void {
        _ = current;
        for (self.layers) |layer| {
            cb.free(layer.k_cross);
            cb.free(layer.v_cross);
            if (layer.k_self) |k| cb.free(k);
            if (layer.v_self) |v| cb.free(v);
        }
        self.allocator.free(self.layers);
        self.allocator.free(self.weights.layers);
        self.fetcher.release(cb);
        self.* = undefined;
    }

    pub fn preallocated(self: *const DecodeCache) bool {
        return self.capacity > 0;
    }
};

/// What a decoder step should produce for its last token.
pub const StepOutput = union(enum) {
    /// The full logits row on the host.
    logits,
    /// Nothing: the token only extends the cache (earlier tokens of a
    /// multi-token block).
    none,
    /// Whisper's constrained token choice and log-sum-exp terms computed on
    /// the device from the logits row, so only sixteen floats come back.
    stats: StatsRequest,
    /// Like `stats`, but the step is only encoded: the frame stays open
    /// for caller submission, the device chooses the token itself, and
    /// the caller collects the statistics.
    pipelined: PipelinedRequest,
};

pub const StatsRequest = struct {
    params: ops.WhisperLogitsParams,
    suppress: []const i32,
    /// The step is a plan forward: a choice the statistics tensor cannot
    /// make (a sampled draw) is written to the backend's statistics slot,
    /// which the caller reads once the plan has run (`.encoded`).
    planned: bool = false,
};

pub const PipelinedRequest = struct {
    params: ops.WhisperLogitsParams,
    suppress: []const i32,
    /// Embed the token a previous step left in this backend token slot
    /// instead of the host token (which is then a placeholder).
    device_token_slot: ?usize = null,
    /// The step is a plan forward: it has no frame of its own, and the
    /// plan hands its frame to the device when it ends.
    planned: bool = false,
};

pub const StepResult = union(enum) {
    logits: []f32,
    none,
    stats: ops.WhisperLogitsStatsRaw,
    /// The step is encoded in the open frame, waiting for caller submission.
    encoded,
};

/// Encode-ahead decoding: step p+1 is encoded while step p runs, with the
/// token chosen on the device. On its own this hides only the host encode;
/// together with stream-ahead (below) it removes the host turnaround between
/// tokens. `ANTFLY_WHISPER_DISABLE_PIPELINED_DECODE=1` restores the
/// synchronous step.
fn whisperPipelinedDecodeEnabled() bool {
    return !platform.env.getenvBool("ANTFLY_WHISPER_DISABLE_PIPELINED_DECODE");
}

/// A pipelined step is handed to the device as soon as it is encoded,
/// behind the step still running, so the device goes from one token to the
/// next without waiting for the host to collect the first.
/// `ANTFLY_WHISPER_DISABLE_PIPELINED_STREAM_AHEAD=1` holds each step until
/// the host has awaited its predecessor.
pub fn pipelinedStreamAhead() bool {
    return !platform.env.getenvBool("ANTFLY_WHISPER_DISABLE_PIPELINED_STREAM_AHEAD");
}

fn setStreamAhead(cb: *const ComputeBackend, enabled: bool) void {
    if (comptime !@import("build_options").enable_metal) return;
    @import("../ops/metal_compute.zig").MetalCompute.setFrameStreamAhead(cb, enabled);
}

fn pipelineTrace(comptime fmt: []const u8, args: anytype) void {
    if (platform.env.getenvBool("ANTFLY_WHISPER_TRACE_PIPELINE")) std.debug.print("whisper_pipeline: " ++ fmt ++ "\n", args);
}

/// Switch the backend into (or out of) pipelined decoding, where one step
/// runs on the device while the next is encoded. False when the backend
/// cannot pipeline; the cache must own preallocated slabs so no step
/// reallocates while another is in flight.
pub fn setPipelinedDecode(cb: *const ComputeBackend, cache: *const DecodeCache, enabled: bool) bool {
    if (!enabled) {
        setStreamAhead(cb, false);
        return cb.decoderRuntimeSetPipelinedFrames(false);
    }
    if (cb.kind() != .metal or !whisperMetalFramesEnabled() or !whisperPipelinedDecodeEnabled()) return false;
    if (!cache.preallocated() or whisperMetalProfileEnabled()) return false;
    if (!cb.decoderRuntimeSetPipelinedFrames(true)) return false;
    setStreamAhead(cb, pipelinedStreamAhead());
    return true;
}

/// Decode `tokens` at positions `[cache.positions, cache.positions + len)`.
/// With an empty cache the whole block runs in one causal pass (the decoder
/// prompt); afterwards tokens run one at a time against the cache. Only the
/// last token produces `output`; a `.stats` request falls back to `.logits`
/// when the backend cannot compute the statistics.
pub fn decoderStepCached(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    tokens: []const i64,
    cache: *DecodeCache,
    output: StepOutput,
) !StepResult {
    return decoderStepCachedWithWorkspace(cb, allocator, config, tokens, cache, output, null);
}

pub fn decoderStepCachedWithWorkspace(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, tokens: []const i64, cache: *DecodeCache, output: StepOutput, workspace: ?usize) !StepResult {
    if (tokens.len == 0) return error.InvalidInputShape;
    const end = @import("../execution/decoder_position.zig").appendEnd(cache.positions, tokens.len) catch return error.SequenceTooLong;
    if (end > config.max_target_positions) return error.SequenceTooLong;
    var index: usize = 0;
    if (cache.positions == 0) {
        if (output == .pipelined and tokens.len != 1) return error.UnsupportedOperation;
        const rows = if (workspace != null and tokens.len > 1)
            try (try CacheGeometry.init(config, cache.enc_seq)).admittedPrefix(config, tokens.len, workspace.?)
        else
            tokens.len;
        if (rows == tokens.len) return decodeBlockCached(cb, allocator, config, tokens, cache, output);
        _ = try decodeBlockCached(cb, allocator, config, tokens[0..rows], cache, .none);
        index = rows;
    }
    while (index + 1 < tokens.len) : (index += 1) {
        _ = try decodeBlockCached(cb, allocator, config, tokens[index .. index + 1], cache, .none);
    }
    return decodeBlockCached(cb, allocator, config, tokens[index..], cache, output);
}

/// Logits-only convenience for callers that always read the full row.
pub fn decoderStepCachedLogits(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    tokens: []const i64,
    cache: *DecodeCache,
) ![]f32 {
    return switch (try decoderStepCached(cb, allocator, config, tokens, cache, .logits)) {
        .logits => |row| row,
        else => error.InvalidInputShape,
    };
}

/// The model plan cache's name for a Whisper decoder's step plan.
pub fn decoderPlanKey() u64 {
    return plan_mod.key("whisper-decoder", &.{});
}

/// The options a decoder's step plan is made with: the cache and the
/// weights stay on the wrapped backend and enter the plan as foreign
/// tensors.
pub fn decoderPlanOptions(cb: *const ComputeBackend) plan_mod.Options {
    var options = plan_mod.optionsFor(cb);
    options.adopt_foreign = true;
    return options;
}

/// `decoderStepCachedWithWorkspace` as a keyed forward of `plan`, a plan over
/// `cb` (`decoderPlanOptions`): the cache writes, attention and projections
/// are deferred into segments up to the logits readback. The cache must be
/// preallocated. A failed step wrote only the rows a rerun writes again.
/// A pipelined step encodes into the frame the caller opened.
pub fn plannedStepCached(
    plan: *plan_mod.PlanCompute,
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    tokens: []const i64,
    cache: *DecodeCache,
    output: StepOutput,
    workspace: ?usize,
) !StepResult {
    if (!cache.preallocated()) return error.PlanUnsupportedOp;
    var forward = plan.backend();
    forward.execution_control = cb.execution_control;
    // One plan per step width and kind of choice: the cache position and
    // live length vary from step to step as inputs, not as part of the
    // key. The choice's fixed operands (how many ids are suppressed,
    // whether the no-speech probe is read) change only at the first
    // free token, which gets its own plan instead of re-recording the
    // steady one.
    // A pipelined step embeds the token a previous step left in one of
    // two device slots, alternating: one plan per slot. A device-drawn
    // (sampled) choice records other calls than a greedy one.
    const choice: [4]usize = switch (output) {
        .stats => |request| .{ 1 + @as(usize, request.params.suppress_count), request.params.probe_id, request.params.ts_begin, @intFromBool(request.params.mode != 0) },
        .pipelined => |request| .{ 1 + @as(usize, request.params.suppress_count), request.params.probe_id, request.params.ts_begin, if (request.device_token_slot) |slot| 2 + slot else 1 },
        else => .{ 0, 0, 0, 0 },
    };
    const key = plan_mod.key("whisper-step", &.{ tokens.len, choice[0], choice[1], choice[2], choice[3] });
    var step_output = output;
    switch (step_output) {
        .pipelined => |*request| request.planned = true,
        .stats => |*request| request.planned = true,
        else => {},
    }
    // A forward that diverged from its key's recording (a backend that
    // declined a call it answered before) runs once more, unguided: the
    // rows it wrote are the rows the rerun writes again.
    const start_positions = cache.positions;
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        cache.positions = start_positions;
        // A single token after the prompt is a decode step: the backend
        // reads its cache row and live length from the device, so one
        // recording relaunches for every step.
        if (tokens.len == 1 and start_positions != 0)
            plan.beginStep(key, start_positions, start_positions + 1)
        else
            plan.beginDynamic(key, &.{ start_positions, start_positions + tokens.len });
        const value = decoderStepCachedWithWorkspace(&forward, allocator, config, tokens, cache, step_output, workspace) catch |err| {
            plan.abandon();
            if (err == error.PlanDiverged and output != .pipelined and attempt == 0) continue;
            // A pipelined step the backend could not encode fails as a
            // declined lookahead does.
            if (output == .pipelined and err == error.PlanDiverged) return error.UnsupportedOperation;
            return err;
        };
        plan.end() catch |err| {
            if (value == .logits) allocator.free(value.logits);
            if (err == error.PlanDiverged and output != .pipelined and attempt == 0) continue;
            // A choice the backend declined when its write ran fails the
            // step as a declined choice does.
            if (output == .pipelined and err == error.PlanDiverged) return error.UnsupportedOperation;
            return err;
        };
        return value;
    }
}

/// The pre-norm residual stream between sublayers. `pending` holds a
/// sublayer output whose addition into `sum` has not happened yet, so the
/// next layer norm can fold the add into its own kernel.
const ResidualStream = struct {
    sum: CT,
    pending: ?CT = null,

    /// Fold any pending output into the stream and return its normalized
    /// view. The caller owns the returned tensor.
    fn normalize(self: *ResidualStream, cb: *const ComputeBackend, norm: Norm, dim: usize, profile: ?*StepProfile) !CT {
        const pending = self.pending orelse return stepNorm(cb, profile, norm, self.sum, dim);
        const pair = try addNorm(cb, pending, self.sum, norm, dim, profile);
        stepRelease(cb, profile, pending);
        stepRelease(cb, profile, self.sum);
        self.pending = null;
        self.sum = pair.sum;
        return pair.normed;
    }

    pub fn deinit(self: *ResidualStream, cb: *const ComputeBackend) void {
        if (self.pending) |p| cb.free(p);
        cb.free(self.sum);
        self.* = undefined;
    }
};

const AddNormPair = struct {
    sum: CT,
    normed: CT,
};

/// `sum = a + b` and `normed = norm(sum)`, fused when the backend offers
/// it. Neither input is consumed.
fn stepRelease(cb: *const ComputeBackend, profile: ?*StepProfile, value: CT) void {
    _ = profile;
    cb.free(value);
}
fn stepLinear(cb: *const ComputeBackend, profile: ?*StepProfile, value: Linear, input: CT, rows: usize, width: usize, out: usize) !CT {
    _ = profile;
    return value.apply(cb, input, rows, width, out);
}
fn stepNorm(cb: *const ComputeBackend, profile: ?*StepProfile, value: Norm, input: CT, width: usize) !CT {
    _ = profile;
    return value.apply(cb, input, width);
}
fn stepAdd(cb: *const ComputeBackend, profile: ?*StepProfile, a: CT, b: CT) !CT {
    _ = profile;
    return cb.add(a, b);
}

/// Rows of `weight` for `ids`, gathered on the device from uploaded ids
/// where the backend can (`embeddingLookupTensor`): the upload runs ahead of
/// a plan segment, so the segment holds no host copy and can be captured.
/// Otherwise the ids go with the lookup.
fn deviceLookup(cb: *const ComputeBackend, weight: CT, ids: []const i64, rows: usize, width: usize) !CT {
    var narrow: [64]i32 = undefined;
    if (cb.vtable.embeddingLookupTensor != null and ids.len == rows and rows <= narrow.len) {
        for (narrow[0..rows], ids) |*out, id| out.* = std.math.cast(i32, id) orelse return error.InvalidInputShape;
        if (try cb.fromInt32Shape(narrow[0..rows], &.{@intCast(rows)})) |device_ids| {
            defer cb.free(device_ids);
            if (try cb.embeddingLookupTensor(weight, device_ids, rows, width)) |rows_ct| return rows_ct;
        }
    }
    return cb.embeddingLookup(weight, ids, rows, width);
}

fn stepPrefix(cb: *const ComputeBackend, profile: *StepProfile, q: CT, k: CT, v: CT, live: usize, heads: usize, dim: usize) !CT {
    _ = profile;
    return cb.crossAttention(q, k, v, null, 1, 1, live, heads, dim);
}

fn stepCausal(cb: *const ComputeBackend, profile: *StepProfile, q: CT, k: CT, v: CT, rows: usize, heads: usize, dim: usize) !CT {
    _ = profile;
    return cb.causalSelfAttention(q, k, v, null, 1, rows, heads, dim);
}
fn stepCrossRows(cb: *const ComputeBackend, profile: *StepProfile, q: CT, k: CT, v: CT, rows: usize, keys: usize, heads: usize, dim: usize) !CT {
    _ = profile;
    return cb.crossAttention(q, k, v, null, 1, rows, keys, heads, dim);
}

fn addNorm(cb: *const ComputeBackend, a: CT, b: CT, norm: Norm, dim: usize, profile: ?*StepProfile) !AddNormPair {
    if (try cb.addLayerNormSum(a, b, norm.w, norm.b, dim, 1e-5)) |fused| {
        if (profile) |prof| prof.fused_add_norm += 1;
        return .{ .sum = fused.sum, .normed = fused.normed };
    }
    const sum = try stepAdd(cb, profile, a, b);
    errdefer stepRelease(cb, profile, sum);
    const normed = try stepNorm(cb, profile, norm, sum, dim);
    return .{ .sum = sum, .normed = normed };
}

fn decodeBlockCached(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    tokens: []const i64,
    cache: *DecodeCache,
    output: StepOutput,
) !StepResult {
    const d_model = config.d_model;
    const n = tokens.len;
    const start = cache.positions;
    std.debug.assert(start == 0 or n == 1);
    const weights = &cache.weights;

    // One submission for the whole step. Registered before any tensor so a
    // failure cancels the frame after the intermediates are released.
    // A pipelined step returns the active frame to the caller for submission.
    const pipelined = output == .pipelined;
    const planned_pipelined = pipelined and output.pipelined.planned;
    var frame = try beginWhisperMetalFrame(cb, if (start == 0) .prefill else .decode, pipelined and !planned_pipelined, true);
    errdefer frame.deinit();
    // The projections of a decoder frame take the kernels that spread one
    // input row over every SIMD group; the choice is made as each is encoded.
    const parallel_rows = frame.owns and whisperMetalParallelRowKernels();
    if (parallel_rows) cb.decoderRuntimeSetParallelRowKernels(true);
    defer if (parallel_rows) cb.decoderRuntimeSetParallelRowKernels(false);
    if (pipelined and ((!frame.owns and !planned_pipelined) or n != 1)) {
        pipelineTrace("step declined: frame_active={} tokens={d}", .{ frame.owns, n });
        return error.UnsupportedOperation;
    }
    const host_profile = platform.env.getenvBool("ANTFLY_WHISPER_METAL_HOST_PROFILE");
    var profile = StepProfile{ .enabled = frame.owns and !pipelined and (whisperMetalProfileEnabled() or host_profile), .frame_active = &frame.owns, .host_only = host_profile };
    const attend_to_cache = start != 0;
    profile.planned_scope = frame.planned_compute;
    profile.start();

    const device_token_slot: ?usize = if (pipelined) output.pipelined.device_token_slot else null;
    const embedded = if (device_token_slot) |slot| device: {
        const value = (try cb.embeddingLookupDeviceToken(weights.embed, slot, d_model)) orelse {
            pipelineTrace("step declined: device token embedding (slot {d})", .{slot});
            return error.UnsupportedOperation;
        };
        break :device value;
    } else try deviceLookup(cb, weights.embed, tokens, n, d_model);
    var embedded_live = true;
    defer if (embedded_live) stepRelease(cb, &profile, embedded);

    const pos_emb = pos: {
        // A decode step's position row without an index upload.
        if (n == 1) if (try cb.embeddingRow(weights.positions, start, d_model)) |row| break :pos row;
        var inline_ids: [32]i64 = undefined;
        const ids = if (n <= inline_ids.len) inline_ids[0..n] else try allocator.alloc(i64, n);
        defer if (n > inline_ids.len) allocator.free(ids);
        for (ids, start..) |*id, position| id.* = @intCast(position);
        break :pos try deviceLookup(cb, weights.positions, ids, n, d_model);
    };
    defer stepRelease(cb, &profile, pos_emb);
    var stream = ResidualStream{ .sum = try stepAdd(cb, &profile, embedded, pos_emb) };
    defer stream.deinit(cb);
    stepRelease(cb, &profile, embedded);
    embedded_live = false;
    profile.mark(cb, .embed);

    // Hand the device each group of layers as it is encoded: a frame held
    // back until the whole step is encoded leaves the GPU idle meanwhile,
    // and an idle Apple GPU clocks down.
    const stream_layers: usize = if (frame.owns and !pipelined and (!profile.enabled or profile.host_only)) whisperMetalStreamLayers() else 0;
    for (0..config.decoder_layers) |layer| {
        try decoderBlockCached(cb, allocator, config, &stream, &cache.layers[layer], &weights.layers[layer], cache, n, start, attend_to_cache, &profile);
        if (stream_layers != 0 and (layer + 1) % stream_layers == 0) cb.decoderRuntimeStreamFrame();
    }

    if (output == .none) {
        // Cache-only token: the residual stream is not needed past here.
        try frame.finish();
        cache.positions += n;
        return .none;
    }

    const normed = try stream.normalize(cb, weights.final_ln, d_model, &profile);
    var normed_live = true;
    defer if (normed_live) stepRelease(cb, &profile, normed);
    profile.mark(cb, .final_norm);

    // Only the last row feeds sampling; project it alone.
    const last_row = if (n == 1) normed else blk: {
        const row = try cb.sliceRows2D(allocator, normed, n - 1, 1, d_model);
        stepRelease(cb, &profile, normed);
        normed_live = false;
        break :blk row;
    };
    defer if (n != 1) stepRelease(cb, &profile, last_row);

    const logits = try stepLinear(cb, &profile, .{ .w = weights.lm_head, .b = null }, last_row, 1, d_model, config.vocab_size);
    defer stepRelease(cb, &profile, logits);
    profile.mark(cb, .lm_head);

    if (pipelined) {
        const request = output.pipelined;
        if (!try cb.whisperLogitsStatsEncode(logits, &request.params, request.suppress)) {
            pipelineTrace("step declined: stats encode", .{});
            return error.UnsupportedOperation;
        }
        // A plan forward goes to the device when the plan ends.
        if (planned_pipelined) return .encoded;
        // The frame stays open; the caller submits it once the previous
        // step has been awaited (the backend keeps one frame in flight).
        // Its commands go to the device now.
        if (pipelinedStreamAhead()) cb.decoderRuntimeStreamFrame();
        try frame.handoff();
        return .encoded;
    }
    if (output == .stats) {
        const request = output.stats;
        if (try encodeRowStats(cb, allocator, logits, &request)) |stats_ct| {
            defer cb.free(stats_ct);
            try frame.finish();
            if (try readRowStats(cb, allocator, stats_ct)) |stats| {
                profile.device_choice = true;
                profile.mark(cb, .readback);
                profile.report(start, n);
                cache.positions += n;
                return .{ .stats = stats };
            }
            // A non-finite row reads the logits, as the host oracle does.
            const result = try cb.toFloat32(logits, allocator);
            profile.mark(cb, .readback);
            profile.report(start, n);
            cache.positions += n;
            return .{ .logits = result };
        }
        if (request.planned and cb.vtable.encodeLogitsChoice != null) {
            if (try cb.whisperLogitsStatsEncode(logits, &request.params, request.suppress)) {
                try frame.finish();
                profile.device_choice = true;
                cache.positions += n;
                return .encoded;
            }
        }
        // The statistics are read from the backend's slot, which a plan's
        // backend does not offer: it reads the logits row instead.
        if (cb.vtable.regions.token_selection.readLogitsStats != null and try cb.whisperLogitsStatsEncode(logits, &request.params, request.suppress)) {
            try frame.finish();
            var stats: ops.WhisperLogitsStatsRaw = undefined;
            if (cb.whisperLogitsStatsRead(request.params.stats_slot, &stats)) {
                profile.device_choice = true;
                profile.mark(cb, .readback);
                profile.report(start, n);
                cache.positions += n;
                return .{ .stats = stats };
            }
        }
    }
    try frame.finish();
    const result = try cb.toFloat32(logits, allocator);
    profile.mark(cb, .readback);
    profile.report(start, n);
    cache.positions += n;
    return .{ .logits = result };
}

/// The step's choice statistics as a device tensor (`rowSelectionStats`):
/// the window and suppressed ids go up as one int32 tensor, so a planned
/// step records the choice with the rest of its calls and reads back
/// sixteen floats instead of the logits row. Null when the backend has no
/// such op or the request is not a plain greedy choice.
fn encodeRowStats(cb: *const ComputeBackend, allocator: std.mem.Allocator, logits: CT, request: *const StatsRequest) !?CT {
    if (cb.vtable.rowSelectionStats == null or request.params.mode != 0 or request.params.reserved != 0) return null;
    if (request.suppress.len != request.params.suppress_count) return error.InvalidInputShape;
    const words = try allocator.alloc(i32, 3 + request.suppress.len);
    defer allocator.free(words);
    const window = [3]u32{ request.params.text_allowed, request.params.ts_min, request.params.ts_max };
    for (words[0..3], window) |*out, value| out.* = std.math.cast(i32, value) orelse return null;
    @memcpy(words[3..], request.suppress);
    const device_words = (try cb.fromInt32Shape(words, &.{@intCast(words.len)})) orelse return null;
    defer cb.free(device_words);
    var params = request.params;
    params.mode = ops.whisper_logits_mode_device_window;
    return cb.rowSelectionStats(logits, device_words, &params);
}

fn readRowStats(cb: *const ComputeBackend, allocator: std.mem.Allocator, stats: CT) !?ops.WhisperLogitsStatsRaw {
    const values = try cb.toFloat32(stats, allocator);
    defer allocator.free(values);
    if (values.len != 16) return error.UnexpectedOutputShape;
    const raw: ops.WhisperLogitsStatsRaw = values[0..16].*;
    if (!@import("../ops/row_selection_stats.zig").completedFiniteResult(&raw)) return null;
    return raw;
}

/// Fold the freshly projected keys or values for `[start, start + dec_seq)`
/// into the layer's self cache and return the tensor covering every cached
/// row. With a preallocated slab the rows are blitted in place and the
/// result is a view the caller frees; otherwise the cache is regrown by
/// concatenation and the result is the cache tensor itself (not freed).
/// `fresh` is never consumed: the caller still owns it.
const CachedRows = struct {
    tensor: CT,
    owned_view: bool,
};

fn appendSelfCache(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    cache: *const DecodeCache,
    slot: *?CT,
    fresh: CT,
    start: usize,
    dec_seq: usize,
    d_model: usize,
    full_capacity: bool,
) !CachedRows {
    const total = start + dec_seq;
    if (cache.preallocated()) {
        const slab = slot.* orelse return error.InvalidInputShape;
        if (total > cache.capacity) return error.SequenceTooLong;
        // An in-place cache write, which a plan keeps as an ordered node.
        try cb.cacheWrite(slab, fresh, start, dec_seq, d_model);
        if (full_capacity) return .{ .tensor = slab, .owned_view = false };
        const view = try cb.sliceRows2D(allocator, slab, 0, total, d_model);
        return .{ .tensor = view, .owned_view = true };
    }
    const previous = slot.* orelse return error.InvalidInputShape;
    const grown = try cb.concatRows2D(allocator, previous, fresh, start, dec_seq, d_model);
    cb.free(previous);
    slot.* = grown;
    return .{ .tensor = grown, .owned_view = false };
}

const Projections = struct {
    q: CT,
    k: CT,
    v: CT,
    wrote_cache_banks: bool = false,
};

fn projectQkv(cb: *const ComputeBackend, w: *const LayerWeights, normed: CT, rows: usize, d_model: usize, profile: *StepProfile) !Projections {
    const q = try stepLinear(cb, profile, w.q, normed, rows, d_model, d_model);
    errdefer stepRelease(cb, profile, q);
    const k = try stepLinear(cb, profile, w.k, normed, rows, d_model, d_model);
    errdefer stepRelease(cb, profile, k);
    const v = try stepLinear(cb, profile, w.v, normed, rows, d_model, d_model);
    return .{ .q = q, .k = k, .v = v };
}

/// One decoder layer over the residual stream. On return the stream's
/// `sum` is the post-cross-attention residual and `pending` the FFN
/// output, so the next layer norm folds the final add into itself.
fn decoderBlockCached(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    stream: *ResidualStream,
    layer_cache: *DecodeCache.LayerCache,
    w: *const LayerWeights,
    cache: *const DecodeCache,
    dec_seq: usize,
    start: usize,
    attend_to_cache: bool,
    profile: *StepProfile,
) !void {
    const d_model = config.d_model;
    const num_heads = config.decoder_attention_heads;
    const head_dim = config.decoderHeadDim();
    const ffn_dim = config.decoder_ffn_dim;
    const total = start + dec_seq;

    // --- Causal self-attention against the cache ---
    const normed = try stream.normalize(cb, w.self_ln, d_model, profile);
    defer stepRelease(cb, profile, normed);
    const hidden = stream.sum;
    profile.mark(cb, .self_norm);

    // With a resident slab and prepared slots, K and V are projected
    // straight into their cache rows (one fused dispatch for a single token,
    // two multi-row linears for the prompt block), so the append is free and
    // no blit splits the command sequence.
    var proj: Projections = undefined;
    var in_place = false;
    const cache_row: ?@import("../ops/kernel_backend.zig").QkvCacheRow = if (cache.preallocated() and attend_to_cache and dec_seq == 1 and total <= cache.capacity)
        .{ .keys = layer_cache.k_self.?, .values = layer_cache.v_self.?, .position = start, .capacity = cache.capacity }
    else
        null;
    // One dispatch for the row's Q/K/V, K and V stored in their cache rows
    // (the backend's `qkvIntoCache`).
    if (cache_row) |row| {
        if (try cb.qkvIntoCache(&.{
            .input = normed,
            .q_weight = w.q.w,
            .q_bias = w.q.b,
            .k_weight = w.k.w,
            .k_bias = w.k.b,
            .v_weight = w.v.w,
            .v_bias = w.v.b,
            .keys = row.keys,
            .values = row.values,
            .in_dim = d_model,
            .out_dim = d_model,
        }, row.position)) |q| {
            proj = .{ .q = q, .k = row.keys, .v = row.values, .wrote_cache_banks = true };
            in_place = true;
            profile.fused_qkv += 1;
            profile.in_place_kv += 1;
        }
    }
    // A prompt block's rows the same way: K and V straight into their cache
    // rows, the causal attention over views of them.
    if (!in_place and !attend_to_cache and cache.preallocated() and total <= cache.capacity) {
        const keys = layer_cache.k_self.?;
        const values = layer_cache.v_self.?;
        if (try cb.qkvIntoCache(&.{
            .input = normed,
            .q_weight = w.q.w,
            .q_bias = w.q.b,
            .k_weight = w.k.w,
            .k_bias = w.k.b,
            .v_weight = w.v.w,
            .v_bias = w.v.b,
            .keys = keys,
            .values = values,
            .rows = dec_seq,
            .in_dim = d_model,
            .out_dim = d_model,
        }, start)) |q| {
            errdefer stepRelease(cb, profile, q);
            const k_view = try cb.sliceRows2D(allocator, keys, start, dec_seq, d_model);
            errdefer stepRelease(cb, profile, k_view);
            const v_view = try cb.sliceRows2D(allocator, values, start, dec_seq, d_model);
            proj = .{ .q = q, .k = k_view, .v = v_view };
            in_place = true;
            profile.fused_qkv += 1;
            profile.in_place_kv += 1;
        }
    }
    if (!in_place) {
        proj = try projectQkv(cb, w, normed, dec_seq, d_model, profile);
        in_place = proj.wrote_cache_banks;
    }
    var kv_consumed = proj.wrote_cache_banks;
    defer {
        stepRelease(cb, profile, proj.q);
        if (!kv_consumed) {
            stepRelease(cb, profile, proj.k);
            stepRelease(cb, profile, proj.v);
        }
    }
    profile.mark(cb, .qkv);

    var self_attn: CT = undefined;
    if (!attend_to_cache) {
        if (cache.preallocated()) {
            if (!in_place) {
                // Prefill attends over the projected rows directly. Copy
                // into the slabs for the next step without making views.
                _ = try appendSelfCache(cb, allocator, cache, &layer_cache.k_self, proj.k, start, dec_seq, d_model, true);
                _ = try appendSelfCache(cb, allocator, cache, &layer_cache.v_self, proj.v, start, dec_seq, d_model, true);
            }
            profile.mark(cb, .kv_append);
        }
        self_attn = try stepCausal(cb, profile, proj.q, proj.k, proj.v, dec_seq, num_heads, head_dim);
        if (!cache.preallocated()) {
            layer_cache.k_self = proj.k;
            layer_cache.v_self = proj.v;
            kv_consumed = true;
        }
    } else {
        // Continuation reads the entire committed prefix and its new row.
        const k_rows = if (in_place)
            CachedRows{ .tensor = try cb.sliceRows2D(allocator, layer_cache.k_self.?, 0, total, d_model), .owned_view = true }
        else
            try appendSelfCache(cb, allocator, cache, &layer_cache.k_self, proj.k, start, dec_seq, d_model, false);
        defer if (k_rows.owned_view) stepRelease(cb, profile, k_rows.tensor);
        const v_rows = if (in_place)
            CachedRows{ .tensor = try cb.sliceRows2D(allocator, layer_cache.v_self.?, 0, total, d_model), .owned_view = true }
        else
            try appendSelfCache(cb, allocator, cache, &layer_cache.v_self, proj.v, start, dec_seq, d_model, false);
        defer if (v_rows.owned_view) stepRelease(cb, profile, v_rows.tensor);
        profile.mark(cb, .kv_append);
        std.debug.assert(dec_seq == 1);
        self_attn = try stepPrefix(cb, profile, proj.q, k_rows.tensor, v_rows.tensor, total, num_heads, head_dim);
    }
    defer stepRelease(cb, profile, self_attn);
    profile.mark(cb, .self_attn);

    const self_proj = try stepLinear(cb, profile, w.o, self_attn, dec_seq, d_model, d_model);
    defer stepRelease(cb, profile, self_proj);
    // Residual add fused into the next layer norm.
    const after_self = try addNorm(cb, self_proj, hidden, w.cross_ln, d_model, profile);
    defer stepRelease(cb, profile, after_self.sum);
    defer stepRelease(cb, profile, after_self.normed);
    profile.mark(cb, .self_out);

    // --- Cross-attention against the cached encoder projections ---
    const Q_cross = try stepLinear(cb, profile, w.cross_q, after_self.normed, dec_seq, d_model, d_model);
    defer stepRelease(cb, profile, Q_cross);
    profile.mark(cb, .cross_norm_q);
    const cross_attn = if (dec_seq == 1) try stepPrefix(cb, profile, Q_cross, layer_cache.k_cross, layer_cache.v_cross, cache.enc_seq, num_heads, head_dim) else try stepCrossRows(cb, profile, Q_cross, layer_cache.k_cross, layer_cache.v_cross, dec_seq, cache.enc_seq, num_heads, head_dim);
    defer stepRelease(cb, profile, cross_attn);
    profile.mark(cb, .cross_attn);
    const cross_proj = try stepLinear(cb, profile, w.cross_o, cross_attn, dec_seq, d_model, d_model);
    defer stepRelease(cb, profile, cross_proj);
    const after_cross = try addNorm(cb, cross_proj, after_self.sum, w.ffn_ln, d_model, profile);
    var after_cross_sum_live = true;
    defer if (after_cross_sum_live) stepRelease(cb, profile, after_cross.sum);
    defer stepRelease(cb, profile, after_cross.normed);
    profile.mark(cb, .cross_out);

    // --- FFN ---
    var fc1_out: ?CT = null;
    defer if (fc1_out) |tensor| stepRelease(cb, profile, tensor);
    const activated = activation: {
        // A Metal step's one row through a float16 slot takes the GELU in
        // the projection's store (null keeps the two kernels).
        if (cb.kind() == .cuda or (cb.kind() == .metal and dec_seq == 1)) {
            if (w.fc1.b) |bias| {
                if (try cb.linearGelu(after_cross.normed, w.fc1.w, bias, dec_seq, d_model, ffn_dim)) |fused| {
                    profile.mark(cb, .fc1);
                    break :activation fused;
                }
            }
        }
        fc1_out = try stepLinear(cb, profile, w.fc1, after_cross.normed, dec_seq, d_model, ffn_dim);
        profile.mark(cb, .fc1);
        break :activation try cb.gelu(fc1_out.?);
    };
    defer stepRelease(cb, profile, activated);
    profile.mark(cb, .gelu);
    const fc2_out = try stepLinear(cb, profile, w.fc2, activated, dec_seq, ffn_dim, d_model);
    profile.mark(cb, .fc2);

    // Hand the residual pair to the stream: the add happens inside the next
    // layer norm (or the final one).
    stepRelease(cb, profile, stream.sum);
    stream.sum = after_cross.sum;
    after_cross_sum_live = false;
    stream.pending = fc2_out;
}

fn checkIncrementalResidentEncoder(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    const fixture = @import("../execution/testing/incremental_encoder_decoder.zig");
    const config = fixture.config;
    const features = [_]f32{ 0.2, 0.5, -0.1, 0.4, 0.3, -0.2, 0.7, 0.1 };
    const mel = try cb.fromFloat32Shape(&features, &.{ 1, 2, 4 });
    defer cb.free(mel);
    const mel_reference = try reference.fromFloat32Shape(&features, &.{ 1, 2, 4 });
    defer reference.free(mel_reference);
    const host = host: {
        const reference_encoded = try encoderForwardTensor(&reference, a, config, mel_reference, 1, 4);
        defer reference.free(reference_encoded);
        break :host try reference.toFloat32(reference_encoded, a);
    };
    defer a.free(host);
    const held = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    const encoded = try encoderForwardTensor(&cb, a, config, mel, 1, 4);
    defer cb.free(encoded);
    try held.expectUnchanged(cb);
    var cache = try DecodeCache.init(&cb, a, config, encoded, 2);
    defer cache.deinit(&cb);
    try held.expectUnchanged(cb);
    const reference_ct = try reference.fromFloat32Shape(host, &.{ 2, 4 });
    defer reference.free(reference_ct);
    var expected_cache = try DecodeCache.init(&reference, a, config, reference_ct, 2);
    defer expected_cache.deinit(&reference);
    const actual_first = try decoderStepCachedLogits(&cb, a, config, &.{ 0, 1 }, &cache);
    defer a.free(actual_first);
    const expected_first = try decoderStepCachedLogits(&reference, a, config, &.{ 0, 1 }, &expected_cache);
    defer a.free(expected_first);
    const actual_second = try decoderStepCachedLogits(&cb, a, config, &.{2}, &cache);
    defer a.free(actual_second);
    const expected_second = try decoderStepCachedLogits(&reference, a, config, &.{2}, &expected_cache);
    defer a.free(expected_second);
    try std.testing.expectEqual(expected_first.len, actual_first.len);
    try std.testing.expectEqual(expected_second.len, actual_second.len);
    for (expected_first, actual_first) |want, got| try std.testing.expectApproxEqAbs(want, got, 0.0001);
    for (expected_second, actual_second) |want, got| try std.testing.expectApproxEqAbs(want, got, 0.0001);
    try std.testing.expectEqual(@as(usize, 3), cache.positions);
    try std.testing.expectError(error.SequenceTooLong, decoderStepCachedLogits(&cb, a, config, &.{ 0, 1, 2, 0, 1, 2 }, &cache));
    try std.testing.expectEqual(@as(usize, 3), cache.positions);
    const actual_retry = try decoderStepCachedLogits(&cb, a, config, &.{ 0, 1 }, &cache);
    defer a.free(actual_retry);
    const expected_retry = try decoderStepCachedLogits(&reference, a, config, &.{ 0, 1 }, &expected_cache);
    defer a.free(expected_retry);
    for (expected_retry, actual_retry) |want, got| try std.testing.expectApproxEqAbs(want, got, 0.0001);
    try std.testing.expectEqual(@as(usize, 5), cache.positions);
    const geometry = try CacheGeometry.init(config, 2);
    const amounts = try geometry.cacheAmounts(&cb);
    const logical = 2 * config.decoder_layers * (geometry.cross_tensor_bytes + geometry.self_tensor_bytes);
    if (cb.kind() == .native) {
        try std.testing.expectEqual(logical, amounts.host_kv_bytes);
        try std.testing.expectEqual(@as(usize, 0), amounts.backend_kv_bytes);
    } else {
        try std.testing.expectEqual(@as(usize, 0), amounts.host_kv_bytes);
        try std.testing.expect(amounts.backend_kv_bytes >= logical);
        if (cb.vtable.kernels) |table| if (table.physical_storage_policy) |_| {
            const actual_bound = config.decoder_layers * (try ops.physical_storage.reservationBytes(cb, .{ .byte_size = 2 * geometry.cross_tensor_bytes, .usage = .kv_state }) + try ops.physical_storage.reservationBytes(cb, .{ .byte_size = 2 * geometry.self_tensor_bytes, .usage = .kv_state }));
            try std.testing.expectEqual(actual_bound, amounts.backend_kv_bytes);
        };
    }
}

test "incremental resident encoder and real Native KV steps match host reference without hidden roundtrip" {
    try built_architectures.skipUnless(.whisper);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("../execution/testing/incremental_encoder_decoder.zig").populate, checkIncrementalResidentEncoder);
}

test "incremental resident encoder and real Metal KV steps match Native reference without hidden roundtrip" {
    try built_architectures.skipUnless(.whisper);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onMetal(@import("../execution/testing/incremental_encoder_decoder.zig").populate, checkIncrementalResidentEncoder);
}

test "whisper decode steps through a plan match eager steps over the same cache" {
    try built_architectures.skipUnless(.whisper);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("../execution/testing/incremental_encoder_decoder.zig").populate, checkPlannedDecodeSteps);
}

test "whisper decode steps through a plan on Metal match eager steps" {
    try built_architectures.skipUnless(.whisper);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onMetal(@import("../execution/testing/incremental_encoder_decoder.zig").populate, checkPlannedDecodeSteps);
}

fn checkPlannedDecodeSteps(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const fixture = @import("../execution/testing/incremental_encoder_decoder.zig");
    const config = fixture.config;
    const encoder = [_]f32{ 0.2, 0.5, -0.1, 0.4, 0.3, -0.2, 0.7, 0.1 };
    var eager_cache = try fixture.referenceCache(&cb, a, config, &encoder, 2);
    defer eager_cache.deinit(&cb);
    var planned_cache = try fixture.referenceCache(&cb, a, config, &encoder, 2);
    defer planned_cache.deinit(&cb);
    try std.testing.expect(planned_cache.preallocated());
    var options = plan_mod.optionsFor(&cb);
    options.adopt_foreign = true;
    const plan = try plan_mod.PlanCompute.create(a, cb, options);
    defer plan.destroy();
    const forward = plan.backend();
    const steps = [_][]const i64{ &.{ 0, 1 }, &.{2}, &.{3}, &.{1}, &.{0}, &.{2} };
    for (steps) |tokens| {
        const want = try decoderStepCachedLogits(&cb, a, config, tokens, &eager_cache);
        defer a.free(want);
        const position = planned_cache.positions;
        plan.beginDynamic(plan_mod.key("whisper-step", &.{tokens.len}), &.{ position, position + tokens.len });
        const got = try decoderStepCachedLogits(&forward, a, config, tokens, &planned_cache);
        defer a.free(got);
        try plan.end();
        try std.testing.expectEqual(want.len, got.len);
        for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-5);
    }
    std.debug.print("whisper plan: {d} forwards, {d} guided, {d} diverged, {d} segments\n", .{ plan.stats.forwards, plan.stats.guided_forwards, plan.stats.divergences, plan.stats.segments });
    try std.testing.expectEqual(eager_cache.positions, planned_cache.positions);
    // The cache writes stayed inside the segments: one segment per step,
    // ending at the logits readback.
    // Steps of one width share a key, the position being an input, so a
    // step follows the plan an earlier one recorded. Positions equal to the
    // fixture's own widths (2 and 4) collide with the dynamic values; such a
    // step runs unguided and records afresh.
    try std.testing.expect(plan.stats.guided_forwards >= 1);
    std.debug.print("whisper plan: {d} segments, {d} nodes, {d} eager calls, {d} guided over {d} steps\n", .{ plan.stats.segments, plan.stats.nodes, plan.stats.eager_calls, plan.stats.guided_forwards, steps.len });
}

/// A decoder of Whisper's head width (64) for the CUDA step: two heads, one
/// layer, 64 tokens.
const hd64_config: Config = .{ .d_model = 128, .num_mel_bins = 2, .encoder_layers = 0, .decoder_layers = 1, .encoder_attention_heads = 2, .decoder_attention_heads = 2, .encoder_ffn_dim = 256, .decoder_ffn_dim = 256, .max_source_positions = 40, .max_target_positions = 32, .vocab_size = 64 };

fn populateHd64(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const Tensor = @import("../backends/tensor.zig").Tensor;
    const d: i64 = 128;
    const Spec = struct { name: []const u8, shape: []const i64, norm: bool = false };
    var specs: std.ArrayList(Spec) = .empty;
    defer specs.deinit(store.allocator);
    const a = store.allocator;
    var names: std.ArrayList([]u8) = .empty;
    defer {
        for (names.items) |name| a.free(name);
        names.deinit(a);
    }
    try specs.append(a, .{ .name = "model.decoder.embed_tokens.weight", .shape = &.{ 64, d } });
    try specs.append(a, .{ .name = "model.decoder.embed_positions.weight", .shape = &.{ 32, d } });
    try specs.append(a, .{ .name = "model.decoder.layer_norm.weight", .shape = &.{d}, .norm = true });
    try specs.append(a, .{ .name = "model.decoder.layer_norm.bias", .shape = &.{d} });
    for ([_][]const u8{ "self_attn_layer_norm", "encoder_attn_layer_norm", "final_layer_norm" }) |name| {
        const w = try std.fmt.allocPrint(a, "model.decoder.layers.0.{s}.weight", .{name});
        try names.append(a, w);
        try specs.append(a, .{ .name = w, .shape = &.{d}, .norm = true });
        const b = try std.fmt.allocPrint(a, "model.decoder.layers.0.{s}.bias", .{name});
        try names.append(a, b);
        try specs.append(a, .{ .name = b, .shape = &.{d} });
    }
    const shapes = struct {
        const square = [_]i64{ 128, 128 };
        const up = [_]i64{ 256, 128 };
        const down = [_]i64{ 128, 256 };
        const row = [_]i64{128};
        const wide = [_]i64{256};
    };
    for ([_][]const u8{ "self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.out_proj", "encoder_attn.q_proj", "encoder_attn.k_proj", "encoder_attn.v_proj", "encoder_attn.out_proj", "fc1", "fc2" }) |name| {
        const fc1 = std.mem.eql(u8, name, "fc1");
        const w = try std.fmt.allocPrint(a, "model.decoder.layers.0.{s}.weight", .{name});
        try names.append(a, w);
        try specs.append(a, .{ .name = w, .shape = if (fc1) &shapes.up else if (std.mem.eql(u8, name, "fc2")) &shapes.down else &shapes.square });
        const b = try std.fmt.allocPrint(a, "model.decoder.layers.0.{s}.bias", .{name});
        try names.append(a, b);
        try specs.append(a, .{ .name = b, .shape = if (fc1) &shapes.wide else &shapes.row });
    }
    for (specs.items, 0..) |spec, index| {
        var count: usize = 1;
        for (spec.shape) |dim| count *= @intCast(dim);
        const values = try a.alloc(f32, count);
        defer a.free(values);
        var prng = std.Random.DefaultPrng.init(0x5717 + index);
        const random = prng.random();
        for (values) |*value| value.* = if (spec.norm) 1 + (random.float(f32) - 0.5) * 0.1 else (random.float(f32) - 0.5) * 0.3;
        const key = try a.dupe(u8, spec.name);
        errdefer a.free(key);
        var tensor = try Tensor.initFloat32(a, key, spec.shape, values);
        errdefer tensor.deinit();
        try store.resident_weights.put(a, key, .{ .tensor = tensor });
    }
}

test "CUDA Whisper decode steps through a plan relaunch one recording and match eager steps bit for bit" {
    try checkCudaPlannedWhisperSteps(.split_kv_128);
}

test "CUDA Whisper decode steps through a plan with the legacy cross schedule match eager steps bit for bit" {
    // Its cross attention takes the self cache's live length as an
    // argument, so a step frame holding it must not relaunch.
    try checkCudaPlannedWhisperSteps(.legacy);
}

test "Whisper cross-attention projections through the decoder plan match the direct cache" {
    try built_architectures.skipUnless(.whisper);
    const native = @import("../ops/native_compute.zig");
    const fixture = @import("../execution/testing/incremental_encoder_decoder.zig");
    const a = std.testing.allocator;
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.deinitOwned();
    try fixture.populate(&weights);
    var compute = native.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const config = fixture.config;
    const encoder = [_]f32{ 0.2, 0.5, -0.1, 0.4, 0.3, -0.2, 0.7, 0.1 };
    const operand = try fixture.encoderOperand(&cb, &encoder, 2, config.d_model);
    defer cb.free(operand);
    var direct = try DecodeCache.init(&cb, a, config, operand, 2);
    defer direct.deinit(&cb);
    const plan = try plan_mod.PlanCompute.create(a, cb, decoderPlanOptions(&cb));
    defer plan.destroy();
    // The first request records the projections, the second replays them.
    for (0..2) |_| {
        var planned = try DecodeCache.initPlanned(plan, &cb, a, config, operand, 2);
        defer planned.deinit(&cb);
        for (direct.layers, planned.layers) |want, got| {
            inline for (.{ "k_cross", "v_cross" }) |field| {
                const expected = try cb.toFloat32(@field(want, field), a);
                defer a.free(expected);
                const actual = try cb.toFloat32(@field(got, field), a);
                defer a.free(actual);
                try std.testing.expectEqualSlices(f32, expected, actual);
            }
        }
    }
    try std.testing.expectEqual(@as(u64, 2), plan.stats.forwards);
}

fn checkCudaPlannedWhisperSteps(schedule: @import("../ops/cuda/runtime_policy.zig").Seq2seq.CrossSchedule) !void {
    try built_architectures.skipUnless(.whisper);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const native = @import("../ops/native_compute.zig");
    const a = std.testing.allocator;
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.deinitOwned();
    try populateHd64(&weights);
    var owned = cuda.CudaCompute.init(a) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer owned.deinit();
    const compute = &owned;
    // Whisper's CUDA route: F16 encoder K/V and the split cross schedule.
    compute.capability_profile = .transformer_seq2seq;
    try compute.configureSeq2seqPolicy(.{ .cross_kv = if (schedule == .split_kv_128) .f16 else .f32, .cross_schedule = schedule, .kv_reuse = false });
    var it = weights.resident_weights.iterator();
    while (it.next()) |entry| try compute.insertWeightFromTensor(try a.dupe(u8, entry.key_ptr.*), &entry.value_ptr.tensor);
    const cb = compute.computeBackend();
    const config = hd64_config;
    // More encoder rows than decoder positions: the cross attention's key
    // count never equals a step's length, as in Whisper (1,500 against 448).
    const rows = 40;
    var encoder: [rows * 128]f32 = undefined;
    for (&encoder, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 37) % 41)) - 20)) / 23;
    const operand = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&encoder, &.{ 1, rows, 128 }));
    defer cb.free(operand);
    var eager_cache = try DecodeCache.init(&cb, a, config, operand, rows);
    defer eager_cache.deinit(&cb);
    const plan = try plan_mod.PlanCompute.create(a, cb, decoderPlanOptions(&cb));
    defer plan.destroy();
    // The planned cache's cross projections run through the step plan.
    var planned_cache = try DecodeCache.initPlanned(plan, &cb, a, config, operand, rows);
    defer planned_cache.deinit(&cb);
    if (!planned_cache.preallocated()) return error.SkipZigTest;
    const forward = plan.backend();
    const suppress = [_]i32{ 3, 17 };
    const request = StatsRequest{ .params = .{ .out_dim = 64, .suppress_count = suppress.len, .ts_begin = 64, .text_allowed = 1, .ts_min = 64, .ts_max = 64, .eot = 63, .probe_id = 64 }, .suppress = &suppress };
    var token: i64 = 5;
    const relaunched_before = compute.plan_frame.stats.relaunched;
    var diverged: usize = 0;
    for (0..12) |step| {
        const tokens: []const i64 = if (step == 0) &.{ 1, 2 } else &.{token};
        const want = try decoderStepCached(&cb, a, config, tokens, &eager_cache, .{ .stats = request });
        const position = planned_cache.positions;
        const key = plan_mod.key("whisper-step", &.{tokens.len});
        if (step == 0) plan.beginDynamic(key, &.{ position, position + tokens.len }) else plan.beginStep(key, position, position + 1);
        // As the decoder session does: a step whose calls left the recorded
        // plan runs again eagerly over the same cache rows.
        const got = decoderStepCached(&forward, a, config, tokens, &planned_cache, .{ .stats = request }) catch |err| switch (err) {
            error.PlanDiverged => rerun: {
                plan.abandon();
                diverged += 1;
                break :rerun try decoderStepCached(&cb, a, config, tokens, &planned_cache, .{ .stats = request });
            },
            else => return err,
        };
        // After an abandoned forward `end` has nothing left to run.
        try plan.end();
        // Both choose on the device with the same kernels.
        try std.testing.expect(want == .stats and got == .stats);
        for (want.stats, got.stats) |x, y| try std.testing.expectEqual(@as(u32, @bitCast(x)), @as(u32, @bitCast(y)));
        const timestamps = @import("../pipelines/whisper_timestamps.zig");
        token = @intCast(@min(62, timestamps.statsId(&got.stats, timestamps.stats_raw_id) orelse 0));
    }
    try std.testing.expectEqual(eager_cache.positions, planned_cache.positions);
    // The steps after the first few relaunch one recording: the self cache
    // write and attention read the step's row and length from the device.
    if (schedule == .split_kv_128) try std.testing.expect(compute.plan_frame.stats.relaunched > relaunched_before);
    try std.testing.expect(diverged <= 2);
    // The step forward that recorded the arena's layout ran its segments as
    // their frames do, and no replayed step parted from it.
    try std.testing.expect(compute.plan_frame.stats.rehearsed > 0);
    const parted = @import("../ops/cuda/plan_arena.zig").divergence(compute);
    if (parted.first) |first| std.debug.print("arena divergence: {any}\n", .{first});
    try std.testing.expectEqual(@as(u64, 0), parted.count);
}

test "CUDA planned Whisper encoder stages each layer's Q/K/V input once and matches the eager encoder bit for bit" {
    try built_architectures.skipUnless(.whisper);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const Tensor = @import("../backends/tensor.zig").Tensor;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    compute.capability_profile = .transformer_seq2seq;
    // Whisper's CUDA route: F16 projections staged per row pair, flash F16
    // encoder attention, unfolded convolutions.
    var policy = @import("../ops/cuda/runtime_policy.zig").Seq2seq.reduced();
    policy.vendor_attention = false;
    compute.configureSeq2seqPolicy(policy) catch |err| switch (err) {
        error.CudaKernelUnavailable => return error.SkipZigTest,
        else => return err,
    };
    // Two layers of 64-wide heads; K has no bias, as in every checkpoint.
    const config: Config = .{ .d_model = 128, .num_mel_bins = 4, .encoder_layers = 2, .decoder_layers = 1, .encoder_attention_heads = 2, .decoder_attention_heads = 2, .encoder_ffn_dim = 256, .decoder_ffn_dim = 256, .max_source_positions = 32, .max_target_positions = 8, .vocab_size = 8 };
    var names: std.ArrayList([]u8) = .empty;
    defer {
        for (names.items) |name| a.free(name);
        names.deinit(a);
    }
    const Spec = struct { name: []const u8, shape: []const i64, matrix: bool = false, norm: bool = false };
    var specs: std.ArrayList(Spec) = .empty;
    defer specs.deinit(a);
    const shapes = struct {
        const conv1 = [_]i64{ 128, 4, 3 };
        const conv2 = [_]i64{ 128, 128, 3 };
        const positions = [_]i64{ 32, 128 };
        const square = [_]i64{ 128, 128 };
        const up = [_]i64{ 256, 128 };
        const down = [_]i64{ 128, 256 };
        const row = [_]i64{128};
        const wide = [_]i64{256};
    };
    try specs.append(a, .{ .name = "model.encoder.conv1.weight", .shape = &shapes.conv1, .matrix = true });
    try specs.append(a, .{ .name = "model.encoder.conv1.bias", .shape = &shapes.row });
    try specs.append(a, .{ .name = "model.encoder.conv2.weight", .shape = &shapes.conv2, .matrix = true });
    try specs.append(a, .{ .name = "model.encoder.conv2.bias", .shape = &shapes.row });
    try specs.append(a, .{ .name = "model.encoder.embed_positions.weight", .shape = &shapes.positions });
    try specs.append(a, .{ .name = "model.encoder.layer_norm.weight", .shape = &shapes.row, .norm = true });
    try specs.append(a, .{ .name = "model.encoder.layer_norm.bias", .shape = &shapes.row });
    for (0..config.encoder_layers) |layer| {
        for ([_][]const u8{ "self_attn_layer_norm", "final_layer_norm" }) |norm| {
            for ([_][]const u8{ "weight", "bias" }) |part| {
                const name = try std.fmt.allocPrint(a, "model.encoder.layers.{d}.{s}.{s}", .{ layer, norm, part });
                try names.append(a, name);
                try specs.append(a, .{ .name = name, .shape = &shapes.row, .norm = part[0] == 'w' });
            }
        }
        for ([_][]const u8{ "self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.out_proj", "fc1", "fc2" }) |projection| {
            const fc1 = std.mem.eql(u8, projection, "fc1");
            const weight = try std.fmt.allocPrint(a, "model.encoder.layers.{d}.{s}.weight", .{ layer, projection });
            try names.append(a, weight);
            try specs.append(a, .{ .name = weight, .shape = if (fc1) &shapes.up else if (std.mem.eql(u8, projection, "fc2")) &shapes.down else &shapes.square, .matrix = true });
            if (std.mem.eql(u8, projection, "self_attn.k_proj")) continue;
            const bias = try std.fmt.allocPrint(a, "model.encoder.layers.{d}.{s}.bias", .{ layer, projection });
            try names.append(a, bias);
            try specs.append(a, .{ .name = bias, .shape = if (fc1) &shapes.wide else &shapes.row });
        }
    }
    for (specs.items, 0..) |spec, index| {
        var count: usize = 1;
        for (spec.shape) |dim| count *= @intCast(dim);
        const values = try a.alloc(f32, count);
        defer a.free(values);
        for (values, 0..) |*value, i| {
            const wave = @as(f32, @floatFromInt(@as(i32, @intCast((i * 31 + index * 17) % 29)) - 14)) / 14;
            value.* = if (spec.norm) 1 + wave / 8 else wave / (if (spec.matrix) @as(f32, 12) else 4);
        }
        const key = try a.dupe(u8, spec.name);
        if (spec.matrix) {
            const halves = try a.alloc(f16, count);
            defer a.free(halves);
            for (halves, values) |*half, value| half.* = @floatCast(value);
            const tensor = Tensor{ .data = std.mem.sliceAsBytes(halves), .dtype = .f16, .shape = spec.shape, .name = spec.name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertF16WeightFromTensor(key, &tensor);
        } else {
            const tensor = Tensor{ .data = std.mem.sliceAsBytes(values), .dtype = .f32, .shape = spec.shape, .name = spec.name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertWeightFromTensor(key, &tensor);
        }
    }
    var cb = compute.computeBackend();
    const time_steps = 64;
    var mel: [4 * time_steps]f32 = undefined;
    for (&mel, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 13) % 23)) - 11)) / 9;
    const shape = [3]i32{ 1, 4, time_steps };

    const eager_staged = compute.stats.f16_cublaslt_activation_staging_calls;
    const eager_features = try cb.fromFloat32Shape(&mel, &shape);
    defer cb.free(eager_features);
    const eager = try encoderForwardTensor(&cb, a, config, eager_features, 1, time_steps);
    defer cb.free(eager);
    const eager_stagings = compute.stats.f16_cublaslt_activation_staging_calls - eager_staged;
    const want = try cb.toFloat32(eager, a);
    defer a.free(want);

    // Through the encoder's one route (`plannedEncoder`).
    var cache = plan_mod.Cache.init(a, .{});
    defer cache.deinit();
    for (0..3) |round| {
        const staged = compute.stats.f16_cublaslt_activation_staging_calls;
        const got = (try plannedEncoder(&cb, &cache, a, config, &mel, shape)) orelse return error.TestUnexpectedResult;
        defer cb.free(got);
        // The recording runs every call: as many stagings as the eager
        // forward, one per layer for Q, K and V together.
        if (round == 0) try std.testing.expectEqual(eager_stagings, compute.stats.f16_cublaslt_activation_staging_calls - staged);
        const values = try cb.toFloat32(got, a);
        defer a.free(values);
        try std.testing.expectEqual(want.len, values.len);
        for (want, values) |x, y| try std.testing.expectEqual(@as(u32, @bitCast(x)), @as(u32, @bitCast(y)));
    }
}

test "a rewound decode cache decodes another continuation as a fresh cache does" {
    try built_architectures.skipUnless(.whisper);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("../execution/testing/incremental_encoder_decoder.zig").populate, checkRewoundDecodeCache);
}

test "a rewound decode cache on Metal decodes another continuation as a fresh cache does" {
    try built_architectures.skipUnless(.whisper);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onMetal(@import("../execution/testing/incremental_encoder_decoder.zig").populate, checkRewoundDecodeCache);
}

/// A retry keeps a window's decoder and decodes again from the last prompt
/// token: the kept rows stay, the rows past them are overwritten.
fn checkRewoundDecodeCache(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const fixture = @import("../execution/testing/incremental_encoder_decoder.zig");
    const config = fixture.config;
    const encoder = [_]f32{ 0.2, 0.5, -0.1, 0.4, 0.3, -0.2, 0.7, 0.1 };
    var fresh = try fixture.referenceCache(&cb, a, config, &encoder, 2);
    defer fresh.deinit(&cb);
    var reused = try fixture.referenceCache(&cb, a, config, &encoder, 2);
    defer reused.deinit(&cb);
    try std.testing.expect(reused.preallocated());
    // A first attempt: the prompt {0, 1} and three tokens of its own.
    for ([_][]const i64{ &.{ 0, 1 }, &.{2}, &.{3}, &.{2} }) |tokens| a.free(try decoderStepCachedLogits(&cb, a, config, tokens, &reused));
    try std.testing.expectEqual(@as(usize, 5), reused.positions);
    // The retry keeps the prompt's first row and decodes its last token
    // again, then a different continuation.
    reused.positions = 1;
    const fresh_steps = [_][]const i64{ &.{ 0, 1 }, &.{3}, &.{0}, &.{1} };
    const reused_steps = [_][]const i64{ &.{1}, &.{3}, &.{0}, &.{1} };
    for (fresh_steps, reused_steps) |fresh_tokens, reused_tokens| {
        const want = try decoderStepCachedLogits(&cb, a, config, fresh_tokens, &fresh);
        defer a.free(want);
        const got = try decoderStepCachedLogits(&cb, a, config, reused_tokens, &reused);
        defer a.free(got);
        try std.testing.expectEqual(want.len, got.len);
        for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-4);
    }
    try std.testing.expectEqual(fresh.positions, reused.positions);
}

test "incremental canonical cache geometry bounds full encoder constructor and rejects overflow" {
    try built_architectures.skipUnless(.whisper);
    const config: Config = .{ .d_model = 64, .decoder_layers = 2, .decoder_attention_heads = 2, .decoder_ffn_dim = 128, .max_target_positions = 8, .vocab_size = 4 };
    const geometry = try CacheGeometry.init(config, 1024);
    const decode_workspace = try geometry.workspaceBytes(config, 1);
    try std.testing.expect(decode_workspace >= 6 * 1024 * 64 * @sizeOf(f32));
    try std.testing.expectEqual(decode_workspace, try geometry.workspaceBytes(config, 0));
    var prefill_config = config;
    prefill_config.max_target_positions = 256;
    const prefill_geometry = try CacheGeometry.init(prefill_config, 32);
    try std.testing.expect(try prefill_geometry.workspaceBytes(prefill_config, 256) >= 256 * 256 * 2 * 3 * @sizeOf(f32));
    const budget = try prefill_geometry.workspaceBytes(prefill_config, 192);
    try std.testing.expectEqual(@as(usize, 192), try prefill_geometry.admittedPrefix(prefill_config, 256, budget));
    try std.testing.expectEqual(@as(usize, 32), try prefill_geometry.admittedPrefix(prefill_config, 32, budget));
    try std.testing.expectError(error.ResourceLimitExceeded, prefill_geometry.admittedPrefix(prefill_config, 2, 0));
    try std.testing.expectError(error.ResourceLimitExceeded, geometry.workspaceBytes(config, std.math.maxInt(usize)));
    try std.testing.expectError(error.ResourceLimitExceeded, CacheGeometry.init(config, std.math.maxInt(usize)));
    try std.testing.expectError(error.InvalidInputShape, CacheGeometry.init(config, 0));
}

test "CUDA optional convolution preflight preserves direct default and composes the unfolded dense linear" {
    try built_architectures.skipUnless(.whisper);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const Tensor = @import("../backends/tensor.zig").Tensor;
    const a = std.testing.allocator;
    var compute = @import("../ops/cuda/cuda_compute.zig").CudaCompute.init(a) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    compute.capability_profile = .transformer_seq2seq;
    try compute.configureSeq2seqPolicy(.{});
    const cb = compute.computeBackend();
    const before = compute.ctx.device_allocations.snapshot();
    try std.testing.expect((try convViaIm2col(&cb, @ptrFromInt(8), @ptrFromInt(16), @ptrFromInt(24), 2, 2, 2, 4, 3, 2, 1, false)) == null);
    try std.testing.expectEqualDeep(before, compute.ctx.device_allocations.snapshot());
    try compute.configureSeq2seqPolicy(.{ .im2col = true });
    const weights = [_]f32{ 1, 0, -1, 0.5, 1, -0.5, -1, 2, 0, 0, 0.25, 0.75 };
    const biases = [_]f32{ 0.25, -0.75 };
    const input = [_]f32{ 1, 2, 3, 4, 11, 12, 13, 14, 101, 102, 103, 104, 111, 112, 113, 114 };
    const wt = Tensor{ .data = @constCast(std.mem.sliceAsBytes(&weights)), .dtype = .f32, .shape = &.{ 2, 2, 3 }, .name = "conv.weight", .allocator = a, .owns_data = false, .owns_shape = false };
    const bt = Tensor{ .data = @constCast(std.mem.sliceAsBytes(&biases)), .dtype = .f32, .shape = &.{2}, .name = "conv.bias", .allocator = a, .owns_data = false, .owns_shape = false };
    try compute.insertWeightFromTensor(try a.dupe(u8, "conv.weight"), &wt);
    try compute.insertWeightFromTensor(try a.dupe(u8, "conv.bias"), &bt);
    const w = try cb.getWeight("conv.weight");
    defer cb.free(w);
    const b = try cb.getWeight("conv.bias");
    defer cb.free(b);
    const x = try cb.fromFloat32Shape(&input, &.{ 2, 2, 4 });
    defer cb.free(x);
    const direct = try cb.conv1d(x, w, b, 2, 2, 2, 4, 3, 2, 1);
    defer cb.free(direct);
    const unfolded = (try convViaIm2col(&cb, w, b, x, 2, 2, 2, 4, 3, 2, 1, false)) orelse return error.ExpectedUnfoldedConvolution;
    defer cb.free(unfolded);
    const direct_values = try cb.toFloat32(direct, a);
    defer a.free(direct_values);
    const rows = try cb.toFloat32(unfolded, a);
    defer a.free(rows);
    for (0..2) |batch| for (0..2) |time| for (0..2) |channel| {
        var expected = biases[channel];
        for (0..2) |source_channel| for (0..3) |tap| {
            const position = @as(isize, @intCast(time * 2 + tap)) - 1;
            if (position < 0 or position >= 4) continue;
            expected += input[(batch * 2 + source_channel) * 4 + @as(usize, @intCast(position))] * weights[(channel * 2 + source_channel) * 3 + tap];
        };
        try std.testing.expectEqual(expected, rows[(batch * 2 + time) * 2 + channel]);
        try std.testing.expectEqual(expected, direct_values[(batch * 2 + channel) * 2 + time]);
    };
}

const built_architectures = @import("built.zig");
