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

//! Browser Parakeet transcription.
//!
//! Loading is streamed: the host creates a model from its JSON files, then
//! registers one tensor at a time (from `model.safetensors` or a
//! `model.<FORMAT>.gguf` variant), so peak memory is the model plus one
//! tensor. F32, F16, BF16, Q8_0, Q4_0 and Q4_K tensors are accepted.
//! Transcription takes mono PCM at any sample rate and returns UTF-8 text.

const std = @import("std");
const parakeet = @import("../models/parakeet.zig");
const parakeet_arch = @import("../architectures/parakeet.zig");
const features_mod = @import("../pipelines/parakeet_features.zig");
const audio = @import("../pipelines/audio.zig");
const wasm_compute = @import("../ops/wasm_compute.zig");
const tensor_types = @import("../gguf/tensor_types.zig");
const WeightPool = @import("weight_pool.zig").WeightPool;

pub const abi_version: u32 = 1;
pub const max_models = 4;

pub const Model = struct {
    /// Allocates the model, its weights and, once finalized, its activations.
    backing: std.mem.Allocator,
    pool: WeightPool,
    compute: wasm_compute.WasmCompute,
    config: parakeet.Config,
    vocab: parakeet.Vocab,
    tensors: usize = 0,
    weight_bytes: usize = 0,
    finalized: bool = false,
    last: Stats = .{},
};

/// Size of the last transcription, in the order returned by
/// `parakeet_last_stats`. The module has no host clock, so callers time
/// `parakeet_transcribe` themselves.
pub const Stats = struct {
    encoder_frames: f64 = 0,
    tokens: f64 = 0,
    audio_seconds: f64 = 0,
};

var slots: [max_models]?*Model = @splat(null);

fn get(handle: u32) !*Model {
    if (handle == 0 or handle > max_models) return error.InvalidHandle;
    return slots[handle - 1] orelse error.InvalidHandle;
}

pub fn create(allocator: std.mem.Allocator, config_json: []const u8, processor_json: []const u8, tokenizer_json: []const u8) !u32 {
    const config = try parakeet.parseConfig(allocator, config_json, if (processor_json.len == 0) null else processor_json);
    var vocab = try parakeet.Vocab.parse(allocator, tokenizer_json);
    errdefer vocab.deinit();
    for (&slots, 1..) |*slot, handle| {
        if (slot.* != null) continue;
        const model = try allocator.create(Model);
        model.* = .{ .backing = allocator, .pool = .{ .backing = allocator }, .compute = undefined, .config = config, .vocab = vocab };
        model.compute = wasm_compute.WasmCompute.init(model.pool.allocator());
        slot.* = model;
        return @intCast(handle);
    }
    return error.TooManyModels;
}

/// Register one tensor. `shape` is outermost-first (PyTorch order).
/// `tensor_type` is a GGML type id (0 F32, 1 F16, 2 Q4_0, 8 Q8_0, 12 Q4_K,
/// 30 BF16). Trailing unit kernel axes of pointwise convolutions are
/// dropped. BatchNorm step counters are ignored.
pub fn registerTensor(handle: u32, name: []const u8, shape: []const i64, tensor_type: u32, bytes: []const u8) !void {
    const model = try get(handle);
    if (model.finalized) return error.ModelFinalized;
    if (std.mem.endsWith(u8, name, "num_batches_tracked")) return;
    const kind = switch (tensor_types.TensorType.fromRaw(tensor_type)) {
        .known => |known| known,
        else => return error.UnsupportedTensorType,
    };
    var dims = shape;
    if (dims.len == 3 and dims[2] == 1) dims = dims[0..2];
    try model.compute.registerShapedWeight(name, dims, bytes, kind);
    model.tensors += 1;
    model.weight_bytes += bytes.len;
}

/// Check that every tensor the architecture reads is present.
pub fn finalize(handle: u32) !void {
    const model = try get(handle);
    const config = model.config;
    var buf: [128]u8 = undefined;
    const required_global: []const []const u8 = switch (config.head) {
        .ctc => &.{ "encoder.subsampling.linear.weight", "ctc_head.weight", "ctc_head.bias" },
        .tdt => &.{ "encoder.subsampling.linear.weight", "encoder_projector.weight", "decoder.embedding.weight", "decoder.decoder_projector.weight", "joint.head.weight", "joint.head.bias" },
    };
    for (required_global) |name| if (!model.compute.weights.contains(name)) return error.MissingWeight;
    for (0..config.num_hidden_layers) |layer| {
        for ([_][]const u8{ "self_attn.q_proj.weight", "self_attn.relative_k_proj.weight", "self_attn.bias_u", "conv.depthwise_conv.weight", "conv.norm.running_var", "feed_forward2.linear2.weight", "norm_out.weight" }) |suffix| {
            const name = try std.fmt.bufPrint(&buf, "encoder.layers.{d}.{s}", .{ layer, suffix });
            if (!model.compute.weights.contains(name)) return error.MissingWeight;
        }
    }
    model.finalized = true;
    model.pool.packing = false;
}

pub fn unload(handle: u32) void {
    const model = get(handle) catch return;
    var cb = model.compute.computeBackend();
    cb.deinit();
    model.vocab.deinit();
    model.pool.deinit();
    const allocator = model.backing;
    allocator.destroy(model);
    slots[handle - 1] = null;
}

/// Audio longer than this is transcribed in equal chunks, bounding encoder
/// activation memory within the wasm32 address space.
pub const max_chunk_seconds: u32 = 20;

/// Transcribe mono PCM. Writes UTF-8 text to `out` and returns its length.
pub fn transcribe(allocator: std.mem.Allocator, handle: u32, pcm: []const f32, sample_rate: u32, out: []u8) !u32 {
    const model = try get(handle);
    if (!model.finalized) return error.ModelNotFinalized;
    const config = model.config;
    const samples = try audio.copyOrResample(allocator, pcm, sample_rate, config.sampling_rate);
    defer allocator.free(samples);
    var cb = model.compute.computeBackend();
    var text: std.ArrayListUnmanaged(u8) = .empty;
    defer text.deinit(allocator);
    var stats = Stats{ .audio_seconds = @as(f64, @floatFromInt(samples.len)) / @as(f64, @floatFromInt(config.sampling_rate)) };
    const chunk_len = features_mod.chunkLength(config, samples.len, max_chunk_seconds);
    var start: usize = 0;
    while (start < samples.len) : (start += chunk_len) {
        const piece = samples[start..@min(samples.len, start + chunk_len)];
        if (piece.len < features_mod.minChunkSamples(config)) continue;
        var features = try features_mod.compute(allocator, config, piece);
        defer features.deinit(allocator);
        var transcript = try parakeet_arch.transcribeFeatures(&cb, allocator, config, features.data, features.frames, null);
        defer transcript.deinit(allocator);
        const ids = try allocator.alloc(u32, transcript.tokens.len);
        defer allocator.free(ids);
        for (ids, transcript.tokens) |*id, token| id.* = token.id;
        const piece_text = try model.vocab.decode(allocator, ids);
        defer allocator.free(piece_text);
        stats.encoder_frames += @floatFromInt(transcript.timing.encoder_frames);
        stats.tokens += @floatFromInt(transcript.tokens.len);
        if (piece_text.len == 0) continue;
        if (text.items.len > 0) try text.append(allocator, ' ');
        try text.appendSlice(allocator, piece_text);
    }
    model.last = stats;
    if (out.len < text.items.len) return error.OutputBufferTooSmall;
    @memcpy(out[0..text.items.len], text.items);
    return @intCast(text.items.len);
}

pub fn lastStats(handle: u32, out: []f64) !u32 {
    const model = try get(handle);
    const s = model.last;
    const values = [_]f64{ s.encoder_frames, s.tokens, s.audio_seconds };
    if (out.len < values.len) return error.OutputBufferTooSmall;
    @memcpy(out[0..values.len], &values);
    return values.len;
}

pub fn weightBytes(handle: u32) !u64 {
    return (try get(handle)).weight_bytes;
}

