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

const std = @import("std");
const whisper_arch = @import("../architectures/whisper.zig");
const whisper_config = @import("../models/whisper.zig");
const wasm_compute = @import("../ops/wasm_compute.zig");
const web_runtime = @import("runtime_state.zig");
const safetensors = @import("../models/safetensors.zig");

// Validate each consumed checkpoint role before it reaches a kernel. The
// registered weight owns its name, shape and payload after the file is freed.
const Weights = struct {
    reader: *const safetensors.MMapReader,
    compute: *wasm_compute.WasmCompute,

    fn add(self: Weights, name: []const u8, shape: []const i64, optional: bool) !void {
        const meta = self.reader.header.tensors.get(name) orelse {
            if (optional) return;
            return error.WeightNotFound;
        };
        if (!std.mem.eql(i64, shape, meta.shape)) return error.InvalidWhisperWeightShape;
        const raw = try self.reader.rawTensorBytes(name);
        try self.compute.registerShapedWeight(name, shape, raw, switch (meta.dtype) {
            .f32 => .F32,
            .f16 => .F16,
            .bf16 => .BF16,
            else => return error.UnsupportedDType,
        });
    }

    fn layer(self: Weights, prefix: []const u8, role: []const u8, shape: []const i64) !void {
        var name: [128]u8 = undefined;
        try self.add(try std.fmt.bufPrint(&name, "{s}.{s}.weight", .{ prefix, role }), shape, false);
        try self.add(try std.fmt.bufPrint(&name, "{s}.{s}.bias", .{ prefix, role }), shape[0..1], shape.len == 2);
    }

    fn load(self: Weights, config: whisper_config.Config) !void {
        const d: i64 = config.d_model;
        try self.add("model.encoder.conv1.weight", &.{ d, config.num_mel_bins, 3 }, false);
        try self.add("model.encoder.conv2.weight", &.{ d, d, 3 }, false);
        try self.add("model.encoder.conv1.bias", &.{d}, false);
        try self.add("model.encoder.conv2.bias", &.{d}, false);
        try self.add("model.encoder.embed_positions.weight", &.{ config.max_source_positions, d }, false);
        try self.add("model.decoder.embed_positions.weight", &.{ config.max_target_positions, d }, false);
        try self.add("model.decoder.embed_tokens.weight", &.{ config.vocab_size, d }, false);
        try self.add("proj_out.weight", &.{ config.vocab_size, d }, true);
        inline for (.{ "encoder", "decoder" }) |side| {
            const decoder = comptime std.mem.eql(u8, side, "decoder");
            const layers = if (decoder) config.decoder_layers else config.encoder_layers;
            const ff = if (decoder) config.decoder_ffn_dim else config.encoder_ffn_dim;
            try self.layer("model." ++ side, "layer_norm", &.{d});
            for (0..layers) |index| {
                var buffer: [64]u8 = undefined;
                const prefix = try std.fmt.bufPrint(&buffer, "model." ++ side ++ ".layers.{d}", .{index});
                try self.layer(prefix, "self_attn_layer_norm", &.{d});
                try self.layer(prefix, "final_layer_norm", &.{d});
                if (decoder) try self.layer(prefix, "encoder_attn_layer_norm", &.{d});
                inline for (.{ "q_proj", "k_proj", "v_proj", "out_proj" }) |projection| {
                    try self.layer(prefix, "self_attn." ++ projection, &.{ d, d });
                    if (decoder) try self.layer(prefix, "encoder_attn." ++ projection, &.{ d, d });
                }
                try self.layer(prefix, "fc1", &.{ ff, d });
                try self.layer(prefix, "fc2", &.{ d, ff });
            }
        }
    }
};

pub fn load(
    allocator: std.mem.Allocator,
    runtime: *web_runtime.Runtime,
    st_data: []const u8,
    config_json: []const u8,
) !u32 {
    const config = try whisper_config.parseConfig(allocator, config_json);
    if (config.d_model == 0 or config.vocab_size == 0 or config.num_mel_bins == 0 or
        config.encoder_attention_heads == 0 or config.d_model % config.encoder_attention_heads != 0 or
        config.decoder_attention_heads == 0 or config.d_model % config.decoder_attention_heads != 0)
        return error.InvalidWhisperConfig;
    var compute = wasm_compute.WasmCompute.init(allocator);
    compute.resident_dense_gpu = compute.use_gpu;
    errdefer {
        var cb = compute.computeBackend();
        cb.deinit();
    }
    var reader = try safetensors.MMapReader.fromBorrowedBytesLimited(allocator, st_data, safetensors.max_header_size);
    defer reader.deinit();
    try (Weights{ .reader = &reader, .compute = &compute }).load(config);
    return runtime.storeModel(compute, .{ .whisper = config });
}

pub fn encode(
    allocator: std.mem.Allocator,
    model: *web_runtime.Model,
    mel_features: []const f32,
    batch: u32,
    time_steps: u32,
    out: []f32,
) !u32 {
    const config = switch (model.config) {
        .whisper => |cfg| cfg,
        .bert, .clap, .clip, .deberta, .florence, .gpt, .t5 => return error.UnsupportedModelType,
    };
    const enc_seq = time_steps / 2 + time_steps % 2;
    if (batch == 0 or enc_seq == 0 or enc_seq > config.max_source_positions) return error.InvalidInputShape;
    if (mel_features.len != try elements(batch, time_steps, config.num_mel_bins)) return error.InvalidInputShape;
    const count = try elements(batch, enc_seq, config.d_model);
    if (out.len < count) return error.OutputBufferTooSmall;

    var cb = model.compute.computeBackend();
    const mel_ct = try cb.fromFloat32(mel_features);
    defer cb.free(mel_ct);

    const result = try whisper_arch.encoderForward(
        &cb,
        allocator,
        config,
        mel_ct,
        batch,
        time_steps,
    );
    defer allocator.free(result);

    if (result.len != count) return error.InvalidOutputShape;
    @memcpy(out[0..count], result);
    return count;
}

pub fn decode(
    allocator: std.mem.Allocator,
    model: *web_runtime.Model,
    decoder_ids: []const i64,
    enc_hidden: []const f32,
    enc_mask: []const i64,
    batch: u32,
    dec_seq: u32,
    enc_seq: u32,
    out: []f32,
) !u32 {
    const config = switch (model.config) {
        .whisper => |cfg| cfg,
        .bert, .clap, .clip, .deberta, .florence, .gpt, .t5 => return error.UnsupportedModelType,
    };
    if (batch == 0 or dec_seq == 0 or dec_seq > config.max_target_positions or
        enc_seq == 0 or enc_seq > config.max_source_positions) return error.InvalidInputShape;
    if (decoder_ids.len != try elements(batch, dec_seq, 1) or
        enc_hidden.len != try elements(batch, enc_seq, config.d_model) or
        enc_mask.len != try elements(batch, enc_seq, 1)) return error.InvalidInputShape;
    for (decoder_ids) |id| {
        if (id < 0 or id >= config.vocab_size) return error.InvalidTokenId;
    }
    const count = try elements(batch, dec_seq, config.vocab_size);
    if (out.len < count) return error.OutputBufferTooSmall;

    var cb = model.compute.computeBackend();
    const enc_ct = try cb.fromFloat32(enc_hidden);
    defer cb.free(enc_ct);

    const result = try whisper_arch.decoderForward(
        &cb,
        allocator,
        config,
        decoder_ids,
        enc_ct,
        enc_mask,
        batch,
        dec_seq,
        enc_seq,
    );
    defer allocator.free(result);

    if (result.len != count) return error.InvalidOutputShape;
    @memcpy(out[0..count], result);
    return count;
}

// The raw encode/decode ABI above remains available to tensor consumers.
// Transcription owns one cache per request instead of round-tripping encoder
// state and recomputing the full decoder prefix on every generated token.
pub fn createRequest(
    allocator: std.mem.Allocator,
    runtime: *web_runtime.Runtime,
    model_handle: u32,
    mel_features: []const f32,
    time_steps: u32,
) !u32 {
    const model = try runtime.getModel(model_handle);
    const config = switch (model.config) {
        .whisper => |cfg| cfg,
        else => return error.UnsupportedModelType,
    };
    if (model.whisper_request != null) return error.WhisperRequestBusy;
    if (runtime.next_whisper_request == 0) return error.RequestHandleExhausted;
    const enc_seq = time_steps / 2 + time_steps % 2;
    if (enc_seq == 0 or enc_seq > config.max_source_positions or
        mel_features.len != try elements(1, time_steps, config.num_mel_bins)) return error.InvalidInputShape;

    const cb = model.compute.computeBackend();
    const mel = try cb.fromFloat32(mel_features);
    defer cb.free(mel);
    const encoded = try whisper_arch.encoderForwardTensor(&cb, allocator, config, mel, 1, time_steps);
    defer cb.free(encoded);
    const cache = try whisper_arch.DecodeCache.init(&cb, allocator, config, encoded, enc_seq);
    const id = runtime.next_whisper_request;
    runtime.next_whisper_request +%= 1;
    model.whisper_request = .{ .id = id, .cache = cache, .allocator = allocator };
    return id;
}

pub fn stepRequest(
    allocator: std.mem.Allocator,
    model: *web_runtime.Model,
    request_id: u32,
    decoder_ids: []const i64,
    out: []f32,
) !u32 {
    const request = if (model.whisper_request) |*value| value else return error.InvalidWhisperRequest;
    if (request.id != request_id) return error.InvalidWhisperRequest;
    const config = model.config.whisper;
    // Reject caller errors before touching any layer's K/V. The first call
    // prefills the prompt; continuation accepts only the newly selected token.
    if (out.len < config.vocab_size) return error.OutputBufferTooSmall;
    if (decoder_ids.len == 0 or (request.cache.positions != 0 and decoder_ids.len != 1)) return error.InvalidInputShape;
    if (decoder_ids.len > config.max_target_positions - request.cache.positions) return error.SequenceTooLong;
    for (decoder_ids) |id| {
        if (id < 0 or id >= config.vocab_size) return error.InvalidTokenId;
    }

    const cb = model.compute.computeBackend();
    const result = whisper_arch.decoderStepCachedLogits(&cb, allocator, config, decoder_ids, &request.cache) catch |err| {
        // A failed numerical step may have written some layers. It cannot
        // safely resume, even when the committed position has not advanced.
        freeRequest(model, request_id);
        return err;
    };
    defer allocator.free(result);
    if (result.len != config.vocab_size) {
        freeRequest(model, request_id);
        return error.InvalidOutputShape;
    }
    @memcpy(out[0..config.vocab_size], result);
    return config.vocab_size;
}

/// Writes the decoder ids that condition a request on `text`:
/// `<|startofprev|>` and the last prompt tokens the decoder accepts. Returns
/// the count, zero when the text holds nothing to condition on.
pub fn promptPrefix(
    allocator: std.mem.Allocator,
    runtime: *web_runtime.Runtime,
    model: *web_runtime.Model,
    tok_handle: u32,
    start_of_prev: u32,
    text: []const u8,
    out: []i64,
) !u32 {
    const config = model.config.whisper;
    if (start_of_prev >= config.vocab_size) return error.InvalidTokenId;
    if (text.len > whisper_config.max_prompt_text_bytes) return error.WhisperPromptTooLong;
    const hf_tok = try runtime.getTokenizer(tok_handle);
    const ids = try whisper_config.encodePromptText(allocator, hf_tok.tokenizer(), config.eos_token_id, text);
    defer allocator.free(ids);
    if (ids.len == 0) return 0;
    const kept = ids[ids.len - @min(ids.len, whisper_config.maxPromptPrefixTokens(config.max_target_positions)) ..];
    if (out.len < kept.len + 1) return error.OutputBufferTooSmall;
    out[0] = start_of_prev;
    for (kept, out[1 .. kept.len + 1]) |id, *slot| slot.* = id;
    return @intCast(kept.len + 1);
}

/// Give a request the names to prefer (a JSON array of strings), replacing
/// any earlier ones. Returns how many entries are in use.
pub fn setRequestDictionary(
    allocator: std.mem.Allocator,
    runtime: *web_runtime.Runtime,
    model: *web_runtime.Model,
    request_id: u32,
    tok_handle: u32,
    serialized: []const u8,
) !u32 {
    const request = if (model.whisper_request) |*value| value else return error.InvalidWhisperRequest;
    if (request.id != request_id) return error.InvalidWhisperRequest;
    const parsed = try std.json.parseFromSlice([]const []const u8, allocator, serialized, .{});
    defer parsed.deinit();
    const tok = try runtime.getTokenizer(tok_handle);
    const bias = try whisper_config.buildDictionaryBias(allocator, tok.tokenizer(), model.config.whisper.eos_token_id, parsed.value);
    allocator.free(request.dictionary);
    request.dictionary = bias.sequences;
    request.dictionary_state = .{};
    return @intCast(bias.entries_used);
}

/// Choose the next token from a row of logits in which the caller has set
/// every ineligible token to negative infinity. Native Antfly makes the same
/// choice with the same code.
pub fn chooseRequestToken(model: *web_runtime.Model, request_id: u32, logits: []const f32) !u32 {
    const request = if (model.whisper_request) |*value| value else return error.InvalidWhisperRequest;
    if (request.id != request_id) return error.InvalidWhisperRequest;
    const config = model.config.whisper;
    if (logits.len != config.vocab_size or config.eos_token_id <= 0) return error.InvalidInputShape;
    return @intCast(request.dictionary_state.choose(request.dictionary, logits, @intCast(config.eos_token_id)));
}

pub fn freeRequest(model: *web_runtime.Model, request_id: u32) void {
    if (model.whisper_request) |*request| {
        if (request.id != request_id) return;
        const cb = model.compute.computeBackend();
        request.cache.deinit(&cb);
        request.allocator.free(request.dictionary);
        model.whisper_request = null;
    }
}

fn elements(batch: u32, sequence: u32, width: u32) !u32 {
    return std.math.mul(u32, try std.math.mul(u32, batch, sequence), width);
}
