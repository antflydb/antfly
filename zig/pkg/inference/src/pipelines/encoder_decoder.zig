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

// Encoder-decoder pipeline for Seq2Seq models (T5, BART, Whisper, Florence2).
//
// Handles the autoregressive generation loop: given an encoder Session and
// a decoder Session, runs encode → greedy decode → return token IDs.
//
// Also provides helpers to detect encoder-decoder model directories and
// parse DecoderConfig from config.json.
//
// This is a pipeline concern, not a backend concern. The backend just provides
// Sessions that can run forward passes. This pipeline orchestrates them.
//
// Matches Go inference's lib/pipelines/encoder_decoder.go pattern.

const stage_runtime = @import("../execution/encoder_decoder_runtime.zig");
const decoder_stage = @import("../execution/decoder_stage.zig");
const std = @import("std");
const platform = @import("antfly_platform");
const backends = @import("../backends/backends.zig");
const c_file = @import("../util/c_file.zig");
const InferenceExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;
const manifest_mod = @import("../models/manifest.zig");

/// Configuration parsed from config.json for the decoder architecture.
pub const DecoderConfig = struct {
    hidden_size: ?usize = null,
    num_layers: usize = 6,
    num_heads: usize = 8,
    head_dim: usize = 64,
    vocab_size: usize = 32128,
    decoder_start_token_id: i32 = 0,
    eos_token_id: i32 = 1,
    pad_token_id: i32 = 0,
    forced_bos_token_id: ?i32 = null,
    no_repeat_ngram_size: usize = 0,
    max_length: usize = 512,
    /// Mel bins the encoder expects (Whisper: 80, or 128 for large-v3).
    n_mels: usize = 80,
};

/// Result of encoder-decoder generation.
pub const EncoderDecoderResult = struct {
    text_ids: []i32,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *EncoderDecoderResult) void {
        self.allocator.free(self.text_ids);
    }
};

/// Encoder-decoder pipeline that orchestrates encode → decode → generate.
/// Backend-agnostic: works with any pair of Sessions (ONNX, native).
pub const EncoderDecoderPipeline = struct {
    /// Cached composite runtimes lend sessions for a handle-scoped invocation.
    owns_sessions: bool = true,
    batch_dispatch: ?@import("../execution/tensor_dispatch.zig").Dispatch = null,
    allocator: std.mem.Allocator,
    encoder: backends.Session,
    decoder: backends.Session,
    config: DecoderConfig,
    execution_control: ?InferenceExecutionControl = null,

    /// Plan before allocating a window. Include both stages, retained encoder
    /// output and the full-prefix decoder's worst step. This conservative bound
    /// also covers workers arriving at different stages and unfused fallbacks.
    /// Admission at execution remains authoritative under concurrent pressure.
    pub fn fitsWindow(self: *const EncoderDecoderPipeline, count: usize, width: usize, preprocess_bytes: usize) !bool {
        const session_mod = @import("../backends/session.zig");
        const memory = @import("../runtime/tier/memory.zig");
        if (count <= 1) return true; // Preserve the existing singleton policy.
        const enc = self.encoder.run_admission orelse return self.decoder.run_admission == null;
        const dec = self.decoder.run_admission orelse return false;
        // Independently owned resource domains need explicit multi-domain
        // scheduling, not an invented credit between unrelated controllers.
        if (enc.controller != dec.controller or enc.backend_class != dec.backend_class) return false;
        const input_shape = [_]i64{ @intCast(count), std.math.cast(i64, width) orelse return error.ResourceLimitExceeded };
        var enc_request = try self.encoder.planShapes(&.{
            .{ .name = "input_ids", .dtype = .i64, .shape = &input_shape },
            .{ .name = "attention_mask", .dtype = .i64, .shape = &input_shape },
        }, count);
        const hidden_bytes = enc_request.output_bytes orelse try session_mod.estimatedOutputBytes(&input_shape, self.encoder.outputInfo());
        const hidden_width = (if (enc_request.output_bytes != null) hidden_bytes -| 24 else hidden_bytes) / count / width / 4;
        if (hidden_width == 0) return false;
        const hidden_shape = [_]i64{ @intCast(count), @intCast(width), @intCast(hidden_width) };
        const decoder_shape = [_]i64{ @intCast(count), std.math.cast(i64, self.config.max_length) orelse return error.ResourceLimitExceeded };
        var dec_request = try self.decoder.planShapes(&.{
            .{ .name = "input_ids", .dtype = .i64, .shape = &decoder_shape },
            .{ .name = "encoder_hidden_states", .dtype = .f32, .shape = &hidden_shape },
            .{ .name = "encoder_attention_mask", .dtype = .i64, .shape = &input_shape },
        }, count);
        enc_request.host_preprocess_bytes = enc_request.input_bytes;
        dec_request.host_preprocess_bytes = dec_request.input_bytes;
        const enc_peak = try enc.estimateRequest(enc_request, self.encoder.outputInfo());
        const dec_peak = try @import("../execution/seq2seq_runtime.zig").estimateAdmission(self.decoder, dec, dec_request, count, self.config.max_length, width, self.config.vocab_size);
        // The stage gate covers admission and packing as well as execution:
        // at most one physical workspace per session can be resident. Different
        // encoder/decoder gates may overlap, so retain both physical peaks.
        const peak = try (memory.AdmissionAmounts{ .host_scratch_bytes = preprocess_bytes }).merge(try enc_peak.merge(dec_peak));
        return try peak.fitsLimits(enc.limits) and try peak.fitsLimits(dec.limits);
    }

    /// Run the encoder on input_ids, returning hidden state tensors.
    pub fn encode(self: *EncoderDecoderPipeline, allocator: std.mem.Allocator, input_ids: []const i64, seq_len: usize) ![]backends.Tensor {
        const mask = try allocator.alloc(i64, seq_len);
        defer allocator.free(mask);
        @memset(mask, 1);
        return self.encodeMasked(allocator, input_ids, mask);
    }

    /// Caller-owned masks allow bounded request windows to pad compatible
    /// encoder stages without changing the meaning of individual inputs.
    pub fn encodeMasked(self: *EncoderDecoderPipeline, allocator: std.mem.Allocator, input_ids: []const i64, mask: []const i64) ![]backends.Tensor {
        if (input_ids.len == 0 or input_ids.len != mask.len) return error.InvalidInputShape;
        const shape = &[_]i64{ 1, @intCast(input_ids.len) };

        var input_ids_tensor = try backends.Tensor.initInt64(allocator, "input_ids", shape, input_ids);
        defer input_ids_tensor.deinit();

        var mask_tensor = try backends.Tensor.initInt64(allocator, "attention_mask", shape, mask);
        defer mask_tensor.deinit();

        if (self.execution_control) |control| try control.update(.executing, 0, 1);
        return @import("../execution/tensor_dispatch.zig").run(allocator, self.encoder, null, null, &.{ input_ids_tensor, mask_tensor }, self.execution_control, self.batch_dispatch);
    }

    /// Default task entry point. Stage placement is decided before encoding;
    /// explicit host-output APIs remain available to callers that request them.
    pub fn generateMasked(self: *EncoderDecoderPipeline, allocator: std.mem.Allocator, input_ids: []const i64, mask: []const i64) !EncoderDecoderResult {
        if (input_ids.len == 0 or input_ids.len != mask.len) return error.InvalidInputShape;
        const shape = [_]i64{ 1, @intCast(input_ids.len) };
        const inputs = [_]backends.Tensor{
            .{ .name = "input_ids", .data = @constCast(std.mem.sliceAsBytes(input_ids)), .shape = &shape, .dtype = .i64, .allocator = allocator, .owns_data = false, .owns_shape = false },
            .{ .name = "attention_mask", .data = @constCast(std.mem.sliceAsBytes(mask)), .shape = &shape, .dtype = .i64, .allocator = allocator, .owns_data = false, .owns_shape = false },
        };
        if (self.execution_control) |control| try control.update(.executing, 0, 1);
        // A dispatcher with both resident stages can schedule the merged
        // cache path. The native typed receiver still requires a direct task.
        var encoded = try stage_runtime.encodeWithIntent(allocator, self.encoder, self.decoder, &inputs, self.batch_dispatch, self.execution_control, null, .{
            .incremental_with_vocabulary = .{ .vocabulary = self.config.vocab_size, .allow_native = self.batch_dispatch == null },
        });
        defer encoded.deinit(allocator);
        const retire_encoder = if (self.batch_dispatch) |dispatch| dispatch.accepts_shape_only_stage_inputs else true;
        return self.greedyDecodeOutputs(allocator, &encoded, mask, input_ids.len, retire_encoder);
    }

    /// Greedy autoregressive decode from encoder outputs.
    pub fn greedyDecode(
        self: *EncoderDecoderPipeline,
        allocator: std.mem.Allocator,
        encoder_outputs: []backends.Tensor,
        encoder_attention_mask: []const i64,
        encoder_seq_len: usize,
    ) !EncoderDecoderResult {
        var encoded = stage_runtime.EncoderOutputs{ .host = encoder_outputs };
        return self.greedyDecodeOutputs(allocator, &encoded, encoder_attention_mask, encoder_seq_len, false);
    }

    fn greedyDecodeOutputs(
        self: *EncoderDecoderPipeline,
        allocator: std.mem.Allocator,
        encoder_outputs: *stage_runtime.EncoderOutputs,
        encoder_attention_mask: []const i64,
        encoder_seq_len: usize,
        retire_encoder: bool,
    ) !EncoderDecoderResult {
        const max_len = self.config.max_length;
        var output_ids = std.ArrayListUnmanaged(i32).empty;
        defer output_ids.deinit(allocator);

        // Start with decoder_start_token_id
        try output_ids.append(allocator, self.config.decoder_start_token_id);
        const dec_ids_i64 = try allocator.alloc(i64, std.math.add(usize, max_len, 1) catch return error.ResourceLimitExceeded);
        defer allocator.free(dec_ids_i64);
        dec_ids_i64[0] = self.config.decoder_start_token_id;

        var numerical = try decoder_stage.Decoder.initForEncoder(allocator, self.decoder, encoder_outputs, encoder_seq_len, encoder_attention_mask, self.config.vocab_size, self.execution_control, .{ .allow_native = self.batch_dispatch == null, .output_rows = .full_prefix, .expected_initial_query_rows = 1 });
        defer numerical.deinit();

        for (0..max_len) |step| {
            if (self.execution_control) |control|
                try control.update(.executing, @intCast(step), @intCast(max_len));
            const dec_seq_len: usize = output_ids.items.len;

            var row = numerical.stepSelecting(dec_ids_i64[0..dec_seq_len], step, null, self.batch_dispatch, .{
                .context = self,
                .accepts = struct {
                    fn any(_: *const anyopaque, _: u32) bool {
                        return true;
                    }
                }.any,
                .seed_with_first = true,
            }) catch |err| switch (err) {
                error.InvalidLogitsShape => return error.LogitsSizeMismatch,
                else => return err,
            };
            defer row.deinit();
            if (retire_encoder) numerical.retireEncoderAfterPrefill(encoder_outputs);
            const best: usize = row.token orelse scan: {
                if (self.config.vocab_size == 0 or row.logits.len != self.config.vocab_size) return error.LogitsSizeMismatch;
                var index: usize = 0;
                for (row.logits[1..], 1..) |value, i| if (value > row.logits[index]) {
                    index = i;
                };
                break :scan index;
            };
            const next_token = std.math.cast(i32, best) orelse return error.LogitsSizeMismatch;
            if (next_token == self.config.eos_token_id) break;
            dec_ids_i64[dec_seq_len] = next_token;
            try output_ids.append(allocator, next_token);
        }

        return .{
            .text_ids = try allocator.dupe(i32, output_ids.items),
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *EncoderDecoderPipeline) void {
        if (!self.owns_sessions) return;
        self.encoder.close();
        self.decoder.close();
    }
};

// --- Model detection and config loading helpers ---

const encoder_candidates = &[_][]const u8{
    "encoder_model.onnx",
    "vision_encoder.onnx",
    "encoder.onnx",
};

const decoder_candidates = &[_][]const u8{
    "decoder-init.onnx",
    "decoder_model.onnx",
    "decoder.onnx",
    "decoder_model_merged.onnx",
    "decoder_with_past_model.onnx",
};

/// Discovery only. The runtime qualifies the loaded graph before choosing it;
/// filename presence is not a cache capability declaration.
pub fn findMergedDecoder(allocator: std.mem.Allocator, model_dir: []const u8) !?[]const u8 {
    var artifacts = try @import("../registry/published_artifacts.zig").PublishedArtifacts.init(allocator, std.Options.debug_io, model_dir, null);
    defer artifacts.deinit();
    return findMergedDecoderWithArtifacts(&artifacts);
}

/// Warm planning resolves receipt membership only; graph hashing belongs to
/// the coalesced cold constructor, not to every cached acquisition.
pub fn findMergedDecoderWithArtifacts(artifacts: *const @import("../registry/published_artifacts.zig").PublishedArtifacts) !?[]const u8 {
    for ([_][]const u8{ "decoder_model_merged.onnx", "onnx/decoder_model_merged.onnx" }) |relative| {
        if (try artifacts.resolveModel(relative)) |path| return path;
    }
    return null;
}

/// Check if a model directory contains encoder-decoder ONNX files.
pub fn isEncoderDecoderModel(model_dir: []const u8) bool {
    const allocator = std.heap.page_allocator;
    const encoder = findModelFile(allocator, model_dir, encoder_candidates) catch return false;
    if (encoder) |e| {
        allocator.free(e);
    } else return false;

    const decoder = findModelFile(allocator, model_dir, decoder_candidates) catch return false;
    if (decoder) |d| {
        allocator.free(d);
    } else return false;

    return true;
}

/// Find encoder and decoder ONNX file paths for a model directory.
/// Returns allocated paths that the caller must free.
pub const EncoderDecoderPaths = struct { encoder: []const u8, decoder: []const u8 };

pub fn findEncoderDecoderPaths(allocator: std.mem.Allocator, model_dir: []const u8) !EncoderDecoderPaths {
    var artifacts = try @import("../registry/published_artifacts.zig").PublishedArtifacts.init(allocator, std.Options.debug_io, model_dir, null);
    defer artifacts.deinit();
    return findEncoderDecoderPathsWithArtifacts(allocator, model_dir, &artifacts);
}

/// Reuse one acquisition's checksum proofs across selection and construction.
pub fn findEncoderDecoderPathsWithArtifacts(allocator: std.mem.Allocator, model_dir: []const u8, artifacts: *@import("../registry/published_artifacts.zig").PublishedArtifacts) !EncoderDecoderPaths {
    const encoder_path = try findPublishedModelFile(allocator, artifacts, encoder_candidates);
    const decoder_path = findPublishedModelFile(allocator, artifacts, decoder_candidates) catch |err| {
        if (encoder_path) |path| allocator.free(path);
        return err;
    };

    if (encoder_path != null and decoder_path != null) {
        return .{ .encoder = encoder_path.?, .decoder = decoder_path.? };
    }
    if (encoder_path) |path| allocator.free(path);
    if (decoder_path) |path| allocator.free(path);

    var manifest = try manifest_mod.loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    return nativeFlorenceEncoderDecoderPaths(allocator, model_dir, manifest);
}

fn findPublishedModelFile(a: std.mem.Allocator, artifacts: *@import("../registry/published_artifacts.zig").PublishedArtifacts, candidates: []const []const u8) !?[]const u8 {
    for ([_][]const u8{ "", "onnx" }) |directory| {
        for (candidates) |name| {
            const relative = if (directory.len == 0) try a.dupe(u8, name) else try std.fs.path.join(a, &.{ directory, name });
            defer a.free(relative);
            if (try artifacts.resolveModel(relative)) |path| {
                errdefer a.free(path);
                try artifacts.verifyFile(relative);
                return path;
            }
        }
    }
    return null;
}

/// The Florence fallback of `findEncoderDecoderPaths`, against a manifest the caller
/// already has.
///
/// Every model without ONNX encoder/decoder files reaches that fallback, and it ends in a
/// full `manifest.loadFromDir`. For a GGUF model that means parsing the whole tokenizer
/// metadata table just to answer "is this a Florence bundle?", which is why listing every
/// GGUF model cost about a second each.
pub fn nativeFlorenceEncoderDecoderPaths(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    manifest: manifest_mod.ModelManifest,
) !EncoderDecoderPaths {
    if (manifest.native_arch_hint == .florence and
        manifestHasNativeAssets(manifest) and
        manifest.visual_model_path != null)
    {
        const encoder = try allocator.dupe(u8, manifest.visual_model_path.?);
        errdefer allocator.free(encoder);
        return .{
            .encoder = encoder,
            .decoder = try allocator.dupe(u8, model_dir),
        };
    }

    return error.EncoderModelNotFound;
}

/// Probe paths without loading model weights or tokenizer metadata.
pub fn hasEncoderDecoderPaths(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    manifest: manifest_mod.ModelManifest,
) !bool {
    const encoder_path = try findModelFile(allocator, model_dir, encoder_candidates);
    defer if (encoder_path) |path| allocator.free(path);
    const decoder_path = try findModelFile(allocator, model_dir, decoder_candidates);
    defer if (decoder_path) |path| allocator.free(path);
    if (encoder_path != null and decoder_path != null) return true;

    return manifest.native_arch_hint == .florence and
        manifestHasNativeAssets(manifest) and manifest.visual_model_path != null;
}

fn manifestHasNativeAssets(manifest: manifest_mod.ModelManifest) bool {
    return manifest.safetensors_path != null or manifest.safetensors_index_path != null or manifest.gguf_path != null;
}

/// Parse DecoderConfig from config.json in a model directory.
pub fn loadDecoderConfig(allocator: std.mem.Allocator, model_dir: []const u8) !DecoderConfig {
    const path = try std.fmt.allocPrint(allocator, "{s}/config.json", .{model_dir});
    defer allocator.free(path);

    return loadDecoderConfigFile(allocator, path);
}

/// Parse decoder settings from an already resolved config artifact. Managed
/// serving passes the receipt-validated canonical path through this API.
pub fn loadDecoderConfigFile(allocator: std.mem.Allocator, path: []const u8) !DecoderConfig {
    const data = try c_file.readFile(allocator, path);
    defer allocator.free(data);

    return parseDecoderConfig(data);
}

pub fn parseDecoderConfig(data: []const u8) !DecoderConfig {
    var config = DecoderConfig{};
    const hidden_width = jsonGetInt(data, "d_model") orelse jsonGetInt(data, "hidden_size");
    if (hidden_width) |value| {
        if (value <= 0) return error.InvalidDecoderConfig;
        config.hidden_size = std.math.cast(usize, value) orelse return error.InvalidDecoderConfig;
    }

    if (jsonGetInt(data, "decoder_layers")) |v| config.num_layers = @intCast(v);
    if (jsonGetInt(data, "num_decoder_layers")) |v| config.num_layers = @intCast(v);
    if (jsonGetInt(data, "num_layers")) |v| {
        if (config.num_layers == 6) config.num_layers = @intCast(v);
    }

    if (jsonGetInt(data, "decoder_attention_heads")) |v| config.num_heads = @intCast(v);
    if (jsonGetInt(data, "num_heads")) |v| {
        if (config.num_heads == 8) config.num_heads = @intCast(v);
    }

    if (jsonGetInt(data, "d_kv")) |v| {
        config.head_dim = @intCast(v);
    } else {
        var hidden: usize = 768;
        if (jsonGetInt(data, "d_model")) |v| hidden = @intCast(v);
        if (jsonGetInt(data, "hidden_size")) |v| hidden = @intCast(v);
        if (config.num_heads > 0) config.head_dim = hidden / config.num_heads;
    }

    if (jsonGetInt(data, "vocab_size")) |v| config.vocab_size = @intCast(v);
    if (jsonGetInt(data, "decoder_start_token_id")) |v| config.decoder_start_token_id = @intCast(v);
    if (jsonGetInt(data, "eos_token_id")) |v| config.eos_token_id = @intCast(v);
    if (jsonGetInt(data, "pad_token_id")) |v| config.pad_token_id = @intCast(v);
    if (jsonGetInt(data, "forced_bos_token_id")) |v| config.forced_bos_token_id = @intCast(v);
    if (jsonGetInt(data, "no_repeat_ngram_size")) |v| config.no_repeat_ngram_size = @intCast(v);

    if (jsonGetInt(data, "max_length")) |v| config.max_length = @intCast(v);
    if (jsonGetInt(data, "max_position_embeddings")) |v| {
        if (config.max_length == 512) config.max_length = @intCast(v);
    }

    return config;
}

/// Find the first existing file from a list of candidates in a directory.
fn findModelFile(allocator: std.mem.Allocator, model_dir: []const u8, candidates: []const []const u8) !?[]const u8 {
    // Search in model_dir directly and in onnx/ subdirectory
    const search_dirs = [_][]const u8{ "", "onnx" };
    for (search_dirs) |subdir| {
        const base = if (subdir.len > 0)
            try std.fmt.allocPrint(allocator, "{s}/{s}", .{ model_dir, subdir })
        else
            try allocator.dupe(u8, model_dir);
        defer allocator.free(base);

        for (candidates) |name| {
            const path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ base, name });
            errdefer allocator.free(path);
            const path_z = try allocator.dupeSentinel(u8, path, 0);
            defer allocator.free(path_z);
            if (try c_file.fileExistsZChecked(path_z)) {
                return path;
            }
            allocator.free(path);
        }
    }
    return null;
}

/// Extract an integer value from JSON by key name (simple substring search).
fn jsonGetInt(data: []const u8, key: []const u8) ?i64 {
    var i: usize = 0;
    while (i + key.len + 4 < data.len) : (i += 1) {
        if (data[i] == '"' and i + 1 + key.len < data.len and
            std.mem.eql(u8, data[i + 1 .. i + 1 + key.len], key) and
            data[i + 1 + key.len] == '"')
        {
            var j = i + 2 + key.len;
            while (j < data.len and (data[j] == ' ' or data[j] == ':' or data[j] == '\t' or data[j] == '\n')) : (j += 1) {}

            if (j < data.len) {
                var neg = false;
                if (data[j] == '-') {
                    neg = true;
                    j += 1;
                }
                if (j < data.len and data[j] >= '0' and data[j] <= '9') {
                    var val: i64 = 0;
                    while (j < data.len and data[j] >= '0' and data[j] <= '9') : (j += 1) {
                        val = val * 10 + @as(i64, data[j] - '0');
                    }
                    return if (neg) -val else val;
                }
            }
        }
    }
    return null;
}

test "jsonGetInt" {
    const data = "{\"vocab_size\": 32128, \"num_layers\": 6, \"eos_token_id\": 1}";
    try std.testing.expectEqual(@as(?i64, 32128), jsonGetInt(data, "vocab_size"));
    try std.testing.expectEqual(@as(?i64, 6), jsonGetInt(data, "num_layers"));
    try std.testing.expectEqual(@as(?i64, 1), jsonGetInt(data, "eos_token_id"));
    try std.testing.expectEqual(@as(?i64, null), jsonGetInt(data, "nonexistent"));
}

test "findEncoderDecoderPaths falls back to native Florence decoder" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(io, .{
        .sub_path = "config.json",
        .data =
        \\{"model_type":"florence2","text_config":{"d_model":1024,"decoder_layers":12,"decoder_attention_heads":16,"decoder_ffn_dim":4096,"vocab_size":51289}}
        ,
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = "" });
    try tmp.dir.createDirPath(io, "onnx");
    try tmp.dir.writeFile(io, .{ .sub_path = "onnx/vision_encoder.onnx", .data = "" });

    const model_dir = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer allocator.free(model_dir);

    const paths = try findEncoderDecoderPaths(allocator, model_dir);
    defer allocator.free(paths.encoder);
    defer allocator.free(paths.decoder);

    try std.testing.expect(std.mem.endsWith(u8, paths.encoder, "onnx/vision_encoder.onnx"));
    try std.testing.expectEqualStrings(model_dir, paths.decoder);
}

test "encoder decoder task shares actual resident and host route owner without changing accepted ids" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    const imported = @import("../backends/imported_onnx_session.zig");
    const fixture = @import("../execution/testing/encoder_decoder.zig");
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try fixture.writeConfigured(a, temp.dir, "encoder.onnx", true, .{ .reading_pair = true });
    try fixture.writeConfigured(a, temp.dir, "decoder.onnx", false, .{ .reading_pair = true, .encoder_mask = true });
    const encoder_path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..], "encoder.onnx" });
    defer a.free(encoder_path);
    const decoder_path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..], "decoder.onnx" });
    defer a.free(decoder_path);
    var pixels = try backends.Tensor.initFloat32(a, "pixel_values", &.{ 1, 3, 1, 1 }, &.{ 1, 0, 0 });
    defer pixels.deinit();
    for ([_]backends.BackendType{ .native, .metal, .cuda }) |kind| {
        if (kind == .metal) {
            if (comptime !@import("build_options").enable_metal) continue;
            if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) continue;
        }
        if (kind == .cuda and comptime !@import("build_options").enable_cuda) continue;
        const encoder = imported.createSessionWithOptions(a, encoder_path, kind, .{ .graph_runtime_strategy = .compiled_preferred }) catch |err| switch (err) {
            error.CudaUnavailable, error.NoCudaDevices => continue,
            else => return err,
        };
        defer encoder.close();
        const decoder = try imported.createSessionWithOptions(a, decoder_path, kind, .{ .graph_runtime_strategy = .compiled_preferred, .shared_backend_ctx = encoder.shared_compute_context });
        defer decoder.close();
        var encoded = try stage_runtime.encode(a, encoder, decoder, &.{pixels}, null, null);
        defer encoded.deinit(a);
        try std.testing.expect(encoded == .resident);
        var host_diagnostics: @import("../execution/diagnostics.zig").Diagnostics = .{};
        host_diagnostics.configure(true);
        var host_encoder = encoder;
        host_encoder.invocation_diagnostics = .{ .diagnostics = &host_diagnostics };
        var host_decoder = decoder;
        host_decoder.shared_compute_context = null;
        var host_encoded = try stage_runtime.encode(a, host_encoder, host_decoder, &.{pixels}, null, null);
        const report = host_diagnostics.snapshot().?.report.?.stage_placement.?;
        try std.testing.expectEqual(.host_publication, report.transfer.?.transport);
        try std.testing.expectEqual(host_encoded.host[0].data.len, report.transfer.?.logical_bytes);
        try std.testing.expectEqual(@as(?usize, null), report.transfer.?.temporary_host_bytes);
        defer host_encoded.deinit(a);
        var task = EncoderDecoderPipeline{ .allocator = a, .encoder = encoder, .decoder = decoder, .owns_sessions = false, .config = .{ .vocab_size = 3, .max_length = 1, .decoder_start_token_id = 0, .eos_token_id = 2 } };
        var actual = try task.greedyDecodeOutputs(a, &encoded, &.{1}, 1, false);
        defer actual.deinit();
        var expected = try task.greedyDecodeOutputs(a, &host_encoded, &.{1}, 1, false);
        defer expected.deinit();
        try std.testing.expectEqualSlices(i32, &.{ 0, 1 }, actual.text_ids);
        try std.testing.expectEqualSlices(i32, expected.text_ids, actual.text_ids);
        if (kind != .native) {
            const independent = try imported.createSessionWithOptions(a, decoder_path, kind, .{ .graph_runtime_strategy = .compiled_preferred });
            defer independent.close();
            var diagnostics = @import("../execution/diagnostics.zig").Diagnostics{};
            diagnostics.configure(true);
            var observed = encoder;
            observed.invocation_diagnostics = .{ .diagnostics = &diagnostics };
            var peer = try stage_runtime.encode(a, observed, independent, &.{pixels}, null, null);
            const transfer = diagnostics.snapshot().?.report.?.stage_placement.?.transfer.?;
            try std.testing.expectEqual(.device_copy, transfer.transport);
            try std.testing.expect(transfer.logical_bytes > 0 and transfer.receiver_backing_bytes.? >= transfer.logical_bytes);
            try std.testing.expectEqual(0, transfer.temporary_host_bytes);
            defer peer.deinit(a);
            try std.testing.expect(peer == .resident);
            try std.testing.expectEqual(independent.shared_compute_context.?.stableBackend(), peer.resident.values.backend);
            var peer_task = task;
            peer_task.decoder = independent;
            var peer_result = try peer_task.greedyDecodeOutputs(a, &peer, &.{1}, 1, false);
            defer peer_result.deinit();
            try std.testing.expectEqualSlices(i32, expected.text_ids, peer_result.text_ids);

            var controller = @import("../runtime/root.zig").tier.memory.AdmissionController{};
            defer controller.deinit();
            var budgeted = independent;
            budgeted.run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .backend_limit_bytes = 1 }, .static_workspace_bytes = 0, .check_live_memory = false };
            try std.testing.expectError(error.ResourceLimitExceeded, stage_runtime.encode(a, encoder, budgeted, &.{pixels}, null, null));
            try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
            budgeted.run_admission.?.limits.backend_limit_bytes = 1024 * 1024;
            {
                var retained = try stage_runtime.encode(a, encoder, budgeted, &.{pixels}, null, null);
                defer retained.deinit(a);
                try std.testing.expect(retained == .resident and retained.resident.values.resource_lease != null);
                const bytes = retained.resident.values.resource_lease.?.amounts.backend_scratch_bytes;
                try std.testing.expect(bytes > 0);
                try std.testing.expectEqual(bytes, controller.snapshot().backend_scratch_bytes);
            }
            try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);

            const cpu_decoder = try imported.createSessionWithOptions(a, decoder_path, .native, .{ .graph_runtime_strategy = .compiled_preferred });
            defer cpu_decoder.close();
            var downloaded = try stage_runtime.encode(a, observed, cpu_decoder, &.{pixels}, null, null);
            try std.testing.expectEqual(.download, diagnostics.snapshot().?.report.?.stage_placement.?.transfer.?.transport);
            defer downloaded.deinit(a);
            try std.testing.expect(downloaded == .resident);
            try std.testing.expectEqual(cpu_decoder.shared_compute_context.?.stableBackend(), downloaded.resident.values.backend);
            peer_task.decoder = cpu_decoder;
            var cpu_result = try peer_task.greedyDecodeOutputs(a, &downloaded, &.{1}, 1, false);
            defer cpu_result.deinit();
            try std.testing.expectEqualSlices(i32, expected.text_ids, cpu_result.text_ids);

            const cpu_encoder = try imported.createSessionWithOptions(a, encoder_path, .native, .{ .graph_runtime_strategy = .compiled_preferred });
            defer cpu_encoder.close();
            // A strided host activation cannot be borrowed as a dense slice.
            // Gather it once in logical order before submitting the upload.
            const cpu = cpu_encoder.shared_compute_context.?.stableBackend();
            const raw = try cpu.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6 }, &.{ 2, 3 });
            defer cpu.free(raw);
            const transposed = try cpu.primTranspose(raw, &.{ 1, 0 }, &.{ 2, 3 });
            defer cpu.free(transposed);
            var handles = [_]@import("../ops/ops.zig").CT{transposed};
            const source = @import("../backends/session.zig").ResidentOutputs{ .outputs = &handles, .backend = cpu, .allocator = a };
            const transfer_stage = @import("../execution/stage_transfer.zig");
            const gpu = decoder.shared_compute_context.?.stableBackend();
            try std.testing.expect(transfer_stage.supported(cpu, gpu) and transfer_stage.supported(gpu, cpu));
            try std.testing.expect(!transfer_stage.supported(gpu, gpu));
            var copied_table = gpu.vtable.*;
            std.mem.doNotOptimizeAway(&copied_table);
            var foreign = gpu.*;
            foreign.vtable = &copied_table;
            foreign.ptr = @ptrFromInt(16);
            try std.testing.expect(!transfer_stage.supported(cpu, &foreign) and !transfer_stage.supported(&foreign, gpu));
            var no_receiver = decoder;
            no_receiver.shared_compute_context = null;
            const declined = try transfer_stage.copy(a, .{ .resident = &source }, &.{ 3, 2 }, cpu_encoder, no_receiver, null);
            try std.testing.expectEqual(@import("../execution/diagnostics.zig").StagePlacement.Reason.no_destination_context, declined.declined);
            var producer = cpu_encoder;
            producer.invocation_diagnostics = observed.invocation_diagnostics;
            if (kind == .metal) producer.run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 1 }, .static_workspace_bytes = 0, .check_live_memory = false };
            var copied = switch (try transfer_stage.copy(a, .{ .resident = &source }, &.{ 3, 2 }, producer, decoder, null)) {
                .transferred => |result| result,
                .declined => return error.TestUnexpectedResult,
            };
            {
                const resident = &copied.values;
                defer resident.deinit();
                const movements = copied.transfer.observed_transfers orelse return error.MissingStageTransferObservation;
                try std.testing.expectEqual(6 * @sizeOf(f32), movements.upload_bytes);
                if (kind == .metal) {
                    try std.testing.expectEqual(.upload, copied.transfer.transport);
                    try std.testing.expectEqual(0, copied.transfer.temporary_host_bytes);
                } else {
                    try std.testing.expectEqual(.host_bridge, copied.transfer.transport);
                    try std.testing.expectEqual(6 * @sizeOf(f32), copied.transfer.temporary_host_bytes);
                }
                const values = try resident.backend.toFloat32(resident.outputs[0], a);
                defer a.free(values);
                try std.testing.expectEqualSlices(f32, &.{ 1, 4, 2, 5, 3, 6 }, values);
            }
            if (kind == .cuda) {
                // Three DMA ranges cross the staging wrap. Cancellation after
                // the first range must drain its event before refund and retry.
                const audit_mod = @import("../execution/transfer_audit.zig");
                const staging_limit = gpu.vtable.kernels.?.stage_storage.?.gather.?.staging_limit_bytes;
                const columns = staging_limit / (2 * @sizeOf(f32)) + 3;
                const data = try a.alloc(f32, 2 * columns);
                defer a.free(data);
                for (data, 0..) |*v, i| v.* = @floatFromInt(i);
                const base = try cpu.fromFloat32Shape(data, &.{ 2, @intCast(columns) });
                defer cpu.free(base);
                const logical = try cpu.primTranspose(base, &.{ 1, 0 }, &.{ 2, @intCast(columns) });
                defer cpu.free(logical);
                var items = [_]@import("../ops/ops.zig").CT{logical};
                const large_source = @import("../backends/session.zig").ResidentOutputs{ .outputs = &items, .backend = cpu, .allocator = a };
                var staging_controller: @import("../runtime/tier/memory.zig").AdmissionController = .{};
                producer.run_admission = .{ .controller = &staging_controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = staging_limit }, .static_workspace_bytes = 0, .check_live_memory = false };
                const CancelAfterUpload = struct {
                    fn check(context: ?*anyopaque) !void {
                        const audit: *audit_mod.Audit = @ptrCast(@alignCast(context.?));
                        if (audit.upload_calls != 0) return error.Cancelled;
                    }
                };
                {
                    var audit: audit_mod.Audit = .{};
                    try audit_mod.begin(&audit);
                    defer audit_mod.end();
                    try std.testing.expectError(error.Cancelled, transfer_stage.copy(a, .{ .resident = &large_source }, &.{ @intCast(columns), 2 }, producer, decoder, .{ .ptr = &audit, .check_fn = CancelAfterUpload.check, .native_call_policy = .in_process }));
                    try std.testing.expect(audit.upload_bytes > 0 and audit.upload_bytes < data.len * @sizeOf(f32));
                }
                try std.testing.expectEqual(0, staging_controller.snapshot().host_scratch_bytes);
                var uploaded = switch (try transfer_stage.copy(a, .{ .resident = &large_source }, &.{ @intCast(columns), 2 }, producer, decoder, null)) {
                    .transferred => |result| result,
                    .declined => return error.TestUnexpectedResult,
                };
                defer uploaded.values.deinit();
                try std.testing.expectEqual(staging_limit, uploaded.transfer.temporary_host_bytes);
                const measured = uploaded.transfer.observed_transfers orelse return error.MissingStageTransferObservation;
                try std.testing.expectEqual(3, measured.upload_calls);
                try std.testing.expectEqual(data.len * @sizeOf(f32), measured.upload_bytes);
                try std.testing.expectEqual(0, staging_controller.snapshot().host_scratch_bytes);
                const result = try gpu.toFloat32(uploaded.values.outputs[0], a);
                defer a.free(result);
                for (0..columns) |i| {
                    try std.testing.expectEqual(data[i], result[2 * i]);
                    try std.testing.expectEqual(data[columns + i], result[2 * i + 1]);
                }
            }
            if (kind == .metal) {
                const metal = encoder.shared_compute_context.?.stableBackend();
                for ([_]backends.Session{ cpu_decoder, independent }) |receiver| {
                    const handoff = copied_view: {
                        const base = try metal.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6 }, &.{ 2, 3 });
                        defer metal.free(base);
                        const transposed_view = try metal.primTranspose(base, &.{ 1, 0 }, &.{ 2, 3 });
                        defer metal.free(transposed_view);
                        const indexed = try metal.primReshape(transposed_view, &.{ 2, 3 });
                        defer metal.free(indexed);
                        var items = [_]@import("../ops/ops.zig").CT{indexed};
                        const logical = @import("../backends/session.zig").ResidentOutputs{ .outputs = &items, .backend = metal, .allocator = a };
                        break :copied_view switch (try transfer_stage.copy(a, .{ .resident = &logical }, &.{ 2, 3 }, encoder, receiver, null)) {
                            .transferred => |result| result,
                            .declined => return error.MissingResidentResult,
                        };
                    };
                    var retained = handoff.values;
                    defer retained.deinit();
                    if (receiver.backend() == .native)
                        try std.testing.expectEqual(.download, handoff.transfer.transport)
                    else
                        try std.testing.expectEqual(.host_bridge, handoff.transfer.transport);
                    try std.testing.expectEqual(0, handoff.transfer.temporary_host_bytes);
                    const host = try retained.backend.toFloat32(retained.outputs[0], a);
                    defer a.free(host);
                    try std.testing.expectEqualSlices(f32, &.{ 1, 4, 2, 5, 3, 6 }, host);
                }
            }
            var mixed = try stage_runtime.encode(a, cpu_encoder, decoder, &.{pixels}, null, null);
            defer mixed.deinit(a);
            try std.testing.expect(mixed == .resident);
            try std.testing.expectEqual(decoder.shared_compute_context.?.stableBackend(), mixed.resident.values.backend);
            var decoded = try task.greedyDecodeOutputs(a, &mixed, &.{1}, 1, false);
            defer decoded.deinit();
            try std.testing.expectEqualSlices(i32, expected.text_ids, decoded.text_ids);
        }
        const Cancel = struct {
            fn check(_: ?*anyopaque) !void {
                return error.Cancelled;
            }
        };
        task.execution_control = .{ .check_fn = Cancel.check };
        try std.testing.expectError(error.Cancelled, task.greedyDecodeOutputs(a, &encoded, &.{1}, 1, false));
        if (kind == .native) {
            task.execution_control = null;
            const Case = struct {
                fn run(allocator: std.mem.Allocator, pipeline: *EncoderDecoderPipeline, values: *stage_runtime.EncoderOutputs) !void {
                    var result = try pipeline.greedyDecodeOutputs(allocator, values, &.{1}, 1, false);
                    defer result.deinit();
                    try std.testing.expectEqualSlices(i32, &.{ 0, 1 }, result.text_ids);
                }
            };
            try platform.allocator.checkAllAllocationFailures(a, Case.run, .{ &task, @as(*stage_runtime.EncoderOutputs, &encoded) });
        }
    }
}

test "model selection component discovery preserves ONNX aliases before binding" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "blobs");
    try tmp.dir.writeFile(io, .{ .sub_path = "blobs/encoder", .data = "data" });
    try tmp.dir.writeFile(io, .{ .sub_path = "blobs/decoder", .data = "data" });
    try tmp.dir.symLink(io, "blobs/encoder", "encoder_model.onnx", .{});
    try tmp.dir.symLink(io, "blobs/decoder", "decoder_model.onnx", .{});
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const paths = try findEncoderDecoderPaths(a, root);
    defer a.free(paths.encoder);
    defer a.free(paths.decoder);
    try std.testing.expect(std.mem.endsWith(u8, paths.encoder, "/encoder_model.onnx"));
    try std.testing.expect(std.mem.endsWith(u8, paths.decoder, "/decoder_model.onnx"));
}
