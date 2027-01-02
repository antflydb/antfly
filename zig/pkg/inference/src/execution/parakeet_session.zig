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

//! Managed Parakeet inference over normalized mono PCM. Concurrent runs
//! share the model: their encoder forwards take the device in turn and
//! their decodes the host decoder in turn (`native_parakeet.Model`), so one
//! run's encoder overlaps another's decode.

const std = @import("std");
const backends = @import("../backends/backends.zig");
const architecture = @import("../architectures/parakeet.zig");
const native = @import("../native_parakeet.zig");
const parakeet = @import("../models/parakeet.zig");
const features = @import("../pipelines/parakeet_features.zig");
const manifest = @import("../models/manifest.zig");
const PublishedArtifacts = @import("../registry/published_artifacts.zig").PublishedArtifacts;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Session = backends.Session;
const Tensor = backends.Tensor;
const TensorInfo = backends.TensorInfo;
const Allocator = std.mem.Allocator;

pub const window_seconds = 30;

/// Windows a call may name ahead (`next_lengths`).
pub const max_next_windows = architecture.max_tdt_batch - 1;

pub fn supportsBackend(backend: backends.BackendType) bool {
    return switch (backend) {
        .native, .metal, .cuda => true,
        .wasm, .pjrt => false,
    };
}

pub fn open(a: Allocator, io: ?std.Io, artifacts: *PublishedArtifacts, man: *const manifest.ModelManifest, backend_type: backends.BackendType, control: Control) !Session {
    try control.check();
    const backend: native.Backend = switch (backend_type) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        .wasm, .pjrt => return error.UnsupportedBackend,
    };
    const format: native.CheckpointFormat = switch (man.nativeWeightArtifactKind() orelse return error.NoModelFileFound) {
        .gguf => .gguf,
        .safetensors => .safetensors,
        .sharded_safetensors => return error.UnsupportedParakeetCheckpoint,
    };
    const path = switch (format) {
        .gguf => man.gguf_path.?,
        .safetensors => man.safetensors_path.?,
    };
    const config_bytes = try artifacts.readPath(man.config_path orelse return error.InvalidParakeetConfig, 1 << 20);
    defer artifacts.allocator.free(config_bytes);
    const processor_bytes = if (man.preprocessor_config_path orelse man.processor_config_path) |processor|
        try artifacts.readPath(processor, 1 << 20)
    else
        null;
    defer if (processor_bytes) |bytes| artifacts.allocator.free(bytes);
    const config = try parakeet.parseConfig(a, config_bytes, processor_bytes);
    // Match the highest rate accepted by the streaming transport. Keep
    // request resampling and the load-time probe inside that audio envelope.
    if (config.sampling_rate > 192_000) return error.InvalidParakeetConfig;
    const vocab = try artifacts.readPath(man.tokenizer_json_path orelse return error.MissingTokenizer, 64 << 20);
    defer artifacts.allocator.free(vocab);
    const self = try a.create(Owner);
    errdefer a.destroy(self);
    self.* = .{
        .model = try native.Model.loadCheckpoint(a, io, config, vocab, path, format, backend, control),
        .backend_type = backend_type,
    };
    for (self.model.vocab.pieces) |piece| self.max_piece_bytes = @max(self.max_piece_bytes, piece.len);
    return .{ .ptr = self, .vtable = &vtable };
}

/// A session over a model loaded outside the registry (the dev CLI), which
/// it takes. Windows of it run as the server's do.
pub fn fromModel(a: Allocator, model: native.Model, backend_type: backends.BackendType) !Session {
    const self = try a.create(Owner);
    self.* = .{ .model = model, .backend_type = backend_type };
    for (self.model.vocab.pieces) |piece| self.max_piece_bytes = @max(self.max_piece_bytes, piece.len);
    return .{ .ptr = self, .vtable = &vtable };
}

/// Bias every window of `session` towards `sequences`
/// (`parakeet_dictionary.compile`), which must outlive its runs. Null when
/// `session` is not a Parakeet session.
pub fn setDictionary(session: Session, sequences: []const i32) ?void {
    if (session.vtable != &vtable) return null;
    owner(session.ptr).dictionary = sequences;
}

/// The model a Parakeet session runs.
pub fn modelOf(session: Session) ?*native.Model {
    if (session.vtable != &vtable) return null;
    return &owner(session.ptr).model;
}

var ahead_owners: std.atomic.Value(u64) = .init(0);

/// An id for one caller's run of windows (`TranscribeOptions.ahead_owner`).
pub fn aheadOwner() u64 {
    return ahead_owners.fetchAdd(1, .monotonic) +% 1;
}

pub fn sampleRate(session: Session) ?u32 {
    if (session.vtable != &vtable) return null;
    return owner(session.ptr).model.config.sampling_rate;
}

const Owner = struct {
    model: native.Model,
    backend_type: backends.BackendType,
    max_piece_bytes: usize = 0,
    dictionary: []const i32 = &.{},
};

fn owner(ptr: *anyopaque) *Owner {
    return @ptrCast(@alignCast(ptr));
}

const vtable: Session.VTable = .{
    .inputInfo = inputInfo,
    .outputInfo = outputInfo,
    .run = run,
    .runWithControl = runWithControl,
    .runGeometry = runGeometry,
    .backend = sessionBackend,
    .close = close,
};

fn sessionBackend(ptr: *anyopaque) backends.BackendType {
    return owner(ptr).backend_type;
}

fn close(ptr: *anyopaque) void {
    const self = owner(ptr);
    const allocator = self.model.allocator;
    self.model.deinit();
    allocator.destroy(self);
}

fn inputInfo(_: *anyopaque) []const TensorInfo {
    return &.{
        .{ .name = "pcm", .dtype = .f32, .shape = &.{ 1, -1 } },
        .{ .name = "output_token_limit", .dtype = .i64, .shape = &.{1} },
    };
}

fn outputInfo(_: *anyopaque) []const TensorInfo {
    return &.{
        .{ .name = "transcript", .dtype = .u8, .shape = &.{ 1, -1 } },
        .{ .name = "decode_stats", .dtype = .i64, .shape = &.{5} },
        // One row per word: its bytes `[start, end)` of the transcript and
        // its start and end in milliseconds from the first sample.
        .{ .name = "word_spans", .dtype = .i64, .shape = &.{ -1, 4 } },
    };
}

fn runGeometry(ptr: *anyopaque, inputs: @import("../backends/session.zig").ShapeInputs, batch: usize) !?@import("../backends/session.zig").RunGeometry {
    if (batch != 1) return error.InvalidInputShape;
    const self = owner(ptr);
    const samples = try inputSamples(self.model.config, inputs);
    return try estimateRun(self.model.config, self.backend_type, samples, self.max_piece_bytes);
}

fn inputSamples(config: parakeet.Config, inputs: @import("../backends/session.zig").ShapeInputs) !usize {
    if (inputs.len() != 2 and inputs.len() != 4 and inputs.len() != 5) return error.InvalidInputShape;
    const pcm = inputs.get(0);
    const limit = inputs.get(1);
    if (pcm.dtype != .f32 or pcm.shape.len != 2 or pcm.shape[0] != 1 or limit.dtype != .i64 or !std.mem.eql(i64, limit.shape, &.{1}))
        return error.InvalidInputShape;
    if (inputs.len() == 5) {
        // The windows the caller transcribes next, joined, and their lengths
        // (`TranscribeOptions.next_windows`).
        const lengths = inputs.get(4);
        if (lengths.dtype != .i64 or lengths.shape.len != 1 or lengths.shape[0] < 1 or lengths.shape[0] > max_next_windows) return error.InvalidInputShape;
    }
    if (inputs.len() >= 4) {
        // The window the caller transcribes next and the caller's id
        // (`TranscribeOptions.next`, `ahead_owner`).
        const next = inputs.get(2);
        const ahead_owner = inputs.get(3);
        if (next.dtype != .f32 or next.shape.len != 2 or next.shape[0] != 1 or ahead_owner.dtype != .i64 or !std.mem.eql(i64, ahead_owner.shape, &.{1}))
            return error.InvalidInputShape;
    }
    const samples = std.math.cast(usize, pcm.shape[1]) orelse return error.AudioTooLarge;
    if (samples > window_seconds * @as(usize, config.sampling_rate)) return error.AudioTooLong;
    return samples;
}

fn estimateRun(config: parakeet.Config, backend: backends.BackendType, samples: usize, max_piece_bytes: usize) !@import("../backends/session.zig").RunGeometry {
    const frames = features.validFrames(config, samples);
    if (frames < 2) return .{ .sequence = 1, .output_bytes = 5 * @sizeOf(i64) };
    const rows = config.encoderFrames(frames);
    if (rows == 0) return error.AudioTooShort;
    const mels: usize = config.num_mel_bins;
    const width: usize = config.hidden_size;
    const fft: usize = config.n_fft;
    const bins = fft / 2 + 1;
    const matrix = struct {
        fn bytes(height: usize, columns: usize) !usize {
            return std.math.mul(usize, try std.math.mul(usize, height, columns), @sizeOf(f32));
        }
        const add = struct {
            fn bytes(a: usize, b: usize) !usize {
                return std.math.add(usize, a, b);
            }
        }.bytes;
    };
    const feature_bytes = try matrix.bytes(frames, mels);
    // A non-power-of-two FFT retains a chirp and two complex banks with
    // fewer than 4*n entries each. Include the window, power and filter spans.
    const frontend = try matrix.add(feature_bytes, try matrix.add(
        try matrix.bytes(1, samples + 40 * fft + bins + 4 * mels),
        try matrix.bytes(mels, bins),
    ));

    const stride: usize = config.subsampling_conv_stride;
    const positions = try std.math.mul(usize, try std.math.divCeil(usize, frames, stride), try std.math.divCeil(usize, mels, stride));
    const kernel: usize = config.subsampling_conv_kernel_size;
    const conv_bytes = try matrix.add(feature_bytes, try matrix.bytes(positions, try matrix.add(
        3 * @as(usize, config.subsampling_conv_channels),
        try std.math.mul(usize, kernel, kernel),
    )));
    const gpu = backend == .cuda or backend == .metal;
    const activation_bytes = try matrix.bytes(rows, 36 * width + 4 * @as(usize, config.intermediate_size));
    const scores = if (gpu) blk: {
        const tile = architecture.relativeAttentionTile(rows, config.num_attention_heads);
        // Include the generic shift/softmax fallback as Metal can retain
        // every intermediate until the command frame is submitted.
        const columns = 3 * (tile.queries + tile.keys) + 7 * tile.keys;
        break :blk try matrix.bytes(try std.math.mul(usize, tile.queries, config.num_attention_heads), columns);
    } else try @import("inference_linalg").relativeShiftAttentionScratchBytes(rows, config.num_attention_heads, config.headDim());
    const layers = if (backend == .metal) architecture.metalLayersPerFrame(rows, config.num_hidden_layers) else 1;
    const encoder = try std.math.mul(usize, layers, try matrix.add(activation_bytes, scores));
    const decode_bytes = switch (config.head) {
        .ctc => try matrix.bytes(rows, width + 2 * @as(usize, config.vocab_size)),
        .tdt => try matrix.add(try matrix.bytes(rows, width + 2 * @as(usize, config.decoder_hidden_size)), try matrix.bytes(1, 4 * @as(usize, config.jointOutputs()) + 12 * @as(usize, config.decoder_hidden_size))),
    };
    // The projected-position cache's retained tensors are charged at load.
    // The temporary sinusoid construction and host head readback are per run.
    const position_bytes = try matrix.bytes(if (gpu) 2 * (@max(rows, 384) + 63) else 2 * rows, width);
    const host_bytes = @max(frontend, try matrix.add(feature_bytes, @max(position_bytes, if (gpu) decode_bytes else 0)));
    const max_tokens = try std.math.mul(usize, rows, if (config.head == .ctc) 1 else config.max_symbols_per_step);
    // Byte fallback and UTF-8 replacement can expand a decoded byte into a
    // three-byte replacement character, even for a one-byte vocabulary piece.
    const max_text = try std.math.mul(usize, max_tokens, @max(max_piece_bytes, 3));
    // A word has at least one token; its span is four integers.
    const max_spans = try std.math.mul(usize, max_tokens, 4 * @sizeOf(i64));
    return .{
        .sequence = rows,
        .output_bytes = try std.math.add(usize, 5 * @sizeOf(i64), try std.math.add(usize, max_text, max_spans)),
        .workspace_bytes = @max(conv_bytes, encoder, decode_bytes),
        .host_preprocess_bytes = host_bytes,
    };
}

fn run(ptr: *anyopaque, inputs: []const Tensor, a: Allocator) ![]Tensor {
    return runWithControl(ptr, inputs, a, .{ .native_call_policy = .in_process });
}

fn runWithControl(ptr: *anyopaque, inputs: []const Tensor, a: Allocator, control: Control) ![]Tensor {
    const self = owner(ptr);
    const samples = try inputSamples(self.model.config, .{ .tensors = inputs });
    const pcm = inputs[0].asFloat32IfAligned() orelse return error.InvalidInputShape;
    if (pcm.len != samples) return error.InvalidInputShape;
    const limit = &inputs[1];
    if (limit.data.len != @sizeOf(i64) or !std.mem.isAligned(@intFromPtr(limit.data.ptr), @alignOf(i64))) return error.InvalidInputShape;
    const max_tokens = if (limit.asInt64()[0] == -1) null else std.math.cast(usize, limit.asInt64()[0]) orelse return error.InvalidInputShape;
    var next: ?[]const f32 = null;
    var ahead_owner: u64 = 0;
    var next_windows: [max_next_windows][]const f32 = undefined;
    var next_count: usize = 0;
    if (inputs.len == 5) {
        const lengths = &inputs[4];
        if (!std.mem.isAligned(@intFromPtr(lengths.data.ptr), @alignOf(i64))) return error.InvalidInputShape;
        const joined = inputs[2].asFloat32IfAligned() orelse return error.InvalidInputShape;
        var at: usize = 0;
        for (lengths.asInt64()) |length| {
            const len = std.math.cast(usize, length) orelse return error.InvalidInputShape;
            if (next_count == max_next_windows or len > joined.len - at or len > window_seconds * @as(usize, self.model.config.sampling_rate)) return error.InvalidInputShape;
            next_windows[next_count] = joined[at..][0..len];
            next_count += 1;
            at += len;
        }
        if (at != joined.len) return error.InvalidInputShape;
    }
    if (inputs.len >= 4) {
        const id = &inputs[3];
        if (id.data.len != @sizeOf(i64) or !std.mem.isAligned(@intFromPtr(id.data.ptr), @alignOf(i64))) return error.InvalidInputShape;
        // An empty next window names no audio.
        if (inputs[2].data.len != 0 and next_count == 0) next = inputs[2].asFloat32IfAligned() orelse return error.InvalidInputShape;
        ahead_owner = @bitCast(id.asInt64()[0]);
    }
    try control.check();
    var result = try self.model.transcribePcmWithOptions(a, pcm, window_seconds, .{ .control = control, .max_tokens = max_tokens, .next = next, .next_windows = next_windows[0..next_count], .ahead_owner = ahead_owner, .dictionary_sequences = self.dictionary });
    errdefer result.deinit(a);
    try control.check();

    const spans = try a.alloc(i64, result.words.len * 4);
    defer a.free(spans);
    for (result.words, 0..) |word, index| {
        spans[index * 4 ..][0..4].* = .{ @intCast(word.start), @intCast(word.end), @intCast(word.start_ms), @intCast(word.end_ms) };
    }
    var word_spans = try Tensor.initInt64(a, "word_spans", &.{ @intCast(result.words.len), 4 }, spans);
    errdefer word_spans.deinit();
    const output = try a.alloc(Tensor, 3);
    errdefer a.free(output);
    const text_shape = try a.dupe(i64, &.{ 1, @intCast(result.text.len) });
    errdefer a.free(text_shape);
    output[0] = .{
        .data = result.text,
        .dtype = .u8,
        .shape = text_shape,
        .name = "transcript",
        .allocator = a,
        .owns_data = true,
        .owns_shape = true,
    };
    output[1] = try Tensor.initInt64(a, "decode_stats", &.{5}, &.{
        @intCast(result.tokens),
        @intCast(result.timing.features_ns),
        @intCast(result.timing.encoder_ns),
        @intCast(result.timing.decode_ns),
        @intCast(result.timing.decode_steps),
    });
    output[2] = word_spans;
    a.free(result.words);
    result.words = &.{};
    return output;
}

test "Parakeet admission covers host preprocessing and bounds tiled GPU scores" {
    try built_architectures.skipUnless(.parakeet);
    var config = parakeet.Config{
        .subsampling_conv_channels = 2,
        .num_hidden_layers = 4,
        .hidden_size = 32,
        .intermediate_size = 64,
        .num_attention_heads = 8,
        .vocab_size = 32,
    };
    const medium_samples = 16_000 * 20;
    const metal = try estimateRun(config, .metal, medium_samples, 8);
    const cuda = try estimateRun(config, .cuda, medium_samples, 8);
    try std.testing.expect(metal.workspace_bytes > cuda.workspace_bytes);
    try std.testing.expect(cuda.host_preprocess_bytes > medium_samples * @sizeOf(f32));
    config.subsampling_factor = 2;
    const more_rows = try estimateRun(config, .cuda, 16_000 * 30, 8);
    try std.testing.expect(more_rows.sequence > 1024);
    try std.testing.expect(more_rows.workspace_bytes < more_rows.sequence * more_rows.sequence * config.num_attention_heads * @sizeOf(f32));
}

const built_architectures = @import("../architectures/built.zig");
