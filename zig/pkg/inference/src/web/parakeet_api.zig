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
const nemo_names = @import("../models/parakeet_nemo_names.zig");
const HfTokenizer = @import("inference_hf_tokenizer").HfTokenizer;
const parakeet_dictionary = @import("../architectures/parakeet_dictionary.zig");
const plan_mod = @import("../plan/root.zig");
const ops = @import("../ops/ops.zig");

pub const abi_version: u32 = 2;
pub const max_models = 4;

pub const Model = struct {
    /// Allocates the model, its weights and, once finalized, its activations.
    backing: std.mem.Allocator,
    pool: WeightPool,
    compute: wasm_compute.WasmCompute,
    config: parakeet.Config,
    vocab: parakeet.Vocab,
    /// Turns dictionary entries into token ids; null when the tokenizer file cannot encode.
    tokenizer: ?*HfTokenizer,
    positions: parakeet_arch.PositionCache,
    convolutions: parakeet_arch.ConvolutionCache,
    tensors: usize = 0,
    weight_bytes: usize = 0,
    finalized: bool = false,
    last: Stats = .{},
    /// The encoder runs through a plan when the page asked for plans
    /// (`inference_set_plans`) before `finalize`. A planned forward reads
    /// its own caches: theirs hold tensors of the plan backend.
    session: ?plan_mod.Session = null,
    planned_positions: ?parakeet_arch.PositionCache = null,
    planned_convolutions: parakeet_arch.ConvolutionCache = .{},
    /// The TDT decoder's CPU backend when the encoder runs on the GPU.
    decoder_view: ?wasm_compute.WasmCompute = null,
    /// Greedy TDT (`parakeet_arch.DeviceDecoder`) on `decoder_view`, else on
    /// `compute`. Its label table holds embeddings rather than first-layer
    /// input products, to keep wasm32 memory down.
    device_decoder: ?parakeet_arch.DeviceDecoder = null,

    fn decoderBackend(self: *Model) ops.ComputeBackend {
        if (self.decoder_view) |*view| return view.computeBackend();
        return self.compute.computeBackend();
    }

    const Encode = struct {
        model: *Model,
        allocator: std.mem.Allocator,
        features: []const f32,
        frames: usize,

        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            const model = f.model;
            const planned = if (model.session) |*session| session.planned(cb) else false;
            if (planned) return parakeet_arch.encodeHidden(cb, f.allocator, model.config, .{ .host = f.features }, f.frames, &model.planned_positions.?, &model.planned_convolutions, null);
            return parakeet_arch.encodeHidden(cb, f.allocator, model.config, .{ .host = f.features }, f.frames, &model.positions, &model.convolutions, null);
        }

        pub fn discard(f: @This(), result: []f32) void {
            f.allocator.free(result);
        }
    };

    /// Plan statistics, or null when the encoder runs eagerly.
    pub fn planStats(self: *const Model) ?plan_mod.Stats {
        const session = self.session orelse return null;
        const plan = session.active() orelse return null;
        return plan.stats;
    }
};

/// Size of the last transcription, in the order returned by
/// `parakeet_last_stats`. The module has no host clock, so callers time
/// `parakeet_transcribe` themselves.
pub const Stats = struct {
    encoder_frames: f64 = 0,
    tokens: f64 = 0,
    audio_seconds: f64 = 0,
    /// Dictionary entries the request's TDT decoder could use.
    dictionary_entries_used: f64 = 0,
};

const Slot = struct { handle: u32 = 0, model: ?*Model = null };
var slots: [max_models]Slot = @splat(.{});
var next_handle: u32 = 1;

fn findSlot(handle: u32) !*Slot {
    if (handle == 0) return error.InvalidHandle;
    for (&slots) |*slot| if (slot.handle == handle) return slot;
    return error.InvalidHandle;
}

pub fn get(handle: u32) !*Model {
    return (try findSlot(handle)).model.?;
}

pub fn create(allocator: std.mem.Allocator, config_json: []const u8, processor_json: []const u8, tokenizer_json: []const u8) !u32 {
    const slot = for (&slots) |*entry| {
        if (entry.model == null) break entry;
    } else return error.TooManyModels;
    if (next_handle == 0) return error.ModelHandlesExhausted;
    const config = try parakeet.parseConfig(allocator, config_json, if (processor_json.len == 0) null else processor_json);
    var vocab = try parakeet.Vocab.parse(allocator, tokenizer_json);
    errdefer vocab.deinit();
    const tokenizer = HfTokenizer.loadFromBytes(allocator, tokenizer_json) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => null,
    };
    errdefer if (tokenizer) |loaded| loaded.deinitSelf();
    const model = try allocator.create(Model);
    model.* = .{
        .backing = allocator,
        .pool = .{ .backing = allocator },
        .compute = undefined,
        .config = config,
        .vocab = vocab,
        .tokenizer = tokenizer,
        .positions = .{ .allocator = allocator, .max_bytes = 24 << 20, .warm_frames = 64 },
        .convolutions = .{ .owner_allocator = allocator },
    };
    model.compute = wasm_compute.WasmCompute.init(model.pool.allocator());
    model.compute.cpu_weight_panels = true;
    model.compute.resident_dense_gpu = model.compute.use_gpu;
    const handle = next_handle;
    next_handle +%= 1;
    slot.* = .{ .handle = handle, .model = model };
    return handle;
}

/// Register one tensor. `shape` is outermost-first (PyTorch order).
/// `tensor_type` is a GGML type id (0 F32, 1 F16, 2 Q4_0, 8 Q8_0, 12 Q4_K,
/// 30 BF16). Trailing unit kernel axes of pointwise convolutions are
/// dropped. BatchNorm step counters are ignored.
pub fn registerTensor(handle: u32, name: []const u8, shape: []const i64, tensor_type: u32, bytes: []const u8) !void {
    const model = try get(handle);
    if (model.finalized) return error.ModelFinalized;
    if (std.mem.endsWith(u8, name, "num_batches_tracked")) return;
    // NVIDIA's GGUF exports keep NeMo module names (and tensors the
    // architecture recomputes); read them under their transformers names.
    if (nemo_names.unused(name)) return;
    var renamed: [256]u8 = undefined;
    const model_name = nemo_names.toModel(&renamed, name) orelse name;
    const kind = switch (tensor_types.TensorType.fromRaw(tensor_type)) {
        .known => |known| known,
        else => return error.UnsupportedTensorType,
    };
    var dims = shape;
    if (dims.len == 3 and dims[2] == 1) dims = dims[0..2];
    try model.compute.registerShapedWeight(model_name, dims, bytes, kind);
    // The CPU TDT revisits these matrices for each token or duration.
    if (model.compute.use_gpu and model.config.head == .tdt and dims.len == 2 and
        (std.mem.startsWith(u8, model_name, "decoder.lstm.weight_") or
            std.mem.eql(u8, model_name, "decoder.decoder_projector.weight") or
            std.mem.eql(u8, model_name, "joint.head.weight")))
        try model.compute.expandCpuWeight(model_name);
    model.tensors += 1;
    model.weight_bytes += bytes.len;
}

/// Check that every tensor the architecture reads is present.
pub fn finalize(handle: u32) !void {
    const model = try get(handle);
    try parakeet_arch.validateWeights(model.config, model, struct {
        fn contains(m: *Model, name: []const u8) bool {
            return m.compute.weights.contains(name);
        }
    }.contains);
    if (plan_mod.requested()) {
        model.session = plan_mod.Session.init(model.backing, model.compute.computeBackend(), true, null);
        model.planned_positions = .{ .allocator = model.backing, .max_bytes = model.positions.max_bytes, .warm_frames = model.positions.warm_frames };
        model.planned_convolutions = .{ .owner_allocator = model.backing };
    }
    if (model.config.head == .tdt) {
        if (model.compute.use_gpu) model.decoder_view = model.compute.cpuView();
        const decoder_cb = model.decoderBackend();
        model.device_decoder = try parakeet_arch.DeviceDecoder.init(&decoder_cb, model.backing, model.config, .{ .input_table = false });
    }
    model.finalized = true;
    model.pool.packing = false;
}

pub fn unload(handle: u32) void {
    const slot = findSlot(handle) catch return;
    const model = slot.model.?;
    var cb = model.compute.computeBackend();
    if (model.session) |*session| {
        if (session.plan != null) {
            model.planned_convolutions.deinit(&session.forward, model.backing);
            if (model.planned_positions) |*positions| positions.deinit(&session.forward);
        }
        session.deinit();
    }
    model.convolutions.deinit(&cb, model.backing);
    model.positions.deinit(&cb);
    if (model.device_decoder) |*decoder| decoder.deinit();
    if (model.decoder_view) |*view| view.computeBackend().deinit();
    cb.deinit();
    model.vocab.deinit();
    if (model.tokenizer) |tokenizer| tokenizer.deinitSelf();
    model.pool.deinit();
    const allocator = model.backing;
    allocator.destroy(model);
    slot.* = .{};
}

/// Compile one request's dictionary, a JSON array of strings. Empty input
/// or an empty array means no dictionary. Only the TDT head uses one.
fn compileDictionary(allocator: std.mem.Allocator, model: *const Model, serialized: []const u8) !parakeet_dictionary.Dictionary {
    if (serialized.len == 0) return .{ .sequences = &.{}, .entries_used = 0 };
    const parsed = try std.json.parseFromSlice([]const []const u8, allocator, serialized, .{});
    defer parsed.deinit();
    if (parsed.value.len == 0) return .{ .sequences = &.{}, .entries_used = 0 };
    if (model.config.head != .tdt) return error.DictionaryRequiresTdt;
    const tokenizer = model.tokenizer orelse return error.UnsupportedTokenizer;
    return parakeet_dictionary.compile(allocator, tokenizer.tokenizer(), @intCast(model.config.blank_token_id), parsed.value);
}

/// Audio longer than this is transcribed in equal chunks, bounding encoder
/// activation memory within the wasm32 address space.
pub const max_chunk_seconds: u32 = 20;

/// Transcribe mono PCM. `dictionary` is a JSON array of names to prefer for
/// this request only, or empty. Writes UTF-8 text to `out` and returns its length.
pub fn transcribe(allocator: std.mem.Allocator, handle: u32, pcm: []const f32, sample_rate: u32, dictionary: []const u8, out: []u8) !u32 {
    const text = try transcribeAlloc(allocator, handle, pcm, sample_rate, dictionary);
    defer allocator.free(text);
    if (out.len < text.len) return error.OutputBufferTooSmall;
    @memcpy(out[0..text.len], text);
    return @intCast(text.len);
}

/// The caller owns the returned transcript. `dictionary` applies to this
/// request only; it is compiled once and shared by every chunk.
pub fn transcribeAlloc(allocator: std.mem.Allocator, handle: u32, pcm: []const f32, sample_rate: u32, dictionary: []const u8) ![]u8 {
    const model = try get(handle);
    if (!model.finalized) return error.ModelNotFinalized;
    const config = model.config;
    const bias = try compileDictionary(allocator, model, dictionary);
    defer allocator.free(bias.sequences);
    const samples = try audio.copyOrResample(allocator, pcm, sample_rate, config.sampling_rate);
    defer allocator.free(samples);
    var cb = model.compute.computeBackend();
    const decoder: ?*parakeet_arch.DeviceDecoder = if (model.device_decoder) |*device| device else null;
    var text: std.ArrayListUnmanaged(u8) = .empty;
    defer text.deinit(allocator);
    var stats = Stats{
        .audio_seconds = @as(f64, @floatFromInt(samples.len)) / @as(f64, @floatFromInt(config.sampling_rate)),
        .dictionary_entries_used = @floatFromInt(bias.entries_used),
    };
    const chunk_len = features_mod.chunkLength(config, samples.len, max_chunk_seconds);
    var start: usize = 0;
    while (start < samples.len) : (start += chunk_len) {
        const piece = samples[start..@min(samples.len, start + chunk_len)];
        if (piece.len < features_mod.minChunkSamples(config)) continue;
        var features = try features_mod.compute(allocator, config, piece);
        defer features.deinit(allocator);
        const options: parakeet_arch.TranscribeOptions = .{ .dictionary_sequences = bias.sequences };
        const planned_session: ?*plan_mod.Session = if (model.session) |*session| (if (session.active() != null) session else null) else null;
        var transcript: parakeet_arch.Transcript = if (planned_session) |session| planned: {
            // The encoder is one planned forward; the decoder reads its
            // result on the host decoder (or this backend).
            try parakeet_arch.warmCaches(&session.forward, allocator, config, features.frames, &model.planned_positions.?, &model.planned_convolutions);
            const hidden = try session.run(plan_mod.key("parakeet-encoder", &.{features.frames}), Model.Encode, Model.Encode{ .model = model, .allocator = allocator, .features = features.data, .frames = features.frames });
            defer allocator.free(hidden);
            const encoder_frames = config.encoderFrames(features.frames);
            var timing = parakeet_arch.Timing{ .encoder_frames = encoder_frames };
            const tokens = try parakeet_arch.decodeHidden(&cb, allocator, config, hidden, encoder_frames, &timing, options, decoder);
            break :planned .{ .tokens = tokens, .timing = timing };
        } else try parakeet_arch.transcribeFeaturesWithOptions(&cb, allocator, config, features.data, features.frames, &model.positions, &model.convolutions, false, decoder, options);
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
    if (text.items.len > std.math.maxInt(u32)) return error.TranscriptTooLarge;
    const result = try text.toOwnedSlice(allocator);
    model.last = stats;
    return result;
}

pub fn lastStats(handle: u32, out: []f64) !u32 {
    const model = try get(handle);
    const s = model.last;
    const values = [_]f64{ s.encoder_frames, s.tokens, s.audio_seconds, s.dictionary_entries_used };
    if (out.len < values.len) return error.OutputBufferTooSmall;
    @memcpy(out[0..values.len], &values);
    return values.len;
}

pub fn weightBytes(handle: u32) !u64 {
    return (try get(handle)).weight_bytes;
}
