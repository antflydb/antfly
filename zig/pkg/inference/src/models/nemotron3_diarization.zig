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

//! Nemotron 3 Diarization and NVIDIA Sortformer checkpoint configuration.
//!
//! Both are Sortformer diarizers: an encoder, a speaker head and the
//! Arrival-Order Speaker Cache. Nemotron 3 encodes with a rotary Transformer;
//! streaming Sortformer (`diar_streaming_sortformer_4spk-v2` and `-v2.1`)
//! with a FastConformer followed by a post-norm Transformer, configured by
//! the `sortformer.*` metadata of its GGUF export (`sortformerFromMetadata`).
//! The offline `diar_sortformer_4spk-v1` normalizes features over the whole
//! recording, which streaming analysis cannot, and is not supported.
//!
//! Reads the Hugging Face `transformers` layout
//! (`Nemotron3DiarizationForAudioFrameClassification`): a nested
//! `audio_config` (the Transformer encoder), `head_config` (projection,
//! sub-pixel upsampler and speaker classifier), `streaming_config` (the
//! Arrival-Order Speaker Cache policy) and the offline chunking fields at the
//! top level. `processor_config.json` supplies the feature extractor and the
//! streaming latency modes.

const std = @import("std");

pub const max_speakers = 8;

/// Chunk sizes of one latency profile, in encoder frames (80 ms each).
pub const Profile = struct {
    chunk_length: u32,
    /// Look-ahead frames attended to but not scored until the next chunk.
    right_context: u32,
    /// Look-back frames of the previous chunk fed again.
    left_context: u32 = 0,
    fifo_length: u32,
    speaker_cache_update_period: u32,

    /// Algorithmic latency: one chunk plus its look-ahead.
    pub fn latencyMs(self: Profile, frame_ms: u32) u32 {
        return (self.chunk_length + self.right_context) * frame_ms;
    }
};

/// How activity probabilities become speaker regions: hysteresis thresholds
/// (on at `onset`, off below `offset`), padding of every run, runs closer
/// than `min_silence_ms` merged and runs shorter than `min_speech_ms`
/// dropped. Tuned per profile on the qualification harness's development
/// splits and shipped with the model; not public API.
pub const PostProcessing = struct {
    onset: f32 = 0.5,
    offset: f32 = 0.5,
    pad_onset_ms: u32 = 0,
    pad_offset_ms: u32 = 0,
    min_speech_ms: u32 = 0,
    min_silence_ms: u32 = 0,

    fn valid(self: PostProcessing) bool {
        return std.math.isFinite(self.onset) and std.math.isFinite(self.offset) and
            self.onset > 0 and self.onset < 1 and self.offset > 0 and self.offset <= self.onset;
    }
};

/// Tensor naming of a checkpoint: the `transformers` safetensors export, or
/// NVIDIA's NeMo-named GGUF export (fused QKV attention).
pub const Layout = enum { transformers, nemo };

/// The encoder in front of the shared speaker head and cache.
pub const Encoder = enum { nemotron3, sortformer };

/// Sortformer's encoder: a FastConformer (`hidden_size`,
/// `intermediate_size`, `num_hidden_layers`, `num_attention_heads`) whose
/// projection to `head_hidden_size` feeds a post-norm Transformer.
pub const Sortformer = struct {
    conv_kernel_size: u32 = 9,
    subsampling_conv_channels: u32 = 256,
    /// Scale the subsampled input by sqrt(hidden_size).
    xscaling: bool = true,
    use_bias: bool = true,
    transformer_layers: u32 = 18,
    transformer_inner_size: u32 = 768,
    transformer_heads: u32 = 8,
    /// Popped FIFO frames whose speaker probabilities sum below this
    /// update the running silence embedding of the speaker cache.
    silence_threshold: f32 = 0.2,
    /// Set by the loader: whether the Transformer key projection has a bias.
    key_bias: bool = true,
};

pub const ProfileName = enum {
    offline,
    low_latency,
    very_low_latency,
    ultra_low_latency,

    pub fn parse(text: []const u8) ?ProfileName {
        return std.meta.stringToEnum(ProfileName, text);
    }
};

pub const Config = struct {
    /// Set by the loader from the checkpoint's tensor names.
    layout: Layout = .transformers,
    encoder: Encoder = .nemotron3,
    sortformer: Sortformer = .{},
    // Encoder.
    hidden_size: u32 = 512,
    intermediate_size: u32 = 2048,
    num_hidden_layers: u32 = 31,
    num_attention_heads: u32 = 8,
    num_mel_bins: u32 = 128,
    subsampling_factor: u32 = 8,
    rope_theta: f32 = 10000,
    // Head.
    head_hidden_size: u32 = 192,
    num_speakers: u32 = max_speakers,
    // Speaker cache policy.
    speaker_cache_length: u32 = 264,
    silence_frames_per_speaker: u32 = 1,
    prediction_score_threshold: f32 = 0.25,
    latest_frames_score_boost: f32 = 0.05,
    min_positive_scores_rate: f32 = 0.5,
    strong_boost_rate: f32 = 0.75,
    weak_boost_rate: f32 = 1.5,
    // Offline chunking.
    offline: Profile = .{ .chunk_length = 340, .right_context = 40, .fifo_length = 40, .speaker_cache_update_period = 300 },
    // Streaming chunking; FIFO sizes are shared by every streaming mode.
    streaming_fifo_length: u32 = 264,
    streaming_update_period: u32 = 222,
    /// Look-back frames fed again in streaming modes.
    streaming_left_context: u32 = 0,
    low_latency: [2]u32 = .{ 9, 4 },
    very_low_latency: [2]u32 = .{ 6, 2 },
    ultra_low_latency: [2]u32 = .{ 3, 1 },
    /// Post-processing per profile, indexed by `ProfileName`. A checkpoint
    /// may carry its own under `antfly_post_processing`.
    post_processing: [4]PostProcessing = default_post_processing,
    // Feature extractor.
    sampling_rate: u32 = 16000,
    n_fft: u32 = 512,
    win_length: u32 = 400,
    hop_length: u32 = 160,
    preemphasis: f32 = 0.97,

    pub fn headDim(self: Config) u32 {
        return self.hidden_size / self.num_attention_heads;
    }

    /// Duration of one spectrogram frame (one output frame).
    pub fn frameMs(self: Config) u32 {
        return self.hop_length * 1000 / self.sampling_rate;
    }

    /// Duration of one encoder frame.
    pub fn encoderFrameMs(self: Config) u32 {
        return self.frameMs() * self.subsampling_factor;
    }

    /// The most embedded frames one encoder step reads under any profile:
    /// a full speaker cache and FIFO, look-back, chunk and look-ahead.
    pub fn maxStepRows(self: Config) usize {
        var most: usize = 0;
        for (std.enums.values(ProfileName)) |name| {
            const p = self.profile(name);
            most = @max(most, @as(usize, p.fifo_length) + p.left_context + p.chunk_length + p.right_context);
        }
        return most + self.speaker_cache_length;
    }

    pub fn profile(self: Config, name: ProfileName) Profile {
        const sizes = switch (name) {
            .offline => return self.offline,
            .low_latency => self.low_latency,
            .very_low_latency => self.very_low_latency,
            .ultra_low_latency => self.ultra_low_latency,
        };
        return .{
            .chunk_length = sizes[0],
            .right_context = sizes[1],
            .left_context = self.streaming_left_context,
            .fifo_length = self.streaming_fifo_length,
            .speaker_cache_update_period = self.streaming_update_period,
        };
    }

    pub fn postProcessing(self: Config, name: ProfileName) PostProcessing {
        return self.post_processing[@backingInt(name)];
    }

    pub fn validate(self: Config) !void {
        if (self.hidden_size == 0 or self.num_attention_heads == 0 or self.hidden_size % self.num_attention_heads != 0 or
            (self.encoder == .nemotron3 and self.headDim() % 2 != 0) or self.num_hidden_layers == 0 or self.intermediate_size == 0 or self.num_mel_bins == 0 or
            self.subsampling_factor == 0 or self.head_hidden_size == 0 or
            self.num_speakers == 0 or self.num_speakers > max_speakers or
            self.speaker_cache_length / self.num_speakers <= self.silence_frames_per_speaker or
            !std.math.isFinite(self.rope_theta) or self.rope_theta <= 0 or
            self.sampling_rate == 0 or self.n_fft == 0 or self.win_length < 2 or self.win_length > self.n_fft or
            self.hop_length == 0 or self.hop_length > std.math.maxInt(u32) / 1000 or self.frameMs() == 0 or !std.math.isFinite(self.preemphasis))
            return error.InvalidNemotron3DiarizationConfig;
        // CachePolicy converts these products to frame counts on both
        // native and wasm32. Reject invalid metadata before conversion.
        const budget: f32 = @floatFromInt(self.speaker_cache_length / self.num_speakers - self.silence_frames_per_speaker);
        for ([_]f32{ self.min_positive_scores_rate, self.strong_boost_rate, self.weak_boost_rate }) |rate| {
            if (!std.math.isFinite(rate) or rate < 0 or budget * rate >= 0x1p32) return error.InvalidNemotron3DiarizationConfig;
        }
        if (!std.math.isFinite(self.latest_frames_score_boost) or !std.math.isFinite(self.prediction_score_threshold)) return error.InvalidNemotron3DiarizationConfig;
        if (self.encoder == .sortformer) {
            const sf = self.sortformer;
            if (sf.conv_kernel_size % 2 == 0 or sf.subsampling_conv_channels == 0 or sf.transformer_layers == 0 or
                sf.transformer_inner_size == 0 or sf.transformer_heads == 0 or self.head_hidden_size % sf.transformer_heads != 0 or
                !std.math.isFinite(sf.silence_threshold) or !std.math.isPowerOfTwo(self.subsampling_factor))
                return error.InvalidNemotron3DiarizationConfig;
        }
        inline for (.{ "offline", "low_latency", "very_low_latency", "ultra_low_latency" }) |name| {
            const p = self.profile(@field(ProfileName, name));
            if (p.chunk_length == 0 or p.fifo_length == 0 or p.speaker_cache_update_period == 0) return error.InvalidNemotron3DiarizationConfig;
        }
        for (self.post_processing) |post| if (!post.valid()) return error.InvalidNemotron3DiarizationConfig;
    }
};

/// Tuned on the AMI SDM and VoxConverse development splits
/// (`scripts/diarization/tune.py`); streaming profiles keep plain
/// thresholds until they are tuned on their own probabilities.
pub const default_post_processing: [4]PostProcessing = .{
    // offline
    .{ .onset = 0.5, .offset = 0.5, .pad_onset_ms = 50, .pad_offset_ms = 100, .min_speech_ms = 400, .min_silence_ms = 750 },
    // low_latency
    .{},
    // very_low_latency
    .{},
    // ultra_low_latency
    .{},
};

pub fn isNemotron3DiarizationModel(model_type: []const u8) bool {
    return std.mem.eql(u8, model_type, "nemotron3_diarization");
}

/// Sortformer defaults: NVIDIA's published streaming configurations (very
/// high latency offline; low and ultra low latency streaming, FIFO 188,
/// update period 144, cache 188). NVIDIA publishes nothing between low
/// (6, 7) and ultra low (3, 1); very low latency (6, 2) is ours.
fn sortformerDefaults() Config {
    return .{
        .encoder = .sortformer,
        .num_hidden_layers = 17,
        .num_mel_bins = 128,
        .num_speakers = 4,
        .speaker_cache_length = 188,
        .silence_frames_per_speaker = 3,
        .offline = .{ .chunk_length = 340, .right_context = 40, .left_context = 1, .fifo_length = 40, .speaker_cache_update_period = 300 },
        .streaming_fifo_length = 188,
        .streaming_update_period = 144,
        .streaming_left_context = 1,
        .low_latency = .{ 6, 7 },
        .very_low_latency = .{ 6, 2 },
        .ultra_low_latency = .{ 3, 1 },
        .post_processing = @splat(.{}),
    };
}

/// Manifest resolution and session loading must agree even when a
/// checkpoint supplies the timeline without opening a model session.
pub fn speakerSlots(root: std.json.ObjectMap) !u8 {
    var count: u32 = max_speakers;
    if (root.get("head_config")) |head| if (head == .object) {
        setU32(head.object, "num_speakers", &count);
    };
    if (count == 0 or count > max_speakers) return error.InvalidNemotron3DiarizationConfig;
    return @intCast(count);
}

pub fn sortformerSlots(lookup: anytype) !u8 {
    const count = lookup.getU64("sortformer.num_speakers") orelse sortformerDefaults().num_speakers;
    if (count == 0 or count > max_speakers) return error.InvalidNemotron3DiarizationConfig;
    return @intCast(count);
}

fn samplesFromSeconds(seconds: f32, rate: u32) !u32 {
    const count = @round(seconds * @as(f32, @floatFromInt(rate)));
    if (!std.math.isFinite(count) or count < 1 or count >= 0x1p32) return error.InvalidNemotron3DiarizationConfig;
    return @intFromFloat(count);
}

/// A Sortformer configuration from `sortformer.*` key/value metadata, as
/// NVIDIA's GGUF export carries it. `lookup` answers `getU64(key)`,
/// `getF32(key)`, `getBool(key)` and `getString(key)` with optionals, as
/// the GGUF metadata view does.
pub fn sortformerFromMetadata(lookup: anytype) !Config {
    var config = sortformerDefaults();
    config.num_speakers = try sortformerSlots(lookup);
    if (lookup.getString("general.architecture")) |arch| if (!std.mem.eql(u8, arch, "sortformer")) return error.UnsupportedNemotron3DiarizationModel;
    const fields = .{
        .{ "sortformer.encoder.d_model", &config.hidden_size },
        .{ "sortformer.encoder.n_layers", &config.num_hidden_layers },
        .{ "sortformer.encoder.n_heads", &config.num_attention_heads },
        .{ "sortformer.encoder.d_ff", &config.intermediate_size },
        .{ "sortformer.encoder.conv_kernel_size", &config.sortformer.conv_kernel_size },
        .{ "sortformer.encoder.subsampling_factor", &config.subsampling_factor },
        .{ "sortformer.encoder.subsampling_conv_channels", &config.sortformer.subsampling_conv_channels },
        .{ "sortformer.encoder.feat_in", &config.num_mel_bins },
        .{ "sortformer.transformer.n_layers", &config.sortformer.transformer_layers },
        .{ "sortformer.transformer.hidden_size", &config.head_hidden_size },
        .{ "sortformer.transformer.inner_size", &config.sortformer.transformer_inner_size },
        .{ "sortformer.transformer.n_heads", &config.sortformer.transformer_heads },
        .{ "sortformer.preprocessor.sample_rate", &config.sampling_rate },
        .{ "sortformer.preprocessor.n_fft", &config.n_fft },
        .{ "sortformer.scoring.spkcache_sil_frames_per_spk", &config.silence_frames_per_speaker },
        .{ "sortformer.streaming.spkcache_len", &config.speaker_cache_length },
        .{ "sortformer.streaming.chunk_left_context", &config.streaming_left_context },
    };
    inline for (fields) |field| if (lookup.getU64(field[0])) |value| {
        field[1].* = std.math.cast(u32, value) orelse return error.InvalidNemotron3DiarizationConfig;
    };
    config.offline.left_context = config.streaming_left_context;
    if (lookup.getBool("sortformer.encoder.xscaling")) |v| config.sortformer.xscaling = v;
    if (lookup.getBool("sortformer.encoder.use_bias")) |v| config.sortformer.use_bias = v;
    if (lookup.getBool("sortformer.transformer.pre_ln")) |pre_ln| if (pre_ln) return error.UnsupportedNemotron3DiarizationModel;
    if (lookup.getString("sortformer.encoder.conv_norm")) |norm| if (!std.mem.eql(u8, norm, "batch_norm")) return error.UnsupportedNemotron3DiarizationModel;
    if (lookup.getString("sortformer.encoder.att_context_style")) |style| if (!std.mem.eql(u8, style, "regular")) return error.UnsupportedNemotron3DiarizationModel;
    // Per-recording feature normalization (v1) cannot stream.
    if (lookup.getString("sortformer.preprocessor.normalize")) |norm| if (!std.mem.eql(u8, norm, "NA")) return error.UnsupportedNemotron3DiarizationModel;
    if (lookup.getF32("sortformer.preprocessor.window_size")) |seconds| config.win_length = try samplesFromSeconds(seconds, config.sampling_rate);
    if (lookup.getF32("sortformer.preprocessor.window_stride")) |seconds| config.hop_length = try samplesFromSeconds(seconds, config.sampling_rate);
    if (lookup.getF32("sortformer.preprocessor.preemph")) |v| config.preemphasis = v;
    if (lookup.getF32("sortformer.scoring.pred_score_threshold")) |v| config.prediction_score_threshold = v;
    if (lookup.getF32("sortformer.scoring.scores_boost_latest")) |v| config.latest_frames_score_boost = v;
    if (lookup.getF32("sortformer.scoring.sil_threshold")) |v| config.sortformer.silence_threshold = v;
    if (lookup.getF32("sortformer.scoring.strong_boost_rate")) |v| config.strong_boost_rate = v;
    if (lookup.getF32("sortformer.scoring.weak_boost_rate")) |v| config.weak_boost_rate = v;
    if (lookup.getF32("sortformer.scoring.min_pos_scores_rate")) |v| config.min_positive_scores_rate = v;
    try config.validate();
    return config;
}

/// `sortformerFromMetadata` over a flat JSON object of GGUF metadata (the
/// browser reads the GGUF header itself).
pub fn sortformerFromMetadataJson(allocator: std.mem.Allocator, json_bytes: []const u8) !Config {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidNemotron3DiarizationConfig;
    return sortformerFromMetadata(JsonLookup{ .object = parsed.value.object });
}

pub const JsonLookup = struct {
    object: std.json.ObjectMap,

    pub fn getU64(self: JsonLookup, key: []const u8) ?u64 {
        return switch (self.object.get(key) orelse return null) {
            .integer => |v| std.math.cast(u64, v),
            else => null,
        };
    }
    pub fn getF32(self: JsonLookup, key: []const u8) ?f32 {
        return jsonF32(self.object.get(key) orelse return null);
    }
    pub fn getBool(self: JsonLookup, key: []const u8) ?bool {
        return switch (self.object.get(key) orelse return null) {
            .bool => |v| v,
            else => null,
        };
    }
    pub fn getString(self: JsonLookup, key: []const u8) ?[]const u8 {
        return switch (self.object.get(key) orelse return null) {
            .string => |v| v,
            else => null,
        };
    }
};

fn jsonU32(value: std.json.Value) ?u32 {
    return switch (value) {
        .integer => |v| std.math.cast(u32, v),
        else => null,
    };
}

fn jsonF32(value: std.json.Value) ?f32 {
    return switch (value) {
        .integer => |v| @floatFromInt(v),
        .float => |v| @floatCast(v),
        else => null,
    };
}

fn setU32(obj: std.json.ObjectMap, key: []const u8, out: *u32) void {
    if (obj.get(key)) |v| if (jsonU32(v)) |val| {
        out.* = val;
    };
}

fn setF32(obj: std.json.ObjectMap, key: []const u8, out: *f32) void {
    if (obj.get(key)) |v| if (jsonF32(v)) |val| {
        out.* = val;
    };
}

fn object(root: std.json.ObjectMap, key: []const u8) !std.json.ObjectMap {
    return switch (root.get(key) orelse return error.InvalidNemotron3DiarizationConfig) {
        .object => |o| o,
        else => error.InvalidNemotron3DiarizationConfig,
    };
}

/// Parse `config.json`. `processor_json` (`processor_config.json`) is
/// optional and overrides feature parameters and streaming modes.
pub fn parseConfig(allocator: std.mem.Allocator, json_bytes: []const u8, processor_json: ?[]const u8) !Config {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidNemotron3DiarizationConfig;
    const root = parsed.value.object;
    // GGUF metadata as a flat object (a Sortformer GGUF without config.json).
    if (root.get("general.architecture") != null) return sortformerFromMetadata(JsonLookup{ .object = root });
    const model_type = switch (root.get("model_type") orelse return error.InvalidNemotron3DiarizationConfig) {
        .string => |s| s,
        else => return error.InvalidNemotron3DiarizationConfig,
    };
    if (!isNemotron3DiarizationModel(model_type)) return error.UnsupportedNemotron3DiarizationModel;

    var config = Config{};
    const audio = try object(root, "audio_config");
    if (audio.get("hidden_act")) |v| switch (v) {
        .string => |s| if (!std.mem.eql(u8, s, "gelu")) return error.UnsupportedNemotron3DiarizationActivation,
        else => {},
    };
    setU32(audio, "hidden_size", &config.hidden_size);
    setU32(audio, "intermediate_size", &config.intermediate_size);
    setU32(audio, "num_hidden_layers", &config.num_hidden_layers);
    setU32(audio, "num_attention_heads", &config.num_attention_heads);
    if (audio.get("num_key_value_heads")) |v| if (jsonU32(v)) |kv| {
        if (kv != config.num_attention_heads) return error.UnsupportedNemotron3DiarizationAttention;
    };
    setU32(audio, "num_mel_bins", &config.num_mel_bins);
    setU32(audio, "subsampling_factor", &config.subsampling_factor);
    if (audio.get("rope_parameters")) |v| if (v == .object) {
        setF32(v.object, "rope_theta", &config.rope_theta);
        if (v.object.get("rope_type")) |t| if (t == .string and !std.mem.eql(u8, t.string, "default")) return error.UnsupportedNemotron3DiarizationRope;
        if (v.object.get("partial_rotary_factor")) |f| if (jsonF32(f)) |factor| {
            if (factor != 1.0) return error.UnsupportedNemotron3DiarizationRope;
        };
    };

    const head = try object(root, "head_config");
    setU32(head, "hidden_size", &config.head_hidden_size);
    config.num_speakers = try speakerSlots(root);
    var audio_hidden: u32 = config.hidden_size;
    setU32(head, "audio_hidden_size", &audio_hidden);
    var head_subsampling: u32 = config.subsampling_factor;
    setU32(head, "subsampling_factor", &head_subsampling);
    if (audio_hidden != config.hidden_size or head_subsampling != config.subsampling_factor) return error.InvalidNemotron3DiarizationConfig;

    const streaming = try object(root, "streaming_config");
    setU32(streaming, "speaker_cache_length", &config.speaker_cache_length);
    setU32(streaming, "speaker_cache_silence_frames_per_speaker", &config.silence_frames_per_speaker);
    setF32(streaming, "prediction_score_threshold", &config.prediction_score_threshold);
    setF32(streaming, "latest_frames_score_boost", &config.latest_frames_score_boost);
    setF32(streaming, "min_positive_scores_rate", &config.min_positive_scores_rate);
    setF32(streaming, "strong_boost_rate", &config.strong_boost_rate);
    setF32(streaming, "weak_boost_rate", &config.weak_boost_rate);
    setU32(streaming, "fifo_length", &config.streaming_fifo_length);
    setU32(streaming, "speaker_cache_update_period", &config.streaming_update_period);
    var streaming_speakers: u32 = config.num_speakers;
    setU32(streaming, "num_speakers", &streaming_speakers);
    if (streaming_speakers != config.num_speakers) return error.InvalidNemotron3DiarizationConfig;

    setU32(root, "chunk_length", &config.offline.chunk_length);
    setU32(root, "chunk_right_context", &config.offline.right_context);
    setU32(root, "chunk_left_context", &config.offline.left_context);
    setU32(root, "fifo_length", &config.offline.fifo_length);
    setU32(root, "speaker_cache_update_period", &config.offline.speaker_cache_update_period);

    if (root.get("antfly_post_processing")) |v| {
        if (v != .object) return error.InvalidNemotron3DiarizationConfig;
        inline for (@typeInfo(ProfileName).@"enum".field_names, 0..) |name, i| {
            if (v.object.get(name)) |entry| {
                if (entry != .object) return error.InvalidNemotron3DiarizationConfig;
                const post = &config.post_processing[i];
                setF32(entry.object, "onset", &post.onset);
                setF32(entry.object, "offset", &post.offset);
                setU32(entry.object, "pad_onset_ms", &post.pad_onset_ms);
                setU32(entry.object, "pad_offset_ms", &post.pad_offset_ms);
                setU32(entry.object, "min_speech_ms", &post.min_speech_ms);
                setU32(entry.object, "min_silence_ms", &post.min_silence_ms);
            }
        }
    }

    if (processor_json) |bytes| try applyProcessorConfig(allocator, &config, bytes);
    try config.validate();
    return config;
}

fn applyProcessorConfig(allocator: std.mem.Allocator, config: *Config, bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidNemotron3DiarizationConfig;
    const root = parsed.value.object;
    const features = if (root.get("feature_extractor")) |v| switch (v) {
        .object => |o| o,
        else => root,
    } else root;
    var feature_size: u32 = config.num_mel_bins;
    setU32(features, "feature_size", &feature_size);
    if (feature_size != config.num_mel_bins) return error.InvalidNemotron3DiarizationConfig;
    setU32(features, "sampling_rate", &config.sampling_rate);
    setU32(features, "n_fft", &config.n_fft);
    setU32(features, "win_length", &config.win_length);
    setU32(features, "hop_length", &config.hop_length);
    if (features.get("preemphasis")) |v| {
        if (v == .null) config.preemphasis = 0 else if (jsonF32(v)) |p| {
            config.preemphasis = p;
        }
    }
    if (root.get("streaming_modes")) |v| if (v == .object) {
        inline for (.{ "low_latency", "very_low_latency", "ultra_low_latency" }) |name| {
            if (v.object.get(name)) |mode| {
                if (mode != .array or mode.array.items.len != 2) return error.InvalidNemotron3DiarizationConfig;
                for (0..2) |i| @field(config, name)[i] = jsonU32(mode.array.items[i]) orelse return error.InvalidNemotron3DiarizationConfig;
            }
        }
    };
}

test "nemotron3 diarization config parses the transformers layout" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const config = try parseConfig(a,
        \\{"model_type":"nemotron3_diarization","chunk_length":340,"chunk_right_context":40,"fifo_length":40,
        \\ "speaker_cache_update_period":300,
        \\ "audio_config":{"hidden_act":"gelu","hidden_size":512,"intermediate_size":2048,"num_attention_heads":8,
        \\  "num_key_value_heads":8,"num_hidden_layers":31,"num_mel_bins":128,"subsampling_factor":8,
        \\  "rope_parameters":{"partial_rotary_factor":1.0,"rope_theta":10000.0,"rope_type":"default"}},
        \\ "head_config":{"audio_hidden_size":512,"hidden_size":192,"num_speakers":8,"subsampling_factor":8},
        \\ "streaming_config":{"fifo_length":264,"num_speakers":8,"speaker_cache_length":264,
        \\  "speaker_cache_silence_frames_per_speaker":1,"speaker_cache_update_period":222}}
    ,
        \\{"feature_extractor":{"feature_size":128,"hop_length":160,"n_fft":512,"preemphasis":0.97,"sampling_rate":16000,
        \\ "win_length":400},"streaming_modes":{"low_latency":[9,4],"ultra_low_latency":[3,1],"very_low_latency":[6,2]}}
    );
    try std.testing.expectEqual(@as(u32, 64), config.headDim());
    try std.testing.expectEqual(@as(u32, 10), config.frameMs());
    try std.testing.expectEqual(@as(u32, 80), config.encoderFrameMs());
    const low = config.profile(.low_latency);
    try std.testing.expectEqual(@as(u32, 9), low.chunk_length);
    try std.testing.expectEqual(@as(u32, 264), low.fifo_length);
    try std.testing.expectEqual(@as(u32, 1040), low.latencyMs(config.encoderFrameMs()));
    try std.testing.expectEqual(@as(u32, 30400), config.profile(.offline).latencyMs(config.encoderFrameMs()));
    try std.testing.expectError(error.UnsupportedNemotron3DiarizationModel, parseConfig(a, "{\"model_type\":\"parakeet_ctc\"}", null));
    try std.testing.expectEqual(default_post_processing[1], config.postProcessing(.low_latency));
}

test "nemotron3 diarization post-processing can ship with the checkpoint" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const config = try parseConfig(a,
        \\{"model_type":"nemotron3_diarization","audio_config":{},"head_config":{},"streaming_config":{},
        \\ "antfly_post_processing":{"very_low_latency":{"onset":0.6,"offset":0.4,"min_speech_ms":120}}}
    , null);
    const post = config.postProcessing(.very_low_latency);
    try std.testing.expectEqual(@as(f32, 0.6), post.onset);
    try std.testing.expectEqual(@as(u32, 120), post.min_speech_ms);
    try std.testing.expectEqual(default_post_processing[0], config.postProcessing(.offline));
    try std.testing.expectError(error.InvalidNemotron3DiarizationConfig, parseConfig(a,
        \\{"model_type":"nemotron3_diarization","audio_config":{},"head_config":{},"streaming_config":{},
        \\ "antfly_post_processing":{"offline":{"onset":0.3,"offset":0.6}}}
    , null));
}

test "nemotron3 diarization config rejects unsupported variants" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const base =
        \\{"model_type":"nemotron3_diarization","audio_config":{"num_key_value_heads":4},"head_config":{},"streaming_config":{}}
    ;
    try std.testing.expectError(error.UnsupportedNemotron3DiarizationAttention, parseConfig(a, base, null));
    const too_many =
        \\{"model_type":"nemotron3_diarization","audio_config":{},"head_config":{"num_speakers":9},"streaming_config":{"num_speakers":9}}
    ;
    try std.testing.expectError(error.InvalidNemotron3DiarizationConfig, parseConfig(a, too_many, null));
}

test "sortformer config reads GGUF metadata" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const v2 = try sortformerFromMetadataJson(a,
        \\{"general.architecture":"sortformer","sortformer.encoder.d_model":512,"sortformer.encoder.n_layers":17,
        \\ "sortformer.encoder.feat_in":128,"sortformer.encoder.xscaling":true,"sortformer.encoder.conv_norm":"batch_norm",
        \\ "sortformer.transformer.pre_ln":false,"sortformer.transformer.hidden_size":192,"sortformer.num_speakers":4,
        \\ "sortformer.preprocessor.window_size":0.025,"sortformer.preprocessor.window_stride":0.01,"sortformer.preprocessor.normalize":"NA",
        \\ "sortformer.scoring.spkcache_sil_frames_per_spk":3,"sortformer.streaming.spkcache_len":188,"sortformer.streaming.chunk_left_context":1}
    );
    try std.testing.expectEqual(@as(u32, 17), v2.num_hidden_layers);
    try std.testing.expectEqual(@as(u32, 400), v2.win_length);
    try std.testing.expectEqual(@as(u32, 160), v2.hop_length);
    const low = v2.profile(.low_latency);
    try std.testing.expectEqual(@as(u32, 6), low.chunk_length);
    try std.testing.expectEqual(@as(u32, 188), low.fifo_length);
    try std.testing.expectEqual(@as(u32, 340), v2.profile(.offline).chunk_length);
    try std.testing.expectError(error.UnsupportedNemotron3DiarizationModel, sortformerFromMetadataJson(a,
        \\{"general.architecture":"sortformer","sortformer.transformer.pre_ln":true}
    ));
    try std.testing.expectError(error.UnsupportedNemotron3DiarizationModel, sortformerFromMetadataJson(a,
        \\{"general.architecture":"sortformer","sortformer.preprocessor.normalize":"per_feature"}
    ));
}

test "diarization metadata rejects invalid sample and cache counts before conversion" {
    try built_architectures.skipUnless(.parakeet);
    const invalid = error.InvalidNemotron3DiarizationConfig;
    try std.testing.expectError(invalid, (Config{ .silence_frames_per_speaker = std.math.maxInt(u32) }).validate());
    try std.testing.expectError(invalid, (Config{ .hop_length = std.math.maxInt(u32) }).validate());
    try std.testing.expectError(invalid, (Config{ .strong_boost_rate = -1 }).validate());
    try std.testing.expectError(invalid, (Config{ .weak_boost_rate = 1e30 }).validate());
    try std.testing.expectError(invalid, sortformerFromMetadataJson(std.testing.allocator,
        \\{"general.architecture":"sortformer","sortformer.preprocessor.window_stride":-0.01}
    ));
}

const built_architectures = @import("../architectures/built.zig");
