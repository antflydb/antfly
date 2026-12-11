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

//! Nemotron 3 Diarization (NVIDIA streaming Sortformer) checkpoint
//! configuration.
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
            .fifo_length = self.streaming_fifo_length,
            .speaker_cache_update_period = self.streaming_update_period,
        };
    }

    pub fn postProcessing(self: Config, name: ProfileName) PostProcessing {
        return self.post_processing[@backingInt(name)];
    }

    pub fn validate(self: Config) !void {
        if (self.hidden_size == 0 or self.num_attention_heads == 0 or self.hidden_size % self.num_attention_heads != 0 or
            self.headDim() % 2 != 0 or self.num_hidden_layers == 0 or self.intermediate_size == 0 or self.num_mel_bins == 0 or
            self.subsampling_factor == 0 or self.head_hidden_size == 0 or
            self.num_speakers == 0 or self.num_speakers > max_speakers or
            self.speaker_cache_length < self.num_speakers * (self.silence_frames_per_speaker + 1) or
            !std.math.isFinite(self.rope_theta) or self.rope_theta <= 0 or
            self.sampling_rate == 0 or self.n_fft == 0 or self.win_length < 2 or self.win_length > self.n_fft or
            self.hop_length == 0 or self.frameMs() == 0 or !std.math.isFinite(self.preemphasis))
            return error.InvalidNemotron3DiarizationConfig;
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
    setU32(head, "num_speakers", &config.num_speakers);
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
