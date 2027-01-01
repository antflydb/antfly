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

//! Parakeet (NVIDIA FastConformer) checkpoint configuration and vocabulary.
//!
//! Reads the Hugging Face `transformers` layout (`ParakeetForCTC`,
//! `ParakeetForTDT`): a nested `encoder_config` plus head-specific fields at
//! the top level. The tokenizer is a SentencePiece BPE vocabulary exported
//! as `tokenizer.json` with a Metaspace decoder and byte fallback.

const std = @import("std");

pub const Head = enum { ctc, tdt };

pub const max_durations = 8;

pub const Config = struct {
    head: Head = .ctc,
    // Encoder (FastConformer).
    hidden_size: u32 = 1024,
    intermediate_size: u32 = 4096,
    num_hidden_layers: u32 = 24,
    num_attention_heads: u32 = 8,
    num_mel_bins: u32 = 80,
    conv_kernel_size: u32 = 9,
    subsampling_conv_channels: u32 = 256,
    subsampling_conv_kernel_size: u32 = 3,
    subsampling_conv_stride: u32 = 2,
    subsampling_factor: u32 = 8,
    scale_input: bool = false,
    attention_bias: bool = true,
    convolution_bias: bool = true,
    // Vocabulary. For CTC, `vocab_size` includes the blank (the pad id).
    // For TDT, `vocab_size` includes the blank and the joint output appends
    // one logit per duration.
    vocab_size: u32 = 1025,
    blank_token_id: u32 = 1024,
    // TDT prediction and joint networks.
    decoder_hidden_size: u32 = 640,
    num_decoder_layers: u32 = 2,
    max_symbols_per_step: u32 = 10,
    durations: [max_durations]u32 = @splat(0),
    duration_count: u32 = 0,
    // Feature extractor.
    sampling_rate: u32 = 16000,
    n_fft: u32 = 512,
    win_length: u32 = 400,
    hop_length: u32 = 160,
    preemphasis: f32 = 0.97,

    pub fn headDim(self: Config) u32 {
        return self.hidden_size / self.num_attention_heads;
    }

    /// Number of mel bins left after the stride-2 subsampling stack.
    pub fn subsampledMelBins(self: Config) u32 {
        var bins = self.num_mel_bins;
        for (0..self.subsamplingLayers()) |_| bins = convOut(bins, self.subsampling_conv_kernel_size, self.subsampling_conv_stride);
        return bins;
    }

    pub fn subsamplingLayers(self: Config) u32 {
        return std.math.log2_int(u32, self.subsampling_factor);
    }

    /// Encoder rows produced from `frames` feature frames.
    pub fn encoderFrames(self: Config, frames: usize) usize {
        var length = frames;
        for (0..self.subsamplingLayers()) |_| length = convOut(length, self.subsampling_conv_kernel_size, self.subsampling_conv_stride);
        return length;
    }

    pub fn jointOutputs(self: Config) u32 {
        return self.vocab_size + self.duration_count;
    }

    pub fn validate(self: Config) !void {
        if (self.hidden_size == 0 or self.num_attention_heads == 0 or self.hidden_size % self.num_attention_heads != 0 or
            self.num_hidden_layers == 0 or self.intermediate_size == 0 or self.num_mel_bins == 0 or
            self.conv_kernel_size == 0 or self.conv_kernel_size % 2 == 0 or self.subsampling_conv_channels == 0 or
            self.subsampling_conv_kernel_size == 0 or self.subsampling_conv_stride == 0 or
            self.subsampling_factor < 2 or !std.math.isPowerOfTwo(self.subsampling_factor) or
            self.vocab_size == 0 or self.blank_token_id >= self.vocab_size or
            self.sampling_rate == 0 or self.n_fft == 0 or self.win_length < 2 or self.win_length > self.n_fft or self.hop_length == 0 or
            !std.math.isFinite(self.preemphasis) or self.subsampledMelBins() == 0)
            return error.InvalidParakeetConfig;
        if (self.head == .tdt and (self.decoder_hidden_size == 0 or self.num_decoder_layers == 0 or
            self.duration_count == 0 or self.duration_count > self.durations.len or
            self.vocab_size > std.math.maxInt(u32) - self.duration_count or self.max_symbols_per_step == 0))
            return error.InvalidParakeetConfig;
    }
};

fn convOut(length: anytype, kernel: u32, stride: u32) @TypeOf(length) {
    const padding = (kernel - 1) / 2;
    const padded = length + 2 * padding;
    if (padded < kernel) return 0;
    return (padded - kernel) / stride + 1;
}

pub fn isParakeetModel(model_type: []const u8) bool {
    return std.mem.eql(u8, model_type, "parakeet_ctc") or std.mem.eql(u8, model_type, "parakeet_tdt");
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

/// Parse `config.json`. `processor_json` (`preprocessor_config.json` or
/// `processor_config.json`) is optional and overrides feature parameters.
pub fn parseConfig(allocator: std.mem.Allocator, json_bytes: []const u8, processor_json: ?[]const u8) !Config {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidParakeetConfig;
    const root = parsed.value.object;

    var config = Config{};
    const model_type = if (root.get("model_type")) |v| switch (v) {
        .string => |s| s,
        else => return error.InvalidParakeetConfig,
    } else return error.InvalidParakeetConfig;
    if (std.mem.eql(u8, model_type, "parakeet_ctc")) {
        config.head = .ctc;
    } else if (std.mem.eql(u8, model_type, "parakeet_tdt")) {
        config.head = .tdt;
    } else return error.UnsupportedParakeetModel;

    const encoder = if (root.get("encoder_config")) |v| switch (v) {
        .object => |o| o,
        else => return error.InvalidParakeetConfig,
    } else return error.InvalidParakeetConfig;
    if (encoder.get("hidden_act")) |v| switch (v) {
        .string => |s| if (!std.mem.eql(u8, s, "silu") and !std.mem.eql(u8, s, "swish")) return error.UnsupportedParakeetActivation,
        else => {},
    };
    setU32(encoder, "hidden_size", &config.hidden_size);
    setU32(encoder, "intermediate_size", &config.intermediate_size);
    setU32(encoder, "num_hidden_layers", &config.num_hidden_layers);
    setU32(encoder, "num_attention_heads", &config.num_attention_heads);
    if (encoder.get("num_key_value_heads")) |v| if (jsonU32(v)) |kv| {
        if (kv != config.num_attention_heads) return error.UnsupportedParakeetAttention;
    };
    setU32(encoder, "num_mel_bins", &config.num_mel_bins);
    setU32(encoder, "conv_kernel_size", &config.conv_kernel_size);
    setU32(encoder, "subsampling_conv_channels", &config.subsampling_conv_channels);
    setU32(encoder, "subsampling_conv_kernel_size", &config.subsampling_conv_kernel_size);
    setU32(encoder, "subsampling_conv_stride", &config.subsampling_conv_stride);
    setU32(encoder, "subsampling_factor", &config.subsampling_factor);
    inline for (.{ .{ "scale_input", &config.scale_input }, .{ "attention_bias", &config.attention_bias }, .{ "convolution_bias", &config.convolution_bias } }) |entry| {
        if (encoder.get(entry[0])) |v| switch (v) {
            .bool => |b| entry[1].* = b,
            else => {},
        };
    }

    setU32(root, "vocab_size", &config.vocab_size);
    if (config.vocab_size == 0) return error.InvalidParakeetConfig;
    switch (config.head) {
        .ctc => {
            // The CTC blank is the pad token, the last vocabulary entry.
            config.blank_token_id = config.vocab_size - 1;
            setU32(root, "pad_token_id", &config.blank_token_id);
        },
        .tdt => {
            config.blank_token_id = config.vocab_size - 1;
            setU32(root, "blank_token_id", &config.blank_token_id);
            setU32(root, "decoder_hidden_size", &config.decoder_hidden_size);
            setU32(root, "num_decoder_layers", &config.num_decoder_layers);
            setU32(root, "max_symbols_per_step", &config.max_symbols_per_step);
            if (root.get("hidden_act")) |v| switch (v) {
                .string => |s| if (!std.mem.eql(u8, s, "relu")) return error.UnsupportedParakeetActivation,
                else => {},
            };
            const durations = if (root.get("durations")) |v| switch (v) {
                .array => |a| a,
                else => return error.InvalidParakeetConfig,
            } else return error.InvalidParakeetConfig;
            if (durations.items.len == 0 or durations.items.len > max_durations) return error.InvalidParakeetConfig;
            for (durations.items, 0..) |item, i| config.durations[i] = jsonU32(item) orelse return error.InvalidParakeetConfig;
            config.duration_count = @intCast(durations.items.len);
        },
    }

    if (processor_json) |bytes| try applyProcessorConfig(allocator, &config, bytes);
    try config.validate();
    return config;
}

fn applyProcessorConfig(allocator: std.mem.Allocator, config: *Config, bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidParakeetConfig;
    // processor_config.json nests the feature extractor.
    const obj = if (parsed.value.object.get("feature_extractor")) |v| switch (v) {
        .object => |o| o,
        else => parsed.value.object,
    } else parsed.value.object;
    var feature_size: u32 = config.num_mel_bins;
    setU32(obj, "feature_size", &feature_size);
    if (feature_size != config.num_mel_bins) return error.InvalidParakeetConfig;
    setU32(obj, "sampling_rate", &config.sampling_rate);
    setU32(obj, "n_fft", &config.n_fft);
    setU32(obj, "win_length", &config.win_length);
    setU32(obj, "hop_length", &config.hop_length);
    if (obj.get("preemphasis")) |v| {
        if (v == .null) config.preemphasis = 0 else if (jsonF32(v)) |p| {
            config.preemphasis = p;
        }
    }
}

/// Id-to-piece table decoded from `tokenizer.json`.
pub const Vocab = struct {
    arena: std.heap.ArenaAllocator,
    pieces: [][]const u8,
    special: []bool,

    pub fn deinit(self: *Vocab) void {
        self.arena.deinit();
    }

    pub fn parse(allocator: std.mem.Allocator, json_bytes: []const u8) !Vocab {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const a = arena.allocator();
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, json_bytes, .{});
        if (parsed != .object) return error.InvalidTokenizer;
        const model = switch (parsed.object.get("model") orelse return error.InvalidTokenizer) {
            .object => |o| o,
            else => return error.InvalidTokenizer,
        };
        const vocab = switch (model.get("vocab") orelse return error.InvalidTokenizer) {
            .object => |o| o,
            else => return error.InvalidTokenizer,
        };
        var max_id: usize = 0;
        var it = vocab.iterator();
        while (it.next()) |entry| {
            const id = jsonU32(entry.value_ptr.*) orelse return error.InvalidTokenizer;
            max_id = @max(max_id, id);
        }
        var added_max: usize = 0;
        const added: []const std.json.Value = if (parsed.object.get("added_tokens")) |v| switch (v) {
            .array => |arr| arr.items,
            else => &.{},
        } else &.{};
        for (added) |token| if (token == .object) {
            if (token.object.get("id")) |id| if (jsonU32(id)) |value| {
                added_max = @max(added_max, value);
            };
        };
        const count = @max(max_id, added_max) + 1;
        const pieces = try a.alloc([]const u8, count);
        @memset(pieces, "");
        const special = try a.alloc(bool, count);
        @memset(special, false);
        it = vocab.iterator();
        while (it.next()) |entry| pieces[jsonU32(entry.value_ptr.*).?] = entry.key_ptr.*;
        for (added) |token| if (token == .object) {
            const id = jsonU32(token.object.get("id") orelse continue) orelse continue;
            if (token.object.get("content")) |content| if (content == .string) {
                pieces[id] = content.string;
            };
            if (token.object.get("special")) |flag| if (flag == .bool) {
                special[id] = flag.bool;
            };
        };
        return .{ .arena = arena, .pieces = pieces, .special = special };
    }

    /// Metaspace decode with SentencePiece byte fallback. Special and
    /// out-of-range ids are skipped.
    pub fn decode(self: *const Vocab, allocator: std.mem.Allocator, ids: []const u32) ![]u8 {
        var out: std.ArrayListUnmanaged(u8) = .empty;
        errdefer out.deinit(allocator);
        for (ids) |id| {
            if (id >= self.pieces.len or self.special[id]) continue;
            const piece = self.pieces[id];
            if (piece.len == 6 and std.mem.startsWith(u8, piece, "<0x") and piece[5] == '>') {
                if (std.fmt.parseInt(u8, piece[3..5], 16)) |byte| {
                    try out.append(allocator, byte);
                    continue;
                } else |_| {}
            }
            var rest = piece;
            while (std.mem.indexOf(u8, rest, "\u{2581}")) |index| {
                try out.appendSlice(allocator, rest[0..index]);
                try out.append(allocator, ' ');
                rest = rest[index + "\u{2581}".len ..];
            }
            try out.appendSlice(allocator, rest);
        }
        const trimmed = std.mem.trim(u8, out.items, " ");
        const result = if (std.unicode.utf8ValidateSlice(trimmed))
            try allocator.dupe(u8, trimmed)
        else
            try std.fmt.allocPrint(allocator, "{f}", .{std.unicode.fmtUtf8(trimmed)});
        out.deinit(allocator);
        return result;
    }

    /// A decoded token and the span of audio it was emitted over.
    pub const TimedId = struct { id: u32, start_ms: u64, end_ms: u64 };

    /// A word of a decoded text as bytes `[start, end)` of it, with the
    /// time of its first token and the latest end of its tokens.
    pub const WordSpan = struct { start: usize, end: usize, start_ms: u64, end_ms: u64 };

    pub const Timed = struct {
        text: []u8,
        words: []WordSpan,

        pub fn deinit(self: *Timed, allocator: std.mem.Allocator) void {
            allocator.free(self.text);
            allocator.free(self.words);
        }
    };

    /// `decode` with the time of every word. A punctuation mark takes no
    /// time of its own and ends where the token before it ends, as in the
    /// reference's TDT timestamps. `words` is empty when the text had to
    /// be repaired to valid UTF-8, which moves its bytes.
    pub fn decodeTimed(self: *const Vocab, allocator: std.mem.Allocator, tokens: []const TimedId) !Timed {
        var out: std.ArrayListUnmanaged(u8) = .empty;
        defer out.deinit(allocator);
        // The token each byte of `out` came from.
        var source: std.ArrayListUnmanaged(u32) = .empty;
        defer source.deinit(allocator);
        const times = try allocator.alloc([2]u64, tokens.len);
        defer allocator.free(times);
        var previous_end: ?u64 = null;
        for (tokens, 0..) |token, index| {
            times[index] = .{ token.start_ms, @max(token.start_ms, token.end_ms) };
            const id = token.id;
            if (id >= self.pieces.len or self.special[id]) continue;
            const piece = self.pieces[id];
            const before = out.items.len;
            append: {
                if (piece.len == 6 and std.mem.startsWith(u8, piece, "<0x") and piece[5] == '>') {
                    if (std.fmt.parseInt(u8, piece[3..5], 16)) |byte| {
                        try out.append(allocator, byte);
                        break :append;
                    } else |_| {}
                }
                var rest = piece;
                while (std.mem.indexOf(u8, rest, "\u{2581}")) |at| {
                    try out.appendSlice(allocator, rest[0..at]);
                    try out.append(allocator, ' ');
                    rest = rest[at + "\u{2581}".len ..];
                }
                try out.appendSlice(allocator, rest);
            }
            try source.appendNTimes(allocator, @intCast(index), out.items.len - before);
            const mark = std.mem.trim(u8, out.items[before..], " ");
            if (mark.len == 1 and std.mem.indexOfScalar(u8, "?'-:,%/.!", mark[0]) != null) {
                if (previous_end) |end| times[index] = .{ end, end };
            }
            previous_end = times[index][1];
        }
        const trimmed = std.mem.trim(u8, out.items, " ");
        if (!std.unicode.utf8ValidateSlice(trimmed)) {
            return .{ .text = try std.fmt.allocPrint(allocator, "{f}", .{std.unicode.fmtUtf8(trimmed)}), .words = try allocator.alloc(WordSpan, 0) };
        }
        const offset = @intFromPtr(trimmed.ptr) - @intFromPtr(out.items.ptr);
        var words: std.ArrayListUnmanaged(WordSpan) = .empty;
        errdefer words.deinit(allocator);
        var at: usize = 0;
        while (at < trimmed.len) {
            while (at < trimmed.len and trimmed[at] == ' ') at += 1;
            if (at == trimmed.len) break;
            const start = at;
            const first = times[source.items[offset + at]];
            var end_ms = first[1];
            while (at < trimmed.len and trimmed[at] != ' ') : (at += 1) end_ms = @max(end_ms, times[source.items[offset + at]][1]);
            try words.append(allocator, .{ .start = start, .end = at, .start_ms = first[0], .end_ms = end_ms });
        }
        const text = try allocator.dupe(u8, trimmed);
        errdefer allocator.free(text);
        return .{ .text = text, .words = try words.toOwnedSlice(allocator) };
    }
};

test "parakeet config parses TDT and CTC layouts" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const tdt = try parseConfig(a,
        \\{"model_type":"parakeet_tdt","blank_token_id":8192,"decoder_hidden_size":640,"durations":[0,1,2,3,4],
        \\ "encoder_config":{"hidden_size":1024,"num_attention_heads":8,"num_key_value_heads":8,"num_hidden_layers":24,
        \\ "num_mel_bins":128,"scale_input":false},"hidden_act":"relu","num_decoder_layers":2,"vocab_size":8193}
    , "{\"feature_extractor\":{\"feature_size\":128,\"preemphasis\":0.97}}");
    try std.testing.expectEqual(Head.tdt, tdt.head);
    try std.testing.expectEqual(@as(u32, 8192), tdt.blank_token_id);
    try std.testing.expectEqual(@as(u32, 8198), tdt.jointOutputs());
    try std.testing.expectEqual(@as(u32, 16), tdt.subsampledMelBins());
    try std.testing.expectEqual(@as(usize, 74), tdt.encoderFrames(585));
    const ctc = try parseConfig(a,
        \\{"model_type":"parakeet_ctc","pad_token_id":1024,"vocab_size":1025,
        \\ "encoder_config":{"hidden_size":1024,"num_attention_heads":8,"num_mel_bins":80,"scale_input":true}}
    , null);
    try std.testing.expectEqual(Head.ctc, ctc.head);
    try std.testing.expectEqual(@as(u32, 1024), ctc.blank_token_id);
    try std.testing.expectEqual(@as(u32, 10), ctc.subsampledMelBins());
    try std.testing.expect(ctc.scale_input);
    try std.testing.expectError(error.UnsupportedParakeetModel, parseConfig(a, "{\"model_type\":\"whisper\"}", null));
}

test "parakeet vocab decodes metaspace pieces, byte fallback and skips specials" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    var vocab = try Vocab.parse(a,
        \\{"model":{"type":"BPE","vocab":{"<unk>":0,"\u2581hel":1,"lo":2,"\u2581world":3,"<0x21>":4}},
        \\ "added_tokens":[{"id":0,"content":"<unk>","special":true},{"id":5,"content":"<pad>","special":true}]}
    );
    defer vocab.deinit();
    const text = try vocab.decode(a, &.{ 1, 2, 0, 3, 4, 5, 99 });
    defer a.free(text);
    try std.testing.expectEqualStrings("hello world!", text);
    var byte_vocab = try Vocab.parse(a, "{\"model\":{\"vocab\":{\"<0xC3>\":0,\"<0xA9>\":1}}}");
    defer byte_vocab.deinit();
    const repaired = try byte_vocab.decode(a, &.{ 0, 1, 0 });
    defer a.free(repaired);
    try std.testing.expectEqualStrings("é�", repaired);
}

test "parakeet vocab times each word by its tokens and gives punctuation no time" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    var vocab = try Vocab.parse(a,
        \\{"model":{"type":"BPE","vocab":{"<unk>":0,"\u2581hel":1,"lo":2,"\u2581world":3,",":4,".":5,"\u2581":6,"<0xC3>":7}},
        \\ "added_tokens":[{"id":0,"content":"<unk>","special":true}]}
    );
    defer vocab.deinit();
    // "hello, world." with a special token and a bare word mark between.
    var timed = try vocab.decodeTimed(a, &.{
        .{ .id = 1, .start_ms = 160, .end_ms = 320 },
        .{ .id = 2, .start_ms = 320, .end_ms = 480 },
        .{ .id = 4, .start_ms = 480, .end_ms = 800 },
        .{ .id = 0, .start_ms = 800, .end_ms = 880 },
        .{ .id = 6, .start_ms = 1200, .end_ms = 1200 },
        .{ .id = 3, .start_ms = 1280, .end_ms = 1600 },
        .{ .id = 5, .start_ms = 1600, .end_ms = 2400 },
    });
    defer timed.deinit(a);
    try std.testing.expectEqualStrings("hello,  world.", timed.text);
    try std.testing.expectEqual(@as(usize, 2), timed.words.len);
    try std.testing.expectEqualStrings("hello,", timed.text[timed.words[0].start..timed.words[0].end]);
    try std.testing.expectEqual(@as(u64, 160), timed.words[0].start_ms);
    try std.testing.expectEqual(@as(u64, 480), timed.words[0].end_ms);
    try std.testing.expectEqualStrings("world.", timed.text[timed.words[1].start..timed.words[1].end]);
    try std.testing.expectEqual(@as(u64, 1280), timed.words[1].start_ms);
    try std.testing.expectEqual(@as(u64, 1600), timed.words[1].end_ms);
    // The same ids decode to the same text without times.
    const plain = try vocab.decode(a, &.{ 1, 2, 4, 0, 6, 3, 5 });
    defer a.free(plain);
    try std.testing.expectEqualStrings(plain, timed.text);
    // Repaired text keeps no word spans.
    var repaired = try vocab.decodeTimed(a, &.{.{ .id = 7, .start_ms = 0, .end_ms = 80 }});
    defer repaired.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), repaired.words.len);
    try std.testing.expectEqualStrings("\u{FFFD}", repaired.text);
}

test "parakeet rejects invalid vocabulary and feature dimensions" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const empty_vocab =
        \\{"model_type":"parakeet_ctc","vocab_size":0,"encoder_config":{}}
    ;
    const config =
        \\{"model_type":"parakeet_ctc","encoder_config":{}}
    ;
    try std.testing.expectError(error.InvalidParakeetConfig, parseConfig(a, empty_vocab, null));
    try std.testing.expectError(error.InvalidParakeetConfig, parseConfig(a, config, "{\"sampling_rate\":0}"));
    try std.testing.expectError(error.InvalidParakeetConfig, parseConfig(a, config, "{\"win_length\":1}"));
}

const built_architectures = @import("../architectures/built.zig");
