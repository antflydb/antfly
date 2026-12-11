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

// Whisper speech-to-text model configuration.
//
// Encoder-decoder architecture with convolutional audio frontend.
// Encoder processes mel spectrograms, decoder generates text tokens.

const std = @import("std");
const gguf_metadata = @import("../gguf/metadata.zig");
const gguf_format = @import("../gguf/format.zig");

pub const Config = struct {
    d_model: u32 = 384,
    encoder_layers: u32 = 4,
    decoder_layers: u32 = 4,
    encoder_attention_heads: u32 = 6,
    decoder_attention_heads: u32 = 6,
    encoder_ffn_dim: u32 = 1536,
    decoder_ffn_dim: u32 = 1536,
    num_mel_bins: u32 = 80,
    vocab_size: u32 = 51865,
    max_source_positions: u32 = 1500,
    max_target_positions: u32 = 448,
    scale_embedding: bool = false,

    // Token IDs
    bos_token_id: i32 = 50257,
    eos_token_id: i32 = 50257,
    pad_token_id: i32 = 50257,
    decoder_start_token_id: i32 = 50258,

    pub fn encoderHeadDim(self: Config) u32 {
        return self.d_model / self.encoder_attention_heads;
    }

    pub fn decoderHeadDim(self: Config) u32 {
        return self.d_model / self.decoder_attention_heads;
    }
};

pub fn parseConfig(allocator: std.mem.Allocator, json_bytes: []const u8) !Config {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return error.InvalidWhisperConfig;
    const obj = parsed.value.object;
    var config = Config{};

    if (obj.get("d_model")) |v| if (jsonU32(v)) |val| {
        config.d_model = val;
    };
    if (obj.get("encoder_layers")) |v| if (jsonU32(v)) |val| {
        config.encoder_layers = val;
    };
    if (obj.get("decoder_layers")) |v| if (jsonU32(v)) |val| {
        config.decoder_layers = val;
    };
    if (obj.get("encoder_attention_heads")) |v| if (jsonU32(v)) |val| {
        config.encoder_attention_heads = val;
    };
    if (obj.get("decoder_attention_heads")) |v| if (jsonU32(v)) |val| {
        config.decoder_attention_heads = val;
    };
    if (obj.get("encoder_ffn_dim")) |v| if (jsonU32(v)) |val| {
        config.encoder_ffn_dim = val;
    };
    if (obj.get("decoder_ffn_dim")) |v| if (jsonU32(v)) |val| {
        config.decoder_ffn_dim = val;
    };
    if (obj.get("num_mel_bins")) |v| if (jsonU32(v)) |val| {
        config.num_mel_bins = val;
    };
    if (obj.get("vocab_size")) |v| if (jsonU32(v)) |val| {
        config.vocab_size = val;
    };
    if (obj.get("max_source_positions")) |v| if (jsonU32(v)) |val| {
        config.max_source_positions = val;
    };
    if (obj.get("max_target_positions")) |v| if (jsonU32(v)) |val| {
        config.max_target_positions = val;
    };
    if (obj.get("scale_embedding")) |v| {
        if (v == .bool) config.scale_embedding = v.bool;
    }
    if (obj.get("bos_token_id")) |v| if (jsonI32(v)) |val| {
        config.bos_token_id = val;
    };
    if (obj.get("eos_token_id")) |v| if (jsonI32(v)) |val| {
        config.eos_token_id = val;
    };
    if (obj.get("pad_token_id")) |v| if (jsonI32(v)) |val| {
        config.pad_token_id = val;
    };
    if (obj.get("decoder_start_token_id")) |v| if (jsonI32(v)) |val| {
        config.decoder_start_token_id = val;
    };

    return config;
}

/// Input-byte ceiling for free text and the selected dictionary text. This is
/// independent of the decoder's token allowance.
pub const max_prompt_text_bytes: usize = 1024;

/// Longest conditioning prefix Whisper accepts: half the decoder context
/// minus the `<|startofprev|>` token.
pub fn maxPromptPrefixTokens(max_length: usize) usize {
    return (max_length / 2) -| 1;
}

/// Tokenize free text into the tokens of a conditioning prefix. The result
/// carries plain text tokens only; the caller adds `<|startofprev|>` and keeps
/// the last `maxPromptPrefixTokens`. `tokenizer` provides
/// `encode(allocator, text) ![]i32`. Caller owns the slice.
pub fn encodePromptText(allocator: std.mem.Allocator, tokenizer: anytype, eos_token_id: i32, text: []const u8) ![]i32 {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    if (trimmed.len == 0) return allocator.alloc(i32, 0);
    // Whisper prompts are tokenized with a leading space, like transcript text.
    const spaced = try std.fmt.allocPrint(allocator, " {s}", .{trimmed});
    defer allocator.free(spaced);
    const ids = try tokenizer.encode(allocator, spaced);
    errdefer allocator.free(ids);
    // Drop anything the tokenizer treated as a special token; the prompt
    // must not be able to inject control tokens.
    var kept: usize = 0;
    for (ids) |id| {
        if (id < 0 or id >= eos_token_id) continue;
        ids[kept] = id;
        kept += 1;
    }
    return allocator.realloc(ids, kept);
}

/// Names the decoder is nudged toward while it writes a transcript.
///
/// Whisper scores every token at each step and takes the best. For a name it
/// has not seen, the right fragment is often a close second ("ve" after
/// " Sol", where the model prefers "v"). A token that starts or continues a
/// dictionary entry may win if it trails the model's own choice by no more
/// than an allowance. The allowance for a whole entry is shared by its
/// tokens, so an entry the audio does not support runs out of it.
///
/// The cost does not grow with the number of entries the way a prompt does:
/// a prompt holds about forty names and stops helping well before that.
pub const DictionaryBias = struct {
    /// Each entry as `[length, token ids...]`, back to back.
    sequences: []const i32 = &.{},
    entries_used: usize = 0,

    /// How far, in logits, an entry's first token may trail the best token.
    pub const start_allowance: f32 = 4;
    /// How far all of an entry's tokens together may trail.
    pub const entry_allowance: f32 = 12;
    pub const max_entries: usize = 1024;
    pub const max_entry_bytes: usize = 128;
    pub const max_entry_tokens: usize = 32;
    const max_partials = 32;

    /// Entries partly written by the current decode. One per decode attempt.
    pub const State = struct {
        partials: [max_partials]Partial = undefined,
        count: usize = 0,

        const Partial = struct { next: u32, end: u32, debt: f32 };

        /// The token to emit for this step. `logits` already has every
        /// ineligible token at negative infinity. Ids from `text_limit` up are
        /// control tokens: when the model wants one, it gets it.
        pub fn choose(self: *State, sequences: []const i32, logits: []const f32, text_limit: usize) usize {
            var plain: usize = 0;
            for (logits, 0..) |value, id| {
                if (value > logits[plain]) plain = id;
            }
            if (sequences.len == 0) return plain;
            if (plain >= text_limit) {
                self.count = 0;
                return plain;
            }
            const best = logits[plain];
            var pick = plain;
            var spare: f32 = -1;
            for (self.partials[0..self.count]) |partial| {
                offer(logits, best, @intCast(sequences[partial.next]), entry_allowance - partial.debt, &pick, &spare);
            }
            var at: usize = 0;
            while (at < sequences.len) : (at += 1 + @as(usize, @intCast(sequences[at]))) {
                offer(logits, best, @intCast(sequences[at + 1]), @min(start_allowance, entry_allowance), &pick, &spare);
            }

            const debt = best - logits[pick];
            var kept: [max_partials]Partial = undefined;
            var count: usize = 0;
            var completed = false;
            for (self.partials[0..self.count]) |partial| {
                if (sequences[partial.next] != pick) continue;
                if (partial.next + 1 == partial.end) {
                    completed = true;
                } else if (count < max_partials) {
                    kept[count] = .{ .next = partial.next + 1, .end = partial.end, .debt = partial.debt + debt };
                    count += 1;
                }
            }
            at = 0;
            while (at < sequences.len) : (at += 1 + @as(usize, @intCast(sequences[at]))) {
                if (sequences[at + 1] != pick) continue;
                const length: usize = @intCast(sequences[at]);
                if (length == 1) {
                    completed = true;
                } else if (count < max_partials) {
                    kept[count] = .{ .next = @intCast(at + 2), .end = @intCast(at + 1 + length), .debt = debt };
                    count += 1;
                }
            }
            // A finished entry ends every other partial: they overlapped it.
            self.count = if (completed) 0 else count;
            @memcpy(self.partials[0..self.count], kept[0..self.count]);
            return pick;
        }

        fn offer(logits: []const f32, best: f32, id: usize, allowance: f32, pick: *usize, spare: *f32) void {
            if (id >= logits.len) return;
            const left = allowance - (best - logits[id]);
            // Prefer the entry with the most allowance left. NaN and -inf compare false.
            if (left >= 0 and left > spare.*) {
                pick.* = id;
                spare.* = left;
            }
        }
    };
};

/// Tokenize each entry as Whisper writes a word mid-sentence, with a leading
/// space. An entry that is empty, too long, or contains a control token is
/// left out; `entries_used` counts the rest. Caller frees `sequences`.
pub fn buildDictionaryBias(allocator: std.mem.Allocator, tokenizer: anytype, eos_token_id: i32, entries: []const []const u8) !DictionaryBias {
    var sequences: std.ArrayListUnmanaged(i32) = .empty;
    errdefer sequences.deinit(allocator);
    var used: usize = 0;
    var text: [DictionaryBias.max_entry_bytes + 1]u8 = undefined;
    text[0] = ' ';
    for (entries[0..@min(entries.len, DictionaryBias.max_entries)]) |raw| {
        const entry = std.mem.trim(u8, raw, " \t");
        if (std.mem.indexOfAny(u8, entry, "\r\n") != null) return error.InvalidDictionaryEntry;
        if (entry.len == 0 or entry.len > DictionaryBias.max_entry_bytes) continue;
        @memcpy(text[1..][0..entry.len], entry);
        const tokens = try tokenizer.encode(allocator, text[0 .. entry.len + 1]);
        defer allocator.free(tokens);
        if (tokens.len == 0 or tokens.len > DictionaryBias.max_entry_tokens) continue;
        const plain_text = for (tokens) |id| {
            if (id < 0 or id >= eos_token_id) break false;
        } else true;
        if (!plain_text) continue;
        try sequences.append(allocator, @intCast(tokens.len));
        try sequences.appendSlice(allocator, tokens);
        used += 1;
    }
    return .{ .sequences = try sequences.toOwnedSlice(allocator), .entries_used = used };
}

pub fn isWhisperModel(model_type: []const u8) bool {
    return std.mem.eql(u8, model_type, "whisper");
}

pub fn parseGgufMetadata(view: gguf_metadata.View) ?Config {
    const arch = view.getString("general.architecture") orelse return null;
    if (!std.mem.eql(u8, arch, "whisper")) return null;

    var config = Config{};
    config.d_model = metaU32(view, "whisper.embedding_length") orelse config.d_model;
    config.encoder_layers = metaU32(view, "whisper.encoder.block_count") orelse config.encoder_layers;
    config.decoder_layers = metaU32(view, "whisper.decoder.block_count") orelse config.decoder_layers;
    config.encoder_attention_heads = metaU32(view, "whisper.encoder.attention.head_count") orelse config.encoder_attention_heads;
    config.decoder_attention_heads = metaU32(view, "whisper.decoder.attention.head_count") orelse config.decoder_attention_heads;
    config.encoder_ffn_dim = metaU32(view, "whisper.encoder.feed_forward_length") orelse config.encoder_ffn_dim;
    config.decoder_ffn_dim = metaU32(view, "whisper.decoder.feed_forward_length") orelse config.decoder_ffn_dim;
    config.num_mel_bins = metaU32(view, "whisper.num_mel_bins") orelse config.num_mel_bins;
    config.vocab_size = metaU32(view, "whisper.vocab_size") orelse config.vocab_size;
    config.max_source_positions = metaU32(view, "whisper.encoder.context_length") orelse config.max_source_positions;
    config.max_target_positions = metaU32(view, "whisper.decoder.context_length") orelse config.max_target_positions;
    config.scale_embedding = view.getBool("whisper.scale_embedding") orelse config.scale_embedding;
    config.bos_token_id = metaI32(view, "whisper.bos_token_id") orelse config.bos_token_id;
    config.eos_token_id = metaI32(view, "whisper.eos_token_id") orelse config.eos_token_id;
    config.pad_token_id = metaI32(view, "whisper.pad_token_id") orelse config.pad_token_id;
    config.decoder_start_token_id = metaI32(view, "whisper.decoder_start_token_id") orelse config.decoder_start_token_id;
    return config;
}

fn jsonU32(val: std.json.Value) ?u32 {
    return switch (val) {
        .integer => |i| std.math.cast(u32, i),
        else => null,
    };
}

fn jsonI32(val: std.json.Value) ?i32 {
    return switch (val) {
        .integer => |i| std.math.cast(i32, i),
        else => null,
    };
}

fn metaU32(view: gguf_metadata.View, key: []const u8) ?u32 {
    return std.math.cast(u32, view.getU64(key) orelse return null);
}

fn metaI32(view: gguf_metadata.View, key: []const u8) ?i32 {
    return std.math.cast(i32, view.getI64(key) orelse return null);
}

// -- Tests --

test "prompt text is trimmed, given a leading space and stripped of control tokens" {
    const Fake = struct {
        seen: *[]const u8,
        pub fn encode(self: @This(), allocator: std.mem.Allocator, text: []const u8) ![]i32 {
            self.seen.* = try std.testing.allocator.dupe(u8, text);
            return allocator.dupe(i32, &.{ 7, 50257, 25, 50361, -1, 9 });
        }
    };
    var seen: []const u8 = "";
    const ids = try encodePromptText(std.testing.allocator, Fake{ .seen = &seen }, 50257, " \tGlossary: fox.\n");
    defer std.testing.allocator.free(ids);
    defer std.testing.allocator.free(seen);
    try std.testing.expectEqualStrings(" Glossary: fox.", seen);
    try std.testing.expectEqualSlices(i32, &.{ 7, 25, 9 }, ids);

    var unused: []const u8 = "";
    const empty = try encodePromptText(std.testing.allocator, Fake{ .seen = &unused }, 50257, " \r\n");
    defer std.testing.allocator.free(empty);
    try std.testing.expectEqual(@as(usize, 0), empty.len);
    try std.testing.expectEqual(@as(usize, 0), unused.len);
    try std.testing.expectEqual(@as(usize, 223), maxPromptPrefixTokens(448));
}

test "dictionary bias lets a close second finish an entry and stops when the audio disagrees" {
    const Fake = struct {
        pub fn encode(_: @This(), allocator: std.mem.Allocator, text: []const u8) ![]i32 {
            // One token per letter; '!' stands for a control token.
            const ids = try allocator.alloc(i32, text.len - 1);
            for (text[1..], ids) |byte, *id| id.* = if (byte == '!') 1000 else byte - 'a';
            return ids;
        }
    };
    const a = std.testing.allocator;
    const bias = try buildDictionaryBias(a, Fake{}, 26, &.{ "abc", " ", "a!", "d" });
    defer a.free(bias.sequences);
    try std.testing.expectEqual(@as(usize, 2), bias.entries_used);
    try std.testing.expectEqualSlices(i32, &.{ 3, 0, 1, 2, 1, 3 }, bias.sequences);

    const neg = -std.math.inf(f32);
    var logits: [30]f32 = @splat(-20);
    var state: DictionaryBias.State = .{};
    // "a" is the model's own choice; "b" trails "z" by 5, within the entry's 12; "c" by 6 more.
    logits[0] = 1;
    try std.testing.expectEqual(@as(usize, 0), state.choose(bias.sequences, &logits, 26));
    logits[0] = -20;
    logits[25] = 5;
    logits[1] = 0;
    try std.testing.expectEqual(@as(usize, 1), state.choose(bias.sequences, &logits, 26));
    logits[1] = -20;
    logits[2] = -1;
    try std.testing.expectEqual(@as(usize, 2), state.choose(bias.sequences, &logits, 26));
    try std.testing.expectEqual(@as(usize, 0), state.count);
    // A second "abc" whose "c" trails by 8 has spent its allowance (5 + 8 > 12).
    logits[2] = -20;
    logits[25] = -20;
    logits[0] = 1;
    _ = state.choose(bias.sequences, &logits, 26);
    logits[0] = -20;
    logits[25] = 5;
    logits[1] = 0;
    _ = state.choose(bias.sequences, &logits, 26);
    logits[1] = -20;
    logits[2] = -3;
    try std.testing.expectEqual(@as(usize, 25), state.choose(bias.sequences, &logits, 26));
    // A first token may trail by 4, not 5; a suppressed token never wins; a control token is left alone.
    logits[2] = -20;
    logits[3] = 1;
    try std.testing.expectEqual(@as(usize, 3), state.choose(bias.sequences, &logits, 26));
    logits[3] = -0.5;
    try std.testing.expectEqual(@as(usize, 25), state.choose(bias.sequences, &logits, 26));
    logits[3] = neg;
    try std.testing.expectEqual(@as(usize, 25), state.choose(bias.sequences, &logits, 26));
    logits[3] = 4.9;
    logits[28] = 6;
    try std.testing.expectEqual(@as(usize, 28), state.choose(bias.sequences, &logits, 26));
    var fresh: DictionaryBias.State = .{};
    try std.testing.expectEqual(@as(usize, 25), fresh.choose(&.{}, logits[0..26], 26));
}

test "parse whisper tiny config" {
    const allocator = std.testing.allocator;
    const json =
        \\{"model_type": "whisper", "d_model": 384, "encoder_layers": 4, "decoder_layers": 4, "encoder_attention_heads": 6, "decoder_attention_heads": 6, "num_mel_bins": 80, "vocab_size": 51865}
    ;
    const config = try parseConfig(allocator, json);
    try std.testing.expectEqual(@as(u32, 384), config.d_model);
    try std.testing.expectEqual(@as(u32, 4), config.encoder_layers);
    try std.testing.expectEqual(@as(u32, 80), config.num_mel_bins);
    try std.testing.expectEqual(@as(u32, 64), config.encoderHeadDim());
}

test "parse whisper large-v3 config" {
    const allocator = std.testing.allocator;
    const json =
        \\{"model_type": "whisper", "d_model": 1280, "encoder_layers": 32, "decoder_layers": 32, "encoder_attention_heads": 20, "decoder_attention_heads": 20, "num_mel_bins": 128, "vocab_size": 51866}
    ;
    const config = try parseConfig(allocator, json);
    try std.testing.expectEqual(@as(u32, 1280), config.d_model);
    try std.testing.expectEqual(@as(u32, 128), config.num_mel_bins);
    try std.testing.expectEqual(@as(u32, 64), config.encoderHeadDim());
}

test "isWhisperModel" {
    try std.testing.expect(isWhisperModel("whisper"));
    try std.testing.expect(!isWhisperModel("bert"));
    try std.testing.expect(!isWhisperModel("t5"));
}

test "parse whisper gguf metadata" {
    const allocator = std.testing.allocator;
    const writer = @import("../gguf/writer.zig");
    const metadata = [_]gguf_format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "whisper" } },
        .{ .key = "whisper.embedding_length", .value = .{ .u32 = 384 } },
        .{ .key = "whisper.encoder.block_count", .value = .{ .u32 = 4 } },
        .{ .key = "whisper.decoder.block_count", .value = .{ .u32 = 4 } },
        .{ .key = "whisper.encoder.attention.head_count", .value = .{ .u32 = 6 } },
        .{ .key = "whisper.decoder.attention.head_count", .value = .{ .u32 = 6 } },
        .{ .key = "whisper.encoder.feed_forward_length", .value = .{ .u32 = 1536 } },
        .{ .key = "whisper.decoder.feed_forward_length", .value = .{ .u32 = 1536 } },
        .{ .key = "whisper.num_mel_bins", .value = .{ .u32 = 80 } },
        .{ .key = "whisper.vocab_size", .value = .{ .u32 = 51865 } },
        .{ .key = "whisper.encoder.context_length", .value = .{ .u32 = 1500 } },
        .{ .key = "whisper.decoder.context_length", .value = .{ .u32 = 448 } },
        .{ .key = "whisper.scale_embedding", .value = .{ .bool_ = false } },
        .{ .key = "whisper.bos_token_id", .value = .{ .i64 = 50257 } },
        .{ .key = "whisper.eos_token_id", .value = .{ .i64 = 50257 } },
        .{ .key = "whisper.pad_token_id", .value = .{ .i64 = 50257 } },
        .{ .key = "whisper.decoder_start_token_id", .value = .{ .i64 = 50258 } },
    };
    var layout = try writer.buildLayout(allocator, &metadata, &.{});
    defer layout.deinit(allocator);
    var parsed = try gguf_format.parse(allocator, layout.header_bytes);
    defer parsed.deinit(allocator);
    const view = gguf_metadata.View.init(&parsed);
    const config = parseGgufMetadata(view).?;
    try std.testing.expectEqual(@as(u32, 384), config.d_model);
    try std.testing.expectEqual(@as(u32, 80), config.num_mel_bins);
    try std.testing.expectEqual(@as(i32, 50258), config.decoder_start_token_id);
}
