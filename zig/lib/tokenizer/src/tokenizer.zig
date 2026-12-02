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

// Unified tokenizer interface.
//
// Abstracts over SentencePiece (.model) and HuggingFace (tokenizer.json) tokenizers
// so that pipelines can use either transparently.

const std = @import("std");

pub const sentencepiece = @import("sentencepiece.zig");
pub const hf = @import("hf_tokenizer.zig");

pub const Token = struct {
    id: i32,
    text: []const u8,
};

pub const EncodeResult = struct {
    ids: []i32,
    attention_mask: []i32,
    /// Character offsets [start, end) for each token position.
    /// null when the tokenizer doesn't support offset tracking.
    offsets: ?[]const [2]u32 = null,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *EncodeResult) void {
        if (self.offsets) |o| self.allocator.free(o);
        self.allocator.free(self.ids);
        self.allocator.free(self.attention_mask);
    }
};

/// Special token IDs for a tokenizer.
pub const SpecialTokens = struct {
    cls_id: i32 = 101,
    sep_id: i32 = 102,
    pad_id: i32 = 0,
    unk_id: i32 = 100,
    mask_id: i32 = 103,
};

/// Unified tokenizer interface over SentencePiece and HuggingFace tokenizers.
pub const Tokenizer = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    /// Optional immutable tokenization generation for lifetime-bound caches.
    /// Change this before mutation/address reuse; mutable adapters leave it null.
    cache_identity: ?u64 = null,

    pub const TokenPiece = struct {
        bytes: []u8,
        is_byte_fallback: bool = false,
    };

    pub const VTable = struct {
        /// Encode text into token IDs (without special tokens or padding).
        encode: *const fn (ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8) anyerror![]i32,
        /// Encode into a caller-provided buffer, appending token IDs. Lets
        /// hot ingest paths reuse a single ArrayList across many encode
        /// calls instead of allocating and freeing per call.
        encodeInto: *const fn (ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32)) anyerror!void,
        /// Optional internally parallel encoder for large documents. Backends
        /// without a safe chunking strategy use the serial encodeInto path.
        /// Work is scheduled through the caller's std.Io runtime.
        encodeIntoParallel: ?*const fn (ptr: *anyopaque, io: std.Io, allocator: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32), max_tasks: usize) anyerror!void = null,
        /// Optional immutable-input variant. A caller-controlled nonzero ID
        /// identifies the byte generation and must change before the same
        /// address can contain different bytes. Backends may retain derived
        /// segmentation metadata while that identity remains stable.
        encodeIntoParallelStable: ?*const fn (ptr: *anyopaque, io: std.Io, allocator: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32), max_tasks: usize, stable_input_id: u64) anyerror!void = null,
        /// Encode text with model wrapping such as [CLS]/[SEP], optionally including offsets.
        encodeForModel: *const fn (ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, max_length: usize) anyerror!EncodeResult,
        /// Optional dynamic-length encoding with the same model wrap. Keeps
        /// one inactive slot when possible for a caller-supplied trailing EOS.
        encodeForModelUnpadded: ?*const fn (ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, max_length: usize) anyerror!EncodeResult = null,
        /// Encode text for causal generation, optionally with BOS-aware start-of-sequence semantics.
        encodeGeneration: *const fn (ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, max_length: usize, add_bos_token: bool) anyerror!EncodeResult,
        /// Optional generation encoding with the same BOS and truncation rules
        /// and output sized to the active tokens.
        encodeGenerationUnpadded: ?*const fn (ptr: *anyopaque, allocator: std.mem.Allocator, text: []const u8, max_length: usize, add_bos_token: bool) anyerror!EncodeResult = null,
        /// Decode token IDs back to text.
        decode: *const fn (ptr: *anyopaque, allocator: std.mem.Allocator, ids: []const i32) anyerror![]u8,
        /// Bytes contributed by one generated token. Continuations must retain
        /// spaces that whole-sequence decoding strips only at the beginning.
        decodeToken: ?*const fn (ptr: *anyopaque, allocator: std.mem.Allocator, id: i32, at_start: bool) anyerror![]u8 = null,
        /// Owned additive continuation bytes, without sequence-level cleanup.
        /// Stateful decoders must provide this for grammar/evidence decoding.
        /// Null reports allocation failure without a foreign Zig error ID.
        tokenPiece: ?*const fn (ptr: *anyopaque, allocator: std.mem.Allocator, id: i32) ?TokenPiece = null,
        /// Get special token IDs.
        specialTokens: *const fn (ptr: *anyopaque) SpecialTokens,
        /// Return every tokenizer-declared special token ID. Implementations
        /// with only the legacy five-token contract may leave this null.
        allSpecialTokenIds: ?*const fn (ptr: *anyopaque, allocator: std.mem.Allocator) anyerror![]u32 = null,
        /// Get vocabulary size.
        vocabSize: *const fn (ptr: *anyopaque) usize,
        /// Free resources.
        deinit: *const fn (ptr: *anyopaque) void,
    };

    pub fn encode(self: Tokenizer, allocator: std.mem.Allocator, text: []const u8) ![]i32 {
        return self.vtable.encode(self.ptr, allocator, text);
    }

    /// Append `text`'s token IDs to `out`. Caller owns `out`. The buffer is
    /// not cleared on entry, so callers can either pre-clear (`clearRetainingCapacity`)
    /// to encode a fresh sequence or skip clearing to concatenate sequences.
    pub fn encodeInto(self: Tokenizer, allocator: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32)) !void {
        return self.vtable.encodeInto(self.ptr, allocator, text, out);
    }

    /// Append token IDs using up to `max_tasks` concurrent consumers when
    /// the backend can split the input without changing tokenizer semantics.
    /// A backend may create more chunks than consumers for load balancing.
    /// Parallel work composes with the caller's persistent std.Io runtime;
    /// callers without an Io should use encodeInto's serial path. The
    /// tokenizer's construction allocator must remain alive and be safe for
    /// concurrent use until deinitTokenizer; `out` and its allocator remain
    /// exclusively owned by the calling task for the duration of this call.
    pub fn encodeIntoParallel(
        self: Tokenizer,
        io: std.Io,
        allocator: std.mem.Allocator,
        text: []const u8,
        out: *std.ArrayListUnmanaged(i32),
        max_tasks: usize,
    ) !void {
        if (max_tasks > 1) {
            if (self.vtable.encodeIntoParallel) |parallel| {
                return parallel(self.ptr, io, allocator, text, out, max_tasks);
            }
        }
        return self.encodeInto(allocator, text, out);
    }

    /// Immutable-input counterpart to `encodeIntoParallel`. `stable_input_id`
    /// must be nonzero and must change if the bytes can change, even when the
    /// pointer and length remain the same. This permits production file and
    /// object-store sources to reuse tokenizer-owned segmentation metadata
    /// without weakening the ordinary slice API's mutation safety.
    pub fn encodeIntoParallelStable(
        self: Tokenizer,
        io: std.Io,
        allocator: std.mem.Allocator,
        text: []const u8,
        out: *std.ArrayListUnmanaged(i32),
        max_tasks: usize,
        stable_input_id: u64,
    ) !void {
        if (stable_input_id == 0) return error.InvalidStableInputId;
        if (max_tasks > 1) {
            if (self.vtable.encodeIntoParallelStable) |parallel| {
                return parallel(
                    self.ptr,
                    io,
                    allocator,
                    text,
                    out,
                    max_tasks,
                    stable_input_id,
                );
            }
        }
        return self.encodeIntoParallel(io, allocator, text, out, max_tasks);
    }

    pub fn decode(self: Tokenizer, allocator: std.mem.Allocator, ids: []const i32) ![]u8 {
        return self.vtable.decode(self.ptr, allocator, ids);
    }

    /// Decode a finished text result, omitting incomplete or invalid UTF-8
    /// sequences. Byte-level tokens can end midway through a character when
    /// generation hits a limit. Streaming callers must keep using decode or
    /// tokenPiece so that bytes spanning successive tokens are preserved.
    /// Valid output needs no allocation beyond the decoder's owned buffer.
    pub fn decodeText(self: Tokenizer, allocator: std.mem.Allocator, ids: []const i32) ![]u8 {
        const bytes = try self.decode(allocator, ids);
        errdefer allocator.free(bytes);
        if (std.unicode.utf8ValidateSlice(bytes)) return bytes;

        var read: usize = 0;
        var written: usize = 0;
        while (read < bytes.len) {
            const len = std.unicode.utf8ByteSequenceLength(bytes[read]) catch {
                read += 1;
                continue;
            };
            if (len <= bytes.len - read and std.unicode.utf8ValidateSlice(bytes[read..][0..len])) {
                std.mem.copyForwards(u8, bytes[written..][0..len], bytes[read..][0..len]);
                written += len;
                read += len;
            } else {
                read += 1;
            }
        }
        return try allocator.realloc(bytes, written);
    }

    pub fn decodeToken(self: Tokenizer, allocator: std.mem.Allocator, id: i32, at_start: bool) ![]u8 {
        if (self.vtable.decodeToken) |decode_token| return decode_token(self.ptr, allocator, id, at_start);
        return self.decode(allocator, &.{id});
    }

    pub fn tokenPiece(self: Tokenizer, allocator: std.mem.Allocator, id: i32) !TokenPiece {
        if (self.vtable.tokenPiece) |decode_piece| return decode_piece(self.ptr, allocator, id) orelse error.OutOfMemory;
        return .{ .bytes = try self.decode(allocator, &.{id}) };
    }
    pub fn tokenBytes(self: Tokenizer, allocator: std.mem.Allocator, id: i32) ![]u8 {
        return (try self.tokenPiece(allocator, id)).bytes;
    }

    pub fn specialTokens(self: Tokenizer) SpecialTokens {
        return self.vtable.specialTokens(self.ptr);
    }

    pub fn allSpecialTokenIds(self: Tokenizer, allocator: std.mem.Allocator) ![]u32 {
        if (self.vtable.allSpecialTokenIds) |get_all| return get_all(self.ptr, allocator);
        var ids: [5]u32 = undefined;
        var count: usize = 0;
        const special = self.specialTokens();
        for ([_]i32{ special.cls_id, special.sep_id, special.pad_id, special.unk_id, special.mask_id }) |id| {
            if (id < 0 or @as(usize, @intCast(id)) >= self.vocabSize()) continue;
            const unsigned: u32 = @intCast(id);
            var duplicate = false;
            for (ids[0..count]) |existing| {
                if (existing == unsigned) duplicate = true;
            }
            if (!duplicate) {
                ids[count] = unsigned;
                count += 1;
            }
        }
        return allocator.dupe(u32, ids[0..count]);
    }

    pub fn vocabSize(self: Tokenizer) usize {
        return self.vtable.vocabSize(self.ptr);
    }

    pub fn deinitTokenizer(self: Tokenizer) void {
        self.vtable.deinit(self.ptr);
    }

    /// Encode text with [CLS] and [SEP] special tokens, padded/truncated to max_length.
    /// Returns token IDs and attention mask.
    pub fn encodeForModel(self: Tokenizer, allocator: std.mem.Allocator, text: []const u8, max_length: usize) !EncodeResult {
        return self.vtable.encodeForModel(self.ptr, allocator, text, max_length);
    }

    pub fn encodeForModelUnpadded(self: Tokenizer, allocator: std.mem.Allocator, text: []const u8, max_length: usize) !EncodeResult {
        if (self.vtable.encodeForModelUnpadded) |encode_unpadded|
            return encode_unpadded(self.ptr, allocator, text, max_length);
        return self.encodeForModel(allocator, text, max_length);
    }

    /// Encode text for causal generation without implicitly appending an EOS/SEP token.
    /// This avoids classifier-style wrapping for decoder-only models.
    pub fn encodeForGeneration(self: Tokenizer, allocator: std.mem.Allocator, text: []const u8, max_length: usize) !EncodeResult {
        return self.encodeForGenerationConfigured(allocator, text, max_length, false);
    }

    pub fn encodeForGenerationConfigured(
        self: Tokenizer,
        allocator: std.mem.Allocator,
        text: []const u8,
        max_length: usize,
        add_bos_token: bool,
    ) !EncodeResult {
        return self.vtable.encodeGeneration(self.ptr, allocator, text, max_length, add_bos_token);
    }

    pub fn encodeForGenerationUnpadded(self: Tokenizer, allocator: std.mem.Allocator, text: []const u8, max_length: usize, add_bos_token: bool) !EncodeResult {
        const encode_prompt = self.vtable.encodeGenerationUnpadded orelse self.vtable.encodeGeneration;
        return encode_prompt(self.ptr, allocator, text, max_length, add_bos_token);
    }

    /// Generic fallback for tokenizers that don't need BOS-aware pre-tokenization.
    pub fn encodeForGenerationFallback(self: Tokenizer, allocator: std.mem.Allocator, text: []const u8, max_length: usize, add_bos_token: bool) !EncodeResult {
        const raw_ids = try self.encode(allocator, text);
        defer allocator.free(raw_ids);

        const prepend_bos = add_bos_token and self.specialTokens().cls_id >= 0 and max_length > 0;
        const available = if (prepend_bos) max_length - 1 else max_length;
        const token_count = @min(raw_ids.len, available);
        const ids = try allocator.alloc(i32, max_length);
        const mask = try allocator.alloc(i32, max_length);

        var pos: usize = 0;
        if (prepend_bos) {
            ids[0] = self.specialTokens().cls_id;
            mask[0] = 1;
            pos = 1;
        }
        for (0..token_count) |i| {
            ids[pos + i] = raw_ids[i];
            mask[pos + i] = 1;
        }
        for (pos + token_count..max_length) |i| {
            ids[i] = self.specialTokens().pad_id;
            mask[i] = 0;
        }

        return .{
            .ids = ids,
            .attention_mask = mask,
            .allocator = allocator,
        };
    }

    /// Encode a pair of texts for cross-encoder: [CLS] text_a [SEP] text_b [SEP]
    pub fn encodeForPair(self: Tokenizer, allocator: std.mem.Allocator, text_a: []const u8, text_b: []const u8, max_length: usize) !EncodeResult {
        const ids_a = try self.encode(allocator, text_a);
        defer allocator.free(ids_a);
        const ids_b = try self.encode(allocator, text_b);
        defer allocator.free(ids_b);

        const special = self.specialTokens();

        // [CLS] a_tokens [SEP] b_tokens [SEP]
        const overhead = 3; // CLS + SEP + SEP
        const max_tokens = if (max_length >= overhead) max_length - overhead else 0;

        // Split available space: prioritize text_a, give rest to text_b
        const a_len = @min(ids_a.len, max_tokens);
        const remaining = max_tokens - a_len;
        const b_len = @min(ids_b.len, remaining);
        const total = a_len + b_len + overhead;

        const ids = try allocator.alloc(i32, max_length);
        const mask = try allocator.alloc(i32, max_length);

        var pos: usize = 0;

        // [CLS]
        ids[pos] = special.cls_id;
        mask[pos] = 1;
        pos += 1;

        // text_a tokens
        for (0..a_len) |i| {
            ids[pos] = ids_a[i];
            mask[pos] = 1;
            pos += 1;
        }

        // [SEP]
        ids[pos] = special.sep_id;
        mask[pos] = 1;
        pos += 1;

        // text_b tokens
        for (0..b_len) |i| {
            ids[pos] = ids_b[i];
            mask[pos] = 1;
            pos += 1;
        }

        // [SEP]
        ids[pos] = special.sep_id;
        mask[pos] = 1;
        pos += 1;

        _ = total;

        // Padding
        for (pos..max_length) |i| {
            ids[i] = special.pad_id;
            mask[i] = 0;
        }

        return .{
            .ids = ids,
            .attention_mask = mask,
            .allocator = allocator,
        };
    }
};
