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
const types = @import("types.zig");
const hasMinimumContent = types.hasMinimumTextContent;
const HfTokenizer = @import("inference_hf_tokenizer").HfTokenizer;

const tokenizer_json = @import("inference_fixed_tokenizer_data").tokenizer_json;
const Allocator = std.mem.Allocator;

const PositionedSection = struct {
    text: []const u8,
    start: usize,
    tokens: usize = 0,
};

/// One immutable fixed WordPiece vocabulary per owner. Initialization is
/// synchronized; encoding uses caller-owned scratch and can run concurrently.
/// Call deinit only after the owner's requests have joined.
pub const Runtime = struct {
    mutex: std.Io.Mutex = .init,
    tokenizer: ?*HfTokenizer = null,

    pub fn deinit(self: *Runtime) void {
        if (self.tokenizer) |tokenizer| tokenizer.deinitSelf();
        self.* = .{};
    }

    fn getTokenizer(self: *Runtime, allocator: Allocator, io: std.Io) !*HfTokenizer {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (self.tokenizer) |tokenizer| return tokenizer;
        const tokenizer = try HfTokenizer.loadFromBytes(allocator, tokenizer_json);
        errdefer tokenizer.deinitSelf();
        // Sharing relies on this fixed asset's immutable WordPiece encoder.
        // Reject a future asset change to an encoder with mutable workspaces.
        if (tokenizer.model_type != .word_piece) return error.InvalidTokenizerJson;
        self.tokenizer = tokenizer;
        return tokenizer;
    }

    pub fn chunkText(
        self: *Runtime,
        cache_allocator: Allocator,
        allocator: Allocator,
        io: std.Io,
        text: []const u8,
        cfg: types.FixedTextConfig,
    ) ![]types.Chunk {
        try cfg.validate();
        if (sourceBelowMinimum(text, cfg.min_chars)) return try allocator.alloc(types.Chunk, 0);
        const tokenizer = try self.getTokenizer(cache_allocator, io);
        return chunkTextWithTokenizer(allocator, text, cfg, tokenizer);
    }

    pub const Result = struct {
        chunks: []types.Chunk,
        /// Null preserves the caller's usage fallback if accounting fails.
        prompt_tokens: ?usize,
    };

    /// Exact usage includes filtered input. Reuse the same vocabulary for both
    /// chunk construction and accounting, including wholly rejected sources.
    pub fn chunkTextWithUsage(
        self: *Runtime,
        cache_allocator: Allocator,
        allocator: Allocator,
        io: std.Io,
        text: []const u8,
        cfg: types.FixedTextConfig,
    ) !Result {
        try cfg.validate();
        if (text.len == 0) return .{ .chunks = try allocator.alloc(types.Chunk, 0), .prompt_tokens = 0 };
        const tokenizer = self.getTokenizer(cache_allocator, io) catch |err| {
            if (sourceBelowMinimum(text, cfg.min_chars)) return .{
                .chunks = try allocator.alloc(types.Chunk, 0),
                .prompt_tokens = null,
            };
            return err;
        };
        const chunks = if (sourceBelowMinimum(text, cfg.min_chars))
            try allocator.alloc(types.Chunk, 0)
        else
            try chunkTextWithTokenizer(allocator, text, cfg, tokenizer);
        return .{ .chunks = chunks, .prompt_tokens = countTokens(allocator, tokenizer, text) catch null };
    }
};

fn sourceBelowMinimum(text: []const u8, minimum: usize) bool {
    // Invalid UTF-8 cannot prove valid slices are too short. Preserve the
    // tokenizer and per-candidate validation path for those inputs.
    return text.len == 0 or text.len < minimum or
        (!hasMinimumContent(text, minimum) and std.unicode.utf8ValidateSlice(text));
}

pub fn chunkText(alloc: Allocator, text: []const u8, cfg: types.FixedTextConfig) ![]types.Chunk {
    try cfg.validate();
    if (sourceBelowMinimum(text, cfg.min_chars)) return try alloc.alloc(types.Chunk, 0);
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    return chunkTextWithTokenizer(alloc, text, cfg, tokenizer);
}

fn chunkTextWithTokenizer(alloc: Allocator, text: []const u8, cfg: types.FixedTextConfig, tokenizer: *HfTokenizer) ![]types.Chunk {
    const target_tokens = if (cfg.target_tokens > 0) cfg.target_tokens else 500;
    const overlap_tokens = cfg.overlap_tokens;
    const max_chunks = cfg.max_chunks;
    const separator = if (cfg.separator.len > 0) cfg.separator else "\n\n";

    var primary_split = false;
    const initial_sections = try splitSections(alloc, text, separator, &primary_split);
    defer alloc.free(initial_sections);
    const sections = try flattenOversizedSections(alloc, tokenizer, initial_sections, target_tokens);
    defer alloc.free(sections);

    var chunks = std.ArrayListUnmanaged(types.Chunk).empty;
    errdefer chunks.deinit(alloc);

    var current = std.ArrayListUnmanaged(PositionedSection).empty;
    defer current.deinit(alloc);
    var previous_text: []const u8 = "";
    var previous_start: usize = 0;
    var chunk_id: u32 = 0;

    // Both cursors advance monotonically through original section offsets.
    // Fallback splits within a single primary section keep index zero.
    const originals = initial_sections[0..if (primary_split) initial_sections.len else 1];
    var section_index: usize = 0;
    var chunk_section: usize = 0;
    for (sections) |section| {
        // Empty and tokenizer-empty sections (such as whitespace) are only
        // boundaries. They must not anchor a span or emit a chunk artifact.
        if (section.tokens == 0) continue;
        while (section_index + 1 < originals.len and originals[section_index + 1].start <= section.start) section_index += 1;
        const boundary = cfg.hard_separator and chunk_section != section_index;
        const section_tokens = section.tokens;
        // Count the actual source span, including separators between sections.
        const candidate_tokens = if (!boundary and current.items.len > 0)
            try countTokens(alloc, tokenizer, text[current.items[0].start .. section.start + section.text.len])
        else
            section_tokens;
        if (current.items.len > 0 and (boundary or candidate_tokens > target_tokens)) {
            var chunk = buildChunk(text, current.items, chunk_id);
            chunk.section_index = @intCast(chunk_section);
            if (hasMinimumContent(chunk.text.?, cfg.min_chars)) {
                try chunks.append(alloc, chunk);
                chunk_id += 1;
            }
            previous_start = current.items[0].start;
            if (max_chunks != 0 and chunks.items.len >= max_chunks) return try chunks.toOwnedSlice(alloc);

            previous_text = chunk.text.?;
            current.clearRetainingCapacity();

            if (!boundary and overlap_tokens > 0 and previous_text.len > 0) {
                // A full-size next section leaves no room for overlap.
                const overlap_budget = @min(overlap_tokens, target_tokens -| section_tokens);
                const overlap_start = try computeOverlapStart(alloc, tokenizer, previous_text, overlap_budget);
                const overlap_text = previous_text[overlap_start..];
                if (overlap_text.len > 0) {
                    const overlap_candidate_tokens = try countTokens(alloc, tokenizer, text[previous_start + overlap_start .. section.start + section.text.len]);
                    if (overlap_candidate_tokens <= target_tokens) {
                        while (chunk_section < section_index and originals[chunk_section + 1].start <= previous_start + overlap_start) chunk_section += 1;
                        try current.append(alloc, .{
                            .text = overlap_text,
                            .start = previous_start + overlap_start,
                        });
                    }
                }
            }
        }

        if (current.items.len == 0) chunk_section = section_index;
        try current.append(alloc, .{
            .text = section.text,
            .start = section.start,
            .tokens = section_tokens,
        });
    }

    if (current.items.len > 0 and (max_chunks == 0 or chunks.items.len < max_chunks)) {
        var chunk = buildChunk(text, current.items, chunk_id);
        chunk.section_index = @intCast(chunk_section);
        if (hasMinimumContent(chunk.text.?, cfg.min_chars)) try chunks.append(alloc, chunk);
    }

    return try chunks.toOwnedSlice(alloc);
}

fn splitSections(alloc: Allocator, text: []const u8, separator: []const u8, primary_split: *bool) ![]PositionedSection {
    const primary = if (separator.len > 0) separator else "\n\n";
    var sections = try splitBySeparator(alloc, text, primary);
    primary_split.* = sections.len > 1;
    if (sections.len <= 1 and !std.mem.eql(u8, primary, "\n")) {
        alloc.free(sections);
        sections = try splitBySeparator(alloc, text, "\n");
    }
    if (sections.len <= 1) {
        alloc.free(sections);
        sections = try splitBySeparator(alloc, text, ". ");
    }
    return sections;
}

fn splitBySeparator(alloc: Allocator, text: []const u8, separator: []const u8) ![]PositionedSection {
    if (separator.len == 0) {
        const single = try alloc.alloc(PositionedSection, 1);
        single[0] = .{ .text = text, .start = 0 };
        return single;
    }

    var sections = std.ArrayListUnmanaged(PositionedSection).empty;
    errdefer sections.deinit(alloc);

    var start: usize = 0;
    while (start <= text.len) {
        const next = std.mem.indexOfPos(u8, text, start, separator) orelse text.len;
        var end = next;
        if (std.mem.eql(u8, separator, ". ") and next < text.len) end += 1;
        try sections.append(alloc, .{
            .text = text[start..end],
            .start = start,
        });
        if (next == text.len) break;
        start = next + separator.len;
    }

    return try sections.toOwnedSlice(alloc);
}

fn flattenOversizedSections(
    alloc: Allocator,
    tokenizer: *HfTokenizer,
    sections: []PositionedSection,
    target_tokens: usize,
) ![]PositionedSection {
    var out = std.ArrayListUnmanaged(PositionedSection).empty;
    errdefer out.deinit(alloc);

    for (sections) |section| {
        const tokens = try countTokens(alloc, tokenizer, section.text);
        if (tokens <= target_tokens) {
            try out.append(alloc, .{ .text = section.text, .start = section.start, .tokens = tokens });
            continue;
        }

        const splitters = [_][]const u8{ "\n", ". ", " " };
        var split = false;
        for (splitters) |separator| {
            const finer = try splitBySeparator(alloc, section.text, separator);
            defer alloc.free(finer);
            if (finer.len <= 1) continue;
            for (finer) |*child| child.start += section.start;
            const nested = try flattenOversizedSections(alloc, tokenizer, finer, target_tokens);
            defer alloc.free(nested);
            try out.appendSlice(alloc, nested);
            split = true;
            break;
        }
        if (!split) {
            try appendTokenWindowChunks(alloc, tokenizer, section, target_tokens, &out);
        }
    }

    return try out.toOwnedSlice(alloc);
}

fn appendTokenWindowChunks(
    alloc: Allocator,
    tokenizer: *HfTokenizer,
    section: PositionedSection,
    target_tokens: usize,
    out: *std.ArrayListUnmanaged(PositionedSection),
) anyerror!void {
    var encoded_with_offsets = try tokenizer.encodeWithOffsets(alloc, section.text);
    if (encoded_with_offsets) |*encoded| {
        defer encoded.deinit(alloc);
        if (encoded.ids.items.len == 0) return;
        if (try appendTokenWindowChunksWithOffsets(alloc, tokenizer, section, encoded, target_tokens, out)) return;
        try appendTokenWindowChunksBySource(alloc, tokenizer, section, encoded.ids.items.len, target_tokens, out);
        return;
    }

    const token_ids = try tokenizer.tokenizer().encode(alloc, section.text);
    defer alloc.free(token_ids);
    if (token_ids.len == 0) return;
    try appendTokenWindowChunksBySource(alloc, tokenizer, section, token_ids.len, target_tokens, out);
}

fn appendTokenWindowChunksWithOffsets(
    alloc: Allocator,
    tokenizer: *HfTokenizer,
    section: PositionedSection,
    encoded: anytype,
    target_tokens: usize,
    out: *std.ArrayListUnmanaged(PositionedSection),
) anyerror!bool {
    const token_len = encoded.ids.items.len;
    if (encoded.offsets.items.len != token_len) return false;
    const offsets = encoded.offsets.items;

    var start_token: usize = 0;
    var previous_end: usize = 0;
    while (start_token < token_len) {
        const token_count = @min(target_tokens, token_len - start_token);
        const start_rel: usize = offsets[start_token][0];
        const end_rel: usize = offsets[start_token + token_count - 1][1];
        if (start_rel > end_rel or end_rel > section.text.len) return false;
        if (start_rel >= end_rel or start_rel < previous_end) return false;
        if (previousUtf8Boundary(section.text, start_rel) != start_rel or
            previousUtf8Boundary(section.text, end_rel) != end_rel) return false;
        previous_end = end_rel;
        start_token += token_count;
    }

    start_token = 0;
    while (start_token < token_len) {
        const token_count = @min(target_tokens, token_len - start_token);
        const start_rel: usize = offsets[start_token][0];
        const end_rel: usize = offsets[start_token + token_count - 1][1];
        try appendValidatedTokenWindow(alloc, tokenizer, .{
            .text = section.text[start_rel..end_rel],
            .start = section.start + start_rel,
        }, section.text.len, target_tokens, out);
        start_token += token_count;
    }
    return true;
}

fn appendTokenWindowChunksBySource(
    alloc: Allocator,
    tokenizer: *HfTokenizer,
    section: PositionedSection,
    total_tokens: usize,
    target_tokens: usize,
    out: *std.ArrayListUnmanaged(PositionedSection),
) anyerror!void {
    // Decoded tokens may be normalized or contain [UNK], so substring search
    // cannot establish source offsets. Partition the original bytes instead;
    // proportional boundaries are only hints and every span is revalidated.
    var remaining_tokens = total_tokens;
    var start_rel: usize = 0;
    while (remaining_tokens > 0 and start_rel < section.text.len) {
        const token_count = @min(target_tokens, remaining_tokens);
        const end_rel = fallbackWindowEnd(section.text, start_rel, token_count, remaining_tokens);
        try appendValidatedTokenWindow(alloc, tokenizer, .{
            .text = section.text[start_rel..end_rel],
            .start = section.start + start_rel,
        }, section.text.len, target_tokens, out);
        start_rel = end_rel;
        remaining_tokens -= token_count;
    }
}

fn appendValidatedTokenWindow(
    alloc: Allocator,
    tokenizer: *HfTokenizer,
    window: PositionedSection,
    parent_bytes: usize,
    target_tokens: usize,
    out: *std.ArrayListUnmanaged(PositionedSection),
) anyerror!void {
    if (window.text.len == 0) return;
    // A continuation token can become several tokens when its source substring
    // is encoded alone. Store the independent count, not the original ID count.
    const tokens = try countTokens(alloc, tokenizer, window.text);
    if (tokens <= target_tokens) {
        try out.append(alloc, .{ .text = window.text, .start = window.start, .tokens = tokens });
    } else if (window.text.len < parent_bytes) {
        try appendTokenWindowChunks(alloc, tokenizer, window, target_tokens, out);
    } else {
        // Offset normalization or source-boundary fallback can retain the whole
        // parent span. Require byte progress before trying another token split.
        var split = previousUtf8Boundary(window.text, window.text.len / 2);
        if (split == 0) split = nextUtf8Boundary(window.text, 1);
        if (split >= window.text.len) return error.ChunkTokenBudgetTooSmall;
        try appendTokenWindowChunks(alloc, tokenizer, .{ .text = window.text[0..split], .start = window.start }, target_tokens, out);
        try appendTokenWindowChunks(alloc, tokenizer, .{ .text = window.text[split..], .start = window.start + split }, target_tokens, out);
    }
}

fn fallbackWindowEnd(text: []const u8, start: usize, token_count: usize, remaining_tokens: usize) usize {
    if (start >= text.len) return text.len;
    if (token_count >= remaining_tokens) return text.len;

    const remaining_bytes = text.len - start;
    const proportional = @max(@as(usize, 1), remaining_bytes * token_count / remaining_tokens);
    var end = previousUtf8Boundary(text, @min(text.len, start + proportional));
    if (end <= start) end = nextUtf8Boundary(text, @min(text.len, start + proportional + 1));
    if (end <= start) return text.len;
    return end;
}

fn previousUtf8Boundary(text: []const u8, index: usize) usize {
    var i = @min(index, text.len);
    while (i > 0 and i < text.len and (text[i] & 0xc0) == 0x80) : (i -= 1) {}
    return i;
}

fn nextUtf8Boundary(text: []const u8, index: usize) usize {
    var i = @min(index, text.len);
    while (i < text.len and (text[i] & 0xc0) == 0x80) : (i += 1) {}
    return i;
}

fn buildChunk(full_text: []const u8, sections: []const PositionedSection, chunk_id: u32) types.Chunk {
    const start = sections[0].start;
    const last = sections[sections.len - 1];
    const end = last.start + last.text.len;
    return types.Chunk.initText(chunk_id, full_text[start..end], start, end);
}

/// Token count of `text` under the fixed chunker's own tokenizer, the same
/// measure `target_tokens` is applied against.
pub fn countTextTokens(alloc: Allocator, text: []const u8) !usize {
    if (text.len == 0) return 0;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    return countTokens(alloc, tokenizer, text);
}

fn countTokens(alloc: Allocator, tokenizer: *HfTokenizer, text: []const u8) !usize {
    const ids = try tokenizer.tokenizer().encode(alloc, text);
    defer alloc.free(ids);
    return ids.len;
}

fn computeOverlapStart(alloc: Allocator, tokenizer: *HfTokenizer, text: []const u8, overlap_tokens: usize) !usize {
    if (overlap_tokens == 0) return text.len;
    // Decoded tokens are normalized text, not a searchable source substring.
    // If offsets are unavailable, omit overlap rather than retaining a prefix.
    var encoded = (try tokenizer.encodeWithOffsets(alloc, text)) orelse return text.len;
    defer encoded.deinit(alloc);
    if (encoded.ids.items.len != encoded.offsets.items.len) return text.len;
    const first = encoded.ids.items.len -| overlap_tokens;
    for (encoded.offsets.items[first..]) |offset| {
        const start: usize = offset[0];
        if (start >= text.len or start > offset[1] or offset[1] > text.len) return text.len;
        if (previousUtf8Boundary(text, start) != start) continue;
        // Starting inside a word can change its tokenization. Only keep a
        // suffix that fits the overlap budget when encoded independently.
        if (try countTokens(alloc, tokenizer, text[start..]) <= overlap_tokens) return start;
    }
    return text.len;
}

test "fixed text chunker splits by token target" {
    const alloc = std.testing.allocator;
    const text =
        \\alpha beta gamma delta
        \\
        \\epsilon zeta eta theta
    ;
    const chunks = try chunkText(alloc, text, .{
        .target_tokens = 4,
        .overlap_tokens = 0,
        .separator = "\n\n",
    });
    defer alloc.free(chunks);

    try std.testing.expect(chunks.len >= 2);
    try std.testing.expectEqualStrings("text/plain", chunks[0].mime_type);
    try std.testing.expectEqual(@as(?u32, 0), chunks[0].start_char);
}

test "fixed text chunker has no implicit max_chunks cap" {
    const alloc = std.testing.allocator;
    // 120 short paragraphs; at target_tokens=4 this produced exactly 50
    // chunks (and silently dropped the rest) before the fix.
    var buf = std.ArrayListUnmanaged(u8).empty;
    defer buf.deinit(alloc);
    for (0..120) |i| {
        try buf.print(alloc, "para{d} alpha beta gamma\n\n", .{i});
    }
    const chunks = try chunkText(alloc, buf.items, .{ .target_tokens = 4, .overlap_tokens = 0 });
    defer alloc.free(chunks);
    try std.testing.expect(chunks.len > 50);
    // last chunk must reach (or nearly reach) the end of input — nothing silently dropped.
    try std.testing.expect(chunks[chunks.len - 1].end_char.? > buf.items.len - 64);
}

test "fixed text chunker still honors an explicit max_chunks cap" {
    const alloc = std.testing.allocator;
    var buf = std.ArrayListUnmanaged(u8).empty;
    defer buf.deinit(alloc);
    for (0..120) |i| try buf.print(alloc, "para{d} alpha beta gamma\n\n", .{i});
    const chunks = try chunkText(alloc, buf.items, .{ .target_tokens = 4, .overlap_tokens = 0, .max_chunks = 10 });
    defer alloc.free(chunks);
    try std.testing.expectEqual(@as(usize, 10), chunks.len);
}

test "fixed text chunker rejects invalid overlap" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidChunkOverlapTokens, chunkText(alloc, "alpha beta", .{
        .target_tokens = 4,
        .overlap_tokens = 4,
    }));
}

test "fixed text token count measures unspaced CJK per character" {
    const alloc = std.testing.allocator;
    try std.testing.expectEqual(@as(usize, 0), try countTextTokens(alloc, ""));
    try std.testing.expectEqual(@as(usize, 3), try countTextTokens(alloc, "alpha beta gamma"));
    // Three CJK ideographs are three tokens, not one whitespace-delimited word.
    try std.testing.expectEqual(@as(usize, 3), try countTextTokens(alloc, "東京館"));
}

test "token window fallback clamps to source bounds" {
    const end = fallbackWindowEnd("abc", 1, 1, 2);
    try std.testing.expect(end <= 3);
    try std.testing.expect(end > 1);
}

test "fixed text overlap preserves source offsets despite normalization" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    const text = "alpha beta gamma HELLO, WORLD!";
    const start = try computeOverlapStart(alloc, tokenizer, text, 4);
    try std.testing.expectEqualStrings("HELLO, WORLD!", text[start..]);
    try std.testing.expectEqual(text.len, try computeOverlapStart(alloc, tokenizer, text, 0));
    try std.testing.expectEqual(@as(usize, 0), try computeOverlapStart(alloc, tokenizer, text, 100));
}

test "fixed text overlap advances bounded chunks through mixed source text" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    const paragraph = "Korean HISTORY: Major Events (1950–1953), Seoul! Café, 日本語. Repeated WORDS; punctuation changes.\n\n";
    const text = z17RepeatString(paragraph, 80);
    const chunks = try chunkText(alloc, text, .{ .target_tokens = 200, .overlap_tokens = 25, .max_chunks = 200 });
    defer alloc.free(chunks);
    try std.testing.expect(chunks.len > 1 and chunks.len < 200);
    for (chunks, 0..) |chunk, i| {
        const start = chunk.start_char.?;
        const end = chunk.end_char.?;
        try std.testing.expectEqualStrings(text[start..end], chunk.text.?);
        try std.testing.expect(std.unicode.utf8ValidateSlice(chunk.text.?));
        try std.testing.expect(try countTokens(alloc, tokenizer, chunk.text.?) <= 200);
        if (i > 0) {
            try std.testing.expect(start > chunks[i - 1].start_char.?);
            try std.testing.expect(end > chunks[i - 1].end_char.?);
        }
    }
    try std.testing.expect(chunks[chunks.len - 1].end_char.? >= std.mem.trimEnd(u8, text, "\n").len);
}

test "fixed text overlap leaves room for full sections and counts separators" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    for ([_][]const u8{ "alpha beta gamma delta\n\nepsilon zeta eta theta", "alpha,beta,gamma,delta,epsilon,zeta,eta,theta" }) |text| {
        const chunks = try chunkText(alloc, text, .{ .target_tokens = 4, .overlap_tokens = 2, .separator = "," });
        defer alloc.free(chunks);
        for (chunks) |chunk| try std.testing.expect(try countTokens(alloc, tokenizer, chunk.text.?) <= 4);
        try std.testing.expectEqual(text.len, chunks[chunks.len - 1].end_char.?);
    }
}

test "fixed text chunker bounds custom separator edge sections" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    for ([_][]const u8{ ",alpha", "alpha,beta,", ",,alpha,,,beta,,", " ,alpha", ",,," }) |text| {
        const chunks = try chunkText(alloc, text, .{ .target_tokens = 1, .overlap_tokens = 0, .separator = "," });
        defer alloc.free(chunks);
        for (chunks, 0..) |chunk, i| {
            try std.testing.expect(chunk.text.?.len > 0);
            try std.testing.expect(chunk.start_char.? < chunk.end_char.?);
            try std.testing.expectEqualStrings(text[chunk.start_char.?..chunk.end_char.?], chunk.text.?);
            try std.testing.expect(try countTokens(alloc, tokenizer, chunk.text.?) <= 1);
            if (i > 0) try std.testing.expect(chunk.start_char.? >= chunks[i - 1].end_char.?);
        }
        if (std.mem.indexOf(u8, text, "alpha") != null) {
            var found = false;
            for (chunks) |chunk| if (std.mem.eql(u8, chunk.text.?, "alpha")) {
                found = true;
            };
            try std.testing.expect(found);
        } else try std.testing.expectEqual(@as(usize, 0), chunks.len);
    }
}

test "fixed text token windows are independently bounded after continuation splits" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    for ([_][]const u8{ "unaffordable", "UNAFFORDABLE", "antidisestablishmentarianism", "unbelievably", "encyclopaedia", "normalization" }) |text| {
        for ([_]usize{ 1, 2, 3 }) |target| {
            const chunks = try chunkText(alloc, text, .{ .target_tokens = target, .overlap_tokens = 0 });
            defer alloc.free(chunks);
            var end: usize = 0;
            for (chunks) |chunk| {
                try std.testing.expectEqual(end, chunk.start_char.?);
                try std.testing.expect(chunk.text.?.len > 0);
                try std.testing.expect(try countTokens(alloc, tokenizer, chunk.text.?) <= target);
                end = chunk.end_char.?;
            }
            try std.testing.expectEqual(text.len, end);
        }
    }
    var windows = std.ArrayListUnmanaged(PositionedSection).empty;
    defer windows.deinit(alloc);
    const text = "unaffordable";
    try appendValidatedTokenWindow(alloc, tokenizer, .{ .text = text, .start = 0 }, text.len, 1, &windows);
    var end: usize = 0;
    for (windows.items) |window| {
        try std.testing.expectEqual(end, window.start);
        try std.testing.expect(try countTokens(alloc, tokenizer, window.text) <= 1);
        end = window.start + window.text.len;
    }
    try std.testing.expectEqual(text.len, end);
}

test "fixed text fallback preserves normalized and unknown source spans" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    for ([_][]const u8{ "AbcabcЖ", "HELLOhelloЖ", "NORMALnormalЖ", "AabcabcЖ", "caféCAFÉ", "İstanbulistanbul", "aéæa", "unaffordableЖ", "😀abc", "abc😀def" }) |text| {
        for ([_]usize{ 1, 2, 3 }) |target| {
            const chunks = try chunkText(alloc, text, .{ .target_tokens = target, .overlap_tokens = 0, .max_chunks = 1000 });
            defer alloc.free(chunks);
            var end: usize = 0;
            for (chunks) |chunk| {
                try std.testing.expectEqual(end, chunk.start_char.?);
                try std.testing.expect(chunk.text.?.len > 0);
                try std.testing.expect(std.unicode.utf8ValidateSlice(chunk.text.?));
                try std.testing.expectEqualStrings(text[chunk.start_char.?..chunk.end_char.?], chunk.text.?);
                try std.testing.expect(try countTokens(alloc, tokenizer, chunk.text.?) <= target);
                end = chunk.end_char.?;
            }
            try std.testing.expectEqual(text.len, end);
        }
    }
}

test "fixed text chunker omits tokenizer empty sections" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    for ([_][]const u8{ " ,alpha", "alpha, \t", " ,alpha, \t", " \t, \r" }) |text| {
        const chunks = try chunkText(alloc, text, .{ .target_tokens = 1, .overlap_tokens = 0, .separator = "," });
        defer alloc.free(chunks);
        try std.testing.expectEqual(@as(usize, if (std.mem.indexOf(u8, text, "alpha") != null) 1 else 0), chunks.len);
        for (chunks) |chunk| {
            try std.testing.expect(std.mem.trim(u8, chunk.text.?, " \t\r\n").len > 0);
            try std.testing.expectEqual(@as(usize, 1), try countTokens(alloc, tokenizer, chunk.text.?));
            try std.testing.expectEqualStrings(text[chunk.start_char.?..chunk.end_char.?], chunk.text.?);
        }
    }
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test "fixed text chunker counts unspaced CJK paragraphs per character" {
    const alloc = std.testing.allocator;
    var tokenizer = try HfTokenizer.loadFromBytes(alloc, tokenizer_json);
    defer tokenizer.deinitSelf();
    // #933: before the fix, a paragraph with no ASCII whitespace/punctuation
    // was one giant "word" and became a single [UNK] token regardless of
    // length, so 20 such paragraphs fit in one "256-token" chunk.
    const para = "東京の図書館で本を読みました。今日は晴れています。";
    var text = std.ArrayListUnmanaged(u8).empty;
    defer text.deinit(alloc);
    for (0..20) |i| {
        if (i > 0) try text.appendSlice(alloc, "\n\n");
        try text.appendSlice(alloc, para);
    }
    const chunks = try chunkText(alloc, text.items, .{ .target_tokens = 256, .overlap_tokens = 32, .max_chunks = 1000 });
    defer alloc.free(chunks);
    try std.testing.expect(chunks.len >= 3);
    for (chunks) |chunk| {
        try std.testing.expect(try countTokens(alloc, tokenizer, chunk.text.?) <= 256);
    }
}

test "fixed text minimum content omits page scraps without truncating later passages" {
    const alloc = std.testing.allocator;
    const source = "C-8\n\nreal searchable passage\n\n)\n\nsecond readable passage\n\nC-9";
    const chunks = try chunkText(alloc, source, .{
        .target_tokens = 5,
        .overlap_tokens = 0,
        .min_chars = 16,
        .max_chunks = 2,
    });
    defer types.freeChunks(alloc, chunks);
    try std.testing.expectEqual(@as(usize, 2), chunks.len);
    try std.testing.expect(std.mem.indexOf(u8, chunks[0].text.?, "real searchable passage") != null);
    try std.testing.expect(std.mem.indexOf(u8, chunks[1].text.?, "second readable passage") != null);
    for (chunks, 0..) |chunk, i| {
        try std.testing.expectEqual(@as(u32, @intCast(i)), chunk.id);
        try std.testing.expectEqualStrings(chunk.text.?, source[chunk.start_char.?..chunk.end_char.?]);
    }
    // Filtering every candidate must publish an empty replacement inventory.
    const empty = try chunkText(alloc, "C-8\n\n)\n\n\n", .{ .min_chars = 16 });
    defer types.freeChunks(alloc, empty);
    try std.testing.expectEqual(@as(usize, 0), empty.len);
}

test "fixed text minimum content counts Unicode scalars and ignores whitespace" {
    try std.testing.expect(!hasMinimumContent(" C-8\n\t\u{a0}\u{3000}", 4));
    try std.testing.expect(hasMinimumContent("東京 café", 6));
    try std.testing.expect(!hasMinimumContent("東京 café", 7));
    try std.testing.expect(!hasMinimumContent("\u{2003}\u{202f}\u{85}", 1));
    try std.testing.expect(hasMinimumContent("x", 0));
    const alloc = std.testing.allocator;
    const legacy = try chunkText(alloc, "C-8", .{});
    defer types.freeChunks(alloc, legacy);
    try std.testing.expectEqual(@as(usize, 1), legacy.len);
}

test "fixed text minimum content rejects scraps before allocating a tokenizer" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const alloc = failing.allocator();
    const chunks = try chunkText(alloc, "C-8 \u{3000}\u{3000}\u{3000}\u{3000}\u{3000}", .{ .min_chars = 16 });
    defer types.freeChunks(alloc, chunks);
    try std.testing.expectEqual(@as(usize, 0), chunks.len);
    try std.testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
}

test "fixed text runtime reuses vocabulary and preserves exact usage for rejected scraps" {
    const a = std.testing.allocator;
    var runtime = Runtime{};
    defer runtime.deinit();
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    const cfg = types.FixedTextConfig{ .target_tokens = 128, .min_chars = 16 };
    const rejected = try runtime.chunkText(failing.allocator(), a, std.testing.io, "C-8", cfg);
    defer types.freeChunks(a, rejected);
    try std.testing.expectEqual(@as(usize, 0), rejected.len);
    try std.testing.expect(runtime.tokenizer == null);
    const fallback = try runtime.chunkTextWithUsage(failing.allocator(), a, std.testing.io, "C-8", cfg);
    defer types.freeChunks(a, fallback.chunks);
    try std.testing.expectEqual(@as(usize, 0), fallback.chunks.len);
    try std.testing.expect(fallback.prompt_tokens == null);
    try std.testing.expect(runtime.tokenizer == null);
    try std.testing.expectError(error.OutOfMemory, runtime.chunkTextWithUsage(failing.allocator(), a, std.testing.io, "replace all six gyroscopes", cfg));
    const expected = try countTextTokens(a, "C-8");
    const warm = try runtime.chunkTextWithUsage(a, a, std.testing.io, "C-8", cfg);
    defer types.freeChunks(a, warm.chunks);
    try std.testing.expectEqual(expected, warm.prompt_tokens.?);
    try std.testing.expectEqual(@as(usize, 0), warm.chunks.len);
    for ([_][]const u8{ "C-8", "replace all six gyroscopes", "東京 café" }) |text| {
        const result = try runtime.chunkTextWithUsage(failing.allocator(), a, std.testing.io, text, cfg);
        defer types.freeChunks(a, result.chunks);
        try std.testing.expectEqual(try countTextTokens(a, text), result.prompt_tokens.?);
        const direct = try runtime.chunkText(failing.allocator(), a, std.testing.io, text, cfg);
        defer types.freeChunks(a, direct);
        try std.testing.expectEqual(result.chunks.len, direct.len);
    }
    try std.testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
}

test "fixed text runtime shares lazy vocabulary across concurrent encoders" {
    const Job = struct {
        runtime: *Runtime,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            self.encode() catch |err| {
                self.failure = err;
            };
        }
        fn encode(self: *@This()) !void {
            const a = std.testing.allocator;
            for (0..3) |_| {
                const result = try self.runtime.chunkTextWithUsage(a, a, std.testing.io, "replace all six gyroscopes", .{ .target_tokens = 128, .min_chars = 16 });
                defer types.freeChunks(a, result.chunks);
                try std.testing.expectEqual(@as(usize, 1), result.chunks.len);
                try std.testing.expect(result.prompt_tokens.? > 0);
                try std.testing.expectEqualStrings("replace all six gyroscopes", result.chunks[0].text.?);
            }
        }
    };
    var runtime = Runtime{};
    defer runtime.deinit();
    var jobs = [_]Job{ .{ .runtime = &runtime }, .{ .runtime = &runtime }, .{ .runtime = &runtime }, .{ .runtime = &runtime } };
    var group: std.Io.Group = .init;
    defer group.cancel(std.testing.io);
    for (&jobs) |*job| group.async(std.testing.io, Job.run, .{job});
    try group.await(std.testing.io);
    for (jobs) |job| if (job.failure) |err| return err;
}
