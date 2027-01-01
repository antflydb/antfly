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
const stable_sort = @import("../../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
pub const Config = struct { output_name: []const u8 };
pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Config) {
    var parsed = try record_reader.parseFromSlice(Config, a, bytes, .{});
    errdefer parsed.deinit();
    if (parsed.value.output_name.len == 0 or parsed.value.output_name.len > 128) return error.InvalidAssetProducerConfig;
    return parsed;
}

const shared = @import("inference_chunker").outputs;
pub const Result = shared.Result;
pub const Row = shared.Row;
pub const Projection = shared.Projection;
pub const TranscriptSpan = shared.TranscriptSpan;
pub const project = shared.project;

test "model aware media transcript assets retain UTF8 offsets source clocks and local speaker scopes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const base = Result{ .name = "speech", .kind = .transcribe, .required = true, .model = "whisper", .model_identity = "identity", .model_revision = "revision", .recipe_id = "recipe", .status = .complete };
    var first = base;
    first.spans = &.{.{ .text = "世界", .start_ns = 10, .end_ns = 20, .speaker = .{ .index = 0 } }};
    var second = base;
    second.sub_index = 1;
    second.spans = &.{.{ .text = "hello", .start_ns = 30, .end_ns = 40, .speaker = .{ .index = 0 } }};
    var optional = base;
    optional.required = false;
    optional.status = .failed;
    optional.terminal = true;
    const projected = try project(arena.allocator(), &.{ .{ .chunk_id = 4, .outputs = &.{ first, second } }, .{ .chunk_id = 5, .outputs = &.{optional} } });
    try std.testing.expectEqualStrings("世界 hello", projected.text);
    try std.testing.expectEqual(@as(u32, 7), projected.transcript_spans[1].char_start);
    try std.testing.expectEqual(@as(i64, 30), projected.transcript_spans[1].start_ns);
    try std.testing.expectEqual(@as(u32, 4), projected.transcript_spans[1].parent_ordinal);
    try std.testing.expectEqual(@as(u32, 1), projected.transcript_spans[1].sub_index);
    try std.testing.expect(projected.status == .degraded);
    try std.testing.expectEqual(@as(u64, 1), projected.complete_chunks);
    try std.testing.expectEqual(@as(u64, 1), projected.terminal_chunks);
}

/// Text cuts keep whole phrase clocks. A partial phrase has the original
/// timing envelope; we never invent word timing by interpolating bytes.
pub fn stampTranscriptChunks(a: std.mem.Allocator, chunks: []@import("../../../chunking/chunk.zig").Chunk, raw: []const u8, source_name: []const u8) !void {
    return stampTranscriptChunksImpl(a, chunks, raw, source_name, true);
}
// The full-scan mode provides an output-equivalent benchmark baseline. Both
// paths retain the same validation, phrase clocks and output serialization.
fn stampTranscriptChunksImpl(a: std.mem.Allocator, chunks: []@import("../../../chunking/chunk.zig").Chunk, raw: []const u8, source_name: []const u8, comptime use_sweep: bool) !void {
    var asset = try record_reader.parseFromSlice(struct { text: []const u8, source_artifact_name: []const u8 = "", transcript_spans: []const TranscriptSpan }, a, raw, .{ .ignore_unknown_fields = true });
    defer asset.deinit();
    // Generated offsets are ordered. Imported/unordered spans or cuts retain
    // the general path; do not assume an ordering that was never validated.
    var ordered = use_sweep;
    for (asset.value.transcript_spans, 0..) |phrase, i| {
        if (phrase.char_start > phrase.char_end or phrase.char_end > asset.value.text.len or phrase.start_ns < 0 or phrase.end_ns < phrase.start_ns) return error.InvalidTranscriptCoordinates;
        if (i > 0) {
            const previous = asset.value.transcript_spans[i - 1];
            ordered = ordered and previous.char_start <= phrase.char_start and previous.char_end <= phrase.char_end;
        }
    }
    for (chunks, 0..) |chunk, i| if (i > 0) {
        ordered = ordered and (chunks[i - 1].start_offset orelse return error.InvalidTranscriptCoordinates) <= (chunk.start_offset orelse return error.InvalidTranscriptCoordinates);
    };
    var cursor: usize = 0;
    for (chunks) |*chunk| {
        const first = chunk.start_offset orelse return error.InvalidTranscriptCoordinates;
        const last = chunk.end_offset orelse return error.InvalidTranscriptCoordinates;
        if (first > last or last > asset.value.text.len) return error.InvalidTranscriptCoordinates;
        var spans = std.ArrayList(TranscriptSpan).empty;
        defer spans.deinit(a);
        var start: ?i64 = null;
        var end: i64 = 0;
        if (ordered) while (cursor < asset.value.transcript_spans.len and asset.value.transcript_spans[cursor].char_end <= first) {
            cursor += 1;
        };
        for (asset.value.transcript_spans[if (ordered) cursor else 0..]) |phrase| {
            if (ordered and phrase.char_start >= last) break;
            if (phrase.char_end <= first or phrase.char_start >= last) continue;
            if (phrase.char_start > phrase.char_end or phrase.char_end > asset.value.text.len or phrase.start_ns < 0 or phrase.end_ns < phrase.start_ns) return error.InvalidTranscriptCoordinates;
            var local = phrase;
            local.char_start = @max(first, phrase.char_start) - first;
            local.char_end = @min(last, phrase.char_end) - first;
            try spans.append(a, local);
            start = @min(start orelse phrase.start_ns, phrase.start_ns);
            end = @max(end, phrase.end_ns);
        }
        if (start) |begin| {
            chunk.start_time_ms = @as(f32, @floatFromInt(begin)) / std.time.ns_per_ms;
            chunk.end_time_ms = @as(f32, @floatFromInt(end)) / std.time.ns_per_ms;
            chunk.media_spans_json = try std.json.Stringify.valueAlloc(a, .{ .source_artifact_name = source_name, .media_chunk_artifact_name = asset.value.source_artifact_name, .start_ns = begin, .end_ns = end, .transcript_spans = spans.items }, .{ .emit_null_optional_fields = false });
            // A gap containing text or an unlabelled phrase prevents
            // attributing the entire chunk to a single speaker.
            var heard: @import("speaker_times.zig").Times = .{};
            var covered: usize = 0;
            var complete = true;
            if (!ordered) stable_sort.sort(TranscriptSpan, spans.items, {}, struct {
                fn before(_: void, left: TranscriptSpan, right: TranscriptSpan) bool {
                    return left.char_start < right.char_start;
                }
            }.before);
            const text = asset.value.text[first..last];
            for (spans.items) |span| {
                if (span.char_start > covered and std.mem.trim(u8, text[covered..span.char_start], " \r\n\t").len != 0) complete = false;
                covered = @max(covered, span.char_end);
                var bits: u8 = if (span.speakers) |set| set.bits else 0;
                if (span.speaker) |id| bits |= @as(u8, 1) << @intCast(id.index);
                if (bits == 0) complete = false;
                heard.add(bits, @intCast(span.end_ns - span.start_ns));
            }
            if (std.mem.trim(u8, text[covered..], " \r\n\t").len != 0) complete = false;
            try heard.stamp(a, chunk, complete);
        }
    }
}

test "model aware media transcript rechunking preserves exact phrase clocks and local parent scopes" {
    const chunker = @import("chunker.zig");
    const a = std.testing.allocator;
    const chunks = try chunker.chunkText(a, "hello 世界", 7, 0);
    defer chunker.freeChunks(a, chunks);
    try stampTranscriptChunks(a, chunks, "{\"text\":\"hello 世界\",\"source_artifact_name\":\"clips\",\"transcript_spans\":[{\"char_start\":0,\"char_end\":12,\"start_ns\":123,\"end_ns\":999,\"parent_ordinal\":4,\"sub_index\":1,\"speaker\":\"SPEAKER_00\"}]}", "transcript");
    try std.testing.expectEqual(@as(usize, 2), chunks.len);
    for (chunks) |chunk| {
        var media = try std.json.parseFromSlice(struct { start_ns: i64, end_ns: i64, transcript_spans: []const TranscriptSpan }, a, chunk.media_spans_json.?, .{ .ignore_unknown_fields = true });
        defer media.deinit();
        try std.testing.expectEqual(@as(i64, 123), media.value.start_ns);
        try std.testing.expectEqual(@as(i64, 999), media.value.end_ns);
        try std.testing.expectEqual(@as(u32, 4), media.value.transcript_spans[0].parent_ordinal);
        try std.testing.expectEqual(@as(u32, 1), media.value.transcript_spans[0].sub_index);
    }
}

/// One page of parsed output results is live at a time. The final bounded JSON
/// buffer can pass to atomic publication without rebuilding a document-wide
/// result graph containing copied vectors, labels, and transcript payloads.
pub const PageCollector = struct {
    a: std.mem.Allocator,
    rows: std.ArrayList(u8) = .empty,
    text: std.ArrayList(u8) = .empty,
    spans: std.ArrayList(TranscriptSpan) = .empty,
    count: usize = 0,
    complete: u64 = 0,
    failed: u64 = 0,
    terminal: u64 = 0,
    status: @FieldType(Projection, "status") = .complete,
    pub fn deinit(self: *@This()) void {
        self.rows.deinit(self.a);
        self.text.deinit(self.a);
        self.spans.deinit(self.a);
    }
    pub fn append(self: *@This(), rows: []const Row) !void {
        var arena = std.heap.ArenaAllocator.init(self.a);
        defer arena.deinit();
        const projection = try project(arena.allocator(), rows);
        const separator: usize = @intFromBool(self.text.items.len != 0 and projection.text.len != 0);
        const base = self.text.items.len + separator;
        if (separator != 0) try self.text.append(self.a, ' ');
        try self.text.appendSlice(self.a, projection.text);
        for (projection.transcript_spans) |span| {
            var shifted = span;
            shifted.char_start = std.math.cast(u32, base + span.char_start) orelse return error.ResourceLimitExceeded;
            shifted.char_end = std.math.cast(u32, base + span.char_end) orelse return error.ResourceLimitExceeded;
            try self.spans.append(self.a, shifted);
        }
        for (rows) |row| {
            if (row.chunk_id != self.count) return error.InvalidChunkOutput;
            const encoded = try std.json.Stringify.valueAlloc(self.a, row, .{ .emit_null_optional_fields = false });
            defer self.a.free(encoded);
            if (self.rows.items.len + encoded.len + self.text.items.len + self.spans.items.len * @sizeOf(TranscriptSpan) > 16 * 1024 * 1024) return error.ResourceLimitExceeded;
            if (self.count != 0) try self.rows.append(self.a, ',');
            try self.rows.appendSlice(self.a, encoded);
            self.count += 1;
        }
        self.complete += projection.complete_chunks;
        self.failed += projection.failed_chunks;
        self.terminal += projection.terminal_chunks;
        if (projection.status == .failed or (projection.status == .degraded and self.status == .complete)) self.status = projection.status;
    }
    pub const RawRows = struct {
        bytes: []const u8,
        pub fn jsonStringify(self: @This(), writer: anytype) !void {
            try writer.print("[{s}]", .{self.bytes});
        }
    };
    pub fn rawRows(self: *const @This()) RawRows {
        return .{ .bytes = self.rows.items };
    }
};

test "model aware media page collector matches whole projection and preserves UTF8 offsets" {
    const a = std.testing.allocator;
    var collector = PageCollector{ .a = a };
    defer collector.deinit();
    const result = Result{ .name = "speech", .kind = .transcribe, .required = true, .model = "model", .model_identity = "identity", .model_revision = "revision", .recipe_id = "recipe", .status = .complete, .spans = &.{.{ .text = "世界", .start_ns = 10, .end_ns = 20 }} };
    const rows = [_]Row{ .{ .chunk_id = 0, .outputs = &.{result} }, .{ .chunk_id = 1, .outputs = &.{result} } };
    try collector.append(rows[0..1]);
    try collector.append(rows[1..2]);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const expected = try project(arena.allocator(), &rows);
    try std.testing.expectEqualStrings(expected.text, collector.text.items);
    try std.testing.expectEqualDeep(expected.transcript_spans, collector.spans.items);
    try std.testing.expectEqual(expected.complete_chunks, collector.complete);
    const encoded = try std.json.Stringify.valueAlloc(a, .{ .chunks = collector.rawRows() }, .{});
    defer a.free(encoded);
    var parsed = try std.json.parseFromSlice(struct { chunks: []const Row }, a, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed.value.chunks.len);
}

test "model aware media transcript stamping preserves overlaps and unordered UTF8 cuts" {
    const a = std.testing.allocator;
    const Chunk = @import("../../../chunking/chunk.zig").Chunk;
    for (0..4) |mode| {
        var spans = [_]TranscriptSpan{
            .{ .char_start = 0, .char_end = 5, .start_ns = 10, .end_ns = 20, .parent_ordinal = 0, .sub_index = 0, .speaker = .{ .index = 1 } },
            .{ .char_start = 6, .char_end = 12, .start_ns = 30, .end_ns = 40, .parent_ordinal = 1, .sub_index = 1, .speaker = .{ .index = 0 } },
        };
        if (mode & 1 != 0) std.mem.swap(TranscriptSpan, &spans[0], &spans[1]);
        const raw = try std.json.Stringify.valueAlloc(a, .{ .text = "hello 世界", .transcript_spans = spans }, .{});
        defer a.free(raw);
        var chunks = [_]Chunk{ .{ .chunk_id = 0, .start_offset = 0, .end_offset = 6 }, .{ .chunk_id = 1, .start_offset = 3, .end_offset = 12 } };
        defer for (&chunks) |*chunk| chunk.deinit(a);
        if (mode & 2 != 0) std.mem.swap(Chunk, &chunks[0], &chunks[1]);
        try stampTranscriptChunks(a, &chunks, raw, "speech");
        for (chunks) |chunk| {
            var media = try std.json.parseFromSlice(struct { start_ns: i64, end_ns: i64, transcript_spans: []const TranscriptSpan }, a, chunk.media_spans_json.?, .{ .ignore_unknown_fields = true });
            defer media.deinit();
            try std.testing.expectEqual(@as(i64, 10), media.value.start_ns);
            try std.testing.expectEqual(@as(i64, if (chunk.chunk_id == 0) 20 else 40), media.value.end_ns);
            try std.testing.expectEqual(@as(usize, if (chunk.chunk_id == 0) 1 else 2), media.value.transcript_spans.len);
            for (media.value.transcript_spans) |span| {
                if (span.parent_ordinal == 1) {
                    try std.testing.expectEqual(@as(u32, 3), span.char_start);
                    try std.testing.expectEqual(@as(u32, 9), span.char_end);
                    try std.testing.expectEqual(@as(i64, 30), span.start_ns);
                    try std.testing.expectEqual(@as(u32, 1), span.sub_index);
                } else {
                    try std.testing.expectEqual(@as(u32, 0), span.char_start);
                    try std.testing.expectEqual(@as(u32, if (chunk.chunk_id == 0) 5 else 2), span.char_end);
                    try std.testing.expectEqual(@as(u8, 1), span.speaker.?.index);
                }
            }
        }
    }
}

test "benchmark transcript span stamping full scan and ordered sweep" {
    const a = std.heap.smp_allocator;
    const Chunk = @import("../../../chunking/chunk.zig").Chunk;
    const n = 30000;
    const text = try a.alloc(u8, n * 2);
    defer a.free(text);
    @memset(text, 'a');
    const spans = try a.alloc(TranscriptSpan, n);
    defer a.free(spans);
    for (spans, 0..) |*span, i| span.* = .{ .char_start = @intCast(i * 2), .char_end = @intCast(i * 2 + 1), .start_ns = @intCast(i * 100), .end_ns = @intCast(i * 100 + 50), .parent_ordinal = @intCast(i), .sub_index = 0 };
    const raw = try std.json.Stringify.valueAlloc(a, .{ .text = text, .transcript_spans = spans }, .{});
    defer a.free(raw);
    var times: [2]i128 = undefined;
    var previous: ?[]Chunk = null;
    defer if (previous) |chunks| {
        for (chunks) |*chunk| chunk.deinit(a);
        a.free(chunks);
    };
    for (0..2) |mode| {
        const chunks = try a.alloc(Chunk, n);
        defer if (mode == 1) {
            for (chunks) |*chunk| chunk.deinit(a);
            a.free(chunks);
        };
        for (chunks, 0..) |*chunk, i| chunk.* = .{ .chunk_id = @intCast(i), .start_offset = @intCast(i * 2), .end_offset = @intCast(i * 2 + 2) };
        const start = std.Io.Clock.awake.now(std.testing.io).toNanoseconds();
        if (mode == 0) try stampTranscriptChunksImpl(a, chunks, raw, "speech", false) else try stampTranscriptChunks(a, chunks, raw, "speech");
        times[mode] = std.Io.Clock.awake.now(std.testing.io).toNanoseconds() - start;
        if (mode == 0) previous = chunks else for (previous.?, chunks) |old, new| try std.testing.expectEqualStrings(old.media_spans_json.?, new.media_spans_json.?);
    }
    std.debug.print("transcript chunks={d} spans={d} full_scan_ns={d} sweep_ns={d} equal_outputs=true\n", .{ n, n, times[0], times[1] });
}

test "model aware media transcript gaps prevent exclusive speaker attribution" {
    const a = std.testing.allocator;
    var chunks = [_]@import("../../../chunking/chunk.zig").Chunk{.{ .chunk_id = 0, .start_offset = 0, .end_offset = 7 }};
    defer chunks[0].deinit(a);
    try stampTranscriptChunks(a, &chunks,
        \\{"text":"one two","transcript_spans":[{"char_start":0,"char_end":3,"start_ns":0,"end_ns":100,"parent_ordinal":0,"sub_index":0,"speaker":"SPEAKER_02"}]}
    , "transcript");
    try std.testing.expectEqual(4, chunks[0].speakers);
    try std.testing.expect(chunks[0].speaker_index == null);
}
