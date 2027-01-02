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

//! Source-scoped speaker timelines. A timeline is a contiguous run of
//! regions from time 0, each holding the set of speakers active in it (a bit
//! per speaker, numbered in order of first appearance). An empty set is
//! silence; several bits are overlapping speech. Per-speaker spans, which
//! may overlap, are derived from the regions.
const std = @import("std");
/// The repository also ships a NeMo-named GGUF; the transformers checkpoint
/// is the supported payload, so the default names it explicitly.
pub const default_model = "nvidia/Nemotron-3-Diarization:safetensors";
pub const algorithm = "antfly-speaker-activity-v2";
pub const max_speakers = 8;
/// Largest `Config.min_silence_ms` a request may ask for.
pub const max_min_silence_ms = 10_000;
pub const max_spans = 65536;
pub const Config = struct {
    model: ?[]const u8 = null,
    model_identity: ?[]const u8 = null,
    max_speakers: u8 = max_speakers,
    /// Pauses within one speaker's speech shorter than this are reported
    /// as speech; null takes the diarizer profile's value, 0 disables the
    /// merge (strict). Part of the configuration's JSON, so analyses made
    /// under different values are cached apart.
    min_silence_ms: ?u32 = null,
    pub fn validate(self: Config) !void {
        if (self.max_speakers == 0 or self.max_speakers > max_speakers) return error.InvalidDiarizationConfig;
        if (self.min_silence_ms) |ms| if (ms > max_min_silence_ms) return error.InvalidDiarizationConfig;
        if (self.model_identity) |identity| {
            var digest: [32]u8 = undefined;
            if (identity.len != 64) return error.InvalidDiarizationConfig;
            _ = std.fmt.hexToBytes(&digest, identity) catch return error.InvalidDiarizationConfig;
        }
        if (self.model) |model| if (model.len == 0 or model.len > 4096) return error.InvalidDiarizationConfig;
    }
    /// The fields in order, with `min_silence_ms` only when set: a
    /// configuration that does not set it keeps the recipe and cache
    /// identities it had before the field existed.
    pub fn jsonStringify(self: Config, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("model");
        try jw.write(self.model);
        try jw.objectField("model_identity");
        try jw.write(self.model_identity);
        try jw.objectField("max_speakers");
        try jw.write(self.max_speakers);
        if (self.min_silence_ms) |ms| {
            try jw.objectField("min_silence_ms");
            try jw.write(ms);
        }
        try jw.endObject();
    }

    /// Bits of the speakers this configuration reports.
    pub fn mask(self: Config) u8 {
        return if (self.max_speakers >= 8) 0xff else (@as(u8, 1) << @intCast(self.max_speakers)) - 1;
    }
};
/// A speaker index serialized as its label, `"SPEAKER_NN"`.
pub const SpeakerId = struct {
    index: u8,

    pub fn label(self: SpeakerId, buf: *[16]u8) []const u8 {
        return std.fmt.bufPrint(buf, "SPEAKER_{d:0>2}", .{self.index}) catch unreachable;
    }

    pub fn parse(text: []const u8) !SpeakerId {
        if (!std.mem.startsWith(u8, text, "SPEAKER_") or text.len < 10 or text.len > 11) return error.InvalidSpeakerLabel;
        for (text[8..]) |digit| if (!std.ascii.isDigit(digit)) return error.InvalidSpeakerLabel;
        const index = std.fmt.parseInt(u8, text[8..], 10) catch return error.InvalidSpeakerLabel;
        if (index >= max_speakers) return error.InvalidSpeakerLabel;
        return .{ .index = index };
    }

    pub fn jsonStringify(self: SpeakerId, writer: anytype) !void {
        var buf: [16]u8 = undefined;
        try writer.write(self.label(&buf));
    }

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !SpeakerId {
        const text = try std.json.innerParse([]const u8, a, source, options);
        return parse(text) catch error.UnexpectedToken;
    }

    pub fn jsonParseFromValue(a: std.mem.Allocator, source: std.json.Value, options: std.json.ParseOptions) !SpeakerId {
        _ = a;
        _ = options;
        if (source != .string) return error.UnexpectedToken;
        return parse(source.string) catch error.UnexpectedToken;
    }
};

/// A set of speakers serialized as an array of labels, preserving speaking-time order.
pub const SpeakerSet = struct {
    bits: u8 = 0,

    // Three bits per index. A zero rank list defaults to ascending ID.
    order: u24 = 0,

    pub fn add(self: *SpeakerSet, index: u3) void {
        const bit = @as(u8, 1) << index;
        if (self.bits & bit != 0) return;
        self.order |= @as(u24, index) << @intCast(@as(u8, @popCount(self.bits)) * 3);
        self.bits |= bit;
    }

    pub fn indices(self: SpeakerSet) [max_speakers]u8 {
        var out: [max_speakers]u8 = @splat(0);
        var bits = self.bits;
        var order = self.order;
        for (out[0..@popCount(bits)]) |*item| {
            const index: u3 = if (self.order == 0) @intCast(@ctz(bits)) else @truncate(order);
            item.* = index;
            bits &= ~(@as(u8, 1) << index);
            order >>= 3;
        }
        return out;
    }

    pub fn jsonStringify(self: SpeakerSet, writer: anytype) !void {
        try writer.beginArray();
        const ids = self.indices();
        for (ids[0..@popCount(self.bits)]) |id| try writer.write(SpeakerId{ .index = id });
        try writer.endArray();
    }

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !SpeakerSet {
        const ids = try std.json.innerParse([]const SpeakerId, a, source, options);
        return fromIds(ids);
    }

    pub fn jsonParseFromValue(a: std.mem.Allocator, source: std.json.Value, options: std.json.ParseOptions) !SpeakerSet {
        const ids = try std.json.innerParseFromValue([]const SpeakerId, a, source, options);
        return fromIds(ids);
    }

    fn fromIds(ids: []const SpeakerId) !SpeakerSet {
        var set: SpeakerSet = .{};
        for (ids) |id| {
            if (id.index >= max_speakers) return error.UnexpectedToken;
            set.add(@intCast(id.index));
        }
        return set;
    }
};

/// One timeline region: the speakers active throughout `[start_ns, end_ns)`.
pub const Span = struct {
    start_ns: i64,
    end_ns: i64,
    speakers: u8 = 0,
    /// Speech of a voice the diarizer had no slot left for is heard here;
    /// it is reported under the labels of `speakers`.
    unseparated: bool = false,

    /// Whether two regions report the same thing (they merge when adjacent).
    pub fn sameState(self: Span, other: Span) bool {
        return self.speakers == other.speakers and self.unseparated == other.unseparated;
    }

    /// The speaker set and the unseparated flag as one stored word: the set
    /// in the low byte, the flag in bit 8. A span without the flag stores
    /// what it stored before the flag existed.
    pub fn stateWord(self: Span) u32 {
        return @as(u32, self.speakers) | (@as(u32, @intFromBool(self.unseparated)) << 8);
    }

    /// Inverse of `stateWord`; null for a word no span stores.
    pub fn fromStateWord(start_ns: i64, end_ns: i64, word: u32) ?Span {
        if (word > 0x1ff) return null;
        return .{ .start_ns = start_ns, .end_ns = end_ns, .speakers = @truncate(word), .unseparated = word & 0x100 != 0 };
    }

    /// The speaker alone in this region, if exactly one.
    pub fn single(self: Span) ?u8 {
        return if (@popCount(self.speakers) == 1) @ctz(self.speakers) else null;
    }
};
/// One continuous stretch of one speaker's speech.
pub const SpeakerSpan = struct { start_ns: i64, end_ns: i64, speaker: SpeakerId };

/// Speakers heard in a range, ordered by speaking time (ties by index).
pub const Heard = struct {
    order: [max_speakers]u8 = undefined,
    count: u8 = 0,
    /// Speaking time per speaker index, in nanoseconds.
    time: [max_speakers]i64 = @splat(0),

    pub fn fromTimes(time: [max_speakers]i64) Heard {
        var out = Heard{ .time = time };
        for (0..max_speakers) |speaker| if (time[speaker] > 0) {
            out.order[out.count] = @intCast(speaker);
            out.count += 1;
        };
        std.sort.insertion(u8, out.order[0..out.count], &time, struct {
            fn longer(totals: *const [max_speakers]i64, a: u8, b: u8) bool {
                if (totals[a] != totals[b]) return totals[a] > totals[b];
                return a < b;
            }
        }.longer);
        return out;
    }

    pub fn speakerSet(self: *const Heard) SpeakerSet {
        var result: SpeakerSet = .{};
        for (self.slice()) |index| result.add(@intCast(index));
        return result;
    }

    pub fn slice(self: *const Heard) []const u8 {
        return self.order[0..self.count];
    }
    /// The one speaker heard, if exactly one.
    pub fn single(self: Heard) ?u8 {
        return if (self.count == 1) self.order[0] else null;
    }
    pub fn mask(self: Heard) u8 {
        var bits: u8 = 0;
        for (self.order[0..self.count]) |speaker| bits |= @as(u8, 1) << @intCast(speaker);
        return bits;
    }
};

/// Read access shared by in-memory and block-backed timelines.
pub fn Queries(comptime Self: type) type {
    return struct {
        /// Index of the first region ending after `start`.
        pub fn first(self: Self, start: i64) usize {
            var lo: usize = 0;
            var hi = self.len();
            while (lo < hi) {
                const mid = lo + (hi - lo) / 2;
                if (self.at(mid).end_ns <= start) lo = mid + 1 else hi = mid;
            }
            return lo;
        }

        /// Everyone who spoke in `[start, end)`, by speaking time.
        pub fn heard(self: Self, start: i64, end: i64) Heard {
            var time: [max_speakers]i64 = @splat(0);
            var i = self.first(start);
            while (i < self.len()) : (i += 1) {
                const span = self.at(i);
                if (span.start_ns >= end) break;
                const overlap = @min(end, span.end_ns) - @max(start, span.start_ns);
                if (overlap <= 0) continue;
                var bits = span.speakers;
                while (bits != 0) : (bits &= bits - 1) time[@ctz(bits)] += overlap;
            }
            return Heard.fromTimes(time);
        }

        /// The one speaker heard in `[start, end)`, if exactly one.
        pub fn label(self: Self, start: i64, end: i64) ?u8 {
            if (start >= end) return null;
            return self.heard(start, end).single();
        }

        /// End of the turn containing `start`, capped at `end`: the start of
        /// the first later region whose (non-empty) speaker set differs from
        /// the last non-empty set at or after `start`. Silence is not a turn;
        /// a change across a pause is placed at the middle of the pause.
        pub fn turnEnd(self: Self, start: i64, end: i64) i64 {
            var i = self.first(start);
            var current: u8 = 0;
            var silence_start: ?i64 = null;
            while (i < self.len()) : (i += 1) {
                const span = self.at(i);
                if (span.start_ns >= end) break;
                if (span.speakers == 0) {
                    if (silence_start == null) silence_start = @max(start, span.start_ns);
                    continue;
                }
                if (current != 0 and span.speakers != current) {
                    const cut = if (silence_start) |gap| gap + @divFloor(span.start_ns - gap, 2) else span.start_ns;
                    return @min(end, @max(cut, start + 1));
                }
                current = span.speakers;
                silence_start = null;
            }
            return end;
        }

        /// Per-speaker spans in `[start, end)`, ordered by start then
        /// speaker, restricted to the speakers in `visible`.
        pub fn speakerSpans(self: Self, a: std.mem.Allocator, start: i64, end: i64, visible: u8) ![]SpeakerSpan {
            var out: std.ArrayList(SpeakerSpan) = .empty;
            errdefer out.deinit(a);
            var open: [max_speakers]?i64 = @splat(null);
            var i = self.first(start);
            var cursor = start;
            while (i < self.len()) : (i += 1) {
                const span = self.at(i);
                if (span.start_ns >= end) break;
                const lo = @max(start, span.start_ns);
                const hi = @min(end, span.end_ns);
                for (0..max_speakers) |speaker| {
                    const active = (span.speakers & visible) & (@as(u8, 1) << @intCast(speaker)) != 0;
                    if (active and open[speaker] == null) open[speaker] = lo;
                    if (!active) if (open[speaker]) |from| {
                        try out.append(a, .{ .start_ns = from, .end_ns = lo, .speaker = .{ .index = @intCast(speaker) } });
                        open[speaker] = null;
                    };
                }
                cursor = hi;
            }
            for (open, 0..) |maybe, speaker| if (maybe) |from| {
                try out.append(a, .{ .start_ns = from, .end_ns = cursor, .speaker = .{ .index = @intCast(speaker) } });
            };
            std.mem.sort(SpeakerSpan, out.items, {}, struct {
                fn less(_: void, x: SpeakerSpan, y: SpeakerSpan) bool {
                    if (x.start_ns != y.start_ns) return x.start_ns < y.start_ns;
                    return x.speaker.index < y.speaker.index;
                }
            }.less);
            return out.toOwnedSlice(a);
        }
    };
}

pub const Timeline = struct {
    spans: std.ArrayList(Span) = .empty,
    const Q = Queries(Timeline);
    pub const first = Q.first;
    pub const heard = Q.heard;
    pub const label = Q.label;
    pub const turnEnd = Q.turnEnd;
    pub const speakerSpans = Q.speakerSpans;

    pub fn deinit(self: *Timeline, a: std.mem.Allocator) void {
        self.spans.deinit(a);
    }
    pub fn len(self: Timeline) usize {
        return self.spans.items.len;
    }
    pub fn at(self: Timeline, i: usize) Span {
        return self.spans.items[i];
    }
    /// Append a contiguous region; equal adjacent sets merge.
    pub fn append(self: *Timeline, a: std.mem.Allocator, span: Span) !void {
        if (span.start_ns < 0 or span.end_ns <= span.start_ns) return error.InvalidSpeakerTimeline;
        if (self.spans.items.len != 0) {
            const last = &self.spans.items[self.spans.items.len - 1];
            if (last.end_ns != span.start_ns) return error.InvalidSpeakerTimeline;
            if (last.sameState(span)) {
                last.end_ns = span.end_ns;
                return;
            }
        } else if (span.start_ns != 0) return error.InvalidSpeakerTimeline;
        if (self.spans.items.len >= max_spans) return error.SpeakerTimelineTooLarge;
        try self.spans.append(a, span);
    }
};

test "speaker timeline reports overlap, turn ends across pauses and per-speaker spans" {
    const a = std.testing.allocator;
    var timeline = Timeline{};
    defer timeline.deinit(a);
    // 0: speaker 0, 10-20: silence, 20-30: speakers 0 and 1, 30-40: speaker 1.
    try timeline.append(a, .{ .start_ns = 0, .end_ns = 5, .speakers = 0b01 });
    try timeline.append(a, .{ .start_ns = 5, .end_ns = 10, .speakers = 0b01 });
    try timeline.append(a, .{ .start_ns = 10, .end_ns = 20, .speakers = 0 });
    try timeline.append(a, .{ .start_ns = 20, .end_ns = 30, .speakers = 0b11 });
    try timeline.append(a, .{ .start_ns = 30, .end_ns = 40, .speakers = 0b10 });
    try std.testing.expectEqual(@as(usize, 4), timeline.len());
    try std.testing.expectEqual(@as(?u8, 0), timeline.label(0, 15));
    try std.testing.expectEqual(@as(?u8, null), timeline.label(0, 40));
    const all = timeline.heard(0, 40);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1 }, all.slice());
    // Speaker 0 then the overlap: the cut sits in the middle of the pause.
    try std.testing.expectEqual(@as(i64, 15), timeline.turnEnd(0, 40));
    try std.testing.expectEqual(@as(i64, 30), timeline.turnEnd(20, 40));
    const spans = try timeline.speakerSpans(a, 0, 40, 0xff);
    defer a.free(spans);
    try std.testing.expectEqualSlices(SpeakerSpan, &.{
        .{ .start_ns = 0, .end_ns = 10, .speaker = .{ .index = 0 } },
        .{ .start_ns = 20, .end_ns = 30, .speaker = .{ .index = 0 } },
        .{ .start_ns = 20, .end_ns = 40, .speaker = .{ .index = 1 } },
    }, spans);
    const visible = try timeline.speakerSpans(a, 25, 40, 0b01);
    defer a.free(visible);
    try std.testing.expectEqualSlices(SpeakerSpan, &.{.{ .start_ns = 25, .end_ns = 30, .speaker = .{ .index = 0 } }}, visible);
    const json = try std.json.Stringify.valueAlloc(a, visible, .{});
    defer a.free(json);
    try std.testing.expectEqualStrings("[{\"start_ns\":25,\"end_ns\":30,\"speaker\":\"SPEAKER_00\"}]", json);
    const parsed = try std.json.parseFromSlice([]SpeakerSpan, a, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u8, 0), parsed.value[0].speaker.index);
    const set_json = try std.json.Stringify.valueAlloc(a, SpeakerSet{ .bits = 0b101 }, .{});
    defer a.free(set_json);
    try std.testing.expectEqualStrings("[\"SPEAKER_00\",\"SPEAKER_02\"]", set_json);
}

test "speaker timelines bound retained regions and validate configuration" {
    var timeline = Timeline{};
    defer timeline.deinit(std.testing.allocator);
    for (0..max_spans) |i| try timeline.append(std.testing.allocator, .{ .start_ns = @intCast(i), .end_ns = @intCast(i + 1), .speakers = @intCast(i % 2) });
    try std.testing.expectError(error.SpeakerTimelineTooLarge, timeline.append(std.testing.allocator, .{ .start_ns = max_spans, .end_ns = max_spans + 1, .speakers = 0 }));
    try std.testing.expectError(error.InvalidDiarizationConfig, (Config{ .max_speakers = 9 }).validate());
    try std.testing.expectEqual(@as(u8, 0b111), (Config{ .max_speakers = 3 }).mask());
}

test "media speaker labels must fit the source speaker mask" {
    try std.testing.expectEqual(7, (try SpeakerId.parse("SPEAKER_07")).index);
    for ([_][]const u8{ "SPEAKER_08", "SPEAKER_255", "SPEAKER_+1", "SPEAKER_0_1" }) |bad| {
        try std.testing.expectError(error.InvalidSpeakerLabel, SpeakerId.parse(bad));
    }
    try std.testing.expectError(error.UnexpectedToken, std.json.parseFromSlice(SpeakerId, std.testing.allocator, "\"SPEAKER_08\"", .{}));
}

test "diarization coordinates preserve descending speaking time through JSON" {
    const a = std.testing.allocator;
    const heard = Heard.fromTimes(.{ 100, 0, 250, 0, 0, 0, 0, 250 });
    const json = try std.json.Stringify.valueAlloc(a, heard.speakerSet(), .{});
    defer a.free(json);
    try std.testing.expectEqualStrings("[\"SPEAKER_02\",\"SPEAKER_07\",\"SPEAKER_00\"]", json);
    var parsed = try std.json.parseFromSlice(SpeakerSet, a, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(heard.speakerSet(), parsed.value);
}

test "diarization configuration identity names the pause merge only when it is set" {
    const a = std.testing.allocator;
    const plain = try std.json.Stringify.valueAlloc(a, Config{}, .{});
    defer a.free(plain);
    try std.testing.expectEqualStrings("{\"model\":null,\"model_identity\":null,\"max_speakers\":8}", plain);
    const strict = try std.json.Stringify.valueAlloc(a, Config{ .min_silence_ms = 0 }, .{});
    defer a.free(strict);
    try std.testing.expectEqualStrings("{\"model\":null,\"model_identity\":null,\"max_speakers\":8,\"min_silence_ms\":0}", strict);
    const parsed = try std.json.parseFromSlice(Config, a, strict, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(?u32, 0), parsed.value.min_silence_ms);
    try std.testing.expectError(error.InvalidDiarizationConfig, (Config{ .min_silence_ms = max_min_silence_ms + 1 }).validate());
}
