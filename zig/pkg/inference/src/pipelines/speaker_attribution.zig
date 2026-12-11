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

//! Speaker attribution of transcript phrases from a speaker timeline
//! (contiguous regions of active speakers, `inference_chunker.diarization`).
//!
//! Every word goes to the speaker heard longest during the word's own time
//! span. A single word attributed differently from both neighbours is
//! treated as timing jitter. A phrase whose words change speaker is split at
//! the change, so each returned segment has one dominant `speaker_index`;
//! `speakers` additionally marks every speaker heard during the segment
//! (overlapping speech).

const std = @import("std");
const long_transcription = @import("long_transcription.zig");
const timeline_mod = @import("inference_chunker").diarization;

pub const Options = struct {
    /// Split phrases at word-level speaker changes. Source reading keeps the
    /// recognizer's phrase boundaries and labels each phrase as a whole.
    split_words: bool = true,
    /// A speaker counts as present in a segment when heard for at least this
    /// long, or for the whole of a shorter segment.
    min_presence_ms: u64 = 200,
    /// Words in silence look this far either side for the nearest speech.
    search_ms: u64 = 1000,
    /// Renumber speakers by first appearance in the transcript. Off when the
    /// timeline's source-scoped numbering must be kept.
    renumber: bool = true,
};

fn ns(ms: u64) i64 {
    return @intCast(@min(ms, std.math.maxInt(i64) / std.time.ns_per_ms) * std.time.ns_per_ms);
}

/// Speaker heard longest in `[start_ms, end_ms)`, widening by 250 ms steps
/// up to `search_ms` when nobody spoke there.
pub fn dominant(timeline: anytype, start_ms: u64, end_ms: u64, search_ms: u64) ?u8 {
    var widen: u64 = 0;
    while (true) : (widen += 250) {
        const heard = timeline.heard(ns(start_ms -| widen), ns(@max(end_ms, start_ms + 1) + widen));
        if (heard.count != 0) return heard.order[0];
        if (widen >= search_ms) return null;
    }
}

/// Bit per speaker heard for at least `min_ms` (or the whole span when
/// shorter) in `[start_ms, end_ms)`.
pub fn present(timeline: anytype, start_ms: u64, end_ms: u64, min_ms: u64) u8 {
    const span = @max(end_ms, start_ms + 1) - start_ms;
    const needed = ns(@min(min_ms, span));
    const heard = timeline.heard(ns(start_ms), ns(start_ms + span));
    var mask: u8 = 0;
    for (heard.slice()) |speaker| {
        if (heard.time[speaker] >= needed) mask |= @as(u8, 1) << @intCast(speaker);
    }
    return mask;
}

fn sameLabel(a: ?u8, b: ?u8) bool {
    if (a) |left| {
        const right = b orelse return false;
        return left == right;
    }
    return b == null;
}

/// Speaker-attributed copies of `segments`. Speakers are renumbered by
/// first appearance in the transcript, so labels are dense. Caller owns the
/// result (free with `long_transcription.freeSegments`).
pub fn attributeSegmentsAlloc(allocator: std.mem.Allocator, timeline: anytype, segments: []const long_transcription.Segment, options: Options) ![]long_transcription.Segment {
    var out: std.ArrayListUnmanaged(long_transcription.Segment) = .empty;
    errdefer {
        for (out.items) |segment| freeSegment(allocator, segment);
        out.deinit(allocator);
    }
    var word_labels: std.ArrayListUnmanaged(?u8) = .empty;
    defer word_labels.deinit(allocator);
    for (segments) |segment| {
        if (!options.split_words or segment.words.len == 0) {
            var copy = try dupeSegment(allocator, segment, segment.words, segment.start_ms, segment.end_ms);
            errdefer freeSegment(allocator, copy);
            copy.speaker_index = dominant(timeline, segment.start_ms, segment.end_ms, options.search_ms);
            copy.speakers = present(timeline, segment.start_ms, segment.end_ms, options.min_presence_ms);
            try out.append(allocator, copy);
            continue;
        }
        word_labels.clearRetainingCapacity();
        for (segment.words) |word| try word_labels.append(allocator, dominant(timeline, word.start_ms, word.end_ms, options.search_ms));
        const labels = word_labels.items;
        if (labels.len >= 3) {
            for (1..labels.len - 1) |i| {
                if (sameLabel(labels[i - 1], labels[i + 1]) and !sameLabel(labels[i], labels[i - 1])) labels[i] = labels[i - 1];
            }
        }
        var run_start: usize = 0;
        while (run_start < labels.len) {
            var run_end = run_start + 1;
            while (run_end < labels.len and sameLabel(labels[run_end], labels[run_start])) run_end += 1;
            const words = segment.words[run_start..run_end];
            const start_ms = if (run_start == 0) segment.start_ms else words[0].start_ms;
            const end_ms = if (run_end == labels.len) segment.end_ms else words[words.len - 1].end_ms;
            var piece = try dupeSegment(allocator, segment, words, start_ms, end_ms);
            errdefer freeSegment(allocator, piece);
            piece.speaker_index = labels[run_start];
            piece.speakers = present(timeline, start_ms, end_ms, options.min_presence_ms);
            try out.append(allocator, piece);
            run_start = run_end;
        }
    }
    if (options.renumber) renumber(out.items);
    return out.toOwnedSlice(allocator);
}

/// Number attributed speakers by first appearance; `speakers` masks are
/// remapped too, and speakers never attributed a phrase keep their own
/// later numbers.
fn renumber(segments: []long_transcription.Segment) void {
    var map: [8]?u8 = @splat(null);
    var next: u8 = 0;
    for (segments) |segment| if (segment.speaker_index) |index| {
        if (map[index] == null) {
            map[index] = next;
            next += 1;
        }
    };
    for (segments) |segment| {
        var mask = segment.speakers;
        while (mask != 0) : (mask &= mask - 1) {
            const index = @ctz(mask);
            if (map[index] == null) {
                map[index] = next;
                next += 1;
            }
        }
    }
    for (segments) |*segment| {
        if (segment.speaker_index) |index| segment.speaker_index = map[index];
        var remapped: u8 = 0;
        var mask = segment.speakers;
        while (mask != 0) : (mask &= mask - 1) remapped |= @as(u8, 1) << @intCast(map[@ctz(mask)].?);
        segment.speakers = remapped;
    }
}

/// Copies `words` of `segment` into a new segment; the text is the phrase
/// text when all words are kept, else the words joined with spaces.
fn dupeSegment(allocator: std.mem.Allocator, segment: long_transcription.Segment, words: []const long_transcription.Word, start_ms: u64, end_ms: u64) !long_transcription.Segment {
    const text = if (words.len == segment.words.len)
        try allocator.dupe(u8, segment.text)
    else blk: {
        var joined: std.ArrayListUnmanaged(u8) = .empty;
        errdefer joined.deinit(allocator);
        for (words, 0..) |word, i| {
            if (i > 0) try joined.append(allocator, ' ');
            try joined.appendSlice(allocator, std.mem.trim(u8, word.word, " "));
        }
        break :blk try joined.toOwnedSlice(allocator);
    };
    errdefer allocator.free(text);
    const owned_words = try allocator.alloc(long_transcription.Word, words.len);
    var filled: usize = 0;
    errdefer {
        for (owned_words[0..filled]) |word| allocator.free(word.word);
        allocator.free(owned_words);
    }
    for (words, owned_words) |src, *dst| {
        dst.* = .{ .word = try allocator.dupe(u8, src.word), .start_ms = src.start_ms, .end_ms = src.end_ms };
        filled += 1;
    }
    return .{ .text = text, .granularity = segment.granularity, .start_ms = start_ms, .end_ms = end_ms, .words = owned_words };
}

fn freeSegment(allocator: std.mem.Allocator, segment: long_transcription.Segment) void {
    allocator.free(segment.text);
    for (segment.words) |word| allocator.free(word.word);
    allocator.free(segment.words);
}

/// `SPEAKER_00`-style label with static storage, for responses that borrow
/// strings.
pub fn speakerLabel(index: u8) []const u8 {
    const labels = comptime blk: {
        @setEvalBranchQuota(200_000);
        var out: [256][]const u8 = undefined;
        for (&out, 0..) |*label, i| label.* = std.fmt.comptimePrint("SPEAKER_{d:0>2}", .{i});
        break :blk out;
    };
    return labels[index];
}

fn testTimeline(a: std.mem.Allocator, regions: []const timeline_mod.Span) !timeline_mod.Timeline {
    var timeline = timeline_mod.Timeline{};
    errdefer timeline.deinit(a);
    for (regions) |region| try timeline.append(a, region);
    return timeline;
}

const ms_ns = std.time.ns_per_ms;

test "phrases split where the speaking voice changes and overlap is reported" {
    const a = std.testing.allocator;
    // Speaker 1 talks 0-0.5 s, speaker 0 0.5-0.8 s, both 0.8-1.0 s.
    var timeline = try testTimeline(a, &.{
        .{ .start_ns = 0, .end_ns = 500 * ms_ns, .speakers = 0b10 },
        .{ .start_ns = 500 * ms_ns, .end_ns = 800 * ms_ns, .speakers = 0b01 },
        .{ .start_ns = 800 * ms_ns, .end_ns = 1000 * ms_ns, .speakers = 0b11 },
    });
    defer timeline.deinit(a);
    const segment = try long_transcription.makeSegment(a, "one two three four", 0, 1000, .phrase);
    var source = [_]long_transcription.Segment{segment};
    defer for (source) |s| {
        a.free(s.text);
        for (s.words) |w| a.free(w.word);
        a.free(s.words);
    };
    const out = try attributeSegmentsAlloc(a, timeline, &source, .{});
    defer long_transcription.freeSegments(a, out);
    try std.testing.expectEqual(@as(usize, 2), out.len);
    // Speaker 1 spoke first, so it becomes SPEAKER_00.
    try std.testing.expectEqual(@as(?u8, 0), out[0].speaker_index);
    try std.testing.expectEqualStrings("one two", out[0].text);
    try std.testing.expectEqual(@as(?u8, 1), out[1].speaker_index);
    try std.testing.expectEqualStrings("three four", out[1].text);
    try std.testing.expectEqual(@as(u8, 0b11), out[1].speakers);
}

test "phrases in silence borrow the nearest speech within the search window" {
    const a = std.testing.allocator;
    var timeline = try testTimeline(a, &.{
        .{ .start_ns = 0, .end_ns = 300 * ms_ns, .speakers = 0b01 },
        .{ .start_ns = 300 * ms_ns, .end_ns = 2000 * ms_ns, .speakers = 0 },
    });
    defer timeline.deinit(a);
    try std.testing.expectEqual(@as(?u8, 0), dominant(timeline, 500, 600, 1000));
    try std.testing.expectEqual(@as(?u8, null), dominant(timeline, 1800, 1900, 1000));
    try std.testing.expectEqual(@as(u8, 0), present(timeline, 500, 600, 200));
    try std.testing.expectEqualStrings("SPEAKER_07", speakerLabel(7));
}
