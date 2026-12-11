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

//! Speaker attribution of transcript phrases from frame-level speaker
//! activity (`speaker_diarization.Result`).
//!
//! Every word goes to the speaker with the greatest summed activity over the
//! word's own frames. A single word attributed differently from both
//! neighbours is treated as timing jitter. A phrase whose words change
//! speaker is split at the change, so each returned segment has one
//! dominant `speaker_index`; `speakers` additionally lists every speaker
//! active during the segment (overlapping speech).

const std = @import("std");
const long_transcription = @import("long_transcription.zig");
const diarization = @import("speaker_diarization.zig");

pub const Options = struct {
    /// Split phrases at word-level speaker changes. Source reading keeps the
    /// recognizer's phrase boundaries and labels each phrase as a whole.
    split_words: bool = true,
    /// A speaker counts as present in a segment when active (above 0.5) for
    /// at least this long, or for the whole of a shorter segment.
    min_presence_ms: u64 = 200,
    /// Words in silence look this far either side for the nearest speech.
    search_ms: u64 = 1000,
};

pub const Activity = struct {
    result: diarization.Result,
    frame_ms: u32,

    fn frameAt(self: Activity, ms: u64) usize {
        return @min(@as(usize, @intCast(ms / self.frame_ms)), self.result.frames);
    }

    /// Speaker with the greatest summed activity in `[start_ms, end_ms)`
    /// (at least one frame), or null when no speaker reaches a mean
    /// activity of 0.2 there or within `search_ms` around it.
    pub fn dominant(self: Activity, start_ms: u64, end_ms: u64, search_ms: u64) ?u8 {
        var widen: u64 = 0;
        while (true) : (widen += 250) {
            if (self.dominantIn(start_ms -| widen, end_ms + widen)) |speaker| return speaker;
            if (widen >= search_ms) return null;
        }
    }

    fn dominantIn(self: Activity, start_ms: u64, end_ms: u64) ?u8 {
        const s = self.result.speakers;
        const first = self.frameAt(start_ms);
        const last = @max(first + 1, self.frameAt(end_ms));
        if (first >= self.result.frames) return null;
        const stop = @min(last, self.result.frames);
        var sums: [8]f32 = @splat(0);
        for (first..stop) |frame| {
            for (0..s) |speaker| sums[speaker] += self.result.probabilities[frame * s + speaker];
        }
        var best: usize = 0;
        for (1..s) |speaker| if (sums[speaker] > sums[best]) {
            best = speaker;
        };
        const mean = sums[best] / @as(f32, @floatFromInt(stop - first));
        return if (mean >= 0.2) @intCast(best) else null;
    }

    /// Bit per speaker active for at least `min_ms` (or the whole span when
    /// shorter) in `[start_ms, end_ms)`.
    pub fn present(self: Activity, start_ms: u64, end_ms: u64, min_ms: u64) u8 {
        const s = self.result.speakers;
        const first = self.frameAt(start_ms);
        const stop = @min(@max(first + 1, self.frameAt(end_ms)), self.result.frames);
        if (first >= stop) return 0;
        const needed = @max(@as(usize, 1), @min(@as(usize, @intCast(min_ms / self.frame_ms)), stop - first));
        var mask: u8 = 0;
        for (0..s) |speaker| {
            var count: usize = 0;
            for (first..stop) |frame| {
                if (self.result.probabilities[frame * s + speaker] > 0.5) count += 1;
            }
            if (count >= needed) mask |= @as(u8, 1) << @intCast(speaker);
        }
        return mask;
    }
};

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
pub fn attributeSegmentsAlloc(allocator: std.mem.Allocator, activity: Activity, segments: []const long_transcription.Segment, options: Options) ![]long_transcription.Segment {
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
            copy.speaker_index = activity.dominant(segment.start_ms, segment.end_ms, options.search_ms);
            copy.speakers = activity.present(segment.start_ms, segment.end_ms, options.min_presence_ms);
            try out.append(allocator, copy);
            continue;
        }
        word_labels.clearRetainingCapacity();
        for (segment.words) |word| try word_labels.append(allocator, activity.dominant(word.start_ms, word.end_ms, options.search_ms));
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
            piece.speakers = activity.present(start_ms, end_ms, options.min_presence_ms);
            try out.append(allocator, piece);
            run_start = run_end;
        }
    }
    renumber(out.items);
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
        var out: [256][]const u8 = undefined;
        for (&out, 0..) |*label, i| label.* = std.fmt.comptimePrint("SPEAKER_{d:0>2}", .{i});
        break :blk out;
    };
    return labels[index];
}

fn testActivity(probs: []f32, frames: usize) Activity {
    return .{ .result = .{ .probabilities = probs, .frames = frames, .speakers = 2, .saturated = false }, .frame_ms = 100 };
}

test "phrases split where the speaking voice changes and overlap is reported" {
    const a = std.testing.allocator;
    // 100 ms frames: speaker 1 talks 0-0.5 s, speaker 0 0.5-1.0 s, both 0.8-1.0 s.
    var probs: [10 * 2]f32 = @splat(0);
    for (0..5) |frame| probs[frame * 2 + 1] = 0.9;
    for (5..10) |frame| probs[frame * 2] = 0.9;
    for (8..10) |frame| probs[frame * 2 + 1] = 0.7;
    const segment = try long_transcription.makeSegment(a, "one two three four", 0, 1000, .phrase);
    var source = [_]long_transcription.Segment{segment};
    defer for (source) |s| {
        a.free(s.text);
        for (s.words) |w| a.free(w.word);
        a.free(s.words);
    };
    const out = try attributeSegmentsAlloc(a, testActivity(&probs, 10), &source, .{});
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
    var probs: [20 * 2]f32 = @splat(0);
    for (0..3) |frame| probs[frame * 2] = 0.9;
    const activity = testActivity(&probs, 20);
    try std.testing.expectEqual(@as(?u8, 0), activity.dominant(500, 600, 1000));
    try std.testing.expectEqual(@as(?u8, null), activity.dominant(1800, 1900, 1000));
    try std.testing.expectEqualStrings("SPEAKER_07", speakerLabel(7));
}
