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

//! Adapt a managed Parakeet session to the shared audio window and endpointing interfaces.

const std = @import("std");
const backends = @import("../backends/backends.zig");
const parakeet_session = @import("../execution/parakeet_session.zig");
const transcription = @import("transcription.zig");
const audio = @import("audio.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const whisper_granularity = @import("whisper_timestamps.zig").Granularity;

pub const Pipeline = struct {
    allocator: std.mem.Allocator,
    session: backends.Session,
    control: Control,
    tokens_remaining: ?usize,
    max_decode_working_bytes: usize,
    /// The window `transcribePcmConditioned` is given after the coming one,
    /// at the same sample rate (`expectNext`).
    next: ?[]const f32 = null,
    ahead_owner: u64 = 0,
    /// Return the transcript as phrases with the recognizer's word clocks.
    /// Without it a window is one segment with its own bounds.
    timestamps: bool = false,

    /// The windows after the one transcribed next (`expectAhead`).
    ahead: [max_ahead][]const f32 = undefined,
    ahead_count: usize = 0,

    /// Windows told ahead at most: with the coming one, a decode batch.
    pub const max_ahead = @import("../architectures/parakeet.zig").max_tdt_batch - 1;

    /// Names the window after the one transcribed next, so its encoder
    /// forward overlaps that one's decode. Null for none.
    pub fn expectNext(self: *Pipeline, samples: ?[]const f32) void {
        self.next = samples;
    }

    /// Names the windows after the one transcribed next: when the model
    /// holds none of them prepared, the coming call encodes them all and
    /// decodes them in one batch with its own, and the calls that carry
    /// them find their results waiting.
    pub fn expectAhead(self: *Pipeline, windows: []const []const f32) void {
        const count = @min(windows.len, max_ahead);
        @memcpy(self.ahead[0..count], windows[0..count]);
        self.ahead_count = count;
        self.next = if (count != 0) windows[0] else null;
    }

    pub fn encodePromptText(_: *Pipeline, allocator: std.mem.Allocator, prompt: []const u8) ![]i32 {
        if (std.mem.trim(u8, prompt, " \t\r\n").len > 0) return error.UnsupportedTranscriptPrompt;
        return allocator.alloc(i32, 0);
    }

    pub fn lockLanguage(_: *Pipeline, _: []const u8) bool {
        return false;
    }

    pub fn transcribePcmConditioned(self: *Pipeline, samples: []const f32, sample_rate: u32, prefix: []const i32) !transcription.TranscribeResult {
        if (prefix.len != 0) return error.UnsupportedTranscriptPrompt;
        try self.control.check();
        const scratch = std.heap.smp_allocator;
        const rate = parakeet_session.sampleRate(self.session) orelse return error.UnsupportedTranscriberProvider;
        if (sample_rate == 0) return error.UnsupportedAudioFormat;
        if (samples.len > @as(u64, sample_rate) * parakeet_session.window_seconds) return error.AudioTooLong;
        var preprocess: ?@import("../backends/session.zig").RunPermit = null;
        defer if (preprocess) |*permit| permit.deinit();
        const resampled = if (rate != sample_rate) blk: {
            const output_samples = try std.math.divCeil(u64, @as(u64, samples.len) * rate, sample_rate);
            const bytes = std.math.cast(usize, output_samples * @sizeOf(f32)) orelse return error.AudioTooLarge;
            if (bytes > self.max_decode_working_bytes) return error.AudioTooLarge;
            preprocess = try self.session.withAdmissionControl(self.control).admitHostPreprocess(bytes);
            try self.control.check();
            break :blk try audio.copyOrResample(scratch, samples, sample_rate, rate);
        } else null;
        defer if (resampled) |pcm| scratch.free(pcm);
        const pcm = resampled orelse samples;
        // The next window is resampled here for its encoder forward and
        // again by its own call: the copy does not outlive this one.
        const expected = self.next;
        self.next = null;
        const ahead = self.ahead[0..self.ahead_count];
        self.ahead_count = 0;
        var next_preprocess: ?@import("../backends/session.zig").RunPermit = null;
        defer if (next_preprocess) |*permit| permit.deinit();
        const next_resampled = if (expected) |next| if (rate != sample_rate and next.len <= @as(u64, sample_rate) * parakeet_session.window_seconds) ahead: {
            const output_samples = std.math.divCeil(u64, @as(u64, next.len) * rate, sample_rate) catch break :ahead null;
            const bytes = std.math.cast(usize, output_samples * @sizeOf(f32)) orelse break :ahead null;
            if (bytes > self.max_decode_working_bytes) break :ahead null;
            next_preprocess = self.session.withAdmissionControl(self.control).admitHostPreprocess(bytes) catch break :ahead null;
            break :ahead audio.copyOrResample(scratch, next, sample_rate, rate) catch null;
        } else null else null;
        defer if (next_resampled) |next| scratch.free(next);
        const next_pcm: ?[]const f32 = if (rate != sample_rate) next_resampled else if (expected) |next| (if (next.len <= @as(u64, rate) * parakeet_session.window_seconds) next else null) else null;
        if (next_pcm != null and self.ahead_owner == 0) self.ahead_owner = parakeet_session.aheadOwner();
        const limit: i64 = if (self.tokens_remaining) |value| @intCast(@min(value, std.math.maxInt(i64))) else -1;
        const Tensor = backends.Tensor;
        // Once named, the owner goes with every window: the last one still
        // claims its forward.
        // Several windows ahead go as one buffer and their lengths, at the
        // model's rate only (a resampled recording names just the next).
        var lengths: [max_ahead]i64 = undefined;
        const joined: ?[]f32 = if (ahead.len > 1 and rate == sample_rate and self.ahead_owner != 0) join: {
            var total: usize = 0;
            for (ahead) |window| {
                if (window.len > @as(u64, rate) * parakeet_session.window_seconds) break :join null;
                total += window.len;
            }
            const bytes = total * @sizeOf(f32);
            if (bytes > self.max_decode_working_bytes) break :join null;
            const buffer = scratch.alloc(f32, total) catch break :join null;
            var at: usize = 0;
            for (ahead, lengths[0..ahead.len]) |window, *length| {
                @memcpy(buffer[at..][0..window.len], window);
                at += window.len;
                length.* = @intCast(window.len);
            }
            break :join buffer;
        } else null;
        defer if (joined) |buffer| scratch.free(buffer);
        const next_values: []const f32 = joined orelse next_pcm orelse pcm[0..0];
        const inputs = [_]Tensor{
            Tensor.borrowFloat32(scratch, "pcm", &.{ 1, @intCast(pcm.len) }, pcm),
            Tensor.borrowInt64(scratch, "output_token_limit", &.{1}, &.{limit}),
            Tensor.borrowFloat32(scratch, "next_pcm", &.{ 1, @intCast(next_values.len) }, next_values),
            Tensor.borrowInt64(scratch, "ahead_owner", &.{1}, &.{@as(i64, @bitCast(self.ahead_owner))}),
            Tensor.borrowInt64(scratch, "next_lengths", &.{@intCast(ahead.len)}, lengths[0..ahead.len]),
        };
        const input_count: usize = if (self.ahead_owner == 0) 2 else if (joined != null) 5 else 4;
        const outputs = runInTurn(self.session, inputs[0..input_count], scratch, self.control) catch |err| {
            if (err == error.InferenceOutputTokensExceeded) self.tokens_remaining = 0;
            return err;
        };
        defer {
            for (outputs) |*tensor| tensor.deinit();
            scratch.free(outputs);
        }
        const stats = outputs[1].asInt64();
        const tokens: usize = @intCast(stats[0]);
        if (self.tokens_remaining) |*remaining| remaining.* -= tokens;

        const text = try self.allocator.dupe(u8, outputs[0].data);
        errdefer self.allocator.free(text);
        const duration_ms = @as(u64, samples.len) * 1000 / sample_rate;
        const segments: []const transcription.TimedSegment = if (self.timestamps and outputs.len > 2)
            try phrases(self.allocator, text, outputs[2].asInt64(), duration_ms)
        else
            &.{};
        return .{
            .allocator = self.allocator,
            .text = text,
            .segments = segments,
            .language = null,
            .output_tokens = tokens,
            .timing = .{
                .mel_ns = @intCast(stats[1]),
                .encoder_ns = @intCast(stats[2]),
                .decode_ns = @intCast(stats[3]),
                .decode_steps = @intCast(stats[4]),
            },
        };
    }
};

/// Run one window, waiting in arrival order for the memory its run is
/// charged for. Requests overlap on the model (one encoding while another
/// decodes), each charged for its own run; a request the device cannot
/// hold beside the one running waits for it instead of being refused.
fn runInTurn(session: backends.Session, inputs: []const backends.Tensor, allocator: std.mem.Allocator, control: Control) ![]backends.Tensor {
    const admitted = session.withAdmissionControl(control);
    const admission = admitted.run_admission orelse return session.runWithControl(inputs, allocator, control);
    var waiter: @import("../runtime/tier/memory.zig").DeviceWaiter = .{};
    defer if (waiter.queued) admission.controller.dequeueDeviceStart(&waiter);
    var permit = try admitted.admitOrderedDeviceStart(try admitted.planRun(inputs, null), control, &waiter);
    defer permit.deinit();
    return permit.runWithControl(inputs, allocator, control);
}

/// A pause between two words at least this long ends a phrase.
pub const phrase_pause_ms: u64 = 800;

fn endsSentence(word: []const u8) bool {
    const last = std.mem.trimEnd(u8, word, "\"')]");
    return last.len > 0 and std.mem.indexOfScalar(u8, ".?!", last[last.len - 1]) != null;
}

fn freePhrases(allocator: std.mem.Allocator, segments: []const transcription.TimedSegment) void {
    for (segments) |segment| {
        allocator.free(segment.text);
        allocator.free(segment.words);
    }
    allocator.free(segments);
}

/// The phrases of `text` from its word spans (`[n, 4]` rows of byte start,
/// byte end, start and end in milliseconds): a phrase ends at a sentence
/// mark or before a pause. Their texts joined by one space are `text`;
/// spans that do not cover it that way give no phrases, and the caller
/// then reports the window as a whole.
pub fn phrases(allocator: std.mem.Allocator, text: []const u8, spans: []const i64, duration_ms: u64) ![]const transcription.TimedSegment {
    const count = spans.len / 4;
    if (count == 0 or spans.len % 4 != 0) return &.{};
    // Every word is a run without spaces, in order, one space apart.
    var cursor: usize = 0;
    for (0..count) |index| {
        const start = std.math.cast(usize, spans[index * 4]) orelse return &.{};
        const end = std.math.cast(usize, spans[index * 4 + 1]) orelse return &.{};
        if (start != cursor or end <= start or end > text.len or spans[index * 4 + 2] < 0 or spans[index * 4 + 3] < spans[index * 4 + 2]) return &.{};
        if (std.mem.indexOfScalar(u8, text[start..end], ' ') != null) return &.{};
        if (end < text.len and text[end] != ' ') return &.{};
        cursor = end + 1;
    }
    if (cursor != text.len + 1) return &.{};

    var out: std.ArrayListUnmanaged(transcription.TimedSegment) = .empty;
    errdefer {
        for (out.items) |segment| {
            allocator.free(segment.text);
            allocator.free(segment.words);
        }
        out.deinit(allocator);
    }
    var first: usize = 0;
    while (first < count) {
        var last = first;
        while (last + 1 < count) : (last += 1) {
            const word = text[@intCast(spans[last * 4])..@intCast(spans[last * 4 + 1])];
            const pause = spans[(last + 1) * 4 + 2] - spans[last * 4 + 3];
            if (endsSentence(word) or pause >= phrase_pause_ms) break;
        }
        const text_start: usize = @intCast(spans[first * 4]);
        const text_end: usize = @intCast(spans[last * 4 + 1]);
        const start_ms: u64 = @min(duration_ms, @as(u64, @intCast(spans[first * 4 + 2])));
        var end_ms: u64 = start_ms;
        const words = try allocator.alloc(transcription.TimedWord, last + 1 - first);
        errdefer allocator.free(words);
        for (words, first..) |*word, index| {
            const word_start = std.math.clamp(@as(u64, @intCast(spans[index * 4 + 2])), start_ms, duration_ms);
            const word_end = std.math.clamp(@as(u64, @intCast(spans[index * 4 + 3])), word_start, duration_ms);
            word.* = .{
                .start = @as(usize, @intCast(spans[index * 4])) - text_start,
                .end = @as(usize, @intCast(spans[index * 4 + 1])) - text_start,
                .start_ms = word_start,
                .end_ms = word_end,
            };
            end_ms = @max(end_ms, word_end);
        }
        const owned = try allocator.dupe(u8, text[text_start..text_end]);
        errdefer allocator.free(owned);
        try out.append(allocator, .{ .text = owned, .granularity = .phrase, .start_ms = start_ms, .end_ms = end_ms, .words = words });
        first = last + 1;
    }
    return out.toOwnedSlice(allocator);
}

test "Parakeet phrases end at sentence marks and pauses and keep word clocks" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const text = "Hello there. How are you today";
    //             0     6      13  17  21  25
    const spans = [_]i64{
        0,  5,  80,   400,
        6,  12, 480,  900,
        13, 16, 1200, 1400,
        17, 20, 1440, 1600,
        21, 24, 2600, 2800,
        25, 30, 2880, 9000,
    };
    const segments = try phrases(a, text, &spans, 3200);
    defer freePhrases(a, segments);
    try std.testing.expectEqual(@as(usize, 3), segments.len);
    try std.testing.expectEqualStrings("Hello there.", segments[0].text);
    try std.testing.expectEqual(@as(u64, 80), segments[0].start_ms);
    try std.testing.expectEqual(@as(u64, 900), segments[0].end_ms);
    try std.testing.expectEqualStrings("How are", segments[1].text);
    try std.testing.expectEqualStrings("you today", segments[2].text);
    try std.testing.expectEqual(@as(u64, 2600), segments[2].start_ms);
    // A clock past the window is held at its end.
    try std.testing.expectEqual(@as(u64, 3200), segments[2].end_ms);
    try std.testing.expectEqualStrings("today", segments[2].text[segments[2].words[1].start..segments[2].words[1].end]);
    try std.testing.expectEqual(@as(u64, 2880), segments[2].words[1].start_ms);
    try std.testing.expectEqual(whisper_granularity.phrase, segments[0].granularity);
    // The phrases joined by a space are the text.
    var joined: std.ArrayListUnmanaged(u8) = .empty;
    defer joined.deinit(a);
    for (segments, 0..) |segment, index| {
        if (index > 0) try joined.append(a, ' ');
        try joined.appendSlice(a, segment.text);
    }
    try std.testing.expectEqualStrings(text, joined.items);
    // Spans that do not cover the text one space apart give no phrases.
    try std.testing.expectEqual(@as(usize, 0), (try phrases(a, "Hello  there.", &.{ 0, 5, 0, 1, 7, 13, 1, 2 }, 100)).len);
    try std.testing.expectEqual(@as(usize, 0), (try phrases(a, text, spans[0..20], 3200)).len);
    try std.testing.expectEqual(@as(usize, 0), (try phrases(a, text, &.{}, 3200)).len);
}

const built_architectures = @import("../architectures/built.zig");
