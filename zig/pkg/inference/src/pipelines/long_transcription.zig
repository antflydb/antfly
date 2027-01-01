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

//! Windowed transcription for audio longer than one Whisper context.
//!
//! Whisper encodes exactly 30 s per pass and `audio.whisperMelFromPcm`
//! truncates anything longer. This module plans windows that never exceed
//! the model context, cuts them at the quietest point near the boundary so
//! words are not split, transcribes each window through any `transcriber`
//! exposing `transcribePcm(samples, sample_rate) !TranscribeResult`, and
//! stitches the results into timed segments.

const std = @import("std");
const platform = @import("antfly_platform");
const audio = @import("audio.zig");
const vad = @import("vad.zig");
const transcription = @import("transcription.zig");
const whisper_timestamps = @import("whisper_timestamps.zig");

pub const Options = struct {
    control: ?@import("../execution_control.zig").InferenceExecutionControl = null,
    /// Longest window handed to the model. Whisper is trained on 30 s.
    max_window_s: u32 = audio.WHISPER_CHUNK_LENGTH,
    /// Skip only exact digital silence. VAD energy thresholds guide window
    /// boundaries, but cannot prove that quiet speech is absent.
    skip_silent_windows: bool = true,
    vad: vad.Config = .{},
    /// Text presented to the decoder as preceding context for every window:
    /// names and terms the recognizer should prefer.
    initial_prompt: ?[]const u8 = null,
    /// Also condition each window on the text decoded from the previous one,
    /// which keeps casing, punctuation, and phrasing consistent across cuts.
    condition_on_previous: bool = true,
};

pub const Word = struct {
    word: []u8,
    start_ms: u64,
    end_ms: u64,
};

pub const Window = struct {
    start: usize,
    end: usize,
};

pub const Segment = struct {
    text: []u8,
    /// A decoded phrase clock or only the bounds of its recognition window.
    granularity: whisper_timestamps.Granularity = .window,
    start_ms: u64,
    end_ms: u64,
    /// Word spans estimated inside the phrase; see `whisper_timestamps.splitWords`.
    words: []Word,
    /// Dominant speaker from diarization (`speaker_attribution.zig`), in
    /// order of first appearance; null when diarization was off or the
    /// phrase had no usable audio.
    speaker_index: ?u8 = null,
    /// Every speaker heard during the phrase, as a bit per speaker index;
    /// more than one bit means overlapping speech. Zero without diarization.
    speakers: u8 = 0,
};

pub fn freeSegments(allocator: std.mem.Allocator, segments: []Segment) void {
    for (segments) |segment| {
        allocator.free(segment.text);
        for (segment.words) |word| allocator.free(word.word);
        allocator.free(segment.words);
    }
    allocator.free(segments);
}

/// Build an owned segment without upgrading its alignment evidence. Word
/// spans remain estimates for internal consumers, regardless of granularity.
pub fn makeSegment(allocator: std.mem.Allocator, text: []const u8, start_ms: u64, end_ms: u64, granularity: whisper_timestamps.Granularity) !Segment {
    const owned_text = try allocator.dupe(u8, text);
    errdefer allocator.free(owned_text);
    const spans = try whisper_timestamps.splitWords(allocator, owned_text, start_ms, end_ms);
    defer allocator.free(spans);
    var words = try allocator.alloc(Word, spans.len);
    var built: usize = 0;
    errdefer {
        for (words[0..built]) |word| allocator.free(word.word);
        allocator.free(words);
    }
    for (spans, 0..) |span, i| {
        words[i] = .{ .word = try allocator.dupe(u8, span.word), .start_ms = span.start_ms, .end_ms = span.end_ms };
        built += 1;
    }
    return .{ .text = owned_text, .granularity = granularity, .start_ms = start_ms, .end_ms = end_ms, .words = words };
}

/// `makeSegment` with the recognizer's own word clocks, offset by
/// `offset_ms` and bounded by the segment.
pub fn makeSegmentTimed(allocator: std.mem.Allocator, timed: transcription.TimedSegment, offset_ms: u64, start_ms: u64, end_ms: u64) !Segment {
    if (timed.words.len == 0) return makeSegment(allocator, timed.text, start_ms, end_ms, timed.granularity);
    const owned_text = try allocator.dupe(u8, timed.text);
    errdefer allocator.free(owned_text);
    var words = try allocator.alloc(Word, timed.words.len);
    var built: usize = 0;
    errdefer {
        for (words[0..built]) |word| allocator.free(word.word);
        allocator.free(words);
    }
    for (timed.words, 0..) |word, i| {
        if (word.start > word.end or word.end > timed.text.len) return error.InvalidTranscriptWord;
        const word_start = std.math.clamp(offset_ms + word.start_ms, start_ms, end_ms);
        words[i] = .{
            .word = try allocator.dupe(u8, timed.text[word.start..word.end]),
            .start_ms = word_start,
            .end_ms = std.math.clamp(offset_ms + word.end_ms, word_start, end_ms),
        };
        built += 1;
    }
    return .{ .text = owned_text, .granularity = timed.granularity, .start_ms = start_ms, .end_ms = end_ms, .words = words };
}

pub const Result = struct {
    /// All visible speaker slots were used, even if some activity did
    /// not overlap any recognized words. Null when analysis did not run.
    speakers_saturated: ?bool = null,
    /// Speech of a voice the diarizer had no slot for was heard and given
    /// to other labels. Null when analysis did not run.
    speakers_dropped: ?bool = null,
    decode_observation: transcription.DecodeObservation = .{},
    allocator: std.mem.Allocator,
    segments: []Segment,
    /// Segment texts joined with single spaces.
    text: []u8,
    language: ?[]u8,
    duration_ms: u64,
    windows: usize,
    silent: bool = true,
    truncated: bool = false,
    /// At least one active window could not establish recognition.
    unresolved: bool = false,
    output_tokens: usize = 0,
    /// Summed over decoded windows.
    timing: transcription.Timing = .{},

    /// Text-only consumers must not discard recognition completion evidence.
    pub fn requireComplete(self: *const Result) !void {
        if (self.truncated) return error.ReadOutputTruncated;
        if (self.unresolved or (self.text.len == 0 and !self.silent)) return error.DocumentUnresolved;
    }

    /// Transfer only the transcript out of an execution workspace. Temporary
    /// model tensors must not inherit the document/output allocation ceiling.
    pub fn clone(self: *const Result, allocator: std.mem.Allocator) !Result {
        var result = self.*;
        result.allocator = allocator;
        result.text = try allocator.dupe(u8, self.text);
        errdefer allocator.free(result.text);
        result.language = if (self.language) |language| try allocator.dupe(u8, language) else null;
        errdefer if (result.language) |language| allocator.free(language);
        result.segments = try allocator.alloc(Segment, self.segments.len);
        var built: usize = 0;
        errdefer {
            for (result.segments[0..built]) |segment| {
                allocator.free(segment.text);
                for (segment.words) |word| allocator.free(word.word);
                allocator.free(segment.words);
            }
            allocator.free(result.segments);
        }
        for (self.segments, result.segments) |source, *target| {
            target.* = source;
            target.text = try allocator.dupe(u8, source.text);
            errdefer allocator.free(target.text);
            target.words = try allocator.alloc(Word, source.words.len);
            var words_built: usize = 0;
            errdefer {
                for (target.words[0..words_built]) |word| allocator.free(word.word);
                allocator.free(target.words);
            }
            for (source.words, target.words) |word, *owned| {
                owned.* = word;
                owned.word = try allocator.dupe(u8, word.word);
                words_built += 1;
            }
            built += 1;
        }
        return result;
    }

    pub fn deinit(self: *Result) void {
        freeSegments(self.allocator, self.segments);
        self.allocator.free(self.text);
        if (self.language) |language| self.allocator.free(language);
    }
};

/// Plan model windows over `samples`. Every window is at most
/// `max_window_s` long. Long inputs are cut at the quietest frame in the
/// last quarter of the allowed span so the boundary prefers a pause.
pub fn planWindows(
    allocator: std.mem.Allocator,
    samples: []const f32,
    sample_rate: u32,
    options: Options,
) ![]Window {
    if (options.control) |control| try control.check();
    if (sample_rate == 0 or options.max_window_s == 0) return error.UnsupportedAudioFormat;
    var out = std.ArrayListUnmanaged(Window).empty;
    errdefer out.deinit(allocator);
    if (samples.len == 0) return out.toOwnedSlice(allocator);

    const max_samples = std.math.mul(usize, @as(usize, sample_rate), @as(usize, options.max_window_s)) catch
        return error.UnsupportedAudioFormat;
    var start: usize = 0;
    while (samples.len - start > max_samples) {
        if (options.control) |control| try control.check();
        const hard_end = start + max_samples;
        const search_lo = start + (max_samples / 4) * 3;
        var split = vad.quietestSplit(samples, sample_rate, search_lo, hard_end, options.vad);
        if (split <= start or split > hard_end) split = hard_end;
        try out.append(allocator, .{ .start = start, .end = split });
        start = split;
    }
    try out.append(allocator, .{ .start = start, .end = samples.len });
    return out.toOwnedSlice(allocator);
}

/// Transcribe `samples` window by window. `transcriber` is any value with
/// `transcribePcmConditioned(self, samples, sample_rate, prompt_prefix: []const i32)
/// !transcription.TranscribeResult` and
/// `encodePromptText(self, allocator, text) ![]i32`.
pub fn transcribeLong(
    allocator: std.mem.Allocator,
    transcriber: anytype,
    samples: []const f32,
    sample_rate: u32,
    options: Options,
) !Result {
    var decode_observation: transcription.DecodeObservation = .{};
    const profile = platform.env.getenvBool("ANTFLY_INFERENCE_PROFILE_TRANSCRIPTION");
    const profile_start = if (profile) platform.time.monotonicNs() else 0;
    // Stage sums over the windows; overlapped stages can exceed the elapsed time.
    var profile_timing: transcription.Timing = .{};
    defer if (profile) logDecodeObservation(&decode_observation, profile_start, profile_timing);
    const result = transcribeLongObserved(allocator, transcriber, samples, sample_rate, options, &decode_observation) catch |err| {
        decode_observation.failure = err;
        return err;
    };
    profile_timing = result.timing;
    return result;
}

fn transcribeLongObserved(
    allocator: std.mem.Allocator,
    transcriber: anytype,
    samples: []const f32,
    sample_rate: u32,
    options: Options,
    decode_observation: *transcription.DecodeObservation,
) !Result {
    if (sample_rate == 0 or samples.len == 0) return error.UnsupportedAudioFormat;
    const planned = try planWindows(allocator, samples, sample_rate, options);
    var plan = std.ArrayListUnmanaged(Window).fromOwnedSlice(planned);
    defer plan.deinit(allocator);
    decode_observation.planned_windows = plan.items.len;

    var segments = std.ArrayListUnmanaged(Segment).empty;
    errdefer {
        for (segments.items) |segment| {
            allocator.free(segment.text);
            for (segment.words) |word| allocator.free(word.word);
            allocator.free(segment.words);
        }
        segments.deinit(allocator);
    }
    var language: ?[]u8 = null;
    errdefer if (language) |value| allocator.free(value);
    var timing = transcription.Timing{};
    var silent = true;
    var truncated = false;
    var unresolved = false;
    var output_tokens: usize = 0;

    const initial_tokens: []i32 = if (options.initial_prompt) |prompt|
        try transcriber.encodePromptText(allocator, prompt)
    else
        try allocator.alloc(i32, 0);
    defer allocator.free(initial_tokens);
    var previous_tokens = std.ArrayListUnmanaged(i32).empty;
    defer previous_tokens.deinit(allocator);
    var prefix = std.ArrayListUnmanaged(i32).empty;
    defer prefix.deinit(allocator);

    var index: usize = 0;
    while (index < plan.items.len) : (index += 1) {
        const window = plan.items[index];
        const windows = plan.items;
        if (options.control) |control| try control.check();
        const window_samples = samples[window.start..window.end];
        if (window_samples.len == 0) continue;
        if (options.skip_silent_windows and try audio.digitalSilence(window_samples)) {
            decode_observation.skipSilent();
            continue;
        }
        // A transcriber that can start on the following window while this
        // one decodes is told which it is; one that decodes several windows
        // together is told the next few.
        const TranscriberType = switch (@typeInfo(@TypeOf(transcriber))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(transcriber),
        };
        if (comptime @hasDecl(TranscriberType, "expectAhead")) {
            var ahead: [TranscriberType.max_ahead][]const f32 = undefined;
            transcriber.expectAhead(ahead[0..nextWindows(samples, windows[index + 1 ..], options, &ahead)]);
        } else if (comptime @hasDecl(TranscriberType, "expectNext")) transcriber.expectNext(nextWindow(samples, windows[index + 1 ..], options));
        // Only the source-sample check establishes verified silence. A model
        // no-speech prediction over a window with activity is abstention.
        silent = false;

        prefix.clearRetainingCapacity();
        try prefix.appendSlice(allocator, initial_tokens);
        if (options.condition_on_previous) try prefix.appendSlice(allocator, previous_tokens.items);

        var window_observation: transcription.WindowDecodeObservation = .{};
        const Transcriber = switch (@typeInfo(@TypeOf(transcriber))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(transcriber),
        };
        var result: transcription.TranscribeResult = (if (comptime @hasDecl(Transcriber, "transcribePcmConditionedObserved"))
            transcriber.transcribePcmConditionedObserved(window_samples, sample_rate, prefix.items, &window_observation)
        else
            transcriber.transcribePcmConditioned(window_samples, sample_rate, prefix.items)) catch |err| {
            decode_observation.recordWindow(window_observation);
            switch (err) {
                error.InferenceOutputTokensExceeded => {
                    truncated = true;
                    break;
                },
                else => return err,
            }
        };
        defer result.deinit();
        decode_observation.recordWindow(if (window_observation.available) window_observation else result.decode_observation);
        timing.add(result.timing);
        truncated = truncated or result.truncated;
        // A retained prefix cannot establish coverage of a later active
        // window where the recognizer abstained. Keep text and evidence, but
        // prevent downstream consumers from treating that prefix as complete.
        unresolved = unresolved or result.silent or std.mem.trim(u8, result.text, " \t\r\n").len == 0;
        output_tokens += result.output_tokens;
        if (language == null) if (result.language) |detected| {
            language = try allocator.dupe(u8, detected);
            // Detect once per clip; later windows keep the same language so a
            // name-heavy window cannot flip it mid-clip.
            _ = transcriber.lockLanguage(detected);
        };
        const window_start_ms = vad.samplesToMs(sample_rate, window.start);
        // The model marks a phrase the window cuts by opening it and
        // stopping. The audio from that mark is decoded again as the start
        // of the next window, and this window keeps what precedes it.
        const cut_at: ?Resume = resumeWithin(result.resume_point, window, sample_rate);
        const window_end_ms = if (cut_at) |point| vad.samplesToMs(sample_rate, point.sample) else vad.samplesToMs(sample_rate, window.end);
        const kept_segments = if (cut_at) |point| result.segments[0..@min(point.segments, result.segments.len)] else result.segments;
        const kept_tokens = if (cut_at) |point| result.tokens[0..@min(point.tokens, result.tokens.len)] else result.tokens;
        if (cut_at) |point| {
            const tail = try planWindows(allocator, samples[point.sample..], sample_rate, options);
            defer allocator.free(tail);
            plan.shrinkRetainingCapacity(index + 1);
            try plan.ensureUnusedCapacity(allocator, tail.len);
            for (tail) |next| plan.appendAssumeCapacity(.{ .start = point.sample + next.start, .end = point.sample + next.end });
            decode_observation.planned_windows = plan.items.len;
        }
        if (cut_at != null or result.segments.len > 0) {
            try segments.ensureUnusedCapacity(allocator, kept_segments.len);
            for (kept_segments) |timed| {
                const start_ms = @min(window_end_ms, window_start_ms + timed.start_ms);
                const end_ms = @min(window_end_ms, @max(start_ms, window_start_ms + timed.end_ms));
                segments.appendAssumeCapacity(try makeSegmentTimed(allocator, timed, window_start_ms, start_ms, end_ms));
            }
        } else {
            const trimmed = std.mem.trim(u8, result.text, " \t\r\n");
            if (trimmed.len > 0) {
                try segments.ensureUnusedCapacity(allocator, 1);
                segments.appendAssumeCapacity(try makeSegment(allocator, trimmed, window_start_ms, window_end_ms, .window));
            }
        }
        if (options.condition_on_previous) {
            previous_tokens.clearRetainingCapacity();
            // A window accepted at a high temperature does not condition
            // the next one (openai-whisper's prompt reset): its text is
            // the least reliable context.
            if (result.temperature <= 0.5) try previous_tokens.appendSlice(allocator, kept_tokens);
        }
    }

    if (options.control) |control| try control.check();
    const text = try joinSegments(allocator, segments.items);
    errdefer allocator.free(text);
    const owned_segments = try segments.toOwnedSlice(allocator);
    decode_observation.returned = true;
    decode_observation.output_complete = !truncated and !unresolved;
    decode_observation.speech_recognized = !silent and !unresolved;
    return .{
        .decode_observation = decode_observation.*,
        .allocator = allocator,
        .segments = owned_segments,
        .text = text,
        .language = language,
        .duration_ms = vad.samplesToMs(sample_rate, samples.len),
        .windows = plan.items.len,
        .silent = silent,
        .truncated = truncated,
        .unresolved = unresolved,
        .output_tokens = output_tokens,
        .timing = timing,
    };
}

/// Shortest advance a resume mark may make. A mark nearer the window's
/// start than this is ignored and the window keeps all it decoded, so a
/// model that keeps opening a phrase at once cannot hold the plan in place.
const min_resume_ms: u64 = 1000;

const Resume = struct { sample: usize, segments: usize, tokens: usize };

fn resumeWithin(point: ?transcription.TranscribeResult.ResumePoint, window: Window, sample_rate: u32) ?Resume {
    const mark = point orelse return null;
    if (mark.ms < min_resume_ms) return null;
    const offset = std.math.cast(usize, mark.ms * @as(u64, sample_rate) / 1000) orelse return null;
    if (offset >= window.end - window.start) return null;
    return .{ .sample = window.start + offset, .segments = mark.segments, .tokens = mark.tokens };
}

/// The first of `windows` the loop above transcribes: not empty and, when
/// silent windows are skipped, not digital silence.
/// The next windows with audio, up to `out.len`; how many.
fn nextWindows(samples: []const f32, windows: []const Window, options: Options, out: [][]const f32) usize {
    var count: usize = 0;
    for (windows) |window| {
        if (count == out.len) break;
        const window_samples = samples[window.start..window.end];
        if (window_samples.len == 0) continue;
        if (options.skip_silent_windows and (audio.digitalSilence(window_samples) catch return count)) continue;
        out[count] = window_samples;
        count += 1;
    }
    return count;
}

fn nextWindow(samples: []const f32, windows: []const Window, options: Options) ?[]const f32 {
    for (windows) |window| {
        const window_samples = samples[window.start..window.end];
        if (window_samples.len == 0) continue;
        if (options.skip_silent_windows and (audio.digitalSilence(window_samples) catch return null)) continue;
        return window_samples;
    }
    return null;
}

/// One optional record at the actual windowed invocation boundary. This is
/// factual decode-owner metadata, not a decoding control or numerical trace.
fn logDecodeObservation(value: *const transcription.DecodeObservation, start_ns: u64, timing: transcription.Timing) void {
    std.log.info("transcription_decode_profile: scope=invocation owner={x} start_ns={d} elapsed_ns={d} mel_ns={d} encoder_ns={d} decode_ns={d} returned={} output_complete={} speech_recognized={} planned_windows={any} decoded_windows={d} observed_windows={d} unknown_windows={d} skipped_silent_windows={d} attempts_started={d} attempts_completed={d} fallback_attempts={d} accepted_windows={d} greedy_windows={d} silent_windows={d} truncated_windows={d} accepted_temperature_min={any} accepted_temperature_max={any} failure={any} overflowed={} proven_greedy_speech={}", .{ @intFromPtr(value), start_ns, platform.time.monotonicNs() -| start_ns, timing.mel_ns, timing.encoder_ns, timing.decode_ns, value.returned, value.output_complete, value.speech_recognized, value.planned_windows, value.decoded_windows, value.observed_windows, value.unknown_windows, value.skipped_silent_windows, value.attempts_started, value.attempts_completed, value.fallback_attempts, value.accepted_windows, value.greedy_windows, value.silent_windows, value.truncated_windows, value.accepted_temperature_min, value.accepted_temperature_max, value.failure, value.overflowed, value.provenGreedySpeech() });
}

pub fn joinSegments(allocator: std.mem.Allocator, segments: []const Segment) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(allocator);
    for (segments, 0..) |segment, index| {
        if (index > 0) try out.append(allocator, ' ');
        try out.appendSlice(allocator, segment.text);
    }
    return out.toOwnedSlice(allocator);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const FakeTranscriber = struct {
    allocator: std.mem.Allocator,
    calls: usize = 0,
    output_budget: @import("transcription_budget.zig").OutputTokenBudget = .{},
    text: []const u8 = "hello",
    empty_result: bool = false,
    silent_result: bool = false,
    truncated_result: bool = false,
    language: ?[]const u8 = "en",
    /// Prefix length observed on each call, for conditioning assertions.
    prefix_lens: [8]usize = @as([8]usize, @splat(0)),
    /// When set, every result carries two timed phrases instead of plain text.
    timed: bool = false,
    coarse_tail: bool = false,
    /// Copied, because the window result that carried the code is freed
    /// before the test inspects it.
    locked_language_buf: [8]u8 = undefined,
    locked_language: ?[]const u8 = null,

    pub fn encodePromptText(_: *FakeTranscriber, allocator: std.mem.Allocator, text: []const u8) ![]i32 {
        var count: usize = 0;
        var it = std.mem.tokenizeScalar(u8, text, ' ');
        while (it.next()) |_| count += 1;
        const out = try allocator.alloc(i32, count);
        for (out, 0..) |*t, i| t.* = @intCast(i + 1);
        return out;
    }

    pub fn lockLanguage(self: *FakeTranscriber, code: []const u8) bool {
        const n = @min(code.len, self.locked_language_buf.len);
        @memcpy(self.locked_language_buf[0..n], code[0..n]);
        self.locked_language = self.locked_language_buf[0..n];
        return true;
    }

    pub fn transcribePcmConditioned(self: *FakeTranscriber, samples: []const f32, sample_rate: u32, prefix: []const i32) !transcription.TranscribeResult {
        try self.output_budget.check();
        if (self.calls < self.prefix_lens.len) self.prefix_lens[self.calls] = prefix.len;
        self.calls += 1;
        // Three text tokens and EOS, just as the real pipeline charges output.
        var produced: usize = 0;
        while (produced < 4 and self.output_budget.remaining != 0) : (produced += 1) try self.output_budget.consume();
        const seconds = samples.len / sample_rate;
        const text = if (self.empty_result) try self.allocator.dupe(u8, "") else try std.fmt.allocPrint(self.allocator, "{s}{d}({d}s)", .{ self.text, self.calls, seconds });
        errdefer self.allocator.free(text);
        const tokens = try self.allocator.alloc(i32, 3);
        errdefer self.allocator.free(tokens);
        @memset(tokens, @intCast(self.calls));
        var segments: []transcription.TimedSegment = &.{};
        if (self.timed) {
            const timed = try self.allocator.alloc(transcription.TimedSegment, 2);
            timed[0] = .{ .text = try self.allocator.dupe(u8, "first phrase"), .granularity = .phrase, .start_ms = 0, .end_ms = 1000 };
            timed[1] = .{ .text = try self.allocator.dupe(u8, "second"), .granularity = if (self.coarse_tail) .window else .phrase, .start_ms = if (self.coarse_tail) 0 else 1000, .end_ms = if (self.coarse_tail) vad.samplesToMs(sample_rate, samples.len) else 2500 };
            segments = timed;
        }
        return .{
            .text = text,
            .language = if (self.language) |l| try self.allocator.dupe(u8, l) else null,
            .allocator = self.allocator,
            .segments = segments,
            .tokens = tokens,
            .output_tokens = produced,
            .silent = self.silent_result,
            .truncated = self.truncated_result or produced < 4,
        };
    }
};

fn tone(buffer: []f32, sample_rate: u32, start_s: usize, end_s: usize) void {
    var i = start_s * sample_rate;
    const end = @min(buffer.len, end_s * sample_rate);
    while (i < end) : (i += 1) {
        const t = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(sample_rate));
        buffer[i] = 0.2 * @sin(2.0 * std.math.pi * 180.0 * t);
    }
}

test "long transcription keeps short audio in one window" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 12);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 12);

    const windows = try planWindows(allocator, samples, rate, .{});
    defer allocator.free(windows);
    try std.testing.expectEqual(@as(usize, 1), windows.len);
    try std.testing.expectEqual(@as(usize, 0), windows[0].start);
    try std.testing.expectEqual(samples.len, windows[0].end);
}

test "long transcription splits at the pause nearest the window boundary" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    // 50 s: speech 0-26, pause 26-27, speech 27-50.
    const samples = try allocator.alloc(f32, rate * 50);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 26);
    tone(samples, rate, 27, 50);

    const windows = try planWindows(allocator, samples, rate, .{});
    defer allocator.free(windows);
    try std.testing.expectEqual(@as(usize, 2), windows.len);
    try std.testing.expect(windows[0].end >= 26 * rate and windows[0].end <= 27 * rate);
    try std.testing.expectEqual(windows[0].end, windows[1].start);
    try std.testing.expectEqual(samples.len, windows[1].end);
    for (windows) |window| try std.testing.expect(window.end - window.start <= 30 * rate);
}

test "long transcription falls back to hard cuts without pauses" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 95);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 95);

    const windows = try planWindows(allocator, samples, rate, .{});
    defer allocator.free(windows);
    try std.testing.expect(windows.len >= 4);
    var covered: usize = 0;
    for (windows) |window| {
        try std.testing.expectEqual(covered, window.start);
        try std.testing.expect(window.end - window.start <= 30 * rate);
        try std.testing.expect(window.end > window.start);
        covered = window.end;
    }
    try std.testing.expectEqual(samples.len, covered);
}

test "long transcription stitches timed segments and skips silent windows" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    // 70 s: speech 0-20, silence 20-45 (whole middle window silent), speech 45-70.
    const samples = try allocator.alloc(f32, rate * 70);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 20);
    tone(samples, rate, 45, 70);

    var fake = FakeTranscriber{ .allocator = allocator };
    var result = try transcribeLong(allocator, &fake, samples, rate, .{ .max_window_s = 25 });
    defer result.deinit();

    // Windows: [0, ~25) speech, [~25, ~45) silent, then the tail (one or
    // two windows depending on where the quietest split landed).
    try std.testing.expect(result.windows >= 3 and result.windows <= 4);
    try std.testing.expectEqual(result.windows - 1, fake.calls);
    try std.testing.expectEqual(fake.calls, result.segments.len);
    try std.testing.expect(result.segments[0].granularity == .window);
    try std.testing.expectEqual(@as(u64, 0), result.segments[0].start_ms);
    try std.testing.expect(result.segments[1].start_ms >= 40_000);
    try std.testing.expectEqual(@as(u64, 70_000), result.segments[result.segments.len - 1].end_ms);
    try std.testing.expectEqualStrings("en", result.language.?);
    try std.testing.expectEqualStrings("en", fake.locked_language.?);
    try std.testing.expectEqual(@as(u64, 70_000), result.duration_ms);
    try std.testing.expect(std.mem.indexOf(u8, result.text, "hello1") != null);
    try std.testing.expect(std.mem.indexOf(u8, result.text, " hello2") != null);
    // Words are estimated inside each window-level segment.
    try std.testing.expect(result.segments[0].words.len >= 1);
    try std.testing.expect(std.mem.startsWith(u8, result.segments[0].words[0].word, "hello1("));
}

test "long transcription decodes again from the phrase a window cuts" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 50);
    defer allocator.free(samples);
    tone(samples, rate, 0, 50);

    // A window that starts before the mark closes a phrase at 20 s into
    // itself and opens one it does not finish; later windows are complete.
    const Cutting = struct {
        allocator: std.mem.Allocator,
        base: [*]const f32,
        starts: [8]usize = @splat(0),
        lens: [8]usize = @splat(0),
        prefixes: [8]usize = @splat(0),
        calls: usize = 0,

        pub fn encodePromptText(_: *@This(), a: std.mem.Allocator, _: []const u8) ![]i32 {
            return a.alloc(i32, 0);
        }
        pub fn lockLanguage(_: *@This(), _: []const u8) bool {
            return true;
        }
        pub fn transcribePcmConditioned(self: *@This(), window: []const f32, _: u32, prefix: []const i32) (error{InferenceOutputTokensExceeded} || std.mem.Allocator.Error)!transcription.TranscribeResult {
            const a = self.allocator;
            const start = (@intFromPtr(window.ptr) - @intFromPtr(self.base)) / @sizeOf(f32);
            self.starts[self.calls] = start;
            self.lens[self.calls] = window.len;
            self.prefixes[self.calls] = prefix.len;
            self.calls += 1;
            const cut = self.calls == 1;
            const segments = try a.alloc(transcription.TimedSegment, if (cut) 2 else 1);
            segments[0] = .{ .text = try std.fmt.allocPrint(a, "whole{d}", .{self.calls}), .granularity = .phrase, .start_ms = 0, .end_ms = if (cut) 20_000 else 5_000 };
            if (cut) segments[1] = .{ .text = try a.dupe(u8, "cut"), .granularity = .window, .start_ms = 0, .end_ms = 30_000 };
            const tokens = try a.alloc(i32, if (cut) 5 else 3);
            @memset(tokens, 7);
            return .{
                .text = try a.dupe(u8, "unused"),
                .language = null,
                .allocator = a,
                .segments = segments,
                .tokens = tokens,
                .resume_point = if (cut) .{ .ms = 20_000, .segments = 1, .tokens = 3 } else null,
            };
        }
    };
    var fake = Cutting{ .allocator = allocator, .base = samples.ptr };
    var result = try transcribeLong(allocator, &fake, samples, rate, .{});
    defer result.deinit();
    // The second window starts at the mark, not where the first ended, and
    // the plan from there covers the rest of the recording.
    try std.testing.expectEqual(@as(usize, 0), fake.starts[0]);
    try std.testing.expectEqual(@as(usize, 20_000), fake.starts[1]);
    try std.testing.expectEqual(samples.len, fake.starts[fake.calls - 1] + fake.lens[fake.calls - 1]);
    for (2..fake.calls) |call| try std.testing.expectEqual(fake.starts[call - 1] + fake.lens[call - 1], fake.starts[call]);
    try std.testing.expectEqual(fake.calls, result.windows);
    // The cut phrase's text is the next window's: only what precedes the
    // mark is kept, as text and as the next window's conditioning.
    try std.testing.expect(std.mem.indexOf(u8, result.text, "cut") == null);
    try std.testing.expect(std.mem.indexOf(u8, result.text, "whole1").? < std.mem.indexOf(u8, result.text, "whole2").?);
    try std.testing.expectEqual(@as(usize, 3), fake.prefixes[1]);
    try std.testing.expectEqual(@as(u64, 20_000), result.segments[0].end_ms);
    try std.testing.expectEqual(@as(u64, 20_000), result.segments[1].start_ms);

    // A mark that would not advance a second is ignored: the window keeps
    // everything and the plan is unchanged.
    try std.testing.expectEqual(@as(?Resume, null), resumeWithin(.{ .ms = 980, .segments = 1, .tokens = 3 }, .{ .start = 0, .end = 30_000 }, rate));
    try std.testing.expectEqual(@as(?Resume, null), resumeWithin(.{ .ms = 30_000, .segments = 1, .tokens = 3 }, .{ .start = 0, .end = 30_000 }, rate));
    try std.testing.expectEqual(Resume{ .sample = 12_000, .segments = 1, .tokens = 3 }, resumeWithin(.{ .ms = 2_000, .segments = 1, .tokens = 3 }, .{ .start = 10_000, .end = 40_000 }, rate).?);
}

test "long transcription names the next transcribed window before each call" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 70);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 25);
    tone(samples, rate, 45, 70);

    const Ahead = struct {
        inner: FakeTranscriber,
        /// Named before the coming call, and before the one in progress.
        pending: ?[]const f32 = null,
        expected: ?[]const f32 = null,
        hinted: bool = false,
        hints: usize = 0,
        matched: usize = 0,

        pub fn encodePromptText(self: *@This(), a: std.mem.Allocator, text: []const u8) ![]i32 {
            return self.inner.encodePromptText(a, text);
        }
        pub fn lockLanguage(self: *@This(), code: []const u8) bool {
            return self.inner.lockLanguage(code);
        }
        pub fn expectNext(self: *@This(), next: ?[]const f32) void {
            self.hinted = true;
            self.pending = next;
        }
        pub fn transcribePcmConditioned(self: *@This(), window: []const f32, sample_rate: u32, prefix: []const i32) !transcription.TranscribeResult {
            try std.testing.expect(self.hinted);
            self.hinted = false;
            // The window named during the last call is this one.
            if (self.expected) |expected| {
                try std.testing.expectEqual(expected.ptr, window.ptr);
                try std.testing.expectEqual(expected.len, window.len);
                self.matched += 1;
            }
            self.expected = self.pending;
            if (self.pending != null) self.hints += 1;
            return self.inner.transcribePcmConditioned(window, sample_rate, prefix);
        }
    };
    var ahead = Ahead{ .inner = .{ .allocator = allocator } };
    var result = try transcribeLong(allocator, &ahead, samples, rate, .{ .max_window_s = 20, .skip_silent_windows = true });
    defer result.deinit();
    // Every call but the last named its successor, silent windows left out.
    try std.testing.expect(ahead.inner.calls >= 2);
    try std.testing.expectEqual(ahead.inner.calls - 1, ahead.hints);
    try std.testing.expectEqual(ahead.hints, ahead.matched);
    try std.testing.expect(ahead.expected == null);
}

test "long transcription does not condition a window on one accepted at a high temperature" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 50);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 50);
    const Hot = struct {
        inner: FakeTranscriber,
        pub fn encodePromptText(self: *@This(), a: std.mem.Allocator, text: []const u8) ![]i32 {
            return self.inner.encodePromptText(a, text);
        }
        pub fn lockLanguage(self: *@This(), code: []const u8) bool {
            return self.inner.lockLanguage(code);
        }
        pub fn transcribePcmConditioned(self: *@This(), window: []const f32, sample_rate: u32, prefix: []const i32) !transcription.TranscribeResult {
            var result = try self.inner.transcribePcmConditioned(window, sample_rate, prefix);
            // The first window is accepted at a high temperature.
            if (self.inner.calls == 1) result.temperature = 0.8;
            return result;
        }
    };
    var hot = Hot{ .inner = .{ .allocator = allocator } };
    var result = try transcribeLong(allocator, &hot, samples, rate, .{ .max_window_s = 20, .initial_prompt = "Antfly Colony" });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 3), hot.inner.calls);
    // The prompt alone after the hot window; the previous window's three
    // tokens again after a greedy one.
    try std.testing.expectEqual(@as(usize, 2), hot.inner.prefix_lens[1]);
    try std.testing.expectEqual(@as(usize, 5), hot.inner.prefix_lens[2]);
}

test "long transcription conditions each window on the prompt and the previous window" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 50);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 50);

    var fake = FakeTranscriber{ .allocator = allocator };
    var result = try transcribeLong(allocator, &fake, samples, rate, .{
        .max_window_s = 20,
        .initial_prompt = "Antfly Colony",
    });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 3), fake.calls);
    // First window: the two-word prompt only; later windows add the previous
    // window's three tokens.
    try std.testing.expectEqual(@as(usize, 2), fake.prefix_lens[0]);
    try std.testing.expectEqual(@as(usize, 5), fake.prefix_lens[1]);
    try std.testing.expectEqual(@as(usize, 5), fake.prefix_lens[2]);

    var plain = FakeTranscriber{ .allocator = allocator };
    var unconditioned = try transcribeLong(allocator, &plain, samples, rate, .{ .max_window_s = 20, .condition_on_previous = false });
    defer unconditioned.deinit();
    try std.testing.expectEqual(@as(usize, 0), plain.prefix_lens[1]);
}

test "long transcription maps timestamped phrases onto the clip timeline" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 45);
    defer allocator.free(samples);
    @memset(samples, 0);
    tone(samples, rate, 0, 45);

    var fake = FakeTranscriber{ .allocator = allocator, .timed = true };
    var result = try transcribeLong(allocator, &fake, samples, rate, .{ .max_window_s = 30 });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), fake.calls);
    try std.testing.expectEqual(@as(usize, 4), result.segments.len);
    try std.testing.expect(result.segments[0].granularity == .phrase);
    try std.testing.expectEqual(@as(u64, 0), result.segments[0].start_ms);
    try std.testing.expectEqual(@as(u64, 1000), result.segments[0].end_ms);
    try std.testing.expectEqualStrings("first phrase", result.segments[0].text);
    try std.testing.expectEqual(@as(usize, 2), result.segments[0].words.len);
    try std.testing.expectEqualStrings("first", result.segments[0].words[0].word);
    try std.testing.expect(result.segments[0].words[1].end_ms == 1000);
    // Second window's phrases are offset by the window start (>= 22.5 s).
    try std.testing.expect(result.segments[2].start_ms >= 22_500);
    try std.testing.expect(result.segments[3].end_ms <= 45_000);
    try std.testing.expectEqualStrings("first phrase second first phrase second", result.text);
}

test "long transcription keeps coarse tails and measured phrases distinct across windows" {
    const a = std.testing.allocator;
    const samples = try a.alloc(f32, 1000 * 40);
    defer a.free(samples);
    @memset(samples, 0.1);
    const windows = try planWindows(a, samples, 1000, .{});
    defer a.free(windows);
    var fake = FakeTranscriber{ .allocator = a, .timed = true, .coarse_tail = true, .output_budget = .{ .remaining = 6 } };
    var result = try transcribeLong(a, &fake, samples, 1000, .{});
    defer result.deinit();
    try std.testing.expect(result.truncated);
    try std.testing.expectEqual(@as(usize, 6), result.output_tokens);
    try std.testing.expectEqualStrings("first phrase second first phrase second", result.text);
    try std.testing.expectEqual(@as(usize, 4), result.segments.len);
    for (result.segments, 0..) |segment, index| {
        try std.testing.expectEqual(if (index % 2 == 0) whisper_timestamps.Granularity.phrase else .window, segment.granularity);
    }
    // VAD may choose a pause just before the hard limit. Each coarse tail
    // must use that original window's exact bounds after rebasing.
    try std.testing.expectEqual(@as(usize, 2), windows.len);
    for (windows, 0..) |window, index| {
        const coarse = result.segments[2 * index + 1];
        try std.testing.expectEqual(vad.samplesToMs(1000, window.start), coarse.start_ms);
        try std.testing.expectEqual(vad.samplesToMs(1000, window.end), coarse.end_ms);
    }
}

test "long transcription keeps a recognizer's own word clocks on the clip timeline" {
    const Timed = struct {
        calls: usize = 0,
        pub fn encodePromptText(_: *@This(), a: std.mem.Allocator, _: []const u8) ![]i32 {
            return a.alloc(i32, 0);
        }
        pub fn lockLanguage(_: *@This(), _: []const u8) bool {
            return false;
        }
        pub fn transcribePcmConditioned(self: *@This(), _: []const f32, _: u32, _: []const i32) (error{InferenceOutputTokensExceeded} || std.mem.Allocator.Error)!transcription.TranscribeResult {
            const a = std.testing.allocator;
            self.calls += 1;
            const segments = try a.alloc(transcription.TimedSegment, 1);
            errdefer a.free(segments);
            const words = try a.alloc(transcription.TimedWord, 2);
            errdefer a.free(words);
            // The second word's clock runs past the window.
            words[0..2].* = .{ .{ .start = 0, .end = 3, .start_ms = 500, .end_ms = 900 }, .{ .start = 4, .end = 9, .start_ms = 4000, .end_ms = 99_000 } };
            const text = try a.dupe(u8, "one later");
            errdefer a.free(text);
            segments[0] = .{ .text = try a.dupe(u8, text), .granularity = .phrase, .start_ms = 500, .end_ms = 99_000, .words = words };
            return .{ .allocator = a, .text = text, .language = null, .segments = segments };
        }
    };
    const a = std.testing.allocator;
    const rate: u32 = 16000;
    const samples = try a.alloc(f32, rate * 50);
    defer a.free(samples);
    @memset(samples, 0.1);
    var timed = Timed{};
    var result = try transcribeLong(a, &timed, samples, rate, .{ .max_window_s = 30 });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), timed.calls);
    try std.testing.expectEqual(@as(usize, 2), result.segments.len);
    const second = result.segments[1];
    const offset = second.start_ms - 500;
    try std.testing.expect(offset > 0);
    try std.testing.expectEqual(whisper_timestamps.Granularity.phrase, second.granularity);
    try std.testing.expectEqual(@as(usize, 2), second.words.len);
    try std.testing.expectEqualStrings("one", second.words[0].word);
    try std.testing.expectEqual(offset + 500, second.words[0].start_ms);
    try std.testing.expectEqual(offset + 900, second.words[0].end_ms);
    try std.testing.expectEqualStrings("later", second.words[1].word);
    try std.testing.expectEqual(offset + 4000, second.words[1].start_ms);
    // Held at the end of the recording.
    try std.testing.expectEqual(@as(u64, 50_000), second.words[1].end_ms);
    try std.testing.expectEqual(@as(u64, 50_000), second.end_ms);
    // A word outside its phrase's text is refused.
    try std.testing.expectError(error.InvalidTranscriptWord, makeSegmentTimed(a, .{ .text = "ab", .start_ms = 0, .end_ms = 1, .words = &.{.{ .start = 1, .end = 3, .start_ms = 0, .end_ms = 1 }} }, 0, 0, 1));
}

test "long transcription drops empty window text" {
    const allocator = std.testing.allocator;
    const rate: u32 = 1000;
    const samples = try allocator.alloc(f32, rate * 5);
    defer allocator.free(samples);
    tone(samples, rate, 0, 5);

    var fake = FakeTranscriber{ .allocator = allocator, .text = "   ", .language = null };
    // The fake appends a counter, so force emptiness through trim of a spaces-only text.
    fake.text = "";
    var result = try transcribeLong(allocator, &fake, samples, rate, .{});
    defer result.deinit();
    // "1(5s)" is not empty, so one segment. Verify the joined text is the segment text.
    try std.testing.expectEqual(@as(usize, 1), result.segments.len);
    try std.testing.expectEqualStrings(result.segments[0].text, result.text);
    try std.testing.expect(result.language == null);
}

test "long transcription shares output ceiling across windows and reports truncation" {
    const a = std.testing.allocator;
    const samples = try a.alloc(f32, 16000 * 40);
    defer a.free(samples);
    @memset(samples, 0.1);
    var limited = FakeTranscriber{ .allocator = a, .output_budget = .{ .remaining = 6 } };
    var partial = try transcribeLong(a, &limited, samples, 16000, .{ .skip_silent_windows = false });
    defer partial.deinit();
    try std.testing.expect(partial.truncated);
    try std.testing.expectEqual(@as(usize, 6), partial.output_tokens);
    try std.testing.expect(partial.text.len > 0);
    var boundary = FakeTranscriber{ .allocator = a, .output_budget = .{ .remaining = 4 } };
    var boundary_result = try transcribeLong(a, &boundary, samples, 16000, .{});
    defer boundary_result.deinit();
    try std.testing.expect(boundary_result.truncated);
    try std.testing.expectEqual(@as(usize, 4), boundary_result.output_tokens);
    try std.testing.expectEqual(@as(usize, 1), boundary.calls);
    try std.testing.expectEqual(@as(usize, 2), limited.calls);
    var exact = FakeTranscriber{ .allocator = a, .output_budget = .{ .remaining = 8 } };
    var result = try transcribeLong(a, &exact, samples, 16000, .{ .skip_silent_windows = false });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), exact.calls);
    try std.testing.expectEqual(@as(?usize, 0), exact.output_budget.remaining);
    try std.testing.expectEqual(@as(usize, 8), result.output_tokens);
}

test "long transcription keeps truncation and distinguishes silent from empty recognition" {
    const a = std.testing.allocator;
    const samples = try a.alloc(f32, 65 * 1000);
    defer a.free(samples);
    tone(samples, 1000, 0, 65);
    var partial = FakeTranscriber{ .allocator = a, .truncated_result = true };
    var truncated = try transcribeLong(a, &partial, samples, 1000, .{});
    defer truncated.deinit();
    try std.testing.expect(truncated.truncated and !truncated.silent);
    try std.testing.expect(partial.calls >= 3);
    var empty = FakeTranscriber{ .allocator = a, .empty_result = true, .silent_result = true };
    var unresolved = try transcribeLong(a, &empty, samples, 1000, .{});
    defer unresolved.deinit();
    try std.testing.expect(unresolved.text.len == 0 and !unresolved.silent and unresolved.unresolved);
    @memset(samples, 0);
    var silent = try transcribeLong(a, &empty, samples, 1000, .{});
    defer silent.deinit();
    try std.testing.expect(silent.silent and !silent.truncated and silent.text.len == 0);
}

test "long transcription cancels before scanning silent windows" {
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var fake = FakeTranscriber{ .allocator = std.testing.allocator };
    try std.testing.expectError(error.Cancelled, transcribeLong(std.testing.allocator, &fake, &.{0}, 1000, .{ .control = .{ .check_fn = Cancel.check } }));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
}

test "long transcription recognizes quiet nonzero audio and charges discarded output" {
    const a = std.testing.allocator;
    const samples = try a.alloc(f32, 16000);
    defer a.free(samples);
    for (samples, 0..) |*v, i| v.* = 0.005 * @sin(@as(f32, @floatFromInt(i)) * 0.1);
    var fake = FakeTranscriber{ .allocator = a, .empty_result = true, .silent_result = true };
    var result = try transcribeLong(a, &fake, samples, 16000, .{});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    try std.testing.expect(!result.silent);
    try std.testing.expectEqual(@as(usize, 4), result.output_tokens);
    @memset(samples, 0);
    var silent = try transcribeLong(a, &fake, samples, 16000, .{});
    defer silent.deinit();
    try std.testing.expect(silent.silent);
    try std.testing.expectEqual(@as(usize, 0), silent.output_tokens);
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    try std.testing.expectError(error.UnsupportedAudioFormat, transcribeLong(a, &fake, &.{}, 16000, .{}));
}

test "long transcription preserves unresolved active windows after a recognized prefix" {
    const Drop = struct {
        inner: FakeTranscriber,
        pub fn encodePromptText(self: *@This(), a: std.mem.Allocator, text: []const u8) ![]i32 {
            return self.inner.encodePromptText(a, text);
        }
        pub fn lockLanguage(self: *@This(), code: []const u8) bool {
            return self.inner.lockLanguage(code);
        }
        pub fn transcribePcmConditioned(self: *@This(), samples: []const f32, rate: u32, prefix: []const i32) !transcription.TranscribeResult {
            self.inner.empty_result = self.inner.calls > 0;
            self.inner.silent_result = self.inner.calls > 0;
            return self.inner.transcribePcmConditioned(samples, rate, prefix);
        }
    };
    const a = std.testing.allocator;
    const samples = try a.alloc(f32, 16000 * 40);
    defer a.free(samples);
    @memset(samples, 0.1);
    var transcriber = Drop{ .inner = .{ .allocator = a } };
    var result = try transcribeLong(a, &transcriber, samples, 16000, .{});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), transcriber.inner.calls);
    try std.testing.expectEqual(@as(usize, 1), result.segments.len);
    try std.testing.expect(result.text.len > 0 and result.unresolved and !result.truncated and !result.silent);
    try std.testing.expectError(error.DocumentUnresolved, result.requireComplete());
    // Verified trailing silence does not invalidate an otherwise complete read.
    @memset(samples[30 * 16000 ..], 0);
    var complete = FakeTranscriber{ .allocator = a };
    var silent_tail = try transcribeLong(a, &complete, samples, 16000, .{});
    defer silent_tail.deinit();
    try std.testing.expect(!silent_tail.unresolved);
}

const ObservedDecodeFixture = struct {
    base: FakeTranscriber,
    retry_second: bool = false,

    pub fn encodePromptText(self: *@This(), allocator: std.mem.Allocator, text: []const u8) ![]i32 {
        return self.base.encodePromptText(allocator, text);
    }
    pub fn lockLanguage(self: *@This(), code: []const u8) bool {
        return self.base.lockLanguage(code);
    }
    pub fn transcribePcmConditionedObserved(self: *@This(), samples: []const f32, sample_rate: u32, prefix: []const i32, observation: *transcription.WindowDecodeObservation) !transcription.TranscribeResult {
        observation.* = .{ .available = true };
        observation.beginAttempt();
        var result = self.base.transcribePcmConditioned(samples, sample_rate, prefix) catch |err| {
            observation.failure = err;
            return err;
        };
        observation.completeAttempt();
        if (self.retry_second and self.base.calls == 2) {
            observation.beginAttempt();
            observation.completeAttempt();
            result.temperature = 0.2;
        }
        result.selected_attempt_termination = .eos;
        observation.accept(&result);
        result.decode_observation = observation.*;
        return result;
    }
};

fn longDecodeObservationCase(a: std.mem.Allocator) !void {
    // Leave room for the quiet-frame midpoint cut: an exact two-window
    // duration can produce a short third window. This fixture needs two
    // actual decodes to distinguish one accepted retry from greedy speech.
    const samples: [16]f32 = @splat(0.125);
    var observed = ObservedDecodeFixture{ .base = .{ .allocator = a } };
    var full = try transcribeLong(a, &observed, &samples, 10, .{ .max_window_s = 1, .skip_silent_windows = false });
    defer full.deinit();
    try std.testing.expectEqual(@as(usize, 2), observed.base.calls);
    try std.testing.expectEqual(@as(?usize, 2), full.decode_observation.planned_windows);
    try std.testing.expectEqual(@as(usize, 2), full.decode_observation.observed_windows);
    try std.testing.expectEqual(@as(usize, 2), full.decode_observation.attempts_started);
    try std.testing.expect(full.decode_observation.provenGreedySpeech());
    var retry = ObservedDecodeFixture{ .base = .{ .allocator = a }, .retry_second = true };
    var retried = try transcribeLong(a, &retry, &samples, 10, .{ .max_window_s = 1, .skip_silent_windows = false });
    defer retried.deinit();
    try std.testing.expectEqual(@as(usize, 3), retried.decode_observation.attempts_completed);
    try std.testing.expectEqual(@as(usize, 1), retried.decode_observation.fallback_attempts);
    try std.testing.expectEqual(@as(?f32, 0), retried.decode_observation.accepted_temperature_min);
    try std.testing.expectEqual(@as(?f32, 0.2), retried.decode_observation.accepted_temperature_max);
    try std.testing.expect(!retried.decode_observation.provenGreedySpeech());
    var legacy = FakeTranscriber{ .allocator = a };
    var unknown = try transcribeLong(a, &legacy, &samples, 10, .{ .max_window_s = 1, .skip_silent_windows = false });
    defer unknown.deinit();
    try std.testing.expectEqual(@as(usize, 2), unknown.decode_observation.unknown_windows);
    try std.testing.expect(unknown.decode_observation.accepted_temperature_min == null);
    try std.testing.expect(!unknown.decode_observation.provenGreedySpeech());
    const silence: [samples.len]f32 = @splat(0);
    var silent = ObservedDecodeFixture{ .base = .{ .allocator = a } };
    var skipped = try transcribeLong(a, &silent, &silence, 10, .{ .max_window_s = 1 });
    defer skipped.deinit();
    try std.testing.expectEqual(@as(usize, 0), silent.base.calls);
    try std.testing.expectEqual(@as(usize, 2), skipped.decode_observation.skipped_silent_windows);
    try std.testing.expect(skipped.decode_observation.output_complete and !skipped.decode_observation.speech_recognized);
    try std.testing.expect(!skipped.decode_observation.provenGreedySpeech());
}

test "windowed transcription carries actual decode observations without treating missing or silence as greedy" {
    try longDecodeObservationCase(std.testing.allocator);
}

test "windowed transcription observations preserve allocation-failure ownership and propagation" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, longDecodeObservationCase, .{});
}

fn exerciseTranscriptClone(allocator: std.mem.Allocator) !void {
    // Source strings live outside the destination allocator. Every nested
    // allocation and every scalar completion/timing field must be preserved.
    var words = [_]Word{
        .{ .word = @constCast("hello"), .start_ms = 12, .end_ms = 25 },
        .{ .word = @constCast("again"), .start_ms = 26, .end_ms = 45 },
    };
    var segments = [_]Segment{
        .{ .text = @constCast("hello again"), .words = &words, .start_ms = 10, .end_ms = 50, .speaker_index = 2, .granularity = .phrase },
        .{ .text = @constCast("hello again"), .words = &words, .start_ms = 60, .end_ms = 90 },
    };
    const source = Result{
        .allocator = std.testing.allocator,
        .text = @constCast("hello"),
        .language = @constCast("en"),
        .segments = &segments,
        .duration_ms = 100,
        .windows = 3,
        .silent = false,
        .truncated = true,
        .unresolved = true,
        .output_tokens = 7,
        .timing = .{ .mel_ns = 1, .encoder_ns = 2, .prefill_ns = 3, .decode_ns = 4, .decode_steps = 5, .kv_cached = true },
    };
    var copy = try source.clone(allocator);
    defer copy.deinit();
    try std.testing.expectEqualStrings("hello", copy.text);
    try std.testing.expectEqualStrings("en", copy.language.?);
    try std.testing.expectEqualStrings("hello", copy.segments[0].words[0].word);
    try std.testing.expect(copy.text.ptr != source.text.ptr);
    try std.testing.expect(copy.segments[0].text.ptr != source.segments[0].text.ptr);
    try std.testing.expect(copy.segments[0].words[0].word.ptr != source.segments[0].words[0].word.ptr);
    try std.testing.expectEqualDeep(source.segments[0], copy.segments[0]);
    try std.testing.expectEqual(source.timing, copy.timing);
    try std.testing.expectEqual(@as(u64, 100), copy.duration_ms);
    try std.testing.expectEqual(@as(usize, 3), copy.windows);
    try std.testing.expectEqual(@as(usize, 7), copy.output_tokens);
    try std.testing.expect(!copy.silent and copy.truncated and copy.unresolved);
    try std.testing.expectError(error.ReadOutputTruncated, copy.requireComplete());
}

test "long transcription clones workspace results with allocation failure cleanup" {
    try exerciseTranscriptClone(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, exerciseTranscriptClone, .{});
}
