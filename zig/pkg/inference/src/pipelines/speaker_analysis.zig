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

//! Incremental speaker analysis of one recording: 16 kHz audio in, a
//! contiguous region timeline out (`inference_chunker.diarization.Span`, a
//! speaker bit set per region).
//!
//! Audio arrives in pieces; each `advance` computes the log-mel frames those
//! pieces complete (frame for frame what one full pass would compute),
//! stacks them into encoder embeddings, pushes them through the diarizer's
//! speaker-cache stream, and turns the activity the stream finalizes into
//! regions with the profile's post-processing (`speaker_smoothing.zig`).
//! The whole state encodes into a checkpoint, so a later request resumes
//! from the last pushed frame.

const std = @import("std");
const timeline = @import("inference_chunker").diarization;
const model = @import("../models/nemotron3_diarization.zig");
const features_mod = @import("parakeet_features.zig");
const diarization = @import("speaker_diarization.zig");
const smoothing = @import("speaker_smoothing.zig");

pub const Region = timeline.Span;

/// Model operations the analyzer needs.
pub const Backend = struct {
    context: *anyopaque,
    /// Features `[frames, mels]` (frames a multiple of the subsampling
    /// factor) to embeddings `[frames / factor, hidden]`. Caller frees.
    embed: *const fn (context: *anyopaque, allocator: std.mem.Allocator, features: []const f32, frames: usize) anyerror![]f32,
    step: diarization.Step,
    silence: []const f32,
    /// Called before the host computes the features of an analysis's first
    /// advance, so a device that sleeps between requests wakes meanwhile.
    wake: ?*const fn (context: *anyopaque) void = null,
    /// Embeddings of the log-mel frames `[first, first + count)` of a
    /// recording of `total` samples, straight from `pcm` (its samples from
    /// `pcm_start` on): the features and the embedding in one device forward,
    /// the features never on the host. Null (or a null result) computes the
    /// features on the host and calls `embed`. Caller frees.
    embed_range: ?*const fn (context: *anyopaque, allocator: std.mem.Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize) anyerror!?[]f32 = null,
};

pub const Options = struct {
    profile: model.ProfileName = .offline,
    /// Most speakers reported (capped at the model's slots); activity of
    /// higher slots is ignored.
    max_speakers: u8 = model.max_speakers,
    /// The model's tuned post-processing for `profile` when null.
    post_processing: ?model.PostProcessing = null,
    /// Replaces the post-processing's `min_silence_ms` (the merge of short
    /// pauses within one speaker's speech); 0 disables the merge.
    min_silence_ms: ?u32 = null,

    /// The post-processing these options select for `config`.
    pub fn postProcessing(self: Options, config: model.Config) model.PostProcessing {
        var post = self.post_processing orelse config.postProcessing(self.profile);
        if (self.min_silence_ms) |ms| post.min_silence_ms = ms;
        return post;
    }
};

pub const sample_rate = 16000;

/// Speech of a voice the diarizer has no slot for. The model folds such a
/// voice into an occupied slot with a probability well under a separated
/// speaker's: on read-speech mixes the folded ninth speaker's frames peak
/// at 0.58 to 0.71 on average where every separated speaker's peak at 0.92
/// to 1.00. A run of frames is unseparated speech once every slot has been
/// active and the highest visible probability stays in `[low, high)`
/// (short gaps bridged) for `min_ms`, or when a slot past `max_speakers`
/// is active that long. Only frames from that point of the run are
/// marked: what came before it was already reported.
pub const Unseparated = struct {
    pub const low: f32 = 0.25;
    pub const high: f32 = 0.8;
    pub const min_ms: u32 = 2000;
    pub const bridge_ms: u32 = 100;

    /// Model slots that have been active (probability at least 0.5).
    slots: u8 = 0,
    /// The current run of candidate frames, or none.
    run_start: ?u64 = null,
    run_last: u64 = 0,
    /// Marked frames not yet turned into regions, in order.
    marked: std.ArrayListUnmanaged(Frames) = .empty,
    /// Whether any frame has been marked.
    heard: bool = false,

    pub const Frames = struct { start: u64, end: u64 };

    fn deinit(self: *Unseparated, allocator: std.mem.Allocator) void {
        self.marked.deinit(allocator);
    }

    /// Observe diarizer frame `frame`'s probabilities over all slots, of
    /// which the first `visible` are reported.
    fn observe(self: *Unseparated, allocator: std.mem.Allocator, frame: u64, row: []const f32, visible: usize, frame_ms: u32) !void {
        var peak: f32 = 0;
        var hidden = false;
        for (row, 0..) |p, slot| {
            if (p >= 0.5) self.slots |= @as(u8, 1) << @intCast(slot);
            if (slot < visible) peak = @max(peak, p) else if (p >= 0.5) hidden = true;
        }
        const all: u8 = if (row.len >= 8) 0xff else (@as(u8, 1) << @intCast(row.len)) - 1;
        const folded = self.slots == all and peak >= low and peak < high;
        if (!(folded or hidden)) return;
        const bridge = (bridge_ms + frame_ms - 1) / frame_ms;
        if (self.run_start == null or frame - self.run_last > bridge) self.run_start = frame;
        self.run_last = frame;
        if ((frame - self.run_start.? + 1) * frame_ms < min_ms) return;
        self.heard = true;
        if (self.marked.items.len != 0) {
            // A bridged gap of a run already marked is marked with it, so
            // ranges are whole runs, more than `bridge_ms` apart.
            const last = &self.marked.items[self.marked.items.len - 1];
            if (last.end > self.run_start.?) {
                last.end = frame + 1;
                return;
            }
        }
        try self.marked.append(allocator, .{ .start = frame, .end = frame + 1 });
    }

    /// Whether region frame `frame` is marked; frames before it are dropped
    /// from the queue, so frames must be asked in order.
    fn take(self: *Unseparated, frame: u64) bool {
        var drop: usize = 0;
        while (drop < self.marked.items.len and self.marked.items[drop].end <= frame) drop += 1;
        if (drop != 0) {
            std.mem.copyForwards(Frames, self.marked.items[0 .. self.marked.items.len - drop], self.marked.items[drop..]);
            self.marked.shrinkRetainingCapacity(self.marked.items.len - drop);
        }
        return self.marked.items.len != 0 and self.marked.items[0].start <= frame;
    }
};

pub const Analyzer = struct {
    allocator: std.mem.Allocator,
    config: model.Config,
    options: Options,
    plan: features_mod.LogMelPlan,
    stream: diarization.Stream,
    /// Spectrogram frames embedded and pushed into the stream.
    pushed_frames: u64 = 0,
    /// Frames already turned into regions.
    region_frames: u64 = 0,
    /// Post-processing of each visible speaker slot.
    smoothers: [model.max_speakers]smoothing.Smoother,
    /// Speakers of the last region frame.
    active: u8 = 0,
    /// Speakers ever active.
    seen: u8 = 0,
    finished: bool = false,
    /// Voices beyond the slots (`Unseparated`).
    unseparated: Unseparated = .{},
    /// Sortformer's subsampling reads 7 feature frames past each side of a
    /// group, so its embeddings come from a window with one group of context
    /// on either side: the last group pushed waits for the next push, and the
    /// group before it stays as left context. Equal to embedding the whole
    /// recording at once.
    window: std.ArrayListUnmanaged(f32) = .empty,
    /// Whether the window starts with an already embedded context group.
    window_context: bool = false,
    /// When set, every finalized row of speaker activity probabilities
    /// (`config.num_speakers` per diarizer frame) is appended here, with the
    /// analyzer's allocator, before post-processing.
    probabilities: ?*std.ArrayListUnmanaged(f32) = null,

    pub fn init(allocator: std.mem.Allocator, config: model.Config, requested: Options, backend: Backend) !Analyzer {
        if (requested.max_speakers == 0 or requested.max_speakers > model.max_speakers) return error.InvalidDiarizationConfig;
        // A limit is an upper bound: a 4-speaker Sortformer reports at most 4
        // whatever the default of 8 asks for.
        var options = requested;
        options.max_speakers = @intCast(@min(requested.max_speakers, config.num_speakers));
        if (config.sampling_rate != sample_rate) return error.UnsupportedAudioFormat;
        var plan = try features_mod.LogMelPlan.init(allocator, .{
            .sampling_rate = config.sampling_rate,
            .n_fft = config.n_fft,
            .win_length = config.win_length,
            .hop_length = config.hop_length,
            .num_mel_bins = config.num_mel_bins,
            .preemphasis = config.preemphasis,
            .normalize = false,
        });
        errdefer plan.deinit();
        const post = smoothing.Frames.fromMs(options.postProcessing(config), config.frameMs());
        const stream = try diarization.Stream.init(allocator, backend.step, config, config.profile(options.profile), backend.silence);
        return .{
            .allocator = allocator,
            .config = config,
            .options = options,
            .plan = plan,
            .stream = stream,
            .smoothers = @splat(.{ .post = post }),
        };
    }

    pub fn deinit(self: *Analyzer) void {
        self.window.deinit(self.allocator);
        self.plan.deinit();
        self.stream.deinit();
        for (&self.smoothers) |*smoother| smoother.deinit(self.allocator);
        self.unseparated.deinit(self.allocator);
    }

    /// Whether speech of a voice the diarizer had no slot for was heard.
    pub fn speakersDropped(self: *const Analyzer) bool {
        return self.unseparated.heard;
    }

    fn visibleSpeakers(self: *const Analyzer) usize {
        return self.options.max_speakers;
    }

    fn visible(self: *const Analyzer) u8 {
        return (timeline.Config{ .max_speakers = self.options.max_speakers }).mask();
    }

    /// Frames of a recording of `total` 16 kHz samples.
    pub fn totalFrames(self: *const Analyzer, total: u64) u64 {
        return total / self.config.hop_length;
    }

    /// Time covered by regions so far.
    pub fn coveredNs(self: *const Analyzer) i64 {
        return frameNs(self, self.region_frames);
    }

    fn frameNs(self: *const Analyzer, frame: u64) i64 {
        return @intCast(@as(u128, frame) * self.config.hop_length * std.time.ns_per_s / sample_rate);
    }

    pub const Range = struct { first: u64, end: u64 };

    /// 16 kHz samples needed to push the next `count` frames.
    pub fn need(self: *const Analyzer, count: u64, total: ?u64) Range {
        const last = self.pushed_frames + @max(count, 1) - 1;
        const end = self.plan.endSample(last);
        return .{ .first = self.plan.firstSample(self.pushed_frames), .end = if (total) |t| @min(t, end) else end };
    }

    /// Push the next `count` frames (a multiple of the subsampling factor)
    /// read from `pcm`, the 16 kHz samples from `pcm_start`. With `total`
    /// known and every remaining frame pushed, the stream is finished: the
    /// last partial group is zero-padded and the final region reaches the
    /// end of the recording. Appends newly final regions to `out`, which
    /// grows with the analyzer's allocator.
    pub fn advance(self: *Analyzer, backend: Backend, pcm: []const f32, pcm_start: u64, total: ?u64, count: u64, out: *std.ArrayListUnmanaged(Region)) !void {
        if (self.finished) return;
        const factor: u64 = self.config.subsampling_factor;
        const remaining: ?u64 = if (total) |t| self.totalFrames(t) -| self.pushed_frames else null;
        const frames = if (remaining) |left| @min(count, left) else count;
        const closing = remaining != null and frames == remaining.?;
        if (!closing and frames % factor != 0) return error.InvalidInputShape;
        const windowed = self.config.encoder == .sortformer;
        // Only the first advance of an analysis: later ones follow a step
        // frame closely enough that the device is still awake, and an extra
        // command buffer between frames then costs more than it saves.
        if (frames != 0 and self.pushed_frames == 0) if (backend.wake) |wake| wake(backend.context);
        if (windowed and (frames != 0 or closing)) {
            const rows = if (frames == 0) &.{} else try self.plan.rangeAlloc(self.allocator, pcm, pcm_start, total orelse std.math.maxInt(u64), self.pushed_frames, @intCast(frames));
            defer if (frames != 0) self.allocator.free(rows);
            try self.pushWindowed(backend, rows, closing);
            self.pushed_frames += frames;
        } else if (frames != 0) fused: {
            if (backend.embed_range) |embed_range| {
                if (try embed_range(backend.context, self.allocator, pcm, pcm_start, total orelse std.math.maxInt(u64), self.pushed_frames, @intCast(frames))) |embeds| {
                    defer self.allocator.free(embeds);
                    try self.stream.push(embeds);
                    self.pushed_frames += frames;
                    break :fused;
                }
            }
            const mels: usize = self.config.num_mel_bins;
            const rows = try self.plan.rangeAlloc(self.allocator, pcm, pcm_start, total orelse std.math.maxInt(u64), self.pushed_frames, @intCast(frames));
            defer self.allocator.free(rows);
            const padded_frames: usize = @intCast((frames + factor - 1) / factor * factor);
            const stacked = try self.allocator.alloc(f32, padded_frames * mels);
            defer self.allocator.free(stacked);
            @memcpy(stacked[0..rows.len], rows);
            @memset(stacked[rows.len..], 0);
            const embeds = try backend.embed(backend.context, self.allocator, stacked, padded_frames);
            defer self.allocator.free(embeds);
            try self.stream.push(embeds);
            self.pushed_frames += frames;
        }
        if (closing) {
            const all = self.totalFrames(total.?);
            try self.stream.finish(@intCast(all));
            try self.smooth();
            for (self.smoothers[0..self.visibleSpeakers()]) |*smoother| try smoother.finish(self.allocator);
            try self.emitUntil(all, out);
            // The last region reaches the exact end of the recording.
            const end_ns: i64 = @intCast(@as(u128, total.?) * std.time.ns_per_s / sample_rate);
            const covered = self.coveredNs();
            if (end_ns > covered) try self.appendRegion(out, .{ .start_ns = covered, .end_ns = end_ns, .speakers = self.active & self.visible() });
            if (end_ns == 0 and out.items.len == 0) return error.AudioTooShort;
            self.finished = true;
            return;
        }
        try self.emit(out);
    }

    /// Embed what the window holds with context on both sides and push it:
    /// every group but the last (held for its right context), or with
    /// `closing` everything left, at its exact length.
    fn pushWindowed(self: *Analyzer, backend: Backend, rows: []const f32, closing: bool) !void {
        const mels: usize = self.config.num_mel_bins;
        const factor: usize = self.config.subsampling_factor;
        const d: usize = self.config.hidden_size;
        try self.window.appendSlice(self.allocator, rows);
        const frames = self.window.items.len / mels;
        const context: usize = @intFromBool(self.window_context);
        if (closing) {
            defer {
                self.window.clearRetainingCapacity();
                self.window_context = false;
            }
            if (frames <= context * factor) return;
            const embeds = try backend.embed(backend.context, self.allocator, self.window.items, frames);
            defer self.allocator.free(embeds);
            try self.stream.push(embeds[context * d ..]);
            return;
        }
        const groups = frames / factor;
        if (groups < context + 2) return;
        const embeds = try backend.embed(backend.context, self.allocator, self.window.items, frames);
        defer self.allocator.free(embeds);
        try self.stream.push(embeds[context * d ..][0 .. (groups - context - 1) * d]);
        const keep = 2 * factor * mels;
        std.mem.copyForwards(f32, self.window.items[0..keep], self.window.items[self.window.items.len - keep ..]);
        self.window.shrinkRetainingCapacity(keep);
        self.window_context = true;
    }

    /// Groups pushed into the window but not yet into the stream.
    fn heldGroups(self: *const Analyzer) u64 {
        const groups = self.window.items.len / (self.config.num_mel_bins * self.config.subsampling_factor);
        return groups - @intFromBool(self.window_context);
    }

    /// Feed newly final activity to the smoothers.
    fn smooth(self: *Analyzer) !void {
        const probabilities = self.stream.drain();
        if (self.probabilities) |tap| try tap.appendSlice(self.allocator, probabilities);
        const s = self.config.num_speakers;
        for (0..probabilities.len / s) |i| {
            const row = probabilities[i * s ..][0..s];
            try self.unseparated.observe(self.allocator, self.smoothers[0].frames, row, self.visibleSpeakers(), self.config.frameMs());
            for (self.smoothers[0..self.visibleSpeakers()], row[0..self.visibleSpeakers()]) |*smoother, p| try smoother.push(self.allocator, p);
        }
    }

    /// Turn newly final activity into regions.
    fn emit(self: *Analyzer, out: *std.ArrayListUnmanaged(Region)) !void {
        try self.smooth();
        var horizon: u64 = std.math.maxInt(u64);
        for (self.smoothers[0..self.visibleSpeakers()]) |*smoother| horizon = @min(horizon, smoother.horizon());
        try self.emitUntil(horizon, out);
    }

    /// Regions for every frame before `end`, all of them final.
    fn emitUntil(self: *Analyzer, end: u64, out: *std.ArrayListUnmanaged(Region)) !void {
        while (self.region_frames < end) {
            const frame = self.region_frames;
            var speakers: u8 = 0;
            for (self.smoothers[0..self.visibleSpeakers()], 0..) |*smoother, speaker| {
                if (smoother.activeAt(frame)) speakers |= @as(u8, 1) << @intCast(speaker);
            }
            self.active = speakers;
            self.seen |= speakers;
            try self.appendRegion(out, .{ .start_ns = self.frameNs(frame), .end_ns = self.frameNs(frame + 1), .speakers = speakers, .unseparated = self.unseparated.take(frame) });
            self.region_frames += 1;
        }
    }

    /// `out` grows with the analyzer's allocator; equal adjacent regions merge.
    fn appendRegion(self: *Analyzer, out: *std.ArrayListUnmanaged(Region), region: Region) !void {
        if (out.items.len != 0) {
            const last = &out.items[out.items.len - 1];
            if (last.end_ns == region.start_ns and last.sameState(region)) {
                last.end_ns = region.end_ns;
                return;
            }
        }
        try out.append(self.allocator, region);
    }

    /// Every reported speaker slot has been active.
    pub fn saturated(self: *const Analyzer) bool {
        return self.seen == self.visible();
    }

    // -----------------------------------------------------------------------
    // Checkpoints

    const magic = "AFDS0004";

    /// Encoded analysis state; restoring it into an analyzer with the same
    /// model and options continues exactly where this one stopped. Caller
    /// frees.
    pub fn encode(self: *const Analyzer, allocator: std.mem.Allocator) ![]u8 {
        std.debug.assert(self.stream.probabilities.items.len == 0);
        var out: std.Io.Writer.Allocating = .init(allocator);
        errdefer out.deinit();
        const w = &out.writer;
        try w.writeAll(magic);
        const cache = &self.stream.cache;
        const d = cache.policy.hidden;
        const s = cache.policy.speakers;
        inline for (.{ self.pushed_frames, self.region_frames, self.stream.base, self.stream.received, self.stream.next, self.stream.drained }) |value| try w.writeInt(u64, value, .little);
        try w.writeAll(&.{ self.active, self.seen, @intFromBool(self.finished), @intFromBool(cache.compressed), usedBits(cache.used) });
        try w.writeInt(u32, @intCast(cache.cache_frames), .little);
        try w.writeInt(u32, @intCast(cache.fifo_frames), .little);
        try w.writeInt(u32, @intCast(self.stream.pending.items.len), .little);
        try w.writeAll(std.mem.sliceAsBytes(cache.embeds[0 .. cache.cache_frames * d]));
        try w.writeAll(std.mem.sliceAsBytes(cache.probs[0 .. cache.cache_frames * s]));
        try w.writeAll(std.mem.sliceAsBytes(cache.fifo[0 .. cache.fifo_frames * d]));
        try w.writeAll(std.mem.sliceAsBytes(self.stream.pending.items));
        try w.writeInt(u64, cache.silence_count, .little);
        try w.writeAll(std.mem.sliceAsBytes(cache.silence_mean));
        try w.writeByte(@intFromBool(self.window_context));
        try w.writeInt(u32, @intCast(self.window.items.len), .little);
        try w.writeAll(std.mem.sliceAsBytes(self.window.items));
        for (self.smoothers[0..self.visibleSpeakers()]) |*smoother| try smoother.encode(w);
        const u = &self.unseparated;
        try w.writeAll(&.{ u.slots, @intFromBool(u.heard), @intFromBool(u.run_start != null) });
        try w.writeInt(u64, u.run_start orelse 0, .little);
        try w.writeInt(u64, u.run_last, .little);
        // Only what regions have not reached yet.
        var pending: u32 = 0;
        for (u.marked.items) |run| pending += @intFromBool(run.end > self.region_frames);
        try w.writeInt(u32, pending, .little);
        for (u.marked.items) |run| if (run.end > self.region_frames) {
            try w.writeInt(u64, @max(run.start, self.region_frames), .little);
            try w.writeInt(u64, run.end, .little);
        };
        return out.toOwnedSlice();
    }

    /// Restore an `encode`d state into a fresh analyzer.
    pub fn restore(self: *Analyzer, bytes: []const u8) !void {
        if (self.pushed_frames != 0 or self.stream.received != 0) return error.InvalidSpeakerCheckpoint;
        var r: std.Io.Reader = .fixed(bytes);
        const head = r.take(magic.len) catch return error.InvalidSpeakerCheckpoint;
        if (!std.mem.eql(u8, head, magic)) return error.InvalidSpeakerCheckpoint;
        var counters: [6]u64 = undefined;
        for (&counters) |*value| value.* = r.takeInt(u64, .little) catch return error.InvalidSpeakerCheckpoint;
        const flags = r.takeArray(5) catch return error.InvalidSpeakerCheckpoint;
        const cache_frames = r.takeInt(u32, .little) catch return error.InvalidSpeakerCheckpoint;
        const fifo_frames = r.takeInt(u32, .little) catch return error.InvalidSpeakerCheckpoint;
        const pending_len = r.takeInt(u32, .little) catch return error.InvalidSpeakerCheckpoint;
        const cache = &self.stream.cache;
        const d = cache.policy.hidden;
        const s = cache.policy.speakers;
        const factor = self.config.subsampling_factor;
        if (cache_frames > cache.policy.cache_length or fifo_frames > cache.policy.fifo_length or pending_len % d != 0) return error.InvalidSpeakerCheckpoint;
        const pushed = counters[0];
        const region_frames = counters[1];
        const base = counters[2];
        const received = counters[3];
        const next = counters[4];
        const drained = counters[5];
        if (base > next or next > received or received != base + pending_len / d or region_frames > drained or
            drained > received * factor)
            return error.InvalidSpeakerCheckpoint;
        const sizes = [_]usize{ cache_frames * d, cache_frames * s, fifo_frames * d, pending_len, d + 2 };
        var total: usize = 0;
        for (sizes) |n| total += n * @sizeOf(f32);
        if (r.bufferedLen() < total) return error.InvalidSpeakerCheckpoint;
        try self.stream.pending.resize(self.allocator, pending_len);
        readFloats(&r, cache.embeds[0 .. cache_frames * d]);
        readFloats(&r, cache.probs[0 .. cache_frames * s]);
        readFloats(&r, cache.fifo[0 .. fifo_frames * d]);
        readFloats(&r, self.stream.pending.items);
        const silence_count = r.takeInt(u64, .little) catch return error.InvalidSpeakerCheckpoint;
        readFloats(&r, cache.silence_mean);
        const window_context = (r.takeByte() catch return error.InvalidSpeakerCheckpoint) != 0;
        const window_len = r.takeInt(u32, .little) catch return error.InvalidSpeakerCheckpoint;
        const group = self.config.num_mel_bins * factor;
        if (window_len % group != 0 or window_len > 2 * group or (window_context and window_len == 0) or
            (self.config.encoder != .sortformer and window_len != 0) or r.bufferedLen() < window_len * @sizeOf(f32))
            return error.InvalidSpeakerCheckpoint;
        try self.window.resize(self.allocator, window_len);
        readFloats(&r, self.window.items);
        self.window_context = window_context;
        // Every pushed group reached the stream unless the window holds it.
        if (received + self.heldGroups() != std.math.divCeil(u64, pushed, factor) catch unreachable) return error.InvalidSpeakerCheckpoint;
        for (self.smoothers[0..self.visibleSpeakers()]) |*smoother| {
            try smoother.decode(self.allocator, &r);
            // Every frame the stream released was smoothed, and regions
            // stop at the smoother's horizon.
            if (smoother.frames != drained or region_frames > smoother.frames) return error.InvalidSpeakerCheckpoint;
        }
        const unseparated_flags = r.takeArray(3) catch return error.InvalidSpeakerCheckpoint;
        const run_start = r.takeInt(u64, .little) catch return error.InvalidSpeakerCheckpoint;
        const run_last = r.takeInt(u64, .little) catch return error.InvalidSpeakerCheckpoint;
        const marked_len = r.takeInt(u32, .little) catch return error.InvalidSpeakerCheckpoint;
        if (unseparated_flags[1] > 1 or unseparated_flags[2] > 1 or marked_len > drained or r.bufferedLen() != @as(usize, marked_len) * 16) return error.InvalidSpeakerCheckpoint;
        try self.unseparated.marked.resize(self.allocator, marked_len);
        var marked_end = region_frames;
        for (self.unseparated.marked.items) |*run| {
            run.start = r.takeInt(u64, .little) catch unreachable;
            run.end = r.takeInt(u64, .little) catch unreachable;
            if (run.start < marked_end or run.end <= run.start or run.end > drained) return error.InvalidSpeakerCheckpoint;
            marked_end = run.end;
        }
        if (unseparated_flags[2] != 0 and (run_start > run_last or run_last >= drained)) return error.InvalidSpeakerCheckpoint;
        self.unseparated.slots = unseparated_flags[0];
        self.unseparated.heard = unseparated_flags[1] != 0;
        self.unseparated.run_start = if (unseparated_flags[2] != 0) run_start else null;
        self.unseparated.run_last = run_last;
        if (r.bufferedLen() != 0) return error.InvalidSpeakerCheckpoint;
        for ([_][]const f32{ cache.embeds[0 .. cache_frames * d], cache.probs[0 .. cache_frames * s], cache.fifo[0 .. fifo_frames * d], self.stream.pending.items, cache.silence_mean }) |values| {
            for (values) |v| if (!std.math.isFinite(v)) return error.InvalidSpeakerCheckpoint;
        }
        cache.cache_frames = cache_frames;
        cache.fifo_frames = fifo_frames;
        cache.compressed = flags[3] != 0;
        cache.silence_count = silence_count;
        cache.used = usedFromBits(flags[4]);
        self.stream.base = @intCast(base);
        self.stream.received = @intCast(received);
        self.stream.next = @intCast(next);
        self.stream.drained = @intCast(drained);
        self.pushed_frames = pushed;
        self.region_frames = region_frames;
        self.active = flags[0];
        self.seen = flags[1];
        self.finished = flags[2] != 0;
    }

    fn readFloats(r: *std.Io.Reader, out: []f32) void {
        const bytes = r.take(out.len * @sizeOf(f32)) catch unreachable;
        @memcpy(std.mem.sliceAsBytes(out), bytes);
    }

    fn usedBits(used: [model.max_speakers]bool) u8 {
        var bits: u8 = 0;
        for (used, 0..) |flag, i| if (flag) {
            bits |= @as(u8, 1) << @intCast(i);
        };
        return bits;
    }

    fn usedFromBits(bits: u8) [model.max_speakers]bool {
        var used: [model.max_speakers]bool = undefined;
        for (&used, 0..) |*flag, i| flag.* = bits & (@as(u8, 1) << @intCast(i)) != 0;
        return used;
    }
};

/// The 16 kHz samples an analysis step pushes: `pcm` starts at sample
/// `first`; `total` is the recording's length once the source has ended,
/// and `source_total` that length at the source rate.
pub const StepInput = struct {
    pcm: []f32,
    first: u64,
    total: ?u64,
    source_total: ?u64,
};

/// Read the source audio the analyzer's next `step_frames` need through
/// `provider` (a `media_chunking_audio.Provider`) and resample it to 16 kHz
/// exactly as a whole-recording pass would. Only that window is held. A
/// short read is the end of an open-ended source. `pcm` is allocated with
/// `allocator`; the caller frees it.
pub fn readStep(analyzer: *const Analyzer, provider: anytype, allocator: std.mem.Allocator, step_frames: u64) !StepInput {
    const rate = provider.sample_rate;
    const known_total: ?u64 = if (provider.final_samples) |length| length(provider.context) else provider.samples;
    var total16: ?u64 = if (known_total) |samples| resampledLength(samples, rate) else null;
    var wanted = analyzer.need(step_frames, total16);
    var source = sourceRange(wanted.first, wanted.end, rate);
    if (known_total) |samples| source.end = @min(source.end, samples);
    const source_first = std.math.cast(usize, source.first) orelse return error.TimestampOverflow;
    const source_end = std.math.cast(usize, @max(source.end, source.first)) orelse return error.TimestampOverflow;
    var lease = try provider.read(provider.context, allocator, source_first, source_end);
    defer lease.deinit(allocator);
    const got = lease.pcm.samples;
    for (got) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudio;
    var total = known_total;
    if (total == null and got.len < source_end - source_first) {
        total = source_first + got.len;
        total16 = resampledLength(total.?, rate);
        wanted = analyzer.need(step_frames, total16);
    }
    if (total16) |t| wanted.end = @min(wanted.end, t);
    const pcm = if (wanted.end > wanted.first)
        try resampleRange(allocator, got, source.first, rate, total, wanted.first, wanted.end)
    else
        try allocator.alloc(f32, 0);
    return .{ .pcm = pcm, .first = wanted.first, .total = total16, .source_total = total };
}

/// Length of a recording of `source_samples` at `source_rate` once resampled
/// to 16 kHz, as `copyOrResample` computes it.
pub fn resampledLength(source_samples: u64, source_rate: u32) u64 {
    if (source_rate == sample_rate) return source_samples;
    return @intFromFloat(@as(f64, @floatFromInt(source_samples)) / (@as(f64, @floatFromInt(source_rate)) / sample_rate));
}

/// Source samples `[first, end)` that 16 kHz samples `[first16, end16)`
/// interpolate between.
pub fn sourceRange(first16: u64, end16: u64, source_rate: u32) Analyzer.Range {
    if (source_rate == sample_rate) return .{ .first = first16, .end = end16 };
    const ratio = @as(f64, @floatFromInt(source_rate)) / sample_rate;
    const first: u64 = @intFromFloat(@floor(@as(f64, @floatFromInt(first16)) * ratio));
    const last: u64 = @intFromFloat(@floor(@as(f64, @floatFromInt(end16 -| 1)) * ratio));
    return .{ .first = first, .end = last + 2 };
}

/// 16 kHz samples `[first16, end16)` of a recording, linearly interpolated
/// exactly as a whole-recording `copyOrResample` would produce them. `source`
/// holds source samples from `source_first` and covers `sourceRange` (clipped
/// to `source_total` when known). Caller frees.
pub fn resampleRange(allocator: std.mem.Allocator, source: []const f32, source_first: u64, source_rate: u32, source_total: ?u64, first16: u64, end16: u64) ![]f32 {
    const out = try allocator.alloc(f32, end16 - first16);
    errdefer allocator.free(out);
    if (source_rate == sample_rate) {
        if (first16 < source_first or end16 > source_first + source.len) return error.InvalidInputShape;
        @memcpy(out, source[first16 - source_first ..][0..out.len]);
        return out;
    }
    const ratio = @as(f64, @floatFromInt(source_rate)) / sample_rate;
    for (out, first16..) |*value, j| {
        const position = @as(f64, @floatFromInt(j)) * ratio;
        const idx0: u64 = @intFromFloat(@floor(position));
        var idx1 = idx0 + 1;
        if (source_total) |total| idx1 = @min(idx1, total - 1);
        if (idx0 < source_first or idx1 >= source_first + source.len) return error.InvalidInputShape;
        const frac: f32 = @floatCast(position - @as(f64, @floatFromInt(idx0)));
        value.* = source[idx0 - source_first] * (1.0 - frac) + source[idx1 - source_first] * frac;
    }
    return out;
}

test "ranged resampling matches one whole-recording pass" {
    const a = std.testing.allocator;
    const generic = @import("inference_audio");
    for ([_]u32{ 44100, 48000, 8000, 16000 }) |rate| {
        const source = try a.alloc(f32, rate * 2 + 13);
        defer a.free(source);
        for (source, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.01);
        const whole = try generic.copyOrResample(a, source, rate, sample_rate);
        defer a.free(whole);
        try std.testing.expectEqual(resampledLength(source.len, rate), whole.len);
        const first16: u64 = 7001;
        const end16: u64 = @min(whole.len, 20000);
        const range = sourceRange(first16, end16, rate);
        const end = @min(range.end, source.len);
        const piece = try resampleRange(a, source[range.first..end], range.first, rate, source.len, first16, end16);
        defer a.free(piece);
        try std.testing.expectEqualSlices(f32, whole[first16..end16], piece);
        // The recording's last samples interpolate against its final sample.
        const tail_range = sourceRange(whole.len - 5, whole.len, rate);
        const tail = try resampleRange(a, source[tail_range.first..@min(tail_range.end, source.len)], tail_range.first, rate, source.len, whole.len - 5, whole.len);
        defer a.free(tail);
        try std.testing.expectEqualSlices(f32, whole[whole.len - 5 ..], tail);
    }
}

/// Upper bound of an encoded checkpoint for `config` and `profile`.
pub fn maxEncodedBytes(config: model.Config, profile: model.Profile) usize {
    const d: usize = config.hidden_size;
    const s: usize = config.num_speakers;
    const pending = (profile.chunk_length + profile.right_context + profile.left_context + config.subsampling_factor) * d;
    // Kept runs a smoother holds back: at most one per two frames of its
    // look-ahead, which the post-processing bounds.
    var lookahead: u64 = 0;
    for (config.post_processing) |post| {
        const frames = smoothing.Frames.fromMs(post, config.frameMs());
        lookahead = @max(lookahead, frames.pad_onset + frames.pad_offset + frames.min_speech + frames.min_silence + 2);
    }
    const smoother = 3 + 3 * 8 + 4 + 16 * (lookahead / 2 + 1);
    const window = 2 * config.subsampling_factor * config.num_mel_bins;
    // Unseparated speech: flags, the run, and marked ranges regions have
    // not reached, which lag the stream by the smoothers' look-ahead.
    const unseparated = 3 + 8 + 8 + 4 + 16 * (lookahead / 2 + 1);
    return 8 + 6 * 8 + 5 + 3 * 4 + 8 + 5 + 4 * (config.speaker_cache_length * (d + s) + profile.fifo_length * d + pending + d + window) + s * smoother + unseparated;
}

// ---------------------------------------------------------------------------
// Tests use a stub model: the embedding of a group is the mean of its first
// mel bin, and speaker 0 is active wherever that is above the mean of the
// recording's loud part, speaker 1 elsewhere when the group is not silent.

const Stub = struct {
    factor: usize = 2,
    hidden: usize,
    loud: f32,
    quiet: f32,
    silence: [4]f32 = @splat(0),

    fn embed(raw: *anyopaque, allocator: std.mem.Allocator, features: []const f32, frames: usize) anyerror![]f32 {
        const self: *Stub = @ptrCast(@alignCast(raw));
        const mels = features.len / frames;
        const groups = frames / self.factor;
        const out = try allocator.alloc(f32, groups * self.hidden);
        for (0..groups) |g| {
            var level: f32 = 0;
            for (0..self.factor) |sub| level += features[(g * self.factor + sub) * mels];
            @memset(out[g * self.hidden ..][0..self.hidden], level / @as(f32, @floatFromInt(self.factor)));
        }
        return out;
    }

    fn step(raw: *anyopaque, allocator: std.mem.Allocator, embeds: []const f32, rows: usize) anyerror![]f32 {
        const self: *Stub = @ptrCast(@alignCast(raw));
        const out = try allocator.alloc(f32, rows * self.factor * 8);
        for (0..rows) |row| for (0..self.factor) |sub| {
            const frame = out[(row * self.factor + sub) * 8 ..][0..8];
            @memset(frame, -9);
            const level = embeds[row * 4];
            if (level > self.loud) frame[0] = 9 else if (level > self.quiet) frame[1] = 9;
        };
        return out;
    }

    /// Thresholds halfway between the loud, quiet and silent parts' levels.
    fn calibrated(a: std.mem.Allocator, pcm: []const f32) !Stub {
        const config = testConfig();
        var features = try features_mod.computeLogMel(a, .{ .num_mel_bins = config.num_mel_bins, .normalize = false }, pcm);
        defer features.deinit(a);
        const mels = config.num_mel_bins;
        const level = struct {
            fn at(f: features_mod.Features, m: usize, frame: usize) f32 {
                return f.data[frame * m];
            }
        }.at;
        const loud = level(features, mels, 25);
        const quiet = level(features, mels, 75);
        const silent = level(features, mels, 125);
        return .{ .hidden = 4, .loud = (loud + quiet) / 2, .quiet = (quiet + silent) / 2 };
    }

    fn backend(self: *Stub) Backend {
        return .{ .context = self, .embed = embed, .step = .{ .context = self, .run = step }, .silence = &self.silence };
    }
};

fn testConfig() model.Config {
    var config = model.Config{ .hidden_size = 4, .num_attention_heads = 1, .num_mel_bins = 8, .subsampling_factor = 2, .speaker_cache_length = 16 };
    config.offline = .{ .chunk_length = 5, .right_context = 2, .fifo_length = 3, .speaker_cache_update_period = 2 };
    return config;
}

fn testAudio(a: std.mem.Allocator, samples: usize) ![]f32 {
    const pcm = try a.alloc(f32, samples);
    // Loud tone, quiet tone, silence, loud tone: 0.5 s each.
    for (pcm, 0..) |*x, i| {
        const t = @as(f32, @floatFromInt(i)) / sample_rate;
        const part = i / (sample_rate / 2) % 4;
        const amplitude: f32 = switch (part) {
            0, 3 => 0.5,
            1 => 0.01,
            else => 0,
        };
        x.* = amplitude * @sin(2 * std.math.pi * 300 * t);
    }
    return pcm;
}

fn analyzeAll(a: std.mem.Allocator, stub: *Stub, pcm: []const f32, pieces: []const u64) !std.ArrayListUnmanaged(Region) {
    return analyzeWith(a, testConfig(), stub.backend(), pcm, pieces);
}

fn analyzeWith(a: std.mem.Allocator, config: model.Config, backend: Backend, pcm: []const f32, pieces: []const u64) !std.ArrayListUnmanaged(Region) {
    var analyzer = try Analyzer.init(a, config, .{}, backend);
    defer analyzer.deinit();
    var regions: std.ArrayListUnmanaged(Region) = .empty;
    errdefer regions.deinit(a);
    for (pieces) |count| {
        const range = analyzer.need(count, pcm.len);
        try analyzer.advance(backend, pcm[range.first..range.end], range.first, pcm.len, count, &regions);
    }
    return regions;
}

/// Like Sortformer's subsampling, a group's embedding reads frames past both
/// ends of the group (one each side here), and a partial last group counts.
const NeighborStub = struct {
    stub: Stub,

    fn embed(raw: *anyopaque, allocator: std.mem.Allocator, features: []const f32, frames: usize) anyerror![]f32 {
        const self: *NeighborStub = @ptrCast(@alignCast(raw));
        const mels = features.len / frames;
        const groups = (frames + 1) / 2;
        const out = try allocator.alloc(f32, groups * self.stub.hidden);
        for (0..groups) |g| {
            var level: f32 = 0;
            var count: f32 = 0;
            for (2 * g -| 1..@min(2 * g + 3, frames)) |frame| {
                level += features[frame * mels];
                count += 1;
            }
            @memset(out[g * self.stub.hidden ..][0..self.stub.hidden], level / count);
        }
        return out;
    }

    fn backend(self: *NeighborStub) Backend {
        return .{ .context = self, .embed = embed, .step = .{ .context = &self.stub, .run = Stub.step }, .silence = &self.stub.silence };
    }
};

test "windowed sortformer embeddings stream and resume exactly like one pass" {
    const a = std.testing.allocator;
    const pcm = try testAudio(a, 2 * sample_rate + 197);
    defer a.free(pcm);
    var neighbors = NeighborStub{ .stub = try Stub.calibrated(a, pcm) };
    var config = testConfig();
    config.encoder = .sortformer;
    var whole = try analyzeWith(a, config, neighbors.backend(), pcm, &.{1000});
    defer whole.deinit(a);
    var pieces = try analyzeWith(a, config, neighbors.backend(), pcm, &.{ 2, 6, 2, 4, 60, 2, 1000 });
    defer pieces.deinit(a);
    try std.testing.expectEqualSlices(Region, whole.items, pieces.items);
    var heard: u8 = 0;
    for (whole.items) |region| heard |= region.speakers;
    try std.testing.expectEqual(@as(u8, 0b11), heard);

    var first = try Analyzer.init(a, config, .{}, neighbors.backend());
    defer first.deinit();
    var regions: std.ArrayListUnmanaged(Region) = .empty;
    defer regions.deinit(a);
    var range = first.need(42, pcm.len);
    try first.advance(neighbors.backend(), pcm[range.first..range.end], range.first, pcm.len, 42, &regions);
    try std.testing.expect(first.window.items.len != 0);
    const saved = try first.encode(a);
    defer a.free(saved);
    try std.testing.expect(saved.len <= maxEncodedBytes(config, config.offline));
    var resumed = try Analyzer.init(a, config, .{}, neighbors.backend());
    defer resumed.deinit();
    try resumed.restore(saved);
    range = resumed.need(1000, pcm.len);
    try resumed.advance(neighbors.backend(), pcm[range.first..range.end], range.first, pcm.len, 1000, &regions);
    try std.testing.expectEqualSlices(Region, whole.items, regions.items);
}

test "incremental analysis matches one pass and covers the whole recording" {
    const a = std.testing.allocator;
    const pcm = try testAudio(a, 2 * sample_rate + 37);
    defer a.free(pcm);
    var stub = try Stub.calibrated(a, pcm);
    var whole = try analyzeAll(a, &stub, pcm, &.{1000});
    defer whole.deinit(a);
    var pieces = try analyzeAll(a, &stub, pcm, &.{ 2, 16, 4, 60, 2, 1000 });
    defer pieces.deinit(a);
    try std.testing.expectEqualSlices(Region, whole.items, pieces.items);
    try std.testing.expectEqual(@as(i64, 0), whole.items[0].start_ns);
    try std.testing.expectEqual(@as(i64, @intCast(@as(u128, pcm.len) * std.time.ns_per_s / sample_rate)), whole.items[whole.items.len - 1].end_ns);
    // Loud speech is speaker 0 at the start.
    try std.testing.expectEqual(@as(u8, 0b01), whole.items[0].speakers);
    var heard: u8 = 0;
    for (whole.items) |region| heard |= region.speakers;
    try std.testing.expectEqual(@as(u8, 0b11), heard);
}

test "analysis wakes its backend once, before the first features" {
    const a = std.testing.allocator;
    const pcm = try testAudio(a, 2 * sample_rate);
    defer a.free(pcm);
    const Waking = struct {
        stub: Stub,
        wakes: usize = 0,
        embeds_at_wake: usize = 0,
        embeds: usize = 0,

        fn embed(raw: *anyopaque, allocator: std.mem.Allocator, features: []const f32, frames: usize) anyerror![]f32 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.embeds += 1;
            return Stub.embed(&self.stub, allocator, features, frames);
        }

        fn wake(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.wakes += 1;
            self.embeds_at_wake = self.embeds;
        }

        fn backend(self: *@This()) Backend {
            return .{ .context = self, .embed = embed, .step = .{ .context = &self.stub, .run = Stub.step }, .silence = &self.stub.silence, .wake = wake };
        }
    };
    var waking = Waking{ .stub = try Stub.calibrated(a, pcm) };
    var analyzer = try Analyzer.init(a, testConfig(), .{}, waking.backend());
    defer analyzer.deinit();
    var regions: std.ArrayListUnmanaged(Region) = .empty;
    defer regions.deinit(a);
    for ([_]u64{ 16, 60, 1000 }) |count| {
        const range = analyzer.need(count, pcm.len);
        try analyzer.advance(waking.backend(), pcm[range.first..range.end], range.first, pcm.len, count, &regions);
    }
    try std.testing.expect(analyzer.finished);
    try std.testing.expect(waking.embeds >= 3);
    try std.testing.expectEqual(@as(usize, 1), waking.wakes);
    try std.testing.expectEqual(@as(usize, 0), waking.embeds_at_wake);
}

test "analysis checkpoints resume exactly" {
    const a = std.testing.allocator;
    const pcm = try testAudio(a, 2 * sample_rate);
    defer a.free(pcm);
    var stub = try Stub.calibrated(a, pcm);
    var whole = try analyzeAll(a, &stub, pcm, &.{1000});
    defer whole.deinit(a);

    var first = try Analyzer.init(a, testConfig(), .{}, stub.backend());
    defer first.deinit();
    var regions: std.ArrayListUnmanaged(Region) = .empty;
    defer regions.deinit(a);
    var range = first.need(40, pcm.len);
    try first.advance(stub.backend(), pcm[range.first..range.end], range.first, pcm.len, 40, &regions);
    const saved = try first.encode(a);
    defer a.free(saved);
    try std.testing.expect(saved.len <= maxEncodedBytes(testConfig(), testConfig().offline));

    var resumed = try Analyzer.init(a, testConfig(), .{}, stub.backend());
    defer resumed.deinit();
    try resumed.restore(saved);
    range = resumed.need(1000, pcm.len);
    try resumed.advance(stub.backend(), pcm[range.first..range.end], range.first, pcm.len, 1000, &regions);
    try std.testing.expectEqualSlices(Region, whole.items, regions.items);
    try std.testing.expect(resumed.finished);

    var corrupt = try a.dupe(u8, saved);
    defer a.free(corrupt);
    corrupt[8] +%= 1;
    var rejected = try Analyzer.init(a, testConfig(), .{}, stub.backend());
    defer rejected.deinit();
    try std.testing.expectError(error.InvalidSpeakerCheckpoint, rejected.restore(corrupt));
}

test "live speakers advance on group-aligned packets before EOF" {
    const a = std.testing.allocator;
    const pcm = try testAudio(a, 2 * sample_rate);
    defer a.free(pcm);
    var stub = try Stub.calibrated(a, pcm);
    try std.testing.expectError(error.InvalidDiarizationConfig, Analyzer.init(a, testConfig(), .{ .max_speakers = 9 }, stub.backend()));
    var live = try @import("live_speakers.zig").LiveSpeakers.init(a, testConfig(), stub.backend(), .offline, 2, null);
    defer live.deinit();
    var packets = std.mem.window(f32, pcm, 320, 320);
    while (packets.next()) |packet| {
        try live.feed(packet);
        try std.testing.expect(live.pending.items.len <= 640);
    }
    try std.testing.expect(live.coveredMs() > 0);
    try live.finish();
    try std.testing.expectEqual(2000, live.coveredMs());
    var bulk = try @import("live_speakers.zig").LiveSpeakers.init(a, testConfig(), stub.backend(), .offline, 2, null);
    defer bulk.deinit();
    try bulk.feed(pcm);
    try std.testing.expect(bulk.pending.capacity < pcm.len);
    try bulk.finish();
    try std.testing.expectEqualSlices(Region, live.timeline.spans.items, bulk.timeline.spans.items);
}

test "diarization pads a partial Nemotron stack with a non-power-of-two factor" {
    const a = std.testing.allocator;
    var config = testConfig();
    config.subsampling_factor = 3;
    try config.validate();
    var stub = Stub{ .hidden = 4, .loud = 0, .quiet = -2, .factor = 3 };
    const pcm = try testAudio(a, 10 * config.hop_length);
    defer a.free(pcm);
    var regions = try analyzeWith(a, config, stub.backend(), pcm, &.{ 6, 4 });
    defer regions.deinit(a);
    try std.testing.expectEqual(100 * std.time.ns_per_ms, regions.items[regions.items.len - 1].end_ns);
}

fn observeRows(u: *Unseparated, a: std.mem.Allocator, first: u64, count: u64, row: []const f32, visible: usize) !void {
    for (0..count) |i| try u.observe(a, first + i, row, visible, 10);
}

test "a voice past the slots is heard once every slot is used and it holds a low peak" {
    const a = std.testing.allocator;
    var u = Unseparated{};
    defer u.deinit(a);
    // Eight speakers, each heard clearly for a second.
    for (0..8) |slot| {
        var row = @as([8]f32, @splat(0.01));
        row[slot] = 0.97;
        try observeRows(&u, a, slot * 100, 100, &row, 8);
    }
    try std.testing.expect(!u.heard);
    // A separated speaker hesitating under 0.8 for 0.9 s is not a ninth.
    var low = @as([8]f32, @splat(0.01));
    low[3] = 0.6;
    try observeRows(&u, a, 800, 90, &low, 8);
    var clear = @as([8]f32, @splat(0.01));
    clear[3] = 0.95;
    try observeRows(&u, a, 890, 50, &clear, 8);
    try std.testing.expect(!u.heard);
    // A folded voice: 3 s at a 0.6 peak, with a 50 ms dip bridged.
    try observeRows(&u, a, 940, 150, &low, 8);
    try observeRows(&u, a, 1090, 5, &clear, 8);
    try observeRows(&u, a, 1095, 145, &low, 8);
    try std.testing.expect(u.heard);
    // Marked from two seconds into the run, not before.
    try std.testing.expect(!u.take(1100));
    try std.testing.expect(u.take(1140));
    try std.testing.expect(u.take(1239));
    try std.testing.expect(!u.take(1240));
}

test "speech before every slot is used is never unseparated, a hidden slot always is" {
    const a = std.testing.allocator;
    var u = Unseparated{};
    defer u.deinit(a);
    var low = @as([8]f32, @splat(0.01));
    low[0] = 0.6;
    try observeRows(&u, a, 0, 500, &low, 8);
    try std.testing.expect(!u.heard);
    // Four speakers reported: a fifth slot active for 2 s is a dropped voice.
    var fifth = @as([8]f32, @splat(0.01));
    fifth[4] = 0.97;
    try observeRows(&u, a, 500, 150, &fifth, 4);
    try std.testing.expect(!u.heard);
    try observeRows(&u, a, 650, 60, &fifth, 4);
    try std.testing.expect(u.heard);
}

test "unseparated speech survives a checkpoint" {
    const a = std.testing.allocator;
    const pcm = try testAudio(a, 2 * sample_rate);
    defer a.free(pcm);
    var stub = try Stub.calibrated(a, pcm);
    var first = try Analyzer.init(a, testConfig(), .{}, stub.backend());
    defer first.deinit();
    var regions: std.ArrayListUnmanaged(Region) = .empty;
    defer regions.deinit(a);
    const range = first.need(40, pcm.len);
    try first.advance(stub.backend(), pcm[range.first..range.end], range.first, pcm.len, 40, &regions);
    const drained: u64 = first.smoothers[0].frames;
    try std.testing.expect(drained >= 2);
    first.unseparated.slots = 0xff;
    first.unseparated.heard = true;
    first.unseparated.run_start = drained - 2;
    first.unseparated.run_last = drained - 1;
    // One range already reached by regions (dropped), one still pending.
    if (first.region_frames > 0) try first.unseparated.marked.append(a, .{ .start = 0, .end = first.region_frames });
    try first.unseparated.marked.append(a, .{ .start = drained - 1, .end = drained });
    const saved = try first.encode(a);
    defer a.free(saved);
    try std.testing.expect(saved.len <= maxEncodedBytes(testConfig(), testConfig().offline));
    var resumed = try Analyzer.init(a, testConfig(), .{}, stub.backend());
    defer resumed.deinit();
    try resumed.restore(saved);
    try std.testing.expect(resumed.speakersDropped());
    try std.testing.expectEqual(@as(?u64, drained - 2), resumed.unseparated.run_start);
    try std.testing.expectEqual(@as(usize, 1), resumed.unseparated.marked.items.len);
    try std.testing.expect(resumed.unseparated.take(drained - 1));
}

test "the folded ninth speaker of a recorded mix is heard and eight speakers are not" {
    // Probabilities from `antfly-inference-dev diarize --format probs`
    // saved as ours-<mix>.npy for the 180 s read-speech mixes.
    const dir = @import("antfly_platform").env.getenv("ANTFLY_DIARIZATION_PROBS_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    inline for (.{ .{ "mix_s8_o00", false }, .{ "mix_s8_o10", false }, .{ "mix_s8_o30", false }, .{ "mix_s9_o00", true }, .{ "mix_s9_o10", true }, .{ "mix_s9_o30", true } }) |case| {
        const path = try std.fs.path.join(a, &.{ dir, "ours-" ++ case[0] ++ ".npy" });
        defer a.free(path);
        const bytes = try @import("../util/c_file.zig").readFile(a, path);
        defer a.free(bytes);
        const header = std.mem.readInt(u16, bytes[8..10], .little);
        const body = bytes[10 + header ..];
        const values = try a.alloc(f32, body.len / 4);
        defer a.free(values);
        for (values, 0..) |*v, i| v.* = @bitCast(std.mem.readInt(u32, body[i * 4 ..][0..4], .little));
        var u = Unseparated{};
        defer u.deinit(a);
        for (0..values.len / 8) |frame| try u.observe(a, frame, values[frame * 8 ..][0..8], 8, 10);
        std.testing.expectEqual(case[1], u.heard) catch |err| {
            std.debug.print("{s}: heard={}\n", .{ case[0], u.heard });
            return err;
        };
    }
}

test "strict post-processing leaves a half-second pause within a turn silent; the shipped profile fills it" {
    const a = std.testing.allocator;
    const config = model.Config{};
    // One speaker: 2 s of speech, a 0.5 s pause, 2 s more (10 ms frames).
    const frame_ms = config.frameMs();
    const run = 2000 / frame_ms;
    const pause = 500 / frame_ms;
    inline for (.{ .{ Options{}, true }, .{ Options{ .min_silence_ms = 0 }, false } }) |case| {
        var smoother = smoothing.Smoother{ .post = smoothing.Frames.fromMs(case[0].postProcessing(config), frame_ms) };
        defer smoother.deinit(a);
        for (0..2 * run + pause) |frame| try smoother.push(a, if (frame >= run and frame < run + pause) 0.02 else 0.97);
        try smoother.finish(a);
        try std.testing.expect(smoother.activeAt(run / 2));
        // The middle of the pause, past either run's padding.
        try std.testing.expectEqual(case[1], smoother.activeAt(run + pause / 2));
        try std.testing.expect(smoother.activeAt(run + pause + run / 2));
    }
    // The shipped offline profile is the merging one.
    try std.testing.expectEqual(@as(u32, 750), (Options{}).postProcessing(config).min_silence_ms);
    try std.testing.expectEqual(@as(u32, 0), (Options{ .min_silence_ms = 0 }).postProcessing(config).min_silence_ms);
}
