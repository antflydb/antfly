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

//! Chunked speaker diarization with an Arrival-Order Speaker Cache
//! (streaming Sortformer), independent of the encoder backend.
//!
//! Every chunk of encoder embeddings is scored together with the speaker
//! cache (frames chosen to represent each speaker seen so far, in arrival
//! order) and a FIFO of the most recent frames. When the FIFO overflows, its
//! oldest frames move to the cache; when the cache overflows, it is
//! compressed to the highest-scoring frames per speaker plus reserved silence
//! slots. Speaker slots therefore keep their identity for the whole
//! recording. The policy follows `Nemotron3DiarizationSpeakerCache` in
//! Hugging Face `transformers`.

const std = @import("std");
const model = @import("../models/nemotron3_diarization.zig");
const smoothing = @import("speaker_smoothing.zig");

/// One encoder step: host embeddings `[rows, hidden]` to logits
/// `[rows * subsampling_factor, speakers]`. The result is owned by the caller.
pub const Step = struct {
    context: *anyopaque,
    run: *const fn (context: *anyopaque, allocator: std.mem.Allocator, embeds: []const f32, rows: usize) anyerror![]f32,
};

pub const CachePolicy = struct {
    hidden: usize,
    speakers: usize,
    subsampling_factor: usize,
    cache_length: usize,
    fifo_length: usize,
    update_period: usize,
    silence_frames: usize,
    score_threshold: f32,
    latest_frames_boost: f32,
    min_positive_scores: usize,
    strong_boosted_frames: usize,
    weak_boosted_frames: usize,
    /// Fill silence slots with the running mean of popped frames whose
    /// probabilities sum below `silence_threshold` (Sortformer), rather than
    /// the model's learned silence embedding (Nemotron 3).
    running_silence: bool = false,
    silence_threshold: f32 = 0,

    pub fn init(config: model.Config, profile: model.Profile) CachePolicy {
        const speakers: usize = config.num_speakers;
        const silence: usize = config.silence_frames_per_speaker;
        const budget: f32 = @floatFromInt(config.speaker_cache_length / speakers - silence);
        return .{
            .hidden = config.hidden_size,
            .speakers = speakers,
            .subsampling_factor = config.subsampling_factor,
            .cache_length = config.speaker_cache_length,
            .fifo_length = profile.fifo_length,
            .update_period = profile.speaker_cache_update_period,
            .silence_frames = silence,
            .score_threshold = config.prediction_score_threshold,
            .latest_frames_boost = config.latest_frames_score_boost,
            .min_positive_scores = @intFromFloat(@floor(budget * config.min_positive_scores_rate)),
            .strong_boosted_frames = @intFromFloat(@floor(budget * config.strong_boost_rate)),
            .weak_boosted_frames = @intFromFloat(@floor(budget * config.weak_boost_rate)),
            .running_silence = config.encoder == .sortformer,
            .silence_threshold = config.sortformer.silence_threshold,
        };
    }
};

pub const SpeakerCache = struct {
    allocator: std.mem.Allocator,
    policy: CachePolicy,
    /// `[cache_length, hidden]` and `[cache_length, speakers]`.
    embeds: []f32,
    probs: []f32,
    /// `[fifo_length, hidden]`.
    fifo: []f32,
    cache_frames: usize = 0,
    fifo_frames: usize = 0,
    compressed: bool = false,
    /// True once any speaker slot was active in a frame that reached the
    /// cache, per slot.
    used: [model.max_speakers]bool = @splat(false),
    /// With `policy.running_silence`: the mean of the silent frames popped so
    /// far `[hidden]` (zero before any) and how many there were.
    silence_mean: []f32,
    silence_count: u64 = 0,

    pub fn init(allocator: std.mem.Allocator, policy: CachePolicy) !SpeakerCache {
        if (policy.speakers == 0 or policy.speakers > model.max_speakers) return error.InvalidSpeakerCachePolicy;
        const embeds = try allocator.alloc(f32, policy.cache_length * policy.hidden);
        errdefer allocator.free(embeds);
        const probs = try allocator.alloc(f32, policy.cache_length * policy.speakers);
        errdefer allocator.free(probs);
        const fifo = try allocator.alloc(f32, policy.fifo_length * policy.hidden);
        errdefer allocator.free(fifo);
        const silence_mean = try allocator.alloc(f32, policy.hidden);
        @memset(embeds, 0);
        @memset(probs, 0);
        @memset(fifo, 0);
        @memset(silence_mean, 0);
        return .{ .allocator = allocator, .policy = policy, .embeds = embeds, .probs = probs, .fifo = fifo, .silence_mean = silence_mean };
    }

    pub fn deinit(self: *SpeakerCache) void {
        self.allocator.free(self.embeds);
        self.allocator.free(self.probs);
        self.allocator.free(self.fifo);
        self.allocator.free(self.silence_mean);
    }

    /// Fold popped frames whose probabilities sum below the threshold into
    /// the running silence mean, as NeMo's `_get_silence_profile` does.
    fn updateSilence(self: *SpeakerCache, embeds: []const f32, probs: []const f32, frames: usize) !void {
        const d = self.policy.hidden;
        const s = self.policy.speakers;
        const sum = try self.allocator.alloc(f32, d);
        defer self.allocator.free(sum);
        @memset(sum, 0);
        var added: u64 = 0;
        for (0..frames) |frame| {
            var total: f32 = 0;
            for (probs[frame * s ..][0..s]) |p| total += p;
            if (total >= self.policy.silence_threshold) continue;
            for (sum, embeds[frame * d ..][0..d]) |*acc, x| acc.* += x;
            added += 1;
        }
        if (added == 0) return;
        // mean' = (mean * n + sum) / (n + k), one batch per pop.
        const n: f32 = @floatFromInt(self.silence_count);
        const total: f32 = @floatFromInt(self.silence_count + added);
        for (self.silence_mean, sum) |*mean, x| mean.* = (mean.* * n + x) / total;
        self.silence_count += added;
    }

    /// Frames prepended to every step: the cache, then the FIFO.
    pub fn cachedFrames(self: *const SpeakerCache) usize {
        return self.cache_frames + self.fifo_frames;
    }

    /// Write the cached frames into `out[0 .. cachedFrames() * hidden]`.
    pub fn writeCached(self: *const SpeakerCache, out: []f32) void {
        const d = self.policy.hidden;
        @memcpy(out[0 .. self.cache_frames * d], self.embeds[0 .. self.cache_frames * d]);
        @memcpy(out[self.cache_frames * d ..][0 .. self.fifo_frames * d], self.fifo[0 .. self.fifo_frames * d]);
    }

    /// Push one scored step. `input` is the step's embeddings
    /// `[rows, hidden]`: cached frames, `lookback` frames, `chunk` frames and
    /// any look-ahead. `logits` is the step output `[rows * factor, speakers]`.
    pub fn update(self: *SpeakerCache, input: []const f32, rows: usize, logits: []const f32, silence: []const f32, chunk: usize, lookback: usize) !void {
        const p = self.policy;
        const d = p.hidden;
        const s = p.speakers;
        const a = self.allocator;
        const probs = try poolProbabilities(a, logits, rows, s, p.subsampling_factor);
        defer a.free(probs);

        const chunk_start = self.cache_frames + self.fifo_frames + lookback;
        if (chunk_start + chunk > rows) return error.InvalidSpeakerCacheStep;
        const queued = self.fifo_frames + chunk;
        const fifo_embeds = try a.alloc(f32, queued * d);
        defer a.free(fifo_embeds);
        @memcpy(fifo_embeds[0 .. self.fifo_frames * d], self.fifo[0 .. self.fifo_frames * d]);
        @memcpy(fifo_embeds[self.fifo_frames * d ..], input[chunk_start * d ..][0 .. chunk * d]);

        const popped = if (queued <= p.fifo_length) 0 else @min(@max(p.update_period, queued - p.fifo_length), queued);
        if (popped != 0) {
            // FIFO probabilities: the FIFO frames as re-scored this step, then the chunk.
            const fifo_probs = try a.alloc(f32, queued * s);
            defer a.free(fifo_probs);
            @memcpy(fifo_probs[0 .. self.fifo_frames * s], probs[self.cache_frames * s ..][0 .. self.fifo_frames * s]);
            @memcpy(fifo_probs[self.fifo_frames * s ..], probs[chunk_start * s ..][0 .. chunk * s]);
            if (p.running_silence) try self.updateSilence(fifo_embeds, fifo_probs, popped);

            const merged = self.cache_frames + popped;
            const cache_embeds = try a.alloc(f32, merged * d);
            defer a.free(cache_embeds);
            const cache_probs = try a.alloc(f32, merged * s);
            defer a.free(cache_probs);
            @memcpy(cache_embeds[0 .. self.cache_frames * d], self.embeds[0 .. self.cache_frames * d]);
            @memcpy(cache_embeds[self.cache_frames * d ..], fifo_embeds[0 .. popped * d]);
            // An uncompressed cache holds plain chunk frames this step re-scored;
            // a compressed one is out of order, so only its stored scores apply.
            const stored = if (self.compressed) self.probs[0 .. self.cache_frames * s] else probs[0 .. self.cache_frames * s];
            @memcpy(cache_probs[0 .. self.cache_frames * s], stored);
            @memcpy(cache_probs[self.cache_frames * s ..], fifo_probs[0 .. popped * s]);

            if (merged > p.cache_length) {
                try self.compress(cache_embeds, cache_probs, merged, if (p.running_silence) self.silence_mean else silence);
                self.compressed = true;
                self.cache_frames = p.cache_length;
            } else {
                @memcpy(self.embeds[0 .. merged * d], cache_embeds);
                @memcpy(self.probs[0 .. merged * s], cache_probs);
                self.cache_frames = merged;
            }
            for (0..self.cache_frames) |frame| for (0..s) |speaker| {
                if (self.probs[frame * s + speaker] > 0.5) self.used[speaker] = true;
            };
        }
        self.fifo_frames = queued - popped;
        @memcpy(self.fifo[0 .. self.fifo_frames * d], fifo_embeds[popped * d ..][0 .. self.fifo_frames * d]);
    }

    /// Keep `cache_length` frames grouped by speaker, in arrival order within
    /// a speaker, with `silence_frames` slots per speaker filled by `silence`.
    fn compress(self: *SpeakerCache, embeds: []const f32, probs: []const f32, frames: usize, silence: []const f32) !void {
        const p = self.policy;
        const d = p.hidden;
        const s = p.speakers;
        const a = self.allocator;
        const scored = frames + p.silence_frames;
        // Speaker-major scores `[speakers, frames + silence]`.
        const scores = try a.alloc(f32, s * scored);
        defer a.free(scores);
        frameScores(p, probs, frames, scores, scored);
        for (0..s) |speaker| {
            for (p.cache_length..frames) |frame| scores[speaker * scored + frame] += p.latest_frames_boost;
        }
        const order = try a.alloc(usize, @max(scored * s, frames));
        defer a.free(order);
        for (0..s) |speaker| {
            const row = scores[speaker * scored ..][0..frames];
            boost(row, order[0..frames], p.strong_boosted_frames, -2.0 * @log(@as(f32, 0.5)));
            boost(row, order[0..frames], p.weak_boosted_frames, -@log(@as(f32, 0.5)));
            for (frames..scored) |frame| scores[speaker * scored + frame] = std.math.inf(f32);
        }

        // Top `cache_length` over all (speaker, frame) pairs; dropped (-inf)
        // picks and silence slots point at the silence embedding.
        const all = order[0 .. scored * s];
        for (all, 0..) |*index, i| index.* = i;
        std.sort.pdq(usize, all, scores, struct {
            fn greater(values: []const f32, lhs: usize, rhs: usize) bool {
                if (values[lhs] != values[rhs]) return values[lhs] > values[rhs];
                return lhs < rhs;
            }
        }.greater);
        const picked = all[0..p.cache_length];
        const sentinel = scored * s;
        for (picked) |*index| {
            if (scores[index.*] == -std.math.inf(f32)) index.* = sentinel;
        }
        std.sort.pdq(usize, picked, {}, std.sort.asc(usize));
        for (picked, 0..) |index, slot| {
            const frame = if (index == sentinel) frames else @min(index % scored, frames);
            const dst_embed = self.embeds[slot * d ..][0..d];
            const dst_probs = self.probs[slot * s ..][0..s];
            if (frame == frames) {
                @memcpy(dst_embed, silence[0..d]);
                @memset(dst_probs, 0);
            } else {
                @memcpy(dst_embed, embeds[frame * d ..][0..d]);
                @memcpy(dst_probs, probs[frame * s ..][0..s]);
            }
        }
    }
};

/// Average the sigmoid of the spectrogram-rate logits over each encoder
/// frame: `[rows * factor, speakers]` to `[rows, speakers]`.
fn poolProbabilities(allocator: std.mem.Allocator, logits: []const f32, rows: usize, speakers: usize, factor: usize) ![]f32 {
    if (logits.len != rows * factor * speakers) return error.InvalidSpeakerCacheStep;
    const out = try allocator.alloc(f32, rows * speakers);
    @memset(out, 0);
    for (0..rows) |row| {
        for (0..factor) |sub| {
            const frame = logits[(row * factor + sub) * speakers ..][0..speakers];
            for (frame, out[row * speakers ..][0..speakers]) |logit, *sum| sum.* += sigmoid(logit);
        }
        for (out[row * speakers ..][0..speakers]) |*value| value.* /= @floatFromInt(factor);
    }
    return out;
}

pub fn sigmoid(x: f32) f32 {
    return 1.0 / (1.0 + @exp(-x));
}

/// Speaker-major frame scores: how well each frame represents one speaker
/// alone. Non-speech frames score -inf; so do non-positive frames of a
/// speaker that has enough positive ones.
fn frameScores(p: CachePolicy, probs: []const f32, frames: usize, scores: []f32, stride: usize) void {
    const s = p.speakers;
    const threshold = p.score_threshold;
    for (0..frames) |frame| {
        const row = probs[frame * s ..][0..s];
        var complement_sum: f32 = 0;
        for (row) |prob| complement_sum += @log(@max(1.0 - prob, threshold));
        for (row, 0..) |prob, speaker| {
            const value = @log(@max(prob, threshold)) - @log(@max(1.0 - prob, threshold)) + complement_sum - @log(@as(f32, 0.5));
            scores[speaker * stride + frame] = if (prob > 0.5) value else -std.math.inf(f32);
        }
    }
    for (0..s) |speaker| {
        const row = scores[speaker * stride ..][0..frames];
        var positive: usize = 0;
        for (row) |value| {
            if (value > 0) positive += 1;
        }
        if (positive < p.min_positive_scores) continue;
        for (row, 0..) |*value, frame| {
            if (!(value.* > 0) and probs[frame * s + speaker] > 0.5) value.* = -std.math.inf(f32);
        }
    }
}

/// Add `amount` to the `count` highest scores of `row` (ties to the
/// earlier frame).
fn boost(row: []f32, order: []usize, count: usize, amount: f32) void {
    const n = @min(count, row.len);
    if (n == 0) return;
    for (order, 0..) |*index, i| index.* = i;
    std.sort.pdq(usize, order, row, struct {
        fn greater(values: []f32, lhs: usize, rhs: usize) bool {
            if (values[lhs] != values[rhs]) return values[lhs] > values[rhs];
            return lhs < rhs;
        }
    }.greater);
    for (order[0..n]) |index| row[index] += amount;
}

/// Incremental diarization over encoder embeddings arriving in order. A
/// chunk is scored once its look-ahead frames have arrived (or at
/// `finish`), so a streaming profile emits activity `chunk + right_context`
/// encoder frames behind the audio. Offline diarization is the same loop
/// with every embedding pushed before `finish`.
pub const Stream = struct {
    allocator: std.mem.Allocator,
    step: Step,
    profile: model.Profile,
    hidden: usize,
    speakers: usize,
    factor: usize,
    silence: []const f32,
    cache: SpeakerCache,
    /// Embeddings from encoder frame `base` on.
    pending: std.ArrayListUnmanaged(f32) = .empty,
    base: usize = 0,
    /// Encoder frames received, and the first frame of the next chunk.
    received: usize = 0,
    next: usize = 0,
    /// Probabilities `[frames, speakers]` emitted and not yet drained, one
    /// per hop, after `drained` earlier frames.
    probabilities: std.ArrayListUnmanaged(f32) = .empty,
    drained: usize = 0,
    check: ?*const fn () anyerror!void = null,

    pub fn init(allocator: std.mem.Allocator, step: Step, config: model.Config, profile: model.Profile, silence: []const f32) !Stream {
        if (silence.len != config.hidden_size or profile.chunk_length == 0) return error.InvalidInputShape;
        return .{
            .allocator = allocator,
            .step = step,
            .profile = profile,
            .hidden = config.hidden_size,
            .speakers = config.num_speakers,
            .factor = config.subsampling_factor,
            .silence = silence,
            .cache = try SpeakerCache.init(allocator, CachePolicy.init(config, profile)),
        };
    }

    pub fn deinit(self: *Stream) void {
        self.cache.deinit();
        self.pending.deinit(self.allocator);
        self.probabilities.deinit(self.allocator);
    }

    /// Spectrogram frames with final activity so far.
    pub fn emittedFrames(self: *const Stream) usize {
        return self.drained + self.probabilities.items.len / self.speakers;
    }

    /// Hand out the undrained probabilities (valid until the next call that
    /// emits) and mark them drained.
    pub fn drain(self: *Stream) []const f32 {
        const out = self.probabilities.items;
        self.drained += out.len / self.speakers;
        self.probabilities.items.len = 0;
        return out;
    }

    /// Append encoder embeddings `[rows, hidden]` and score every chunk whose
    /// look-ahead is now complete.
    pub fn push(self: *Stream, embeds: []const f32) !void {
        if (embeds.len % self.hidden != 0) return error.InvalidInputShape;
        // Copy only through the next scoring boundary. Appending a
        // whole recording would shift its remaining suffix on every step.
        const chunk: usize = self.profile.chunk_length;
        var remaining = embeds;
        while (remaining.len > 0) {
            const boundary = self.next + chunk + self.profile.right_context;
            const rows = @min(remaining.len / self.hidden, boundary - self.received);
            const n = rows * self.hidden;
            try self.pending.appendSlice(self.allocator, remaining[0..n]);
            remaining = remaining[n..];
            self.received += rows;
            if (self.received == boundary) try self.runChunk(self.next + chunk, null);
        }
    }

    /// Score the remaining frames with whatever look-ahead exists, keeping
    /// `frames` spectrogram frames in total (the last encoder frame may be
    /// padding).
    pub fn finish(self: *Stream, frames: usize) !void {
        if (frames > self.received * self.factor) return error.InvalidInputShape;
        while (self.next < self.received) try self.runChunk(@min(self.next + self.profile.chunk_length, self.received), frames);
        if (self.emittedFrames() > frames) self.probabilities.shrinkRetainingCapacity((frames -| self.drained) * self.speakers);
    }

    fn runChunk(self: *Stream, end: usize, total_frames: ?usize) !void {
        if (self.check) |f| try f();
        const d = self.hidden;
        const s = self.speakers;
        const start = self.next;
        const context_start = start -| self.profile.left_context;
        const context_end = @min(end + self.profile.right_context, self.received);
        const cached = self.cache.cachedFrames();
        const rows = cached + context_end - context_start;
        const input = try self.allocator.alloc(f32, rows * d);
        defer self.allocator.free(input);
        self.cache.writeCached(input);
        @memcpy(input[cached * d ..], self.pending.items[(context_start - self.base) * d .. (context_end - self.base) * d]);
        const logits = try self.step.run(self.step.context, self.allocator, input, rows);
        defer self.allocator.free(logits);
        if (logits.len != rows * self.factor * s) return error.InvalidSpeakerCacheStep;
        const lookback = start - context_start;

        const first = (cached + lookback) * self.factor;
        var count = (end - start) * self.factor;
        if (total_frames) |limit| count = @min(count, limit -| self.emittedFrames());
        try self.probabilities.ensureUnusedCapacity(self.allocator, count * s);
        try self.cache.update(input, rows, logits, self.silence, end - start, lookback);
        for (0..count) |i| {
            for (0..s) |speaker| self.probabilities.appendAssumeCapacity(sigmoid(logits[(first + i) * s + speaker]));
        }
        self.next = end;
        // Drop embeddings no later chunk reads as look-back.
        const keep_from = self.next -| self.profile.left_context;
        if (keep_from > self.base) {
            const drop = (keep_from - self.base) * d;
            std.mem.copyForwards(f32, self.pending.items[0 .. self.pending.items.len - drop], self.pending.items[drop..]);
            self.pending.shrinkRetainingCapacity(self.pending.items.len - drop);
            self.base = keep_from;
        }
    }

    /// Hand the emitted probabilities to a `Result`. The stream stays usable
    /// only for `deinit`.
    pub fn takeResult(self: *Stream) !Result {
        const frames = self.emittedFrames();
        const probabilities = try self.probabilities.toOwnedSlice(self.allocator);
        return .{ .probabilities = probabilities, .frames = frames, .speakers = self.speakers, .saturated = saturated(probabilities, self.speakers) };
    }
};

/// Diarize a whole recording's embeddings `[embed_frames, hidden]` in
/// chunks. Returns per-frame speaker probabilities `[frames, speakers]` at
/// the spectrogram rate. Caller frees.
pub fn diarizeOffline(
    allocator: std.mem.Allocator,
    step: Step,
    config: model.Config,
    profile: model.Profile,
    embeds: []const f32,
    embed_frames: usize,
    frames: usize,
    silence: []const f32,
    check: ?*const fn () anyerror!void,
) !Result {
    if (embed_frames == 0 or embeds.len != embed_frames * config.hidden_size) return error.InvalidInputShape;
    var stream = try Stream.init(allocator, step, config, profile, silence);
    defer stream.deinit();
    stream.check = check;
    try stream.push(embeds);
    try stream.finish(frames);
    return stream.takeResult();
}

pub const Result = struct {
    /// `[frames, speakers]` activity probabilities, one frame per hop.
    probabilities: []f32,
    frames: usize,
    speakers: usize,
    /// Every speaker slot was active somewhere: the recording may hold more
    /// voices than the model can separate.
    saturated: bool,

    pub fn deinit(self: *Result, allocator: std.mem.Allocator) void {
        allocator.free(self.probabilities);
    }
};

pub const Segment = struct {
    start_ms: u64,
    end_ms: u64,
    speaker: u8,
};

/// Segments of every speaker after `post` (`speaker_smoothing.zig`),
/// ordered by start time then speaker. Segments of different speakers may
/// overlap. Caller frees.
pub fn segmentsAlloc(allocator: std.mem.Allocator, result: Result, frame_ms: u32, post: model.PostProcessing) ![]Segment {
    var out: std.ArrayListUnmanaged(Segment) = .empty;
    errdefer out.deinit(allocator);
    const step: u64 = frame_ms;
    const column = try allocator.alloc(f32, result.frames);
    defer allocator.free(column);
    for (0..result.speakers) |speaker| {
        for (column, 0..) |*p, frame| p.* = result.probabilities[frame * result.speakers + speaker];
        const runs = try smoothing.runsAlloc(allocator, column, smoothing.Frames.fromMs(post, frame_ms));
        defer allocator.free(runs);
        for (runs) |run| try out.append(allocator, .{
            .start_ms = run.start * step,
            .end_ms = @min(run.end, result.frames) * step,
            .speaker = @intCast(speaker),
        });
    }
    std.sort.pdq(Segment, out.items, {}, struct {
        fn less(_: void, lhs: Segment, rhs: Segment) bool {
            if (lhs.start_ms != rhs.start_ms) return lhs.start_ms < rhs.start_ms;
            return lhs.speaker < rhs.speaker;
        }
    }.less);
    return out.toOwnedSlice(allocator);
}

fn saturated(probabilities: []const f32, speakers: usize) bool {
    var seen: [model.max_speakers]bool = @splat(false);
    var count: usize = 0;
    for (0..probabilities.len / speakers) |frame| {
        for (0..speakers) |speaker| {
            if (!seen[speaker] and probabilities[frame * speakers + speaker] > 0.5) {
                seen[speaker] = true;
                count += 1;
            }
        }
    }
    return count == speakers;
}

test "segments follow thresholds, padding and minimum durations" {
    const a = std.testing.allocator;
    // Speaker 0: on for frames 1-3, a one-frame gap, on 5-6. Speaker 1: one
    // frame at 8.
    var probs: [10 * 2]f32 = @splat(0);
    for ([_]usize{ 1, 2, 3, 5, 6 }) |frame| probs[frame * 2] = 0.9;
    probs[8 * 2 + 1] = 0.9;
    const result = Result{ .probabilities = &probs, .frames = 10, .speakers = 2, .saturated = false };
    const plain = try segmentsAlloc(a, result, 10, .{});
    defer a.free(plain);
    try std.testing.expectEqualSlices(Segment, &.{
        .{ .start_ms = 10, .end_ms = 40, .speaker = 0 },
        .{ .start_ms = 50, .end_ms = 70, .speaker = 0 },
        .{ .start_ms = 80, .end_ms = 90, .speaker = 1 },
    }, plain);
    const smoothed = try segmentsAlloc(a, result, 10, .{ .min_silence_ms = 20, .min_speech_ms = 30, .pad_offset_ms = 10 });
    defer a.free(smoothed);
    try std.testing.expectEqualSlices(Segment, &.{.{ .start_ms = 10, .end_ms = 80, .speaker = 0 }}, smoothed);
}

test "streaming pushes match one offline pass" {
    const a = std.testing.allocator;
    const Stub = struct {
        fn run(_: *anyopaque, allocator: std.mem.Allocator, embeds: []const f32, rows: usize) anyerror![]f32 {
            // Logits depend on every input row (cache included), like attention.
            var total: f32 = 0;
            for (embeds) |value| total += value;
            const out = try allocator.alloc(f32, rows * 2 * 8);
            for (0..rows) |row| for (0..2) |sub| for (0..8) |speaker| {
                out[(row * 2 + sub) * 8 + speaker] = embeds[row * 4] * @as(f32, @floatFromInt(speaker + 1)) + total * 0.001;
            };
            return out;
        }
    };
    var config = model.Config{ .hidden_size = 4, .num_attention_heads = 1, .subsampling_factor = 2, .speaker_cache_length = 16 };
    const profile = model.Profile{ .chunk_length = 3, .right_context = 2, .left_context = 1, .fifo_length = 4, .speaker_cache_update_period = 3 };
    config.offline = profile;
    var embeds: [23 * 4]f32 = undefined;
    for (&embeds, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 0.37);
    const silence = [_]f32{ 0, 0, 0, 0 };
    var dummy: u8 = 0;
    const step = Step{ .context = &dummy, .run = Stub.run };
    var whole = try diarizeOffline(a, step, config, profile, &embeds, 23, 45, &silence, null);
    defer whole.deinit(a);
    var bulk = try Stream.init(a, step, config, profile, &silence);
    defer bulk.deinit();
    for (0..16) |_| try bulk.push(&embeds);
    try std.testing.expect(bulk.pending.capacity < embeds.len);
    var stream = try Stream.init(a, step, config, profile, &silence);
    defer stream.deinit();
    var at: usize = 0;
    for ([_]usize{ 1, 4, 2, 7, 5, 4 }) |rows| {
        try stream.push(embeds[at * 4 .. (at + rows) * 4]);
        at += rows;
        // Emitted activity trails the input by a chunk and its look-ahead.
        try std.testing.expect(stream.emittedFrames() + (3 + 2) * 2 >= at * 2);
    }
    try stream.finish(45);
    var streamed = try stream.takeResult();
    defer streamed.deinit(a);
    try std.testing.expectEqualSlices(f32, whole.probabilities, streamed.probabilities);
}

test "frame scores keep confident single-speaker frames" {
    const policy = CachePolicy{ .hidden = 2, .speakers = 2, .subsampling_factor = 1, .cache_length = 8, .fifo_length = 2, .update_period = 2, .silence_frames = 1, .score_threshold = 0.25, .latest_frames_boost = 0.05, .min_positive_scores = 1, .strong_boosted_frames = 1, .weak_boosted_frames = 2 };
    // Frame 0: speaker 0 alone; frame 1: both; frame 2: silence.
    const probs = [_]f32{ 0.9, 0.1, 0.9, 0.9, 0.1, 0.1 };
    var scores: [6]f32 = undefined;
    frameScores(policy, &probs, 3, &scores, 3);
    try std.testing.expect(scores[0] > 0);
    try std.testing.expect(scores[2] == -std.math.inf(f32));
    // Overlapped speech scores below a clean frame, and is dropped once the
    // speaker has enough positive frames.
    try std.testing.expect(scores[1] == -std.math.inf(f32));
    try std.testing.expect(scores[3 + 0] == -std.math.inf(f32));
}

test "speaker cache moves the oldest FIFO frames and compresses when full" {
    const a = std.testing.allocator;
    const policy = CachePolicy{ .hidden = 1, .speakers = 2, .subsampling_factor = 1, .cache_length = 4, .fifo_length = 2, .update_period = 2, .silence_frames = 1, .score_threshold = 0.25, .latest_frames_boost = 0.05, .min_positive_scores = 0, .strong_boosted_frames = 1, .weak_boosted_frames = 1 };
    var cache = try SpeakerCache.init(a, policy);
    defer cache.deinit();
    const silence = [_]f32{-1};
    // Step 1: three frames of speaker 0; two stay in the FIFO, none popped yet
    // because 3 > 2 pops max(2, 1) = 2 frames into the cache.
    const input1 = [_]f32{ 10, 11, 12 };
    const logits1 = [_]f32{ 5, -5, 5, -5, 5, -5 };
    try cache.update(&input1, 3, &logits1, &silence, 3, 0);
    try std.testing.expectEqual(@as(usize, 2), cache.cache_frames);
    try std.testing.expectEqual(@as(usize, 1), cache.fifo_frames);
    try std.testing.expectEqualSlices(f32, &.{ 10, 11 }, cache.embeds[0..2]);
    try std.testing.expect(cache.used[0] and !cache.used[1]);
    // Step 2: five frames of speaker 1. The FIFO pops max(2, 6 - 2) = 4
    // frames (12, 20, 21, 22), and the cache (2 + 4 > 4) is compressed.
    var input2: [8]f32 = undefined;
    cache.writeCached(&input2);
    input2[3..8].* = .{ 20, 21, 22, 23, 24 };
    const logits2 = [_]f32{ 5, -5, 5, -5, 5, -5, -5, 5, -5, 5, -5, 5, -5, 5, -5, 5 };
    try cache.update(&input2, 8, &logits2, &silence, 5, 0);
    try std.testing.expect(cache.compressed);
    try std.testing.expectEqual(@as(usize, 4), cache.cache_frames);
    try std.testing.expectEqual(@as(usize, 2), cache.fifo_frames);
    try std.testing.expectEqualSlices(f32, &.{ 23, 24 }, cache.fifo[0..2]);
    // Grouped by speaker, each with its silence slot: speaker 0's earliest
    // frame, and speaker 1's first frame past the cache length (the latest
    // frames' boost).
    try std.testing.expect(cache.used[1]);
    try std.testing.expectEqualSlices(f32, &.{ 10, -1, 21, -1 }, cache.embeds[0..4]);
}

test "offline diarization stitches chunk logits in order" {
    const a = std.testing.allocator;
    const Stub = struct {
        fn run(_: *anyopaque, allocator: std.mem.Allocator, embeds: []const f32, rows: usize) anyerror![]f32 {
            // Speaker 0 when the embedding is positive, else speaker 1.
            const out = try allocator.alloc(f32, rows * 2 * 8);
            for (0..rows) |row| {
                for (0..2) |sub| {
                    const frame = out[(row * 2 + sub) * 8 ..][0..8];
                    @memset(frame, -8);
                    frame[if (embeds[row * 4] > 0) 0 else 1] = 8;
                }
            }
            return out;
        }
    };
    var config = model.Config{ .hidden_size = 4, .num_attention_heads = 1, .subsampling_factor = 2, .speaker_cache_length = 16 };
    config.offline = .{ .chunk_length = 3, .right_context = 1, .fifo_length = 2, .speaker_cache_update_period = 2 };
    var embeds: [10 * 4]f32 = undefined;
    for (0..10) |row| @memset(embeds[row * 4 ..][0..4], if (row < 5) 1 else -1);
    const silence = [_]f32{ 0, 0, 0, 0 };
    var dummy: u8 = 0;
    var result = try diarizeOffline(a, .{ .context = &dummy, .run = Stub.run }, config, config.offline, &embeds, 10, 19, &silence, null);
    defer result.deinit(a);
    try std.testing.expectEqual(@as(usize, 19), result.frames);
    for (0..19) |frame| {
        const speaker: usize = if (frame < 10) 0 else 1;
        try std.testing.expect(result.probabilities[frame * 8 + speaker] > 0.99);
    }
    try std.testing.expect(!result.saturated);
}
