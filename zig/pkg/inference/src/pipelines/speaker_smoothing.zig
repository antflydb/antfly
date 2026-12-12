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

//! Streaming post-processing of one speaker slot's activity, frame by frame.
//!
//! Each speaker's probability passes through hysteresis (on at `onset`, off
//! below `offset`). Every resulting run is padded (`pad_onset`, `pad_offset`),
//! runs closer than `min_silence` (or touching) merge, and merged runs
//! shorter than `min_speech` are dropped. This is exactly the post-processing
//! the qualification harness tunes (`scripts/diarization/postprocess.py`).
//!
//! Decisions need bounded look-ahead, so the smoother reports a horizon:
//! frames before it are final and never change.

const std = @import("std");
const model = @import("../models/nemotron3_diarization.zig");

/// Post-processing in frames.
pub const Frames = struct {
    onset: f32 = 0.5,
    offset: f32 = 0.5,
    pad_onset: u64 = 0,
    pad_offset: u64 = 0,
    min_speech: u64 = 0,
    min_silence: u64 = 0,

    pub fn fromMs(post: model.PostProcessing, frame_ms: u32) Frames {
        const ms = struct {
            fn frames(value: u32, step: u32) u64 {
                return (@as(u64, value) + step / 2) / step;
            }
        }.frames;
        return .{
            .onset = post.onset,
            .offset = post.offset,
            .pad_onset = ms(post.pad_onset_ms, frame_ms),
            .pad_offset = ms(post.pad_offset_ms, frame_ms),
            .min_speech = ms(post.min_speech_ms, frame_ms),
            .min_silence = ms(post.min_silence_ms, frame_ms),
        };
    }

    /// A run starting before `end + mergeGap()` joins the run ending at `end`.
    fn mergeGap(self: Frames) u64 {
        return @max(self.min_silence, 1);
    }
};

pub const Run = struct { start: u64, end: u64 };

pub const Smoother = struct {
    post: Frames,
    /// Hysteresis state.
    raw_on: bool = false,
    /// Frames pushed.
    frames: u64 = 0,
    /// Merged run still growing or waiting to see whether the next run
    /// merges with it; `end` is valid once `open` is false.
    pending: ?Run = null,
    open: bool = false,
    /// Kept runs not yet consumed by `activeAt`.
    kept: std.ArrayListUnmanaged(Run) = .empty,

    pub fn deinit(self: *Smoother, allocator: std.mem.Allocator) void {
        self.kept.deinit(allocator);
    }

    /// Hysteresis decision for the next frame's probability.
    pub fn decide(self: *const Smoother, p: f32) bool {
        return if (self.raw_on) p >= self.post.offset else p >= self.post.onset;
    }

    pub fn push(self: *Smoother, allocator: std.mem.Allocator, p: f32) !void {
        const t = self.frames;
        const on = self.decide(p);
        if (on and !self.raw_on) {
            const start = t -| self.post.pad_onset;
            if (self.pending) |run| {
                if (start < run.end + self.post.mergeGap()) {
                    self.open = true;
                } else {
                    try self.settle(allocator);
                    self.pending = .{ .start = start, .end = 0 };
                    self.open = true;
                }
            } else {
                self.pending = .{ .start = start, .end = 0 };
                self.open = true;
            }
        } else if (!on and self.raw_on) {
            self.pending.?.end = t + self.post.pad_offset;
            self.open = false;
        }
        self.raw_on = on;
        self.frames = t + 1;
        // No later run can start early enough to merge with a closed run.
        if (self.pending) |run| if (!self.open and self.frames -| self.post.pad_onset >= run.end + self.post.mergeGap()) try self.settle(allocator);
    }

    /// The recording ended after `frames` frames.
    pub fn finish(self: *Smoother, allocator: std.mem.Allocator) !void {
        if (self.raw_on) {
            self.pending.?.end = self.frames + self.post.pad_offset;
            self.open = false;
            self.raw_on = false;
        }
        if (self.pending != null) try self.settle(allocator);
    }

    fn settle(self: *Smoother, allocator: std.mem.Allocator) !void {
        const run = self.pending.?;
        self.pending = null;
        if (run.end - run.start >= self.post.min_speech) try self.kept.append(allocator, run);
    }

    /// Length the pending run has at least.
    fn pendingLength(self: *const Smoother) u64 {
        const run = self.pending.?;
        const end = if (self.open) self.frames + self.post.pad_offset else run.end;
        return end - run.start;
    }

    /// Frames before the horizon are final.
    pub fn horizon(self: *const Smoother) u64 {
        const run = self.pending orelse return self.frames -| self.post.pad_onset;
        if (self.pendingLength() < self.post.min_speech) return run.start;
        // Kept for sure: active up to its known end, undecided after it.
        return if (self.open) self.frames else @min(run.end, self.frames);
    }

    /// Whether `frame`, before the horizon, is active. Frames must be asked
    /// in increasing order: runs that end before `frame` are released.
    pub fn activeAt(self: *Smoother, frame: u64) bool {
        var drop: usize = 0;
        while (drop < self.kept.items.len and self.kept.items[drop].end <= frame) drop += 1;
        if (drop != 0) {
            const rest = self.kept.items.len - drop;
            std.mem.copyForwards(Run, self.kept.items[0..rest], self.kept.items[drop..]);
            self.kept.shrinkRetainingCapacity(rest);
        }
        if (self.kept.items.len != 0 and self.kept.items[0].start <= frame) return true;
        if (self.pending) |run| return frame >= run.start and self.pendingLength() >= self.post.min_speech;
        return false;
    }

    /// Checkpoint state, in the order `decode` reads it.
    pub fn encode(self: *const Smoother, w: *std.Io.Writer) !void {
        try w.writeAll(&.{ @intFromBool(self.raw_on), @intFromBool(self.pending != null), @intFromBool(self.open) });
        const run = self.pending orelse Run{ .start = 0, .end = 0 };
        inline for (.{ self.frames, run.start, run.end }) |value| try w.writeInt(u64, value, .little);
        try w.writeInt(u32, @intCast(self.kept.items.len), .little);
        for (self.kept.items) |kept| {
            try w.writeInt(u64, kept.start, .little);
            try w.writeInt(u64, kept.end, .little);
        }
    }

    pub fn decode(self: *Smoother, allocator: std.mem.Allocator, r: *std.Io.Reader) !void {
        const flags = r.takeArray(3) catch return error.InvalidSpeakerCheckpoint;
        var values: [3]u64 = undefined;
        for (&values) |*value| value.* = r.takeInt(u64, .little) catch return error.InvalidSpeakerCheckpoint;
        const count = r.takeInt(u32, .little) catch return error.InvalidSpeakerCheckpoint;
        if (flags[0] > 1 or flags[1] > 1 or flags[2] > 1 or count > 1 << 16) return error.InvalidSpeakerCheckpoint;
        const has_pending = flags[1] != 0;
        const open = flags[2] != 0;
        // Raw activity is always inside an open pending run.
        if ((flags[0] != 0) != (has_pending and open) or (open and !has_pending)) return error.InvalidSpeakerCheckpoint;
        if (has_pending and (values[1] > values[0] or (!open and values[2] < values[1]))) return error.InvalidSpeakerCheckpoint;
        self.kept.clearRetainingCapacity();
        try self.kept.ensureTotalCapacity(allocator, count);
        var previous: u64 = 0;
        for (0..count) |_| {
            const start = r.takeInt(u64, .little) catch return error.InvalidSpeakerCheckpoint;
            const end = r.takeInt(u64, .little) catch return error.InvalidSpeakerCheckpoint;
            if (start < previous or end <= start) return error.InvalidSpeakerCheckpoint;
            previous = end;
            self.kept.appendAssumeCapacity(.{ .start = start, .end = end });
        }
        self.raw_on = flags[0] != 0;
        self.open = open;
        self.frames = values[0];
        self.pending = if (has_pending) .{ .start = values[1], .end = values[2] } else null;
    }
};

/// The runs one whole pass keeps for `probabilities`, a single speaker's
/// activity. Caller frees.
pub fn runsAlloc(allocator: std.mem.Allocator, probabilities: []const f32, post: Frames) ![]Run {
    var smoother = Smoother{ .post = post };
    errdefer smoother.deinit(allocator);
    for (probabilities) |p| try smoother.push(allocator, p);
    try smoother.finish(allocator);
    return smoother.kept.toOwnedSlice(allocator);
}

/// Reference: the harness's segment-domain post-processing.
fn referenceRuns(allocator: std.mem.Allocator, probabilities: []const f32, post: Frames) ![]Run {
    var raw: std.ArrayListUnmanaged(Run) = .empty;
    defer raw.deinit(allocator);
    var on = false;
    var start: u64 = 0;
    for (probabilities, 0..) |p, i| {
        const next = if (on) p >= post.offset else p >= post.onset;
        if (next and !on) start = i;
        if (!next and on) try raw.append(allocator, .{ .start = start, .end = i });
        on = next;
    }
    if (on) try raw.append(allocator, .{ .start = start, .end = probabilities.len });
    var merged: std.ArrayListUnmanaged(Run) = .empty;
    errdefer merged.deinit(allocator);
    for (raw.items) |run| {
        const padded = Run{ .start = run.start -| post.pad_onset, .end = run.end + post.pad_offset };
        if (merged.items.len != 0 and padded.start <= merged.items[merged.items.len - 1].end) {
            const last = &merged.items[merged.items.len - 1];
            last.end = @max(last.end, padded.end);
        } else try merged.append(allocator, padded);
    }
    var filled: std.ArrayListUnmanaged(Run) = .empty;
    errdefer filled.deinit(allocator);
    for (merged.items) |run| {
        if (filled.items.len != 0 and run.start - filled.items[filled.items.len - 1].end < post.min_silence) {
            const last = &filled.items[filled.items.len - 1];
            last.end = @max(last.end, run.end);
        } else try filled.append(allocator, run);
    }
    merged.deinit(allocator);
    var kept: usize = 0;
    for (filled.items) |run| {
        if (run.end - run.start < post.min_speech) continue;
        filled.items[kept] = run;
        kept += 1;
    }
    filled.shrinkRetainingCapacity(kept);
    return filled.toOwnedSlice(allocator);
}

test "speaker smoothing matches the harness post-processing" {
    const a = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();
    var probabilities: [400]f32 = undefined;
    for (0..200) |_| {
        // Bursty activity: runs of random length at random levels.
        var i: usize = 0;
        while (i < probabilities.len) {
            const len = 1 + random.uintLessThan(usize, 12);
            const level = random.float(f32);
            for (probabilities[i..@min(i + len, probabilities.len)]) |*p| p.* = level + (random.float(f32) - 0.5) * 0.2;
            i += len;
        }
        const post = Frames{
            .onset = 0.4 + random.float(f32) * 0.3,
            .offset = 0.2 + random.float(f32) * 0.2,
            .pad_onset = random.uintLessThan(u64, 6),
            .pad_offset = random.uintLessThan(u64, 6),
            .min_speech = random.uintLessThan(u64, 15),
            .min_silence = random.uintLessThan(u64, 15),
        };
        const expected = try referenceRuns(a, &probabilities, post);
        defer a.free(expected);
        const actual = try runsAlloc(a, &probabilities, post);
        defer a.free(actual);
        try std.testing.expectEqualSlices(Run, expected, actual);

        // Frame by frame, decided frames agree with the final runs and
        // never change.
        var smoother = Smoother{ .post = post };
        defer smoother.deinit(a);
        var emitted: u64 = 0;
        for (probabilities, 0..) |p, n| {
            try smoother.push(a, p);
            const h = smoother.horizon();
            try std.testing.expect(h <= n + 1);
            while (emitted < h) : (emitted += 1) try std.testing.expectEqual(covered(expected, emitted), smoother.activeAt(emitted));
        }
        try smoother.finish(a);
        while (emitted < probabilities.len) : (emitted += 1) try std.testing.expectEqual(covered(expected, emitted), smoother.activeAt(emitted));
    }
}

fn covered(runs: []const Run, frame: u64) bool {
    for (runs) |run| if (frame >= run.start and frame < run.end) return true;
    return false;
}

test "speaker smoothing checkpoints round-trip" {
    const a = std.testing.allocator;
    const post = Frames{ .onset = 0.5, .offset = 0.3, .pad_onset = 2, .pad_offset = 3, .min_speech = 4, .min_silence = 5 };
    const probabilities = [_]f32{ 0, 0.9, 0.9, 0.4, 0, 0, 0.6, 0.6, 0.6, 0.6, 0.6, 0, 0, 0, 0, 0, 0, 0, 0, 0.8 };
    const whole = try runsAlloc(a, &probabilities, post);
    defer a.free(whole);
    for (1..probabilities.len) |cut| {
        var first = Smoother{ .post = post };
        defer first.deinit(a);
        for (probabilities[0..cut]) |p| try first.push(a, p);
        var bytes: std.Io.Writer.Allocating = .init(a);
        defer bytes.deinit();
        try first.encode(&bytes.writer);
        var second = Smoother{ .post = post };
        defer second.deinit(a);
        var r: std.Io.Reader = .fixed(bytes.written());
        try second.decode(a, &r);
        for (probabilities[cut..]) |p| try second.push(a, p);
        try second.finish(a);
        // The checkpoint carries the runs already kept, so the resumed
        // smoother ends with every run one pass keeps.
        try std.testing.expectEqualSlices(Run, whole, second.kept.items);
    }
}
