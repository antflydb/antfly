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

//! Shot boundaries from TransNet V2 frame probabilities.
//!
//! `Detector` feeds frames through the network the way upstream
//! `predict_frames` does: windows of 100 frames advance by 50, each keeping
//! the predictions of its middle 50, with the first and last frames repeated
//! as context before and after the source. Frames arrive incrementally and
//! at most one window of them is retained, so offline files and growing
//! sources share one loop. A window runs once its last context frame has
//! arrived, or when the source ends.
//!
//! `Timeline` turns the cut-frame probabilities into shot boundaries the way
//! upstream `predictions_to_scenes` does: frames above the threshold form a
//! transition, the outgoing shot ends on its first frame and the incoming
//! shot starts on the first frame after it. Boundaries are the presentation
//! times of the first frames of incoming shots.

const std = @import("std");
const model = @import("../models/transnetv2.zig");

pub const frame_bytes = model.frame_bytes;
/// Analysis cadence: 25 frames per second, the rate of most of the
/// network's training video. Higher-rate sources are sampled down.
pub const default_step_ns: i64 = 40 * std.time.ns_per_ms;
pub const default_threshold: f32 = 0.5;

/// One network window: `pixels` holds `frames` 48x27 RGB frames.
pub const Run = struct {
    context: *anyopaque,
    run: *const fn (context: *anyopaque, allocator: std.mem.Allocator, pixels: []const u8, frames: usize) anyerror![][2]f32,
};

pub const Detector = struct {
    allocator: std.mem.Allocator,
    /// Retained frames and their presentation times, starting at source
    /// frame `retained_start`.
    retained: std.ArrayList(u8) = .empty,
    times: std.ArrayList(i64) = .empty,
    retained_start: usize = 0,
    /// Frames pushed so far.
    pushed: usize = 0,
    /// Next window to run; window `k` predicts frames `[50k, 50k + 50)`.
    next_window: usize = 0,
    /// Assembled network input, reused across windows.
    input: []u8 = &.{},

    pub fn init(allocator: std.mem.Allocator) !Detector {
        return .{ .allocator = allocator, .input = try allocator.alloc(u8, model.window_frames * frame_bytes) };
    }

    pub fn deinit(self: *Detector) void {
        self.retained.deinit(self.allocator);
        self.times.deinit(self.allocator);
        self.allocator.free(self.input);
        self.* = undefined;
    }

    /// Frames whose predictions have been delivered.
    pub fn predicted(self: *const Detector) usize {
        return @min(self.next_window * model.step_frames, self.pushed);
    }

    /// Add the next frame, shown from `time_ns`, and deliver the predictions
    /// of every window it completes to
    /// `sink.accept(first_frame, probabilities, times)`.
    pub fn push(self: *Detector, frame: []const u8, time_ns: i64, run: Run, sink: anytype) !void {
        if (frame.len != frame_bytes) return error.InvalidInputShape;
        if (self.times.items.len != 0 and time_ns <= self.times.items[self.times.items.len - 1]) return error.InvalidShotFrameOrder;
        try self.times.ensureUnusedCapacity(self.allocator, 1);
        try self.retained.appendSlice(self.allocator, frame);
        self.times.appendAssumeCapacity(time_ns);
        self.pushed += 1;
        while (self.windowLast(self.next_window) < self.pushed) try self.runWindow(run, sink, false);
    }

    /// The source ended: run the windows that still have frames to predict.
    pub fn finish(self: *Detector, run: Run, sink: anytype) !void {
        while (self.next_window * model.step_frames < self.pushed) try self.runWindow(run, sink, true);
    }

    /// Source index of the last frame window `k` reads, before clamping.
    fn windowLast(_: *const Detector, k: usize) usize {
        return k * model.step_frames + model.step_frames + model.context_frames - 1;
    }

    fn runWindow(self: *Detector, run: Run, sink: anytype, final: bool) !void {
        std.debug.assert(self.pushed != 0);
        const k = self.next_window;
        const first = @as(isize, @intCast(k * model.step_frames)) - @as(isize, @intCast(model.context_frames));
        const last_available = self.pushed - 1;
        if (!final) std.debug.assert(self.windowLast(k) <= last_available);
        for (0..model.window_frames) |slot| {
            const wanted = first + @as(isize, @intCast(slot));
            const source: usize = if (wanted < 0) 0 else @min(@as(usize, @intCast(wanted)), last_available);
            std.debug.assert(source >= self.retained_start);
            const offset = (source - self.retained_start) * frame_bytes;
            @memcpy(self.input[slot * frame_bytes ..][0..frame_bytes], self.retained.items[offset..][0..frame_bytes]);
        }
        const probabilities = try run.run(run.context, self.allocator, self.input, model.window_frames);
        defer self.allocator.free(probabilities);
        if (probabilities.len != model.window_frames) return error.UnexpectedOutputShape;
        const start = k * model.step_frames;
        const count = @min(model.step_frames, self.pushed - start);
        const time_offset = start - self.retained_start;
        try sink.accept(start, probabilities[model.context_frames..][0..count], self.times.items[time_offset..][0..count]);
        self.next_window += 1;
        // The next window reads from 25 frames before its first prediction.
        const keep_from = (self.next_window * model.step_frames) -| model.context_frames;
        if (keep_from > self.retained_start) {
            const drop = @min(keep_from, self.pushed) - self.retained_start;
            const bytes = drop * frame_bytes;
            std.mem.copyForwards(u8, self.retained.items[0 .. self.retained.items.len - bytes], self.retained.items[bytes..]);
            self.retained.shrinkRetainingCapacity(self.retained.items.len - bytes);
            std.mem.copyForwards(i64, self.times.items[0 .. self.times.items.len - drop], self.times.items[drop..]);
            self.times.shrinkRetainingCapacity(self.times.items.len - drop);
            self.retained_start += drop;
        }
    }
};

/// Shot boundaries over frames with known presentation times.
pub const Timeline = struct {
    threshold: f32 = default_threshold,
    /// Start times of every shot after the first, ascending.
    cuts: std.ArrayList(i64) = .empty,
    /// Frames whose predictions were appended.
    frames: usize = 0,
    /// Whether the last appended frame was above the threshold.
    in_transition: bool = false,
    /// Whether a transition started after the first frame; one starting on
    /// it only delays the first shot.
    transition_cuts: bool = false,
    /// Time through which shot membership is final: the time of the last
    /// frame below the threshold. A transition still open at the end is not
    /// final until a frame below follows it.
    settled_ns: ?i64 = null,
    /// Time of the last appended frame.
    last_ns: ?i64 = null,

    pub fn deinit(self: *Timeline, allocator: std.mem.Allocator) void {
        self.cuts.deinit(allocator);
    }

    /// Append the probabilities of the next frames, as `Detector` delivers
    /// them (`first` must equal `frames`).
    pub fn accept(self: *Timeline, allocator: std.mem.Allocator, first: usize, probabilities: []const [2]f32, times: []const i64) !void {
        if (first != self.frames or times.len != probabilities.len) return error.InvalidShotPredictionOrder;
        for (probabilities, times) |p, time| {
            const above = p[0] > self.threshold;
            if (above and !self.in_transition) self.transition_cuts = self.frames != 0;
            if (!above and self.in_transition and self.transition_cuts) try self.cuts.append(allocator, time);
            if (!above) self.settled_ns = time;
            self.in_transition = above;
            self.last_ns = time;
            self.frames += 1;
        }
    }

    /// The first boundary in `[from, before)`, if any.
    pub fn firstCut(self: *const Timeline, from: i64, before: i64) ?i64 {
        for (self.cuts.items) |cut| {
            if (cut >= before) return null;
            if (cut >= from) return cut;
        }
        return null;
    }

    /// Shots as half-open time intervals from `start_ns` to `end_ns`.
    /// Caller frees.
    pub fn shots(self: *const Timeline, allocator: std.mem.Allocator, start_ns: i64, end_ns: i64) ![][2]i64 {
        const out = try allocator.alloc([2]i64, self.cuts.items.len + 1);
        var start = start_ns;
        for (self.cuts.items, 0..) |cut, i| {
            out[i] = .{ start, cut };
            start = cut;
        }
        out[self.cuts.items.len] = .{ start, @max(start, end_ns) };
        return out;
    }
};

/// Adapts a `Timeline` to `Detector`'s sink.
pub const TimelineSink = struct {
    allocator: std.mem.Allocator,
    timeline: *Timeline,

    pub fn accept(self: TimelineSink, first: usize, probabilities: []const [2]f32, times: []const i64) !void {
        try self.timeline.accept(self.allocator, first, probabilities, times);
    }
};

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// A stand-in network: frame value `v` in its first byte predicts `v / 255`.
const EchoNetwork = struct {
    windows: usize = 0,
    /// First bytes of every window's input, for checking padding.
    seen: [8][model.window_frames]u8 = undefined,

    fn run(context: *anyopaque, allocator: std.mem.Allocator, pixels: []const u8, frames: usize) anyerror![][2]f32 {
        const self: *EchoNetwork = @ptrCast(@alignCast(context));
        const out = try allocator.alloc([2]f32, frames);
        for (out, 0..) |*row, t| {
            const value = pixels[t * frame_bytes];
            if (self.windows < self.seen.len) self.seen[self.windows][t] = value;
            row.* = .{ @as(f32, @floatFromInt(value)) / 255.0, 0 };
        }
        self.windows += 1;
        return out;
    }

    fn handle(self: *EchoNetwork) Run {
        return .{ .context = self, .run = run };
    }
};

const Collect = struct {
    values: std.ArrayList(f32) = .empty,
    allocator: std.mem.Allocator,

    pub fn accept(self: *Collect, first: usize, probabilities: []const [2]f32, times: []const i64) !void {
        try std.testing.expectEqual(self.values.items.len, first);
        for (probabilities, times, first..) |p, time, index| {
            try std.testing.expectEqual(@as(i64, @intCast(index)) * default_step_ns, time);
            try self.values.append(self.allocator, p[0]);
        }
    }
};

fn frameOf(value: u8) [frame_bytes]u8 {
    var frame: [frame_bytes]u8 = @splat(0);
    frame[0] = value;
    return frame;
}

test "shot detector predicts every frame once, in order, with edge frames repeated" {
    const a = std.testing.allocator;
    for ([_]usize{ 1, 49, 50, 51, 99, 100, 101, 175 }) |count| {
        var network = EchoNetwork{};
        var detector = try Detector.init(a);
        defer detector.deinit();
        var collect = Collect{ .allocator = a };
        defer collect.values.deinit(a);
        for (0..count) |i| {
            const frame = frameOf(@intCast(i % 200 + 1));
            try detector.push(&frame, @as(i64, @intCast(i)) * default_step_ns, network.handle(), &collect);
            // A window runs only once its last context frame arrived.
            try std.testing.expect(detector.predicted() + model.step_frames + model.context_frames > i);
        }
        try detector.finish(network.handle(), &collect);
        try std.testing.expectEqual(count, collect.values.items.len);
        for (collect.values.items, 0..) |value, i| {
            try std.testing.expectEqual(@as(f32, @floatFromInt(i % 200 + 1)) / 255.0, value);
        }
        try std.testing.expectEqual((count + model.step_frames - 1) / model.step_frames, network.windows);
        // Window 0 repeats the first frame before the source, and the last
        // window repeats the last frame after it.
        try std.testing.expectEqual(@as(u8, 1), network.seen[0][0]);
        try std.testing.expectEqual(@as(u8, 1), network.seen[0][model.context_frames]);
        const last_window = network.windows - 1;
        if (last_window < network.seen.len) try std.testing.expectEqual(@as(u8, @intCast((count - 1) % 200 + 1)), network.seen[last_window][model.window_frames - 1]);
        // At most one window of frames stays retained.
        try std.testing.expect(detector.retained.items.len <= (model.window_frames + model.step_frames) * frame_bytes);
    }
}

test "shot timeline places boundaries after each transition" {
    const a = std.testing.allocator;
    var timeline = Timeline{};
    defer timeline.deinit(a);
    const ms = std.time.ns_per_ms;
    // A hard cut on frame 2 and a dissolve over frames 5..6; frame 0 starts
    // above the threshold, which only delays the first shot. Frame 4 is
    // shown longer (a held picture).
    const p = [_][2]f32{ .{ 0.9, 0 }, .{ 0.1, 0 }, .{ 0.99, 0 }, .{ 0.0, 0 }, .{ 0.2, 0 }, .{ 0.6, 0 }, .{ 0.7, 0 }, .{ 0.1, 0 }, .{ 0.8, 0 } };
    const t = [_]i64{ 0, 40 * ms, 80 * ms, 120 * ms, 160 * ms, 240 * ms, 280 * ms, 320 * ms, 360 * ms };
    try timeline.accept(a, 0, p[0..4], t[0..4]);
    try std.testing.expectError(error.InvalidShotPredictionOrder, timeline.accept(a, 3, p[4..], t[4..]));
    try timeline.accept(a, 4, p[4..], t[4..]);
    try std.testing.expectEqualSlices(i64, &.{ 120 * ms, 320 * ms }, timeline.cuts.items);
    // The transition still open on the last frame is not final.
    try std.testing.expectEqual(@as(?i64, 320 * ms), timeline.settled_ns);
    try std.testing.expectEqual(@as(?i64, 320 * ms), timeline.firstCut(160 * ms, 400 * ms));
    try std.testing.expectEqual(@as(?i64, null), timeline.firstCut(160 * ms, 320 * ms));
    const shots = try timeline.shots(a, 0, 400 * ms);
    defer a.free(shots);
    try std.testing.expectEqual(@as(usize, 3), shots.len);
    try std.testing.expectEqual([2]i64{ 0, 120 * ms }, shots[0]);
    try std.testing.expectEqual([2]i64{ 320 * ms, 400 * ms }, shots[2]);
}
