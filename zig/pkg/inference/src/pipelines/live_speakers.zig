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

//! Live speaker labels for a streaming transcription session.
//!
//! Session audio is fed to a low-latency speaker analysis as it arrives; the
//! analysis finalizes a region timeline `chunk + right_context` behind the
//! audio (1.04 s for the default profile). Final transcript events wait in a
//! holdback queue until the timeline covers their end, then leave with their
//! speakers attached, so a label is never revised after it is sent. Partial
//! events carry no speaker and are released in order with the finals around
//! them. A speaker change inside an open segment is reported to the
//! session's endpointing so the segment closes at the turn.

const std = @import("std");
const timeline_mod = @import("inference_chunker").diarization;
const analysis = @import("speaker_analysis.zig");
const attribution = @import("speaker_attribution.zig");
const model = @import("../models/nemotron3_diarization.zig");

pub const Labels = struct {
    speaker: ?u8,
    speakers: u8,
};

pub const LiveSpeakers = struct {
    allocator: std.mem.Allocator,
    backend: analysis.Backend,
    analyzer: analysis.Analyzer,
    timeline: timeline_mod.Timeline = .{},
    /// 16 kHz session audio from sample `base` on, not yet consumed.
    pending: std.ArrayListUnmanaged(f32) = .empty,
    base: u64 = 0,
    received: u64 = 0,
    finished: bool = false,

    pub fn init(allocator: std.mem.Allocator, config: model.Config, backend: analysis.Backend, profile: model.ProfileName, max_speakers: u8, min_silence_ms: ?u32) !LiveSpeakers {
        return .{
            .allocator = allocator,
            .backend = backend,
            .analyzer = try analysis.Analyzer.init(allocator, config, .{ .profile = profile, .max_speakers = max_speakers, .min_silence_ms = min_silence_ms }, backend),
        };
    }

    pub fn deinit(self: *LiveSpeakers) void {
        self.analyzer.deinit();
        self.timeline.deinit(self.allocator);
        self.pending.deinit(self.allocator);
    }

    /// Session time covered by final speaker regions, in milliseconds.
    pub fn coveredMs(self: *const LiveSpeakers) u64 {
        const count = self.timeline.len();
        if (count == 0) return 0;
        return @intCast(@divFloor(self.timeline.at(count - 1).end_ns, std.time.ns_per_ms));
    }

    /// Feed 16 kHz session audio and analyze every complete step.
    pub fn feed(self: *LiveSpeakers, samples: []const f32) !void {
        if (self.finished) return error.SessionClosed;
        // The browser also feeds whole recordings here. Bound the FFT
        // and embedding workspaces independently of the input duration.
        var packets = std.mem.window(f32, samples, analysis.sample_rate, analysis.sample_rate);
        while (packets.next()) |packet| {
            try self.pending.appendSlice(self.allocator, packet);
            self.received += packet.len;
            try self.run(null);
        }
    }

    /// The session ended: analyze what remains and close the timeline.
    pub fn finish(self: *LiveSpeakers) !void {
        if (self.finished) return;
        try self.run(self.received);
        self.finished = true;
    }

    fn run(self: *LiveSpeakers, total: ?u64) !void {
        const factor: u64 = self.analyzer.config.subsampling_factor;
        var regions: std.ArrayListUnmanaged(timeline_mod.Span) = .empty;
        defer regions.deinit(self.allocator);
        while (!self.analyzer.finished) {
            // A centered FFT needs samples past the last hop. Count only
            // complete windows until EOF, when the feature plan pads the tail.
            const config = self.analyzer.config;
            const lookahead = if (total == null) config.n_fft / 2 -| config.hop_length else 0;
            const available = self.analyzer.totalFrames(self.received -| lookahead) -| self.analyzer.pushed_frames;
            const count: u64 = if (total != null) @max(available, 1) else available - available % factor;
            if (count == 0) break;
            const wanted = self.analyzer.need(count, total);
            if (total == null and wanted.end > self.received) break;
            const end = @min(wanted.end, self.received);
            const lo: usize = @intCast(wanted.first - self.base);
            const hi: usize = @intCast(end - self.base);
            try self.analyzer.advance(self.backend, self.pending.items[lo..hi], wanted.first, total, count, &regions);
            if (total == null) {
                // Drop audio no later frame reads.
                const keep_from = self.analyzer.need(factor, null).first;
                if (keep_from > self.base) {
                    const drop: usize = @intCast(keep_from - self.base);
                    std.mem.copyForwards(f32, self.pending.items[0 .. self.pending.items.len - drop], self.pending.items[drop..]);
                    self.pending.shrinkRetainingCapacity(self.pending.items.len - drop);
                    self.base = keep_from;
                }
            }
        }
        for (regions.items) |region| try self.timeline.append(self.allocator, region);
    }

    /// Speakers of a final segment `[start_ms, end_ms)`, or null while the
    /// timeline does not cover it yet.
    pub fn labels(self: *const LiveSpeakers, start_ms: u64, end_ms: u64) ?Labels {
        if (!self.finished and end_ms > self.coveredMs()) return null;
        return .{
            .speaker = attribution.dominant(self.timeline, start_ms, end_ms, 1000),
            .speakers = attribution.present(self.timeline, start_ms, end_ms, 200),
        };
    }

    /// First speaker turn after `start_ms` and before `end_ms` within the
    /// covered timeline, in milliseconds; null when none is final yet.
    pub fn turnBefore(self: *const LiveSpeakers, start_ms: u64, end_ms: u64) ?u64 {
        const limit_ms = @min(end_ms, self.coveredMs());
        if (limit_ms <= start_ms) return null;
        const start_ns: i64 = @intCast(start_ms * std.time.ns_per_ms);
        const limit_ns: i64 = @intCast(limit_ms * std.time.ns_per_ms);
        const turn = self.timeline.turnEnd(start_ns, limit_ns);
        if (turn >= limit_ns) return null;
        return @intCast(@divFloor(turn, std.time.ns_per_ms));
    }
};

/// Hold events back until their speakers are final; release in order.
pub fn Holdback(comptime Event: type) type {
    return struct {
        const Self = @This();
        queue: std.ArrayListUnmanaged(Event) = .empty,

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            for (self.queue.items) |*event| event.deinit(allocator);
            self.queue.deinit(allocator);
        }

        pub fn push(self: *Self, allocator: std.mem.Allocator, event: Event) !void {
            try self.queue.append(allocator, event);
        }

        /// Move every releasable event from the head of the queue to `out`,
        /// stamping finals with `label(event)`; stops at the first final
        /// whose speakers are not final yet.
        pub fn release(self: *Self, allocator: std.mem.Allocator, speakers: *const LiveSpeakers, out: *std.ArrayListUnmanaged(Event)) !void {
            // Reserve before transferring ownership so failure leaves all
            // events owned exclusively by the queue.
            try out.ensureUnusedCapacity(allocator, self.queue.items.len);
            var released: usize = 0;
            for (self.queue.items) |*event| {
                if (event.kind == .final) {
                    const found = speakers.labels(event.start_ms, event.end_ms) orelse break;
                    event.speaker = found.speaker;
                    event.speakers = found.speakers;
                }
                out.appendAssumeCapacity(event.*);
                released += 1;
            }
            std.mem.copyForwards(Event, self.queue.items[0 .. self.queue.items.len - released], self.queue.items[released..]);
            self.queue.shrinkRetainingCapacity(self.queue.items.len - released);
        }
    };
}

test "live speakers hold finals until covered and report turns" {
    const a = std.testing.allocator;
    const Event = struct {
        kind: enum { partial, final },
        start_ms: u64,
        end_ms: u64,
        speaker: ?u8 = null,
        speakers: u8 = 0,
        fn deinit(_: *@This(), _: std.mem.Allocator) void {}
    };
    // A finished timeline built directly: speaker 0 for 1 s, then speaker 1.
    var live = LiveSpeakers{ .allocator = a, .backend = undefined, .analyzer = undefined, .finished = true };
    defer live.timeline.deinit(a);
    defer live.pending.deinit(a);
    try live.timeline.append(a, .{ .start_ns = 0, .end_ns = std.time.ns_per_s, .speakers = 0b01 });
    try live.timeline.append(a, .{ .start_ns = std.time.ns_per_s, .end_ns = 2 * std.time.ns_per_s, .speakers = 0b10 });
    var hold: Holdback(Event) = .{};
    defer hold.deinit(a);
    try hold.push(a, .{ .kind = .final, .start_ms = 0, .end_ms = 900 });
    try hold.push(a, .{ .kind = .partial, .start_ms = 1000, .end_ms = 1500 });
    try hold.push(a, .{ .kind = .final, .start_ms = 1000, .end_ms = 1900 });
    var out: std.ArrayListUnmanaged(Event) = .empty;
    defer out.deinit(a);
    try std.testing.expectError(error.OutOfMemory, hold.release(std.testing.failing_allocator, &live, &out));
    try std.testing.expectEqual(3, hold.queue.items.len);
    try std.testing.expectEqual(0, out.items.len);
    try hold.release(a, &live, &out);
    try std.testing.expectEqual(@as(usize, 3), out.items.len);
    try std.testing.expectEqual(@as(?u8, 0), out.items[0].speaker);
    try std.testing.expectEqual(@as(?u8, null), out.items[1].speaker);
    try std.testing.expectEqual(@as(?u8, 1), out.items[2].speaker);
    try std.testing.expectEqual(@as(?u64, 1000), live.turnBefore(0, 2000));
    try std.testing.expectEqual(@as(?u64, null), live.turnBefore(1100, 2000));
}
