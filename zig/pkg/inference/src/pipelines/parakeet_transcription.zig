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

    /// Names the window after the one transcribed next, so its encoder
    /// forward overlaps that one's decode. Null for none.
    pub fn expectNext(self: *Pipeline, samples: ?[]const f32) void {
        self.next = samples;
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
        const next_values: []const f32 = next_pcm orelse pcm[0..0];
        const inputs = [_]Tensor{
            Tensor.borrowFloat32(scratch, "pcm", &.{ 1, @intCast(pcm.len) }, pcm),
            Tensor.borrowInt64(scratch, "output_token_limit", &.{1}, &.{limit}),
            Tensor.borrowFloat32(scratch, "next_pcm", &.{ 1, @intCast(next_values.len) }, next_values),
            Tensor.borrowInt64(scratch, "ahead_owner", &.{1}, &.{@as(i64, @bitCast(self.ahead_owner))}),
        };
        const outputs = self.session.runWithControl(inputs[0..if (self.ahead_owner == 0) 2 else 4], scratch, self.control) catch |err| {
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

        return .{
            .allocator = self.allocator,
            .text = try self.allocator.dupe(u8, outputs[0].data),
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
