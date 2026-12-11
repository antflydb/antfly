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
        const resampled = if (rate != sample_rate) try audio.copyOrResample(scratch, samples, sample_rate, rate) else null;
        defer if (resampled) |pcm| scratch.free(pcm);
        const pcm = resampled orelse samples;
        const limit: i64 = if (self.tokens_remaining) |value| @intCast(@min(value, std.math.maxInt(i64))) else -1;
        const Tensor = backends.Tensor;
        const inputs = [_]Tensor{
            Tensor.borrowFloat32(scratch, "pcm", &.{ 1, @intCast(pcm.len) }, pcm),
            Tensor.borrowInt64(scratch, "output_token_limit", &.{1}, &.{limit}),
        };
        const outputs = self.session.runWithControl(&inputs, scratch, self.control) catch |err| {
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
