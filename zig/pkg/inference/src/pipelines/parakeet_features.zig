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

//! NeMo/FastConformer log-mel features (`ParakeetFeatureExtractor`).
//!
//! Pre-emphasis, a centered zero-padded STFT with a symmetric Hann window of
//! `win_length` samples centered in `n_fft`, the power spectrum through a
//! Slaney-normalized Slaney-scale filterbank, `ln(x + 2^-24)`, then
//! per-feature mean/variance normalization over the valid frames.
//!
//! The output is time-major `[frames, n_mels]`. Only valid frames are
//! returned: the trailing frame the reference extractor emits and masks to
//! zero carries no information, and the encoder's zero conv padding gives
//! identical rows without it.

const std = @import("std");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const generic = @import("inference_audio");
const parakeet = @import("../models/parakeet.zig");

const log_zero_guard: f32 = 1.0 / 16777216.0; // 2^-24
const normalize_epsilon: f32 = 1e-5;

pub const Features = struct {
    data: []f32,
    frames: usize,
    n_mels: usize,

    pub fn deinit(self: *Features, allocator: std.mem.Allocator) void {
        allocator.free(self.data);
    }
};

/// Number of valid feature frames for `samples` audio samples.
pub fn validFrames(config: parakeet.Config, samples: usize) usize {
    return samples / config.hop_length;
}

/// Length of the equal chunks, each at most `max_seconds` (and at least one
/// second), that long audio is split into before transcription. Encoder
/// memory grows with chunk length: quadratically in attention and linearly
/// in the subsampling convolutions.
pub fn chunkLength(config: parakeet.Config, total_samples: usize, max_seconds: u32) usize {
    const rate: usize = config.sampling_rate;
    const max_chunk = @max(@as(usize, max_seconds) * rate, rate);
    const chunks = @max(1, (total_samples + max_chunk - 1) / max_chunk);
    return @max(1, (total_samples + chunks - 1) / chunks);
}

/// Chunks shorter than this are skipped: they hold no feature frame.
pub fn minChunkSamples(config: parakeet.Config) usize {
    return 2 * @as(usize, config.hop_length);
}

pub fn compute(allocator: std.mem.Allocator, config: parakeet.Config, samples: []const f32) !Features {
    return computeWithControl(allocator, config, samples, null);
}

pub fn computeWithControl(allocator: std.mem.Allocator, config: parakeet.Config, samples: []const f32, control: ?Control) !Features {
    if (control) |active| try active.check();
    const n_fft: usize = config.n_fft;
    const hop: usize = config.hop_length;
    const n_mels: usize = config.num_mel_bins;
    const n_freq = n_fft / 2 + 1;
    const frames = validFrames(config, samples.len);
    if (frames < 2) return error.AudioTooShort;
    for (samples) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;

    // Pre-emphasis, then center padding of n_fft/2 zeros on both sides.
    const pad = n_fft / 2;
    const padded = try allocator.alloc(f32, samples.len + 2 * pad);
    defer allocator.free(padded);
    @memset(padded, 0);
    const body = padded[pad..][0..samples.len];
    body[0] = samples[0];
    for (1..samples.len) |i| body[i] = samples[i] - config.preemphasis * samples[i - 1];

    // torch.hann_window(win_length, periodic=False) centered in n_fft.
    const window = try allocator.alloc(f32, n_fft);
    defer allocator.free(window);
    @memset(window, 0);
    const win: usize = config.win_length;
    const offset = (n_fft - win) / 2;
    for (0..win) |i| {
        const phase = 2.0 * std.math.pi * @as(f64, @floatFromInt(i)) / @as(f64, @floatFromInt(win - 1));
        window[offset + i] = @floatCast(0.5 - 0.5 * @cos(phase));
    }

    const filters = try generic.melFilterbankWithScale(allocator, @intCast(n_mels), @intCast(n_fft), config.sampling_rate, 0, 0, .slaney);
    defer allocator.free(filters);
    var plan = try generic.FftPlan.init(allocator, n_fft);
    defer plan.deinit(allocator);
    const power = try allocator.alloc(f32, n_freq);
    defer allocator.free(power);

    // Each triangular filter is zero outside one span of bins; terms outside
    // it add exact zeros, so the dot product runs over the span alone.
    const spans = try allocator.alloc([2]usize, n_mels);
    defer allocator.free(spans);
    for (spans, 0..) |*span, m| {
        const filter = filters[m * n_freq ..][0..n_freq];
        var lo: usize = 0;
        while (lo < n_freq and filter[lo] == 0) lo += 1;
        var hi: usize = n_freq;
        while (hi > lo and filter[hi - 1] == 0) hi -= 1;
        span.* = .{ lo, hi };
    }

    const out = try allocator.alloc(f32, frames * n_mels);
    errdefer allocator.free(out);
    for (0..frames) |frame| {
        if (frame % 32 == 0) if (control) |active| try active.check();
        try plan.powerSpectrumWindowed(padded[frame * hop ..][0..n_fft], window, power);
        const row = out[frame * n_mels ..][0..n_mels];
        for (row, spans, 0..) |*value, span, m| {
            const filter = filters[m * n_freq ..][span[0]..span[1]];
            var sum: f64 = 0;
            for (filter, power[span[0]..span[1]]) |f, p| sum += @as(f64, f) * @as(f64, p);
            value.* = @log(@as(f32, @floatCast(sum)) + log_zero_guard);
        }
    }

    // Per-feature normalization with the unbiased variance.
    const count: f64 = @floatFromInt(frames);
    for (0..n_mels) |m| {
        var mean: f64 = 0;
        for (0..frames) |t| mean += out[t * n_mels + m];
        mean /= count;
        var variance: f64 = 0;
        for (0..frames) |t| {
            const d = out[t * n_mels + m] - mean;
            variance += d * d;
        }
        variance /= count - 1;
        const denom: f64 = @sqrt(variance) + normalize_epsilon;
        for (0..frames) |t| out[t * n_mels + m] = @floatCast((out[t * n_mels + m] - mean) / denom);
    }
    return .{ .data = out, .frames = frames, .n_mels = n_mels };
}

test "parakeet features normalize each mel bin over valid frames" {
    const a = std.testing.allocator;
    const config = parakeet.Config{ .num_mel_bins = 80 };
    const samples = try a.alloc(f32, 16000);
    defer a.free(samples);
    var state: u32 = 1;
    for (samples, 0..) |*s, i| {
        state = state *% 1664525 +% 1013904223;
        const noise = @as(f32, @floatFromInt(state >> 8)) / 16777216.0 - 0.5;
        s.* = 0.3 * @sin(@as(f32, @floatFromInt(i)) * 0.07) + 0.05 * noise;
    }
    var features = try compute(a, config, samples);
    defer features.deinit(a);
    try std.testing.expectEqual(@as(usize, 100), features.frames);
    for (0..80) |m| {
        var mean: f64 = 0;
        for (0..features.frames) |t| mean += features.data[t * 80 + m];
        try std.testing.expectApproxEqAbs(@as(f64, 0), mean / 100.0, 1e-4);
    }
    try std.testing.expectError(error.AudioTooShort, compute(a, config, samples[0..200]));
}

test "chunks split long audio into equal pieces" {
    const config = parakeet.Config{ .sampling_rate = 16000, .hop_length = 160 };
    try std.testing.expectEqual(@as(usize, 16000 * 20), chunkLength(config, 16000 * 20, 30));
    // 70 s with a 30 s limit is three 23.3 s chunks.
    try std.testing.expectEqual(@as(usize, (16000 * 70 + 2) / 3), chunkLength(config, 16000 * 70, 30));
    try std.testing.expectEqual(@as(usize, 16000), chunkLength(config, 16000 * 3, 0));
}

test "Parakeet feature extraction checks cancellation during frame processing" {
    const Check = struct {
        fn run(raw: ?*anyopaque) !void {
            const count: *usize = @ptrCast(@alignCast(raw.?));
            count.* += 1;
            if (count.* == 3) return error.Cancelled;
        }
    };
    var checks: usize = 0;
    const samples: [8000]f32 = @splat(0);
    try std.testing.expectError(error.Cancelled, computeWithControl(std.testing.allocator, .{}, &samples, .{
        .ptr = &checks,
        .check_fn = Check.run,
    }));
}
