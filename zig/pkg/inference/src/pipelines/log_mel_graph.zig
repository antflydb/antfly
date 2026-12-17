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

//! The NeMo log-mel front end (`parakeet_features.zig`) as backend
//! operators, so a forward starts from PCM on the device and its plan
//! covers the front end too.
//!
//! Framing, pre-emphasis, the window and the DFT are one strided `conv1d`
//! whose kernels are the windowed cosine and sine rows. Squaring is a
//! `multiply`; the mel filterbank, summing the two halves, and the log
//! guard are a pointwise `conv1d` with a bias. Then `log`, and optionally
//! per-feature normalization from reductions.
//!
//! The DFT is a matrix product, not an FFT: `n_fft / 2 + 1` kernels of
//! `n_fft + 1` taps per frame. That suits a GPU and costs a host CPU more
//! than its FFT, so host backends keep `parakeet_features.zig` unless asked.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const host = @import("parakeet_features.zig");

const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;

pub const Frontend = struct {
    config: host.LogMelConfig,
    /// `[2 * bins, 1, n_fft + 1]`: cosine rows, then sine rows.
    dft: CT,
    dft_bias: CT,
    /// `[n_mels, 2 * bins, 1]`: the filterbank over both halves.
    mel: CT,
    /// `[n_mels]`: the log guard.
    guard: CT,

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: host.LogMelConfig) !Frontend {
        var plan = try host.LogMelPlan.init(allocator, config);
        defer plan.deinit();
        const n_fft: usize = config.n_fft;
        const bins = n_fft / 2 + 1;
        const mels: usize = config.num_mel_bins;
        const taps = n_fft + 1;
        const pre: f64 = config.preemphasis;

        // Tap j reads the sample one before segment sample j, so segment
        // sample k = x[k] - pre * x[k - 1] folds into the kernel.
        const kernel = try allocator.alloc(f32, 2 * bins * taps);
        defer allocator.free(kernel);
        for (0..bins) |bin| {
            const cos_row = kernel[bin * taps ..][0..taps];
            const sin_row = kernel[(bins + bin) * taps ..][0..taps];
            for (0..taps) |j| {
                var c: f64 = 0;
                var s: f64 = 0;
                inline for (.{ .{ j -% 1, 1.0 }, .{ j, -pre } }) |term| {
                    const k = term[0];
                    if (k < n_fft) {
                        const angle = 2.0 * std.math.pi * @as(f64, @floatFromInt((bin * k) % n_fft)) / @as(f64, @floatFromInt(n_fft));
                        const w = @as(f64, plan.window[k]) * term[1];
                        c += w * @cos(angle);
                        s += w * @sin(angle);
                    }
                }
                cos_row[j] = @floatCast(c);
                sin_row[j] = @floatCast(s);
            }
        }
        const filters = try allocator.alloc(f32, mels * 2 * bins);
        defer allocator.free(filters);
        for (0..mels) |m| {
            const row = plan.filters[m * bins ..][0..bins];
            @memcpy(filters[m * 2 * bins ..][0..bins], row);
            @memcpy(filters[m * 2 * bins + bins ..][0..bins], row);
        }
        const zeros = try allocator.alloc(f32, 2 * bins);
        defer allocator.free(zeros);
        @memset(zeros, 0);
        const guards = try allocator.alloc(f32, mels);
        defer allocator.free(guards);
        @memset(guards, host.log_zero_guard);

        const dft = try cb.fromFloat32Shape(kernel, &.{ @intCast(2 * bins), 1, @intCast(taps) });
        errdefer cb.free(dft);
        const dft_bias = try cb.fromFloat32Shape(zeros, &.{@intCast(2 * bins)});
        errdefer cb.free(dft_bias);
        const mel = try cb.fromFloat32Shape(filters, &.{ @intCast(mels), @intCast(2 * bins), 1 });
        errdefer cb.free(mel);
        const guard = try cb.fromFloat32Shape(guards, &.{@intCast(mels)});
        return .{ .config = config, .dft = dft, .dft_bias = dft_bias, .mel = mel, .guard = guard };
    }

    pub fn deinit(self: *Frontend, cb: *const ComputeBackend) void {
        cb.free(self.dft);
        cb.free(self.dft_bias);
        cb.free(self.mel);
        cb.free(self.guard);
    }

    pub fn frames(self: *const Frontend, samples: usize) usize {
        return samples / self.config.hop_length;
    }

    /// Time-major log-mel features `[frames(samples.len), n_mels]` of mono
    /// PCM, as a backend tensor. Caller frees.
    pub fn features(self: *const Frontend, cb: *const ComputeBackend, allocator: std.mem.Allocator, samples: []const f32) !CT {
        const n_fft: usize = self.config.n_fft;
        const hop: usize = self.config.hop_length;
        const bins = n_fft / 2 + 1;
        const mels: usize = self.config.num_mel_bins;
        const count = self.frames(samples.len);
        if (count < 2) return error.AudioTooShort;
        for (samples) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;

        // The recording between the zeros a centered frame reads past its
        // ends. A sample past the end must come out as zero after
        // pre-emphasis, so the tail continues x[last] * pre^m instead.
        const lead = n_fft / 2 + 1;
        const length = (count - 1) * hop + n_fft + 1;
        const padded = try allocator.alloc(f32, length);
        defer allocator.free(padded);
        @memset(padded[0..lead], 0);
        const body = @min(samples.len, length - lead);
        @memcpy(padded[lead..][0..body], samples[0..body]);
        var carry: f32 = if (body == samples.len) samples[samples.len - 1] else 0;
        for (padded[lead + body ..]) |*value| {
            carry *= self.config.preemphasis;
            value.* = carry;
        }

        const pcm = try cb.fromFloat32Shape(padded, &.{ 1, 1, @intCast(length) });
        defer cb.free(pcm);
        const spectrum = try cb.conv1d(pcm, self.dft, self.dft_bias, 1, 1, 2 * bins, length, n_fft + 1, hop, 0);
        defer cb.free(spectrum);
        const squared = try cb.multiply(spectrum, spectrum);
        defer cb.free(squared);
        const energy = try cb.conv1d(squared, self.mel, self.guard, 1, 2 * bins, mels, count, 1, 1, 0);
        defer cb.free(energy);
        const logged = try cb.primLog(energy);
        defer cb.free(logged);
        const channel_major = [_]i64{ 1, @intCast(mels), @intCast(count) };
        const swapped = try cb.primTranspose(logged, &.{ 0, 2, 1 }, &channel_major);
        defer cb.free(swapped);
        const rows = try cb.primReshape(swapped, &.{ @intCast(count), @intCast(mels) });
        if (!self.config.normalize) return rows;
        defer cb.free(rows);
        return self.normalized(cb, allocator, rows, count);
    }

    /// Per-feature normalization over time with the unbiased variance.
    fn normalized(self: *const Frontend, cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: CT, count: usize) !CT {
        const mels: usize = self.config.num_mel_bins;
        const shape = [_]i64{ @intCast(count), @intCast(mels) };
        const vector = [_]i64{@intCast(mels)};
        const constants = try allocator.alloc(f32, mels);
        defer allocator.free(constants);

        @memset(constants, 1.0 / @as(f32, @floatFromInt(count)));
        const inverse_count = try cb.fromFloat32Shape(constants, &.{@intCast(mels)});
        defer cb.free(inverse_count);
        @memset(constants, 1.0 / @as(f32, @floatFromInt(count - 1)));
        const inverse_freedom = try cb.fromFloat32Shape(constants, &.{@intCast(mels)});
        defer cb.free(inverse_freedom);
        @memset(constants, host.normalize_epsilon);
        const epsilon = try cb.fromFloat32Shape(constants, &.{@intCast(mels)});
        defer cb.free(epsilon);

        const sum_raw = try cb.primReduceSum(rows, &.{0}, &shape);
        defer cb.free(sum_raw);
        const sum = try cb.primReshape(sum_raw, &vector);
        defer cb.free(sum);
        const mean = try cb.multiply(sum, inverse_count);
        defer cb.free(mean);
        const mean_rows = try cb.primBroadcastInDim(mean, &shape, &.{1}, &vector);
        defer cb.free(mean_rows);
        const centered = try cb.primSubtract(rows, mean_rows);
        defer cb.free(centered);
        const squares = try cb.multiply(centered, centered);
        defer cb.free(squares);
        const square_sum_raw = try cb.primReduceSum(squares, &.{0}, &shape);
        defer cb.free(square_sum_raw);
        const square_sum = try cb.primReshape(square_sum_raw, &vector);
        defer cb.free(square_sum);
        const variance = try cb.multiply(square_sum, inverse_freedom);
        defer cb.free(variance);
        const deviation = try cb.primSqrt(variance);
        defer cb.free(deviation);
        const denominator = try cb.add(deviation, epsilon);
        defer cb.free(denominator);
        const denominator_rows = try cb.primBroadcastInDim(denominator, &shape, &.{1}, &vector);
        defer cb.free(denominator_rows);
        return cb.primDivide(centered, denominator_rows);
    }
};

fn testSignal(allocator: std.mem.Allocator, samples: usize) ![]f32 {
    const out = try allocator.alloc(f32, samples);
    var state: u32 = 7;
    for (out, 0..) |*s, i| {
        state = state *% 1664525 +% 1013904223;
        const noise = @as(f32, @floatFromInt(state >> 8)) / 16777216.0 - 0.5;
        const t: f32 = @floatFromInt(i);
        s.* = 0.3 * @sin(t * 0.07) + 0.2 * @sin(t * 0.61) + 0.05 * noise;
    }
    return out;
}

test "log-mel graph matches the host front end" {
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    var native = try plan_mod.TestBackend.init(a);
    defer native.deinit(a);
    // 16,050 samples: the last frames read past the end of the recording.
    const samples = try testSignal(a, 16050);
    defer a.free(samples);
    inline for (.{ false, true }) |normalize| {
        const config = host.LogMelConfig{ .num_mel_bins = 80, .normalize = normalize };
        var expected = try host.computeLogMel(a, config, samples);
        defer expected.deinit(a);
        var frontend = try Frontend.init(&native.cb, a, config);
        defer frontend.deinit(&native.cb);
        const tensor = try frontend.features(&native.cb, a, samples);
        defer native.cb.free(tensor);
        const actual = try native.cb.toFloat32(tensor, a);
        defer a.free(actual);
        try std.testing.expectEqual(expected.data.len, actual.len);
        var worst: f32 = 0;
        for (expected.data, actual) |e, v| worst = @max(worst, @abs(e - v));
        std.debug.print("log-mel graph normalize={} max |diff| {d}\n", .{ normalize, worst });
        try std.testing.expect(worst < 2e-3);
    }
    try std.testing.expectError(error.AudioTooShort, blk: {
        var frontend = try Frontend.init(&native.cb, a, .{});
        defer frontend.deinit(&native.cb);
        break :blk frontend.features(&native.cb, a, samples[0..200]);
    });
}
