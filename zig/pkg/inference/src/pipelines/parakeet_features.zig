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

//! NeMo log-mel features (`ParakeetFeatureExtractor`,
//! `NemotronAsrStreamingFeatureExtractor`).
//!
//! Pre-emphasis, a centered zero-padded STFT with a symmetric Hann window of
//! `win_length` samples centered in `n_fft`, the power spectrum through a
//! Slaney-normalized Slaney-scale filterbank, `ln(x + 2^-24)`, then, for
//! Parakeet, per-feature mean/variance normalization over the valid frames.
//!
//! The output is time-major `[frames, n_mels]`. Only valid frames are
//! returned: the trailing frame the reference extractor emits and masks to
//! zero carries no information, and the encoder's zero conv padding gives
//! identical rows without it.

const std = @import("std");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const generic = @import("inference_audio");
const platform = @import("antfly_platform");
const parakeet = @import("../models/parakeet.zig");

pub const log_zero_guard: f32 = 1.0 / 16777216.0; // 2^-24
pub const normalize_epsilon: f32 = 1e-5;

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

/// Front-end parameters shared by the NeMo feature extractors.
pub const LogMelConfig = struct {
    sampling_rate: u32 = 16000,
    n_fft: u32 = 512,
    win_length: u32 = 400,
    hop_length: u32 = 160,
    num_mel_bins: u32 = 80,
    preemphasis: f32 = 0.97,
    /// Per-feature mean/variance normalization over the valid frames.
    normalize: bool = true,
};

pub fn compute(allocator: std.mem.Allocator, config: parakeet.Config, samples: []const f32) !Features {
    return computeWithControl(allocator, config, samples, null);
}

pub fn computeWithControl(allocator: std.mem.Allocator, config: parakeet.Config, samples: []const f32, control: ?Control) !Features {
    return computeLogMelWithControl(allocator, .{
        .sampling_rate = config.sampling_rate,
        .n_fft = config.n_fft,
        .win_length = config.win_length,
        .hop_length = config.hop_length,
        .num_mel_bins = config.num_mel_bins,
        .preemphasis = config.preemphasis,
    }, samples, control);
}

/// Window, filterbank and FFT plan shared by every frame of one front end.
pub const LogMelPlan = struct {
    allocator: std.mem.Allocator,
    config: LogMelConfig,
    window: []f32,
    filters: []f32,
    spans: [][2]usize,
    fft: generic.FftPlan,
    power: []f32,
    segment: []f32,

    pub fn init(allocator: std.mem.Allocator, config: LogMelConfig) !LogMelPlan {
        const n_fft: usize = config.n_fft;
        const n_mels: usize = config.num_mel_bins;
        const n_freq = n_fft / 2 + 1;
        // torch.hann_window(win_length, periodic=False) centered in n_fft.
        const window = try allocator.alloc(f32, n_fft);
        errdefer allocator.free(window);
        @memset(window, 0);
        const win: usize = config.win_length;
        const offset = (n_fft - win) / 2;
        for (0..win) |i| {
            const phase = 2.0 * std.math.pi * @as(f64, @floatFromInt(i)) / @as(f64, @floatFromInt(win - 1));
            window[offset + i] = @floatCast(0.5 - 0.5 * @cos(phase));
        }
        const filters = try generic.melFilterbankWithScale(allocator, @intCast(n_mels), @intCast(n_fft), config.sampling_rate, 0, 0, .slaney);
        errdefer allocator.free(filters);
        var fft = try generic.FftPlan.init(allocator, n_fft);
        errdefer fft.deinit(allocator);
        const power = try allocator.alloc(f32, n_freq);
        errdefer allocator.free(power);
        const segment = try allocator.alloc(f32, n_fft);
        errdefer allocator.free(segment);
        // Each triangular filter is zero outside one span of bins; terms
        // outside it add exact zeros, so the dot product runs over the span.
        const spans = try allocator.alloc([2]usize, n_mels);
        for (spans, 0..) |*span, m| {
            const filter = filters[m * n_freq ..][0..n_freq];
            var lo: usize = 0;
            while (lo < n_freq and filter[lo] == 0) lo += 1;
            var hi: usize = n_freq;
            while (hi > lo and filter[hi - 1] == 0) hi -= 1;
            span.* = .{ lo, hi };
        }
        return .{ .allocator = allocator, .config = config, .window = window, .filters = filters, .spans = spans, .fft = fft, .power = power, .segment = segment };
    }

    pub fn deinit(self: *LogMelPlan) void {
        self.allocator.free(self.window);
        self.allocator.free(self.filters);
        self.allocator.free(self.spans);
        self.fft.deinit(self.allocator);
        self.allocator.free(self.power);
        self.allocator.free(self.segment);
    }

    /// Log-mel row of one frame from `n_fft` pre-emphasized samples.
    pub fn frame(self: *LogMelPlan, segment: []const f32, row: []f32) !void {
        return self.frameWith(&self.fft, self.power, segment, row);
    }

    /// `frame` with the caller's FFT work area and power scratch.
    fn frameWith(self: *const LogMelPlan, fft: *generic.FftPlan, power: []f32, segment: []const f32, row: []f32) !void {
        const n_freq = self.config.n_fft / 2 + 1;
        try fft.powerSpectrumWindowed(segment, self.window, power);
        for (row, self.spans, 0..) |*value, span, m| {
            const filter = self.filters[m * n_freq ..][span[0]..span[1]];
            var sum: f64 = 0;
            for (filter, power[span[0]..span[1]]) |f, p| sum += @as(f64, f) * @as(f64, p);
            value.* = @log(@as(f32, @floatCast(sum)) + log_zero_guard);
        }
    }

    /// The pre-emphasized, zero-padded samples of frame `index`.
    fn fillSegment(self: *const LogMelPlan, segment: []f32, pcm: []const f32, pcm_start: u64, total: u64, index: u64) void {
        const n_fft: usize = self.config.n_fft;
        const pre = self.config.preemphasis;
        const center = index * self.config.hop_length;
        for (segment, 0..) |*value, k| {
            const position = @as(i128, center) + @as(i128, k) - @as(i128, n_fft / 2);
            if (position < 0 or position >= total) {
                value.* = 0;
                continue;
            }
            const at: u64 = @intCast(position);
            const at_index: usize = @intCast(at - pcm_start);
            const x = pcm[at_index];
            value.* = if (at == 0) x else x - pre * pcm[at_index - 1];
        }
    }

    /// One worker's share of a range: rows `[lo, hi)` of `out` with its own
    /// scratch. Frames are independent, so the rows equal a serial pass.
    const Share = struct {
        plan: *const LogMelPlan,
        fft: generic.FftPlan,
        power: []f32,
        segment: []f32,
        pcm: []const f32,
        pcm_start: u64,
        total: u64,
        first: u64,
        out: []f32,
        lo: usize,
        hi: usize,
        failed: bool = false,

        fn run(share: *Share) void {
            const n_mels: usize = share.plan.config.num_mel_bins;
            for (share.lo..share.hi) |i| {
                share.plan.fillSegment(share.segment, share.pcm, share.pcm_start, share.total, share.first + i);
                share.plan.frameWith(&share.fft, share.power, share.segment, share.out[i * n_mels ..][0..n_mels]) catch {
                    share.failed = true;
                    return;
                };
            }
        }
    };

    /// Frames a worker must have before a range is split.
    const frames_per_worker = 128;

    /// Workers for a range of `count` frames: up to
    /// `ANTFLY_LOG_MEL_THREADS` (default 8; 1 computes every range serially).
    /// A 1024-frame analysis step is a millisecond or two of transforms on
    /// one core, during which the device waits for its input.
    fn workers(count: usize) usize {
        const limit = if (platform.env.getenv("ANTFLY_LOG_MEL_THREADS")) |value| std.fmt.parseInt(usize, value, 10) catch 8 else 8;
        return @max(1, @min(@min(limit, 16), count / frames_per_worker));
    }

    /// The frames of a range in `n` shares, one per thread. A share whose
    /// thread does not start runs on the calling thread.
    fn rangeParallel(self: *LogMelPlan, allocator: std.mem.Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize, out: []f32, n: usize) !void {
        const n_fft: usize = self.config.n_fft;
        var shares: [16]Share = undefined;
        var threads: [16]std.Thread = undefined;
        var ready: usize = 0;
        defer for (shares[1..@max(ready, 1)]) |*share| {
            share.fft.deinit(allocator);
            allocator.free(share.power);
            allocator.free(share.segment);
        };
        shares[0] = .{ .plan = self, .fft = self.fft, .power = self.power, .segment = self.segment, .pcm = pcm, .pcm_start = pcm_start, .total = total, .first = first, .out = out, .lo = 0, .hi = count / n };
        ready = 1;
        for (1..n) |t| {
            var fft = try generic.FftPlan.init(allocator, n_fft);
            errdefer fft.deinit(allocator);
            const power = try allocator.alloc(f32, n_fft / 2 + 1);
            errdefer allocator.free(power);
            const segment = try allocator.alloc(f32, n_fft);
            shares[t] = shares[0];
            shares[t].fft = fft;
            shares[t].power = power;
            shares[t].segment = segment;
            shares[t].lo = count * t / n;
            shares[t].hi = count * (t + 1) / n;
            ready += 1;
        }
        var started: usize = 1;
        while (started < n) : (started += 1) {
            threads[started] = std.Thread.spawn(.{}, Share.run, .{&shares[started]}) catch break;
        }
        // What did not start runs here, after this thread's own share.
        Share.run(&shares[0]);
        for (started..n) |t| Share.run(&shares[t]);
        for (threads[1..started]) |thread| thread.join();
        for (shares[0..n]) |share| if (share.failed) return error.InvalidDimensions;
    }

    /// First sample a frame reads, including the pre-emphasis predecessor.
    pub fn firstSample(self: *const LogMelPlan, first_frame: u64) u64 {
        return (first_frame * self.config.hop_length) -| (self.config.n_fft / 2 + 1);
    }

    /// End (exclusive) of the samples a frame reads.
    pub fn endSample(self: *const LogMelPlan, last_frame: u64) u64 {
        return last_frame * self.config.hop_length + self.config.n_fft / 2;
    }

    /// Rows `[first, first + count)` of the features one full pass over a
    /// recording of `total` samples would produce. `pcm` holds the samples
    /// from `pcm_start` on and must cover `firstSample(first)` through
    /// `endSample(first + count - 1)` (clipped to the recording). Caller frees.
    pub fn rangeAlloc(self: *LogMelPlan, allocator: std.mem.Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize) ![]f32 {
        return self.rangeAllocWithControl(allocator, pcm, pcm_start, total, first, count, null);
    }

    /// `rangeAlloc` that checks `control` every 32 frames, or around a
    /// range long enough to split across threads.
    pub fn rangeAllocWithControl(self: *LogMelPlan, allocator: std.mem.Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize, control: ?Control) ![]f32 {
        const n_mels: usize = self.config.num_mel_bins;
        if (count == 0) return allocator.alloc(f32, 0);
        const need_lo = self.firstSample(first);
        const need_hi = @min(total, self.endSample(first + count - 1));
        if (pcm_start > need_lo or pcm_start + pcm.len < need_hi) return error.InvalidInputShape;
        for (pcm) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;
        const out = try allocator.alloc(f32, count * n_mels);
        errdefer allocator.free(out);
        const n = workers(count);
        if (platform.sync.can_spawn_threads and n > 1) {
            if (control) |active| try active.check();
            try self.rangeParallel(allocator, pcm, pcm_start, total, first, count, out, n);
            if (control) |active| try active.check();
            return out;
        }
        for (0..count) |i| {
            if (i % 32 == 0) if (control) |active| try active.check();
            self.fillSegment(self.segment, pcm, pcm_start, total, first + i);
            try self.frame(self.segment, out[i * n_mels ..][0..n_mels]);
        }
        return out;
    }
};

pub fn computeLogMel(allocator: std.mem.Allocator, config: LogMelConfig, samples: []const f32) !Features {
    return computeLogMelWithControl(allocator, config, samples, null);
}

pub fn computeLogMelWithControl(allocator: std.mem.Allocator, config: LogMelConfig, samples: []const f32, control: ?Control) !Features {
    if (control) |active| try active.check();
    const hop: usize = config.hop_length;
    const n_mels: usize = config.num_mel_bins;
    const frames = samples.len / hop;
    if (frames < 2) return error.AudioTooShort;
    var plan = try LogMelPlan.init(allocator, config);
    defer plan.deinit();
    const out = try plan.rangeAllocWithControl(allocator, samples, 0, samples.len, 0, frames, control);
    errdefer allocator.free(out);

    if (!config.normalize) return .{ .data = out, .frames = frames, .n_mels = n_mels };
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
    try built_architectures.skipUnless(.parakeet);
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

test "ranged log-mel rows match one full pass" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const config = LogMelConfig{ .num_mel_bins = 32, .normalize = false };
    const samples = try a.alloc(f32, 8000);
    defer a.free(samples);
    for (samples, 0..) |*s, i| s.* = 0.4 * @sin(@as(f32, @floatFromInt(i)) * 0.013) + 0.1 * @sin(@as(f32, @floatFromInt(i * i % 977)));
    var whole = try computeLogMel(a, config, samples);
    defer whole.deinit(a);
    var plan = try LogMelPlan.init(a, config);
    defer plan.deinit();
    // Frames 20..30 from just the samples they read.
    const lo = plan.firstSample(20);
    const hi = plan.endSample(29);
    const rows = try plan.rangeAlloc(a, samples[lo..hi], lo, samples.len, 20, 10);
    defer a.free(rows);
    try std.testing.expectEqualSlices(f32, whole.data[20 * 32 .. 30 * 32], rows);
    // The last frames read past the end of the recording as zeros.
    const tail = try plan.rangeAlloc(a, samples[plan.firstSample(48)..], plan.firstSample(48), samples.len, 48, 2);
    defer a.free(tail);
    try std.testing.expectEqualSlices(f32, whole.data[48 * 32 .. 50 * 32], tail);
}

test "log-mel rows split across threads equal the serial rows" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const config = LogMelConfig{ .num_mel_bins = 32, .normalize = false };
    const samples = try a.alloc(f32, 160 * 701);
    defer a.free(samples);
    for (samples, 0..) |*s, i| s.* = 0.4 * @sin(@as(f32, @floatFromInt(i)) * 0.013) + 0.1 * @sin(@as(f32, @floatFromInt(i * i % 977)));
    var plan = try LogMelPlan.init(a, config);
    defer plan.deinit();
    const count = 700;
    const serial = try a.alloc(f32, count * 32);
    defer a.free(serial);
    for (0..count) |i| {
        plan.fillSegment(plan.segment, samples, 0, samples.len, i);
        try plan.frame(plan.segment, serial[i * 32 ..][0..32]);
    }
    for ([_]usize{ 2, 3, 7 }) |n| {
        const split = try a.alloc(f32, count * 32);
        defer a.free(split);
        try plan.rangeParallel(a, samples, 0, samples.len, 0, count, split, n);
        try std.testing.expectEqualSlices(f32, serial, split);
    }
    // The default path splits a range this long.
    try std.testing.expect(LogMelPlan.workers(count) >= 1 and LogMelPlan.workers(100) == 1);
    const rows = try plan.rangeAlloc(a, samples, 0, samples.len, 0, count);
    defer a.free(rows);
    try std.testing.expectEqualSlices(f32, serial, rows);
}

test "chunks split long audio into equal pieces" {
    try built_architectures.skipUnless(.parakeet);
    const config = parakeet.Config{ .sampling_rate = 16000, .hop_length = 160 };
    try std.testing.expectEqual(@as(usize, 16000 * 20), chunkLength(config, 16000 * 20, 30));
    // 70 s with a 30 s limit is three 23.3 s chunks.
    try std.testing.expectEqual(@as(usize, (16000 * 70 + 2) / 3), chunkLength(config, 16000 * 70, 30));
    try std.testing.expectEqual(@as(usize, 16000), chunkLength(config, 16000 * 3, 0));
}

test "Parakeet feature extraction checks cancellation during frame processing" {
    try built_architectures.skipUnless(.parakeet);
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

const built_architectures = @import("../architectures/built.zig");
