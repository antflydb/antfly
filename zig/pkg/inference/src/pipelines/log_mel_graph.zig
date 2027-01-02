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
//!
//! On a backend with matrix products the strided convolution is not used:
//! the padded recording is cut into rows of one hop, frame `t` is rows `t`
//! to `t + blocks - 1`, so the spectrum is the sum of `blocks` products of
//! row slices with the matching hop-wide columns of the kernels, and the
//! filterbank is one more product. A direct strided convolution of 513
//! taps over a 30 s window took 4.7 ms of a 72 ms Parakeet forward on the
//! M4 Max; the products take a fraction of it and produce time-major rows,
//! so the transpose goes too.
//!
//! The block form's products are full F32 (`linearStrictF32`) on every
//! backend, whatever precision the model's own projections take: the
//! diarizer's CUDA backend runs its projections on TF32 tensor cores, and a
//! TF32 DFT turned quiet stretches of a recording into speech there.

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
    /// `[2 * bins, hop]` per hop of taps (zero past the last tap), for the
    /// block form; null when the taps span more than `max_blocks` hops.
    dft_blocks: [max_blocks]?CT = @splat(null),
    /// `[n_mels, 2 * bins]`: `mel` as a product's weights.
    mel_rows: ?CT = null,

    pub const max_blocks = 8;

    /// Hop-wide column blocks of the DFT kernels.
    fn blockCount(config: host.LogMelConfig) usize {
        const taps: usize = @as(usize, config.n_fft) + 1;
        return std.math.divCeil(usize, taps, config.hop_length) catch unreachable;
    }

    /// `ANTFLY_LOG_MEL_BLOCK_DFT=0` keeps the strided convolution.
    fn blockForm(cb: *const ComputeBackend, config: host.LogMelConfig) bool {
        if (@import("antfly_platform").env.getenv("ANTFLY_LOG_MEL_BLOCK_DFT")) |value| if (std.mem.eql(u8, value, "0")) return false;
        return config.hop_length > 0 and blockCount(config) <= max_blocks and switch (cb.kind()) {
            .metal, .cuda => true,
            else => false,
        };
    }

    /// This front end with every constant passed through `view` (a plan
    /// session's adoption of tensors made outside it).
    pub fn viewed(self: Frontend, context: anytype, comptime view: fn (@TypeOf(context), CT) anyerror!CT) !Frontend {
        var out = self;
        out.dft = try view(context, self.dft);
        out.dft_bias = try view(context, self.dft_bias);
        out.mel = try view(context, self.mel);
        out.guard = try view(context, self.guard);
        for (&out.dft_blocks, self.dft_blocks) |*slot, block| if (block) |tensor| {
            slot.* = try view(context, tensor);
        };
        if (self.mel_rows) |rows| out.mel_rows = try view(context, rows);
        return out;
    }

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: host.LogMelConfig) !Frontend {
        return initForm(cb, allocator, config, blockForm(cb, config));
    }

    /// `block`: build the block form (`blockFeatures`); else the strided
    /// convolution.
    pub fn initForm(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: host.LogMelConfig, block: bool) !Frontend {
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
        errdefer cb.free(guard);
        var out: Frontend = .{ .config = config, .dft = dft, .dft_bias = dft_bias, .mel = mel, .guard = guard };
        errdefer out.freeBlocks(cb);
        if (block and config.hop_length > 0 and blockCount(config) <= max_blocks) {
            const hop: usize = config.hop_length;
            const columns = try allocator.alloc(f32, 2 * bins * hop);
            defer allocator.free(columns);
            for (0..blockCount(config)) |index| {
                for (0..2 * bins) |row| for (0..hop) |column| {
                    const tap = index * hop + column;
                    columns[row * hop + column] = if (tap < taps) kernel[row * taps + tap] else 0;
                };
                out.dft_blocks[index] = try cb.fromFloat32Shape(columns, &.{ @intCast(2 * bins), @intCast(hop) });
            }
            out.mel_rows = try cb.fromFloat32Shape(filters, &.{ @intCast(mels), @intCast(2 * bins) });
        }
        return out;
    }

    fn freeBlocks(self: *Frontend, cb: *const ComputeBackend) void {
        for (&self.dft_blocks) |*slot| if (slot.*) |tensor| {
            cb.free(tensor);
            slot.* = null;
        };
        if (self.mel_rows) |rows| cb.free(rows);
        self.mel_rows = null;
    }

    pub fn deinit(self: *Frontend, cb: *const ComputeBackend) void {
        self.freeBlocks(cb);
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
        const count = self.frames(samples.len);
        if (count < 2) return error.AudioTooShort;
        for (samples) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;

        const length = (count - 1) * hop + n_fft + 1;
        const padded = try allocator.alloc(f32, length);
        defer allocator.free(padded);
        self.padRange(padded, samples, 0, samples.len, 0);
        return self.fromPadded(cb, allocator, padded, count);
    }

    /// Rows `[first, first + count)` of `features` over a whole recording of
    /// `total` samples, from `pcm`, the samples from `pcm_start` on (covering
    /// what those frames read, as `LogMelPlan.rangeAlloc` needs), without the
    /// per-feature normalization. The host's streaming front end
    /// (`LogMelPlan.rangeAlloc`) on the backend. Caller frees.
    pub fn featuresRange(self: *const Frontend, cb: *const ComputeBackend, allocator: std.mem.Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize) !CT {
        if (count == 0 or self.config.normalize) return error.InvalidInputShape;
        const n_fft: usize = self.config.n_fft;
        const hop: usize = self.config.hop_length;
        const lead: u64 = n_fft / 2 + 1;
        const lo = (first * hop) -| lead;
        const hi = @min(total, (first + count - 1) * hop + n_fft / 2);
        if (pcm_start > lo or pcm_start + pcm.len < hi) return error.InvalidInputShape;
        for (pcm) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;
        const length = (count - 1) * hop + n_fft + 1;
        const padded = try allocator.alloc(f32, length);
        defer allocator.free(padded);
        self.padRange(padded, pcm, pcm_start, total, first);
        return self.fromPadded(cb, allocator, padded, count);
    }

    /// The samples frames `first` on read, one before each frame's first
    /// pre-emphasized sample: zeros before the recording, and past its end
    /// x[last] * pre^m, which is zero after pre-emphasis as a centered frame
    /// reads it. `pcm` holds the samples from `pcm_start` on.
    fn padRange(self: *const Frontend, padded: []f32, pcm: []const f32, pcm_start: u64, total: u64, first: u64) void {
        const lead: i128 = @as(i128, self.config.n_fft / 2) + 1;
        const origin: i128 = @as(i128, first) * self.config.hop_length - lead;
        var carry: f32 = 0;
        for (padded, 0..) |*value, index| {
            const position = origin + @as(i128, @intCast(index));
            if (position < 0) {
                value.* = 0;
            } else if (position < total) {
                const at: usize = @intCast(@as(u64, @intCast(position)) - pcm_start);
                value.* = if (at < pcm.len) pcm[at] else 0;
                carry = value.*;
            } else {
                if (position == total and total > 0) {
                    const last = total - 1;
                    carry = if (last >= pcm_start and last - pcm_start < pcm.len) pcm[@intCast(last - pcm_start)] else carry;
                }
                carry *= self.config.preemphasis;
                value.* = carry;
            }
        }
    }

    /// Log-mel rows `[count, n_mels]` of `padded` (`padRange`), normalized
    /// when the configuration says so.
    fn fromPadded(self: *const Frontend, cb: *const ComputeBackend, allocator: std.mem.Allocator, padded: []const f32, count: usize) !CT {
        const n_fft: usize = self.config.n_fft;
        const hop: usize = self.config.hop_length;
        const bins = n_fft / 2 + 1;
        const mels: usize = self.config.num_mel_bins;
        const length = padded.len;
        if (self.mel_rows != null) {
            const rows = try self.blockFeatures(cb, allocator, padded, count);
            if (!self.config.normalize) return rows;
            defer cb.free(rows);
            return self.normalized(cb, allocator, rows, count);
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

    /// Log-mel rows `[count, n_mels]` of the padded recording (the frames'
    /// samples, `(count - 1) * hop + n_fft + 1` of them) in block form.
    fn blockFeatures(self: *const Frontend, cb: *const ComputeBackend, allocator: std.mem.Allocator, padded: []const f32, count: usize) !CT {
        const hop: usize = self.config.hop_length;
        const bins = @as(usize, self.config.n_fft) / 2 + 1;
        const mels: usize = self.config.num_mel_bins;
        const blocks = blockCount(self.config);
        // Whole hop rows: the zeros past the last sample meet zero taps.
        const rows_total = count + blocks - 1;
        const tiled = try allocator.alloc(f32, rows_total * hop);
        defer allocator.free(tiled);
        const used = @min(padded.len, tiled.len);
        @memcpy(tiled[0..used], padded[0..used]);
        @memset(tiled[used..], 0);
        const rows = try cb.fromFloat32Shape(tiled, &.{ @intCast(rows_total), @intCast(hop) });
        defer cb.free(rows);
        var spectrum: ?CT = null;
        errdefer if (spectrum) |value| cb.free(value);
        for (0..blocks) |index| {
            const slice = try cb.sliceRows2D(allocator, rows, index, count, hop);
            defer cb.free(slice);
            const part = try cb.linearStrictF32(slice, self.dft_blocks[index].?, null, count, hop, 2 * bins);
            if (spectrum) |sum| {
                defer cb.free(part);
                const next = try cb.add(sum, part);
                cb.free(sum);
                spectrum = next;
            } else spectrum = part;
        }
        const squared = try cb.multiply(spectrum.?, spectrum.?);
        defer cb.free(squared);
        cb.free(spectrum.?);
        spectrum = null;
        const energy = try cb.linearStrictF32(squared, self.mel_rows.?, self.guard, count, 2 * bins, mels);
        defer cb.free(energy);
        return cb.primLog(energy);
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

test "log-mel graph ranges match the host streaming front end" {
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    var native = try plan_mod.TestBackend.init(a);
    defer native.deinit(a);
    const samples = try testSignal(a, 16050);
    defer a.free(samples);
    const config = host.LogMelConfig{ .num_mel_bins = 80, .normalize = false };
    var plan = try host.LogMelPlan.init(a, config);
    defer plan.deinit();
    inline for (.{ false, true }) |block| {
        var frontend = try Frontend.initForm(&native.cb, a, config, block);
        defer frontend.deinit(&native.cb);
        // The recording's start, its middle, and frames past its end, each
        // from only the samples `rangeAlloc` needs; then an open-ended
        // stream (total unknown) in the middle.
        const total_frames = samples.len / config.hop_length;
        for ([_][3]u64{ .{ 0, 16, samples.len }, .{ 20, 33, samples.len }, .{ total_frames - 9, 9, samples.len }, .{ 40, 24, std.math.maxInt(u64) } }) |case| {
            const first = case[0];
            const count: usize = @intCast(case[1]);
            const total = case[2];
            const lo = plan.firstSample(first);
            const hi = @min(@min(total, samples.len), plan.endSample(first + count - 1));
            const pcm = samples[@intCast(lo)..@intCast(hi)];
            const expected = try plan.rangeAlloc(a, pcm, lo, total, first, count);
            defer a.free(expected);
            const tensor = try frontend.featuresRange(&native.cb, a, pcm, lo, total, first, count);
            defer native.cb.free(tensor);
            const actual = try native.cb.toFloat32(tensor, a);
            defer a.free(actual);
            try std.testing.expectEqual(expected.len, actual.len);
            var worst: f32 = 0;
            for (expected, actual) |e, v| worst = @max(worst, @abs(e - v));
            try std.testing.expect(worst < 2e-3);
        }
    }
}

test "log-mel graph matches the host front end" {
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    var native = try plan_mod.TestBackend.init(a);
    defer native.deinit(a);
    // 16,050 samples: the last frames read past the end of the recording.
    const samples = try testSignal(a, 16050);
    defer a.free(samples);
    inline for (.{ .{ false, false }, .{ true, false }, .{ false, true }, .{ true, true } }) |case| {
        const normalize = case[0];
        const config = host.LogMelConfig{ .num_mel_bins = 80, .normalize = normalize };
        var expected = try host.computeLogMel(a, config, samples);
        defer expected.deinit(a);
        var frontend = try Frontend.initForm(&native.cb, a, config, case[1]);
        try std.testing.expectEqual(case[1], frontend.mel_rows != null);
        defer frontend.deinit(&native.cb);
        const tensor = try frontend.features(&native.cb, a, samples);
        defer native.cb.free(tensor);
        const actual = try native.cb.toFloat32(tensor, a);
        defer a.free(actual);
        try std.testing.expectEqual(expected.data.len, actual.len);
        var worst: f32 = 0;
        for (expected.data, actual) |e, v| worst = @max(worst, @abs(e - v));
        std.debug.print("log-mel graph normalize={} block={} max |diff| {d}\n", .{ normalize, case[1], worst });
        try std.testing.expect(worst < 2e-3);
    }
    try std.testing.expectError(error.AudioTooShort, blk: {
        var frontend = try Frontend.init(&native.cb, a, .{});
        defer frontend.deinit(&native.cb);
        break :blk frontend.features(&native.cb, a, samples[0..200]);
    });
}
