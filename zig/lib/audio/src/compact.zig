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

//! One compact mono copy of a recording at a target rate.
//!
//! `decodeBounded` holds the decoder's interleaved buffer at the source
//! rate and the mono copy at once. A long recording decoded here is held
//! once, mono and already at the rate its consumer reads: the codec's
//! blocks are downmixed and resampled as they arrive and written into a
//! buffer sized from the container before decoding starts.
const std = @import("std");
const audio = @import("mod.zig");
const streaming = @import("streaming.zig");
const work_control = @import("work_control.zig");
const chain_sink = @import("chain_sink.zig");

/// Bound on what a codec allocates through the supplied allocator while it
/// decodes block by block (demuxed packet tables, frame plans, one block).
pub const codec_working_bytes: usize = 32 * 1024 * 1024;

pub const Plan = struct {
    /// Mono frames and rate of the source.
    source: streaming.Info,
    target_rate: u32,
    /// Mono frames the decode writes at `target_rate`.
    frames: usize,
    /// What the decode holds besides the returned samples.
    working_bytes: usize,

    pub fn pcmBytes(self: Plan) !usize {
        return std.math.mul(usize, self.frames, @sizeOf(f32)) catch error.AudioTooLarge;
    }
};

/// Size the decode from the container: its header where that states the
/// length, a counting pass that retains no samples where it does not.
pub fn plan(allocator: std.mem.Allocator, bytes: []const u8, control: work_control.Control, target_rate: u32) !Plan {
    if (target_rate == 0) return error.UnsupportedAudioFormat;
    const format = audio.detectFormat(bytes) orelse return error.UnsupportedAudioFormat;
    var limiter = Limiter{ .backing = allocator, .limit = codec_working_bytes };
    const source = if (format == .wav) try streaming.inspectWav(bytes) else streaming.inspect(limiter.allocator(), bytes, control) catch |err|
        return if (limiter.denied) error.AudioTooLarge else err;
    if (source.samples == 0 or source.sample_rate == 0) return error.UnsupportedAudioFormat;
    return .{
        .source = source,
        .target_rate = target_rate,
        .frames = if (source.sample_rate == target_rate) source.samples else chain_sink.resampledFrameCount(source.samples, source.sample_rate, target_rate),
        .working_bytes = if (format == .wav) 0 else codec_working_bytes,
    };
}

/// Decode `bytes` to parent-owned mono samples at `planned.target_rate`.
/// The samples are the only allocation that scales with the recording.
pub fn decode(allocator: std.mem.Allocator, bytes: []const u8, control: work_control.Control, planned: Plan) !audio.Audio {
    const format = audio.detectFormat(bytes) orelse return error.UnsupportedAudioFormat;
    var samples = try allocator.alloc(f32, planned.frames);
    errdefer allocator.free(samples);
    var collect = Collect{ .out = samples };
    var limiter = Limiter{ .backing = allocator, .limit = codec_working_bytes };
    const scratch = limiter.allocator();
    var previous: [1]f32 = undefined;
    var block: [4096]f32 = undefined;
    var resampler = chain_sink.ChainSink{
        .sink = collect.sink(),
        .source_rate = planned.source.sample_rate,
        .source_channels = 1,
        .target_rate = planned.target_rate,
        .target_channels = 1,
        .source_frames = 0,
        .unknown_length = true,
        .target_frames = 0,
        .previous = &previous,
        .output = &block,
    };
    const resample = planned.source.sample_rate != planned.target_rate;
    const sink: streaming.Sink = if (resample) .{ .context = &resampler, .write = chain_sink.ChainSink.write } else collect.sink();
    (if (format == .wav) streaming.visitWav(scratch, bytes, control, sink) else streaming.visit(scratch, bytes, control, sink)) catch |err|
        return if (limiter.denied) error.AudioTooLarge else err;
    if (resample) {
        const scope = work_control.Scope.enter(control);
        defer scope.deinit();
        try resampler.finish();
    }
    if (collect.overflow or collect.filled == 0) return error.InvalidAudioInput;
    // A container that declares its length must decode to it.
    if (collect.filled != samples.len) {
        if (format == .flac or format == .wav) return error.InvalidAudioInput;
        samples = try allocator.realloc(samples, collect.filled);
    }
    return .{ .samples = samples, .sample_rate = planned.target_rate, .allocator = allocator };
}

const Collect = struct {
    out: []f32,
    filled: usize = 0,
    overflow: bool = false,

    fn write(raw: *anyopaque, pcm: []const f32, _: u32, channels: u8) !void {
        const self: *Collect = @ptrCast(@alignCast(raw));
        if (channels != 1) return error.UnsupportedAudioFormat;
        if (pcm.len > self.out.len - self.filled) {
            self.overflow = true;
            return error.InvalidAudioInput;
        }
        @memcpy(self.out[self.filled..][0..pcm.len], pcm);
        self.filled += pcm.len;
    }

    fn sink(self: *Collect) streaming.Sink {
        return .{ .context = self, .write = write };
    }
};

/// Live-byte bound on a codec's own allocations.
const Limiter = struct {
    backing: std.mem.Allocator,
    limit: usize,
    live: usize = 0,
    denied: bool = false,

    fn allocator(self: *Limiter) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn grow(self: *Limiter, bytes: usize) bool {
        if (bytes > self.limit - self.live) {
            self.denied = true;
            return false;
        }
        return true;
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Limiter = @ptrCast(@alignCast(ctx));
        if (!self.grow(len)) return null;
        const ptr = self.backing.rawAlloc(len, alignment, ret_addr) orelse return null;
        self.live += len;
        return ptr;
    }
    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *Limiter = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and !self.grow(new_len - memory.len)) return false;
        if (!self.backing.rawResize(memory, alignment, new_len, ret_addr)) return false;
        self.live = self.live - memory.len + new_len;
        return true;
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *Limiter = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and !self.grow(new_len - memory.len)) return null;
        const ptr = self.backing.rawRemap(memory, alignment, new_len, ret_addr) orelse return null;
        self.live = self.live - memory.len + new_len;
        return ptr;
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *Limiter = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(memory, alignment, ret_addr);
        self.live -= memory.len;
    }
};

fn testWav(allocator: std.mem.Allocator, rate: u32, channels: u16, frames: usize) ![]u8 {
    const data_len = frames * channels * 2;
    const bytes = try allocator.alloc(u8, 44 + data_len);
    @memcpy(bytes[0..4], "RIFF");
    std.mem.writeInt(u32, bytes[4..8], @intCast(36 + data_len), .little);
    @memcpy(bytes[8..16], "WAVEfmt ");
    std.mem.writeInt(u32, bytes[16..20], 16, .little);
    std.mem.writeInt(u16, bytes[20..22], 1, .little);
    std.mem.writeInt(u16, bytes[22..24], channels, .little);
    std.mem.writeInt(u32, bytes[24..28], rate, .little);
    std.mem.writeInt(u32, bytes[28..32], rate * channels * 2, .little);
    std.mem.writeInt(u16, bytes[32..34], channels * 2, .little);
    std.mem.writeInt(u16, bytes[34..36], 16, .little);
    @memcpy(bytes[36..40], "data");
    std.mem.writeInt(u32, bytes[40..44], @intCast(data_len), .little);
    for (0..frames * channels) |i| {
        const value: i16 = @intCast(@as(i64, @intCast((i * 7919) % 60000)) - 30000);
        std.mem.writeInt(i16, bytes[44 + i * 2 ..][0..2], value, .little);
    }
    return bytes;
}

test "compact decode holds one mono copy where the bounded decode holds two" {
    const a = std.testing.allocator;
    // 40,000 frames span three conversion blocks.
    inline for (.{ 1, 2 }) |channels| {
        const wav = try testWav(a, 16000, channels, 40000);
        defer a.free(wav);
        var reference = try audio.decodeBounded(a, wav, .{}, audio.default_decode_working_bytes);
        defer reference.deinit();
        const planned = try plan(a, wav, .{}, 16000);
        try std.testing.expectEqual(@as(usize, 40000), planned.frames);
        try std.testing.expectEqual(@as(usize, 0), planned.working_bytes);

        // The samples are the same bits as the bounded decode's.
        var counting = std.testing.FailingAllocator.init(a, .{});
        var decoded = try decode(counting.allocator(), wav, .{}, planned);
        defer decoded.deinit();
        try std.testing.expectEqualSlices(f32, reference.samples, decoded.samples);

        // The bounded decode needs the interleaved buffer and the mono
        // copy together; the compact decode fits one mono copy and a block.
        const mono_bytes = 40000 * @sizeOf(f32);
        try std.testing.expectError(error.AudioTooLarge, audio.decodeBounded(a, wav, .{}, 2 * mono_bytes - 1));
        var tight = Limiter{ .backing = a, .limit = mono_bytes + 16384 * channels * @sizeOf(f32) };
        var bounded = try decode(tight.allocator(), wav, .{}, planned);
        bounded.deinit();
        try std.testing.expect(!tight.denied);
    }
}

test "compact decode resamples to the target rate while decoding" {
    const a = std.testing.allocator;
    const wav = try testWav(a, 48000, 2, 48000);
    defer a.free(wav);
    const planned = try plan(a, wav, .{}, 16000);
    try std.testing.expectEqual(@as(usize, 16000), planned.frames);
    try std.testing.expectEqual(@as(usize, 64000), try planned.pcmBytes());
    var decoded = try decode(a, wav, .{}, planned);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(usize, 16000), decoded.samples.len);
    // Every third source frame lands on an output frame exactly.
    var reference = try audio.decodeBounded(a, wav, .{}, audio.default_decode_working_bytes);
    defer reference.deinit();
    for (decoded.samples, 0..) |sample, i| try std.testing.expectApproxEqAbs(reference.samples[i * 3], sample, 1e-6);
}

test "compact decode sizes an MP4 track from its stated length without decoding it twice" {
    const a = std.testing.allocator;
    const m4a = @embedFile("../testdata/codec-corpus/tone-mono-44k.m4a");
    var demuxed = try audio.mp4.demux(a, m4a);
    const units = demuxed.access_units.len;
    const stated = demuxed.playable_frames.?;
    demuxed.deinit();
    try std.testing.expect(units > 16);

    // A whole decode touches every access unit.
    const Count = struct {
        frames: usize = 0,
        fn write(raw: *anyopaque, pcm: []const f32, _: u32, _: u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.frames += pcm.len;
        }
    };
    var counted = Count{};
    audio.aac.resetPerfCounters();
    defer audio.aac.disablePerfCounters();
    try streaming.visit(a, m4a, .{}, .{ .context = &counted, .write = Count.write });
    try std.testing.expect(audio.aac.snapshotPerfCounters().access_unit_count >= units);
    try std.testing.expectEqual(@as(usize, @intCast(stated)), counted.frames);

    // Sizing it decodes only the units that establish the output clock.
    audio.aac.resetPerfCounters();
    const planned = try plan(a, m4a, .{}, 16000);
    try std.testing.expect(audio.aac.snapshotPerfCounters().access_unit_count < units);
    try std.testing.expectEqual(counted.frames, planned.source.samples);
    try std.testing.expectEqual(@as(u32, 44100), planned.source.sample_rate);

    // The decode fills exactly what was planned.
    var decoded = try decode(a, m4a, .{}, planned);
    defer decoded.deinit();
    try std.testing.expectEqual(planned.frames, decoded.samples.len);

    // A track whose decoder doubles the declared clock is still counted.
    const sbr = @embedFile("../testdata/codec-corpus/owned-he-aac-48000-mono.m4a");
    var sbr_counted = Count{};
    try streaming.visit(a, sbr, .{}, .{ .context = &sbr_counted, .write = Count.write });
    const sbr_planned = try plan(a, sbr, .{}, 16000);
    try std.testing.expectEqual(sbr_counted.frames, sbr_planned.source.samples);
}
