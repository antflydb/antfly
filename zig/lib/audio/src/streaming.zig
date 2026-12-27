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

//! Bounded PCM visitors for compressed audio. Packet/configuration metadata is
//! retained; decoded PCM is delivered in codec blocks, including trim/gain.
const std = @import("std");
const audio = @import("mod.zig");
pub const Sink = @import("pcm_sink.zig").Sink;
pub const Info = struct { samples: usize, sample_rate: u32 };
const Mono = struct {
    a: std.mem.Allocator,
    sink: Sink,
    scale: f32 = 1,
    skip: u64 = 0,
    remaining: ?u64 = null,
    fn write(raw: *anyopaque, interleaved: []const f32, rate: u32, channels: u8) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const frames = interleaved.len / channels;
        const dropped: usize = @intCast(@min(frames, self.skip));
        self.skip -= dropped;
        const count: usize = @intCast(@min(frames - dropped, self.remaining orelse std.math.maxInt(u64)));
        var scratch: [2048]f32 = undefined;
        var base: usize = 0;
        while (base < count) {
            const mono = scratch[0..@min(scratch.len, count - base)];
            for (mono, 0..) |*out, i| {
                const frame = base + i;
                var sum: f32 = 0;
                for (interleaved[(dropped + frame) * channels ..][0..channels]) |sample| {
                    const scaled = sample * self.scale;
                    sum += if (std.math.isFinite(scaled)) std.math.clamp(scaled, -1.0, 1.0) else 0;
                }
                out.* = sum / @as(f32, @floatFromInt(channels));
            }
            try self.sink.push(mono, rate, 1);
            base += mono.len;
        }
        if (self.remaining) |remaining| self.remaining = remaining - count;
    }
    fn consumer(self: *@This()) Sink {
        return .{ .context = self, .write = write };
    }
};
pub fn supported(_: std.mem.Allocator, bytes: []const u8) !bool {
    const format = audio.detectFormat(bytes) orelse return false;
    return switch (format) {
        .mp3, .flac, .aac, .webm, .aiff, .au, .caf => true,
        .ogg, .opus => true,
        .mp4 => true,
        else => false,
    };
}
pub fn visit(a: std.mem.Allocator, bytes: []const u8, control: @import("work_control.zig").Control, sink: Sink) !void {
    const scope = @import("work_control.zig").Scope.enter(control);
    defer scope.deinit();
    var mono = Mono{ .a = a, .sink = sink };
    const format = audio.detectFormat(bytes) orelse return error.UnsupportedAudioFormat;
    switch (format) {
        .webm => try audio.webm.visitInterleaved(a, bytes, mono.consumer()),
        .aiff => try audio.aiff.visitInterleaved(a, bytes, mono.consumer()),
        .au => try audio.au.visitInterleaved(a, bytes, mono.consumer()),
        .caf => {
            if (audio.caf.isPcm(bytes)) {
                try audio.caf.visitInterleaved(a, bytes, mono.consumer());
                return;
            }
            var demuxed = try audio.caf.demux(a, bytes);
            defer demuxed.deinit();
            mono.skip = demuxed.priming_frames;
            if (demuxed.valid_frames < @as(u64, demuxed.priming_frames) + demuxed.remainder_frames) return error.UnsupportedAudioFormat;
            mono.remaining = demuxed.valid_frames - demuxed.priming_frames - demuxed.remainder_frames;
            try audio.alac.visitPacketized(a, demuxed.decoder_config, demuxed.access_units, mono.consumer());
            if (mono.skip != 0 or mono.remaining.? != 0) return error.UnsupportedAudioFormat;
        },
        .mp3 => try audio.mp3.pure_zig.visitInterleaved(a, bytes, mono.consumer()),
        .flac => try audio.flac.visitInterleaved(a, bytes, mono.consumer()),
        .aac => {
            mono.scale = 1.0 / 32768.0;
            try audio.aac.visitAdts(a, bytes, mono.consumer());
        },
        .mp4 => {
            var demuxed = try audio.mp4.demux(a, bytes);
            defer demuxed.deinit();
            mono.skip = demuxed.trim_start_frames;
            mono.remaining = demuxed.playable_frames;
            if (demuxed.codec == .alac) try audio.alac.visitPacketized(a, demuxed.decoder_config, demuxed.access_units, mono.consumer()) else {
                mono.scale = 1.0 / 32768.0;
                try audio.aac.visitAccessUnits(a, demuxed.decoder_config, demuxed.access_units, mono.consumer());
            }
            if (mono.skip != 0 or (mono.remaining != null and mono.remaining.? != 0)) return error.UnsupportedAudioFormat;
        },
        .ogg, .opus => try @import("ogg_chains.zig").visit(a, bytes, mono.consumer()),
        else => return error.UnsupportedStreamingAudioProfile,
    }
}
/// `visit` for a RIFF/WAVE body: the data chunk is converted a block of
/// frames at a time, so no full-length interleaved copy exists.
pub fn visitWav(a: std.mem.Allocator, bytes: []const u8, control: @import("work_control.zig").Control, sink: Sink) !void {
    const scope = @import("work_control.zig").Scope.enter(control);
    defer scope.deinit();
    const parsed = try audio.wav.parseData(bytes);
    const channels = std.math.cast(u8, parsed.channels) orelse return error.UnsupportedAudioFormat;
    const frame_bytes = try std.math.mul(usize, parsed.format.bits_per_sample / 8, parsed.channels);
    if (frame_bytes == 0 or parsed.format.sample_rate == 0) return error.UnsupportedAudioFormat;
    var mono = Mono{ .a = a, .sink = sink };
    const block_bytes = frame_bytes * 16384;
    var offset: usize = 0;
    while (offset < parsed.data.len) {
        const len = @min(block_bytes, parsed.data.len - offset);
        var window = parsed;
        window.data = parsed.data[offset..][0..len];
        const block = try audio.wav.decodeInterleavedParsed(a, window);
        defer a.free(block.samples);
        try mono.consumer().push(block.samples, parsed.format.sample_rate, channels);
        offset += len;
    }
}
/// Mono frame count and rate of a RIFF/WAVE body, from its header.
pub fn inspectWav(bytes: []const u8) !Info {
    const parsed = try audio.wav.parseData(bytes);
    const frame_bytes = try std.math.mul(usize, parsed.format.bits_per_sample / 8, parsed.channels);
    if (frame_bytes == 0 or parsed.format.sample_rate == 0) return error.UnsupportedAudioFormat;
    return .{ .samples = parsed.data.len / frame_bytes, .sample_rate = parsed.format.sample_rate };
}
/// Access units decoded to learn an MP4 track's output clock.
const mp4_probe_units = 8;

/// The length an MP4 track states (its edit list or `iTunSMPB` count), at
/// the clock its first access units decode to. `visit` already requires a
/// track to decode to exactly that many frames, so the count needs no
/// decode of its own. Null when the track states no length or its decoder
/// runs at another clock than the track declares (implicit SBR), and the
/// caller counts.
fn inspectMp4(a: std.mem.Allocator, bytes: []const u8, control: @import("work_control.zig").Control) !?Info {
    const scope = @import("work_control.zig").Scope.enter(control);
    defer scope.deinit();
    var demuxed = try audio.mp4.demux(a, bytes);
    defer demuxed.deinit();
    const frames = demuxed.playable_frames orelse return null;
    if (frames == 0 or demuxed.access_units.len == 0) return null;
    const Probe = struct {
        rate: u32 = 0,
        mixed: bool = false,
        fn write(raw: *anyopaque, _: []const f32, rate: u32, _: u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.rate != 0 and self.rate != rate) self.mixed = true;
            self.rate = rate;
        }
    };
    var probe = Probe{};
    const sink = Sink{ .context = &probe, .write = Probe.write };
    const head = demuxed.access_units[0..@min(demuxed.access_units.len, mp4_probe_units)];
    (if (demuxed.codec == .alac)
        audio.alac.visitPacketized(a, demuxed.decoder_config, head, sink)
    else
        audio.aac.visitAccessUnits(a, demuxed.decoder_config, head, sink)) catch |err| switch (err) {
        error.OutOfMemory, error.Canceled, error.Cancelled, error.Timeout => return err,
        // The counting pass reports what is wrong with the track.
        else => return null,
    };
    if (probe.rate == 0 or probe.mixed or probe.rate != demuxed.sample_rate) return null;
    return .{ .samples = std.math.cast(usize, frames) orelse return error.AudioTooLarge, .sample_rate = probe.rate };
}
pub fn inspect(a: std.mem.Allocator, bytes: []const u8, control: @import("work_control.zig").Control) !Info {
    const format = audio.detectFormat(bytes) orelse return error.UnsupportedAudioFormat;
    if (format == .flac) {
        const info = try audio.flac.parseStreamInfo(bytes);
        if (info.total_samples != 0) return .{ .samples = std.math.cast(usize, info.total_samples) orelse return error.AudioTooLarge, .sample_rate = info.sample_rate };
    }
    if (format == .mp3) {
        const plans = try audio.mp3.pure_zig.collectFrameDecodePlans(a, bytes);
        defer {
            for (plans) |*plan| plan.deinit(a);
            a.free(plans);
        }
        if (plans.len == 0) return error.UnsupportedAudioFormat;
        var count: usize = 0;
        for (plans) |plan| if (plan.has_complete_main_data and !plan.is_vbr_tag) {
            count = try std.math.add(usize, count, @as(usize, plan.side_info.granule_count) * 576);
        };
        return .{ .samples = count, .sample_rate = plans[0].header.sample_rate };
    }
    if (format == .mp4) {
        if (try inspectMp4(a, bytes, control)) |info| return info;
    }
    // Containers without a trustworthy duration use a bounded validation pass.
    // This retains no PCM, and the execution pass still uses one codec state.
    const Counter = struct {
        info: Info = .{ .samples = 0, .sample_rate = 0 },
        fn write(raw: *anyopaque, samples: []const f32, rate: u32, _: u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.info.sample_rate != 0 and self.info.sample_rate != rate) return error.UnsupportedAudioFormat;
            self.info.sample_rate = rate;
            self.info.samples = try std.math.add(usize, self.info.samples, samples.len);
        }
    };
    var counter = Counter{};
    try visit(a, bytes, control, .{ .context = &counter, .write = Counter.write });
    return counter.info;
}
