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

// Shared generic audio primitives.
//
// This module intentionally stays model-agnostic. Model-specific presets and
// feature shaping for Whisper, CLAP, etc. live under src/pipelines/audio.zig.

const std = @import("std");
const builtin = @import("builtin");
const wav_impl = @import("wav.zig");
const mp3_impl = @import("mp3.zig");
const mp4_impl = @import("mp4.zig");
const caf_impl = @import("caf.zig");
const aac_impl = @import("aac.zig");
const alac_impl = @import("alac.zig");
const aiff_impl = @import("aiff.zig");
const au_impl = @import("au.zig");
const flac_impl = @import("flac.zig");
const ogg_impl = @import("ogg.zig");
const opus_impl = @import("opus.zig");
const vorbis_impl = @import("vorbis.zig");
const webm_impl = @import("webm.zig");
const conformance_impl = @import("conformance.zig");

const tone_wav_bytes = @embedFile("../testdata/tone.wav");
const tone_mp3_bytes = @embedFile("../testdata/tone.mp3");
const tone_aac_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.aac");
const tone_m4a_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.m4a");
const tone_sbr_m4a_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-12k-sbr.m4a");
const tone_mp4_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.mp4");
const tone_alac_m4a_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-alac.m4a");
const tone_alac_mp4_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-alac.mp4");
const tone_alac_24bit_m4a_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-alac-24bit.m4a");
const tone_alac_24bit_mp4_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-alac-24bit.mp4");
const tone_aiff_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.aiff");
const tone_caf_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.caf");
const tone_caf_24bit_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-alac-24bit.caf");
const tone_oga_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.oga");
const tone_opus_ogg_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-opus.ogg");
const tone_flac_ogg_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-flac.ogg");
const tone_aac_44k_mono_bytes = @embedFile("../testdata/codec-corpus/tone-mono-44k.aac");
const tone_m4a_44k_mono_bytes = @embedFile("../testdata/codec-corpus/tone-mono-44k.m4a");
const tone_mp4_44k_mono_bytes = @embedFile("../testdata/codec-corpus/tone-mono-44k.mp4");
const transient_aac_44k_pns_bytes = @embedFile("../testdata/codec-corpus/transient-mono-44k-pns.aac");
const transient_aac_44k_pns_reference_bytes = @embedFile("../testdata/codec-corpus/reference/transient-mono-44k-pns.aac.mono.pcm16");
const noise_aac_44k_tns_gain_reference_bytes = @embedFile("../testdata/codec-corpus/reference/noise-mono-44k-tns-gain.aac.mono.pcm16");
const noise_stereo_aac_44k_tns_reference_bytes = @embedFile("../testdata/codec-corpus/reference/noise-stereo-44k-tns.aac.mono.pcm16");
const transient_aac_44k_short_reference_bytes = @embedFile("../testdata/codec-corpus/reference/transient-mono-44k-short.aac.mono.pcm16");
const transient_stereo_aac_44k_short_reference_bytes = @embedFile("../testdata/codec-corpus/reference/transient-stereo-44k-short.aac.mono.pcm16");
const transient_m4a_44k_short_reference_bytes = @embedFile("../testdata/codec-corpus/reference/transient-mono-44k-short.m4a.mono.pcm16");
const transient_stereo_m4a_44k_short_reference_bytes = @embedFile("../testdata/codec-corpus/reference/transient-stereo-44k-short.m4a.mono.pcm16");
const transient_mp4_44k_short_reference_bytes = @embedFile("../testdata/codec-corpus/reference/transient-mono-44k-short.mp4.mono.pcm16");
const transient_stereo_mp4_44k_short_reference_bytes = @embedFile("../testdata/codec-corpus/reference/transient-stereo-44k-short.mp4.mono.pcm16");
const noise_aac_44k_tns_gain_bytes = @embedFile("../testdata/codec-corpus/noise-mono-44k-tns-gain.aac");
const noise_stereo_aac_44k_tns_bytes = @embedFile("../testdata/codec-corpus/noise-stereo-44k-tns.aac");
const transient_aac_44k_short_bytes = @embedFile("../testdata/codec-corpus/transient-mono-44k-short.aac");
const transient_stereo_aac_44k_short_bytes = @embedFile("../testdata/codec-corpus/transient-stereo-44k-short.aac");
const transient_m4a_44k_short_bytes = @embedFile("../testdata/codec-corpus/transient-mono-44k-short.m4a");
const transient_mp4_44k_short_bytes = @embedFile("../testdata/codec-corpus/transient-mono-44k-short.mp4");
const transient_stereo_m4a_44k_short_bytes = @embedFile("../testdata/codec-corpus/transient-stereo-44k-short.m4a");
const transient_stereo_mp4_44k_short_bytes = @embedFile("../testdata/codec-corpus/transient-stereo-44k-short.mp4");
const tone_opus_48k_mono_bytes = @embedFile("../testdata/codec-corpus/tone-mono-48k.opus");
const probe_opus_celt_48k_mono_5ms_bytes = @embedFile("../testdata/codec-corpus/probe-celt-mono-48k-5ms.opus");
const probe_opus_celt_48k_mono_120ms_bytes = @embedFile("../testdata/codec-corpus/probe-celt-mono-48k-120ms.opus");
const probe_opus_celt_48k_stereo_2p5ms_bytes = @embedFile("../testdata/codec-corpus/probe-celt-stereo-48k-2p5ms.opus");
const probe_opus_celt_48k_stereo_40ms_bytes = @embedFile("../testdata/codec-corpus/probe-celt-stereo-48k-40ms.opus");
const probe_opus_celt_48k_stereo_60ms_bytes = @embedFile("../testdata/codec-corpus/probe-celt-stereo-48k-60ms.opus");
const probe_opus_silk_16k_mono_fec_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-mono-16k-fec.ogg");
const probe_opus_silk_16k_mono_fec_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-mono-16k-fec-10ms.ogg");
const probe_opus_silk_16k_mono_fec_40ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-mono-16k-fec-40ms.ogg");
const probe_opus_silk_16k_mono_fec_60ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-mono-16k-fec-60ms.ogg");
const probe_opus_silk_16k_mono_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-mono-16k-10ms.ogg");
const probe_opus_silk_16k_mono_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-mono-16k.ogg");
const probe_opus_silk_16k_mono_60ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-mono-16k-60ms.ogg");
const probe_opus_silk_16k_stereo_fec_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-stereo-16k-fec.ogg");
const probe_opus_silk_16k_stereo_fec_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-stereo-16k-fec-10ms.ogg");
const probe_opus_silk_16k_stereo_fec_40ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-stereo-16k-fec-40ms.ogg");
const probe_opus_silk_16k_stereo_fec_60ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-stereo-16k-fec-60ms.ogg");
const probe_opus_silk_16k_stereo_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-stereo-16k-10ms.ogg");
const probe_opus_silk_16k_stereo_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-stereo-16k.ogg");
const probe_opus_silk_16k_stereo_40ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-silk-stereo-16k-40ms.ogg");
const probe_opus_hybrid_48k_mono_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-mono-48k-10ms.ogg");
const probe_opus_hybrid_48k_mono_fec_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-mono-48k-fec-10ms.ogg");
const probe_opus_hybrid_48k_mono_fec_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-mono-48k-fec.ogg");
const probe_opus_hybrid_48k_mono_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-mono-48k.ogg");
const probe_opus_hybrid_48k_stereo_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-stereo-48k-10ms.ogg");
const probe_opus_hybrid_48k_stereo_fec_10ms_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-stereo-48k-fec-10ms.ogg");
const probe_opus_hybrid_48k_stereo_fec_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-stereo-48k-fec.ogg");
const probe_opus_hybrid_48k_stereo_ogg_bytes = @embedFile("../testdata/codec-corpus/probe-hybrid-stereo-48k.ogg");
const tone_flac_24bit_bytes = @embedFile("../testdata/codec-corpus/tone-stereo-24bit.flac");
const unknown_audio_bytes = [_]u8{ 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77 };
const synthetic_au_pcm16_bytes = [_]u8{
    '.',  's',  'n',  'd',  0x00, 0x00, 0x00, 0x18, 0x00, 0x00, 0x00, 0x04,
    0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x3e, 0x80, 0x00, 0x00, 0x00, 0x02,
    0x80, 0x00, 0x40, 0x00,
};
const synthetic_caf_lpcm_pcm16_bytes = [_]u8{
    'c',  'a',  'f',  'f',  0x00, 0x01, 0x00, 0x00,
    'd',  'e',  's',  'c',  0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x20, 0x40, 0xcf, 0x40, 0x00,
    0x00, 0x00, 0x00, 0x00, 'l',  'p',  'c',  'm',
    0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, 0x04,
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x02,
    0x00, 0x00, 0x00, 0x10, 'd',  'a',  't',  'a',
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x08,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x00, 0x40,
};
const tone_ogg_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.ogg");
const tone_opus_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.opus");
const tone_flac_bytes = @embedFile("../testdata/codec-corpus/tone-stereo.flac");

pub const wav = wav_impl;
pub const mp3 = mp3_impl;
pub const mp4 = mp4_impl;
pub const caf = caf_impl;
pub const aac = aac_impl;
pub const aacplus = @import("aacplus/mod.zig");
pub const streaming = @import("streaming.zig");
pub const compact = @import("compact.zig");
pub const alac = alac_impl;
pub const aiff = aiff_impl;
pub const au = au_impl;
pub const flac = flac_impl;
pub const ogg = ogg_impl;
pub const opus = opus_impl;
pub const vorbis = vorbis_impl;
pub const webm = webm_impl;
pub const conformance = conformance_impl;

const VEC_LEN = if (builtin.cpu.arch == .wasm32) 4 else 8;
const F32xN = @Vector(VEC_LEN, f32);
const Complex = struct { re: f64, im: f64 };

pub const NormalizationType = enum { whisper, simple };

pub const MelScale = enum { htk, slaney };

pub const AudioConfig = struct {
    sample_rate: u32,
    n_fft: u32,
    hop_length: u32,
    n_mels: u32,
    chunk_length_s: u32,
    normalization: NormalizationType,
    mel_scale: MelScale = .htk,
    center: bool = false,
};

pub const Audio = struct {
    samples: []f32,
    sample_rate: u32,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *Audio) void {
        self.allocator.free(self.samples);
    }
};

pub const AudioInterleaved = struct {
    samples: []f32,
    sample_rate: u32,
    channels: u8,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *AudioInterleaved) void {
        self.allocator.free(self.samples);
    }
};

/// Maximum live decoder allocation budget used by production inference
/// callers unless they choose a smaller capacity-aware limit.
pub const default_decode_working_bytes: usize = 128 * 1024 * 1024;

/// Bounds allocations made through a decoder's supplied allocator. A few
/// codecs keep fixed-size shared transform plans or per-frame scratch on the
/// page allocator; those allocations do not scale with input duration and are
/// intentionally outside this live-byte budget.
const DecodeMemoryLimiter = struct {
    backing: std.mem.Allocator,
    max_bytes: usize,
    live_bytes: usize = 0,
    limit_exceeded: bool = false,

    fn init(backing: std.mem.Allocator, max_bytes: usize) DecodeMemoryLimiter {
        return .{ .backing = backing, .max_bytes = max_bytes };
    }

    fn allocator(self: *DecodeMemoryLimiter) std.mem.Allocator {
        return .{
            .ptr = self,
            .vtable = &.{
                .alloc = alloc,
                .resize = resize,
                .remap = remap,
                .free = free,
            },
        };
    }

    fn remaining(self: *const DecodeMemoryLimiter) usize {
        return self.max_bytes -| self.live_bytes;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *DecodeMemoryLimiter = @ptrCast(@alignCast(ctx));
        if (len > self.remaining()) {
            self.limit_exceeded = true;
            return null;
        }
        const ptr = self.backing.rawAlloc(len, alignment, ret_addr) orelse return null;
        self.live_bytes += len;
        return ptr;
    }

    fn resize(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) bool {
        const self: *DecodeMemoryLimiter = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and new_len - memory.len > self.remaining()) {
            self.limit_exceeded = true;
            return false;
        }
        if (!self.backing.rawResize(memory, alignment, new_len, ret_addr)) return false;
        if (new_len > memory.len) {
            self.live_bytes += new_len - memory.len;
        } else {
            self.live_bytes -= memory.len - new_len;
        }
        return true;
    }

    fn remap(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) ?[*]u8 {
        const self: *DecodeMemoryLimiter = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and new_len - memory.len > self.remaining()) {
            self.limit_exceeded = true;
            return null;
        }
        const ptr = self.backing.rawRemap(memory, alignment, new_len, ret_addr) orelse return null;
        if (new_len > memory.len) {
            self.live_bytes += new_len - memory.len;
        } else {
            self.live_bytes -= memory.len - new_len;
        }
        return ptr;
    }

    fn free(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        ret_addr: usize,
    ) void {
        const self: *DecodeMemoryLimiter = @ptrCast(@alignCast(ctx));
        std.debug.assert(memory.len <= self.live_bytes);
        self.backing.rawFree(memory, alignment, ret_addr);
        self.live_bytes -= memory.len;
    }
};

pub const PcmAudio = struct {
    samples: []const f32,
    sample_rate: u32,
};

pub const PcmAudioInterleaved = struct {
    samples: []const f32,
    sample_rate: u32,
    channels: u8,
};

pub const EncodedFormat = enum {
    wav,
    mp3,
    aac,
    mp4,
    ogg,
    opus,
    flac,
    aiff,
    caf,
    au,
    webm,
};

pub const work_control = @import("work_control.zig");
pub const DecodeOptions = struct {
    control: work_control.Control = .{},
    format_hint: ?EncodedFormat = null,
    mime_hint: ?[]const u8 = null,
    file_name_hint: ?[]const u8 = null,
};

/// Borrowed encoded audio and its preprocessing contract. Keep these together
/// through admission, queueing and decoding; sniffing alone may select a
/// different codec than the caller's explicit format or MIME declaration.
pub const EncodedClip = struct {
    bytes: []const u8,
    decode_options: DecodeOptions = .{},
};

/// Resolve the encoded format using the same hint precedence as decoding.
/// Header-only admission must use this before interpreting format-specific data.
pub fn detectFormatWithOptions(audio_bytes: []const u8, options: DecodeOptions) ?EncodedFormat {
    if (options.format_hint) |format| return format;
    if (options.mime_hint) |mime| {
        if (detectFormatFromMime(mime)) |format| return format;
    }
    if (detectFormat(audio_bytes)) |sniffed| {
        if (sniffed == .mp3 or sniffed == .aac) {
            if (options.file_name_hint) |file_name| {
                if (detectFormatFromFilename(file_name)) |hinted| {
                    if (hinted != sniffed) return hinted;
                }
            }
        }
        return sniffed;
    }
    if (options.file_name_hint) |file_name| return detectFormatFromFilename(file_name);
    return null;
}

pub fn decodeWav(allocator: std.mem.Allocator, wav_bytes: []const u8) !Audio {
    var decoded = try decodeInterleavedWav(allocator, wav_bytes);
    defer decoded.deinit();

    const mono = try downmixToMono(allocator, decoded.samples, decoded.channels);
    return .{
        .samples = mono,
        .sample_rate = decoded.sample_rate,
        .allocator = allocator,
    };
}

pub fn decodeInterleavedWav(allocator: std.mem.Allocator, wav_bytes: []const u8) !AudioInterleaved {
    const decoded = try wav.decodeInterleaved(allocator, wav_bytes);
    return .{
        .samples = decoded.samples,
        .sample_rate = decoded.format.sample_rate,
        .channels = @intCast(decoded.channels),
        .allocator = allocator,
    };
}

pub fn detectFormat(audio_bytes: []const u8) ?EncodedFormat {
    if (audio_bytes.len >= 12 and
        (std.mem.eql(u8, audio_bytes[0..4], "RIFF") or
            std.mem.eql(u8, audio_bytes[0..4], "RIFX") or
            std.mem.eql(u8, audio_bytes[0..4], "RF64") or
            std.mem.eql(u8, audio_bytes[0..4], "BW64")) and
        std.mem.eql(u8, audio_bytes[8..12], "WAVE")) return .wav;
    if (audio_bytes.len >= 12 and
        std.mem.eql(u8, audio_bytes[0..4], "FORM") and
        (std.mem.eql(u8, audio_bytes[8..12], "AIFF") or std.mem.eql(u8, audio_bytes[8..12], "AIFC"))) return .aiff;
    if (audio_bytes.len >= 4 and std.mem.eql(u8, audio_bytes[0..4], "caff")) return .caf;
    if (audio_bytes.len >= 4 and std.mem.eql(u8, audio_bytes[0..4], ".snd")) return .au;
    if (audio_bytes.len >= 4 and std.mem.eql(u8, audio_bytes[0..4], "fLaC")) return .flac;
    if (audio_bytes.len >= 4 and std.mem.eql(u8, audio_bytes[0..4], &[_]u8{ 0x1A, 0x45, 0xDF, 0xA3 })) return .webm;
    if (detectIsoBmffAudioFormat(audio_bytes)) |format| return format;
    if (audio_bytes.len >= 4 and std.mem.eql(u8, audio_bytes[0..4], "OggS")) {
        const probe_end = @min(audio_bytes.len, 96);
        if (std.mem.indexOf(u8, audio_bytes[0..probe_end], "OpusHead") != null) return .opus;
        return .ogg;
    }
    if (audio_bytes.len >= 3 and std.mem.eql(u8, audio_bytes[0..3], "ID3")) return .mp3;
    if (audio_bytes.len >= 2 and looksLikeMp3Header(audio_bytes[0], audio_bytes[1])) return .mp3;
    if (audio_bytes.len >= 2 and looksLikeAdtsHeader(audio_bytes[0], audio_bytes[1])) return .aac;
    return null;
}

pub fn detectFormatFromMime(mime: []const u8) ?EncodedFormat {
    const normalized = normalizeMime(mime);
    if (normalized.len == 0) return null;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/wav") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-wav") or
        std.ascii.eqlIgnoreCase(normalized, "audio/wave"))
        return .wav;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/mpeg") or
        std.ascii.eqlIgnoreCase(normalized, "audio/mp3"))
        return .mp3;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/aac") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-aac") or
        std.ascii.eqlIgnoreCase(normalized, "audio/mp4a-latm"))
        return .aac;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/mp4") or
        std.ascii.eqlIgnoreCase(normalized, "audio/m4a") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-m4a") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-m4b") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-m4p") or
        std.ascii.eqlIgnoreCase(normalized, "audio/quicktime") or
        std.ascii.eqlIgnoreCase(normalized, "video/quicktime") or
        std.ascii.eqlIgnoreCase(normalized, "application/mp4") or
        std.ascii.eqlIgnoreCase(normalized, "video/mp4"))
        return .mp4;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/flac") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-flac"))
        return .flac;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/aiff") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-aiff") or
        std.ascii.eqlIgnoreCase(normalized, "audio/aif") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-aif") or
        std.ascii.eqlIgnoreCase(normalized, "audio/aifc") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-aifc"))
        return .aiff;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/caf") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-caf"))
        return .caf;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/basic") or
        std.ascii.eqlIgnoreCase(normalized, "audio/au") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-au") or
        std.ascii.eqlIgnoreCase(normalized, "audio/snd") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-snd"))
        return .au;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/opus"))
        return .opus;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/ogg") or
        std.ascii.eqlIgnoreCase(normalized, "application/ogg"))
    {
        if (std.mem.indexOf(u8, mime, "opus") != null) return .opus;
        return .ogg;
    }

    if (std.ascii.eqlIgnoreCase(normalized, "audio/vorbis")) return .ogg;

    if (std.ascii.eqlIgnoreCase(normalized, "audio/webm") or
        std.ascii.eqlIgnoreCase(normalized, "video/webm") or
        std.ascii.eqlIgnoreCase(normalized, "audio/x-matroska") or
        std.ascii.eqlIgnoreCase(normalized, "video/x-matroska") or
        std.ascii.eqlIgnoreCase(normalized, "video/matroska"))
        return .webm;

    return null;
}

pub fn detectFormatFromFilename(file_name: []const u8) ?EncodedFormat {
    const base = basename(file_name);
    const dot_index = std.mem.lastIndexOfScalar(u8, base, '.') orelse return null;
    const ext = base[dot_index + 1 ..];

    if (asciiEqlIgnoreCase(ext, "wav") or asciiEqlIgnoreCase(ext, "wave")) return .wav;
    if (asciiEqlIgnoreCase(ext, "mp3")) return .mp3;
    if (asciiEqlIgnoreCase(ext, "aac") or asciiEqlIgnoreCase(ext, "adts")) return .aac;
    if (asciiEqlIgnoreCase(ext, "m4a") or
        asciiEqlIgnoreCase(ext, "m4b") or
        asciiEqlIgnoreCase(ext, "m4p") or
        asciiEqlIgnoreCase(ext, "mp4") or
        asciiEqlIgnoreCase(ext, "mov") or
        asciiEqlIgnoreCase(ext, "qt")) return .mp4;
    if (asciiEqlIgnoreCase(ext, "flac")) return .flac;
    if (asciiEqlIgnoreCase(ext, "aif") or asciiEqlIgnoreCase(ext, "aiff") or asciiEqlIgnoreCase(ext, "aifc")) return .aiff;
    if (asciiEqlIgnoreCase(ext, "caf")) return .caf;
    if (asciiEqlIgnoreCase(ext, "au") or asciiEqlIgnoreCase(ext, "snd")) return .au;
    if (asciiEqlIgnoreCase(ext, "ogg") or asciiEqlIgnoreCase(ext, "oga")) return .ogg;
    if (asciiEqlIgnoreCase(ext, "opus")) return .opus;
    if (asciiEqlIgnoreCase(ext, "webm") or asciiEqlIgnoreCase(ext, "mkv") or asciiEqlIgnoreCase(ext, "mka")) return .webm;

    return null;
}

/// Canonical transport MIME selected from the same header contract as decoding.
/// This does not decode samples or allocate recording-sized buffers.
pub fn mimeForBytes(bytes: []const u8) ![]const u8 {
    return switch (detectFormat(bytes) orelse return error.UnsupportedAudioFormat) {
        .wav => "audio/wav",
        .mp3 => "audio/mpeg",
        .aac => "audio/aac",
        .mp4 => "audio/mp4",
        .ogg => "audio/ogg",
        .opus => "audio/opus",
        .flac => "audio/flac",
        .aiff => "audio/aiff",
        .caf => "audio/x-caf",
        .au => "audio/basic",
        .webm => "audio/webm",
    };
}

pub fn canDecodeMime(mime: []const u8) bool {
    const format = detectFormatFromMime(mime) orelse return false;
    return canDecodeFormat(format);
}

pub fn canDecodeFilename(file_name: []const u8) bool {
    const format = detectFormatFromFilename(file_name) orelse return false;
    return canDecodeFormat(format);
}

pub fn canDecodeWithOptions(audio_bytes: []const u8, options: DecodeOptions) bool {
    const format = detectFormatWithOptions(audio_bytes, options) orelse return false;
    return canDecodeFormat(format);
}

pub fn decode(allocator: std.mem.Allocator, audio_bytes: []const u8, options: DecodeOptions) !Audio {
    var decoded = try decodeInterleaved(allocator, audio_bytes, options);
    defer decoded.deinit();

    const mono = try downmixToMono(allocator, decoded.samples, decoded.channels);
    return .{
        .samples = mono,
        .sample_rate = decoded.sample_rate,
        .allocator = allocator,
    };
}

/// Decode to parent-owned mono PCM while bounding the peak of decoder-owned
/// interleaved state plus the returned mono allocation. No allocation retains
/// a pointer to the stack-local limiter after this function returns.
pub fn decodeBounded(
    allocator: std.mem.Allocator,
    audio_bytes: []const u8,
    options: DecodeOptions,
    max_working_bytes: usize,
) !Audio {
    const scope = work_control.Scope.enter(options.control);
    defer scope.deinit();
    try work_control.check();
    var limiter = DecodeMemoryLimiter.init(allocator, max_working_bytes);
    var decoded = decodeInterleaved(limiter.allocator(), audio_bytes, options) catch |err| {
        if (limiter.limit_exceeded) return error.AudioTooLarge;
        return err;
    };
    defer decoded.deinit();

    if (decoded.sample_rate == 0 or decoded.samples.len == 0 or decoded.channels == 0) {
        return error.UnsupportedAudioFormat;
    }
    const channels: usize = decoded.channels;
    if (decoded.samples.len % channels != 0) return error.UnsupportedAudioFormat;
    const mono_samples = decoded.samples.len / channels;
    const mono_bytes = std.math.mul(usize, mono_samples, @sizeOf(f32)) catch
        return error.AudioTooLarge;
    if (mono_bytes > limiter.remaining()) return error.AudioTooLarge;

    try work_control.check();
    const mono = try downmixToMono(allocator, decoded.samples, decoded.channels);
    return .{
        .samples = mono,
        .sample_rate = decoded.sample_rate,
        .allocator = allocator,
    };
}

fn decodeWithoutFallback(allocator: std.mem.Allocator, audio_bytes: []const u8, options: DecodeOptions) !Audio {
    var decoded = try decodeInterleavedWithoutFallback(allocator, audio_bytes, options);
    defer decoded.deinit();

    const mono = try downmixToMono(allocator, decoded.samples, decoded.channels);
    return .{
        .samples = mono,
        .sample_rate = decoded.sample_rate,
        .allocator = allocator,
    };
}

pub fn decodeInterleaved(
    allocator: std.mem.Allocator,
    audio_bytes: []const u8,
    options: DecodeOptions,
) !AudioInterleaved {
    const scope = work_control.Scope.enter(options.control);
    defer scope.deinit();
    try work_control.check();
    const format = detectFormatWithOptions(audio_bytes, options) orelse
        return error.UnsupportedAudioFormat;
    var decoded = try switch (format) {
        .wav => decodeInterleavedWav(allocator, audio_bytes),
        .mp3 => decodeInterleavedMp3(allocator, audio_bytes),
        .aac => decodeInterleavedAac(allocator, audio_bytes),
        .mp4 => decodeInterleavedMp4(allocator, audio_bytes),
        .ogg => decodeInterleavedOgg(allocator, audio_bytes),
        .opus => decodeInterleavedOpus(allocator, audio_bytes),
        .flac => decodeInterleavedFlac(allocator, audio_bytes),
        .aiff => decodeInterleavedAiff(allocator, audio_bytes),
        .caf => decodeInterleavedCaf(allocator, audio_bytes),
        .au => decodeInterleavedAu(allocator, audio_bytes),
        .webm => decodeInterleavedWebm(allocator, audio_bytes),
    };
    errdefer decoded.deinit();
    try work_control.check();
    normalizePcmInPlace(decoded.samples);
    return decoded;
}

fn decodeInterleavedWithoutFallback(
    allocator: std.mem.Allocator,
    audio_bytes: []const u8,
    options: DecodeOptions,
) !AudioInterleaved {
    const format = detectFormatWithOptions(audio_bytes, options) orelse
        return error.UnsupportedAudioFormat;
    var decoded = try switch (format) {
        .wav => decodeInterleavedWav(allocator, audio_bytes),
        .aac => decodeInterleavedAacPureZig(allocator, audio_bytes),
        .mp4 => decodeInterleavedMp4PureZig(allocator, audio_bytes),
        .ogg => decodeInterleavedOggPureZig(allocator, audio_bytes),
        .opus => decodeInterleavedOpusPureZig(allocator, audio_bytes),
        .flac => decodeInterleavedFlac(allocator, audio_bytes),
        .aiff => decodeInterleavedAiff(allocator, audio_bytes),
        .caf => decodeInterleavedCafPureZig(allocator, audio_bytes),
        .au => decodeInterleavedAu(allocator, audio_bytes),
        .webm => decodeInterleavedWebmPureZig(allocator, audio_bytes),
        else => return error.UnsupportedAudioFormat,
    };
    errdefer decoded.deinit();
    normalizePcmInPlace(decoded.samples);
    return decoded;
}

pub fn canDecodeFormat(format: EncodedFormat) bool {
    return switch (format) {
        .wav, .aac, .mp4, .ogg, .opus, .flac, .aiff, .caf, .au, .webm => true,
        .mp3 => mp3.enabled(),
    };
}

fn decodeMp3(allocator: std.mem.Allocator, mp3_bytes: []const u8) !Audio {
    var decoded = try decodeInterleavedMp3(allocator, mp3_bytes);
    defer decoded.deinit();

    const mono = try downmixToMono(allocator, decoded.samples, decoded.channels);
    return .{
        .samples = mono,
        .sample_rate = decoded.sample_rate,
        .allocator = allocator,
    };
}

fn decodeInterleavedMp3(allocator: std.mem.Allocator, mp3_bytes: []const u8) !AudioInterleaved {
    const decoded = try mp3.decodeInterleaved(allocator, mp3_bytes);
    return .{
        .samples = decoded.samples,
        .sample_rate = decoded.sample_rate,
        .channels = decoded.channels,
        .allocator = allocator,
    };
}

fn decodeInterleavedAiff(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    const decoded = try aiff.decodeInterleaved(allocator, audio_bytes);
    return .{
        .samples = decoded.samples,
        .sample_rate = decoded.sample_rate,
        .channels = decoded.channels,
        .allocator = allocator,
    };
}

fn decodeInterleavedAu(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    const decoded = try au.decodeInterleaved(allocator, audio_bytes);
    return .{
        .samples = decoded.samples,
        .sample_rate = decoded.sample_rate,
        .channels = decoded.channels,
        .allocator = allocator,
    };
}

fn decodeInterleavedFlac(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    const decoded = try flac.decodeInterleaved(allocator, audio_bytes);
    return .{
        .samples = decoded.samples,
        .sample_rate = decoded.sample_rate,
        .channels = decoded.channels,
        .allocator = allocator,
    };
}

fn decodeInterleavedOgg(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    return decodeInterleavedOggPureZig(allocator, audio_bytes);
}

fn decodeInterleavedOpus(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    return decodeInterleavedOpusPureZig(allocator, audio_bytes);
}

fn decodeInterleavedOpusPureZig(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    if (try decodeOggChain(allocator, audio_bytes)) |decoded| return decoded;
    const decoded = try opus.decodeInterleavedOggAlloc(allocator, audio_bytes);
    return .{
        .samples = decoded.samples,
        .sample_rate = decoded.sample_rate,
        .channels = decoded.channels,
        .allocator = allocator,
    };
}

fn decodeOggChain(a: std.mem.Allocator, bytes: []const u8) !?AudioInterleaved {
    var streams = try ogg.parsePacketStreamsAlloc(a, bytes);
    defer streams.deinit();
    if (streams.streams.len <= 1) return null;
    const decoded = try @import("ogg_chains.zig").decode(a, bytes);
    return .{ .samples = decoded.samples, .sample_rate = decoded.sample_rate, .channels = decoded.channels, .allocator = a };
}
fn decodeInterleavedOggPureZig(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    if (try decodeOggChain(allocator, audio_bytes)) |decoded| return decoded;
    const codec = try ogg.sniffCodec(allocator, audio_bytes);
    switch (codec) {
        .flac => {
            const decoded = try ogg.decodeInterleavedFlacAlloc(allocator, audio_bytes);
            return .{
                .samples = decoded.samples,
                .sample_rate = decoded.sample_rate,
                .channels = decoded.channels,
                .allocator = allocator,
            };
        },
        .vorbis => {
            const decoded = try vorbis.decodeInterleavedOggAlloc(allocator, audio_bytes);
            return .{
                .samples = decoded.samples,
                .sample_rate = decoded.sample_rate,
                .channels = decoded.channels,
                .allocator = allocator,
            };
        },
        .opus => return decodeInterleavedOpusPureZig(allocator, audio_bytes),
    }
}

fn decodeInterleavedWebm(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    return decodeInterleavedWebmPureZig(allocator, audio_bytes);
}

fn decodeInterleavedWebmPureZig(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    const decoded = try webm.decodeInterleaved(allocator, audio_bytes);
    return .{
        .samples = decoded.samples,
        .sample_rate = decoded.sample_rate,
        .channels = decoded.channels,
        .allocator = allocator,
    };
}

fn decodeInterleavedAac(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    return decodeInterleavedAacPureZig(allocator, audio_bytes);
}

/// The AAC filterbank produces samples at the 16-bit integer scale of the
/// ISO reference decoder; the shared PCM contract is [-1, 1].
fn scaleAacPcmInPlace(samples: []f32) void {
    const scale: f32 = 1.0 / 32768.0;
    for (samples) |*sample| sample.* *= scale;
}

fn decodeInterleavedAacPureZig(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    const pure_zig = aac.decodeInterleavedStereoAdtsAlloc(allocator, audio_bytes) catch |err| switch (err) {
        error.UnsupportedAudioFormat => null,
        else => return err,
    };
    if (pure_zig) |owned_value| {
        const owned = owned_value;
        scaleAacPcmInPlace(owned.samples);
        return .{
            .samples = owned.samples,
            .sample_rate = owned.sample_rate,
            .channels = 2,
            .allocator = allocator,
        };
    }
    const pure_zig_mono = aac.decodeInterleavedMonoAdtsAlloc(allocator, audio_bytes) catch |err| switch (err) {
        error.UnsupportedAudioFormat => null,
        else => return err,
    };
    if (pure_zig_mono) |owned_value| {
        const owned = owned_value;
        scaleAacPcmInPlace(owned.samples);
        return .{
            .samples = owned.samples,
            .sample_rate = owned.sample_rate,
            .channels = 1,
            .allocator = allocator,
        };
    }
    return error.UnsupportedAudioFormat;
}

fn decodeInterleavedMp4(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    return decodeInterleavedMp4PureZig(allocator, audio_bytes);
}

fn decodeInterleavedMp4PureZig(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    const control = work_control.current();
    const demuxed = @import("antfly_media").mp4_audio.demuxControlled(allocator, audio_bytes, .{ .context = control.context, .check_fn = control.check_fn }) catch |err| switch (err) {
        error.UnsupportedAudioFormat => null,
        else => return err,
    };
    if (demuxed) |owned_value| {
        var owned = owned_value;
        defer owned.deinit();

        if (owned.codec == .aac) {
            const aac_channels: u16 = blk: {
                const config = aac.parseAudioSpecificConfig(owned.decoder_config) catch break :blk owned.channels;
                const config_channels = config.explicit_channel_count orelse config.channel_config;
                if (config_channels == 1 or config_channels == 2) break :blk config_channels;
                break :blk owned.channels;
            };

            const pure_zig = aac.decodeInterleavedStereoAccessUnitsAlloc(
                allocator,
                owned.sample_rate,
                aac_channels,
                owned.decoder_config,
                owned.access_units,
            ) catch |err| switch (err) {
                error.UnsupportedAudioFormat => null,
                else => return err,
            };
            if (pure_zig) |seq| {
                var decoded = seq;
                errdefer decoded.deinit();
                decoded.samples = try trimOwnedInterleavedForMp4EditList(
                    allocator,
                    decoded.samples,
                    2,
                    owned.trim_start_frames,
                    owned.playable_frames,
                );
                scaleAacPcmInPlace(decoded.samples);
                return .{
                    .samples = decoded.samples,
                    .sample_rate = decoded.sample_rate,
                    .channels = 2,
                    .allocator = allocator,
                };
            }
            const pure_zig_mono = aac.decodeInterleavedMonoAccessUnitsAlloc(
                allocator,
                owned.sample_rate,
                aac_channels,
                owned.decoder_config,
                owned.access_units,
            ) catch |err| switch (err) {
                error.UnsupportedAudioFormat => null,
                else => return err,
            };
            if (pure_zig_mono) |seq| {
                var decoded = seq;
                errdefer decoded.deinit();
                decoded.samples = try trimOwnedInterleavedForMp4EditList(
                    allocator,
                    decoded.samples,
                    1,
                    owned.trim_start_frames,
                    owned.playable_frames,
                );
                scaleAacPcmInPlace(decoded.samples);
                return .{
                    .samples = decoded.samples,
                    .sample_rate = decoded.sample_rate,
                    .channels = 1,
                    .allocator = allocator,
                };
            }
        } else if (owned.codec == .alac) {
            const pure_zig_alac = alac.decodeInterleavedPacketizedAlloc(
                allocator,
                owned.sample_rate,
                owned.channels,
                owned.decoder_config,
                owned.access_units,
            ) catch |err| switch (err) {
                error.UnsupportedAudioFormat => null,
                else => return err,
            };
            if (pure_zig_alac) |owned_decoded| {
                var decoded = owned_decoded;
                errdefer decoded.deinit();
                decoded.samples = try trimOwnedInterleavedForMp4EditList(
                    allocator,
                    decoded.samples,
                    decoded.channels,
                    owned.trim_start_frames,
                    owned.playable_frames,
                );
                return .{
                    .samples = decoded.samples,
                    .sample_rate = decoded.sample_rate,
                    .channels = decoded.channels,
                    .allocator = allocator,
                };
            }
        }
    }

    return error.UnsupportedAudioFormat;
}

fn decodeInterleavedCaf(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    return decodeInterleavedCafPureZig(allocator, audio_bytes);
}

fn decodeInterleavedCafPureZig(allocator: std.mem.Allocator, audio_bytes: []const u8) !AudioInterleaved {
    const pure_zig_lpcm = caf.decodeInterleaved(allocator, audio_bytes) catch |err| switch (err) {
        error.UnsupportedAudioFormat => null,
        else => return err,
    };
    if (pure_zig_lpcm) |owned_value| {
        const owned = owned_value;
        return .{
            .samples = owned.samples,
            .sample_rate = owned.sample_rate,
            .channels = owned.channels,
            .allocator = allocator,
        };
    }

    const demuxed = caf.demux(allocator, audio_bytes) catch |err| switch (err) {
        error.UnsupportedAudioFormat => null,
        else => return err,
    };
    if (demuxed) |owned_value| {
        var owned = owned_value;
        defer owned.deinit();

        const pure_zig_alac = alac.decodeInterleavedPacketizedAlloc(
            allocator,
            owned.sample_rate,
            owned.channels,
            owned.decoder_config,
            owned.access_units,
        ) catch |err| switch (err) {
            error.UnsupportedAudioFormat => null,
            else => return err,
        };
        if (pure_zig_alac) |owned_decoded| {
            var decoded = owned_decoded;
            errdefer decoded.deinit();
            decoded.samples = try trimOwnedInterleavedForCafPacketTable(
                allocator,
                decoded.samples,
                decoded.channels,
                owned.valid_frames,
                owned.priming_frames,
                owned.remainder_frames,
            );
            return .{
                .samples = decoded.samples,
                .sample_rate = decoded.sample_rate,
                .channels = decoded.channels,
                .allocator = allocator,
            };
        }
    }

    return error.UnsupportedAudioFormat;
}

fn trimOwnedInterleavedForCafPacketTable(
    allocator: std.mem.Allocator,
    samples: []f32,
    channels: u8,
    valid_frames_u64: u64,
    priming_frames_u32: u32,
    remainder_frames_u32: u32,
) ![]f32 {
    if (channels == 0) return error.UnsupportedAudioFormat;

    const valid_frames = std.math.cast(usize, valid_frames_u64) orelse return error.UnsupportedAudioFormat;
    const priming_frames = std.math.cast(usize, priming_frames_u32) orelse return error.UnsupportedAudioFormat;
    const remainder_frames = std.math.cast(usize, remainder_frames_u32) orelse return error.UnsupportedAudioFormat;
    if (valid_frames < priming_frames or valid_frames - priming_frames < remainder_frames) {
        return error.UnsupportedAudioFormat;
    }

    const playable_frames = valid_frames - priming_frames - remainder_frames;
    const start = try std.math.mul(usize, priming_frames, channels);
    const target_len = try std.math.mul(usize, playable_frames, channels);
    if (start + target_len > samples.len) return error.UnsupportedAudioFormat;
    if (start == 0 and target_len == samples.len) return samples;

    const trimmed = try allocator.alloc(f32, target_len);
    @memcpy(trimmed, samples[start .. start + target_len]);
    allocator.free(samples);
    return trimmed;
}

fn trimOwnedInterleavedForMp4EditList(
    allocator: std.mem.Allocator,
    samples: []f32,
    channels: u8,
    trim_start_frames: u64,
    playable_frames_opt: ?u64,
) ![]f32 {
    if (channels == 0) return error.UnsupportedAudioFormat;
    if (samples.len % channels != 0) return error.UnsupportedAudioFormat;
    if (trim_start_frames == 0 and playable_frames_opt == null) return samples;

    const decoded_frames: u64 = @intCast(samples.len / channels);
    if (trim_start_frames > decoded_frames) return error.UnsupportedAudioFormat;
    const playable_frames = playable_frames_opt orelse decoded_frames - trim_start_frames;
    if (playable_frames > decoded_frames - trim_start_frames) return error.UnsupportedAudioFormat;

    const trim_start = std.math.cast(usize, trim_start_frames) orelse return error.UnsupportedAudioFormat;
    const playable = std.math.cast(usize, playable_frames) orelse return error.UnsupportedAudioFormat;
    const start = try std.math.mul(usize, trim_start, channels);
    const target_len = try std.math.mul(usize, playable, channels);
    if (start == 0 and target_len == samples.len) return samples;

    const trimmed = try allocator.alloc(f32, target_len);
    @memcpy(trimmed, samples[start .. start + target_len]);
    allocator.free(samples);
    return trimmed;
}

pub fn normalizePcmInPlace(samples: []f32) void {
    for (samples) |*sample| {
        if (!std.math.isFinite(sample.*)) {
            sample.* = 0.0;
        } else {
            sample.* = std.math.clamp(sample.*, -1.0, 1.0);
        }
    }
}

pub fn downmixToMono(allocator: std.mem.Allocator, samples: []const f32, channels: u8) ![]f32 {
    if (channels == 0) return error.UnsupportedAudioFormat;
    if (channels == 1) {
        const out = try allocator.alloc(f32, samples.len);
        @memcpy(out, samples);
        return out;
    }
    if (channels == 2) {
        return downmixStereoToMono(allocator, samples);
    }
    if (samples.len % channels != 0) return error.UnsupportedAudioFormat;

    const frame_count = samples.len / channels;
    const mono = try allocator.alloc(f32, frame_count);
    errdefer allocator.free(mono);

    for (0..frame_count) |i| {
        var sum: f32 = 0;
        for (0..channels) |ch| {
            sum += samples[i * channels + ch];
        }
        mono[i] = sum / @as(f32, @floatFromInt(channels));
    }

    return mono;
}

pub fn resample(allocator: std.mem.Allocator, samples: []const f32, src_rate: u32, dst_rate: u32) ![]f32 {
    return copyOrResampleParts(allocator, samples, &.{}, src_rate, dst_rate);
}

/// Resample one logical PCM window kept in two adjacent slices.
pub fn copyOrResampleParts(allocator: std.mem.Allocator, prefix: []const f32, tail: []const f32, src_rate: u32, dst_rate: u32) ![]f32 {
    const len = std.math.add(usize, prefix.len, tail.len) catch return error.UnsupportedAudioFormat;
    if (src_rate == 0 or dst_rate == 0 or len == 0) return error.UnsupportedAudioFormat;
    if (src_rate == dst_rate) {
        const out = try allocator.alloc(f32, len);
        @memcpy(out[0..prefix.len], prefix);
        @memcpy(out[prefix.len..], tail);
        return out;
    }

    return if (tail.len == 0)
        resampleLinear(allocator, prefix, &.{}, len, src_rate, dst_rate, false)
    else
        resampleLinear(allocator, prefix, tail, len, src_rate, dst_rate, true);
}

fn resampleLinear(allocator: std.mem.Allocator, prefix: []const f32, tail: []const f32, len: usize, src_rate: u32, dst_rate: u32, comptime split: bool) ![]f32 {
    const ratio = @as(f64, @floatFromInt(src_rate)) / @as(f64, @floatFromInt(dst_rate));
    const output_samples = @as(f64, @floatFromInt(len)) / ratio;
    if (output_samples >= @as(f64, @floatFromInt(@as(u128, std.math.maxInt(usize)) + 1))) return error.UnsupportedAudioFormat;
    const out_len: usize = @intFromFloat(output_samples);
    const out = try allocator.alloc(f32, out_len);
    errdefer allocator.free(out);

    for (0..out_len) |i| {
        const src_pos = @as(f64, @floatFromInt(i)) * ratio;
        const idx0: usize = @intFromFloat(@floor(src_pos));
        const idx1 = @min(idx0 + 1, len - 1);
        const frac: f32 = @floatCast(src_pos - @as(f64, @floatFromInt(idx0)));
        const v0 = if (!split or idx0 < prefix.len) prefix[idx0] else tail[idx0 - prefix.len];
        const v1 = if (!split or idx1 < prefix.len) prefix[idx1] else tail[idx1 - prefix.len];
        out[i] = v0 * (1.0 - frac) + v1 * frac;
    }

    return out;
}

pub fn copyOrResample(allocator: std.mem.Allocator, samples: []const f32, src_rate: u32, dst_rate: u32) ![]f32 {
    return copyOrResampleParts(allocator, samples, &.{}, src_rate, dst_rate);
}

pub fn logMelSpectrogramWithConfig(
    allocator: std.mem.Allocator,
    samples: []const f32,
    config: AudioConfig,
) ![]f32 {
    const n_fft = config.n_fft;
    const hop = config.hop_length;
    const n_mels = config.n_mels;
    const n_freq = n_fft / 2 + 1;
    const max_frames = config.chunk_length_s * config.sample_rate / hop;

    const min_samples = config.chunk_length_s * config.sample_rate;
    const padded_len = @max(samples.len, min_samples);
    const padding = if (config.center) n_fft / 2 else 0;
    const padded = try allocator.alloc(f32, padded_len + 2 * padding);
    defer allocator.free(padded);
    @memcpy(padded[padding..][0..samples.len], samples);
    @memset(padded[padding + samples.len .. padding + padded_len], 0);
    if (config.center) {
        const body = padded[padding..][0..padded_len];
        for (0..padding) |i| {
            padded[i] = body[reflectSampleIndex(@as(isize, @intCast(i)) - @as(isize, @intCast(padding)), padded_len)];
            padded[padding + padded_len + i] = body[reflectSampleIndex(@intCast(padded_len + i), padded_len)];
        }
    }

    const filters = try melFilterbankWithScale(allocator, n_mels, n_fft, config.sample_rate, 0, 0, config.mel_scale);
    defer allocator.free(filters);

    const window = try allocator.alloc(f32, n_fft);
    defer allocator.free(window);
    for (0..n_fft) |i| {
        const t = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(n_fft));
        window[i] = 0.5 * (1.0 - @cos(2.0 * std.math.pi * t));
    }

    var fft_plan = try FftPlan.init(allocator, @intCast(n_fft));
    defer fft_plan.deinit(allocator);

    const output = try allocator.alloc(f32, n_mels * max_frames);
    @memset(output, 0);

    // Centered STFT has one extra end frame; Whisper drops that frame.
    const actual_frames = if (config.center) @min(padded_len / hop, max_frames) else @min((padded_len - n_fft) / hop + 1, max_frames);
    const magnitudes = try allocator.alloc(f32, n_freq);
    defer allocator.free(magnitudes);

    for (0..actual_frames) |frame| {
        const start = frame * hop;
        // A short clip is zero padded to the complete encoder context. Avoid
        // transforming windows wholly inside that padding; their spectrum is
        // exactly zero. Keep reflected boundary windows on the normal path.
        if (start >= padding + samples.len and start + n_fft <= padding + padded_len) {
            for (0..n_mels) |m| output[m * max_frames + frame] = 1e-10;
            continue;
        }
        try fft_plan.powerSpectrumWindowed(padded[start .. start + n_fft], window, magnitudes);

        for (0..n_mels) |m| {
            const filter_row = filters[m * n_freq ..][0..n_freq];
            const sum = dotProductSimd(filter_row, magnitudes);
            output[m * max_frames + frame] = @max(sum, 1e-10);
        }
    }

    switch (config.normalization) {
        .whisper => {
            for (output[0 .. n_mels * max_frames]) |*v| {
                v.* = @log(v.*) / @log(10.0);
            }
            const max_val = maxValueSimd(output[0 .. n_mels * max_frames]);
            clampScaleWhisper(output[0 .. n_mels * max_frames], max_val);
        },
        .simple => {
            for (output[0 .. n_mels * max_frames]) |*v| {
                v.* = @log(v.*);
            }
        },
    }

    return output;
}

pub fn melFilterbankWithRange(
    allocator: std.mem.Allocator,
    n_mels: u32,
    n_fft: u32,
    sample_rate: u32,
    min_hz: f32,
    max_hz: f32,
) ![]f32 {
    return melFilterbankWithScale(allocator, n_mels, n_fft, sample_rate, min_hz, max_hz, .htk);
}

pub fn melFilterbankWithScale(
    allocator: std.mem.Allocator,
    n_mels: u32,
    n_fft: u32,
    sample_rate: u32,
    min_hz: f32,
    max_hz: f32,
    scale: MelScale,
) ![]f32 {
    const n_freq = n_fft / 2 + 1;
    const filters = try allocator.alloc(f32, n_mels * n_freq);
    errdefer allocator.free(filters);
    @memset(filters, 0);

    const sr_f: f32 = @floatFromInt(sample_rate);
    const fft_f: f32 = @floatFromInt(n_fft);

    const mel_low = if (scale == .slaney) hzToSlaneyMel(min_hz) else hzToMel(min_hz);
    const high_hz = if (max_hz > 0) @min(max_hz, sr_f / 2.0) else sr_f / 2.0;
    const mel_high = if (scale == .slaney) hzToSlaneyMel(high_hz) else hzToMel(high_hz);

    const n_points = n_mels + 2;
    const mel_points = try allocator.alloc(f32, n_points);
    defer allocator.free(mel_points);
    for (0..n_points) |i| {
        const mel = mel_low + @as(f32, @floatFromInt(i)) * (mel_high - mel_low) / @as(f32, @floatFromInt(n_points - 1));
        mel_points[i] = if (scale == .slaney) slaneyMelToHz(mel) else melToHz(mel);
    }

    const bin_points = try allocator.alloc(f32, n_points);
    defer allocator.free(bin_points);
    for (0..n_points) |i| {
        bin_points[i] = mel_points[i] * fft_f / sr_f;
    }

    for (0..n_mels) |m| {
        const left = bin_points[m];
        const center = bin_points[m + 1];
        const right = bin_points[m + 2];

        for (0..n_freq) |k| {
            const k_f = @as(f32, @floatFromInt(k));
            if (k_f > left and k_f <= center) {
                filters[m * n_freq + k] = (k_f - left) / (center - left);
            } else if (k_f > center and k_f < right) {
                filters[m * n_freq + k] = (right - k_f) / (right - center);
            }
        }

        const enorm = 2.0 / (mel_points[m + 2] - mel_points[m]);
        for (0..n_freq) |k| {
            filters[m * n_freq + k] *= enorm;
        }
    }

    return filters;
}

fn melFilterbank(allocator: std.mem.Allocator, n_mels: u32, n_fft: u32, sample_rate: u32) ![]f32 {
    return melFilterbankWithRange(allocator, n_mels, n_fft, sample_rate, 0, 0);
}

/// Reflect padding excludes the endpoint, as in torch.stft(center=true).
pub fn reflectSampleIndex(index: isize, len: usize) usize {
    if (len <= 1) return 0;
    if (index >= 0 and index < len) return @intCast(index);
    const period: isize = @intCast(2 * (len - 1));
    const wrapped = @mod(index, period);
    return @intCast(if (wrapped < len) wrapped else period - wrapped);
}

fn hzToSlaneyMel(hz: f32) f32 {
    return if (hz < 1000) hz / (200.0 / 3.0) else 15.0 + @log(hz / 1000.0) * (27.0 / @log(6.4));
}

fn slaneyMelToHz(mel: f32) f32 {
    return if (mel < 15) mel * (200.0 / 3.0) else 1000.0 * @exp((mel - 15.0) * (@log(6.4) / 27.0));
}

fn hzToMel(hz: f32) f32 {
    return 2595.0 * std.math.log10(1.0 + hz / 700.0);
}

fn melToHz(mel: f32) f32 {
    return 700.0 * (std.math.pow(f32, 10.0, mel / 2595.0) - 1.0);
}

fn looksLikeMp3Header(first: u8, second: u8) bool {
    if (first != 0xFF) return false;
    if ((second & 0xE0) != 0xE0) return false;
    if (((second >> 1) & 0x3) == 0x0) return false;
    return true;
}

fn looksLikeAdtsHeader(first: u8, second: u8) bool {
    return first == 0xFF and (second & 0xF6) == 0xF0;
}

fn detectIsoBmffAudioFormat(audio_bytes: []const u8) ?EncodedFormat {
    if (audio_bytes.len < 12) return null;
    if (!std.mem.eql(u8, audio_bytes[4..8], "ftyp")) return null;
    const ftyp_size = std.mem.readInt(u32, audio_bytes[0..4], .big);
    if (ftyp_size < 16) return null;
    const ftyp_end = @min(audio_bytes.len, @as(usize, ftyp_size));

    if (isKnownAudioMp4Brand(audio_bytes[8..12])) return .mp4;

    var offset: usize = 16;
    while (offset + 4 <= ftyp_end) : (offset += 4) {
        if (isKnownAudioMp4Brand(audio_bytes[offset .. offset + 4])) return .mp4;
    }

    return null;
}

fn isKnownAudioMp4Brand(brand: []const u8) bool {
    return std.mem.eql(u8, brand, "M4A ") or
        std.mem.eql(u8, brand, "isom") or
        std.mem.eql(u8, brand, "iso2") or
        std.mem.eql(u8, brand, "mp41") or
        std.mem.eql(u8, brand, "mp42") or
        std.mem.eql(u8, brand, "M4B ") or
        std.mem.eql(u8, brand, "M4P ") or
        std.mem.eql(u8, brand, "qt  ");
}

fn normalizeMime(mime: []const u8) []const u8 {
    const end = std.mem.indexOfScalar(u8, mime, ';') orelse mime.len;
    return std.mem.trim(u8, mime[0..end], " \t\r\n");
}

fn basename(path: []const u8) []const u8 {
    const slash = std.mem.lastIndexOfAny(u8, path, "/\\") orelse return path;
    return path[slash + 1 ..];
}

fn asciiEqlIgnoreCase(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    for (a, b) |lhs, rhs| {
        if (std.ascii.toLower(lhs) != std.ascii.toLower(rhs)) return false;
    }
    return true;
}

const CodecCase = conformance.CodecCase(EncodedFormat);
const DecodeButNotClaimedCase = conformance.DecodeButNotClaimedCase(EncodedFormat, DecodeOptions);
const UnsupportedCodecCase = conformance.UnsupportedCodecCase(EncodedFormat, DecodeOptions);
const Mp4DemuxCase = conformance.DemuxCase(mp4.Codec);
const CafDemuxCase = conformance.DemuxCase(caf.Codec);
const AacToolCorpusCase = struct {
    name: []const u8,
    bytes: []const u8,
    expected_sample_rate: u32,
    expected_channels: u8,
};

const checked_in_additional_codec_cases: [63]CodecCase = conformance.buildCheckedInCodecCases(EncodedFormat, .{
    .tone_aac_bytes = tone_aac_bytes,
    .tone_aac_44k_mono_bytes = tone_aac_44k_mono_bytes,
    .transient_aac_44k_pns_bytes = transient_aac_44k_pns_bytes,
    .transient_aac_44k_pns_reference_bytes = transient_aac_44k_pns_reference_bytes,
    .noise_aac_44k_tns_gain_reference_bytes = noise_aac_44k_tns_gain_reference_bytes,
    .noise_stereo_aac_44k_tns_reference_bytes = noise_stereo_aac_44k_tns_reference_bytes,
    .transient_aac_44k_short_reference_bytes = transient_aac_44k_short_reference_bytes,
    .transient_stereo_aac_44k_short_reference_bytes = transient_stereo_aac_44k_short_reference_bytes,
    .transient_m4a_44k_short_reference_bytes = transient_m4a_44k_short_reference_bytes,
    .transient_stereo_m4a_44k_short_reference_bytes = transient_stereo_m4a_44k_short_reference_bytes,
    .transient_mp4_44k_short_reference_bytes = transient_mp4_44k_short_reference_bytes,
    .transient_stereo_mp4_44k_short_reference_bytes = transient_stereo_mp4_44k_short_reference_bytes,
    .noise_aac_44k_tns_gain_bytes = noise_aac_44k_tns_gain_bytes,
    .noise_stereo_aac_44k_tns_bytes = noise_stereo_aac_44k_tns_bytes,
    .transient_aac_44k_short_bytes = transient_aac_44k_short_bytes,
    .transient_stereo_aac_44k_short_bytes = transient_stereo_aac_44k_short_bytes,
    .tone_m4a_bytes = tone_m4a_bytes,
    .tone_sbr_m4a_bytes = tone_sbr_m4a_bytes,
    .tone_m4a_44k_mono_bytes = tone_m4a_44k_mono_bytes,
    .transient_m4a_44k_short_bytes = transient_m4a_44k_short_bytes,
    .transient_stereo_m4a_44k_short_bytes = transient_stereo_m4a_44k_short_bytes,
    .tone_mp4_bytes = tone_mp4_bytes,
    .tone_alac_m4a_bytes = tone_alac_m4a_bytes,
    .tone_alac_mp4_bytes = tone_alac_mp4_bytes,
    .tone_alac_24bit_m4a_bytes = tone_alac_24bit_m4a_bytes,
    .tone_alac_24bit_mp4_bytes = tone_alac_24bit_mp4_bytes,
    .tone_mp4_44k_mono_bytes = tone_mp4_44k_mono_bytes,
    .transient_mp4_44k_short_bytes = transient_mp4_44k_short_bytes,
    .transient_stereo_mp4_44k_short_bytes = transient_stereo_mp4_44k_short_bytes,
    .tone_aiff_bytes = tone_aiff_bytes,
    .tone_caf_bytes = tone_caf_bytes,
    .tone_caf_24bit_bytes = tone_caf_24bit_bytes,
    .tone_ogg_bytes = tone_ogg_bytes,
    .tone_oga_bytes = tone_oga_bytes,
    .tone_opus_bytes = tone_opus_bytes,
    .tone_opus_48k_mono_bytes = tone_opus_48k_mono_bytes,
    .tone_opus_ogg_bytes = tone_opus_ogg_bytes,
    .probe_opus_celt_48k_mono_5ms_bytes = probe_opus_celt_48k_mono_5ms_bytes,
    .probe_opus_celt_48k_mono_120ms_bytes = probe_opus_celt_48k_mono_120ms_bytes,
    .probe_opus_celt_48k_stereo_2p5ms_bytes = probe_opus_celt_48k_stereo_2p5ms_bytes,
    .probe_opus_celt_48k_stereo_40ms_bytes = probe_opus_celt_48k_stereo_40ms_bytes,
    .probe_opus_celt_48k_stereo_60ms_bytes = probe_opus_celt_48k_stereo_60ms_bytes,
    .probe_opus_silk_16k_mono_fec_ogg_bytes = probe_opus_silk_16k_mono_fec_ogg_bytes,
    .probe_opus_silk_16k_mono_fec_10ms_ogg_bytes = probe_opus_silk_16k_mono_fec_10ms_ogg_bytes,
    .probe_opus_silk_16k_mono_fec_40ms_ogg_bytes = probe_opus_silk_16k_mono_fec_40ms_ogg_bytes,
    .probe_opus_silk_16k_mono_fec_60ms_ogg_bytes = probe_opus_silk_16k_mono_fec_60ms_ogg_bytes,
    .probe_opus_silk_16k_mono_10ms_ogg_bytes = probe_opus_silk_16k_mono_10ms_ogg_bytes,
    .probe_opus_silk_16k_mono_60ms_ogg_bytes = probe_opus_silk_16k_mono_60ms_ogg_bytes,
    .probe_opus_silk_16k_mono_ogg_bytes = probe_opus_silk_16k_mono_ogg_bytes,
    .probe_opus_silk_16k_stereo_fec_ogg_bytes = probe_opus_silk_16k_stereo_fec_ogg_bytes,
    .probe_opus_silk_16k_stereo_fec_10ms_ogg_bytes = probe_opus_silk_16k_stereo_fec_10ms_ogg_bytes,
    .probe_opus_silk_16k_stereo_fec_40ms_ogg_bytes = probe_opus_silk_16k_stereo_fec_40ms_ogg_bytes,
    .probe_opus_silk_16k_stereo_fec_60ms_ogg_bytes = probe_opus_silk_16k_stereo_fec_60ms_ogg_bytes,
    .probe_opus_silk_16k_stereo_10ms_ogg_bytes = probe_opus_silk_16k_stereo_10ms_ogg_bytes,
    .probe_opus_silk_16k_stereo_ogg_bytes = probe_opus_silk_16k_stereo_ogg_bytes,
    .probe_opus_silk_16k_stereo_40ms_ogg_bytes = probe_opus_silk_16k_stereo_40ms_ogg_bytes,
    .probe_opus_hybrid_48k_mono_10ms_ogg_bytes = probe_opus_hybrid_48k_mono_10ms_ogg_bytes,
    .probe_opus_hybrid_48k_mono_fec_10ms_ogg_bytes = probe_opus_hybrid_48k_mono_fec_10ms_ogg_bytes,
    .probe_opus_hybrid_48k_mono_fec_ogg_bytes = probe_opus_hybrid_48k_mono_fec_ogg_bytes,
    .probe_opus_hybrid_48k_mono_ogg_bytes = probe_opus_hybrid_48k_mono_ogg_bytes,
    .probe_opus_hybrid_48k_stereo_10ms_ogg_bytes = probe_opus_hybrid_48k_stereo_10ms_ogg_bytes,
    .probe_opus_hybrid_48k_stereo_fec_10ms_ogg_bytes = probe_opus_hybrid_48k_stereo_fec_10ms_ogg_bytes,
    .probe_opus_hybrid_48k_stereo_fec_ogg_bytes = probe_opus_hybrid_48k_stereo_fec_ogg_bytes,
    .probe_opus_hybrid_48k_stereo_ogg_bytes = probe_opus_hybrid_48k_stereo_ogg_bytes,
    .tone_flac_bytes = tone_flac_bytes,
    .tone_flac_24bit_bytes = tone_flac_24bit_bytes,
    .tone_flac_ogg_bytes = tone_flac_ogg_bytes,
});

const checked_in_decode_but_not_claimed_cases: [0]DecodeButNotClaimedCase = .{};

const checked_in_unsupported_codec_cases: [1]UnsupportedCodecCase = conformance.buildCheckedInUnsupportedCodecCases(EncodedFormat, DecodeOptions, .{
    .unknown_audio_bytes = unknown_audio_bytes[0..],
});

const checked_in_mp4_demux_cases: [12]Mp4DemuxCase = conformance.buildCheckedInMp4DemuxCases(mp4.Codec, .{
    .tone_m4a_bytes = tone_m4a_bytes,
    .tone_m4a_44k_mono_bytes = tone_m4a_44k_mono_bytes,
    .transient_m4a_44k_short_bytes = transient_m4a_44k_short_bytes,
    .transient_stereo_m4a_44k_short_bytes = transient_stereo_m4a_44k_short_bytes,
    .tone_mp4_bytes = tone_mp4_bytes,
    .tone_mp4_44k_mono_bytes = tone_mp4_44k_mono_bytes,
    .transient_mp4_44k_short_bytes = transient_mp4_44k_short_bytes,
    .transient_stereo_mp4_44k_short_bytes = transient_stereo_mp4_44k_short_bytes,
    .tone_alac_m4a_bytes = tone_alac_m4a_bytes,
    .tone_alac_24bit_m4a_bytes = tone_alac_24bit_m4a_bytes,
    .tone_alac_mp4_bytes = tone_alac_mp4_bytes,
    .tone_alac_24bit_mp4_bytes = tone_alac_24bit_mp4_bytes,
});

const checked_in_caf_demux_cases: [2]CafDemuxCase = conformance.buildCheckedInCafDemuxCases(caf.Codec, .{
    .tone_caf_bytes = tone_caf_bytes,
    .tone_caf_24bit_bytes = tone_caf_24bit_bytes,
});

const checked_in_real_aac_tool_corpus_cases = [_]AacToolCorpusCase{
    .{
        .name = "transient-mono-44k-pns.aac",
        .bytes = transient_aac_44k_pns_bytes,
        .expected_sample_rate = 44100,
        .expected_channels = 1,
    },
    .{
        .name = "noise-mono-44k-tns-gain.aac",
        .bytes = noise_aac_44k_tns_gain_bytes,
        .expected_sample_rate = 44100,
        .expected_channels = 1,
    },
    .{
        .name = "noise-stereo-44k-tns.aac",
        .bytes = noise_stereo_aac_44k_tns_bytes,
        .expected_sample_rate = 44100,
        .expected_channels = 2,
    },
    .{
        .name = "transient-mono-44k-short.aac",
        .bytes = transient_aac_44k_short_bytes,
        .expected_sample_rate = 44100,
        .expected_channels = 1,
    },
    .{
        .name = "transient-stereo-44k-short.aac",
        .bytes = transient_stereo_aac_44k_short_bytes,
        .expected_sample_rate = 44100,
        .expected_channels = 2,
    },
};

const non_mp3_lane_summaries = conformance.buildNonMp3LaneSummaries(
    checked_in_additional_codec_cases.len,
    checked_in_decode_but_not_claimed_cases.len,
    checked_in_unsupported_codec_cases.len,
);

pub const FftPlan = struct {
    n: usize,
    n_freq: usize,
    m: usize,
    use_bluestein: bool,
    mixed400_twiddles: []Complex = &.{},
    /// Power-of-two sizes: every stage's twiddle factors, built by the
    /// recurrence `fftComplex` runs, and the bit-reversed index of each
    /// element. The transform then has no value carried from one butterfly
    /// to the next and returns the same bits.
    stage_twiddles: []Complex = &.{},
    reversal: []u32 = &.{},
    chirp: []Complex,
    kernel_fft: []Complex,
    work: []Complex,

    pub fn init(allocator: std.mem.Allocator, n: usize) !FftPlan {
        // Whisper factors as 16 * 5 * 5, avoiding two 1024-point FFTs.
        if (n == 400) {
            const twiddles = try allocator.alloc(Complex, n);
            errdefer allocator.free(twiddles);
            const work = try allocator.alloc(Complex, n);
            for (twiddles, 0..) |*value, k| {
                const angle = -2 * std.math.pi * @as(f64, @floatFromInt(k)) / 400;
                value.* = .{ .re = @cos(angle), .im = @sin(angle) };
            }
            return .{ .n = n, .n_freq = 201, .m = n, .use_bluestein = false, .mixed400_twiddles = twiddles, .chirp = &.{}, .kernel_fft = &.{}, .work = work };
        }
        if (std.math.isPowerOfTwo(n)) {
            const work = try allocator.alloc(Complex, n);
            errdefer allocator.free(work);
            const stage_twiddles = try allocator.alloc(Complex, n - 1);
            errdefer allocator.free(stage_twiddles);
            const reversal = try allocator.alloc(u32, n);
            errdefer allocator.free(reversal);
            fillForwardTables(stage_twiddles, reversal);
            return .{
                .n = n,
                .n_freq = n / 2 + 1,
                .m = n,
                .use_bluestein = false,
                .stage_twiddles = stage_twiddles,
                .reversal = reversal,
                .chirp = &.{},
                .kernel_fft = &.{},
                .work = work,
            };
        }

        const m = nextPowerOfTwo(2 * n - 1);
        const chirp = try allocator.alloc(Complex, n);
        errdefer allocator.free(chirp);
        const kernel_fft = try allocator.alloc(Complex, m);
        errdefer allocator.free(kernel_fft);
        const work = try allocator.alloc(Complex, m);
        errdefer allocator.free(work);

        @memset(kernel_fft, .{ .re = 0, .im = 0 });
        for (0..n) |i| {
            const angle = std.math.pi * @as(f64, @floatFromInt((i * i) % (2 * n))) / @as(f64, @floatFromInt(n));
            const cosine = @cos(angle);
            const sine = @sin(angle);
            chirp[i] = .{ .re = cosine, .im = -sine };

            kernel_fft[i] = .{ .re = cosine, .im = sine };
            if (i != 0) {
                kernel_fft[m - i] = .{ .re = cosine, .im = sine };
            }
        }

        try fftComplex(kernel_fft, false);
        return .{
            .n = n,
            .n_freq = n / 2 + 1,
            .m = m,
            .use_bluestein = true,
            .chirp = chirp,
            .kernel_fft = kernel_fft,
            .work = work,
        };
    }

    pub fn deinit(self: *FftPlan, allocator: std.mem.Allocator) void {
        allocator.free(self.mixed400_twiddles);
        allocator.free(self.stage_twiddles);
        allocator.free(self.reversal);
        allocator.free(self.chirp);
        allocator.free(self.kernel_fft);
        allocator.free(self.work);
    }

    pub fn powerSpectrumWindowed(
        self: *FftPlan,
        frame: []const f32,
        window: []const f32,
        out: []f32,
    ) !void {
        std.debug.assert(frame.len == self.n);
        std.debug.assert(window.len == self.n);
        std.debug.assert(out.len >= self.n_freq);

        if (self.mixed400_twiddles.len != 0) {
            try self.powerSpectrum400(frame, window, out);
            return;
        }
        @memset(self.work, .{ .re = 0, .im = 0 });
        if (!self.use_bluestein) {
            for (0..self.n) |i| {
                self.work[i] = .{ .re = @as(f64, @floatCast(frame[i] * window[i])), .im = 0 };
            }
            fftForwardTabled(self.work, self.stage_twiddles, self.reversal);
            for (0..self.n_freq) |k| {
                const spectrum = self.work[k];
                out[k] = @floatCast(spectrum.re * spectrum.re + spectrum.im * spectrum.im);
            }
            return;
        }

        for (0..self.n) |i| {
            const value: f64 = @floatCast(frame[i] * window[i]);
            self.work[i] = .{
                .re = value * self.chirp[i].re,
                .im = value * self.chirp[i].im,
            };
        }

        try fftComplex(self.work, false);
        for (0..self.m) |i| {
            self.work[i] = complexMul(self.work[i], self.kernel_fft[i]);
        }
        try fftComplex(self.work, true);

        for (0..self.n_freq) |k| {
            const spectrum = complexMul(self.work[k], self.chirp[k]);
            out[k] = @floatCast(spectrum.re * spectrum.re + spectrum.im * spectrum.im);
        }
    }
    fn powerSpectrum400(self: *FftPlan, frame: []const f32, window: []const f32, out: []f32) !void {
        const tw = self.mixed400_twiddles;
        for (0..25) |r| {
            var values: [16]Complex = undefined;
            for (&values, 0..) |*value, j| value.* = .{ .re = @floatCast(frame[j * 25 + r] * window[j * 25 + r]), .im = 0 };
            try fftComplex(&values, false);
            for (values, 0..) |value, p| self.work[p * 25 + r] = complexMul(value, tw[r * p]);
        }
        for (0..16) |p| {
            var intermediate: [25]Complex = undefined;
            for (0..5) |r| {
                var values: [5]Complex = undefined;
                for (&values, 0..) |*value, j| value.* = self.work[p * 25 + j * 5 + r];
                fftFive(&values);
                for (values, 0..) |value, q| intermediate[q * 5 + r] = complexMul(value, tw[16 * q * r]);
            }
            for (0..5) |q| {
                var values: [5]Complex = intermediate[q * 5 ..][0..5].*;
                fftFive(&values);
                for (values, 0..) |value, j| {
                    const k = p + 16 * (q + 5 * j);
                    if (k < self.n_freq) out[k] = @floatCast(value.re * value.re + value.im * value.im);
                }
            }
        }
    }
};

fn complexScale(value: Complex, scale: f64) Complex {
    return .{ .re = value.re * scale, .im = value.im * scale };
}

fn fftFive(values: *[5]Complex) void {
    const a = complexAdd(values[1], values[4]);
    const b = complexAdd(values[2], values[3]);
    const c = complexSub(values[1], values[4]);
    const d = complexSub(values[2], values[3]);
    const c1 = 0.3090169943749474241;
    const c2 = -0.8090169943749474241;
    const s1 = 0.9510565162951535721;
    const s2 = 0.5877852522924731292;
    const t0 = complexAdd(values[0], complexAdd(complexScale(a, c1), complexScale(b, c2)));
    const t1 = complexAdd(values[0], complexAdd(complexScale(a, c2), complexScale(b, c1)));
    const odd_first = complexAdd(complexScale(c, s1), complexScale(d, s2));
    const odd_second = complexSub(complexScale(c, s2), complexScale(d, s1));
    values[0] = complexAdd(values[0], complexAdd(a, b));
    values[1] = complexAdd(t0, .{ .re = odd_first.im, .im = -odd_first.re });
    values[4] = complexSub(t0, .{ .re = odd_first.im, .im = -odd_first.re });
    values[2] = complexAdd(t1, .{ .re = odd_second.im, .im = -odd_second.re });
    values[3] = complexSub(t1, .{ .re = odd_second.im, .im = -odd_second.re });
}

/// The forward transform's tables for `reversal.len` points (a power of
/// two): stage `len` keeps its `len / 2` factors after those of the shorter
/// stages, each the product `fftComplex` reaches at that butterfly.
fn fillForwardTables(stage_twiddles: []Complex, reversal: []u32) void {
    const n = reversal.len;
    var j: usize = 0;
    reversal[0] = 0;
    for (1..n) |i| {
        var bit = n >> 1;
        while (j & bit != 0) : (bit >>= 1) {
            j ^= bit;
        }
        j ^= bit;
        reversal[i] = @intCast(j);
    }
    var len: usize = 2;
    while (len <= n) : (len <<= 1) {
        const half = len >> 1;
        const angle_step = -1.0 * (2.0 * std.math.pi / @as(f64, @floatFromInt(len)));
        const wlen = Complex{ .re = @cos(angle_step), .im = @sin(angle_step) };
        var w = Complex{ .re = 1.0, .im = 0.0 };
        for (stage_twiddles[half - 1 ..][0..half]) |*factor| {
            factor.* = w;
            w = complexMul(w, wlen);
        }
    }
}

/// `fftComplex(values, false)` reading its factors and swaps from
/// `fillForwardTables`: the same operations on the same values.
fn fftForwardTabled(values: []Complex, stage_twiddles: []const Complex, reversal: []const u32) void {
    for (reversal, 0..) |j, i| {
        if (i < j) std.mem.swap(Complex, &values[i], &values[j]);
    }
    var len: usize = 2;
    while (len <= values.len) : (len <<= 1) {
        const half = len >> 1;
        const factors = stage_twiddles[half - 1 ..][0..half];
        var start: usize = 0;
        while (start < values.len) : (start += len) {
            for (factors, values[start..][0..half], values[start + half ..][0..half]) |w, *low, *high| {
                const u = low.*;
                const v = complexMul(high.*, w);
                low.* = complexAdd(u, v);
                high.* = complexSub(u, v);
            }
        }
    }
}

test "tabled forward transform returns the recurrence's bits" {
    const a = std.testing.allocator;
    for ([_]usize{ 1, 2, 8, 512, 1024 }) |n| {
        const expected = try a.alloc(Complex, n);
        defer a.free(expected);
        const actual = try a.alloc(Complex, n);
        defer a.free(actual);
        for (expected, actual, 0..) |*left, *right, i| {
            const x: f64 = @floatFromInt(i);
            left.* = .{ .re = @sin(x * 0.737) * 1.3 + @cos(x * 0.011), .im = @cos(x * 0.291) * 0.7 };
            right.* = left.*;
        }
        try fftComplex(expected, false);
        const stage_twiddles = try a.alloc(Complex, n - 1);
        defer a.free(stage_twiddles);
        const reversal = try a.alloc(u32, n);
        defer a.free(reversal);
        fillForwardTables(stage_twiddles, reversal);
        fftForwardTabled(actual, stage_twiddles, reversal);
        for (expected, actual) |left, right| {
            try std.testing.expectEqual(@as(u64, @bitCast(left.re)), @as(u64, @bitCast(right.re)));
            try std.testing.expectEqual(@as(u64, @bitCast(left.im)), @as(u64, @bitCast(right.im)));
        }
    }
}

fn fftComplex(values: []Complex, inverse: bool) !void {
    if (values.len == 0) return;
    if (!std.math.isPowerOfTwo(values.len)) return error.InvalidDimensions;

    var j: usize = 0;
    for (1..values.len) |i| {
        var bit = values.len >> 1;
        while (j & bit != 0) : (bit >>= 1) {
            j ^= bit;
        }
        j ^= bit;
        if (i < j) std.mem.swap(Complex, &values[i], &values[j]);
    }

    var len: usize = 2;
    while (len <= values.len) : (len <<= 1) {
        const half = len >> 1;
        const sign: f64 = if (inverse) 1.0 else -1.0;
        const angle_step = sign * (2.0 * std.math.pi / @as(f64, @floatFromInt(len)));
        const wlen = Complex{ .re = @cos(angle_step), .im = @sin(angle_step) };

        var start: usize = 0;
        while (start < values.len) : (start += len) {
            var w = Complex{ .re = 1.0, .im = 0.0 };
            for (0..half) |i| {
                const u = values[start + i];
                const v = complexMul(values[start + i + half], w);
                values[start + i] = complexAdd(u, v);
                values[start + i + half] = complexSub(u, v);
                w = complexMul(w, wlen);
            }
        }
    }

    if (inverse) {
        const scale = @as(f64, @floatFromInt(values.len));
        for (values) |*value| {
            value.re /= scale;
            value.im /= scale;
        }
    }
}

fn complexAdd(a: Complex, b: Complex) Complex {
    return .{ .re = a.re + b.re, .im = a.im + b.im };
}

fn complexSub(a: Complex, b: Complex) Complex {
    return .{ .re = a.re - b.re, .im = a.im - b.im };
}

fn complexMul(a: Complex, b: Complex) Complex {
    return .{
        .re = a.re * b.re - a.im * b.im,
        .im = a.re * b.im + a.im * b.re,
    };
}

fn nextPowerOfTwo(value: usize) usize {
    var out: usize = 1;
    while (out < value) : (out <<= 1) {}
    return out;
}

fn naivePowerSpectrumWindowed(
    frame: []const f32,
    window: []const f32,
    out: []f32,
) void {
    const n_fft = frame.len;
    const n_freq = n_fft / 2 + 1;
    std.debug.assert(window.len == n_fft);
    std.debug.assert(out.len >= n_freq);

    for (0..n_freq) |k| {
        var re: f32 = 0;
        var im: f32 = 0;
        const k_f = @as(f32, @floatFromInt(k));
        for (0..n_fft) |n| {
            const val = frame[n] * window[n];
            const angle = -2.0 * std.math.pi * k_f * @as(f32, @floatFromInt(n)) / @as(f32, @floatFromInt(n_fft));
            re += val * @cos(angle);
            im += val * @sin(angle);
        }
        out[k] = re * re + im * im;
    }
}

fn dotProductSimd(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);

    var acc: F32xN = @splat(0.0);
    var i: usize = 0;
    while (i + VEC_LEN <= a.len) : (i += VEC_LEN) {
        const av: F32xN = a[i..][0..VEC_LEN].*;
        const bv: F32xN = b[i..][0..VEC_LEN].*;
        acc += av * bv;
    }

    var sum = @reduce(.Add, acc);
    while (i < a.len) : (i += 1) {
        sum += a[i] * b[i];
    }
    return sum;
}

fn maxValueSimd(values: []const f32) f32 {
    std.debug.assert(values.len != 0);

    if (values.len < VEC_LEN) {
        var scalar_max = values[0];
        for (values[1..]) |value| {
            if (value > scalar_max) scalar_max = value;
        }
        return scalar_max;
    }

    var i: usize = 0;
    var acc: F32xN = values[0..VEC_LEN].*;
    i = VEC_LEN;
    while (i + VEC_LEN <= values.len) : (i += VEC_LEN) {
        const vv: F32xN = values[i..][0..VEC_LEN].*;
        acc = @max(acc, vv);
    }

    var max_val = @reduce(.Max, acc);
    while (i < values.len) : (i += 1) {
        if (values[i] > max_val) max_val = values[i];
    }
    return max_val;
}

fn clampScaleWhisper(values: []f32, max_val: f32) void {
    const floor_val = max_val - 8.0;
    const offset_val: f32 = -4.0;
    const floor_vec: F32xN = @splat(floor_val);
    const offset_vec: F32xN = @splat(offset_val);
    const scale_vec: F32xN = @splat(0.25);

    var i: usize = 0;
    while (i + VEC_LEN <= values.len) : (i += VEC_LEN) {
        var vv: F32xN = values[i..][0..VEC_LEN].*;
        vv = @max(vv, floor_vec);
        vv = (vv - offset_vec) * scale_vec;
        values[i..][0..VEC_LEN].* = vv;
    }

    while (i < values.len) : (i += 1) {
        values[i] = @max(values[i], floor_val);
        values[i] = (values[i] - offset_val) * 0.25;
    }
}

fn downmixStereoToMono(allocator: std.mem.Allocator, samples: []const f32) ![]f32 {
    if ((samples.len & 1) != 0) return error.UnsupportedAudioFormat;

    const frame_count = samples.len / 2;
    const mono = try allocator.alloc(f32, frame_count);
    errdefer allocator.free(mono);

    const half_vec: F32xN = @splat(0.5);
    const even_mask = comptime buildStereoShuffleMask(0);
    const odd_mask = comptime buildStereoShuffleMask(1);

    var src: usize = 0;
    var dst: usize = 0;
    while (src + VEC_LEN * 2 <= samples.len) : ({
        src += VEC_LEN * 2;
        dst += VEC_LEN;
    }) {
        const lo: F32xN = samples[src..][0..VEC_LEN].*;
        const hi: F32xN = samples[src + VEC_LEN ..][0..VEC_LEN].*;
        const left: F32xN = @shuffle(f32, lo, hi, even_mask);
        const right: F32xN = @shuffle(f32, lo, hi, odd_mask);
        mono[dst..][0..VEC_LEN].* = (left + right) * half_vec;
    }

    while (src < samples.len) : ({
        src += 2;
        dst += 1;
    }) {
        mono[dst] = (samples[src] + samples[src + 1]) * 0.5;
    }

    return mono;
}

fn buildStereoShuffleMask(comptime offset: comptime_int) @Vector(VEC_LEN, i32) {
    var mask: [VEC_LEN]i32 = undefined;
    inline for (0..VEC_LEN) |i| {
        const raw_index = i * 2 + offset;
        mask[i] = if (raw_index < VEC_LEN)
            @intCast(raw_index)
        else
            -@as(i32, @intCast(raw_index - VEC_LEN + 1));
    }
    return mask;
}

test "resample identity" {
    const samples = [_]f32{ 0.0, 0.5, 1.0, 0.5 };
    const out = try resample(std.testing.allocator, &samples, 16000, 16000);
    defer std.testing.allocator.free(out);
    try std.testing.expectEqual(@as(usize, 4), out.len);
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), out[1], 1e-6);
}

test "copy or resample copies on matching rate" {
    const samples = [_]f32{ 0.25, -0.25 };
    const out = try copyOrResample(std.testing.allocator, &samples, 16000, 16000);
    defer std.testing.allocator.free(out);
    try std.testing.expectEqualSlices(f32, &samples, out);
}

test "resampling rejects empty input and zero rates" {
    const samples = [_]f32{0.0};
    try std.testing.expectError(error.UnsupportedAudioFormat, resample(std.testing.allocator, &.{}, 16_000, 16_000));
    try std.testing.expectError(error.UnsupportedAudioFormat, resample(std.testing.allocator, &samples, 0, 16_000));
    try std.testing.expectError(error.UnsupportedAudioFormat, resample(std.testing.allocator, &samples, 16_000, 0));
    try std.testing.expectError(error.UnsupportedAudioFormat, copyOrResample(std.testing.allocator, &.{}, 16_000, 16_000));
    try std.testing.expectError(error.UnsupportedAudioFormat, copyOrResample(std.testing.allocator, &samples, 0, 16_000));
}

test "detect format recognizes wav and mp3 signatures" {
    try std.testing.expectEqual(EncodedFormat.wav, detectFormat("RIFFxxxxWAVE").?);
    try std.testing.expectEqual(EncodedFormat.wav, detectFormat("RIFXxxxxWAVE").?);
    try std.testing.expectEqual(EncodedFormat.wav, detectFormat("RF64xxxxWAVE").?);
    try std.testing.expectEqual(EncodedFormat.wav, detectFormat("BW64xxxxWAVE").?);
    try std.testing.expectEqual(EncodedFormat.au, detectFormat(synthetic_au_pcm16_bytes[0..]).?);
    try std.testing.expectEqual(EncodedFormat.mp3, detectFormat("ID3abc").?);
    try std.testing.expectEqual(EncodedFormat.mp3, detectFormat(&.{ 0xFF, 0xFB, 0x90, 0x64 }).?);
}

test "detect format recognizes aac ogg opus and flac signatures" {
    const compatible_qt_ftyp = [_]u8{
        0x00, 0x00, 0x00, 0x28, // ftyp size
        'f',  't',  'y',  'p',
        'i',  's',  'o',  'm',
        0x00, 0x00, 0x00, 0x00, // minor version
        'x',  'x',  'x',  'x',
        'x',  'x',  'x',  'x',
        'x',  'x',  'x',  'x',
        'x',  'x',  'x',  'x',
        'q',  't',  ' ',  ' ',
    };

    try std.testing.expectEqual(EncodedFormat.aac, detectFormat(tone_aac_bytes).?);
    try std.testing.expectEqual(EncodedFormat.aac, detectFormat(tone_aac_44k_mono_bytes).?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormat(tone_m4a_bytes).?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormat(tone_mp4_bytes).?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormat(&compatible_qt_ftyp).?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormat(tone_alac_m4a_bytes).?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormat(tone_alac_mp4_bytes).?);
    try std.testing.expectEqual(EncodedFormat.aiff, detectFormat(tone_aiff_bytes).?);
    try std.testing.expectEqual(EncodedFormat.caf, detectFormat(tone_caf_bytes).?);
    try std.testing.expectEqual(EncodedFormat.ogg, detectFormat(tone_ogg_bytes).?);
    try std.testing.expectEqual(EncodedFormat.ogg, detectFormat(tone_oga_bytes).?);
    try std.testing.expectEqual(EncodedFormat.opus, detectFormat(tone_opus_bytes).?);
    try std.testing.expectEqual(EncodedFormat.opus, detectFormat(tone_opus_48k_mono_bytes).?);
    try std.testing.expectEqual(EncodedFormat.opus, detectFormat(tone_opus_ogg_bytes).?);
    try std.testing.expectEqual(EncodedFormat.flac, detectFormat(tone_flac_bytes).?);
    try std.testing.expectEqual(EncodedFormat.flac, detectFormat(tone_flac_24bit_bytes).?);
    try std.testing.expectEqual(EncodedFormat.ogg, detectFormat(tone_flac_ogg_bytes).?);

    const webm_magic = [_]u8{ 0x1A, 0x45, 0xDF, 0xA3, 0x00, 0x00, 0x00, 0x00 };
    try std.testing.expectEqual(EncodedFormat.webm, detectFormat(&webm_magic).?);
}

test "detect format from mime covers common audio media types" {
    try std.testing.expectEqual(EncodedFormat.wav, detectFormatFromMime("audio/wav").?);
    try std.testing.expectEqual(EncodedFormat.mp3, detectFormatFromMime("audio/mpeg").?);
    try std.testing.expectEqual(EncodedFormat.aac, detectFormatFromMime("audio/aac").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromMime("audio/mp4; codecs=mp4a.40.2").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromMime("application/mp4").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromMime("audio/quicktime").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromMime("video/quicktime").?);
    try std.testing.expectEqual(EncodedFormat.aiff, detectFormatFromMime("audio/aiff").?);
    try std.testing.expectEqual(EncodedFormat.caf, detectFormatFromMime("audio/x-caf").?);
    try std.testing.expectEqual(EncodedFormat.au, detectFormatFromMime("audio/basic").?);
    try std.testing.expectEqual(EncodedFormat.au, detectFormatFromMime("audio/x-snd").?);
    try std.testing.expectEqual(EncodedFormat.ogg, detectFormatFromMime("audio/ogg").?);
    try std.testing.expectEqual(EncodedFormat.opus, detectFormatFromMime("audio/ogg; codecs=opus").?);
    try std.testing.expectEqual(EncodedFormat.flac, detectFormatFromMime("audio/flac").?);

    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromMime("audio/webm").?);
    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromMime("video/webm").?);
    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromMime("audio/x-matroska").?);
    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromMime("video/x-matroska").?);
    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromMime("video/matroska").?);
}

test "compatibility helpers follow supported formats for mime and filename" {
    try std.testing.expect(canDecodeMime("audio/wav"));
    try std.testing.expect(canDecodeMime("audio/basic"));
    try std.testing.expect(canDecodeMime("audio/mpeg") == mp3.enabled());
    try std.testing.expect(canDecodeMime("audio/aac"));
    try std.testing.expect(canDecodeMime("audio/mp4"));
    try std.testing.expect(canDecodeMime("audio/aiff"));
    try std.testing.expect(canDecodeMime("audio/caf"));
    try std.testing.expect(canDecodeMime("audio/flac"));
    try std.testing.expect(canDecodeMime("audio/webm"));
    try std.testing.expect(!canDecodeMime("audio/unknown"));

    try std.testing.expect(canDecodeFilename("clip.wav"));
    try std.testing.expect(canDecodeFilename("clip.au"));
    try std.testing.expect(canDecodeFilename("clip.snd"));
    try std.testing.expect(canDecodeFilename("clip.mp3") == mp3.enabled());
    try std.testing.expect(canDecodeFilename("clip.aac"));
    try std.testing.expect(canDecodeFilename("clip.m4a"));
    try std.testing.expect(canDecodeFilename("clip.m4b"));
    try std.testing.expect(canDecodeFilename("clip.mov"));
    try std.testing.expect(canDecodeFilename("clip.aiff"));
    try std.testing.expect(canDecodeFilename("clip.caf"));
    try std.testing.expect(canDecodeFilename("clip.flac"));
    try std.testing.expect(canDecodeFilename("clip.webm"));
    try std.testing.expect(canDecodeFilename("clip.mkv"));
    try std.testing.expect(canDecodeFilename("clip.mka"));
    try std.testing.expect(!canDecodeFilename("clip.bin"));
}

test "canDecodeWithOptions tracks direct and hinted compatibility" {
    try std.testing.expect(canDecodeWithOptions(tone_wav_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_aac_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(transient_aac_44k_short_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(transient_stereo_aac_44k_short_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_m4a_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_m4a_44k_mono_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(transient_mp4_44k_short_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(transient_stereo_m4a_44k_short_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(transient_stereo_mp4_44k_short_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_mp4_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_sbr_m4a_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_alac_m4a_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_alac_mp4_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_mp4_44k_mono_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_aiff_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_caf_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_flac_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_flac_24bit_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(tone_flac_ogg_bytes, .{}));
    try std.testing.expect(canDecodeWithOptions(synthetic_au_pcm16_bytes[0..], .{}));
    try std.testing.expect(canDecodeWithOptions(synthetic_caf_lpcm_pcm16_bytes[0..], .{}));
    try std.testing.expect(canDecodeWithOptions(unknown_audio_bytes[0..], .{ .format_hint = .flac }));
}

test "detect format from filename covers common audio extensions" {
    try std.testing.expectEqual(EncodedFormat.wav, detectFormatFromFilename("clip.wav").?);
    try std.testing.expectEqual(EncodedFormat.mp3, detectFormatFromFilename("/tmp/clip.MP3").?);
    try std.testing.expectEqual(EncodedFormat.aac, detectFormatFromFilename("clip.aac").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromFilename("nested/clip.m4a").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromFilename("nested/clip.m4b").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromFilename("nested/clip.mp4").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromFilename("nested/clip.mov").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromFilename("nested/clip.qt").?);
    try std.testing.expectEqual(EncodedFormat.aiff, detectFormatFromFilename("clip.aifc").?);
    try std.testing.expectEqual(EncodedFormat.caf, detectFormatFromFilename("clip.caf").?);
    try std.testing.expectEqual(EncodedFormat.au, detectFormatFromFilename("clip.au").?);
    try std.testing.expectEqual(EncodedFormat.au, detectFormatFromFilename("clip.snd").?);
    try std.testing.expectEqual(EncodedFormat.ogg, detectFormatFromFilename("clip.oga").?);
    try std.testing.expectEqual(EncodedFormat.opus, detectFormatFromFilename("clip.opus").?);
    try std.testing.expectEqual(EncodedFormat.flac, detectFormatFromFilename("clip.flac").?);
    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromFilename("clip.webm").?);
    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromFilename("clip.mkv").?);
    try std.testing.expectEqual(EncodedFormat.webm, detectFormatFromFilename("clip.mka").?);
}

test "file name hint overrides ambiguous sync-word sniffing for flac" {
    const ambiguous_sync = [_]u8{ 0xff, 0xf8, 0x00, 0x00 };
    // Those bytes are a valid ADTS sync word, and their layer bits are the
    // reserved value no MPEG audio frame can carry, so sniffing alone lands on
    // aac. The file name is what says this is a raw flac frame.
    try std.testing.expectEqual(EncodedFormat.aac, detectFormat(ambiguous_sync[0..]).?);
    try std.testing.expectEqual(EncodedFormat.flac, detectFormatWithOptions(ambiguous_sync[0..], .{
        .file_name_hint = "raw-frame.flac",
    }).?);
}

test "hinted MP3 with leading padding keeps inspection and bounded decoding consistent" {
    const bytes = "\x00" ++ tone_mp3_bytes;
    try std.testing.expectEqual(@as(?EncodedFormat, null), detectFormat(bytes));
    const hints = [_]DecodeOptions{
        .{ .format_hint = .mp3 },
        .{ .mime_hint = "audio/mpeg" },
        .{ .file_name_hint = "padded.mp3" },
    };
    for (hints) |options| {
        try std.testing.expectEqual(EncodedFormat.mp3, detectFormatWithOptions(bytes, options).?);
        var decoded = try decodeBounded(std.testing.allocator, bytes, options, default_decode_working_bytes);
        defer decoded.deinit();
        try std.testing.expect(decoded.samples.len > 0);
    }
}

test "decode dispatch handles wav fixture" {
    try std.testing.expect(canDecodeFormat(.wav));
    try std.testing.expect(canDecodeFormat(.aac));
    try std.testing.expect(canDecodeFormat(.mp4));
    try std.testing.expect(canDecodeFormat(.aiff));
    try std.testing.expect(canDecodeFormat(.caf));
    try std.testing.expect(canDecodeFormat(.au));
    try std.testing.expectEqual(EncodedFormat.wav, detectFormat(tone_wav_bytes).?);

    var decoded = try decode(std.testing.allocator, tone_wav_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(usize, 16000), decoded.samples.len);
}

test "decode memory limiter accounts allocation resize remap and free" {
    var backing_bytes: [32]u8 = undefined;
    var backing = std.heap.FixedBufferAllocator.init(&backing_bytes);
    var limiter = DecodeMemoryLimiter.init(backing.allocator(), 16);
    const allocator = limiter.allocator();

    var memory = try allocator.alloc(u8, 4);
    try std.testing.expectEqual(@as(usize, 4), limiter.live_bytes);
    memory = allocator.remap(memory, 8) orelse return error.UnexpectedRemapFailure;
    try std.testing.expectEqual(@as(usize, 8), limiter.live_bytes);
    try std.testing.expect(allocator.resize(memory, 12));
    memory = memory.ptr[0..12];
    try std.testing.expectEqual(@as(usize, 12), limiter.live_bytes);
    try std.testing.expect(!allocator.resize(memory, 17));
    try std.testing.expect(limiter.limit_exceeded);
    try std.testing.expectEqual(@as(usize, 12), limiter.live_bytes);
    try std.testing.expect(allocator.resize(memory, 6));
    memory = memory.ptr[0..6];
    try std.testing.expectEqual(@as(usize, 6), limiter.live_bytes);
    allocator.free(memory);
    try std.testing.expectEqual(@as(usize, 0), limiter.live_bytes);

    var small_backing_bytes: [4]u8 = undefined;
    var small_backing = std.heap.FixedBufferAllocator.init(&small_backing_bytes);
    var parent_limited = DecodeMemoryLimiter.init(small_backing.allocator(), 16);
    try std.testing.expectError(error.OutOfMemory, parent_limited.allocator().alloc(u8, 5));
    try std.testing.expect(!parent_limited.limit_exceeded);
}

test "decodeBounded returns parent-owned mono and rejects decoder metadata expansion" {
    const mono_bytes = 16000 * @sizeOf(f32);
    var decoded = try decodeBounded(std.testing.allocator, tone_wav_bytes, .{}, 2 * mono_bytes);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(usize, 16000), decoded.samples.len);

    try std.testing.expectError(
        error.AudioTooLarge,
        decodeBounded(std.testing.allocator, tone_wav_bytes, .{}, 2 * mono_bytes - 1),
    );

    // A tiny CAF packet table can claim an arbitrarily large packet count.
    // The bounded decoder rejects the metadata-driven allocation before it
    // reaches the backing allocator or reads the absent packet sizes.
    const oversized_caf_packet_table = [_]u8{
        'c',  'a',  'f',  'f',  0x00, 0x01, 0x00, 0x00,
        'p',  'a',  'k',  't',  0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x18, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
    };
    try std.testing.expectError(
        error.AudioTooLarge,
        decodeBounded(std.testing.allocator, &oversized_caf_packet_table, .{ .format_hint = .caf }, 128),
    );
}

test "decodeInterleaved handles wav stereo round-trip" {
    const wav_bytes = try wav.encodeInterleaved(std.testing.allocator, &.{ 1.0, -1.0, 0.5, -0.5 }, 2, .{
        .audio_format = 1,
        .sample_rate = 8000,
        .bits_per_sample = 16,
    });
    defer std.testing.allocator.free(wav_bytes);

    var decoded = try decodeInterleaved(std.testing.allocator, wav_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 8000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expectEqual(@as(usize, 4), decoded.samples.len);
}

test "decodeInterleaved handles wav common pcm formats" {
    const formats = [_]wav.Format{
        .{ .audio_format = 1, .sample_rate = 8000, .bits_per_sample = 8 },
        .{ .audio_format = 1, .sample_rate = 8000, .bits_per_sample = 16 },
        .{ .audio_format = 1, .sample_rate = 8000, .bits_per_sample = 24 },
        .{ .audio_format = 1, .sample_rate = 8000, .bits_per_sample = 32 },
        .{ .audio_format = 1, .sample_rate = 8000, .bits_per_sample = 64 },
        .{ .audio_format = 3, .sample_rate = 8000, .bits_per_sample = 32 },
        .{ .audio_format = 3, .sample_rate = 8000, .bits_per_sample = 64 },
    };

    for (formats) |format| {
        const wav_bytes = try wav.encodeInterleaved(std.testing.allocator, &.{ 1.0, -1.0, 0.5, -0.5 }, 2, format);
        defer std.testing.allocator.free(wav_bytes);

        var decoded = try decodeInterleaved(std.testing.allocator, wav_bytes, .{});
        defer decoded.deinit();

        try std.testing.expectEqual(@as(u8, 2), decoded.channels);
        try std.testing.expectEqual(@as(usize, 4), decoded.samples.len);
        try std.testing.expectApproxEqAbs(@as(f32, 1.0), decoded.samples[0], 0.01);
        try std.testing.expectApproxEqAbs(@as(f32, -1.0), decoded.samples[1], 0.01);
        try std.testing.expectApproxEqAbs(@as(f32, 0.5), decoded.samples[2], 0.01);
        try std.testing.expectApproxEqAbs(@as(f32, -0.5), decoded.samples[3], 0.01);
    }
}

test "decodeInterleaved handles checked-in aiff pcm16 fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_aiff_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expectEqual(@as(usize, 16000 * 2), decoded.samples.len);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), decoded.samples[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.015197754), decoded.samples[2], 1e-5);
}

test "decodeInterleaved handles checked-in flac fixtures" {
    inline for ([_]struct { bytes: []const u8, bits_per_sample: u8 }{
        .{ .bytes = tone_flac_bytes, .bits_per_sample = 16 },
        .{ .bytes = tone_flac_24bit_bytes, .bits_per_sample = 24 },
    }) |case| {
        var decoded = try decodeInterleaved(std.testing.allocator, case.bytes, .{});
        defer decoded.deinit();

        try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
        try std.testing.expectEqual(@as(u8, 2), decoded.channels);
        try std.testing.expectEqual(@as(usize, 16000 * 2), decoded.samples.len);
        try std.testing.expectApproxEqAbs(@as(f32, 0.0), decoded.samples[0], 2e-4);
        try std.testing.expectApproxEqAbs(@as(f32, 0.015197754), decoded.samples[2], if (case.bits_per_sample == 24) 2e-4 else 1e-5);
    }
}

test "decodeInterleaved handles checked-in ogg flac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_flac_ogg_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expectEqual(@as(usize, 16000 * 2), decoded.samples.len);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), decoded.samples[0], 2e-4);
    try std.testing.expectApproxEqAbs(@as(f32, 0.015197754), decoded.samples[2], 1e-5);
}

test "decodeInterleaved handles synthetic au pcm16 fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, synthetic_au_pcm16_bytes[0..], .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expectEqual(@as(usize, 2), decoded.samples.len);
    try std.testing.expectApproxEqAbs(@as(f32, -1.0), decoded.samples[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), decoded.samples[1], 1e-6);
}

test "decodeInterleaved handles synthetic caf lpcm pcm16 fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, synthetic_caf_lpcm_pcm16_bytes[0..], .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expectEqual(@as(usize, 2), decoded.samples.len);
    try std.testing.expectApproxEqAbs(@as(f32, -1.0), decoded.samples[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), decoded.samples[1], 1e-6);
}

test "decodeInterleaved normalizes finite PCM range at public boundary" {
    const wav_bytes = try wav.encodeInterleaved(std.testing.allocator, &.{ std.math.inf(f32), -2.0 }, 1, .{
        .audio_format = 3,
        .sample_rate = 8000,
        .bits_per_sample = 32,
    });
    defer std.testing.allocator.free(wav_bytes);

    var decoded = try decodeInterleaved(std.testing.allocator, wav_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(f32, 0.0), decoded.samples[0]);
    try std.testing.expectEqual(@as(f32, -1.0), decoded.samples[1]);
}

test "mp4 edit-list trim helper removes priming and remainder frames" {
    const samples = try std.testing.allocator.alloc(f32, 10);
    for (samples, 0..) |*sample, i| sample.* = @floatFromInt(i);

    const trimmed = try trimOwnedInterleavedForMp4EditList(std.testing.allocator, samples, 2, 1, 3);
    defer std.testing.allocator.free(trimmed);

    try std.testing.expectEqual(@as(usize, 6), trimmed.len);
    try std.testing.expectEqual(@as(f32, 2), trimmed[0]);
    try std.testing.expectEqual(@as(f32, 7), trimmed[5]);
}

test "decode dispatch handles mp3 fixture" {
    if (!mp3.enabled()) return error.SkipZigTest;

    try std.testing.expect(canDecodeFormat(.mp3));
    try std.testing.expectEqual(EncodedFormat.mp3, detectFormat(tone_mp3_bytes).?);

    var decoded = try decode(std.testing.allocator, tone_mp3_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expect(decoded.samples.len >= 15200);
}

test "decodeInterleaved handles mp3 stereo fixture" {
    if (!mp3.enabled()) return error.SkipZigTest;

    var decoded = try decodeInterleaved(std.testing.allocator, @embedFile("../testdata/mp3-corpus/l3-he_mode.bit"), .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expect(decoded.samples.len >= 147456 * 2);
}

test "checked-in codec corpus decodes and stays close to its reference" {
    var reference = try decode(std.testing.allocator, tone_wav_bytes, .{});
    defer reference.deinit();
    // The stereo fixtures were made from the mono tone with ffmpeg, whose
    // mono-to-stereo matrix places the centre channel at -3 dB in each
    // output channel; the mono downmix of such a fixture is the tone at 1/sqrt(2).
    const stereo_reference = try std.testing.allocator.dupe(f32, reference.samples);
    defer std.testing.allocator.free(stereo_reference);
    for (stereo_reference) |*sample| sample.* *= std.math.sqrt1_2;

    for (checked_in_additional_codec_cases) |case| {
        errdefer std.debug.print("codec corpus case failed: {s}\n", .{case.name});
        try std.testing.expect(canDecodeFormat(case.format));
        try std.testing.expectEqual(case.format, detectFormat(case.bytes).?);

        var interleaved = try decodeInterleaved(std.testing.allocator, case.bytes, .{});
        defer interleaved.deinit();

        try conformance.assertInterleavedShape(
            case.expected_sample_rate,
            case.expected_channels,
            interleaved.samples,
            interleaved.sample_rate,
            interleaved.channels,
        );
        if (case.expect_coherent_stereo) try conformance.assertStereoCoherenceIfExpected(case.expected_channels, interleaved.samples);

        var mono = try decode(std.testing.allocator, case.bytes, .{});
        defer mono.deinit();

        try std.testing.expectEqual(case.expected_sample_rate, mono.sample_rate);
        try std.testing.expect(mono.samples.len >= case.expected_sample_rate * 9 / 10);

        // Fixtures cut from a transient or noise source carry their own
        // ffmpeg reference excerpt; everything else was made from the tone.
        if (case.reference_excerpt_pcm16_mono) |excerpt| {
            const excerpt_samples = try pcm16ToF32Alloc(std.testing.allocator, excerpt);
            defer std.testing.allocator.free(excerpt_samples);
            try conformance.assertReferenceCloseness(
                std.testing.allocator,
                excerpt_samples,
                case.expected_sample_rate,
                mono.samples[0..@min(mono.samples.len, excerpt_samples.len)],
                mono.sample_rate,
                case.min_compared,
                case.min_correlation,
                case.max_mean_abs_error,
                copyOrResample,
                resample,
            );
            continue;
        }

        try conformance.assertReferenceCloseness(
            std.testing.allocator,
            if (case.expected_channels == 2) stereo_reference else reference.samples,
            reference.sample_rate,
            mono.samples,
            mono.sample_rate,
            case.min_compared,
            case.min_correlation,
            case.max_mean_abs_error,
            copyOrResample,
            resample,
        );
    }
}

fn pcm16ToF32Alloc(allocator: std.mem.Allocator, bytes: []const u8) ![]f32 {
    if (bytes.len % 2 != 0) return error.UnsupportedAudioFormat;
    const out = try allocator.alloc(f32, bytes.len / 2);
    for (out, 0..) |*sample, i| {
        const raw: i16 = @bitCast(@as(u16, bytes[2 * i]) | (@as(u16, bytes[2 * i + 1]) << 8));
        sample.* = @as(f32, @floatFromInt(raw)) / 32768.0;
    }
    return out;
}

test "checked-in mono opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, tone_opus_48k_mono_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len > 40_000);
}

test "synthetic webm opus fixture decodes through the public dispatch and the pure-zig no-fallback lane" {
    const allocator = std.testing.allocator;

    var ogg_packets = try ogg.parsePacketsAlloc(allocator, tone_opus_bytes);
    defer ogg_packets.deinit();
    const opus_head = ogg_packets.packets[0].bytes;

    var packets = std.ArrayList([]const u8).empty;
    defer packets.deinit(allocator);
    for (ogg_packets.packets[2..]) |packet| try packets.append(allocator, packet.bytes);

    const file = try webm.buildOpusTestFileAlloc(allocator, opus_head, packets.items);
    defer allocator.free(file);

    try std.testing.expectEqual(EncodedFormat.webm, detectFormat(file).?);

    var dispatched = try decodeInterleaved(allocator, file, .{});
    defer dispatched.deinit();
    var no_fallback = try decodeInterleavedWithoutFallback(allocator, file, .{});
    defer no_fallback.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), dispatched.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), dispatched.channels);
    try std.testing.expect(dispatched.samples.len > 0);
    try std.testing.expectEqualSlices(f32, dispatched.samples, no_fallback.samples);
}

test "checked-in aac fixtures decode on the pure-zig no-fallback lane" {
    const cases = [_]struct {
        bytes: []const u8,
        sample_rate: u32,
        channels: u8,
    }{
        .{ .bytes = tone_aac_bytes, .sample_rate = 16_000, .channels = 2 },
        .{ .bytes = tone_aac_44k_mono_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = transient_aac_44k_pns_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = noise_aac_44k_tns_gain_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = noise_stereo_aac_44k_tns_bytes, .sample_rate = 44_100, .channels = 2 },
        .{ .bytes = transient_aac_44k_short_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = transient_stereo_aac_44k_short_bytes, .sample_rate = 44_100, .channels = 2 },
    };
    for (cases) |case| {
        var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, case.bytes, .{});
        defer zig.deinit();

        try std.testing.expectEqual(case.sample_rate, zig.sample_rate);
        try std.testing.expectEqual(case.channels, zig.channels);
        try std.testing.expect(zig.samples.len > 0);
    }
}

test "checked-in mp4 aac fixtures decode on the pure-zig no-fallback lane" {
    const cases = [_]struct {
        bytes: []const u8,
        sample_rate: u32,
        channels: u8,
    }{
        .{ .bytes = tone_m4a_bytes, .sample_rate = 16_000, .channels = 2 },
        .{ .bytes = tone_sbr_m4a_bytes, .sample_rate = 16_000, .channels = 2 },
        .{ .bytes = tone_m4a_44k_mono_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = tone_mp4_44k_mono_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = transient_m4a_44k_short_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = transient_mp4_44k_short_bytes, .sample_rate = 44_100, .channels = 1 },
        .{ .bytes = transient_stereo_m4a_44k_short_bytes, .sample_rate = 44_100, .channels = 2 },
        .{ .bytes = transient_stereo_mp4_44k_short_bytes, .sample_rate = 44_100, .channels = 2 },
    };
    for (cases) |case| {
        var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, case.bytes, .{});
        defer zig.deinit();

        try std.testing.expectEqual(case.sample_rate, zig.sample_rate);
        try std.testing.expectEqual(case.channels, zig.channels);
        try std.testing.expect(zig.samples.len > 0);
    }
}

test "checked-in aiff fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, tone_aiff_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 16_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len > 0);
}

test "checked-in caf fixtures decode on the pure-zig no-fallback lane" {
    inline for ([_][]const u8{ tone_caf_bytes, tone_caf_24bit_bytes, synthetic_caf_lpcm_pcm16_bytes[0..] }) |fixture| {
        var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, fixture, .{});
        defer zig.deinit();

        try std.testing.expectEqual(@as(u32, 16_000), zig.sample_rate);
        try std.testing.expectEqual(@as(u8, 2), zig.channels);
        try std.testing.expect(zig.samples.len > 0);
    }
}

test "checked-in ogg flac fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, tone_flac_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 16_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expectEqual(@as(usize, 16_000 * 2), zig.samples.len);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), zig.samples[0], 2e-4);
    try std.testing.expectApproxEqAbs(@as(f32, 0.015197754), zig.samples[2], 1e-5);
}

test "checked-in vorbis fixtures decode on the pure-zig no-fallback lane" {
    inline for ([_][]const u8{ tone_ogg_bytes, tone_oga_bytes }) |fixture| {
        var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, fixture, .{});
        defer zig.deinit();

        try std.testing.expectEqual(@as(u32, 16_000), zig.sample_rate);
        try std.testing.expectEqual(@as(u8, 2), zig.channels);
        try std.testing.expectEqual(@as(usize, 16_000 * 2), zig.samples.len);
        // The Vorbis decoder is a known gap (see the corpus cases): only the
        // shape and finiteness of its output are pinned here.
        for (zig.samples) |sample| try std.testing.expect(std.math.isFinite(sample));
    }
}

test "checked-in stereo opus fixtures decode on the pure-zig no-fallback lane" {
    inline for ([_][]const u8{ tone_opus_bytes, tone_opus_ogg_bytes }) |fixture| {
        var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, fixture, .{});
        defer zig.deinit();

        try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
        try std.testing.expectEqual(@as(u8, 2), zig.channels);
        try std.testing.expect(zig.samples.len > 80_000);
    }
}

test "real mono celt 5ms opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_celt_48k_mono_5ms_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len > 40_000);
}

test "real mono celt 120ms opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_celt_48k_mono_120ms_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len > 40_000);
}

test "real stereo celt 2.5ms opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_celt_48k_stereo_2p5ms_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len > 80_000);
}

test "real stereo celt 60ms opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_celt_48k_stereo_60ms_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len > 80_000);
}

test "real stereo celt 40ms opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_celt_48k_stereo_40ms_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len > 80_000);
}

test "real mono silk ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_mono_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 12_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono silk fec ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_mono_fec_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono silk fec 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_mono_fec_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono silk fec 40ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_mono_fec_40ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono silk fec 60ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_mono_fec_60ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono silk 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_mono_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 12_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono silk 60ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_mono_60ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 12_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo silk fec ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_stereo_fec_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo silk fec 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_stereo_fec_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo silk fec 40ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_stereo_fec_40ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo silk fec 60ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_stereo_fec_60ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo silk 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_stereo_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo silk ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_stereo_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo silk 40ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_silk_16k_stereo_40ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono hybrid ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_mono_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono hybrid 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_mono_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono hybrid fec ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_mono_fec_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real mono hybrid fec 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_mono_fec_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 256)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo hybrid ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_stereo_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo hybrid fec ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_stereo_fec_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo hybrid fec 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_stereo_fec_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "real stereo hybrid 10ms ogg opus fixture decodes on the pure-zig no-fallback lane" {
    var zig = try decodeInterleavedWithoutFallback(std.testing.allocator, probe_opus_hybrid_48k_stereo_10ms_ogg_bytes, .{});
    defer zig.deinit();

    try std.testing.expectEqual(@as(u32, 48_000), zig.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), zig.channels);
    try std.testing.expect(zig.samples.len >= 24_000);
    for (zig.samples[0..@min(zig.samples.len, 512)]) |sample| {
        try std.testing.expect(std.math.isFinite(sample));
    }
}

test "checked-in mp4 demux corpus exposes expected codec metadata" {
    for (checked_in_mp4_demux_cases) |case| {
        try conformance.assertDemuxCase(case, mp4.demux);
    }
}

test "checked-in caf demux corpus exposes expected codec metadata" {
    for (checked_in_caf_demux_cases) |case| {
        try conformance.assertDemuxCase(case, caf.demux);
    }
}

test "checked-in mp4 alac demux path stays aligned with pure-zig direct decode" {
    for (checked_in_mp4_demux_cases) |case| {
        if (case.expected_codec != .alac) continue;

        var direct = try decodeInterleaved(std.testing.allocator, case.bytes, .{});
        defer direct.deinit();

        var demuxed = try mp4.demux(std.testing.allocator, case.bytes);
        defer demuxed.deinit();

        var packetized = try alac.decodeInterleavedPacketizedAlloc(
            std.testing.allocator,
            demuxed.sample_rate,
            @intCast(demuxed.channels),
            demuxed.decoder_config,
            demuxed.access_units,
        );
        defer packetized.deinit();

        try std.testing.expectEqual(direct.sample_rate, packetized.sample_rate);
        try std.testing.expectEqual(direct.channels, packetized.channels);
        try std.testing.expectEqual(direct.samples.len, packetized.samples.len);
        for (direct.samples, packetized.samples) |expected, actual| {
            try std.testing.expectApproxEqAbs(expected, actual, 1e-6);
        }
    }
}

test "checked-in caf alac demux path stays aligned with pure-zig direct decode" {
    for (checked_in_caf_demux_cases) |case| {
        var direct = try decodeInterleaved(std.testing.allocator, case.bytes, .{});
        defer direct.deinit();

        var demuxed = try caf.demux(std.testing.allocator, case.bytes);
        defer demuxed.deinit();

        var packetized = try alac.decodeInterleavedPacketizedAlloc(
            std.testing.allocator,
            demuxed.sample_rate,
            @intCast(demuxed.channels),
            demuxed.decoder_config,
            demuxed.access_units,
        );
        defer packetized.deinit();

        try std.testing.expectEqual(direct.sample_rate, packetized.sample_rate);
        try std.testing.expectEqual(direct.channels, packetized.channels);
        // The CAF lane trims the packet table's priming and remainder frames;
        // the raw packet decode has no table and keeps every frame.
        const channels: usize = demuxed.channels;
        const skip = @as(usize, demuxed.priming_frames) * channels;
        const drop = @as(usize, demuxed.remainder_frames) * channels;
        try std.testing.expectEqual(direct.samples.len + skip + drop, packetized.samples.len);
        for (direct.samples, packetized.samples[skip .. skip + direct.samples.len]) |expected, actual| {
            try std.testing.expectApproxEqAbs(expected, actual, 1e-6);
        }
    }
}

test "checked-in aac fixtures expose the first real channel element after fill" {
    const stereo_frame = try aac.parseAdtsFrame(tone_aac_bytes);
    const stereo_summary = try aac.summarizeAccessUnit(stereo_frame.payload);
    try std.testing.expectEqual(aac.ElementKind.cpe, stereo_summary.first_element);
    try std.testing.expectEqual(@as(u8, 0), stereo_summary.element_instance_tag);
    try std.testing.expectEqual(@as(bool, true), stereo_summary.common_window.?);

    const stereo_prefix = try aac.parseFirstElementPrefix(stereo_frame.payload);
    switch (stereo_prefix) {
        .cpe => |cpe| {
            try std.testing.expectEqual(@as(u8, 0), cpe.element_instance_tag);
            try std.testing.expectEqual(@as(bool, true), cpe.common_window);
            try std.testing.expectEqual(@as(u8, 140), cpe.left_global_gain);
            // ms_mask_present = 2: every band of this frame is M/S coded.
            try std.testing.expectEqual(@as(u2, 2), cpe.ms_present.?);
            try std.testing.expect(cpe.shared_ics_info != null);
            try std.testing.expectEqual(aac.WindowSequence.long_start, cpe.shared_ics_info.?.window_sequence);
            try std.testing.expectEqual(@as(u8, 43), cpe.shared_ics_info.?.max_sfb);
        },
        else => return error.TestUnexpectedResult,
    }

    var m4a_demuxed = try mp4.demux(std.testing.allocator, tone_m4a_bytes);
    defer m4a_demuxed.deinit();
    const m4a_summary = try aac.summarizeAccessUnit(m4a_demuxed.access_units[0]);
    try std.testing.expectEqual(aac.ElementKind.cpe, m4a_summary.first_element);
    try std.testing.expectEqual(@as(u8, 0), m4a_summary.element_instance_tag);

    const m4a_prefix = try aac.parseFirstElementPrefix(m4a_demuxed.access_units[0]);
    switch (m4a_prefix) {
        .cpe => |cpe| {
            try std.testing.expectEqual(@as(u8, 0), cpe.element_instance_tag);
            try std.testing.expectEqual(@as(bool, true), cpe.common_window);
            try std.testing.expectEqual(@as(u8, 140), cpe.left_global_gain);
        },
        else => return error.TestUnexpectedResult,
    }

    const mono_frame = try aac.parseAdtsFrame(tone_aac_44k_mono_bytes);
    const mono_summary = try aac.summarizeAccessUnit(mono_frame.payload);
    try std.testing.expectEqual(aac.ElementKind.sce, mono_summary.first_element);
    try std.testing.expectEqual(@as(u8, 0), mono_summary.element_instance_tag);
    try std.testing.expectEqual(@as(u8, 152), mono_summary.first_channel_global_gain.?);

    const mono_prefix = try aac.parseFirstElementPrefix(mono_frame.payload);
    switch (mono_prefix) {
        .sce => |sce| {
            try std.testing.expectEqual(@as(u8, 0), sce.element_instance_tag);
            try std.testing.expectEqual(@as(u8, 152), sce.global_gain);
            try std.testing.expectEqual(aac.WindowSequence.long_start, sce.ics_info.window_sequence);
            try std.testing.expectEqual(@as(u8, 47), sce.ics_info.max_sfb);
            try std.testing.expectEqual(@as(u8, 1), sce.ics_info.num_window_groups);
        },
        else => return error.TestUnexpectedResult,
    }
}

test "checked-in m4a first-channel scalefactors stay aligned with adts fixture" {
    const stereo_frame = try aac.parseAdtsFrame(tone_aac_bytes);
    var adts_scalefactors = try aac.parseFirstChannelScalefactorsAlloc(std.testing.allocator, stereo_frame.payload);
    defer adts_scalefactors.deinit();

    var m4a_demuxed = try mp4.demux(std.testing.allocator, tone_m4a_bytes);
    defer m4a_demuxed.deinit();
    var m4a_scalefactors = try aac.parseFirstChannelScalefactorsAlloc(
        std.testing.allocator,
        m4a_demuxed.access_units[0],
    );
    defer m4a_scalefactors.deinit();

    try std.testing.expectEqual(adts_scalefactors.ics_info.max_sfb, m4a_scalefactors.ics_info.max_sfb);
    try std.testing.expectEqual(adts_scalefactors.sections.len, m4a_scalefactors.sections.len);
    try std.testing.expectEqual(adts_scalefactors.bands.len, m4a_scalefactors.bands.len);

    for (adts_scalefactors.sections, m4a_scalefactors.sections) |expected, actual| {
        try std.testing.expectEqual(expected.band_type, actual.band_type);
        try std.testing.expectEqual(expected.start_sfb, actual.start_sfb);
        try std.testing.expectEqual(expected.end_sfb, actual.end_sfb);
    }
    for (adts_scalefactors.bands, m4a_scalefactors.bands) |expected, actual| {
        try std.testing.expectEqual(expected.band_type, actual.band_type);
        try std.testing.expectEqual(expected.kind, actual.kind);
        try std.testing.expectEqual(expected.value, actual.value);
    }
}

test "decode dispatch handles checked-in stereo aac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_aac_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expectEqual(@as(usize, 17 * 1024 * 2), decoded.samples.len);
}

test "decode dispatch handles checked-in mono aac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_aac_44k_mono_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in mono pns aac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, transient_aac_44k_pns_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in mono tns gain aac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, noise_aac_44k_tns_gain_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in stereo tns aac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, noise_stereo_aac_44k_tns_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in short-window mono aac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, transient_aac_44k_short_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in short-window stereo aac fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, transient_stereo_aac_44k_short_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in real aac tool corpus" {
    for (checked_in_real_aac_tool_corpus_cases) |case| {
        var decoded = try decodeInterleaved(std.testing.allocator, case.bytes, .{});
        defer decoded.deinit();

        try std.testing.expectEqual(case.expected_sample_rate, decoded.sample_rate);
        try std.testing.expectEqual(case.expected_channels, decoded.channels);
        try std.testing.expect(decoded.samples.len > 0);
    }
}

test "decode dispatch handles checked-in mono m4a fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_m4a_44k_mono_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in mono mp4 fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_mp4_44k_mono_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in short-window mono m4a fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, transient_m4a_44k_short_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in short-window mono mp4 fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, transient_mp4_44k_short_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 1), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in short-window stereo m4a fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, transient_stereo_m4a_44k_short_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in short-window stereo mp4 fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, transient_stereo_mp4_44k_short_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 44100), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expect(decoded.samples.len > 0);
}

test "decode dispatch handles checked-in stereo m4a fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_m4a_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expect(decoded.samples.len >= 16000 * 2);
}

test "decode dispatch handles checked-in sbr-signaled m4a fixture" {
    var decoded = try decodeInterleaved(std.testing.allocator, tone_sbr_m4a_bytes, .{});
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expectEqual(@as(u8, 2), decoded.channels);
    try std.testing.expect(decoded.samples.len >= 16000 * 2);
}

test "unsupported codec corpus remains explicitly unsupported" {
    for (checked_in_unsupported_codec_cases) |case| {
        try conformance.assertUnsupportedCase(case, detectFormat, decode);
    }
}

test "non-mp3 corpus lane summary remains coherent" {
    try std.testing.expectEqual(@as(usize, 3), non_mp3_lane_summaries.len);
    try std.testing.expectEqual(conformance.CorpusLane.passing, non_mp3_lane_summaries[0].lane);
    try std.testing.expectEqual(checked_in_additional_codec_cases.len, non_mp3_lane_summaries[0].case_count);
    try std.testing.expectEqual(conformance.CorpusLane.decode_but_not_claimed, non_mp3_lane_summaries[1].lane);
    try std.testing.expectEqual(checked_in_decode_but_not_claimed_cases.len, non_mp3_lane_summaries[1].case_count);
    try std.testing.expectEqual(conformance.CorpusLane.unsupported, non_mp3_lane_summaries[2].lane);
    try std.testing.expectEqual(checked_in_unsupported_codec_cases.len, non_mp3_lane_summaries[2].case_count);
}

test "checked-in codec corpus directory stays represented by the shared passing table" {
    var fixture_names = try collectCheckedInCodecCorpusFileNames(std.testing.allocator);
    defer freeStringSet(std.testing.allocator, &fixture_names);

    try std.testing.expectEqual(@as(usize, checked_in_additional_codec_cases.len), fixture_names.count());

    for (checked_in_additional_codec_cases) |case| {
        // The set owns its keys, so take the entry rather than dropping it:
        // `remove` alone leaves the name allocated with nothing left to free it.
        const removed = fixture_names.fetchRemove(case.name) orelse {
            std.debug.print("corpus fixture missing for case {s}\n", .{case.name});
            return error.TestUnexpectedResult;
        };
        std.testing.allocator.free(removed.key);
    }

    try std.testing.expectEqual(@as(usize, 0), fixture_names.count());
}

test "checked-in codec corpus fixtures stay documented in the corpus README" {
    var documented_names = try collectCheckedInCodecCorpusReadmeNames(std.testing.allocator);
    defer freeStringSet(std.testing.allocator, &documented_names);

    for (checked_in_additional_codec_cases) |case| {
        try std.testing.expect(documented_names.contains(case.name));
    }
}

test "checked-in codec corpus README entries stay aligned with files on disk" {
    var fixture_names = try collectCheckedInCodecCorpusFileNames(std.testing.allocator);
    defer freeStringSet(std.testing.allocator, &fixture_names);

    var documented_names = try collectCheckedInCodecCorpusReadmeNames(std.testing.allocator);
    defer freeStringSet(std.testing.allocator, &documented_names);

    try std.testing.expectEqual(fixture_names.count(), documented_names.count());

    var iter = documented_names.iterator();
    while (iter.next()) |entry| {
        try std.testing.expect(fixture_names.contains(entry.key_ptr.*));
    }
}

/// The codec corpus, found from wherever the test binary was started. Zig's
/// build runs these from the runtime root while a bare `zig test` runs them
/// from the package, and a test that can only see the corpus from one of those
/// is a test that silently stops running from the other.
fn openCheckedInCodecCorpusDir(io: std.Io) !std.Io.Dir {
    const candidates = [_][]const u8{
        "lib/audio/testdata/codec-corpus",
        "testdata/codec-corpus",
        "zig/lib/audio/testdata/codec-corpus",
        "../../lib/audio/testdata/codec-corpus",
        "../../testdata/codec-corpus",
    };
    for (candidates) |candidate| {
        return std.Io.Dir.cwd().openDir(io, candidate, .{ .iterate = true }) catch continue;
    }
    return error.FileNotFound;
}

fn collectCheckedInCodecCorpusFileNames(
    allocator: std.mem.Allocator,
) !std.StringHashMapUnmanaged(void) {
    var fixture_names = std.StringHashMapUnmanaged(void){};
    errdefer fixture_names.deinit(allocator);

    const io = std.testing.io;
    var dir = try openCheckedInCodecCorpusDir(io);
    defer dir.close(io);

    var iter = dir.iterate();
    while (try iter.next(io)) |entry| {
        if (entry.kind != .file) continue;
        if (std.mem.eql(u8, entry.name, "README.md")) continue;
        const name = try allocator.dupe(u8, entry.name);
        errdefer allocator.free(name);
        try fixture_names.put(allocator, name, {});
    }

    return fixture_names;
}

fn collectCheckedInCodecCorpusReadmeNames(
    allocator: std.mem.Allocator,
) !std.StringHashMapUnmanaged(void) {
    var documented_names = std.StringHashMapUnmanaged(void){};
    errdefer {
        var err_iter = documented_names.iterator();
        while (err_iter.next()) |entry| allocator.free(entry.key_ptr.*);
        documented_names.deinit(allocator);
    }

    var corpus_dir = try openCheckedInCodecCorpusDir(std.testing.io);
    defer corpus_dir.close(std.testing.io);
    const readme = try corpus_dir.readFileAlloc(
        std.testing.io,
        "README.md",
        allocator,
        .limited(256 * 1024),
    );
    defer allocator.free(readme);

    var lines = std.mem.splitScalar(u8, readme, '\n');
    while (lines.next()) |line| {
        if (!std.mem.startsWith(u8, line, "- `")) continue;
        const rest = line[3..];
        const end = std.mem.indexOfScalar(u8, rest, '`') orelse continue;
        const name = try allocator.dupe(u8, rest[0..end]);
        errdefer allocator.free(name);
        try documented_names.put(allocator, name, {});
    }

    return documented_names;
}

fn freeStringSet(
    allocator: std.mem.Allocator,
    set: *std.StringHashMapUnmanaged(void),
) void {
    var iter = set.iterator();
    while (iter.next()) |entry| allocator.free(entry.key_ptr.*);
    set.deinit(allocator);
}

test "non-mp3 corpus lane summary json export stays coherent" {
    var buf = std.ArrayListUnmanaged(u8).empty;
    defer buf.deinit(std.testing.allocator);

    try conformance.appendLaneSummariesJson(&buf, std.testing.allocator, &non_mp3_lane_summaries);
    try std.testing.expectEqualStrings(
        "[{\"lane\":\"passing\",\"case_count\":63},{\"lane\":\"decode_but_not_claimed\",\"case_count\":0},{\"lane\":\"unsupported\",\"case_count\":1}]",
        buf.items,
    );
}

test "mp4-family fixtures decode via direct container sniffing and aliases remain coherent" {
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormat(tone_m4a_bytes).?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormat(tone_mp4_bytes).?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromFilename("tone-stereo.m4a").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromFilename("tone-stereo.m4b").?);
    try std.testing.expectEqual(EncodedFormat.mp4, detectFormatFromMime("audio/x-m4p").?);

    var decoded = try decode(std.testing.allocator, tone_m4a_bytes, .{
        .mime_hint = "audio/mp4",
    });
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u32, 16000), decoded.sample_rate);
    try std.testing.expect(decoded.samples.len >= 15000);

    var decoded_by_name = try decode(std.testing.allocator, tone_m4a_bytes, .{
        .file_name_hint = "tone-stereo.m4a",
    });
    defer decoded_by_name.deinit();

    try std.testing.expectEqual(decoded.sample_rate, decoded_by_name.sample_rate);
    try std.testing.expectEqual(decoded.samples.len, decoded_by_name.samples.len);

    var generic_mp4 = try decode(std.testing.allocator, tone_mp4_bytes, .{});
    defer generic_mp4.deinit();

    try std.testing.expectEqual(@as(u32, 16000), generic_mp4.sample_rate);
    try std.testing.expect(generic_mp4.samples.len >= 15000);
}

test "downmixToMono averages interleaved stereo frames" {
    const mono = try downmixToMono(std.testing.allocator, &.{ 1.0, -1.0, 0.5, 0.25 }, 2);
    defer std.testing.allocator.free(mono);

    try std.testing.expectEqualSlices(f32, &.{ 0.0, 0.375 }, mono);
}

test "bluestein power spectrum matches naive DFT for non-power-of-two window" {
    const frame = [_]f32{ 0.25, -0.5, 1.0, 0.0, 0.75 };
    const window = [_]f32{ 1.0, 0.5, 0.25, 0.75, 1.0 };
    var fft_plan = try FftPlan.init(std.testing.allocator, frame.len);
    defer fft_plan.deinit(std.testing.allocator);

    var fft_out: [frame.len / 2 + 1]f32 = undefined;
    var naive_out: [frame.len / 2 + 1]f32 = undefined;
    try fft_plan.powerSpectrumWindowed(&frame, &window, &fft_out);
    naivePowerSpectrumWindowed(&frame, &window, &naive_out);

    for (fft_out, naive_out) |actual, expected| {
        try std.testing.expectApproxEqAbs(expected, actual, 0.001);
    }
}

test "mp3 fixture remains close to wav fixture after alignment" {
    if (!mp3.enabled()) return error.SkipZigTest;

    var reference = try decode(std.testing.allocator, tone_wav_bytes, .{});
    defer reference.deinit();

    var candidate = try decode(std.testing.allocator, tone_mp3_bytes, .{});
    defer candidate.deinit();

    const metrics = mp3.conformance.bestAlignmentMetrics(reference.samples, candidate.samples, 2048);
    try std.testing.expect(metrics.compared >= 12000);
    try std.testing.expect(metrics.correlation > 0.999);
    try std.testing.expect(metrics.mean_abs_error < 0.01);
}

test "bounded audio cancellation interrupts compressed packets and restores caller control" {
    const Harness = struct {
        checks: usize = 0,
        fn check(raw: ?*const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw.?)));
            self.checks += 1;
            if (self.checks >= 4) return error.Cancelled;
        }
    };
    var harness = Harness{};
    try std.testing.expectError(error.Cancelled, decodeBounded(std.testing.allocator, tone_mp3_bytes, .{ .control = .{ .context = &harness, .check_fn = Harness.check } }, 16 * 1024 * 1024));
    try std.testing.expectEqual(@as(usize, 4), harness.checks);
    var recovered = try decodeBounded(std.testing.allocator, tone_mp3_bytes, .{}, 16 * 1024 * 1024);
    defer recovered.deinit();
    try std.testing.expect(recovered.samples.len > 0);
}

test "streaming audio codec blocks preserve full decode sample clocks trim gain and PCM" {
    const Capture = struct {
        samples: std.ArrayList(f32) = .empty,
        rate: u32 = 0,
        largest_block: usize = 0,
        fn write(raw: *anyopaque, pcm: []const f32, rate: u32, channels: u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u8, 1), channels);
            self.rate = rate;
            self.largest_block = @max(self.largest_block, pcm.len);
            try self.samples.appendSlice(std.testing.allocator, pcm);
        }
    };
    inline for (.{ "../tone.mp3", "tone-stereo.flac", "tone-stereo-24bit.flac", "tone-mono-44k.aac", "transient-stereo-44k-short.aac", "tone-stereo.mp4", "tone-stereo-alac.m4a", "tone-stereo-opus.ogg", "tone-stereo.oga", "tone-stereo-flac.ogg", "tone-stereo.caf", "tone-stereo-alac-24bit.caf", "tone-stereo.aiff", "owned-he-aac-44100-stereo.m4a", "owned-he-aac-v2-44100-stereo.m4a", "owned-he-aac-48000-mixed.m4a", "owned-he-aac-v2-48000-mixed.m4a", "owned-he-aac-48000-mono.m4a", "probe-silk-mono-16k-fec-60ms.ogg" }) |name| {
        const bytes = @embedFile("../testdata/codec-corpus/" ++ name);
        var expected = try decode(std.testing.allocator, bytes, .{});
        defer expected.deinit();
        var capture = Capture{};
        defer capture.samples.deinit(std.testing.allocator);
        try streaming.visit(std.testing.allocator, bytes, .{}, .{ .context = &capture, .write = Capture.write });
        try std.testing.expectEqual(expected.sample_rate, capture.rate);
        try std.testing.expectEqual(expected.samples.len, capture.samples.items.len);
        for (expected.samples, capture.samples.items) |x, y| try std.testing.expectApproxEqAbs(x, y, 0.000001);
        try std.testing.expect(capture.largest_block <= 65535);
        const info = try streaming.inspect(std.testing.allocator, bytes, .{});
        try std.testing.expectEqual(expected.sample_rate, info.sample_rate);
        try std.testing.expectEqual(expected.samples.len, info.samples);
    }
}

test "streaming audio PCM containers fit fixed scratch and propagate cancellation" {
    const a = std.testing.allocator;
    const Capture = struct {
        expected: []const f32,
        offset: usize = 0,
        stop: bool = false,
        fn write(raw: *anyopaque, pcm: []const f32, _: u32, channels: u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.stop) return error.Cancelled;
            try std.testing.expectEqual(@as(u8, 1), channels);
            try std.testing.expect(pcm.len <= 1024);
            try std.testing.expect(pcm.len <= self.expected.len - self.offset);
            try std.testing.expectEqualSlices(f32, self.expected[self.offset..][0..pcm.len], pcm);
            self.offset += pcm.len;
        }
    };
    // Two minutes of stereo PCM require megabytes if decoded in full. The
    // visitor gets 16 KiB for its interleaved block plus the mono output block.
    const frames = 120 * 16000;
    const caf_header = [_]u8{
        'c',  'a',  'f',  'f',  0,    1,    0,    0,
        'd',  'e',  's',  'c',  0,    0,    0,    0,
        0,    0,    0,    32,   0x40, 0xcf, 0x40, 0,
        0,    0,    0,    0,    'l',  'p',  'c',  'm',
        0,    0,    0,    12,   0,    0,    0,    4,
        0,    0,    0,    1,    0,    0,    0,    2,
        0,    0,    0,    16,   'd',  'a',  't',  'a',
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0,    0,    0,    0,
    };
    const caf_bytes = try a.alloc(u8, caf_header.len + frames * 4);
    defer a.free(caf_bytes);
    @memcpy(caf_bytes[0..caf_header.len], &caf_header);
    for (0..frames * 2) |i| std.mem.writeInt(i16, caf_bytes[caf_header.len + i * 2 ..][0..2], @intCast(@as(i32, @intCast(i % 65536)) - 32768), .little);
    const au_bytes = try a.alloc(u8, 24 + frames * 4);
    defer a.free(au_bytes);
    @memcpy(au_bytes[0..24], &[_]u8{ '.', 's', 'n', 'd', 0, 0, 0, 24, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 3, 0, 0, 0x3e, 0x80, 0, 0, 0, 2 });
    for (0..frames * 2) |i| std.mem.writeInt(i16, au_bytes[24 + i * 2 ..][0..2], @intCast(@as(i32, @intCast(i % 65536)) - 32768), .big);
    for ([_][]const u8{ tone_aiff_bytes, au_bytes, caf_bytes }) |bytes| {
        try std.testing.expect(try streaming.supported(a, bytes));
        var expected = try decode(a, bytes, .{});
        defer expected.deinit();
        var scratch: [16 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        var capture = Capture{ .expected = expected.samples };
        try streaming.visit(fixed.allocator(), bytes, .{}, .{ .context = &capture, .write = Capture.write });
        try std.testing.expectEqual(expected.samples.len, capture.offset);
        capture.stop = true;
        fixed.reset();
        try std.testing.expectError(error.Cancelled, streaming.visit(fixed.allocator(), bytes, .{}, .{ .context = &capture, .write = Capture.write }));
    }
}

test "streaming audio real HE-AAC and PS blocks preserve reference PCM and clocks" {
    const a = std.testing.allocator;
    const Compare = struct {
        expected: []const u8,
        rate: u32,
        channels: u8,
        skip: usize,
        offset: usize = 0,
        signal: f64 = 0,
        squared_error: f64 = 0,
        fn write(raw: *anyopaque, pcm: []const f32, rate: u32, channels: u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.rate, rate);
            try std.testing.expectEqual(self.channels, channels);
            try std.testing.expect(pcm.len <= 4096);
            const drop = @min(self.skip, pcm.len);
            self.skip -= drop;
            for (pcm[drop..]) |value| {
                if (self.offset == self.expected.len / 2) break;
                const want: f64 = @floatFromInt(std.mem.readInt(i16, self.expected[self.offset * 2 ..][0..2], .little));
                const delta = @as(f64, value) - want;
                self.signal += want * want;
                self.squared_error += delta * delta;
                self.offset += 1;
            }
        }
    };
    inline for (.{ "he-aac-44100-stereo", "he-aac-v2-44100-stereo", "he-aac-48000-mixed", "he-aac-v2-48000-mixed", "he-aac-48000-mono" }) |name| {
        const encoded = @embedFile("../testdata/codec-corpus/owned-" ++ name ++ ".m4a");
        const reference = @embedFile("../testdata/codec-corpus/reference/owned-" ++ name ++ "-reference.s16le");
        var demuxed = try mp4.demux(a, encoded);
        defer demuxed.deinit();
        var compare = Compare{ .expected = reference, .rate = demuxed.sample_rate, .channels = @intCast(demuxed.channels), .skip = @intCast(demuxed.trim_start_frames * demuxed.channels) };
        var scratch: [512 * 1024]u8 = undefined;
        var bounded = std.heap.FixedBufferAllocator.init(&scratch);
        try aacplus.visit(bounded.allocator(), demuxed.decoder_config, demuxed.access_units, 0, .{ .context = &compare, .write = Compare.write });
        try std.testing.expectEqual(@as(usize, 0), compare.skip);
        try std.testing.expectEqual(reference.len / 2, compare.offset);
        // Independent FFmpeg PCM16 oracle, including container priming. A 50 dB
        // floor allows bounded fixed-point rounding without accepting missing
        // SBR bands, synthetic enhancement or dropped PS channel reconstruction.
        const snr = 10 * @log10(compare.signal / @max(compare.squared_error, 1));
        try std.testing.expect(snr >= 50);
    }
}

test "streaming audio enhanced AAC allocation and cancellation preserve ownership" {
    const a = std.testing.allocator;
    const encoded = @embedFile("../testdata/codec-corpus/owned-he-aac-v2-48000-mixed.m4a");
    var demuxed = try mp4.demux(a, encoded);
    defer demuxed.deinit();
    const Capture = struct {
        calls: usize = 0,
        stop: bool = false,
        fn write(raw: *anyopaque, pcm: []const f32, rate: u32, channels: u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u32, 48000), rate);
            try std.testing.expectEqual(@as(u8, 2), channels);
            try std.testing.expectEqual(@as(usize, 4096), pcm.len);
            self.calls += 1;
            if (self.stop) return error.Cancelled;
        }
        fn allocation(a2: std.mem.Allocator, config: []const u8, units: []const []const u8) !void {
            var capture = @This(){};
            try aacplus.visit(a2, config, units[0..4], 0, .{ .context = &capture, .write = write });
            try std.testing.expectEqual(@as(usize, 4), capture.calls);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Capture.allocation, .{ demuxed.decoder_config, demuxed.access_units });
    const decoder = try aacplus.Decoder.create(a, demuxed.decoder_config, 0);
    defer decoder.deinit();
    var capture = Capture{ .stop = true };
    const sink = @import("pcm_sink.zig").Sink{ .context = &capture, .write = Capture.write };
    try std.testing.expectError(error.Cancelled, decoder.decode(demuxed.access_units[0], sink));
    try std.testing.expectEqual(@as(usize, 1), capture.calls);
    capture.stop = false;
    // A consumer error retires the state; retry must use a fresh session.
    try std.testing.expectError(error.UnsupportedAudioFormat, decoder.decode(demuxed.access_units[1], sink));
    const Cancel = struct {
        fn check(_: ?*const anyopaque) !void {
            return error.Cancelled;
        }
    };
    const scope = @import("work_control.zig").Scope.enter(.{ .check_fn = Cancel.check });
    defer scope.deinit();
    try std.testing.expectError(error.Cancelled, aacplus.Decoder.create(a, demuxed.decoder_config, 0));
}

test "streaming audio enhanced AAC truncated and mutated units remain bounded" {
    const a = std.testing.allocator;
    const Capture = struct {
        fn write(_: *anyopaque, samples: []const f32, rate: u32, channels: u8) !void {
            try std.testing.expect(rate > 0 and rate <= 192000);
            try std.testing.expect(channels == 1 or channels == 2);
            try std.testing.expect(samples.len <= 4096);
            for (samples) |sample| try std.testing.expect(std.math.isFinite(sample));
        }
    };
    var context: u8 = 0;
    const sink = @import("pcm_sink.zig").Sink{ .context = &context, .write = Capture.write };
    inline for (.{ "he-aac-48000-mixed", "he-aac-v2-48000-mixed", "he-aac-48000-mono" }) |name| {
        var demuxed = try mp4.demux(a, @embedFile("../testdata/codec-corpus/owned-" ++ name ++ ".m4a"));
        defer demuxed.deinit();
        const source = demuxed.access_units[10];
        for (0..32) |trial| {
            const decoder = try aacplus.Decoder.create(a, demuxed.decoder_config, 0);
            defer decoder.deinit();
            for (demuxed.access_units[0..10]) |unit| try decoder.decode(unit, sink);
            const altered = try a.dupe(u8, source);
            defer a.free(altered);
            const index = trial * altered.len / 32;
            altered[index] ^= @as(u8, 1) << @intCast(trial % 8);
            decoder.decode(altered, sink) catch |err| {
                try std.testing.expectEqual(error.UnsupportedAudioFormat, err);
                try std.testing.expect(!decoder.valid);
            };
        }
        for (0..16) |trial| {
            const decoder = try aacplus.Decoder.create(a, demuxed.decoder_config, 0);
            defer decoder.deinit();
            decoder.decode(source[0 .. trial * source.len / 16], sink) catch |err| {
                try std.testing.expectEqual(error.UnsupportedAudioFormat, err);
            };
        }
    }
}

test "streaming audio Ogg chains reset codecs and preserve independent segment clocks" {
    const a = std.testing.allocator;
    inline for (.{
        .{ "tone-mono-48k.opus", "tone-stereo-opus.ogg" },
        .{ "tone-stereo-flac.ogg", "tone-stereo-flac.ogg" },
        .{ "tone-stereo.ogg", "tone-stereo-opus.ogg" },
        .{ "tone-stereo-flac.ogg", "tone-mono-48k.opus" },
    }) |pair| {
        const first = @embedFile("../testdata/codec-corpus/" ++ pair[0]);
        const second = @embedFile("../testdata/codec-corpus/" ++ pair[1]);
        const bytes = try a.alloc(u8, first.len + second.len);
        defer a.free(bytes);
        @memcpy(bytes[0..first.len], first);
        @memcpy(bytes[first.len..], second);
        // Give the second logical stream its own serial and valid page CRCs.
        var cursor: usize = first.len;
        while (cursor < bytes.len) {
            const segments = bytes[cursor + 26];
            var size: usize = 27 + @as(usize, segments);
            for (bytes[cursor + 27 ..][0..segments]) |lace| size += lace;
            const page = bytes[cursor..][0..size];
            std.mem.writeInt(u32, page[14..18], 0x43484149, .little);
            @memset(page[22..26], 0);
            var crc: u32 = 0;
            for (page) |value| {
                crc ^= @as(u32, value) << 24;
                for (0..8) |_| crc = (crc << 1) ^ (if (crc & 0x80000000 != 0) @as(u32, 0x04c11db7) else 0);
            }
            std.mem.writeInt(u32, page[22..26], crc, .little);
            cursor += size;
        }
        var left = try decode(a, first, .{});
        defer left.deinit();
        var right = try decode(a, second, .{});
        defer right.deinit();
        const rate = @max(left.sample_rate, right.sample_rate);
        const x = try copyOrResample(a, left.samples, left.sample_rate, rate);
        defer a.free(x);
        const y = try copyOrResample(a, right.samples, right.sample_rate, rate);
        defer a.free(y);
        const expected = try a.alloc(f32, x.len + y.len);
        defer a.free(expected);
        @memcpy(expected[0..x.len], x);
        @memcpy(expected[x.len..], y);
        const Compare = struct {
            expected: []const f32,
            rate: u32,
            offset: usize = 0,
            stop: bool = false,
            fn write(raw: *anyopaque, pcm: []const f32, sample_rate: u32, channels: u8) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.stop) return error.Cancelled;
                try std.testing.expectEqual(self.rate, sample_rate);
                try std.testing.expectEqual(@as(u8, 1), channels);
                try std.testing.expect(self.offset + pcm.len <= self.expected.len);
                for (pcm, self.expected[self.offset..][0..pcm.len]) |actual, want| try std.testing.expectApproxEqAbs(want, actual, 1e-6);
                self.offset += pcm.len;
            }
        };
        var compare = Compare{ .expected = expected, .rate = rate };
        try std.testing.expect(try streaming.supported(a, bytes));
        try streaming.visit(a, bytes, .{}, .{ .context = &compare, .write = Compare.write });
        try std.testing.expectEqual(expected.len, compare.offset);
        var batch = try decode(a, bytes, .{});
        defer batch.deinit();
        try std.testing.expectEqual(rate, batch.sample_rate);
        try std.testing.expectEqual(expected.len, batch.samples.len);
        for (batch.samples, expected) |actual, want| try std.testing.expectApproxEqAbs(want, actual, 1e-6);
        compare.stop = true;
        try std.testing.expectError(error.Cancelled, streaming.visit(a, bytes, .{}, .{ .context = &compare, .write = Compare.write }));
    }
}

/// Shared independent reference check for FFT and system BLAS implementations.
/// Only instantiated by test builds.
pub const whisper_reference_test = @import("whisper_reference_test.zig");

test "Whisper FFT features match independent centered Slaney reference at two amplitudes" {
    const Extract = struct {
        fn run(alloc: std.mem.Allocator, samples: []const f32, bins: u32) ![]f32 {
            return logMelSpectrogramWithConfig(alloc, samples, .{
                .sample_rate = 16000,
                .n_fft = 400,
                .hop_length = 160,
                .n_mels = bins,
                .chunk_length_s = 1,
                .normalization = .whisper,
                .mel_scale = .slaney,
                .center = true,
            });
        }
    };
    try whisper_reference_test.check(Extract.run);
}

test "Whisper silence has the reference floor and complete 30 second shape" {
    const alloc = std.testing.allocator;
    const output = try logMelSpectrogramWithConfig(alloc, &.{}, .{
        .sample_rate = 16000,
        .n_fft = 400,
        .hop_length = 160,
        .n_mels = 80,
        .chunk_length_s = 30,
        .normalization = .whisper,
        .mel_scale = .slaney,
        .center = true,
    });
    defer alloc.free(output);
    try std.testing.expectEqual(@as(usize, 80 * 3000), output.len);
    for (output) |value| try std.testing.expectApproxEqAbs(@as(f32, -1.5), value, 1e-6);
}

test "Whisper implicit silence padding matches explicit PCM padding" {
    const alloc = std.testing.allocator;
    var samples: [16000]f32 = @splat(0);
    for (samples[0..1234], 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 0.137) * 0.2;
    for ([_]u32{ 80, 128 }) |bins| {
        const config = AudioConfig{ .sample_rate = 16000, .n_fft = 400, .hop_length = 160, .n_mels = bins, .chunk_length_s = 1, .normalization = .whisper, .mel_scale = .slaney, .center = true };
        const implicit = try logMelSpectrogramWithConfig(alloc, samples[0..1234], config);
        defer alloc.free(implicit);
        const explicit = try logMelSpectrogramWithConfig(alloc, &samples, config);
        defer alloc.free(explicit);
        try std.testing.expectEqualSlices(f32, explicit, implicit);
    }
}

test "detect format from mime ignores type case without allocating" {
    const a = std.testing.allocator;
    const cases = [_][]const u8{
        "audio/wav",       "audio/x-wav",     "audio/mpeg",       "audio/aac",    "audio/mp4",
        "application/mp4", "video/quicktime", "audio/flac",       "audio/aiff",   "audio/x-caf",
        "audio/basic",     "audio/opus",      "audio/ogg",        "audio/vorbis", "application/ogg",
        "audio/webm",      "video/webm",      "audio/x-matroska",
    };
    for (cases) |mime| {
        const upper = try std.ascii.allocUpperString(a, mime);
        defer a.free(upper);
        try std.testing.expectEqual(detectFormatFromMime(mime), detectFormatFromMime(upper));
        const padded = try std.fmt.allocPrint(a, " \t{s}; charset=binary", .{upper});
        defer a.free(padded);
        try std.testing.expectEqual(detectFormatFromMime(mime), detectFormatFromMime(padded));
    }
    try std.testing.expectEqual(EncodedFormat.opus, detectFormatFromMime("Audio/Ogg; codecs=opus").?);
    try std.testing.expect(detectFormatFromMime("Image/Wav") == null);
}

test "compact decode writes the bounded decode's mono samples for compressed containers" {
    const a = std.testing.allocator;
    inline for (.{ tone_flac_bytes, tone_ogg_bytes, tone_opus_bytes }) |bytes| {
        var reference = try decodeBounded(a, bytes, .{}, default_decode_working_bytes);
        defer reference.deinit();
        const planned = try compact.plan(a, bytes, .{}, reference.sample_rate);
        try std.testing.expectEqual(reference.samples.len, planned.frames);
        try std.testing.expectEqual(compact.codec_working_bytes, planned.working_bytes);
        var decoded = try compact.decode(a, bytes, .{}, planned);
        defer decoded.deinit();
        try std.testing.expectEqualSlices(f32, reference.samples, decoded.samples);
    }
}
