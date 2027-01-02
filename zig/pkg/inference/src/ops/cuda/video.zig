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

//! Bounded H.264 MP4 decoding on the inference CUDA context. Compressed packets
//! and timestamp metadata use the CPU; selected NV12 surfaces and model patches
//! stay on the GPU. Successful clips reuse decoder surfaces; errors discard them.
const std = @import("std");
const platform = @import("antfly_platform");
const builtin = @import("builtin");
const build_options = @import("build_options");
const media = @import("antfly_media");
const context = @import("context.zig");
const driver = @import("driver.zig");
const ops = @import("../ops.zig");
const cuda = @import("cuda_compute.zig");
const has_nvdec_backend = build_options.enable_cuda and builtin.os.tag == .linux;

const Callback = *const fn (*anyopaque, u64, u32, u32, u32, i64, u32, u32, u32, u32) callconv(.c) c_int;
extern fn antfly_nvdec_open(*?*anyopaque, ?*anyopaque, *anyopaque, Callback) c_int;
const ParserPacket = enum(c_int) { configuration, end_of_stream, sample };
extern fn antfly_nvdec_packet(*anyopaque, ?[*]const u8, u32, i64, ParserPacket) c_int;
extern fn antfly_nvdec_close_checked(*anyopaque) c_int;
extern fn antfly_nvdec_retirement_ready(*anyopaque, *anyopaque, *const fn (*anyopaque) callconv(.c) void) c_int;
extern fn antfly_nvdec_detach_budget(*anyopaque, *anyopaque, *const fn (*anyopaque) callconv(.c) void, *anyopaque, *const fn (*anyopaque) callconv(.c) void) c_int;
extern fn antfly_nvdec_begin(*anyopaque, ?*anyopaque, *anyopaque, Callback, u32, u32, c_int, c_int, c_int, c_int, c_int, u32, u32, c_int, c_uint) c_int;
extern fn antfly_nvdec_finish_checked(*anyopaque) c_int;
extern fn antfly_nvdec_probe_begin(*anyopaque, u32, u32, c_int, c_int, c_int, c_int, c_int, u32, u32, c_int) c_int;
extern fn antfly_nvdec_probe_result(*anyopaque, *Sequence) c_int;
extern fn antfly_nvdec_expect_sequence(*anyopaque, ?*const Sequence) c_int;
extern fn antfly_nvdec_sequence_matches(*anyopaque, *const Sequence) c_int;
pub const Sequence = @import("video_cache_budget.zig").Sequence;

/// The sole void callback adapter is a Zig-owned checked endpoint. Context's
/// legacy callback ABI cannot report failure; never forget an uncertain handle
/// or refund its quota when physical SDK death could not be established.
fn closeDecoderOwned(decoder: *anyopaque) callconv(.c) void {
    if (comptime !has_nvdec_backend) @import("antfly_platform").inference_process_supervisor.restartWorker();
    if (antfly_nvdec_close_checked(decoder) != 0) @import("antfly_platform").inference_process_supervisor.restartWorker();
}
fn openDecoderOwned(out: *?*anyopaque, stream: ?*anyopaque, user: *anyopaque, callback: Callback) !void {
    const status = antfly_nvdec_open(out, stream, user, callback);
    if (status == 0) return;
    if (out.*) |partial| {
        closeDecoderOwned(partial);
        out.* = null;
    }
    try checkStatusCode(status);
}

/// Cold parser-only preflight, BEFORE actual model/provider ownership. This
/// uses an independent parser and stops before the first HW picture decode;
/// no persistent surface, stream work or consumer callback is created. The
/// context owner stays pinned by the caller; capture legality is authoritative.
pub const EmbeddingProbe = struct { sequence: Sequence, samples: u6 = 0, unique_frames: u6 = 0, display_width: u32 = 0, display_height: u32 = 0, raster_width: u32 = 0, raster_height: u32 = 0 };

pub fn probeMp4Sequence(allocator: std.mem.Allocator, ctx: *context.CudaContext, bytes: []const u8, control: media.source.Control, preparation: *const cuda.CudaCompute.CacheMetadataPreparation) !Sequence {
    if (comptime !has_nvdec_backend) return error.UnsupportedVideoBackend;
    try validateProbe(ctx, control, preparation);
    if (bytes.len > packet_sampling.reference_max_input_bytes) return error.VideoInputTooLarge;
    var source = media.source.Source{ .allocator = allocator, .storage = .{ .borrowed = bytes }, .identity = "request-video-probe", .limits = .{ .max_total_bytes = 512 * 1024 * 1024 }, .control = control };
    var reader = try media.mp4.Reader.init(allocator, &source, decodeLimits(.gemma4));
    defer reader.deinit();
    try validateTrack(reader.track);
    const normalized = try normalizeDecoderTrack(allocator, &reader);
    defer if (normalized) |config| allocator.free(config);
    try validateDecodeSpan(reader.track, reader.packets);
    return (try probeReader(allocator, ctx, &reader, 0, 0)).sequence;
}

pub fn probeEmbeddingMp4(allocator: std.mem.Allocator, ctx: *context.CudaContext, prepared: *const PreparedEmbedding, control: media.source.Control, preparation: *const cuda.CudaCompute.CacheMetadataPreparation) !EmbeddingProbe {
    if (comptime !has_nvdec_backend) return error.UnsupportedVideoBackend;
    try validateProbe(ctx, control, preparation);
    var source = media.source.Source{ .allocator = allocator, .storage = prepared.source.storage, .identity = prepared.source.identity, .limits = prepared.source.limits, .control = control };
    var reader = prepared.reader;
    reader.input = &source;
    const plan = &prepared.inspection.selection;
    return probeReader(allocator, ctx, &reader, @intCast(plan.pictures.len), plan.uniqueFrames());
}

fn validateProbe(ctx: *context.CudaContext, control: media.source.Control, preparation: *const cuda.CudaCompute.CacheMetadataPreparation) !void {
    try preparation.validate(ctx);
    try control.check();
    if (ctx.driver.fns.cuStreamIsCapturing == null) return error.UnsupportedCudaStageCaptureQuery;
    if (try ctx.streamCaptureActive()) return error.EmbeddingStageBusy;
}

fn probeReader(allocator: std.mem.Allocator, ctx: *context.CudaContext, reader: *media.mp4.Reader, samples: u6, unique_frames: u6) !EmbeddingProbe {
    const track = reader.track;
    const rotation = try quarterTurns(track.display_matrix);
    const sar = try displayAspect(allocator, track);
    const probe_frame = Frame{ .device = 0, .pitch = 0, .width = track.width, .height = track.height, .timestamp_us = 0, .matrix = 0, .full_range = 0, .rotation = rotation, .sar = sar };
    const display = try probe_frame.displaySize();
    const raster = probe_frame.rasterSize();
    const color = try containerColor(track.color_info);
    if (reader.packets.len == 0) return error.EmptyVideo;
    const codec: c_int = switch (track.codec) {
        .avc => 4,
        .hevc => 8,
        .av1 => 11,
        .mjpeg => return error.UnsupportedVideoFormat,
    };
    const NoFrames = struct {
        fn call(_: *anyopaque, _: u64, _: u32, _: u32, _: u32, _: i64, _: u32, _: u32, _: u32, _: u32) callconv(.c) c_int {
            // Probe decode/display callbacks must not reach a consumer.
            return -1;
        }
    };
    var unused: u8 = 0;
    var decoder: ?*anyopaque = null;
    try ctx.makeCurrent();
    try openDecoderOwned(&decoder, null, &unused, NoFrames.call);
    defer if (antfly_nvdec_close_checked(decoder.?) != 0) @import("antfly_platform").inference_process_supervisor.restartWorker();
    try checkStatusCode(antfly_nvdec_probe_begin(decoder.?, track.width, track.height, codec, color.matrix, color.range, color.transfer, color.primaries, sar.horizontal, sar.vertical, @intFromBool(track.pixel_aspect_declared)));
    var annex: std.ArrayList(u8) = .empty;
    defer annex.deinit(allocator);
    const headers = try parserHeaders(allocator, &annex, track);
    var probe = EmbeddingProbe{ .sequence = undefined, .samples = samples, .unique_frames = unique_frames, .display_width = display[0], .display_height = display[1], .raster_width = raster[0], .raster_height = raster[1] };
    if (headers.len != 0 and try probeUnit(decoder.?, headers, 0, .configuration, &probe.sequence)) return probe;
    for (reader.packets, 0..) |packet, index| {
        try reader.input.control.check();
        var lease = try reader.readPacket(index);
        defer lease.deinit();
        var units = try ParserUnits.init(allocator, &annex, track, lease.bytes);
        const pts = try timestampUs(packet.pts, track.timescale);
        while (try units.next(reader.input.control)) |unit| {
            if (try probeUnit(decoder.?, unit, pts, .sample, &probe.sequence)) return probe;
        }
    }
    return error.InvalidVideoGeometry;
}

fn probeUnit(decoder: *anyopaque, bytes: []const u8, pts: i64, kind: ParserPacket, observed: *Sequence) !bool {
    const status = antfly_nvdec_packet(decoder, bytes.ptr, @intCast(bytes.len), pts, kind);
    if (status != 8) try checkStatusCode(status);
    if (antfly_nvdec_probe_result(decoder, observed) != 0) {
        _ = try observed.bytes();
        return true;
    }
    if (status == 8) return error.InvalidVideoGeometry;
    return false;
}

fn parserHeaders(a: std.mem.Allocator, annex: *std.ArrayList(u8), track: media.mp4.Track) ![]const u8 {
    switch (track.codec) {
        .avc => try avccHeaders(a, annex, track.avcc),
        .hevc => try hvccHeaders(a, annex, track.codec_config),
        .av1 => return track.codec_config[4..],
        .mjpeg => return error.UnsupportedVideoFormat,
    }
    return annex.items;
}

/// AV1 frame units borrow the MP4 sample. AVC and HEVC need one Annex B conversion.
const ParserUnits = union(enum) {
    av1: packet_sampling.Av1FrameUnits,
    annex_b: ?[]const u8,

    fn init(a: std.mem.Allocator, annex: *std.ArrayList(u8), track: media.mp4.Track, sample: []const u8) !ParserUnits {
        if (track.codec == .av1) return .{ .av1 = .{ .bytes = sample } };
        annex.clearRetainingCapacity();
        try annexPacket(a, annex, sample, track.nal_length_bytes);
        return .{ .annex_b = annex.items };
    }

    fn next(self: *ParserUnits, control: media.source.Control) !?[]const u8 {
        switch (self.*) {
            .av1 => |*units| return units.next(control),
            .annex_b => |*unit| {
                const result = unit.*;
                unit.* = null;
                return result;
            },
        }
    }
};

test "NVDEC AV1 parser units borrow configuration and split samples without scratch allocation" {
    const a = std.testing.failing_allocator;
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(a);
    var track: media.mp4.Track = undefined;
    track.codec = .av1;
    track.codec_config = &.{ 0x81, 0, 0, 0, 0x12, 0 };
    try std.testing.expectEqual(track.codec_config[4..].ptr, (try parserHeaders(a, &scratch, track)).ptr);
    const sample = [_]u8{ 0x12, 0, 0x32, 1, 0, 0x32, 1, 0 };
    var units = try ParserUnits.init(a, &scratch, track, &sample);
    const first = (try units.next(.{})).?;
    try std.testing.expectEqual(sample[0..5].ptr, first.ptr);
    try std.testing.expectEqualSlices(u8, sample[0..5], first);
    const second = (try units.next(.{})).?;
    try std.testing.expectEqual(sample[5..].ptr, second.ptr);
    try std.testing.expectEqualSlices(u8, sample[5..], second);
    try std.testing.expect(try units.next(.{}) == null);
}

pub fn cachedSequenceMatches(ctx: *const context.CudaContext, sequence: Sequence) bool {
    if (comptime !has_nvdec_backend) return false;
    const decoder = ctx.video_decoder_cache orelse return false;
    return antfly_nvdec_sequence_matches(decoder, &sequence) != 0;
}

extern fn antfly_nvdec_set_budget(*anyopaque, *anyopaque, *const fn (*anyopaque, u32, u32, u32, u32) callconv(.c) c_int, *const fn (*anyopaque) callconv(.c) void) void;

fn reserveDecoder(raw: *anyopaque, width: u32, height: u32, surfaces: u32, sample_bytes: u32) callconv(.c) c_int {
    const ctx: *context.CudaContext = @ptrCast(@alignCast(raw));
    const bytes = @import("video_cache_budget.zig").envelopeForSampleBytes(width, height, surfaces, sample_bytes) catch |err| {
        ctx.video_cache_budget.failure = err;
        return 0;
    };
    if (ctx.prepared_cache_funding) |funding| {
        const expected = funding.decoder_sequence orelse {
            ctx.video_cache_budget.failure = error.UnpreparedDecoderAdmission;
            return 0;
        };
        if (expected.coded_width != width or expected.coded_height != height or expected.surfaces != surfaces or (if (expected.bit_depth == 10) @as(u32, 2) else @as(u32, 1)) != sample_bytes) {
            ctx.video_cache_budget.failure = error.PreparedCacheAmountChanged;
            return 0;
        }
        var token = funding.take(.{ .decoder = expected }, .{ .backend_scratch_bytes = bytes }) catch |err| {
            ctx.video_cache_budget.failure = err;
            return 0;
        };
        token.publishDecoder(&ctx.video_cache_budget, &ctx.device_allocations, bytes) catch |err| {
            token.cancelBeforeSdk() catch @import("antfly_platform").inference_process_supervisor.restartWorker(); // No decoder creation was attempted.
            ctx.video_cache_budget.failure = err;
            return 0;
        };
    } else ctx.video_cache_budget.reserve(&ctx.device_allocations, bytes) catch |err| {
        ctx.video_cache_budget.failure = err;
        return 0;
    };
    return 1;
}
fn releaseDecoder(raw: *anyopaque) callconv(.c) void {
    const ctx: *context.CudaContext = @ptrCast(@alignCast(raw));
    if (ctx.video_callback_cleanup) |current| {
        ctx.video_cache_budget.releaseWithCleanup(.{ .boundary = current.boundary, .outside_execution = current.outside_execution }) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    } else if (ctx.prepared_cache_funding) |funding| {
        // This is the LIVE actual invocation binding, not the cached decoder's
        // construction epoch. SDK creation/failure cleanup runs synchronously.
        const epoch = funding.boundary orelse @import("antfly_platform").inference_process_supervisor.restartWorker();
        ctx.video_cache_budget.releaseWithCleanup(.{ .boundary = epoch }) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    } else {
        if (ctx.video_cache_budget.quota == .prepared) @import("antfly_platform").inference_process_supervisor.restartWorker();
        ctx.video_cache_budget.releaseLegacyRawAfterSdkDeath() catch @import("antfly_platform").inference_process_supervisor.restartWorker(); // no inferred outside contract
    }
}

const packet_sampling = @import("antfly_video").packet_sampling;
/// Checked actual endpoint death under a caller-supplied CURRENT cleanup
/// boundary or explicit outside contract. Quota preflight precedes every SDK
/// action; callback sees this context only during this synchronous call.
pub fn closeCachedDecoderWithCleanup(ctx: *context.CudaContext, current: @import("../../execution/cleanup_context.zig").Context) !void {
    const decoder = ctx.video_decoder_cache orelse return;
    if (comptime !has_nvdec_backend) return error.UnsupportedCachedVideoDecoder;
    if (ctx.video_decoder_release != closeDecoderOwned or ctx.video_callback_cleanup != null) return error.UnsupportedCachedVideoDecoder;
    try ctx.video_cache_budget.validateCleanup(current);
    try ctx.makeCurrent();
    ctx.video_callback_cleanup = .{ .boundary = current.boundary, .outside_execution = current.outside_execution };
    defer ctx.video_callback_cleanup = null;
    if (antfly_nvdec_close_checked(decoder) != 0) return error.VideoDecoderRetirementFailed;
    ctx.video_decoder_cache = null;
    ctx.video_decoder_release = null;
}

/// A final-address carrier owns the OLD decoder budget independently of the
/// context's newly published decoder. Its lease is parked before destruction;
/// this C callback therefore returns only the physical opaque-envelope ledger.
pub const DetachedDecoder = struct {
    handle: ?*anyopaque = null,
    budget: @import("video_cache_budget.zig").CacheBudget = .{},
    fn released(raw: *anyopaque) callconv(.c) void {
        const self: *DetachedDecoder = @ptrCast(@alignCast(raw));
        std.debug.assert(!self.budget.quota.hasLease());
        self.budget.release();
    }
    pub fn ready(ctx: *context.CudaContext) !void {
        const decoder = ctx.video_decoder_cache orelse {
            if (ctx.video_cache_budget.bytes != 0 or ctx.video_cache_budget.quota.hasLease() or ctx.video_cache_budget.physical != null) return error.InvalidCacheRetirementState;
            return;
        };
        if (comptime !has_nvdec_backend) return error.UnsupportedCachedVideoDecoder;
        if (ctx.video_decoder_release != closeDecoderOwned) return error.UnsupportedCachedVideoDecoder;
        if (antfly_nvdec_retirement_ready(decoder, ctx, releaseDecoder) == 0) return error.EmbeddingStageBusy;
    }
    pub fn detach(self: *DetachedDecoder, ctx: *context.CudaContext) !void {
        std.debug.assert(self.handle == null and self.budget.bytes == 0);
        try ready(ctx);
        const decoder = ctx.video_decoder_cache orelse return;
        if (comptime !has_nvdec_backend) return error.UnsupportedCachedVideoDecoder;
        if (antfly_nvdec_detach_budget(decoder, ctx, releaseDecoder, self, released) == 0) return error.CacheRetirementChanged;
        self.handle = decoder;
        self.budget = ctx.video_cache_budget;
        const admission = ctx.video_cache_budget.admission;
        ctx.video_decoder_cache = null;
        ctx.video_decoder_release = null;
        ctx.video_cache_budget = .{ .admission = admission };
    }
    pub fn clearRetired(self: *DetachedDecoder, ctx: *context.CudaContext) !void {
        const decoder = self.handle orelse return;
        if (comptime !has_nvdec_backend) return error.UnsupportedCachedVideoDecoder;
        std.debug.assert(!self.budget.quota.hasLease());
        try ctx.makeCurrent();
        if (antfly_nvdec_close_checked(decoder) != 0) return error.VideoDecoderRetirementFailed;
        self.handle = null;
        std.debug.assert(self.budget.bytes == 0);
    }
};

pub const max_frames = 60;
pub const max_duration_us = 60_000_000;
pub const Frame = struct {
    device: u64,
    pitch: u32,
    width: u32,
    height: u32,
    timestamp_us: i64,
    matrix: u32,
    full_range: u32,
    repetitions: usize = 1,
    planned_frames: usize = 0,
    /// Clockwise quarter turns from coded to displayed pixels.
    rotation: u32 = 0,
    /// One for an MSB-aligned 16-bit P016 surface, zero for NV12.
    high_depth: u32 = 0,
    /// Zero for SDR, one for PQ, two for HLG; the portable HDR policy.
    tone: u32 = 0,
    sar: PixelAspect = .{},
    /// Square-pixel size the model sees, after SAR and rotation.
    pub fn displaySize(self: Frame) ![2]u32 {
        if (self.rotation > 3) return error.UnsupportedVideoDisplay;
        const display = try @import("antfly_video").display.sarLayout(self.width, self.height, self.sar.horizontal, self.sar.vertical, @fromBackingInt(@intCast(self.rotation)));
        return .{ display.width, display.height };
    }
    /// Pixels in displayed orientation, before SAR changes their aspect.
    pub fn rasterSize(self: Frame) [2]u32 {
        return if (self.rotation & 1 != 0) .{ self.height, self.width } else .{ self.width, self.height };
    }
};
pub const PixelAspect = struct { horizontal: u32 = 1, vertical: u32 = 1 };
pub const Consumer = struct {
    context: *anyopaque,
    consume: *const fn (*anyopaque, Frame) anyerror!void,
    check: ?*const fn (*anyopaque) anyerror!void = null,
    /// Consumers opting in stage mapped pixels into owned storage and fence
    /// that staging here. Later model work need not delay surface unmapping.
    surface_ready: ?*const fn (*anyopaque) anyerror!void = null,
    /// Gemma 4 display-order sample count, available before decoder admission.
    sample_plan_ready: ?*const fn (*anyopaque, usize) anyerror!void = null,
    coalesce_repetitions: bool = false,
};
pub const Stats = struct {
    decoded_frames: usize = 0,
    selected_frames: usize = 0,
    compressed_bytes: usize = 0,
};

/// Display-order sampling. Uses presentation time, never decode order or FPS.
pub const Sampler = struct {
    end_us: i64 = max_duration_us,
    next_us: i64 = 0,
    last_us: ?i64 = null,
    count: usize = 0,
    pub fn select(self: *Sampler, pts: i64) !bool {
        if (self.last_us) |last| if (pts < last) return error.NonMonotonicVideoPresentation;
        self.last_us = pts;
        if (pts < self.next_us or pts < 0) return false;
        if (pts >= self.end_us or self.count == max_frames) return false;
        self.next_us = (@divFloor(pts, 1_000_000) + 1) * 1_000_000;
        self.count += 1;
        return true;
    }
};

pub const Sampling = enum { presentation_seconds, embedding_gemma2, gemma4 };

const nvdec_max_samples = 18_000;

fn mp4Limits(extended: bool) media.mp4.Limits {
    return .{ .max_samples = nvdec_max_samples, .max_dimension = 4096, .codecs = if (extended) std.EnumSet(media.mp4.Codec).initMany(&.{ .avc, .hevc, .av1 }) else std.EnumSet(media.mp4.Codec).initOne(.avc) };
}

fn decodeLimits(sampling: Sampling) media.mp4.Limits {
    var limits = mp4Limits(true);
    if (sampling != .presentation_seconds) {
        // Track choice belongs to the model. NVDEC capability is checked on
        // that track, so a fallback cannot change the content of the prompt.
        limits.codecs = @import("antfly_video").mp4_coded.limits.codecs;
        limits.track_limit_error = error.DecoderEnvelopeExceeded;
    }
    return limits;
}

test "model video NVDEC enforces geometry on the selected track" {
    const a = std.testing.allocator;
    const bytes = try a.dupe(u8, @embedFile("../../testdata/video/codecs/hevc-avc-tracks.mp4"));
    defer a.free(bytes);
    const config = std.mem.indexOf(u8, bytes, "avcC") orelse return error.InvalidTestFixture;
    const entry = std.mem.lastIndexOf(u8, bytes[0..config], "avc1") orelse return error.InvalidTestFixture;
    std.mem.writeInt(u16, bytes[entry + 28 ..][0..2], 5120, .big);
    const selected = try inspectEmbedding(a, bytes, .{});
    try std.testing.expectEqual(media.mp4.Codec.hevc, selected.codec);
    const first = std.mem.indexOf(u8, bytes, "hev1") orelse return error.InvalidTestFixture;
    std.mem.writeInt(u16, bytes[first + 28 ..][0..2], 5120, .big);
    try std.testing.expectError(error.DecoderEnvelopeExceeded, inspectEmbedding(a, bytes, .{}));
}

test "model video NVDEC selects the admission track before checking codec support" {
    const a = std.testing.allocator;
    const bytes = try a.dupe(u8, @embedFile("../../testdata/video/codecs/hevc-avc-tracks.mp4"));
    defer a.free(bytes);
    // Only sample descriptions are probed. Make the first video track MJPEG,
    // leaving the second AVC description eligible for a narrower filter.
    const entry = std.mem.indexOf(u8, bytes, "hev1") orelse return error.InvalidTestFixture;
    const config = std.mem.indexOfPos(u8, bytes, entry, "hvcC") orelse return error.InvalidTestFixture;
    @memcpy(bytes[entry..][0..4], "jpeg");
    @memcpy(bytes[config..][0..4], "free");
    const expected = try media.mp4.probeTrack(bytes, @import("antfly_video").mp4_coded.limits, .{});
    try std.testing.expectEqual(media.mp4.Codec.mjpeg, expected.codec);
    try std.testing.expectError(error.UnsupportedVideoFormat, inspectEmbedding(a, bytes, .{}));
    for ([_]Sampling{ .gemma4, .embedding_gemma2 }) |model| {
        const chosen = try media.mp4.probeTrack(bytes, decodeLimits(model), .{});
        try std.testing.expectEqual(expected.id, chosen.id);
        try std.testing.expectError(error.UnsupportedVideoFormat, validateTrack(chosen));
    }
}

test "embeddinggemma2 video HEVC AV1 and AVC NVDEC pixels match independent FFmpeg samples across codec changes" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const Receipt = struct { videos: []const struct { path: []const u8, frames: usize, selected_yuv420_sha256: []const []const u8 } };
    const parsed = try std.json.parseFromSlice(Receipt, a, @embedFile("../../testdata/video/codecs/receipt.json"), .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    var admission = @import("../../runtime/tier/memory.zig").AdmissionController{};
    defer {
        std.testing.expectEqual(@as(usize, 0), admission.snapshot().backend_scratch_bytes) catch @panic("NVDEC cache retained admission after context teardown");
        admission.deinit();
    }
    var compute = try cuda.CudaCompute.init(a);
    defer compute.deinit();
    // The decoder cache outlives each request but must retain exactly its own
    // lease, including when the next same-geometry clip uses another codec.
    compute.ctx.video_cache_budget.admission = .{ .controller = &admission, .limits = .{ .backend_limit_bytes = 256 * 1024 * 1024 }, .check_live_memory = false };
    const ConsumerState = struct {
        ctx: *context.CudaContext,
        expected: []const []const u8,
        count: usize = 0,
        cancel: bool = false,
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.cancel and self.count != 0) return error.Cancelled;
        }
        fn consume(raw: *anyopaque, frame: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.count >= self.expected.len) return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(i64, @intCast(self.count * 1_000_000)), frame.timestamp_us);
            const w: usize = frame.width;
            const h: usize = frame.height;
            const pitch: usize = frame.pitch;
            const surface = try std.testing.allocator.alloc(u8, pitch * h * 3 / 2);
            defer std.testing.allocator.free(surface);
            try self.ctx.driver.check(self.ctx.driver.fns.cuMemcpyDtoHAsync(surface.ptr, frame.device, surface.len, self.ctx.stream));
            try self.ctx.synchronize();
            const planar = try std.testing.allocator.alloc(u8, w * h * 3 / 2);
            defer std.testing.allocator.free(planar);
            for (0..h) |y| @memcpy(planar[y * w ..][0..w], surface[y * pitch ..][0..w]);
            for (0..h / 2) |y| for (0..w / 2) |x| {
                planar[w * h + y * (w / 2) + x] = surface[pitch * h + y * pitch + x * 2];
                planar[w * h * 5 / 4 + y * (w / 2) + x] = surface[pitch * h + y * pitch + x * 2 + 1];
            };
            var hash: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(planar, &hash, .{});
            try std.testing.expectEqualStrings(self.expected[self.count], &std.fmt.bytesToHex(hash, .lower));
            self.count += 1;
        }
    };
    for (0..2) |_| inline for (.{ "h264.mp4", "hevc-hvc1.mp4", "av1.mp4", "hevc-hev1.mp4", "hevc-hev1-inband.mp4", "hevc-avc-tracks.mp4", "hevc-aac.mp4", "h264.mp4" }) |name| {
        const expected = for (parsed.value.videos) |entry| {
            if (std.mem.eql(u8, entry.path, name)) break entry;
        } else return error.TestUnexpectedResult;
        var state = ConsumerState{ .ctx = &compute.ctx, .expected = expected.selected_yuv420_sha256 };
        const bytes = @embedFile("../../testdata/video/codecs/" ++ name);
        var prepared: PreparedEmbedding = undefined;
        try prepared.init(a, bytes, .{});
        defer prepared.deinit();
        const plan = prepared.inspection;
        try std.testing.expectEqual(expected.selected_yuv420_sha256.len, plan.frames);
        const stats = try decodeInspectedEmbedding(a, &compute.ctx, &prepared, .{ .context = &state, .consume = ConsumerState.consume, .check = ConsumerState.check });
        try std.testing.expectEqual(expected.frames, stats.decoded_frames);
        try std.testing.expectEqual(plan.frames, state.count);
        // These CFR fixtures select the same displayed pictures under both
        // model clocks. Include B-picture reorder on the Gemma4 route too.
        state.count = 0;
        _ = try decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &state, .consume = ConsumerState.consume }, .gemma4);
        try std.testing.expectEqual(plan.frames, state.count);
        if (comptime std.mem.eql(u8, name, "av1.mp4")) {
            var grouped = prepared.reader;
            grouped.packets = try groupFirstTwoAv1Packets(a, &prepared.reader);
            defer a.free(grouped.packets);
            state.count = 0;
            var decode = DecodeState{ .ctx = &compute.ctx, .consumer = .{ .context = &state, .consume = ConsumerState.consume } };
            const grouped_stats = try decodeReader(a, &decode, &grouped, .gemma4, null);
            try std.testing.expectEqual(expected.frames, grouped_stats.decoded_frames);
            try std.testing.expectEqual(plan.frames, state.count);
        }
        try std.testing.expectEqual(compute.ctx.video_cache_budget.bytes, admission.snapshot().backend_scratch_bytes);
        // Cancellation after the first selected surface must discard both the
        // decoder and its retained admission, then permit the next codec.
        if (!std.mem.eql(u8, name, "h264.mp4")) {
            state.count = 0;
            state.cancel = true;
            try std.testing.expectError(error.Cancelled, decodeInspectedEmbedding(a, &compute.ctx, &prepared, .{ .context = &state, .consume = ConsumerState.consume, .check = ConsumerState.check }));
            try std.testing.expect(compute.ctx.video_decoder_cache == null);
            try std.testing.expectEqual(@as(usize, 0), admission.snapshot().backend_scratch_bytes);
        }
    };
    inline for (.{ "hevc-10bit.mp4", "av1-10bit.mp4" }) |name| {
        _ = try inspectEmbedding(a, @embedFile("../../testdata/video/codecs/" ++ name), .{});
    }
}

pub const EmbeddingInspection = struct { width: u32, height: u32, frames: usize, selection: DisplayPlan = .{}, codec: media.mp4.Codec = .avc, display_width: u32 = 0, display_height: u32 = 0 };

test "embeddinggemma2 video container preflight shares six second sampling and cancellation" {
    const bytes = @embedFile("../../testdata/video/closed.mp4");
    const clip = try inspectEmbedding(std.testing.allocator, bytes, .{});
    try std.testing.expectEqual(@as(usize, 6), clip.frames);
    try std.testing.expect(clip.width > 0 and clip.height > 0);
    const Cancel = struct {
        fn check(_: ?*const anyopaque) anyerror!void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, inspectEmbedding(std.testing.allocator, bytes, .{ .check_fn = Cancel.check }));
    if (inspectEmbedding(std.testing.allocator, bytes[0..32], .{})) |_| return error.TestUnexpectedResult else |_| {}
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, struct {
        fn run(a: std.mem.Allocator, source: []const u8) !void {
            _ = try inspectEmbedding(a, source, .{});
        }
    }.run, .{bytes});
}

/// The source owns the borrowed metadata lease and must stay at a stable
/// address until decode and deinit. The immutable input must outlive it.
pub const PreparedEmbedding = struct {
    source: media.source.Source,
    reader: media.mp4.Reader,
    normalized: ?[]u8,
    owns_reader: bool,
    inspection: EmbeddingInspection,

    pub fn init(self: *PreparedEmbedding, allocator: std.mem.Allocator, bytes: []const u8, control: media.source.Control) !void {
        return self.initWithSharedPlan(allocator, bytes, control, null);
    }

    pub fn initWithSharedPlan(self: *PreparedEmbedding, allocator: std.mem.Allocator, bytes: []const u8, control: media.source.Control, shared: ?*const ReferencePlan) !void {
        if (bytes.len > packet_sampling.reference_max_input_bytes) return error.VideoInputTooLarge;
        self.source = .{ .allocator = allocator, .storage = .{ .borrowed = bytes }, .identity = "request-video", .limits = .{ .max_total_bytes = 512 * 1024 * 1024 }, .control = control };
        const limits = decodeLimits(.embedding_gemma2);
        const original: ?*const media.mp4.Reader = if (shared) |plan| try plan.readerFor(bytes, limits, control) else null;
        self.owns_reader = original == null;
        self.reader = if (original) |reader| reader.* else try media.mp4.Reader.init(allocator, &self.source, limits);
        self.reader.input = &self.source;
        self.reader.limits = limits;
        errdefer if (self.owns_reader) self.reader.deinit();
        const reader = &self.reader;
        try validateTrack(reader.track);
        self.normalized = try normalizeDecoderTrack(allocator, reader);
        errdefer if (self.normalized) |config| allocator.free(config);
        const selection = if (original != null) try shared.?.selectionFor(reader) else try embeddingSelection(allocator, reader);
        const frame = Frame{ .device = 0, .pitch = 0, .width = reader.track.width, .height = reader.track.height, .timestamp_us = 0, .matrix = 0, .full_range = 0, .rotation = try quarterTurns(reader.track.display_matrix), .sar = try displayAspect(allocator, reader.track) };
        const display = try frame.displaySize();
        self.inspection = .{ .width = reader.track.width, .height = reader.track.height, .frames = selection.pictures.len, .selection = selection, .codec = reader.track.codec, .display_width = display[0], .display_height = display[1] };
    }
    pub fn retainedBytes(self: *const PreparedEmbedding) usize {
        return self.source.storage.borrowed.len + std.mem.sliceAsBytes(self.reader.packets).len + (if (self.normalized) |config| config.len else 0);
    }
    pub fn deinit(self: *PreparedEmbedding) void {
        if (self.normalized) |config| self.source.allocator.free(config);
        if (self.owns_reader) self.reader.deinit();
    }
};

pub fn inspectEmbedding(allocator: std.mem.Allocator, bytes: []const u8, control: media.source.Control) !EmbeddingInspection {
    var prepared: PreparedEmbedding = undefined;
    try prepared.init(allocator, bytes, control);
    defer prepared.deinit();
    return prepared.inspection;
}

fn normalizeDecoderTrack(allocator: std.mem.Allocator, reader: *media.mp4.Reader) !?[]u8 {
    return @import("antfly_video").hevc_config.normalizeOwnedReader(allocator, reader) catch |err| return switch (err) {
        error.UnsupportedVideoProfile => error.UnsupportedVideoFormat,
        else => err,
    };
}

test "gemma4 video NVDEC declines unsupported active HEVC parameters for portable fallback" {
    const a = std.testing.allocator;
    const bytes = @embedFile("../../testdata/video/codecs/hevc-422.mp4");
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = bytes }, .identity = "hevc-sps" };
    var reader = try media.mp4.Reader.init(a, &source, decodeLimits(.gemma4));
    defer reader.deinit();
    try std.testing.expectError(error.UnsupportedVideoFormat, normalizeDecoderTrack(a, &reader));
}

fn validateTrack(track: anytype) !void {
    switch (track.codec) {
        .avc => if (track.inband_parameter_sets) return error.UnsupportedVideoFormat,
        .hevc => {
            const c = track.codec_config;
            // Main and Main 10: 4:2:0 at 8 or 10 bits, the same depth on both planes.
            if (c.len < 23 or c[1] & 0x1f > 2 or c[16] & 3 != 1 or (c[17] & 7 != 0 and c[17] & 7 != 2) or c[18] & 7 != c[17] & 7) return error.UnsupportedVideoFormat;
        },
        .av1 => {
            const c = track.codec_config;
            // Main profile 4:2:0 at 8 or 10 bits, excluding monochrome.
            if (c.len < 4 or c[1] >> 5 != 0 or c[2] & 0x30 != 0 or c[2] & 0x0c != 0x0c or c[2] & 3 == 3) return error.UnsupportedVideoFormat;
        },
        .mjpeg => return error.UnsupportedVideoFormat,
    }
    if (track.pixel_aspect.horizontal == 0 or track.pixel_aspect.vertical == 0) return error.UnsupportedVideoFormat;
    _ = try quarterTurns(track.display_matrix);
    _ = try containerColor(track.color_info);
}

/// In lowest terms. A container pasp wins; a stream's SAR applies without one.
fn displayAspect(a: std.mem.Allocator, track: media.mp4.Track) !PixelAspect {
    var horizontal = track.pixel_aspect.horizontal;
    var vertical = track.pixel_aspect.vertical;
    if (!track.pixel_aspect_declared and track.codec == .hevc) {
        if (try @import("antfly_video").hevc_config.parse(a, track.codec_config)) |signal| {
            horizontal = signal.sar.horizontal;
            vertical = signal.sar.vertical;
        }
    }
    if (!track.pixel_aspect_declared and track.codec == .avc) {
        // NVDEC can accept profiles outside the portable decoder. Its sequence
        // callback independently verifies the resolved display aspect.
        const config = @import("antfly_video").h264.configParse(a, track.avcc) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => null,
        };
        if (config) |cfg| {
            defer cfg.groups.deinit(a);
            if (cfg.color.sar) |sar| {
                horizontal = sar[0];
                vertical = sar[1];
            }
        }
    }
    const common = std.math.gcd(horizontal, vertical);
    return .{ .horizontal = horizontal / common, .vertical = vertical / common };
}

/// Orthogonal MP4 display transforms, including translation. Reflection, shear and
/// arbitrary angles stay with the portable route's rejection.
fn quarterTurns(matrix: [9]i32) !u32 {
    if (matrix[2] != 0 or matrix[5] != 0 or matrix[8] != 1073741824) return error.UnsupportedVideoFormat;
    const basis = [4]i32{ matrix[0], matrix[1], matrix[3], matrix[4] };
    if (std.mem.eql(i32, &basis, &.{ 65536, 0, 0, 65536 })) return 0;
    if (std.mem.eql(i32, &basis, &.{ 0, 65536, -65536, 0 })) return 1;
    if (std.mem.eql(i32, &basis, &.{ -65536, 0, 0, -65536 })) return 2;
    if (std.mem.eql(i32, &basis, &.{ 0, -65536, 65536, 0 })) return 3;
    return error.UnsupportedVideoFormat;
}

fn gemma4Av1DisplayPlan(allocator: std.mem.Allocator, reader: *media.mp4.Reader, counts: []const usize) !DisplayPlan {
    var display = DisplayPlan{ .pictures = try packet_sampling.gemma4Av1FromCounts(allocator, reader, counts) };
    var visible: usize = 0;
    var next: usize = 0;
    for (counts, 0..) |count, id| {
        if (next < display.pictures.len and id == display.pictures.packet_ids[next]) {
            display.visible_ordinals[next] = visible;
            next += 1;
        }
        if (count > nvdec_max_samples - visible) return error.DecoderEnvelopeExceeded;
        visible += count;
    }
    if (next != display.pictures.len) return error.UnsupportedVideoFormat;
    display.visible_count = visible;
    return display;
}

test "Gemma4 CUDA AV1 charges each coded unit in a grouped MP4 sample" {
    const a = std.testing.allocator;
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = @embedFile("../../testdata/video/codecs/av1.mp4") }, .identity = "unit-limit" };
    var reader = try media.mp4.Reader.init(a, &source, mp4Limits(true));
    defer reader.deinit();
    var grouped = reader;
    const packets = try groupFirstTwoAv1Packets(a, &reader);
    defer a.free(packets);
    grouped.packets = packets[0..1];
    try std.testing.expectError(error.DecoderEnvelopeExceeded, packet_sampling.av1OutputCountsLimited(a, &grouped, 1));
}

test "Gemma4 CUDA AV1 selects identical displays when two frames share one packet" {
    const a = std.testing.allocator;
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = @embedFile("../../testdata/video/codecs/av1.mp4") }, .identity = "visible-ordinals" };
    var reader = try media.mp4.Reader.init(a, &source, mp4Limits(true));
    defer reader.deinit();
    var merged = reader;
    merged.packets = try groupFirstTwoAv1Packets(a, &reader);
    defer a.free(merged.packets);
    var expected: DisplayPlan = undefined;
    for ([_]*media.mp4.Reader{ &reader, &merged }, 0..) |input, i| {
        const counts = try packet_sampling.av1OutputCounts(a, input);
        defer a.free(counts);
        try std.testing.expectEqual(i + 1, counts[0]);
        const plan = try gemma4Av1DisplayPlan(a, input, counts);
        if (i == 0) expected = plan else {
            try std.testing.expectEqual(expected.visible_count, plan.visible_count);
            try std.testing.expectEqualSlices(usize, expected.visible_ordinals[0..expected.pictures.len], plan.visible_ordinals[0..plan.pictures.len]);
            try std.testing.expectEqualSlices(i64, expected.pictures.timestamps(), plan.pictures.timestamps());
        }
    }
}

fn groupFirstTwoAv1Packets(a: std.mem.Allocator, reader: *const media.mp4.Reader) ![]media.mp4.Packet {
    const first = reader.packets[0];
    const second = reader.packets[1];
    try std.testing.expectEqual(first.offset + first.size, second.offset);
    const packets = try a.dupe(media.mp4.Packet, reader.packets[1..]);
    packets[0] = first;
    packets[0].size += second.size;
    packets[0].duration += second.duration;
    return packets;
}

fn embeddingSelection(a: std.mem.Allocator, reader: *media.mp4.Reader) !DisplayPlan {
    try validateDecodeSpan(reader.track, reader.packets);
    if (reader.track.codec != .av1) return referenceSelection(a, reader, reader.packets);
    const counts = packet_sampling.av1OutputCountsLimited(a, reader, nvdec_max_samples) catch |err| switch (err) {
        error.UnsupportedVideoProfile, error.InvalidVideoData => return error.UnsupportedVideoFormat,
        else => return err,
    };
    defer a.free(counts);
    var total: usize = 0;
    for (counts) |count| {
        if (count > nvdec_max_samples - total) return error.DecoderEnvelopeExceeded;
        total += count;
    }
    const Picture = struct { pts: i64, duration: u32, first_packet: usize };
    const pictures = try a.alloc(Picture, total);
    defer a.free(pictures);
    var next: usize = 0;
    for (reader.packets, counts, 0..) |packet, count, id| {
        for (0..count) |_| {
            pictures[next] = .{ .pts = packet.pts, .duration = packet.duration, .first_packet = id };
            next += 1;
        }
    }
    return referenceSelection(a, reader, pictures);
}

fn referenceSelection(a: std.mem.Allocator, reader: *media.mp4.Reader, pictures: anytype) !DisplayPlan {
    const track = reader.track;
    const ids = try @import("antfly_video").sampling.referencePictures(a, pictures, track.timescale, track.edit, reader.input.control);
    defer a.free(ids);
    var selection = DisplayPlan{ .pictures = .{ .len = ids.len } };
    for (ids, 0..) |id, i| {
        const pic = pictures[id];
        selection.pictures.packet_ids[i] = if (@hasField(@TypeOf(pic), "first_packet")) pic.first_packet else id;
        if (@hasField(@TypeOf(pic), "first_packet")) {
            // The AV1 syntax walks show_frame and show_existing_frame in
            // display order, including multiple outputs from a temporal unit.
            selection.visible_count = pictures.len;
            selection.visible_ordinals[i] = id;
            if (i != 0 and id < selection.visible_ordinals[i - 1]) return error.UnsupportedVideoFormat;
        }
        const pts = if (track.edit.source_duration != null) @max(pic.pts, track.edit.source_start) else pic.pts;
        selection.pictures.timestamps_us[i] = try timestampUs(pts, track.timescale);
    }
    return selection;
}

/// AVC/HEVC uses the source tag captured on each decoded surface. AV1 can
/// show an existing reference with a new packet, so match its visible output
/// ordinal instead. Both routes retain exact presentation timestamps and ties.
pub const DisplayPlan = struct {
    pictures: packet_sampling.Gemma4Plan = .{},
    visible_count: ?usize = null,
    visible_ordinals: [32]usize = undefined,

    fn uniqueFrames(self: *const DisplayPlan) u6 {
        const keys = if (self.visible_count != null) &self.visible_ordinals else &self.pictures.packet_ids;
        var count: u6 = 0;
        for (keys[0..self.pictures.len], 0..) |key, index| {
            if (index == 0 or key != keys[index - 1]) count += 1;
        }
        return count;
    }
};
/// Presentation selection and normalized reader from the same immutable MP4.
pub const ReferencePlan = struct {
    original: *const media.mp4.Reader,
    frame_units: usize,
    largest_picture: u64,
    plan: DisplayPlan,

    fn readerFor(self: *const ReferencePlan, bytes: []const u8, limits: media.mp4.Limits, control: media.source.Control) !*const media.mp4.Reader {
        const source = self.original.input.storage;
        if (source != .borrowed or source.borrowed.ptr != bytes.ptr or source.borrowed.len != bytes.len) return error.InvalidVideoReaderSelection;
        // Enforce CUDA geometry limits and the bound track identity without
        // expanding sample tables or selecting a different track.
        try control.check();
        if (!std.meta.eql(self.original.limits.codecs, limits.codecs)) {
            const track = try media.mp4.probeTrack(bytes, limits, control);
            if (track.codec != self.original.track.codec or track.id != self.original.track.id) return error.InvalidVideoReaderSelection;
        }
        try limits.validateDimensions(self.original.track);
        if (self.original.packets.len > limits.max_samples) return limits.track_limit_error;
        return self.original;
    }

    fn selectionFor(self: *const ReferencePlan, reader: *media.mp4.Reader) !DisplayPlan {
        try validateDecodeSpan(reader.track, reader.packets);
        if (self.frame_units > nvdec_max_samples or (self.plan.visible_count orelse 0) > nvdec_max_samples or self.largest_picture > 4096 * 4096) return error.DecoderEnvelopeExceeded;
        var plan = self.plan;
        for (plan.pictures.ids(), 0..) |packet_id, i| {
            if (packet_id >= reader.packets.len or (plan.visible_count != null and i != 0 and plan.visible_ordinals[i] < plan.visible_ordinals[i - 1])) return error.UnsupportedVideoFormat;
            const pts = reader.packets[packet_id].pts;
            plan.pictures.timestamps_us[i] = try timestampUs(if (reader.track.edit.source_duration != null) @max(pts, reader.track.edit.source_start) else pts, reader.track.timescale);
        }
        return plan;
    }
};
const SelectedPackets = struct {
    plan: DisplayPlan,
    displayed: usize = 0,
    repetitions: usize = 0,
    next: usize = 0,
    timestamp_us: i64 = 0,

    fn select(self: *SelectedPackets, tag: i64) !bool {
        const av1 = self.plan.visible_count != null;
        const key: usize = if (av1) self.displayed else std.math.cast(usize, tag) orelse return error.InvalidVideoTimestamp;
        self.displayed += 1;
        const keys = if (av1) &self.plan.visible_ordinals else &self.plan.pictures.packet_ids;
        if (self.next == self.plan.pictures.len or keys[self.next] != key) return false;
        self.timestamp_us = self.plan.pictures.timestamps_us[self.next];
        const start = self.next;
        while (self.next < self.plan.pictures.len and keys[self.next] == key) self.next += 1;
        self.repetitions = self.next - start;
        return true;
    }
};

test "Gemma4 packet selection spans a 45-second edit and identifies tied PTS by packet" {
    const a = std.testing.allocator;
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = @embedFile("../../testdata/video/closed.mp4") }, .identity = "selection" };
    var original = try media.mp4.Reader.init(a, &source, .{});
    defer original.deinit();
    var reader = original;
    reader.track.timescale = 1000;
    reader.track.edit = .{ .source_start = 123, .source_duration = 45000 };
    var packets: [48]media.mp4.Packet = @splat(reader.packets[0]);
    // Reverse decode order so ordinal selection cannot pass this oracle.
    for (&packets, 0..) |*packet, i| {
        packet.pts = 123 + (@as(i64, @intCast(45 -| i))) * 1000;
        packet.duration = 1000;
    }
    packets[47].pts = 122;
    reader.packets = &packets;
    const selection = try packet_sampling.gemma4Pictures(&reader, reader.packets, source.control);
    const ids = selection.ids();
    try std.testing.expectEqual(@as(usize, 32), ids.len);
    var plan = SelectedPackets{ .plan = .{ .pictures = selection } };
    try std.testing.expect(!try plan.select(47));
    try std.testing.expect(!try plan.select(46)); // same PTS as selected packet 45
    for (ids, 0..) |id, index| {
        const second = index * 44 / 31;
        try std.testing.expectEqual(45 - second, id);
        try std.testing.expect(try plan.select(@intCast(id)));
        try std.testing.expectEqual(@as(i64, @intCast(second * std.time.us_per_s)), plan.timestamp_us);
    }
    try std.testing.expect(!try plan.select(0)); // edit end is exclusive
}

const DecodeState = struct {
    ctx: *context.CudaContext,
    consumer: Consumer,
    sampler: Sampler = .{},
    selected_packets: ?SelectedPackets = null,
    avc_packet_count: ?usize = null,
    displayed_packets: std.StaticBitSet(nvdec_max_samples) = .empty,
    stats: Stats = .{},
    failure: ?anyerror = null,
    rotation: u32 = 0,
    sar: PixelAspect = .{},
    fn wantsFrame(self: *DecodeState, tag: i64) !bool {
        if (self.avc_packet_count) |count| {
            const id = std.math.cast(usize, tag) orelse return error.UnsupportedVideoFormat;
            if (id >= count or self.displayed_packets.isSet(id)) return error.UnsupportedVideoFormat;
            self.displayed_packets.set(id);
        }
        if (self.selected_packets) |*plan| return plan.select(tag);
        return self.sampler.select(tag);
    }

    fn checkStatus(self: *DecodeState, status: c_int) !void {
        if (self.failure) |err| return err;
        if (self.ctx.video_cache_budget.failure) |err| return err;
        try checkStatusCode(status);
    }
    fn callback(user_data: *anyopaque, device: u64, pitch: u32, width: u32, height: u32, pts: i64, matrix: u32, full_range: u32, bit_depth: u32, transfer: u32) callconv(.c) c_int {
        const self: *@This() = @ptrCast(@alignCast(user_data));
        if (self.failure != null) return -1;
        if (self.consumer.check) |check| check(self.consumer.context) catch |err| {
            self.failure = err;
            return -1;
        };
        if (device == 0) {
            self.stats.decoded_frames += 1;
            return if (self.wantsFrame(pts) catch |err| {
                self.failure = err;
                return -1;
            }) 1 else 0;
        }
        const repetitions = if (self.selected_packets) |selection| selection.repetitions else 1;
        for (0..if (self.consumer.coalesce_repetitions) @as(usize, 1) else repetitions) |_| {
            self.consumer.consume(self.consumer.context, .{ .device = device, .pitch = pitch, .width = width, .height = height, .planned_frames = if (self.selected_packets) |*selection| selection.plan.pictures.len else 0, .timestamp_us = if (self.selected_packets) |*plan| plan.timestamp_us else pts, .matrix = matrix, .full_range = full_range, .rotation = self.rotation, .sar = self.sar, .high_depth = @intFromBool(bit_depth == 10), .tone = if (transfer == 16) 1 else if (transfer == 18) 2 else 0, .repetitions = if (self.consumer.coalesce_repetitions) repetitions else 1 }) catch |err| {
                self.failure = err;
                break;
            };
        }
        // A staging fence may complete before queued vision execution. Error
        // paths always drain the stream before releasing a mapped surface.
        if (self.failure == null and self.consumer.surface_ready != null) {
            self.consumer.surface_ready.?(self.consumer.context) catch |err| {
                self.failure = err;
            };
        }
        if (self.failure != null or self.consumer.surface_ready == null) {
            // Returning to NVDEC unmaps the surface. If the stream cannot be
            // drained, the worker cannot safely return it to the decoder.
            self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        }
        if (self.failure != null) return -1;
        self.stats.selected_frames += repetitions;
        return 1;
    }
};

fn checkStatusCode(status: c_int) !void {
    return switch (status) {
        0 => {},
        1 => error.NvdecUnavailable,
        2 => error.UnsupportedVideoFormat,
        4 => error.VideoConsumerFailed,
        5 => error.OutOfMemory,
        7 => error.DecoderEnvelopeExceeded,
        else => error.VideoDecodeFailed,
    };
}

pub fn decodeMp4(allocator: std.mem.Allocator, ctx: *context.CudaContext, bytes: []const u8, consumer: Consumer) !Stats {
    return decodeMp4Sampled(allocator, ctx, bytes, consumer, .presentation_seconds);
}

pub fn decodeMp4Sampled(allocator: std.mem.Allocator, ctx: *context.CudaContext, bytes: []const u8, consumer: Consumer, sampling: Sampling) !Stats {
    if (!build_options.enable_cuda or builtin.os.tag != .linux) return error.UnsupportedVideoBackend;
    if (bytes.len > packet_sampling.reference_max_input_bytes) return error.VideoInputTooLarge;
    var state = DecodeState{ .ctx = ctx, .consumer = consumer };
    var source = media.source.Source{ .allocator = allocator, .storage = .{ .borrowed = bytes }, .identity = "request-video", .limits = .{ .max_total_bytes = 512 * 1024 * 1024 }, .control = .{ .context = &state, .check_fn = sourceCheck } };
    var reader = try media.mp4.Reader.init(allocator, &source, decodeLimits(sampling));
    defer reader.deinit();
    try validateTrack(reader.track);
    const normalized = try normalizeDecoderTrack(allocator, &reader);
    defer if (normalized) |config| allocator.free(config);
    return decodeReader(allocator, &state, &reader, sampling, null);
}

pub fn decodeInspectedEmbedding(allocator: std.mem.Allocator, ctx: *context.CudaContext, prepared: *const PreparedEmbedding, consumer: Consumer) !Stats {
    if (!build_options.enable_cuda or builtin.os.tag != .linux) return error.UnsupportedVideoBackend;
    var state = DecodeState{ .ctx = ctx, .consumer = consumer };
    // Decode has its own payload read limits and cancellation owner. The
    // preflight owner keeps the validated packet table and codec data live.
    var source = media.source.Source{ .allocator = allocator, .storage = prepared.source.storage, .identity = prepared.source.identity, .limits = prepared.source.limits, .control = .{ .context = &state, .check_fn = sourceCheck } };
    var reader = prepared.reader;
    reader.input = &source;
    return decodeReader(allocator, &state, &reader, .embedding_gemma2, prepared.inspection.selection);
}

fn decodeReader(allocator: std.mem.Allocator, state: *DecodeState, reader: *media.mp4.Reader, sampling: Sampling, selection: ?DisplayPlan) !Stats {
    const ctx = state.ctx;
    ctx.video_cache_budget.failure = null;
    const track = reader.track;
    const color = try containerColor(track.color_info);
    state.rotation = try quarterTurns(track.display_matrix);
    state.sar = try displayAspect(allocator, track);
    _ = try (Frame{ .device = 0, .pitch = 0, .width = track.width, .height = track.height, .timestamp_us = 0, .matrix = 0, .full_range = 0, .rotation = state.rotation, .sar = state.sar }).displaySize();
    if (reader.packets.len == 0) return error.EmptyVideo;
    if (sampling == .gemma4) {
        try validateDecodeSpan(track, reader.packets);
    } else if (sampling == .presentation_seconds) state.sampler.end_us = try validateTimeline(track, reader.packets);
    // NVDEC resolves active SPS/PPS itself and rejects unsupported sequences
    // before allocating surfaces. Sample the progressive access-unit timeline.
    // Validate the one-picture-per-sample contract against the display callbacks.
    if (sampling == .gemma4) {
        const plan: DisplayPlan = if (track.codec == .av1) av1: {
            const counts = packet_sampling.av1OutputCountsLimited(allocator, reader, nvdec_max_samples) catch |err| switch (err) {
                error.UnsupportedVideoProfile, error.InvalidVideoData => return error.UnsupportedVideoFormat,
                else => return err,
            };
            defer allocator.free(counts);
            break :av1 try gemma4Av1DisplayPlan(allocator, reader, counts);
        } else .{ .pictures = try packet_sampling.gemma4Pictures(reader, reader.packets, reader.input.control) };
        state.selected_packets = .{ .plan = plan };
        if (state.consumer.sample_plan_ready) |ready| try ready(state.consumer.context, plan.pictures.len);
        if (track.codec == .avc) state.avc_packet_count = reader.packets.len;
    }
    if (sampling == .embedding_gemma2) {
        state.selected_packets = .{ .plan = selection orelse try embeddingSelection(allocator, reader) };
        if (track.codec == .avc) state.avc_packet_count = reader.packets.len;
    }
    if (ctx.prepared_cache_funding == null and ctx.video_cache_budget.quota == .prepared) return error.UnpreparedDecoderAdmission;
    const prepared_sequence: ?Sequence = if (ctx.prepared_cache_funding) |funding|
        funding.decoder_sequence orelse return error.UnpreparedDecoderAdmission
    else
        null;
    if (ctx.prepared_cache_funding) |funding| {
        const epoch = funding.boundary orelse return error.InvalidPreparedCacheState;
        if (try epoch.isSealed()) return error.RetirementEpochSealed;
        try ctx.video_cache_budget.validateCleanup(.{ .boundary = epoch });
    }
    try ctx.makeCurrent();
    if (ctx.video_decoder_cache == null) {
        try openDecoderOwned(&ctx.video_decoder_cache, ctx.stream, state, DecodeState.callback);
        ctx.video_decoder_release = closeDecoderOwned;
    }
    const decoder = ctx.video_decoder_cache;
    antfly_nvdec_set_budget(decoder.?, ctx, reserveDecoder, releaseDecoder);
    var succeeded = false;
    defer {
        if (ctx.prepared_cache_funding) |funding| {
            const epoch = funding.boundary orelse @import("antfly_platform").inference_process_supervisor.restartWorker();
            ctx.video_cache_budget.validateCleanup(.{ .boundary = epoch }) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        }
        if (succeeded) {
            if (antfly_nvdec_finish_checked(decoder.?) != 0) @import("antfly_platform").inference_process_supervisor.restartWorker();
        } else {
            if (ctx.prepared_cache_funding != null) {
                // Consumer/copy failure may follow real stream work. Both the
                // checked fence and actual decoder death precede currentB quota.
                ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                if (antfly_nvdec_close_checked(decoder.?) != 0) @import("antfly_platform").inference_process_supervisor.restartWorker();
            } else closeDecoderOwned(decoder.?);
            ctx.video_decoder_cache = null;
            ctx.video_decoder_release = null;
        }
    }
    if (antfly_nvdec_expect_sequence(decoder.?, if (prepared_sequence) |*sequence| sequence else null) == 0) return error.EmbeddingStageBusy;
    const codec: c_int = switch (track.codec) {
        .avc => 4,
        .hevc => 8,
        .av1 => 11,
        .mjpeg => return error.UnsupportedVideoFormat,
    };
    try state.checkStatus(antfly_nvdec_begin(decoder.?, ctx.stream, state, DecodeState.callback, track.width, track.height, codec, color.matrix, color.range, color.transfer, color.primaries, state.sar.horizontal, state.sar.vertical, @intFromBool(track.pixel_aspect_declared), nvdec_max_samples));
    var annex: std.ArrayList(u8) = .empty;
    defer annex.deinit(allocator);
    const headers = try parserHeaders(allocator, &annex, track);
    if (headers.len != 0) try state.checkStatus(antfly_nvdec_packet(decoder.?, headers.ptr, @intCast(headers.len), 0, .configuration));
    for (reader.packets, 0..) |packet, index| {
        try reader.input.control.check();
        var lease = try reader.readPacket(index);
        defer lease.deinit();
        const pts = if (state.selected_packets != null) @as(i64, @intCast(index)) else try timestampUs(packet.pts, track.timescale);
        var units = try ParserUnits.init(allocator, &annex, track, lease.bytes);
        while (try units.next(reader.input.control)) |unit| {
            try state.checkStatus(antfly_nvdec_packet(decoder.?, unit.ptr, @intCast(unit.len), pts, .sample));
        }
        state.stats.compressed_bytes += lease.bytes.len;
    }
    const result = antfly_nvdec_packet(decoder.?, null, 0, 0, .end_of_stream);
    if (state.failure) |err| return err;
    try state.checkStatus(result);
    if (state.selected_packets) |plan| {
        if (plan.plan.visible_count) |expected| if (expected != plan.displayed) return error.UnsupportedVideoFormat;
        if (plan.next != plan.plan.pictures.len) return error.VideoDecodeFailed;
    }
    if (state.avc_packet_count) |count| if (state.stats.decoded_frames != count) return error.UnsupportedVideoFormat;
    if (state.stats.selected_frames == 0) return error.EmptyVideo;
    succeeded = true;
    return state.stats;
}

fn timestampUs(ticks: i64, timescale: u32) !i64 {
    if (timescale == 0) return error.InvalidVideoTimestamp;
    return std.math.cast(i64, @divFloor(@as(i128, ticks) * 1_000_000, timescale)) orelse error.InvalidVideoTimestamp;
}

// NVDEC's work envelope bounds elapsed coded time, including preroll. The
// Gemma sampler sends packet identities to NVDEC, so its clock origin is free.
fn validateDecodeSpan(track: media.mp4.Track, packets: []const media.mp4.Packet) !void {
    if (track.timescale == 0) return error.InvalidVideoTimestamp;
    if (packets.len == 0) return error.EmptyVideo;
    var start: i128 = packets[0].pts;
    var end = start;
    for (packets) |packet| {
        start = @min(start, packet.pts);
        end = @max(end, @as(i128, packet.pts) + packet.duration);
    }
    const duration = @max(end - start, @as(i128, track.edit.source_duration orelse 0));
    if (duration * std.time.us_per_s > @as(i128, max_duration_us) * track.timescale) return error.VideoDurationExceeded;
}

fn validateTimeline(track: media.mp4.Track, packets: []const media.mp4.Packet) !i64 {
    if (track.timescale == 0) return error.InvalidVideoTimestamp;
    const max_ticks = @as(i128, max_duration_us) * track.timescale;
    var end_us: i64 = max_duration_us;
    if (track.edit.source_duration) |duration| {
        const end_ticks = @as(i128, track.edit.source_start) + duration;
        if (end_ticks * 1_000_000 > max_ticks) return error.VideoDurationExceeded;
        if (end_ticks <= 0) return error.EmptyVideo;
        end_us = try timestampUs(std.math.cast(i64, end_ticks) orelse return error.InvalidVideoTimestamp, track.timescale);
    }
    for (packets) |packet| {
        // Validate even negative preroll before handing timestamps to the C ABI.
        _ = try timestampUs(packet.pts, track.timescale);
        if ((@as(i128, packet.pts) + packet.duration) * 1_000_000 > max_ticks) return error.VideoDurationExceeded;
    }
    return end_us;
}

test "NVDEC rejects an oversized coded frame cropped to the allowed display width" {
    const bytes = @embedFile("../../testdata/video/h264-cropped-coded-width.mp4");
    const track = try media.mp4.probeTrack(bytes, decodeLimits(.embedding_gemma2), .{});
    try std.testing.expectEqual(4096, track.width);
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try @import("cuda_compute.zig").CudaCompute.init(a);
    defer compute.deinit();
    const Capture = struct {
        fn unexpected(_: *anyopaque, _: Frame) !void {
            return error.TestUnexpectedResult;
        }
    };
    try std.testing.expectError(error.DecoderEnvelopeExceeded, decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &compute, .consume = Capture.unexpected }, .embedding_gemma2));
}

test "gemma4 video NVDEC samples a short HEVC fragment at a nonzero decode time" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try @import("cuda_compute.zig").CudaCompute.init(a);
    defer compute.deinit();
    const Capture = struct {
        count: usize = 0,
        planned: ?usize = null,
        fn prepare(raw: *anyopaque, count: usize) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(self.planned == null);
            self.planned = count;
        }
        fn accept(raw: *anyopaque, frame: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(?usize, frame.planned_frames), self.planned);
            try std.testing.expectEqual(@as(i64, @intCast(self.count)) * std.time.us_per_s, frame.timestamp_us);
            self.count += 1;
        }
    };
    var capture = Capture{};
    const stats = try decodeMp4Sampled(a, &compute.ctx, @embedFile("../../testdata/video/hevc-fragmented.mp4"), .{ .context = &capture, .consume = Capture.accept, .sample_plan_ready = Capture.prepare }, .gemma4);
    try std.testing.expectEqual(@as(usize, 4), stats.selected_frames);
    try std.testing.expectEqual(@as(?usize, stats.selected_frames), capture.planned);
    try std.testing.expectEqual(@as(usize, 16), stats.decoded_frames);
}

test "video timeline rejects overflow and samples only the declared edit interval" {
    const track = media.mp4.Track{ .id = 1, .timescale = 1000, .width = 160, .height = 96, .avcc = &.{}, .nal_length_bytes = 4, .display_matrix = @splat(0), .edit = .{ .source_duration = 1500 } };
    const packets = [_]media.mp4.Packet{.{ .offset = 0, .size = 1, .dts = 0, .media_pts = 0, .pts = 0, .duration = 6000, .sync = true }};
    var shifted = packets;
    shifted[0].pts = 120_000;
    try validateDecodeSpan(track, &shifted);
    shifted[0].duration = 60_001;
    try std.testing.expectError(error.VideoDurationExceeded, validateDecodeSpan(track, &shifted));
    var sampler = Sampler{ .end_us = try validateTimeline(track, &packets) };
    try std.testing.expect(try sampler.select(0));
    try std.testing.expect(try sampler.select(1_000_000));
    try std.testing.expect(!try sampler.select(1_500_000));
    try std.testing.expect(!try sampler.select(2_000_000));
    try std.testing.expectError(error.InvalidVideoTimestamp, timestampUs(std.math.minInt(i64), 1));
    try std.testing.expectError(error.InvalidVideoTimestamp, timestampUs(0, 0));
    var bad = packets;
    bad[0].pts = std.math.minInt(i64);
    try std.testing.expectError(error.InvalidVideoTimestamp, validateTimeline(track, &bad));
    bad[0].pts = 60000;
    try std.testing.expectError(error.VideoDurationExceeded, validateTimeline(track, &bad));
}

test "video MP4 indexing releases leases on allocation failure and enforces limits" {
    const Runner = struct {
        fn run(a: std.mem.Allocator) !void {
            var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = @embedFile("../../testdata/video/closed.mp4") }, .identity = "fixture" };
            defer std.debug.assert(source.retained_bytes == 0);
            var reader = try media.mp4.Reader.init(a, &source, .{});
            defer reader.deinit();
            try std.testing.expectEqual(@as(usize, 60), reader.packets.len);
            for (reader.packets, 0..) |packet, i| {
                var lease = try reader.readPacket(i);
                defer lease.deinit();
                try std.testing.expectEqual(packet.size, lease.bytes.len);
            }
        }
    };
    try Runner.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
    for ([_]media.mp4.Limits{ .{ .max_samples = 59 }, .{ .max_dimension = 32 }, .{ .max_metadata_bytes = 8 }, .{ .max_boxes = 1 }, .{ .max_index_bytes = 8 }, .{ .max_packet_bytes = 1 } }) |limits| {
        var source = media.source.Source{ .allocator = std.testing.allocator, .storage = .{ .borrowed = @embedFile("../../testdata/video/closed.mp4") }, .identity = "fixture" };
        try std.testing.expectError(error.ResourceLimitExceeded, media.mp4.Reader.init(std.testing.allocator, &source, limits));
        try std.testing.expectEqual(@as(usize, 0), source.retained_bytes);
    }
}

test "video MP4 truncated and mutated containers stay bounded and release leases" {
    const Runner = struct {
        fn probe(bytes: []const u8) !void {
            var source = media.source.Source{ .allocator = std.testing.allocator, .storage = .{ .borrowed = bytes }, .identity = "malformed" };
            defer std.debug.assert(source.retained_bytes == 0);
            var reader = media.mp4.Reader.init(std.testing.allocator, &source, .{ .max_samples = 128, .max_boxes = 256 }) catch return;
            defer reader.deinit();
            for (reader.packets) |packet| {
                try std.testing.expect(packet.offset <= bytes.len);
                try std.testing.expect(packet.size <= bytes.len - packet.offset);
            }
        }
    };
    const original = @embedFile("../../testdata/video/closed.mp4");
    // Every truncation point, then deterministic byte corruption across both
    // metadata and payload. Successful parses must still have bounded indexes.
    for (0..original.len) |len| try Runner.probe(original[0..len]);
    const mutated = try std.testing.allocator.dupe(u8, original);
    defer std.testing.allocator.free(mutated);
    for (0..original.len) |i| {
        mutated[i] ^= 0xff;
        try Runner.probe(mutated);
        mutated[i] = original[i];
    }
}
const Color = struct { matrix: c_int = -1, range: c_int = -1, transfer: c_int = -1, primaries: c_int = -1 };
fn containerColor(bytes: []const u8) !Color {
    if (bytes.len == 0) return .{};
    if (bytes.len < 10) return error.UnsupportedVideoContainerColor;
    const nclx = std.mem.eql(u8, bytes[0..4], "nclx");
    if ((!nclx and !std.mem.eql(u8, bytes[0..4], "nclc")) or (nclx and bytes.len != 11) or (!nclx and bytes.len != 10)) return error.UnsupportedVideoContainerColor;
    const primaries = std.mem.readInt(u16, bytes[4..6], .big);
    const transfer = std.mem.readInt(u16, bytes[6..8], .big);
    const matrix = std.mem.readInt(u16, bytes[8..10], .big);
    const hdr = transfer == 16 or transfer == 18;
    if (hdr) {
        if (!((matrix == 9 and primaries == 9) or (matrix == 1 and primaries == 1))) return error.UnsupportedVideoContainerColor;
    } else if ((primaries != 1 and primaries != 2 and primaries != 5 and primaries != 6) or
        (transfer != 1 and transfer != 2 and transfer != 6 and transfer != 13) or
        (matrix != 1 and matrix != 2 and matrix != 5 and matrix != 6)) return error.UnsupportedVideoContainerColor;
    if (nclx and bytes[10] & 127 != 0) return error.UnsupportedVideoContainerColor;
    return .{
        .matrix = if (matrix == 2) -1 else matrix,
        .range = if (nclx) @intCast(bytes[10] >> 7) else -1,
        .transfer = if (transfer == 2) -1 else transfer,
        .primaries = if (primaries == 2) -1 else primaries,
    };
}

test "video container color accepts SDR and consistent HDR, and rejects the rest" {
    try std.testing.expectEqual(Color{ .matrix = 1, .range = 1, .transfer = 1, .primaries = 1 }, try containerColor("nclx" ++ [_]u8{ 0, 1, 0, 1, 0, 1, 128 }));
    try std.testing.expectEqual(Color{ .matrix = 6, .transfer = 6, .primaries = 6 }, try containerColor("nclc" ++ [_]u8{ 0, 6, 0, 6, 0, 6 }));
    try std.testing.expectEqual(Color{ .matrix = 9, .range = 0, .transfer = 18, .primaries = 9 }, try containerColor("nclx" ++ [_]u8{ 0, 9, 0, 18, 0, 9, 0 }));
    try std.testing.expectError(error.UnsupportedVideoContainerColor, containerColor("nclx" ++ [_]u8{ 0, 9, 0, 16, 0, 6, 0 }));
    try std.testing.expectError(error.UnsupportedVideoContainerColor, containerColor("nclx" ++ [_]u8{ 0, 9, 0, 1, 0, 9, 0 }));
    try std.testing.expectError(error.UnsupportedVideoContainerColor, containerColor("nclx"));
}

test "NVDEC display geometry applies SAR before quarter turns" {
    var frame = Frame{ .device = 0, .pitch = 0, .width = 64, .height = 48, .timestamp_us = 0, .matrix = 0, .full_range = 0, .sar = .{ .horizontal = 2, .vertical = 1 } };
    try std.testing.expectEqual([2]u32{ 128, 48 }, try frame.displaySize());
    frame.rotation = try quarterTurns(.{ 0, 65536, 0, -65536, 0, 0, 0, 0, 1073741824 });
    try std.testing.expectEqual([2]u32{ 48, 128 }, try frame.displaySize());
    try std.testing.expectEqual([2]u32{ 48, 64 }, frame.rasterSize());
    try std.testing.expectError(error.UnsupportedVideoFormat, quarterTurns(.{ 65536, 0, 0, 0, -65536, 0, 0, 0, 1073741824 }));
}

fn sourceCheck(user_data: ?*const anyopaque) !void {
    const state: *const DecodeState = @ptrCast(@alignCast(user_data.?));
    if (state.consumer.check) |check| try check(state.consumer.context);
}
fn appendNal(a: std.mem.Allocator, out: *std.ArrayList(u8), bytes: []const u8) !void {
    if (bytes.len == 0 or bytes.len > 16 * 1024 * 1024 or out.items.len + bytes.len + 4 > 32 * 1024 * 1024) return error.InvalidVideoPacket;
    try out.appendSlice(a, &.{ 0, 0, 0, 1 });
    try out.appendSlice(a, bytes);
}
fn avccHeaders(a: std.mem.Allocator, out: *std.ArrayList(u8), bytes: []const u8) !void {
    if (bytes.len < 7 or bytes[0] != 1) return error.InvalidVideoConfiguration;
    var cursor: usize = 6;
    var count: usize = bytes[5] & 31;
    for (0..2) |group| {
        if (group == 1) {
            if (cursor == bytes.len) return error.InvalidVideoConfiguration;
            count = bytes[cursor];
            cursor += 1;
        }
        if (count == 0) return error.InvalidVideoConfiguration;
        for (0..count) |_| {
            if (bytes.len - cursor < 2) return error.InvalidVideoConfiguration;
            const len = std.mem.readInt(u16, bytes[cursor..][0..2], .big);
            cursor += 2;
            if (len > bytes.len - cursor) return error.InvalidVideoConfiguration;
            try appendNal(a, out, bytes[cursor..][0..len]);
            cursor += len;
        }
    }
}
fn hvccHeaders(a: std.mem.Allocator, out: *std.ArrayList(u8), bytes: []const u8) !void {
    if (bytes.len < 23 or bytes[0] != 1) return error.InvalidVideoConfiguration;
    var cursor: usize = 23;
    for (0..bytes[22]) |_| {
        if (bytes.len - cursor < 3) return error.InvalidVideoConfiguration;
        const count = std.mem.readInt(u16, bytes[cursor + 1 ..][0..2], .big);
        cursor += 3;
        for (0..count) |_| {
            if (bytes.len - cursor < 2) return error.InvalidVideoConfiguration;
            const len = std.mem.readInt(u16, bytes[cursor..][0..2], .big);
            cursor += 2;
            if (len < 2 or len > bytes.len - cursor) return error.InvalidVideoConfiguration;
            try appendNal(a, out, bytes[cursor..][0..len]);
            cursor += len;
        }
    }
    if (cursor != bytes.len) return error.InvalidVideoConfiguration;
}

fn annexPacket(a: std.mem.Allocator, out: *std.ArrayList(u8), bytes: []const u8, length_bytes: u3) !void {
    if (length_bytes != 1 and length_bytes != 2 and length_bytes != 4) return error.InvalidVideoPacket;
    var cursor: usize = 0;
    while (cursor < bytes.len) {
        if (bytes.len - cursor < length_bytes) return error.InvalidVideoPacket;
        var len: usize = 0;
        for (bytes[cursor..][0..length_bytes]) |byte| len = (len << 8) | byte;
        cursor += length_bytes;
        if (len > bytes.len - cursor) return error.InvalidVideoPacket;
        try appendNal(a, out, bytes[cursor..][0..len]);
        cursor += len;
    }
}

const PreprocessProgram = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @embedFile("video_preprocess.ptx");
}, .{ .patches = "video_patches", .rgb8 = "video_rgb8", .rgb8_swscale601 = "video_rgb8_swscale601" });

pub const Preprocessor = struct {
    ctx: *context.CudaContext,
    program: PreprocessProgram,
    pub fn init(a: std.mem.Allocator, ctx: *context.CudaContext) !Preprocessor {
        _ = a;
        var program: PreprocessProgram = .{};
        try program.init(ctx);
        return .{ .ctx = ctx, .program = program };
    }
    pub fn deinit(self: *Preprocessor) void {
        self.program.deinit(self.ctx);
    }
    pub fn rgb8(self: *Preprocessor, compute: *cuda.CudaCompute, frame: Frame) !ops.CT {
        return self.rgb8UsingFunction(compute, frame, self.program.function(.rgb8));
    }
    /// Optional upstream RGB8 rounding for SDR limited-range BT.601 only.
    /// Other matrices/depths/ranges retain the existing portable color policy.
    pub fn rgb8Gemma4(self: *Preprocessor, compute: *cuda.CudaCompute, frame: Frame) !ops.CT {
        return self.rgb8WithSwscale601(compute, frame, @import("antfly_platform").env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_VIDEO_SWSCALE_RGB", false));
    }

    pub fn rgb8WithSwscale601(self: *Preprocessor, compute: *cuda.CudaCompute, frame: Frame, enabled: bool) !ops.CT {
        const supported = frame.high_depth == 0 and frame.tone == 0 and frame.full_range == 0 and
            (frame.matrix == 2 or frame.matrix == 5 or frame.matrix == 6);
        return self.rgb8UsingFunction(compute, frame, if (enabled and supported) self.program.function(.rgb8_swscale601) else self.program.function(.rgb8));
    }
    fn rgb8UsingFunction(self: *Preprocessor, compute: *cuda.CudaCompute, frame: Frame, function: driver.CUfunction) !ops.CT {
        if (frame.device == 0 or frame.width == 0 or frame.height == 0 or frame.width > 4096 or frame.height > 4096 or frame.pitch < frame.width or frame.width % 2 != 0 or frame.height % 2 != 0) return error.InvalidVideoGeometry;
        const raster = frame.rasterSize();
        const output = try compute.createEmbeddingGemma2Tensor(&.{ raster[1], raster[0], 3 }, .u8);
        const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(output));
        const cb = compute.computeBackend();
        errdefer cb.free(output);
        var src = frame.device;
        var dst = tensor.buffer.ptr;
        var sizes = [_]u32{ frame.pitch, frame.width, frame.height, frame.matrix, frame.full_range, frame.rotation, frame.high_depth, frame.tone };
        var args: [10]?*anyopaque = undefined;
        args[0] = &src;
        args[1] = &dst;
        for (&sizes, 2..) |*value, i| args[i] = value;
        try self.ctx.launchKernel(function, (frame.width * frame.height * 3 + 255) / 256, 1, 1, 256, 1, 1, 0, self.ctx.stream, &args, null);
        self.ctx.noteKernelLaunch();
        return output;
    }
    pub fn patches(self: *Preprocessor, cb: *const ops.ComputeBackend, frame: Frame, width: u32, height: u32, patch: u32, mean: [3]f32, stddev: [3]f32) !ops.CT {
        if (frame.device == 0 or frame.width == 0 or frame.height == 0 or frame.width > 4096 or frame.height > 4096 or frame.pitch < frame.width) return error.InvalidVideoGeometry;
        if (patch == 0 or width == 0 or height == 0 or width % patch != 0 or height % patch != 0 or width > 4096 or height > 4096) return error.InvalidVideoGeometry;
        const shape = [_]i32{ @intCast((width / patch) * (height / patch)), @intCast(patch * patch * 3) };
        const output = (try cb.allocUninitF32Shape(&shape)) orelse return error.UnsupportedVideoBackend;
        errdefer cb.free(output);
        const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(output));
        var src = frame.device;
        var dst = tensor.buffer.ptr;
        var sizes = [_]u32{ frame.pitch, frame.width, frame.height, width, height, patch, frame.matrix, frame.full_range, frame.rotation, frame.high_depth, frame.tone };
        var normalization = mean ++ stddev;
        var args: [19]?*anyopaque = undefined;
        args[0] = &src;
        args[1] = &dst;
        for (&sizes, 2..) |*value, i| args[i] = value;
        for (&normalization, 13..) |*value, i| args[i] = value;
        try self.ctx.launchKernel(self.program.function(.patches), (width * height * 3 + 255) / 256, 1, 1, 256, 1, 1, 0, self.ctx.stream, &args, null);
        self.ctx.noteKernelLaunch();
        return output;
    }
};

test "gemma4 video RGB matches independent PyAV BT601 fixture and preserves fallback" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const nv12 = @embedFile("../../testdata/video/gemma4-rgb601.nv12");
    const expected = @embedFile("../../testdata/video/gemma4-rgb601.rgb");
    const width = 32;
    const height = 16;
    var compute = try cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .gemma4);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var preprocess = try Preprocessor.init(a, &compute.ctx);
    defer preprocess.deinit();
    var buffer = try @import("buffer.zig").DeviceBuffer.alloc(&compute.ctx, nv12.len);
    defer buffer.free(&compute.ctx);
    try buffer.copyFromHost(&compute.ctx, nv12);
    for ([_]u32{ 2, 5, 6 }) |matrix| for (0..4) |rotation| {
        const frame: Frame = .{ .device = buffer.ptr, .pitch = width, .width = width, .height = height, .timestamp_us = 0, .matrix = matrix, .full_range = 0, .rotation = @intCast(rotation) };
        const before = cb.trainingRuntimeStats();
        const rgb = try preprocess.rgb8WithSwscale601(&compute, frame, true);
        defer cb.free(rgb);
        try std.testing.expectEqual(before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
        const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(rgb));
        var actual: [width * height * 3]u8 = undefined;
        try tensor.buffer.copyToHost(&compute.ctx, &actual);
        try compute.ctx.synchronize();
        const raster = frame.rasterSize();
        for (0..raster[1]) |y| for (0..raster[0]) |x| {
            const source_x = switch (rotation) {
                1 => y,
                2 => width - 1 - x,
                3 => width - 1 - y,
                else => x,
            };
            const source_y = switch (rotation) {
                1 => height - 1 - x,
                2 => height - 1 - y,
                3 => x,
                else => y,
            };
            const i = (y * raster[0] + x) * 3;
            const j = (source_y * width + source_x) * 3;
            try std.testing.expectEqualSlices(u8, expected[j..][0..3], actual[i..][0..3]);
        };
    };
    for ([_]Frame{
        .{ .device = buffer.ptr, .pitch = width, .width = width, .height = height, .timestamp_us = 0, .matrix = 1, .full_range = 0 },
        .{ .device = buffer.ptr, .pitch = width, .width = width, .height = height, .timestamp_us = 0, .matrix = 6, .full_range = 1 },
        .{ .device = buffer.ptr, .pitch = width, .width = width, .height = height, .timestamp_us = 0, .matrix = 9, .full_range = 0, .tone = 1 },
    }) |frame| {
        const original = try preprocess.rgb8(&compute, frame);
        defer cb.free(original);
        const fallback = try preprocess.rgb8WithSwscale601(&compute, frame, true);
        defer cb.free(fallback);
        const disabled = try preprocess.rgb8WithSwscale601(&compute, frame, false);
        defer cb.free(disabled);
        var bytes: [3][width * height * 3]u8 = undefined;
        for ([_]ops.CT{ original, fallback, disabled }, 0..) |value, i| {
            const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(value));
            try tensor.buffer.copyToHost(&compute.ctx, &bytes[i]);
        }
        try compute.ctx.synchronize();
        try std.testing.expectEqualSlices(u8, &bytes[0], &bytes[1]);
        try std.testing.expectEqualSlices(u8, &bytes[0], &bytes[2]);
    }
}

test "gemma4 real video exports decoded RGB parity fixture" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const env = @import("antfly_platform").env;
    const path = env.getenv("ANTFLY_GEMMA4_VIDEO_PARITY_INPUT") orelse return error.SkipZigTest;
    const output = env.getenv("ANTFLY_GEMMA4_VIDEO_PARITY_OUTPUT") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const compat = @import("../../io/compat.zig");
    const bytes = try compat.cwd().readFileAlloc(compat.io(), path, a, .limited(64 * 1024 * 1024));
    defer a.free(bytes);
    var compute = try cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .gemma4);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var preprocess = try Preprocessor.init(a, &compute.ctx);
    defer preprocess.deinit();
    const CaptureFrames = struct {
        compute: *cuda.CudaCompute,
        cb: *const ops.ComputeBackend,
        preprocess: *Preprocessor,
        output: []const u8,
        count: usize = 0,
        fn consume(raw: *anyopaque, frame: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const rgb = try self.preprocess.rgb8WithSwscale601(self.compute, frame, @import("antfly_platform").env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_VIDEO_SWSCALE_RGB", false));
            defer self.cb.free(rgb);
            const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(rgb));
            const values = try std.testing.allocator.alloc(u8, @as(usize, frame.width) * frame.height * 3);
            defer std.testing.allocator.free(values);
            try tensor.buffer.copyToHost(&self.compute.ctx, values);
            const nv12 = try std.testing.allocator.alloc(u8, @as(usize, frame.pitch) * frame.height * 3 / 2);
            defer std.testing.allocator.free(nv12);
            const source: @import("buffer.zig").DeviceBuffer = .{ .ptr = frame.device, .len = nv12.len };
            try source.copyToHost(&self.compute.ctx, nv12);
            try self.compute.ctx.synchronize();
            const frame_base = try std.fmt.allocPrint(std.testing.allocator, "{s}/{d}", .{ self.output, self.count });
            defer std.testing.allocator.free(frame_base);
            const rgb_path = try std.fmt.allocPrint(std.testing.allocator, "{s}.rgb", .{frame_base});
            defer std.testing.allocator.free(rgb_path);
            const nv12_path = try std.fmt.allocPrint(std.testing.allocator, "{s}.nv12", .{frame_base});
            defer std.testing.allocator.free(nv12_path);
            const metadata_path = try std.fmt.allocPrint(std.testing.allocator, "{s}.json", .{frame_base});
            defer std.testing.allocator.free(metadata_path);
            const meta = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .width = frame.width, .height = frame.height, .pitch = frame.pitch, .matrix = frame.matrix, .full_range = frame.full_range, .high_depth = frame.high_depth, .tone = frame.tone, .timestamp_us = frame.timestamp_us }, .{});
            defer std.testing.allocator.free(meta);
            try compat.cwd().writeFile(compat.io(), .{ .sub_path = rgb_path, .data = values });
            try compat.cwd().writeFile(compat.io(), .{ .sub_path = nv12_path, .data = nv12 });
            try compat.cwd().writeFile(compat.io(), .{ .sub_path = metadata_path, .data = meta });
            self.count += 1;
        }
    };
    var capture = CaptureFrames{ .compute = &compute, .cb = &cb, .preprocess = &preprocess, .output = output };
    const stats = try decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &capture, .consume = CaptureFrames.consume }, .gemma4);
    try std.testing.expect(capture.count > 0);
    try std.testing.expectEqual(stats.selected_frames, capture.count);
}

test "video CUDA scalar clamps preserve bounds without host transfers" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    var values: [513]f32 = undefined;
    for (&values, 0..) |*value, i| value.* = (@as(f32, @floatFromInt(i)) - 256) / 32;
    values[0] = -std.math.inf(f32);
    values[1] = std.math.nan(f32);
    values[512] = std.math.inf(f32);
    const input = try cb.fromFloat32Shape(&values, &.{ 3, 171 });
    defer cb.free(input);
    for ([_]?f32{ null, -0.3 }) |lo| for ([_]?f32{ null, 0.7 }) |hi| {
        const before = cb.trainingRuntimeStats();
        const output = (try cb.clampScalar(input, lo, hi)) orelse return error.MissingCudaClamp;
        defer cb.free(output);
        try std.testing.expectEqual(before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
        try std.testing.expectEqual(before.h2d_bytes, cb.trainingRuntimeStats().h2d_bytes);
        const shape = try cb.tensorShape(output, a);
        defer a.free(shape);
        try std.testing.expectEqualSlices(i64, &.{ 3, 171 }, shape);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        for (values, actual) |value, got| {
            var expected = value;
            if (lo) |bound| expected = @max(expected, bound);
            if (hi) |bound| expected = @min(expected, bound);
            if (std.math.isNan(expected)) try std.testing.expect(std.math.isNan(got)) else try std.testing.expectEqual(expected, got);
        }
    };
    const unchanged = try cb.toFloat32(input, a);
    defer a.free(unchanged);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&values), std.mem.sliceAsBytes(unchanged));
}

test "video CUDA vision attention matches CPU softmax across frames and long sequences" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    for ([_][3]usize{ .{ 2, 513, 64 }, .{ 1, 33, 128 } }) |size| {
        const batch, const seq, const dim = size;
        const heads = 2;
        const hidden = heads * dim;
        const n = batch * seq * hidden;
        const q = try a.alloc(f32, n);
        defer a.free(q);
        const k = try a.alloc(f32, n);
        defer a.free(k);
        const v = try a.alloc(f32, n);
        defer a.free(v);
        for (q, k, v, 0..) |*qq, *kk, *vv, i| {
            qq.* = @as(f32, @floatFromInt(i % 37)) / 11 - 1.5;
            kk.* = @as(f32, @floatFromInt((i * 13) % 53)) / 17 - 1.4;
            vv.* = @as(f32, @floatFromInt((i * 7) % 31)) / 9 - 1.6;
        }
        const shape = [_]i32{ @intCast(batch * seq), @intCast(hidden) };
        const qt = try cb.fromFloat32Shape(q, &shape);
        defer cb.free(qt);
        const kt = try cb.fromFloat32Shape(k, &shape);
        defer cb.free(kt);
        const vt = try cb.fromFloat32Shape(v, &shape);
        defer cb.free(vt);
        const before = cb.trainingRuntimeStats();
        const result = try cb.scaledDotProductAttentionUnmaskedF32(qt, kt, vt, batch, seq, heads, dim);
        defer cb.free(result);
        try std.testing.expectEqual(before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
        try std.testing.expectEqual(before.h2d_bytes, cb.trainingRuntimeStats().h2d_bytes);
        const actual = try cb.toFloat32(result, a);
        defer a.free(actual);
        const scores = try a.alloc(f64, seq);
        defer a.free(scores);
        for (0..batch) |b| for (0..heads) |head| for ([_]usize{ 0, seq / 2, seq - 1 }) |row| {
            const base = (b * seq + row) * hidden + head * dim;
            var maximum: f64 = -std.math.inf(f64);
            for (scores, 0..) |*score, col| {
                score.* = 0;
                for (0..dim) |d| score.* += @as(f64, q[base + d]) * k[(b * seq + col) * hidden + head * dim + d];
                score.* /= @sqrt(@as(f64, @floatFromInt(dim)));
                maximum = @max(maximum, score.*);
            }
            var denominator: f64 = 0;
            for (scores) |*score| {
                score.* = @exp(score.* - maximum);
                denominator += score.*;
            }
            for (0..dim) |d| {
                var expected: f64 = 0;
                for (scores, 0..) |score, col| expected += score * v[(b * seq + col) * hidden + head * dim + d];
                try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected / denominator)), actual[base + d], 0.00001);
            }
        };
    }
}

test "video CUDA weight widening matches all FP16 and BF16 values and uploads compact bytes" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    const halves = try a.alloc(u16, 65536);
    defer a.free(halves);
    for (halves, 0..) |*bits, i| bits.* = @intCast(i);
    for ([_]@import("../../backends/tensor.zig").DType{ .f16, .bf16 }) |dtype| {
        const tensor = @import("../../backends/tensor.zig").Tensor{
            .name = "widening-test",
            .data = std.mem.sliceAsBytes(halves),
            .dtype = dtype,
            .shape = &.{65536},
            .allocator = a,
            .owns_data = false,
            .owns_shape = false,
        };
        const before = cb.trainingRuntimeStats();
        const output = try compute.upload16BitAsF32(&tensor);
        defer cb.free(output);
        try std.testing.expectEqual(@as(u64, 65536 * 2), cb.trainingRuntimeStats().h2d_bytes - before.h2d_bytes);
        try std.testing.expectEqual(before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        for (halves, actual) |bits, got| {
            const expected: f32 = if (dtype == .f16) @floatCast(@as(f16, @bitCast(bits))) else @bitCast(@as(u32, bits) << 16);
            if (std.math.isNan(expected)) try std.testing.expect(std.math.isNan(got)) else try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(got)));
        }
    }
}

test "video sampling uses display timestamps and bounds output" {
    var s = Sampler{};
    try std.testing.expect(!try s.select(-100));
    try std.testing.expect(try s.select(0));
    try std.testing.expect(!try s.select(33_333));
    try std.testing.expect(try s.select(1_050_000));
    try std.testing.expect(!try s.select(1_950_000));
    try std.testing.expect(try s.select(3_100_000));
    try std.testing.expectError(error.NonMonotonicVideoPresentation, s.select(3_000_000));
    try std.testing.expect(!try s.select(max_duration_us));
}
test "video packets reject truncated lengths and preserve NAL boundaries" {
    const a = std.testing.allocator;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try annexPacket(a, &out, &.{ 0, 0, 0, 2, 0x65, 0x42, 0, 0, 0, 1, 0x06 }, 4);
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 1, 0x65, 0x42, 0, 0, 0, 1, 0x06 }, out.items);
    try std.testing.expectError(error.InvalidVideoPacket, annexPacket(a, &out, &.{ 0, 0, 0, 2, 0x65 }, 4));
    try std.testing.expectError(error.InvalidVideoPacket, annexPacket(a, &out, &.{ 0, 0 }, 4));
    try std.testing.expectError(error.InvalidVideoConfiguration, avccHeaders(a, &out, &.{ 1, 0, 0, 0, 0, 1, 0 }));
}

test "video NVDEC CUDA decodes into resident patches" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try cuda.CudaCompute.init(a);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var preprocess = try Preprocessor.init(a, &compute.ctx);
    defer preprocess.deinit();
    const TestConsumer = struct {
        cb: *const ops.ComputeBackend,
        preprocess: *Preprocessor,
        timestamps: [max_frames]i64 = undefined,
        count: usize = 0,
        last: ?ops.CT = null,
        fn consume(user_data: *anyopaque, frame: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(user_data));
            const out = try self.preprocess.patches(self.cb, frame, 48, 48, 16, .{ 0, 0, 0 }, .{ 1, 1, 1 });
            if (self.last) |last| self.cb.free(last);
            self.last = out;
            self.timestamps[self.count] = frame.timestamp_us;
            self.count += 1;
        }
    };
    var consumer = TestConsumer{ .cb = &cb, .preprocess = &preprocess };
    defer if (consumer.last) |last| cb.free(last);
    const before = cb.trainingRuntimeStats();
    const stats = try decodeMp4(a, &compute.ctx, @embedFile("../../testdata/video/closed.mp4"), .{ .context = &consumer, .consume = TestConsumer.consume });
    const after = cb.trainingRuntimeStats();
    try std.testing.expectEqual(before.d2h_bytes, after.d2h_bytes);
    try std.testing.expectEqual(before.h2d_bytes, after.h2d_bytes);
    try std.testing.expect(stats.decoded_frames > stats.selected_frames);
    try std.testing.expect(stats.selected_frames > 0);
    try std.testing.expectEqual(stats.selected_frames, consumer.count);
    // Independent packet-index oracle: presentation order differs from DTS for
    // this closed-GOP fixture, and EOS must flush the final reordered pictures.
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = @embedFile("../../testdata/video/closed.mp4") }, .identity = "oracle" };
    var reader = try media.mp4.Reader.init(a, &source, .{});
    defer reader.deinit();
    const times = try a.alloc(i64, reader.packets.len);
    defer a.free(times);
    var reordered = false;
    for (reader.packets, times) |packet, *time| {
        time.* = @intCast(@divFloor(@as(i128, packet.pts) * 1_000_000, reader.track.timescale));
        if (packet.pts != packet.dts) reordered = true;
    }
    try std.testing.expect(reordered);
    std.mem.sort(i64, times, {}, std.sort.asc(i64));
    var sampler = Sampler{};
    var selected: usize = 0;
    for (times) |time| if (try sampler.select(time)) {
        try std.testing.expectEqual(time, consumer.timestamps[selected]);
        selected += 1;
    };
    try std.testing.expectEqual(selected, consumer.count);
    const first_pixels = try cb.toFloat32(consumer.last.?, a);
    defer a.free(first_pixels);
    consumer.count = 0;
    const reused_before = cb.trainingRuntimeStats();
    const repeated = try decodeMp4(a, &compute.ctx, @embedFile("../../testdata/video/closed.mp4"), .{ .context = &consumer, .consume = TestConsumer.consume });
    try std.testing.expectEqual(stats, repeated);
    try std.testing.expectEqual(reused_before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
    try std.testing.expectEqual(reused_before.h2d_bytes, cb.trainingRuntimeStats().h2d_bytes);
    const repeated_pixels = try cb.toFloat32(consumer.last.?, a);
    defer a.free(repeated_pixels);
    try std.testing.expectEqualSlices(f32, first_pixels, repeated_pixels);
    const edited = try a.dupe(u8, @embedFile("../../testdata/video/closed.mp4"));
    defer a.free(edited);
    const elst = std.mem.indexOf(u8, edited, "elst").?;
    const mvhd = std.mem.indexOf(u8, edited, "mvhd").?;
    try std.testing.expectEqual(@as(u8, 0), edited[elst + 4]);
    try std.testing.expectEqual(@as(u32, 1), std.mem.readInt(u32, edited[elst + 8 ..][0..4], .big));
    const movie_scale = std.mem.readInt(u32, edited[mvhd + 16 ..][0..4], .big);
    std.mem.writeInt(u32, edited[elst + 12 ..][0..4], movie_scale * 3 / 2, .big);
    consumer.count = 0;
    const trimmed = try decodeMp4(a, &compute.ctx, edited, .{ .context = &consumer, .consume = TestConsumer.consume });
    try std.testing.expectEqual(@as(usize, 2), trimmed.selected_frames);
    try std.testing.expectEqual(stats.decoded_frames, trimmed.decoded_frames);
    const Stop = struct {
        fn consume(_: *anyopaque, _: Frame) !void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, decodeMp4(a, &compute.ctx, @embedFile("../../testdata/video/closed.mp4"), .{ .context = &consumer, .consume = Stop.consume }));
    try std.testing.expect(compute.ctx.video_decoder_cache == null);
    consumer.count = 0;
    const recovered = try decodeMp4(a, &compute.ctx, @embedFile("../../testdata/video/closed.mp4"), .{ .context = &consumer, .consume = TestConsumer.consume });
    try std.testing.expectEqual(stats, recovered);
    try std.testing.expectError(error.UnsupportedVideoFormat, decodeMp4(a, &compute.ctx, @embedFile("../../testdata/video/bframes.mp4"), .{ .context = &consumer, .consume = Stop.consume }));
    for (consumer.timestamps[1..consumer.count], consumer.timestamps[0 .. consumer.count - 1]) |next, prev| try std.testing.expect(next > prev);
    const pixels = try cb.toFloat32(consumer.last.?, a);
    defer a.free(pixels);
    for (pixels) |value| try std.testing.expect(std.math.isFinite(value) and value >= 0 and value <= 1.00001);
}

test "video NVDEC library unwind metadata survives consecutive CUDA contexts" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const Noop = struct {
        fn consume(_: *anyopaque, _: Frame) !void {}
        fn decodeOnce(allocator: std.mem.Allocator) !Stats {
            var compute = try cuda.CudaCompute.init(allocator);
            defer compute.deinit();
            var token: u8 = 0;
            return decodeMp4(allocator, &compute.ctx, @embedFile("../../testdata/video/closed.mp4"), .{ .context = &token, .consume = consume });
        }
    };
    const first = try Noop.decodeOnce(a);
    // SafeAllocator captures a stack on free. Before RTLD_NODELETE this walked
    // cached libnvcuvid EH metadata after its mapping had been unloaded.
    const probe = try a.alloc(u8, 1);
    a.free(probe);
    const second = try Noop.decodeOnce(a);
    try std.testing.expectEqual(first, second);
}

test "video CUDA preprocessing matches CPU RGB resize and planar patches" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try cuda.CudaCompute.init(a);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var preprocess = try Preprocessor.init(a, &compute.ctx);
    defer preprocess.deinit();
    const width = 8;
    const height = 6;
    const pitch = 12;
    var nv12: [pitch * height * 3 / 2]u8 = undefined;
    for (&nv12, 0..) |*value, i| value.* = @intCast((i * 37 + 23) % 256);
    var buffer = try @import("buffer.zig").DeviceBuffer.alloc(&compute.ctx, nv12.len);
    defer buffer.free(&compute.ctx);
    try buffer.copyFromHost(&compute.ctx, &nv12);
    const mean = [3]f32{ 0.1, 0.2, 0.3 };
    const deviation = [3]f32{ 0.8, 0.7, 0.6 };
    for ([_]u32{ 1, 6 }) |matrix| for ([_]u32{ 0, 1 }) |full| {
        var rgb: [width * height * 3]u8 = undefined;
        const kr: f64 = if (matrix == 1) 0.2126 else 0.299;
        const kb: f64 = if (matrix == 1) 0.0722 else 0.114;
        for (0..height) |y| for (0..width) |x| {
            var yy: f64 = @floatFromInt(nv12[y * pitch + x]);
            const uv = pitch * height + (y / 2) * pitch + (x / 2) * 2;
            var u = @as(f64, @floatFromInt(nv12[uv])) - 128;
            var v = @as(f64, @floatFromInt(nv12[uv + 1])) - 128;
            if (full == 0) {
                yy = (yy - 16) * (255.0 / 219.0);
                u *= 255.0 / 224.0;
                v *= 255.0 / 224.0;
            }
            const values = [3]f64{ yy + 2 * (1 - kr) * v, yy - 2 * kb * (1 - kb) / (1 - kr - kb) * u - 2 * kr * (1 - kr) / (1 - kr - kb) * v, yy + 2 * (1 - kb) * u };
            for (values, 0..) |value, c| rgb[(y * width + x) * 3 + c] = @intFromFloat(@round(std.math.clamp(value, 0, 255)));
        };
        for ([_][2]u32{ .{ 6, 4 }, .{ 12, 8 } }) |size| {
            const reference = try @import("../../pipelines/image.zig").preprocessImageViewRectScaledWithResample(a, .{ .data = &rgb, .width = width, .height = height, .format = .rgb8 }, size[0], size[1], mean, deviation, 1.0 / 255.0, .bilinear);
            defer a.free(reference);
            const output = try preprocess.patches(&cb, .{ .device = buffer.ptr, .pitch = pitch, .width = width, .height = height, .timestamp_us = 0, .matrix = matrix, .full_range = full }, size[0], size[1], 2, mean, deviation);
            defer cb.free(output);
            const actual = try cb.toFloat32(output, a);
            defer a.free(actual);
            for (0..size[1] / 2) |gy| for (0..size[0] / 2) |gx| for (0..3) |c| for (0..2) |py| for (0..2) |px| {
                const index = (((gy * (size[0] / 2) + gx) * 3 + c) * 2 + py) * 2 + px;
                const expected = reference[c * size[0] * size[1] + (gy * 2 + py) * size[0] + gx * 2 + px];
                try std.testing.expectApproxEqAbs(expected, actual[index], 0.00002);
            };
        }
    };
}

test "video CUDA kernels match CPU for full and limited range SDR HDR and quarter turns" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const video = @import("antfly_video");
    var compute = try cuda.CudaCompute.init(a);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var preprocess = try Preprocessor.init(a, &compute.ctx);
    defer preprocess.deinit();
    // Rectangular rasters also catch quarter-turn shape and indexing mistakes.
    const width = 8;
    const height = 6;
    for ([_]u32{ 0, 1 }) |high| {
        const pitch = width * (high + 1);
        var storage: [width * height * 3]u8 = undefined;
        const surface = storage[0 .. pitch * height * 3 / 2];
        if (high != 0) {
            for (0..surface.len / 2) |i| std.mem.writeInt(u16, surface[i * 2 ..][0..2], @intCast((64 + (i * 61) % 877) << 6), .little);
            // Full-range PQ regression: without 1020/1023 scaling this saturated
            // sample rendered red=34, versus zero in the portable reference.
            for (0..2) |y| for (0..2) |x| std.mem.writeInt(u16, surface[y * pitch + x * 2 ..][0..2], 256 << 6, .little);
            std.mem.writeInt(u16, surface[pitch * height ..][0..2], 959 << 6, .little);
            std.mem.writeInt(u16, surface[pitch * height + 2 ..][0..2], 798 << 6, .little);
        } else {
            for (surface, 0..) |*byte, i| byte.* = @intCast(16 + (i * 61) % 220);
        }
        var buffer = try @import("buffer.zig").DeviceBuffer.alloc(&compute.ctx, surface.len);
        defer buffer.free(&compute.ctx);
        try buffer.copyFromHost(&compute.ctx, surface);
        for ([_]u32{ 0, 1 }) |full| for ([_]video.tone.Policy{ .none, .pq_reinhard_100, .hlg_reinhard_100 }) |policy| for ([_]u32{ 0, 1, 2, 3 }) |rotation| {
            const matrix: u32 = if (policy == .none) 1 else 9;
            const frame = Frame{ .device = buffer.ptr, .pitch = pitch, .width = width, .height = height, .timestamp_us = 0, .matrix = matrix, .full_range = full, .high_depth = high, .tone = @backingInt(policy), .rotation = rotation };
            const format: video.apple.Format = if (high != 0) (if (full != 0) .p010_full else .p010_video) else (if (full != 0) .nv12_full else .nv12_video);
            const borrowed = video.preparation.BorrowedFrame{ .host = .{
                .width = width,
                .height = height,
                .bit_depth = if (high != 0) 10 else 8,
                .format = format,
                .planes = .{
                    .{ .bytes = surface[0 .. pitch * height], .stride = pitch, .width = width, .height = height },
                    .{ .bytes = surface[pitch * height ..], .stride = pitch, .width = width / 2, .height = height / 2 },
                },
            } };
            // Exercise the independent preparation path, including its f64 HDR
            // transfer, gamut conversion and full-range bit-depth normalization.
            var reference = try borrowed.display(a, .{ .width = width, .height = height, .matrix = if (policy == .none) .bt709 else .bt2020_ncl, .tone_mapping = policy, .rotation = @fromBackingInt(rotation) }, .{});
            defer reference.deinit(a);
            const output = try preprocess.patches(&cb, frame, reference.width, reference.height, 2, .{ 0, 0, 0 }, .{ 1, 1, 1 });
            defer cb.free(output);
            const actual = try cb.toFloat32(output, a);
            defer a.free(actual);
            for (0..reference.height / 2) |gy| for (0..reference.width / 2) |gx| for (0..3) |c| for (0..2) |py| for (0..2) |px| {
                const dx = gx * 2 + px;
                const dy = gy * 2 + py;
                const index = (((gy * (reference.width / 2) + gx) * 3 + c) * 2 + py) * 2 + px;
                const expected = @as(f32, @floatFromInt(reference.bytes[(dy * reference.width + dx) * 3 + c])) / 255;
                try std.testing.expectApproxEqAbs(expected, actual[index], 1.5 / 255.0);
            };
            const rgb = try preprocess.rgb8(&compute, frame);
            defer cb.free(rgb);
            const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(rgb));
            var actual_rgb: [width * height * 3]u8 = undefined;
            try tensor.buffer.copyToHost(&compute.ctx, &actual_rgb);
            for (reference.bytes, actual_rgb) |expected, value| {
                try std.testing.expect(@abs(@as(i16, expected) - @as(i16, value)) <= 1);
            }
        };
    }
}

test "video CUDA kernel cost by depth and tone" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    if (!@import("antfly_platform").env.getenvBoolDefault("ANTFLY_VIDEO_KERNEL_BENCH", false)) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try cuda.CudaCompute.init(a);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var preprocess = try Preprocessor.init(a, &compute.ctx);
    defer preprocess.deinit();
    const events = try compute.ctx.createProfileEventPair();
    defer compute.ctx.destroyProfileEventPair(events);
    const width = 3840;
    const height = 2160;
    const pitch = width * 2;
    const surface = try a.alloc(u8, pitch * height * 3 / 2);
    defer a.free(surface);
    for (surface, 0..) |*value, i| value.* = @truncate(i *% 2654435761 >> 13);
    var buffer = try @import("buffer.zig").DeviceBuffer.alloc(&compute.ctx, surface.len);
    defer buffer.free(&compute.ctx);
    try buffer.copyFromHost(&compute.ctx, surface);
    for ([_]struct { high: u32, tone: u32, full: u32 = 0, name: []const u8 }{ .{ .high = 0, .tone = 0, .name = "8-bit SDR" }, .{ .high = 1, .tone = 0, .name = "10-bit SDR" }, .{ .high = 1, .tone = 1, .name = "PQ" }, .{ .high = 1, .tone = 2, .name = "HLG" }, .{ .high = 1, .tone = 1, .full = 1, .name = "full-range PQ" }, .{ .high = 1, .tone = 2, .full = 1, .name = "full-range HLG" } }) |case| {
        for (0..4) |round| {
            const start = @import("antfly_platform").time.monotonicNs();
            try compute.ctx.recordProfileStart(events);
            const output = try preprocess.patches(&cb, .{ .device = buffer.ptr, .pitch = pitch, .width = width, .height = height, .timestamp_us = 0, .matrix = if (case.tone != 0) 9 else 1, .full_range = case.full, .high_depth = case.high, .tone = case.tone }, 960, 544, 16, .{ 0, 0, 0 }, .{ 1, 1, 1 });
            try compute.ctx.recordProfileEnd(events);
            // Readback fences both events. Their interval excludes host copy time.
            const values = try cb.toFloat32(output, a);
            defer a.free(values);
            const elapsed = @import("antfly_platform").time.monotonicNs() - start;
            const device_us = try compute.ctx.readProfileEventPairUs(events);
            cb.free(output);
            var sum: f64 = 0;
            for (values) |value| sum += value;
            try std.testing.expect(std.math.isFinite(sum));
            if (round != 0) std.debug.print("video kernel bench {s}: {d:.3} ms CUDA interval, {d:.2} ms including readback, 960x544 from 4K\n", .{ case.name, @as(f64, @floatFromInt(device_us)) / 1000, @as(f64, @floatFromInt(elapsed)) / 1e6 });
        }
    }
}

test "NVDEC decodes Main 10 HDR and rotated HEVC with its display metadata" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try cuda.CudaCompute.init(a);
    defer compute.deinit();
    const Expected = struct { name: []const u8, high: u32, tone: u32, rotation: u32, sar: u32 = 1 };
    const Seen = struct {
        expected: Expected,
        frames: usize = 0,
        fn consume(raw: *anyopaque, frame: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.expected.high, frame.high_depth);
            try std.testing.expectEqual(self.expected.tone, frame.tone);
            try std.testing.expect(frame.rotation % 2 == self.expected.rotation % 2);
            try std.testing.expectEqual(self.expected.sar, frame.sar.horizontal);
            try std.testing.expectEqual(@as(u32, 1), frame.sar.vertical);
            self.frames += 1;
        }
    };
    inline for ([_]Expected{
        .{ .name = "hevc-10bit.mp4", .high = 1, .tone = 0, .rotation = 0 },
        .{ .name = "hevc-hlg.mp4", .high = 1, .tone = 2, .rotation = 0 },
        .{ .name = "hevc-pq.mp4", .high = 1, .tone = 1, .rotation = 0 },
        .{ .name = "hevc-rot90.mp4", .high = 0, .tone = 0, .rotation = 3 },
        .{ .name = "hevc-hlg-rot90.mp4", .high = 1, .tone = 2, .rotation = 3 },
        .{ .name = "hevc-sar192-inband.mp4", .high = 0, .tone = 0, .rotation = 0, .sar = 2 },
        .{ .name = "hevc-multi-sps192.mp4", .high = 0, .tone = 0, .rotation = 0, .sar = 2 },
    }) |expected| {
        var seen = Seen{ .expected = expected };
        _ = decodeMp4(a, &compute.ctx, @embedFile("../../testdata/video/codecs/" ++ expected.name), .{ .context = &seen, .consume = Seen.consume }) catch |err| {
            std.debug.print("NVDEC fixture {s} failed: {s}\n", .{ expected.name, @errorName(err) });
            return err;
        };
        try std.testing.expect(seen.frames != 0);
    }
}

test "video PTX matches its checked source" {
    const source = @embedFile("video_preprocess.cu");
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(source, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    const prefix = "// source-sha256: ";
    try std.testing.expectEqualStrings(&hex, @embedFile("video_preprocess.ptx")[prefix.len..][0..64]);
    try std.testing.expect(std.mem.indexOf(u8, @embedFile("video_preprocess.ptx"), ".version 7.8\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, @embedFile("video_preprocess.ptx"), "release 11.8") != null);
}

test "embeddinggemma2 video sampling matches fractional FPS and uniformly caps the entire clip" {
    const a = std.testing.allocator;
    const ordinals = @import("antfly_video").sampling.referenceOrdinals;
    const fractional = try ordinals(a, 180, 6_006_000, 1_000_000);
    defer a.free(fractional);
    try std.testing.expectEqualSlices(usize, &.{ 0, 29, 59, 89, 119, 149 }, fractional);
    const capped = try ordinals(a, 1800, 60_000_000, 1_000_000);
    defer a.free(capped);
    try std.testing.expectEqual(@as(usize, 32), capped.len);
    try std.testing.expectEqual(@as(usize, 1770), capped[31]);
}

test "EmbeddingGemma2 resolves repeated slots and separate outputs from one AV1 packet" {
    var s = SelectedPackets{ .plan = .{ .pictures = .{ .len = 4 } } };
    @memcpy(s.plan.pictures.packet_ids[0..4], &[_]usize{ 2, 2, 2, 4 });
    s.plan.visible_count = 4;
    @memcpy(s.plan.visible_ordinals[0..4], &[_]usize{ 1, 1, 2, 3 });
    @memset(s.plan.pictures.timestamps_us[0..4], 0);
    try std.testing.expect(!try s.select(2));
    try std.testing.expect(try s.select(2));
    try std.testing.expectEqual(2, s.repetitions);
    try std.testing.expect(try s.select(2));
    try std.testing.expect(try s.select(4));
    try std.testing.expectEqual(4, s.next);
}

test "embeddinggemma2 video CUDA RGB and bicubic patches match the CPU torchvision path" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .embedding_gemma2);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var preprocess = try Preprocessor.init(a, &compute.ctx);
    defer preprocess.deinit();
    const width = 128;
    const height = 96;
    const pitch = 132;
    var nv12: [pitch * height * 3 / 2]u8 = undefined;
    for (&nv12, 0..) |*value, i| value.* = @intCast((i * 37 + 23) % 256);
    var buffer = try @import("buffer.zig").DeviceBuffer.alloc(&compute.ctx, nv12.len);
    defer buffer.free(&compute.ctx);
    try buffer.copyFromHost(&compute.ctx, &nv12);
    const mean = [3]f32{ 0, 0, 0 };
    const deviation = [3]f32{ 1, 1, 1 };
    // Same independent 256-value source oracle as the existing Module RGB
    // fixture, not PixelScaleStorage.scale (the production implementation).
    const source_bits = @embedFile("../../testdata/embeddinggemma2_pixel_source_bf16.bin");
    var source_boundary_differences: usize = 0;
    for ([_]u32{ 1, 6 }) |matrix| for ([_]u32{ 0, 1 }) |full| {
        var rgb: [width * height * 3]u8 = undefined;
        const kr: f64 = if (matrix == 1) 0.2126 else 0.299;
        const kb: f64 = if (matrix == 1) 0.0722 else 0.114;
        for (0..height) |y| for (0..width) |x| {
            var yy: f64 = @floatFromInt(nv12[y * pitch + x]);
            const uv = pitch * height + (y / 2) * pitch + (x / 2) * 2;
            var u = @as(f64, @floatFromInt(nv12[uv])) - 128;
            var v = @as(f64, @floatFromInt(nv12[uv + 1])) - 128;
            if (full == 0) {
                yy = (yy - 16) * (255.0 / 219.0);
                u *= 255.0 / 224.0;
                v *= 255.0 / 224.0;
            }
            const values = [3]f64{ yy + 2 * (1 - kr) * v, yy - 2 * kb * (1 - kb) / (1 - kr - kb) * u - 2 * kr * (1 - kr) / (1 - kr - kb) * v, yy + 2 * (1 - kb) * u };
            for (values, 0..) |value, c| rgb[(y * width + x) * 3 + c] = @intFromFloat(@round(std.math.clamp(value, 0, 255)));
        };
        for ([_][2]u32{ .{ 48, 48 }, .{ 96, 48 }, .{ 192, 144 } }) |size| {
            const reference = try @import("../../pipelines/image.zig").preprocessImageViewRectScaledWithResample(a, .{ .data = &rgb, .width = width, .height = height, .format = .rgb8 }, size[0], size[1], mean, deviation, 1.0 / 255.0, .torchvision_bicubic);
            defer a.free(reference);
            const before = cb.trainingRuntimeStats();
            const resident_rgb = try preprocess.rgb8(&compute, .{ .device = buffer.ptr, .pitch = pitch, .width = width, .height = height, .timestamp_us = 0, .matrix = matrix, .full_range = full });
            defer cb.free(resident_rgb);
            try std.testing.expectError(error.InvalidShape, compute.preprocessResidentRgb(resident_rgb, height, width, size[0], size[1], .pixel_rgb_centered));
            const output = try compute.preprocessEmbeddingGemma2ResidentRgb(resident_rgb, width, height, size[0], size[1]);
            defer cb.free(output);
            const after = cb.trainingRuntimeStats();
            try std.testing.expectEqual(before.d2h_bytes, after.d2h_bytes);
            const actual = try cb.toFloat32(output, a);
            defer a.free(actual);
            for (0..size[1] / 16) |gy| for (0..size[0] / 16) |gx| for (0..16) |py| for (0..16) |px| for (0..3) |c| {
                const index = ((gy * (size[0] / 16) + gx) * 256 + py * 16 + px) * 3 + c;
                const normalized = reference[c * size[0] * size[1] + (gy * 16 + py) * size[0] + gx * 16 + px];
                const byte: u8 = @intFromFloat(@round(normalized * 255));
                try std.testing.expectEqual(normalized, @as(f32, @floatFromInt(byte)) * @as(f32, 1.0 / 255.0));
                const expected_bits = std.mem.readInt(u16, source_bits[@as(usize, byte) * 2 ..][0..2], .little);
                const expected: f32 = @bitCast(@as(u32, expected_bits) << 16);
                const original_f32 = 2 * (normalized - 0.5);
                if (expected != original_f32) source_boundary_differences += 1;
                try std.testing.expectEqual(expected, actual[index]);
            };
            compute.capability_profile = .gemma4;
            defer compute.capability_profile = .embedding_gemma2;
            inline for (.{ .channel_planar_unit, .channel_planar_centered }) |format| {
                const gemma_before = cb.trainingRuntimeStats();
                const launches = compute.ctx.stats.kernel_launches;
                const gemma = try compute.preprocessResidentRgb(resident_rgb, width, height, size[0], size[1], format);
                defer cb.free(gemma);
                try std.testing.expectEqual(launches + 2, compute.ctx.stats.kernel_launches);
                try std.testing.expectEqual(gemma_before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
                const gemma_actual = try cb.toFloat32(gemma, a);
                defer a.free(gemma_actual);
                for (0..size[1] / 16) |gy| for (0..size[0] / 16) |gx| for (0..16) |py| for (0..16) |px| for (0..3) |c| {
                    const index = ((gy * (size[0] / 16) + gx) * 3 + c) * 256 + py * 16 + px;
                    const unit = reference[c * size[0] * size[1] + (gy * 16 + py) * size[0] + gx * 16 + px];
                    try std.testing.expectEqual(if (format == .channel_planar_unit) unit else 2 * (unit - 0.5), gemma_actual[index]);
                };
            }
        }
    };
    try std.testing.expect(source_boundary_differences > 0);
}

test {
    _ = @import("video_cache_budget.zig");
}

test "embeddinggemma2 video staging fences coalesce repeats and drain consumer errors" {
    const Mock = struct {
        var synchronizations: usize = 0;
        fn current(_: driver.CUcontext) callconv(.c) driver.CUresult {
            return 0;
        }
        fn sync(_: driver.CUstream) callconv(.c) driver.CUresult {
            synchronizations += 1;
            return 0;
        }
        const State = struct {
            calls: usize = 0,
            copies: usize = 0,
            ready: usize = 0,
            fail: bool = false,
            fail_ready: bool = false,
            fn consume(raw: *anyopaque, frame: Frame) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.calls += 1;
                self.copies += frame.repetitions;
                if (self.fail) return error.Cancelled;
            }
            fn surfaceReady(raw: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.ready += 1;
                if (self.fail_ready) return error.FenceFailed;
            }
        };
    };
    Mock.synchronizations = 0;
    var ctx: context.CudaContext = undefined;
    ctx.observation.store(null, .release);
    ctx.observation_enable_failed.store(false, .release);
    ctx.ctx = @ptrFromInt(1);
    ctx.stream = @ptrFromInt(2);
    ctx.stats = .{};
    ctx.driver.fns.cuCtxSetCurrent = Mock.current;
    ctx.driver.fns.cuStreamSynchronize = Mock.sync;
    var consumer = Mock.State{};
    var state = DecodeState{ .ctx = &ctx, .consumer = .{ .context = &consumer, .consume = Mock.State.consume, .surface_ready = Mock.State.surfaceReady, .coalesce_repetitions = true } };
    // Three model slots can refer to one coded picture. One staging/vision
    // call carries all repeats while retaining three logical sample slots.
    state.selected_packets = .{ .plan = .{ .pictures = .{ .len = 3 } }, .repetitions = 3 };
    try std.testing.expectEqual(@as(c_int, 1), DecodeState.callback(&state, 1, 256, 160, 96, 0, 2, 0, 8, 2));
    try std.testing.expectEqual(@as(usize, 1), consumer.calls);
    try std.testing.expectEqual(@as(usize, 3), consumer.copies);
    try std.testing.expectEqual(@as(usize, 1), consumer.ready);
    try std.testing.expectEqual(@as(usize, 0), Mock.synchronizations);
    consumer.fail = true;
    try std.testing.expectEqual(@as(c_int, -1), DecodeState.callback(&state, 1, 256, 160, 96, 1, 2, 0, 8, 2));
    try std.testing.expectEqual(@as(usize, 1), consumer.ready);
    try std.testing.expectEqual(@as(usize, 1), Mock.synchronizations);
    try std.testing.expectEqual(error.Cancelled, state.failure.?);

    consumer.fail = false;
    consumer.fail_ready = true;
    state.failure = null;
    try std.testing.expectEqual(@as(c_int, -1), DecodeState.callback(&state, 1, 256, 160, 96, 2, 2, 0, 8, 2));
    try std.testing.expectEqual(@as(usize, 2), consumer.ready);
    try std.testing.expectEqual(@as(usize, 2), Mock.synchronizations);
    try std.testing.expectEqual(error.FenceFailed, state.failure.?);
}

test "CUDA detached NVDEC retirement frees old surfaces and quota without touching the actual replacement decoder budget" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const Domain = @import("../../runtime/tier/admission_domain.zig").Domain;
    const Quotas = @import("cache_retirement.zig").PreparedQuotas;
    const old_domain = try Domain.create();
    defer old_domain.release();
    const next_domain = try Domain.create();
    defer next_domain.release();
    const old_pin = old_domain.pin();
    defer old_pin.release();
    var compute = try cuda.CudaCompute.testing.init(a);
    defer compute.deinit();
    const Probe = struct {
        calls: usize = 0,
        gate: *@import("../../backends/session.zig").Session.ModelLifetime,
        blocked: bool = false,
        fn reserve(_: *anyopaque, _: @import("../../runtime/tier/memory.zig").AdmissionAmounts) @import("../../runtime/tier/memory.zig").AdmissionResourceError!usize {
            return 1;
        }
        fn retain(_: *anyopaque, _: usize, _: @import("../../runtime/tier/memory.zig").AdmissionAmounts) @import("../../runtime/tier/memory.zig").AdmissionResourceError!void {}
        fn release(raw: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (!self.gate.execution_gate.tryLock()) self.blocked = true else self.gate.execution_gate.unlock();
        }
    };
    const ModelOwner = struct {
        fn close(_: *anyopaque) void {}
    };
    var model_marker: u8 = 0;
    var model: @import("../../backends/session.zig").Session.ModelLifetime = .{ .owner = &model_marker, .destroy_fn = ModelOwner.close };
    var probe = Probe{ .gate = &model };
    try old_domain.controller.configureResourceBudget(.{ .context = &probe, .try_reserve = Probe.reserve, .retain = Probe.retain, .release = Probe.release });
    compute.ctx.video_cache_budget.admission = .{ .controller = &old_domain.controller, .limits = .{ .backend_limit_bytes = 256 * 1024 * 1024 }, .check_live_memory = false };
    const Consume = struct {
        count: usize = 0,
        fn check(_: *anyopaque) !void {}
        fn frame(raw: *anyopaque, _: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };
    var consumer = Consume{};
    const bytes = @embedFile("../../testdata/video/codecs/h264.mp4");
    _ = try decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &consumer, .consume = Consume.frame, .check = Consume.check }, .embedding_gemma2);
    try std.testing.expect(consumer.count != 0);
    const old_bytes = compute.ctx.video_cache_budget.bytes;
    const old_handle = compute.ctx.video_decoder_cache.?;
    try std.testing.expect(old_bytes != 0);
    const quotas = try Quotas.prepare(1, &old_pin); // before actual owner gate
    var retired: DetachedDecoder = .{}; // final address through synchronous SDK close
    var quota_owner = true;
    defer if (quota_owner) {
        if (quotas.issued == 0) quotas.destroyUnused() else {
            retired.clearRetired(&compute.ctx) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            quotas.completeSdkRetirementOutside();
            quotas.release();
        }
    };
    var gate_held = false;
    defer if (gate_held) model.execution_gate.unlock();
    try std.testing.expect(model.execution_gate.tryLock());
    gate_held = true;
    try compute.ctx.synchronize();
    try retired.detach(&compute.ctx);
    retired.budget.quota.park(quotas);
    model.execution_gate.unlock();
    gate_held = false;
    try std.testing.expectEqual(@as(usize, 0), probe.calls);
    try std.testing.expectEqual(old_bytes, old_domain.controller.snapshot().backend_scratch_bytes);
    // The original callback now names retired, never ctx's next generation.
    compute.ctx.video_cache_budget.admission = .{ .controller = &next_domain.controller, .limits = .{ .backend_limit_bytes = 256 * 1024 * 1024 }, .check_live_memory = false };
    consumer.count = 0;
    _ = try decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &consumer, .consume = Consume.frame, .check = Consume.check }, .embedding_gemma2);
    try std.testing.expect(consumer.count != 0 and compute.ctx.video_decoder_cache.? != old_handle);
    const replacement = compute.ctx.video_decoder_cache;
    const next_bytes = compute.ctx.video_cache_budget.bytes;
    try std.testing.expect(next_bytes != 0);
    try retired.clearRetired(&compute.ctx);
    try std.testing.expectEqual(@as(usize, 0), probe.calls); // quota still held by prepared roots
    try std.testing.expectEqual(replacement, compute.ctx.video_decoder_cache);
    try std.testing.expectEqual(next_bytes, compute.ctx.video_cache_budget.bytes);
    try std.testing.expectEqual(next_bytes, next_domain.controller.snapshot().backend_scratch_bytes);
    quotas.completeSdkRetirementOutside();
    quotas.release();
    quota_owner = false;
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    try std.testing.expect(!probe.blocked);
    try std.testing.expectEqual(@as(usize, 0), old_domain.controller.snapshot().backend_scratch_bytes);
    try std.testing.expectEqual(next_bytes, next_domain.controller.snapshot().backend_scratch_bytes);
    _ = try compute.ctx.evictVideoDecoder();
    try std.testing.expectEqual(@as(usize, 0), next_domain.controller.snapshot().backend_scratch_bytes);
}

test "CUDA unsupported video retirement refuses opaque endpoints before touching an unavailable SDK" {
    if (comptime has_nvdec_backend) return error.SkipZigTest;
    // Rejection-only opaque sentinel: no valid context, decoder or SDK exists.
    // Every unsupported adapter must refuse before reading another field.
    var ctx: context.CudaContext = undefined;
    ctx.video_decoder_cache = @ptrFromInt(1);
    try std.testing.expect(!cachedSequenceMatches(&ctx, undefined));
    try std.testing.expectError(error.UnsupportedCachedVideoDecoder, closeCachedDecoderWithCleanup(&ctx, .{}));
    try std.testing.expectError(error.UnsupportedCachedVideoDecoder, DetachedDecoder.ready(&ctx));
    var retired: DetachedDecoder = .{};
    try std.testing.expectError(error.UnsupportedCachedVideoDecoder, retired.detach(&ctx));
    retired.handle = @ptrFromInt(1);
    try std.testing.expectError(error.UnsupportedCachedVideoDecoder, retired.clearRetired(&ctx));
    try std.testing.expectEqual(@as(?*anyopaque, @ptrFromInt(1)), ctx.video_decoder_cache);
    try std.testing.expectEqual(@as(?*anyopaque, @ptrFromInt(1)), retired.handle);
}

test "CUDA video parser preflight funds exact opaque surface envelope before decoder creation and warm failure uses actual later cleanup epoch" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const Prepared = @import("prepared_cache.zig");
    const Memory = @import("../../runtime/tier/memory.zig");
    const Domain = @import("../../runtime/tier/admission_domain.zig").Domain;
    const Session = @import("../../backends/session.zig").Session;
    const Sink = @import("../../execution/retirement_sink.zig");
    const a = std.testing.allocator;
    const domain = try Domain.create();
    defer domain.release();
    const pin = domain.pin();
    defer pin.release();
    var compute = cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .embedding_gemma2) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    const ModelOwner = struct {
        fn close(_: *anyopaque) void {}
    };
    var model_marker: u8 = 0;
    var model: Session.ModelLifetime = .{ .owner = &model_marker, .destroy_fn = ModelOwner.close };
    const Probe = struct {
        model: *Session.ModelLifetime,
        under_gate: bool = false,
        next: usize = 1,
        fn check(self: *@This()) void {
            if (!self.model.execution_gate.tryLock()) self.under_gate = true else self.model.execution_gate.unlock();
        }
        fn reserve(raw: *anyopaque, _: Memory.AdmissionAmounts) Memory.AdmissionResourceError!usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
            const id = self.next;
            self.next += 1;
            return id;
        }
        fn retain(raw: *anyopaque, _: usize, _: Memory.AdmissionAmounts) Memory.AdmissionResourceError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
        }
        fn release(raw: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
        }
    };
    var probe: Probe = .{ .model = &model };
    try domain.controller.configureResourceBudget(.{ .context = &probe, .try_reserve = Probe.reserve, .retain = Probe.retain, .release = Probe.release });
    const bytes = @embedFile("../../testdata/video/codecs/h264.mp4");
    var gate_held = false;
    var preparation: cuda.CudaCompute.CacheMetadataPreparation = undefined;
    try std.testing.expect(model.execution_gate.tryLock());
    gate_held = true;
    try cuda.CudaCompute.CacheMetadataPreparation.beginInto(&preparation, &cb, &compute);
    model.execution_gate.unlock();
    gate_held = false;
    defer preparation.finishOutsideExecution();
    const before = compute.ctx.device_allocations.snapshot();
    const sequence = try probeMp4Sequence(a, &compute.ctx, bytes, .{}, &preparation);
    try std.testing.expectEqualDeep(before, compute.ctx.device_allocations.snapshot());
    try std.testing.expect(compute.ctx.video_decoder_cache == null);
    try std.testing.expectEqualDeep(Memory.AdmissionAmounts{}, domain.controller.snapshot());
    try compute.ctx.beginStreamCapture(driver.CU_STREAM_CAPTURE_MODE_RELAXED);
    var capturing = true;
    defer if (capturing) {
        const graph = compute.ctx.endStreamCapture() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        compute.ctx.destroyGraph(graph);
    };
    compute.ctx.debug_graph_capture_active = false;
    try std.testing.expectError(error.EmbeddingStageBusy, probeMp4Sequence(a, &compute.ctx, bytes, .{}, &preparation));
    const graph = try compute.ctx.endStreamCapture();
    capturing = false;
    compute.ctx.destroyGraph(graph);
    try std.testing.expectEqualDeep(before, compute.ctx.device_allocations.snapshot());
    preparation.finishOutsideExecution();
    const amount = try sequence.bytes();
    const requests = [_]Prepared.Request{.{ .decoder = sequence }};
    const work: Prepared.Workload = .{ .requests = &requests };
    const funding = try Prepared.Funding.create(work);
    var funding_open = true;
    defer {
        if (gate_held) {
            if (compute.ctx.prepared_cache_funding) |bound| cuda.CudaCompute.unbindCacheFunding(&cb, &compute, bound);
            model.execution_gate.unlock();
        }
        if (funding_open) funding.finishOutsideExecution();
    }
    compute.ctx.video_cache_budget.admission = .{ .controller = &domain.controller, .limits = .{ .backend_limit_bytes = amount - 1 }, .check_live_memory = false };
    try std.testing.expect(model.execution_gate.tryLock());
    gate_held = true;
    try cuda.CudaCompute.snapshotCacheFunding(&cb, &compute, funding);
    model.execution_gate.unlock();
    gate_held = false;
    try std.testing.expectError(error.ResourceLimitExceeded, funding.fundOutsideExecution(&pin));
    try std.testing.expectEqualDeep(before, compute.ctx.device_allocations.snapshot());
    try std.testing.expect(compute.ctx.video_decoder_cache == null);
    compute.ctx.video_cache_budget.admission.?.limits.backend_limit_bytes = amount;
    funding.admission = compute.ctx.video_cache_budget.admission;
    try funding.fundOutsideExecution(&pin);
    var sink = try Sink.Ref.create();
    defer sink.release();
    var first = try sink.enter();
    defer {
        if (gate_held) {
            if (compute.ctx.prepared_cache_funding) |bound| cuda.CudaCompute.unbindCacheFunding(&cb, &compute, bound);
            model.execution_gate.unlock();
            gate_held = false;
        }
        first.finish();
    }
    var first_epoch = try first.retainEpoch();
    defer first_epoch.release();
    const ConsumerState = struct {
        ctx: *context.CudaContext,
        expected: []const []const u8,
        count: usize = 0,
        cancel: bool = false,
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.cancel and self.count != 0) return error.Cancelled;
        }
        fn consume(raw: *anyopaque, frame: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.count >= self.expected.len) return error.TestUnexpectedResult;
            const width: usize = frame.width;
            const height: usize = frame.height;
            const pitch: usize = frame.pitch;
            const raw_pixels = try std.testing.allocator.alloc(u8, pitch * height * 3 / 2);
            defer std.testing.allocator.free(raw_pixels);
            try self.ctx.driver.check(self.ctx.driver.fns.cuMemcpyDtoHAsync(raw_pixels.ptr, frame.device, raw_pixels.len, self.ctx.stream));
            try self.ctx.synchronize();
            const planar = try std.testing.allocator.alloc(u8, width * height * 3 / 2);
            defer std.testing.allocator.free(planar);
            for (0..height) |y| @memcpy(planar[y * width ..][0..width], raw_pixels[y * pitch ..][0..width]);
            for (0..height / 2) |y| for (0..width / 2) |x| {
                planar[width * height + y * (width / 2) + x] = raw_pixels[pitch * height + y * pitch + x * 2];
                planar[width * height * 5 / 4 + y * (width / 2) + x] = raw_pixels[pitch * height + y * pitch + x * 2 + 1];
            };
            var hash: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(planar, &hash, .{});
            try std.testing.expectEqualStrings(self.expected[self.count], &std.fmt.bytesToHex(hash, .lower));
            self.count += 1;
        }
    };
    const Receipt = struct { videos: []const struct { path: []const u8, selected_yuv420_sha256: []const []const u8 } };
    const receipt = try std.json.parseFromSlice(Receipt, a, @embedFile("../../testdata/video/codecs/receipt.json"), .{ .ignore_unknown_fields = true });
    defer receipt.deinit();
    const expected = for (receipt.value.videos) |entry| {
        if (std.mem.eql(u8, entry.path, "h264.mp4")) break entry.selected_yuv420_sha256;
    } else return error.TestUnexpectedResult;
    var state: ConsumerState = .{ .ctx = &compute.ctx, .expected = expected };
    try std.testing.expect(model.execution_gate.tryLock());
    gate_held = true;
    try cuda.CudaCompute.bindCacheFunding(&cb, &compute, work, funding, &first_epoch);
    const stats = try decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &state, .consume = ConsumerState.consume, .check = ConsumerState.check }, .embedding_gemma2);
    try std.testing.expectEqual(expected.len, stats.selected_frames);
    try std.testing.expect(cachedSequenceMatches(&compute.ctx, sequence));
    try std.testing.expect(compute.ctx.video_cache_budget.currentCleanupPrepared());
    cuda.CudaCompute.unbindCacheFunding(&cb, &compute, funding);
    model.execution_gate.unlock();
    gate_held = false;
    funding.finishOutsideExecution();
    funding_open = false;
    first.finish();
    first_epoch.release();
    for (0..65) |_| {
        var other = try sink.enter();
        other.finish();
    }
    try std.testing.expectEqual(amount, domain.controller.snapshot().backend_scratch_bytes);
    var last = try sink.enter();
    defer {
        if (gate_held) {
            if (compute.ctx.prepared_cache_funding) |bound| cuda.CudaCompute.unbindCacheFunding(&cb, &compute, bound);
            model.execution_gate.unlock();
            gate_held = false;
        }
        last.finish();
    }
    var current = try last.retainEpoch();
    defer current.release();
    var warm = Prepared.Funding.empty();
    state.count = 0;
    state.cancel = true;
    try std.testing.expect(model.execution_gate.tryLock());
    gate_held = true;
    try std.testing.expect(!try cuda.CudaCompute.cacheWorkloadNeedsFunding(&cb, &compute, work));
    try cuda.CudaCompute.bindCacheFunding(&cb, &compute, work, &warm, &current);
    try std.testing.expectError(error.Cancelled, decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &state, .consume = ConsumerState.consume, .check = ConsumerState.check }, .embedding_gemma2));
    try std.testing.expect(compute.ctx.video_decoder_cache == null);
    try std.testing.expectEqual(amount, domain.controller.snapshot().backend_scratch_bytes);
    cuda.CudaCompute.unbindCacheFunding(&cb, &compute, &warm);
    model.execution_gate.unlock();
    gate_held = false;
    warm.finishOutsideExecution();
    last.finish();
    try std.testing.expectEqualDeep(Memory.AdmissionAmounts{}, domain.controller.snapshot());
    try std.testing.expect(!probe.under_gate);
}

test "CUDA video warm raw decoder upgrades same surfaces at zero spare and retires with later current B" {
    if (comptime !build_options.enable_cuda or builtin.os.tag != .linux) return error.SkipZigTest;
    const Prepared = @import("prepared_cache.zig");
    const Memory = @import("../../runtime/tier/memory.zig");
    const Domain = @import("../../runtime/tier/admission_domain.zig").Domain;
    const Session = @import("../../backends/session.zig").Session;
    const Sink = @import("../../execution/retirement_sink.zig");
    const a = std.testing.allocator;
    const domain = try Domain.create();
    defer domain.release();
    const pin = domain.pin();
    defer pin.release();
    var compute = cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .embedding_gemma2) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    const ModelOwner = struct {
        fn close(_: *anyopaque) void {}
    };
    var marker: u8 = 0;
    var model: Session.ModelLifetime = .{ .owner = &marker, .destroy_fn = ModelOwner.close };
    const Probe = struct {
        model: *Session.ModelLifetime,
        violation: bool = false,
        calls: usize = 0,
        fn check(self: *@This()) void {
            if (!self.model.execution_gate.tryLock()) self.violation = true else self.model.execution_gate.unlock();
        }
        fn reserve(raw: *anyopaque, _: Memory.AdmissionAmounts) Memory.AdmissionResourceError!usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
            self.calls += 1;
            return self.calls;
        }
        fn retain(raw: *anyopaque, _: usize, _: Memory.AdmissionAmounts) Memory.AdmissionResourceError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
        }
        fn release(raw: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
        }
    };
    var probe: Probe = .{ .model = &model };
    try domain.controller.configureResourceBudget(.{ .context = &probe, .try_reserve = Probe.reserve, .retain = Probe.retain, .release = Probe.release });
    const bytes = @embedFile("../../testdata/video/codecs/h264.mp4");
    var preparation: cuda.CudaCompute.CacheMetadataPreparation = undefined;
    try std.testing.expect(model.execution_gate.tryLock());
    try cuda.CudaCompute.CacheMetadataPreparation.beginInto(&preparation, &cb, &compute);
    model.execution_gate.unlock();
    defer preparation.finishOutsideExecution();
    const sequence = try probeMp4Sequence(a, &compute.ctx, bytes, .{}, &preparation);
    preparation.finishOutsideExecution();
    const amount = try sequence.bytes();
    compute.ctx.video_cache_budget.admission = .{ .controller = pin.controller(), .limits = .{ .backend_limit_bytes = amount }, .check_live_memory = false };
    const Counter = struct {
        frames: usize = 0,
        fn consume(raw: *anyopaque, _: Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.frames += 1;
        }
    };
    var counter: Counter = .{};
    const first = try decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &counter, .consume = Counter.consume }, .embedding_gemma2);
    try std.testing.expect(first.selected_frames != 0 and counter.frames == first.selected_frames);
    try std.testing.expect(compute.ctx.video_cache_budget.quota == .raw);
    const decoder = compute.ctx.video_decoder_cache;
    const original = compute.ctx.video_cache_budget.quota.peek().?;
    const calls = probe.calls;
    const requests = [_]Prepared.Request{.{ .decoder = sequence }};
    const work: Prepared.Workload = .{ .requests = &requests };
    const funding = try Prepared.Funding.create(work);
    defer funding.finishOutsideExecution();
    var held = false;
    defer {
        if (compute.ctx.prepared_cache_funding == funding) cuda.CudaCompute.unbindCacheFunding(&cb, &compute, funding);
        if (held) model.execution_gate.unlock();
    }
    try std.testing.expect(model.execution_gate.tryLock());
    held = true;
    const victims = try cuda.CudaCompute.cacheWorkloadVictims(&cb, &compute, work);
    try std.testing.expect(!victims.geometry.video);
    try cuda.CudaCompute.snapshotCacheFunding(&cb, &compute, funding);
    try std.testing.expect(!funding.entries[0].miss and funding.entries[0].upgrade_raw);
    model.execution_gate.unlock();
    held = false;
    try funding.fundOutsideExecution(&pin);
    try std.testing.expectEqual(calls, probe.calls);
    var source = try Sink.Ref.create();
    defer source.release();
    var first_guard = try source.enter();
    defer first_guard.finish();
    var first_epoch = try first_guard.retainEpoch();
    defer first_epoch.release();
    try std.testing.expect(model.execution_gate.tryLock());
    held = true;
    try cuda.CudaCompute.bindCacheFunding(&cb, &compute, work, funding, &first_epoch);
    try std.testing.expect(compute.ctx.video_cache_budget.quota == .prepared);
    try std.testing.expect(std.meta.eql(original, compute.ctx.video_cache_budget.quota.peek().?));
    counter.frames = 0;
    const warm = try decodeMp4Sampled(a, &compute.ctx, bytes, .{ .context = &counter, .consume = Counter.consume }, .embedding_gemma2);
    try std.testing.expectEqual(first.selected_frames, warm.selected_frames);
    try std.testing.expectEqual(decoder, compute.ctx.video_decoder_cache);
    try std.testing.expectEqual(calls, probe.calls);
    cuda.CudaCompute.unbindCacheFunding(&cb, &compute, funding);
    model.execution_gate.unlock();
    held = false;
    first_guard.finish();
    var last = try source.enter();
    defer last.finish();
    var epoch = try last.retainEpoch();
    defer epoch.release();
    try std.testing.expect(model.execution_gate.tryLock());
    held = true;
    try closeCachedDecoderWithCleanup(&compute.ctx, .{ .boundary = &epoch });
    try std.testing.expect(compute.ctx.video_decoder_cache == null);
    try std.testing.expectEqual(amount, domain.controller.snapshot().backend_scratch_bytes);
    model.execution_gate.unlock();
    held = false;
    last.finish();
    try std.testing.expectEqualDeep(Memory.AdmissionAmounts{}, domain.controller.snapshot());
    try std.testing.expect(!probe.violation);
}

test "embedding video cold callback count matches actual coalesced sampler including repeated indices" {
    const cases = [_]struct { frames: usize, duration: i64, samples: usize, unique: u6 }{
        .{ .frames = 1, .duration = 5_000_000, .samples = 5, .unique = 1 },
        .{ .frames = 9, .duration = 9_000_000, .samples = 9, .unique = 9 },
        .{ .frames = 3, .duration = 60_000_000, .samples = 32, .unique = 3 },
    };
    for (cases) |case| {
        const indices = try @import("antfly_video").sampling.referenceOrdinals(std.testing.allocator, case.frames, case.duration, 1_000_000);
        defer std.testing.allocator.free(indices);
        var selected = SelectedPackets{ .plan = .{ .pictures = .{ .len = @intCast(indices.len) } } };
        @memcpy(selected.plan.pictures.packet_ids[0..indices.len], indices);
        @memset(selected.plan.pictures.timestamps_us[0..indices.len], 0);
        try std.testing.expectEqual(case.samples, indices.len);
        try std.testing.expectEqual(case.unique, selected.plan.uniqueFrames());
        var callbacks: usize = 0;
        for (0..case.frames) |index| if (try selected.select(@intCast(index))) {
            callbacks += 1;
        };
        try std.testing.expectEqual(@as(usize, case.unique), callbacks);
        try std.testing.expectEqual(case.samples, selected.next);
    }
}

test "HEVC inband inspection preserves stream SAR and partial configuration color" {
    const a = std.testing.allocator;
    const original = try inspectEmbedding(a, @embedFile("../../testdata/video/codecs/hevc-sar-nopasp.mp4"), .{});
    const inband = try inspectEmbedding(a, @embedFile("../../testdata/video/codecs/hevc-sar-inband.mp4"), .{});
    try std.testing.expectEqual(original, inband);
    const multi = try inspectEmbedding(a, @embedFile("../../testdata/video/codecs/hevc-multi-sps.mp4"), .{});
    try std.testing.expectEqual(original, multi);
    try std.testing.expectEqual(@as(u32, 128), inband.display_width);
    try std.testing.expectEqual(@as(u32, 64), inband.display_height);
    const bytes = @embedFile("../../testdata/video/codecs/hevc-hlg-partial-inband.mp4");
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = bytes }, .identity = "partial-hevc" };
    var reader = try media.mp4.Reader.init(a, &source, mp4Limits(true));
    defer reader.deinit();
    const config = (try @import("antfly_video").hevc_config.normalizeReader(a, &reader)).?;
    defer a.free(config);
    const signal = (try @import("antfly_video").hevc_config.parse(a, reader.track.codec_config)).?;
    try std.testing.expectEqual(@as(?u8, 18), signal.transfer);
    try std.testing.expectEqual(@as(?u8, 9), signal.primaries);
    try platform.allocator.checkAllAllocationFailures(a, struct {
        fn run(allocator: std.mem.Allocator) !void {
            _ = try inspectEmbedding(allocator, @embedFile("../../testdata/video/codecs/hevc-sar-inband.mp4"), .{});
        }
    }.run, .{});
}

test "NVDEC display geometry rejects out of range SAR before decoder admission" {
    const a = std.testing.allocator;
    const bytes = try a.dupe(u8, @embedFile("../../testdata/video/codecs/hevc-sar192.mp4"));
    defer a.free(bytes);
    const pasp = std.mem.indexOf(u8, bytes, "pasp").?;
    for ([_][2]u32{ .{ 1000, 1 }, .{ 1, 1000 } }) |sar| {
        std.mem.writeInt(u32, bytes[pasp + 4 ..][0..4], sar[0], .big);
        std.mem.writeInt(u32, bytes[pasp + 8 ..][0..4], sar[1], .big);
        try std.testing.expectError(error.ResourceLimitExceeded, inspectEmbedding(a, bytes, .{}));
        for (0..4) |rotation| {
            const frame = Frame{ .device = 0, .pitch = 0, .width = 192, .height = 192, .timestamp_us = 0, .matrix = 0, .full_range = 0, .rotation = @intCast(rotation), .sar = .{ .horizontal = sar[0], .vertical = sar[1] } };
            try std.testing.expectError(error.ResourceLimitExceeded, frame.displaySize());
        }
    }
    if (comptime build_options.enable_cuda and builtin.os.tag == .linux) {
        var compute = try cuda.CudaCompute.init(a);
        defer compute.deinit();
        const Reject = struct {
            fn consume(_: *anyopaque, _: Frame) !void {
                return error.TestUnexpectedResult;
            }
        };
        var context_byte: u8 = 0;
        try std.testing.expectError(error.ResourceLimitExceeded, decodeMp4(a, &compute.ctx, bytes, .{ .context = &context_byte, .consume = Reject.consume }));
        try std.testing.expect(compute.ctx.video_decoder_cache == null);
    }
    // Inclusive upper bound, equivalent large ratios and all quarter turns.
    for (0..4) |rotation| {
        const frame = Frame{ .device = 0, .pitch = 0, .width = 4096, .height = 2160, .timestamp_us = 0, .matrix = 0, .full_range = 0, .rotation = @intCast(rotation), .sar = .{ .horizontal = 4000000000, .vertical = 1000000000 } };
        try std.testing.expectEqual(if (rotation & 1 == 0) [2]u32{ 16384, 2160 } else [2]u32{ 2160, 16384 }, try frame.displaySize());
    }
}

test "embeddinggemma2 video sampler applies both edit endpoints in source ticks" {
    const a = std.testing.allocator;
    var source = media.source.Source{ .allocator = a, .identity = "edited", .storage = .{ .borrowed = @embedFile("../../testdata/video/closed.mp4") } };
    var reader = try media.mp4.Reader.init(a, &source, .{});
    defer reader.deinit();
    var view = reader;
    view.track.timescale = 2_000_000;
    view.track.edit = .{ .source_start = 1, .source_duration = 2_000_000 };
    var packets: [3]media.mp4.Packet = @splat(reader.packets[0]);
    for (&packets, [_]i64{ 0, 1, 2_000_001 }) |*packet, pts| packet.pts = pts;
    view.packets = &packets;
    packets[0].duration = 1; // Ends exactly where the edit starts.
    var selection = try embeddingSelection(a, &view);
    try std.testing.expectEqualSlices(usize, &.{1}, selection.pictures.ids());
    var cursor = SelectedPackets{ .plan = selection };
    try std.testing.expect(!try cursor.select(0));
    try std.testing.expect(try cursor.select(1));
    try std.testing.expect(!try cursor.select(2));
    view.packets = packets[0..1];
    packets[0].duration = 2_000_002;
    selection = try embeddingSelection(a, &view);
    try std.testing.expectEqualSlices(usize, &.{0}, selection.pictures.ids());
}

test "embeddinggemma2 video AV1 selection excludes non-displaying samples from the reference clock" {
    const a = std.testing.allocator;
    const bytes = @embedFile("../../testdata/video/codecs/av1.mp4");
    const data = try std.mem.concat(a, u8, &.{ bytes, &.{ 0x12, 0x00 } });
    defer a.free(data);
    var source = media.source.Source{ .allocator = a, .identity = "visible-av1", .storage = .{ .borrowed = bytes } };
    var reader = try media.mp4.Reader.init(a, &source, mp4Limits(true));
    defer reader.deinit();
    const expected = try embeddingSelection(a, &reader);
    const packets = try a.alloc(media.mp4.Packet, reader.packets.len + 1);
    defer a.free(packets);
    @memcpy(packets[0..1], reader.packets[0..1]);
    @memcpy(packets[2..], reader.packets[1..]);
    packets[1] = packets[0];
    packets[1].offset = bytes.len;
    packets[1].size = 2;
    source.storage = .{ .borrowed = data };
    var adjusted = reader;
    adjusted.packets = packets;
    const actual = try embeddingSelection(a, &adjusted);
    try std.testing.expectEqualSlices(i64, expected.pictures.timestamps(), actual.pictures.timestamps());
    for (expected.pictures.ids(), actual.pictures.ids()) |before, after| try std.testing.expectEqual(before + @intFromBool(before > 0), after);
}
