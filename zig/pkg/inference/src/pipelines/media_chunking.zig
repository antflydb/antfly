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

//! Source-owned model-aware chunk execution. Sink borrows results until return.
const std = @import("std");
const platform = @import("antfly_platform");
const chunker = @import("inference_chunker");
const planning = chunker.planning;
const output_types = chunker.outputs;
pub const OutputCoverage = struct { name: []const u8, required: bool, complete: usize = 0, failed: usize = 0, skipped: usize = 0 };
pub const OutputExecutor = struct {
    context: *anyopaque,
    execute: *const fn (*anyopaque, std.mem.Allocator, Payload, planning.Descriptor, ?EmbeddingContext, ?Output, ?anyerror, bool) anyerror![]const output_types.Result,
};
const image = @import("antfly_image");
const pdf = @import("antfly_pdf");
const media = @import("antfly_media");
const video = @import("antfly_video");
const audio = @import("audio.zig");
const control_mod = @import("../execution_control.zig");
pub const Control = control_mod.InferenceExecutionControl;
pub const PreparedVideoOutputs = struct {
    context: *anyopaque,
    deinit: *const fn (*anyopaque) void,
};
pub const Payload = union(enum) {
    text: []const u8,
    raster: image.BorrowedRasterAttachment,
    pcm: audio.PcmAudio,
    video: struct { ordinal: ?u64 = null, replay_required: bool = true, metadata_pictures: []const usize = &.{}, preparation_join: ?struct { context: *anyopaque, join: *const fn (*anyopaque) void } = null, prepared_outputs: ?PreparedVideoOutputs = null, audio: ?audio.PcmAudio = null, masked_audio: ?AudioExtent = null, audio_start_ns: ?i64 = null, audio_failure: ?anyerror = null, speaker_failure: ?anyerror = null, speaker_failures: ?*const [16]?SpeakerCoverageFailure = null, webm: ?@import("embedding_gemma2_video.zig").WebmInput = null, bytes: []const u8, reader: ?*const media.mp4.Reader = null, policy: video.sampling.TimestampPolicy, source_timestamps: bool = false, selection: ?*const @import("embedding_gemma2_video.zig").ReaderSelection = null, packet_base: usize = 0, plan: ?*const @import("embedding_gemma2_video.zig").Plan = null, ahead: ?*@import("embedding_gemma2.zig").VideoAhead = null, prepared: ?@import("embedding_gemma2.zig").VideoPreparedHook = null },
};
pub const AudioExtent = struct {
    samples: usize,
    sample_rate: u32,
    start_ns: i64,

    pub fn windows(self: AudioExtent, max_ns: i64) output_types.AudioWindows {
        return .{ .samples = self.samples, .sample_rate = self.sample_rate, .max_ns = max_ns, .parent_start_ns = self.start_ns };
    }
};
pub const Preflight = struct { video_plan: ?@import("embedding_gemma2_video.zig").Plan = null, input_tokens: usize, picture_count: ?u32 = null, selected_pictures: ?[]const u64 = null, picture_basis: ?planning.PictureBasis = null };
pub const Output = struct { vector: []f32, input_tokens: usize };
pub const EmbeddingContext = struct { model: []const u8, model_identity: [64]u8, model_revision: [64]u8, task_type: []const u8 };
pub const Executor = struct {
    context: *anyopaque,
    model: planning.Model,
    video_session: ?@import("../backends/session.zig").Session = null,
    describe: ?*const fn (*anyopaque) EmbeddingContext = null,
    count_text: *const fn (*anyopaque, []const u8) anyerror!usize,
    preflight: ?*const fn (*anyopaque, Payload) anyerror!Preflight = null,
    count_overlap: ?*const fn (*anyopaque, []const u8) anyerror!usize = null,
    audio_tokens: ?*const fn (*anyopaque, usize, u32) anyerror!usize = null,
    embed: *const fn (*anyopaque, std.mem.Allocator, Payload) anyerror!Output,
    embed_video_batch: ?*const fn (*anyopaque, std.mem.Allocator, []const Payload) anyerror![]Output = null,
    prepare_video_outputs: ?*const fn (*anyopaque, std.mem.Allocator, Payload, Preflight) anyerror!PreparedVideoOutputs = null,
    start_video: ?*const fn (*anyopaque, Payload, *media.admission.Pool) anyerror!?*@import("embedding_gemma2.zig").VideoAhead = null,
};
pub const Limits = @import("media_chunk_limits.zig").Limits;
pub const VideoSpeakerWindow = struct {
    ordinal: u64,
    start: i64,
    end: i64,
    extent: AudioExtent,
    first: usize,
};

pub const SpeakerCoverageFailure = struct {
    cause: anyerror,
    covered_through_ns: i64,
};

pub const VideoSpeakerResult = struct {
    failures: [16]?SpeakerCoverageFailure = @splat(null),
    pcm: ?@import("media_chunking_audio.zig").Lease = null,
};

pub const SpeakerTurn = struct { end_ns: i64, heard: chunker.diarization.Heard };

pub const SpeakerAnalysis = struct {
    context: *anyopaque,
    prepare: *const fn (*anyopaque, std.mem.Allocator, @import("media_chunking_audio.zig").Provider, usize, [32]u8, []const u8, bool) anyerror!void,
    prepare_video: ?*const fn (*anyopaque, std.mem.Allocator, @import("media_chunking_audio.zig").Provider, usize, [32]u8, []const u8, bool) anyerror!void = null,
    ensure: ?*const fn (*anyopaque, std.mem.Allocator, i64, i64, bool) anyerror!void = null,
    ensure_video: ?*const fn (*anyopaque, VideoSpeakerWindow, ?@import("media_chunking_audio.zig").Provider, *VideoSpeakerResult) anyerror!void = null,
    samples: ?*const fn (*anyopaque) ?usize = null,
    checkpoint: ?*const fn (*anyopaque, bool) void = null,
    /// Idempotent: the provider scope closes first; run() also closes on failure.
    close: ?*const fn (*anyopaque) void = null,
    boundary: ?*const fn (*anyopaque, i64, i64) anyerror!SpeakerTurn = null,
    /// Only a selected speaker boundary affects parent identities.
    recipe_id: ?[]const u8 = null,
};
/// Shot boundaries of the request's video, for windows placed at cuts
/// (`policy.video_shot_cuts`).
pub const ShotAnalysis = struct {
    context: *anyopaque,
    /// The first shot boundary in `[from, before)` of `encoded` (the whole
    /// encoded source, the same bytes on every call), or null. Analyzes the
    /// source as far as the answer needs. Sources read through a transport
    /// without buffering keep their fixed placement.
    cut: *const fn (*anyopaque, encoded: []const u8, from: i64, before: i64) anyerror!?i64,
    /// The shot model's identity; it participates in plan identity.
    recipe_id: ?[]const u8 = null,
};

/// Stamp a turn's speakers on chunk coordinates: `speaker` when exactly
/// one person spoke, `speakers` whenever anyone did.
fn setTurnSpeakers(coordinates: *planning.Coordinates, heard: chunker.diarization.Heard) void {
    coordinates.speaker = if (heard.single()) |index| .{ .index = index } else null;
    coordinates.speakers = if (heard.count == 0) null else heard.speakerSet();
}

pub const Request = struct {
    speaker_analysis: ?SpeakerAnalysis = null,
    shot_analysis: ?ShotAnalysis = null,
    audio_plan_store: ?@import("media_audio_plan.zig").Store.Context = null,
    index_cache: ?*@import("media_index_cache.zig").Cache = null,
    index_cache_admission: ?@import("media_index_cache.zig").Cache.Admission = null,
    outputs: ?output_types.Config = null,
    output_masks: ?[]const output_types.Target.Mask = null,
    /// Resolved audio consumers work from the audio plane even in video windows.
    audio_output_targets: u16 = 0,
    audio_output_window_ns: [16]i64 = @splat(0),
    output_executor: ?OutputExecutor = null,
    transcribe_boundary: bool = false,
    audio_boundary: bool = false,
    needs_audio: bool = false,
    execute_outputs: bool = true,
    observe_only: bool = false,
    limits: Limits = .{},
    input: chunker.Input,
    /// The physical source owns shared read quotas and provider synchronization through worker join.
    native_source: ?*media.source.Source = null,
    native_transport_bytes: usize = 0,
    policy: planning.Policy = .{},
    source_id: ?[]const u8 = null,
    source_version: []const u8 = "",
    continuation: ?[]const u8 = null,
    execute: bool = true,
    include_content: bool = false,
    /// Native artifact consumers may retain text without encoding media copies.
    native_content: bool = false,
    allow_partial: bool = false,
    max_chunks: usize = 0,
    validate_next_video_page: bool = true,
    max_working_bytes: usize = 512 * 1024 * 1024,
};
pub const Item = struct {
    observation: bool = false,
    identity: ?planning.Identity = null,
    context: ?EmbeddingContext = null,
    descriptor: planning.Descriptor,
    id: []const u8,
    mime_type: []const u8,
    outputs: []const output_types.Result = &.{},
    embedding: ?[]const f32 = null,
    failure: ?anyerror = null,
    text: ?[]const u8 = null,
    data: ?[]const u8 = null,
};
pub const Sink = struct {
    context: *anyopaque,
    accept: *const fn (*anyopaque, Item) anyerror!void,
};
pub const Summary = struct {
    identity: planning.Identity,
    start_ordinal: u64,
    next_ordinal: u64,
    emitted: usize = 0,
    failed: usize = 0,
    retry_ordinal: ?u64 = null,
    complete: bool = false,
    /// Enumeration completion is independent of output failures.
    source_complete: bool = false,
    page_terminal: ?chunker.types.ChunkPage.Terminal = null,
    degraded: bool = false,
    output_counts: [16]OutputCoverage = @splat(.{ .name = "", .required = true }),
    output_count: usize = 0,
};
pub const Runner = struct {
    allocator: std.mem.Allocator,
    executor: Executor,
    request: Request,
    control: Control,
    summary: Summary,
    sink: Sink,
    pool: media.admission.Pool,
    ordinal: u64 = 0,
    stopped: bool = false,
    boundary_target_index: usize = 0,
    selective_video: bool = false,
    page_box: ?[4]f64 = null,
    page_rotation: ?i32 = null,
    video_speaker_failure: ?anyerror = null,
    audio_provider: ?@import("media_chunking_audio.zig").Provider = null,
    audio_failure: ?anyerror = null,
    video_audio: ?*VideoAudio = null,
    /// Runner ordinal of the video cursor's window 0.
    video_ordinal_base: u64 = 0,
    /// The encoded video for shot analysis; empty for transport sources.
    video_bytes: []const u8 = &.{},
    pub fn init(a: std.mem.Allocator, request: Request, executor: Executor, control: Control, sink: Sink) !Runner {
        try control.check();
        if (request.outputs) |config| {
            try config.validate();
            if (request.output_masks) |masks| if (masks.len != config.targets.len) return error.InvalidChunkOutputs;
            if (request.output_executor == null) return error.InvalidChunkOutputs;
        }
        if (request.observe_only) {
            if (request.execute or request.continuation != null or request.outputs == null) return error.InvalidChunkPolicy;
            for (request.outputs.?.targets) |target| if (target.execute) return error.InvalidChunkPolicy;
        }
        try request.policy.validate();
        try request.limits.validate();
        if (request.max_chunks > request.limits.max_chunks or request.max_working_bytes == 0) return error.InvalidChunkPolicy;
        const bytes = switch (request.input) {
            .text => |text| text,
            .binary => |b| b.data,
            .source => return error.UnresolvedChunkSource,
        };
        const mime = switch (request.input) {
            .text => "text/plain",
            .binary => |b| b.mime_type,
            .source => return error.UnresolvedChunkSource,
        };
        // A video model can place its windows at turns of the soundtrack.
        if (request.policy.audio_speaker_turns and !request.audio_boundary and
            !(std.ascii.startsWithIgnoreCase(mime, "video/") and request.needs_audio and request.speaker_analysis != null and request.speaker_analysis.?.ensure_video != null))
            return error.InvalidChunkPolicy;
        if (request.policy.audio_speaker_turns and (request.speaker_analysis == null or request.speaker_analysis.?.boundary == null)) return error.InvalidChunkPolicy;
        // Shot cuts place video windows only.
        if (request.policy.video_shot_cuts and (!std.ascii.startsWithIgnoreCase(mime, "video/") or request.shot_analysis == null)) return error.InvalidChunkPolicy;
        var planning_model = executor.model;
        const speaker_identity = if (request.speaker_analysis) |analysis| if (analysis.recipe_id) |recipe| try std.fmt.allocPrint(a, "{s}:speaker-turns:{s}", .{ executor.model.planning_identity, recipe }) else null else null;
        defer if (speaker_identity) |value| a.free(value);
        if (speaker_identity) |value| planning_model.planning_identity = value;
        const shot_identity = if (request.policy.video_shot_cuts) if (request.shot_analysis.?.recipe_id) |recipe| try std.fmt.allocPrint(a, "{s}:shot-cuts:{s}", .{ planning_model.planning_identity, recipe }) else null else null;
        defer if (shot_identity) |value| a.free(value);
        if (shot_identity) |value| planning_model.planning_identity = value;
        const base_identity = if (request.native_source) |source| try planning.Identity.initPinned(source.identity, mime, request.source_version, planning_model, request.policy) else try planning.Identity.init(bytes, mime, request.source_version, planning_model, request.policy);
        const temporal_media = std.ascii.startsWithIgnoreCase(mime, "video/") or std.ascii.startsWithIgnoreCase(mime, "audio/");
        const identity = if (temporal_media) base_identity.withPlaybackRecipe(planning.media_playback_recipe) else base_identity;
        const start = if (request.continuation) |cursor| try identity.parseContinuation(cursor) else 0;
        var self = Runner{ .allocator = a, .executor = executor, .request = request, .control = control, .sink = sink, .summary = .{ .identity = identity, .start_ordinal = start, .next_ordinal = start }, .pool = .{ .limits = .{ .host_bytes = request.max_working_bytes } } };
        if (request.outputs) |config| {
            self.summary.output_count = config.targets.len;
            for (config.targets, 0..) |target, i| {
                self.summary.output_counts[i] = .{ .name = target.name, .required = target.required };
                if (std.mem.eql(u8, target.name, config.boundary_model)) self.boundary_target_index = i;
                self.selective_video = self.selective_video or !target.execute or target.skip_windows.len != 0;
            }
        }
        return self;
    }
    fn check(raw: ?*const anyopaque) !void {
        const self: *const Runner = @ptrCast(@alignCast(raw.?));
        try self.control.check();
    }
    fn interested(self: *Runner) !bool {
        try self.control.check();
        if (self.ordinal < self.summary.start_ordinal) return false;
        if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks) {
            self.stopped = true;
            return false;
        }
        return true;
    }
    /// Returns false after an explicit output cap. Every accepted item advances
    /// the continuation only after its consumer acknowledges successful delivery.
    fn emit(self: *Runner, shape: planning.Descriptor, payload: Payload, mime: []const u8) !bool {
        return self.emitReady(shape, payload, mime, null, null);
    }
    /// Consumes ready even when the sink stops or rejects publication.
    fn emitReady(self: *Runner, shape: planning.Descriptor, payload: Payload, mime: []const u8, ready: ?Output, measured_ready: ?Preflight) !bool {
        var selected_pictures: ?[]const u64 = if (measured_ready) |measured| measured.selected_pictures else null;
        defer if (selected_pictures) |pictures| self.allocator.free(pictures);
        var result: ?Output = ready;
        defer if (result) |value| self.allocator.free(value.vector);
        const ordinal = self.ordinal;
        self.ordinal = try std.math.add(u64, ordinal, 1);
        if (ordinal < self.summary.start_ordinal) return true;
        if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks) {
            self.stopped = true;
            return false;
        }
        try self.control.check();
        var descriptor = shape;
        descriptor.ordinal = ordinal;
        if (payload == .raster and descriptor.coordinates.raster_width == null) {
            descriptor.coordinates.raster_width = payload.raster.width;
            descriptor.coordinates.raster_height = payload.raster.height;
        }
        if (descriptor.coordinates.kind == .pdf) {
            descriptor.coordinates.page_box = self.page_box;
            descriptor.coordinates.page_rotation = self.page_rotation;
        }
        if (measured_ready orelse try self.measurePayload(payload)) |measured| {
            selected_pictures = measured.selected_pictures;
            descriptor.coordinates.selected_pictures = measured.selected_pictures;
            descriptor.coordinates.picture_basis = measured.picture_basis;
            descriptor.input_tokens = measured.input_tokens;
            if (measured.picture_count) |n| descriptor.coordinates.picture_count = n;
            if (measured.input_tokens > try self.executor.model.capacity()) return error.ChunkUnitTooLarge;
        }
        try descriptor.coordinates.validate();
        var id: [85]u8 = undefined;
        var item = Item{ .identity = self.summary.identity, .context = if (self.executor.describe) |describe| describe(self.executor.context) else null, .descriptor = descriptor, .id = self.summary.identity.cursor(ordinal, &id), .mime_type = mime };
        const execute_boundary = self.request.execute and self.boundaryWants(ordinal);
        if (execute_boundary) {
            if (ready == null) result = self.executor.embed(self.executor.context, self.allocator, payload) catch |err| blk: {
                // A busy provider is admission pressure, including after an
                // acknowledged prefix. Never publish it as a failed chunk or
                // lose the cursor needed to resume that exact ordinal.
                const failure = if (err == error.QueueFull) error.ResourceTemporarilyUnavailable else err;
                if (!self.request.allow_partial or abort(failure)) return failure;
                item.failure = failure;
                break :blk null;
            };
            if (result) |value| {
                if (value.input_tokens > self.executor.model.context_tokens) return error.ChunkUnitTooLarge;
                for (value.vector) |v| if (!std.math.isFinite(v)) return error.InvalidEmbeddingOutput;
                item.embedding = value.vector;
                item.descriptor.input_tokens = value.input_tokens;
            }
        }
        // Speculative preparation may borrow the same immutable range cache or
        // decoder as secondary consumers. Join after primary model work, before
        // audio reads and output execution, while retaining backbone overlap.
        if (payload == .video) if (payload.video.preparation_join) |join| join.join(join.context);
        var output_arena = std.heap.ArenaAllocator.init(self.allocator);
        defer output_arena.deinit();
        var output_payload = payload;
        var speaker_result: VideoSpeakerResult = .{};
        defer if (speaker_result.pcm) |*lease| lease.deinit(self.allocator);
        var borrowed_audio: ?@import("media_chunking_audio.zig").Lease = null;
        defer if (borrowed_audio) |*lease| lease.deinit(self.allocator);
        const video_needs_audio = payload == .video and self.request.needs_audio and self.ordinalNeedsAudio(ordinal);
        if (video_needs_audio) {
            try self.prepareVideoAudio();
            output_payload.video.audio_failure = self.audio_failure;
            output_payload.video.speaker_failure = self.video_speaker_failure;
            if (self.audio_provider) |provider| {
                const range = try soundtrackRange(provider, descriptor.coordinates.start_ns orelse return error.InvalidChunkCoordinates, descriptor.coordinates.end_ns orelse return error.InvalidChunkCoordinates);
                const first = range.first;
                const known_samples = range.known_samples;
                const extent = range.extent;
                // Streams can advertise a ceiling until EOF is known. Only
                // synthesize skipped windows from an exact sample extent.
                if (known_samples != null and extent.samples != 0 and !try self.audioReplayNeeded(ordinal, extent)) {
                    output_payload.video.masked_audio = extent;
                } else {
                    if (self.request.execute_outputs and extent.samples != 0 and output_payload.video.speaker_failure == null) {
                        if (self.request.speaker_analysis) |analysis| {
                            const speaker_start = descriptor.coordinates.start_ns.?;
                            const speaker_end = descriptor.coordinates.end_ns.?;
                            if (analysis.ensure_video) |ensure| {
                                const owner = self.video_audio.?;
                                const optional_provider = if (!owner.optional_audio and owner.speaker_reader != null) owner.speaker_reader.?.provider() else null;
                                try ensure(analysis.context, .{ .ordinal = ordinal, .start = speaker_start, .end = speaker_end, .extent = extent, .first = first }, optional_provider, &speaker_result);
                                output_payload.video.speaker_failures = &speaker_result.failures;
                            } else if (analysis.ensure) |ensure| {
                                ensure(analysis.context, output_arena.allocator(), speaker_start, speaker_end, false) catch |err| {
                                    const optional = if (self.video_audio) |owner| owner.optional_speakers else false;
                                    if (!optional or !optionalAudioPressure(err)) return err;
                                    output_payload.video.speaker_failure = err;
                                };
                            }
                        }
                    }
                    borrowed_audio = if (speaker_result.pcm) |lease| reused: {
                        speaker_result.pcm = null;
                        break :reused lease;
                    } else if (extent.samples == 0) .{ .pcm = .{ .samples = &.{}, .sample_rate = provider.sample_rate } } else provider.read(provider.context, self.allocator, first, first + extent.samples) catch |err| blk: {
                        const optional = if (self.video_audio) |owner| owner.optional_audio else false;
                        if (abort(err) and !(optional and optionalAudioPressure(err))) return err;
                        output_payload.video.audio_failure = err;
                        break :blk null;
                    };
                    if (borrowed_audio) |lease| {
                        output_payload.video.audio = lease.pcm;
                        output_payload.video.audio_start_ns = extent.start_ns;
                    }
                }
            }
        }
        if (self.request.execute_outputs) {
            if (payload != .video) if (self.request.speaker_analysis) |analysis| if (analysis.ensure) |ensure| {
                if (item.descriptor.coordinates.start_ns) |start| try ensure(analysis.context, output_arena.allocator(), start, item.descriptor.coordinates.end_ns.?, false);
            };
            if (self.request.output_executor) |consumer| item.outputs = try consumer.execute(consumer.context, output_arena.allocator(), output_payload, descriptor, item.context, result, item.failure, self.request.allow_partial);
        }
        var required_failure = item.failure != null;
        var optional_failure = false;
        var coverage = self.summary.output_counts;
        if (if (self.request.execute_outputs) self.request.outputs else null) |config| {
            for (config.targets, 0..) |target, index| {
                var seen: usize = 0;
                for (item.outputs) |value| {
                    if (!std.mem.eql(u8, value.name, target.name)) continue;
                    try value.validate(target);
                    if (value.status == .skipped and self.outputWants(target, index, ordinal, value.sub_index)) return error.InvalidChunkOutput;
                    if (value.kind != target.kind or value.required != target.required or !std.mem.eql(u8, value.model, target.model) or value.sub_index != seen) return error.InvalidChunkOutput;
                    seen += 1;
                    if (value.status == .failed) {
                        coverage[index].failed += 1;
                        if (target.required) required_failure = true else optional_failure = true;
                    } else if (value.status == .skipped) coverage[index].skipped += 1 else coverage[index].complete += 1;
                }
                if (seen == 0) return error.InvalidChunkOutput;
            }
            for (item.outputs) |value| {
                var known = false;
                for (config.targets) |target| if (std.mem.eql(u8, value.name, target.name)) {
                    known = true;
                    break;
                };
                if (!known) return error.InvalidChunkOutput;
            }
        }
        if (self.request.native_content and payload == .text) item.text = payload.text;
        var content: ?[]u8 = null;
        defer if (content) |bytes| self.allocator.free(bytes);
        if (self.request.include_content) switch (payload) {
            .text => |text| item.text = text,
            .pcm => |pcm| {
                content = try audio.wav.encodeInterleaved(self.allocator, pcm.samples, 1, .{ .audio_format = 3, .sample_rate = pcm.sample_rate, .bits_per_sample = 32 });
                item.data = content;
            },
            .raster => |raster| {
                const pixels = try self.allocator.alloc(u8, @as(usize, raster.width) * raster.height * 4);
                defer self.allocator.free(pixels);
                for (0..raster.height) |row| @memcpy(pixels[row * raster.width * 4 ..][0 .. raster.width * 4], raster.bytes[row * raster.stride_bytes ..][0 .. raster.width * 4]);
                content = try chunker.png.encodeRgba(self.allocator, raster.width, raster.height, pixels);
                item.data = content;
            },
            .video => {}, // Original source + interval is the replay recipe.
        };
        try self.sink.accept(self.sink.context, item);
        if (borrowed_audio) |lease| if (lease.pcm.samples.len != 0) if (self.audio_provider) |provider| {
            acknowledgeAudioStart(provider, item.descriptor.coordinates.end_ns.? -| self.request.policy.overlap_ns);
        };
        if (self.request.speaker_analysis) |analysis| if (analysis.checkpoint) |save| save(analysis.context, false);
        self.summary.emitted += 1;
        self.summary.output_counts = coverage;
        self.summary.degraded = self.summary.degraded or optional_failure;
        self.summary.failed += @intFromBool(required_failure);
        if (required_failure and self.summary.retry_ordinal == null) self.summary.retry_ordinal = ordinal;
        self.summary.next_ordinal = self.ordinal;
        return true;
    }
    pub fn run(self: *Runner) !Summary {
        defer self.finishSpeakers();
        const scope = image.work_control.Scope.enter(self.control.imageWorkControl());
        defer scope.deinit();
        try self.control.check();
        if (self.request.observe_only) {
            // Identity.init already binds immutable source metadata/content,
            // model planning assets and policy. No parser, decode, token count
            // or model execution is needed to observe deployed generations.
            var arena = std.heap.ArenaAllocator.init(self.allocator);
            defer arena.deinit();
            const descriptor = planning.Descriptor{ .ordinal = 0, .input_tokens = 0, .coordinates = .{ .kind = .text, .start_byte = 0, .end_byte = 0 } };
            const context = if (self.executor.describe) |describe| describe(self.executor.context) else null;
            const values = try self.request.output_executor.?.execute(self.request.output_executor.?.context, arena.allocator(), .{ .text = "" }, descriptor, context, null, null, true);
            var id: [85]u8 = undefined;
            try self.sink.accept(self.sink.context, .{ .observation = true, .identity = self.summary.identity, .context = context, .descriptor = descriptor, .id = self.summary.identity.cursor(0, &id), .mime_type = "application/json", .outputs = values });
            self.summary.complete = true;
            return self.summary;
        }
        if (self.request.native_source) |source| {
            try self.readSource(source);
        } else switch (self.request.input) {
            .source => return error.UnresolvedChunkSource,
            .text => |text| try self.textChunks(text, null),
            .binary => |binary| {
                const essence = binary.mime_type[0 .. std.mem.indexOfScalar(u8, binary.mime_type, ';') orelse binary.mime_type.len];
                if (std.ascii.startsWithIgnoreCase(essence, "text/") or std.ascii.eqlIgnoreCase(essence, "application/json")) {
                    try self.textChunks(binary.data, null);
                } else if (std.ascii.eqlIgnoreCase(essence, "application/pdf")) {
                    try self.document(binary.data);
                } else if (std.ascii.eqlIgnoreCase(essence, "image/gif")) {
                    try self.animation(binary.data);
                } else if (std.ascii.startsWithIgnoreCase(essence, "image/")) {
                    try self.still(binary.data);
                } else if (std.ascii.startsWithIgnoreCase(essence, "audio/")) {
                    try self.sound(binary.data);
                } else if (std.ascii.startsWithIgnoreCase(essence, "video/")) {
                    try self.movie(binary.data);
                } else return error.UnsupportedChunkMediaType;
            },
        }
        if (!self.stopped and self.ordinal < self.summary.start_ordinal) return error.InvalidChunkContinuation;
        self.summary.source_complete = !self.stopped;
        self.summary.complete = self.summary.source_complete and self.summary.failed == 0;
        return self.summary;
    }
    fn textChunks(self: *Runner, bytes: []const u8, page: ?u32) !void {
        var cursor = planning.Text{ .text = bytes, .page = page, .policy = self.request.policy, .model = self.executor.model, .counter = .{ .context = self.executor.context, .count = self.executor.count_text, .count_overlap = self.executor.count_overlap }, .control = .{ .context = self, .check_fn = check } };
        while (try cursor.next()) |descriptor| {
            if (!try self.emit(descriptor, .{ .text = bytes[descriptor.coordinates.start_byte.?..descriptor.coordinates.end_byte.?] }, "text/plain")) break;
        }
    }
    fn rasterChunks(self: *Runner, input: image.BorrowedRasterAttachment, page: ?u32) !void {
        var cursor = planning.Image{ .width = input.width, .height = input.height, .policy = self.request.policy };
        while (try cursor.next()) |shape| {
            var descriptor = shape;
            descriptor.coordinates.raster_width = input.width;
            descriptor.coordinates.raster_height = input.height;
            if (page) |number| {
                descriptor.coordinates.kind = .pdf;
                descriptor.coordinates.page = number;
            }
            const box = descriptor.coordinates.region.?;
            const width = box[2] - box[0];
            const height = box[3] - box[1];
            const start = @as(usize, box[1]) * input.stride_bytes + box[0] * 4;
            const end = start + @as(usize, height - 1) * input.stride_bytes + width * 4;
            var cropped = input;
            cropped.bytes = input.bytes[start..end];
            cropped.width = width;
            cropped.height = height;
            cropped.page_number = page;
            try cropped.validate();
            if (!try self.emit(descriptor, .{ .raster = cropped }, "image/png")) break;
        }
    }
    fn still(self: *Runner, bytes: []const u8) !void {
        const info = try image.inspectEncoded(bytes);
        try image.DecodeLimits.inference_default.validate(info.width, info.height);
        var permit = try self.pool.acquire(.{ .host_bytes = @as(u64, info.width) * info.height * 8 });
        defer permit.deinit();
        const decoded = try @import("image.zig").decode(self.allocator, bytes);
        defer decoded.deinit(self.allocator);
        const rgba = try self.allocator.alloc(u8, @as(usize, decoded.width) * decoded.height * 4);
        defer self.allocator.free(rgba);
        for (0..@as(usize, decoded.width) * decoded.height) |i| {
            @memcpy(rgba[i * 4 ..][0..3], decoded.data[i * 3 ..][0..3]);
            rgba[i * 4 + 3] = 255;
        }
        try self.rasterChunks(.{ .bytes = rgba, .width = decoded.width, .height = decoded.height, .stride_bytes = @as(usize, decoded.width) * 4 }, null);
    }
    fn animation(self: *Runner, bytes: []const u8) !void {
        const info = try image.inspectEncoded(bytes);
        var permit = try self.pool.acquire(.{ .host_bytes = @as(u64, info.width) * info.height * 12 });
        defer permit.deinit();
        const Capture = struct {
            runner: *Runner,
            time_ns: i64 = 0,
            fn accept(raw: *anyopaque, index: usize, frame: image.gif.BorrowedFrame) !bool {
                const self_: *@This() = @ptrCast(@alignCast(raw));
                try self_.runner.control.check();
                const end = try std.math.add(i64, self_.time_ns, @as(i64, frame.delay_ms) * std.time.ns_per_ms);
                const shape = planning.Descriptor{ .ordinal = 0, .coordinates = .{ .kind = .gif, .start_ns = self_.time_ns, .end_ns = end, .first_picture = index, .picture_count = 1 }, .input_tokens = 0 };
                self_.time_ns = end;
                return self_.runner.emit(shape, .{ .raster = .{ .bytes = frame.rgba, .width = frame.width, .height = frame.height, .stride_bytes = @as(usize, frame.width) * 4 } }, "image/png");
            }
        };
        var capture = Capture{ .runner = self };
        var visited = image.gif.VisitResult{};
        try image.gif.visitFramesAllocBounded(self.allocator, bytes, self.request.max_working_bytes, .{ .context = &capture, .accept = Capture.accept, .result = &visited });
        if (!visited.complete) self.stopped = true;
    }
    // Keep the cold first page streaming. The first continuation pays for an
    // exact codec index; subsequent pages reuse bounded decoder seeks.
    fn soundSeekable(self: *Runner, bytes: []const u8) !bool {
        if (self.request.native_source != null) return false;
        const cache = self.request.index_cache orelse return false;
        const admission = self.request.index_cache_admission orelse return false;
        const format = audio.detectFormat(bytes) orelse return false;
        const aac = format == .mp4;
        if (!aac and format != .mp3 and format != .flac and format != .ogg and format != .opus and format != .webm) return false;
        const key = @import("media_index_cache.zig").Cache.inlineAudioKey(self.summary.identity.source, aac, self.request.limits.max_index_packets, self.request.max_working_bytes);
        const adapter = self.control.imageWorkControl();
        const scope = @import("inference_audio").work_control.Scope.enter(.{ .context = adapter.context, .check_fn = adapter.check_fn });
        defer scope.deinit();
        const identity = std.fmt.bytesToHex(self.summary.identity.source, .lower);
        var source = media.source.Source{ .allocator = self.allocator, .storage = .{ .borrowed = bytes }, .identity = &identity, .limits = .{ .max_total_bytes = 512 * 1024 * 1024 }, .admission_pool = &self.pool, .control = .{ .context = adapter.context, .check_fn = adapter.check_fn } };
        var hit = cache.get(key);
        var building: ?@import("media_speaker_flights.zig").Registry.Lease = null;
        defer if (building) |lease| lease.deinit();
        if (hit == null and self.summary.start_ordinal > 0) {
            building = try cache.acquireBuild(key, self.control);
            hit = cache.get(key);
        }
        if (hit) |entry| {
            defer cache.release(entry);
            if (building) |lease| lease.deinit();
            building = null;
            if (aac) {
                var reader = entry.data.aac.reader(self.allocator, &source);
                defer reader.deinit();
                try self.soundWindows(reader.provider());
            } else {
                var reader = @import("media_audio_seek.zig").Reader{ .index = &entry.data.audio, .bytes = bytes, .control = self.control };
                try self.soundWindows(reader.provider());
            }
            return true;
        }
        if (self.summary.start_ordinal == 0) return false;
        if (aac) {
            var owner = @import("media_chunking_audio_source.zig").Mp4.init(self.allocator, &source, @min(64 * 1024 * 1024, self.request.max_working_bytes), self.request.limits.max_index_packets) catch |err| switch (err) {
                error.UnsupportedAudioFormat, error.UnsupportedStreamingAudioProfile => return false,
                else => return err,
            };
            defer owner.deinit();
            _ = cache.audio_builds.fetchAdd(1, .monotonic);
            cache.remember(std.heap.smp_allocator, key, .{ .aac = owner }, admission);
            if (building) |lease| lease.deinit();
            building = null;
            try self.soundWindows(owner.provider());
        } else {
            var index = @import("media_audio_seek.zig").Index.initAdmitted(self.allocator, bytes, self.request.limits.max_index_packets, .{ .context = admission.context, .acquire = admission.acquire }) catch |err| switch (err) {
                error.UnsupportedAudioFormat, error.UnsupportedStreamingAudioProfile => return false,
                else => return err,
            };
            defer index.deinit();
            _ = cache.audio_builds.fetchAdd(1, .monotonic);
            cache.remember(std.heap.smp_allocator, key, .{ .audio = index }, admission);
            if (building) |lease| lease.deinit();
            building = null;
            var reader = @import("media_audio_seek.zig").Reader{ .index = &index, .bytes = bytes, .control = self.control };
            try self.soundWindows(reader.provider());
        }
        return true;
    }
    fn sound(self: *Runner, bytes: []const u8) !void {
        const providers = @import("media_chunking_audio.zig");
        if (audio.detectFormat(bytes)) |format| if (format == .wav) {
            var wav = providers.Wav{ .parsed = try audio.wav.parseData(bytes) };
            try self.soundWindows(wav.provider());
            return;
        };
        if (try self.soundSeekable(bytes)) return;
        if (try providers.Stream.start(self.allocator, bytes, self.control)) |stream| {
            defer stream.deinit();
            try self.soundWindows(stream.provider());
            if (!self.stopped) try stream.finish();
            return;
        }
        var permit = try self.pool.acquire(.{ .host_bytes = self.request.max_working_bytes });
        defer permit.deinit();
        const adapter = self.control.imageWorkControl();
        var decoded = try audio.decodeBounded(self.allocator, bytes, .{ .control = .{ .context = adapter.context, .check_fn = adapter.check_fn } }, self.request.max_working_bytes);
        defer decoded.deinit();
        var pcm = providers.Pcm{ .pcm = .{ .samples = decoded.samples, .sample_rate = decoded.sample_rate } };
        try self.soundWindows(pcm.provider());
    }
    fn finishSpeakers(self: *Runner) void {
        if (self.request.speaker_analysis) |analysis| if (analysis.close) |close| close(analysis.context);
    }
    fn prepareSpeakers(self: *Runner, provider: @import("media_chunking_audio.zig").Provider, video_input: bool) !void {
        if (self.request.speaker_analysis) |analysis| {
            const cacheable = if (self.request.native_source) |source| switch (source.storage) {
                .range => |range| range.immutable_binding != null,
                .borrowed => false,
            } else true;
            const prepare = if (video_input) analysis.prepare_video orelse analysis.prepare else analysis.prepare;
            try prepare(analysis.context, self.allocator, provider, self.request.max_working_bytes, self.summary.identity.source, self.request.source_version, cacheable);
        }
    }
    fn acknowledgeAudioStart(provider: @import("media_chunking_audio.zig").Provider, offset_ns: i64) void {
        const acknowledge = provider.acknowledge_frame_start orelse return;
        const ns: u128 = @intCast(@max(0, offset_ns));
        const sample: usize = @intCast(@min(provider.samples, @divFloor(ns * provider.sample_rate + std.time.ns_per_s - 1, std.time.ns_per_s)));
        acknowledge(provider.context, sample);
    }

    fn restoreAudioFrames(self: *Runner, provider: @import("media_chunking_audio.zig").Provider, frames: *@import("media_chunking_audio.zig").FrameCheckpointSession) void {
        if (self.request.audio_plan_store) |store| if (provider.restore_frames) |restore| restore(provider.context, self.allocator, store, frames);
    }

    fn saveAudioFrames(self: *Runner, provider: @import("media_chunking_audio.zig").Provider, frames: *@import("media_chunking_audio.zig").FrameCheckpointSession) void {
        if (self.request.audio_plan_store) |store| if (provider.save_frames) |save| save(provider.context, self.allocator, store, frames);
    }

    fn soundWindows(self: *Runner, provider: @import("media_chunking_audio.zig").Provider) !void {
        var frames: @import("media_chunking_audio.zig").FrameCheckpointSession = .{};
        self.restoreAudioFrames(provider, &frames);
        defer self.saveAudioFrames(provider, &frames);
        self.emitSoundWindows(provider) catch |err| {
            if (!self.stopPageOnReadPressure(err)) return err;
        };
    }

    fn emitSoundWindows(self: *Runner, provider: @import("media_chunking_audio.zig").Provider) !void {
        defer self.finishSpeakers();
        try self.prepareSpeakers(provider, false);
        if (provider.sample_rate == 0) return error.UnsupportedAudioFormat;
        const final = if (provider.final_samples) |length| length(provider.context) else provider.samples;
        const ceiling_ns = @divFloor(@as(u128, final orelse provider.samples) * std.time.ns_per_s + provider.sample_rate - 1, provider.sample_rate);
        const end = std.math.cast(i64, ceiling_ns) orelse if (final == null) std.math.maxInt(i64) else return error.TimestampOverflow;
        var cursor = planning.Temporal{ .kind = .audio, .end_ns = end, .policy = self.request.policy, .model = self.executor.model, .picture_tokens = 0 };
        const plan = @import("media_audio_plan.zig");
        const speaker_plan_key = blk: {
            if (!self.request.policy.audio_speaker_turns) break :blk null;
            if (self.request.native_source) |source| switch (source.storage) {
                .range => |range| if (range.immutable_binding == null) break :blk null,
                .borrowed => break :blk null,
            };
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update("speaker-boundary-directory-v1");
            hash.update(&self.summary.identity.plan);
            hash.update(&std.mem.toBytes(std.mem.nativeToLittle(u32, provider.sample_rate)));
            var digest: [32]u8 = undefined;
            hash.final(&digest);
            break :blk @as(?[32]u8, digest);
        };
        const plan_key = if (speaker_plan_key != null and self.request.index_cache != null and self.request.index_cache_admission != null) speaker_plan_key else if (self.request.policy.audio_pause_ns > 0 and provider.probe == null and provider.final_samples == null and self.request.index_cache != null and self.request.index_cache_admission != null)
            if (self.request.native_source) |source| plan.key(source, self.summary.identity.plan, provider.sample_rate, provider.samples) else null
        else
            null;
        var checkpoints: @import("media_audio_checkpoints.zig").Owner = undefined;
        if (plan_key) |key| checkpoints.init(std.heap.smp_allocator, self.request.index_cache.?, self.request.index_cache_admission.?, key, self.request.audio_plan_store, self.summary.start_ordinal);
        defer if (plan_key != null) checkpoints.deinit();
        if (plan_key != null) if (checkpoints.checkpoint()) |point| {
            if (point.offset_ns <= end) {
                cursor.offset_ns = point.offset_ns;
                self.ordinal = point.ordinal;
            }
        };
        defer if (plan_key != null) {
            if (self.control.check()) |_| checkpoints.finish() else |_| {}
        };

        while (true) {
            if (cursor.offset_ns >= cursor.end_ns) break;
            if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks) {
                self.stopped = true;
                break;
            }
            const skip_acknowledged = self.ordinal < self.summary.start_ordinal and self.request.policy.audio_pause_ns == 0 and !self.request.policy.audio_speaker_turns and (self.executor.audio_tokens != null or self.executor.preflight == null);
            var probed: ?@import("media_chunking_audio.zig").Lease = null;
            defer if (probed) |*lease| lease.deinit(self.allocator);
            var probed_first: usize = 0;
            if ((!self.request.policy.audio_speaker_turns or self.executor.model.min_audio_ns > 0) and (provider.probe != null or provider.probe_window != null)) {
                // Look ahead for the minimum-duration final window. Providers
                // that decode during the probe can lend those samples to emit.
                probed_first = @intCast(@min(provider.samples, @divFloor(@as(u128, @intCast(cursor.offset_ns)) * provider.sample_rate + std.time.ns_per_s - 1, std.time.ns_per_s)));
                const window_end_ns = @as(u128, @intCast(cursor.offset_ns)) + @as(u128, @intCast(@min(self.request.policy.window_ns, self.executor.model.max_audio_ns)));
                const lookahead_ns = window_end_ns + @as(u128, @intCast(self.executor.model.min_audio_ns));
                // Forward streams may need a read beyond the boundary to
                // observe EOF. Indexed FLAC discovers EOF from its last frame.
                const extra_sample: u128 = @intFromBool(provider.probe_window == null or self.executor.model.min_audio_ns > 0);
                const stop: usize = @intCast(@min(provider.samples, @divFloor(lookahead_ns * provider.sample_rate, std.time.ns_per_s) + extra_sample));
                const discovered = if (provider.probe_window) |probe| discovered: {
                    // Acknowledged windows only need enough tail data to
                    // reconstruct an EOF-adjusted boundary.
                    const probe_first = if (skip_acknowledged) @max(probed_first, stop -| 1) else probed_first;
                    const retain_end = if (skip_acknowledged) probe_first else @as(usize, @intCast(@min(stop, @divFloor(window_end_ns * provider.sample_rate, std.time.ns_per_s))));
                    probed = try probe(provider.context, self.allocator, probe_first, @max(probe_first, retain_end), stop);
                    break :discovered if (provider.final_samples) |length| length(provider.context) else null;
                } else try provider.probe.?(provider.context, probed_first, stop);
                if (discovered) |samples| cursor.end_ns = std.math.cast(i64, @divFloor(@as(u128, samples) * std.time.ns_per_s + provider.sample_rate - 1, provider.sample_rate)) orelse return error.TimestampOverflow;
            }
            const planned = (try cursor.next()) orelse break;
            var descriptor = planned;
            var speaker_cut = false;
            if (self.request.policy.audio_speaker_turns) {
                const analysis = self.request.speaker_analysis.?;
                if (analysis.ensure) |ensure| try ensure(analysis.context, self.allocator, descriptor.coordinates.start_ns.?, descriptor.coordinates.end_ns.?, true);
                if (analysis.samples) |length| {
                    if (length(analysis.context)) |samples| cursor.end_ns = std.math.cast(i64, @divFloor(@as(u128, samples) * std.time.ns_per_s + provider.sample_rate - 1, provider.sample_rate)) orelse return error.TimestampOverflow;
                }
                const turn = try analysis.boundary.?(analysis.context, descriptor.coordinates.start_ns.?, descriptor.coordinates.end_ns.?);
                speaker_cut = turn.end_ns < descriptor.coordinates.end_ns.?;
                descriptor.coordinates.end_ns = turn.end_ns;
                setTurnSpeakers(&descriptor.coordinates, turn.heard);
                cursor.offset_ns = turn.end_ns;
            }
            const first: usize = @intCast(@min(provider.samples, @divFloor(@as(u128, @intCast(descriptor.coordinates.start_ns.?)) * provider.sample_rate + std.time.ns_per_s - 1, std.time.ns_per_s)));
            var last: usize = @intCast(@min(provider.samples, @divFloor(@as(u128, @intCast(descriptor.coordinates.end_ns.?)) * provider.sample_rate + (if (speaker_cut) @as(u128, std.time.ns_per_s / 2) else 0), std.time.ns_per_s)));
            if (last <= first) continue;
            if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks) {
                self.stopped = true;
                break;
            }
            if (self.executor.audio_tokens) |count| {
                var lo = first;
                var hi = last;
                while (lo < hi) {
                    const mid = lo + (hi - lo + 1) / 2;
                    const cost = count(self.executor.context, mid - first, provider.sample_rate) catch |err| {
                        if (err == error.EmptyEmbeddingInput) {
                            lo = mid;
                            continue;
                        }
                        return err;
                    };
                    if (cost <= try self.executor.model.capacity()) lo = mid else hi = mid - 1;
                }
                if (lo < last) {
                    last = lo;
                    const stop: i64 = @intCast(@divFloor(@as(u128, last) * std.time.ns_per_s, provider.sample_rate));
                    if (stop <= descriptor.coordinates.start_ns.? + self.request.policy.overlap_ns) return error.ChunkUnitTooLarge;
                    cursor.offset_ns = stop - self.request.policy.overlap_ns;
                }
            }
            if (skip_acknowledged) {
                const actual_samples = if (provider.final_samples) |length| length(provider.context) orelse provider.samples else provider.samples;
                if (last < actual_samples) {
                    const stop: i64 = @intCast(@divFloor(@as(u128, last) * std.time.ns_per_s, provider.sample_rate));
                    if (stop <= descriptor.coordinates.start_ns.? + self.request.policy.overlap_ns) return error.ChunkUnitTooLarge;
                    cursor.offset_ns = stop - self.request.policy.overlap_ns;
                }
                self.ordinal = try std.math.add(u64, self.ordinal, 1);
                continue;
            }
            var window = reused: {
                if (probed) |lease| if (first >= probed_first and last - probed_first <= lease.pcm.samples.len) {
                    break :reused @import("media_chunking_audio.zig").Lease{ .pcm = .{ .samples = lease.pcm.samples[first - probed_first .. last - probed_first], .sample_rate = lease.pcm.sample_rate } };
                };
                // Release obsolete lookahead before another allocation.
                if (probed) |*lease| lease.deinit(self.allocator);
                probed = null;
                break :reused try provider.read(provider.context, self.allocator, first, last);
            };
            defer window.deinit(self.allocator);
            if (provider.final_samples) |length| if (length(provider.context)) |samples| {
                cursor.end_ns = std.math.cast(i64, @divFloor(@as(u128, samples) * std.time.ns_per_s + provider.sample_rate - 1, provider.sample_rate)) orelse return error.TimestampOverflow;
            };
            last = first + window.pcm.samples.len;
            if (last == first) break;
            if (if (self.executor.audio_tokens == null) self.executor.preflight else null) |preflight| {
                var lo = first;
                var hi = last;
                while (lo < hi) {
                    const mid = lo + (hi - lo + 1) / 2;
                    const measured = preflight(self.executor.context, .{ .pcm = .{ .samples = window.pcm.samples[0 .. mid - first], .sample_rate = provider.sample_rate } }) catch |err| {
                        if (err == error.EmptyEmbeddingInput) {
                            lo = mid;
                            continue;
                        }
                        return err;
                    };
                    if (measured.input_tokens <= try self.executor.model.capacity()) lo = mid else hi = mid - 1;
                }
                if (lo < last) {
                    last = lo;
                    const stop = std.math.cast(i64, @divFloor(@as(u128, last) * std.time.ns_per_s, provider.sample_rate)) orelse return error.TimestampOverflow;
                    if (stop <= descriptor.coordinates.start_ns.? + self.request.policy.overlap_ns) return error.ChunkUnitTooLarge;
                    descriptor.coordinates.end_ns = stop;
                    cursor.offset_ns = stop - self.request.policy.overlap_ns;
                }
            }
            if (self.request.policy.audio_pause_ns > 0 and last < provider.samples) {
                const rate = provider.sample_rate;
                const silence: usize = @intCast(@min(last - first, @divFloor(@as(u128, @intCast(self.request.policy.audio_pause_ns)) * rate + std.time.ns_per_s - 1, std.time.ns_per_s)));
                const search: usize = @intCast(@min(last - first, @divFloor(@as(u128, @intCast(self.request.policy.audio_pause_search_ns)) * rate, std.time.ns_per_s)));
                const floor = @max(first + 1, last - search);
                const threshold = @as(f32, @floatFromInt(self.request.policy.audio_silence_milli)) / 1000;
                var silent_samples: usize = 0;
                var position = last;
                while (position > floor) {
                    position -= 1;
                    if (@abs(window.pcm.samples[position - first]) <= threshold) silent_samples += 1 else silent_samples = 0;
                    if (silence != 0 and silent_samples >= silence) {
                        last = position + @max(@as(usize, 1), silence / 2);
                        break;
                    }
                }
            }
            descriptor.coordinates.start_sample = first;
            descriptor.coordinates.end_sample = last;
            descriptor.coordinates.sample_rate = provider.sample_rate;
            descriptor.coordinates.start_ns = @intCast(@divFloor(@as(u128, first) * std.time.ns_per_s, provider.sample_rate));
            descriptor.coordinates.end_ns = @intCast(@divFloor(@as(u128, last) * std.time.ns_per_s + provider.sample_rate - 1, provider.sample_rate));
            const analyzed_samples = if (self.request.speaker_analysis) |analysis| if (analysis.samples) |length| length(analysis.context) else null else null;
            const actual_samples = analyzed_samples orelse (if (provider.final_samples) |length| length(provider.context) orelse provider.samples else provider.samples);
            if (self.request.policy.audio_speaker_turns) {
                // Source turns are sample-aligned, represented by floor(ns).
                // Round their inverse above; keep internal clocks half-open so
                // an odd rate such as 11025 Hz does not invent a tiny mixed turn.
                if (last < actual_samples) descriptor.coordinates.end_ns = @intCast(@divFloor(@as(u128, last) * std.time.ns_per_s, provider.sample_rate));
                const analysis = self.request.speaker_analysis.?;
                const turn = try analysis.boundary.?(analysis.context, descriptor.coordinates.start_ns.?, descriptor.coordinates.end_ns.?);
                setTurnSpeakers(&descriptor.coordinates, if (turn.end_ns >= descriptor.coordinates.end_ns.?) turn.heard else .{});
            }
            if (last < actual_samples) {
                const stop: i64 = @intCast(@divFloor(@as(u128, last) * std.time.ns_per_s, provider.sample_rate));
                if (stop <= descriptor.coordinates.start_ns.? + self.request.policy.overlap_ns) return error.ChunkUnitTooLarge;
                cursor.offset_ns = stop - self.request.policy.overlap_ns;
            } else cursor.offset_ns = cursor.end_ns;
            if (last <= first) continue;
            if (plan_key != null) {
                checkpoints.append(.{ .ordinal = self.ordinal, .offset_ns = if (self.request.policy.audio_speaker_turns) descriptor.coordinates.start_ns.? else planned.coordinates.start_ns.? });
                checkpoints.append(.{ .ordinal = try std.math.add(u64, self.ordinal, 1), .offset_ns = if (last == actual_samples) cursor.end_ns else cursor.offset_ns });
            }
            const emitted = self.summary.emitted;
            if (!try self.emit(descriptor, .{ .pcm = .{ .samples = window.pcm.samples[0 .. last - first], .sample_rate = provider.sample_rate } }, "audio/wav")) break;
            if (self.summary.emitted != emitted and last < actual_samples) acknowledgeAudioStart(provider, cursor.offset_ns);
        }
    }
    fn pdfCancelled(raw: ?*const anyopaque) bool {
        const self: *const Runner = @ptrCast(@alignCast(raw.?));
        self.control.check() catch return true;
        return false;
    }
    fn document(self: *Runner, bytes: []const u8) !void {
        var parsed = try pdf.reader.Reader.initWithDecodeLimitsAndCancellation(self.allocator, bytes, .{}, .{ .context = self, .is_cancelled_fn = pdfCancelled });
        defer parsed.deinit();
        const count = try parsed.pageCount();
        for (1..count + 1) |page| {
            try self.control.check();
            const box = try parsed.extractPageBox(page);
            self.page_box = .{ box.min_x, box.min_y, box.max_x, box.max_y };
            self.page_rotation = try parsed.extractPageRotation(page);
            const text_bytes = try parsed.extractPageTextAlloc(page);
            defer self.allocator.free(text_bytes);
            if (std.mem.trim(u8, text_bytes, &std.ascii.whitespace).len != 0) {
                try self.textChunks(text_bytes, @intCast(page));
            } else {
                var rendered = try pdf.renderParsedPageRasterAdaptiveAlloc(self.allocator, &parsed, page, 144, 16 * 1024 * 1024, 4096);
                defer rendered.deinit(self.allocator);
                try self.rasterChunks(.{ .bytes = rendered.bytes, .width = rendered.width, .height = rendered.height, .stride_bytes = rendered.stride }, @intCast(page));
            }
            if (self.stopped) break;
        }
    }
    fn readSource(self: *Runner, supplied: *media.source.Source) !void {
        if (supplied.length() == 0) return error.EmptySource;
        if (supplied.limits.max_read_bytes == 0) return error.ResourceLimitExceeded;
        if (self.request.input != .binary) return error.InvalidChunkSource;
        const adapter = self.control.imageWorkControl();
        const controls = media.source.ReadControl{ .source = supplied.control, .worker = .{ .context = adapter.context, .check_fn = adapter.check_fn } };
        var source = supplied.view(self.allocator, &self.pool, controls.control());
        const mime = self.request.input.binary.mime_type;
        if (std.ascii.startsWithIgnoreCase(mime, "video/") and !self.request.audio_boundary) {
            source.identity = &self.summary.identity.source;
            return self.movieSource(&source, switch (source.storage) {
                .borrowed => |bytes| bytes,
                .range => &.{},
            });
        }
        if ((self.request.audio_boundary and std.ascii.startsWithIgnoreCase(mime, "video/")) or (std.ascii.startsWithIgnoreCase(mime, "audio/") and (audio.detectFormatFromMime(mime) == .mp4 or audio.detectFormatFromMime(mime) == .webm))) {
            var audio_track = try @import("media_chunking_audio_source.zig").Track.initCached(self.allocator, &source, self.control, self.request.max_working_bytes, self.request.limits.max_index_packets, self.request.index_cache, self.request.index_cache_admission);
            defer audio_track.deinit();
            try self.soundWindows(audio_track.provider());
            return;
        }
        if (audio.detectFormatFromMime(mime)) |format| if (format == .wav) {
            var wav = @import("media_chunking_audio.zig").SourceWav{ .layout = try audio.wav.readSourceLayout(&source), .source = &source };
            try self.soundWindows(try wav.provider());
            return;
        };
        const Cache = @import("media_index_cache.zig").Cache;
        const parser: ?Cache.AudioParser = if (audio.detectFormatFromMime(mime)) |format| switch (format) {
            .mp3 => .mp3,
            .flac => .flac,
            .ogg => .ogg,
            .opus => .opus,
            else => null,
        } else null;
        const audio_key = if (parser) |family| Cache.audioKey(&source, family, self.request.limits.max_index_packets, self.request.max_working_bytes) else null;
        var audio_build: ?@import("media_speaker_flights.zig").Registry.Lease = null;
        defer if (audio_build) |lease| lease.deinit();
        if (audio_key) |key| if (self.request.index_cache) |cache| {
            var hit = cache.get(key);
            if (hit == null and self.request.index_cache_admission != null) {
                audio_build = try cache.acquireBuild(key, self.control);
                hit = cache.get(key);
            }
            if (hit) |entry| {
                defer cache.release(entry);
                if (audio_build) |lease| lease.deinit();
                audio_build = null;
                var reader = @import("media_audio_seek.zig").Reader{ .index = &entry.data.audio, .source = &source, .control = self.control };
                try self.soundWindows(reader.provider());
                return;
            }
        };
        if (audio.detectFormatFromMime(mime) == .flac) {
            const Flac = @import("media_flac_seek.zig").Index;
            const admission: ?@import("media_opus_seek.zig").Admission = if (self.request.index_cache_admission) |quota| .{ .context = quota.context, .acquire = quota.acquire } else null;
            const flac: ?Flac = Flac.initSource(&source, self.request.limits.max_index_packets, admission, self.control) catch |err| switch (err) {
                error.UnsupportedStreamingAudioProfile => null,
                else => return err,
            };
            if (flac) |value| {
                var index = @import("media_audio_seek.zig").Index{ .flac = value };
                defer index.deinit();
                if (audio_key) |key| if (self.request.index_cache) |cache| if (self.request.index_cache_admission) |quota| {
                    _ = cache.audio_builds.fetchAdd(1, .monotonic);
                    cache.remember(std.heap.smp_allocator, key, .{ .audio = index }, quota);
                };
                if (audio_build) |lease| lease.deinit();
                audio_build = null;
                var reader = @import("media_audio_seek.zig").Reader{ .index = &index, .source = &source, .control = self.control };
                try self.soundWindows(reader.provider());
                return;
            }
        }
        // Still/document decoders own a bounded contiguous input. Keep this
        // explicit spool separate from the source-backed coded-video path.
        const length = std.math.cast(usize, source.length()) orelse return error.ResourceLimitExceeded;
        if (length > self.request.max_working_bytes) return error.ResourceLimitExceeded;
        const bytes = try self.allocator.alloc(u8, length);
        defer self.allocator.free(bytes);
        var offset: usize = 0;
        while (offset < length) {
            var lease = try source.read(offset, @min(length - offset, source.limits.max_read_bytes));
            defer lease.deinit();
            @memcpy(bytes[offset..][0..lease.bytes.len], lease.bytes);
            offset += lease.bytes.len;
        }
        if (audio_key != null and self.request.index_cache != null and self.request.index_cache_admission != null) {
            const audio_scope = @import("inference_audio").work_control.Scope.enter(.{ .context = adapter.context, .check_fn = adapter.check_fn });
            defer audio_scope.deinit();
            var index = @import("media_audio_seek.zig").Index.initAdmitted(self.allocator, bytes, self.request.limits.max_index_packets, .{ .context = self.request.index_cache_admission.?.context, .acquire = self.request.index_cache_admission.?.acquire }) catch |err| switch (err) {
                error.UnsupportedAudioFormat, error.UnsupportedStreamingAudioProfile => {
                    try self.sound(bytes);
                    return;
                },
                else => return err,
            };
            defer index.deinit();
            if (self.request.index_cache) |cache| _ = cache.audio_builds.fetchAdd(1, .monotonic);
            if (audio_key) |key| if (self.request.index_cache) |cache| if (self.request.index_cache_admission) |admission| cache.remember(std.heap.smp_allocator, key, .{ .audio = index }, admission);
            if (audio_build) |lease| lease.deinit();
            audio_build = null;
            var reader = @import("media_audio_seek.zig").Reader{ .index = &index, .bytes = bytes, .control = self.control };
            try self.soundWindows(reader.provider());
            return;
        }
        const essence = mime[0 .. std.mem.indexOfScalar(u8, mime, ';') orelse mime.len];
        if (std.ascii.startsWithIgnoreCase(essence, "text/") or std.ascii.eqlIgnoreCase(essence, "application/json")) try self.textChunks(bytes, null) else if (std.ascii.eqlIgnoreCase(essence, "application/pdf")) try self.document(bytes) else if (std.ascii.eqlIgnoreCase(essence, "image/gif")) try self.animation(bytes) else if (std.ascii.startsWithIgnoreCase(essence, "image/")) try self.still(bytes) else if (std.ascii.startsWithIgnoreCase(essence, "audio/")) try self.sound(bytes) else if (std.ascii.startsWithIgnoreCase(essence, "video/")) try self.movie(bytes) else return error.UnsupportedChunkMediaType;
    }
    fn movie(self: *Runner, bytes: []const u8) !void {
        if (self.request.audio_boundary) return self.sound(bytes);
        const adapter = self.control.imageWorkControl();
        const content_identity = std.fmt.bytesToHex(self.summary.identity.source, .lower);
        var source = media.source.Source{ .allocator = self.allocator, .storage = .{ .borrowed = bytes }, .identity = &content_identity, .limits = .{ .max_total_bytes = 512 * 1024 * 1024 }, .admission_pool = &self.pool, .control = .{ .context = adapter.context, .check_fn = adapter.check_fn } };
        return self.movieSource(&source, bytes);
    }

    const VideoAudio = struct {
        source: *media.source.Source,
        range_webm: bool = false,
        audio_source: ?media.source.Source = null,
        speaker_reader: ?@import("media_audio_seek.zig").Reader = null,
        optional_speakers: bool = false,
        optional_audio: bool = false,
        observed: ?struct { builder: *media.webm_audio.DirectoryBuilder, memory: *media.admission.TrackedAllocator } = null,
        warm: ?*@import("media_index_cache.zig").Cache.Entry = null,
        flight: ?@import("media_speaker_flights.zig").Registry.Lease = null,
        track: ?@import("media_chunking_audio_source.zig").Track = null,
        frames: @import("media_chunking_audio.zig").FrameCheckpointSession = .{},
    };

    fn ordinalNeedsAudio(self: *const Runner, ordinal: u64) bool {
        const config = self.request.outputs orelse return true;
        if (self.request.audio_output_targets == 0) return true;
        for (config.targets, 0..) |target, index| {
            if (!target.execute or self.request.audio_output_targets & (@as(u16, 1) << @as(u4, @intCast(index))) == 0) continue;
            const mask = if (self.request.output_masks) |masks| masks[index] else null;
            if (!target.skipsOrdinalWithMask(mask, ordinal)) return true;
        }
        return false;
    }

    fn pageNeedsAudio(self: *const Runner) bool {
        if (!self.request.needs_audio) return false;
        if (self.request.max_chunks == 0) return true;
        var ordinal = self.summary.start_ordinal;
        for (0..self.request.max_chunks) |_| {
            if (self.ordinalNeedsAudio(ordinal)) return true;
            ordinal = std.math.add(u64, ordinal, 1) catch break;
        }
        return false;
    }

    fn reclaimableVideoAudio(raw: *anyopaque) u64 {
        const builder: *media.webm_audio.DirectoryBuilder = @ptrCast(@alignCast(raw));
        return builder.packets.capacity * @sizeOf(media.webm_audio.Packet) +
            builder.padding.capacity * @sizeOf(media.webm_audio.BlockPadding) +
            builder.deferred.capacity * @sizeOf(media.webm_audio.DirectoryBuilder.DeferredBlock) +
            (if (builder.track) |track| track.codec_private.len else 0);
    }

    fn reclaimVideoAudio(raw: *anyopaque) bool {
        const builder: *media.webm_audio.DirectoryBuilder = @ptrCast(@alignCast(raw));
        if (builder.failure != null) return false;
        builder.fail(error.SharedAudioDirectoryReclaimed);
        return true;
    }

    pub fn optionalAudioPressure(err: anyerror) bool {
        return pageReadPressure(err) or err == error.ResourceLimitExceeded or err == error.OptionalAudioBudgetExceeded or
            err == error.SharedAdmissionExceeded or err == error.AudioTooLarge;
    }

    fn requiresAudioRanges(self: *const Runner, speakers_only: bool) bool {
        if (speakers_only and self.request.policy.audio_speaker_turns) return true;
        if (self.request.allow_partial) return false;
        const config = self.request.outputs orelse return true;
        if (self.request.audio_output_targets == 0) return true;
        for (config.targets, 0..) |target, index| {
            if (!target.execute or !target.required or (speakers_only and !target.hasDiarization()) or self.request.audio_output_targets & (@as(u16, 1) << @as(u4, @intCast(index))) == 0) continue;
            const mask = if (self.request.output_masks) |masks| masks[index] else null;
            if (self.request.max_chunks == 0) return true;
            var ordinal = self.summary.start_ordinal;
            for (0..self.request.max_chunks) |_| {
                if (!target.skipsOrdinalWithMask(mask, ordinal)) return true;
                ordinal = std.math.add(u64, ordinal, 1) catch break;
            }
        }
        return false;
    }

    fn optionalAudioSource(source: *media.source.Source) media.source.Source {
        var view = source.view(source.allocator, source.admission_pool, source.control);
        view.optional_range = true;
        view.limits.max_total_bytes = @max(1, view.limits.max_total_bytes / 4);
        view.limits.max_reads = @max(1, view.limits.max_reads / 4);
        return view;
    }

    fn prepareVideoAudio(self: *Runner) !void {
        const owner = self.video_audio orelse return;
        if (owner.track != null or self.audio_failure != null) return;
        const Track = @import("media_chunking_audio_source.zig").Track;
        const optional = owner.range_webm and !self.requiresAudioRanges(false);
        owner.optional_audio = optional;
        const input = if (optional) view: {
            owner.audio_source = optionalAudioSource(owner.source);
            break :view &owner.audio_source.?;
        } else owner.source;
        // Video producers may use the pool until the preparation join. The
        // synchronized detach gives the audio consumer exclusive ownership.
        if (owner.observed != null) self.pool.setReclaimer(null);
        const track = if (owner.warm) |entry| warm: {
            owner.warm = null;
            break :warm Track.fromCachedAudio(self.allocator, input, self.control, self.request.index_cache.?, entry);
        } else if (owner.observed) |observed| observed_track: {
            observed.builder.resolve(input) catch |err| {
                if (err == error.SharedAudioDirectoryReclaimed) {
                    if (optional) break :observed_track error.AudioTooLarge;
                    if (owner.flight) |lease| lease.deinit();
                    owner.flight = null;
                    break :observed_track Track.initCached(self.allocator, input, self.control, self.request.max_working_bytes, self.request.limits.max_index_packets, self.request.index_cache, self.request.index_cache_admission);
                }
                break :observed_track if (err == error.OutOfMemory and observed.memory.denied != null) error.AudioTooLarge else err;
            };
            observed.builder.compactResolved();
            break :observed_track Track.initObservedWebm(self.allocator, input, self.control, self.request.max_working_bytes, self.request.limits.max_index_packets, self.request.index_cache, self.request.index_cache_admission, observed.builder, observed.memory.live, owner.flight != null);
        } else Track.initCached(self.allocator, input, self.control, self.request.max_working_bytes, self.request.limits.max_index_packets, self.request.index_cache, self.request.index_cache_admission);
        if (owner.flight) |lease| lease.deinit();
        owner.flight = null;
        if (owner.observed) |observed| {
            observed.builder.deinit();
            owner.observed = null;
        }
        owner.track = track catch |err| {
            if (abort(err) and err != error.AudioTooLarge and !(optional and optionalAudioPressure(err))) return err;
            self.audio_failure = err;
            return;
        };
        self.audio_provider = owner.track.?.provider();
        self.restoreAudioFrames(self.audio_provider.?, &owner.frames);
        if (self.request.speaker_analysis != null) {
            owner.optional_speakers = owner.range_webm and !self.requiresAudioRanges(true);
            // Keep one optional view alive for all optional recipe groups.
            // The main provider keeps the priority selected for PCM outputs.
            const video_groups = self.request.speaker_analysis.?.ensure_video != null;
            var speaker_provider = self.audio_provider.?;
            if (owner.range_webm and ((!optional and video_groups) or owner.optional_speakers != optional)) {
                const speaker_source = if (!optional) view: {
                    owner.audio_source = optionalAudioSource(owner.source);
                    break :view &owner.audio_source.?;
                } else owner.source;
                var reader = owner.track.?.seek_reader;
                reader.source = speaker_source;
                reader.lane = 1;
                reader.frame_capture = null;
                owner.speaker_reader = reader;
                if (!video_groups or optional) speaker_provider = owner.speaker_reader.?.provider();
            }
            self.prepareSpeakers(speaker_provider, true) catch |err| {
                if (!owner.optional_speakers or !optionalAudioPressure(err)) return err;
                self.video_speaker_failure = err;
            };
        }
    }

    fn finishVideoAudio(self: *Runner, owner: *VideoAudio) void {
        self.finishSpeakers();
        if (self.audio_provider) |provider| self.saveAudioFrames(provider, &owner.frames);
        self.video_audio = null;
        self.audio_provider = null;
        if (owner.track) |*track| track.deinit();
        if (owner.warm) |entry| self.request.index_cache.?.release(entry);
        if (owner.flight) |lease| lease.deinit();
    }

    fn isWebmPrefix(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, "\x1a\x45\xdf\xa3");
    }

    fn movieSource(self: *Runner, physical: *media.source.Source, bytes: []const u8) !void {
        var planning_source = physical.view(physical.allocator, physical.admission_pool, physical.control);
        const source = &planning_source;
        const transport = try media.transport_stream.isTransportSource(source);
        const webm = if (transport) false else detect: {
            var prefix = try source.readSparse(0, @intCast(@min(4, source.length())));
            defer prefix.deinit();
            break :detect isWebmPrefix(prefix.bytes);
        };
        var audio_owner = VideoAudio{ .source = source, .range_webm = webm and source.storage == .range };
        self.video_audio = if (self.request.needs_audio) &audio_owner else null;
        defer self.finishVideoAudio(&audio_owner);
        const count = self.request.limits.max_index_packets;
        const Cache = @import("media_index_cache.zig").Cache;
        const container: Cache.Container = if (transport) .transport else if (webm) .webm else .mp4;
        const identity = if (self.request.native_source == null)
            Cache.inlineVideoKey(self.summary.identity.source, container, count, self.request.max_working_bytes)
        else
            Cache.videoKey(source, container, count, self.request.max_working_bytes);
        var hit = if (identity != null and self.request.index_cache != null) self.request.index_cache.?.get(identity.?) else null;
        var build: ?@import("media_speaker_flights.zig").Registry.Lease = null;
        defer if (build) |lease| lease.deinit();
        if (hit == null and identity != null and self.request.index_cache != null and self.request.index_cache_admission != null) {
            build = try self.request.index_cache.?.acquireBuild(identity.?, self.control);
            hit = self.request.index_cache.?.get(identity.?);
        }
        if (hit) |entry| {
            const cache = self.request.index_cache.?;
            defer cache.release(entry);
            if (build) |lease| lease.deinit();
            build = null;
            switch (entry.data) {
                .webm => |data| {
                    var reader = data.reader(self.allocator, source);
                    if (entry.webm_plan) |*plan| try self.webmWindowsSnapshot(&reader, plan) else try self.webmWindows(&reader);
                },
                .mp4 => |data| {
                    var view: video.transport_seek.View = undefined;
                    var normalized: media.source.Source = undefined;
                    const input = if (transport) bind: {
                        const plan = entry.mp4_plan orelse return error.InvalidVideoIndex;
                        view = .{ .map = plan.transport orelse return error.InvalidVideoIndex, .wire = source };
                        normalized = view.source(&self.summary.identity.source, .{ .max_total_bytes = std.math.maxInt(u64), .max_reads = std.math.maxInt(usize) });
                        break :bind &normalized;
                    } else source;
                    var reader = data.reader(self.allocator, input);
                    var owner = if (entry.mp4_plan) |*plan| try @import("media_chunking_video.zig").Owner.fromSnapshot(self.allocator, &reader, &self.pool, self.request.limits, plan) else try @import("media_chunking_video.zig").Owner.init(self.allocator, &reader, &self.pool, self.request.limits);
                    defer owner.deinit();
                    try self.videoWindows(if (transport) &.{} else bytes, &reader, try owner.durationNs(), owner.origin, reader.track.timescale, &owner, null);
                },
                else => unreachable,
            }
            return;
        }
        var limits = video.mp4_coded.limits;
        limits.max_samples = count;
        limits.max_index_bytes = self.request.max_working_bytes;
        if (transport) {
            var index: video.transport_seek.Index = undefined;
            try index.build(self.allocator, source, .{
                .index = limits,
                .transport = .{ .max_bytes = std.math.cast(usize, source.limits.max_total_bytes) orelse std.math.maxInt(usize), .max_packets = count },
                .stream = .{ .max_bytes = @as(usize, limits.max_packet_bytes) + video.transport_avc.max_configuration_bytes, .control = source.control, .admission_pool = &self.pool },
            });
            defer index.deinit();
            var view = video.transport_seek.View{ .map = index.mapping(), .wire = source };
            var normalized = view.source(&self.summary.identity.source, .{ .max_total_bytes = std.math.maxInt(u64), .max_reads = std.math.maxInt(usize) });
            var reader = media.mp4.Reader{ .allocator = self.allocator, .input = &normalized, .metadata = .{ .source = null, .bytes = &.{} }, .packets = index.packets.items, .track = index.track.?, .limits = limits };
            const Owner = @import("media_chunking_video.zig").Owner;
            var owner = Owner.initPlanned(self.allocator, &reader, &self.pool, self.request.limits, &index) catch |err| retry: {
                if ((err != error.SharedAdmissionExceeded and err != error.OutOfMemory) or index.planningHeaders() == null) return err;
                index.releaseHeaders();
                break :retry try Owner.init(self.allocator, &reader, &self.pool, self.request.limits);
            };
            defer owner.deinit();
            owner.transport = view.map;
            if (identity) |key| if (self.request.index_cache) |cache| if (self.request.index_cache_admission) |admission|
                cache.rememberPlanned(std.heap.smp_allocator, key, .{ .mp4 = reader }, admission, .{ .mp4 = &owner });
            if (build) |lease| lease.deinit();
            build = null;
            return self.videoWindows(&.{}, &reader, try owner.durationNs(), owner.origin, reader.track.timescale, &owner, null);
        }
        if (webm and source.storage == .range and self.pageNeedsAudio()) {
            const audio_key = Cache.audioKey(source, .embedded, count, self.request.max_working_bytes);
            audio_owner.warm = if (audio_key) |key| if (self.request.index_cache) |cache| cache.get(key) else null else null;
            var collect_audio = audio_owner.warm == null;
            if (collect_audio and self.request.index_cache_admission != null) if (audio_key) |key| if (self.request.index_cache) |cache| {
                audio_owner.flight = try cache.tryAcquireBuild(key, self.control);
                collect_audio = audio_owner.flight != null;
                audio_owner.warm = cache.get(key);
                if (audio_owner.warm != null) {
                    if (audio_owner.flight) |lease| lease.deinit();
                    audio_owner.flight = null;
                }
            };
            if (audio_owner.warm == null and collect_audio) {
                var memory = media.admission.TrackedAllocator{ .backing = self.allocator, .reservation = try self.pool.acquire(.{}), .limit = self.request.max_working_bytes };
                defer memory.reservation.deinit();
                const read_limit = @min(source.limits.max_read_bytes, source.limits.max_retained_bytes);
                var builder = media.webm_audio.DirectoryBuilder{
                    .allocator = memory.allocator(),
                    .pool = &self.pool,
                    .limits = .{ .max_packets = count, .max_metadata_bytes = @min(self.request.max_working_bytes, read_limit), .max_index_bytes = self.request.max_working_bytes, .max_packet_bytes = read_limit },
                };
                audio_owner.observed = .{ .builder = &builder, .memory = &memory };
                defer if (audio_owner.observed != null) {
                    builder.deinit();
                    audio_owner.observed = null;
                };
                const required_audio = self.requiresAudioRanges(false);
                if (!required_audio) self.pool.setReclaimer(.{ .callback = .{ .context = &builder, .release = reclaimVideoAudio }, .measure = reclaimableVideoAudio });
                defer if (!required_audio) self.pool.setReclaimer(null);
                var reader = try media.webm.Reader.initObserved(self.allocator, source, .{ .max_packets = count, .max_index_bytes = self.request.max_working_bytes }, builder.observer());
                defer reader.deinit();
                if (required_audio and builder.failure == null) {
                    builder.resolve(source) catch |err| builder.fail(err);
                    if (builder.failure == null) builder.compactResolved();
                }
                if (builder.failure) |err| {
                    if (err == error.OutOfMemory) {
                        if (memory.denied) |denied| {
                            builder.failure = if (denied == error.SharedAdmissionExceeded) error.SharedAudioDirectoryReclaimed else error.AudioTooLarge;
                        }
                    }
                }
                return self.webmWindowsCached(&reader, identity, &build);
            }
        }
        var input = try @import("embedding_gemma2_video.zig").ContainerInput.openLimited(self.allocator, source, bytes, webm, .reference, limits, .{ .max_packets = count, .max_index_bytes = self.request.max_working_bytes });
        defer input.deinit();
        switch (input) {
            .webm => |*reader| try self.webmWindowsCached(reader, identity, &build),
            .packets => |*packet| {
                const reader = &packet.reader;
                var owner = try @import("media_chunking_video.zig").Owner.init(self.allocator, reader, &self.pool, self.request.limits);
                defer owner.deinit();
                if (identity) |key| if (self.request.index_cache) |cache| if (self.request.index_cache_admission) |admission| cache.rememberPlanned(std.heap.smp_allocator, key, .{ .mp4 = reader.* }, admission, .{ .mp4 = &owner });
                // Prime the same lazy restart directory the next page will use.
                const published = if (identity != null and self.request.index_cache != null and owner.seek_cache != null and owner.registry == null) self.request.index_cache.?.get(identity.?) else null;
                defer if (published) |entry| self.request.index_cache.?.release(entry);
                if (published) |entry| if (entry.mp4_plan) |plan| {
                    owner.seek_cache.?.candidates = plan.static_candidates;
                };
                if (build) |lease| lease.deinit();
                build = null;
                try self.videoWindows(bytes, reader, try owner.durationNs(), owner.origin, reader.track.timescale, &owner, null);
            },
        }
    }
    fn webmWindows(self: *Runner, reader: *media.webm.Reader) !void {
        var build: ?@import("media_speaker_flights.zig").Registry.Lease = null;
        return self.webmWindowsCached(reader, null, &build);
    }
    fn webmWindowsCached(self: *Runner, reader: *media.webm.Reader, identity: ?[32]u8, build: *?@import("media_speaker_flights.zig").Registry.Lease) !void {
        var indexed = try video.webm_pictures.index(self.allocator, reader, .{ .max_packets = self.request.limits.max_index_packets, .max_pictures = self.request.limits.max_index_packets, .decoder = .{ .av1_all_layers = false, .admission_pool = &self.pool, .control = reader.input.control } });
        defer indexed.deinit();
        var memory = media.admission.TrackedAllocator{ .backing = self.allocator, .reservation = try self.pool.acquire(.{}), .limit = self.request.max_working_bytes, .reclaimer = reader.input.reclaimer };
        defer memory.reservation.deinit();
        var timeline = indexed.presentationTimeline(memory.allocator(), reader.input.control) catch |err| return if (err == error.OutOfMemory) memory.denied orelse err else err;
        defer timeline.deinit();
        const scale = indexed.timescale();
        const duration = @divFloor((timeline.last - timeline.first) * std.time.ns_per_s + scale - 1, scale);
        if (duration <= 0) return error.UnknownVideoDuration;
        const snapshot = @import("media_index_cache.zig").Cache.WebmSnapshot{ .index = indexed, .timeline = timeline, .origin = timeline.first, .duration = duration };
        if (identity) |key| if (self.request.index_cache) |cache| if (self.request.index_cache_admission) |admission| cache.rememberPlanned(std.heap.smp_allocator, key, .{ .webm = reader.* }, admission, .{ .webm = snapshot });
        if (build.*) |lease| lease.deinit();
        build.* = null;
        try self.webmWindowsSnapshot(reader, &snapshot);
    }
    fn webmWindowsSnapshot(self: *Runner, reader: *media.webm.Reader, snapshot: *const @import("media_index_cache.zig").Cache.WebmSnapshot) !void {
        try self.control.check();
        const indexed = snapshot.rebind(reader);
        const timeline = &snapshot.timeline;
        var continuation = video.webm_pictures.Continuation{ .allocator = self.allocator, .reader = reader };
        defer continuation.deinit();
        var apple_continuation = @import("embedding_gemma2_video.zig").WebmDecoderContinuation{ .allocator = self.allocator, .reader = reader, .session = self.executor.video_session };
        defer apple_continuation.deinit();
        var binding = @import("embedding_gemma2_video.zig").WebmProjectionBinding{ .reader = reader };
        const webm = @import("embedding_gemma2_video.zig").WebmInput{ .reader = reader, .index = &indexed, .timeline = .{ .index = &indexed, .value = timeline }, .projection_binding = &binding, .continuation = &continuation, .apple_continuation = &apple_continuation };
        try self.videoWindows(&.{}, null, snapshot.duration, snapshot.origin, indexed.timescale(), null, webm);
    }

    const VideoSource = struct { bytes: []const u8, reader: ?*const media.mp4.Reader, origin: i64, timescale: u32, owner: ?*@import("media_chunking_video.zig").Owner, webm: ?@import("embedding_gemma2_video.zig").WebmInput };
    const VideoSlot = struct {
        shape: planning.Descriptor = undefined,
        payload: Payload = undefined,
        window: ?@import("media_chunking_video.zig").Window = null,
        ahead: ?*@import("embedding_gemma2.zig").VideoAhead = null,
        initialized: bool = false,
        failure: ?anyerror = null,
        measured: ?Preflight = null,
        measured_allocator: ?std.mem.Allocator = null,
        metadata_pictures: [32]usize = undefined,
        fn deinit(self: *@This()) void {
            if (self.ahead) |ahead| ahead.deinit();
            if (self.initialized) if (self.payload.video.prepared_outputs) |prepared| prepared.deinit(prepared.context);
            if (self.measured) |measured| if (measured.selected_pictures) |pictures| self.measured_allocator.?.free(pictures);
            if (self.window) |*window| window.deinit();
            self.* = .{};
        }
    };
    fn videoTimestampPolicy(self: *const Runner, shape: planning.Descriptor) video.sampling.TimestampPolicy {
        return .{ .start_ns = shape.coordinates.start_ns.?, .end_ns = shape.coordinates.end_ns, .step_ns = @intCast(self.request.policy.step_ns), .max_frames = @min(self.request.policy.max_frames, self.executor.model.max_frames), .overflow = .truncate, .hold = self.request.policy.video_hold != 0 };
    }
    fn planDurableWebmWindow(self: *const Runner, input: @import("embedding_gemma2_video.zig").WebmInput, policy: video.sampling.TimestampPolicy, ordinal: u64) !struct { input: ?@import("embedding_gemma2_video.zig").WebmInput, replay_required: bool } {
        const limit = self.request.limits.max_coded_window_bytes;
        const selective = self.selective_video;
        var planned = @import("embedding_gemma2_video.zig").planWebmWindow(input, policy, if (selective) std.math.maxInt(usize) else limit, self.control) catch |err| switch (err) {
            error.ResourceLimitExceeded => return error.ChunkReplayUnavailable,
            error.EmptyVideoWindow => {
                if (!selective or self.videoReplayNeeded(ordinal, 1)) return err;
                return .{ .input = null, .replay_required = false };
            },
            else => return err,
        };
        // Published ordinals can be replayed by a fresh process. Warm
        // execution is an optimization for these cold-replayable windows.
        const window = &planned.window.?;
        const replay_required = !selective or self.videoReplayNeeded(ordinal, window.count);
        if (replay_required and window.replay.packet_stop - window.replay.restart.packet > self.request.limits.max_dependency_packets)
            return error.ChunkDependencyBudgetExceeded;
        if (replay_required and window.cold_bytes > limit) return error.ChunkReplayUnavailable;
        window.replay.coded_bytes = limit;
        window.replay.max_packets = self.request.limits.max_dependency_packets;
        return .{ .input = planned, .replay_required = replay_required };
    }
    fn outputWants(self: *const Runner, target: output_types.Target, index: usize, ordinal: u64, sub_index: u32) bool {
        return target.wantsWithMask(if (self.request.output_masks) |masks| masks[index] else null, ordinal, sub_index);
    }

    fn audioReplayNeeded(self: *const Runner, ordinal: u64, extent: AudioExtent) !bool {
        const config = self.request.outputs orelse return true;
        if (self.request.audio_output_targets == 0) return true;
        for (config.targets, 0..) |target, index| {
            if (!target.execute or self.request.audio_output_targets & (@as(u16, 1) << @as(u4, @intCast(index))) == 0) continue;
            if (target.skip_windows.len == 0 or self.request.audio_output_window_ns[index] == 0) return true;
            var windows = extent.windows(self.request.audio_output_window_ns[index]);
            while (try windows.next()) |window| {
                if (self.outputWants(target, index, ordinal, window.sub_index)) return true;
            }
        }
        return false;
    }

    fn boundaryWants(self: *const Runner, ordinal: u64) bool {
        const config = self.request.outputs orelse return true;
        const index = self.boundary_target_index;
        return self.outputWants(config.targets[index], index, ordinal, 0);
    }

    fn videoReplayNeeded(self: *const Runner, ordinal: u64, pictures: usize) bool {
        const config = self.request.outputs orelse return true;
        if (self.request.execute and self.boundaryWants(ordinal)) return true;
        if (!self.request.execute_outputs) return false;
        for (config.targets, 0..) |target, index| {
            if (self.request.audio_output_targets & (@as(u16, 1) << @as(u4, @intCast(index))) != 0) continue;
            switch (target.kind) {
                .embedding => if (self.outputWants(target, index, ordinal, 0)) return true,
                .classify => for (0..pictures) |slot| {
                    if (self.outputWants(target, index, ordinal, @intCast(slot))) return true;
                },
                .transcribe, .diarize => {},
            }
        }
        return false;
    }
    const SoundtrackRange = struct { first: usize, known_samples: ?usize, extent: AudioExtent };

    /// Soundtrack samples of the video interval `[start_ns, end_ns)`.
    fn soundtrackRange(provider: @import("media_chunking_audio.zig").Provider, start_ns: i64, end_ns: i64) !SoundtrackRange {
        if (provider.sample_rate == 0) return error.UnsupportedAudioFormat;
        const start: u128 = std.math.cast(u128, start_ns) orelse return error.InvalidChunkCoordinates;
        const end: u128 = std.math.cast(u128, end_ns) orelse return error.InvalidChunkCoordinates;
        const first = std.math.cast(usize, @divFloor(start * provider.sample_rate + std.time.ns_per_s - 1, std.time.ns_per_s)) orelse return error.InvalidChunkCoordinates;
        const last = std.math.cast(usize, @divFloor(end * provider.sample_rate + std.time.ns_per_s - 1, std.time.ns_per_s)) orelse return error.InvalidChunkCoordinates;
        const known_samples = if (provider.final_samples) |final| final(provider.context) else provider.samples;
        return .{ .first = first, .known_samples = known_samples, .extent = .{
            .samples = @min(last, known_samples orelse provider.samples) -| first,
            .sample_rate = provider.sample_rate,
            .start_ns = std.math.cast(i64, @divFloor(@as(u128, first) * std.time.ns_per_s, provider.sample_rate)) orelse return error.InvalidChunkCoordinates,
        } };
    }

    /// A video model places its windows at speaker turns of the soundtrack.
    fn videoTurns(self: *const Runner) bool {
        return self.request.policy.audio_speaker_turns and !self.request.audio_boundary;
    }

    /// Video windows close at shot boundaries.
    fn videoShots(self: *const Runner) bool {
        return self.request.policy.video_shot_cuts;
    }

    /// Windows whose placement depends on analysis of the source, found
    /// again from the start of the source rather than seeked to.
    fn videoPlaced(self: *const Runner) bool {
        return self.videoTurns() or self.videoShots();
    }

    /// The cursor's next video window. With speaker turns, the window closes
    /// at the first turn after the minimum window (one picture step), else
    /// at the model's frame limit; turns inside the minimum window are
    /// carried into it. A window that carries a turn or is cut at the limit
    /// names no single `speaker`. With shot cuts, the window also closes at
    /// the first shot boundary after the minimum window, whichever comes
    /// first. When the soundtrack cannot be analyzed, turns leave windows at
    /// their fixed placement.
    fn nextVideoWindow(self: *Runner, cursor: *planning.Temporal) !?planning.Descriptor {
        var shape = (try cursor.next()) orelse return null;
        if (!self.videoPlaced()) return shape;
        const start = shape.coordinates.start_ns.?;
        const limit = shape.coordinates.end_ns.?;
        const minimum = @max(self.request.policy.step_ns, 1);
        var stop = limit;
        var turn: ?VideoTurn = null;
        if (self.videoTurns()) turn = try self.videoTurnStop(&shape, start, limit, minimum);
        if (turn) |found| stop = found.stop;
        var shot_cut = false;
        if (self.videoShots() and self.video_bytes.len != 0 and stop - start > minimum) {
            const analysis = self.request.shot_analysis.?;
            if (try analysis.cut(analysis.context, self.video_bytes, start + minimum, stop)) |cut| {
                if (cut <= start or cut >= stop) return error.InvalidChunkCoordinates;
                stop = cut;
                shot_cut = true;
            }
        }
        const cut_at_limit = !shot_cut and stop >= limit and limit < cursor.end_ns;
        if (stop < limit) {
            const step = self.request.policy.step_ns;
            const count: usize = @intCast(@divFloor(stop - start - 1, step) + 1);
            shape.coordinates.end_ns = stop;
            shape.coordinates.picture_count = @intCast(count);
            shape.input_tokens = try std.math.mul(usize, count, cursor.picture_tokens);
            cursor.offset_ns = stop;
        }
        if (turn) |found| {
            setTurnSpeakers(&shape.coordinates, chunker.diarization.Heard.fromTimes(found.times));
            if (found.carried or cut_at_limit) shape.coordinates.speaker = null;
        }
        return shape;
    }

    const VideoTurn = struct { stop: i64, times: [chunker.diarization.max_speakers]i64, carried: bool };

    /// Where the soundtrack's speaker turns close a window starting at
    /// `start`, or null when the soundtrack cannot be analyzed.
    fn videoTurnStop(self: *Runner, shape: *const planning.Descriptor, start: i64, limit: i64, minimum: i64) !?VideoTurn {
        try self.prepareVideoAudio();
        const provider = self.audio_provider orelse return null;
        if (self.video_speaker_failure != null) return null;
        const analysis = self.request.speaker_analysis.?;
        const range = try soundtrackRange(provider, start, limit);
        if (range.extent.samples == 0) return null;
        var result: VideoSpeakerResult = .{};
        defer if (result.pcm) |*lease| lease.deinit(self.allocator);
        const owner = self.video_audio.?;
        const optional_provider = if (!owner.optional_audio and owner.speaker_reader != null) owner.speaker_reader.?.provider() else null;
        try analysis.ensure_video.?(analysis.context, .{ .ordinal = self.video_ordinal_base + shape.ordinal, .start = start, .end = limit, .extent = range.extent, .first = range.first }, optional_provider, &result);
        if (result.failures[self.boundary_target_index] != null) return null;
        var stop = start;
        var times: [chunker.diarization.max_speakers]i64 = @splat(0);
        var carried = false;
        while (true) {
            const span = try analysis.boundary.?(analysis.context, stop, limit);
            for (&times, span.heard.time) |*total, duration| total.* += duration;
            if (span.end_ns <= stop) {
                stop = limit;
                break;
            }
            stop = span.end_ns;
            if (stop >= limit or stop - start >= minimum) break;
            carried = true;
        }
        return .{ .stop = @min(stop, limit), .times = times, .carried = carried };
    }

    fn videoCursor(self: *const Runner, duration: i128) !planning.Temporal {
        const end = std.math.cast(i64, duration) orelse return error.TimestampOverflow;
        return .{ .kind = .video, .end_ns = end, .policy = self.request.policy, .model = self.executor.model, .picture_tokens = 142 };
    }
    fn prepareVideoSlot(self: *Runner, source: VideoSource, slot: *VideoSlot, materialize: bool) !void {
        var shape = &slot.shape;
        shape.coordinates.start_tick = std.math.cast(i64, @as(i128, source.origin) + @divFloor(@as(i128, shape.coordinates.start_ns.?) * source.timescale, std.time.ns_per_s)) orelse return error.TimestampOverflow;
        shape.coordinates.end_tick = std.math.cast(i64, @as(i128, source.origin) + @divFloor(@as(i128, shape.coordinates.end_ns.?) * source.timescale + std.time.ns_per_s - 1, std.time.ns_per_s)) orelse return error.TimestampOverflow;
        shape.coordinates.timescale = source.timescale;
        const policy = self.videoTimestampPolicy(shape.*);
        if (source.owner) |owner| {
            const selective = self.selective_video;
            const selection = owner.select(policy) catch |err| empty: {
                if (err != error.EmptyVideoWindow or !selective or self.videoReplayNeeded(shape.ordinal, 1)) return err;
                break :empty @TypeOf(owner.*).Selection{};
            };
            if (selective and !self.videoReplayNeeded(shape.ordinal, @max(1, selection.len))) {
                if (materialize) {
                    @memcpy(slot.metadata_pictures[0..selection.len], selection.packets[0..selection.len]);
                    slot.payload = .{ .video = .{ .ordinal = shape.ordinal, .bytes = &.{}, .policy = policy, .replay_required = false, .metadata_pictures = slot.metadata_pictures[0..selection.len] } };
                    slot.initialized = true;
                }
                return;
            }
            slot.window = (try owner.prepareSelected(policy, &selection, materialize)) orelse return;
            errdefer {
                slot.window.?.deinit();
                slot.window = null;
            }
            const window = &slot.window.?;
            try window.bind(policy, &self.pool);
            if (window.selection) |*bound| {
                bound.continuation = &owner.continuation;
                bound.packet_base = window.packet_base;
            }
            slot.payload = .{ .video = .{ .ordinal = shape.ordinal, .bytes = &.{}, .reader = &window.coded.reader, .policy = policy, .source_timestamps = true, .selection = if (window.selection) |*bound| bound else null, .packet_base = window.packet_base } };
        } else {
            const webm = if (source.webm) |input| try self.planDurableWebmWindow(input, policy, shape.ordinal) else null;
            if (!materialize) return;
            slot.payload = .{ .video = .{ .ordinal = shape.ordinal, .bytes = source.bytes, .reader = source.reader, .webm = if (webm) |planned| planned.input else null, .replay_required = if (webm) |planned| planned.replay_required else true, .policy = policy } };
        }
        slot.initialized = true;
    }
    fn measurePayload(self: *const Runner, payload: Payload) !?Preflight {
        if (payload == .video and !payload.video.replay_required) {
            const input_video = payload.video;
            const ids = if (input_video.webm) |*input| input.window.?.ids[0..input.window.?.count] else input_video.metadata_pictures;
            if (ids.len == 0) return .{ .input_tokens = 0, .picture_count = 0 };
            const pictures = try self.allocator.alloc(u64, ids.len);
            for (pictures, ids) |*out, id| out.* = id;
            return .{ .input_tokens = 0, .picture_count = @intCast(ids.len), .selected_pictures = pictures, .picture_basis = if (input_video.webm != null) .logical else .packet_assembly };
        }
        if (self.executor.preflight) |measure| return try measure(self.executor.context, payload);
        return null;
    }

    fn cacheVideoPreflight(self: *Runner, slot: *VideoSlot) !void {
        if (slot.measured == null) if (try self.measurePayload(slot.payload)) |measured| {
            errdefer if (measured.selected_pictures) |pictures| self.allocator.free(pictures);
            if (measured.input_tokens > try self.executor.model.capacity()) return error.ChunkUnitTooLarge;
            slot.measured = measured;
            slot.measured_allocator = self.allocator;
        };
        if (slot.payload.video.replay_required and slot.payload.video.prepared_outputs == null) if (self.executor.prepare_video_outputs) |prepare| {
            slot.payload.video.prepared_outputs = try prepare(self.executor.context, self.allocator, slot.payload, slot.measured orelse return error.InvalidInputShape);
        };
    }
    const VideoSchedule = struct {
        runner: *Runner,
        source: VideoSource,
        next: ?*VideoSlot,
        second: ?*VideoSlot = null,
        cache_preflight: bool = false,
        primary_ahead: bool = true,
        work: ?*VideoSlot = null,
        thread: ?std.Thread = null,
        fn join(self: *@This()) void {
            if (self.thread) |thread| thread.join();
            self.thread = null;
        }
        fn joinOpaque(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.join();
        }
        fn ready(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const next = self.next orelse return;
            self.next = null; // At most one wave, even for a multi-part executor.
            self.work = next;
            if (comptime @import("builtin").single_threaded or @import("builtin").cpu.arch.isWasm() or @import("builtin").os.tag == .freestanding) return self.perform();
            self.thread = std.Thread.spawn(.{}, perform, .{self}) catch {
                // A missing speculative worker must not deny serial progress.
                self.work = null;
                return;
            };
        }
        fn perform(self: *@This()) void {
            const next = self.work orelse return;
            if (next.failure != null) return;
            if (!next.initialized) self.runner.prepareVideoSlot(self.source, next, true) catch |err| {
                if (@import("embedding_gemma2.zig").videoSpeculationPressure(err)) return;
                next.failure = err;
                return;
            };
            if (self.cache_preflight) {
                self.runner.cacheVideoPreflight(next) catch |err| {
                    if (!@import("embedding_gemma2.zig").videoSpeculationPressure(err)) next.failure = err;
                    return;
                };
                if (self.second) |second| {
                    if (second.failure != null) return;
                    if (!second.initialized) self.runner.prepareVideoSlot(self.source, second, true) catch |err| {
                        if (!@import("embedding_gemma2.zig").videoSpeculationPressure(err)) second.failure = err;
                        return;
                    };
                    self.runner.cacheVideoPreflight(second) catch |err| {
                        if (!@import("embedding_gemma2.zig").videoSpeculationPressure(err)) second.failure = err;
                        return;
                    };
                }
            }
            if (!self.primary_ahead or !next.payload.video.replay_required) return;
            const start = self.runner.executor.start_video orelse return;
            next.ahead = start(self.runner.executor.context, next.payload, &self.runner.pool) catch |err| {
                // Speculation must never deny a request which fits serially.
                // Malformed input is reported when this window is reached.
                if (!@import("embedding_gemma2.zig").videoSpeculationPressure(err)) next.failure = err;
                return;
            };
        }
    };
    fn videoBatches(self: *Runner, source: VideoSource, cursor: *planning.Temporal) !void {
        // Two current windows plus two metadata slots and one pixel wave ahead. Slots
        // never move: reader/selection pointers and producer leases stay valid.
        var slots = [_]VideoSlot{ .{}, .{}, .{}, .{} };
        defer for (&slots) |*slot| slot.deinit();
        var known: [4]bool = @splat(false);
        var active: usize = 0;
        while (true) {
            try self.control.check();
            if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks) {
                self.stopped = cursor.offset_ns < cursor.end_ns or known[active];
                return;
            }
            var count: usize = 0;
            while (count < 2 and (self.request.max_chunks == 0 or self.summary.emitted + count < self.request.max_chunks)) {
                const index = (active + count) % slots.len;
                const slot = &slots[index];
                if (!known[index]) {
                    slot.shape = (try cursor.next()) orelse break;
                    known[index] = true;
                }
                if (slot.failure) |err| {
                    if (count == 0 or !deferVideoWindowFailure(err)) return err;
                    break;
                }
                if (!slot.initialized) self.prepareVideoSlot(source, slot, true) catch |err| {
                    if (count == 0) return err;
                    if (deferVideoWindowFailure(err)) {
                        slot.failure = err;
                    } else if (!@import("embedding_gemma2.zig").videoSpeculationPressure(err)) return err;
                    break;
                };
                slot.payload.video.ahead = slot.ahead;
                self.cacheVideoPreflight(slot) catch |err| {
                    if (count == 0) return err;
                    if (deferVideoWindowFailure(err)) {
                        slot.failure = err;
                    } else if (!@import("embedding_gemma2.zig").videoSpeculationPressure(err)) return err;
                    break;
                };
                if (slot.measured) |*measured| if (measured.video_plan) |*plan| {
                    slot.payload.video.plan = plan;
                };
                count += 1;
            }
            if (count == 0) return;
            const following = (active + count) % slots.len;
            if (!known[following] and (self.request.max_chunks == 0 or self.summary.emitted + count < self.request.max_chunks)) {
                if (try cursor.next()) |shape| {
                    slots[following].shape = shape;
                    known[following] = true;
                }
            }
            const second = (following + 1) % slots.len;
            if (!known[second] and (self.request.max_chunks == 0 or self.summary.emitted + count + 1 < self.request.max_chunks)) {
                if (try cursor.next()) |shape| {
                    slots[second].shape = shape;
                    known[second] = true;
                }
            }
            var schedule = VideoSchedule{ .runner = self, .source = source, .next = if (known[following]) &slots[following] else null, .second = if (known[second]) &slots[second] else null, .cache_preflight = true };
            defer schedule.join();
            if (self.executor.start_video != null or self.executor.prepare_video_outputs != null) {
                slots[(active + count - 1) % slots.len].payload.video.prepared = .{ .context = &schedule, .ready = VideoSchedule.ready };
                // Every emitted row waits before any secondary source access.
                for (0..count) |row| slots[(active + row) % slots.len].payload.video.preparation_join = .{ .context = &schedule, .join = VideoSchedule.joinOpaque };
            }
            var payloads: [2]Payload = undefined;
            for (payloads[0..count], 0..) |*payload, i| payload.* = slots[(active + i) % slots.len].payload;
            const outputs: ?[]Output = if (count > 1) self.executor.embed_video_batch.?(self.executor.context, self.allocator, payloads[0..count]) catch |err| blk: {
                if (!pageReadPressure(err) and !@import("embedding_gemma2.zig").videoSpeculationPressure(err) and err != error.BatchIncompatible and (!self.request.allow_partial or abort(err))) return err;
                schedule.join();
                // A following producer cannot remain active while an earlier
                // dependency span is replayed against the shared source/codec.
                if (slots[following].ahead) |ahead| {
                    ahead.deinit();
                    slots[following].ahead = null;
                    slots[following].payload.video.ahead = null;
                }
                // A failed batch may have consumed preparation. Join/drain each
                // old producer before replaying individual windows.
                for (0..count) |i| {
                    const slot = &slots[(active + i) % slots.len];
                    if (slot.ahead) |ahead| ahead.deinit();
                    slot.ahead = null;
                    slot.payload.video.ahead = null;
                }
                break :blk null;
            } else null;
            var between = VideoSchedule{ .runner = self, .source = source, .next = if (outputs == null and count > 1) &slots[(active + 1) % slots.len] else null, .cache_preflight = true };
            defer between.join();
            if (outputs == null and count > 1 and (self.executor.start_video != null or self.executor.prepare_video_outputs != null)) {
                slots[active].payload.video.prepared = .{ .context = &between, .ready = VideoSchedule.ready };
                slots[active].payload.video.preparation_join = .{ .context = &between, .join = VideoSchedule.joinOpaque };
            }
            var consumed: usize = 0;
            defer if (outputs) |values| {
                for (values[consumed..]) |value| self.allocator.free(value.vector);
                self.allocator.free(values);
            };
            if (outputs) |values| if (values.len != count) return error.InvalidEmbeddingOutput;
            for (0..count) |i| {
                if (i != 0) between.join();
                const slot = &slots[(active + i) % slots.len];
                if (slot.failure) |err| return err;
                slot.payload.video.ahead = slot.ahead;
                const ready = if (outputs) |values| values[i] else null;
                if (outputs != null) consumed += 1;
                const measured = slot.measured;
                slot.measured = null;
                slot.payload.video.plan = null;
                if (!try self.emitReady(slot.shape, slot.payload, self.request.input.binary.mime_type, ready, measured)) return;
            }
            schedule.join();
            for (0..count) |i| {
                const index = (active + i) % slots.len;
                slots[index].deinit();
                known[index] = false;
            }
            active = following;
        }
    }
    fn videoWindows(self: *Runner, bytes: []const u8, reader: ?*const media.mp4.Reader, duration: i128, origin: i64, timescale: u32, owner: ?*@import("media_chunking_video.zig").Owner, webm: ?@import("embedding_gemma2_video.zig").WebmInput) !void {
        if (owner) |state| state.continuation.session = self.executor.video_session;
        const source = VideoSource{ .bytes = bytes, .reader = reader, .origin = origin, .timescale = timescale, .owner = owner, .webm = webm };
        self.video_bytes = if (bytes.len != 0) bytes else if (self.request.input == .binary) self.request.input.binary.data else &.{};
        defer self.video_bytes = &.{};
        var cursor = try self.videoCursor(duration);
        const base = self.ordinal;
        self.emitVideoWindows(source, &cursor) catch |err| {
            if (self.stopPageOnReadPressure(err)) return;
            const terminal = videoTerminal(err) orelse return err;
            self.summary.page_terminal = terminal;
            return terminal.failure();
        };
        if (!self.request.validate_next_video_page or !self.stopped or self.request.max_chunks == 0 or self.summary.emitted < self.request.max_chunks) return;
        // Turn- and shot-placed windows depend on analysis; the next page
        // places them again.
        if (self.videoPlaced()) return;

        // The batch scheduler may already have advanced its private cursor.
        // Seek from acknowledged coverage and validate without decoding.
        var next = try self.videoCursor(duration);
        try next.seekVideo(self.summary.next_ordinal - base);
        if (try next.next()) |shape| {
            var slot = VideoSlot{ .shape = shape };
            self.prepareVideoSlot(source, &slot, false) catch |err| {
                if (videoTerminal(err)) |terminal| {
                    self.summary.page_terminal = terminal;
                } else switch (err) {
                    // A subsequent page gets fresh source and admission budgets.
                    error.ResourceLimitExceeded, error.RemoteReadBudgetExceeded, error.RemoteRequestBudgetExceeded, error.ChunkWorkingBudgetExceeded => {},
                    else => if (!@import("embedding_gemma2.zig").videoSpeculationPressure(err)) return err,
                }
            };
        }
    }

    fn stopPageOnReadPressure(self: *Runner, err: anyerror) bool {
        if (self.request.max_chunks == 0 or self.summary.emitted == 0 or !pageReadPressure(err)) return false;
        // Resume from sink coverage, even if planning has advanced locally.
        self.stopped = true;
        return true;
    }

    fn pageReadPressure(err: anyerror) bool {
        return err == error.RemoteReadBudgetExceeded or err == error.RemoteRequestBudgetExceeded;
    }

    fn deferVideoWindowFailure(err: anyerror) bool {
        return videoTerminal(err) != null or pageReadPressure(err);
    }

    fn videoTerminal(err: anyerror) ?chunker.types.ChunkPage.Terminal {
        if (err == error.ChunkReplayUnavailable) return .coded_window_budget_exceeded;
        return chunker.types.ChunkPage.Terminal.fromError(err);
    }

    fn emitVideoWindows(self: *Runner, source: VideoSource, cursor: *planning.Temporal) !void {
        const end = cursor.end_ns;
        try self.control.check();
        self.video_ordinal_base = self.ordinal;
        const turns = self.videoPlaced();
        if (turns) {
            // Turn- and shot-placed windows are found again from the start of
            // the source; analysis checkpoints make that cheap.
            const target = self.summary.start_ordinal -| self.ordinal;
            while (cursor.ordinal < target) _ = (try self.nextVideoWindow(cursor)) orelse break;
        } else try cursor.seekVideo(self.summary.start_ordinal -| self.ordinal);
        self.ordinal += cursor.ordinal;
        const selective = if (self.request.outputs) |config| masked: {
            const boundary = try config.boundary();
            break :masked !boundary.execute or boundary.skip_windows.len != 0;
        } else false;
        // Turn and shot placement need the source analyzed up to each window
        // before it is planned, so windows are not prepared ahead.
        if (self.request.execute and !selective and !turns and self.executor.embed_video_batch != null) return self.videoBatches(source, cursor);
        var slots = [_]VideoSlot{ .{}, .{} };
        defer for (&slots) |*slot| slot.deinit();
        var active: usize = 0;
        slots[0].shape = (try self.nextVideoWindow(cursor)) orelse return;
        while (true) {
            if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks) {
                self.stopped = true;
                break;
            }
            const current = &slots[active];
            if (current.failure) |err| return err;
            if (!current.initialized) try self.prepareVideoSlot(source, current, true);
            current.payload.video.ahead = current.ahead;
            if (self.executor.prepare_video_outputs != null) try self.cacheVideoPreflight(current);
            const next_shape = if (turns or (self.request.max_chunks != 0 and self.summary.emitted + 1 >= self.request.max_chunks)) null else try cursor.next();
            const next = &slots[active ^ 1];
            if (next_shape) |shape| next.shape = shape;
            var schedule = VideoSchedule{ .runner = self, .source = source, .next = if (next_shape != null) next else null, .cache_preflight = self.executor.prepare_video_outputs != null, .primary_ahead = !selective };
            defer schedule.join(); // Includes failure, cancellation and early sink termination.
            if (self.request.execute and (self.executor.start_video != null or self.executor.prepare_video_outputs != null)) {
                current.payload.video.prepared = .{ .context = &schedule, .ready = VideoSchedule.ready };
                current.payload.video.preparation_join = .{ .context = &schedule, .join = VideoSchedule.joinOpaque };
            }
            const measured = current.measured;
            current.measured = null;
            if (!try self.emitReady(current.shape, current.payload, self.request.input.binary.mime_type, null, measured)) break;
            current.deinit();
            if (turns) {
                if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks) {
                    if (cursor.offset_ns < end) self.stopped = true;
                    break;
                }
                next.shape = (try self.nextVideoWindow(cursor)) orelse break;
                active ^= 1;
                continue;
            }
            if (next_shape == null) {
                if (self.request.max_chunks != 0 and self.summary.emitted >= self.request.max_chunks and cursor.offset_ns < end) self.stopped = true;
                break;
            }
            active ^= 1;
        }
    }
};
pub fn abort(err: anyerror) bool {
    return switch (err) {
        error.Cancelled, error.Canceled, error.Timeout, error.DeadlineExceeded, error.OutOfMemory, error.MemoryBudgetExceeded, error.SharedAdmissionExceeded, error.ResourceTemporarilyUnavailable, error.ConcurrencyUnavailable, error.InferenceAdmissionQueueFull, error.QueueFull, error.ResourceLimitExceeded, error.AudioTooLarge, error.StreamTooLong, error.RemoteReadBudgetExceeded, error.RemoteRequestBudgetExceeded, error.ChunkWorkingBudgetExceeded, error.ChunkDependencyBudgetExceeded, error.ChunkCodedWindowBudgetExceeded, error.ChunkEventBudgetExceeded, error.SourceVersionChanged => true,
        else => false,
    };
}

const Qualification = struct {
    seen: usize = 0,
    kinds: [6]usize = @splat(0),
    ordinals: [128]u64 = @splat(0),
    last_end: i64 = 0,
    frames: usize = 0,
    fn count(_: *anyopaque, text_bytes: []const u8) !usize {
        return std.unicode.utf8CountCodepoints(text_bytes);
    }
    fn embed(_: *anyopaque, a: std.mem.Allocator, payload: Payload) !Output {
        const tokens: usize = switch (payload) {
            .text => |text_bytes| try std.unicode.utf8CountCodepoints(text_bytes),
            .raster => |r| blk: {
                try r.validate();
                break :blk 1;
            },
            .pcm => |pcm| blk: {
                if (pcm.samples.len == 0 or pcm.sample_rate == 0) return error.InvalidInputShape;
                break :blk 1;
            },
            .video => |v| blk: {
                try v.policy.validate();
                break :blk 1;
            },
        };
        return .{ .vector = try a.dupe(f32, &.{ 0.6, 0.8 }), .input_tokens = tokens };
    }
    fn accept(raw: *anyopaque, item: Item) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.seen >= self.ordinals.len) return error.ResourceLimitExceeded;
        self.ordinals[self.seen] = item.descriptor.ordinal;
        self.seen += 1;
        self.kinds[@backingInt(item.descriptor.coordinates.kind)] += 1;
        if (item.descriptor.coordinates.end_ns) |end| self.last_end = end;
        try item.descriptor.coordinates.validate();
        if (item.descriptor.coordinates.region != null) try std.testing.expect(item.descriptor.coordinates.raster_width != null);
        try std.testing.expect(item.id.len >= 66);
        try std.testing.expect(item.embedding != null and item.failure == null);
        if (item.descriptor.coordinates.kind == .gif) self.frames += 1;
    }
    fn executor(self: *@This()) Executor {
        return .{ .context = self, .count_text = count, .embed = embed, .model = .{ .planning_identity = "independent-unit-executor", .context_tokens = 8192 } };
    }
};
test "model aware media WebM playback rejects pre-upgrade continuations" {
    const a = std.testing.allocator;
    var result = Qualification{};
    const executor = result.executor();
    const sink = Sink{ .context = &result, .accept = Qualification.accept };
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/webm", .data = "fixture" } } };
    const legacy = try planning.Identity.init("fixture", "video/webm", "", executor.model, request.policy);
    var token: [85]u8 = undefined;
    request.continuation = legacy.cursor(3, &token);
    try std.testing.expectError(error.StaleChunkContinuation, Runner.init(a, request, executor, .{}, sink));
    request.continuation = null;
    const current = try Runner.init(a, request, executor, .{}, sink);
    try std.testing.expectEqual(legacy.source, current.summary.identity.source);
    request.continuation = current.summary.identity.cursor(3, &token);
    request.needs_audio = true;
    const repair = try Runner.init(a, request, executor, .{}, sink);
    try std.testing.expectEqual(@as(u64, 3), repair.summary.start_ordinal);

    const Fixture = struct {
        fn read(_: *anyopaque, offset: u64, out: []u8, _: media.source.Control) !usize {
            const data = "\x1a\x45\xdf\xa3";
            @memcpy(out, data[@intCast(offset)..][0..out.len]);
            return out.len;
        }
    };
    var marker: u8 = 0;
    var source = media.source.Source{ .allocator = a, .identity = "mislabeled-webm", .storage = .{ .range = .{ .context = &marker, .read_at = Fixture.read, .length = 4, .immutable_binding = @splat(44) } } };
    request.native_source = &source;
    request.source_version = "version";
    for ([_][]const u8{ "video/mp4", "audio/mpeg" }) |mime| {
        request.input = .{ .binary = .{ .mime_type = mime, .data = &.{} } };
        const old_pinned = try planning.Identity.initPinned(source.identity, mime, request.source_version, executor.model, request.policy);
        request.continuation = old_pinned.cursor(3, &token);
        try std.testing.expectError(error.StaleChunkContinuation, Runner.init(a, request, executor, .{}, sink));
        request.continuation = old_pinned.withPlaybackRecipe("webm-audio-playback-v2").cursor(3, &token);
        try std.testing.expectError(error.StaleChunkContinuation, Runner.init(a, request, executor, .{}, sink));
        request.continuation = null;
        const pinned = try Runner.init(a, request, executor, .{}, sink);
        try std.testing.expectEqual(old_pinned.source, pinned.summary.identity.source);
    }
    try std.testing.expectEqual(@as(usize, 0), source.reads);
}

test "model aware media streams text coverage and source-bound continuations without duplicate delivery" {
    const a = std.testing.allocator;
    var result = Qualification{};
    var runner = try Runner.init(a, .{ .input = .{ .text = "hello 世界 across chunks" }, .policy = .{ .target_tokens = 5, .overlap_tokens = 1 }, .max_chunks = 1 }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    const first = try runner.run();
    try std.testing.expect(!first.complete);
    try std.testing.expectEqual(@as(usize, 1), first.emitted);
    var bytes: [85]u8 = undefined;
    const continuation = first.identity.cursor(first.next_ordinal, &bytes);
    var resumed = try Runner.init(a, .{ .input = .{ .text = "hello 世界 across chunks" }, .policy = .{ .target_tokens = 5, .overlap_tokens = 1 }, .continuation = continuation }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try resumed.run()).complete);
    for (result.ordinals[0..result.seen], 0..) |ordinal, expected| try std.testing.expectEqual(expected, ordinal);
    try std.testing.expectError(error.StaleChunkContinuation, Runner.init(a, .{ .input = .{ .text = "changed source" }, .policy = .{ .target_tokens = 5, .overlap_tokens = 1 }, .continuation = continuation }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept }));
}
test "model aware media image regions borrow padded crops and animation preserves all composited frames" {
    const a = std.testing.allocator;
    const encoded = try chunker.png.encodeRgba(a, 2, 2, &.{ 1, 2, 3, 255, 4, 5, 6, 255, 7, 8, 9, 255, 10, 11, 12, 255 });
    defer a.free(encoded);
    var result = Qualification{};
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "image/png", .data = encoded } }, .policy = .{ .tile_width = 1, .tile_height = 1 } }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expectEqual(@as(usize, 4), result.kinds[@backingInt(planning.Kind.image)]);
    const hex = "4749463839610100010000000021ff0b4e45545343415045322e30030100000021f90401050000002c000000000100010081000000ff000000ff0000000002024c010021f90401070000002c000000000100010081000000ff000000ff0000000002025401003b";
    var gif: [hex.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&gif, hex);
    runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "image/gif", .data = &gif } } }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expectEqual(@as(usize, 2), result.frames);
    try std.testing.expectEqual(@as(i64, 120 * std.time.ns_per_ms), result.last_end);
}
test "model aware media audio retains the complete source tail and PDF preserves text and image page identities" {
    const a = std.testing.allocator;
    const encoded = try audio.wav.encodeInterleaved(a, &.{ 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7 }, 1, .{ .audio_format = 3, .sample_rate = 1000, .bits_per_sample = 32 });
    defer a.free(encoded);
    var result = Qualification{};
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = encoded } }, .policy = .{ .window_ns = 3 * std.time.ns_per_ms } }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expectEqual(@as(usize, 3), result.kinds[@backingInt(planning.Kind.audio)]);
    try std.testing.expectEqual(@as(i64, 7 * std.time.ns_per_ms), result.last_end);
    runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "application/pdf", .data = @embedFile("../testdata/chunk-pages.pdf") } } }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expectEqual(@as(usize, 2), result.kinds[@backingInt(planning.Kind.pdf)]);
}
test "model aware media video windows use original MP4 and WebM timing and stop explicitly at caps" {
    const a = std.testing.allocator;
    var result = Qualification{};
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "video/quicktime", .data = @embedFile("../testdata/video/mjpeg-vfr.mov") } }, .policy = .{ .window_ns = 500 * std.time.ns_per_ms, .step_ns = 250 * std.time.ns_per_ms }, .max_chunks = 1 }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    const first = try runner.run();
    try std.testing.expectEqual(@as(usize, 1), first.emitted);
    runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "video/webm", .data = @embedFile("../testdata/video/vp9.webm") } } }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expect(result.kinds[@backingInt(planning.Kind.video)] >= 2);
}
test "model aware media reuses audio lookahead and reconstructs an acknowledged tail" {
    const Audio = @import("media_chunking_audio.zig");
    const Input = struct {
        pcm: [750]f32 = @splat(0.25),
        finalized: bool = false,
        first: usize = 0,
        fn probe(raw: *anyopaque, _: std.mem.Allocator, first: usize, last: usize, lookahead: usize) !?Audio.Lease {
            try std.testing.expectEqual(@as(usize, 1000), lookahead);
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.first = first;
            self.finalized = true;
            return .{ .pcm = .{ .samples = self.pcm[@min(first, self.pcm.len)..@min(last, self.pcm.len)], .sample_rate = 1000 } };
        }
        fn length(raw: *anyopaque) ?usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return if (self.finalized) self.pcm.len else null;
        }
        fn read(_: *anyopaque, _: std.mem.Allocator, _: usize, _: usize) !Audio.Lease {
            return error.DuplicateAudioRead;
        }
    };
    const a = std.testing.allocator;
    var source = Input{};
    const provider = Audio.Provider{ .context = &source, .samples = std.math.maxInt(usize) / 2, .sample_rate = 1000, .read = Input.read, .probe_window = Input.probe, .final_samples = Input.length };
    var result = Qualification{};
    const sink = Sink{ .context = &result, .accept = Qualification.accept };
    var request = Request{ .input = .{ .binary = .{ .mime_type = "audio/webm", .data = "fixture" } }, .policy = .{ .window_ns = std.time.ns_per_s } };
    var runner = try Runner.init(a, request, result.executor(), .{}, sink);
    try runner.soundWindows(provider);
    try std.testing.expectEqual(@as(usize, 1), result.seen);
    try std.testing.expectEqual(@as(i64, 750 * std.time.ns_per_ms), result.last_end);
    var token: [85]u8 = undefined;
    request.continuation = runner.summary.identity.cursor(runner.summary.next_ordinal, &token);
    source.finalized = false;
    runner = try Runner.init(a, request, result.executor(), .{}, sink);
    try runner.soundWindows(provider);
    try std.testing.expectEqual(@as(usize, 999), source.first);
    try std.testing.expectEqual(@as(usize, 1), result.seen);
}

test "model aware media wholly padded FLAC tail does not add an overlapping window" {
    const a = std.testing.allocator;
    const codecs = @import("inference_audio");
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, "../../lib/audio/testdata/codec-corpus/tone-stereo.flac", a, .limited(1024 * 1024));
    defer a.free(bytes);
    const info = try codecs.flac.parseStreamInfo(bytes);
    const packet_count = try std.math.divCeil(usize, @intCast(info.total_samples), info.max_block_size);
    const padding = try a.alloc(i64, packet_count);
    defer a.free(padding);
    @memset(padding, 0);
    const raw_boundary = (packet_count - 1) * info.max_block_size;
    const window_ns: i64 = @intCast(try std.math.divCeil(u128, @as(u128, raw_boundary) * std.time.ns_per_s, info.sample_rate));
    const tail_ns: i64 = @intCast(try std.math.divCeil(u128, @as(u128, info.total_samples - raw_boundary) * std.time.ns_per_s, info.sample_rate));
    const Index = @import("media_audio_seek.zig").Index;
    for ([_]i64{ tail_ns, -tail_ns }) |trim| for ([_]bool{ false, true }) |unknown| {
        padding[packet_count - 1] = trim;
        const webm = try codecs.webm.buildPaddedFlacTestBlocksAlloc(a, bytes, unknown, padding, null);
        defer a.free(webm);
        var source = media.source.Source{ .allocator = a, .identity = "fully-padded-flac", .storage = .{ .borrowed = webm } };
        var index = try Index.initWebmSource(a, &source, 1024, 1024 * 1024, null);
        defer index.deinit();
        var reader = @import("media_audio_seek.zig").Reader{ .index = &index, .source = &source };
        var result = Qualification{};
        var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "audio/webm", .data = webm } }, .policy = .{ .window_ns = window_ns, .overlap_ns = @divFloor(window_ns, 4) } }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
        try runner.soundWindows(reader.provider());
        try std.testing.expectEqual(@as(usize, 1), result.seen);
        try std.testing.expectEqual(window_ns, result.last_end);
    };
}

test "model aware media video output restores FLAC frame anchors on a cold track" {
    const a = std.testing.allocator;
    const codecs = @import("inference_audio");
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, "../../lib/audio/testdata/codec-corpus/tone-stereo.flac", a, .limited(1024 * 1024));
    defer a.free(bytes);
    const webm = try codecs.webm.buildFlacTestBlocksAlloc(a, bytes, false, std.math.maxInt(usize));
    defer a.free(webm);
    const info = try codecs.flac.parseStreamInfo(bytes);
    const frame_ns: i64 = @intCast(@as(u128, info.max_block_size) * std.time.ns_per_s / info.sample_rate);
    const window_ns = 2 * frame_ns;
    const Transport = struct {
        bytes: []const u8,
        floor: u64 = 0,
        fn read(raw: *anyopaque, offset: u64, out: []u8, _: media.source.Control) !usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (offset < self.floor) return error.RemoteReadBudgetExceeded;
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
            return out.len;
        }
    };
    var transport = Transport{ .bytes = webm };
    var source = media.source.Source{ .allocator = a, .identity = "video-audio-flac", .storage = .{ .range = .{ .context = &transport, .read_at = Transport.read, .length = webm.len, .immutable_binding = @splat(91) } } };
    const directory = try media.webm_audio.Directory.init(a, &source, .{});
    defer directory.deinit();
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const root = try temp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    var store = @import("media_audio_plan.zig").Store{};
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/webm", .data = webm } }, .native_source = &source, .source_version = "v1", .needs_audio = true, .audio_plan_store = .{ .store = &store, .io = std.testing.io, .models_dir = root }, .policy = .{ .window_ns = window_ns, .overlap_ns = frame_ns, .step_ns = frame_ns } };
    var result = Qualification{};
    const sink = Sink{ .context = &result, .accept = Qualification.accept };
    var token: [85]u8 = undefined;
    for (0..2) |page| {
        var runner = try Runner.init(a, request, result.executor(), .{}, sink);
        runner.ordinal = runner.summary.start_ordinal;
        var owner = Runner.VideoAudio{ .source = &source };
        runner.video_audio = &owner;
        defer runner.finishVideoAudio(&owner);
        if (page == 1) {
            try runner.prepareVideoAudio();
            transport.floor = directory.packets[0].offset + 1;
        }
        const start_ns = @as(i64, @intCast(page)) * frame_ns;
        const end_ns = start_ns + window_ns;
        const descriptor = planning.Descriptor{ .ordinal = runner.ordinal, .input_tokens = 1, .coordinates = .{ .kind = .video, .start_ns = start_ns, .end_ns = end_ns, .picture_count = 1 } };
        try std.testing.expect(try runner.emit(descriptor, .{ .video = .{ .bytes = webm, .policy = .{ .start_ns = start_ns, .end_ns = end_ns, .step_ns = @intCast(frame_ns) } } }, "video/webm"));
        request.continuation = runner.summary.identity.cursor(runner.summary.next_ordinal, &token);
    }
    try std.testing.expectEqualSlices(u64, &.{ 0, 1 }, result.ordinals[0..result.seen]);
}

test "model aware media remote audio pressure preserves acknowledged coverage" {
    const a = std.testing.allocator;
    const Audio = @import("media_chunking_audio.zig");
    const Input = struct {
        pcm: [1000]f32 = @splat(0.25),
        fn read(raw: *anyopaque, _: std.mem.Allocator, first: usize, last: usize) !Audio.Lease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (last > self.pcm.len) return error.RemoteReadBudgetExceeded;
            return .{ .pcm = .{ .samples = self.pcm[first..last], .sample_rate = 1000 } };
        }
    };
    var source = Input{};
    const provider = Audio.Provider{ .context = &source, .samples = 3000, .sample_rate = 1000, .read = Input.read };
    var result = Qualification{};
    var request = Request{ .input = .{ .binary = .{ .mime_type = "audio/webm", .data = "fixture" } }, .max_chunks = 3, .policy = .{ .window_ns = std.time.ns_per_s } };
    var runner = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try runner.soundWindows(provider);
    try std.testing.expect(runner.stopped);
    try std.testing.expectEqual(@as(u64, 1), runner.summary.next_ordinal);
    var token: [85]u8 = undefined;
    request.continuation = runner.summary.identity.cursor(runner.summary.next_ordinal, &token);
    runner = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectError(error.RemoteReadBudgetExceeded, runner.soundWindows(provider));
}
test "model aware media remote video pressure preserves acknowledged coverage" {
    const a = std.testing.allocator;
    const Pressure = struct {
        fn embed(raw: *anyopaque, alloc: std.mem.Allocator, payload: Payload) !Output {
            if (payload.video.ordinal == 1) return error.RemoteRequestBudgetExceeded;
            return Qualification.embed(raw, alloc, payload);
        }

        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const Payload) ![]Output {
            return error.RemoteRequestBudgetExceeded;
        }
    };
    for ([_]bool{ false, true }) |batched| {
        var result = Qualification{};
        var executor = result.executor();
        executor.embed = Pressure.embed;
        if (batched) executor.embed_video_batch = Pressure.batch;
        var runner = try Runner.init(a, .{
            .input = .{ .binary = .{ .mime_type = "video/quicktime", .data = @embedFile("../testdata/video/mjpeg-vfr.mov") } },
            .policy = .{ .window_ns = 500 * std.time.ns_per_ms, .step_ns = 250 * std.time.ns_per_ms },
            .max_chunks = 3,
        }, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
        const prefix = try runner.run();
        try std.testing.expectEqualSlices(u64, &.{0}, result.ordinals[0..result.seen]);
        try std.testing.expectEqual(@as(u64, 1), prefix.next_ordinal);
        try std.testing.expect(!prefix.source_complete and prefix.page_terminal == null);
        var token: [85]u8 = undefined;
        var resumed = runner.request;
        resumed.continuation = prefix.identity.cursor(prefix.next_ordinal, &token);
        runner = try Runner.init(a, resumed, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
        try std.testing.expectError(error.RemoteRequestBudgetExceeded, runner.run());
    }
}
test "model aware media WebM page suppresses a warm-only next ordinal" {
    const a = std.testing.allocator;
    const second = std.time.ns_per_s;
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = "123456" }, .identity = "warm-only-webm" };
    const first = media.webm.Packet{ .cluster_offset = 0, .offset = 0, .size = 5, .pts = 0, .duration_ns = second, .sync = true, .discardable = false, .invisible = false };
    var packets = [_]media.webm.Packet{ first, first };
    packets[1].offset = 5;
    packets[1].size = 1;
    packets[1].pts = second;
    packets[1].sync = false;
    var reader = media.webm.Reader{ .allocator = a, .input = &source, .metadata = .{ .bytes = &.{}, .source = null }, .track = .{ .number = 1, .codec = .vp9, .width = 16, .height = 16 }, .packets = &packets, .cues = &.{}, .timestamp_scale_ns = 1_000_000 };
    var pictures = [_]video.webm_pictures.Picture{
        .{ .pts = 0, .duration = second, .packet_index = 0, .width = 16, .height = 16 },
        .{ .pts = second, .duration = second, .packet_index = 1, .width = 16, .height = 16 },
    };
    const index = video.webm_pictures.Index{ .allocator = a, .pictures = &pictures, .reader = &reader };
    var timeline = try index.presentationTimeline(a, .{});
    defer timeline.deinit();
    const snapshot = @import("media_index_cache.zig").Cache.WebmSnapshot{ .index = index, .timeline = timeline, .origin = 0, .duration = 2 * second };
    var result = Qualification{};
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/webm", .data = "123456" } }, .policy = .{ .window_ns = second, .step_ns = second }, .max_chunks = 1 };
    request.limits.max_coded_window_bytes = 5;
    var page = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try page.webmWindowsSnapshot(&reader, &snapshot);
    try std.testing.expectEqual(@as(usize, 1), page.summary.emitted);
    try std.testing.expectEqual(chunker.types.ChunkPage.Terminal.coded_window_budget_exceeded, page.summary.page_terminal.?);
    var packet_limited = request;
    packet_limited.limits.max_coded_window_bytes = 6;
    packet_limited.limits.max_dependency_packets = 1;
    var packet_page = try Runner.init(a, packet_limited, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try packet_page.webmWindowsSnapshot(&reader, &snapshot);
    try std.testing.expectEqual(chunker.types.ChunkPage.Terminal.dependency_window_budget_exceeded, packet_page.summary.page_terminal.?);
    var exact_request = request;
    exact_request.validate_next_video_page = false;
    var exact = try Runner.init(a, exact_request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try exact.webmWindowsSnapshot(&reader, &snapshot);
    try std.testing.expectEqual(@as(usize, 1), exact.summary.emitted);
    try std.testing.expect(exact.summary.page_terminal == null);

    var masked_request = request;
    masked_request.execute_outputs = false;
    masked_request.output_executor = .{ .context = &result, .execute = struct {
        fn unexpected(_: *anyopaque, _: std.mem.Allocator, _: Payload, _: planning.Descriptor, _: ?EmbeddingContext, _: ?Output, _: ?anyerror, _: bool) ![]const output_types.Result {
            return error.TestUnexpectedResult;
        }
    }.unexpected };
    masked_request.outputs = .{ .boundary_model = "embedding", .targets = &.{.{ .name = "embedding", .model = "test", .kind = .embedding, .skip_windows = &.{.{ .ordinal = 1, .sub_index = 0 }} }} };
    var masked = try Runner.init(a, masked_request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try masked.webmWindowsSnapshot(&reader, &snapshot);
    try std.testing.expectEqual(@as(usize, 1), masked.summary.emitted);
    try std.testing.expect(masked.summary.page_terminal == null);
    pictures[1].pts = 2 * second;
    var gap_timeline = try index.presentationTimeline(a, .{});
    defer gap_timeline.deinit();
    const gap_snapshot = @import("media_index_cache.zig").Cache.WebmSnapshot{ .index = index, .timeline = gap_timeline, .origin = 0, .duration = 3 * second };
    masked_request.policy.video_hold = 0;
    masked_request.limits.max_coded_window_bytes = 6;
    masked_request.max_chunks = 0;
    const Gap = struct {
        fn accept(raw: *anyopaque, item: Item) !void {
            const seen: *usize = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(seen.*, item.descriptor.ordinal);
            if (item.descriptor.ordinal == 1) {
                try std.testing.expectEqual(@as(?u32, 0), item.descriptor.coordinates.picture_count);
                try std.testing.expectEqual(@as(usize, 0), item.descriptor.input_tokens);
                try std.testing.expect(item.embedding == null);
            } else try std.testing.expect(item.embedding != null);
            seen.* += 1;
        }
    };
    var gap_seen: usize = 0;
    var gap = try Runner.init(a, masked_request, result.executor(), .{}, .{ .context = &gap_seen, .accept = Gap.accept });
    try gap.webmWindowsSnapshot(&reader, &gap_snapshot);
    try std.testing.expectEqual(@as(usize, 3), gap_seen);
    try std.testing.expect(gap.summary.page_terminal == null);
    var audio_targets = [_]output_types.Target{
        masked_request.outputs.?.targets[0],
        .{ .name = "waveform", .model = "test", .kind = .classify },
    };
    var audio_request = masked_request;
    audio_request.outputs.?.targets = &audio_targets;
    audio_request.execute_outputs = true;
    audio_request.audio_output_targets = 1 << 1;
    audio_request.audio_output_window_ns[1] = second;
    audio_targets[1].skip_windows = &.{ .{ .ordinal = 1, .sub_index = 0 }, .{ .ordinal = 1, .sub_index = 1 } };
    var audio_runner = try Runner.init(a, audio_request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect(!audio_runner.videoReplayNeeded(1, 1));
    try std.testing.expect(audio_runner.videoReplayNeeded(2, 1));
    const extent = AudioExtent{ .samples = 2, .sample_rate = 1, .start_ns = 0 };
    try std.testing.expect(!try audio_runner.audioReplayNeeded(1, extent));
    try std.testing.expect(try audio_runner.audioReplayNeeded(2, extent));
    audio_targets[1].skip_windows = &.{.{ .ordinal = 0, .sub_index = output_types.Target.Window.all_sub_windows }};
    try std.testing.expect(!audio_runner.ordinalNeedsAudio(0));
    try std.testing.expect(audio_runner.ordinalNeedsAudio(1));
    audio_runner.request.needs_audio = true;
    audio_runner.request.max_chunks = 1;
    audio_runner.summary.start_ordinal = 0;
    try std.testing.expect(!audio_runner.pageNeedsAudio());
    audio_runner.request.max_chunks = 2;
    try std.testing.expect(audio_runner.pageNeedsAudio());
    pictures[1].pts = second;
    var token: [85]u8 = undefined;
    request.continuation = page.summary.identity.cursor(page.summary.next_ordinal, &token);
    var resumed = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectError(error.ChunkCodedWindowBudgetExceeded, resumed.webmWindowsSnapshot(&reader, &snapshot));
    try std.testing.expectEqual(chunker.types.ChunkPage.Terminal.coded_window_budget_exceeded, resumed.summary.page_terminal.?);
    try std.testing.expectEqual(@as(usize, 0), resumed.summary.emitted);
}

test "model aware media publishes staged windows before a speculative terminal failure" {
    const a = std.testing.allocator;
    const second = std.time.ns_per_s;
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = "12345" }, .identity = "lookahead" };
    var packets: [4]media.webm.Packet = undefined;
    var pictures: [4]video.webm_pictures.Picture = undefined;
    for (&packets, &pictures, 0..) |*packet, *picture, i| {
        const pts: i64 = @intCast(i * second);
        packet.* = .{ .cluster_offset = 0, .offset = i, .size = if (i == 3) 2 else 1, .pts = pts, .duration_ns = second, .sync = false, .discardable = false, .invisible = false };
        picture.* = .{ .pts = pts, .duration = second, .packet_index = i, .width = 16, .height = 16 };
    }
    packets[0].sync = true;
    var reader = media.webm.Reader{ .allocator = a, .input = &source, .metadata = .{ .bytes = &.{}, .source = null }, .track = .{ .number = 1, .codec = .vp9, .width = 16, .height = 16 }, .packets = &packets, .cues = &.{}, .timestamp_scale_ns = 1_000_000 };
    const index = video.webm_pictures.Index{ .allocator = a, .pictures = &pictures, .reader = &reader };
    const replay = try video.apple_webm.planReplay(&reader, index, &.{ 0, 1, 0 }, .{}, null);
    try std.testing.expectEqual(@as(usize, 1), replay.end);
    var timeline = try index.presentationTimeline(a, .{});
    defer timeline.deinit();
    const snapshot = @import("media_index_cache.zig").Cache.WebmSnapshot{ .index = index, .timeline = timeline, .origin = 0, .duration = 4 * second };
    var result = Qualification{};
    var executor = result.executor();
    const Batch = struct {
        fn start(_: *anyopaque, _: Payload, _: *media.admission.Pool) !?*@import("embedding_gemma2.zig").VideoAhead {
            return null;
        }
        fn embed(raw: *anyopaque, a_out: std.mem.Allocator, group: []const Payload) ![]Output {
            const hook = group[group.len - 1].video.prepared.?;
            try hook.ready(hook.context);
            const rows = try a_out.alloc(Output, group.len);
            errdefer a_out.free(rows);
            var made: usize = 0;
            errdefer for (rows[0..made]) |row| a_out.free(row.vector);
            for (rows, group) |*row, payload| {
                row.* = try Qualification.embed(raw, a_out, payload);
                made += 1;
            }
            return rows;
        }
    };
    executor.start_video = Batch.start;
    executor.embed_video_batch = Batch.embed;
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/webm", .data = "12345" } }, .policy = .{ .window_ns = second, .step_ns = second } };
    request.limits.max_coded_window_bytes = 4;
    var runner = try Runner.init(a, request, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectError(error.ChunkCodedWindowBudgetExceeded, runner.webmWindowsSnapshot(&reader, &snapshot));
    try std.testing.expectEqualSlices(u64, &.{ 0, 1, 2 }, result.ordinals[0..result.seen]);
    try std.testing.expectEqual(@as(u64, 3), runner.summary.next_ordinal);
}

test "model aware media packet windows validate the next coded budget without consuming the prefix" {
    const a = std.testing.allocator;
    const second = std.time.ns_per_s;
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = "123" }, .identity = "packet-prefix" };
    var packets = [_]media.mp4.Packet{
        .{ .offset = 0, .size = 1, .dts = 0, .media_pts = 0, .pts = 0, .duration = 1, .sync = true },
        .{ .offset = 1, .size = 2, .dts = 1, .media_pts = 1, .pts = 1, .duration = 1, .sync = true },
    };
    var reader = media.mp4.Reader{ .allocator = a, .input = &source, .metadata = .{ .bytes = &.{}, .source = null }, .track = .{ .codec = .mjpeg, .id = 1, .timescale = 1, .width = 16, .height = 16, .avcc = &.{}, .nal_length_bytes = 0, .display_matrix = .{ 65536, 0, 0, 0, 65536, 0, 0, 0, 1073741824 } }, .packets = &packets, .limits = .{} };
    var result = Qualification{};
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/quicktime", .data = "123" } }, .policy = .{ .window_ns = second, .step_ns = second }, .max_chunks = 1 };
    request.limits.max_coded_window_bytes = 1;
    var runner = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &runner.pool, request.limits);
    defer owner.deinit();
    try runner.videoWindows(&.{}, &reader, try owner.durationNs(), owner.origin, reader.track.timescale, &owner, null);
    try std.testing.expectEqual(@as(u64, 1), runner.summary.next_ordinal);
    try std.testing.expectEqual(chunker.types.ChunkPage.Terminal.coded_window_budget_exceeded, runner.summary.page_terminal.?);
    try std.testing.expectEqual(@as(u64, 0), source.total_bytes);

    const Pressure = struct {
        source: *media.source.Source,
        seen: usize = 0,
        fn limit(_: ?*const anyopaque) !void {
            return error.RemoteRequestBudgetExceeded;
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 0), item.descriptor.ordinal);
            self.seen += 1;
            self.source.control = .{ .check_fn = limit };
        }
    };
    var pressure = Pressure{ .source = &source };
    var capped = try Runner.init(a, request, result.executor(), .{}, .{ .context = &pressure, .accept = Pressure.accept });
    var capped_owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &capped.pool, request.limits);
    defer capped_owner.deinit();
    try capped.videoWindows(&.{}, &reader, try capped_owner.durationNs(), capped_owner.origin, reader.track.timescale, &capped_owner, null);
    try std.testing.expectEqual(@as(usize, 1), pressure.seen);
    try std.testing.expectEqual(@as(u64, 1), capped.summary.next_ordinal);
    try std.testing.expect(capped.summary.page_terminal == null);
}

test "model aware media inline AV1 MP4 uses the visible picture timeline and honors packet ceilings" {
    const bytes = @embedFile("../testdata/video/codecs/av1.mp4");
    var result = Qualification{};
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/mp4", .data = bytes } }, .max_chunks = 1 };
    var executor = result.executor();
    executor.preflight = struct {
        fn inspect(_: *anyopaque, payload: Payload) !Preflight {
            const input = payload.video.webm orelse return error.InvalidVideoIndex;
            try std.testing.expect(input.reader.source_timeline != null and input.timeline != null);
            return .{ .input_tokens = 1 };
        }
    }.inspect;
    var runner = try Runner.init(std.testing.allocator, request, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectEqual(@as(usize, 1), (try runner.run()).emitted);
    request.limits.max_index_packets = 1;
    runner = try Runner.init(std.testing.allocator, request, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectError(error.ResourceLimitExceeded, runner.run());
}
test "model aware media HEVC inter windows retain a verified random access prefix" {
    const bytes = @embedFile("../testdata/video/codecs/hevc-hvc1.mp4");
    const a = std.testing.allocator;
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 64 * 1024 * 1024 } };
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = bytes }, .identity = "hevc", .admission_pool = &pool };
    var packet = try @import("embedding_gemma2_video.zig").PacketInput.init(a, &source, bytes);
    defer packet.deinit();
    try std.testing.expect(packet.reader.track.hevc_sync_validated);
    const reads = source.reads;
    var owner = try @import("media_chunking_video.zig").Owner.init(a, &packet.reader, &pool, .{});
    defer owner.deinit();
    try std.testing.expectEqual(reads, source.reads);
    for (packet.reader.packets, 0..) |target, i| {
        const start = try video.hevc_restart.startFor(packet.reader.packets, owner.hevc_predecessors, i);
        if (start == i) continue;
        const ns: i64 = @intCast(@divFloor((@as(i128, target.pts) - owner.origin) * std.time.ns_per_s, packet.reader.track.timescale));
        var window = try owner.prepare(.{ .start_ns = ns, .end_ns = ns + std.time.ns_per_ms, .max_frames = 1, .hold = false });
        defer window.deinit();
        try std.testing.expectEqual(start, window.packet_base);
        try std.testing.expect(window.coded.reader.packets.len > i - start);
        return;
    }
    return error.MissingInterFrameFixture;
}
test "model aware media consumer failure and cancellation do not acknowledge output" {
    const Fail = struct {
        fn accept(_: *anyopaque, _: Item) !void {
            return error.ConsumerFailure;
        }
        fn cancel(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var result = Qualification{};
    var runner = try Runner.init(std.testing.allocator, .{ .input = .{ .text = "abc" } }, result.executor(), .{}, .{ .context = &result, .accept = Fail.accept });
    try std.testing.expectError(error.ConsumerFailure, runner.run());
    try std.testing.expectEqual(@as(u64, 0), runner.summary.next_ordinal);
    runner.control = .{ .check_fn = Fail.cancel };
    try std.testing.expectError(error.Cancelled, runner.run());
    try std.testing.expectEqual(@as(u64, 0), runner.summary.next_ordinal);
}

test "model aware media GIF streams beyond the legacy fifty-frame cap" {
    const a = std.testing.allocator;
    const hex = "4749463839610100010000000021ff0b4e45545343415045322e30030100000021f90401050000002c000000000100010081000000ff000000ff0000000002024c010021f90401070000002c000000000100010081000000ff000000ff0000000002025401003b";
    var source: [hex.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&source, hex);
    const first = std.mem.indexOf(u8, &source, &.{ 0x21, 0xf9 }).?;
    const second = first + 2 + std.mem.indexOf(u8, source[first + 2 ..], &.{ 0x21, 0xf9 }).?;
    var bytes = std.ArrayList(u8).empty;
    defer bytes.deinit(a);
    try bytes.appendSlice(a, source[0..first]);
    for (0..60) |_| try bytes.appendSlice(a, source[first..second]);
    try bytes.append(a, 0x3b);
    var result = Qualification{};
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "image/gif", .data = bytes.items } }, .max_working_bytes = 64 * 1024 }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    const summary = try runner.run();
    try std.testing.expect(summary.complete);
    try std.testing.expectEqual(@as(usize, 60), result.frames);
    try std.testing.expectEqual(@as(i64, 3 * std.time.ns_per_s), result.last_end);
}

test "model aware media audio sample clocks and pause boundaries cover the original samples" {
    const Capture = struct {
        covered: [1000]bool = @splat(false),
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const coordinates = item.descriptor.coordinates;
            const first = coordinates.start_sample.?;
            const last = coordinates.end_sample.?;
            try std.testing.expect(last > first and last <= self.covered.len);
            for (self.covered[@intCast(first)..@intCast(last)]) |*value| value.* = true;
        }
    };
    const a = std.testing.allocator;
    for ([_]u32{ 1000, 44100 }) |rate| {
        var samples: [1000]f32 = @splat(0.2);
        @memset(samples[300..500], 0);
        const encoded = try audio.wav.encodeInterleaved(a, &samples, 1, .{ .audio_format = 3, .sample_rate = rate, .bits_per_sample = 32 });
        defer a.free(encoded);
        var output = Capture{};
        var executor = Qualification{};
        var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = encoded } }, .policy = .{ .window_ns = @intCast(@as(u64, 500) * std.time.ns_per_s / rate), .audio_pause_ns = @intCast(@as(u64, 50) * std.time.ns_per_s / rate) } }, executor.executor(), .{}, .{ .context = &output, .accept = Capture.accept });
        try std.testing.expect((try runner.run()).complete);
        for (output.covered) |covered| try std.testing.expect(covered);
    }
}

test "model aware media pinned MP4 ranges exceed the model whole-file ceiling without full reads" {
    const Provider = struct {
        const fixture = @embedFile("../testdata/video/mjpeg-vfr.mov");
        projection: [32]u8 = undefined,
        reads: usize = 0,
        bytes: usize = 0,
        fn embed(raw: *anyopaque, a: std.mem.Allocator, payload: Payload) !Output {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.projection = payload.video.selection.?.projection_keys[0].clip;
            return Qualification.embed(raw, a, payload);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            self.bytes += out.len;
            var free: [8]u8 = undefined;
            std.mem.writeInt(u32, free[0..4], 80 * 1024 * 1024, .big);
            @memcpy(free[4..8], "free");
            for (out, 0..) |*byte, index| {
                const position = offset + index;
                byte.* = if (position < fixture.len) fixture[@intCast(position)] else if (position - fixture.len < free.len) free[@intCast(position - fixture.len)] else 0;
            }
            return out.len;
        }
    };
    var provider = Provider{};
    var source = media.source.Source{ .allocator = std.testing.allocator, .identity = "immutable-large-mjpeg-v1", .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = Provider.fixture.len + 80 * 1024 * 1024 } } };
    var result = Qualification{};
    var executor = result.executor();
    executor.context = &provider;
    executor.embed = Provider.embed;
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/quicktime", .data = &.{} } }, .native_source = &source, .source_version = "v1", .max_working_bytes = 1024 * 1024 };
    var runner = try Runner.init(std.testing.allocator, request, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expectEqual(@as(usize, 1), result.seen);
    try std.testing.expect(provider.reads > 0 and provider.bytes < 128 * 1024);
    const first_projection = provider.projection;
    request.source_version = "v2";
    runner = try Runner.init(std.testing.allocator, request, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expect(!std.mem.eql(u8, &first_projection, &provider.projection));
    source.control = .{ .check_fn = struct {
        fn check(_: ?*const anyopaque) !void {
            return error.Cancelled;
        }
    }.check };
    const reads = provider.reads;
    runner = try Runner.init(std.testing.allocator, request, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectError(error.Cancelled, runner.run());
    try std.testing.expectEqual(reads, provider.reads);
}

test "model aware media multi-hour WAV ranges retain one window and resume without reading the prefix" {
    const Provider = struct {
        header: [44]u8,
        bytes: usize = 0,
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.bytes += out.len;
            @memset(out, 0);
            if (offset < self.header.len) {
                const first: usize = @intCast(offset);
                const count = @min(out.len, self.header.len - first);
                @memcpy(out[0..count], self.header[first..][0..count]);
            }
            return out.len;
        }
    };
    const a = std.testing.allocator;
    const tiny = try audio.wav.encodeInterleaved(a, &.{0}, 1, .{ .audio_format = 3, .sample_rate = 48000, .bits_per_sample = 32 });
    defer a.free(tiny);
    var provider = Provider{ .header = tiny[0..44].* };
    const data_bytes = 2 * 60 * 60 * 48000 * 4;
    std.mem.writeInt(u32, provider.header[4..8], data_bytes + 36, .little);
    std.mem.writeInt(u32, provider.header[40..44], data_bytes, .little);
    const transport = media.source.Source{ .allocator = a, .identity = "immutable-two-hour-wav-v1", .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = data_bytes + 44 } }, .limits = .{ .max_read_bytes = 64 * 1024, .max_retained_bytes = 128 * 1024, .max_total_bytes = 8 * 1024 * 1024 } };
    var source = transport;
    var result = Qualification{};
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = &.{} } }, .native_source = &source, .source_version = "v1", .max_working_bytes = 8 * 1024 * 1024, .max_chunks = 1 }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    const first = try runner.run();
    try std.testing.expect(!first.complete);
    try std.testing.expect(provider.bytes < 6 * 1024 * 1024);
    var cursor: [85]u8 = undefined;
    // Resume a distant acknowledged prefix without downloading its PCM again.
    const continuation = first.identity.cursor(100, &cursor);
    // A new transport for this page has its own 8 MiB physical read budget.
    source = transport;
    provider.bytes = 0;
    runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = &.{} } }, .native_source = &source, .source_version = "v1", .max_working_bytes = 8 * 1024 * 1024, .max_chunks = 1, .continuation = continuation }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect(!(try runner.run()).complete);
    try std.testing.expectEqual(@as(u64, 100), result.ordinals[1]);
    try std.testing.expect(provider.bytes < 6 * 1024 * 1024);
}

test "model aware media WebM retains one verified index across range-backed model windows" {
    const Provider = struct {
        const fixture = @embedFile("../testdata/video/vp9.webm");
        const padding = 80 * 1024 * 1024;
        header: [48]u8,
        tail: [9]u8,
        bytes: usize = 0,
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.bytes += out.len;
            @memset(out, 0);
            for (out, 0..) |*byte, i| {
                const at = offset + i;
                if (at < self.header.len) byte.* = self.header[@intCast(at)] else if (at < fixture.len) byte.* = fixture[@intCast(at)] else if (at - fixture.len < self.tail.len) byte.* = self.tail[@intCast(at - fixture.len)];
            }
            return out.len;
        }
    };
    const Inspect = struct {
        fn preflight(_: *anyopaque, payload: Payload) !Preflight {
            const movie = payload.video;
            try std.testing.expectEqual(@as(usize, 0), movie.bytes.len);
            try std.testing.expect(movie.webm != null);
            const model = @import("embedding_gemma2.zig");
            const group = model.Group{ .content = &.{.{ .sampled_video = .{ .webm = movie.webm, .sampling = .{ .timestamps = movie.policy } } }} };
            try model.validateGroup(group, .{});
            const plan = try @import("embedding_gemma2_video.zig").inspectConfiguredPlan(std.testing.allocator, &.{}, null, .{}, .{ .webm = movie.webm, .sampling = .{ .timestamps = movie.policy } }, false);
            try std.testing.expect(plan.pictures > 0);
            return .{ .input_tokens = plan.pictures * 142 };
        }
    };
    var provider = Provider{ .header = Provider.fixture[0..48].*, .tail = @splat(0) };
    std.mem.writeInt(u64, provider.header[40..48], (@as(u64, 1) << 56) | (Provider.fixture.len - 48 + Provider.padding), .big);
    provider.tail[0] = 0xec;
    std.mem.writeInt(u64, provider.tail[1..9], (@as(u64, 1) << 56) | (Provider.padding - 9), .big);
    var source = media.source.Source{ .allocator = std.testing.allocator, .identity = "immutable-large-webm-v1", .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = Provider.fixture.len + Provider.padding } } };
    var result = Qualification{};
    var executor = result.executor();
    executor.preflight = Inspect.preflight;
    var runner = try Runner.init(std.testing.allocator, .{ .input = .{ .binary = .{ .mime_type = "video/webm", .data = &.{} } }, .native_source = &source, .source_version = "v1", .max_working_bytes = 8 * 1024 * 1024 }, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expect(result.seen > 0);
    try std.testing.expect(provider.bytes < 256 * 1024);
}

test "model aware media streaming audio retains only forward windows and overlap" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "tone.mp3", "codec-corpus/owned-he-aac-v2-48000-mixed.m4a", "codec-corpus/owned-he-aac-48000-mono.m4a" }) |name| {
        const root_path = try std.fmt.allocPrint(a, "zig/lib/audio/testdata/{s}", .{name});
        defer a.free(root_path);
        const package_path = try std.fmt.allocPrint(a, "../../lib/audio/testdata/{s}", .{name});
        defer a.free(package_path);
        const bytes = std.Io.Dir.cwd().readFileAlloc(std.testing.io, root_path, a, .limited(1024 * 1024)) catch try std.Io.Dir.cwd().readFileAlloc(std.testing.io, package_path, a, .limited(1024 * 1024));
        defer a.free(bytes);
        var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = a, .limit = 8 * 1024 * 1024 };
        const stream = (try @import("media_chunking_audio.zig").Stream.start(bounded.allocator(), bytes, .{ .io = std.testing.io })) orelse return error.TestUnexpectedResult;
        var live = true;
        defer if (live) stream.deinit();
        var decoded = try audio.decode(a, bytes, .{});
        defer decoded.deinit();
        const provider = stream.provider();
        var first: usize = 0;
        while (first < provider.samples) {
            const last = @min(provider.samples, first + 4000);
            const window = try provider.read(provider.context, a, first, last);
            try std.testing.expectEqualSlices(f32, decoded.samples[first .. first + window.pcm.samples.len], window.pcm.samples);
            if (provider.final_samples.?(provider.context)) |total| {
                try std.testing.expectEqual(decoded.samples.len, total);
                break;
            }
            first = last - 400;
        }
        try stream.finish();
        stream.deinit();
        live = false;
        try std.testing.expectEqual(@as(usize, 0), bounded.live);
    }
}

test "model aware media multi-PPS AVC chunk window binds the active parameter registry" {
    const a = std.testing.allocator;
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 128 * 1024 * 1024 } };
    defer std.debug.assert(pool.snapshot().host_bytes == 0);
    var source = media.source.Source{ .allocator = a, .identity = "multi-pps-window", .storage = .{ .borrowed = @embedFile("../testdata/video/h264-two-pps.mp4") }, .admission_pool = &pool };
    var reader = try media.mp4.Reader.init(a, &source, .{});
    defer reader.deinit();
    for (reader.packets) |*packet| packet.sync = false;
    var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &pool, .{});
    defer owner.deinit();
    const policy = video.sampling.TimestampPolicy{ .end_ns = std.time.ns_per_s };
    var window = try owner.prepare(policy);
    defer window.deinit();
    try window.bind(policy, &pool);
    try std.testing.expect(owner.registry != null and window.selection.?.selected.len > 0);
    const Count = struct {
        fn frame(raw: *anyopaque, _: usize, _: *const video.h264.Frame) !void {
            const delivered: *usize = @ptrCast(@alignCast(raw));
            delivered.* += 1;
        }
    };
    var delivered: usize = 0;
    _ = try video.h264.decodeSelected(a, &window.coded.reader, window.selection.?.selected, .{}, &delivered, Count.frame);
    try std.testing.expectEqual(window.selection.?.selected.len, delivered);
}

test "model aware media sparse AVC runs retain source IDs and charge only selected IDRs" {
    const a = std.testing.allocator;
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 8 * 1024 * 1024 } };
    var source = media.source.Source{ .allocator = a, .identity = "sparse-multi-pps", .storage = .{ .borrowed = @embedFile("../testdata/video/h264-two-pps.mp4") }, .admission_pool = &pool };
    var input = try media.mp4.Reader.init(a, &source, .{});
    defer input.deinit();
    var reader = input;
    reader.track.timescale = 1;
    reader.track.edit = .{};
    var packets: [40]media.mp4.Packet = undefined;
    for (&packets, 0..) |*packet, i| {
        packet.* = input.packets[0];
        packet.pts = @intCast(i);
        packet.duration = 1;
    }
    reader.packets = &packets;
    var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &pool, .{ .max_dependency_packets = 1 });
    defer owner.deinit();
    const single = video.sampling.TimestampPolicy{ .max_frames = 1, .end_ns = std.time.ns_per_s };
    var first = try owner.prepare(single);
    defer first.deinit();
    try std.testing.expectEqual(@as(usize, 1), first.coded.reader.packets.len);
    owner.limits.max_dependency_packets = 2;
    owner.limits.max_coded_window_bytes = 2 * @as(usize, input.packets[0].size);
    const sparse = video.sampling.TimestampPolicy{ .max_frames = 2, .end_ns = 40 * std.time.ns_per_s };
    var window = try owner.prepare(sparse);
    defer window.deinit();
    try window.bind(sparse, &pool);
    try std.testing.expectEqual(@as(usize, 2), window.coded.reader.packets.len);
    try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, window.selection.?.selected);
    try std.testing.expectEqual(@as(usize, 39), window.selection.?.projection_keys[1].picture);
}

test "model aware media reference AVC plans a long multi-PPS track from headers" {
    const a = std.testing.allocator;
    var input = media.source.Source{ .allocator = a, .identity = "reference-multi-pps", .storage = .{ .borrowed = @embedFile("../testdata/video/h264-two-pps.mp4") } };
    var reader = try media.mp4.Reader.init(a, &input, .{});
    defer reader.deinit();
    var long = reader;
    const packets = try a.alloc(media.mp4.Packet, 8193);
    defer a.free(packets);
    for (packets, 0..) |*packet, i| {
        packet.* = reader.packets[0];
        packet.pts = @intCast(i);
        packet.duration = 1;
    }
    long.packets = packets;
    long.track.timescale = 1000;
    const selected = try video.packet_sampling.selectWithSampling(a, &long, .reference);
    defer a.free(selected);
    try std.testing.expect(selected.len > 1 and selected.len <= 32);
}

test "model aware media edited AVC windows retain decode preroll and select only displayed packets" {
    const a = std.testing.allocator;
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 128 * 1024 * 1024 } };
    defer std.debug.assert(pool.snapshot().host_bytes == 0);
    var source = media.source.Source{ .allocator = a, .identity = "edited-closed-gop", .storage = .{ .borrowed = @embedFile("../testdata/video/closed.mp4") }, .admission_pool = &pool };
    var reader = try media.mp4.Reader.init(a, &source, .{});
    defer reader.deinit();
    // Restrict presentation to one inter-coded picture. Its sync predecessor
    // must remain decodable even though its timestamp precedes this edit.
    for (reader.packets, 0..) |packet, id| {
        if (packet.sync or packet.duration == 0) continue;
        reader.track.edit = .{ .source_start = packet.pts, .source_duration = 1 };
        var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &pool, .{});
        defer owner.deinit();
        try std.testing.expectEqual(packet.pts, owner.origin);
        const ns = try owner.durationNs();
        try std.testing.expectEqual(@divFloor(@as(i64, std.time.ns_per_s) + reader.track.timescale - 1, reader.track.timescale), ns);
        const policy = video.sampling.TimestampPolicy{ .end_ns = ns, .hold = true };
        var window = try owner.prepare(policy);
        defer window.deinit();
        try window.bind(policy, &pool);
        try std.testing.expect(window.packet_base < id);
        const selection = window.selection.?;
        try std.testing.expectEqualSlices(usize, &.{id - window.packet_base}, selection.selected);
        try std.testing.expectEqual(id, selection.projection_keys[0].picture);
        return;
    }
    return error.MissingInterCodedFixture;
}

test "model aware media immutable MP4 windows bind metadata without reading or copying coded packets" {
    const a = std.testing.allocator;
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 128 * 1024 * 1024 } };
    defer std.debug.assert(pool.snapshot().host_bytes == 0);
    var source = media.source.Source{ .allocator = a, .identity = "immutable-view", .storage = .{ .borrowed = @embedFile("../testdata/video/mjpeg-vfr.mov") }, .admission_pool = &pool };
    var reader = try media.mp4.Reader.init(a, &source, .{});
    defer reader.deinit();
    var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &pool, .{});
    defer owner.deinit();
    const policy = video.sampling.TimestampPolicy{ .end_ns = 500 * std.time.ns_per_ms, .step_ns = 250 * std.time.ns_per_ms };
    var first = try owner.prepare(policy);
    defer first.deinit();
    try first.bind(policy, &pool);
    try std.testing.expect(first.coded.snapshot == null);
    try std.testing.expect(first.coded.reader.input == reader.input);
    const source_reads = source.reads;
    const selected = try first.selection.?.select(a, &first.coded.reader, .{ .source_timestamps = policy }, .{});
    defer a.free(selected);
    try std.testing.expectEqual(source_reads, source.reads);
    var second = try owner.prepare(policy);
    defer second.deinit();
    try second.bind(policy, &pool);
    try std.testing.expectEqual(source_reads, source.reads);
    for (first.selection.?.projection_keys, second.selection.?.projection_keys) |left, right| try std.testing.expect(std.meta.eql(left, right));
    const shifted_policy = video.sampling.TimestampPolicy{ .start_ns = 250 * std.time.ns_per_ms, .end_ns = 750 * std.time.ns_per_ms, .step_ns = 250 * std.time.ns_per_ms };
    var shifted = try owner.prepare(shifted_policy);
    defer shifted.deinit();
    try shifted.bind(shifted_policy, &pool);
    var overlaps: usize = 0;
    for (first.selection.?.projection_keys) |left| for (shifted.selection.?.projection_keys) |right| {
        if (left.picture == right.picture) {
            try std.testing.expect(std.meta.eql(left, right));
            overlaps += 1;
        }
    };
    try std.testing.expect(overlaps > 0);
    try std.testing.expectEqual(source_reads, source.reads);
}

test "model aware media video yields speculative pressure and schedules only one next window" {
    const a = std.testing.allocator;
    const Scheduled = struct {
        output: Qualification = .{},
        starts: usize = 0,
        backbone_started: std.atomic.Value(bool) = .init(false),
        fn start(raw: *anyopaque, payload: Payload, _: *media.admission.Pool) !?*@import("embedding_gemma2.zig").VideoAhead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(payload == .video);
            const deadline = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s;
            while (!self.backbone_started.load(.acquire)) {
                if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.TestUnexpectedResult;
                try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
            }
            self.starts += 1;
            return error.QueueFull;
        }
        fn embed(raw: *anyopaque, allocator: std.mem.Allocator, payload: Payload) !Output {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.backbone_started.store(false, .release);
            if (payload.video.prepared) |hook| try hook.ready(hook.context);
            // A synchronous planning/start callback would time out above.
            self.backbone_started.store(true, .release);
            return Qualification.embed(raw, allocator, payload);
        }
    };
    var state = Scheduled{};
    var executor = state.output.executor();
    executor.context = &state;
    executor.embed = Scheduled.embed;
    executor.start_video = Scheduled.start;
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "video/quicktime", .data = @embedFile("../testdata/video/mjpeg-vfr.mov") } }, .policy = .{ .window_ns = 500 * std.time.ns_per_ms, .step_ns = 250 * std.time.ns_per_ms } }, executor, .{}, .{ .context = &state.output, .accept = Qualification.accept });
    const summary = try runner.run();
    try std.testing.expect(summary.complete);
    try std.testing.expect(summary.emitted > 1);
    try std.testing.expectEqual(summary.emitted - 1, state.starts);
}

fn videoOwnerAllocationCheck(a: std.mem.Allocator) !void {
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 128 * 1024 * 1024 } };
    defer std.debug.assert(std.meta.eql(pool.snapshot(), media.admission.Resources{}));
    var source = media.source.Source{ .allocator = a, .identity = "immutable-index-allocation", .storage = .{ .borrowed = @embedFile("../testdata/video/mjpeg-vfr.mov") }, .admission_pool = &pool };
    var reader = try media.mp4.Reader.init(a, &source, .{});
    defer reader.deinit();
    var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &pool, .{});
    defer owner.deinit();
    var window = try owner.prepare(.{ .end_ns = 500 * std.time.ns_per_ms, .step_ns = 250 * std.time.ns_per_ms });
    defer window.deinit();
}
test "model aware media presentation index releases every allocation and admission on failure" {
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, videoOwnerAllocationCheck, .{});
}

test "model aware media busy provider preserves acknowledged prefix even with partial results" {
    const Busy = struct {
        calls: usize = 0,
        fn embed(raw: *anyopaque, a: std.mem.Allocator, payload: Payload) !Output {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.calls == 2) return error.QueueFull;
            return Qualification.embed(raw, a, payload);
        }
    };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |allow_partial| {
        var result = Qualification{};
        var busy = Busy{};
        var executor = result.executor();
        executor.context = &busy;
        executor.embed = Busy.embed;
        var request = Request{ .input = .{ .text = "hello world across chunks" }, .allow_partial = allow_partial, .policy = .{ .target_tokens = 5, .overlap_tokens = 1 } };
        var runner = try Runner.init(a, request, executor, .{}, .{ .context = &result, .accept = Qualification.accept });
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, runner.run());
        try std.testing.expectEqual(@as(usize, 1), result.seen);
        try std.testing.expectEqual(@as(u64, 1), runner.summary.next_ordinal);
        try std.testing.expectEqual(@as(usize, 0), runner.summary.failed);
        var bytes: [85]u8 = undefined;
        request.continuation = runner.summary.identity.cursor(runner.summary.next_ordinal, &bytes);
        var resumed = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
        try std.testing.expect((try resumed.run()).complete);
        for (result.ordinals[0..result.seen], 0..) |ordinal, expected| try std.testing.expectEqual(expected, ordinal);
        try std.testing.expectEqual(media.admission.Resources{}, runner.pool.snapshot());
    }
    try std.testing.expect(abort(error.QueueFull));
}

test "model aware media video backbone cohorts preserve acknowledgements and pressure fallback" {
    const Fake = struct {
        prepared: std.atomic.Value(usize) = .init(0),
        released: std.atomic.Value(usize) = .init(0),
        batched: usize = 0,
        serial: usize = 0,
        preflights: usize = 0,
        seen: [3]bool = @splat(false),
        accepted: usize = 0,
        deny: bool = false,
        fail_sink: bool = false,
        fn prepare(raw: *anyopaque, a: std.mem.Allocator, _: Payload, measured: Preflight) !PreparedVideoOutputs {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(usize, 144), measured.input_tokens);
            const Lease = struct {
                a: std.mem.Allocator,
                released: *std.atomic.Value(usize),
                fn deinit(context: *anyopaque) void {
                    const lease: *@This() = @ptrCast(@alignCast(context));
                    _ = lease.released.fetchAdd(1, .monotonic);
                    lease.a.destroy(lease);
                }
            };
            const lease = try a.create(Lease);
            lease.* = .{ .a = a, .released = &self.released };
            _ = self.prepared.fetchAdd(1, .monotonic);
            return .{ .context = lease, .deinit = Lease.deinit };
        }
        fn count(_: *anyopaque, _: []const u8) !usize {
            return 1;
        }
        fn preflight(raw: *anyopaque, payload: Payload) !Preflight {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const index: usize = @intCast(@divTrunc(payload.video.policy.start_ns, std.time.ns_per_s));
            try std.testing.expect(!self.seen[index]);
            self.seen[index] = true;
            self.preflights += 1;
            return .{ .input_tokens = 144 };
        }
        fn start(_: *anyopaque, _: Payload, _: *media.admission.Pool) !?*@import("embedding_gemma2.zig").VideoAhead {
            return null;
        }
        fn output(a: std.mem.Allocator, payload: Payload) !Output {
            const vector = try a.alloc(f32, 1);
            vector[0] = @floatFromInt(payload.video.policy.start_ns);
            return .{ .vector = vector, .input_tokens = 144 };
        }
        fn embed(raw: *anyopaque, a: std.mem.Allocator, payload: Payload) !Output {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.serial += 1;
            try std.testing.expect(payload.video.prepared_outputs != null);
            if (payload.video.prepared) |hook| try hook.ready(hook.context);
            return output(a, payload);
        }
        fn batch(raw: *anyopaque, a: std.mem.Allocator, payloads: []const Payload) ![]Output {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.batched += 1;
            if (self.deny) return error.ResourceTemporarilyUnavailable;
            if (payloads[payloads.len - 1].video.prepared) |hook| try hook.ready(hook.context);
            const values = try a.alloc(Output, payloads.len);
            errdefer a.free(values);
            var initialized: usize = 0;
            errdefer for (values[0..initialized]) |value| a.free(value.vector);
            for (values, payloads) |*value, payload| {
                try std.testing.expect(payload.video.prepared_outputs != null);
                value.* = try output(a, payload);
                initialized += 1;
            }
            return values;
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail_sink and self.accepted == 1) return error.ConsumerFailure;
            try std.testing.expectEqual(@as(u64, @intCast(self.accepted)), item.descriptor.ordinal);
            try std.testing.expectEqual(@as(f32, @floatFromInt(self.accepted * std.time.ns_per_s)), item.embedding.?[0]);
            self.accepted += 1;
        }
    };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |deny| {
        var fake = Fake{ .deny = deny };
        const executor = Executor{ .context = &fake, .model = .{ .planning_identity = "test-video-batch", .context_tokens = 8192 }, .count_text = Fake.count, .preflight = Fake.preflight, .prepare_video_outputs = Fake.prepare, .embed = Fake.embed, .embed_video_batch = Fake.batch };
        var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "video/mp4", .data = &.{} } }, .policy = .{ .window_ns = std.time.ns_per_s, .step_ns = std.time.ns_per_s } }, executor, .{}, .{ .context = &fake, .accept = Fake.accept });
        try runner.videoWindows(&.{}, null, 3 * std.time.ns_per_s, 0, 1, null, null);
        try std.testing.expectEqual(@as(usize, 3), runner.summary.emitted);
        try std.testing.expectEqual(@as(usize, 3), fake.preflights);
        try std.testing.expectEqual(@as(usize, 1), fake.batched);
        try std.testing.expectEqual(@as(usize, if (deny) 3 else 1), fake.serial);
        try std.testing.expectEqual(media.admission.Resources{}, runner.pool.snapshot());
        try std.testing.expectEqual(fake.prepared.load(.monotonic), fake.released.load(.monotonic));
    }
    var fake = Fake{ .fail_sink = true };
    const executor = Executor{ .context = &fake, .model = .{ .planning_identity = "test-video-batch", .context_tokens = 8192 }, .count_text = Fake.count, .preflight = Fake.preflight, .prepare_video_outputs = Fake.prepare, .embed = Fake.embed, .embed_video_batch = Fake.batch };
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "video/mp4", .data = &.{} } }, .policy = .{ .window_ns = std.time.ns_per_s, .step_ns = std.time.ns_per_s } }, executor, .{}, .{ .context = &fake, .accept = Fake.accept });
    try std.testing.expectError(error.ConsumerFailure, runner.videoWindows(&.{}, null, 3 * std.time.ns_per_s, 0, 1, null, null));
    try std.testing.expectEqual(@as(u64, 1), runner.summary.next_ordinal);
    try std.testing.expectEqual(fake.prepared.load(.monotonic), fake.released.load(.monotonic));
    var cursor: [85]u8 = undefined;
    var request = runner.request;
    request.continuation = runner.summary.identity.cursor(1, &cursor);
    fake.fail_sink = false;
    fake.seen = @splat(false);
    runner = try Runner.init(a, request, executor, .{}, .{ .context = &fake, .accept = Fake.accept });
    try runner.videoWindows(&.{}, null, 3 * std.time.ns_per_s, 0, 1, null, null);
    try std.testing.expectEqual(@as(usize, 3), fake.accepted);
    try std.testing.expectEqual(@as(u64, 3), runner.summary.next_ordinal);
    try std.testing.expectEqual(media.admission.Resources{}, runner.pool.snapshot());
    try std.testing.expectEqual(fake.prepared.load(.monotonic), fake.released.load(.monotonic));
}

test "model aware media outputs preserve boundary plans and distinguish required coverage from optional degradation" {
    const Fixture = struct {
        required: bool = false,
        reject_delivery: bool = false,
        fn execute(raw: *anyopaque, a: std.mem.Allocator, _: Payload, _: planning.Descriptor, _: ?EmbeddingContext, primary: ?Output, _: ?anyerror, _: bool) anyerror![]const output_types.Result {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const values = try a.alloc(output_types.Result, 2);
            values[0] = .{ .name = "clip", .kind = .embedding, .required = true, .model = "clip", .model_identity = "1111111111111111111111111111111111111111111111111111111111111111", .model_revision = "2222222222222222222222222222222222222222222222222222222222222222", .recipe_id = "3333333333333333333333333333333333333333333333333333333333333333", .status = .complete, .embedding = primary.?.vector };
            values[1] = .{ .name = "events", .kind = .classify, .required = self.required, .model = "events", .model_identity = "1111111111111111111111111111111111111111111111111111111111111111", .model_revision = "2222222222222222222222222222222222222222222222222222222222222222", .recipe_id = "3333333333333333333333333333333333333333333333333333333333333333", .status = .failed, .code = "InvalidClassifierOutput" };
            return values;
        }
        fn accept(raw: *anyopaque, item: Item) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.reject_delivery) return error.BrokenPipe;
            try std.testing.expectEqual(@as(usize, 2), item.outputs.len);
            try std.testing.expect(item.outputs[0].embedding != null);
            try std.testing.expectEqualStrings("InvalidClassifierOutput", item.outputs[1].code.?);
        }
    };
    const a = std.testing.allocator;
    var fixture = Fixture{};
    var target = [_]output_types.Target{ .{ .name = "clip", .kind = .embedding, .model = "clip" }, .{ .name = "events", .kind = .classify, .model = "events", .required = false } };
    var executor = Qualification{};
    const request = Request{ .input = .{ .text = "hello" }, .outputs = .{ .boundary_model = "clip", .targets = &target }, .output_executor = .{ .context = &fixture, .execute = Fixture.execute }, .allow_partial = true };
    var runner = try Runner.init(a, request, executor.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
    const optional = try runner.run();
    try std.testing.expect(optional.complete and optional.source_complete and optional.degraded);
    try std.testing.expectEqual(@as(usize, 1), optional.output_counts[0].complete);
    try std.testing.expectEqual(@as(usize, 1), optional.output_counts[1].failed);
    fixture.required = true;
    target[1].required = true;
    runner = try Runner.init(a, request, executor.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
    const required = try runner.run();
    try std.testing.expect(!required.complete and required.source_complete and !required.degraded);
    try std.testing.expectEqualSlices(u8, &optional.identity.plan, &required.identity.plan);
    try std.testing.expectEqual(@as(usize, 1), required.failed);
    fixture.reject_delivery = true;
    runner = try Runner.init(a, request, executor.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
    try std.testing.expectError(error.BrokenPipe, runner.run());
    try std.testing.expectEqual(@as(u64, 0), runner.summary.next_ordinal);
    try std.testing.expectEqual(@as(usize, 0), runner.summary.output_counts[1].failed);
}

test "model aware media cached planning owns indexes and rebinds sources across paged MP4 AVC and WebM requests" {
    const Cache = @import("media_index_cache.zig").Cache;
    const memory = @import("../runtime/tier/memory.zig");
    const Provider = struct {
        bytes: []const u8,
        reads: usize = 0,
        // Represent an 80 MiB transport without storing its null packets.
        padding: usize = 0,
        allow_padding: bool = true,
        controller: memory.AdmissionController = .{},
        fn acquire(raw: *anyopaque, bytes: usize) !memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = Cache.max_bytes }, .{ .host_scratch_bytes = bytes }, false);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            const first: usize = @intCast(offset);
            const count = @min(out.len, self.bytes.len + self.padding - first);
            const payload = @min(count, self.bytes.len -| first);
            if (payload > 0) @memcpy(out[0..payload], self.bytes[first..][0..payload]);
            if (payload < count) {
                if (!self.allow_padding) return error.UnexpectedRangeRead;
                @memset(out[payload..count], 0xff);
                const pos = first + payload - self.bytes.len;
                for ([_]u8{ 0x47, 0x1f, 0xff, 0x10 }, 0..) |byte, k| {
                    var at = payload + (k + 188 - pos % 188) % 188;
                    while (at < count) : (at += 188) out[at] = byte;
                }
            }
            return count;
        }
    };
    const a = std.testing.allocator;
    inline for (.{ "mjpeg-vfr.mov", "h264-frameonly.mp4", "h264-two-pps.mp4", "closed-split.ts", "vp8.webm", "codecs/av1.mp4", "codecs/hevc-hvc1.mp4" }) |name| {
        const webm = std.mem.endsWith(u8, name, ".webm");
        var cache: Cache = .{};
        defer cache.deinit();
        var provider = Provider{ .bytes = @embedFile("../testdata/video/" ++ name) };
        const transport = std.mem.endsWith(u8, name, ".ts");
        if (transport) provider.padding = 188 * 450_000;
        var next_provider = Provider{ .bytes = provider.bytes, .padding = provider.padding, .allow_padding = false };
        var source = media.source.Source{ .allocator = a, .identity = name, .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = provider.bytes.len + provider.padding, .immutable_binding = @splat(1) } }, .limits = .{ .max_total_bytes = 256 * 1024 * 1024 } };
        const request = Request{ .input = .{ .binary = .{ .mime_type = if (webm) "video/webm" else if (transport) "video/mp2t" else "video/mp4", .data = &.{} } }, .native_source = &source, .source_version = "v1", .index_cache = &cache, .index_cache_admission = .{ .context = &provider, .acquire = Provider.acquire }, .policy = .{ .window_ns = 250 * std.time.ns_per_ms, .step_ns = 250 * std.time.ns_per_ms, .max_frames = 1 }, .max_chunks = 1 };
        var first = Qualification{};
        var runner = try Runner.init(a, request, first.executor(), .{}, .{ .context = &first, .accept = Qualification.accept });
        const summary = try runner.run();
        var pinned = source;
        pinned.identity = &summary.identity.source;
        const hit = cache.get(Cache.videoKey(&pinned, if (transport) .transport else if (webm) .webm else .mp4, request.limits.max_index_packets, request.max_working_bytes).?).?;
        if (webm or std.mem.eql(u8, name, "codecs/av1.mp4")) {
            try std.testing.expect(hit.webm_plan != null);
            try std.testing.expect(hit.webm_plan.?.index.reader == null);
        } else {
            try std.testing.expect(hit.mp4_plan != null);
            if (std.mem.endsWith(u8, name, ".ts")) try std.testing.expect(hit.mp4_plan.?.transport != null);
            if (std.mem.eql(u8, name, "h264-two-pps.mp4")) try std.testing.expect(hit.mp4_plan.?.registry != null);
        }
        cache.release(hit);
        if (comptime std.mem.eql(u8, name, "h264-two-pps.mp4") or std.mem.eql(u8, name, "vp8.webm")) {
            const cold_reads = provider.reads;
            var warm_output: Qualification = .{};
            var warm = try Runner.init(a, request, warm_output.executor(), .{}, .{ .context = &warm_output, .accept = Qualification.accept });
            _ = try warm.run();
            const warm_reads = provider.reads - cold_reads;
            try std.testing.expect(cold_reads > warm_reads);
            try std.testing.expect(Cache.reclaim(&cache, Cache.max_bytes) > 0);
            var peers: [4]Provider = undefined;
            var sources: [4]media.source.Source = undefined;
            var requests: [4]Request = undefined;
            for (&peers, &sources, &requests) |*peer, *input, *req| {
                peer.* = .{ .bytes = provider.bytes };
                input.* = source;
                input.storage.range.context = peer;
                req.* = request;
                req.native_source = input;
            }
            try concurrentChunkRequests(requests, 0);
            var reads: usize = 0;
            for (&peers) |*peer| reads += peer.reads;
            try std.testing.expectEqual(cold_reads + (peers.len - 1) * warm_reads, reads);
        }

        var cursor: [85]u8 = undefined;
        var resumed = request;
        resumed.continuation = summary.identity.cursor(summary.next_ordinal, &cursor);
        // The old request transport becomes unusable. A cached snapshot must
        // never access it, even when picture headers required range reads.
        source.storage.range.context = &next_provider;
        const old_reads = provider.reads;
        var second = Qualification{};
        var replay = try Runner.init(a, resumed, second.executor(), .{}, .{ .context = &second, .accept = Qualification.accept });
        _ = try replay.run();
        try std.testing.expectEqual(old_reads, provider.reads);
        try std.testing.expectEqual(@as(usize, 1), second.seen);
        try std.testing.expectEqual(@as(u64, summary.next_ordinal + 1), replay.summary.next_ordinal);
        try std.testing.expect(Cache.reclaim(&cache, Cache.max_bytes) > 0);
        try std.testing.expectEqual(@as(usize, 0), provider.controller.snapshot().hostTotalBytes());
        // Inline pages derive their own content digest and share the immutable
        // plan while rebinding packet payloads to each request.
        var inline_request = request;
        inline_request.native_source = null;
        inline_request.input.binary.data = provider.bytes;
        var inline_first = Qualification{};
        var inline_page = try Runner.init(a, inline_request, inline_first.executor(), .{}, .{ .context = &inline_first, .accept = Qualification.accept });
        const inline_summary = try inline_page.run();
        const key = Cache.inlineVideoKey(inline_summary.identity.source, if (transport) .transport else if (webm) .webm else .mp4, request.limits.max_index_packets, request.max_working_bytes);
        const cached = cache.get(key) orelse return error.MissingInlineIndex;
        defer cache.release(cached);
        inline_request.continuation = inline_summary.identity.cursor(inline_summary.next_ordinal, &cursor);
        var inline_second = Qualification{};
        var next_page = try Runner.init(a, inline_request, inline_second.executor(), .{}, .{ .context = &inline_second, .accept = Qualification.accept });
        const next_summary = try next_page.run();
        try std.testing.expectEqual(inline_summary.next_ordinal + 1, next_summary.next_ordinal);
    }
}

test "model aware media audio pages reuse admitted indexes and bind only the current source" {
    const Cache = @import("media_index_cache.zig").Cache;
    const memory = @import("../runtime/tier/memory.zig");
    const Provider = struct {
        bytes: []const u8,
        read_bytes: usize = 0,
        controller: memory.AdmissionController = .{},
        fn acquire(raw: *anyopaque, bytes: usize) !memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = Cache.max_bytes }, .{ .host_scratch_bytes = bytes }, false);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            const first: usize = @intCast(offset);
            const count = @min(out.len, self.bytes.len - first);
            @memcpy(out[0..count], self.bytes[first..][0..count]);
            self.read_bytes += count;
            return count;
        }
        fn cancelled(_: ?*anyopaque) bool {
            return true;
        }
    };
    const a = std.testing.allocator;
    for ([_][]const u8{ "tone.mp3", "codec-corpus/tone-stereo.flac" }) |name| {
        const path = try std.fmt.allocPrint(a, "../../lib/audio/testdata/{s}", .{name});
        defer a.free(path);
        const original = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, a, .limited(1024 * 1024));
        defer a.free(original);
        const mp3 = std.mem.endsWith(u8, name, ".mp3");
        // A large metadata block makes the recording exceed the working budget.
        // Cold FLAC must skip it and read frames instead of spooling the source.
        const padding = 1024 * 1024;
        const bytes = if (mp3) try a.dupe(u8, original) else blk: {
            const parsed = try @import("inference_audio").flac.parseStream(original);
            const out = try a.alloc(u8, 46 + padding + original.len - parsed.data_offset);
            @memcpy(out[0..42], original[0..42]);
            out[4] = 0;
            @memcpy(out[42..46], &[_]u8{ 0x81, 0x10, 0, 0 });
            @memset(out[46..][0..padding], 0);
            @memcpy(out[46 + padding ..], original[parsed.data_offset..]);
            break :blk out;
        };
        defer a.free(bytes);
        var cache: Cache = .{};
        defer cache.deinit();
        var provider = Provider{ .bytes = bytes };
        var next = Provider{ .bytes = bytes };
        var source = media.source.Source{ .allocator = a, .identity = name, .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = bytes.len, .immutable_binding = @splat(1) } } };
        const request = Request{ .input = .{ .binary = .{ .mime_type = if (mp3) "audio/mpeg" else "audio/flac", .data = &.{} } }, .native_source = &source, .source_version = "v1", .index_cache = &cache, .index_cache_admission = .{ .context = &provider, .acquire = Provider.acquire }, .policy = .{ .window_ns = 100 * std.time.ns_per_ms, .step_ns = 100 * std.time.ns_per_ms }, .max_chunks = 1, .max_working_bytes = 256 * 1024 };
        var first = Qualification{};
        var runner = try Runner.init(a, request, first.executor(), .{}, .{ .context = &first, .accept = Qualification.accept });
        const summary = try runner.run();
        if (mp3) try std.testing.expectEqual(bytes.len, provider.read_bytes) else try std.testing.expect(provider.read_bytes < bytes.len);
        const cold_read_bytes = provider.read_bytes;
        if (!mp3) {
            try std.testing.expect(cold_read_bytes < 16 * 1024);
            std.debug.print("range FLAC source_bytes={d} cold_page_read_bytes={d} working_budget={d}\n", .{ bytes.len, cold_read_bytes, request.max_working_bytes });
        }
        var flights: [256]@import("media_speaker_flights.zig").Registry.Lease = undefined;
        var acquired: usize = 0;
        defer for (flights[0..acquired]) |flight| flight.deinit();
        for (&flights, 0..) |*flight, slot| {
            var key: [32]u8 = @splat(0);
            key[0] = @intCast(slot);
            flight.* = try cache.acquireBuild(key, .{});
            acquired += 1;
        }
        var cursor: [85]u8 = undefined;
        var resumed = request;
        resumed.continuation = summary.identity.cursor(summary.next_ordinal, &cursor);
        source.storage.range.context = &next;
        var second = Qualification{};
        var replay = try Runner.init(a, resumed, second.executor(), .{}, .{ .context = &second, .accept = Qualification.accept });
        _ = try replay.run();
        try std.testing.expectEqual(cold_read_bytes, provider.read_bytes);
        try std.testing.expectEqual(@as(usize, 1), second.seen);
        try std.testing.expectEqual(summary.next_ordinal, second.ordinals[0]);
        if (mp3) try std.testing.expectEqual(@as(usize, 0), next.read_bytes) else try std.testing.expect(next.read_bytes > 0 and next.read_bytes < bytes.len);
        const old_reads = next.read_bytes;
        replay = try Runner.init(a, resumed, second.executor(), .{}, .{ .context = &second, .accept = Qualification.accept });
        replay.control.cancellation = .{ .is_cancelled_fn = Provider.cancelled };
        try std.testing.expectError(error.Cancelled, replay.run());
        try std.testing.expectEqual(old_reads, next.read_bytes);
        source.storage.range.immutable_binding = @splat(2);
        try std.testing.expect(cache.get(Cache.audioKey(&source, if (mp3) .mp3 else .flac, request.limits.max_index_packets, request.max_working_bytes).?) == null);
        try std.testing.expect(Cache.reclaim(&cache, Cache.max_bytes) > 0);
        try std.testing.expectEqual(@as(usize, 0), provider.controller.snapshot().hostTotalBytes());
    }
}

test "model aware media generation observation reads no audio or video source bytes" {
    const Cache = @import("media_index_cache.zig").Cache;
    const memory = @import("../runtime/tier/memory.zig");
    const Provider = struct {
        bytes: []const u8,
        read_bytes: usize = 0,
        deny_reads: bool = false,
        controller: memory.AdmissionController = .{},
        fn acquire(raw: *anyopaque, bytes: usize) !memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = Cache.max_bytes }, .{ .host_scratch_bytes = bytes }, false);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.deny_reads) return error.RemoteReadBudgetExceeded;
            const first: usize = @intCast(offset);
            const count = @min(out.len, self.bytes.len - first);
            @memcpy(out[0..count], self.bytes[first..][0..count]);
            self.read_bytes += count;
            return count;
        }
        fn cancelled(_: ?*anyopaque) bool {
            return true;
        }
    };
    const ProbeSink = struct {
        fn accept(raw: *anyopaque, item: Item) !void {
            const q: *Qualification = @ptrCast(@alignCast(raw));
            q.seen += 1;
            try std.testing.expect(item.observation and item.embedding == null);
            try std.testing.expectEqual(@as(usize, 1), item.outputs.len);
            try std.testing.expectEqual(.skipped, item.outputs[0].status);
        }
    };
    const Observer = struct {
        fn execute(_: *anyopaque, a: std.mem.Allocator, _: Payload, _: planning.Descriptor, _: ?EmbeddingContext, _: ?Output, _: ?anyerror, _: bool) ![]const output_types.Result {
            const values = try a.alloc(output_types.Result, 1);
            values[0] = .{ .name = "embedding", .kind = .embedding, .required = true, .model = "model", .model_identity = "3333333333333333333333333333333333333333333333333333333333333333", .model_revision = "4444444444444444444444444444444444444444444444444444444444444444", .recipe_id = "5555555555555555555555555555555555555555555555555555555555555555", .status = .skipped };
            return values;
        }
    };
    const a = std.testing.allocator;
    for ([_][]const u8{ "tone.mp3", "codec-corpus/tone-stereo.flac" }) |name| {
        const path = try std.fmt.allocPrint(a, "../../lib/audio/testdata/{s}", .{name});
        defer a.free(path);
        const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, a, .limited(1024 * 1024));
        defer a.free(bytes);
        var cache: Cache = .{};
        defer cache.deinit();
        var provider = Provider{ .bytes = bytes };
        var source = media.source.Source{ .allocator = a, .identity = name, .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = bytes.len, .immutable_binding = @splat(1) } } };
        const mp3 = std.mem.endsWith(u8, name, ".mp3");
        var first = Qualification{};
        const config = output_types.Config{ .boundary_model = "embedding", .targets = &.{.{ .name = "embedding", .kind = .embedding, .model = "model", .dimensions = 2, .execute = false }} };
        var request = Request{ .input = .{ .binary = .{ .mime_type = if (mp3) "audio/mpeg" else "audio/flac", .data = &.{} } }, .native_source = &source, .source_version = "v1", .index_cache = &cache, .index_cache_admission = .{ .context = &provider, .acquire = Provider.acquire }, .policy = .{ .window_ns = 100 * std.time.ns_per_ms, .step_ns = 100 * std.time.ns_per_ms }, .max_chunks = 1, .execute = false, .execute_outputs = true, .observe_only = true, .outputs = config, .output_executor = .{ .context = &first, .execute = Observer.execute } };
        var runner = try Runner.init(a, request, first.executor(), .{}, .{ .context = &first, .accept = ProbeSink.accept });
        const summary = try runner.run();
        try std.testing.expectEqual(@as(u64, 0), summary.next_ordinal);
        try std.testing.expect(!summary.source_complete);
        try std.testing.expectEqual(@as(usize, 0), provider.read_bytes);
        std.debug.print("generation observation {s}: read={d} source={d} outputs={d}\n", .{ name, provider.read_bytes, bytes.len, first.seen });
        try std.testing.expectEqual(@as(usize, 1), first.seen);
        provider.deny_reads = true;
        request.input.binary.mime_type = "video/mp4";
        runner = try Runner.init(a, request, first.executor(), .{}, .{ .context = &first, .accept = ProbeSink.accept });
        const video_summary = try runner.run();
        try std.testing.expectEqual(@as(u64, 0), video_summary.next_ordinal);
        try std.testing.expectEqual(@as(usize, 0), source.reads);
        try std.testing.expectEqual(@as(usize, 2), first.seen);
    }
}

test "model aware media admitted audio indexes retain a 32 source working set" {
    const Cache = @import("media_index_cache.zig").Cache;
    const memory = @import("../runtime/tier/memory.zig");
    const Provider = struct {
        bytes: []const u8,
        read_bytes: usize = 0,
        controller: memory.AdmissionController = .{},
        fn acquire(raw: *anyopaque, bytes: usize) !memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = Cache.max_bytes }, .{ .host_scratch_bytes = bytes }, false);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            const first: usize = @intCast(offset);
            const count = @min(out.len, self.bytes.len - first);
            @memcpy(out[0..count], self.bytes[first..][0..count]);
            self.read_bytes += count;
            return count;
        }
    };
    const a = std.testing.allocator;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, "../../lib/audio/testdata/tone.mp3", a, .limited(1024 * 1024));
    defer a.free(bytes);
    var cache: Cache = .{};
    defer cache.deinit();
    var provider = Provider{ .bytes = bytes };
    for (0..2) |_| for (0..32) |i| {
        const binding: [32]u8 = @splat(@as(u8, @intCast(i + 1)));
        const identity = std.fmt.bytesToHex(binding, .lower);
        var source = media.source.Source{ .allocator = a, .identity = &identity, .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = bytes.len, .immutable_binding = binding } } };
        var first = Qualification{};
        const request = Request{ .input = .{ .binary = .{ .mime_type = "audio/mpeg", .data = &.{} } }, .native_source = &source, .source_version = "v1", .index_cache = &cache, .index_cache_admission = .{ .context = &provider, .acquire = Provider.acquire }, .policy = .{ .window_ns = 100 * std.time.ns_per_ms, .step_ns = 100 * std.time.ns_per_ms }, .max_chunks = 1 };
        var runner = try Runner.init(a, request, first.executor(), .{}, .{ .context = &first, .accept = Qualification.accept });
        _ = try runner.run();
    };
    std.debug.print("32-source cache reads={d} cold_once={d} retained_bytes={d} byte_budget={d} estimated_32_source_bytes={d}\n", .{ provider.read_bytes, bytes.len * 32, cache.bytes, Cache.max_bytes, cache.bytes });
    try std.testing.expectEqual(bytes.len * 32, provider.read_bytes);
}

test "model aware media pause boundary checkpoints avoid prefix reads across inference restarts" {
    const Source = struct {
        header: [44]u8,
        bytes: usize = 0,
        deny: bool = false,
        controller: @import("../runtime/tier/memory.zig").AdmissionController = .{},
        fn acquire(raw: *anyopaque, amount: usize) !@import("../runtime/tier/memory.zig").AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.deny) return error.ResourceLimitExceeded;
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 64 * 1024 * 1024 }, .{ .host_scratch_bytes = amount }, false);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.bytes += out.len;
            const sample = std.mem.toBytes(@as(u32, @bitCast(@as(f32, 0.25))));
            for (out, 0..) |*byte, i| {
                const position = offset + i;
                byte.* = if (position < 44) self.header[@intCast(position)] else sample[@intCast((position - 44) % 4)];
            }
            return out.len;
        }
    };
    const Capture = struct {
        coordinates: [32]planning.Coordinates = undefined,
        seen: usize = 0,
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.seen, item.descriptor.ordinal);
            self.coordinates[self.seen] = item.descriptor.coordinates;
            self.seen += 1;
        }
    };
    const a = std.testing.allocator;
    const tiny = try audio.wav.encodeInterleaved(a, &.{0.25}, 1, .{ .audio_format = 3, .sample_rate = 48000, .bits_per_sample = 32 });
    defer a.free(tiny);
    var provider = Source{ .header = tiny[0..44].* };
    const data_bytes = 32 * 48000 * 4;
    std.mem.writeInt(u32, provider.header[4..8], data_bytes + 36, .little);
    std.mem.writeInt(u32, provider.header[40..44], data_bytes, .little);
    const transport = media.source.Source{ .allocator = a, .identity = "pause-checkpoint-wav", .storage = .{ .range = .{ .context = &provider, .read_at = Source.read, .length = data_bytes + 44, .immutable_binding = @splat(1) } }, .limits = .{ .max_read_bytes = 64 * 1024, .max_retained_bytes = 128 * 1024, .max_total_bytes = 8 * 1024 * 1024 } };
    var source = transport;
    var executor = Qualification{};
    const request = Request{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = &.{} } }, .native_source = &source, .source_version = "v1", .policy = .{ .window_ns = std.time.ns_per_s, .audio_pause_ns = 50 * std.time.ns_per_ms }, .max_working_bytes = 8 * 1024 * 1024 };
    var reference = Capture{};
    var runner = try Runner.init(a, request, executor.executor(), .{}, .{ .context = &reference, .accept = Capture.accept });
    const full = try runner.run();
    try std.testing.expect(full.complete);
    try std.testing.expectEqual(@as(usize, 32), reference.seen);
    const single_read = provider.bytes;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    var root_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&root_buffer, ".zig-cache/tmp/{s}", .{temp.sub_path});
    var reads: [4]usize = undefined;
    for (0..4) |mode| {
        provider.deny = mode == 3;
        provider.bytes = 0;
        var cache = @import("media_index_cache.zig").Cache{};
        defer cache.deinit();
        var paged = Capture{};
        for (0..32) |i| {
            var cursor: [85]u8 = undefined;
            var resumed = request;
            resumed.max_chunks = 1;
            if (i != 0) resumed.continuation = full.identity.cursor(i, &cursor);
            var store = @import("media_audio_plan.zig").Store{};
            if (mode != 0) {
                resumed.index_cache = &cache;
                resumed.index_cache_admission = .{ .context = &provider, .acquire = Source.acquire };
            }
            if (mode == 2) {
                resumed.audio_plan_store = .{ .store = &store, .io = std.testing.io, .models_dir = root };
                cache.deinit();
                cache = .{}; // A new inference owner before every continuation.
            }
            // Model the reopened range source on each independent request.
            source = transport;
            runner = try Runner.init(a, resumed, executor.executor(), .{}, .{ .context = &paged, .accept = Capture.accept });
            _ = try runner.run();
        }
        try std.testing.expectEqualDeep(reference.coordinates, paged.coordinates);
        reads[mode] = provider.bytes;
    }
    try std.testing.expect(reads[0] > 16 * single_read);
    try std.testing.expectEqual(reads[0], reads[3]);
    try std.testing.expectEqual(reads[1], reads[2]);
    try std.testing.expect(reads[1] < single_read + 4096);
    try std.testing.expectEqual(@as(usize, 0), provider.controller.snapshot().host_scratch_bytes);
    std.debug.print("pause-aware windows=32 single_page_bytes={d} reconstruct_bytes={d} cached_bytes={d} restarted_bytes={d} coordinates_equal=true\n", .{ single_read, reads[0], reads[1], reads[2] });
}

test "model aware media pause checkpoints preserve silence cuts overlap and sample clocks" {
    const Audio = @import("media_chunking_audio.zig");
    const Fixture = struct {
        samples: []const f32,
        rate: u32,
        seen: usize = 0,
        shapes: [128]planning.Coordinates = undefined,
        controller: @import("../runtime/tier/memory.zig").AdmissionController = .{},
        fn acquire(raw: *anyopaque, amount: usize) !@import("../runtime/tier/memory.zig").AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 64 * 1024 * 1024 }, .{ .host_scratch_bytes = amount }, false);
        }
        fn read(raw: *anyopaque, _: std.mem.Allocator, first: usize, last: usize) !Audio.Lease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .pcm = .{ .samples = self.samples[first..last], .sample_rate = self.rate } };
        }
        fn sourceRead(_: *anyopaque, _: u64, _: []u8, _: media.source.Control) !usize {
            return error.UnexpectedSourceRead;
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.seen, item.descriptor.ordinal);
            self.shapes[self.seen] = item.descriptor.coordinates;
            self.seen += 1;
        }
    };
    const a = std.testing.allocator;
    for ([_]u32{ 1000, 44100 }) |rate| {
        const samples = try a.alloc(f32, rate * 7 + 17);
        defer a.free(samples);
        for (samples, 0..) |*sample, i| sample.* = if (i % rate > rate * 7 / 10) 0 else 0.25;
        var fixture = Fixture{ .samples = samples, .rate = rate };
        var cache = @import("media_index_cache.zig").Cache{};
        defer cache.deinit();
        var source = media.source.Source{ .allocator = a, .identity = "pause-overlap", .storage = .{ .range = .{ .context = &fixture, .read_at = Fixture.sourceRead, .length = samples.len * 4, .immutable_binding = @splat(2) } } };
        const provider = Audio.Provider{ .context = &fixture, .samples = samples.len, .sample_rate = rate, .read = Fixture.read };
        var executor = Qualification{};
        var engine = executor.executor();
        engine.model.min_audio_ns = if (rate == 44100) 250 * std.time.ns_per_ms else 0;
        const request = Request{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = &.{} } }, .native_source = &source, .source_version = "v1", .policy = .{ .window_ns = std.time.ns_per_s, .overlap_ns = 100 * std.time.ns_per_ms, .audio_pause_ns = 50 * std.time.ns_per_ms } };
        var runner = try Runner.init(a, request, engine, .{}, .{ .context = &fixture, .accept = Fixture.accept });
        try runner.soundWindows(provider);
        const expected = fixture.shapes;
        const count = fixture.seen;
        fixture.seen = 0;
        for (0..count) |i| {
            var cursor: [85]u8 = undefined;
            var resumed = request;
            resumed.max_chunks = 1;
            resumed.index_cache = &cache;
            resumed.index_cache_admission = .{ .context = &fixture, .acquire = Fixture.acquire };
            if (i != 0) resumed.continuation = runner.summary.identity.cursor(i, &cursor);
            runner = try Runner.init(a, resumed, engine, .{}, .{ .context = &fixture, .accept = Fixture.accept });
            try runner.soundWindows(provider);
        }
        try std.testing.expectEqualDeep(expected[0..count], fixture.shapes[0..count]);
        try std.testing.expectEqual(@as(u64, samples.len), fixture.shapes[count - 1].end_sample.?);
    }
}

test "model aware media checkpoint ownership preserves tight PCM budgets for repairs and advancing pages" {
    const Cache = @import("media_index_cache.zig").Cache;
    const Plan = @import("media_audio_plan.zig");
    const Fixture = struct {
        header: [44]u8,
        controller: @import("../runtime/tier/memory.zig").AdmissionController = .{},
        seen: usize = 0,
        fn acquire(raw: *anyopaque, amount: usize) !@import("../runtime/tier/memory.zig").AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 64 * 1024 * 1024 }, .{ .host_scratch_bytes = amount }, false);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, _: media.source.Control) !usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const sample = std.mem.toBytes(@as(u32, @bitCast(@as(f32, 0.25))));
            for (out, 0..) |*byte, i| {
                const position = offset + i;
                byte.* = if (position < 44) self.header[@intCast(position)] else sample[@intCast((position - 44) % 4)];
            }
            return out.len;
        }
        fn accept(raw: *anyopaque, _: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.seen += 1;
        }
    };
    const a = std.testing.allocator;
    const tiny = try audio.wav.encodeInterleaved(a, &.{0.25}, 1, .{ .audio_format = 3, .sample_rate = 48000, .bits_per_sample = 32 });
    defer a.free(tiny);
    var fixture = Fixture{ .header = tiny[0..44].* };
    const data_bytes = 4096 * 48000 * 4;
    std.mem.writeInt(u32, fixture.header[4..8], data_bytes + 36, .little);
    std.mem.writeInt(u32, fixture.header[40..44], data_bytes, .little);
    var source = media.source.Source{ .allocator = a, .identity = "review-budget", .storage = .{ .range = .{ .context = &fixture, .read_at = Fixture.read, .length = data_bytes + 44, .immutable_binding = @splat(1) } }, .limits = .{ .max_read_bytes = 64 * 1024, .max_retained_bytes = 128 * 1024, .max_total_bytes = 8 * 1024 * 1024 } };
    var executor = Qualification{};
    const request = Request{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = &.{} } }, .native_source = &source, .source_version = "v1", .policy = .{ .window_ns = std.time.ns_per_s, .audio_pause_ns = 50 * std.time.ns_per_ms }, .max_chunks = 1, .max_working_bytes = 350000 };
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = a, .limit = request.max_working_bytes };
    var runner = try Runner.init(bounded.allocator(), request, executor.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
    const reference = try runner.run();
    try std.testing.expectEqual(@as(usize, 1), fixture.seen);
    const uncached_peak = bounded.peak;
    try std.testing.expectEqual(@as(usize, 0), bounded.live);
    var cache = Cache{};
    defer cache.deinit();
    var points: [4096]Plan.Point = undefined;
    for (&points, 0..) |*point, i| point.* = .{ .ordinal = i, .offset_ns = @as(i64, @intCast(i)) * std.time.ns_per_s };
    const key = Plan.key(&source, reference.identity.plan, 48000, 4096 * 48000).?;
    const admission = Cache.Admission{ .context = &fixture, .acquire = Fixture.acquire };
    cache.remember(a, key, .{ .audio_plan = .{ .points = &points } }, admission);
    for ([_]u64{ 0, 4095 }) |ordinal| {
        fixture.seen = 0;
        bounded = .{ .backing = a, .limit = request.max_working_bytes };
        var cached = request;
        cached.index_cache = &cache;
        cached.index_cache_admission = admission;
        var cursor: [85]u8 = undefined;
        if (ordinal != 0) cached.continuation = reference.identity.cursor(ordinal, &cursor);
        runner = try Runner.init(bounded.allocator(), cached, executor.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
        _ = try runner.run();
        try std.testing.expectEqual(@as(usize, 1), fixture.seen);
        try std.testing.expectEqual(@as(usize, 0), bounded.live);
        try std.testing.expect(!bounded.denied);
        try std.testing.expectEqual(uncached_peak, bounded.peak);
        std.debug.print("checkpoint budget={d} points=4096 ordinal={d} uncached_peak={d} cached_peak={d} emitted=1 denied=false\n", .{ request.max_working_bytes, ordinal, uncached_peak, bounded.peak });
    }
    try std.testing.expect(Cache.reclaim(&cache, Cache.max_bytes) > 0);
    try std.testing.expectEqual(@as(usize, 0), fixture.controller.snapshot().host_scratch_bytes);
}

test "model aware media incremental spacing and legacy repair backfill bound long-stream source reads" {
    const Plan = @import("media_audio_plan.zig");
    const Cache = @import("media_index_cache.zig").Cache;
    const Fixture = struct {
        header: [44]u8,
        bytes: usize = 0,
        reads: usize = 0,
        emitted: usize = 0,
        coordinates: ?planning.Coordinates = null,
        controller: @import("../runtime/tier/memory.zig").AdmissionController = .{},
        fn acquire(raw: *anyopaque, amount: usize) !@import("../runtime/tier/memory.zig").AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = Cache.max_bytes }, .{ .host_scratch_bytes = amount }, false);
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8, control: media.source.Control) !usize {
            try control.check();
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.bytes += out.len;
            self.reads += 1;
            const sample = std.mem.toBytes(@as(u32, @bitCast(@as(f32, 0.25))));
            for (out, 0..) |*byte, i| {
                const at = offset + i;
                byte.* = if (at < 44) self.header[@intCast(at)] else sample[@intCast((at - 44) % 4)];
            }
            return out.len;
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 37889), item.descriptor.ordinal);
            self.coordinates = item.descriptor.coordinates;
            self.emitted += 1;
        }
    };
    const a = std.heap.page_allocator;
    const windows = 100000;
    const rate = 1000;
    const target = 37889;
    const tiny = try audio.wav.encodeInterleaved(a, &.{0.25}, 1, .{ .audio_format = 3, .sample_rate = rate, .bits_per_sample = 32 });
    defer a.free(tiny);
    var fixture = Fixture{ .header = tiny[0..44].* };
    const data_bytes = windows * rate * 4;
    std.mem.writeInt(u32, fixture.header[4..8], data_bytes + 36, .little);
    std.mem.writeInt(u32, fixture.header[40..44], data_bytes, .little);
    var source = media.source.Source{ .allocator = a, .identity = "uniform-checkpoint-review", .storage = .{ .range = .{ .context = &fixture, .read_at = Fixture.read, .length = data_bytes + 44, .immutable_binding = @splat(4) } }, .limits = .{ .max_read_bytes = 64 * 1024, .max_retained_bytes = 128 * 1024, .max_total_bytes = 512 * 1024 * 1024 } };
    var executor = Qualification{};
    const request = Request{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = &.{} } }, .native_source = &source, .source_version = "v1", .policy = .{ .window_ns = std.time.ns_per_s, .audio_pause_ns = 50 * std.time.ns_per_ms }, .max_chunks = 1, .execute = false, .max_working_bytes = 8 * 1024 * 1024 };
    var runner = try Runner.init(a, request, executor.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
    const identity = runner.summary.identity;
    const key = Plan.key(&source, identity.plan, rate, windows * rate).?;
    // Reproduce an on-disk v1 directory after the former compactor aged out
    // early anchors. Its coordinates remain valid and must not be discarded.
    var legacy = std.ArrayList(Plan.Point).empty;
    defer legacy.deinit(a);
    for (0..windows + 1) |i| {
        if (legacy.items.len == Plan.max_points) {
            for (0..Plan.max_points / 2) |n| legacy.items[n] = legacy.items[n * 2];
            legacy.items.len /= 2;
        }
        try legacy.append(a, .{ .ordinal = i, .offset_ns = @as(i64, @intCast(i)) * std.time.ns_per_s });
    }
    var uniform = Plan.Builder{};
    defer uniform.deinit(a);
    for (0..windows + 1) |i| try uniform.append(a, .{ .ordinal = i, .offset_ns = @as(i64, @intCast(i)) * std.time.ns_per_s });
    try uniform.snapshot().validate();
    try std.testing.expect(uniform.points.items.len <= Plan.max_points);
    for (uniform.points.items[1..], uniform.points.items[0 .. uniform.points.items.len - 1]) |next, previous| try std.testing.expect(next.ordinal - previous.ordinal <= uniform.snapshot().stride);
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    var root_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&root_buffer, ".zig-cache/tmp/{s}", .{temp.sub_path});
    var directory_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const directory = try std.fmt.bufPrint(&directory_buffer, "{s}/.antfly-audio-plans", .{root});
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory);
    var file_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const file = try std.fmt.bufPrint(&file_buffer, "{s}/{x:0>2}.plan", .{ directory, key[0] });
    const encoded = try a.alloc(u8, 76 + legacy.items.len * 16);
    defer a.free(encoded);
    @memcpy(encoded[0..8], "AFAP0001");
    @memcpy(encoded[8..40], &key);
    std.mem.writeInt(u32, encoded[40..44], @intCast(legacy.items.len), .little);
    for (legacy.items, 0..) |point, i| {
        std.mem.writeInt(u64, encoded[44 + i * 16 ..][0..8], point.ordinal, .little);
        std.mem.writeInt(i64, encoded[52 + i * 16 ..][0..8], point.offset_ns, .little);
    }
    std.crypto.hash.sha2.Sha256.hash(encoded[0 .. encoded.len - 32], encoded[encoded.len - 32 ..][0..32], .{});
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = file, .data = encoded });
    var coordinates: [3]planning.Coordinates = undefined;
    var bytes: [3]usize = undefined;
    for (0..3) |mode| {
        fixture.bytes = 0;
        fixture.reads = 0;
        fixture.emitted = 0;
        {
            // Mode 1 recreates both owners and relies only on the improved
            // durable directory written while repairing the legacy gap.
            var cache = Cache{};
            defer cache.deinit();
            var store = Plan.Store{};
            const context = Plan.Store.Context{ .store = &store, .io = std.testing.io, .models_dir = root };
            if (mode == 2) cache.remember(a, key, .{ .audio_plan = uniform.snapshot() }, .{ .context = &fixture, .acquire = Fixture.acquire });
            var cursor: [85]u8 = undefined;
            var repair = request;
            repair.continuation = identity.cursor(target, &cursor);
            repair.index_cache = &cache;
            repair.index_cache_admission = .{ .context = &fixture, .acquire = Fixture.acquire };
            if (mode != 2) repair.audio_plan_store = context;
            runner = try Runner.init(a, repair, executor.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
            _ = try runner.run();
            try std.testing.expectEqual(@as(usize, 1), fixture.emitted);
            coordinates[mode] = fixture.coordinates.?;
            bytes[mode] = fixture.bytes;
            if (mode != 2) {
                const saved = try Plan.Store.load(context, a, key);
                defer saved.deinit(a);
                try std.testing.expectEqual(@as(u64, windows), saved.points[saved.points.len - 1].ordinal);
                try std.testing.expectEqual(@as(u64, target), saved.nearest(target).?.ordinal);
                try std.testing.expectEqual(@as(u64, 32), saved.stride);
            }
            std.debug.print("checkpoint spacing windows={d} target={d} mode={d} source_reads={d} source_bytes={d} emitted=1\n", .{ windows, target, mode, fixture.reads, fixture.bytes });
        }
        try std.testing.expectEqual(@as(usize, 0), fixture.controller.snapshot().host_scratch_bytes);
    }
    try std.testing.expectEqualDeep(coordinates[0], coordinates[1]);
    try std.testing.expectEqualDeep(coordinates[0], coordinates[2]);
    try std.testing.expectEqual(@as(usize, 151560044), bytes[0]);
    try std.testing.expectEqual(@as(usize, 4044), bytes[1]);
    try std.testing.expectEqual(@as(usize, 8044), bytes[2]);
}

test "model aware media speaker turns preserve hard model caps source clocks and paged identities" {
    const a = std.testing.allocator;
    const Fixture = struct {
        timeline: chunker.diarization.Timeline = .{},
        coordinates: [16]planning.Coordinates = undefined,
        count: usize = 0,
        prepared: usize = 0,
        analysis_count: usize = 0,
        first_analysis: i64 = 0,
        controller: @import("../runtime/tier/memory.zig").AdmissionController = .{},
        fn admission(raw: *anyopaque, bytes: usize) !@import("../runtime/tier/memory.zig").AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = @import("media_index_cache.zig").Cache.max_bytes }, .{ .host_scratch_bytes = bytes }, false);
        }
        fn ensure(raw: *anyopaque, _: std.mem.Allocator, start: i64, _: i64, turn: bool) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!turn) return;
            if (self.analysis_count == 0) self.first_analysis = start;
            self.analysis_count += 1;
        }
        fn prepare(raw: *anyopaque, _: std.mem.Allocator, _: @import("media_chunking_audio.zig").Provider, _: usize, _: [32]u8, _: []const u8, _: bool) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.prepared += 1;
        }
        fn boundary(raw: *anyopaque, start: i64, end: i64) !SpeakerTurn {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const stop = self.timeline.turnEnd(start, end);
            return .{ .end_ns = stop, .heard = self.timeline.heard(start, stop) };
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.coordinates[self.count] = item.descriptor.coordinates;
            self.count += 1;
        }
    };
    for ([_]u32{ 1000, 11025 }) |rate| {
        var fixture = Fixture{};
        var cache = @import("media_index_cache.zig").Cache{};
        defer cache.deinit();
        defer fixture.timeline.deinit(a);
        try fixture.timeline.append(a, .{ .start_ns = 0, .end_ns = @as(i64, @intCast(@as(u64, rate * 3 / 2) * std.time.ns_per_s / rate)), .speakers = 0b01 });
        try fixture.timeline.append(a, .{ .start_ns = @as(i64, @intCast(@as(u64, rate * 3 / 2) * std.time.ns_per_s / rate)), .end_ns = @as(i64, @intCast(@as(u64, rate * 9 / 2) * std.time.ns_per_s / rate)), .speakers = 0b10 });
        try fixture.timeline.append(a, .{ .start_ns = @as(i64, @intCast(@as(u64, rate * 9 / 2) * std.time.ns_per_s / rate)), .end_ns = 5000 * std.time.ns_per_ms });
        const samples = try a.alloc(f32, rate * 5);
        defer a.free(samples);
        @memset(samples, 0.2);
        const wav = try audio.wav.encodeInterleaved(a, samples, 1, .{ .audio_format = 3, .sample_rate = rate, .bits_per_sample = 32 });
        defer a.free(wav);
        var fake = Qualification{};
        var executor = fake.executor();
        executor.model.max_audio_ns = 2 * std.time.ns_per_s;
        var request = Request{ .input = .{ .binary = .{ .mime_type = "audio/wav", .data = wav } }, .execute = false, .audio_boundary = true, .policy = .{ .window_ns = 4 * std.time.ns_per_s, .audio_speaker_turns = true }, .speaker_analysis = .{ .context = &fixture, .prepare = Fixture.prepare, .ensure = Fixture.ensure, .boundary = Fixture.boundary, .recipe_id = "speaker-recipe1" } };
        request.index_cache = &cache;
        request.index_cache_admission = .{ .context = &fixture, .acquire = Fixture.admission };
        var runner = try Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
        const full = try runner.run();
        try std.testing.expect(full.complete);
        // The trailing pause is not a turn: it stays with the last speaker.
        try std.testing.expectEqual(@as(usize, 3), fixture.count);
        try std.testing.expectEqual(@as(u64, rate * 3 / 2), fixture.coordinates[0].end_sample.?);
        const hard_end = @as(u64, rate * 3 / 2 + rate * 2);
        try std.testing.expect(fixture.coordinates[1].end_sample.? <= hard_end and fixture.coordinates[1].end_sample.? >= hard_end - 1);
        try std.testing.expectEqual(@as(?u8, 0), if (fixture.coordinates[0].speaker) |id| id.index else null);
        try std.testing.expectEqual(@as(?u8, 1), if (fixture.coordinates[1].speaker) |id| id.index else null);
        try std.testing.expectEqual(@as(?u8, 1), if (fixture.coordinates[2].speaker) |id| id.index else null);
        try std.testing.expectEqual(@as(u8, 0b10), fixture.coordinates[2].speakers.?.bits);
        for (fixture.coordinates[0..fixture.count], 0..) |coordinates, i| {
            try std.testing.expect(coordinates.end_ns.? - coordinates.start_ns.? <= 2 * std.time.ns_per_s);
            if (i != 0) try std.testing.expectEqual(fixture.coordinates[i - 1].end_sample, coordinates.start_sample);
        }
        const expected = fixture.coordinates;
        fixture.count = 0;
        request.max_chunks = 2;
        runner = try Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
        const page = try runner.run();
        try std.testing.expect(!page.complete);
        var cursor: [85]u8 = undefined;
        request.continuation = page.identity.cursor(page.next_ordinal, &cursor);
        fixture.analysis_count = 0;
        fixture.count = 0;
        runner = try Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
        try std.testing.expect((try runner.run()).complete);
        try std.testing.expectEqual(@as(usize, 1), fixture.analysis_count);
        try std.testing.expectEqual(expected[2].start_ns.?, fixture.first_analysis);
        try std.testing.expectEqualDeep(expected[2], fixture.coordinates[0]);
        request.speaker_analysis.?.recipe_id = "speaker-recipe2";
        try std.testing.expectError(error.StaleChunkContinuation, Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept }));
        request.continuation = null;
        request.policy.audio_speaker_turns = false;
        request.speaker_analysis.?.boundary = null;
        request.speaker_analysis.?.recipe_id = null;
        const annotated = try Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
        request.speaker_analysis = null;
        const plain = try Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
        try std.testing.expectEqualSlices(u8, &annotated.summary.identity.plan, &plain.summary.identity.plan);
    }
}

test "model aware media incremental speaker reader closes before provider owner retires" {
    const a = std.testing.allocator;
    const Fixture = struct {
        prepared: bool = false,
        closed: bool = false,
        emitted: usize = 0,
        fn prepare(raw: *anyopaque, _: std.mem.Allocator, _: @import("media_chunking_audio.zig").Provider, _: usize, _: [32]u8, _: []const u8, _: bool) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.prepared = true;
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closed = true;
        }
        fn accept(raw: *anyopaque, _: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(self.prepared and !self.closed);
            self.emitted += 1;
        }
    };
    var fixture = Fixture{};
    var fake = Qualification{};
    const samples: [8]f32 = @splat(0.2);
    var pcm = @import("media_chunking_audio.zig").Pcm{ .pcm = .{ .samples = &samples, .sample_rate = 1000 } };
    var runner = try Runner.init(a, .{ .input = .{ .binary = .{ .data = "source", .mime_type = "audio/wav" } }, .execute = false, .policy = .{ .window_ns = 3 * std.time.ns_per_ms }, .speaker_analysis = .{ .context = &fixture, .prepare = Fixture.prepare, .close = Fixture.close } }, fake.executor(), .{}, .{ .context = &fixture, .accept = Fixture.accept });
    // Invoke the provider-owning scope directly: run()'s fallback defer must
    // not be what protects a track whose buffers retire when soundWindows returns.
    try runner.soundWindows(pcm.provider());
    try std.testing.expect(fixture.closed);
    try std.testing.expectEqual(@as(usize, 3), fixture.emitted);
}

test "model aware media inline audio continuations build exact seek indexes once and preserve PCM" {
    const Cache = @import("media_index_cache.zig").Cache;
    const memory = @import("../runtime/tier/memory.zig");
    const Capture = struct {
        pcm: std.ArrayList(f32) = .empty,
        starts: [128]usize = undefined,
        ends: [128]usize = undefined,
        coordinates: [128]planning.Coordinates = undefined,
        count: usize = 0,
        fn embed(raw: *anyopaque, a: std.mem.Allocator, payload: Payload) !Output {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.starts[self.count] = self.pcm.items.len;
            try self.pcm.appendSlice(a, payload.pcm.samples);
            self.ends[self.count] = self.pcm.items.len;
            return Qualification.embed(raw, a, payload);
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.coordinates[self.count] = item.descriptor.coordinates;
            self.count += 1;
        }
        fn executor(self: *@This()) Executor {
            return .{ .context = self, .count_text = Qualification.count, .embed = embed, .model = .{ .planning_identity = "inline-seek-test", .context_tokens = 8192 } };
        }
    };
    const Admission = struct {
        controller: memory.AdmissionController = .{},
        fn acquire(raw: *anyopaque, bytes: usize) !memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = Cache.max_bytes }, .{ .host_scratch_bytes = bytes }, false);
        }
    };
    const a = std.testing.allocator;
    for ([_][]const u8{ "tone.mp3", "codec-corpus/tone-stereo.flac", "codec-corpus/tone-stereo.opus", "codec-corpus/tone-stereo.ogg", "codec-corpus/tone-stereo.mp4", "codec-corpus/owned-he-aac-48000-mono.m4a" }) |name| {
        const path = try std.fmt.allocPrint(a, "../../lib/audio/testdata/{s}", .{name});
        defer a.free(path);
        const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, a, .limited(1024 * 1024));
        defer a.free(bytes);
        const aac = std.mem.endsWith(u8, name, ".mp4") or std.mem.endsWith(u8, name, ".m4a");
        const seekable = std.mem.indexOf(u8, name, "he-aac") == null;
        const mime = if (aac) "audio/mp4" else if (std.mem.endsWith(u8, name, ".mp3")) "audio/mpeg" else if (std.mem.endsWith(u8, name, ".opus")) "audio/opus" else if (std.mem.endsWith(u8, name, ".ogg")) "audio/ogg" else "audio/flac";
        var baseline: Capture = .{};
        defer baseline.pcm.deinit(a);
        var request = Request{ .input = .{ .binary = .{ .mime_type = mime, .data = bytes } }, .policy = .{ .window_ns = 100 * std.time.ns_per_ms, .step_ns = 100 * std.time.ns_per_ms } };
        var runner = try Runner.init(a, request, baseline.executor(), .{}, .{ .context = &baseline, .accept = Capture.accept });
        const full = try runner.run();
        try std.testing.expect(baseline.count >= 3);
        var cache: Cache = .{};
        defer cache.deinit();
        var admission: Admission = .{};
        request.index_cache = &cache;
        request.index_cache_admission = .{ .context = &admission, .acquire = Admission.acquire };
        request.max_chunks = 1;
        const key = Cache.inlineAudioKey(full.identity.source, aac, request.limits.max_index_packets, request.max_working_bytes);
        var first: Capture = .{};
        defer first.pcm.deinit(a);
        runner = try Runner.init(a, request, first.executor(), .{}, .{ .context = &first, .accept = Capture.accept });
        _ = try runner.run();
        try std.testing.expect(cache.get(key) == null);
        var cursor: [85]u8 = undefined;
        for ([_]u64{ 1, 2, 0 }) |ordinal| {
            request.continuation = full.identity.cursor(ordinal, &cursor);
            var resumed: Capture = .{};
            defer resumed.pcm.deinit(a);
            runner = try Runner.init(a, request, resumed.executor(), .{}, .{ .context = &resumed, .accept = Capture.accept });
            _ = try runner.run();
            try std.testing.expectEqual(@as(usize, 1), resumed.count);
            try std.testing.expectEqualDeep(baseline.coordinates[ordinal], resumed.coordinates[0]);
            const expected = baseline.pcm.items[baseline.starts[ordinal]..baseline.ends[ordinal]];
            try std.testing.expectEqual(expected.len, resumed.pcm.items.len);
            for (expected, resumed.pcm.items) |left, right| try std.testing.expectApproxEqAbs(left, right, 0.00001);
            if (seekable) {
                const hit = cache.get(key).?;
                try std.testing.expect(if (aac) hit.data == .aac else hit.data == .audio);
                cache.release(hit);
            } else try std.testing.expect(cache.get(key) == null);
        }
        if (seekable) try std.testing.expect(Cache.reclaim(&cache, Cache.max_bytes) > 0);
        try std.testing.expectEqual(@as(usize, 0), admission.controller.snapshot().hostTotalBytes());
    }
}

fn concurrentChunkRequests(requests: [4]Request, ordinal: u64) !void {
    const Worker = struct {
        request: Request,
        ready: *std.atomic.Value(usize),
        go: *std.atomic.Value(bool),
        failure: ?anyerror = null,
        output: Qualification = .{},
        fn run(self: *@This()) void {
            _ = self.ready.fetchAdd(1, .release);
            while (!self.go.load(.acquire)) std.atomic.spinLoopHint();
            self.runInner() catch |err| {
                self.failure = err;
            };
        }
        fn runInner(self: *@This()) !void {
            var run_ = try Runner.init(std.testing.allocator, self.request, self.output.executor(), .{}, .{ .context = &self.output, .accept = Qualification.accept });
            _ = try run_.run();
        }
    };
    var ready: std.atomic.Value(usize) = .init(0);
    var go: std.atomic.Value(bool) = .init(false);
    var workers: [4]Worker = undefined;
    var threads: [4]std.Thread = undefined;
    var active: usize = 0;
    defer {
        go.store(true, .release);
        for (threads[0..active]) |thread| thread.join();
    }
    for (&workers, &threads, requests) |*worker, *thread, request| {
        worker.* = .{ .request = request, .ready = &ready, .go = &go };
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
        active += 1;
    }
    while (ready.load(.acquire) < workers.len) std.atomic.spinLoopHint();
    go.store(true, .release);
    for (threads) |thread| thread.join();
    active = 0;
    for (&workers) |*worker| {
        if (worker.failure) |err| return err;
        try std.testing.expectEqual(@as(usize, 1), worker.output.seen);
        try std.testing.expectEqual(ordinal, worker.output.ordinals[0]);
    }
}

test "model aware media concurrent runners share the physical source and its read budget" {
    const Provider = struct {
        const bytes = @embedFile("../testdata/video/closed.mp4");
        busy: std.atomic.Value(bool) = .init(false),
        calls: usize = 0,
        fn read(raw: *anyopaque, offset: u64, out: []u8, _: media.source.Control) !usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.busy.swap(true, .acquire)) return error.ConcurrentProviderCall;
            defer self.busy.store(false, .release);
            self.calls += 1;
            @memcpy(out, bytes[@intCast(offset)..][0..out.len]);
            return out.len;
        }
    };
    var provider = Provider{};
    var source = media.source.Source{ .allocator = std.testing.allocator, .identity = "closed", .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = Provider.bytes.len } } };
    const request = Request{ .input = .{ .binary = .{ .mime_type = "video/mp4", .data = &.{} } }, .source_version = "v1", .native_source = &source, .max_chunks = 1 };
    try concurrentChunkRequests(@splat(request), 0);
    try std.testing.expect(provider.calls > 0);
    try std.testing.expectEqual(provider.calls, source.reads);
    try std.testing.expectEqual(0, source.retained_bytes);
    source.limits.max_reads = source.reads;
    var output = Qualification{};
    var runner = try Runner.init(std.testing.allocator, request, output.executor(), .{}, .{ .context = &output, .accept = Qualification.accept });
    try std.testing.expectError(error.ResourceLimitExceeded, runner.run());
    try std.testing.expectEqual(provider.calls, source.reads);
}

test "model aware media concurrent inline continuations construct one admitted codec index" {
    const Cache = @import("media_index_cache.zig").Cache;
    const memory = @import("../runtime/tier/memory.zig");
    const a = std.testing.allocator;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, "../../lib/audio/testdata/tone.mp3", a, .limited(1024 * 1024));
    defer a.free(bytes);
    const Admission = struct {
        controller: memory.AdmissionController = .{},
        fn acquire(raw: *anyopaque, size: usize) !memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = Cache.max_bytes }, .{ .host_scratch_bytes = size }, false);
        }
    };
    var admission: Admission = .{};
    var cache: Cache = .{};
    defer cache.deinit();
    var request = Request{ .input = .{ .binary = .{ .mime_type = "audio/mpeg", .data = bytes } }, .policy = .{ .window_ns = 100 * std.time.ns_per_ms, .step_ns = 100 * std.time.ns_per_ms }, .max_chunks = 1, .index_cache = &cache, .index_cache_admission = .{ .context = &admission, .acquire = Admission.acquire } };
    var first: Qualification = .{};
    var runner = try Runner.init(a, request, first.executor(), .{}, .{ .context = &first, .accept = Qualification.accept });
    const result = try runner.run();
    var cursor: [85]u8 = undefined;
    request.continuation = result.identity.cursor(result.next_ordinal, &cursor);
    try concurrentChunkRequests(@splat(request), result.next_ordinal);
    try std.testing.expectEqual(@as(u64, 1), cache.audio_builds.load(.monotonic));
    try std.testing.expect(Cache.reclaim(&cache, Cache.max_bytes) > 0);
    try std.testing.expectEqual(@as(usize, 0), admission.controller.snapshot().hostTotalBytes());
}

test "model aware media range MPEG-TS incrementally normalizes split access units" {
    const Sample = struct {
        const bytes = @embedFile("../testdata/video/closed-split.ts");
        fn read(_: *anyopaque, offset: u64, dest: []u8, _: media.source.Control) !usize {
            try std.testing.expect(dest.len <= 377);
            const n = @min(dest.len, bytes.len - offset);
            @memcpy(dest[0..n], bytes[@intCast(offset)..][0..n]);
            return n;
        }
    };
    const a = std.testing.allocator;
    var unused: u8 = 0;
    var source = media.source.Source{ .allocator = a, .identity = "split-ts", .storage = .{ .range = .{ .context = &unused, .length = Sample.bytes.len, .read_at = Sample.read } }, .limits = .{ .max_read_bytes = 377 } };
    var result = Qualification{};
    var request = Request{ .input = .{ .binary = .{ .mime_type = "video/mp2t", .data = &.{} } }, .native_source = &source, .source_version = "v1", .max_chunks = 1 };
    var runner = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectEqual(@as(usize, 1), (try runner.run()).emitted);
    request.limits.max_index_packets = 1;
    runner = try Runner.init(a, request, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    try std.testing.expectError(error.ResourceLimitExceeded, runner.run());
}

test "model aware media MP4 edits select exact packets through cold and cached owners" {
    const a = std.testing.allocator;
    const bytes = @embedFile("../testdata/video/codecs/hevc-hvc1.mp4");
    var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = bytes }, .identity = "edited" };
    var packet = try @import("embedding_gemma2_video.zig").PacketInput.init(a, &source, bytes);
    defer packet.deinit();
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 64 * 1024 * 1024 } };
    const selected = packet.reader.packets[1];
    packet.reader.track.edit = .{ .source_start = selected.pts, .source_duration = selected.duration };
    const owners = @import("media_chunking_video.zig");
    var owner = try owners.Owner.init(a, &packet.reader, &pool, .{});
    defer owner.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const snapshot = try owners.Snapshot.copy(arena.allocator(), &owner);
    var cached = try owners.Owner.fromSnapshot(a, &packet.reader, &pool, .{}, &snapshot);
    defer cached.deinit();
    for ([_]*owners.Owner{ &owner, &cached }) |plan| {
        const ns = try plan.durationNs();
        try std.testing.expectEqual(@divFloor(@as(i64, selected.duration) * std.time.ns_per_s + packet.reader.track.timescale - 1, packet.reader.track.timescale), ns);
        const policy = video.sampling.TimestampPolicy{ .end_ns = ns, .hold = true };
        var window = try plan.prepare(policy);
        defer window.deinit();
        try window.bind(policy, &pool);
        try std.testing.expectEqualSlices(usize, &.{1 - window.packet_base}, window.selection.?.selected);
    }
}

test "model aware media admits sparse HEVC and MJPEG windows by selected dependency runs" {
    const a = std.testing.allocator;
    inline for (.{ "codecs/hevc-hvc1.mp4", "mjpeg.mov" }) |name| {
        var pool = media.admission.Pool{ .limits = .{ .host_bytes = 8 * 1024 * 1024 } };
        defer std.debug.assert(pool.snapshot().host_bytes == 0);
        var source = media.source.Source{ .allocator = a, .identity = name, .storage = .{ .borrowed = @embedFile("../testdata/video/" ++ name) } };
        var original = try media.mp4.Reader.init(a, &source, video.mp4_coded.limits);
        defer original.deinit();
        var reader = original;
        reader.track.timescale = 1;
        reader.track.edit = .{};
        reader.track.hevc_sync_validated = true;
        var packets: [40]media.mp4.Packet = undefined;
        for (&packets, 0..) |*packet, i| {
            packet.* = original.packets[0];
            packet.sync = true;
            packet.pts = @intCast(i);
            packet.duration = 1;
        }
        reader.packets = &packets;
        var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &pool, .{ .max_dependency_packets = 2, .max_coded_window_bytes = 2 * @as(usize, packets[0].size) });
        defer owner.deinit();
        const policy = video.sampling.TimestampPolicy{ .max_frames = 2, .end_ns = 40 * std.time.ns_per_s };
        var window = try owner.prepare(policy);
        defer window.deinit();
        try window.bind(policy, &pool);
        try std.testing.expectEqual(@as(usize, 2), window.coded.reader.packets.len);
        try std.testing.expectEqual(@as(usize, 39), window.selection.?.projection_keys[1].picture);
    }
}

test "model aware media preserves a resumed AVC hold as a repeated output slot" {
    const a = std.testing.allocator;
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 8 * 1024 * 1024 } };
    var source = media.source.Source{ .allocator = a, .identity = "held", .storage = .{ .borrowed = @embedFile("../testdata/video/closed.mp4") } };
    var original = try media.mp4.Reader.init(a, &source, .{});
    defer original.deinit();
    var reader = original;
    reader.track.timescale = 1;
    reader.track.edit = .{};
    var packets = [_]media.mp4.Packet{ original.packets[0], original.packets[0] };
    packets[0].pts = 0;
    packets[0].duration = 4;
    packets[1].pts = 1;
    packets[1].duration = 1;
    reader.packets = &packets;
    var owner = try @import("media_chunking_video.zig").Owner.init(a, &reader, &pool, .{ .max_dependency_packets = 2 });
    defer owner.deinit();
    const policy = video.sampling.TimestampPolicy{ .end_ns = 3 * std.time.ns_per_s, .step_ns = std.time.ns_per_s, .hold = true };
    var window = try owner.prepare(policy);
    defer window.deinit();
    try window.bind(policy, &pool);
    const ids = window.selection.?.selected;
    try std.testing.expectEqualSlices(usize, &.{ 0, 1, 0 }, ids);
    const Frames = struct {
        fn accept(raw: *anyopaque, slot: usize, _: *const video.h264.Frame) !void {
            const seen: *[3]bool = @ptrCast(@alignCast(raw));
            try std.testing.expect(!seen[slot]);
            seen[slot] = true;
        }
    };
    var seen: [3]bool = @splat(false);
    const stats = try video.h264.decodeSelected(a, &window.coded.reader, ids, .{ .max_dependency_packets = 2 }, &seen, Frames.accept);
    try std.testing.expectEqual(@as(usize, 2), stats.decoded_packets);
    try std.testing.expectEqualSlices(bool, &.{ true, true, true }, &seen);
}

test "model aware media video admission can reclaim optional audio geometry" {
    const a = std.testing.allocator;
    var pool = media.admission.Pool{ .limits = .{ .host_bytes = 128 } };
    var memory = media.admission.TrackedAllocator{ .backing = a, .reservation = try pool.acquire(.{}), .limit = 128 };
    defer memory.reservation.deinit();
    var builder = media.webm_audio.DirectoryBuilder{ .allocator = memory.allocator(), .limits = .{} };
    defer builder.deinit();
    try builder.packets.ensureTotalCapacityPrecise(builder.allocator, 2);
    pool.setReclaimer(.{ .callback = .{ .context = &builder, .release = Runner.reclaimVideoAudio }, .bytes = memory.live });
    defer pool.setReclaimer(null);
    var video_window = try pool.acquire(.{ .host_bytes = 1 });
    defer video_window.deinit();
    try video_window.resize(.{ .host_bytes = 128 });
    try std.testing.expectEqual(@as(usize, 0), memory.live);
    try std.testing.expectError(error.SharedAudioDirectoryReclaimed, builder.borrowDirectory());
}

test "model aware media fails a partial video request on an audio source version mismatch" {
    const a = std.testing.allocator;
    const Fixture = struct {
        fn read(_: *anyopaque, _: u64, _: []u8, _: media.source.Control) !usize {
            return error.SourceVersionChanged;
        }
    };
    var marker: u8 = 0;
    var source = media.source.Source{
        .allocator = a,
        .identity = "pinned-webm",
        .storage = .{ .range = .{ .context = &marker, .read_at = Fixture.read, .length = 4 } },
    };
    var result = Qualification{};
    var runner = try Runner.init(a, .{
        .input = .{ .binary = .{ .mime_type = "video/webm", .data = &.{} } },
        .allow_partial = true,
    }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
    var owner = Runner.VideoAudio{ .source = &source };
    runner.video_audio = &owner;
    defer runner.finishVideoAudio(&owner);
    try std.testing.expectError(error.SourceVersionChanged, runner.prepareVideoAudio());
    try std.testing.expect(runner.audio_failure == null);

    owner.range_webm = true;
    try std.testing.expectError(error.SourceVersionChanged, runner.prepareVideoAudio());
    try std.testing.expect(runner.audio_failure == null);
}

test "model aware media builds WebM audio independently and budgets optional speakers separately" {
    const codecs = @import("inference_audio");
    const a = std.testing.allocator;
    const encoded = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, "../../lib/audio/testdata/codec-corpus/tone-stereo.opus", a, .limited(1024 * 1024));
    defer a.free(encoded);
    var ogg = try codecs.ogg.parsePacketsAlloc(a, encoded);
    defer ogg.deinit();
    const packets = try a.alloc([]const u8, ogg.packets.len - 2);
    defer a.free(packets);
    for (packets, ogg.packets[2..]) |*out, packet| out.* = packet.bytes;
    const webm = try codecs.webm.buildOpusTestFileAlloc(a, ogg.packets[0].bytes, packets);
    defer a.free(webm);
    const Provider = struct {
        bytes: []const u8,

        fn read(raw: *anyopaque, offset: u64, out: []u8, _: media.source.Control) !usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
            return out.len;
        }
    };
    var provider = Provider{ .bytes = webm };
    var source = media.source.Source{
        .allocator = a,
        .identity = "cold-audio",
        .storage = .{ .range = .{ .context = &provider, .read_at = Provider.read, .length = webm.len } },
    };
    const Speaker = struct {
        fn unexpectedOutput(_: *anyopaque, _: std.mem.Allocator, _: Payload, _: planning.Descriptor, _: ?EmbeddingContext, _: ?Output, _: ?anyerror, _: bool) ![]const output_types.Result {
            return error.UnexpectedOutput;
        }

        fn prepare(_: *anyopaque, _: std.mem.Allocator, _: @import("media_chunking_audio.zig").Provider, _: usize, _: [32]u8, _: []const u8, _: bool) !void {
            return error.OptionalAudioBudgetExceeded;
        }
    };
    const targets = [_]output_types.Target{
        .{ .name = "boundary", .kind = .embedding, .model = "video", .execute = false },
        .{ .name = "text", .kind = .transcribe, .model = "asr", .required = true },
        .{ .name = "speakers", .kind = .diarize, .model = "speaker", .required = false },
    };
    for ([_]bool{ true, false }) |partial| {
        var result = Qualification{};
        var runner = try Runner.init(a, .{
            .input = .{ .binary = .{ .mime_type = "video/webm", .data = &.{} } },
            .allow_partial = partial,
            .outputs = .{ .boundary_model = "boundary", .targets = &targets },
            .audio_output_targets = 0b110,
            .output_executor = .{ .context = &provider, .execute = Speaker.unexpectedOutput },
            .speaker_analysis = .{ .context = &provider, .prepare = Speaker.prepare },
        }, result.executor(), .{}, .{ .context = &result, .accept = Qualification.accept });
        var memory = media.admission.TrackedAllocator{ .backing = a, .reservation = try runner.pool.acquire(.{}), .limit = runner.request.max_working_bytes };
        defer memory.reservation.deinit();
        var builder = media.webm_audio.DirectoryBuilder{ .allocator = memory.allocator(), .limits = .{} };
        defer builder.deinit();
        var owner = Runner.VideoAudio{ .source = &source, .range_webm = true };
        if (!partial) {
            try std.testing.expect(Runner.reclaimVideoAudio(&builder));
            owner.observed = .{ .builder = &builder, .memory = &memory };
        }
        runner.video_audio = &owner;
        defer runner.finishVideoAudio(&owner);
        try runner.prepareVideoAudio();
        try std.testing.expect(runner.audio_failure == null);
        try std.testing.expect(runner.audio_provider.?.samples > 0);
        try std.testing.expectEqual(error.OptionalAudioBudgetExceeded, runner.video_speaker_failure.?);
        try std.testing.expectEqual(partial, owner.track.?.seek_reader.source.?.optional_range);
        if (!partial) try std.testing.expect(owner.speaker_reader.?.source.?.optional_range);
    }
    try std.testing.expect(source.reads > 0);
}

test "model aware media video model windows close at soundtrack speaker turns" {
    const a = std.testing.allocator;
    const Fixture = struct {
        timeline: chunker.diarization.Timeline = .{},
        coordinates: [16]planning.Coordinates = undefined,
        count: usize = 0,
        analyzed_through: i64 = 0,
        fn prepare(_: *anyopaque, _: std.mem.Allocator, _: @import("media_chunking_audio.zig").Provider, _: usize, _: [32]u8, _: []const u8, _: bool) !void {}
        fn ensureVideo(raw: *anyopaque, window: VideoSpeakerWindow, _: ?@import("media_chunking_audio.zig").Provider, _: *VideoSpeakerResult) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.analyzed_through = @max(self.analyzed_through, window.end);
        }
        fn boundary(raw: *anyopaque, start: i64, end: i64) !SpeakerTurn {
            const self: *@This() = @ptrCast(@alignCast(raw));
            // Turns are only known where the soundtrack was analyzed.
            try std.testing.expect(end <= self.analyzed_through);
            const stop = self.timeline.turnEnd(start, end);
            return .{ .end_ns = stop, .heard = self.timeline.heard(start, stop) };
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.coordinates[self.count] = item.descriptor.coordinates;
            self.count += 1;
        }
    };
    const bytes = @embedFile("../testdata/video/codecs/hevc-aac.mp4");
    // Four seconds of video, at most 32 pictures per window.
    const step = 200 * std.time.ns_per_ms;
    var fake = Qualification{};
    var executor = fake.executor();
    executor.model.max_frames = 32;
    executor.model.context_tokens = 1_000_000;
    // Fixed placement first, for the source's playback end.
    var fixed = Fixture{};
    var plain = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "video/mp4", .data = bytes } }, .execute = false, .policy = .{ .window_ns = 60 * std.time.ns_per_s, .step_ns = step } }, executor, .{}, .{ .context = &fixed, .accept = Fixture.accept });
    try std.testing.expect((try plain.run()).complete);
    try std.testing.expectEqual(@as(usize, 1), fixed.count);
    const end = fixed.coordinates[0].end_ns.?;
    try std.testing.expect(end > 4 * step);

    var fixture = Fixture{};
    defer fixture.timeline.deinit(a);
    // Speaker 0, a turn too close to the start to cut (carried), then
    // speaker 1 from the middle on.
    const middle = @divFloor(end, 2);
    try fixture.timeline.append(a, .{ .start_ns = 0, .end_ns = 100 * std.time.ns_per_ms, .speakers = 0b100 });
    try fixture.timeline.append(a, .{ .start_ns = 100 * std.time.ns_per_ms, .end_ns = middle, .speakers = 0b01 });
    try fixture.timeline.append(a, .{ .start_ns = middle, .end_ns = end, .speakers = 0b10 });
    const request = Request{
        .input = .{ .binary = .{ .mime_type = "video/mp4", .data = bytes } },
        .execute = false,
        .needs_audio = true,
        .policy = .{ .window_ns = 60 * std.time.ns_per_s, .step_ns = step, .audio_speaker_turns = true },
        .speaker_analysis = .{ .context = &fixture, .prepare = Fixture.prepare, .prepare_video = Fixture.prepare, .ensure_video = Fixture.ensureVideo, .boundary = Fixture.boundary, .recipe_id = "speaker-recipe1" },
    };
    var runner = try Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expectEqual(@as(usize, 2), fixture.count);
    const first = fixture.coordinates[0];
    try std.testing.expectEqual(@as(i64, 0), first.start_ns.?);
    try std.testing.expectEqual(middle, first.end_ns.?);
    // The carried turn leaves the first window with no single speaker.
    try std.testing.expect(first.speaker == null);
    try std.testing.expectEqual(@as(u8, 0b101), first.speakers.?.bits);
    try std.testing.expectEqual(@as(u32, @intCast(@divFloor(middle - 1, step) + 1)), first.picture_count.?);
    const second = fixture.coordinates[1];
    try std.testing.expectEqual(middle, second.start_ns.?);
    try std.testing.expectEqual(end, second.end_ns.?);
    try std.testing.expectEqual(@as(?u8, 1), if (second.speaker) |id| id.index else null);

    // Video-model turns need the soundtrack and a video speaker analysis.
    var no_audio = request;
    no_audio.needs_audio = false;
    try std.testing.expectError(error.InvalidChunkPolicy, Runner.init(a, no_audio, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept }));
}

test "model aware media video windows close at shot boundaries" {
    const a = std.testing.allocator;
    const Fixture = struct {
        cuts: []const i64 = &.{},
        coordinates: [16]planning.Coordinates = undefined,
        count: usize = 0,
        asked: usize = 0,
        fn cut(raw: *anyopaque, encoded: []const u8, from: i64, before: i64) !?i64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(encoded.len != 0);
            self.asked += 1;
            for (self.cuts) |value| if (value >= from and value < before) return value;
            return null;
        }
        fn accept(raw: *anyopaque, item: Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.coordinates[self.count] = item.descriptor.coordinates;
            self.count += 1;
        }
    };
    const bytes = @embedFile("../testdata/video/codecs/hevc-aac.mp4");
    const step = 200 * std.time.ns_per_ms;
    var fake = Qualification{};
    var executor = fake.executor();
    executor.model.max_frames = 32;
    executor.model.context_tokens = 1_000_000;
    // Fixed placement first, for the source's playback end.
    var fixed = Fixture{};
    var plain = try Runner.init(a, .{ .input = .{ .binary = .{ .mime_type = "video/mp4", .data = bytes } }, .execute = false, .policy = .{ .window_ns = 60 * std.time.ns_per_s, .step_ns = step } }, executor, .{}, .{ .context = &fixed, .accept = Fixture.accept });
    try std.testing.expect((try plain.run()).complete);
    try std.testing.expectEqual(@as(usize, 1), fixed.count);
    const end = fixed.coordinates[0].end_ns.?;
    try std.testing.expect(end > 4 * step);

    // A cut inside the minimum window (one picture step) is passed over;
    // the one in the middle closes the first window.
    const middle = @divFloor(end, 2);
    var fixture = Fixture{ .cuts = &.{ 100 * std.time.ns_per_ms, middle } };
    const request = Request{
        .input = .{ .binary = .{ .mime_type = "video/mp4", .data = bytes } },
        .execute = false,
        .policy = .{ .window_ns = 60 * std.time.ns_per_s, .step_ns = step, .video_shot_cuts = true },
        .shot_analysis = .{ .context = &fixture, .cut = Fixture.cut, .recipe_id = "shot-recipe1" },
    };
    var runner = try Runner.init(a, request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
    try std.testing.expect((try runner.run()).complete);
    try std.testing.expectEqual(@as(usize, 2), fixture.count);
    try std.testing.expect(fixture.asked >= 2);
    const first = fixture.coordinates[0];
    try std.testing.expectEqual(@as(i64, 0), first.start_ns.?);
    try std.testing.expectEqual(middle, first.end_ns.?);
    try std.testing.expectEqual(@as(u32, @intCast(@divFloor(middle - 1, step) + 1)), first.picture_count.?);
    // Shot placement names no speakers.
    try std.testing.expect(first.speakers == null);
    const second = fixture.coordinates[1];
    try std.testing.expectEqual(middle, second.start_ns.?);
    try std.testing.expectEqual(end, second.end_ns.?);

    // The shot model participates in plan identity.
    var other_recipe = request;
    other_recipe.shot_analysis.?.recipe_id = "shot-recipe2";
    var other = try Runner.init(a, other_recipe, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept });
    try std.testing.expect(!std.mem.eql(u8, &runner.summary.identity.plan, &other.summary.identity.plan));

    // Shot cuts need a shot analysis and a video source.
    var no_analysis = request;
    no_analysis.shot_analysis = null;
    try std.testing.expectError(error.InvalidChunkPolicy, Runner.init(a, no_analysis, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept }));
    var audio_request = request;
    audio_request.input = .{ .binary = .{ .mime_type = "audio/wav", .data = bytes } };
    try std.testing.expectError(error.InvalidChunkPolicy, Runner.init(a, audio_request, executor, .{}, .{ .context = &fixture, .accept = Fixture.accept }));
}
