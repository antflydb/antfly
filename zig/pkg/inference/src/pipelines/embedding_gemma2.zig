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

//! Ordered text/image/audio/video groups, one embedding per group.
const compute_provider = @import("../backends/compute_provider.zig");
const std = @import("std");
const platform = @import("antfly_platform");
const factory = @import("../architectures/session_factory.zig");
const encoder = @import("../architectures/embedding_gemma2.zig");
const projector = @import("../architectures/gemma4_projector.zig");
const Session = @import("../backends/session.zig").Session;
const RunPermit = @import("../backends/session.zig").RunPermit;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const media_admission = @import("antfly_media").admission;
const scoring = @import("antfly_decisions").scoring;
const plan_mod = @import("../plan/root.zig");

const Scheduler = @import("../runtime/embedding_scheduler.zig").Scheduler;
fn enterModel(session: Session, lock: ?*std.atomic.Mutex, control: Control, waiter: *Scheduler.Waiter) !void {
    try session.enterExecutionCohort(lock, control, waiter);
}
fn leaveModel(lock: ?*std.atomic.Mutex, waiter: *Scheduler.Waiter) void {
    if (waiter.owner != null) Scheduler.leave(waiter) else if (lock) |gate| gate.unlock();
}

const staged_runtime = @import("../execution/architecture_session.zig");
const StageLane = staged_runtime.StagedExecution;
const admitWithVisionCacheReclaim = staged_runtime.StagedAdmission.admitWithVisionCacheReclaim;
const admitSupplementReclaimingCaches = staged_runtime.StagedAdmission.admitSupplementReclaimingCaches;
const admitReclaimingVisionCache = staged_runtime.StagedAdmission.admitReclaimingVisionCache;
const admitReclaimingResources = staged_runtime.StagedAdmission.admitReclaimingResources;
const visionCacheCanRelieve = staged_runtime.StagedAdmission.visionCacheCanRelieve;
pub const admitHostPreprocess = staged_runtime.StagedAdmission.admitHostPreprocess;

fn collectStageCounters(timings: ?*MediaTimings, counters: StageLane.Counters) void {
    const dest = timings orelse return;
    dest.phase_reclaim_attempts += counters.phase_reclaim_attempts;
    dest.stage_retire_ns += counters.stage_retire_ns;
    dest.stage_rebind_ns += counters.stage_rebind_ns;
    dest.stage_copy_ns += counters.stage_copy_ns;
    dest.stage_copy_bytes += counters.stage_copy_bytes;
    dest.stage_yields += counters.stage_yields;
    dest.stage_acquisitions += counters.stage_acquisitions;
}

const videoPhaseAdmission = StageLane.phaseAdmissionEnabled;

fn queuedVideoRequest(request: @import("../backends/session.zig").RunRequest, retained_backend: usize) @import("../backends/session.zig").RunRequest {
    var queued = request;
    queued.batch = 1;
    queued.sequence = 1;
    queued.backend_input_bytes = 0;
    queued.workspace_bytes = retained_backend;
    queued.workspace_planned = true;
    return queued;
}

fn compositionRequest(request: @import("../backends/session.zig").RunRequest, retained: usize, rows: usize) !@import("../backends/session.zig").RunRequest {
    if (rows == 0 or rows > 4 * 8192) return error.EmbeddingInputTooLong;
    // Retained projections plus text lookup, composed output and one independent
    // handoff copy. No transformer layer or attention score matrix runs here.
    return queuedVideoRequest(request, try std.math.add(usize, retained, try std.math.mul(usize, rows, 3 * 512 * @sizeOf(f32))));
}
fn videoBackboneBounds(metal: bool, tokens: usize, legacy: usize) !ExecutionBounds {
    if (!metal) return executionBounds(true, tokens, 0, 0, 0, legacy);
    if (tokens == 0 or tokens > 8192) return error.EmbeddingInputTooLong;
    // Metal attention requires its bounded device operation; unsupported
    // capabilities report OperationUnavailable, without dense/host fallback.
    const activations = try std.math.mul(usize, tokens, 192 * 1024);
    return .{ .sequence = tokens, .host = @min(@as(usize, 512 * 1024 * 1024), 128 * 1024 * 1024 + activations), .workspace = 256 * 1024 * 1024 + activations };
}

pub const SampledVideo = struct { webm: ?@import("embedding_gemma2_video.zig").WebmInput = null, bytes: []const u8 = &.{}, reader: ?*const @import("antfly_media").mp4.Reader = null, selection: ?*const @import("embedding_gemma2_video.zig").ReaderSelection = null, sampling: @import("embedding_gemma2_video.zig").Sampling };
pub const Part = union(enum) { text: []const u8, image: []const u8, audio: @import("audio.zig").EncodedClip, pcm: @import("audio.zig").PcmAudio, video: []const u8, sampled_video: SampledVideo, raster: @import("antfly_image").BorrowedRasterAttachment };

/// Final response materialization; normalization already completed on device.
fn readNormalizedVector(cb: *const @import("../ops/ops.zig").ComputeBackend, a: std.mem.Allocator, pooled: @import("../ops/ops.zig").CT, dimensions: usize) ![]f32 {
    const vector = try cb.toFloat32(pooled, a);
    errdefer a.free(vector);
    if (vector.len != dimensions) return error.InvalidEmbeddingDimensions;
    var nonzero = false;
    for (vector) |value| {
        if (!std.math.isFinite(value)) return error.InvalidEmbeddingDecisionOutput;
        nonzero = nonzero or value != 0;
    }
    if (!nonzero) return error.InvalidEmbeddingDecisionOutput;
    return vector;
}

fn partBytes(part: Part) []const u8 {
    return switch (part) {
        .audio => |clip| clip.bytes,
        .raster => |raster| raster.bytes,
        .pcm => |pcm| std.mem.sliceAsBytes(pcm.samples),
        .sampled_video => |value| if (value.reader != null) &.{} else value.bytes,
        inline else => |bytes| bytes,
    };
}
pub const AdmittedVideos = @import("embedding_gemma2_video.zig").AdmittedVideos;
pub const ImageHeader = struct {
    bytes: []const u8,
    info: @import("image.zig").EncodedImageInfo,
};
pub const GroupMedia = struct {
    videos: AdmittedVideos = .{ .items = &.{} },
    image_headers: []?ImageHeader = &.{},
};
pub const Group = struct {
    media: ?*const GroupMedia = null,
    title: ?[]const u8 = null,
    content: []const Part,

    pub fn imageInfo(self: Group, index: usize) !@import("image.zig").EncodedImageInfo {
        const part = self.content[index];
        if (part == .raster) {
            try part.raster.validate();
            return .{ .width = part.raster.width, .height = part.raster.height };
        }
        if (self.media) |metadata| if (index < metadata.image_headers.len) {
            if (metadata.image_headers[index]) |header| {
                if (header.bytes.ptr == part.image.ptr and header.bytes.len == part.image.len) return header.info;
            }
        };
        return @import("image.zig").inspectEncodedForInference(part.image, null);
    }

    fn admittedVideos(self: Group) ?*const AdmittedVideos {
        const metadata = self.media orelse return null;
        return &metadata.videos;
    }

    pub fn encodedVideo(part: Part) ?SampledVideo {
        return switch (part) {
            .video => |bytes| .{ .bytes = bytes, .sampling = .reference },
            .sampled_video => |movie| if (movie.reader == null and movie.webm == null) movie else null,
            else => null,
        };
    }
    pub fn referenceVideo(part: Part) ?SampledVideo {
        const movie = encodedVideo(part) orelse return null;
        return if (movie.sampling == .reference and movie.selection == null) movie else null;
    }

    pub fn inspection(self: Group, movie: SampledVideo) ?*const @import("embedding_gemma2_video.zig").PixelInspection {
        const metadata = self.media orelse return null;
        return metadata.videos.find(movie.bytes, movie.sampling);
    }
};
pub const MediaTimings = struct {
    inspection_ns: u64 = 0,
    media_prepare_ns: u64 = 0,
    preprocess_ns: u64 = 0,
    gpu_frame_ns: u128 = 0,
    frame_submits: u64 = 0,
    frame_wait_ns: u128 = 0,
    vision_ns: u64 = 0,
    audio_ns: u64 = 0,
    pack_ns: u64 = 0,
    encoder_ns: u64 = 0,
    pool_readback_ns: u64 = 0,
    phase_reclaim_attempts: usize = 0,
    stage_retire_ns: u64 = 0,
    stage_rebind_ns: u64 = 0,
    stage_copy_ns: u64 = 0,
    stage_copy_bytes: usize = 0,
    stage_yields: usize = 0,
    stage_acquisitions: usize = 0,
    prepared_vision_attempts: usize = 0,
    vision_plan_fallbacks: usize = 0,
    resident_cohorts: usize = 0,
    host_cohorts: usize = 0,
    preparation_jobs: usize = 0,
    preparation_backpressure_retries: usize = 0,
    max_prepared_images: usize = 0,
    max_prepared_audio: usize = 0,
    download_bytes: ?u64 = null,
    readbacks: ?u64 = null,
    device_owned_peak_bytes: ?u64 = null,
};
pub const Options = struct {
    /// Borrowed original Pipeline lane; Stage acquires it after actual Model
    /// entry and releases it before every quota/cache/pause yield.
    execution_lane: ?*@import("../execution_control.zig").ExecutionLane = null,
    execution_lane_interactive: bool = false,
    video_prepared_frames: ?[]const @import("embedding_gemma2_video.zig").PreparedFrame = null,
    video_observer: ?@import("antfly_video").preparation.FrameObserver = null,
    video_coefficients: ?*const @import("antfly_video").preparation.CoefficientCache = null,
    video_inspection_scope: ?*@import("embedding_gemma2_video.zig").InspectionScope = null,
    video_cache_pins: ?*@import("embedding_gemma2_video.zig").CachePins = null,
    video_decoder: @import("antfly_video").decoding.Options = .{},
    video_ahead: ?*VideoAhead = null,
    video_prepared: ?VideoPreparedHook = null,
    /// Scoped to one admitted video row; never retained past preparation.
    video_encoded: ?*@import("embedding_gemma2_video.zig").Encoded = null,
    /// Request-owned storage allocated outside a recyclable embedding stage.
    video_composition: ?*VideoComposition = null,
    max_audio_decode_working_bytes: usize = 64 * 1024 * 1024,
    task_type: []const u8 = "RETRIEVAL_DOCUMENT",
    dimensions: usize = 768,
    /// Expanded input limit, including prompts, wrappers, and media tokens.
    max_tokens: usize = encoder.max_tokens,
    resident_images: bool = true,
    resident_audio: bool = true,
    /// At most one admitted CPU preparation wave ahead of accelerator work.
    prepare_ahead: bool = true,
    /// Optional caller-owned observation for synchronous offline profiling.
    /// GPU stages enqueue asynchronously; only final readback is synchronized.
    timings: ?*MediaTimings = null,
};
fn mediaNow() u64 {
    return @import("antfly_platform").time.monotonicNs();
}
fn residentImagesEnabled(cb: *const ComputeBackend, options: Options) bool {
    return options.resident_images and (cb.kind() == .metal or cb.kind() == .cuda) and cb.supportsCopyRows2D() and cb.vtable.allocUninitF32Shape != null and cb.vtable.sliceRows2D != null;
}
pub const ReaderSelection = @import("embedding_gemma2_video.zig").ReaderSelection;
pub const LiveStream = @import("embedding_gemma2_live_stream.zig").Stream;
pub const LiveStreamDelivery = @import("embedding_gemma2_live_stream.zig").Delivery;
pub const FrameCache = @import("embedding_gemma2_video.zig").FrameCache;
pub const VideoPreparedHook = struct {
    context: *anyopaque,
    ready: *const fn (*anyopaque) anyerror!void,
};
/// One request-owned preparation wave, independent of a model call's workspace.
/// The source/window and request pool outlive this owner; closing always joins
/// the producer before returning permits or allowing another decoder consumer.
pub const VideoAhead = struct {
    allocator: std.mem.Allocator,
    plan: @import("embedding_gemma2_video.zig").Plan,
    movie: SampledVideo,
    cache: ?*FrameCache,
    decoder: @import("antfly_video").decoding.Options,
    bounded: @import("../runtime/bounded_allocator.zig").BoundedAllocator,
    pool: media_admission.Pool,
    request_reservation: media_admission.Token,
    permit: @import("../backends/session.zig").RunPermit,
    guard: @import("../execution_control.zig").UninterruptibleGuard,
    pins: *@import("embedding_gemma2_video.zig").CachePins,
    inspection_scope: *@import("embedding_gemma2_video.zig").InspectionScope,
    inspection_allocator: *@import("../runtime/bounded_allocator.zig").BoundedAllocator,
    producer: ?*@import("embedding_gemma2_video.zig").Prefetch = null,
    released: bool = false,
    pub fn start(session: Session, movie: SampledVideo, control: Control, cache: ?*FrameCache, request_pool: *media_admission.Pool, decoder: @import("antfly_video").decoding.Options) !?*VideoAhead {
        try control.check();
        if (comptime @import("builtin").single_threaded or @import("builtin").cpu.arch.isWasm() or @import("builtin").os.tag == .freestanding) return null;
        var context = try factory.videoPreparationContext(session, false);
        const io = control.io orelse context.io orelse return null;
        const a = workspaceBackingAllocator(session.backend());
        const available = request_pool.limits.host_bytes -| request_pool.snapshot().host_bytes;
        const clip_owned_webm_decoder = if (movie.webm) |webm| webm.continuation != null and webm.reader.input.admission_pool == request_pool else false;
        const inspection_limit: usize = if (clip_owned_webm_decoder) 64 * 1024 * 1024 else 256 * 1024 * 1024;
        const host: usize = @intCast(@min(inspection_limit, available));
        if (host < 32 * 1024 * 1024) return null;
        const pins = try a.create(@import("embedding_gemma2_video.zig").CachePins);
        pins.* = .{ .cache = cache };
        errdefer {
            pins.deinit();
            a.destroy(pins);
        }

        const inspection_allocator = try a.create(@import("../runtime/bounded_allocator.zig").BoundedAllocator);
        errdefer a.destroy(inspection_allocator);
        inspection_allocator.* = .{ .backing = a, .limit = host };
        const inspection_scope = try a.create(@import("embedding_gemma2_video.zig").InspectionScope);
        errdefer a.destroy(inspection_scope);
        inspection_scope.* = .{ .allocator = inspection_allocator.allocator(), .limit = host };
        errdefer inspection_scope.deinit();
        var request_reservation = try request_pool.acquire(.{ .host_bytes = host });
        errdefer request_reservation.deinit();
        const plan = blk: {
            var preflight = try admitHostPreprocess(session, host, control);
            defer preflight.deinit();
            errdefer inspection_scope.deinit();
            const plan = try @import("embedding_gemma2_video.zig").inspectConfiguredPlan(inspection_allocator.allocator(), movie.bytes, movie.reader, control, .{ .sampling = movie.sampling, .selection = movie.selection, .webm = movie.webm, .decoder = decoder, .cache_pins = pins, .inspection_scope = inspection_scope }, session.backend() == .metal);
            try inspection_scope.retainPreflight(&preflight);
            break :blk plan;
        };
        // Reader-backed portable replay funds codec state from the clip pool.
        // The speculative window owns only preprocessing and Apple outputs.
        const runtime_host = if (clip_owned_webm_decoder)
            try std.math.add(usize, try plan.otherHostBytes(), plan.webm_apple_host_bytes)
        else
            try plan.hostBytes();
        try request_reservation.resize(.{ .host_bytes = try std.math.add(usize, runtime_host, inspection_scope.retainedBytes()) });
        inspection_allocator.limit = inspection_allocator.live;
        const device = if (session.backend() == .metal) try plan.deviceBytes() else 0;
        var permit = try session.admitRetainedMedia(runtime_host, device);
        errdefer permit.deinit();
        var guard = try control.enterUninterruptible(session.interruption());
        errdefer guard.deinit();
        if (plan.commands != 0) context = try factory.videoPreparationContext(session, true);
        const self = try a.create(VideoAhead);
        errdefer a.destroy(self);
        self.* = .{ .allocator = a, .plan = plan, .movie = movie, .cache = cache, .pins = pins, .inspection_scope = inspection_scope, .inspection_allocator = inspection_allocator, .decoder = decoder, .bounded = .{ .backing = a, .limit = runtime_host }, .pool = .{ .limits = .{ .host_bytes = runtime_host, .device_bytes = device, .commands = plan.commands } }, .request_reservation = request_reservation, .permit = permit, .guard = guard };
        self.producer = try @import("embedding_gemma2_video.zig").Prefetch.startConfigured(self.bounded.allocator(), io, context.device, movie.bytes, movie.reader, control, .{ .sampling = movie.sampling, .selection = movie.selection, .webm = movie.webm, .cache = cache, .pool = &self.pool, .decoder = decoder, .cache_pins = pins, .inspection_scope = inspection_scope, .coefficients = context.coefficients });
        return self;
    }
    pub fn matches(self: *const VideoAhead, movie: SampledVideo, decoder: @import("antfly_video").decoding.Options, session: Session, cache: ?*FrameCache) bool {
        return self.permit.session.ptr == session.ptr and self.permit.session.vtable == session.vtable and self.cache == cache and self.decoder.policy == decoder.policy and self.decoder.telemetry == decoder.telemetry and self.movie.reader == movie.reader and self.movie.selection == movie.selection and self.movie.bytes.len == movie.bytes.len and (movie.bytes.len == 0 or self.movie.bytes.ptr == movie.bytes.ptr) and std.meta.eql(self.movie.sampling, movie.sampling) and std.meta.eql(self.movie.webm, movie.webm);
    }
    pub fn release(self: *VideoAhead) void {
        if (self.released) return;
        if (self.producer) |producer| producer.deinit();
        self.producer = null;
        self.inspection_scope.deinit();
        std.debug.assert(self.inspection_allocator.live == 0);
        self.allocator.destroy(self.inspection_scope);
        self.allocator.destroy(self.inspection_allocator);
        self.pins.deinit();
        self.allocator.destroy(self.pins);
        std.debug.assert(self.bounded.live == 0);
        std.debug.assert(std.meta.eql(self.pool.snapshot(), media_admission.Resources{}));
        self.guard.deinit();
        self.request_reservation.deinit();
        self.permit.deinit();
        self.released = true;
    }
    pub fn abandon(self: *VideoAhead) void {
        self.release();
    }
    pub fn deinit(self: *VideoAhead) void {
        self.abandon();
        self.allocator.destroy(self);
    }
};
pub const Result = struct { vector: []f32, input_tokens: usize };

const CT = @import("../ops/ops.zig").CT;
const SoftTokens = struct { id: i64, embeddings: []f32, tokens: usize, tensor: ?CT = null, tensor_owned: bool = true };

/// Keep live workspace accounting independent of the platform allocator. On
/// macOS libc reuses large CPU buffers instead of remapping them per operation.
/// Other backends and platforms retain their existing allocation policy.
pub fn workspaceBackingAllocator(backend: @import("../backends/backends.zig").BackendType) std.mem.Allocator {
    if (comptime @import("builtin").os.tag == .macos and @import("builtin").link_libc) {
        if (backend == .native) return std.heap.c_allocator;
    }
    return std.heap.smp_allocator;
}

/// Embed a finite, presentation-complete HLS/DASH packet window. The caller
/// provides preroll/reorder context and ends windows at configuration epochs.
/// Model lock, admission, cancellation and CPU/Metal scheduling match embed().
pub fn embedLiveWindow(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, segments: []const @import("antfly_media").live_mp4.Segment, sampling: @import("antfly_video").sampling.TimestampPolicy, caption: ?[]const u8, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, pool: ?*@import("antfly_media").admission.Pool) !Result {
    try sampling.validate();
    const effective = control orelse Control{};
    const adapter = effective.imageWorkControl();
    const allocation = try LiveAllocation.create(workspaceBackingAllocator(session.backend()), session, effective);
    defer allocation.deinit();
    var window = @import("antfly_video").live_windows.join(allocation.allocator(), "live-model-window", segments, .{ .stream = .{ .admission_pool = pool, .control = .{ .context = adapter.context, .check_fn = adapter.check_fn } } }) catch |err| return allocation.failure(err);
    defer window.deinit();
    try allocation.trim();
    const parts = [_]Part{ .{ .sampled_video = .{ .reader = &window.reader, .sampling = .{ .timestamps = sampling } } }, .{ .text = caption orelse "" } };
    return embed(out, session, tokenizer, .{ .content = parts[0..if (caption != null) 2 else 1] }, options, lock, control) catch |err| return allocation.failure(err);
}

/// Independently retained live-window allocations. Admission grows before
/// allocation, recovers optional caches under pressure, and trims unused slack
/// before model execution and callback delivery. The hard ceiling still applies.
pub const LiveAllocation = struct {
    backing: std.mem.Allocator,
    control: Control,
    owner_permit: RunPermit,
    admitted: @import("../backends/admitted_allocator.zig").AdmittedAllocator,
    bounded: @import("../runtime/bounded_allocator.zig").BoundedAllocator,
    /// Backing storage must reclaim frees; public output allocators may be arenas.
    pub fn create(a: std.mem.Allocator, session: Session, control: Control) !*LiveAllocation {
        var permit = try admitHostPreprocess(session, @sizeOf(LiveAllocation), control);
        errdefer permit.deinit();
        const self = try a.create(LiveAllocation);
        self.* = .{ .backing = a, .control = control, .owner_permit = permit, .admitted = .{ .backing = a, .session = session, .trim_on_free = true }, .bounded = .{ .backing = undefined, .limit = 512 * 1024 * 1024 } };
        if (session.run_admission != null) {
            self.admitted.admission_context = self;
            self.admitted.admit = acquire;
        }
        self.bounded.backing = self.admitted.allocator();
        return self;
    }
    fn acquire(raw: *anyopaque, bytes: usize) !@import("../runtime/tier/memory.zig").AdmissionLease {
        const self: *LiveAllocation = @ptrCast(@alignCast(raw));
        return (try admitHostPreprocess(self.admitted.session.?, bytes, self.control)).lease orelse return error.ResourceLimitExceeded;
    }
    pub fn allocator(self: *LiveAllocation) std.mem.Allocator {
        return self.bounded.allocator();
    }
    pub fn trim(self: *LiveAllocation) !void {
        try self.admitted.trim();
    }
    pub fn failure(self: *LiveAllocation, err: anyerror) anyerror {
        return if (err == error.OutOfMemory) (if (self.bounded.denied) error.MemoryBudgetExceeded else self.admitted.admission_error orelse err) else err;
    }
    pub fn deinit(self: *LiveAllocation) void {
        std.debug.assert(self.bounded.live == 0);
        self.admitted.deinit();
        self.owner_permit.deinit();
        self.backing.destroy(self);
    }
};

pub const LiveResult = struct {
    result: ?Result,
    source_start_ns: i64,
    source_end_ns: i64,
    policy: @import("antfly_video").sampling.TimestampPolicy,
    ordinal: usize,
    epoch: usize,
    dash_timing: ?@import("antfly_media").hls.DashTiming,
    hls_timing: ?@import("antfly_media").live_mp4.HlsTiming,
};
/// Pump currently published units and embed one transactional live window.
/// Null means explicit reload is required unless the transport has ended.
/// Failed inference/commit preserves the coordinator's retry cursor.
pub fn embedNextLive(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, coordinator: *@import("antfly_video").live_coordinator.Coordinator, reader: anytype, caption: ?[]const u8, options: Options, lock: ?*std.atomic.Mutex, control: ?Control) !?LiveResult {
    return embedNextLiveCached(out, session, tokenizer, coordinator, reader, caption, options, lock, control, null);
}
/// Cache belongs to this immutable model session and outlives each joined producer.
pub fn embedNextLiveCached(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, coordinator: *@import("antfly_video").live_coordinator.Coordinator, reader: anytype, caption: ?[]const u8, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, cache: ?*FrameCache) !?LiveResult {
    const effective = control orelse Control{};
    try effective.check();
    if (cache) |owner| if (owner.session.ptr != session.ptr or owner.session.vtable != session.vtable) return error.InvalidVideoCacheSession;
    if (coordinator.options.window.stream.max_bytes > 64 * 1024 * 1024 or coordinator.options.window.max_packets > 8192) return error.ResourceLimitExceeded;
    const allocation = try LiveAllocation.create(workspaceBackingAllocator(session.backend()), session, effective);
    defer allocation.deinit();
    const adapter = effective.imageWorkControl();
    const old_control = coordinator.options.window.stream.control;
    coordinator.options.window.stream.control = .{ .context = adapter.context, .check_fn = adapter.check_fn };
    defer coordinator.options.window.stream.control = old_control;
    var prepared = (coordinator.pullAlloc(reader, allocation.allocator()) catch |err| return allocation.failure(err)) orelse return null;
    defer prepared.deinit();
    try allocation.trim();
    const result = embedPreparedLiveCached(out, session, tokenizer, coordinator, &prepared, caption, options, lock, control, cache) catch |err| return allocation.failure(err);
    errdefer if (result.result) |value| out.free(value.vector);
    try coordinator.commit(&prepared);
    return result;
}
/// Live model decoder state owns admitted allocations across immutable snapshots.
/// A retained GOP can grow without rebuilding its DPB/VideoToolbox session.
/// Eviction or an epoch transition resets references before rebinding the reader.
pub const LiveDecoder = struct {
    allocation: *LiveAllocation,
    reader: @import("antfly_media").mp4.Reader = undefined,
    continuation: @import("embedding_gemma2_video.zig").DecoderContinuation,
    window: ?@import("antfly_video").live_windows.Window = null,
    registry: ?*@import("antfly_video").h264_dynamic.Session = null,
    epoch: ?usize = null,
    generation: usize = 0,
    packet_base: usize = 0,
    packets: usize = 0,
    pub fn create(session: Session, control: Control) !*LiveDecoder {
        const allocation = try LiveAllocation.create(workspaceBackingAllocator(session.backend()), session, control);
        errdefer allocation.deinit();
        const self = try allocation.allocator().create(LiveDecoder);
        self.* = .{ .allocation = allocation, .continuation = .{ .allocator = allocation.allocator(), .reader = &self.reader, .session = session } };
        return self;
    }
    pub fn deinit(self: *LiveDecoder) void {
        self.reset();
        const allocation = self.allocation;
        allocation.allocator().destroy(self);
        allocation.deinit();
    }
    pub fn reset(self: *LiveDecoder) void {
        self.continuation.deinit();
        if (self.registry) |registry| registry.deinit();
        self.registry = null;
        if (self.window) |*window| window.deinit();
        self.window = null;
        self.continuation.parameter_sets = null;
        self.epoch = null;
        self.packets = 0;
    }
    pub fn bind(self: *LiveDecoder, prepared: *@import("antfly_video").live_coordinator.Prepared) !*@import("embedding_gemma2_video.zig").DecoderContinuation {
        if (self.epoch != null and (self.epoch.? != prepared.window.epoch or self.generation != prepared.generation or self.packet_base != prepared.packet_base)) self.reset();
        if (prepared.window.reader.packets.len < self.packets) self.reset();
        var window = try @import("antfly_video").live_windows.clone(self.allocation.allocator(), &prepared.window, .{ .stream = .{ .control = prepared.window.reader.input.control, .admission_pool = prepared.window.reader.input.admission_pool } });
        errdefer window.deinit();
        self.reader = window.reader;
        errdefer self.reset();
        if (self.reader.track.requiresAvcRegistry()) {
            if (self.registry) |registry| {
                if (self.reader.packets.len > self.packets) try registry.append(&self.reader);
            } else {
                self.registry = try @import("antfly_video").h264_dynamic.Session.init(self.allocation.allocator(), &self.reader, .{ .max_dependency_packets = 8192, .max_parameter_packets = 8192 });
                self.continuation.parameter_sets = self.registry;
            }
        }
        self.epoch = prepared.window.epoch;
        self.generation = prepared.generation;
        self.packet_base = prepared.packet_base;
        self.packets = self.reader.packets.len;
        try self.allocation.trim();
        if (self.window) |*old| old.deinit();
        self.window = window;
        return &self.continuation;
    }
};

/// Compute an independently owned vector without advancing the live window.
/// Streaming delivery retains it until output acknowledgement and commit succeed.
pub fn embedPreparedLiveCached(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, coordinator: *@import("antfly_video").live_coordinator.Coordinator, prepared: *@import("antfly_video").live_coordinator.Prepared, caption: ?[]const u8, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, cache: ?*FrameCache) !LiveResult {
    return embedPreparedLiveWithDecoder(out, session, tokenizer, coordinator, prepared, caption, options, lock, control, cache, null);
}

pub fn embedPreparedLiveWithDecoder(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, coordinator: *@import("antfly_video").live_coordinator.Coordinator, prepared: *@import("antfly_video").live_coordinator.Prepared, caption: ?[]const u8, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, cache: ?*FrameCache, decoder: ?*LiveDecoder) !LiveResult {
    const effective = control orelse Control{};
    try effective.check();
    const allocation = try LiveAllocation.create(workspaceBackingAllocator(session.backend()), session, effective);
    defer allocation.deinit();
    const sampling = @import("embedding_gemma2_video.zig").Sampling{ .source_timestamps = prepared.policy };
    var selection: ?@import("embedding_gemma2_video.zig").ReaderSelection = if (prepared.has_pictures and prepared.logical != null) (@import("embedding_gemma2_video.zig").ReaderSelection.initImmutable(allocation.allocator(), &prepared.window.reader, sampling, &prepared.logical.?, coordinator.options.window.stream.admission_pool, coordinator.options.window.stream.control, coordinator.sourceBinding(prepared.window.epoch, prepared.generation), prepared.packet_base) catch |err| return allocation.failure(err)) else null;
    defer if (selection) |*owner| owner.deinit();
    if (selection) |*owner| {
        owner.validated = &prepared.frames;
        owner.validated_packet_base = prepared.packet_base;
        if (decoder) |state| owner.continuation = try state.bind(prepared);
    }
    try allocation.trim();
    const parts = [_]Part{ .{ .sampled_video = .{ .reader = &prepared.window.reader, .sampling = sampling, .selection = if (selection) |*owner| owner else null } }, .{ .text = caption orelse "" } };
    const result: ?Result = if (prepared.has_pictures) try embedCached(out, session, tokenizer, .{ .content = parts[0..if (caption != null) 2 else 1] }, options, lock, control, cache) else null;
    errdefer if (result) |value| out.free(value.vector);
    return .{ .result = result, .source_start_ns = prepared.source_start_ns, .source_end_ns = prepared.source_end_ns, .policy = prepared.policy, .ordinal = prepared.ordinal, .epoch = prepared.window.epoch, .dash_timing = prepared.dash_timing, .hls_timing = prepared.hls_timing };
}

pub fn embed(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, group: Group, options: Options, lock: ?*std.atomic.Mutex, control: ?Control) !Result {
    return embedCached(out, session, tokenizer, group, options, lock, control, null);
}
/// Original grouped-content CUDA route with a final bank partitioned from
/// its SAME initial Stage request before numerical entry. Other group routes
/// retain their own adapters until they carry this exact typed output owner.
pub const OwnedResult = struct {
    vectors: @import("../backends/session.zig").OwnedHostVectors,
    input_tokens: usize,
};
pub fn embedOwned(session: Session, tokenizer: Tokenizer, group: Group, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, cleanup: @import("../execution/cleanup_context.zig").Context) !OwnedResult {
    if (!cleanup.outside_execution or cleanup.boundary != null or cleanup.operation != null) return error.OwnedOutputRequiresOutsideEntry;
    if (session.backend() != .cuda or (singleImageGroup(group) and options.resident_images))
        return error.UnsupportedOwnedEmbeddingEntry;
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    _ = cfg;
    try validateExecutionGroupControlled(group, options, session.backend(), control orelse .{});
    // The unchanged grouped route only supports these actual ordered parts.
    // In particular a video must keep its decoder/sequence Stage owner.
    for (group.content) |part| switch (part) {
        .text, .image, .audio => {},
        else => return error.UnsupportedOwnedEmbeddingEntry,
    };
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = workspaceBackingAllocator(session.backend()), .limit = 512 * 1024 * 1024 };
    defer std.debug.assert(bounded.live == 0);
    return embedCudaGroupResult(bounded.allocator(), session, tokenizer, group, options, lock, control, true) catch |err| {
        return if (err == error.OutOfMemory and bounded.denied) error.MemoryBudgetExceeded else err;
    };
}

pub fn videoSpeculationPressure(err: anyerror) bool {
    return err == error.ResourceTemporarilyUnavailable or err == error.QueueFull or err == error.OutOfMemory or err == error.SharedAdmissionExceeded or err == error.MemoryBudgetExceeded or err == error.InferenceAdmissionQueueFull or err == error.ConcurrencyUnavailable;
}
pub fn embedCached(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, group: Group, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, cache: ?*FrameCache) !Result {
    if (cache) |owner| {
        if (owner.session.ptr != session.ptr or owner.session.vtable != session.vtable) return error.InvalidVideoCacheSession;
        if (options.video_ahead == null) owner.control = control orelse .{};
    }
    const video_group = for (group.content) |part| {
        if (part == .video or part == .sampled_video) break true;
    } else false;
    if (session.backend() == .metal and !video_group and options.video_ahead == null and options.prepare_ahead and options.resident_images and options.resident_audio) {
        var errors: [1]?anyerror = .{null};
        const result = try embedGroupCohort(out, session, tokenizer, &.{group}, options, lock, control orelse .{}, &errors);
        defer out.free(result.vectors);
        defer out.free(result.input_tokens);
        if (errors[0]) |err| {
            out.free(result.vectors[0]);
            return err;
        }
        return .{ .vector = result.vectors[0], .input_tokens = result.input_tokens[0] };
    }
    const native_text = nativeTextGroup(session, group, options);
    var admitted = @import("../backends/admitted_allocator.zig").AdmittedAllocator{ .backing = workspaceBackingAllocator(session.backend()), .session = session };
    defer admitted.deinit();
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = if (native_text) admitted.allocator() else workspaceBackingAllocator(session.backend()), .limit = 512 * 1024 * 1024 };
    defer std.debug.assert(bounded.live == 0);
    const result = embedScoped(&bounded, session, tokenizer, group, options, lock, control, cache, if (native_text) &admitted else null) catch |err| blk: {
        if (err == error.SpeculativeVideoAdmissionDenied) {
            options.video_ahead.?.abandon();
            var serial = options;
            serial.video_ahead = null;
            break :blk try embedScoped(&bounded, session, tokenizer, group, serial, lock, control, cache, if (native_text) &admitted else null);
        }
        return if ((err == error.OutOfMemory and bounded.denied) or err == error.SharedAdmissionExceeded) error.MemoryBudgetExceeded else if (err == error.OutOfMemory) admitted.admission_error orelse err else err;
    };
    defer bounded.allocator().free(result.vector);
    return .{ .vector = try out.dupe(f32, result.vector), .input_tokens = result.input_tokens };
}

/// Indexed readers need packet/picture metadata and one bounded probe payload.
/// Unknown container inputs retain the full conservative parsing ceiling.
pub fn preflightHostBytes(group: Group) !usize {
    const ceiling = 512 * 1024 * 1024;
    var indexed_pictures: ?usize = null;
    var bound_bytes: usize = 0;
    for (group.content) |part| {
        if (Group.encodedVideo(part)) |movie| if (group.inspection(movie)) |item| if (item.portable != null) continue;
        switch (part) {
            .video => return ceiling,
            .sampled_video => |movie| {
                // An unbound AVC reader may reconstruct pictures to establish its
                // logical index (fields/partitions). Only a bound selection proves
                // that inspection needs metadata rather than decoder references.
                if (movie.reader != null and movie.selection == null) return ceiling;
                const n = if (movie.reader) |reader| reader.packets.len else if (movie.webm) |webm| if (webm.timeline != null and movie.sampling != .reference) @as(usize, 32) else webm.index.pictures.len else return ceiling;
                indexed_pictures = try std.math.add(usize, indexed_pictures orelse 0, n);
            },
            else => {},
        }
    }
    if (indexed_pictures) |count| {
        const metadata = try std.math.add(usize, 64 * 1024 * 1024, try std.math.mul(usize, count, 512));
        bound_bytes = try std.math.add(usize, bound_bytes, metadata);
    }
    return @min(ceiling, bound_bytes);
}

fn nativeTextGroup(session: Session, group: Group, options: Options) bool {
    if (session.backend() != .native or options.video_inspection_scope != null) return false;
    for (group.content) |part| if (part != .text) return false;
    return true;
}

const text_admission = @import("../execution/embedding_gemma2_admission.zig");

const ExecutionBounds = struct { sequence: usize, host: usize, workspace: usize };
/// Preserve the conservative path for uninspected media. Known video/text
/// shapes cover retained PLE/frame activations, dense attention, projections,
/// and a fixed runtime/weight-conversion allowance. Allocations enforce host.
fn executionBounds(known: bool, tokens: usize, preparation: usize, vision: usize, device: usize, legacy: usize) !ExecutionBounds {
    if (!known) return .{ .sequence = 8192, .host = 512 * 1024 * 1024, .workspace = legacy };
    const sequence = @min(@as(usize, 8192), @max(@as(usize, 1), tokens));
    const activations = try std.math.mul(usize, sequence, 192 * 1024);
    const attention = try std.math.mul(usize, try std.math.mul(usize, sequence, sequence), 48);
    const language = try std.math.add(usize, 64 * 1024 * 1024, try std.math.add(usize, activations, attention));
    const host = @min(@as(usize, 512 * 1024 * 1024), try std.math.add(usize, 64 * 1024 * 1024, try std.math.add(usize, language, try std.math.add(usize, preparation, vision))));
    const work = try std.math.add(usize, 256 * 1024 * 1024, try std.math.add(usize, @max(language, vision), device));
    return .{ .sequence = sequence, .host = host, .workspace = @min(legacy, work) };
}

/// Header/duration bounds describe composition metadata and inline preparation.
/// GPU activations are admitted at the fenced tower/backbone boundaries. The
/// fixed host margin covers frontend recipes, resize storage and wrappers.
fn metalGroupBounds(tokens: usize, preparation: usize, tower: usize) !ExecutionBounds {
    const rows = @min(@as(usize, 8192), @max(@as(usize, 1), tokens));
    const host = try std.math.add(usize, 128 * 1024 * 1024, try std.math.add(usize, preparation, try std.math.mul(usize, rows, 16 * 1024)));
    const backbone = try videoBackboneBounds(true, rows, 0);
    return .{ .sequence = rows, .host = @min(@as(usize, 512 * 1024 * 1024), host), .workspace = @max(backbone.workspace, tower) };
}

const GroupInspection = struct { bounds: ExecutionBounds, input_bytes: usize, has_video: bool, device_bytes: usize, commands: u64 };
fn inspectGroup(bounded: *@import("../runtime/bounded_allocator.zig").BoundedAllocator, session: Session, cfg: encoder.Config, group: Group, options: Options, effective: Control) !GroupInspection {
    const a = bounded.allocator();
    if (session.backend() == .cuda) {
        for (group.content) |part| switch (part) {
            .image => if (!cfg.vision) return error.NoVisionSession,
            .audio => if (!cfg.audio) return error.NoAudioSession,
            else => {},
        };
        const request = try cudaGroupRequest(group, options, try cudaSourceVisionGeometry(session, group, effective));
        return .{ .bounds = .{ .sequence = request.sequence, .host = request.host_preprocess_bytes, .workspace = request.workspace_bytes }, .input_bytes = request.input_bytes, .has_video = false, .device_bytes = 0, .commands = 0 };
    }
    var input_bytes: usize = 0;
    var has_video = false;
    for (group.content) |part| {
        input_bytes = std.math.add(usize, input_bytes, partBytes(part).len) catch return error.ResourceLimitExceeded;
        has_video = has_video or part == .video or part == .sampled_video;
        switch (part) {
            .text => {},
            .image, .raster, .video, .sampled_video => if (!cfg.vision) return error.NoVisionSession,
            .audio, .pcm => if (!cfg.audio) return error.NoAudioSession,
        }
    }
    try effective.check();
    // Inspect under a shared host-only permit before reserving model/device
    // execution. Temporary metadata is freed before that permit is returned.
    var device_bytes: usize = 0;
    var command_slots: u64 = 0;
    var shape_known = true;
    var sequence_bound: usize = 128 + (if (group.title) |title| title.len else 0);
    var preparation_bound: usize = 0;
    var vision_bound: usize = 0;
    for (group.content, 0..) |part, index| switch (part) {
        .text => |bytes| sequence_bound = std.math.add(usize, sequence_bound, bytes.len) catch return error.ResourceLimitExceeded,
        .video, .sampled_video => {},
        .image, .raster => {
            if (!boundedGroupPlanning(session.backend(), options)) {
                shape_known = false;
                continue;
            }
            const header = try group.imageInfo(index);
            try @import("image.zig").DecodeLimits.inference_default.validate(header.width, header.height);
            const geometry = try projector.embeddingGemma2ImageGeometry(header.width, header.height);
            sequence_bound = try std.math.add(usize, sequence_bound, geometry.tokenCount() + 4);
            const decoded = if (part == .raster) 0 else try @import("image.zig").sourceDecodeWorkingBytes(header.width, header.height);
            preparation_bound = @max(preparation_bound, decoded);
            vision_bound = @max(vision_bound, try projector.embeddingGemma2GeometryPlanScratch(geometry.grid_x * geometry.grid_y, geometry.tokenCount(), 1));
        },
        .audio, .pcm => {
            if (!boundedGroupPlanning(session.backend(), options)) {
                shape_known = false;
                continue;
            }
            const audio_tokens = if (part == .pcm) try projector.embeddingGemma2PcmSequenceLength(part.pcm.samples.len, part.pcm.sample_rate) else try projector.embeddingGemma2EncodedAudioSequenceBoundWithOptions(part.audio.bytes, part.audio.decode_options);
            sequence_bound = try std.math.add(usize, sequence_bound, audio_tokens);
            // Encoded codecs retain their full bounded decoder allowance even
            // when a trustworthy header supplies a shorter sequence bound.
            if (part == .audio) preparation_bound = @max(preparation_bound, options.max_audio_decode_working_bytes);
            vision_bound = @max(vision_bound, audioRunRequest(session.backend(), 0, 0, 1).workspace_bytes);
        },
    };
    if (options.video_ahead) |ahead| {
        device_bytes = 0;
        command_slots = 0;
        sequence_bound = try std.math.add(usize, sequence_bound, ahead.plan.sequence_tokens);
        preparation_bound = 0;
        vision_bound = ahead.plan.vision_workspace_bytes;
    } else if (has_video) {
        const preflight_bytes = try preflightHostBytes(group);
        bounded.limit = preflight_bytes;
        if (options.video_inspection_scope) |scope| scope.limit = preflight_bytes;
        var preflight = admitHostPreprocess(session, preflight_bytes, effective) catch |err| return if (options.video_ahead != null and videoSpeculationPressure(err)) error.SpeculativeVideoAdmissionDenied else err;
        defer preflight.deinit();
        errdefer if (options.video_inspection_scope) |scope| scope.deinit();
        var host_budget = media_admission.Pool{ .limits = .{ .host_bytes = preflight_bytes } };
        defer std.debug.assert(std.meta.eql(host_budget.snapshot(), media_admission.Resources{}));
        for (group.content) |part| switch (part) {
            inline .video, .sampled_video => |payload| {
                const bytes = if (@TypeOf(payload) == SampledVideo) payload.bytes else payload;
                const sampling: @import("embedding_gemma2_video.zig").Sampling = if (@TypeOf(payload) == SampledVideo) payload.sampling else .reference;
                const packet_reader = if (@TypeOf(payload) == SampledVideo) payload.reader else null;
                const selection = if (@TypeOf(payload) == SampledVideo) payload.selection else null;
                if (selection != null and packet_reader == null) return error.InvalidVideoReaderSelection;
                const plan = try @import("embedding_gemma2_video.zig").inspectConfiguredPlan(a, bytes, packet_reader, effective, .{ .sampling = sampling, .pool = &host_budget, .selection = selection, .webm = if (@TypeOf(payload) == SampledVideo) payload.webm else null, .decoder = options.video_decoder, .cache_pins = options.video_cache_pins, .inspection_scope = options.video_inspection_scope }, session.backend() == .metal);
                device_bytes = @max(device_bytes, try plan.deviceBytes());
                command_slots = @max(command_slots, plan.commands);
                sequence_bound = try std.math.add(usize, sequence_bound, plan.sequence_tokens);
                preparation_bound = @max(preparation_bound, try plan.hostBytes());
                vision_bound = @max(vision_bound, plan.vision_workspace_bytes);
            },
            else => {},
        };
        if (options.video_inspection_scope) |scope| try scope.retainPreflight(&preflight);
    }
    const legacy_workspace = if (session.backend() == .metal)
        try std.math.add(usize, (if (has_video) @as(usize, 1536) else 768) * 1024 * 1024, device_bytes)
    else
        512 * 1024 * 1024;
    var bounds = if (shape_known and boundedVision(session.backend()))
        try metalGroupBounds(sequence_bound, preparation_bound, vision_bound)
    else
        try executionBounds(shape_known, sequence_bound, preparation_bound, vision_bound, device_bytes, legacy_workspace);
    if (shape_known and boundedVision(session.backend()) and has_video) bounds.workspace = try std.math.add(usize, bounds.workspace, device_bytes);
    if (options.video_inspection_scope) |scope| bounds.host = @min(@as(usize, 512 * 1024 * 1024), try std.math.add(usize, bounds.host, scope.retainedBytes()));
    return .{ .bounds = bounds, .input_bytes = input_bytes, .has_video = has_video, .device_bytes = device_bytes, .commands = command_slots };
}

// Linked callers may lend an index outside the session's admission domain.
fn admitGroupMetadata(session: Session, group: Group, control: Control) !?RunPermit {
    const videos = group.admittedVideos() orelse return null;
    const admission = session.run_admission orelse return null;
    var uncovered: usize = 0;
    for (videos.items) |item| {
        const admitted = @import("../backends/admitted_allocator.zig").AdmittedAllocator.fromAllocator(item.memory.backing);
        const funded = if (admitted) |owner| try owner.ownedHostBytesFor(admission.controller) else 0;
        uncovered = try std.math.add(usize, uncovered, item.memory.live -| funded);
    }
    return if (uncovered != 0) try admitHostPreprocess(session, uncovered, control) else null;
}

fn embedScoped(bounded: *@import("../runtime/bounded_allocator.zig").BoundedAllocator, session: Session, tokenizer: Tokenizer, group: Group, input_options: Options, lock: ?*std.atomic.Mutex, control: ?Control, cache: ?*FrameCache, native_allocator: ?*@import("../backends/admitted_allocator.zig").AdmittedAllocator) !Result {
    if (session.backend() == .pjrt) for (group.content) |part| {
        if (part != .text) {
            bounded.limit = 512 * 1024 * 1024;
            return embedCompiledMedia(bounded.allocator(), session, tokenizer, group, input_options, lock, control);
        }
    };
    var native_run: ?@import("../backends/admitted_allocator.zig").AdmittedAllocator.RunScope = null;
    defer if (native_run) |*run| run.deinit();
    var pins = @import("embedding_gemma2_video.zig").CachePins{ .cache = cache };
    defer pins.deinit();
    var options = input_options;
    options.video_cache_pins = &pins;
    bounded.limit = 512 * 1024 * 1024;
    const a = bounded.allocator();
    var inspection_scope = @import("embedding_gemma2_video.zig").InspectionScope{ .allocator = a, .admitted = group.admittedVideos() };
    defer inspection_scope.deinit();
    options.video_inspection_scope = &inspection_scope;
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    try validateExecutionGroupControlled(group, options, session.backend(), control orelse .{});
    var metadata_permit = try admitGroupMetadata(session, group, control orelse .{});
    defer if (metadata_permit) |*permit| permit.deinit();
    if (@import("build_options").enable_cuda and session.backend() == .cuda) {
        if (group.content.len == 1) if (Group.referenceVideo(group.content[0])) |movie| return embedVideo(a, session, tokenizer, movie.bytes, group.inspection(movie), options, lock, control);
        if (!singleImageGroup(group) or !options.resident_images) return embedCudaGroup(a, session, tokenizer, group, options, lock, control);
    }
    if (options.video_ahead) |ahead| {
        var movie: ?SampledVideo = null;
        for (group.content) |part| switch (part) {
            .text => {},
            .sampled_video => |value| {
                if (movie != null) return error.InvalidVideoReaderSelection;
                movie = value;
            },
            else => return error.InvalidVideoReaderSelection,
        };
        if (movie == null or !ahead.matches(movie.?, options.video_decoder, session, cache) or ahead.released) return error.InvalidVideoReaderSelection;
    }
    const effective = control orelse Control{};
    const inspection_started = mediaNow();
    const inspection = try inspectGroup(bounded, session, cfg, group, options, effective);
    if (options.timings) |timing| timing.inspection_ns += mediaNow() - inspection_started;
    const native_text = nativeTextGroup(session, group, input_options);
    const bounds = inspection.bounds;
    const input_bytes = inspection.input_bytes;
    const has_video = inspection.has_video;
    const device_bytes = inspection.device_bytes;
    const command_slots = inspection.commands;
    // The allocator enforces the same host bound advertised to admission.
    // A failed speculative call restores the conservative ceiling on retry.
    if (bounded.live > bounds.host) return error.MemoryBudgetExceeded;
    bounded.limit = bounds.host;
    const video_phases = has_video and videoPhaseAdmission(session.backend(), lock);
    const idle_backend = device_bytes + bounds.sequence * 512 * 4 + 64 * 1024 * 1024;
    const execution_request: @import("../backends/session.zig").RunRequest = .{ .batch = 1, .sequence = bounds.sequence, .input_bytes = input_bytes, .host_preprocess_bytes = if (native_text) 0 else bounds.host, .pre_admitted_host_bytes = inspection_scope.retainedBytes(), .workspace_bytes = bounds.workspace, .output_bytes = options.dimensions * @sizeOf(f32) };
    // Native text preparation owns incrementally admitted host allocations.
    // Reserve encoder workspace only after tokenization gives the real shape.
    var permit = if (native_text)
        RunPermit{ .session = session, .lease = null }
    else
        admitWithVisionCacheReclaim(session, if (video_phases) queuedVideoRequest(execution_request, idle_backend) else execution_request, effective) catch |err| return if (options.video_ahead != null and videoSpeculationPressure(err)) error.SpeculativeVideoAdmissionDenied else err;
    defer permit.deinit();
    // Video parts execute sequentially; their transient preparation shares use
    // a maximum, while projected tokens stay in the model workspace.
    var video_budget = media_admission.Pool{ .limits = .{ .host_bytes = bounds.host, .device_bytes = if (session.backend() == .metal) device_bytes else 0, .commands = if (session.backend() == .metal) command_slots else 0 } };
    defer std.debug.assert(std.meta.eql(video_budget.snapshot(), media_admission.Resources{}));
    var preparation_guard = if (has_video) try effective.enterUninterruptible(session.interruption()) else @import("../execution_control.zig").UninterruptibleGuard{};
    defer preparation_guard.deinit();
    var prefetched: ?*@import("embedding_gemma2_video.zig").Prefetch = null;
    defer if (options.video_ahead == null) {
        if (prefetched) |producer| producer.deinit();
    };
    if (options.video_ahead) |ahead| {
        prefetched = ahead.producer;
        if (prefetched) |producer| options.video_coefficients = producer.coefficients;
    }
    if (has_video and prefetched == null and options.video_observer == null and options.video_prepared_frames == null) {
        const context = try factory.videoPreparationContext(session, command_slots != 0);
        options.video_coefficients = context.coefficients;
        if (effective.io orelse context.io) |io| {
            for (group.content) |part| switch (part) {
                inline .video, .sampled_video => |payload| {
                    const bytes = if (@TypeOf(payload) == SampledVideo) payload.bytes else payload;
                    const sampling: @import("embedding_gemma2_video.zig").Sampling = if (@TypeOf(payload) == SampledVideo) payload.sampling else .reference;
                    const packet_reader = if (@TypeOf(payload) == SampledVideo) payload.reader else null;
                    const selection = if (@TypeOf(payload) == SampledVideo) payload.selection else null;
                    prefetched = try @import("embedding_gemma2_video.zig").Prefetch.startConfigured(a, io, context.device, bytes, packet_reader, effective, .{ .sampling = sampling, .pool = &video_budget, .selection = selection, .webm = if (@TypeOf(payload) == SampledVideo) payload.webm else null, .cache = cache, .decoder = options.video_decoder, .cache_pins = options.video_cache_pins, .inspection_scope = options.video_inspection_scope, .coefficients = options.video_coefficients });
                    break;
                },
                else => {},
            };
        }
    }
    var execution_waiter = Scheduler.Waiter{};
    var stage_counters = StageLane.Counters{};
    defer collectStageCounters(options.timings, stage_counters);
    var lane = StageLane{ .execution_lane = options.execution_lane, .execution_lane_interactive = options.execution_lane_interactive, .session = session, .gate = lock, .waiter = &execution_waiter, .permit = &permit, .timings = if (options.timings != null) &stage_counters else null, .idle_backend = idle_backend, .cb = undefined, .control = effective, .owns_unstaged_provider = session.backend() == .metal and lock == null, .video_phases = video_phases, .composition_request = if (video_phases) try compositionRequest(execution_request, idle_backend, bounds.sequence) else null };
    defer lane.deinit();
    try lane.prepareBeforeExecution();
    try lane.enterInitial(a, control);
    const managed = &lane.managed.?;
    if (video_phases) try lane.reserve(null);
    const cb = &managed.backend;
    if (cb.kind() == .cuda and singleImageGroup(group) and residentImagesEnabled(cb, options)) {
        const before = MediaTransferSnapshot.init(cb);
        defer observeResidentTransfers(cb, before, options);
        const image_scope = @import("antfly_image").work_control.Scope.enter(effective.imageWorkControl());
        defer image_scope.deinit();
        const preprocess_started = mediaNow();
        var image = switch (group.content[0]) {
            .image => |bytes| try projector.prepareEmbeddingGemma2ImageForBackend(a, bytes, session.backend()),
            .raster => |raster| try projector.prepareEmbeddingGemma2RasterForBackend(a, raster, session.backend()),
            else => unreachable,
        };
        defer image.deinit();
        if (options.timings) |t| t.preprocess_ns += mediaNow() - preprocess_started;
        const vision_started = mediaNow();
        var projected = try projector.encodePreparedEmbeddingGemma2ImagesResident(cb, a, &.{image}, .{});
        defer projected.deinit();
        if (options.timings) |t| {
            t.vision_ns += mediaNow() - vision_started;
            t.resident_cohorts += 1;
        }
        var counts: [1]usize = undefined;
        const vectors = try runResidentMediaBatch(a, a, cb, cfg, tokenizer, &projected, options, false, &permit, &counts, &lane);
        defer a.free(vectors);
        errdefer a.free(vectors[0]);
        try effective.check();
        return .{ .vector = vectors[0], .input_tokens = counts[0] };
    }
    const media_started = mediaNow();
    var prepared = prepareGroupWithBudget(a, cb, tokenizer, group, options, effective, &video_budget, prefetched, cache) catch |err| return if (options.video_ahead != null and videoSpeculationPressure(err)) error.SpeculativeVideoAdmissionDenied else err;
    if (options.timings) |timing| timing.media_prepare_ns += mediaNow() - media_started;
    defer prepared.deinit(a);
    defer if (cb.embedding_stage) |stage| stage.cleanup();
    if (cb.embedding_stage) |stage| {
        if (prepared.tensor) |tensor| {
            prepared.tensor = try StageLane.escapeCurrent(cb, tensor);
            cb.free(tensor);
        }
        try stage.pause();
        try stage.acquire();
    }

    const count = prepared.ids.len;
    if (count > bounds.sequence) return error.MemoryBudgetExceeded;
    // The rendered sequence is now known for every media type. Projection has
    // drained preparation; keep its live host owners and projected input while
    // returning idle vision/decode headroom before admitting the next window.
    if (options.video_ahead) |ahead| ahead.release() else if (prefetched) |producer| {
        producer.deinit();
        prefetched = null;
    }
    inspection_scope.deinit();
    const phase = if (native_text)
        ExecutionBounds{ .sequence = count, .host = bounds.host, .workspace = try text_admission.textEncoderWorkspace(count) }
    else
        try videoBackboneBounds(session.backend() == .metal, count, bounds.workspace);
    const phase_host = @min(bounds.host, @max(bounded.live, phase.host));
    if (native_text) {
        native_run = try native_allocator.?.admitRun(try text_admission.nativeTextEncoderRequest(input_bytes, count, options.dimensions));
    } else {
        try lane.retain(.{ .batch = 1, .sequence = count, .input_bytes = input_bytes, .backend_input_bytes = if (session.backend() == .metal) count * 512 * 4 else null, .preprocessing_complete = session.backend() == .metal, .workspace_planned = session.backend() == .metal, .host_preprocess_bytes = phase_host, .workspace_bytes = phase.workspace, .output_bytes = options.dimensions * @sizeOf(f32) });
    }
    bounded.limit = phase_host;
    if (options.video_prepared) |hook| try hook.ready(hook.context);
    const mask = prepared.mask;
    if (prepared.embeddings == null and prepared.tensor == null) {
        const vector = if (session.backend() == .pjrt)
            try preparedTextProgram(&permit, a, prepared.ids, mask, options.dimensions, effective)
        else
            try preparedText(cb, a, cfg, prepared.ids, mask, options.dimensions);
        errdefer a.free(vector);
        try effective.check();
        return .{ .vector = vector, .input_tokens = count };
    }
    const input = prepared.tensor orelse try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(prepared.embeddings.?, &.{ @intCast(count), 512 }));
    defer if (prepared.tensor == null) cb.free(input);
    const encoder_started = mediaNow();
    const output = try encoder.forwardPooledEmbeddingsCT(cb, a, cfg, input, mask, 1, count, options.dimensions);
    defer cb.free(output);
    if (options.timings) |timing| timing.encoder_ns += mediaNow() - encoder_started;
    const readback_started = mediaNow();
    const vector = try readNormalizedVector(cb, a, output, options.dimensions);
    if (options.timings) |timing| timing.pool_readback_ns += mediaNow() - readback_started;
    errdefer a.free(vector);
    try effective.check();
    return .{ .vector = vector, .input_tokens = count };
}

/// Owned processor operands. Repeated video slots borrow an earlier owner;
/// their source indices are part of the compiled program's specialization.
const CompiledMedia = struct {
    kind: @import("../architectures/frontends/embedding_media.zig").Kind,
    values: []f32,
    shape: [4]i64,
    rank: usize,
    width: usize,
    height: usize,
    tokens: usize,
    mask: []i64 = &.{},
    source: usize = 0,
    owns: bool = true,
    fn deinit(self: CompiledMedia, a: std.mem.Allocator) void {
        if (self.owns) {
            a.free(self.values);
            a.free(self.mask);
        }
    }
};
const CompiledFrames = struct {
    a: std.mem.Allocator,
    frames: [32]?CompiledMedia = @splat(null),
    observer: ?@import("antfly_video").preparation.FrameObserver,
    fn accept(context: *anyopaque, slot: usize, frame: @import("antfly_video").preparation.BorrowedFrame, opts: @import("antfly_video").preparation.Options, control: @import("antfly_media").source.Control) !void {
        const self: *@This() = @ptrCast(@alignCast(context));
        if (slot >= self.frames.len or self.frames[slot] != null) return error.InvalidVideoReaderSelection;
        if (self.observer) |observer| try observer.accept(observer.context, slot, frame, opts, control);
        const values = try frame.prepare(self.a, opts, control);
        errdefer self.a.free(values);
        const tokens = @as(usize, opts.width / 48) * (opts.height / 48);
        if (opts.width == 0 or opts.height == 0 or opts.width % 48 != 0 or opts.height % 48 != 0 or tokens > 140 or values.len != tokens * 9 * 768) return error.InvalidTensorShape;
        self.frames[slot] = .{ .kind = .video, .values = values, .shape = .{ @intCast(tokens * 9), 768, 0, 0 }, .rank = 2, .width = opts.width, .height = opts.height, .tokens = tokens };
    }
    fn deinit(self: *@This()) void {
        for (&self.frames) |*item| if (item.*) |value| {
            value.deinit(self.a);
            item.* = null;
        };
    }
};
fn appendCompiledMarkers(a: std.mem.Allocator, rendered: *std.ArrayListUnmanaged(u8), item: CompiledMedia, count: *usize, max_tokens: usize) !void {
    count.* = std.math.add(usize, count.*, item.tokens) catch return error.EmbeddingInputTooLong;
    if (count.* > max_tokens) return error.EmbeddingInputTooLong;
    const image = item.kind != .audio;
    try rendered.appendSlice(a, if (image) "<|image>" else "<|audio>");
    for (0..item.tokens) |_| try rendered.appendSlice(a, if (image) "<|image|>" else "<|audio|>");
    try rendered.appendSlice(a, if (image) "<image|>" else "<audio|>");
}

/// Decode/processor work stays on the host; all towers, ordered composition
/// and pooled encoder execution form one captured program.
fn embedCompiledMedia(a: std.mem.Allocator, session: Session, tokenizer: Tokenizer, group: Group, options: Options, lock: ?*std.atomic.Mutex, control: ?Control) !Result {
    const effective = control orelse Control{};
    try validateGroupContentControlled(group, options, false, effective);
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    const scope = @import("antfly_image").work_control.Scope.enter(effective.imageWorkControl());
    defer scope.deinit();
    var media = std.ArrayListUnmanaged(CompiledMedia).empty;
    var media_tokens: usize = 0;
    defer {
        for (media.items) |item| item.deinit(a);
        media.deinit(a);
    }
    var rendered = std.ArrayListUnmanaged(u8).empty;
    defer rendered.deinit(a);
    const has_text = for (group.content) |part| {
        if (part == .text) break true;
    } else false;
    if (has_text) {
        if (group.title) |title| {
            const prefix = try std.fmt.allocPrint(a, "title: {s} | text: ", .{title});
            defer a.free(prefix);
            try rendered.appendSlice(a, prefix);
        } else try rendered.appendSlice(a, try encoder.taskPrefix(options.task_type));
    }
    var ordered = try @import("embedding_gemma2_content.zig").OrderedText.init(&rendered, a, "", false);
    for (group.content) |content| {
        try effective.check();
        try ordered.beginPart();
        switch (content) {
            .text => |text| try rendered.appendSlice(a, text),
            .image, .raster => {
                if (!cfg.vision) return error.NoVisionSession;
                var image = if (content == .image) try projector.prepareEmbeddingGemma2Image(a, content.image) else try projector.prepareEmbeddingGemma2Raster(a, content.raster);
                defer image.deinit();
                const item = CompiledMedia{ .kind = .image, .values = image.pixels, .shape = .{ 1, 3, @intCast(image.geometry.height), @intCast(image.geometry.width) }, .rank = 4, .width = image.geometry.width, .height = image.geometry.height, .tokens = image.geometry.tokenCount(), .source = media.items.len };
                try media.append(a, item);
                image.pixels = &.{};
                try appendCompiledMarkers(a, &rendered, item, &media_tokens, options.max_tokens);
            },
            .audio, .pcm => {
                if (!cfg.audio) return error.NoAudioSession;
                var prepared = if (content == .pcm) try projector.prepareEmbeddingGemma2AudioPcmWithPacking(a, content.pcm, false) else try projector.prepareEmbeddingGemma2AudioWithPackingBounded(a, content.audio.bytes, content.audio.decode_options, false, options.max_audio_decode_working_bytes);
                defer prepared.deinit();
                var features = try projector.prepareEmbeddingGemma2AudioFeatures(a, &prepared);
                defer features.deinit();
                const mask = try a.alloc(i64, features.frames);
                for (mask, features.mask) |*value, valid| value.* = @intFromBool(valid);
                const item = CompiledMedia{ .kind = .audio, .values = features.data, .mask = mask, .shape = .{ @intCast(features.frames), 128, 0, 0 }, .rank = 2, .width = 128, .height = features.frames, .tokens = prepared.tokenCount(), .source = media.items.len };
                media.append(a, item) catch |err| {
                    a.free(mask);
                    return err;
                };
                features.data = &.{};
                try appendCompiledMarkers(a, &rendered, item, &media_tokens, options.max_tokens);
            },
            .video, .sampled_video => {
                if (!cfg.vision) return error.NoVisionSession;
                const movie: SampledVideo = if (content == .sampled_video) content.sampled_video else .{ .bytes = content.video, .sampling = .reference };
                const video = @import("embedding_gemma2_video.zig");
                var inspection = video.InspectionScope{ .allocator = a };
                defer inspection.deinit();
                var frames = CompiledFrames{ .a = a, .observer = options.video_observer };
                defer frames.deinit();
                const configuration = video.Configuration{ .prepared_frames = options.video_prepared_frames, .observer = .{ .context = &frames, .accept = CompiledFrames.accept }, .sampling = movie.sampling, .selection = movie.selection, .webm = movie.webm, .decoder = options.video_decoder, .inspection_scope = &inspection, .coefficients = options.video_coefficients };
                const plan = try video.inspectConfiguredPlan(a, movie.bytes, movie.reader, effective, configuration, false);
                if (options.video_prepared_frames) |prepared| {
                    if (prepared.len != plan.pictures) return error.InvalidInputShape;
                    for (prepared, 0..) |frame, slot| {
                        const first = std.mem.indexOfScalar(u64, plan.picture_indexes[0..plan.pictures], plan.picture_indexes[slot]).?;
                        if (first != slot) continue;
                        const w = frame.options.width;
                        const h = frame.options.height;
                        const count_frame = @as(usize, w / 48) * (h / 48);
                        if (w == 0 or h == 0 or w % 48 != 0 or h % 48 != 0 or count_frame > 140 or frame.patches.len != count_frame * 9 * 768) return error.InvalidTensorShape;
                        frames.frames[slot] = .{ .kind = .video, .values = try a.dupe(f32, frame.patches), .shape = .{ @intCast(count_frame * 9), 768, 0, 0 }, .rank = 2, .width = w, .height = h, .tokens = count_frame };
                    }
                } else try video.observeConfigured(a, movie.bytes, movie.reader, effective, configuration);
                const base = media.items.len;
                for (plan.picture_indexes[0..plan.pictures], 0..) |picture, slot| {
                    const first = std.mem.indexOfScalar(u64, plan.picture_indexes[0..plan.pictures], picture).?;
                    var item = if (first == slot) frames.frames[slot] orelse return error.InvalidVideoReaderSelection else media.items[base + first];
                    item.source = base + first;
                    item.owns = first == slot;
                    try media.append(a, item);
                    if (first == slot) frames.frames[slot] = null;
                    try appendCompiledMarkers(a, &rendered, item, &media_tokens, options.max_tokens);
                }
            },
        }
    }
    var tokens = try tokenizer.encodeForModel(a, rendered.items, options.max_tokens + 1);
    defer tokens.deinit();
    var count: usize = 0;
    for (tokens.attention_mask) |bit| count += @intFromBool(bit != 0);
    if (count == 0 or count > options.max_tokens) return error.EmbeddingInputTooLong;
    const ids = try a.alloc(i64, count);
    defer a.free(ids);
    const mask = try a.alloc(i64, count);
    defer a.free(mask);
    const rows = try a.alloc(i64, count);
    defer a.free(rows);
    const soft = try a.alloc(SoftTokens, media.items.len);
    defer a.free(soft);
    for (soft, media.items) |*value, item| value.* = .{ .id = switch (item.kind) {
        .image => 258880,
        .audio => 258881,
        .video => 258884,
    }, .embeddings = &.{}, .tokens = item.tokens };
    for (ids, mask, tokens.ids[0..count], tokens.attention_mask[0..count]) |*id, *visible, token, bit| {
        id.* = token;
        visible.* = bit;
    }
    const composition = try compositionRows(a, ids, soft);
    defer a.free(composition);
    for (rows, composition) |*dst, value| dst.* = value;
    const layout = try a.alloc(i64, media.items.len * 5);
    defer a.free(layout);
    for (media.items, 0..) |item, index| @memcpy(layout[index * 5 ..][0..5], &[_]i64{ @backingInt(item.kind), @intCast(item.width), @intCast(item.height), @intCast(item.tokens), @intCast(item.source) });
    const T = @import("../backends/tensor.zig").Tensor;
    const shape = [_]i64{ 1, @intCast(count) };
    const layout_shape = [_]i64{ @intCast(media.items.len), 5 };
    const width = [_]i64{@intCast(options.dimensions)};
    var inputs = std.ArrayListUnmanaged(T).empty;
    defer inputs.deinit(a);
    var names = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (names.items) |name| a.free(name);
        names.deinit(a);
    }
    for ([_]T{
        .{ .name = "input_ids", .dtype = .i64, .data = std.mem.sliceAsBytes(ids), .shape = &shape, .allocator = a, .owns_data = false, .owns_shape = false },
        .{ .name = "attention_mask", .dtype = .i64, .data = std.mem.sliceAsBytes(mask), .shape = &shape, .allocator = a, .owns_data = false, .owns_shape = false },
        .{ .name = "media_rows", .dtype = .i64, .data = std.mem.sliceAsBytes(rows), .shape = &shape, .allocator = a, .owns_data = false, .owns_shape = false },
        .{ .name = "media_layout", .dtype = .i64, .data = std.mem.sliceAsBytes(layout), .shape = &layout_shape, .allocator = a, .owns_data = false, .owns_shape = false },
        .{ .name = "output_dimensions", .dtype = .i64, .data = @constCast(std.mem.sliceAsBytes(&width)), .shape = &.{1}, .allocator = a, .owns_data = false, .owns_shape = false },
    }) |input| try inputs.append(a, input);
    for (media.items, 0..) |*item, index| {
        if (item.source != index) continue;
        const name = try std.fmt.allocPrint(a, "media_values_{d}", .{index});
        names.append(a, name) catch |err| {
            a.free(name);
            return err;
        };
        try inputs.append(a, .{ .name = name, .dtype = .f32, .data = std.mem.sliceAsBytes(item.values), .shape = item.shape[0..item.rank], .allocator = a, .owns_data = false, .owns_shape = false });
        if (item.kind == .audio) {
            const mask_name = try std.fmt.allocPrint(a, "media_mask_{d}", .{index});
            names.append(a, mask_name) catch |err| {
                a.free(mask_name);
                return err;
            };
            try inputs.append(a, .{ .name = mask_name, .dtype = .i64, .data = std.mem.sliceAsBytes(item.mask), .shape = item.shape[0..1], .allocator = a, .owns_data = false, .owns_shape = false });
        }
    }
    var waiter = Scheduler.Waiter{};
    try enterModel(session, lock, effective, &waiter);
    defer leaveModel(lock, &waiter);
    const outputs = try session.runWithControl(inputs.items, a, control);
    defer a.free(outputs);
    defer for (outputs) |*output| output.deinit();
    if (outputs.len != 1 or outputs[0].dtype != .f32 or !std.mem.eql(i64, outputs[0].shape, &.{ 1, @intCast(options.dimensions) })) return error.InvalidEmbeddingOutputShape;
    const vector = outputs[0].asFloat32();
    for (vector) |value| if (!std.math.isFinite(value)) return error.NonFiniteEmbeddingOutput;
    return .{ .vector = try outputs[0].takeOrCopyFloat32(a), .input_tokens = count };
}

/// Independent windows share backbone execution, never attention or pooling.
/// Decode remains ordered so retained codec continuations can advance safely.
/// No queue fill delay: callers pass only already available windows (max four).
pub const VideoBatchResult = struct { vectors: [][]f32, input_tokens: []usize, execution: BatchExecution.Execution, shared_vision_batches: usize = 0 };
pub const VideoBatchItem = struct { prepared_frames: ?[]const @import("embedding_gemma2_video.zig").PreparedFrame = null, movie: SampledVideo, caption: ?[]const u8 = null, plan: ?*const @import("embedding_gemma2_video.zig").Plan = null, ahead: ?*VideoAhead = null };
fn releaseVideoBatchPreparations(items: []const VideoBatchItem, producers: []const *@import("embedding_gemma2_video.zig").Prefetch) void {
    const Prefetch = @import("embedding_gemma2_video.zig").Prefetch;
    var owned: [4]*Prefetch = undefined;
    var count: usize = 0;
    // Adopt already-running ahead rows too, even when an earlier ordinary row
    // fails startup. Otherwise fallback can wait on their full decoder queue.
    for (items, 0..) |item, index| {
        const producer = if (index < producers.len) producers[index] else if (item.ahead) |ahead| ahead.producer else null;
        if (producer) |value| {
            owned[count] = value;
            count += 1;
        }
    }
    Prefetch.cancelCohort(owned[0..count]);
    for (items, 0..) |item, index| {
        if (item.ahead) |ahead| ahead.release() else if (index < producers.len) producers[index].deinit();
    }
}
fn concurrentDecoderHostBytes(dependencies: [4]u4, bytes: [4]usize) !usize {
    // At most four rows. A simultaneous set cannot contain a row and one
    // of its ancestors. Enumerate those sets, including branches and joins.
    var peak: usize = 0;
    for (1..16) |candidate| {
        const set: u4 = @intCast(candidate);
        var total: usize = 0;
        for (dependencies, bytes, 0..) |ancestors, row_bytes, row| {
            if (set & (@as(u4, 1) << @intCast(row)) == 0) continue;
            if (set & ancestors != 0) break;
            total = try std.math.add(usize, total, row_bytes);
        } else peak = @max(peak, total);
    }
    return peak;
}

test "embeddinggemma2 video decoder dependency budgets branches and joins" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try std.testing.expectEqual(@as(usize, 8), try concurrentDecoderHostBytes(.{ 0, 1, 1, 7 }, .{ 5, 4, 4, 6 }));
    try std.testing.expectEqual(@as(usize, 9), try concurrentDecoderHostBytes(.{ 0, 0, 3, 7 }, .{ 5, 4, 4, 6 }));
    try std.testing.expectEqual(@as(usize, 6), try concurrentDecoderHostBytes(.{ 0, 1, 3, 7 }, .{ 5, 4, 4, 6 }));
}

pub fn embedVideos(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, items: []const VideoBatchItem, input_options: Options, lock: ?*std.atomic.Mutex, control: Control, cache: ?*FrameCache) !VideoBatchResult {
    var pins = @import("embedding_gemma2_video.zig").CachePins{ .cache = cache };
    defer pins.deinit();
    var options = input_options;
    options.video_cache_pins = &pins;
    if (items.len == 0 or items.len > 4 or options.video_ahead != null) return error.InvalidInputShape;
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = workspaceBackingAllocator(session.backend()), .limit = 64 * 1024 * 1024 };
    const a = bounded.allocator();
    var inspection_scope = @import("embedding_gemma2_video.zig").InspectionScope{ .allocator = a };
    defer std.debug.assert(bounded.live == 0);
    defer inspection_scope.deinit();
    options.video_inspection_scope = &inspection_scope;
    var preflight = try admitHostPreprocess(session, 64 * 1024 * 1024, control);
    var preflight_live = true;
    defer if (preflight_live) preflight.deinit();
    errdefer inspection_scope.deinit();
    const running_ahead = for (items) |item| {
        if (item.ahead != null) break true;
    } else false;
    if (running_ahead) for (items) |item| {
        if (item.ahead == null and item.plan == null) return error.BatchIncompatible;
    };
    var longest: usize = 0;
    var total: usize = 0;
    var raw_longest: usize = 0;
    var device: usize = 0;
    var commands: u64 = 0;
    var host: usize = 64 * 1024 * 1024;
    var vision_workspace: usize = 0;
    const preparation_context = try factory.videoPreparationContext(session, false);
    const cohort_io = control.io orelse preparation_context.io;
    const prepared_inputs = for (items) |item| {
        if (item.prepared_frames != null) break true;
    } else false;
    const cohort = !prepared_inputs and items.len > 1 and cohort_io != null and !@import("builtin").single_threaded and !@import("builtin").cpu.arch.isWasm() and (session.backend() == .metal or session.backend() == .native);
    // Admission/compatibility can decline before ordinary producers start.
    // A running later row must not retain the decoder lease during fallback.
    errdefer if (cohort) releaseVideoBatchPreparations(items, &.{});
    const video_model = @import("embedding_gemma2_video.zig");
    var dependencies: [4]u4 = @splat(0);
    var decoder_host_bytes: [4]usize = @splat(0);
    var parts: [4][2]Part = undefined;
    var groups: [4]Group = undefined;
    for (items, 0..) |item, index| {
        parts[index] = .{ .{ .sampled_video = item.movie }, .{ .text = item.caption orelse "" } };
        groups[index] = .{ .content = parts[index][0..if (item.caption != null) 2 else 1] };
        try validateGroupContentControlled(groups[index], options, true, control);
    }
    for (items, 0..) |item, index| {
        const movie = item.movie;
        try control.check();
        if (cohort) for (items[0..index], 0..) |candidate, previous| {
            if (!video_model.sharesDecoder(movie.selection, movie.webm, candidate.movie.selection, candidate.movie.webm)) continue;
            // A producer already running cannot be retrofitted with a wait.
            if (item.ahead != null) return error.BatchIncompatible;
            dependencies[index] |= (@as(u4, 1) << @intCast(previous)) | dependencies[previous];
        };
        if (item.ahead) |ahead| if (ahead.released or !ahead.matches(movie, options.video_decoder, session, cache)) return error.InvalidVideoReaderSelection;
        const plan = if (item.ahead) |ahead| ahead.plan else if (item.plan) |plan| try @import("embedding_gemma2_video.zig").pinCachedPlan(plan.*, movie.bytes, movie.reader, control, .{ .sampling = movie.sampling, .selection = movie.selection, .webm = movie.webm, .decoder = options.video_decoder, .cache_pins = &pins }) else try @import("embedding_gemma2_video.zig").inspectConfiguredPlan(a, movie.bytes, movie.reader, control, .{ .sampling = movie.sampling, .selection = movie.selection, .webm = movie.webm, .decoder = options.video_decoder, .cache_pins = options.video_cache_pins, .inspection_scope = options.video_inspection_scope }, session.backend() == .metal);
        // UTF-8 byte length bounds caption token count conservatively; exact
        // tokenization and the expanded model limit are enforced by preparation.
        const raw = try std.math.add(usize, plan.sequence_tokens, if (item.caption) |caption| caption.len else 0);
        const sequence = try std.math.add(usize, raw, 128);
        longest = @max(longest, sequence);
        raw_longest = @max(raw_longest, raw);
        total = try std.math.add(usize, total, raw);
        if (item.ahead == null) {
            device = if (cohort) try std.math.add(usize, device, try plan.deviceBytes()) else @max(device, try plan.deviceBytes());
            commands = if (cohort) try std.math.add(u64, commands, plan.commands) else @max(commands, plan.commands);
            if (cohort) {
                // Queued work can coexist. Decoder scratch is reused only
                // across producers ordered by the same dependency chain.
                host = try std.math.add(usize, host, try plan.otherHostBytes());
                decoder_host_bytes[index] = plan.decoderHostBytes();
            } else host = @max(host, try plan.hostBytes());
        }
        vision_workspace = @max(vision_workspace, plan.vision_workspace_bytes);
    }
    host = try std.math.add(usize, host, try concurrentDecoderHostBytes(dependencies, decoder_host_bytes));
    // Avoid padding-heavy cohorts. The runner falls back to independent calls.
    const compact_policy = encoder.compactRowsEnabled(session.backend() == .metal);
    if (compact_policy) {
        if (total + items.len * 128 > 8192) return error.BatchIncompatible;
    } else {
        if (longest > 2048 or raw_longest * items.len * 4 > total * 5) return error.BatchIncompatible;
        if (session.backend() == .metal and encoder.metalBatchCapacity(raw_longest, items.len) < items.len) return error.BatchIncompatible;
    }
    try inspection_scope.retainPreflight(&preflight);
    preflight.deinit();
    preflight_live = false;
    const metal_bounds = if (boundedVision(session.backend())) try metalGroupBounds(total + items.len * 128, host, vision_workspace) else null;
    bounded.limit = if (metal_bounds) |bounds| @min(@as(usize, 512 * 1024 * 1024), try std.math.add(usize, bounds.host, inspection_scope.retainedBytes())) else 512 * 1024 * 1024;
    if (host > bounded.limit) return error.MemoryBudgetExceeded;
    const workspace = try std.math.add(usize, if (metal_bounds) |bounds| bounds.workspace else (if (session.backend() == .metal) @as(usize, 1536) else 512) * 1024 * 1024, if (session.backend() == .metal) device else 0);
    const video_phases = videoPhaseAdmission(session.backend(), lock);
    const idle_backend = device + total * 512 * 4 + 64 * 1024 * 1024;
    const execution_request: @import("../backends/session.zig").RunRequest = .{ .batch = if (compact_policy) 1 else items.len, .sequence = if (compact_policy) total + items.len * 128 else longest, .host_preprocess_bytes = bounded.limit, .pre_admitted_host_bytes = inspection_scope.retainedBytes(), .workspace_bytes = workspace, .output_bytes = items.len * options.dimensions * 4 };
    var permit = try admitWithVisionCacheReclaim(session, if (video_phases) queuedVideoRequest(execution_request, idle_backend) else execution_request, control);
    defer permit.deinit();
    var pool = media_admission.Pool{ .limits = .{ .host_bytes = host, .device_bytes = if (session.backend() == .metal) device else 0, .commands = if (session.backend() == .metal) commands else 0 } };
    defer std.debug.assert(std.meta.eql(pool.snapshot(), media_admission.Resources{}));
    var preparation_guard = if (cohort) try control.enterUninterruptible(session.interruption()) else @import("../execution_control.zig").UninterruptibleGuard{};
    defer preparation_guard.deinit();
    var preparation_wake: std.Io.Event = .unset;
    var producers: [4]*video_model.Prefetch = undefined;
    var producer_count: usize = 0;
    defer if (cohort) releaseVideoBatchPreparations(items, producers[0..producer_count]);
    // Admission and immutable inspection precede producer publication. Decode
    // and preparation can fill bounded queues while this request waits its turn.
    if (cohort) {
        var context = preparation_context;
        if (commands != 0) context = try factory.videoPreparationContext(session, true);
        // Complete shared inspection/pin mutations before any new producer
        // reads those immutable entries on another thread.
        for (items) |item| if (item.ahead == null) {
            const movie = item.movie;
            const configuration = video_model.Configuration{ .sampling = movie.sampling, .selection = movie.selection, .webm = movie.webm, .decoder = options.video_decoder, .cache_pins = &pins, .inspection_scope = &inspection_scope, .pool = &pool, .cache = cache, .coefficients = context.coefficients };
            if (inspection_scope.find(movie.bytes, movie.reader, configuration) == null) _ = try inspection_scope.inspect(movie.bytes, movie.reader, control, configuration, session.backend() == .metal);
        };
        for (items, 0..) |item, index| {
            const movie = item.movie;
            var waits: video_model.DecoderDependencies = @splat(null);
            for (producers[0..index], 0..) |producer, previous| {
                if (dependencies[index] & (@as(u4, 1) << @intCast(previous)) != 0) waits[previous] = producer;
            }
            producers[index] = if (item.ahead) |ahead| ahead.producer.? else try video_model.Prefetch.startConfigured(a, cohort_io.?, context.device, movie.bytes, movie.reader, control, .{ .decoder_dependencies = waits, .sampling = movie.sampling, .selection = movie.selection, .webm = movie.webm, .decoder = options.video_decoder, .cache_pins = &pins, .inspection_scope = &inspection_scope, .pool = &pool, .cache = cache, .coefficients = context.coefficients });
            producer_count += 1;
        }
    }
    if (cohort) try video_model.Prefetch.waitCohortReady(producers[0..producer_count], &preparation_wake, control);
    var execution_waiter = Scheduler.Waiter{};
    if (session.backend() == .metal) options.video_coefficients = (try factory.videoPreparationContext(session, commands != 0)).coefficients;
    var stage_counters = StageLane.Counters{};
    defer collectStageCounters(options.timings, stage_counters);
    var lane = StageLane{ .execution_lane = options.execution_lane, .execution_lane_interactive = options.execution_lane_interactive, .session = session, .gate = lock, .waiter = &execution_waiter, .permit = &permit, .timings = if (options.timings != null) &stage_counters else null, .idle_backend = idle_backend, .cb = undefined, .control = control, .video_phases = video_phases, .composition_request = if (video_phases) try compositionRequest(execution_request, idle_backend, total + items.len * 128) else null };
    defer lane.deinit();
    try lane.prepareBeforeExecution();
    try lane.enterInitial(a, control);
    const managed = &lane.managed.?;
    var composition: ?VideoComposition = if (compact_policy and compactMediaEnabled(&managed.backend)) .{
        .tensor = (try managed.backend.allocUninitF32Shape(&.{ @intCast(total + items.len * 128), 512 })) orelse return error.ResidentImageOperationUnavailable,
        .capacity = total + items.len * 128,
    } else null;
    defer if (composition) |owner| managed.backend.free(owner.tensor);
    options.video_composition = if (composition) |*owner| owner else null;
    if (video_phases) try lane.reserve(null);
    const cb = &managed.backend;
    var rows: [4]PreparedGroup = undefined;
    var prepared: [4]bool = @splat(false);
    defer for (prepared, 0..) |live, index| {
        if (live) rows[index].deinit(a);
    };
    defer if (cb.embedding_stage) |stage| stage.cleanup();
    const Composer = struct {
        a: std.mem.Allocator,
        cb: *const ComputeBackend,
        tokenizer: Tokenizer,
        items: []const VideoBatchItem,
        groups: []const Group,
        options: Options,
        control: Control,
        pool: *media_admission.Pool,
        cache: ?*FrameCache,
        rows: *[4]PreparedGroup,
        prepared: *[4]bool,
        fn ready(raw: *anyopaque, index: usize, encoded: *video_model.Encoded) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.prepare(index, encoded);
        }
        fn prepare(self: *@This(), index: usize, encoded: ?*video_model.Encoded) !void {
            const item = self.items[index];
            var row_options = self.options;
            row_options.video_encoded = encoded;
            row_options.video_prepared_frames = item.prepared_frames;
            self.rows[index] = try prepareGroupWithBudget(self.a, self.cb, self.tokenizer, self.groups[index], row_options, self.control, self.pool, if (encoded == null and item.ahead != null) item.ahead.?.producer else null, self.cache);
            self.prepared[index] = true;
            if (self.options.video_composition) |owner| {
                owner.order[owner.count] = index;
                owner.count += 1;
            } else if (self.cb.embedding_stage != null) if (self.rows[index].tensor) |tensor| {
                self.rows[index].tensor = try StageLane.escapeCurrent(self.cb, tensor);
                self.cb.free(tensor);
            };
            if (encoded == null) if (item.ahead) |ahead| ahead.release();
            if (self.cb.embedding_stage) |stage| {
                try stage.yieldReady();
            }
        }
    };
    var composer = Composer{ .a = a, .cb = cb, .tokenizer = tokenizer, .items = items, .groups = groups[0..items.len], .options = options, .control = control, .pool = &pool, .cache = cache, .rows = &rows, .prepared = &prepared };
    var encoded_rows: [4]video_model.Encoded = @splat(.{});
    defer for (encoded_rows[0..items.len]) |encoded| encoded.deinit(a);
    const shared_vision_batches = if (cohort) try video_model.Prefetch.encodeCohortReady(a, cb, producers[0..producer_count], encoded_rows[0..producer_count], .{ .context = &composer, .ready = Composer.ready }) else 0;
    // Retire preparation permits before backbone admission. The queued error
    // path still owns this same cleanup until successful consumption completes.
    if (cohort) releaseVideoBatchPreparations(items, producers[0..producer_count]);
    producer_count = 0;
    preparation_guard.deinit();
    if (!cohort) for (items, 0..) |_, index| try composer.prepare(index, null);
    const initialized = items.len;
    for (rows[0..initialized]) |row| if (row.ids.len > longest) return error.MemoryBudgetExceeded;
    inspection_scope.deinit();
    const batch_inputs = if (composition) |*owner| try owner.pack(a, cb, rows[0..initialized]) else try packVideoRows(a, cb, rows[0..initialized]);
    defer batch_inputs.deinit(a, cb);
    // Use the established activation/attention envelope over all padded rows.
    // Treating rows as one sequence deliberately overestimates cross-row
    // attention; it can never under-admit a batch with independent masks.
    var encoder_rows = items.len * batch_inputs.sequence;
    if (batch_inputs.compact_input) {
        encoder_rows = 0;
        for (batch_inputs.mask) |value| {
            encoder_rows += @intFromBool(value != 0);
        }
    }
    const phase = try videoBackboneBounds(session.backend() == .metal, encoder_rows, workspace);
    const phase_host = @min(bounded.limit, @max(bounded.live, phase.host));
    try lane.retain(.{ .batch = if (batch_inputs.compact_input) 1 else items.len, .sequence = if (batch_inputs.compact_input) encoder_rows else batch_inputs.sequence, .backend_input_bytes = if (session.backend() == .metal) encoder_rows * 512 * 4 else null, .preprocessing_complete = session.backend() == .metal, .workspace_planned = session.backend() == .metal, .host_preprocess_bytes = phase_host, .workspace_bytes = phase.workspace, .output_bytes = items.len * options.dimensions * 4 });
    bounded.limit = phase_host;
    if (options.video_prepared) |hook| try hook.ready(hook.context);
    const output = try encoder.forwardPackedPooledEmbeddingsCT(cb, a, cfg, batch_inputs.embeddings, batch_inputs.mask, items.len, batch_inputs.sequence, options.dimensions, batch_inputs.compact_input);
    defer cb.free(output);
    const counts = try out.alloc(usize, items.len);
    errdefer out.free(counts);
    for (counts, rows[0..initialized]) |*count, row| count.* = row.ids.len;
    const result_vectors = try readPooledBatch(a, out, cb, output, items.len, options.dimensions);
    errdefer {
        for (result_vectors) |vector| out.free(vector);
        out.free(result_vectors);
    }
    try control.check();
    if (composition) |*owner| {
        var physical_rows: [rows.len][]f32 = undefined;
        @memcpy(physical_rows[0..initialized], result_vectors);
        for (result_vectors, 0..) |*dst, index| dst.* = physical_rows[owner.physicalRow(index)];
    }
    return .{ .vectors = result_vectors, .input_tokens = counts, .execution = if (items.len > 1) .native_batch else .serial, .shared_vision_batches = shared_vision_batches };
}

// Ticket-local planning memory and inspection leases outlive composition.
const CohortGroupPlan = struct {
    memory: @import("../runtime/bounded_allocator.zig").BoundedAllocator,
    videos: @import("embedding_gemma2_video.zig").InspectionScope,
    metadata: ?RunPermit = null,

    fn init(self: *@This(), backing: std.mem.Allocator, group: Group) void {
        self.* = .{ .memory = .{ .backing = backing, .limit = 512 * 1024 * 1024 }, .videos = undefined };
        self.videos = .{ .allocator = self.memory.allocator(), .admitted = group.admittedVideos() };
    }

    fn options(self: *@This(), base: Options) Options {
        var result = base;
        result.video_inspection_scope = &self.videos;
        return result;
    }

    fn deinit(self: *@This()) void {
        self.videos.deinit();
        if (self.metadata) |*permit| permit.deinit();
        std.debug.assert(self.memory.live == 0);
    }
};

/// Cross-request prepared stages share one backbone call after length bucketing.
/// Decode/tower admission is independent of padded encoder admission. Nothing
/// owned by a submitter escapes this synchronous cohort; slots retain identity.
pub fn embedGroupCohort(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, groups: []const Group, options: Options, lock: ?*std.atomic.Mutex, control: Control, errors: []?anyerror) !AudioBatchResult {
    if (groups.len == 0 or groups.len > 4 or errors.len != groups.len or options.video_ahead != null) return error.BatchIncompatible;
    if (session.backend() == .cuda) {
        const policy = factory.getEmbeddingGemma2CudaPolicy(session) orelse return error.BatchIncompatible;
        if (!policy.media_batch) return error.BatchIncompatible;
    }
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = workspaceBackingAllocator(session.backend()), .limit = 512 * 1024 * 1024 };
    const a = bounded.allocator();
    defer std.debug.assert(bounded.live == 0);
    const vectors = try out.alloc([]f32, groups.len);
    @memset(vectors, &.{});
    errdefer {
        for (vectors) |vector| out.free(vector);
        out.free(vectors);
    }
    const counts = try out.alloc(usize, groups.len);
    @memset(counts, 0);
    errdefer out.free(counts);
    @memset(errors, null);
    var indexes: [4]usize = undefined;
    var inspected: usize = 0;
    var host: usize = 64 * 1024 * 1024;
    var workspace: usize = 0;
    var device: usize = 0;
    var commands: u64 = 0;
    var inputs: usize = 0;
    var sequence: usize = 1;
    var has_video = false;
    var retained_rows: usize = 0;
    var storage: [4]CohortGroupPlan = undefined;
    const plans = storage[0..groups.len];
    for (plans, groups) |*plan, group| plan.init(bounded.backing, group);
    defer for (plans) |*plan| plan.deinit();
    for (groups, plans, 0..) |group, *plan, index| {
        try control.check();
        validateExecutionGroupControlled(group, options, session.backend(), control) catch |err| {
            errors[index] = err;
            continue;
        };
        plan.metadata = try admitGroupMetadata(session, group, control);
        const view = inspectGroup(&plan.memory, session, cfg, group, plan.options(options), control) catch |err| {
            if (err == error.SharedAdmissionExceeded or (err == error.OutOfMemory and plan.memory.denied)) return error.MemoryBudgetExceeded;
            if (@import("audio_preparation.zig").abort(err)) return err;
            errors[index] = err;
            continue;
        };
        indexes[inspected] = index;
        inspected += 1;
        host = @max(host, view.bounds.host);
        workspace = @max(workspace, view.bounds.workspace);
        device = @max(device, view.device_bytes);
        commands = @max(commands, view.commands);
        inputs = try std.math.add(usize, inputs, view.input_bytes);
        sequence = @max(sequence, view.bounds.sequence);
        has_video = has_video or view.has_video;
        retained_rows = try std.math.add(usize, retained_rows, @min(options.max_tokens, view.bounds.sequence));
    }
    if (inspected == 0) return .{ .vectors = vectors, .input_tokens = counts, .execution = .serial };
    var execution_waiter = Scheduler.Waiter{};
    // Completed projections from earlier stages remain admitted while the
    // next tower executes. At most four 8192x512 F32 inputs can be retained.
    // Composition may retain projected rows beside composed backbone rows;
    // the fixed margin also covers one independent handoff copy.
    const bounded_groups = boundedGroupPlanning(session.backend(), options);
    const retained = (if (bounded_groups) retained_rows else inspected * 8192) * 512 * @sizeOf(f32);
    workspace = try std.math.add(usize, workspace, retained);
    bounded.limit = host;
    const video_phases = has_video and videoPhaseAdmission(session.backend(), lock);
    const idle_backend = device + 2 * retained + 64 * 1024 * 1024;
    const execution_request: @import("../backends/session.zig").RunRequest = .{ .batch = 1, .sequence = if (boundedVision(session.backend())) 1 else sequence, .input_bytes = inputs, .backend_input_bytes = if (boundedVision(session.backend())) 0 else null, .host_preprocess_bytes = host, .workspace_planned = bounded_groups and !has_video, .workspace_bytes = if (bounded_groups and !has_video) 2 * retained + 64 * 1024 * 1024 else workspace, .output_bytes = inspected * options.dimensions * 4 };
    // A permanently oversized native cohort can use the exact-shape singleton
    // path without recording a failed execution or sampling OS pressure.
    if (session.backend() == .native and !try session.fitsRun(execution_request)) return error.BatchIncompatible;
    var permit = try admitWithVisionCacheReclaim(session, if (video_phases) queuedVideoRequest(execution_request, idle_backend) else execution_request, control);
    defer permit.deinit();
    var pool = media_admission.Pool{ .limits = .{ .host_bytes = host, .device_bytes = if (session.backend() == .metal) device else 0, .commands = if (session.backend() == .metal) commands else 0 } };
    defer std.debug.assert(std.meta.eql(pool.snapshot(), media_admission.Resources{}));
    var guard = if (has_video) try control.enterUninterruptible(session.interruption()) else @import("../execution_control.zig").UninterruptibleGuard{};
    defer guard.deinit();
    var stage_counters = StageLane.Counters{};
    defer collectStageCounters(options.timings, stage_counters);
    var lane = StageLane{ .execution_lane = options.execution_lane, .execution_lane_interactive = options.execution_lane_interactive, .session = session, .gate = lock, .waiter = &execution_waiter, .permit = &permit, .timings = if (options.timings != null) &stage_counters else null, .idle_backend = if (video_phases) idle_backend else device + retained, .cb = undefined, .control = control, .video_phases = video_phases, .composition_request = if (video_phases) try compositionRequest(execution_request, idle_backend, retained_rows) else null };
    defer lane.deinit();
    try lane.prepareBeforeExecution();
    try lane.enterInitial(a, control);
    const managed = &lane.managed.?;
    const cb = &managed.backend;
    var cache = FrameCache{ .allocator = workspaceBackingAllocator(session.backend()), .session = session, .control = control };
    defer cache.deinit();
    var scheduler = CohortReady{ .a = a, .out = out, .session = session, .cb = cb, .lane = &lane, .tokenizer = tokenizer, .groups = groups, .indexes = indexes[0..inspected], .options = options, .plans = plans, .control = control, .errors = errors, .permit = &permit, .pool = &pool, .cache = &cache, .vectors = vectors, .counts = counts, .inputs = inputs, .host = host, .retained = retained };
    var media_parts = projectCohortParts(a, session, cb, groups, indexes[0..inspected], options, control, &permit, errors, &scheduler) catch |failure| {
        const err = if (failure == error.SharedAdmissionExceeded or (failure == error.OutOfMemory and bounded.denied)) error.MemoryBudgetExceeded else failure;
        if (!isPreparationPressure(err)) return err;
        preserveCompletedGroups(vectors, errors, indexes[0..inspected], err);
        return .{ .vectors = vectors, .input_tokens = counts, .execution = scheduler.observation.execution(scheduler.observation.native_items + scheduler.observation.serial_items) };
    };
    defer media_parts.deinit(a, cb);
    return .{ .vectors = vectors, .input_tokens = counts, .execution = scheduler.observation.execution(scheduler.observation.native_items + scheduler.observation.serial_items) };
}

fn cohortGroupReady(group: Group, parts: []const ?SoftTokens, options: Options) bool {
    for (group.content, 0..) |part, p| {
        const eligible = ((part == .image or part == .raster) and options.resident_images) or ((part == .audio or part == .pcm) and options.resident_audio);
        if (eligible and parts[p] == null) return false;
    }
    return true;
}

test "embeddinggemma2 cohort readiness respects every required modality and execution policy" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const parts = [_]Part{ .{ .text = "query" }, .{ .image = "image" }, .{ .audio = .{ .bytes = "audio" } } };
    const group = Group{ .content = &parts };
    var projected: [3]?SoftTokens = @splat(null);
    try std.testing.expect(!cohortGroupReady(group, &projected, .{}));
    projected[1] = .{ .id = 258880, .embeddings = &.{}, .tokens = 1 };
    try std.testing.expect(!cohortGroupReady(group, &projected, .{}));
    projected[2] = .{ .id = 258881, .embeddings = &.{}, .tokens = 1 };
    try std.testing.expect(cohortGroupReady(group, &projected, .{}));
    projected = @splat(null);
    try std.testing.expect(cohortGroupReady(group, &projected, .{ .resident_images = false, .resident_audio = false }));
    try std.testing.expect(cohortGroupReady(.{ .content = parts[0..1] }, projected[0..1], .{}));
}

/// Execute ready groups while the next CPU preparation wave is running. GPU
/// work stays on the existing single leased backend; this is pipeline overlap,
/// not concurrent encoders. Result ownership remains with original indexes.
const CohortReady = struct {
    a: std.mem.Allocator,
    out: std.mem.Allocator,
    session: Session,
    cb: *const ComputeBackend,
    lane: *StageLane,
    tokenizer: Tokenizer,
    groups: []const Group,
    indexes: []const usize,
    options: Options,
    plans: []CohortGroupPlan,
    control: Control,
    errors: []?anyerror,
    permit: *RunPermit,
    pool: *media_admission.Pool,
    cache: *FrameCache,
    vectors: [][]f32,
    counts: []usize,
    inputs: usize,
    host: usize,
    retained: usize,
    deferred: [4]bool = @splat(false),
    done: [4]bool = @splat(false),
    observation: BatchExecution.Observation = .{},

    fn run(self: *CohortReady, parts: *CohortParts, force: bool) !void {
        var entered = false;
        defer if (entered) if (self.cb.embedding_stage) |stage| stage.pause() catch {};
        const a = self.a;
        const out = self.out;
        const session = self.session;
        const cb = self.cb;
        const tokenizer = self.tokenizer;
        const groups = self.groups;
        const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
        const options = self.options;
        const control = self.control;
        const errors = self.errors;
        const permit = self.permit;
        const pool = self.pool;
        const cache = self.cache;
        const vectors = self.vectors;
        const counts = self.counts;
        const inputs = self.inputs;
        const host = self.host;
        const retained = self.retained;
        var ready: [4]usize = undefined;
        var ready_count: usize = 0;
        var pending: usize = 0;
        for (self.indexes) |index| {
            if (self.done[index]) continue;
            if (errors[index] != null) {
                self.done[index] = true;
                if (!entered) if (cb.embedding_stage) |stage| {
                    try stage.acquire();
                    entered = true;
                };
                parts.releaseGroup(a, cb, index);
                continue;
            }
            pending += 1;
            if (!cohortGroupReady(groups[index], parts.parts[index], options)) continue;
            ready[ready_count] = index;
            ready_count += 1;
        }
        if (ready_count == 0) return;
        // Coalesce a singleton for at most one preparation wave. This keeps
        // small mixed requests from degenerating into one backbone per item,
        // while a slow remaining group cannot indefinitely delay ready work.
        if (!force and ready_count == 1 and pending > 1 and !self.deferred[ready[0]]) {
            self.deferred[ready[0]] = true;
            return;
        }
        if (!entered) if (cb.embedding_stage) |stage| {
            try stage.acquire();
            entered = true;
        };
        for (ready[0..ready_count]) |index| self.done[index] = true;
        if (@import("antfly_platform").env.getenvBool("ANTFLY_GEMMA4_GROUP_BROKER_TRACE")) std.debug.print("gemma4-group-ready items={d} indexes={any}\n", .{ ready_count, ready[0..ready_count] });
        var rows: [4]PreparedGroup = undefined;
        var owners: [4]usize = undefined;
        var prepared: usize = 0;
        defer for (rows[0..prepared]) |row| row.deinit(a);
        for (ready[0..ready_count]) |index| {
            try control.check();
            if (errors[index] != null) continue;
            if (cb.embedding_stage) |stage| try stage.workspace(null);
            rows[prepared] = (if (cb.kind() == .cuda) prepareCudaProjectedGroup(a, cb, tokenizer, groups[index], options, control, parts.parts[index]) else prepareGroupCombined(a, cb, tokenizer, groups[index], self.plans[index].options(options), control, pool, null, cache, parts.parts[index])) catch |err| {
                if (err == error.SharedAdmissionExceeded) {
                    errors[index] = error.MemoryBudgetExceeded;
                    continue;
                }
                if (@import("audio_preparation.zig").abort(err)) return err;
                errors[index] = err;
                continue;
            };
            if (cb.embedding_stage != null) if (rows[prepared].tensor) |tensor| {
                rows[prepared].tensor = StageLane.escapeCurrent(cb, tensor) catch |err| {
                    rows[prepared].deinit(a);
                    return err;
                };
                cb.free(tensor);
            };
            counts[index] = rows[prepared].ids.len;
            owners[prepared] = index;
            prepared += 1;
        }
        // Stable insertion sort over a tiny cohort; public results retain input order.
        for (0..prepared) |i| {
            var j = i;
            while (j > 0 and rows[j].ids.len < rows[j - 1].ids.len) : (j -= 1) {
                std.mem.swap(PreparedGroup, &rows[j], &rows[j - 1]);
                std.mem.swap(usize, &owners[j], &owners[j - 1]);
            }
        }
        const observation = &self.observation;
        const Phase = struct { offset: usize, count: usize };
        var phases: [4]Phase = undefined;
        var phase_count: usize = 0;
        var peak = @import("../runtime/tier/memory.zig").AdmissionAmounts{};
        var offset: usize = 0;
        while (offset < prepared) {
            var lengths: [4]usize = undefined;
            for (rows[offset..prepared], lengths[0 .. prepared - offset]) |row, *length| length.* = row.ids.len;
            var take = text_admission.cohortCount(lengths[0 .. prepared - offset], 4, encoder.compactRowsEnabled(cb.kind() == .metal));
            if (take == 0) return error.EmbeddingInputTooLong;
            const plan = ReadyRequest{ .backend = cb.kind(), .rows = rows[offset..prepared], .inputs = inputs, .host = host, .retained = retained, .prepared = prepared, .max_tokens = options.max_tokens, .dimensions = options.dimensions, .force = force };
            var request = try plan.request(take);
            while (take > 1 and !try session.fitsRun(request)) {
                take -= 1;
                request = try plan.request(take);
            }
            if (session.run_admission) |admission| {
                const needed = try admission.estimateRequest(request, session.outputInfo());
                inline for (@typeInfo(@TypeOf(peak)).@"struct".field_names) |name| @field(peak, name) = @max(@field(peak, name), @field(needed, name));
            }
            phases[phase_count] = .{ .offset = offset, .count = take };
            phase_count += 1;
            offset += take;
        }
        if (cb.kind() == .cuda and force) {
            // No producer/tower remains. Release the completed preparation
            // peak before acquiring any batch supplement. Reductions never
            // borrow capacity; the supplement covers dimensions that grow.
            if (permit.lease) |*lease| {
                var remaining = peak;
                inline for (@typeInfo(@TypeOf(peak)).@"struct".field_names) |name|
                    @field(remaining, name) = @min(@field(remaining, name), @field(lease.amounts, name));
                try lease.retain(remaining);
            }
        }
        if (self.lane.video_phases) try self.lane.reserve(0);
        for (phases[0..phase_count]) |phase| {
            offset = phase.offset;
            const end = offset + phase.count;
            while (offset < end) {
                const plan = ReadyRequest{ .backend = cb.kind(), .rows = rows[offset..end], .inputs = inputs, .host = host, .retained = retained, .prepared = prepared, .max_tokens = options.max_tokens, .dimensions = options.dimensions, .force = force };
                var admitted = self.lane.admitReady(end - offset, plan, ReadyRequest.request) catch |err| {
                    if (!isPreparationPressure(err)) return err;
                    // No remaining singleton fits. Publish its indexed error;
                    // completed peers and all other prepared rows remain owned.
                    errors[owners[offset]] = err;
                    offset += 1;
                    continue;
                };
                defer admitted.permit.deinit();
                const take = admitted.count;
                var packed_rows = try packVideoRows(a, cb, rows[offset..][0..take]);
                defer packed_rows.deinit(a, cb);
                const compact = if (@import("build_options").enable_cuda and cb.kind() == .cuda) try runCudaPackedGroups(a, out, self.lane, cfg, &packed_rows, take, options.dimensions) else read: {
                    const output = try encoder.forwardPackedPooledEmbeddingsCT(cb, a, cfg, packed_rows.embeddings, packed_rows.mask, take, packed_rows.sequence, options.dimensions, packed_rows.compact_input);
                    defer cb.free(output);
                    break :read try readPooledBatch(a, out, cb, output, take, options.dimensions);
                };
                defer out.free(compact);
                for (compact, owners[offset..][0..take]) |vector, index| vectors[index] = vector;
                observation.record(take);
                offset += take;
            }
        }
        for (ready[0..ready_count]) |index| parts.releaseGroup(a, cb, index);
    }
};

/// The same physical request is used for policy planning and live admission.
const ReadyRequest = struct {
    backend: @import("../ops/ops.zig").BackendKind,
    rows: []const PreparedGroup,
    inputs: usize,
    host: usize,
    retained: usize,
    prepared: usize,
    max_tokens: usize,
    dimensions: usize,
    force: bool,
    fn request(self: @This(), take: usize) !@import("../backends/session.zig").RunRequest {
        var longest: usize = 0;
        var active: usize = 0;
        for (self.rows[0..take]) |row| {
            longest = @max(longest, row.ids.len);
            for (row.mask) |value| active += @intFromBool(value != 0);
        }
        const compact = encoder.compactRowsEnabled(self.backend == .metal);
        const physical = if (compact) active else take * longest;
        return .{ .batch = if (compact) 1 else take, .sequence = if (compact) active else longest, .input_bytes = self.inputs, .workspace_planned = self.backend == .metal, .backend_input_bytes = physical * 512 * 4, .host_preprocess_bytes = if (self.backend == .cuda and self.force) 1024 * 1024 + self.prepared * self.max_tokens * 16 else self.host, .workspace_bytes = (if (self.backend == .cuda) try cudaEncoderWorkspace(longest, take) else 256 * 1024 * 1024 + physical * 192 * 1024) + self.retained, .preprocessing_complete = self.backend == .cuda, .output_bytes = take * self.dimensions * @sizeOf(f32) };
    }
};

fn preserveCompletedGroups(vectors: [][]f32, errors: []?anyerror, indexes: []const usize, failure: anyerror) void {
    for (indexes) |index| if (vectors[index].len == 0 and errors[index] == null) {
        errors[index] = failure;
    };
}

const CohortParts = struct {
    parts: [4][]?SoftTokens = @splat(&.{}),
    fn releaseGroup(self: *CohortParts, a: std.mem.Allocator, cb: *const ComputeBackend, index: usize) void {
        for (self.parts[index]) |*part| if (part.*) |value| {
            a.free(value.embeddings);
            if (value.tensor) |tensor| cb.free(tensor);
            part.* = null;
        };
    }
    fn deinit(self: *CohortParts, a: std.mem.Allocator, cb: *const ComputeBackend) void {
        for (self.parts) |parts| {
            for (parts) |part| if (part) |value| {
                a.free(value.embeddings);
                if (value.tensor) |tensor| cb.free(tensor);
            };
            a.free(parts);
        }
    }
};
const PartRef = struct { group: usize, part: usize, image: bool };
fn mixedWaveEnd(refs: []const PartRef, start: usize) usize {
    var end = start + 1;
    while (end < refs.len and end - start < 4 and refs[end].image == refs[start].image) : (end += 1) {}
    return end;
}

test "embeddinggemma2 preparation waves cross modality boundaries without mixing tower batches" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const refs = [_]PartRef{
        .{ .group = 0, .part = 0, .image = true },
        .{ .group = 1, .part = 0, .image = true },
        .{ .group = 2, .part = 0, .image = false },
        .{ .group = 3, .part = 0, .image = false },
    };
    try std.testing.expectEqual(@as(usize, 2), mixedWaveEnd(&refs, 0));
    try std.testing.expectEqual(@as(usize, 4), mixedWaveEnd(&refs, 2));
}
/// CPU-only producer. No backend/model state enters the worker. Its own shared
/// lease and allocator bound the one future wave until join and destruction.
const MixedWave = struct {
    session: Session,
    groups: []const Group,
    refs: []const PartRef,
    control: Control,
    image: bool,
    max_audio_decode_working_bytes: usize = @import("audio.zig").default_decode_working_bytes,
    budget: @import("../runtime/bounded_allocator.zig").BoundedAllocator = .{ .backing = std.heap.smp_allocator, .limit = 64 * 1024 * 1024 },
    allocation_exceeded_budget: bool = false,
    permit: ?RunPermit = null,
    thread: ?std.Thread = null,
    failure: ?anyerror = null,
    errors: [4]?anyerror = @splat(null),
    images: [4]projector.PreparedImage = undefined,
    audio: [4]projector.PreparedAudio = undefined,
    indexes: [4]usize = undefined,
    count: usize = 0,
    fn allocator(self: *MixedWave) std.mem.Allocator {
        self.budget.failure_context = self;
        self.budget.allocation_failed = allocationFailed;
        return self.budget.allocator();
    }
    fn allocationFailed(raw: ?*anyopaque, failure: @import("../runtime/bounded_allocator.zig").BoundedAllocator.AllocationFailure) void {
        const self: *MixedWave = @ptrCast(@alignCast(raw.?));
        self.allocation_exceeded_budget = failure.kind == .declared_limit;
    }
    fn run(self: *MixedWave) void {
        self.prepare() catch |err| {
            self.failure = if (err == error.OutOfMemory and self.allocation_exceeded_budget) error.MemoryBudgetExceeded else err;
            return;
        };
        self.groupGeometry();
    }
    fn prepare(self: *MixedWave) !void {
        try self.control.check();
        if (self.image) {
            var decoded: usize = 0;
            for (self.refs, 0..) |ref, index| {
                const part = self.groups[ref.group].content[ref.part];
                if (part == .image) {
                    const header = self.groups[ref.group].imageInfo(ref.part) catch |err| {
                        if (@import("audio_preparation.zig").abort(err)) return err;
                        self.errors[index] = err;
                        continue;
                    };
                    decoded = try std.math.add(usize, decoded, try @import("image.zig").sourceDecodeWorkingBytes(header.width, header.height));
                }
            }
            if (self.budget.limit == 64 * 1024 * 1024) self.budget.limit = @min(@as(usize, 512 * 1024 * 1024), try std.math.add(usize, 64 * 1024 * 1024, decoded));
        }
        self.permit = try admitHostPreprocess(self.session, self.budget.limit, self.control);
        const a = self.allocator();
        const scope = @import("antfly_image").work_control.Scope.enter(self.control.imageWorkControl());
        defer scope.deinit();
        for (self.refs, 0..) |ref, index| {
            try self.control.check();
            if (self.errors[index] != null) continue;
            const part = self.groups[ref.group].content[ref.part];
            if (self.image) {
                self.images[self.count] = (if (part == .raster) projector.prepareEmbeddingGemma2RasterForBackend(a, part.raster, self.session.backend()) else projector.prepareEmbeddingGemma2ImageForBackend(a, part.image, self.session.backend())) catch |err| {
                    if (@import("audio_preparation.zig").abort(err)) return err;
                    self.errors[index] = err;
                    continue;
                };
            } else {
                self.audio[self.count] = (if (part == .pcm) projector.prepareEmbeddingGemma2AudioPcmWithPacking(a, part.pcm, self.session.backend() != .native) else projector.prepareEmbeddingGemma2AudioForBackendBounded(a, part.audio.bytes, part.audio.decode_options, self.session.backend(), self.max_audio_decode_working_bytes)) catch |err| {
                    if (@import("audio_preparation.zig").abort(err)) return err;
                    self.errors[index] = err;
                    continue;
                };
            }
            self.indexes[self.count] = index;
            self.count += 1;
        }
    }
    fn groupGeometry(self: *MixedWave) void {
        // Stable in-wave bucketing leaves source/error slots untouched and
        // never extends the bounded preparation window or waits for more work.
        if (!self.image) return;
        var i: usize = 1;
        while (i < self.count) : (i += 1) {
            const image = self.images[i];
            const slot = self.indexes[i];
            const key = projector.embeddingGemma2GeometryKey(image.geometry);
            var j = i;
            while (j > 0 and projector.embeddingGemma2GeometryKey(self.images[j - 1].geometry) > key) : (j -= 1) {
                self.images[j] = self.images[j - 1];
                self.indexes[j] = self.indexes[j - 1];
            }
            self.images[j] = image;
            self.indexes[j] = slot;
        }
    }
    fn start(self: *MixedWave) bool {
        if (comptime @import("builtin").single_threaded or @import("builtin").cpu.arch.isWasm()) {
            self.run();
            return false;
        }
        self.thread = std.Thread.spawn(.{}, run, .{self}) catch {
            self.run();
            return false;
        };
        return true;
    }
    fn join(self: *MixedWave) void {
        if (comptime !@import("builtin").single_threaded and !@import("builtin").cpu.arch.isWasm()) if (self.thread) |thread| {
            thread.join();
            self.thread = null;
        };
    }
    fn deinit(self: *MixedWave) void {
        self.join();
        if (self.image) {
            for (self.images[0..self.count]) |*image| image.deinit();
        } else {
            for (self.audio[0..self.count]) |*audio| audio.deinit();
        }
        self.count = 0;
        if (self.permit) |*permit| permit.deinit();
        self.permit = null;
        std.debug.assert(self.budget.live == 0);
    }
};
fn projectCohortParts(a: std.mem.Allocator, session: Session, cb: *const ComputeBackend, groups: []const Group, indexes: []const usize, options: Options, control: Control, base: *RunPermit, errors: []?anyerror, scheduler: *CohortReady) !CohortParts {
    var result = CohortParts{};
    errdefer result.deinit(a, cb);
    defer if (cb.embedding_stage) |stage| stage.cleanup();
    for (indexes) |index| {
        result.parts[index] = try a.alloc(?SoftTokens, groups[index].content.len);
        @memset(result.parts[index], null);
    }
    var refs: [256]PartRef = undefined;
    var count: usize = 0;
    for ([_]bool{ true, false }) |image| {
        for (indexes) |index| for (groups[index].content, 0..) |part, p| {
            if (errors[index] != null) continue;
            const eligible = if (image) (part == .image or part == .raster) else (part == .audio or part == .pcm);
            if (eligible and (if (image) options.resident_images else options.resident_audio)) {
                refs[count] = .{ .group = index, .part = p, .image = image };
                count += 1;
            }
        };
    }
    var waves: [2]MixedWave = undefined;
    var live: [2]bool = @splat(false);
    defer for (&waves, live) |*wave, active| if (active) wave.deinit();
    var current: usize = 0;
    var offset: usize = 0;
    if (count == 0) {
        try scheduler.run(&result, true);
        return result;
    }
    waves[0] = .{ .session = session, .groups = groups, .refs = refs[0..mixedWaveEnd(refs[0..count], 0)], .control = control, .image = refs[0].image, .max_audio_decode_working_bytes = options.max_audio_decode_working_bytes };
    live[0] = true;
    if (options.prepare_ahead) {
        _ = waves[0].start();
    } else waves[0].run();
    // Text-only or non-resident groups can run while the first CPU wave
    // prepares, rather than delaying that producer behind the backbone.
    try scheduler.run(&result, false);
    while (offset < count) {
        const wave = &waves[current];
        const image = wave.image;
        if (cb.embedding_stage) |stage| try stage.pause();
        wave.join();
        if (wave.failure) |err| return err;
        for (wave.refs, wave.errors[0..wave.refs.len]) |ref, err| if (err) |failure| {
            errors[ref.group] = failure;
        };
        const next = 1 - current;
        const end = offset + wave.refs.len;
        if (end < count) {
            waves[next] = .{ .session = session, .groups = groups, .refs = refs[end..mixedWaveEnd(refs[0..count], end)], .control = control, .image = refs[end].image, .max_audio_decode_working_bytes = options.max_audio_decode_working_bytes };
            live[next] = true;
            const spawned = if (options.prepare_ahead) waves[next].start() else blk: {
                waves[next].run();
                break :blk false;
            };
            if (@import("antfly_platform").env.getenvBool("ANTFLY_GEMMA4_GROUP_BROKER_TRACE")) std.debug.print("gemma4-group-prepare overlap={}\n", .{spawned});
        }
        if (wave.count != 0) {
            if (cb.embedding_stage) |stage| try stage.acquire();
            const scratch = if (image) try preparedVisionScratch(session, wave.images[0..wave.count], 2 * 1024 * 1024 * 1024, control) else audioRunRequest(session.backend(), 0, 0, wave.count).workspace_bytes;
            var supplement = phase: {
                const admission = session.run_admission orelse break :phase scheduler.lane.emptyPhase();
                if (image) break :phase scheduler.lane.emptyPhase();
                var request = base.request.?;
                // The tower overlaps the projected rows in the inspected cohort.
                const retained_bytes = if (boundedGroupPlanning(session.backend(), options))
                    scheduler.retained
                else
                    try std.math.mul(usize, groups.len, 8192 * 512 * @sizeOf(f32));
                request.workspace_bytes = @max(request.workspace_bytes, try std.math.add(usize, scratch, retained_bytes));
                break :phase try scheduler.lane.admitPhaseScoped(try admission.estimateRequest(request, session.outputInfo()), scheduler.lane.credit());
            };
            defer supplement.deinit();
            var audio: [4]*const projector.PreparedAudio = undefined;
            if (!image) {
                for (wave.audio[0..wave.count], audio[0..wave.count]) |*clip, *dest| dest.* = clip;
            }
            var projected = if (image) try projectPreparedImages(true, cb, a, wave.images[0..wave.count], scratch, base, control, options.timings, null, scheduler.retained, scheduler.lane.credit(), scheduler.lane) else try projector.encodePreparedEmbeddingGemma2AudioBatchResident(cb, a, audio[0..wave.count]);
            var projection_owned = true;
            defer if (projection_owned) projected.deinit() else projected.allocator.free(projected.tokens_per_image);
            if (@import("antfly_platform").env.getenvBool("ANTFLY_GEMMA4_GROUP_BROKER_TRACE")) std.debug.print("gemma4-group-tower kind={s} items={d}\n", .{ if (image) "image" else "audio", projected.max_batch_executed });
            var first: usize = 0;
            for (projected.tokens_per_image, wave.indexes[0..wave.count]) |tokens, slot| {
                const ref = wave.refs[slot];
                if (errors[ref.group] != null) {
                    first += tokens;
                    continue;
                }
                var total: usize = tokens;
                for (result.parts[ref.group]) |part| if (part) |value| {
                    total += value.tokens;
                };
                if (total > 8192) {
                    errors[ref.group] = error.EmbeddingInputTooLong;
                    first += tokens;
                    continue;
                }
                const escaped = if (!image and wave.count == 1 and projected.output_ownership == .completed_fresh_destination) whole: {
                    if (cb.embedding_stage != null) {
                        if (cb.kind() == .cuda) {
                            try scheduler.lane.prepareCudaInputHandoff(&projected.embeddings);
                        } else {
                            try scheduler.lane.retainProjectedOutput(&projected);
                        }
                    }
                    projection_owned = false;
                    break :whole projected.embeddings;
                } else sliced: {
                    const view = try cb.sliceRows2D(a, projected.embeddings, first, tokens, 512);
                    if (cb.embedding_stage == null) break :sliced view;
                    defer cb.free(view);
                    break :sliced try StageLane.escapeCurrent(cb, view);
                };
                result.parts[ref.group][ref.part] = .{ .id = if (image) 258880 else 258881, .embeddings = &.{}, .tensor = escaped, .tokens = tokens };
                first += tokens;
            }
        }
        if (cb.embedding_stage) |stage| try stage.pause();
        // Projection owns its device output. Release CPU preparation and its
        // admission before the backbone competes with the next producer wave.
        wave.deinit();
        live[current] = false;
        try scheduler.run(&result, end == count);
        offset = end;
        current = next;
    }
    return result;
}

fn prepareCudaProjectedGroup(a: std.mem.Allocator, cb: *const ComputeBackend, tokenizer: Tokenizer, group: Group, options: Options, control: Control, projected: []const ?SoftTokens) !PreparedGroup {
    const content = @import("embedding_gemma2_content.zig");
    const parts = try a.alloc(content.Part, group.content.len);
    defer a.free(parts);
    const rows = try a.alloc(?content.Projected, parts.len);
    defer a.free(rows);
    for (group.content, parts, projected, rows) |part, *dest, soft, *row| {
        dest.* = switch (part) {
            .text => |text| .{ .text = text },
            .image => |image| .{ .image = image },
            .audio => |clip| .{ .audio = clip },
            else => return error.BatchIncompatible,
        };
        row.* = if (soft) |value| .{ .tensor = value.tensor orelse return error.BatchIncompatible, .tokens = value.tokens } else null;
    }
    const prefix = if (group.title) |title| try std.fmt.allocPrint(a, "title: {s} | text: ", .{title}) else try a.dupe(u8, try encoder.taskPrefix(options.task_type));
    defer a.free(prefix);
    const prepared = try content.prepareResidentProjected(cb, a, tokenizer, prefix, parts, options.max_tokens, options.max_audio_decode_working_bytes, control, rows);
    // Transfer all owned fields; no tower output is downloaded for composition.
    return .{ .ids = prepared.input_ids, .mask = prepared.attention_mask, .embeddings = prepared.input_embeddings, .tensor = prepared.resident_embeddings, .backend = cb };
}
fn runCudaPackedGroups(a: std.mem.Allocator, out: std.mem.Allocator, lane: *StageLane, cfg: encoder.Config, rows: *ResidentPackedGroups, batch: usize, dimensions: usize) ![][]f32 {
    try lane.prepareCudaInputHandoff(&rows.embeddings);
    const values = try lane.runResidentEmbeddingEncoder(a, cfg.resident orelse return error.UnsupportedEmbeddingGemma2Backend, rows.embeddings, rows.mask, batch, rows.sequence, dimensions, true);
    return takePooledRows(a, out, values, batch, dimensions, false);
}

fn packVideoRows(a: std.mem.Allocator, cb: *const ComputeBackend, rows: []const PreparedGroup) !ResidentPackedGroups {
    if (encoder.compactRowsEnabled(cb.kind() == .metal)) return packCompactPreparedRows(a, cb, rows);
    var sequence: usize = 0;
    for (rows) |row| sequence = @max(sequence, row.ids.len);
    const mask = try a.alloc(i64, sequence * rows.len);
    errdefer a.free(mask);
    @memset(mask, 0);
    const use_cuda = @import("build_options").enable_cuda and cb.kind() == .cuda;
    const input = if (use_cuda) try @import("../ops/cuda/cuda_compute.zig").CudaCompute.embeddingGemma2Composition(cb, try std.math.mul(usize, sequence, rows.len)) else (try cb.allocUninitF32Shape(&.{ @intCast(sequence * rows.len), 512 })) orelse return error.ResidentImageOperationUnavailable;
    errdefer cb.free(input);
    var padding: usize = 0;
    for (rows) |row| padding = @max(padding, sequence - row.ids.len);
    var zero_tensor: ?CT = null;
    defer if (zero_tensor) |tensor| cb.free(tensor);
    if (padding != 0 and !use_cuda) {
        const zeros = try a.alloc(f32, padding * 512);
        defer a.free(zeros);
        @memset(zeros, 0);
        zero_tensor = try cb.fromFloat32Shape(zeros, &.{ @intCast(padding), 512 });
    }
    for (rows, 0..) |row, index| {
        if (row.mask.len != row.ids.len) return error.InvalidInputShape;
        @memcpy(mask[index * sequence ..][0..row.mask.len], row.mask);
        if (sequence > row.ids.len and !use_cuda) {
            if (!try cb.copyRows2D(a, input, index * sequence + row.ids.len, zero_tensor.?, 0, sequence - row.ids.len, 512)) return error.UnsupportedPrimitiveOp;
        }
        const source = row.tensor orelse if (row.embeddings) |values|
            try cb.fromFloat32Shape(values, &.{ @intCast(row.ids.len), 512 })
        else blk: {
            // Text-only members have IDs rather than preprojected media rows.
            const weight = try cb.getWeight("language_model.embed_tokens.weight");
            defer cb.free(weight);
            const raw = try cb.embeddingLookup(weight, row.ids, row.ids.len, 512);
            defer cb.free(raw);
            break :blk (try cb.multiplyScalar(raw, @sqrt(@as(f32, 512)))) orelse return error.EmbeddingGemma2OperationUnavailable;
        };
        defer if (row.tensor == null) cb.free(source);
        if (!try cb.copyRows2D(a, input, index * sequence, source, 0, row.ids.len, 512)) return error.UnsupportedPrimitiveOp;
    }
    return .{ .embeddings = input, .mask = mask, .sequence = sequence };
}

fn packCompactPreparedRows(a: std.mem.Allocator, cb: *const ComputeBackend, rows: []const PreparedGroup) !ResidentPackedGroups {
    if (rows.len == 0 or rows.len > 4) return error.InvalidInputShape;
    var sequence: usize = 0;
    var active: usize = 0;
    for (rows) |row| {
        if (row.mask.len != row.ids.len or row.ids.len == 0 or row.ids.len > 8192) return error.InvalidInputShape;
        sequence = @max(sequence, row.ids.len);
        var count: usize = 0;
        for (row.mask) |value| {
            if (value != 0 and value != 1) return error.InvalidAttentionMask;
            count += @intFromBool(value != 0);
        }
        if (count == 0) return error.EmptyEmbeddingInput;
        active += count;
    }
    if (active > 8192) return error.EmbeddingInputTooLong;
    const mask = try a.alloc(i64, rows.len * sequence);
    errdefer a.free(mask);
    @memset(mask, 0);
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(active), 512 })) orelse return error.ResidentImageOperationUnavailable;
    errdefer cb.free(output);
    var destination: usize = 0;
    for (rows, 0..) |row, item| {
        @memcpy(mask[item * sequence ..][0..row.mask.len], row.mask);
        const source = row.tensor orelse if (row.embeddings) |values| try cb.fromFloat32Shape(values, &.{ @intCast(row.ids.len), 512 }) else {
            var count: usize = 0;
            for (row.mask) |value| count += @intFromBool(value != 0);
            const ids = try a.alloc(i64, count);
            defer a.free(ids);
            var at: usize = 0;
            for (row.ids, row.mask) |id, valid| if (valid != 0) {
                ids[at] = id;
                at += 1;
            };
            const weight = try cb.getWeight("language_model.embed_tokens.weight");
            defer cb.free(weight);
            const raw = try cb.embeddingLookup(weight, ids, count, 512);
            defer cb.free(raw);
            const scaled = (try cb.multiplyScalar(raw, @sqrt(@as(f32, 512)))) orelse return error.ResidentImageOperationUnavailable;
            defer cb.free(scaled);
            if (!try cb.copyRows2D(a, output, destination, scaled, 0, count, 512)) return error.UnsupportedPrimitiveOp;
            destination += count;
            continue;
        };
        defer if (row.tensor == null) cb.free(source);
        var cursor: usize = 0;
        while (cursor < row.mask.len) {
            if (row.mask[cursor] == 0) {
                cursor += 1;
                continue;
            }
            const first = cursor;
            while (cursor < row.mask.len and row.mask[cursor] != 0) : (cursor += 1) {}
            if (!try cb.copyRows2D(a, output, destination, source, first, cursor - first, 512)) return error.UnsupportedPrimitiveOp;
            destination += cursor - first;
        }
    }
    return .{ .embeddings = output, .mask = mask, .sequence = sequence, .compact_input = true };
}

/// One clip produces one pooled vector. All decoded pixels, projected frame rows,
/// and encoder inputs remain on CUDA; only the final requested vector is read back.
fn embedVideo(a: std.mem.Allocator, session: Session, tokenizer: Tokenizer, bytes: []const u8, cached: ?*const @import("embedding_gemma2_video.zig").PixelInspection, options: Options, lock: ?*std.atomic.Mutex, control: ?Control) !Result {
    if (comptime !@import("build_options").enable_cuda or @import("builtin").os.tag != .linux) return error.UnsupportedVideoBackend;
    if (session.backend() != .cuda) return error.UnsupportedVideoBackend;
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    if (!cfg.vision) return error.NoVisionSession;
    const effective = control orelse Control{};
    try effective.check();
    // Bound container metadata before allocating it, without charging the
    // compressed MP4 as device input or opening the decoder before admission.
    if (cached) |item| if (!item.matches(bytes) or item.sampling != .reference) return error.InvalidVideoReaderSelection;
    const shared = if (cached) |item| if (item.cuda_only) |*prepared| prepared else null else null;
    const reference = if (cached) |item| if (item.reference) |*ref| ref else null else null;
    if (cached != null and shared == null and reference == null) return error.InvalidVideoInput;
    const preflight = if (cached != null) bytes.len else try std.math.add(usize, bytes.len, 128 * 1024 * 1024);
    var host_permit = try session.admitHostPreprocess(preflight);
    defer host_permit.deinit();
    const Check = struct {
        fn check(raw: ?*const anyopaque) anyerror!void {
            const c: *const Control = @ptrCast(@alignCast(raw.?));
            try c.check();
        }
    };
    var local: @import("../ops/cuda/video.zig").PreparedEmbedding = undefined;
    const prepared = shared orelse blk: {
        local.initWithSharedPlan(a, bytes, .{ .context = &effective, .check_fn = Check.check }, reference) catch |err| return videoInputError(err);
        break :blk &local;
    };
    var local_live = shared == null;
    defer if (local_live) local.deinit();
    const inspected = prepared.inspection;
    const retained = prepared.retainedBytes();
    if (local_live and reference == null) try host_permit.retainHostBytes(retained);
    var request = try cudaVideoRequest(inspected, bytes.len, options);
    request.pre_admitted_host_bytes = retained;
    // Physical admission and cache-pressure cleanup belong to the runtime
    // owner; no supplier callback executes under this request's model lane.
    var permit = @import("../backends/session.zig").RunPermit{ .session = session, .lease = null };
    defer permit.deinit();
    var execution_waiter = Scheduler.Waiter{};
    var stage = StageLane{
        .execution_lane = options.execution_lane,
        .execution_lane_interactive = options.execution_lane_interactive,
        .session = session,
        .gate = lock,
        .waiter = &execution_waiter,
        .cb = undefined,
        .control = effective,
        .active = false,
        .permit = &permit,
        .idle_backend = 0,
        .scheduling_enabled = false,
    };
    defer stage.deinit();
    try stage.prepareBeforeExecution();
    var pressure: ?@import("../runtime/tier/memory.zig").AdmissionPressure = null;
    stage.admitInitialCuda(a, request, &pressure) catch |err| {
        logCudaVideoAdmission(session, request, "preflight_after_runtime_reclaim", err, pressure);
        return err;
    };
    try stage.enterInitial(a, control);
    const cb = stage.backend();
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    defer if (platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_EMBEDDING_GEMMA2_STATS", false)) {
        const physical = compute.ctx.device_allocations.snapshot();
        std.log.info("embeddinggemma2 CUDA video memory frames={d} sequence={d} workspace_bytes={d} device_live_bytes={d} device_peak_bytes={d} device_limit_bytes={d} decoder_cache_bytes={d}", .{
            inspected.frames, request.sequence, request.workspace_bytes, physical.live, physical.peak, physical.limit, compute.ctx.video_cache_budget.bytes,
        });
    };
    const scope = @import("antfly_image").work_control.Scope.enter(effective.imageWorkControl());
    defer scope.deinit();
    const before = MediaTransferSnapshot.init(cb);
    defer observeResidentTransfers(cb, before, options);
    const started = mediaNow();
    var projected = projector.encodeEmbeddingGemma2VideoResident(cb, a, prepared, options.max_tokens) catch |err| {
        std.log.warn("embeddinggemma2 CUDA video failed phase=decode_projection error={s}", .{@errorName(err)});
        return videoInputError(err);
    };
    var projected_live = true;
    defer if (projected_live) projected.deinit();
    if (local_live) {
        local.deinit();
        local_live = false;
    }
    if (options.timings) |t| {
        t.vision_ns += mediaNow() - started;
        t.resident_cohorts += 1;
    }
    const pack_started = mediaNow();
    var rendered = std.ArrayList(u8).empty;
    defer rendered.deinit(a);
    var total: usize = 0;
    for (projected.images.tokens_per_image) |count| {
        if (count == 0 or count > 140) return error.InvalidTensorShape;
        try rendered.appendSlice(a, "<|image>");
        for (0..count) |_| try rendered.appendSlice(a, "<|video|>");
        try rendered.appendSlice(a, "<image|>");
        total += count;
    }
    var encoded = try tokenizer.encodeForModel(a, rendered.items, options.max_tokens + 1);
    defer encoded.deinit();
    var length: usize = 0;
    for (encoded.attention_mask) |m| length += @intFromBool(m != 0);
    // BOS/EOS once for the whole clip; two wrapper tokens per frame.
    if (length != total + projected.images.tokens_per_image.len * 2 + 2 or length > options.max_tokens) return error.EmbeddingInputTooLong;
    const ids = try a.alloc(i64, length);
    defer a.free(ids);
    const mask = try a.alloc(i64, length);
    defer a.free(mask);
    for (ids, encoded.ids[0..length]) |*dest, id| dest.* = id;
    for (mask, encoded.attention_mask[0..length]) |*dest, m| dest.* = m;
    const row = PreparedGroup{ .ids = ids, .mask = mask, .embeddings = null };
    var video_input = try packResidentMediaRows(a, cb, &.{row}, projected.images.embeddings, &.{total}, 258884, options.max_tokens);
    defer video_input.deinit(a, cb);
    if (options.timings) |t| t.pack_ns += mediaNow() - pack_started;
    const encoder_started = mediaNow();
    if (length != request.sequence) return error.InvalidVideoInput;
    const encoder_request: @import("../backends/session.zig").RunRequest = .{ .batch = 1, .sequence = length, .input_bytes = bytes.len, .pre_admitted_host_bytes = bytes.len, .backend_input_bytes = length * 512 * @sizeOf(f32), .host_preprocess_bytes = length * 32, .workspace_planned = true, .workspace_bytes = try cudaEncoderWorkspace(length, 1), .preprocessing_complete = true, .output_bytes = options.dimensions * @sizeOf(f32) };
    // Every projected source has now been consumed by the SAME composed CT.
    // Release its cache/pinned-slot aliases before a peer request can begin.
    projected.deinit();
    projected_live = false;
    try stage.prepareCudaInputHandoff(&video_input.embeddings);
    stage.releasePreparation(&host_permit, encoder_request, bytes.len) catch |err| {
        logCudaVideoAdmission(session, encoder_request, "encoder_retain", err, null);
        return err;
    };
    const vector = try stage.runResidentEmbeddingEncoder(a, cfg.resident orelse return error.UnsupportedEmbeddingGemma2Backend, video_input.embeddings, video_input.mask, 1, length, options.dimensions, false);
    errdefer a.free(vector);
    if (options.timings) |t| t.encoder_ns += mediaNow() - encoder_started;
    try effective.check();
    return .{ .vector = vector, .input_tokens = length };
}

fn cudaVideoRequest(clip: @import("../ops/cuda/video.zig").EmbeddingInspection, input_bytes: usize, options: Options) !@import("../backends/session.zig").RunRequest {
    if (clip.frames == 0 or clip.frames > 32 or clip.width == 0 or clip.height == 0 or clip.width > 4096 or clip.height > 4096) return error.InvalidVideoGeometry;
    const g = projector.embeddingGemma2VideoGeometry(clip.display_width, clip.display_height);
    const sequence = clip.frames * (g.tokens + 2) + 2;
    if (sequence > options.max_tokens) return error.EmbeddingInputTooLong;
    const pixels = @as(usize, clip.width) * clip.height;
    const patches = @as(usize, g.width / 16) * (g.height / 16);
    // Retain the qualified CUDA media arena allowance. Add owned RGB/patch
    // staging, pending and concatenated vision inputs, and projected batch and accumulated output rows. NVDEC surfaces have their own cache
    // reservation, acquired from the same controller by reserveDecoder.
    const media_workspace = 384 * 1024 * 1024 + pixels * 3 +
        @as(usize, g.width) * g.height * 3 * @sizeOf(f32) +
        @min(clip.frames, 4) * patches * 768 * @sizeOf(f32) * 2 +
        (clip.frames + @min(clip.frames, 4)) * g.tokens * 512 * @sizeOf(f32);
    return .{ .batch = 1, .sequence = sequence, .input_bytes = input_bytes, .backend_input_bytes = sequence * 512 * @sizeOf(f32), .host_preprocess_bytes = 128 * 1024 * 1024, .workspace_planned = true, .workspace_bytes = @max(media_workspace, try cudaEncoderWorkspace(sequence, 1)), .output_bytes = options.dimensions * @sizeOf(f32) };
}

/// Snapshot after a failed attempt: concurrent requests may change occupancy,
/// while pressure identifies the constraint observed by the atomic admission.
fn logCudaVideoAdmission(session: Session, request: @import("../backends/session.zig").RunRequest, phase: []const u8, err: anyerror, pressure: ?@import("../runtime/tier/memory.zig").AdmissionPressure) void {
    const admission = session.run_admission orelse return;
    const amounts = admission.estimateRequest(request, session.outputInfo()) catch return;
    std.log.warn("embeddinggemma2 CUDA video admission failed phase={s} error={s} pressure={s} sequence={d} workspace_bytes={d} requested={any} occupied_snapshot={any} domain_snapshot={any} limits={any} shared_limits={any}", .{
        phase,   @errorName(err),                 if (pressure) |p| @tagName(p) else "none",                     request.sequence, request.workspace_bytes,
        amounts, admission.controller.snapshot(), admission.controller.snapshotBackend(admission.backend_class), admission.limits, admission.controller.shared_limits,
    });
}

pub fn videoInputError(err: anyerror) anyerror {
    return switch (err) {
        error.UnexpectedEndOfSource, error.EmptyVideo, error.EmptyVideoTrack, error.MalformedMedia, error.MissingMovieMetadata, error.UnsupportedContainer, error.UnsupportedDataReference, error.UnsupportedDisplayGeometry, error.UnsupportedEncryptedMedia, error.UnsupportedFragmentedMp4, error.UnsupportedHybridMp4, error.UnsupportedInterlacedVideo, error.UnsupportedSampleDescription, error.UnsupportedSampleSize, error.UnsupportedTimeline, error.UnsupportedVideoCodec, error.UnsupportedVideoLacing, error.InvalidTimebase, error.TimestampOverflow, error.NoRandomAccessPoint, error.InvalidVideoTimestamp, error.NonMonotonicVideoPresentation, error.UnsupportedVideoFormat, error.UnsupportedVideoContainerColor, error.InvalidVideoGeometry, error.InvalidVideoConfiguration, error.InvalidVideoPacket, error.VideoDecodeFailed => error.InvalidVideoInput,
        else => err,
    };
}

fn singleImageGroup(group: Group) bool {
    return group.content.len == 1 and (group.content[0] == .image or group.content[0] == .raster);
}

fn cudaEncoderWorkspace(sequence: usize, batch: usize) !usize {
    return std.math.add(usize, 128 * 1024 * 1024, try std.math.mul(usize, try std.math.mul(usize, sequence, batch), 32 * 1024));
}

/// Snapshot only actual cold target metadata while its Model/provider is
/// pinned. The value grants no numerical access and outlives neither borrow.
/// Custom providers without this optional authority keep conservative bounds.
fn cudaSourceVisionGeometry(session: Session, group: Group, control: Control) !?@import("../ops/ops.zig").SourceVisionGeometry {
    try control.check();
    var has_image = false;
    for (group.content) |part| has_image = has_image or part == .image;
    if (!has_image) return null;
    if (comptime !@import("build_options").enable_cuda) return null;
    var retained = (try @import("../backends/cold_compute_target.zig").Retained.acquire(session, control)) orelse return null;
    defer retained.deinit();
    return try @import("../ops/cuda/cuda_compute.zig").CudaCompute.sourceVisionGeometryForTarget(retained.target);
}

/// Header-only bounds before towers acquire device/host storage. Images are
/// inspected without decoding. Unknown audio retains its bounded decode peak.
fn cudaGroupRequest(group: Group, options: Options, source_geometry: ?@import("../ops/ops.zig").SourceVisionGeometry) !@import("../backends/session.zig").RunRequest {
    var tokens: usize = 128;
    // Ordered content emits one separator between parts before tokenization.
    tokens = try std.math.add(usize, tokens, group.content.len -| 1);
    if (group.title) |title| tokens = try std.math.add(usize, tokens, title.len);
    var input: usize = 0;
    var host: usize = 64 * 1024 * 1024;
    var tower: usize = 0;
    // prepareResident runs one complete tower per content part, in order.
    // Source-linear temporaries retire before the next part; retain MAX raw
    // projector rows, never their sum or the unrelated pooled-token count.
    var source_patch_rows: usize = 0;
    for (group.content, 0..) |part, index| {
        input = try std.math.add(usize, input, partBytes(part).len);
        switch (part) {
            .text => |text| tokens = try std.math.add(usize, tokens, text.len),
            .image => {
                const info = try group.imageInfo(index);
                const g = try projector.embeddingGemma2ImageGeometry(info.width, info.height);
                const source_rows = try projector.embeddingGemma2ImageSourceRows(info.width, info.height);
                if (source_rows.logical != try std.math.mul(usize, g.grid_x, g.grid_y)) return error.InvalidShape;
                // Unknown custom targets retain the old conservative P bound.
                // An authenticated cold fallback uses the actual legacy L phase.
                const physical_rows = if (source_geometry != null and source_geometry.? == .legacy_dense) source_rows.logical else source_rows.physical;
                try @import("../ops/kernel_geometry.zig").SourcePatchProjectionLimits.validate(physical_rows, 768, 768);
                source_patch_rows = @max(source_patch_rows, physical_rows);
                tokens = try std.math.add(usize, tokens, g.tokenCount() + 4);
                const decoded = try @import("image.zig").sourceDecodeWorkingBytes(info.width, info.height);
                host = @max(host, try std.math.add(usize, 64 * 1024 * 1024, decoded));
                tower = @max(tower, try projector.embeddingGemma2ImageScratch(info.width, info.height, 2 * 1024 * 1024 * 1024));
            },
            .audio => |clip| {
                const audio_tokens = try projector.embeddingGemma2EncodedAudioSequenceBoundWithOptions(clip.bytes, clip.decode_options);
                tokens = try std.math.add(usize, tokens, audio_tokens);
                host = @max(host, try std.math.add(usize, options.max_audio_decode_working_bytes, 64 * 1024 * 1024 + audio_tokens * 32 * 1024));
                tower = @max(tower, 512 * 1024 * 1024);
            },
            else => return error.BatchIncompatible,
        }
    }
    const sequence = @min(tokens, options.max_tokens);
    const retained = try std.math.mul(usize, sequence, 512 * @sizeOf(f32));
    return .{ .batch = 1, .sequence = sequence, .input_bytes = input, .host_preprocess_bytes = @min(host, 512 * 1024 * 1024), .source_patch_rows = source_patch_rows, .workspace_bytes = @max(try cudaEncoderWorkspace(sequence, 1), try std.math.add(usize, tower, retained)), .output_bytes = options.dimensions * @sizeOf(f32) };
}

fn embedCudaGroup(a: std.mem.Allocator, session: Session, tokenizer: Tokenizer, group: Group, options: Options, lock: ?*std.atomic.Mutex, control: ?Control) !Result {
    return embedCudaGroupResult(a, session, tokenizer, group, options, lock, control, false);
}
fn embedCudaGroupResult(a: std.mem.Allocator, session: Session, tokenizer: Tokenizer, group: Group, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, comptime owned: bool) anyerror!(if (owned) OwnedResult else Result) {
    const content = @import("embedding_gemma2_content.zig");
    const parts = try a.alloc(content.Part, group.content.len);
    defer a.free(parts);
    for (group.content, parts) |part, *dest| dest.* = switch (part) {
        .text => |text| .{ .text = text },
        .image => |image| .{ .image = image },
        .audio => |clip| .{ .audio = clip },
        .raster, .video, .sampled_video, .pcm => return error.UnsupportedInput,
    };
    const prefix = if (group.title) |title| try std.fmt.allocPrint(a, "title: {s} | text: ", .{title}) else try a.dupe(u8, try encoder.taskPrefix(options.task_type));
    defer a.free(prefix);
    const effective = control orelse Control{};
    try effective.check();
    var input_bytes: usize = 0;
    for (group.content) |part| input_bytes = try std.math.add(usize, input_bytes, partBytes(part).len);
    const request = try cudaGroupRequest(group, options, try cudaSourceVisionGeometry(session, group, effective));
    var permit = @import("../backends/session.zig").RunPermit{ .session = session, .lease = null };
    defer permit.deinit();
    var execution_waiter = Scheduler.Waiter{};
    var stage = StageLane{
        .execution_lane = options.execution_lane,
        .execution_lane_interactive = options.execution_lane_interactive,
        .session = session,
        .gate = lock,
        .waiter = &execution_waiter,
        .cb = undefined,
        .control = effective,
        .active = false,
        .permit = &permit,
        .idle_backend = 0,
        .scheduling_enabled = false,
    };
    defer stage.deinit();
    try stage.prepareBeforeExecution();
    if (owned)
        try stage.admitInitialCudaWithHostOutputs(a, request, null, 1, options.dimensions)
    else
        try stage.admitInitialCuda(a, request, null);
    try stage.enterInitial(a, control);
    const cb = stage.backend();
    const before = MediaTransferSnapshot.init(cb);
    defer observeResidentTransfers(cb, before, options);
    var prepared = try @import("embedding_gemma2_content.zig").prepareResident(cb, a, tokenizer, prefix, parts, options.max_tokens, options.max_audio_decode_working_bytes, control);
    defer prepared.deinit();
    if (prepared.resident_embeddings) |*input| try stage.prepareCudaInputHandoff(input);
    try stage.retain(.{ .batch = 1, .sequence = prepared.sequence, .input_bytes = input_bytes, .host_preprocess_bytes = prepared.sequence * 2 * @sizeOf(i64), .workspace_bytes = try cudaEncoderWorkspace(prepared.sequence, 1), .preprocessing_complete = true, .output_bytes = options.dimensions * @sizeOf(f32) });
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    const output = try stage.runResidentEmbeddingEncoder(a, cfg.resident orelse return error.UnsupportedEmbeddingGemma2Backend, prepared.resident_embeddings.?, prepared.attention_mask, 1, prepared.sequence, options.dimensions, false);
    if (owned) {
        defer a.free(output);
        return .{ .vectors = try stage.publishHostOutputs(&.{output}), .input_tokens = prepared.sequence };
    }
    return .{ .vector = output, .input_tokens = prepared.sequence };
}

/// Rows append as projections complete. Physical order is independent of the
/// caller's row order; the small permutation applies only to pooled vectors.
/// The backing tensor is allocated before entering the stage and survives its
/// retirement without copying a composed row or retaining stage scratch.
const VideoComposition = struct {
    tensor: CT,
    capacity: usize,
    used: usize = 0,
    order: [4]usize = undefined,
    count: usize = 0,
    fn target(self: *VideoComposition, rows: usize) !CompositionTarget {
        if (rows == 0 or rows > self.capacity - self.used) return error.MemoryBudgetExceeded;
        return .{ .tensor = self.tensor, .offset = self.used };
    }
    fn pack(self: *const VideoComposition, a: std.mem.Allocator, cb: *const ComputeBackend, rows: []const PreparedGroup) !ResidentPackedGroups {
        if (self.count != rows.len or self.used == 0) return error.InvalidInputShape;
        var sequence: usize = 0;
        for (rows) |row| sequence = @max(sequence, row.ids.len);
        const mask = try a.alloc(i64, rows.len * sequence);
        errdefer a.free(mask);
        @memset(mask, 0);
        var active: usize = 0;
        for (self.order[0..self.count], 0..) |index, physical| {
            const row = rows[index];
            if (row.ids.len != row.mask.len) return error.InvalidInputShape;
            for (row.mask) |value| if (value != 1) return error.InvalidAttentionMask;
            @memcpy(mask[physical * sequence ..][0..row.mask.len], row.mask);
            active += row.mask.len;
        }
        if (active != self.used) return error.InvalidInputShape;
        const view = try cb.sliceRows2D(a, self.tensor, 0, active, 512);
        return .{ .embeddings = view, .mask = mask, .sequence = sequence, .compact_input = true };
    }
    fn physicalRow(self: *const VideoComposition, index: usize) usize {
        return std.mem.indexOfScalar(usize, self.order[0..self.count], index).?;
    }
};
const CompositionTarget = struct { tensor: CT, offset: usize };

const PreparedGroup = struct {
    ids: []i64,
    mask: []i64,
    embeddings: ?[]f32,
    tensor: ?CT = null,
    backend: ?*const ComputeBackend = null,
    borrowed_tokens: bool = false,

    fn deinit(self: PreparedGroup, a: std.mem.Allocator) void {
        if (!self.borrowed_tokens) {
            a.free(self.ids);
            a.free(self.mask);
        }
        if (self.embeddings) |embeddings| a.free(embeddings);
        if (self.tensor) |tensor| self.backend.?.free(tensor);
    }
};

fn prepareGroup(a: std.mem.Allocator, cb: *const @import("../ops/ops.zig").ComputeBackend, tokenizer: Tokenizer, group: Group, options: Options, effective: Control) !PreparedGroup {
    return prepareGroupWithBudget(a, cb, tokenizer, group, options, effective, null, null, null);
}
fn prepareGroupWithBudget(a: std.mem.Allocator, cb: *const @import("../ops/ops.zig").ComputeBackend, tokenizer: Tokenizer, group: Group, options: Options, effective: Control, video_budget: ?*media_admission.Pool, prefetched: ?*@import("embedding_gemma2_video.zig").Prefetch, cache: ?*FrameCache) !PreparedGroup {
    return prepareGroupCombined(a, cb, tokenizer, group, options, effective, video_budget, prefetched, cache, null);
}

fn prepareGroupWithImage(a: std.mem.Allocator, cb: *const ComputeBackend, tokenizer: Tokenizer, group: Group, options: Options, effective: Control, preprojected: ?SoftTokens) !PreparedGroup {
    const parts = [_]?SoftTokens{preprojected};
    return prepareGroupCombined(a, cb, tokenizer, group, options, effective, null, null, null, &parts);
}

fn prepareGroupCombined(a: std.mem.Allocator, cb: *const ComputeBackend, tokenizer: Tokenizer, group: Group, options: Options, effective: Control, video_budget: ?*media_admission.Pool, prefetched: ?*@import("embedding_gemma2_video.zig").Prefetch, cache: ?*FrameCache, preprojected: ?[]const ?SoftTokens) !PreparedGroup {
    if (preprojected) |parts| if (parts.len != group.content.len) return error.InvalidInputShape;
    const image_scope = @import("antfly_image").work_control.Scope.enter(effective.imageWorkControl());
    defer image_scope.deinit();
    const prefix = try encoder.taskPrefix(options.task_type);
    var has_text = false;
    for (group.content) |part| if (part == .text) {
        has_text = true;
    };
    var rendered = std.ArrayListUnmanaged(u8).empty;
    defer rendered.deinit(a);
    if (has_text) {
        if (group.title) |title| {
            const titled = try std.fmt.allocPrint(a, "title: {s} | text: ", .{title});
            defer a.free(titled);
            try rendered.appendSlice(a, titled);
        } else try rendered.appendSlice(a, prefix);
    }
    var ordered = try @import("embedding_gemma2_content.zig").OrderedText.init(&rendered, a, "", false);
    var media = std.ArrayListUnmanaged(SoftTokens).empty;
    defer {
        for (media.items) |item| {
            a.free(item.embeddings);
            if (item.tensor_owned) if (item.tensor) |tensor| cb.free(tensor);
        }
        media.deinit(a);
    }
    var media_tokens: usize = 0;
    var used_prefetch = false;
    for (group.content, 0..) |part, index| {
        try effective.check();
        try ordered.beginPart();
        switch (part) {
            .text => |text| try rendered.appendSlice(a, text),
            inline .video, .sampled_video => |payload| {
                const bytes = if (@TypeOf(payload) == SampledVideo) payload.bytes else payload;
                const sampling: @import("embedding_gemma2_video.zig").Sampling = if (@TypeOf(payload) == SampledVideo) payload.sampling else .reference;
                var encoded = if (!used_prefetch and options.video_encoded != null) blk: {
                    used_prefetch = true;
                    break :blk options.video_encoded.?.take();
                } else if (!used_prefetch and prefetched != null) blk: {
                    used_prefetch = true;
                    break :blk try prefetched.?.encodeAllocStaged(a, cb, cb.embedding_stage);
                } else try @import("embedding_gemma2_video.zig").encodeConfigured(a, cb, bytes, if (@TypeOf(payload) == SampledVideo) payload.reader else null, effective, .{ .prepared_frames = options.video_prepared_frames, .observer = options.video_observer, .stage = cb.embedding_stage, .sampling = sampling, .pool = video_budget, .selection = if (@TypeOf(payload) == SampledVideo) payload.selection else null, .webm = if (@TypeOf(payload) == SampledVideo) payload.webm else null, .cache = cache, .decoder = options.video_decoder, .cache_pins = options.video_cache_pins, .inspection_scope = options.video_inspection_scope, .coefficients = options.video_coefficients });
                defer encoded.deinit(a);
                var count_video: usize = 0;
                for (encoded.frame_tokens) |frame_count| count_video += frame_count;
                media_tokens = std.math.add(usize, media_tokens, count_video) catch return error.EmbeddingInputTooLong;
                if (media_tokens > options.max_tokens) return error.EmbeddingInputTooLong;
                // Tokenize with the validated image placeholder, then rewrite its
                // video rows to 258884. Upstream adds the video special token at
                // processor construction; original tokenizer sidecars lack it.
                for (encoded.frame_tokens) |count_frame| {
                    try rendered.appendSlice(a, "<|image>");
                    for (0..count_frame) |_| try rendered.appendSlice(a, "<|image|>");
                    try rendered.appendSlice(a, "<image|>");
                }
                if (encoded.projections.len != 0) {
                    const base = media.items.len;
                    for (encoded.projections, encoded.frame_sources, encoded.frame_tokens, 0..) |tensor, source, count, frame| {
                        const value = tensor orelse media.items[base + source].tensor.?;
                        try media.append(a, .{ .id = 258884, .embeddings = &.{}, .tokens = count, .tensor = value, .tensor_owned = tensor != null });
                        encoded.projections[frame] = null;
                    }
                } else {
                    try media.append(a, .{ .id = 258884, .embeddings = encoded.embeddings, .tokens = count_video, .tensor = encoded.tensor });
                    encoded.embeddings = &.{};
                    encoded.tensor = null;
                }
            },
            .image, .audio, .raster, .pcm => {
                const bytes = partBytes(part);
                const is_image = part == .image or part == .raster;
                const inline_tower = if (preprojected) |parts| parts[index] == null else true;
                if (inline_tower) if (cb.embedding_stage) |stage| try stage.workspace(1536 * 1024 * 1024);
                var projected = if (if (preprojected) |parts| parts[index] else null) |p| blk: {
                    if (p.id != (if (is_image) @as(i64, 258880) else @as(i64, 258881))) return error.InvalidInputShape;
                    if (p.tensor) |tensor| {
                        const view = try cb.sliceRows2D(a, tensor, 0, p.tokens, 512);
                        break :blk SoftTokens{ .id = p.id, .embeddings = &.{}, .tokens = p.tokens, .tensor = view };
                    }
                    break :blk SoftTokens{ .id = p.id, .embeddings = try a.dupe(f32, p.embeddings), .tokens = p.tokens };
                } else if (is_image) blk: {
                    if (residentImagesEnabled(cb, options)) {
                        var pixels = if (part == .raster) try projector.prepareEmbeddingGemma2Raster(a, part.raster) else try projector.prepareEmbeddingGemma2Image(a, bytes);
                        defer pixels.deinit();
                        var resident = try projector.encodePreparedEmbeddingGemma2ImagesResident(cb, a, &.{pixels}, .{});
                        defer resident.deinit();
                        const count = resident.tokens_per_image[0];
                        const tensor = try cb.sliceRows2D(a, resident.embeddings, 0, count, 512);
                        break :blk SoftTokens{ .id = 258880, .embeddings = &.{}, .tokens = count, .tensor = tensor };
                    }
                    const p = if (part == .raster) try projector.encodeEmbeddingGemma2Raster(cb, a, part.raster) else try projector.encodeEmbeddingGemma2Image(cb, a, bytes);
                    break :blk SoftTokens{ .id = 258880, .embeddings = p.embeddings, .tokens = p.tokens };
                } else blk: {
                    const device = options.resident_audio and (cb.kind() == .metal or cb.kind() == .cuda);
                    // Strict preparation validates duration on the same decode
                    // subsequently consumed by the tower. No validation decode.
                    var prepared = if (part == .pcm)
                        try projector.prepareEmbeddingGemma2AudioPcmWithPacking(a, part.pcm, device)
                    else
                        try projector.prepareEmbeddingGemma2AudioWithPackingBounded(a, bytes, part.audio.decode_options, device, options.max_audio_decode_working_bytes);
                    defer prepared.deinit();
                    const p = try projector.encodePreparedEmbeddingGemma2AudioResident(cb, a, &prepared);
                    if (device) break :blk SoftTokens{ .id = 258881, .embeddings = &.{}, .tokens = p.tokens, .tensor = p.embeddings };
                    defer cb.free(p.embeddings);
                    break :blk SoftTokens{ .id = 258881, .embeddings = try cb.toFloat32(p.embeddings, a), .tokens = p.tokens };
                };
                errdefer {
                    a.free(projected.embeddings);
                    if (projected.tensor) |tensor| cb.free(tensor);
                }
                if (inline_tower) if (cb.embedding_stage) |stage| {
                    if (stage.workspace_fn != null) if (projected.tensor) |old| {
                        projected.tensor = try StageLane.escapeCurrent(cb, old);
                        cb.free(old);
                    };
                    try stage.workspace(null);
                };
                if (projected.tokens == 0 or (projected.tensor == null and projected.embeddings.len != projected.tokens * 512)) return error.InvalidTensorShape;
                media_tokens = std.math.add(usize, media_tokens, projected.tokens) catch return error.EmbeddingInputTooLong;
                if (media_tokens > options.max_tokens) return error.EmbeddingInputTooLong;
                try rendered.appendSlice(a, if (is_image) "<|image>" else "<|audio>");
                for (0..projected.tokens) |_| try rendered.appendSlice(a, if (is_image) "<|image|>" else "<|audio|>");
                try rendered.appendSlice(a, if (is_image) "<image|>" else "<audio|>");
                try media.append(a, projected);
            },
        }
    }
    const pack_started = mediaNow();
    defer if (options.timings) |timing| {
        timing.pack_ns += mediaNow() - pack_started;
    };
    var tokens = try tokenizer.encodeForModel(a, rendered.items, options.max_tokens + 1);
    defer tokens.deinit();
    var count: usize = 0;
    for (tokens.attention_mask) |m| count += @intFromBool(m != 0);
    if (count == 0 or count > options.max_tokens) return error.EmbeddingInputTooLong;
    const ids = try a.alloc(i64, count);
    errdefer a.free(ids);
    const mask = try a.alloc(i64, count);
    errdefer a.free(mask);
    for (ids, tokens.ids[0..count]) |*dest, id| dest.* = id;
    for (mask, tokens.attention_mask[0..count]) |*dest, m| dest.* = m;
    if (media.items.len == 0) return .{ .ids = ids, .mask = mask, .embeddings = null };
    if (options.video_composition) |owner| {
        const target = try owner.target(count);
        const tensor = (try composeCompactMediaInto(a, cb, ids, media.items, target)) orelse return error.ResidentImageOperationUnavailable;
        owner.used += count;
        return .{ .ids = ids, .mask = mask, .embeddings = null, .tensor = tensor, .backend = cb };
    }
    if (try composeCompactMedia(a, cb, ids, media.items)) |tensor| return .{ .ids = ids, .mask = mask, .embeddings = null, .tensor = tensor, .backend = cb };
    const ew = try cb.getWeight("language_model.embed_tokens.weight");
    defer cb.free(ew);
    const raw = try cb.embeddingLookup(ew, ids, count, 512);
    defer cb.free(raw);
    // Every resident modality participates in one ordered device composition.
    for (media.items) |item| if (item.tensor != null) {
        const composed = try composeDeviceTokens(a, cb, raw, ids, media.items);
        return .{ .ids = ids, .mask = mask, .embeddings = null, .tensor = composed, .backend = cb };
    };
    const embeddings = try cb.toFloat32(raw, a);
    errdefer a.free(embeddings);
    for (embeddings) |*value| value.* *= @sqrt(@as(f32, 512));
    try overlayMedia(ids, embeddings, media.items);
    return .{ .ids = ids, .mask = mask, .embeddings = embeddings };
}

/// Validates marker ordering and builds rows into [text; media], rewriting video
/// IDs only after the original tokenizer IDs have been looked up.
fn compositionRows(a: std.mem.Allocator, ids: []i64, media: []const SoftTokens) ![]i32 {
    const rows = try a.alloc(i32, ids.len);
    errdefer a.free(rows);
    var media_index: usize = 0;
    var soft_index: usize = 0;
    var offset = ids.len;
    for (ids, 0..) |id, row| {
        rows[row] = std.math.cast(i32, row) orelse return error.InvalidTensorShape;
        if (id != 258880 and id != 258881) continue;
        if (media_index >= media.len) return error.InvalidEmbeddingGroup;
        const item = media[media_index];
        if (item.tokens == 0 or id != (if (item.id == 258884) @as(i64, 258880) else item.id)) return error.InvalidEmbeddingGroup;
        rows[row] = std.math.cast(i32, offset + soft_index) orelse return error.InvalidTensorShape;
        if (item.id == 258884) ids[row] = 258884;
        soft_index += 1;
        if (soft_index == item.tokens) {
            offset += item.tokens;
            soft_index = 0;
            media_index += 1;
        }
    }
    if (media_index != media.len or soft_index != 0) return error.InvalidEmbeddingGroup;
    return rows;
}

/// Compact wrappers and media share the same indexed compositor for single,
/// mixed and video groups. Multiple media owners are packed once, not by a
/// sequence of growing concatenations. Preserve tokenizer IDs until success.
fn compactMediaEnabled(cb: *const ComputeBackend) bool {
    return cb.kind() == .metal and cb.vtable.embeddingComposeRows != null and cb.supportsCopyRows2D() and cb.vtable.allocUninitF32Shape != null and cb.vtable.sliceRows2D != null and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_METAL_DISABLE_FOLLOWUP") and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_METAL_DISABLE_MEDIA_TEMPLATES");
}
fn composeCompactMedia(a: std.mem.Allocator, cb: *const ComputeBackend, ids: []i64, media: []const SoftTokens) !?CT {
    return composeCompactMediaInto(a, cb, ids, media, null);
}
fn composeCompactMediaInto(a: std.mem.Allocator, cb: *const ComputeBackend, ids: []i64, media: []const SoftTokens, target: ?CompositionTarget) !?CT {
    if (!compactMediaEnabled(cb)) return null;
    const compose = cb.vtable.embeddingComposeRows.?;
    const rewritten = try a.dupe(i64, ids);
    defer a.free(rewritten);
    const sources = try compositionRows(a, rewritten, media);
    defer a.free(sources);
    const map = try a.alloc(i32, ids.len);
    defer a.free(map);
    var wrapper_count: usize = 0;
    var media_count: usize = 0;
    for (media) |item| media_count = try std.math.add(usize, media_count, item.tokens);
    for (sources, map, 0..) |source, *dest, i| {
        if (source == i) {
            dest.* = std.math.cast(i32, wrapper_count) orelse return error.InvalidTensorShape;
            wrapper_count += 1;
        } else dest.* = -(std.math.cast(i32, @as(usize, @intCast(source)) - ids.len + 1) orelse return error.InvalidTensorShape);
    }
    const selected = try a.alloc(i64, wrapper_count);
    defer a.free(selected);
    for (sources, ids, 0..) |source, id, i| if (source == i) {
        selected[@intCast(map[i])] = id;
    };
    const weight = try cb.getWeight("language_model.embed_tokens.weight");
    defer cb.free(weight);
    const raw: ?CT = if (selected.len > 0) try cb.embeddingLookup(weight, selected, selected.len, 512) else null;
    defer if (raw) |tensor| cb.free(tensor);
    const scaled: ?CT = if (raw) |tensor| (try cb.multiplyScalar(tensor, @sqrt(@as(f32, 512)))) orelse return error.ResidentImageOperationUnavailable else null;
    defer if (scaled) |tensor| cb.free(tensor);
    const video_frames = for (media) |item| {
        if (item.id != 258884) break false;
    } else true;
    const result = if (target) |destination| blk: {
        try scatterSegmentedMedia(a, cb, scaled, map, media, destination);
        break :blk try cb.sliceRows2D(a, destination.tensor, destination.offset, map.len, 512);
    } else if (media.len > 1 and video_frames) try composeSegmentedMedia(a, cb, scaled, map, media) else blk: {
        const direct = media.len == 1 and media[0].tensor != null;
        const pixels = if (direct) media[0].tensor.? else (try cb.allocUninitF32Shape(&.{ @intCast(media_count), 512 })) orelse return null;
        defer if (!direct) cb.free(pixels);
        if (!direct) {
            var offset: usize = 0;
            for (media) |item| {
                const tensor = item.tensor orelse try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(item.embeddings, &.{ @intCast(item.tokens), 512 }));
                defer if (item.tensor == null) cb.free(tensor);
                if (!try cb.copyRows2D(a, pixels, offset, tensor, 0, item.tokens, 512)) return error.ResidentImageOperationUnavailable;
                offset += item.tokens;
            }
        }
        break :blk (try compose(cb.ptr, scaled, pixels, map, 512)) orelse return null;
    };
    @memcpy(ids, rewritten);
    return result;
}

/// Scatter compact wrapper rows and independent frame owners into their final
/// token positions. No concatenated media table or per-window projection tensor.
fn composeSegmentedMedia(a: std.mem.Allocator, cb: *const ComputeBackend, text: ?CT, map: []const i32, media: []const SoftTokens) !CT {
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(map.len), 512 })) orelse return error.ResidentImageOperationUnavailable;
    errdefer cb.free(output);
    try scatterSegmentedMedia(a, cb, text, map, media, .{ .tensor = output, .offset = 0 });
    return output;
}
fn scatterSegmentedMedia(a: std.mem.Allocator, cb: *const ComputeBackend, text: ?CT, map: []const i32, media: []const SoftTokens, target: CompositionTarget) !void {
    const output = target.tensor;
    var cursor: usize = 0;
    while (cursor < map.len) {
        if (map[cursor] < 0) {
            cursor += 1;
            continue;
        }
        const first = cursor;
        while (cursor < map.len and map[cursor] == map[first] + @as(i32, @intCast(cursor - first))) : (cursor += 1) {}
        if (!try cb.copyRows2D(a, output, target.offset + first, text orelse return error.InvalidEmbeddingGroup, @intCast(map[first]), cursor - first, 512)) return error.ResidentImageOperationUnavailable;
    }
    var base: usize = 0;
    cursor = 0;
    for (media) |item| {
        const tensor = item.tensor orelse try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(item.embeddings, &.{ @intCast(item.tokens), 512 }));
        defer if (item.tensor == null) cb.free(tensor);
        var copied: usize = 0;
        while (copied < item.tokens) {
            const index: i32 = -@as(i32, @intCast(base + copied + 1));
            while (cursor < map.len and map[cursor] != index) : (cursor += 1) {}
            if (cursor == map.len) return error.InvalidEmbeddingGroup;
            const first = cursor;
            while (cursor < map.len and cursor - first < item.tokens - copied and map[cursor] == index - @as(i32, @intCast(cursor - first))) : (cursor += 1) {}
            if (!try cb.copyRows2D(a, output, target.offset + first, tensor, copied, cursor - first, 512)) return error.ResidentImageOperationUnavailable;
            copied += cursor - first;
        }
        base += item.tokens;
    }
}

fn composeDeviceTokens(a: std.mem.Allocator, cb: *const ComputeBackend, text: CT, ids: []i64, media: []const SoftTokens) !CT {
    const rows = try compositionRows(a, ids, media);
    defer a.free(rows);
    if (!cb.supportsCopyRows2D() or cb.vtable.allocUninitF32Shape == null) return composeDeviceTokensGather(cb, text, ids, media, rows);
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(ids.len), 512 })) orelse return composeDeviceTokensGather(cb, text, ids, media, rows);
    errdefer cb.free(output);
    const scaled = (try cb.multiplyScalar(text, @sqrt(@as(f32, 512)))) orelse return error.EmbeddingGemma2OperationUnavailable;
    defer cb.free(scaled);
    if (!try cb.copyRows2D(a, output, 0, scaled, 0, ids.len, 512)) return error.EmbeddingGemma2OperationUnavailable;
    // One destination allocation. Copy runs across video frame markers without
    // repeatedly concatenating and copying the whole growing token table.
    var base = ids.len;
    var cursor: usize = 0;
    for (media) |item| {
        const tensor = item.tensor orelse try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(item.embeddings, &.{ @intCast(item.tokens), 512 }));
        defer if (item.tensor == null) cb.free(tensor);
        var consumed: usize = 0;
        while (consumed < item.tokens) {
            while (cursor < rows.len and rows[cursor] != @as(i32, @intCast(base + consumed))) : (cursor += 1) {}
            if (cursor == rows.len) return error.InvalidEmbeddingGroup;
            var run: usize = 1;
            while (run < item.tokens - consumed and cursor + run < rows.len and rows[cursor + run] == @as(i32, @intCast(base + consumed + run))) : (run += 1) {}
            if (!try cb.copyRows2D(a, output, cursor, tensor, consumed, run, 512)) return error.EmbeddingGemma2OperationUnavailable;
            consumed += run;
            cursor += run;
        }
        base += item.tokens;
    }
    return output;
}

fn composeDeviceTokensGather(cb: *const ComputeBackend, text: CT, ids: []const i64, media: []const SoftTokens, rows: []const i32) !CT {
    var table = (try cb.multiplyScalar(text, @sqrt(@as(f32, 512)))) orelse return error.EmbeddingGemma2OperationUnavailable;
    defer cb.free(table);
    var count = ids.len;
    for (media) |item| {
        const tensor = item.tensor orelse try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(item.embeddings, &.{ @intCast(item.tokens), 512 }));
        defer if (item.tensor == null) cb.free(tensor);
        const next = try cb.primConcatPrim(table, tensor, 0, &.{ @intCast(count), 512 }, &.{ @intCast(item.tokens), 512 });
        cb.free(table);
        table = next;
        count += item.tokens;
    }
    const indices = (try cb.fromInt32Shape(rows, &.{@intCast(rows.len)})) orelse return error.EmbeddingGemma2OperationUnavailable;
    defer cb.free(indices);
    return cb.primGather(table, indices, 0, &.{ @intCast(count), 512 });
}

fn overlayMedia(ids: []i64, embeddings: []f32, media: []const SoftTokens) !void {
    if (embeddings.len != ids.len * 512) return error.InvalidTensorShape;
    var media_index: usize = 0;
    var soft_index: usize = 0;
    for (ids, 0..) |id, row| {
        if (id != 258880 and id != 258881) continue;
        if (media_index >= media.len) return error.InvalidEmbeddingGroup;
        const item = media[media_index];
        if (id != (if (item.id == 258884) @as(i64, 258880) else item.id)) return error.InvalidEmbeddingGroup;
        if (item.id == 258884) ids[row] = 258884;
        @memcpy(embeddings[row * 512 ..][0..512], item.embeddings[soft_index * 512 ..][0..512]);
        soft_index += 1;
        if (soft_index == item.tokens) {
            soft_index = 0;
            media_index += 1;
        }
    }
    if (media_index != media.len or soft_index != 0) return error.InvalidEmbeddingGroup;
}

const Raster = @import("antfly_image").BorrowedRasterAttachment;
const ComputeBackend = @import("../ops/ops.zig").ComputeBackend;
const BatchExecution = @import("batch_execution.zig");
pub const RasterBatchResult = struct { vectors: [][]f32, execution: BatchExecution.Execution };
// The vision tower (`gemma4_projector.encodePreparedImageBatchResident`)
// accepts up to 8 images in one Metal/CUDA forward pass; this cohort limit
// used to sit at 4, leaving half that capacity unused for every multi-image
// request. Raising it keeps the existing per-cohort padding/singleton-tail
// policy below but lets more images share a single device dispatch.
const raster_max_batch = 8;
const raster_max_sequence = 512;
const raster_max_padded_tokens = raster_max_batch * raster_max_sequence;

pub fn imageCohortLimit(session: Session) usize {
    // Larger CUDA GEMMs alter BF16 row arithmetic. Preserve qualified
    // singleton outputs unless a caller explicitly opts into coalescing.
    if (session.backend() == .cuda) {
        const policy = factory.getEmbeddingGemma2CudaPolicy(session) orelse return 1;
        if (!policy.image_batch) return 1;
    }
    return raster_max_batch;
}

/// Bound live rows and padding, preserving input order. Avoid singleton tails
/// when neighboring sequence lengths permit another balanced cohort.
fn rasterBatchCount(lengths: []const usize, remaining: usize) usize {
    var count: usize = 0;
    var maximum: usize = 0;
    var total: usize = 0;
    for (lengths[0..@min(lengths.len, raster_max_batch)]) |length| {
        const next_max = @max(maximum, length);
        const padded = next_max * (count + 1);
        if (next_max > raster_max_sequence or padded > raster_max_padded_tokens or padded * 4 > (total + length) * 5) break;
        maximum = next_max;
        total += length;
        count += 1;
    }
    if (count == raster_max_batch and remaining == raster_max_batch + 1) count = raster_max_batch - 1;
    return @max(@as(usize, 1), count);
}

pub fn embedRasters(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, rasters: []const Raster, options: Options, lock: ?*std.atomic.Mutex, control: ?Control) !RasterBatchResult {
    const effective = control orelse Control{};
    try effective.check();
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    if (!cfg.vision) return error.NoVisionSession;
    if (!encoder.validDimension(options.dimensions)) return error.InvalidEmbeddingDimensions;
    if (options.max_tokens == 0 or options.max_tokens > encoder.max_tokens) return error.InvalidEmbeddingTokenLimit;
    _ = try encoder.taskPrefix(options.task_type);
    if (options.prepare_ahead and imageCohortLimit(session) > 1 and (session.backend() == .metal or session.backend() == .cuda))
        return embedPreparedMedia(out, session, tokenizer, cfg, .{ .rasters = rasters }, options, lock, effective, null);
    const vectors = try out.alloc([]f32, rasters.len);
    var initialized: usize = 0;
    errdefer {
        for (vectors[0..initialized]) |vector| out.free(vector);
        out.free(vectors);
    }
    var observation = BatchExecution.Observation{};
    while (initialized < rasters.len) {
        try effective.check();
        var lengths: [raster_max_batch + 1]usize = undefined;
        const candidates = @min(rasters.len - initialized, lengths.len);
        for (rasters[initialized..][0..candidates], lengths[0..candidates]) |raster, *length| length.* = try projector.embeddingGemma2RasterSequenceLength(raster);
        const count = @min(imageCohortLimit(session), rasterBatchCount(lengths[0..candidates], rasters.len - initialized));
        var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = workspaceBackingAllocator(session.backend()), .limit = 512 * 1024 * 1024 };
        defer std.debug.assert(bounded.live == 0);
        const temporary = embedRasterCohort(bounded.allocator(), out, session, tokenizer, cfg, rasters[initialized..][0..count], options, lock, effective) catch |err| return if (err == error.OutOfMemory and bounded.denied) error.MemoryBudgetExceeded else err;
        defer out.free(temporary);
        for (temporary) |vector| {
            vectors[initialized] = vector;
            initialized += 1;
        }
        observation.record(count);
    }
    try effective.check();
    return .{ .vectors = vectors, .execution = observation.execution(rasters.len) };
}

/// Encoded image rows use the same admitted vision/encoder cohorts as PDFs.
/// Invalid codecs may occupy indexed error slots; backend failures abort.
pub fn embedImages(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, images: []const []const u8, options: Options, lock: ?*std.atomic.Mutex, control: ?Control, item_errors: ?[]?anyerror) !RasterBatchResult {
    const effective = control orelse Control{};
    try effective.check();
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    if (!cfg.vision) return error.NoVisionSession;
    if (!encoder.validDimension(options.dimensions)) return error.InvalidEmbeddingDimensions;
    _ = try encoder.taskPrefix(options.task_type);
    if (item_errors) |errors| {
        if (errors.len != images.len) return error.InvalidInputShape;
        @memset(errors, null);
    }
    if (options.prepare_ahead and imageCohortLimit(session) > 1 and (session.backend() == .metal or session.backend() == .cuda))
        return embedPreparedMedia(out, session, tokenizer, cfg, .{ .images = images }, options, lock, effective, item_errors);
    const vectors = try out.alloc([]f32, images.len);
    var initialized: usize = 0;
    errdefer {
        for (vectors[0..initialized]) |vector| out.free(vector);
        out.free(vectors);
    }
    var observation = BatchExecution.Observation{};
    while (initialized < images.len) {
        try effective.check();
        const count = @min(imageCohortLimit(session), images.len - initialized);
        var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = workspaceBackingAllocator(session.backend()), .limit = 512 * 1024 * 1024 };
        defer std.debug.assert(bounded.live == 0);
        const errors = if (item_errors) |e| e[initialized..][0..count] else null;
        const temporary = embedImageCohort(bounded.allocator(), out, session, tokenizer, cfg, images[initialized..][0..count], options, lock, effective, errors) catch |err| return if (err == error.OutOfMemory and bounded.denied) error.MemoryBudgetExceeded else err;
        defer out.free(temporary);
        var valid: usize = 0;
        for (temporary) |vector| {
            vectors[initialized] = vector;
            initialized += 1;
            if (vector.len != 0) valid += 1;
        }
        if (valid > 0) observation.record(valid);
    }
    try effective.check();
    return .{ .vectors = vectors, .execution = observation.execution(observation.native_items + observation.serial_items) };
}

pub const AudioBatchResult = struct { vectors: [][]f32, input_tokens: []usize, execution: BatchExecution.Execution };
pub fn audioRunRequest(backend: @import("../backends/backends.zig").BackendType, input_bytes: usize, retained_bytes: usize, batch: usize) @import("../backends/session.zig").RunRequest {
    return .{ .batch = batch, .sequence = 1024, .input_bytes = input_bytes, .pre_admitted_host_bytes = retained_bytes, .host_preprocess_bytes = 512 * 1024 * 1024, .workspace_bytes = if (backend == .metal) 768 * 1024 * 1024 else 512 * 1024 * 1024, .output_bytes = batch * 768 * 4 };
}

pub fn preparedAudioRunRequest(backend: @import("../backends/backends.zig").BackendType, input_bytes: usize, retained_bytes: usize, batch: usize, sequence: usize) !@import("../backends/session.zig").RunRequest {
    return preparedRunRequest(backend, input_bytes, retained_bytes, batch, sequence, audioRunRequest(backend, 0, 0, batch).workspace_bytes);
}

/// Audio-only clips: conformer context stays independent per clip; length-
/// qualified cohorts share the downstream embedding encoder and final pooling.
pub fn embedAudios(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, clips: []const @import("audio_preparation.zig").Clip, options: Options, lock: ?*std.atomic.Mutex, supplied: ?Control, errors: ?[]?anyerror) !AudioBatchResult {
    const prep = @import("audio_preparation.zig");
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.UnsupportedEmbeddingGemma2Backend;
    if (!cfg.audio) return error.NoAudioSession;
    if (!encoder.validDimension(options.dimensions)) return error.InvalidEmbeddingDimensions;
    _ = try encoder.taskPrefix(options.task_type);
    const control = supplied orelse Control{};
    try control.check();
    if (errors) |items| {
        if (items.len != clips.len) return error.InvalidInputShape;
        @memset(items, null);
    }
    const vectors = try out.alloc([]f32, clips.len);
    @memset(vectors, &.{});
    errdefer {
        for (vectors) |vector| out.free(vector);
        out.free(vectors);
    }
    const token_counts = try out.alloc(usize, clips.len);
    @memset(token_counts, 0);
    errdefer out.free(token_counts);
    if (!options.resident_audio) {
        for (clips, 0..) |clip, index| {
            const part: Part = if (clip.pcm) |pcm| .{ .pcm = pcm } else .{ .audio = .{ .bytes = clip.bytes, .decode_options = clip.decode_options } };
            const result = embed(out, session, tokenizer, .{ .content = &.{part} }, options, lock, control) catch |err| {
                if (errors) |items| {
                    if (prep.abort(err)) return err;
                    items[index] = err;
                    continue;
                }
                return err;
            };
            vectors[index] = result.vector;
            token_counts[index] = result.input_tokens;
        }
        return .{ .vectors = vectors, .input_tokens = token_counts, .execution = .serial };
    }
    if (clips.len == 0) return .{ .vectors = vectors, .input_tokens = token_counts, .execution = .serial };
    var slots: [2]prep.Wave = undefined;
    var live: [2]bool = @splat(false);
    defer for (&slots, live) |*slot, exists| if (exists) slot.deinit();
    var current: usize = 0;
    var offset: usize = 0;
    const first = @min(@as(usize, 4), clips.len);
    slots[0] = prep.Wave.initWithLimits(session, clips[0..first], if (errors) |e| e[0..first] else null, control, .gemma4, .{ .preparation_bytes = 64 * 1024 * 1024, .decode_working_bytes = options.max_audio_decode_working_bytes });
    live[0] = true;
    slots[0].run();
    var observation = BatchExecution.Observation{};
    while (offset < clips.len) {
        try control.check();
        const slot = &slots[current];
        slot.join();
        if (slot.failure) |err| return err;
        if (options.timings) |t| t.preprocess_ns += slot.prepare_ns;
        const next = 1 - current;
        const next_offset = offset + slot.consumed;
        const next_count = @min(@as(usize, 4), clips.len - next_offset);
        if (next_count > 0) {
            slots[next] = prep.Wave.initWithLimits(session, clips[next_offset..][0..next_count], if (errors) |e| e[next_offset..][0..next_count] else null, control, .gemma4, .{ .preparation_bytes = 64 * 1024 * 1024, .decode_working_bytes = options.max_audio_decode_working_bytes });
            live[next] = true;
            if (options.prepare_ahead) {
                const spawned = slots[next].start();
                if (options.timings) |t| t.preparation_jobs += @intFromBool(spawned);
            }
        }
        if (options.timings) |t| t.max_prepared_audio = @max(t.max_prepared_audio, slot.clips.len + if (options.prepare_ahead) next_count else 0);
        if (slot.retained > 0) {
            var execution_waiter = Scheduler.Waiter{};
            const staged = audioUsesStagedExecution(session, lock);
            if (!staged) try enterModel(session, lock, control, &execution_waiter);
            defer if (!staged) leaveModel(lock, &execution_waiter);
            try consumePreparedAudios(out, slot, tokenizer, cfg, options, vectors[offset..][0..slot.consumed], token_counts[offset..][0..slot.consumed], &observation, if (next_count > 0 and options.prepare_ahead) &slots[next] else null, lock);
        }
        slot.deinit();
        live[current] = false;
        offset = next_offset;
        if (next_count > 0) {
            if (!options.prepare_ahead) slots[next].run();
            slots[next].join();
            if (slots[next].failure) |err| if (prep.pressure(err)) {
                slots[next].deinit();
                slots[next] = prep.Wave.initWithLimits(session, clips[next_offset..][0..next_count], if (errors) |e| e[next_offset..][0..next_count] else null, control, .gemma4, .{ .preparation_bytes = 64 * 1024 * 1024, .decode_working_bytes = options.max_audio_decode_working_bytes });
                if (options.timings) |t| t.preparation_backpressure_retries += 1;
                slots[next].run();
            };
            current = next;
        }
    }
    try control.check();
    return .{ .vectors = vectors, .input_tokens = token_counts, .execution = observation.execution(observation.native_items + observation.serial_items) };
}

fn audioUsesStagedExecution(session: Session, lock: ?*std.atomic.Mutex) bool {
    return switch (session.backend()) {
        .native, .cuda => true,
        .metal => lock != null and session.model_lifetime != null and session.run_admission != null,
        else => false,
    };
}

fn consumePreparedAudios(out: std.mem.Allocator, slot: *@import("audio_preparation.zig").Wave, tokenizer: Tokenizer, cfg: encoder.Config, options: Options, vectors: [][]f32, token_counts: []usize, observation: *BatchExecution.Observation, future: ?*@import("audio_preparation.zig").Wave, lock: ?*std.atomic.Mutex) !void {
    if (slot.retained == 0) return;
    // CPU preparation has its own 64-MiB ceiling. The admitted current GPU
    // phase may use the existing 512-MiB host workspace; the future CPU slot
    // keeps its smaller preparation ceiling and owns no device reservation.
    slot.bounded.limit = 512 * 1024 * 1024;
    const a = slot.allocator();
    var sequence: usize = 1;
    for (slot.gemma[0..slot.retained]) |*prepared| sequence = @max(sequence, prepared.tokenCount() + 4);
    const request = try preparedAudioRunRequest(slot.session.backend(), slot.input_bytes, slot.retained_bytes, slot.retained, sequence);
    if (slot.bounded.live > request.host_preprocess_bytes) return error.MemoryBudgetExceeded;
    slot.bounded.limit = request.host_preprocess_bytes;
    var permit = admitWithVisionCacheReclaim(slot.session, request, slot.control) catch |err| blk: {
        if (!@import("audio_preparation.zig").pressure(err)) return err;
        var denied = err;
        if (future) |next| {
            next.deinit();
            next.failure = err;
            if (admitWithVisionCacheReclaim(slot.session, request, slot.control)) |permit|
                break :blk permit
            else |failure|
                denied = failure;
        }
        // Staged Metal takes its model and provider locks after admission. An
        // idle peer can release residency before any clips start projection.
        if (denied != error.ResourceTemporarilyUnavailable or slot.session.backend() != .metal or !audioUsesStagedExecution(slot.session, lock)) return denied;
        try slot.control.check();
        if (!slot.session.reclaimIdleForRunOutsideExecution()) return denied;
        break :blk try admitWithVisionCacheReclaim(slot.session, request, slot.control);
    };
    defer permit.deinit();
    const staged_cuda = slot.session.backend() == .cuda;
    const staged = audioUsesStagedExecution(slot.session, lock);
    const idle_backend = if (slot.session.backend() == .metal) request.workspace_bytes else 0;
    var execution_waiter = Scheduler.Waiter{};
    var stage_counters = StageLane.Counters{};
    defer collectStageCounters(options.timings, stage_counters);
    var lane = StageLane{ .execution_lane = options.execution_lane, .execution_lane_interactive = options.execution_lane_interactive, .session = slot.session, .gate = lock, .waiter = &execution_waiter, .cb = undefined, .control = slot.control, .permit = &permit, .idle_backend = idle_backend, .scheduling_enabled = false, .prepare_metal_audio_scratch = true, .active = false, .timings = if (options.timings != null) &stage_counters else null };
    defer lane.deinit();
    var unstaged: ?compute_provider.ManagedComputeBackend = null;
    defer if (unstaged) |*managed| managed.deinit();
    if (staged) {
        // Original admission/reclaim and future-wave retry stay outside ALL
        // numerical owners. The final Stage owns the same primary permit.
        try lane.prepareBeforeExecutionOwningPermit();
        try lane.enterInitial(a, slot.control);
    } else unstaged = try compute_provider.acquire(slot.session, a, null, slot.control);
    const cb = if (staged) lane.backend() else &unstaged.?.backend;
    const before = MediaTransferSnapshot.init(cb);
    defer observeResidentTransfers(cb, before, options);
    var order: [4]usize = undefined;
    for (order[0..slot.retained], 0..) |*index, n| index.* = n;
    // Small length buckets reduce padding; original indexes restore output order.
    const Less = struct {
        fn less(wave: *@import("audio_preparation.zig").Wave, lhs: usize, rhs: usize) bool {
            return wave.gemma[lhs].tokenCount() < wave.gemma[rhs].tokenCount();
        }
    };
    std.mem.sort(usize, order[0..slot.retained], slot, Less.less);
    var cursor: usize = 0;
    while (cursor < slot.retained) {
        var count: usize = 0;
        var total: usize = 0;
        var longest: usize = 0;
        for (order[cursor..slot.retained]) |index| {
            const length = slot.gemma[index].tokenCount() + 4;
            const next_max = @max(longest, length);
            if (length > 1024 or (count > 0 and next_max * (count + 1) * 4 > (total + length) * 5)) break;
            longest = next_max;
            total += length;
            count += 1;
        }
        if (count == 0) return error.EmbeddingInputTooLong;
        var inputs: [4]*const projector.PreparedAudio = undefined;
        for (order[cursor..][0..count], inputs[0..count]) |index, *input| input.* = &slot.gemma[index];
        const audio_started = mediaNow();
        var projected = try projector.encodePreparedEmbeddingGemma2AudioBatchResident(cb, a, inputs[0..count]);
        defer projected.deinit();
        const lengths = projected.tokens_per_image;
        for (lengths, order[cursor..][0..count]) |length, index| if (length != slot.gemma[index].tokenCount()) return error.InvalidTensorShape;
        if (options.timings) |t| {
            t.audio_ns += mediaNow() - audio_started;
            t.resident_cohorts += 1;
        }
        if (staged_cuda) try lane.prepareCudaInputHandoff(&projected.embeddings);
        const result = try runResidentMediaBatch(a, out, cb, cfg, tokenizer, &projected, options, true, if (cursor + count == slot.retained) &permit else null, null, if (staged) &lane else null);
        defer out.free(result);
        for (order[cursor..][0..count], result, lengths) |index, vector, tokens| {
            const dst = slot.indexes[index];
            vectors[dst] = vector;
            token_counts[dst] = tokens + 4;
        }
        observation.record(count);
        cursor += count;
    }
}

const MediaSource = union(enum) {
    images: []const []const u8,
    rasters: []const Raster,
    fn len(self: MediaSource) usize {
        return switch (self) {
            inline else => |items| items.len,
        };
    }
    fn slice(self: MediaSource, offset: usize, span: usize) MediaSource {
        return switch (self) {
            .images => |items| .{ .images = items[offset..][0..span] },
            .rasters => |items| .{ .rasters = items[offset..][0..span] },
        };
    }
    fn part(self: MediaSource, index: usize) Part {
        return switch (self) {
            .images => |items| .{ .image = items[index] },
            .rasters => |items| .{ .raster = items[index] },
        };
    }
    fn count(self: MediaSource, offset: usize) !usize {
        const remaining = self.len() - offset;
        if (self == .images) return @min(raster_max_batch, remaining);
        var lengths: [raster_max_batch + 1]usize = undefined;
        const candidates = @min(remaining, lengths.len);
        for (self.rasters[offset..][0..candidates], lengths[0..candidates]) |raster, *length| length.* = try projector.embeddingGemma2RasterSequenceLength(raster);
        return rasterBatchCount(lengths[0..candidates], remaining);
    }
};

const PreparationSlot = struct {
    session: Session,
    source: MediaSource,
    options: Options,
    control: Control,
    errors: ?[]?anyerror,
    bounded: @import("../runtime/bounded_allocator.zig").BoundedAllocator,
    permit: ?@import("../backends/session.zig").RunPermit = null,
    pixels: [raster_max_batch]projector.PreparedImage = undefined,
    indexes: [raster_max_batch]usize = undefined,
    retained: usize = 0,
    input_bytes: usize = 0,
    retained_bytes: usize = 0,
    prepare_ns: u64 = 0,
    failure: ?anyerror = null,
    thread: ?std.Thread = null,

    fn init(session: Session, source: MediaSource, options: Options, control: Control, errors: ?[]?anyerror) PreparationSlot {
        return .{ .session = session, .source = source, .options = options, .control = control, .errors = errors, .bounded = .{ .backing = workspaceBackingAllocator(session.backend()), .limit = 512 * 1024 * 1024 } };
    }
    fn allocator(self: *PreparationSlot) std.mem.Allocator {
        return self.bounded.allocator();
    }
    fn run(self: *PreparationSlot) void {
        self.prepare() catch |err| {
            self.failure = if (err == error.OutOfMemory and self.bounded.denied) error.MemoryBudgetExceeded else err;
        };
    }
    fn start(self: *PreparationSlot) bool {
        if (comptime @import("builtin").single_threaded or @import("builtin").cpu.arch.isWasm() or @import("builtin").os.tag == .freestanding) {
            self.run();
            return false;
        } else {
            self.thread = std.Thread.spawn(.{}, PreparationSlot.run, .{self}) catch {
                self.run();
                return false;
            };
            return true;
        }
    }
    fn join(self: *PreparationSlot) void {
        if (comptime !@import("builtin").single_threaded and !@import("builtin").cpu.arch.isWasm() and @import("builtin").os.tag != .freestanding) {
            if (self.thread) |thread| {
                thread.join();
                self.thread = null;
            }
        }
    }
    fn deinit(self: *PreparationSlot) void {
        self.join();
        self.releasePrepared();
    }
    fn releasePrepared(self: *PreparationSlot) void {
        for (self.pixels[0..self.retained]) |image| image.deinit();
        self.retained = 0;
        if (self.permit) |*permit| {
            permit.deinit();
            self.permit = null;
        }
        std.debug.assert(self.bounded.live == 0);
    }
    fn prepare(self: *PreparationSlot) !void {
        try self.control.check();
        const started = mediaNow();
        errdefer self.releasePrepared();
        for (0..self.source.len()) |index| {
            const part = self.source.part(index);
            validateGroup(.{ .content = &.{part} }, self.options) catch |err| {
                if (self.errors) |errors| errors[index] = err else return err;
            };
            self.input_bytes = std.math.add(usize, self.input_bytes, partBytes(part).len) catch return error.ResourceLimitExceeded;
        }
        self.permit = try admitHostPreprocess(self.session, std.math.add(usize, self.input_bytes, if (self.source == .rasters) try rasterPreparationBytes(self.session.backend(), self.source.rasters) else 512 * 1024 * 1024) catch return error.ResourceLimitExceeded, self.control);
        const image_scope = @import("antfly_image").work_control.Scope.enter(self.control.imageWorkControl());
        defer image_scope.deinit();
        for (0..self.source.len()) |index| {
            try self.control.check();
            if (self.errors) |errors| if (errors[index] != null) continue;
            self.pixels[self.retained] = switch (self.source.part(index)) {
                .image => |bytes| projector.prepareEmbeddingGemma2ImageForBackend(self.allocator(), bytes, self.session.backend()),
                .raster => |raster| projector.prepareEmbeddingGemma2RasterForBackend(self.allocator(), raster, self.session.backend()),
                else => unreachable,
            } catch |err| {
                if (self.errors) |errors| {
                    if (err == error.OutOfMemory or err == error.Cancelled or err == error.Canceled or err == error.Timeout or err == error.DeadlineExceeded or err == error.MemoryBudgetExceeded) return err;
                    errors[index] = err;
                    continue;
                }
                return err;
            };
            self.indexes[self.retained] = index;
            self.retained += 1;
        }
        self.retained_bytes = self.input_bytes;
        for (self.pixels[0..self.retained]) |image| self.retained_bytes = std.math.add(usize, self.retained_bytes, image.retainedBytes()) catch return error.ResourceLimitExceeded;
        try self.permit.?.retainHostBytes(self.retained_bytes);
        self.prepare_ns = mediaNow() - started;
    }
};

/// Two stable slots: one consumer and at most one CPU producer. Every exit
/// drains the producer before releasing borrowed sources or slot allocators.
fn embedPreparedMedia(out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, cfg: encoder.Config, source: MediaSource, options: Options, lock: ?*std.atomic.Mutex, control: Control, errors: ?[]?anyerror) !RasterBatchResult {
    const vectors = try out.alloc([]f32, source.len());
    var initialized: usize = 0;
    errdefer {
        for (vectors[0..initialized]) |vector| out.free(vector);
        out.free(vectors);
    }
    if (source.len() == 0) return .{ .vectors = vectors, .execution = .serial };
    // Each ready wave takes one FIFO turn. CPU preparation and queue waiting
    // retain bounded host leases, never the execution gate/provider lease.
    var slots: [2]PreparationSlot = undefined;
    var live: [2]bool = @splat(false);
    defer for (&slots, live) |*slot, exists| if (exists) slot.deinit();
    var current: usize = 0;
    var count = try source.count(0);
    slots[current] = PreparationSlot.init(session, source.slice(0, count), options, control, if (errors) |e| e[0..count] else null);
    live[current] = true;
    slots[current].run();
    var observation = BatchExecution.Observation{};
    while (initialized < source.len()) {
        try control.check();
        const slot = &slots[current];
        slot.join();
        if (slot.failure) |failure| return failure;
        if (options.timings) |t| t.preprocess_ns += slot.prepare_ns;
        const next = 1 - current;
        const next_offset = initialized + count;
        var next_count: usize = 0;
        if (next_offset < source.len()) {
            next_count = try source.count(next_offset);
            slots[next] = PreparationSlot.init(session, source.slice(next_offset, next_count), options, control, if (errors) |e| e[next_offset..][0..next_count] else null);
            live[next] = true;
            const spawned = slots[next].start();
            if (options.timings) |t| {
                t.preparation_jobs += @intFromBool(spawned);
                t.max_prepared_images = @max(t.max_prepared_images, count + next_count);
            }
        } else if (options.timings) |t| t.max_prepared_images = @max(t.max_prepared_images, count);
        {
            const temporary = try consumePreparedMedia(out, slot, tokenizer, cfg, if (next_count != 0) &slots[next] else null, lock);
            defer out.free(temporary);
            var valid: usize = 0;
            for (temporary) |vector| {
                vectors[initialized] = vector;
                initialized += 1;
                valid += @intFromBool(vector.len != 0);
            }
            if (valid != 0) observation.record(valid);
        }
        slot.deinit();
        live[current] = false;
        if (next_count != 0) {
            slots[next].join();
            // Speculative host admission must not turn an otherwise-fitting
            // sequential request into an error. Retry once after draining the
            // previous wave; codec/control/runtime failures never retry.
            if (slots[next].failure) |failure| if (isPreparationPressure(failure)) {
                slots[next].deinit();
                slots[next] = PreparationSlot.init(session, source.slice(next_offset, next_count), options, control, if (errors) |e| e[next_offset..][0..next_count] else null);
                if (options.timings) |t| t.preparation_backpressure_retries += 1;
                slots[next].run();
            };
            current = next;
            count = next_count;
        }
    }
    try control.check();
    return .{ .vectors = vectors, .execution = observation.execution(observation.native_items + observation.serial_items) };
}

/// Vision intermediates drain before the embedding encoder starts. Projected
/// rows stay resident across that boundary and are covered by output storage.
/// Reserve the larger phase workspace rather than adding disjoint lifetimes.
fn retainPackedPhase(permit: *RunPermit, batch: usize, packed_rows: ResidentPackedGroups) !void {
    if (try packedPhaseRequest(permit, batch, packed_rows)) |phase| try permit.retainForRun(phase);
}
fn packedPhaseRequest(permit: *const RunPermit, batch: usize, packed_rows: ResidentPackedGroups) !?@import("../backends/session.zig").RunRequest {
    if (!packed_rows.compact_input) return preparedPhaseRequest(permit, batch, packed_rows.sequence);
    const old = permit.request orelse return null;
    var active: usize = 0;
    for (packed_rows.mask) |value| active += @intFromBool(value != 0);
    return .{ .batch = 1, .sequence = active, .input_bytes = old.input_bytes, .backend_input_bytes = active * 512 * 4, .pre_admitted_host_bytes = old.pre_admitted_host_bytes, .host_preprocess_bytes = @min(old.host_preprocess_bytes, 128 * 1024 * 1024 + active * 192 * 1024), .preprocessing_complete = true, .workspace_planned = old.workspace_planned, .workspace_bytes = @min(old.workspace_bytes, 256 * 1024 * 1024 + active * 192 * 1024), .output_bytes = batch * 768 * 4 };
}
fn retainPreparedPhase(permit: *RunPermit, batch: usize, sequence: usize) !void {
    if (try preparedPhaseRequest(permit, batch, sequence)) |phase| try permit.retainForRun(phase);
}
fn preparedPhaseRequest(permit: *const RunPermit, batch: usize, sequence: usize) !?@import("../backends/session.zig").RunRequest {
    const old = permit.request orelse return null;
    var phase = try preparedRunRequest(permit.session.backend(), old.input_bytes, old.pre_admitted_host_bytes, batch, sequence, 0);
    // Keep any still-owned features and packing allocations within the previous
    // host ceiling while retiring the drained projector workspace. Image callers
    // have already released their owned preparation and its matching credit.
    phase.host_preprocess_bytes = @min(old.host_preprocess_bytes, phase.host_preprocess_bytes);
    phase.preprocessing_complete = true;
    return phase;
}

fn preparedRunRequest(backend: @import("../backends/backends.zig").BackendType, input_bytes: usize, retained_bytes: usize, batch: usize, sequence: usize, media_workspace: usize) !@import("../backends/session.zig").RunRequest {
    if (batch == 0 or sequence == 0 or sequence > 1024) return error.EmbeddingInputTooLong;
    const per_row = try std.math.add(usize, try std.math.mul(usize, sequence, 192 * 1024), try std.math.mul(usize, try std.math.mul(usize, sequence, sequence), 48));
    const language = try std.math.add(usize, 64 * 1024 * 1024, try std.math.mul(usize, batch, per_row));
    // Retained preparation is additive so it can be released independently
    // without increasing the execution lease or borrowing its host credit.
    const prepared = retained_bytes -| input_bytes;
    const host = try std.math.add(usize, prepared, @min(@as(usize, 512 * 1024 * 1024), try std.math.add(usize, 64 * 1024 * 1024, language)));
    const legacy: usize = if (backend == .metal) 768 * 1024 * 1024 else 512 * 1024 * 1024;
    return .{ .batch = batch, .sequence = sequence, .workspace_planned = boundedVision(backend), .input_bytes = input_bytes, .backend_input_bytes = try std.math.mul(usize, try std.math.mul(usize, batch, sequence), 512 * 4), .pre_admitted_host_bytes = retained_bytes, .host_preprocess_bytes = host, .workspace_bytes = @max(media_workspace, @min(legacy, try std.math.add(usize, 256 * 1024 * 1024, language))), .output_bytes = try std.math.mul(usize, batch, 768 * 4) };
}

/// Raster geometry is known before execution. Metal borrows its source;
/// CPU resize and CUDA RGB packing reserve their actual bounded preparation.
fn rasterPreparationBytes(backend: @import("../backends/backends.zig").BackendType, rasters: []const Raster) !usize {
    if (backend == .metal) return 0;
    var bytes: usize = 64 * 1024 * 1024;
    for (rasters) |raster| {
        const g = try projector.embeddingGemma2ImageGeometry(raster.width, raster.height);
        const area = if (backend == .cuda) try std.math.mul(usize, raster.width, raster.height) else try std.math.mul(usize, g.width, g.height);
        bytes = try std.math.add(usize, bytes, try std.math.mul(usize, area, if (backend == .cuda) 3 else 12));
    }
    return bytes;
}
fn preparedImageRunRequest(backend: @import("../backends/backends.zig").BackendType, input: usize, retained: usize, pixels: []const projector.PreparedImage, max_tokens: usize, scratch: usize) !@import("../backends/session.zig").RunRequest {
    var sequence: usize = 1;
    for (pixels) |item| sequence = @max(sequence, item.geometry.tokenCount() + 4);
    return preparedRunRequest(backend, input, retained, pixels.len, @min(sequence, max_tokens), scratch);
}
/// Projection has fenced all reads of these sources. Release owned pixels and
/// reduce both leases together: no stale credit survives in the run request.
fn releaseImagePreparation(pixels: []projector.PreparedImage, host: *RunPermit, run: *RunPermit, lane: *StageLane) !void {
    const old = run.request orelse return;
    const released = old.pre_admitted_host_bytes -| old.input_bytes;
    for (pixels) |*item| {
        item.deinit();
        item.pixels = &.{};
        item.source = null;
    }
    var phase = old;
    phase.pre_admitted_host_bytes = old.input_bytes;
    phase.host_preprocess_bytes -= released;
    if (lane.permit != run) return error.EmbeddingStageChanged;
    try lane.releasePreparation(host, phase, old.input_bytes);
}

/// Queue planning and execution use the same physical-input/vision policy.
/// This estimate grants no preprocessing credit: the queue owns no host lease.
pub fn imageHeaderRunRequest(backend: @import("../backends/backends.zig").BackendType, input_bytes: usize, decoded_bytes: usize, batch: usize, sequence: usize, patches: usize) !@import("../backends/session.zig").RunRequest {
    const scratch = try projector.embeddingGemma2GeometryPlanScratch(patches, sequence -| 4, batch);
    var request = try preparedRunRequest(backend, input_bytes, input_bytes, batch, sequence, scratch);
    request.pre_admitted_host_bytes = 0;
    request.host_preprocess_bytes = try std.math.add(usize, request.host_preprocess_bytes, decoded_bytes);
    return request;
}

pub fn imageRunRequest(backend: @import("../backends/backends.zig").BackendType, input_bytes: usize, retained_bytes: usize, batch: usize, vision_scratch: usize) @import("../backends/session.zig").RunRequest {
    return .{ .batch = batch, .sequence = raster_max_sequence, .input_bytes = input_bytes, .pre_admitted_host_bytes = retained_bytes, .host_preprocess_bytes = 512 * 1024 * 1024, .workspace_bytes = @max(vision_scratch, if (backend == .metal) @as(usize, 768 * 1024 * 1024) else @as(usize, 512 * 1024 * 1024)), .output_bytes = batch * 768 * 4 };
}

fn isPreparationPressure(failure: anyerror) bool {
    return failure == error.MemoryBudgetExceeded or failure == error.ResourceLimitExceeded or failure == error.ResourceTemporarilyUnavailable;
}

/// The prepared contract prevents unreserved dense attention/FFN fallback.
/// Any declined plan drains its frames and partial results before this catch.
/// An independent supplement owns the legacy peak until projection completes;
/// never release/reacquire the base or reclaim model caches under its provider.
fn projectPreparedImages(comptime resident: bool, cb: *const ComputeBackend, a: std.mem.Allocator, pixels: []const projector.PreparedImage, scratch: usize, permit: *RunPermit, control: Control, timings: ?*MediaTimings, bounded: ?*@import("../runtime/bounded_allocator.zig").BoundedAllocator, retained_workspace: usize, credit: ?*const RunPermit, lane: *StageLane) !(if (resident) projector.ResidentProjectedImages else projector.ProjectedImages) {
    const Run = struct {
        fn call(backend: *const ComputeBackend, allocator: std.mem.Allocator, images: []const projector.PreparedImage, options: projector.ImageBatchOptions) !(if (resident) projector.ResidentProjectedImages else projector.ProjectedImages) {
            if (resident) return projector.encodePreparedEmbeddingGemma2ImagesResident(backend, allocator, images, options);
            return projector.encodePreparedEmbeddingGemma2Images(backend, allocator, images, options);
        }
    };
    const previous_limit = if (bounded) |allocator| allocator.limit else 0;
    defer if (bounded) |allocator| {
        allocator.limit = previous_limit;
    };
    const prepared = boundedVision(permit.session.backend());
    if (prepared) if (timings) |t| {
        t.prepared_vision_attempts += 1;
    };
    var request = permit.request orelse return error.InvalidAdmissionLeaseReduction;
    request.workspace_bytes = @max(request.workspace_bytes, try std.math.add(usize, scratch, retained_workspace));
    var phase = if (permit.session.run_admission) |admission| try lane.admitPhaseScoped(try admission.estimateRequest(request, permit.session.outputInfo()), credit) else lane.emptyPhase();
    defer phase.deinit();
    var result = Run.call(cb, a, pixels, .{ .max_scratch_bytes = scratch, .require_prepared_vision = prepared }) catch |err| fallback: {
        if (err != error.PreparedVisionUnavailable) return err;
        if (cb.decoderRuntimeHasActiveFrame() or cb.decoderRuntimeHasSubmittedFrame()) return error.PreparedVisionFallbackBusy;
        if (timings) |t| t.vision_plan_fallbacks += 1;
        try control.check();
        const legacy = try projector.embeddingGemma2PreparedScratch(pixels, 2 * 1024 * 1024 * 1024);
        phase.deinit();
        request.workspace_bytes = @max(request.workspace_bytes, try std.math.add(usize, legacy, retained_workspace));
        request.host_preprocess_bytes = @max(request.host_preprocess_bytes, 512 * 1024 * 1024);
        var supplement = if (permit.session.run_admission) |admission| try lane.admitPhaseScoped(try admission.estimateRequest(request, permit.session.outputInfo()), credit) else lane.emptyPhase();
        defer supplement.deinit();
        if (bounded) |allocator| allocator.limit = @max(allocator.limit, @as(usize, 512 * 1024 * 1024));
        break :fallback try Run.call(cb, a, pixels, .{ .max_scratch_bytes = legacy });
    };
    errdefer result.deinit();
    if (resident) try lane.retainProjectedOutput(&result);
    return result;
}

fn boundedGroupPlanning(backend: @import("../backends/backends.zig").BackendType, options: Options) bool {
    return boundedVision(backend) and options.prepare_ahead and options.resident_images and options.resident_audio;
}
fn preparedVisionScratch(session: Session, images: []const projector.PreparedImage, limit: usize, control: Control) !usize {
    const backend = session.backend();
    const tower = if (boundedVision(backend)) try projector.embeddingGemma2PreparedPlanScratch(images) else try projector.embeddingGemma2PreparedScratch(images, limit);
    // CUDA source projections may pad tower rows and keep a separate pooling
    // bank live. Use both bounds for receivers without an authenticated policy.
    var source_pool = backend == .cuda;
    var source_padded = source_pool;
    if (comptime @import("build_options").enable_cuda) if (source_pool) {
        if (try @import("../backends/cold_compute_target.zig").Retained.acquire(session, control)) |value| {
            var retained = value;
            defer retained.deinit();
            const CudaCompute = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
            if (try CudaCompute.sourceVisionGeometryForTarget(retained.target)) |geometry|
                source_padded = geometry == .source_padded;
            if (try CudaCompute.sourceScalarStorageForTarget(retained.target, .linear)) |linear|
                source_pool = projector.embeddingGemma2SourcePoolSelected(.cuda, linear);
        }
    };
    const pool = try projector.embeddingGemma2SourcePoolScratch(images, source_pool);
    const source_tower = if (source_padded) try projector.embeddingGemma2SourceVisionScratch(images) else 0;
    if (source_tower > limit) return error.ImageBatchBudgetExceeded;
    return std.math.add(usize, @max(tower, source_tower), pool);
}

pub fn boundedVision(backend: @import("../backends/backends.zig").BackendType) bool {
    return backend == .metal and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_VISION_PLAN");
}
fn consumePreparedMedia(out: std.mem.Allocator, slot: *PreparationSlot, tokenizer: Tokenizer, cfg: encoder.Config, lookahead: ?*PreparationSlot, lock: ?*std.atomic.Mutex) ![][]f32 {
    const a = slot.allocator();
    const session = slot.session;
    const options = slot.options;
    const control = slot.control;
    const vectors = try out.alloc([]f32, slot.source.len());
    @memset(vectors, &.{});
    errdefer {
        for (vectors) |vector| out.free(vector);
        out.free(vectors);
    }
    if (slot.retained == 0) return vectors;
    const vision_limit: usize = 2 * 1024 * 1024 * 1024;
    const vision_scratch = try preparedVisionScratch(session, slot.pixels[0..slot.retained], vision_limit, control);
    var sequence: usize = 1;
    for (slot.pixels[0..slot.retained]) |pixels| sequence = @max(sequence, pixels.geometry.tokenCount() + 4);
    const request = try preparedRunRequest(session.backend(), slot.input_bytes, slot.retained_bytes, slot.retained, sequence, vision_scratch);
    if (slot.bounded.live > request.host_preprocess_bytes) return error.MemoryBudgetExceeded;
    slot.bounded.limit = @min(@as(usize, 512 * 1024 * 1024), request.host_preprocess_bytes);
    var permit = admitWithVisionCacheReclaim(session, request, control) catch |err| blk: {
        const future = lookahead orelse return err;
        if (!isPreparationPressure(err)) return err;
        // Speculation must not occupy the budget needed by the current wave.
        // Drain/free it before retrying GPU admission; the owner will prepare
        // that wave again after the current one has released its permit.
        future.deinit();
        future.failure = err;
        break :blk try admitWithVisionCacheReclaim(session, request, control);
    };
    defer permit.deinit();
    var execution_waiter = Scheduler.Waiter{};
    var stage_counters = StageLane.Counters{};
    defer collectStageCounters(options.timings, stage_counters);
    var lane = StageLane{ .execution_lane = options.execution_lane, .execution_lane_interactive = options.execution_lane_interactive, .session = session, .gate = lock, .waiter = &execution_waiter, .cb = undefined, .control = control, .permit = &permit, .idle_backend = 0, .scheduling_enabled = false, .timings = if (options.timings != null) &stage_counters else null };
    defer lane.deinit();
    try lane.prepareBeforeExecution();
    try lane.enterInitial(a, control);
    const managed = &lane.managed.?;
    const transfer_before = MediaTransferSnapshot.init(&managed.backend);
    defer observeResidentTransfers(&managed.backend, transfer_before, options);
    const vision_started = mediaNow();
    if (residentImagesEnabled(&managed.backend, options)) {
        if (options.timings) |t| t.resident_cohorts += 1;
        var resident = try projectPreparedImages(true, &managed.backend, a, slot.pixels[0..slot.retained], vision_scratch, &permit, control, options.timings, &slot.bounded, 0, null, &lane);
        defer resident.deinit();
        if (options.timings) |t| t.vision_ns += mediaNow() - vision_started;
        try releaseImagePreparation(slot.pixels[0..slot.retained], &slot.permit.?, &permit, &lane);
        slot.retained_bytes = slot.input_bytes;
        const compact = try runResidentMediaBatch(a, out, &managed.backend, cfg, tokenizer, &resident, options, false, &permit, null, if (managed.backend.kind() == .cuda) &lane else null);
        defer out.free(compact);
        for (slot.indexes[0..slot.retained], compact) |index, vector| vectors[index] = vector;
        try control.check();
        return vectors;
    }
    if (options.timings) |t| t.host_cohorts += 1;
    var projected = try projectPreparedImages(false, &managed.backend, a, slot.pixels[0..slot.retained], vision_scratch, &permit, control, options.timings, &slot.bounded, 0, null, &lane);
    defer projected.deinit();
    try releaseImagePreparation(slot.pixels[0..slot.retained], &slot.permit.?, &permit, &lane);
    slot.retained_bytes = slot.input_bytes;
    const pack_started = mediaNow();
    var groups: [raster_max_batch]PreparedGroup = undefined;
    var initialized: usize = 0;
    defer for (groups[0..initialized]) |group| group.deinit(a);
    var offset: usize = 0;
    for (slot.indexes[0..slot.retained], projected.tokens_per_image) |index, tokens| {
        const count = tokens * projected.hidden_size;
        groups[initialized] = try prepareGroupWithImage(a, &managed.backend, tokenizer, .{ .content = &.{slot.source.part(index)} }, options, control, .{ .id = 258880, .embeddings = projected.embeddings[offset..][0..count], .tokens = tokens });
        offset += count;
        initialized += 1;
    }
    if (options.timings) |t| {
        t.vision_ns += pack_started - vision_started;
        t.pack_ns += mediaNow() - pack_started;
    }
    const compact = try runPreparedBatchTimed(a, out, &managed.backend, cfg, groups[0..initialized], options, &permit);
    defer out.free(compact);
    for (slot.indexes[0..slot.retained], compact) |index, vector| vectors[index] = vector;
    try control.check();
    return vectors;
}

fn embedImageCohort(a: std.mem.Allocator, out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, cfg: encoder.Config, images: []const []const u8, options: Options, lock: ?*std.atomic.Mutex, control: Control, item_errors: ?[]?anyerror) ![][]f32 {
    var input_bytes: usize = 0;
    for (images, 0..) |bytes, index| {
        validateGroup(.{ .content = &.{.{ .image = bytes }} }, options) catch |err| {
            if (item_errors) |errors| errors[index] = err else return err;
        };
        input_bytes = std.math.add(usize, input_bytes, bytes.len) catch return error.ResourceLimitExceeded;
    }
    const vision_limit: usize = if (session.backend() == .metal or session.backend() == .cuda) 2 * 1024 * 1024 * 1024 else 512 * 1024 * 1024;
    // Encoded dimensions are not known until decoding. Reserve bounded host
    // preprocessing before codecs; reserve GPU scratch under the model lock.
    const preprocessing_bytes = std.math.add(usize, input_bytes, 512 * 1024 * 1024) catch return error.ResourceLimitExceeded;
    var host_permit = try admitHostPreprocess(session, preprocessing_bytes, control);
    defer host_permit.deinit();
    const image_scope = @import("antfly_image").work_control.Scope.enter(control.imageWorkControl());
    defer image_scope.deinit();
    const preprocess_started = mediaNow();
    var pixels: [raster_max_batch]projector.PreparedImage = undefined;
    var indexes: [raster_max_batch]usize = undefined;
    var retained: usize = 0;
    defer for (pixels[0..retained]) |item| item.deinit();
    for (images, 0..) |bytes, index| {
        try control.check();
        if (item_errors) |errors| if (errors[index] != null) continue;
        pixels[retained] = projector.prepareEmbeddingGemma2ImageForBackend(a, bytes, session.backend()) catch |err| {
            if (item_errors) |errors| {
                if (err == error.OutOfMemory or err == error.Cancelled or err == error.Canceled or err == error.Timeout or err == error.DeadlineExceeded or err == error.MemoryBudgetExceeded) return err;
                errors[index] = err;
                continue;
            }
            return err;
        };
        indexes[retained] = index;
        retained += 1;
    }
    const vectors = try out.alloc([]f32, images.len);
    @memset(vectors, &.{});
    errdefer {
        for (vectors) |vector| out.free(vector);
        out.free(vectors);
    }
    if (options.timings) |t| t.preprocess_ns += mediaNow() - preprocess_started;
    if (retained == 0) return vectors;
    var retained_bytes = input_bytes;
    for (pixels[0..retained]) |item| retained_bytes = std.math.add(usize, retained_bytes, item.retainedBytes()) catch return error.ResourceLimitExceeded;
    try host_permit.retainHostBytes(retained_bytes);
    const vision_scratch = try preparedVisionScratch(session, pixels[0..retained], vision_limit, control);
    const request = try preparedImageRunRequest(session.backend(), input_bytes, retained_bytes, pixels[0..retained], options.max_tokens, vision_scratch);
    var execution_waiter = Scheduler.Waiter{};
    var permit = try admitWithVisionCacheReclaim(session, request, control);
    defer permit.deinit();
    var stage_counters = StageLane.Counters{};
    defer collectStageCounters(options.timings, stage_counters);
    var lane = StageLane{ .execution_lane = options.execution_lane, .execution_lane_interactive = options.execution_lane_interactive, .session = session, .gate = lock, .waiter = &execution_waiter, .cb = undefined, .control = control, .permit = &permit, .idle_backend = 0, .scheduling_enabled = false, .timings = if (options.timings != null) &stage_counters else null };
    defer lane.deinit();
    try lane.prepareBeforeExecution();
    try lane.enterInitial(a, control);
    const managed = &lane.managed.?;
    const transfer_before = MediaTransferSnapshot.init(&managed.backend);
    defer observeResidentTransfers(&managed.backend, transfer_before, options);
    if (residentImagesEnabled(&managed.backend, options)) {
        if (options.timings) |t| t.resident_cohorts += 1;
        const started = mediaNow();
        var resident = try projectPreparedImages(true, &managed.backend, a, pixels[0..retained], vision_scratch, &permit, control, options.timings, null, 0, null, &lane);
        defer resident.deinit();
        if (options.timings) |t| t.vision_ns += mediaNow() - started;
        try releaseImagePreparation(pixels[0..retained], &host_permit, &permit, &lane);
        const compact = try runResidentMediaBatch(a, out, &managed.backend, cfg, tokenizer, &resident, options, false, &permit, null, if (managed.backend.kind() == .cuda) &lane else null);
        defer out.free(compact);
        for (indexes[0..retained], compact) |index, vector| vectors[index] = vector;
        try control.check();
        return vectors;
    }
    if (options.timings) |t| t.host_cohorts += 1;
    const vision_started = mediaNow();
    var projected = try projectPreparedImages(false, &managed.backend, a, pixels[0..retained], vision_scratch, &permit, control, options.timings, null, 0, null, &lane);
    defer projected.deinit();
    try releaseImagePreparation(pixels[0..retained], &host_permit, &permit, &lane);
    const pack_started = mediaNow();
    var prepared: [raster_max_batch]PreparedGroup = undefined;
    var initialized: usize = 0;
    defer for (prepared[0..initialized]) |row| row.deinit(a);
    var offset: usize = 0;
    for (indexes[0..retained], projected.tokens_per_image) |index, tokens| {
        const count = tokens * projected.hidden_size;
        prepared[initialized] = try prepareGroupWithImage(a, &managed.backend, tokenizer, .{ .content = &.{.{ .image = images[index] }} }, options, control, .{ .id = 258880, .embeddings = projected.embeddings[offset..][0..count], .tokens = tokens });
        offset += count;
        initialized += 1;
    }
    if (options.timings) |t| {
        t.vision_ns += pack_started - vision_started;
        t.pack_ns += mediaNow() - pack_started;
    }
    const compact = try runPreparedBatchTimed(a, out, &managed.backend, cfg, prepared[0..initialized], options, &permit);
    defer out.free(compact);
    for (indexes[0..retained], compact) |index, vector| vectors[index] = vector;
    try control.check();
    return vectors;
}

fn embedRasterCohort(a: std.mem.Allocator, out: std.mem.Allocator, session: Session, tokenizer: Tokenizer, cfg: encoder.Config, rasters: []const Raster, options: Options, lock: ?*std.atomic.Mutex, control: Control) ![][]f32 {
    var input_bytes: usize = 0;
    for (rasters) |raster| {
        try validateGroup(.{ .content = &.{.{ .raster = raster }} }, options);
        input_bytes = std.math.add(usize, input_bytes, raster.bytes.len) catch return error.ResourceLimitExceeded;
    }
    const vision_limit: usize = if (session.backend() == .metal or session.backend() == .cuda) 2 * 1024 * 1024 * 1024 else 512 * 1024 * 1024;
    _ = try projector.embeddingGemma2RasterScratch(rasters, vision_limit);
    var host_permit = try admitHostPreprocess(session, try std.math.add(usize, input_bytes, try rasterPreparationBytes(session.backend(), rasters)), control);
    defer host_permit.deinit();
    const image_scope = @import("antfly_image").work_control.Scope.enter(control.imageWorkControl());
    defer image_scope.deinit();
    const preprocess_started = mediaNow();
    var pixels: [raster_max_batch]projector.PreparedImage = undefined;
    var pixel_count: usize = 0;
    defer for (pixels[0..pixel_count]) |item| item.deinit();
    for (rasters) |raster| {
        try control.check();
        pixels[pixel_count] = try projector.prepareEmbeddingGemma2RasterForBackend(a, raster, session.backend());
        pixel_count += 1;
    }
    if (options.timings) |t| t.preprocess_ns += mediaNow() - preprocess_started;
    var retained_bytes = input_bytes;
    for (pixels[0..pixel_count]) |item| retained_bytes = try std.math.add(usize, retained_bytes, item.retainedBytes());
    try host_permit.retainHostBytes(retained_bytes);
    const vision_scratch = try preparedVisionScratch(session, pixels[0..pixel_count], vision_limit, control);
    const request = try preparedImageRunRequest(session.backend(), input_bytes, retained_bytes, pixels[0..pixel_count], options.max_tokens, vision_scratch);
    var execution_waiter = Scheduler.Waiter{};
    var permit = try admitWithVisionCacheReclaim(session, request, control);
    defer permit.deinit();
    var stage_counters = StageLane.Counters{};
    defer collectStageCounters(options.timings, stage_counters);
    var lane = StageLane{ .execution_lane = options.execution_lane, .execution_lane_interactive = options.execution_lane_interactive, .session = session, .gate = lock, .waiter = &execution_waiter, .cb = undefined, .control = control, .permit = &permit, .idle_backend = 0, .scheduling_enabled = false, .timings = if (options.timings != null) &stage_counters else null };
    defer lane.deinit();
    try lane.prepareBeforeExecution();
    try lane.enterInitial(a, control);
    const managed = &lane.managed.?;
    const transfer_before = MediaTransferSnapshot.init(&managed.backend);
    defer observeResidentTransfers(&managed.backend, transfer_before, options);
    if (residentImagesEnabled(&managed.backend, options)) {
        if (options.timings) |t| t.resident_cohorts += 1;
        const started = mediaNow();
        var resident = try projectPreparedImages(true, &managed.backend, a, pixels[0..pixel_count], vision_scratch, &permit, control, options.timings, null, 0, null, &lane);
        defer resident.deinit();
        if (options.timings) |t| t.vision_ns += mediaNow() - started;
        try releaseImagePreparation(pixels[0..pixel_count], &host_permit, &permit, &lane);
        const vectors = try runResidentMediaBatch(a, out, &managed.backend, cfg, tokenizer, &resident, options, false, &permit, null, if (managed.backend.kind() == .cuda) &lane else null);
        errdefer {
            for (vectors) |vector| out.free(vector);
            out.free(vectors);
        }
        try control.check();
        return vectors;
    }
    if (options.timings) |t| t.host_cohorts += 1;
    const vision_started = mediaNow();
    var projected = try projectPreparedImages(false, &managed.backend, a, pixels[0..pixel_count], vision_scratch, &permit, control, options.timings, null, 0, null, &lane);
    defer projected.deinit();
    try releaseImagePreparation(pixels[0..pixel_count], &host_permit, &permit, &lane);
    const pack_started = mediaNow();
    var prepared: [raster_max_batch]PreparedGroup = undefined;
    var initialized: usize = 0;
    defer for (prepared[0..initialized]) |row| row.deinit(a);
    var projected_offset: usize = 0;
    for (rasters, projected.tokens_per_image) |raster, tokens| {
        try control.check();
        const count = tokens * projected.hidden_size;
        prepared[initialized] = try prepareGroupWithImage(a, &managed.backend, tokenizer, .{ .content = &.{.{ .raster = raster }} }, options, control, .{ .id = 258880, .embeddings = projected.embeddings[projected_offset..][0..count], .tokens = tokens });
        projected_offset += count;
        initialized += 1;
    }
    if (options.timings) |t| {
        t.vision_ns += pack_started - vision_started;
        t.pack_ns += mediaNow() - pack_started;
    }
    const vectors = try runPreparedBatchTimed(a, out, &managed.backend, cfg, prepared[0..initialized], options, &permit);
    errdefer {
        for (vectors) |vector| out.free(vector);
        out.free(vectors);
    }
    try control.check();
    return vectors;
}

const MediaTransferSnapshot = struct {
    metal: @import("../ops/ops.zig").NativeQuantTimingStats,
    cuda: @import("../ops/ops.zig").TrainingRuntimeStats,

    fn init(cb: *const ComputeBackend) MediaTransferSnapshot {
        return .{ .metal = cb.debugTimingSnapshot().provider, .cuda = cb.trainingRuntimeStats() };
    }
};

fn observeResidentTransfers(cb: *const ComputeBackend, before: MediaTransferSnapshot, options: Options) void {
    if (options.timings) |t| {
        const after = cb.debugTimingSnapshot().provider;
        if (cb.kind() == .metal) {
            t.gpu_frame_ns += after.decoder_runtime_frame_gpu_nanos -| before.metal.decoder_runtime_frame_gpu_nanos;
            t.frame_submits += after.decoder_runtime_frame_submits -| before.metal.decoder_runtime_frame_submits;
            t.frame_wait_ns += after.decoder_runtime_frame_wait_nanos -| before.metal.decoder_runtime_frame_wait_nanos;
            t.download_bytes = (t.download_bytes orelse 0) + after.metal_tensor_host_mirror_download_bytes - before.metal.metal_tensor_host_mirror_download_bytes;
            t.readbacks = (t.readbacks orelse 0) + after.metal_tensor_to_host_device_calls - before.metal.metal_tensor_to_host_device_calls;
            t.device_owned_peak_bytes = @max(t.device_owned_peak_bytes orelse 0, after.metal_tensor_device_owned_peak_live_bytes);
        } else if (cb.kind() == .cuda) {
            const runtime = cb.trainingRuntimeStats();
            t.download_bytes = (t.download_bytes orelse 0) + runtime.d2h_bytes - before.cuda.d2h_bytes;
            t.readbacks = (t.readbacks orelse 0) + runtime.download_events - before.cuda.download_events;
        }
    }
}

fn mediaTemplateKey(tokenizer: Tokenizer, count: usize, max_sequence: usize, is_audio: bool) ?u64 {
    const generation = tokenizer.cache_identity orelse return null;
    var hash = std.hash.Wyhash.init(0x6d65646961746f6b);
    const identity = .{ @intFromPtr(tokenizer.ptr), @intFromPtr(tokenizer.vtable), generation };
    inline for (identity) |value| hash.update(std.mem.asBytes(&value));
    hash.update(std.mem.asBytes(&count));
    hash.update(std.mem.asBytes(&max_sequence));
    hash.update(std.mem.asBytes(&is_audio));
    return hash.final();
}
fn runResidentMediaBatch(a: std.mem.Allocator, out: std.mem.Allocator, cb: *const ComputeBackend, cfg: encoder.Config, tokenizer: Tokenizer, projected: *const projector.ResidentProjectedImages, options: Options, is_audio: bool, permit: ?*RunPermit, input_tokens: ?[]usize, stage: ?*StageLane) ![][]f32 {
    if (stage) |owner| {
        if (!owner.active or owner.cb != cb) return error.UnsupportedEmbeddingStage;
    } else if (cb.kind() == .cuda) return error.UnsupportedEmbeddingStage;
    const max_sequence: usize = @min(options.max_tokens, if (is_audio) @as(usize, 1024) else raster_max_sequence);
    const marker: i64 = if (is_audio) 258881 else 258880;
    const started = mediaNow();
    const batch = projected.tokens_per_image.len;
    if (batch == 0 or batch > raster_max_batch or projected.hidden_size != 512) return error.InvalidInputShape;
    if (input_tokens) |counts| if (counts.len != batch) return error.InvalidInputShape;
    if (cb.vtable.embeddingModelPrepare) |prepare| try prepare(cb.ptr, cfg.num_hidden_layers);
    var tokens: [raster_max_batch]PreparedGroup = undefined;
    var initialized: usize = 0;
    defer for (tokens[0..initialized]) |row| row.deinit(a);
    for (projected.tokens_per_image) |count| {
        if (count == 0 or count > (if (is_audio) @as(usize, 1020) else 280)) return error.InvalidTensorShape;
        const template_key = mediaTemplateKey(tokenizer, count, max_sequence, is_audio);
        const template_cache = if (template_key != null) cb.vtable.embeddingMediaTemplate else null;
        if (template_cache) |cache| if (try cache(cb.ptr, template_key.?, null, null)) |template| {
            tokens[initialized] = .{ .ids = template.ids, .mask = template.mask, .embeddings = null, .borrowed_tokens = true };
            if (input_tokens) |counts| counts[initialized] = template.ids.len;
            initialized += 1;
            continue;
        };
        var rendered = std.ArrayList(u8).empty;
        defer rendered.deinit(a);
        try rendered.appendSlice(a, if (is_audio) "<|audio>" else "<|image>");
        for (0..count) |_| try rendered.appendSlice(a, if (is_audio) "<|audio|>" else "<|image|>");
        try rendered.appendSlice(a, if (is_audio) "<audio|>" else "<image|>");
        var encoded = try tokenizer.encodeForModel(a, rendered.items, max_sequence + 1);
        defer encoded.deinit();
        var length: usize = 0;
        for (encoded.attention_mask) |m| length += @intFromBool(m != 0);
        if (length == 0 or length > max_sequence) return error.EmbeddingInputTooLong;
        const ids = try a.alloc(i64, length);
        errdefer a.free(ids);
        const mask = try a.alloc(i64, length);
        errdefer a.free(mask);
        for (ids, encoded.ids[0..length]) |*dest, id| dest.* = id;
        for (mask, encoded.attention_mask[0..length]) |*dest, m| dest.* = m;
        if (template_cache) |cache| {
            if (try cache(cb.ptr, template_key.?, ids, mask)) |template| {
                a.free(ids);
                a.free(mask);
                tokens[initialized] = .{ .ids = template.ids, .mask = template.mask, .embeddings = null, .borrowed_tokens = true };
            } else tokens[initialized] = .{ .ids = ids, .mask = mask, .embeddings = null };
        } else tokens[initialized] = .{ .ids = ids, .mask = mask, .embeddings = null };
        if (input_tokens) |counts| counts[initialized] = length;
        initialized += 1;
    }
    var batch_inputs = try packResidentMediaRows(a, cb, tokens[0..initialized], projected.embeddings, projected.tokens_per_image, marker, max_sequence);
    defer batch_inputs.deinit(a, cb);
    if (options.timings) |t| t.pack_ns += mediaNow() - started;
    const encoder_started = mediaNow();
    if (cb.kind() == .cuda) if (stage) |owner| try owner.prepareCudaInputHandoff(&batch_inputs.embeddings);
    if (permit) |phase| {
        if (stage) |owner| {
            if (try packedPhaseRequest(phase, batch, batch_inputs)) |request| try owner.retain(request);
        } else try retainPackedPhase(phase, batch, batch_inputs);
    }
    if (comptime @import("build_options").enable_cuda) {
        if (cb.kind() == .cuda) {
            const flat = try stage.?.runResidentEmbeddingEncoder(a, cfg.resident orelse return error.UnsupportedEmbeddingGemma2Backend, batch_inputs.embeddings, batch_inputs.mask, batch, batch_inputs.sequence, options.dimensions, false);
            const vectors = try takePooledRows(a, out, flat, batch, options.dimensions, false);
            if (options.timings) |t| t.encoder_ns += mediaNow() - encoder_started;
            return vectors;
        }
    }
    const output = try encoder.forwardPackedPooledEmbeddingsCT(cb, a, cfg, batch_inputs.embeddings, batch_inputs.mask, batch, batch_inputs.sequence, options.dimensions, batch_inputs.compact_input);
    defer cb.free(output);
    if (options.timings) |t| t.encoder_ns += mediaNow() - encoder_started;
    const pool_started = mediaNow();
    const vectors = try readPooledBatch(a, out, cb, output, batch, options.dimensions);
    if (options.timings) |t| t.pool_readback_ns += mediaNow() - pool_started;
    return vectors;
}

const ResidentPackedGroups = struct {
    embeddings: @import("../ops/ops.zig").CT,
    mask: []i64,
    sequence: usize,
    compact_input: bool = false,
    fn deinit(self: @This(), a: std.mem.Allocator, cb: *const ComputeBackend) void {
        cb.free(self.embeddings);
        a.free(self.mask);
    }
};

fn packResidentImageRows(a: std.mem.Allocator, cb: *const ComputeBackend, rows: []const PreparedGroup, projected: @import("../ops/ops.zig").CT, lengths: []const usize) !ResidentPackedGroups {
    return packResidentMediaRows(a, cb, rows, projected, lengths, 258880, raster_max_sequence);
}
fn packResidentMediaRows(a: std.mem.Allocator, cb: *const ComputeBackend, rows: []const PreparedGroup, projected: @import("../ops/ops.zig").CT, lengths: []const usize, marker: i64, max_sequence: usize) !ResidentPackedGroups {
    return packResidentMediaRowsPolicy(a, cb, rows, projected, lengths, marker, max_sequence, true);
}
fn packResidentMediaRowsPolicy(a: std.mem.Allocator, cb: *const ComputeBackend, rows: []const PreparedGroup, projected: CT, lengths: []const usize, marker: i64, max_sequence: usize, allow_compact: bool) !ResidentPackedGroups {
    if (rows.len == 0 or rows.len > raster_max_batch or rows.len != lengths.len or !cb.supportsCopyRows2D()) return error.InvalidInputShape;
    var sequence: usize = 0;
    for (rows) |row| {
        if (row.ids.len == 0 or row.mask.len != row.ids.len) return error.InvalidInputShape;
        sequence = @max(sequence, row.ids.len);
    }
    if (sequence > max_sequence) return error.EmbeddingInputTooLong;
    const ids = try a.alloc(i64, rows.len * sequence);
    defer a.free(ids);
    @memset(ids, 0);
    const mask = try a.alloc(i64, ids.len);
    errdefer a.free(mask);
    @memset(mask, 0);
    for (rows, 0..) |row, index| {
        @memcpy(ids[index * sequence ..][0..row.ids.len], row.ids);
        @memcpy(mask[index * sequence ..][0..row.mask.len], row.mask);
    }
    const weight = try cb.getWeight("language_model.embed_tokens.weight");
    defer cb.free(weight);
    const compact_lookup = cb.kind() == .metal and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_METAL_DISABLE_FOLLOWUP") and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_METAL_DISABLE_MEDIA_TEMPLATES");
    const compact_input = allow_compact and compact_lookup and encoder.compactRowsEnabled(cb.kind() == .metal) and cb.vtable.embeddingComposeRows != null;
    var active_rows: usize = 0;
    for (mask) |value| active_rows += @intFromBool(value != 0);
    const compact_ids = if (compact_lookup) blk: {
        var count: usize = 0;
        for (ids, mask) |id, valid| count += @intFromBool(id != marker and (!compact_input or valid != 0));
        const selected = try a.alloc(i64, count);
        var cursor: usize = 0;
        for (ids, mask) |id, valid| if (id != marker and (!compact_input or valid != 0)) {
            selected[cursor] = id;
            cursor += 1;
        };
        break :blk selected;
    } else ids;
    defer if (compact_lookup) a.free(compact_ids);
    const raw: ?CT = if (compact_ids.len != 0) try cb.embeddingLookup(weight, compact_ids, compact_ids.len, 512) else null;
    defer if (raw) |tensor| cb.free(tensor);
    const scaled: ?CT = if (raw) |tensor| (try cb.multiplyScalar(tensor, if (cb.kind() == .cuda) @as(f32, 22.625) else @sqrt(@as(f32, 512)))) orelse return error.ResidentImageOperationUnavailable else null;
    defer if (compact_lookup) if (scaled) |tensor| cb.free(tensor);
    if (compact_lookup) if (cb.vtable.embeddingComposeRows) |compose| {
        const map = try a.alloc(i32, if (compact_input) active_rows else ids.len);
        defer a.free(map);
        var output_row: usize = 0;
        var wrapper_index: usize = 0;
        var media_offset: usize = 0;
        for (rows, lengths, 0..) |row, count, item| {
            var found: usize = 0;
            for (0..sequence) |pos| {
                const original = item * sequence + pos;
                if (compact_input and mask[original] == 0) continue;
                const destination = if (compact_input) output_row else original;
                output_row += 1;
                if (ids[original] == marker) {
                    if (pos >= row.ids.len or row.mask[pos] == 0 or found >= count) return error.InvalidEmbeddingGroup;
                    map[destination] = -@as(i32, @intCast(media_offset + found + 1));
                    found += 1;
                } else {
                    map[destination] = @intCast(wrapper_index);
                    wrapper_index += 1;
                }
            }
            if (found != count or count == 0) return error.InvalidEmbeddingGroup;
            media_offset += count;
        }
        if (try compose(cb.ptr, scaled, projected, map, 512)) |input| return .{ .embeddings = input, .mask = mask, .sequence = sequence, .compact_input = compact_input };
        if (compact_input) {
            const fallback = try packResidentMediaRowsPolicy(a, cb, rows, projected, lengths, marker, max_sequence, false);
            a.free(mask);
            return fallback;
        }
    };
    // Resident media supplies every marker row; retain original lookup values
    // for all other positions, including masked padding, with exact rounding.
    const input = if (compact_lookup) (try cb.allocUninitF32Shape(&.{ @intCast(ids.len), 512 })) orelse return error.ResidentImageOperationUnavailable else try cb.ensureDeviceResidentOwned(scaled.?);
    errdefer cb.free(input);
    if (compact_lookup) {
        var source: usize = 0;
        var cursor: usize = 0;
        while (cursor < ids.len) {
            if (ids[cursor] == marker) {
                cursor += 1;
                continue;
            }
            const first = cursor;
            while (cursor < ids.len and ids[cursor] != marker) : (cursor += 1) {}
            const count = cursor - first;
            if (!try cb.copyRows2D(a, input, first, scaled.?, source, count, 512)) return error.ResidentImageOperationUnavailable;
            source += count;
        }
    }
    var source_offset: usize = 0;
    for (rows, lengths, 0..) |row, count, index| {
        var found: usize = 0;
        var r: usize = 0;
        while (r < row.ids.len) {
            if (row.ids[r] != marker) {
                r += 1;
                continue;
            }
            const first = r;
            while (r < row.ids.len and row.ids[r] == marker) : (r += 1) {
                if (row.mask[r] == 0) return error.InvalidEmbeddingGroup;
            }
            const run = r - first;
            if (found + run > count) return error.InvalidEmbeddingGroup;
            if (!try cb.copyRows2D(a, input, index * sequence + first, projected, source_offset + found, run, 512)) return error.ResidentImageOperationUnavailable;
            found += run;
        }
        if (found != count or count == 0) return error.InvalidEmbeddingGroup;
        source_offset += count;
    }
    return .{ .embeddings = input, .mask = mask, .sequence = sequence };
}

fn readPooledBatch(a: std.mem.Allocator, out: std.mem.Allocator, cb: *const ComputeBackend, output: CT, batch: usize, dimensions: usize) ![][]f32 {
    const readback_allocator = if (batch == 1) out else a;
    return takePooledRows(readback_allocator, out, try cb.toFloat32(output, readback_allocator), batch, dimensions, true);
}

fn takePooledRows(source: std.mem.Allocator, out: std.mem.Allocator, data: []f32, batch: usize, dimensions: usize, comptime validate: bool) ![][]f32 {
    var adopted = false;
    defer if (!adopted) source.free(data);
    if (data.len != try std.math.mul(usize, batch, dimensions)) return error.InvalidTensorShape;
    const vectors = try out.alloc([]f32, batch);
    var initialized: usize = 0;
    errdefer {
        for (vectors[0..initialized]) |vector| out.free(vector);
        out.free(vectors);
    }
    for (vectors, 0..) |*vector, item| {
        const row = data[item * dimensions ..][0..dimensions];
        if (validate) {
            var nonzero = false;
            for (row) |value| {
                if (!std.math.isFinite(value)) return error.InvalidEmbeddingDecisionOutput;
                nonzero = nonzero or value != 0;
            }
            if (!nonzero) return error.InvalidEmbeddingDecisionOutput;
        }
        if (batch == 1 and source.vtable == out.vtable and source.ptr == out.ptr) {
            vector.* = data;
            adopted = true;
        } else vector.* = try out.dupe(f32, row);
        initialized += 1;
    }
    return vectors;
}

test "pooled embedding rows adopt singleton storage and unwind partial publication" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const data = try a.dupe(f32, &.{ 0, 0 });
    const singleton = try takePooledRows(a, a, data, 1, 2, false);
    defer a.free(singleton);
    defer a.free(singleton[0]);
    try std.testing.expectEqual(data.ptr, singleton[0].ptr);
    try std.testing.expectError(error.InvalidEmbeddingDecisionOutput, takePooledRows(a, a, try a.dupe(f32, &.{ 1, 0 }), 2, 1, true));
    try std.testing.expectError(error.InvalidEmbeddingDecisionOutput, takePooledRows(a, a, try a.dupe(f32, &.{std.math.nan(f32)}), 1, 1, true));
    try std.testing.expectError(error.InvalidTensorShape, takePooledRows(a, a, try a.dupe(f32, &.{1}), 1, 2, false));
    const Case = struct {
        fn run(out: std.mem.Allocator) !void {
            const source = std.testing.allocator;
            const rows = try takePooledRows(source, out, try source.dupe(f32, &.{ 1, 2, 3, 4 }), 2, 2, true);
            defer out.free(rows);
            defer for (rows) |row| out.free(row);
            try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, rows[0]);
            try std.testing.expectEqualSlices(f32, &.{ 3, 4 }, rows[1]);
        }
    };
    try platform.allocator.checkAllAllocationFailures(a, Case.run, .{});
}

fn poolResidentBatch(a: std.mem.Allocator, cb: *const ComputeBackend, output: @import("../ops/ops.zig").CT, mask: []const i64, batch: usize, sequence: usize, dimensions: usize) ![][]f32 {
    if (!encoder.validDimension(dimensions) or mask.len != batch * sequence or cb.vtable.sliceRows2D == null) return error.InvalidInputShape;
    const vectors = try a.alloc([]f32, batch);
    var initialized: usize = 0;
    errdefer {
        for (vectors[0..initialized]) |vector| a.free(vector);
        a.free(vectors);
    }
    for (0..batch) |index| {
        try cb.checkExecutionControl();
        const row_mask = mask[index * sequence ..][0..sequence];
        const row = try cb.sliceRows2D(a, output, index * sequence, sequence, 768);
        defer cb.free(row);
        const pooled = if (cb.vtable.maskedMeanRows) |op|
            (try op(cb.ptr, row, row_mask, 768, dimensions)) orelse return error.ResidentImageOperationUnavailable
        else blk: {
            const indexes = try a.alloc(u32, sequence);
            defer a.free(indexes);
            var count: usize = 0;
            for (row_mask, 0..) |active, r| if (active != 0) {
                indexes[count] = @intCast(r);
                count += 1;
            };
            if (count == 0) return error.EmptyEmbeddingInput;
            const active = (try cb.takeRows(row, indexes[0..count], count, 768)) orelse return error.ResidentImageOperationUnavailable;
            defer cb.free(active);
            const mean = try cb.primReduceMean(active, &.{0}, &.{ @intCast(count), 768 });
            if (dimensions == 768) break :blk mean;
            defer cb.free(mean);
            // Apply Matryoshka truncation before the download, matching the
            // fused masked-mean path's final-vector-only transfer contract.
            break :blk try cb.sliceLastDim(mean, 0, dimensions);
        };
        defer cb.free(pooled);
        const values = try cb.toFloat32(pooled, a);
        defer a.free(values);
        if (values.len < dimensions) return error.InvalidTensorShape;
        vectors[index] = try scoring.centroid(a, &.{values[0..dimensions]}, dimensions);
        initialized += 1;
    }
    return vectors;
}

const PackedGroups = struct {
    embeddings: []f32,
    mask: []i64,
    sequence: usize,

    fn deinit(self: PackedGroups, a: std.mem.Allocator) void {
        a.free(self.embeddings);
        a.free(self.mask);
    }
};

fn packPreparedGroups(a: std.mem.Allocator, rows: []const PreparedGroup) !PackedGroups {
    if (rows.len == 0 or rows.len > raster_max_batch) return error.InvalidInputShape;
    var sequence: usize = 0;
    for (rows) |row| {
        if (row.ids.len == 0 or row.mask.len != row.ids.len or row.embeddings == null or row.embeddings.?.len != row.ids.len * 512) return error.InvalidInputShape;
        sequence = @max(sequence, row.ids.len);
    }
    if (sequence > raster_max_sequence or sequence * rows.len > raster_max_padded_tokens) return error.EmbeddingInputTooLong;
    const embeddings = try a.alloc(f32, rows.len * sequence * 512);
    errdefer a.free(embeddings);
    @memset(embeddings, 0);
    const mask = try a.alloc(i64, rows.len * sequence);
    errdefer a.free(mask);
    @memset(mask, 0);
    for (rows, 0..) |row, index| {
        @memcpy(embeddings[index * sequence * 512 ..][0..row.embeddings.?.len], row.embeddings.?);
        @memcpy(mask[index * sequence ..][0..row.mask.len], row.mask);
    }
    return .{ .embeddings = embeddings, .mask = mask, .sequence = sequence };
}

fn runPreparedBatchTimed(a: std.mem.Allocator, out: std.mem.Allocator, cb: *const ComputeBackend, cfg: encoder.Config, rows: []const PreparedGroup, options: Options, permit: *RunPermit) ![][]f32 {
    if (encoder.compactRowsEnabled(cb.kind() == .metal)) {
        const packed_rows = try packCompactPreparedRows(a, cb, rows);
        defer packed_rows.deinit(a, cb);
        try retainPackedPhase(permit, rows.len, packed_rows);
        const output = try encoder.forwardPackedPooledEmbeddingsCT(cb, a, cfg, packed_rows.embeddings, packed_rows.mask, rows.len, packed_rows.sequence, options.dimensions, true);
        defer cb.free(output);
        return readPooledBatch(a, out, cb, output, rows.len, options.dimensions);
    }
    const started = mediaNow();
    const batch_inputs = try packPreparedGroups(a, rows);
    defer batch_inputs.deinit(a);
    const host = try cb.fromFloat32Shape(batch_inputs.embeddings, &.{ @intCast(rows.len * batch_inputs.sequence), 512 });
    const input = try cb.ensureDeviceResidentOwned(host);
    defer cb.free(input);
    if (options.timings) |t| t.pack_ns += mediaNow() - started;
    const encoder_started = mediaNow();
    try retainPreparedPhase(permit, rows.len, batch_inputs.sequence);
    const output = try encoder.forwardPooledEmbeddingsCT(cb, a, cfg, input, batch_inputs.mask, rows.len, batch_inputs.sequence, options.dimensions);
    defer cb.free(output);
    if (options.timings) |t| t.encoder_ns += mediaNow() - encoder_started;
    const pool_started = mediaNow();
    const vectors = try readPooledBatch(a, out, cb, output, rows.len, options.dimensions);
    if (options.timings) |t| t.pool_readback_ns += mediaNow() - pool_started;
    return vectors;
}

fn poolBatch(a: std.mem.Allocator, values: []const f32, mask: []const i64, batch: usize, sequence: usize, dimensions: usize) ![][]f32 {
    if (!encoder.validDimension(dimensions) or values.len != batch * sequence * 768 or mask.len != batch * sequence) return error.InvalidInputShape;
    for (0..batch) |index| {
        for (mask[index * sequence ..][0..sequence]) |active| {
            if (active != 0) break;
        } else return error.EmptyEmbeddingInput;
    }
    const vectors = try a.alloc([]f32, batch);
    var initialized: usize = 0;
    errdefer {
        for (vectors[0..initialized]) |vector| a.free(vector);
        a.free(vectors);
    }
    for (vectors, 0..) |*vector, index| {
        var sum: [768]f32 = @splat(0);
        var count: usize = 0;
        for (mask[index * sequence ..][0..sequence], 0..) |active, row| {
            if (active == 0) continue;
            count += 1;
            for (sum[0..dimensions], values[(index * sequence + row) * 768 ..][0..dimensions]) |*dest, value| dest.* += value;
        }
        if (count == 0) return error.EmptyEmbeddingInput;
        for (sum[0..dimensions]) |*value| value.* /= @as(f32, @floatFromInt(count));
        vector.* = try scoring.centroid(a, &.{sum[0..dimensions]}, dimensions);
        initialized += 1;
    }
    return vectors;
}

/// Validation independent of model loading, shared by HTTP and linked APIs.
pub fn validateGroup(group: Group, options: Options) !void {
    // Preflight validates the layout before a session is acquired. The
    // execution path additionally checks the active backend's capabilities.
    return validateGroupContent(group, options, true);
}

fn validateExecutionGroup(group: Group, options: Options, backend: @import("../backends/backends.zig").BackendType) !void {
    return validateExecutionGroupControlled(group, options, backend, .{});
}

fn validateExecutionGroupControlled(group: Group, options: Options, backend: @import("../backends/backends.zig").BackendType, control: Control) !void {
    try validateGroupContentControlled(group, options, backend == .cuda, control);
    if (backend != .cuda) return;
    for (group.content) |part| switch (part) {
        .video, .sampled_video => {
            if (Group.referenceVideo(part) == null) return error.UnsupportedVideoSampling;
            if (group.content.len != 1 or group.title != null) return error.InvalidEmbeddingGroup;
        },
        .pcm => return error.UnsupportedInput,
        else => {},
    };
}

fn validateGroupContent(group: Group, options: Options, allow_manual_markers: bool) !void {
    return validateGroupContentControlled(group, options, allow_manual_markers, .{});
}

fn validateGroupContentControlled(group: Group, options: Options, allow_manual_markers: bool, control: Control) !void {
    try control.check();
    const video_input = @import("embedding_gemma2_video.zig");
    _ = try encoder.taskPrefix(options.task_type);
    if (!encoder.validDimension(options.dimensions)) return error.InvalidEmbeddingDimensions;
    if (options.max_tokens == 0 or options.max_tokens > encoder.max_tokens) return error.InvalidEmbeddingTokenLimit;
    if (group.content.len == 0 or group.content.len > 64) return error.InvalidEmbeddingGroup;
    var has_text = false;
    var bytes: usize = 0;
    var raster_bytes: usize = 0;
    var images: usize = 0;
    var audios: usize = 0;
    var image_markers: usize = 0;
    var audio_markers: usize = 0;
    for (group.content) |part| {
        const value = partBytes(part);
        if (part == .sampled_video) {
            if (part.sampled_video.selection != null and part.sampled_video.reader == null) return error.InvalidVideoReaderSelection;
            switch (part.sampled_video.sampling) {
                .timestamps, .source_timestamps => |policy| try policy.validate(),
                .reference, .gemma4 => {},
            }
            if (part.sampled_video.webm) |input| {
                if (part.sampled_video.reader != null or part.sampled_video.selection != null or part.sampled_video.bytes.len != 0 or input.index.reader != input.reader or input.index.pictures.len == 0) return error.InvalidEmbeddingGroup;
                if (input.continuation) |owner| if (owner.reader != input.reader) return error.InvalidEmbeddingGroup;
                if (input.apple_continuation) |owner| if (owner.reader != input.reader) return error.InvalidEmbeddingGroup;
                bytes = try std.math.add(usize, bytes, try video_input.webmPacketByteCount(input, part.sampled_video.sampling, control));
            }
            if (part.sampled_video.reader) |reader| {
                if (part.sampled_video.bytes.len != 0) return error.InvalidEmbeddingGroup;
                bytes = try std.math.add(usize, bytes, try video_input.sampledPacketByteCount(reader, part.sampled_video.sampling, part.sampled_video.selection, control));
            }
        }
        if (part == .pcm) {
            const pcm = part.pcm;
            if (pcm.sample_rate == 0 or pcm.sample_rate > 192000 or pcm.samples.len == 0) return error.UnsupportedAudioFormat;
            if (@as(u128, pcm.samples.len) * 16000 > @as(u128, pcm.sample_rate) * 480000) return error.AudioTooLong;
            for (pcm.samples) |sample| if (!std.math.isFinite(sample)) return error.UnsupportedAudioFormat;
        }
        if (part == .raster) {
            try part.raster.validate();
            try @import("image.zig").DecodeLimits.inference_default.validate(part.raster.width, part.raster.height);
        }
        switch (part) {
            .image, .raster => images += 1,
            .audio, .pcm => audios += 1,
            else => {},
        }
        if (value.len == 0 and !(part == .sampled_video and (part.sampled_video.webm != null or part.sampled_video.reader != null))) return error.EmptyEmbeddingInput;
        if (part == .raster) raster_bytes = std.math.add(usize, raster_bytes, value.len) catch return error.ResourceLimitExceeded else bytes = std.math.add(usize, bytes, value.len) catch return error.ResourceLimitExceeded;
        if (part == .text) {
            has_text = true;
            if (!std.unicode.utf8ValidateSlice(value)) return error.InvalidUtf8;
            var remaining = value;
            while (std.mem.indexOfScalar(u8, remaining, '<')) |at| {
                const tail = remaining[at..];
                if (allow_manual_markers and std.mem.startsWith(u8, tail, "<|image|>")) {
                    image_markers += 1;
                    remaining = tail["<|image|>".len..];
                    continue;
                }
                if (allow_manual_markers and std.mem.startsWith(u8, tail, "<|audio|>")) {
                    audio_markers += 1;
                    remaining = tail["<|audio|>".len..];
                    continue;
                }
                for ([_][]const u8{ "<|image", "<image|>", "<|audio", "<audio|>", "<|video|>" }) |marker| if (std.mem.startsWith(u8, tail, marker)) return error.InvalidEmbeddingGroup;
                remaining = tail[1..];
            }
        }
    }
    // The resident CUDA frontend expands explicit placeholders itself. Once
    // any is present, every supplied media item must be referenced exactly
    // once; generated wrapper tokens remain forbidden in caller text.
    if (image_markers + audio_markers > 0 and (image_markers != images or audio_markers != audios)) return error.MediaPlaceholderMismatch;
    const standalone_gemma4 = group.content.len == 1 and group.content[0] == .sampled_video and group.content[0].sampled_video.sampling == .gemma4;
    const encoded_limit: usize = if (group.content.len == 1 and (Group.referenceVideo(group.content[0]) != null or standalone_gemma4)) @import("antfly_video").packet_sampling.reference_max_input_bytes else video_input.group_max_input_bytes;
    if (bytes > encoded_limit or raster_bytes > 512 * 1024 * 1024) return error.ResourceLimitExceeded;
    if (group.title) |title| if (!has_text or !std.mem.eql(u8, options.task_type, "RETRIEVAL_DOCUMENT") or !std.unicode.utf8ValidateSlice(title) or title.len > 8192 or std.mem.indexOf(u8, title, "<") != null) return error.InvalidEmbeddingTitle;
}

test "embeddinggemma2 CUDA groups admit complete manual media layouts and reject malformed ones" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try validateGroupContent(.{ .content = &.{ .{ .text = "before <|image|> after" }, .{ .image = "image" } } }, .{}, true);
    try validateGroupContent(.{ .content = &.{ .{ .text = "<|audio|> then <|image|>" }, .{ .image = "image" }, .{ .audio = .{ .bytes = "audio" } } } }, .{}, true);
    try std.testing.expectError(error.MediaPlaceholderMismatch, validateGroupContent(.{ .content = &.{.{ .text = "<|image|>" }} }, .{}, true));
    try std.testing.expectError(error.MediaPlaceholderMismatch, validateGroupContent(.{ .content = &.{ .{ .text = "<|image|><|image|>" }, .{ .image = "image" } } }, .{}, true));
    try std.testing.expectError(error.MediaPlaceholderMismatch, validateGroupContent(.{ .content = &.{ .{ .text = "<|image|>" }, .{ .image = "image" }, .{ .audio = .{ .bytes = "audio" } } } }, .{}, true));
    for ([_][]const u8{ "<|image>", "<image|>", "<|audio>", "<audio|>", "<|video|>" }) |marker|
        try std.testing.expectError(error.InvalidEmbeddingGroup, validateGroupContent(.{ .content = &.{ .{ .text = marker }, .{ .image = "image" } } }, .{}, true));
    const marked = Group{ .content = &.{ .{ .text = "<|image|>" }, .{ .image = "image" } } };
    try validateGroup(marked, .{});
    try validateExecutionGroup(marked, .{}, .cuda);
    try std.testing.expectError(error.InvalidEmbeddingGroup, validateExecutionGroup(marked, .{}, .native));
    try std.testing.expectError(error.InvalidEmbeddingGroup, validateExecutionGroup(marked, .{}, .metal));
    try std.testing.expectError(error.InvalidEmbeddingGroup, validateGroupContent(.{ .content = &.{ .{ .text = "<|image|>" }, .{ .image = "image" } } }, .{}, false));
}

/// Encoder benchmark and serving share this boundary: prepared IDs/mask through
/// synchronized final vector readback. Loading, tokenization and HTTP stay out.
fn preparedTextProgram(permit: *RunPermit, allocator: std.mem.Allocator, ids: []const i64, mask: []const i64, dimensions: usize, control: Control) ![]f32 {
    const Tensor = @import("../backends/tensor.zig").Tensor;
    var input = try Tensor.initInt64(allocator, "input_ids", &.{ 1, @intCast(ids.len) }, ids);
    defer input.deinit();
    var visibility = try Tensor.initInt64(allocator, "attention_mask", input.shape, mask);
    defer visibility.deinit();
    var width = try Tensor.initInt64(allocator, "output_dimensions", &.{1}, &.{@intCast(dimensions)});
    defer width.deinit();
    const outputs = try permit.runWithControl(&.{ input, visibility, width }, allocator, control);
    defer allocator.free(outputs);
    defer for (outputs) |*output| output.deinit();
    if (outputs.len != 1 or outputs[0].dtype != .f32 or outputs[0].shape.len != 2 or outputs[0].shape[0] != 1 or outputs[0].shape[1] != dimensions) return error.UnexpectedOutputShape;
    const vector = outputs[0].asFloat32();
    for (vector) |value| if (!std.math.isFinite(value)) return error.InvalidEmbeddingOutput;
    return outputs[0].takeOrCopyFloat32(allocator);
}

pub fn preparedText(cb: *const ComputeBackend, a: std.mem.Allocator, cfg: encoder.Config, ids: []const i64, mask: []const i64, dimensions: usize) ![]f32 {
    const vectors = try preparedTexts(cb, a, cfg, ids, mask, 1, ids.len, dimensions);
    defer a.free(vectors);
    return vectors[0];
}

/// Shared compact output path for flat text and ordered media groups. Caller
/// admission covers the physical batch; large padded inputs split upstream.
pub fn preparedTexts(cb: *const ComputeBackend, a: std.mem.Allocator, cfg: encoder.Config, ids: []const i64, mask: []const i64, batch: usize, sequence: usize, dimensions: usize) ![][]f32 {
    return preparedTextsPlanned(cb, a, cfg, ids, mask, batch, sequence, dimensions, null);
}

/// `preparedTexts` through the model's plans when `cache` is set: the
/// forward is recorded once per cohort shape and later cohorts replay it.
pub fn preparedTextsPlanned(cb: *const ComputeBackend, a: std.mem.Allocator, cfg: encoder.Config, ids: []const i64, mask: []const i64, batch: usize, sequence: usize, dimensions: usize, cache: ?*plan_mod.Cache) ![][]f32 {
    return preparedTextsImpl(cb, a, cfg, ids, mask, batch, sequence, dimensions, cache, false);
}

/// Single text under a required plan. Memory readers own their plan cache
/// and cannot switch to an eager region on a plan miss.
pub fn preparedTextOnPlan(cb: *const ComputeBackend, a: std.mem.Allocator, cfg: encoder.Config, ids: []const i64, mask: []const i64, dimensions: usize, cache: *plan_mod.Cache) ![]f32 {
    const vectors = try preparedTextsImpl(cb, a, cfg, ids, mask, 1, ids.len, dimensions, cache, true);
    defer a.free(vectors);
    return vectors[0];
}

fn preparedTextsImpl(cb: *const ComputeBackend, a: std.mem.Allocator, cfg: encoder.Config, ids: []const i64, mask: []const i64, batch: usize, sequence: usize, dimensions: usize, cache: ?*plan_mod.Cache, comptime required: bool) ![][]f32 {
    if (!encoder.validDimension(dimensions)) return error.InvalidEmbeddingDimensions;
    const rows = std.math.mul(usize, batch, sequence) catch return error.InvalidEmbeddingInputLength;
    var compact_input = encoder.compactRowsEnabled(cb.kind() == .metal) or (cb.kind() == .cuda and encoder.compactRowsOn(cb));
    if (batch == 0 or (compact_input and batch > 64) or sequence == 0 or sequence > 8192 or (!compact_input and rows > 8192) or ids.len != rows or mask.len != rows) return error.InvalidEmbeddingInputLength;
    var active: usize = 0;
    for (mask) |value| {
        if (value != 0 and value != 1) return error.InvalidAttentionMask;
        active += @intFromBool(value != 0);
    }
    if (active == 0) return error.EmptyEmbeddingInput;
    if (compact_input and active > 8192) return error.InvalidEmbeddingInputLength;
    if (batch == 1 and active == rows) compact_input = false;
    const selected = if (compact_input) try a.alloc(i64, active) else null;
    defer if (selected) |values| a.free(values);
    if (selected) |values| {
        var at: usize = 0;
        for (ids, mask) |id, valid| if (valid != 0) {
            values[at] = id;
            at += 1;
        };
    }
    for (ids) |id| if (id < 0 or id >= cfg.vocab_size) return error.InvalidTokenId;
    var scalars: [encoder.Config.max_layers]f32 = undefined;
    var planned_cfg = cfg;
    if (cache != null) {
        try encoder.prepareBackend(cb, cfg, if (compact_input) active else rows, &scalars);
        planned_cfg.layer_scalars = &scalars;
    }
    const text = PooledText{ .a = a, .cfg = planned_cfg, .ids = selected orelse ids, .mask = mask, .batch = batch, .sequence = sequence, .dimensions = dimensions, .compact_input = compact_input };
    const output = if (required)
        try plan_mod.runDetached(a, cb.*, cache.?, text.planKey(), .hidden, PooledText, text) orelse return error.PlanUnsupportedOp
    else blk: {
        if (cache) |plans| {
            if (try plan_mod.runDetachedWith(cb.*, plans, text.planKey(), PooledText.options(cb), PooledText, text)) |output| break :blk output;
        }
        var eager = text;
        eager.cfg = cfg;
        break :blk try eager.run(cb);
    };
    defer cb.free(output);
    return readPooledBatch(a, a, cb, output, batch, dimensions);
}

/// One pooled text cohort's forward: token lookup through the normalized,
/// truncated embeddings, the rows `preparedTexts` reads back.
const PooledText = struct {
    a: std.mem.Allocator,
    cfg: encoder.Config,
    /// The active ids when `compact_input`, otherwise every slot's.
    ids: []const i64,
    mask: []const i64,
    batch: usize,
    sequence: usize,
    dimensions: usize,
    compact_input: bool,

    /// The call sequence depends on the cohort's shape and its active row
    /// count; masks of one shape differ only in host metadata.
    fn planKey(self: PooledText) u64 {
        return plan_mod.key("embedding_gemma2:pooled_text", &.{ self.batch, self.sequence, self.ids.len, self.dimensions, @intFromBool(self.compact_input) });
    }

    /// The executor options: the eager forward's row kernels, its regions
    /// marking the forward unsupported, and on a backend whose frames only
    /// batch submissions (Metal) one frame carried across the attention
    /// calls instead of a submit and wait around each of the 24.
    fn options(cb: *const ComputeBackend) plan_mod.Options {
        var result = plan_mod.optionsFor(cb);
        result.regions = .fallback;
        result.parallel_row_kernels = false;
        if (result.frames and cb.vtable.regions.plan_segment.begin == null) result.carry_frames = true;
        return result;
    }

    pub fn run(self: PooledText, cb: *const ComputeBackend) !CT {
        const ew = try cb.getWeight("language_model.embed_tokens.weight");
        defer cb.free(ew);
        const raw = try cb.embeddingLookup(ew, self.ids, self.ids.len, 512);
        defer cb.free(raw);
        const input = (try cb.multiplyScalar(raw, @sqrt(@as(f32, 512)))) orelse return error.EmbeddingGemma2OperationUnavailable;
        defer cb.free(input);
        return encoder.forwardPackedPooledEmbeddingsCT(cb, self.a, self.cfg, input, self.mask, self.batch, self.sequence, self.dimensions, self.compact_input);
    }
};

test "embeddinggemma2 grouped tokenization rejects overflow without truncating" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Mock = struct {
        tokens: usize,
        fn encode(ptr: *anyopaque, a: std.mem.Allocator, _: []const u8, max_length: usize) !@import("inference_tokenizer").EncodeResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const count = @min(self.tokens, max_length);
            const ids = try a.alloc(i32, count);
            errdefer a.free(ids);
            const mask = try a.alloc(i32, count);
            @memset(ids, 3);
            @memset(mask, 1);
            return .{ .ids = ids, .attention_mask = mask, .allocator = a };
        }
    };
    var mock = Mock{ .tokens = 512 };
    var vtable: Tokenizer.VTable = undefined;
    vtable.encodeForModel = Mock.encode;
    const tokenizer = Tokenizer{ .ptr = &mock, .vtable = &vtable };
    const cb: ComputeBackend = undefined; // Text-only preparation does not invoke compute.
    const group = Group{ .content = &.{.{ .text = "document" }} };
    const options = Options{ .max_tokens = 512 };
    const prepared = try prepareGroup(std.testing.allocator, &cb, tokenizer, group, options, .{});
    defer prepared.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 512), prepared.ids.len);
    for ([_]usize{ 513, 8192, 16384 }) |count| {
        mock.tokens = count;
        try std.testing.expectError(error.EmbeddingInputTooLong, prepareGroup(std.testing.allocator, &cb, tokenizer, group, options, .{}));
    }
    try std.testing.expectError(error.InvalidEmbeddingTokenLimit, validateGroup(group, .{ .max_tokens = 0 }));
    try std.testing.expectError(error.InvalidEmbeddingTokenLimit, validateGroup(group, .{ .max_tokens = encoder.max_tokens + 1 }));
}

test "embeddinggemma2 raster batches bound padding and avoid singleton tails" {
    try built_architectures.skipUnless(.embedding_gemma2);
    // Five uniform images fit a single cohort at the raised 8-wide cap;
    // there is no tail to avoid.
    try std.testing.expectEqual(@as(usize, 5), rasterBatchCount(&.{ 284, 284, 284, 284, 284 }, 5));
    try std.testing.expectEqual(@as(usize, 2), rasterBatchCount(&.{ 284, 284 }, 2));
    try std.testing.expectEqual(@as(usize, 6), rasterBatchCount(&.{ 280, 284, 272, 284, 280, 284 }, 6));
    try std.testing.expectEqual(@as(usize, 1), rasterBatchCount(&.{ 8, 284, 284 }, 3));
    try std.testing.expectEqual(@as(usize, 1), rasterBatchCount(&.{ 284, 8, 284 }, 3));
    // Nine uniform images would otherwise fill the 8-wide cap and leave a
    // singleton ninth cohort; the tail-avoidance rule splits 7 + 2 instead.
    try std.testing.expectEqual(@as(usize, 7), rasterBatchCount(&.{ 284, 284, 284, 284, 284, 284, 284, 284, 284 }, 9));
}

test "embeddinggemma2 raster batch packing and pooling isolate rows padding and allocation failures" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Runner = struct {
        fn run(a: std.mem.Allocator) !void {
            var first_ids = [_]i64{ 2, 1 };
            var second_ids = [_]i64{2};
            var first_mask = [_]i64{ 1, 1 };
            var second_mask = [_]i64{1};
            var first_embeddings: [2 * 512]f32 = @splat(1);
            var second_embeddings: [512]f32 = @splat(2);
            const rows = [_]PreparedGroup{
                .{ .ids = &first_ids, .mask = &first_mask, .embeddings = &first_embeddings },
                .{ .ids = &second_ids, .mask = &second_mask, .embeddings = &second_embeddings },
            };
            const inputs = try packPreparedGroups(a, &rows);
            defer inputs.deinit(a);
            try std.testing.expectEqual(@as(usize, 2), inputs.sequence);
            try std.testing.expectEqualSlices(i64, &.{ 1, 1, 1, 0 }, inputs.mask);
            try std.testing.expectEqualSlices(f32, &second_embeddings, inputs.embeddings[2 * 512 ..][0..512]);
            for (inputs.embeddings[3 * 512 ..]) |value| try std.testing.expectEqual(@as(f32, 0), value);
            var values: [4 * 768]f32 = @splat(0);
            values[0] = 0.3;
            values[1] = 0.4;
            values[768] = 0.3;
            values[769] = 0.4;
            values[2 * 768] = -0.3;
            values[2 * 768 + 1] = 0.4;
            @memset(values[3 * 768 ..], std.math.nan(f32));
            const vectors = try poolBatch(a, &values, inputs.mask, 2, 2, 128);
            defer {
                for (vectors) |vector| a.free(vector);
                a.free(vectors);
            }
            try std.testing.expectApproxEqAbs(@as(f32, 0.6), vectors[0][0], 1e-6);
            try std.testing.expectApproxEqAbs(@as(f32, -0.6), vectors[1][0], 1e-6);
            try std.testing.expectApproxEqAbs(@as(f32, 0.8), vectors[1][1], 1e-6);
            // An empty row must reject the entire batch without leaking an
            // already-produced vector from the preceding row.
            try std.testing.expectError(error.EmptyEmbeddingInput, poolBatch(a, &values, &.{ 1, 1, 0, 0 }, 2, 2, 128));
        }
    };
    try Runner.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "embeddinggemma2 raster batch cancellation precedes model access" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try std.testing.expectError(error.Timeout, embedRasters(std.testing.allocator, undefined, undefined, &.{}, .{}, null, .{ .deadline_ns = 0 }));
}

test "embeddinggemma2 video rows preserve image audio and frame ordering" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var ids = [_]i64{ 2, 255999, 258880, 258882, 255999, 258880, 258880, 258882, 255999, 258880, 258882, 256000, 258881, 258883, 1 };
    const data = try a.alloc(f32, ids.len * 512);
    defer a.free(data);
    @memset(data, -1);
    var image: [512]f32 = @splat(10);
    var frames: [3 * 512]f32 = undefined;
    for (&frames, 0..) |*v, i| v.* = @floatFromInt(20 + i / 512);
    var audio: [512]f32 = @splat(30);
    try overlayMedia(&ids, data, &.{ .{ .id = 258880, .tokens = 1, .embeddings = &image }, .{ .id = 258884, .tokens = 3, .embeddings = &frames }, .{ .id = 258881, .tokens = 1, .embeddings = &audio } });
    try std.testing.expectEqualSlices(i64, &.{ 2, 255999, 258880, 258882, 255999, 258884, 258884, 258882, 255999, 258884, 258882, 256000, 258881, 258883, 1 }, &ids);
    for ([_]usize{ 2, 5, 6, 9, 12 }, [_]f32{ 10, 20, 21, 22, 30 }) |row, value| for (data[row * 512 ..][0..512]) |got| try std.testing.expectEqual(value, got);
    try std.testing.expectEqual(@as(f32, -1), data[0]);
    var orphan = [_]i64{258880};
    try std.testing.expectError(error.InvalidEmbeddingGroup, overlayMedia(&orphan, data[0..512], &.{}));
    try validateGroup(.{ .content = &.{ .{ .video = "mp4" }, .{ .text = "caption" } } }, .{});
}

test {
    try built_architectures.skipUnless(.embedding_gemma2);
    _ = @import("embedding_gemma2_video.zig");
}

test "embeddinggemma2 device composition rows preserve mixed media and reject partial markers" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var ids = [_]i64{ 2, 258880, 258880, 3, 258881, 258880, 258880 };
    const media = [_]SoftTokens{
        .{ .id = 258880, .embeddings = &.{}, .tokens = 2 },
        .{ .id = 258881, .embeddings = &.{}, .tokens = 1 },
        .{ .id = 258884, .embeddings = &.{}, .tokens = 2 },
    };
    const rows = try compositionRows(a, &ids, &media);
    defer a.free(rows);
    try std.testing.expectEqualSlices(i32, &.{ 0, 7, 8, 3, 9, 10, 11 }, rows);
    try std.testing.expectEqualSlices(i64, &.{ 2, 258880, 258880, 3, 258881, 258884, 258884 }, &ids);
    var partial = [_]i64{258880};
    try std.testing.expectError(error.InvalidEmbeddingGroup, compositionRows(a, &partial, media[0..1]));
    var wrong = [_]i64{258881};
    try std.testing.expectError(error.InvalidEmbeddingGroup, compositionRows(a, &wrong, media[0..1]));
    try platform.allocator.checkAllAllocationFailures(a, struct {
        fn run(allocator: std.mem.Allocator) !void {
            var sequence = [_]i64{ 2, 258880 };
            const mapped = try compositionRows(allocator, &sequence, &.{.{ .id = 258884, .tokens = 1, .embeddings = &.{} }});
            defer allocator.free(mapped);
        }
    }.run, .{});
}

test "embeddinggemma2 Metal device composition preserves ordered tokens without downloads" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (!@import("build_options").enable_metal) return error.SkipZigTest;
    const hosted = @import("../ops/gpu_hosted_store.zig");
    const metal = @import("../ops/metal_compute.zig");
    const a = std.testing.allocator;
    var store = hosted.WeightStore{ .allocator = a, .prefix = "", .lazy_weights = .empty };
    defer {
        metal.deinitPrefetchQueue(&store);
        store.lazy_weights.deinit(a);
    }
    metal.initPrefetchQueue(&store, a);
    var compute = try metal.MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    if (!cb.decoderRuntimeReady()) return error.SkipZigTest;
    const text_values = try a.alloc(f32, 6 * 512);
    defer a.free(text_values);
    for (text_values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(i % 29)) * 0.01;
    var image: [512]f32 = @splat(0.25);
    var audio: [512]f32 = @splat(-0.5);
    var video: [2 * 512]f32 = undefined;
    @memset(video[0..512], 0.75);
    @memset(video[512..], -0.125);
    const text = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(text_values, &.{ 6, 512 }));
    defer cb.free(text);
    const projected = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&video, &.{ 2, 512 }));
    defer cb.free(projected);
    const media = [_]SoftTokens{
        .{ .id = 258880, .tokens = 1, .embeddings = &image },
        .{ .id = 258884, .tokens = 2, .embeddings = &video, .tensor = projected },
        .{ .id = 258881, .tokens = 1, .embeddings = &audio },
    };
    var ids = [_]i64{ 2, 258880, 258880, 258880, 258881, 3 };
    const expected = try a.dupe(f32, text_values);
    defer a.free(expected);
    for (expected) |*value| value.* *= @sqrt(@as(f32, 512));
    var expected_ids = ids;
    try overlayMedia(&expected_ids, expected, &media);
    const before = cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes;
    const result = try composeDeviceTokens(a, &cb, text, &ids, &media);
    defer cb.free(result);
    try std.testing.expectEqual(before, cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes);
    try std.testing.expectEqualSlices(i64, &expected_ids, &ids);
    const actual = try cb.toFloat32(result, a);
    defer a.free(actual);
    for (actual, expected) |got, want| try std.testing.expectApproxEqAbs(want, got, 1e-6);
}

test "embeddinggemma2 video live window validates sampling before entering a model session" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const session: Session = undefined;
    const tokenizer: Tokenizer = undefined;
    try std.testing.expectError(error.InvalidSamplingPolicy, embedLiveWindow(std.testing.allocator, session, tokenizer, &.{}, .{ .step_ns = 0 }, null, .{}, null, null, null));
}

test "embeddinggemma2 video live pump checks cancellation before entering model admission" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Dummy = struct {
        pub fn next(_: *@This()) !?@import("antfly_media").live_mp4.Segment {
            return null;
        }
        pub fn ended(_: *const @This()) bool {
            return true;
        }
    };
    var reader = Dummy{};
    var coordinator: @import("antfly_video").live_coordinator.Coordinator = undefined;
    try std.testing.expectError(error.Timeout, embedNextLive(std.testing.allocator, @as(Session, undefined), @as(Tokenizer, undefined), &coordinator, &reader, null, .{}, null, .{ .deadline_ns = 0 }));
}

fn populateResidentImageRows(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    try @import("../ops/media_residency_test.zig").putWeight(store, "language_model.embed_tokens.weight", &.{ 1, 512 }, 0.25);
}
fn checkResidentImageRows(cb: ComputeBackend, _: ComputeBackend) !void {
    if (!cb.supportsCopyRows2D()) return error.SkipZigTest;
    const Probe = struct {
        var base: ComputeBackend = undefined;
        fn lookup(_: *anyopaque, weight: @import("../ops/ops.zig").CT, ids: []const i64, total: usize, dim: usize) anyerror!@import("../ops/ops.zig").CT {
            const remapped = try std.testing.allocator.alloc(i64, ids.len);
            defer std.testing.allocator.free(remapped);
            @memset(remapped, 0);
            return base.embeddingLookup(weight, remapped, total, dim);
        }
        fn reject(_: *anyopaque, _: @import("../ops/ops.zig").CT, _: std.mem.Allocator) anyerror![]f32 {
            return error.UnexpectedActivationReadback;
        }
    };
    const a = std.testing.allocator;
    Probe.base = cb;
    var vtable = cb.vtable.*;
    vtable.embeddingLookup = Probe.lookup;
    vtable.toFloat32 = Probe.reject;
    const guarded = ComputeBackend{ .ptr = cb.ptr, .vtable = &vtable };
    var pixels: [3 * 512]f32 = undefined;
    @memset(pixels[0..512], 1);
    @memset(pixels[512..1024], 2);
    @memset(pixels[1024..], 3);
    const source = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&pixels, &.{ 3, 512 }));
    defer cb.free(source);
    var ids0 = [_]i64{ 11, 258880, 258880, 12 };
    var ids1 = [_]i64{ 11, 258880, 12 };
    var mask0 = [_]i64{ 1, 1, 1, 1 };
    var mask1 = [_]i64{ 1, 1, 1 };
    const rows = [_]PreparedGroup{ .{ .ids = &ids0, .mask = &mask0, .embeddings = null }, .{ .ids = &ids1, .mask = &mask1, .embeddings = null } };
    const inputs = try packResidentImageRows(a, &guarded, &rows, source, &.{ 2, 1 });
    defer inputs.deinit(a, &cb);
    try std.testing.expectEqualSlices(i64, &.{ 1, 1, 1, 1, 1, 1, 1, 0 }, inputs.mask);
    const actual = try cb.toFloat32(inputs.embeddings, a);
    defer a.free(actual);
    for ([_]usize{ 1, 2, 5 }, [_]f32{ 1, 2, 3 }) |r, value| for (actual[r * 512 ..][0..512]) |v| try std.testing.expectEqual(value, v);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25) * (if (cb.kind() == .cuda) @as(f32, 22.625) else @sqrt(@as(f32, 512))), actual[0], 1e-6);
    // A clip's marker runs are separated by per-frame image wrappers.
    var video_ids = [_]i64{ 2, 255999, 258884, 258884, 258882, 255999, 258884, 258882, 1 };
    var video_mask: [video_ids.len]i64 = @splat(1);
    const video_rows = [_]PreparedGroup{.{ .ids = &video_ids, .mask = &video_mask, .embeddings = null }};
    const video_inputs = try packResidentMediaRows(a, &guarded, &video_rows, source, &.{3}, 258884, 8192);
    defer video_inputs.deinit(a, &cb);
    const video_actual = try cb.toFloat32(video_inputs.embeddings, a);
    defer a.free(video_actual);
    for ([_]usize{ 2, 3, 6 }, [_]f32{ 1, 2, 3 }) |r, value| for (video_actual[r * 512 ..][0..512]) |v| try std.testing.expectEqual(value, v);
    for ([_]usize{ 0, 1, 4, 5, 7, 8 }) |r| try std.testing.expectEqual(actual[0], video_actual[r * 512]);
    try std.testing.expectError(error.EmbeddingInputTooLong, packResidentMediaRows(a, &guarded, &video_rows, source, &.{3}, 258884, 8));
    video_mask[6] = 0;
    try std.testing.expectError(error.InvalidEmbeddingGroup, packResidentMediaRows(a, &guarded, &video_rows, source, &.{3}, 258884, 8192));
    ids0[2] = 12;
    try std.testing.expectError(error.InvalidEmbeddingGroup, packResidentImageRows(a, &guarded, &rows, source, &.{ 2, 1 }));
}
test "embeddinggemma2 resident image packing preserves rows padding and rejects readbacks on Metal" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try @import("../ops/media_residency_test.zig").onMetal(populateResidentImageRows, checkResidentImageRows);
}
test "embeddinggemma2 resident image packing preserves rows padding and rejects readbacks on CUDA" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try @import("../ops/media_residency_test.zig").onCuda(populateResidentImageRows, checkResidentImageRows);
}
fn checkResidentPooling(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    var values: [6 * 768]f32 = @splat(0);
    for ([_]usize{ 0, 1, 3 }) |r| {
        values[r * 768] = if (r == 3) -0.3 else 0.3;
        values[r * 768 + 1] = 0.4;
    }
    @memset(values[2 * 768 ..][0..768], std.math.nan(f32));
    @memset(values[4 * 768 ..], std.math.nan(f32));
    const tensor = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&values, &.{ 6, 768 }));
    defer cb.free(tensor);
    const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    const vectors = try poolResidentBatch(a, &cb, tensor, &.{ 1, 1, 0, 1, 0, 0 }, 2, 3, 128);
    defer {
        for (vectors) |v| a.free(v);
        a.free(vectors);
    }
    const after = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    if (cb.kind() == .metal) try std.testing.expectEqual(@as(u64, 2 * 128 * 4), after.downloads - before.downloads);
    if (cb.kind() == .cuda) try std.testing.expectEqual(@as(u64, 2 * 128 * 4), after.cuda_bytes - before.cuda_bytes);
    try std.testing.expectApproxEqAbs(@as(f32, 0.6), vectors[0][0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, -0.6), vectors[1][0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.8), vectors[1][1], 1e-6);
    try std.testing.expectError(error.EmptyEmbeddingInput, poolResidentBatch(a, &cb, tensor, &.{ 1, 1, 0, 0, 0, 0 }, 2, 3, 128));
}
test "embeddinggemma2 resident pooling excludes NaN padding on native" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try @import("../ops/media_residency_test.zig").onNative(@import("../ops/media_residency_test.zig").noWeights, checkResidentPooling);
}
test "embeddinggemma2 resident pooling downloads only final vectors on Metal" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkResidentPooling);
}
test "embeddinggemma2 resident pooling excludes NaN padding on CUDA" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkResidentPooling);
}

test "gemma4 preparation producer drains cancellation and allocation failures" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const tensor = @import("../backends/tensor.zig");
    const Mock = struct {
        fn run(_: *anyopaque, _: []const tensor.Tensor, _: std.mem.Allocator) anyerror![]tensor.Tensor {
            return error.Unused;
        }
        fn info(_: *anyopaque) []const tensor.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .native;
        }
        fn close(_: *anyopaque) void {}
        fn canceled(_: ?*anyopaque) anyerror!void {
            return error.Cancelled;
        }
    };
    var dummy: u8 = 0;
    const session = Session{ .ptr = &dummy, .vtable = &.{ .run = Mock.run, .inputInfo = Mock.info, .outputInfo = Mock.info, .backend = Mock.backend, .close = Mock.close } };
    const images = [_][]const u8{"bad"};
    var canceled = PreparationSlot.init(session, .{ .images = &images }, .{}, .{ .check_fn = Mock.canceled }, null);
    canceled.bounded.backing = std.testing.allocator;
    _ = canceled.start();
    canceled.join();
    try std.testing.expectEqual(error.Cancelled, canceled.failure.?);
    canceled.deinit();
    try std.testing.expectEqual(@as(usize, 0), canceled.bounded.live);
    try std.testing.expect(canceled.permit == null);

    const bytes: [16]u8 = @splat(255);
    const raster = Raster{ .bytes = &bytes, .width = 2, .height = 2, .stride_bytes = 8 };
    var denied = PreparationSlot.init(session, .{ .rasters = &.{raster} }, .{}, .{}, null);
    denied.bounded.backing = std.testing.allocator;
    denied.bounded.limit = 4;
    _ = denied.start();
    denied.join();
    try std.testing.expectEqual(error.MemoryBudgetExceeded, denied.failure.?);
    denied.deinit();
    try std.testing.expectEqual(@as(usize, 0), denied.bounded.live);
    try std.testing.expect(denied.permit == null);

    // A caller waiting behind another GPU wave must not begin decoding or
    // consume a preprocessing lease, and its deadline must stay observable.
    var gate: std.atomic.Mutex = .unlocked;
    try std.testing.expect(gate.tryLock());
    defer gate.unlock();
    try std.testing.expectError(error.Timeout, embedPreparedMedia(std.testing.allocator, session, undefined, .{ .vision = true }, .{ .images = &images }, .{}, &gate, .{ .deadline_ns = 0 }, null));
    try std.testing.expect(!gate.tryLock());
}

fn checkResidentAudioRows(cb: ComputeBackend, _: ComputeBackend) !void {
    if (!cb.supportsCopyRows2D()) return error.SkipZigTest;
    const Probe = struct {
        var base: ComputeBackend = undefined;
        fn lookup(_: *anyopaque, weight: @import("../ops/ops.zig").CT, ids: []const i64, total: usize, dim: usize) anyerror!@import("../ops/ops.zig").CT {
            const remapped = try std.testing.allocator.alloc(i64, ids.len);
            defer std.testing.allocator.free(remapped);
            @memset(remapped, 0);
            return base.embeddingLookup(weight, remapped, total, dim);
        }
        fn reject(_: *anyopaque, _: @import("../ops/ops.zig").CT, _: std.mem.Allocator) anyerror![]f32 {
            return error.UnexpectedActivationReadback;
        }
    };
    const a = std.testing.allocator;
    Probe.base = cb;
    var vtable = cb.vtable.*;
    vtable.embeddingLookup = Probe.lookup;
    vtable.toFloat32 = Probe.reject;
    const guarded = ComputeBackend{ .ptr = cb.ptr, .vtable = &vtable };
    var pixels: [3 * 512]f32 = undefined;
    @memset(pixels[0..512], 1);
    @memset(pixels[512..1024], 2);
    @memset(pixels[1024..], 3);
    const source = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&pixels, &.{ 3, 512 }));
    defer cb.free(source);
    var ids0 = [_]i64{ 11, 258881, 258881, 12 };
    var ids1 = [_]i64{ 11, 258881, 12 };
    var mask0 = [_]i64{ 1, 1, 1, 1 };
    var mask1 = [_]i64{ 1, 1, 1 };
    const rows = [_]PreparedGroup{ .{ .ids = &ids0, .mask = &mask0, .embeddings = null }, .{ .ids = &ids1, .mask = &mask1, .embeddings = null } };
    const inputs = try packResidentMediaRows(a, &guarded, &rows, source, &.{ 2, 1 }, 258881, 1024);
    defer inputs.deinit(a, &cb);
    try std.testing.expectEqualSlices(i64, &.{ 1, 1, 1, 1, 1, 1, 1, 0 }, inputs.mask);
    const actual = try cb.toFloat32(inputs.embeddings, a);
    defer a.free(actual);
    for ([_]usize{ 1, 2, 5 }, [_]f32{ 1, 2, 3 }) |r, value| for (actual[r * 512 ..][0..512]) |v| try std.testing.expectEqual(value, v);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25) * (if (cb.kind() == .cuda) @as(f32, 22.625) else @sqrt(@as(f32, 512))), actual[0], 1e-6);
    ids0[2] = 12;
    try std.testing.expectError(error.InvalidEmbeddingGroup, packResidentMediaRows(a, &guarded, &rows, source, &.{ 2, 1 }, 258881, 1024));
    // Audio can exceed the image sequence capacity without losing valid rows.
    const long_values = try a.alloc(f32, 600 * 512);
    defer a.free(long_values);
    @memset(long_values, 0.5);
    const long_source = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(long_values, &.{ 600, 512 }));
    defer cb.free(long_source);
    var long_ids: [604]i64 = @splat(258881);
    long_ids[0] = 11;
    @memset(long_ids[601..], 12);
    var long_mask: [604]i64 = @splat(1);
    const long_rows = [_]PreparedGroup{.{ .ids = &long_ids, .mask = &long_mask, .embeddings = null }};
    const long_inputs = try packResidentMediaRows(a, &guarded, &long_rows, long_source, &.{600}, 258881, 1024);
    defer long_inputs.deinit(a, &cb);
    try std.testing.expectEqual(@as(usize, 604), long_inputs.sequence);
    try std.testing.expectError(error.EmbeddingInputTooLong, packResidentMediaRows(a, &guarded, &long_rows, long_source, &.{600}, 258881, 512));
}

test "embeddinggemma2 resident audio packing preserves clip isolation and rejects readbacks on Metal" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try @import("../ops/media_residency_test.zig").onMetal(populateResidentImageRows, checkResidentAudioRows);
}

test "embeddinggemma2 video rejects mixed groups and invalid limits before decoding" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try validateExecutionGroup(.{ .content = &.{.{ .video = "clip" }} }, .{}, .cuda);
    try validateExecutionGroup(.{ .content = &.{.{ .sampled_video = .{ .bytes = "clip", .sampling = .reference } }} }, .{}, .cuda);
    try std.testing.expectError(error.UnsupportedVideoSampling, validateExecutionGroup(.{ .content = &.{.{ .sampled_video = .{ .bytes = "clip", .sampling = .{ .timestamps = .{} } } }} }, .{}, .cuda));
    try std.testing.expectError(error.InvalidEmbeddingGroup, validateExecutionGroup(.{ .content = &.{ .{ .text = "caption" }, .{ .video = "clip" } } }, .{}, .cuda));
    try std.testing.expectError(error.InvalidEmbeddingTitle, validateExecutionGroup(.{ .title = "clip", .content = &.{.{ .video = "clip" }} }, .{}, .cuda));
    try std.testing.expectError(error.InvalidEmbeddingTokenLimit, validateExecutionGroup(.{ .content = &.{.{ .video = "clip" }} }, .{ .max_tokens = 0 }, .cuda));
}

test "embeddinggemma2 truncated video headers are input errors without masking runtime failures" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const media = @import("antfly_media");
    const a = std.testing.allocator;
    for ([_][]const u8{ &.{1}, @embedFile("../testdata/video/closed.mp4")[0..7], &.{ 0, 0, 0, 1, 'f', 'r', 'e', 'e' } }) |bytes| {
        var source = media.source.Source{ .allocator = a, .storage = .{ .borrowed = bytes }, .identity = "truncated" };
        if (media.mp4.Reader.init(a, &source, .{})) |parsed| {
            var reader = parsed;
            reader.deinit();
            return error.TestUnexpectedResult;
        } else |err| try std.testing.expectEqual(error.InvalidVideoInput, videoInputError(err));
        try std.testing.expectEqual(@as(usize, 0), source.retained_bytes);
    }
    for ([_]anyerror{ error.Cancelled, error.Timeout, error.OutOfMemory, error.CudaDriverError, error.NvdecUnavailable }) |err|
        try std.testing.expectEqual(err, videoInputError(err));
}

test "embeddinggemma2 video streaming output copies retain independent normalized vectors" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var vector = [_]f32{ 0.6, 0.8 };
    var delivery = LiveStreamDelivery{ .value = .{ .result = .{ .vector = &vector, .input_tokens = 7 }, .source_start_ns = 0, .source_end_ns = 1, .policy = .{ .start_ns = 0, .end_ns = 1, .step_ns = 1, .max_frames = 1 }, .ordinal = 0, .epoch = 0, .dash_timing = null, .hls_timing = null } };
    const copy = try delivery.copy(a);
    defer a.free(copy.result.?.vector);
    try std.testing.expectEqualSlices(f32, &vector, copy.result.?.vector);
    copy.result.?.vector[0] = -1;
    try std.testing.expectEqual(@as(f32, 0.6), vector[0]);
    delivery.acknowledge();
    try std.testing.expect(delivery.acknowledged);
}
test "embeddinggemma2 video streaming cancellation precedes model and Reader access" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const FakeReader = struct {
        pub fn streamNext(_: *@This(), _: *anyopaque, _: *const fn (*anyopaque, *@import("antfly_media").http_stream.FragmentDelivery) anyerror!void) !?@import("antfly_media").http_stream.ResumeStats {
            return error.UnexpectedReaderAccess;
        }
        pub fn ended(_: *const @This()) bool {
            return false;
        }
    };
    const Cancel = struct {
        fn check(_: ?*const anyopaque) !void {
            return error.Cancelled;
        }
        fn accept(_: *anyopaque, _: *LiveStreamDelivery) !void {
            return error.UnexpectedOutput;
        }
    };
    var flow: @import("antfly_video").live_coordinator.Coordinator = undefined;
    const control = Control{ .check_fn = Cancel.check };
    try std.testing.expectError(error.Cancelled, LiveStream.init(std.testing.allocator, undefined, undefined, &flow, null, .{}, null, control, null));
    var stream: LiveStream = undefined;
    stream.control = control;
    var reader = FakeReader{};
    try std.testing.expectError(error.Cancelled, stream.process(&reader, &reader, Cancel.accept));
}

test {
    try built_architectures.skipUnless(.embedding_gemma2);
    _ = @import("embedding_gemma2_live_stream.zig");
}

test "embeddinggemma2 video cache admission reclaims ordered classes without weakening bounds cancellation or forced denial" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    const tensor = @import("../backends/tensor.zig");
    const Mode = enum { release, second_class, second_no_vision, busy, cancel, cancel_second, forced, permanent, insufficient, unrelated };
    const Probe = struct {
        held: ?memory.AdmissionLease = null,
        mode: Mode,
        calls: usize = 0,
        language_calls: usize = 0,
        cancelled: bool = false,
        fn reclaim(self: *@This(), _: Control) !usize {
            self.calls += 1;
            if (self.mode == .busy or self.mode == .second_no_vision) return 0;
            if (self.mode == .insufficient or self.mode == .second_class or self.mode == .cancel_second) {
                try self.held.?.retain(.{ .backend_weight_bytes = 3 });
                return 1;
            }
            self.held.?.release();
            self.held = null;
            if (self.mode == .cancel) self.cancelled = true;
            return 4;
        }
        fn reclaimLanguage(self: *@This(), _: Control) !usize {
            self.language_calls += 1;
            std.debug.assert(self.calls == 1);
            if (self.mode != .second_class and self.mode != .second_no_vision and self.mode != .cancel_second) return 0;
            const bytes: usize = if (self.mode == .second_no_vision) 4 else 3;
            self.held.?.release();
            self.held = null;
            if (self.mode == .cancel_second) self.cancelled = true;
            return bytes;
        }
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.cancelled) return error.Cancelled;
        }
        fn run(_: *anyopaque, _: []const tensor.Tensor, _: std.mem.Allocator) anyerror![]tensor.Tensor {
            return error.UnexpectedModelRun;
        }
        fn info(_: *anyopaque) []const tensor.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .native;
        }
        fn close(_: *anyopaque) void {}
        const vtable = Session.VTable{ .run = run, .inputInfo = info, .outputInfo = info, .backend = backend, .close = close };
    };
    for (std.enums.values(Mode)) |mode| {
        var controller = memory.AdmissionController{};
        defer controller.deinit();
        const limits = memory.Limits{ .backend_limit_bytes = if (mode == .unrelated) 16 else 8, .scratch_limit_bytes = if (mode == .unrelated) 8 else 0 };
        var probe = Probe{ .mode = mode };
        probe.held = try controller.tryAcquire(.gpu, limits, .{ .backend_weight_bytes = 4 }, false);
        defer if (probe.held) |*held| held.release();
        var other: ?memory.AdmissionLease = if (mode == .unrelated) try controller.tryAcquire(.gpu, limits, .{ .backend_scratch_bytes = 4 }, false) else null;
        defer if (other) |*held| held.release();
        if (mode == .forced) controller.configureForcedRunDenialsForTesting(1);
        const session = Session{ .ptr = &probe, .vtable = &Probe.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = limits, .static_workspace_bytes = 0, .check_live_memory = false } };
        const request = @import("../backends/session.zig").RunRequest{ .batch = 1, .sequence = 1, .workspace_bytes = if (mode == .permanent) 9 else 6 };
        const control = Control{ .ptr = &probe, .check_fn = Probe.check };
        switch (mode) {
            .release, .second_class, .second_no_vision => {
                var permit = try admitReclaimingVisionCache(session, request, control, &probe, Probe.reclaim, Probe.reclaimLanguage);
                try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_weight_bytes);
                try std.testing.expectEqual(@as(usize, 6), controller.snapshot().backend_scratch_bytes);
                permit.deinit();
                try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
            },
            .permanent => try std.testing.expectError(error.ResourceLimitExceeded, admitReclaimingVisionCache(session, request, control, &probe, Probe.reclaim, Probe.reclaimLanguage)),
            .cancel, .cancel_second => {
                try std.testing.expectError(error.Cancelled, admitReclaimingVisionCache(session, request, control, &probe, Probe.reclaim, Probe.reclaimLanguage));
                try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
            },
            else => try std.testing.expectError(error.ResourceTemporarilyUnavailable, admitReclaimingVisionCache(session, request, control, &probe, Probe.reclaim, Probe.reclaimLanguage)),
        }
        const attempted = mode != .forced and mode != .permanent and mode != .unrelated;
        try std.testing.expectEqual(@as(usize, @intFromBool(attempted)), probe.calls);
        const language_attempted = mode == .second_class or mode == .second_no_vision or mode == .busy or mode == .cancel_second or mode == .insufficient;
        try std.testing.expectEqual(@as(usize, @intFromBool(language_attempted)), probe.language_calls);
    }
    // A vision-weight lease cannot relieve host-only, KV or scratch quotas.
    for ([_]memory.AdmissionPressure{ .shared_host, .{ .domain_host = .gpu }, .{ .domain_backend = .cpu }, .{ .domain_combined = .cpu }, .{ .domain_kv = .gpu }, .{ .domain_scratch = .gpu } }) |pressure|
        try std.testing.expect(!visionCacheCanRelieve(pressure));
}

test "embeddinggemma2 video lookahead cancellation precedes model admission and source access" {
    try built_architectures.skipUnless(.embedding_gemma2);
    var pool = media_admission.Pool{ .limits = .{ .host_bytes = 512 * 1024 * 1024 } };
    try std.testing.expectError(error.Timeout, VideoAhead.start(undefined, .{ .sampling = .reference }, .{ .deadline_ns = 0 }, null, &pool, .{}));
    try std.testing.expectEqual(@as(u64, 0), pool.snapshot().host_bytes);
}

test "embeddinggemma2 native video borrows admitted packet and WebM plans for mixed groups" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const pipeline = @import("embedding_gemma2_video.zig");
    inline for (.{ "vp8.webm", "vp9.webm", "av1.webm", "codecs/av1.mp4", "codecs/h264.mp4", "codecs/hevc-hvc1.mp4" }) |name| {
        const bytes = @embedFile("../testdata/video/" ++ name);
        var item = pipeline.PixelInspection{};
        defer item.deinit();
        const pixels = try item.inspect(bytes, .{}, .reference);
        const metadata = GroupMedia{ .videos = .{ .items = &.{&item} } };
        const group = Group{ .content = &.{ .{ .text = "caption" }, .{ .video = bytes } }, .media = &metadata };
        try std.testing.expectEqual(0, try preflightHostBytes(group));
        const entry = item.portable.?;
        entry.source.limits.max_reads = entry.source.reads;
        var scope = pipeline.InspectionScope{ .allocator = std.testing.failing_allocator, .admitted = &metadata.videos };
        defer scope.deinit();
        const configuration = pipeline.Configuration{ .inspection_scope = &scope };
        const plan = try pipeline.inspectConfiguredPlan(std.testing.failing_allocator, bytes, null, .{}, configuration, false);
        try std.testing.expectEqual(pixels, plan.pixels);
        try std.testing.expectEqual(entry, scope.find(bytes, null, configuration).?);
        try std.testing.expectEqual(0, scope.retainedBytes());
    }
}

test "embeddinggemma2 video execution bounds scale with inspected shape and retain unknown media ceiling" {
    try built_architectures.skipUnless(.embedding_gemma2);
    var unbound_reader: @import("antfly_media").mp4.Reader = undefined;
    const unbound_parts = [_]Part{.{ .sampled_video = .{ .reader = &unbound_reader, .sampling = .reference } }};
    try std.testing.expectEqual(@as(usize, 512 * 1024 * 1024), try preflightHostBytes(.{ .content = &unbound_parts }));
    const small = try executionBounds(true, 128, 16 * 1024 * 1024, 128 * 1024 * 1024, 0, 1536 * 1024 * 1024);
    const large = try executionBounds(true, 4096, 16 * 1024 * 1024, 128 * 1024 * 1024, 0, 1536 * 1024 * 1024);
    try std.testing.expect(small.host < large.host);
    try std.testing.expect(small.workspace < large.workspace);
    try std.testing.expectEqual(@as(usize, 128), small.sequence);
    const unknown = try executionBounds(false, 1, 0, 0, 0, 1536 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 8192), unknown.sequence);
    try std.testing.expectEqual(@as(usize, 512 * 1024 * 1024), unknown.host);
    try std.testing.expectEqual(@as(usize, 1536 * 1024 * 1024), unknown.workspace);
}

test "embeddinggemma2 video prepared media admission uses actual audio and image rows" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try std.testing.expect(videoSpeculationPressure(error.QueueFull));
    try std.testing.expect(!videoSpeculationPressure(error.MalformedVideoPacket));
    const small = try preparedRunRequest(.metal, 1024, 2048, 2, 32, 16 * 1024 * 1024);
    const large = try preparedRunRequest(.metal, 1024, 2048, 2, 1024, 16 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 32), small.sequence);
    try std.testing.expect(small.host_preprocess_bytes < large.host_preprocess_bytes);
    try std.testing.expect(small.workspace_bytes < large.workspace_bytes);
    try std.testing.expectEqual(@as(usize, 2 * 768 * 4), small.output_bytes.?);
    try std.testing.expectEqual(small.output_bytes.?, large.output_bytes.?);
    try std.testing.expect(small.host_preprocess_bytes + small.input_bytes >= small.pre_admitted_host_bytes);
    try std.testing.expectError(error.EmbeddingInputTooLong, preparedRunRequest(.native, 0, 0, 1, 1025, 0));
}

test "embeddinggemma2 video packed windows retain independent masks padding and resident rows" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    var compute = native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var first_ids = [_]i64{ 2, 3 };
    var second_ids = [_]i64{ 2, 4, 3 };
    var first_mask = [_]i64{ 1, 1 };
    var second_mask = [_]i64{ 1, 1, 1 };
    var first: [2 * 512]f32 = @splat(0.25);
    var second: [3 * 512]f32 = @splat(0.75);
    const resident = try cb.fromFloat32Shape(&second, &.{ 3, 512 });
    defer cb.free(resident);
    const inputs = [_]PreparedGroup{
        .{ .ids = &first_ids, .mask = &first_mask, .embeddings = &first },
        .{ .ids = &second_ids, .mask = &second_mask, .embeddings = null, .tensor = resident, .backend = &cb },
    };
    const result = try packVideoRows(a, &cb, &inputs);
    defer result.deinit(a, &cb);
    try std.testing.expectEqualSlices(i64, &.{ 1, 1, 0, 1, 1, 1 }, result.mask);
    const values = try cb.toFloat32(result.embeddings, a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &first, values[0..first.len]);
    for (values[first.len .. 3 * 512]) |value| try std.testing.expectEqual(@as(f32, 0), value);
    try std.testing.expectEqualSlices(f32, &second, values[3 * 512 ..]);
}

test "embeddinggemma2 prepared cohorts bound padding total rows and invalid shapes" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try std.testing.expectEqual(@as(usize, 2), text_admission.cohortCount(&.{ 16, 17, 8192 }, 4, false));
    try std.testing.expectEqual(@as(usize, 2), text_admission.cohortCount(&.{ 4096, 4096, 4096 }, 4, false));
    try std.testing.expectEqual(@as(usize, 1), text_admission.cohortCount(&.{ 8192, 8192 }, 4, false));
    try std.testing.expectEqual(@as(usize, 0), text_admission.cohortCount(&.{8193}, 4, false));
    try std.testing.expectEqual(@as(usize, 0), text_admission.cohortCount(&.{0}, 4, false));
    try std.testing.expectEqual(@as(usize, 0), text_admission.cohortCount(&.{}, 4, false));
    try std.testing.expectEqual(@as(usize, 1), text_admission.cohortCount(&.{ 32, 32 }, 1, false));
}

test "embeddinggemma2 direct composition spans video markers and unwinds allocation failures" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const native = @import("../ops/native_compute.zig");
            var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
            var compute = native.NativeCompute.init(a, &store, null);
            defer compute.deinit();
            const cb = compute.computeBackend();
            var ids = [_]i64{ 2, 258880, 5, 258880, 3 };
            const text_values: [5 * 512]f32 = @splat(1);
            var video: [2 * 512]f32 = undefined;
            @memset(video[0..512], 0.25);
            @memset(video[512..], -0.75);
            const text = try cb.fromFloat32Shape(&text_values, &.{ 5, 512 });
            defer cb.free(text);
            const source = try cb.fromFloat32Shape(&video, &.{ 2, 512 });
            defer cb.free(source);
            const composed = try composeDeviceTokens(a, &cb, text, &ids, &.{.{ .id = 258884, .tokens = 2, .embeddings = &.{}, .tensor = source }});
            defer cb.free(composed);
            const result = try cb.toFloat32(composed, a);
            defer a.free(result);
            for (0..5) |r| for (result[r * 512 ..][0..512]) |x| try std.testing.expectEqual(if (r == 1) @as(f32, 0.25) else if (r == 3) @as(f32, -0.75) else @sqrt(@as(f32, 512)), x);
            try std.testing.expectEqualSlices(i64, &.{ 2, 258884, 5, 258884, 3 }, &ids);
        }
    };
    try Case.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "embeddinggemma2 prepared packing embeds text IDs beside projected media without aliasing" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const native = @import("../ops/native_compute.zig");
            var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
            defer store.deinitOwned();
            try @import("../ops/media_residency_test.zig").putWeight(&store, "language_model.embed_tokens.weight", &.{ 3, 512 }, 0.125);
            var compute = native.NativeCompute.init(a, &store, null);
            defer compute.deinit();
            const cb = compute.computeBackend();
            var text_ids = [_]i64{ 1, 2 };
            var text_mask = [_]i64{ 1, 1 };
            var media_ids = [_]i64{258880};
            var media_mask = [_]i64{1};
            var media: [512]f32 = @splat(0.5);
            const rows = [_]PreparedGroup{
                .{ .ids = &text_ids, .mask = &text_mask, .embeddings = null },
                .{ .ids = &media_ids, .mask = &media_mask, .embeddings = &media },
            };
            const packed_rows = try packVideoRows(a, &cb, &rows);
            defer packed_rows.deinit(a, &cb);
            const values = try cb.toFloat32(packed_rows.embeddings, a);
            defer a.free(values);
            for (values[0 .. 2 * 512]) |x| try std.testing.expectEqual(@as(f32, 0.125) * @sqrt(@as(f32, 512)), x);
            for (values[2 * 512 ..][0..512]) |x| try std.testing.expectEqual(@as(f32, 0.5), x);
            for (values[3 * 512 ..]) |x| try std.testing.expectEqual(@as(f32, 0), x);
            try std.testing.expectEqualSlices(i64, &.{ 1, 1, 1, 0 }, packed_rows.mask);
        }
    };
    try Case.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "embeddinggemma2 mixed preparation drains cancellation partial errors and denied allocations" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const tensor = @import("../backends/tensor.zig");
    const Mock = struct {
        fn run(_: *anyopaque, _: []const tensor.Tensor, _: std.mem.Allocator) anyerror![]tensor.Tensor {
            return error.InvalidInputShape;
        }
        fn info(_: *anyopaque) []const tensor.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .native;
        }
        fn close(_: *anyopaque) void {}
        fn clipCanceled(_: ?*const anyopaque) anyerror!void {
            return error.Cancelled;
        }
        fn canceled(_: ?*anyopaque) anyerror!void {
            return error.Cancelled;
        }
    };
    var dummy: u8 = 0;
    const session = Session{ .ptr = &dummy, .vtable = &.{ .run = Mock.run, .inputInfo = Mock.info, .outputInfo = Mock.info, .backend = Mock.backend, .close = Mock.close } };
    const pixels: [16]u8 = @splat(255);
    const groups = [_]Group{ .{ .content = &.{.{ .image = "bad" }} }, .{ .content = &.{.{ .raster = .{ .bytes = &pixels, .width = 2, .height = 2, .stride_bytes = 8 } }} } };
    const refs = [_]PartRef{ .{ .group = 0, .part = 0, .image = true }, .{ .group = 1, .part = 0, .image = true } };
    var canceled = MixedWave{ .session = session, .groups = &groups, .refs = &refs, .control = .{ .check_fn = Mock.canceled }, .image = true };
    _ = canceled.start();
    canceled.join();
    try std.testing.expectEqual(error.Cancelled, canceled.failure.?);
    try std.testing.expect(canceled.permit == null);
    canceled.deinit();
    var partial = MixedWave{ .session = session, .groups = &groups, .refs = &refs, .control = .{}, .image = true };
    partial.budget.backing = std.testing.allocator;
    partial.run();
    try std.testing.expect(partial.failure == null);
    try std.testing.expect(partial.errors[0] != null);
    try std.testing.expectEqual(@as(usize, 1), partial.count);
    try std.testing.expectEqual(@as(usize, 1), partial.indexes[0]);
    partial.deinit();
    var denied = MixedWave{ .session = session, .groups = &groups, .refs = refs[1..], .control = .{}, .image = true };
    denied.budget.backing = std.testing.allocator;
    denied.budget.limit = 4;
    _ = denied.start();
    denied.join();
    try std.testing.expectEqual(error.MemoryBudgetExceeded, denied.failure.?);
    denied.deinit();
    const audio_groups = [_]Group{.{ .content = &.{.{ .audio = .{ .bytes = "RIFFxxxxWAVE", .decode_options = .{ .control = .{ .check_fn = Mock.clipCanceled } } } }} }};
    var audio_wave = MixedWave{ .session = session, .groups = &audio_groups, .refs = &.{.{ .group = 0, .part = 0, .image = false }}, .control = .{}, .image = false };
    audio_wave.budget.backing = std.testing.allocator;
    _ = audio_wave.start();
    audio_wave.join();
    try std.testing.expectEqual(error.Cancelled, audio_wave.failure.?);
    try std.testing.expectEqual(@as(usize, 0), audio_wave.count);
    audio_wave.deinit();
    // Encoded audio enforces the decoder's request budget before allocating
    // features. A refusal releases the preparation allocator and run lease.
    const samples: [3200]f32 = @splat(0);
    const wav = try @import("audio.zig").wav.encodeInterleaved(std.testing.allocator, &samples, 1, .{ .audio_format = 3, .sample_rate = 16000, .bits_per_sample = 32 });
    defer std.testing.allocator.free(wav);
    const limited_groups = [_]Group{.{ .content = &.{.{ .audio = .{ .bytes = wav } }} }};
    var limited = MixedWave{ .session = session, .groups = &limited_groups, .refs = &.{.{ .group = 0, .part = 0, .image = false }}, .control = .{}, .image = false, .max_audio_decode_working_bytes = 1 };
    limited.budget.backing = std.testing.allocator;
    limited.run();
    try std.testing.expectEqual(error.AudioTooLarge, limited.errors[0].?);
    try std.testing.expectEqual(@as(usize, 0), limited.count);
    limited.deinit();
}

test "embeddinggemma2 CUDA video inspected admission fits constrained scratch and retains encoder phase" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{
        .controller = &controller,
        .backend_class = .gpu,
        .limits = .{ .scratch_limit_bytes = 1024 * 1024 * 1024 },
        .static_workspace_bytes = 1536 * 1024 * 1024,
        .model_profile = .{ .embedding_gemma2_cuda = true },
        .check_live_memory = false,
    } };
    const small = try cudaVideoRequest(.{ .width = 640, .height = 480, .frames = 1 }, 4096, .{});
    const large = try cudaVideoRequest(.{ .width = 4096, .height = 4096, .frames = 32 }, 256 * 1024 * 1024, .{});
    try std.testing.expect(small.sequence < large.sequence);
    try std.testing.expect(small.workspace_bytes < large.workspace_bytes);
    var occupied = try session.admitHostPreprocess(768 * 1024 * 1024);
    const before_denial = controller.snapshot();
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, session.admit(small));
    try std.testing.expectEqual(before_denial, controller.snapshot());
    occupied.deinit();
    var constrained = session;
    constrained.run_admission.?.limits.scratch_limit_bytes = 256 * 1024 * 1024;
    try std.testing.expectError(error.ResourceLimitExceeded, constrained.admit(small));
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
    // Even a large compressed source is host-only; dynamic input accounting
    // must not manufacture six device copies of the compressed MP4.
    var permit = try session.admit(large);
    try permit.retainForRun(.{ .sequence = large.sequence, .input_bytes = large.input_bytes, .backend_input_bytes = large.backend_input_bytes, .host_preprocess_bytes = large.sequence * 32, .workspace_planned = true, .workspace_bytes = try cudaEncoderWorkspace(large.sequence, 1), .preprocessing_complete = true, .output_bytes = 768 * 4 });
    permit.deinit();
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
    try std.testing.expectError(error.ResourceLimitExceeded, session.admit(.{ .sequence = 4546, .workspace_bytes = 1536 * 1024 * 1024 }));
    try std.testing.expectError(error.EmbeddingInputTooLong, cudaVideoRequest(.{ .width = 640, .height = 480, .frames = 32 }, 4096, .{ .max_tokens = 128 }));
    try std.testing.expectError(error.InvalidVideoGeometry, cudaVideoRequest(.{ .width = 0, .height = 480, .frames = 1 }, 4096, .{}));
}

test "embeddinggemma2 NVDEC cache admission policy is linked on portable hosts" {
    try built_architectures.skipUnless(.embedding_gemma2);
    _ = @import("../ops/cuda/video_cache_budget.zig");
    _ = @import("../backends/embedding_gemma2_cuda.zig");
    _ = @import("../ops/cuda/families/embedding_gemma2/policy.zig");
    _ = @import("../ops/cuda/families/embedding_gemma2/resize.zig");
}

test "embeddinggemma2 CUDA header admission scales text instead of reserving max tokens" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const split = try cudaGroupRequest(.{ .content = &.{ .{ .text = "hello" }, .{ .text = "world" } } }, .{}, null);
    const joined = try cudaGroupRequest(.{ .content = &.{.{ .text = "hello\nworld" }} }, .{}, null);
    try std.testing.expectEqual(joined.sequence, split.sequence);
    try std.testing.expectEqual(joined.workspace_bytes, split.workspace_bytes);
    try std.testing.expectEqual(joined.input_bytes - 1, split.input_bytes);
    const short = try cudaGroupRequest(.{ .content = &.{.{ .text = "hello" }} }, .{}, null);
    const text: [2048]u8 = @splat('a');
    const long = try cudaGroupRequest(.{ .content = &.{.{ .text = &text }} }, .{}, null);
    try std.testing.expect(short.sequence < long.sequence);
    try std.testing.expect(short.workspace_bytes < long.workspace_bytes);
    try std.testing.expectEqual(@as(usize, 64 * 1024 * 1024), short.host_preprocess_bytes);
    try std.testing.expect(short.workspace_bytes < 1536 * 1024 * 1024);
}

test "embeddinggemma2 CUDA one second WAV stays within production scratch admission" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const samples: [16000]f32 = @splat(0);
    const wav = try @import("audio.zig").wav.encodeInterleaved(a, &samples, 1, .{ .audio_format = 1, .sample_rate = 16000, .bits_per_sample = 16 });
    defer a.free(wav);
    const request = try cudaGroupRequest(.{ .content = &.{.{ .audio = .{ .bytes = wav } }} }, .{ .max_audio_decode_working_bytes = @import("audio.zig").default_decode_working_bytes }, null);
    try std.testing.expect(request.sequence < 512);
    try std.testing.expectEqual(@as(?usize, 0), request.source_patch_rows);
    try std.testing.expect(request.workspace_bytes < 768 * 1024 * 1024);
    // Resident weights plus this request also fit the 4608 MiB device bucket.
    try std.testing.expect(3195 * 1024 * 1024 + request.workspace_bytes < 4608 * 1024 * 1024);
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    const limits = memory.Limits{ .backend_limit_bytes = 4608 * 1024 * 1024, .combined_limit_bytes = 6144 * 1024 * 1024, .scratch_limit_bytes = 768 * 1024 * 1024 };
    var weights = try controller.tryAcquire(.gpu, limits, .{ .backend_weight_bytes = 3195 * 1024 * 1024 }, false);
    defer weights.release();
    var dummy: u8 = 0;
    const session = Session{ .ptr = &dummy, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = limits, .static_workspace_bytes = 512 * 1024 * 1024, .model_profile = .{ .hidden_size = 512, .embedding_gemma2_cuda = true }, .check_live_memory = false } };
    const admitted = try session.run_admission.?.estimateRequest(request, &.{});
    try std.testing.expect(try std.math.add(usize, admitted.host_scratch_bytes, admitted.backend_scratch_bytes) <= limits.scratch_limit_bytes);
    var permit = try session.admit(request);
    defer permit.deinit();
    if (@import("../ops/cuda/libraries.zig").Policy.current() != .off) {
        // Unknown media still keeps the conservative full patch envelope.
        // It must not inherit the inspected audio-only phase's zero marker.
        var uninspected = request;
        uninspected.source_patch_rows = null;
        const before_unknown = controller.snapshot();
        try std.testing.expectError(error.ResourceLimitExceeded, session.admit(uninspected));
        try std.testing.expectEqualDeep(before_unknown, controller.snapshot());
    }
    // This request alone exceeds the 768 MiB scratch ceiling, even while
    // the smaller request is live. Intrinsic failure must not trigger eviction.
    const before_denial = controller.snapshot();
    try std.testing.expectError(error.ResourceLimitExceeded, session.admit(.{ .batch = 1, .sequence = 8192, .workspace_bytes = 1536 * 1024 * 1024 }));
    try std.testing.expectEqualDeep(before_denial, controller.snapshot());
}

test "embeddinggemma2 CUDA audio admission preserves decode hint precedence" {
    try built_architectures.skipUnless(.embedding_gemma2);
    // MP3 decoders can scan past leading padding; admission cannot require a
    // byte-zero signature when the caller supplies the encoded format.
    const padded = "\x00\xff\xfb\x90\x00";
    const group = Group{ .content = &.{.{ .audio = .{ .bytes = padded } }} };
    try std.testing.expectError(error.UnsupportedAudioFormat, cudaGroupRequest(group, .{}, null));
    const hints = [_]@import("audio.zig").DecodeOptions{
        .{ .format_hint = .mp3 },
        .{ .mime_hint = "audio/mpeg" },
        .{ .file_name_hint = "padded.mp3" },
    };
    for (hints) |hint| {
        const request = try cudaGroupRequest(.{ .content = &.{.{ .audio = .{ .bytes = padded, .decode_options = hint } }} }, .{}, null);
        // Unknown duration keeps the full sequence and tower envelope.
        try std.testing.expectEqual(@as(usize, 8192), request.sequence);
        try std.testing.expect(request.workspace_bytes >= 512 * 1024 * 1024);
    }
    // A format hint must also override a misleading signature. Parsing this
    // as WAV would fail before the hinted MP3 decoder could inspect it.
    const misleading = Group{ .content = &.{.{ .audio = .{ .bytes = "RIFFxxxxWAVE", .decode_options = .{ .format_hint = .mp3 } } }} };
    const request = try cudaGroupRequest(misleading, .{}, null);
    try std.testing.expectEqual(@as(usize, 8192), request.sequence);
}

test "embeddinggemma2 Metal text embeds the same alone and in a 32-text cohort" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    const model = @import("antfly_platform").env.getenv("ANTFLY_EMBEDDINGGEMMA2_MODEL") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var session = try factory.createMetalSession(a, model);
    defer session.close();
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return error.SkipZigTest;
    var managed = try compute_provider.acquire(session, a, null, .{ .native_call_policy = .in_process });
    defer managed.deinit();
    const cb = &managed.backend;
    const seq = 14;
    const texts = 32;
    var ids: [texts * seq]i64 = undefined;
    var mask: [texts * seq]i64 = @splat(1);
    for (0..texts) |row| for (0..seq) |col| {
        ids[row * seq + col] = if (col == 0) 2 else if (col + 1 == seq) 1 else @intCast(1000 + 37 * row + 11 * col);
    };
    const cohort = try preparedTexts(cb, a, cfg, &ids, &mask, texts, seq, 768);
    defer {
        for (cohort) |vector| a.free(vector);
        a.free(cohort);
    }
    // The pooled projection is a matrix product over the cohort's rows, and
    // the device rounds it differently by row count (alone, 2 to 15, 16 up).
    // A text's vector therefore moves with the number of texts beside it,
    // never with their content, and by a few units in the last place.
    const bound = 1e-6;
    for ([_]usize{ 0, 17, 31 }) |row| {
        const alone = try preparedText(cb, a, cfg, ids[row * seq ..][0..seq], mask[0..seq], 768);
        defer a.free(alone);
        for (alone, cohort[row]) |x, y| try std.testing.expectApproxEqAbs(x, y, bound);
    }
    const eight = try preparedTexts(cb, a, cfg, ids[0 .. 8 * seq], mask[0 .. 8 * seq], 8, seq, 768);
    defer {
        for (eight) |vector| a.free(vector);
        a.free(eight);
    }
    for (eight, cohort[0..8]) |small, large| for (small, large) |x, y| try std.testing.expectApproxEqAbs(x, y, bound);
    // Other texts' content does not reach a row: swap every other row.
    var changed = ids;
    for (1..texts) |row| for (1..seq - 1) |col| {
        changed[row * seq + col] = @intCast(5000 + 13 * row + 7 * col);
    };
    const beside = try preparedTexts(cb, a, cfg, &changed, &mask, texts, seq, 768);
    defer {
        for (beside) |vector| a.free(vector);
        a.free(beside);
    }
    try std.testing.expectEqualSlices(f32, cohort[0], beside[0]);
}

test "embeddinggemma2 CUDA prepared mixed cohorts preserve singleton vectors and retry after cancellation" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const env = @import("antfly_platform").env;
    const model = env.getenv("ANTFLY_EMBEDDINGGEMMA2_MODEL") orelse return error.SkipZigTest;
    const oracle = env.getenv("ANTFLY_EMBEDDINGGEMMA2_MEDIA_ORACLE") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const file = @import("../util/c_file.zig");
    const image_path = try std.fs.path.join(a, &.{ std.fs.path.dirname(oracle).?, "image.png" });
    defer a.free(image_path);
    const audio_path = try std.fs.path.join(a, &.{ std.fs.path.dirname(oracle).?, "audio.wav" });
    defer a.free(audio_path);
    const image_bytes = try file.readFile(a, image_path);
    defer a.free(image_bytes);
    const audio_bytes = try file.readFile(a, audio_path);
    defer a.free(audio_bytes);
    const tokenizer_path = try std.fs.path.join(a, &.{ model, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try file.readFile(a, tokenizer_path);
    defer a.free(tokenizer_bytes);
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer hf.deinitSelf();
    var session = try factory.createCudaSession(a, model);
    defer session.close();
    // Actual staged cache custody requires this immutable model gate. Raw
    // constructor sessions do not publish it implicitly; setup precedes use.
    try session.installOwnedExecutionGate(a);
    // Test-only policy setup precedes all use; serving policies are immutable.
    {
        var managed = try compute_provider.acquire(session, a, null, .{ .native_call_policy = .in_process });
        defer managed.deinit();
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(managed.backend.ptr));
        compute.embedding_gemma2.policy.media_batch = true;
    }
    const groups = [_]Group{
        .{ .content = &.{ .{ .audio = .{ .bytes = audio_bytes } }, .{ .text = "first <|image|> then <|audio|> last" }, .{ .image = image_bytes } } },
        .{ .content = &.{.{ .text = "A short query" }} },
        .{ .content = &.{.{ .audio = .{ .bytes = audio_bytes } }} },
        .{ .content = &.{ .{ .text = "Describe these inputs." }, .{ .audio = .{ .bytes = audio_bytes } }, .{ .image = image_bytes } } },
    };
    const Abort = struct {
        fn check(_: ?*anyopaque) anyerror!void {
            return error.Cancelled;
        }
    };
    var errors: [4]?anyerror = @splat(null);
    try std.testing.expectError(error.Cancelled, embedGroupCohort(a, session, hf.tokenizer(), &groups, .{}, null, .{ .check_fn = Abort.check, .native_call_policy = .in_process }, &errors));
    const actual = try embedGroupCohort(a, session, hf.tokenizer(), &groups, .{}, null, .{ .native_call_policy = .in_process }, &errors);
    defer {
        for (actual.vectors) |row| a.free(row);
        a.free(actual.vectors);
        a.free(actual.input_tokens);
    }
    {
        var managed = try compute_provider.acquire(session, a, null, .{ .native_call_policy = .in_process });
        defer managed.deinit();
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(managed.backend.ptr));
        try std.testing.expect(compute.embedding_gemma2.media_batches > 0);
    }
    // The same public factory also supports the original synchronous-exclusive
    // raw library entry without publishing a gate or borrowing any quota.
    const raw_session = try factory.createCudaSession(a, model);
    defer raw_session.close();
    try std.testing.expect(raw_session.execution_gate == null and raw_session.run_admission == null);
    try std.testing.expect(raw_session.model_lifetime.?.model_lease == null and raw_session.model_lifetime.?.resource_pin == null and raw_session.model_lifetime.?.admission_domain == null);
    {
        var raw_backend = try compute_provider.acquire(raw_session, a, null, .{ .native_call_policy = .in_process });
        defer raw_backend.deinit();
        const raw_compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(raw_backend.backend.ptr));
        raw_compute.embedding_gemma2.policy.media_batch = true;
    }
    var raw_errors: [4]?anyerror = @splat(null);
    try std.testing.expectError(error.Cancelled, embedGroupCohort(a, raw_session, hf.tokenizer(), &groups, .{}, null, .{ .check_fn = Abort.check, .native_call_policy = .in_process }, &raw_errors));
    const raw_actual = try embedGroupCohort(a, raw_session, hf.tokenizer(), &groups, .{}, null, .{ .native_call_policy = .in_process }, &raw_errors);
    defer {
        for (raw_actual.vectors) |row| a.free(row);
        a.free(raw_actual.vectors);
        a.free(raw_actual.input_tokens);
    }
    try std.testing.expect(raw_session.execution_gate == null and raw_session.run_admission == null);
    for (raw_actual.vectors, actual.vectors, raw_actual.input_tokens, actual.input_tokens, raw_errors) |raw_vector, vector, raw_count, count, raw_error| {
        try std.testing.expect(raw_error == null);
        try std.testing.expectEqual(count, raw_count);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(vector), std.mem.sliceAsBytes(raw_vector));
    }
    // A single image needs the full padded CUDA source-row reservation.
    const single_control = Control{ .native_call_policy = .in_process };
    var single_errors: [1]?anyerror = @splat(null);
    const single = try embedGroupCohort(a, session, hf.tokenizer(), groups[0..1], .{}, null, single_control, &single_errors);
    defer {
        for (single.vectors) |row| a.free(row);
        a.free(single.vectors);
        a.free(single.input_tokens);
    }
    try std.testing.expectEqual(@as(?anyerror, null), single_errors[0]);
    const single_expected = try embed(a, session, hf.tokenizer(), groups[0], .{}, null, single_control);
    defer a.free(single_expected.vector);
    try std.testing.expectEqual(single_expected.input_tokens, single.input_tokens[0]);
    try std.testing.expectEqualSlices(f32, single_expected.vector, single.vectors[0]);

    for (groups, actual.vectors, actual.input_tokens, errors, 0..) |group, vector, count, err, index| {
        try std.testing.expectEqual(@as(?anyerror, null), err);
        const expected = try embed(a, session, hf.tokenizer(), group, .{}, null, .{ .native_call_policy = .in_process });
        defer a.free(expected.vector);
        try std.testing.expectEqual(expected.input_tokens, count);
        const raw_singleton = try embed(a, raw_session, hf.tokenizer(), group, .{}, null, .{ .native_call_policy = .in_process });
        defer a.free(raw_singleton.vector);
        try std.testing.expectEqual(expected.input_tokens, raw_singleton.input_tokens);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected.vector), std.mem.sliceAsBytes(raw_singleton.vector));
        try expectCudaMediaEmbeddingParity(index, expected.vector, vector);
    }
}

fn expectCudaMediaEmbeddingParity(index: usize, expected: []const f32, actual: []const f32) !void {
    try std.testing.expectEqual(expected.len, actual.len);
    var dot: f64 = 0;
    var expected_norm: f64 = 0;
    var actual_norm: f64 = 0;
    var max_error: f32 = 0;
    var worst_coordinate: usize = 0;
    for (expected, actual, 0..) |x, y, coordinate| {
        try std.testing.expect(std.math.isFinite(x) and std.math.isFinite(y));
        const absolute_error = @abs(x - y);
        if (absolute_error > max_error) {
            max_error = absolute_error;
            worst_coordinate = coordinate;
        }
        dot += @as(f64, x) * y;
        expected_norm += @as(f64, x) * x;
        actual_norm += @as(f64, y) * y;
    }
    const cosine = dot / @sqrt(expected_norm * actual_norm);
    if (max_error > 1e-3 or !(cosine >= 0.9999)) {
        std.debug.print("CUDA mixed cohort item {d}: max absolute error {d} at coordinate {d}, cosine {d}\n", .{ index, max_error, worst_coordinate, cosine });
        return error.TestExpectedApproxEqAbs;
    }
}

fn expectCudaAudioProjectionParity(a: std.mem.Allocator, session: Session, control: Control, clips: []const @import("audio_preparation.zig").Clip) !void {
    var prepared: [4]projector.PreparedAudio = undefined;
    var references: [4]*const projector.PreparedAudio = undefined;
    var count: usize = 0;
    defer for (prepared[0..count]) |*item| item.deinit();
    for (clips) |clip| {
        prepared[count] = try projector.prepareEmbeddingGemma2AudioPcmWithPacking(a, clip.pcm.?, true);
        references[count] = &prepared[count];
        count += 1;
    }
    var waiter = Scheduler.Waiter{};
    try session.enterExecutionCohort(session.execution_gate, control, &waiter);
    defer session.leaveExecutionCohort(session.execution_gate, &waiter);
    var managed = try compute_provider.acquire(session, a, null, control);
    defer managed.deinit();
    const cb = &managed.backend;
    var group = try projector.encodePreparedEmbeddingGemma2AudioBatchResident(cb, a, references[0..count]);
    defer group.deinit();
    const combined = try cb.toFloat32(group.embeddings, a);
    defer a.free(combined);
    var at: usize = 0;
    for (references[0..count], group.tokens_per_image) |item, rows| {
        const reference = try projector.encodePreparedEmbeddingGemma2AudioResident(cb, a, item);
        defer cb.free(reference.embeddings);
        try std.testing.expectEqual(reference.tokens, rows);
        const exact = try cb.toFloat32(reference.embeddings, a);
        defer a.free(exact);
        const size = rows * group.hidden_size;
        try std.testing.expectEqualSlices(f32, exact, combined[at..][0..size]);
        at += size;
    }
    try std.testing.expectEqual(at, combined.len);
}

test "embeddinggemma2 Metal media composition writes compact rows and preserves rectangular fallback" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Case = struct {
        fn populate(store: *@import("../ops/native_compute.zig").WeightStore) !void {
            // Marker 258880 is deliberately outside this vocabulary. The
            // projection supplies its rows; only IDs 0, 1 and 2 may be looked up.
            try @import("../ops/media_residency_test.zig").putWeight(store, "language_model.embed_tokens.weight", &.{ 3, 512 }, 0.125);
        }
        fn check(cb: ComputeBackend, _: ComputeBackend) !void {
            const a = std.testing.allocator;
            var first = [_]i64{ 1, 258880, 258880, 2 };
            var second = [_]i64{ 2, 258880, 1 };
            var first_mask = [_]i64{ 1, 1, 1, 1 };
            var second_mask = [_]i64{ 1, 1, 1 };
            const rows = [_]PreparedGroup{
                .{ .ids = &first, .mask = &first_mask, .embeddings = null },
                .{ .ids = &second, .mask = &second_mask, .embeddings = null },
            };
            var media: [3 * 512]f32 = undefined;
            for (&media, 0..) |*v, i| v.* = @as(f32, @floatFromInt(5 + i / 512)) / 10;
            const source = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&media, &.{ 3, 512 }));
            defer cb.free(source);
            const result = try packResidentMediaRows(a, &cb, &rows, source, &.{ 2, 1 }, 258880, 32);
            defer result.deinit(a, &cb);
            const values = try cb.toFloat32(result.embeddings, a);
            defer a.free(values);
            const expected = [_]f32{ 0.125 * @sqrt(@as(f32, 512)), 0.5, 0.6, 0.125 * @sqrt(@as(f32, 512)), 0.125 * @sqrt(@as(f32, 512)), 0.7, 0.125 * @sqrt(@as(f32, 512)), 0.125 * @sqrt(@as(f32, 512)) };
            try std.testing.expect(result.compact_input);
            try std.testing.expectEqual(@as(usize, 7 * 512), values.len);
            for (expected[0..7], 0..) |value, row| for (values[row * 512 ..][0..512]) |actual| try std.testing.expectApproxEqAbs(value, actual, 1e-6);
            const legacy = try packResidentMediaRowsPolicy(a, &cb, &rows, source, &.{ 2, 1 }, 258880, 32, false);
            defer legacy.deinit(a, &cb);
            const legacy_values = try cb.toFloat32(legacy.embeddings, a);
            defer a.free(legacy_values);
            for (expected, 0..) |value, row| for (legacy_values[row * 512 ..][0..512]) |actual| try std.testing.expectApproxEqAbs(value, actual, 1e-6);
            try std.testing.expectEqualSlices(i64, &.{ 1, 1, 1, 1, 1, 1, 1, 0 }, result.mask);
            var marker = [_]i64{258880};
            var active = [_]i64{1};
            const pure = try packResidentMediaRows(a, &cb, &.{.{ .ids = &marker, .mask = &active, .embeddings = null }}, source, &.{1}, 258880, 32);
            defer pure.deinit(a, &cb);
            const projected = try cb.toFloat32(pure.embeddings, a);
            defer a.free(projected);
            for (projected) |value| try std.testing.expectEqual(@as(f32, 0.5), value);
        }
    };
    try @import("../ops/media_residency_test.zig").onMetal(Case.populate, Case.check);
}

test "embeddinggemma2 media templates require immutable tokenizer generations" {
    try built_architectures.skipUnless(.embedding_gemma2);
    var context: u8 = 0;
    const table: Tokenizer.VTable = undefined;
    var tokenizer = Tokenizer{ .ptr = &context, .vtable = &table };
    try std.testing.expect(mediaTemplateKey(tokenizer, 4, 32, false) == null);
    tokenizer.cache_identity = 42;
    const key = mediaTemplateKey(tokenizer, 4, 32, false).?;
    try std.testing.expectEqual(key, mediaTemplateKey(tokenizer, 4, 32, false).?);
    try std.testing.expect(key != mediaTemplateKey(tokenizer, 5, 32, false).?);
    try std.testing.expect(key != mediaTemplateKey(tokenizer, 4, 64, false).?);
    try std.testing.expect(key != mediaTemplateKey(tokenizer, 4, 32, true).?);
    tokenizer.cache_identity = 43;
    try std.testing.expect(key != mediaTemplateKey(tokenizer, 4, 32, false).?);
}

test "embeddinggemma2 compact cohort policy uses active rows while portable policy bounds padding" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try std.testing.expectEqual(@as(usize, 2), text_admission.cohortCount(&.{ 1024, 7168 }, 4, true));
    try std.testing.expectEqual(@as(usize, 1), text_admission.cohortCount(&.{ 1024, 7168 }, 4, false));
    try std.testing.expectEqual(@as(usize, 3), text_admission.cohortCount(&.{ 32, 1024, 4096, 4096 }, 4, true));
    try std.testing.expectEqual(@as(usize, 1), text_admission.cohortCount(&.{ 8192, 1 }, 4, true));
}

test "embeddinggemma2 Metal direct packed rows exclude NaN padding and preserve original positions" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Case = struct {
        fn run(cb: ComputeBackend, _: ComputeBackend) !void {
            const a = std.testing.allocator;
            var data: [5 * 512]f32 = undefined;
            for (&data, 0..) |*value, i| value.* = @floatFromInt(i / 512 + 1);
            @memset(data[512..1024], std.math.nan(f32));
            @memset(data[1536..2048], std.math.nan(f32));
            const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&data, &.{ 5, 512 }));
            defer cb.free(input);
            const first = try cb.sliceRows2D(a, input, 0, 3, 512);
            defer cb.free(first);
            const second = try cb.sliceRows2D(a, input, 3, 2, 512);
            defer cb.free(second);
            var ids_a = [_]i64{ 1, 2, 3 };
            var mask_a = [_]i64{ 1, 0, 1 };
            var ids_b = [_]i64{ 4, 5 };
            var mask_b = [_]i64{ 0, 1 };
            const rows = [_]PreparedGroup{ .{ .ids = &ids_a, .mask = &mask_a, .embeddings = null, .tensor = first }, .{ .ids = &ids_b, .mask = &mask_b, .embeddings = null, .tensor = second } };
            const packed_rows = try packCompactPreparedRows(a, &cb, &rows);
            defer packed_rows.deinit(a, &cb);
            const values = try cb.toFloat32(packed_rows.embeddings, a);
            defer a.free(values);
            try std.testing.expectEqualSlices(i64, &.{ 1, 0, 1, 0, 1, 0 }, packed_rows.mask);
            try std.testing.expectEqual(@as(usize, 3 * 512), values.len);
            for ([_]f32{ 1, 3, 5 }, 0..) |expected, row| for (values[row * 512 ..][0..512]) |value| try std.testing.expectEqual(expected, value);
        }
    };
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, Case.run);
}

test "embeddinggemma2 image phases free preparation and admit concurrent peers within shared budgets" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    const tensor = @import("../backends/tensor.zig");
    const Mock = struct {
        fn run(_: *anyopaque, _: []const tensor.Tensor, _: std.mem.Allocator) anyerror![]tensor.Tensor {
            return error.Unused;
        }
        fn info(_: *anyopaque) []const tensor.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .metal;
        }
        fn close(_: *anyopaque) void {}
        const vtable = Session.VTable{ .run = run, .inputInfo = info, .outputInfo = info, .backend = backend, .close = close };
    };
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var dummy: u8 = 0;
    const session = Session{ .ptr = &dummy, .vtable = &Mock.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .backend_limit_bytes = 900 * 1024 * 1024, .host_limit_bytes = 1024 * 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false } };
    const a = std.testing.allocator;
    const input: usize = 128;
    const geometry = try projector.embeddingGemma2ImageGeometry(48, 48);
    var pixels = [_]projector.PreparedImage{.{ .allocator = a, .pixels = try a.alloc(f32, geometry.width * geometry.height * 3), .geometry = geometry }};
    defer pixels[0].deinit();
    const retained = input + pixels[0].retainedBytes();
    var host = try session.admitHostPreprocess(retained);
    defer host.deinit();
    const request = try preparedImageRunRequest(.metal, input, retained, &pixels, 512, 512 * 1024 * 1024);
    try std.testing.expectEqual(geometry.tokenCount() + 4, request.sequence);
    try std.testing.expectEqual(@as(usize, 512 * 1024 * 1024), request.workspace_bytes);
    var run = try session.admit(request);
    defer run.deinit();
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, session.admit(request));
    const before = controller.snapshot();
    var lane = StageLane{ .session = session, .gate = null, .waiter = undefined, .cb = undefined, .control = .{}, .permit = &run, .idle_backend = 0 };
    try releaseImagePreparation(&pixels, &host, &run, &lane);
    try std.testing.expectEqual(@as(usize, 0), pixels[0].pixels.len);
    try std.testing.expectEqual(input, run.request.?.pre_admitted_host_bytes);
    try std.testing.expectEqual(before.host_scratch_bytes - (retained - input), controller.snapshot().host_scratch_bytes);
    try retainPreparedPhase(&run, 1, request.sequence);
    try std.testing.expect(controller.snapshot().backend_scratch_bytes < before.backend_scratch_bytes);
    var peer = try session.admit(request);
    peer.deinit();
    run.deinit();
    host.deinit();
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
}

test "embeddinggemma2 Metal raster preparation borrows strided bytes without host allocation" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const bytes: [5 * 63 + 13 * 4]u8 = @splat(31);
    const raster = Raster{ .bytes = &bytes, .width = 13, .height = 6, .stride_bytes = 63 };
    var prepared = try projector.prepareEmbeddingGemma2RasterForBackend(std.testing.failing_allocator, raster, .metal);
    defer prepared.deinit();
    try std.testing.expectEqual(@as(usize, 0), prepared.pixels.len);
    try std.testing.expect(!prepared.source_owned);
    try std.testing.expectEqual(@intFromPtr(bytes[0..].ptr), @intFromPtr(prepared.source.?.data.ptr));
    try std.testing.expectEqual(@as(usize, 63), try prepared.source.?.rowStride());
    try std.testing.expectEqual(@as(usize, 0), prepared.retainedBytes());
    try std.testing.expectEqual(@as(usize, 0), try rasterPreparationBytes(.metal, &.{raster}));
}

test "embeddinggemma2 mixed geometry bucketing preserves sparse source slots and stable order" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var wave = MixedWave{ .session = undefined, .groups = &.{}, .refs = &.{}, .control = .{}, .image = true, .count = 4 };
    const small = try projector.embeddingGemma2ImageGeometry(48, 96);
    const large = try projector.embeddingGemma2ImageGeometry(480, 480);
    for ([_]projector.Geometry{ large, small, large, small }, 0..) |geometry, i| {
        wave.images[i] = .{ .allocator = a, .pixels = &.{}, .geometry = geometry };
    }
    wave.indexes = .{ 0, 2, 3, 1 };
    wave.groupGeometry();
    try std.testing.expectEqualSlices(usize, &.{ 2, 1, 0, 3 }, &wave.indexes);
    try std.testing.expectEqual(small, wave.images[0].geometry);
    try std.testing.expectEqual(small, wave.images[1].geometry);
    try std.testing.expectEqual(large, wave.images[2].geometry);
    try std.testing.expectEqual(large, wave.images[3].geometry);
    wave.image = false;
    wave.groupGeometry();
    try std.testing.expectEqualSlices(usize, &.{ 2, 1, 0, 3 }, &wave.indexes);
}

test "embeddinggemma2 queued video retains preparation without reserving execution scratch" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    const request: @import("../backends/session.zig").RunRequest = .{ .batch = 4, .sequence = 4096, .input_bytes = 32 * 1024 * 1024, .host_preprocess_bytes = 128 * 1024 * 1024, .workspace_bytes = 1536 * 1024 * 1024, .output_bytes = 4096 };
    const queued = queuedVideoRequest(request, 96 * 1024 * 1024);
    try std.testing.expectEqual(request.input_bytes, queued.input_bytes);
    try std.testing.expectEqual(request.host_preprocess_bytes, queued.host_preprocess_bytes);
    try std.testing.expectEqual(@as(?usize, 0), queued.backend_input_bytes);
    try std.testing.expectEqual(@as(usize, 1), queued.sequence);
    const tensor = @import("../backends/tensor.zig");
    const Mock = struct {
        fn run(_: *anyopaque, _: []const tensor.Tensor, _: std.mem.Allocator) anyerror![]tensor.Tensor {
            return error.Unused;
        }
        fn info(_: *anyopaque) []const tensor.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .metal;
        }
        fn close(_: *anyopaque) void {}
    };
    var dummy: u8 = 0;
    var controller = memory.AdmissionController{};
    const session = Session{ .ptr = &dummy, .vtable = &.{ .run = Mock.run, .inputInfo = Mock.info, .outputInfo = Mock.info, .backend = Mock.backend, .close = Mock.close }, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .backend_limit_bytes = 2048 * 1024 * 1024, .host_limit_bytes = 2048 * 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false } };
    var first = try session.admit(queued);
    defer first.deinit();
    var second = try session.admit(queued);
    defer second.deinit();
    var lane = StageLane{ .session = session, .gate = null, .waiter = undefined, .cb = undefined, .control = .{}, .permit = &first, .idle_backend = queued.workspace_bytes, .video_phases = true, .composition_request = request };
    defer if (lane.extra) |*extra| extra.deinit();
    try lane.reserve(null);
    try std.testing.expectEqual(request.workspace_bytes + queued.workspace_bytes, controller.snapshot().backend_scratch_bytes);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, lane.reserve(1860 * 1024 * 1024));
    // A denied replacement leaves both queued owners intact and grants no work.
    try std.testing.expect(lane.extra == null);
    try std.testing.expectEqual(2 * queued.workspace_bytes, controller.snapshot().backend_scratch_bytes);
    try lane.reserve(256 * 1024 * 1024);
    try std.testing.expectEqual(2 * queued.workspace_bytes + 256 * 1024 * 1024, controller.snapshot().backend_scratch_bytes);
    try lane.reserve(0);
    try std.testing.expectEqual(2 * queued.workspace_bytes, controller.snapshot().backend_scratch_bytes);
    // A backbone may be larger than the idle lease; it obtains independent
    // capacity before reducing retained ownership to its exact next phase.
    var backbone = queued;
    backbone.workspace_bytes = 512 * 1024 * 1024;
    try lane.retain(backbone);
    try std.testing.expectEqual(backbone.workspace_bytes + queued.workspace_bytes, controller.snapshot().backend_scratch_bytes);
    if (lane.extra) |*extra| extra.deinit();
    lane.extra = null;
    first.deinit();
    second.deinit();
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
}

test "embeddinggemma2 composition and Metal backbone plans track physical stages" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const request: @import("../backends/session.zig").RunRequest = .{ .batch = 4, .sequence = 8192, .input_bytes = 64 * 1024 * 1024, .host_preprocess_bytes = 512 * 1024 * 1024, .workspace_bytes = 1536 * 1024 * 1024 };
    const composed = try compositionRequest(request, 64 * 1024 * 1024, 8192);
    try std.testing.expectEqual(@as(usize, 112 * 1024 * 1024), composed.workspace_bytes);
    try std.testing.expectEqual(@as(usize, 1), composed.sequence);
    try std.testing.expectEqual(@as(?usize, 0), composed.backend_input_bytes);
    try std.testing.expectEqual(request.input_bytes, composed.input_bytes);
    const encoder_phase = try videoBackboneBounds(true, 4096, 1536 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 1024 * 1024 * 1024), encoder_phase.workspace);
    const full = try videoBackboneBounds(true, 8192, 1536 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 1792 * 1024 * 1024), full.workspace);
    // Conservative portable policy remains unchanged, including its hard cap.
    try std.testing.expectEqual(try executionBounds(true, 4096, 0, 0, 0, 512 * 1024 * 1024), try videoBackboneBounds(false, 4096, 512 * 1024 * 1024));
    try std.testing.expectError(error.EmbeddingInputTooLong, videoBackboneBounds(true, 8193, 0));
}

test "embeddinggemma2 phase supplements reclaim idle caches preserve owners and respect denial constraints" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    const tensor = @import("../backends/tensor.zig");
    const Mode = enum { release, retired, language, busy, cancel, forced, permanent, unrelated };
    const Probe = struct {
        held: ?memory.AdmissionLease = null,
        mode: Mode,
        prepared: bool = false,
        media_calls: usize = 0,
        language_calls: usize = 0,
        cancelled: bool = false,
        fn prepare(self: *@This(), _: Control) !void {
            self.prepared = true;
            if (self.mode == .retired) {
                self.held.?.release();
                self.held = null;
            }
        }
        fn media(self: *@This(), _: Control) !usize {
            std.debug.assert(self.prepared);
            self.media_calls += 1;
            if (self.mode == .busy or self.mode == .language) return 0;
            self.held.?.release();
            self.held = null;
            if (self.mode == .cancel) self.cancelled = true;
            return 4;
        }
        fn language(self: *@This(), _: Control) !usize {
            self.language_calls += 1;
            if (self.mode != .language) return 0;
            self.held.?.release();
            self.held = null;
            return 4;
        }
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.cancelled) return error.Cancelled;
        }
        fn run(_: *anyopaque, _: []const tensor.Tensor, _: std.mem.Allocator) anyerror![]tensor.Tensor {
            return error.UnexpectedModelRun;
        }
        fn info(_: *anyopaque) []const tensor.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .metal;
        }
        fn close(_: *anyopaque) void {}
        const vtable = Session.VTable{ .run = run, .inputInfo = info, .outputInfo = info, .backend = backend, .close = close };
    };
    for ([_]bool{ false, true }) |credit| {
        for (std.enums.values(Mode)) |mode| {
            var controller = memory.AdmissionController{};
            defer controller.deinit();
            const limits = memory.Limits{ .backend_limit_bytes = if (mode == .unrelated) 16 else 10, .scratch_limit_bytes = if (mode == .unrelated) 6 else 0 };
            var probe = Probe{ .mode = mode };
            probe.held = try controller.tryAcquire(.gpu, limits, .{ .backend_weight_bytes = 4 }, false);
            defer if (probe.held) |*held| held.release();

            const session = Session{ .ptr = &probe, .vtable = &Probe.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = limits, .static_workspace_bytes = 0, .check_live_memory = false } };
            var peer = try session.admit(.{ .workspace_bytes = 2, .output_bytes = 0 });
            defer peer.deinit();
            var base = try session.admit(.{ .workspace_bytes = 2, .output_bytes = 0 });
            defer base.deinit();
            const original = base.lease.?.amounts;
            if (mode == .forced) controller.configureForcedRunDenialsForTesting(1);
            const target = memory.AdmissionAmounts{ .backend_scratch_bytes = if (mode == .permanent) 20 else if (credit) 8 else 6 };
            const control = Control{ .ptr = &probe, .check_fn = Probe.check };
            switch (mode) {
                .release, .retired, .language => {
                    var extra = try admitSupplementReclaimingCaches(session, &base, if (credit) &peer else null, target, control, &probe, Probe.prepare, Probe.media, Probe.language);
                    try std.testing.expectEqual(@as(usize, 8), controller.snapshot().backend_scratch_bytes);
                    try std.testing.expectEqual(original, base.lease.?.amounts);
                    extra.deinit();
                },
                .cancel => try std.testing.expectError(error.Cancelled, admitSupplementReclaimingCaches(session, &base, if (credit) &peer else null, target, control, &probe, Probe.prepare, Probe.media, Probe.language)),
                .permanent => try std.testing.expectError(error.ResourceLimitExceeded, admitSupplementReclaimingCaches(session, &base, if (credit) &peer else null, target, control, &probe, Probe.prepare, Probe.media, Probe.language)),
                else => try std.testing.expectError(error.ResourceTemporarilyUnavailable, admitSupplementReclaimingCaches(session, &base, if (credit) &peer else null, target, control, &probe, Probe.prepare, Probe.media, Probe.language)),
            }
            try std.testing.expectEqual(mode == .release or mode == .retired or mode == .language or mode == .busy or mode == .cancel, probe.prepared);
            if (mode == .retired) try std.testing.expectEqual(@as(usize, 0), probe.media_calls + probe.language_calls);
            try std.testing.expectEqual(original, base.lease.?.amounts);
            try std.testing.expectEqual(@as(usize, 2), peer.lease.?.amounts.backend_scratch_bytes);
        }
    }
}

/// Opt-in checkpoint qualification: a warmed optional cache must yield to a
/// phase supplement while the FIFO turn and independent input remain owned.
pub fn qualifyVideoPhaseReclaim(a: std.mem.Allocator, source_session: Session, lock: ?*std.atomic.Mutex, control: Control) !void {
    if (source_session.backend() != .metal) return error.SkipZigTest;
    var session = source_session;
    var admission = session.run_admission orelse return error.ExpectedRunAdmission;
    const before = admission.controller.snapshotBackend(.gpu);
    admission.limits.backend_limit_bytes = before.backendTotalBytes() + 64 * 1024 * 1024;
    session.run_admission = admission;
    var base = try session.admit(.{ .workspace_bytes = 64 * 1024 * 1024, .workspace_planned = true, .backend_input_bytes = 0, .output_bytes = 0 });
    defer base.deinit();
    var wrong_cleanup = try @import("../execution/cleanup_owner.zig").Owner.beginResident(session);
    defer wrong_cleanup.finishAfterUnlock();
    var waiter = Scheduler.Waiter{};
    var timing = StageLane.Counters{};
    var lane = StageLane{ .session = session, .gate = lock, .waiter = &waiter, .cb = undefined, .control = control, .permit = &base, .idle_backend = 64 * 1024 * 1024, .video_phases = true, .timings = &timing };
    defer lane.deinit();
    try lane.prepareBeforeExecution();
    try lane.enterInitial(a, control);
    const managed = &lane.managed.?;
    const cb = &managed.backend;
    const actual_operation = cb.operationToken() orelse return error.MissingActualStageOperation;
    var actual_b = (try actual_operation.retainCleanupEpoch()) orelse return error.MissingActualStageCleanupEpoch;
    defer actual_b.release();
    try std.testing.expect(actual_b.record == lane.epoch().?.record and actual_b.nonce == lane.epoch().?.nonce);
    try std.testing.expectError(error.BackendOperationCleanupChanged, @import("../ops/metal_compute.zig").MetalCompute.embeddingStageLeaseWithCleanup(cb, false, .{ .boundary = wrong_cleanup.epoch(), .operation = actual_operation }));

    const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 1, 4 }));
    defer cb.free(input);
    try lane.reserve(1024 * 1024);
    try std.testing.expect(timing.phase_reclaim_attempts > 0);
    try std.testing.expect(!lane.phase_provider_suspended);
    const values = try cb.toFloat32(input, a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, values);
    try std.testing.expect(admission.controller.snapshotBackend(.gpu).backendTotalBytes() <= admission.limits.backend_limit_bytes);
    // A real scoped supplement cannot refund under the resumed provider. Ended
    // tickets remain funded until the next actual fenced handoff.
    try lane.reserve(0);
    const desired = @import("../runtime/tier/memory.zig").AdmissionAmounts{ .backend_scratch_bytes = base.lease.?.amounts.backend_scratch_bytes + 4096 };
    var scoped = try lane.admitPhaseScoped(desired, lane.credit());
    defer scoped.deinit();
    try std.testing.expectEqual(@as(usize, 4096), scoped.owned.?.lease.?.amounts.backend_scratch_bytes);
    scoped.deinit();
    try std.testing.expect(lane.pending_phases[0] != null);
    try lane.reserve(0);
    try std.testing.expect(lane.pending_phases[0] == null and lane.pending_phases[1] == null);
    const after_handoff = try cb.toFloat32(input, a);
    defer a.free(after_handoff);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, after_handoff);

    std.debug.print("embeddinggemma2 video_phase_reclaim warmed_cache=true retained_input_parity=true attempts={d}\n", .{timing.phase_reclaim_attempts});
}

const PhaseTestSession = struct {
    fn run(_: *anyopaque, _: []const @import("../backends/tensor.zig").Tensor, _: std.mem.Allocator) anyerror![]@import("../backends/tensor.zig").Tensor {
        return error.UnexpectedModelRun;
    }
    fn info(_: *anyopaque) []const @import("../backends/tensor.zig").TensorInfo {
        return &.{};
    }
    fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
        return .metal;
    }
    fn close(_: *anyopaque) void {}
    const vtable = Session.VTable{ .run = run, .inputInfo = info, .outputInfo = info, .backend = backend, .close = close };
};

test "embeddinggemma2 compact phase preserves explicit and conservative workspace policies" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    for ([_]bool{ false, true }) |planned| {
        var controller = memory.AdmissionController{};
        defer controller.deinit();
        var dummy: u8 = 0;
        const session = Session{ .ptr = &dummy, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .backend_limit_bytes = 600 * 1024 * 1024 }, .static_workspace_bytes = 512 * 1024 * 1024, .check_live_memory = false } };
        var permit = try session.admit(.{ .batch = 1, .sequence = 4, .backend_input_bytes = 4 * 512 * 4, .host_preprocess_bytes = 128 * 1024 * 1024, .workspace_bytes = 320 * 1024 * 1024, .workspace_planned = planned, .output_bytes = 768 * 4 });
        defer permit.deinit();
        try retainPackedPhase(&permit, 1, .{ .embeddings = undefined, .mask = @constCast(&[_]i64{ 1, 1, 1, 1 }), .sequence = 4, .compact_input = true });
        try std.testing.expectEqual(planned, permit.request.?.workspace_planned);
        const scratch = permit.lease.?.amounts.backend_scratch_bytes;
        if (planned) try std.testing.expect(scratch < 320 * 1024 * 1024) else try std.testing.expectEqual(@as(usize, 512 * 1024 * 1024), scratch);
    }
}

test "embeddinggemma2 live cohort admission shrinks prepared rows and preserves independent owners" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    const Probe = struct {
        attempts: [4]usize = @splat(0),
        fn request(self: *@This(), count: usize) !@import("../backends/session.zig").RunRequest {
            self.attempts[count - 1] += 1;
            return .{ .workspace_bytes = (256 + count * 64) * 1024 * 1024, .workspace_planned = true, .backend_input_bytes = 0, .output_bytes = 0 };
        }
        fn cancel(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var dummy: u8 = 0;
    const limits = memory.Limits{ .backend_limit_bytes = 700 * 1024 * 1024 };
    const session = Session{ .ptr = &dummy, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = limits, .static_workspace_bytes = 0, .check_live_memory = false } };
    var base = try session.admit(.{ .workspace_bytes = 32 * 1024 * 1024, .workspace_planned = true, .backend_input_bytes = 0, .output_bytes = 0 });
    defer base.deinit();
    var peer = try controller.tryAcquire(.gpu, limits, .{ .backend_scratch_bytes = 256 * 1024 * 1024 }, false);
    defer peer.release();
    const original = base.lease.?.amounts;
    var lane = StageLane{ .session = session, .gate = null, .waiter = undefined, .cb = undefined, .control = .{}, .permit = &base, .idle_backend = 0 };
    var probe = Probe{};
    var first = try lane.admitReady(4, &probe, Probe.request);
    try std.testing.expectEqual(@as(usize, 2), first.count);
    try std.testing.expectEqualSlices(usize, &.{ 0, 1, 1, 1 }, &probe.attempts);
    try std.testing.expectEqual(@as(usize, 640 * 1024 * 1024), controller.snapshot().backend_scratch_bytes);
    try std.testing.expectEqual(original, base.lease.?.amounts);
    first.permit.deinit();
    peer.release();
    var second = try lane.admitReady(2, &probe, Probe.request);
    defer second.permit.deinit();
    try std.testing.expectEqual(@as(usize, 2), second.count);
    try std.testing.expectEqual(original, base.lease.?.amounts);
    lane.control = .{ .check_fn = Probe.cancel };
    try std.testing.expectError(error.Cancelled, lane.admitReady(4, &probe, Probe.request));
    try std.testing.expectEqualSlices(usize, &.{ 0, 2, 1, 1 }, &probe.attempts);
}

test "embeddinggemma2 late pressure preserves completed group values and prior indexed errors" {
    try built_architectures.skipUnless(.embedding_gemma2);
    var first: [1]f32 = .{0.25};
    var second: [1]f32 = .{0.5};
    var vectors = [_][]f32{ &first, &.{}, &second, &.{} };
    var errors = [_]?anyerror{ null, null, null, error.InvalidInputShape };
    preserveCompletedGroups(&vectors, &errors, &.{ 0, 1, 2, 3 }, error.ResourceTemporarilyUnavailable);
    try std.testing.expectEqualSlices(?anyerror, &.{ null, error.ResourceTemporarilyUnavailable, null, error.InvalidInputShape }, &errors);
    try std.testing.expectEqual(@intFromPtr(&first), @intFromPtr(vectors[0].ptr));
    try std.testing.expectEqual(@intFromPtr(&second), @intFromPtr(vectors[2].ptr));
}

test "embeddinggemma2 mixed header bounds scale images and audio without maximum context reservations" {
    try built_architectures.skipUnless(.embedding_gemma2);
    var dummy: u8 = 0;
    const session = Session{ .ptr = &dummy, .vtable = &PhaseTestSession.vtable };
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = std.testing.failing_allocator, .limit = 512 * 1024 * 1024 };
    const cfg = encoder.Config{ .vision = true, .audio = true };
    const bytes: [48 * 48 * 4]u8 = @splat(127);
    const raster = Raster{ .bytes = &bytes, .width = 48, .height = 48, .stride_bytes = 48 * 4 };
    const samples: [16000]f32 = @splat(0);
    const group = Group{ .content = &.{ .{ .text = "describe" }, .{ .raster = raster }, .{ .pcm = .{ .samples = &samples, .sample_rate = 16000 } } } };
    const inspected = try inspectGroup(&bounded, session, cfg, group, .{}, .{});
    try std.testing.expect(inspected.bounds.sequence < 512);
    try std.testing.expect(inspected.bounds.host < 192 * 1024 * 1024);
    try std.testing.expectEqual(bytes.len + samples.len * 4 + 8, inspected.input_bytes);
    for ([_]Options{ .{ .resident_images = false }, .{ .resident_audio = false }, .{ .prepare_ahead = false } }) |legacy_options| {
        const legacy = try inspectGroup(&bounded, session, cfg, group, legacy_options, .{});
        try std.testing.expectEqual(@as(usize, 8192), legacy.bounds.sequence);
        try std.testing.expectEqual(@as(usize, 512 * 1024 * 1024), legacy.bounds.host);
    }
    const a = std.testing.allocator;
    const wav = try @import("audio.zig").wav.encodeInterleaved(a, &samples, 1, .{ .audio_format = 3, .sample_rate = 16000, .bits_per_sample = 32 });
    defer a.free(wav);
    const encoded = try inspectGroup(&bounded, session, cfg, .{ .content = &.{.{ .audio = .{ .bytes = wav } }} }, .{}, .{});
    try std.testing.expect(encoded.bounds.sequence < 512);
    try std.testing.expect(encoded.bounds.host < 320 * 1024 * 1024);
    try std.testing.expect(encoded.bounds.host >= @import("audio.zig").default_decode_working_bytes);
}

test "embeddinggemma2 nonvideo Metal fallback admits larger actual backbone without losing peer credit" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var dummy: u8 = 0;
    const session = Session{ .ptr = &dummy, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .backend_limit_bytes = 2048 * 1024 * 1024 }, .static_workspace_bytes = 768 * 1024 * 1024, .check_live_memory = false } };
    var base = try session.admit(.{ .batch = 1, .sequence = 8192, .workspace_bytes = 768 * 1024 * 1024, .host_preprocess_bytes = 512 * 1024 * 1024, .output_bytes = 512 });
    defer base.deinit();
    var peer = try session.admit(.{ .batch = 1, .sequence = 1, .workspace_planned = true, .workspace_bytes = 64 * 1024 * 1024, .output_bytes = 0 });
    defer peer.deinit();
    const peer_before = peer.lease.?.amounts;
    const phase = try videoBackboneBounds(true, 6000, 0);
    var lane = StageLane{ .session = session, .gate = null, .waiter = undefined, .cb = undefined, .control = .{}, .permit = &base, .idle_backend = 0, .video_phases = false };
    defer if (lane.extra) |*extra| extra.deinit();
    try lane.retain(.{ .batch = 1, .sequence = 6000, .backend_input_bytes = 6000 * 512 * 4, .workspace_planned = true, .workspace_bytes = phase.workspace, .host_preprocess_bytes = 128 * 1024 * 1024, .output_bytes = 512 });
    try std.testing.expectEqual(peer_before, peer.lease.?.amounts);
    try std.testing.expectEqual(phase.workspace + peer_before.backend_scratch_bytes, controller.snapshot().backend_scratch_bytes);
    try std.testing.expect(lane.extra != null);
}

test "embeddinggemma2 ahead preparation is charged once under a tight shared device limit" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .host_limit_bytes = 512 * 1024 * 1024, .backend_limit_bytes = 320 * 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false } };
    var ahead: VideoAhead = undefined;
    ahead.plan = .{ .pictures = 32, .sequence_tokens = 3000, .commands = 17, .device_preparation_bytes = 12 * 1024 * 1024 };
    const device = try ahead.plan.deviceBytes();
    var owner = try session.admitRetainedMedia(32 * 1024 * 1024, device);
    defer owner.deinit();
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = a, .limit = 512 * 1024 * 1024 };
    const group = Group{ .content = &.{.{ .sampled_video = .{ .sampling = .reference } }} };
    const view = try inspectGroup(&bounded, session, .{ .vision = true }, group, .{ .video_ahead = &ahead }, .{});
    try std.testing.expectEqual(@as(usize, 0), view.device_bytes);
    try std.testing.expectEqual(@as(u64, 0), view.commands);
    try std.testing.expect(view.bounds.host < 256 * 1024 * 1024);
    const idle = view.device_bytes + view.bounds.sequence * 512 * 4 + 64 * 1024 * 1024;
    var consumer = try session.admit(queuedVideoRequest(.{ .batch = 1, .sequence = view.bounds.sequence, .host_preprocess_bytes = view.bounds.host, .workspace_bytes = view.bounds.workspace, .output_bytes = 768 * 4 }, idle));
    defer consumer.deinit();
    try std.testing.expectEqual(device + idle, controller.snapshot().backend_scratch_bytes);
}

test "embeddinggemma2 inspection host lease transfers before preflight ends and is credited once" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .host_limit_bytes = 128 * 1024 * 1024, .backend_limit_bytes = 128 * 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false } };
    var preflight = try session.admitHostPreprocess(64 * 1024 * 1024);
    defer preflight.deinit();
    var scope = @import("embedding_gemma2_video.zig").InspectionScope{ .allocator = a, .limit = 64 * 1024 * 1024 };
    defer scope.deinit();
    _ = try @import("embedding_gemma2_video.zig").inspectConfiguredPlan(a, @embedFile("../testdata/video/mjpeg.mov"), null, .{}, .{ .inspection_scope = &scope }, true);
    const retained = scope.retainedBytes();
    try scope.retainPreflight(&preflight);
    try std.testing.expectEqual(retained, controller.snapshot().host_scratch_bytes);
    preflight.deinit();
    try std.testing.expectEqual(retained, controller.snapshot().host_scratch_bytes);
    var consumer = try session.admit(.{ .input_bytes = 0, .host_preprocess_bytes = retained + 8 * 1024 * 1024, .pre_admitted_host_bytes = retained, .backend_input_bytes = 0, .workspace_planned = true, .workspace_bytes = 1, .output_bytes = 0 });
    defer consumer.deinit();
    try std.testing.expectEqual(retained + 8 * 1024 * 1024, controller.snapshot().host_scratch_bytes);
    scope.deinit();
    try std.testing.expectEqual(@as(usize, 8 * 1024 * 1024), controller.snapshot().host_scratch_bytes);
}

test "embeddinggemma2 host preflight reclaims shared caches without reserving model compute or bypassing denial" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    const Probe = struct {
        held: ?memory.AdmissionLease = null,
        calls: usize = 0,
        cancel: bool = false,
        cancelled: bool = false,
        busy: bool = false,
        fn reclaim(self: *@This(), _: Control) !usize {
            self.calls += 1;
            if (self.busy) return 0;
            self.held.?.release();
            self.held = null;
            self.cancelled = self.cancel;
            return 4;
        }
        fn language(_: *@This(), _: Control) !usize {
            return 0;
        }
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.cancelled) return error.Cancelled;
        }
    };
    const Mode = enum { release, cancel, busy, forced, permanent };
    for (std.enums.values(Mode)) |mode| {
        var controller = memory.AdmissionController{ .shared_limits = .{ .unified_limit_bytes = 8 } };
        defer controller.deinit();
        const limits = memory.Limits{ .host_limit_bytes = 16, .backend_limit_bytes = 16, .combined_limit_bytes = 8 };
        var probe = Probe{ .cancel = mode == .cancel, .busy = mode == .busy };
        probe.held = try controller.tryAcquire(.gpu, limits, .{ .backend_weight_bytes = 4 }, false);
        defer if (probe.held) |*held| held.release();
        if (mode == .forced) controller.configureForcedRunDenialsForTesting(1);
        const session = Session{ .ptr = &probe, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = limits, .static_workspace_bytes = 64, .check_live_memory = false } };
        const control = Control{ .ptr = &probe, .check_fn = Probe.check };
        const bytes: usize = if (mode == .permanent) 9 else 6;
        const result = admitReclaimingResources(true, session, bytes, control, &probe, Probe.reclaim, Probe.language);
        if (mode == .release) {
            var permit = try result;
            defer permit.deinit();
            try std.testing.expectEqual(@as(usize, 6), controller.snapshot().host_scratch_bytes);
            try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
            try permit.retainHostBytes(3);
            try std.testing.expectEqual(@as(usize, 3), controller.snapshot().host_scratch_bytes);
        } else {
            try std.testing.expectError(switch (mode) {
                .cancel => error.Cancelled,
                .permanent => error.ResourceLimitExceeded,
                else => error.ResourceTemporarilyUnavailable,
            }, result);
            try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_scratch_bytes);
        }
        try std.testing.expectEqual(@as(usize, if (mode == .forced or mode == .permanent) 0 else 1), probe.calls);
    }
}

test "embeddinggemma2 live snapshot admits actual retained bytes and returns slack before model execution" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const media = @import("antfly_media");
    const coordinator_mod = @import("antfly_video").live_coordinator;
    const memory = @import("../runtime/tier/memory.zig");
    const bytes = @embedFile("../testdata/video/live-fragmented.mp4");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var marker: u8 = 0;
    const limits = memory.Limits{ .host_limit_bytes = 4 * 1024 * 1024, .combined_limit_bytes = 4 * 1024 * 1024 };
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = limits, .static_workspace_bytes = 0, .check_live_memory = false } };
    var ingest = try media.live_mp4.Ingest.init(a, "live-sized-snapshot", bytes[0..797], .{});
    defer ingest.deinit();
    try ingest.push(bytes[797..20811]);
    var unit: ?media.live_mp4.Segment = try ingest.finishSegment();
    defer if (unit) |*owner| owner.deinit();
    var coordinator = try coordinator_mod.Coordinator.init(a, .{ .duration_ns = std.time.ns_per_s });
    defer coordinator.deinit();
    try coordinator.append(&unit);
    try std.testing.expect(try coordinator.ready());
    const owner = try LiveAllocation.create(a, session, .{});
    var prepared = (try coordinator.prepareAlloc(owner.allocator())).?;
    const before = controller.snapshot().host_scratch_bytes;
    try owner.trim();
    const retained = controller.snapshot().host_scratch_bytes;
    try std.testing.expect(retained < before);
    try std.testing.expect(retained >= owner.bounded.live + @sizeOf(LiveAllocation));
    try std.testing.expect(retained < 128 * 1024);
    // A peer uses all returned scratch while the real packet snapshot remains
    // readable. The reservation remains exact through output retry retention.
    var peer = try controller.tryAcquire(.gpu, limits, .{ .host_scratch_bytes = limits.host_limit_bytes - retained }, false);
    var packet = try prepared.window.reader.readPacket(0);
    try std.testing.expect(packet.bytes.len > 0);
    packet.deinit();
    peer.release();
    const vector = try owner.allocator().alloc(f32, 768);
    try owner.trim();
    try std.testing.expect(controller.snapshot().host_scratch_bytes >= retained + vector.len * 4);
    owner.allocator().free(vector);
    prepared.deinit();
    try owner.trim();
    try std.testing.expectEqual(@as(usize, @sizeOf(LiveAllocation)), controller.snapshot().host_scratch_bytes);
    owner.deinit();
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_scratch_bytes);
}

test "embeddinggemma2 live adaptive admission preserves cancellation and hard ceilings" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Gate = struct {
        canceled: bool = false,
        fn check(raw: ?*anyopaque) !void {
            if (@as(*@This(), @ptrCast(@alignCast(raw.?))).canceled) return error.Cancelled;
        }
    };
    var gate = Gate{};
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{}, .static_workspace_bytes = 0, .check_live_memory = false } };
    const owner = try LiveAllocation.create(std.testing.allocator, session, .{ .ptr = &gate, .check_fn = Gate.check });
    defer owner.deinit();
    gate.canceled = true;
    const failure = owner.allocator().alloc(u8, 1024);
    try std.testing.expectError(error.OutOfMemory, failure);
    try std.testing.expectEqual(error.Cancelled, owner.failure(error.OutOfMemory));
    try std.testing.expectEqual(@as(usize, 0), owner.bounded.live);
    gate.canceled = false;
    owner.bounded.limit = 1;
    try std.testing.expectError(error.OutOfMemory, owner.allocator().alloc(u8, 2));
    // A local ceiling denial must not reuse a previous admission error.
    try std.testing.expectEqual(error.MemoryBudgetExceeded, owner.failure(error.OutOfMemory));
}

test "embeddinggemma2 live retry windows never retain storage in a caller output arena" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const media = @import("antfly_media");
    const coordinator_mod = @import("antfly_video").live_coordinator;
    const memory = @import("../runtime/tier/memory.zig");
    const bytes = @embedFile("../testdata/video/live-fragmented.mp4");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .host_limit_bytes = 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false } };
    var ingest = try media.live_mp4.Ingest.init(a, "arena-independent-window", bytes[0..797], .{});
    defer ingest.deinit();
    try ingest.push(bytes[797..20811]);
    var unit: ?media.live_mp4.Segment = try ingest.finishSegment();
    defer if (unit) |*owner| owner.deinit();
    var coordinator = try coordinator_mod.Coordinator.init(a, .{ .duration_ns = 1 });
    defer coordinator.deinit();
    try coordinator.append(&unit);
    // An interval between picture timestamps prepares a real owned snapshot
    // without invoking the model. Delivery still retains it until acknowledged.
    coordinator.start_ns = 1;
    const Consumer = struct {
        fn accept(_: *anyopaque, delivery: *LiveStreamDelivery) !void {
            try std.testing.expect(delivery.value.result == null);
            return error.ConsumerFailure;
        }
    };
    const Reader = struct {
        const Progress = struct { resource_complete: bool };
        pub fn streamNext(_: *@This(), _: anytype, _: anytype) !?Progress {
            return error.UnexpectedHttpRead;
        }
        pub fn ended(_: *@This()) bool {
            return false;
        }
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var stream = try LiveStream.init(arena.allocator(), session, undefined, &coordinator, null, .{}, null, .{}, null);
    const capacity = arena.queryCapacity();
    var reader = Reader{};
    try std.testing.expectError(error.ConsumerFailure, stream.process(&reader, &marker, Consumer.accept));
    try std.testing.expectEqual(capacity, arena.queryCapacity());
    try std.testing.expect(controller.snapshot().host_scratch_bytes < 128 * 1024);
    stream.deinit();
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_scratch_bytes);
}

test "embeddinggemma2 live decoder retains immutable references across growing windows and resets on eviction" {
    try built_architectures.skipUnless(.embedding_gemma2);
    inline for (.{ "closed.mp4", "h264-two-pps.mp4" }) |fixture| try checkLiveDecoderReuse(@embedFile("../testdata/video/" ++ fixture));
}
fn checkLiveDecoderReuse(bytes: []const u8) !void {
    const a = std.testing.allocator;
    const media = @import("antfly_media");
    const video = @import("antfly_video");
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .host_limit_bytes = 512 * 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false } };
    const snapshot = try media.stream.Snapshot.copy(a, "live-decoder", &.{bytes}, .{});
    var segment = media.live_mp4.Segment{ .backing = snapshot, .reader = try media.mp4.Reader.init(a, &snapshot.input, .{}), .ordinal = 0, .epoch = 0, .identity = try a.dupe(u8, "live-decoder"), .identity_reservation = .{} };
    var segment_live = true;
    defer if (segment_live) segment.deinit();
    var prepared = video.live_coordinator.Prepared{ .window = try video.live_windows.join(a, "live-decoder-view", &.{segment}, .{}), .policy = .{}, .ordinal = 0, .source_start_ns = 0, .source_end_ns = 1, .has_pictures = true };
    var prepared_live = true;
    defer if (prepared_live) prepared.deinit();
    segment.deinit();
    segment_live = false;
    const owner = try LiveDecoder.create(session, .{});
    var owner_live = true;
    defer if (owner_live) owner.deinit();
    const packets = prepared.window.reader.packets;
    const half = @max(@as(usize, 1), packets.len / 2);
    prepared.window.reader.packets = packets[0..half];
    const first = owner.bind(&prepared) catch |err| {
        prepared.window.reader.packets = packets;
        return err;
    };
    prepared.window.reader.packets = packets;
    const registry = first.parameter_sets;
    try std.testing.expectEqual(owner.reader.track.requiresAvcRegistry(), registry != null);
    const Capture = struct {
        digest: [32]u8 = undefined,
        fn accept(raw: *anyopaque, _: usize, frame: *const video.h264.Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.crypto.hash.sha2.Sha256.hash(frame.nv12, &self.digest, .{});
        }
    };
    var capture = Capture{};
    try std.testing.expect(try first.decodeControlled(&.{0}, 0, &capture, Capture.accept, .{}));
    const initial = first.decoded_packets;
    const second = try owner.bind(&prepared);
    try std.testing.expectEqual(registry, second.parameter_sets);
    const last: usize = 1;
    try std.testing.expect(try second.decodeControlled(&.{last}, 0, &capture, Capture.accept, .{}));
    var expected = Capture{};
    const replay = try video.h264.decodeSelected(a, &prepared.window.reader, &.{last}, .{}, &expected, Capture.accept);
    try std.testing.expectEqualSlices(u8, &expected.digest, &capture.digest);
    try std.testing.expectEqual(@as(usize, 1), second.reused_windows);
    try std.testing.expect(second.decoded_packets - initial <= replay.decoded_packets);
    try std.testing.expect(second.decoded_packets <= packets.len);
    prepared.packet_base = 1;
    _ = try owner.bind(&prepared);
    try std.testing.expect(owner.continuation.decoder == null);
    prepared.deinit();
    prepared_live = false;
    // The retained reader remains valid after the delivered window is freed.
    var held = try owner.reader.readPacket(0);
    try std.testing.expect(held.bytes.len != 0);
    held.deinit();
    owner.deinit();
    owner_live = false;
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_scratch_bytes);
}

test "embeddinggemma2 segmented composition scatters wrappers and variable frame rows without concatenation" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Fixture = struct {
        fn check(cb: ComputeBackend, _: ComputeBackend) !void {
            const a = std.testing.allocator;
            var wrappers: [2 * 512]f32 = undefined;
            @memset(wrappers[0..512], 0.5);
            @memset(wrappers[512..], -0.5);
            const text = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&wrappers, &.{ 2, 512 }));
            defer cb.free(text);
            const first: [2 * 512]f32 = @splat(0.25);
            const second: [512]f32 = @splat(0.75);
            const left = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&first, &.{ 2, 512 }));
            defer cb.free(left);
            const right = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&second, &.{ 1, 512 }));
            defer cb.free(right);
            const media = [_]SoftTokens{ .{ .id = 258884, .tokens = 2, .embeddings = &.{}, .tensor = left }, .{ .id = 258884, .tokens = 1, .embeddings = &.{}, .tensor = right }, .{ .id = 258884, .tokens = 2, .embeddings = &.{}, .tensor = left } };
            const map = [_]i32{ 0, -1, -2, 1, -3, -4, -5 };
            const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
            const result = try composeSegmentedMedia(a, &cb, text, &map, &media);
            defer cb.free(result);
            try before.expectUnchanged(cb);
            const actual = try cb.toFloat32(result, a);
            defer a.free(actual);
            for ([_]f32{ 0.5, 0.25, 0.25, -0.5, 0.75, 0.25, 0.25 }, 0..) |value, row| for (actual[row * 512 ..][0..512]) |got| try std.testing.expectEqual(value, got);
        }
    };
    const tests = @import("../ops/media_residency_test.zig");
    try tests.onNative(tests.noWeights, Fixture.check);
    try tests.onMetal(tests.noWeights, Fixture.check);
}

test "embeddinggemma2 persistent composition packs completion order without copying rows" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Fixture = struct {
        fn check(cb: ComputeBackend, _: ComputeBackend) !void {
            const a = std.testing.allocator;
            var owner = VideoComposition{ .tensor = (try cb.allocUninitF32Shape(&.{ 12, 512 })).?, .capacity = 12 };
            defer cb.free(owner.tensor);
            var values: [2 * 512]f32 = undefined;
            @memset(values[0..512], 0.5);
            @memset(values[512..], -0.5);
            const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&values, &.{ 2, 512 }));
            defer cb.free(input);
            const media = [_]SoftTokens{.{ .id = 258884, .tokens = 2, .embeddings = &.{}, .tensor = input }};
            const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
            // Original row 1 finishes before row 0, with a duplicated frame.
            try scatterSegmentedMedia(a, &cb, input, &.{ 0, -1, -2 }, &media, try owner.target(3));
            owner.used += 3;
            owner.order[0] = 1;
            try scatterSegmentedMedia(a, &cb, input, &.{1}, &.{}, try owner.target(1));
            owner.used += 1;
            owner.order[1] = 0;
            owner.count = 2;
            var short_ids = [_]i64{1};
            var short_mask = [_]i64{1};
            var long_ids = [_]i64{ 1, 258884, 258884 };
            var long_mask = [_]i64{ 1, 1, 1 };
            const rows = [_]PreparedGroup{ .{ .ids = &short_ids, .mask = &short_mask, .embeddings = null }, .{ .ids = &long_ids, .mask = &long_mask, .embeddings = null } };
            const inputs = try owner.pack(a, &cb, &rows);
            defer inputs.deinit(a, &cb);
            try before.expectUnchanged(cb);
            try std.testing.expect(inputs.compact_input);
            try std.testing.expectEqualSlices(i64, &.{ 1, 1, 1, 1, 0, 0 }, inputs.mask);
            try std.testing.expectEqual(@as(usize, 1), owner.physicalRow(0));
            try std.testing.expectEqual(@as(usize, 0), owner.physicalRow(1));
            try std.testing.expectError(error.MemoryBudgetExceeded, owner.target(9));
            const actual = try cb.toFloat32(inputs.embeddings, a);
            defer a.free(actual);
            try std.testing.expectEqual(@as(usize, 4 * 512), actual.len);
            for ([_]f32{ 0.5, 0.5, -0.5, -0.5 }, 0..) |expected, row| for (actual[row * 512 ..][0..512]) |value| try std.testing.expectEqual(expected, value);
        }
    };
    const tests = @import("../ops/media_residency_test.zig");
    try tests.onNative(tests.noWeights, Fixture.check);
    try tests.onMetal(tests.noWeights, Fixture.check);
}

test "embeddinggemma2 video ready stage stays warm alone and hands off to a queued peer" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    var scheduler = Scheduler{};
    var gate: std.atomic.Mutex = .unlocked;
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .execution_gate = &gate, .cohort_scheduler = &scheduler };
    const Fake = struct {
        fn kind(_: *anyopaque) @import("../ops/ops.zig").BackendKind {
            return .native;
        }
    };
    var vtable: ComputeBackend.VTable = undefined;
    vtable.backendKind = Fake.kind;
    var cb = ComputeBackend{ .ptr = &marker, .vtable = &vtable };
    var permit = RunPermit{ .session = session, .lease = null, .request = .{ .batch = 1, .sequence = 1, .workspace_bytes = 0, .output_bytes = 0 } };
    var waiter = Scheduler.Waiter{};
    try scheduler.enter(&waiter, &gate, .{});
    var timings = StageLane.Counters{};
    var lane = StageLane{ .session = session, .gate = &gate, .waiter = &waiter, .cb = &cb, .control = .{ .io = std.testing.io }, .permit = &permit, .idle_backend = 0, .timings = &timings };
    try StageLane.yieldReady(&lane);
    try StageLane.yieldReady(&lane);
    try std.testing.expectEqual(@as(usize, 0), timings.stage_yields);
    try std.testing.expectEqual(@as(usize, 0), timings.stage_acquisitions);
    try std.testing.expect(waiter.acquired);
    const Peer = struct {
        session: Session,
        gate: *std.atomic.Mutex,
        canceled: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),
        fn cancel(raw: ?*anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return self.canceled.load(.acquire);
        }
        fn run(self: *@This()) void {
            var next = Scheduler.Waiter{};
            self.session.enterExecutionCohort(self.gate, .{ .io = std.testing.io, .cancellation = .{ .ptr = self, .is_cancelled_fn = cancel } }, &next) catch return;
            defer Scheduler.leave(&next);
            self.done.store(true, .release);
        }
    };
    var peer = Peer{ .session = session, .gate = &gate };
    const thread = try std.Thread.spawn(.{}, Peer.run, .{&peer});
    defer {
        peer.canceled.store(true, .release);
        Scheduler.leave(&waiter);
        thread.join();
    }
    var polls: usize = 0;
    while (!Scheduler.hasPeer(&waiter) and polls < 2000) : (polls += 1) try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
    try std.testing.expect(Scheduler.hasPeer(&waiter));
    try StageLane.yieldReady(&lane);
    try std.testing.expect(peer.done.load(.acquire));
    try std.testing.expect(waiter.acquired);
    try std.testing.expectEqual(@as(usize, 1), timings.stage_yields);
    try std.testing.expectEqual(@as(usize, 1), timings.stage_acquisitions);
    try StageLane.yieldReady(&lane);
    try std.testing.expectEqual(@as(usize, 1), timings.stage_yields);
}

test "embeddinggemma2 CUDA original grouped Stage output escrow preserves instructions projections later B and source death" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const model_path = platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_MODEL") orelse return error.SkipZigTest;
    const oracle = platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_MEDIA_ORACLE") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var stage: []const u8 = "load fixtures";
    errdefer std.debug.print("embeddinggemma2 CUDA grouped Stage failed during {s}\n", .{stage});
    const memory = @import("../runtime/tier/memory.zig");
    const file = @import("../util/c_file.zig");
    const image_path = try std.fs.path.join(a, &.{ std.fs.path.dirname(oracle).?, "image.png" });
    defer a.free(image_path);
    const audio_path = try std.fs.path.join(a, &.{ std.fs.path.dirname(oracle).?, "audio.wav" });
    defer a.free(audio_path);
    const image = try file.readFile(a, image_path);
    defer a.free(image);
    const audio = try file.readFile(a, audio_path);
    defer a.free(audio);
    const tokenizer_path = try std.fs.path.join(a, &.{ model_path, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try file.readFile(a, tokenizer_path);
    defer a.free(tokenizer_bytes);
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer hf.deinitSelf();
    const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
    defer domain.release();
    const Probe = struct {
        model_gate: ?*std.atomic.Mutex = null,
        numerical_lane: ?*@import("../execution_control.zig").ExecutionLane = null,
        foreign_gate: ?*std.atomic.Mutex = null,
        violation: std.atomic.Value(bool) = .init(false),
        next: std.atomic.Value(usize) = .init(1),
        releases: std.atomic.Value(usize) = .init(0),
        fn observe(self: *@This()) void {
            if (self.numerical_lane) |lane| {
                if (lane.mutex.tryLock()) {
                    if (lane.owned) self.violation.store(true, .release);
                    lane.mutex.unlock();
                } else self.violation.store(true, .release);
            }
            for ([_]?*std.atomic.Mutex{ self.model_gate, self.foreign_gate }) |maybe| if (maybe) |gate| {
                if (gate.tryLock()) gate.unlock() else self.violation.store(true, .release);
            };
        }
        fn reserve(raw: *anyopaque, _: memory.AdmissionAmounts) memory.AdmissionResourceError!usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.observe();
            return self.next.fetchAdd(1, .monotonic);
        }
        fn retain(raw: *anyopaque, _: usize, _: memory.AdmissionAmounts) memory.AdmissionResourceError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.observe();
        }
        fn release(raw: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.observe();
            _ = self.releases.fetchAdd(1, .monotonic);
        }
        fn close(session: Session) void {
            var sink = @import("../execution/retirement_sink.zig").Ref.create() catch @panic("Gemma close sink");
            defer sink.release();
            var guard = sink.enter() catch @panic("Gemma close guard");
            defer guard.finish();
            var epoch = guard.retainEpoch() catch @panic("Gemma close epoch");
            defer epoch.release();
            session.closeWithBoundary(&epoch);
        }
    };
    var probe: Probe = .{};
    try domain.controller.configureResourceBudget(.{ .context = &probe, .try_reserve = Probe.reserve, .retain = Probe.retain, .release = Probe.release });
    defer domain.controller.configureResourceBudget(null) catch @panic("Gemma final host live quota");
    var session = factory.createCudaSession(a, model_path) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    var session_live = true;
    defer if (session_live) {
        probe.model_gate = null;
        Probe.close(session);
    };
    try session.installOwnedExecutionGate(a);
    var scheduler: Scheduler = .{};
    session.cohort_scheduler = &scheduler;
    try std.testing.expect(session.model_lifetime.?.admission_domain == null);
    session.model_lifetime.?.admission_domain = domain.pin();
    session.run_admission = .{ .controller = &domain.controller, .backend_class = .gpu, .limits = .{ .host_limit_bytes = 2 * 1024 * 1024 * 1024, .backend_limit_bytes = 4 * 1024 * 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false };
    probe.model_gate = session.execution_gate;
    const control: Control = .{ .native_call_policy = .in_process };
    const group: Group = .{ .title = "ordered projection custody", .content = &.{ .{ .audio = .{ .bytes = audio } }, .{ .text = "first <|image|> then <|audio|> last" }, .{ .image = image } } };
    const options: Options = .{};
    // FIRST numerical inference uses the real ordered group and the SAME
    // instruction, projected buffers, token order and resident Stage body.
    stage = "publish mixed text, image and audio";
    var owned = try embedOwned(session, hf.tokenizer(), group, options, session.execution_gate, control, .{ .outside_execution = true });
    defer owned.vectors.deinitOutsideExecution();
    try std.testing.expectEqual(@as(usize, 1), owned.vectors.len());
    stage = "evaluate mixed reference";
    const raw = try embed(a, session, hf.tokenizer(), group, options, session.execution_gate, control);
    defer a.free(raw.vector);
    try std.testing.expectEqual(raw.input_tokens, owned.input_tokens);
    try std.testing.expectEqual(raw.vector.len, owned.vectors.values(0).len);
    for (raw.vector, owned.vectors.values(0)) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-3);
    try std.testing.expect(!probe.violation.load(.acquire) and scheduler.head == null);
    // Keep the real clip's format and vary both the lengths and samples.
    // Length sorting must scatter embeddings back into the caller's order.
    var decoded = try @import("audio.zig").decodeWav(a, audio);
    defer decoded.deinit();
    const reversed = try a.dupe(f32, decoded.samples);
    defer a.free(reversed);
    std.mem.reverse(f32, reversed);
    const width = if (platform.env.getenv("ANTFLY_TEST_GROUPED_AUDIO_WIDTH")) |value|
        try std.fmt.parseUnsigned(usize, value, 10)
    else
        2;
    if (width < 1 or width > 4) return error.InvalidTestAudioWidth;
    const Clip = @import("audio_preparation.zig").Clip;
    var initial: [4]Clip = undefined;
    var changed: [4]Clip = undefined;
    for (0..width) |index| {
        // A singleton shape should start cold after the mixed-media calls above.
        const length = decoded.samples.len - decoded.samples.len / 24 * (if (width == 1) 2 else index);
        initial[index] = .{ .pcm = .{ .samples = decoded.samples[0..length], .sample_rate = decoded.sample_rate } };
        changed[index] = .{ .pcm = .{ .samples = reversed[0..length], .sample_rate = decoded.sample_rate } };
    }
    const clips = initial[0..width];
    const AudioWitness = struct {
        source_bf16: bool = false,
        owners: usize = 0,
        graphs: usize = 0,
        grouped_bf16_calls: usize = 0,
        executions: u64 = 0,
        replays: u64 = 0,
        declared_owners: usize = 0,
        max_planned_arena_bytes: usize = 0,
        max_planned_events: usize = 0,
        max_declared_operation_scratch_intervals: usize = 0,
        max_captured_arena_bytes: usize = 0,
        max_repacked_scratch_savings_bytes: usize = 0,
        fn setGraphPolicy(actual: Session, supplied: Control, enabled: bool) !bool {
            var waiter = Scheduler.Waiter{};
            try actual.enterExecutionCohort(actual.execution_gate, supplied, &waiter);
            defer actual.leaveExecutionCohort(actual.execution_gate, &waiter);
            const target = (try actual.coldComputeTarget(supplied)) orelse return error.MissingActualCudaTarget;
            if (target != .cuda) return error.MissingActualCudaTarget;
            const cuda = @import("../ops/cuda/cuda_compute.zig");
            const compute: *cuda.CudaCompute = @ptrCast(@alignCast(target.cuda.implementation_context));
            const previous = compute.embedding_gemma2.policy.audio_graph;
            compute.embedding_gemma2.policy.audio_graph = enabled;
            return previous;
        }
        fn requireReplaySample(actual: Session, supplied: Control) !void {
            var waiter = Scheduler.Waiter{};
            try actual.enterExecutionCohort(actual.execution_gate, supplied, &waiter);
            defer actual.leaveExecutionCohort(actual.execution_gate, &waiter);
            const target = (try actual.coldComputeTarget(supplied)) orelse return error.MissingActualCudaTarget;
            if (target != .cuda) return error.MissingActualCudaTarget;
            const cuda = @import("../ops/cuda/cuda_compute.zig");
            const compute: *cuda.CudaCompute = @ptrCast(@alignCast(target.cuda.implementation_context));
            // Request the existing replay sampling route even when timing
            // selected ordinary execution on this particular device.
            for (&compute.embedding_gemma2.execution.arenas) |*arena| {
                if (arena.kind == .audio and arena.graph != null) arena.replay_samples = 0;
            }
        }
        fn read(actual: Session, supplied: Control) !@This() {
            // Metadata only, under the SAME actual model cohort. Attest the
            // canonical full published CUDA table before inspecting its ctx;
            // no getter/beginRequest or numerical prewarm is introduced.
            var waiter = Scheduler.Waiter{};
            try actual.enterExecutionCohort(actual.execution_gate, supplied, &waiter);
            defer actual.leaveExecutionCohort(actual.execution_gate, &waiter);
            const target = (try actual.coldComputeTarget(supplied)) orelse return error.MissingActualCudaTarget;
            if (target != .cuda) return error.MissingActualCudaTarget;
            const cb = ComputeBackend{ .ptr = target.cuda.implementation_context, .vtable = @ptrCast(@alignCast(target.cuda.implementation_table)) };
            const cuda = @import("../ops/cuda/cuda_compute.zig");
            try cuda.CudaCompute.checkRequestCacheRetirement(&cb);
            const compute: *const cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
            var result = @This(){
                .source_bf16 = (try cb.sourceScalarStorage(.audio)) == .bf16,
                .grouped_bf16_calls = compute.stats.source_grouped_bf16_calls,
                .executions = compute.audio_arena_executes,
                .replays = compute.audio_graph_replays,
            };
            for (compute.audio_plans.entries) |entry| if (entry.owner != null and entry.owner.?.managed and !entry.disabled) {
                result.owners += 1;
                if (entry.owner.?.plan.origin == .declared) result.declared_owners += 1;
                if (entry.owner.?.executable) |executable| {
                    result.max_planned_arena_bytes = @max(result.max_planned_arena_bytes, executable.storage.bytes);
                    result.max_planned_events = @max(result.max_planned_events, executable.storage.events);
                    result.max_declared_operation_scratch_intervals = @max(result.max_declared_operation_scratch_intervals, entry.owner.?.plan.declared_operation_scratch_intervals);
                    if (executable.storage.external_output)
                        result.max_repacked_scratch_savings_bytes = @max(result.max_repacked_scratch_savings_bytes, entry.owner.?.plan.external_scratch_savings_bytes);
                }
            };
            for (compute.embedding_gemma2.execution.arenas) |arena| if (arena.kind == .audio and arena.graph != null) {
                result.graphs += 1;
                result.max_captured_arena_bytes = @max(result.max_captured_arena_bytes, arena.buffers[0].len);
            };
            return result;
        }
    };
    const audio_optin = platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_EMBEDDING_GEMMA2_AUDIO_GRAPH");
    const observed_workspace = platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_OBSERVE_WORKSPACE");
    var audio_observation = @import("../execution/runtime_observation.zig").Scope.init();
    defer audio_observation.deinit();
    const audio_before = try AudioWitness.read(session, control);
    const qualify_source_grouped = width > 1 and audio_before.source_bf16 and platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_SOURCE_GROUPED_GEMM");
    stage = "prepare first audio cohort";
    const first_audio = try embedAudios(a, session, hf.tokenizer(), clips, options, session.execution_gate, control, null);
    defer {
        for (first_audio.vectors) |vector| a.free(vector);
        a.free(first_audio.vectors);
        a.free(first_audio.input_tokens);
    }
    try std.testing.expectEqual(width, first_audio.vectors.len);
    try std.testing.expectEqual(if (width == 1) BatchExecution.Execution.serial else BatchExecution.Execution.native_batch, first_audio.execution);
    if (audio_optin and !observed_workspace and audio_before.source_bf16) {
        stage = "verify cold declared audio ownership";
        const cold = try AudioWitness.read(session, control);
        try std.testing.expect(cold.declared_owners > audio_before.declared_owners);
        try std.testing.expect(cold.executions > audio_before.executions);
    }
    stage = "replay repeated audio cohorts";
    for (0..if (audio_optin) @as(usize, 6) else @as(usize, 2)) |_| {
        const repeated_audio = try embedAudios(a, session, hf.tokenizer(), clips, options, session.execution_gate, control, null);
        defer {
            for (repeated_audio.vectors) |vector| a.free(vector);
            a.free(repeated_audio.vectors);
            a.free(repeated_audio.input_tokens);
        }
        try std.testing.expectEqualSlices(usize, first_audio.input_tokens, repeated_audio.input_tokens);
        for (first_audio.vectors, repeated_audio.vectors) |expected, actual| {
            try std.testing.expectEqual(@as(usize, options.dimensions), actual.len);
            try std.testing.expectEqualSlices(f32, expected, actual);
        }
        try std.testing.expect(!probe.violation.load(.acquire) and scheduler.head == null);
    }
    const audio_after = try AudioWitness.read(session, control);
    if (qualify_source_grouped) {
        try std.testing.expect(audio_after.grouped_bf16_calls > audio_before.grouped_bf16_calls);
    }
    if (audio_optin) {
        stage = "verify captured audio ownership and replay";
        std.debug.print("embeddinggemma2 CUDA grouped audio before={any} after={any}\n", .{ audio_before, audio_after });
        std.debug.print("embeddinggemma2 CUDA grouped audio routes={any}\n", .{audio_observation.snapshot().cuda_audio});
        try std.testing.expect(audio_after.owners > audio_before.owners);
        if (observed_workspace) {
            try std.testing.expectEqual(audio_before.declared_owners, audio_after.declared_owners);
        } else {
            try std.testing.expect(audio_after.declared_owners > audio_before.declared_owners);
        }
        try std.testing.expect(audio_after.graphs > audio_before.graphs);
        try std.testing.expect(audio_after.executions >= audio_before.executions + 2);
        try std.testing.expect(audio_after.replays > audio_before.replays);
        try std.testing.expect(audio_after.max_captured_arena_bytes > 0);
        try std.testing.expect(audio_after.max_planned_arena_bytes > 0);
        std.debug.print("embeddinggemma2 CUDA grouped audio max_planned_arena_bytes={d} max_captured_arena_bytes={d} max_repacked_scratch_savings_bytes={d} replays={d} declared_operation_scratch_intervals={d}\n", .{
            audio_after.max_planned_arena_bytes,
            audio_after.max_captured_arena_bytes,
            audio_after.max_repacked_scratch_savings_bytes,
            audio_after.replays - audio_before.replays,
            audio_after.max_declared_operation_scratch_intervals,
        });
    }
    if (audio_optin) {
        stage = "compare eager grouped audio with captured execution";
        try AudioWitness.requireReplaySample(session, control);
        const changed_audio = try embedAudios(a, session, hf.tokenizer(), changed[0..width], options, session.execution_gate, control, null);
        defer {
            for (changed_audio.vectors) |vector| a.free(vector);
            a.free(changed_audio.vectors);
            a.free(changed_audio.input_tokens);
        }
        const changed_witness = try AudioWitness.read(session, control);
        try std.testing.expect(changed_witness.replays > audio_after.replays);
        try std.testing.expectEqualSlices(usize, first_audio.input_tokens, changed_audio.input_tokens);
        for (first_audio.vectors, changed_audio.vectors) |before, after|
            try std.testing.expect(!std.mem.eql(f32, before, after));

        const previous = try AudioWitness.setGraphPolicy(session, control, false);
        const eager_audio = try embedAudios(a, session, hf.tokenizer(), changed[0..width], options, session.execution_gate, control, null);
        defer {
            for (eager_audio.vectors) |vector| a.free(vector);
            a.free(eager_audio.vectors);
            a.free(eager_audio.input_tokens);
        }
        const eager_witness = try AudioWitness.read(session, control);
        _ = try AudioWitness.setGraphPolicy(session, control, previous);
        try std.testing.expectEqual(changed_witness.executions, eager_witness.executions);
        try std.testing.expectEqual(changed_witness.replays, eager_witness.replays);
        try std.testing.expectEqualSlices(usize, changed_audio.input_tokens, eager_audio.input_tokens);
        try std.testing.expectEqual(changed_audio.vectors.len, eager_audio.vectors.len);
        for (changed_audio.vectors, eager_audio.vectors) |expected, actual| {
            try std.testing.expectEqualSlices(f32, expected, actual);
        }
    }
    if (width > 1 and (qualify_source_grouped or !audio_before.source_bf16)) {
        stage = "compare ragged audio projections with singleton execution";
        try expectCudaAudioProjectionParity(a, session, control, clips);
    }
    // Existing six-second closed.mp4 naturally selects six unique frames:
    // image_batch uses one full4 +one final2 flush, without changing cadence.
    stage = "prepare video and qualify replay";
    const video_group: Group = .{ .content = &.{.{ .video = @embedFile("../testdata/video/closed.mp4") }} };
    const video_inspection = try @import("../ops/cuda/video.zig").inspectEmbedding(a, @embedFile("../testdata/video/closed.mp4"), .{});
    const video_geometry = @import("../architectures/gemma4_projector.zig").embeddingGemma2VideoGeometry(video_inspection.width, video_inspection.height);
    const video_grid_x = video_geometry.width / 16;
    const video_grid_y = video_geometry.height / 16;
    const VideoWitness = struct {
        decoder: usize,
        full: usize = 0,
        partial: usize = 0,
        partial_buffer: usize = 0,
        full_buffer: usize = 0,
        full_graphs: usize = 0,
        partial_graphs: usize = 0,
        native_launches: usize = 0,
        fused_launches: u64 = 0,
        replays: u64 = 0,
        native_supported: bool = false,
        full_row_eligible: bool,
        batching_graph: bool,
        fn read(actual: Session, supplied: Control, grid_x: usize, grid_y: usize) !@This() {
            var waiter = Scheduler.Waiter{};
            try actual.enterExecutionCohort(actual.execution_gate, supplied, &waiter);
            defer actual.leaveExecutionCohort(actual.execution_gate, &waiter);
            const target = (try actual.coldComputeTarget(supplied)) orelse return error.MissingActualCudaTarget;
            if (target != .cuda) return error.MissingActualCudaTarget;
            const cb = ComputeBackend{ .ptr = target.cuda.implementation_context, .vtable = @ptrCast(@alignCast(target.cuda.implementation_table)) };
            const cuda = @import("../ops/cuda/cuda_compute.zig");
            try cuda.CudaCompute.checkRequestCacheRetirement(&cb);
            const compute: *const cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
            const decoder = compute.ctx.video_decoder_cache orelse return error.MissingActualVideoDecoder;
            try std.testing.expect(compute.ctx.video_cache_budget.quota == .prepared);
            const sequence = try std.math.mul(usize, grid_x, grid_y);
            const rows_limit = @import("../backends/embedding_gemma2_cuda.zig").graph_rows_limit;
            var result = @This(){ .decoder = @intFromPtr(decoder), .full_row_eligible = sequence != 0 and 4 <= rows_limit / sequence, .batching_graph = compute.embedding_gemma2.policy.image_batch and compute.embedding_gemma2.policy.graph_replay, .native_supported = compute.embedding_gemma2.policy.native_vision and @import("../ops/cuda/artifact.zig").hasBf16WmmaCodeFor(compute.ctx.info.compute_major, compute.ctx.info.compute_minor), .native_launches = compute.embedding_gemma2.native_vision_launches, .fused_launches = if (compute.embedding_gemma2.module) |*module| module.stats().fused_vision_launches else 0, .replays = compute.embedding_gemma2.vision_graph_replays };
            for (compute.embedding_gemma2.execution.arenas) |arena| if (arena.kind == .vision and arena.quota == .prepared and arena.grid_x == grid_x and arena.grid_y == grid_y and arena.sequence == sequence) {
                if (arena.batch == 4) {
                    result.full += 1;
                    result.full_buffer = arena.buffers[0].ptr;
                    if (arena.graph != null) result.full_graphs += 1;
                }
                if (arena.batch == 2) {
                    result.partial += 1;
                    result.partial_buffer = arena.buffers[0].ptr;
                    if (arena.graph != null) result.partial_graphs += 1;
                }
            };
            std.debug.print("video141 grid={}x{} sequence={} full_rows={} row_limit={} full_row_eligible={} prepared_full={} prepared_partial={}\n", .{ grid_x, grid_y, sequence, 4 * sequence, rows_limit, result.full_row_eligible, result.full, result.partial });
            return result;
        }
    };
    const first_video = try embed(a, session, hf.tokenizer(), video_group, options, session.execution_gate, control);
    defer a.free(first_video.vector);
    const video_before = try VideoWitness.read(session, control, video_grid_x, video_grid_y);
    for (0..2) |_| {
        const repeated_video = try embed(a, session, hf.tokenizer(), video_group, options, session.execution_gate, control);
        defer a.free(repeated_video.vector);
        try std.testing.expectEqual(first_video.input_tokens, repeated_video.input_tokens);
        try std.testing.expectEqualSlices(f32, first_video.vector, repeated_video.vector);
        const video_after = try VideoWitness.read(session, control, video_grid_x, video_grid_y);
        try std.testing.expectEqual(video_before.decoder, video_after.decoder);
        if (video_after.batching_graph) {
            try std.testing.expect(video_after.partial != 0);
            try std.testing.expectEqual(video_before.partial_buffer, video_after.partial_buffer);
            // The original 160x96 clip maps to1215 patches/frame. Its full4
            // burst exceeds the unchanged4096-row limit; no arena is valid.
            if (video_after.full_row_eligible) try std.testing.expect(video_after.full != 0) else try std.testing.expectEqual(@as(usize, 0), video_after.full);
        }
        try std.testing.expect(!probe.violation.load(.acquire) and scheduler.head == null);
    }

    // Independent six-second aspect fixture: SAME140-token geometry naturally
    // maps2048x128 to846 patches, so full4+partial2 fit BOTH unchanged limits.
    // First actual call is the eager same-policy numerical/token oracle;
    // later public calls may naturally capture only a supported BF16 route.
    const positive_video_bytes = @embedFile("../testdata/video/video-arena-2048x128.mp4");
    const positive_inspection = try @import("../ops/cuda/video.zig").inspectEmbedding(a, positive_video_bytes, .{});
    try std.testing.expectEqual(@as(u32, 2048), positive_inspection.width);
    try std.testing.expectEqual(@as(u32, 128), positive_inspection.height);
    try std.testing.expectEqual(@as(usize, 6), positive_inspection.frames);
    const positive_geometry = @import("../architectures/gemma4_projector.zig").embeddingGemma2VideoGeometry(positive_inspection.width, positive_inspection.height);
    const positive_x = positive_geometry.width / 16;
    const positive_y = positive_geometry.height / 16;
    try std.testing.expectEqual(@as(usize, 846), positive_x * positive_y);
    const positive_group: Group = .{ .content = &.{.{ .video = positive_video_bytes }} };
    const positive_before = try VideoWitness.read(session, control, positive_x, positive_y);
    // This exact geometry has not captured before the numerical oracle.
    try std.testing.expectEqual(@as(usize, 0), positive_before.full_graphs);
    try std.testing.expectEqual(@as(usize, 0), positive_before.partial_graphs);
    const positive_eager = try embed(a, session, hf.tokenizer(), positive_group, options, session.execution_gate, control);
    defer a.free(positive_eager.vector);
    const positive_first = try VideoWitness.read(session, control, positive_x, positive_y);
    // SAME native eligibility as the actual entry; a supported optin cannot
    // silently lose dispatch and then skip the positive replay assertions.
    if (positive_first.native_supported) try std.testing.expect(positive_first.native_launches > positive_before.native_launches);
    const actual_capture_route = positive_first.native_supported or positive_first.fused_launches > positive_before.fused_launches;
    var positive_parents: ?VideoWitness = null;
    var positive_parent_hits: usize = 0;
    var positive_after = positive_first;
    for (0..6) |_| {
        const repeated = try embed(a, session, hf.tokenizer(), positive_group, options, session.execution_gate, control);
        defer a.free(repeated.vector);
        try std.testing.expectEqual(positive_eager.input_tokens, repeated.input_tokens);
        try std.testing.expectEqualSlices(f32, positive_eager.vector, repeated.vector);
        positive_after = try VideoWitness.read(session, control, positive_x, positive_y);
        try std.testing.expectEqual(positive_first.decoder, positive_after.decoder);
        if (positive_after.batching_graph and positive_after.full != 0 and positive_after.partial != 0) {
            try std.testing.expect(positive_after.full_row_eligible);
            if (positive_parents) |parents| {
                try std.testing.expectEqual(parents.full_buffer, positive_after.full_buffer);
                try std.testing.expectEqual(parents.partial_buffer, positive_after.partial_buffer);
            } else positive_parents = positive_after;
            positive_parent_hits += 1;
        }
        try std.testing.expect(!probe.violation.load(.acquire) and scheduler.head == null);
    }
    if (positive_after.batching_graph) {
        try std.testing.expect(positive_after.full != 0 and positive_after.partial != 0);
        try std.testing.expect(positive_parent_hits >= 2);
        if (actual_capture_route) {
            try std.testing.expect(positive_after.full_graphs != 0 and positive_after.partial_graphs != 0);
            try std.testing.expect(positive_after.replays > positive_first.replays);
        }
    }
    std.debug.print("video141 positive prepared_full={} prepared_partial={} stable_hits={} actual_capture_route={} full_graphs={} partial_graphs={} replay_delta={}\n", .{ positive_after.full, positive_after.partial, positive_parent_hits, actual_capture_route, positive_after.full_graphs, positive_after.partial_graphs, positive_after.replays -| positive_first.replays });

    // Exercise the actual public wrapper with a caller-supplied numerical
    // lane. enterExecutionLane already declines canonical Gemma; Stage owns
    // this SAME lane during math and releases it before every supplier.
    const pure_audio: Group = .{ .content = &.{.{ .audio = .{ .bytes = audio } }} };
    const direct_audio = try embed(a, session, hf.tokenizer(), pure_audio, options, session.execution_gate, control);
    defer a.free(direct_audio.vector);
    var public_lane: @import("../execution_control.zig").ExecutionLane = .{};
    var public_pipeline = @import("embedding.zig").EmbeddingPipeline.init(a, session, hf.tokenizer(), .{ .resident_embedding_gemma2 = true, .allow_audio = true, .allow_image = true, .allow_video = true, .max_length = options.max_tokens });
    public_pipeline.execution_lock = session.execution_gate;
    public_pipeline.execution_lane = &public_lane;
    public_pipeline.execution_control = control;
    probe.numerical_lane = &public_lane;
    defer probe.numerical_lane = null;
    const public_rows = try public_pipeline.embedContent(&.{.{ .content = &.{.{ .audio = .{ .bytes = audio } }} }});
    defer {
        for (public_rows) |row| a.free(row);
        a.free(public_rows);
    }
    try std.testing.expectEqual(@as(usize, 1), public_rows.len);
    try std.testing.expectEqualSlices(f32, direct_audio.vector, public_rows[0]);
    try std.testing.expectEqual(direct_audio.input_tokens, public_pipeline.last_input_tokens);
    try std.testing.expect(public_lane.acquisitions != 0 and !public_lane.owned and public_lane.head == null and public_lane.tail == null);
    try std.testing.expect(!public_pipeline.execution_lane_held and !probe.violation.load(.acquire) and scheduler.head == null);
    probe.numerical_lane = null;
    var denied = session;
    denied.run_admission.?.limits = .{ .host_limit_bytes = 1, .backend_limit_bytes = 1, .combined_limit_bytes = 1 };
    try std.testing.expectError(error.ResourceLimitExceeded, embedOwned(denied, hf.tokenizer(), group, options, session.execution_gate, control, .{ .outside_execution = true }));
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var cancelled = control;
    cancelled.check_fn = Cancel.check;
    try std.testing.expectError(error.Cancelled, embedOwned(session, hf.tokenizer(), group, options, session.execution_gate, cancelled, .{ .outside_execution = true }));
    probe.model_gate = null;
    Probe.close(session);
    session_live = false;
    const required = try @import("../backends/session.zig").HostOutputProducer.requiredBytes(1, options.dimensions);
    const deadline = platform.time.monotonicNs() + 2 * std.time.ns_per_s;
    while (!std.meta.eql(domain.controller.snapshot(), memory.AdmissionAmounts{ .host_scratch_bytes = required })) {
        _ = @import("../execution/resource_retirement.zig").poll();
        if (platform.time.monotonicNs() >= deadline) return error.GemmaSourceDidNotRetire;
        std.Thread.yield() catch {};
    }
    for (raw.vector, owned.vectors.values(0)) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-3);
    var sink = try @import("../execution/retirement_sink.zig").Ref.create();
    defer sink.release();
    var foreign = try sink.enter();
    defer foreign.finish();
    var epoch = try foreign.retainEpoch();
    defer epoch.release();
    var gate: std.atomic.Mutex = .unlocked;
    try std.testing.expect(gate.tryLock());
    var held = true;
    defer if (held) gate.unlock();
    probe.foreign_gate = &gate;
    const releases = probe.releases.load(.acquire);
    try owned.vectors.deinitWithCleanup(.{ .boundary = &epoch });
    _ = @import("../execution/resource_retirement.zig").poll();
    try std.testing.expectEqual(releases, probe.releases.load(.acquire));
    try std.testing.expectEqual(required, domain.controller.snapshot().host_scratch_bytes);
    gate.unlock();
    held = false;
    foreign.finish();
    _ = @import("../execution/resource_retirement.zig").poll();
    try std.testing.expectEqualDeep(memory.AdmissionAmounts{}, domain.controller.snapshot());
    try std.testing.expect(!probe.violation.load(.acquire));
}

test "prepared audio Stage retention uses exact original compact and padded phase requests" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Info = struct {
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .cuda;
        }
        fn run(_: *anyopaque, _: []const @import("../backends/tensor.zig").Tensor, _: std.mem.Allocator) ![]@import("../backends/tensor.zig").Tensor {
            return error.UnexpectedTaskForward;
        }
        fn info(_: *anyopaque) []const @import("../backends/tensor.zig").TensorInfo {
            return &.{};
        }
        fn close(_: *anyopaque) void {}
        const table = Session.VTable{ .backend = backend, .run = run, .inputInfo = info, .outputInfo = info, .close = close };
    };
    var context: u8 = 0;
    const session = Session{ .ptr = &context, .vtable = &Info.table };
    const original = try preparedRunRequest(.cuda, 120, 4096, 3, 24, 512 * 1024 * 1024);
    const permit = RunPermit{ .session = session, .lease = null, .request = original };
    const padded = (try preparedPhaseRequest(&permit, 2, 16)).?;
    var expected = try preparedRunRequest(.cuda, original.input_bytes, original.pre_admitted_host_bytes, 2, 16, 0);
    expected.host_preprocess_bytes = @min(original.host_preprocess_bytes, expected.host_preprocess_bytes);
    expected.preprocessing_complete = true;
    try std.testing.expectEqualDeep(expected, padded);
    var mask = [_]i64{ 1, 1, 0, 1 };
    const compact = (try packedPhaseRequest(&permit, 2, .{ .embeddings = undefined, .mask = &mask, .sequence = 2, .compact_input = true })).?;
    try std.testing.expectEqual(@as(usize, 3), compact.sequence);
    try std.testing.expectEqual(@as(usize, 1), compact.batch);
    try std.testing.expectEqual(@as(usize, 3 * 512 * 4), compact.backend_input_bytes);
    try std.testing.expectEqual(@as(usize, 2 * 768 * 4), compact.output_bytes);
    try std.testing.expectEqual(original.pre_admitted_host_bytes, compact.pre_admitted_host_bytes);
    try std.testing.expectEqual(original.input_bytes, compact.input_bytes);
    try std.testing.expect(compact.preprocessing_complete and compact.host_preprocess_bytes <= original.host_preprocess_bytes and compact.workspace_bytes <= original.workspace_bytes);
}

test "CUDA mixed header source patches fund maximum sequential image rows and preserve no-image zero" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const rgba: [48 * 48 * 4]u8 = @splat(127);
    const png = try @import("antfly_image").png.encodeRgba(a, 48, 48, &rgba);
    defer a.free(png);
    const samples: [16000]f32 = @splat(0);
    const wav = try @import("audio.zig").wav.encodeInterleaved(a, &samples, 1, .{ .audio_format = 1, .sample_rate = 16000, .bits_per_sample = 16 });
    defer a.free(wav);
    const mixed = try cudaGroupRequest(.{ .content = &.{ .{ .text = "describe" }, .{ .image = png }, .{ .audio = .{ .bytes = wav } }, .{ .image = png } } }, .{}, null);
    const geometry = try projector.embeddingGemma2ImageGeometry(48, 48);
    const rows = try projector.embeddingGemma2ImageSourceRows(48, 48);
    try std.testing.expectEqual(try std.math.mul(usize, geometry.grid_x, geometry.grid_y), rows.logical);
    try std.testing.expect(rows.physical >= rows.logical);
    try std.testing.expectEqual(@as(?usize, rows.physical), mixed.source_patch_rows);
    try std.testing.expect(mixed.source_patch_rows.? < rows.physical * 2); // not summed
    const text = try cudaGroupRequest(.{ .content = &.{.{ .text = "describe" }} }, .{}, null);
    const audio = try cudaGroupRequest(.{ .content = &.{.{ .audio = .{ .bytes = wav } }} }, .{}, null);
    try std.testing.expectEqual(@as(?usize, 0), text.source_patch_rows);
    try std.testing.expectEqual(@as(?usize, 0), audio.source_patch_rows);
    try std.testing.expectEqual(@as(usize, "describe".len + png.len * 2 + wav.len), mixed.input_bytes);
    try std.testing.expect(mixed.sequence > audio.sequence);
}

test "CUDA image source admission follows actual cold geometry and keeps unknown conservative" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const rgba: [48 * 48 * 4]u8 = @splat(127);
    const png = try @import("antfly_image").png.encodeRgba(a, 48, 48, &rgba);
    defer a.free(png);
    const group: Group = .{ .content = &.{ .{ .text = "describe" }, .{ .image = png }, .{ .image = png } } };
    const rows = try projector.embeddingGemma2ImageSourceRows(48, 48);
    const padded = try cudaGroupRequest(group, .{}, .source_padded);
    const legacy = try cudaGroupRequest(group, .{}, .legacy_dense);
    const unknown = try cudaGroupRequest(group, .{}, null);
    try std.testing.expectEqual(@as(?usize, rows.physical), padded.source_patch_rows);
    try std.testing.expectEqual(@as(?usize, rows.logical), legacy.source_patch_rows);
    try std.testing.expectEqualDeep(padded, unknown);
    var expected = padded;
    expected.source_patch_rows = rows.logical;
    try std.testing.expectEqualDeep(expected, legacy);
    try std.testing.expectEqual(@as(?usize, 0), (try cudaGroupRequest(.{ .content = &.{.{ .text = "text only" }} }, .{}, .legacy_dense)).source_patch_rows);
}

test "CUDA image cold geometry retains actual Model and never acquires numerical backend" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const Cuda = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
    const Provider = @import("../backends/session.zig").ComputeBackendProvider;
    const Target = @import("../backends/cold_compute_target.zig").Target;
    const Probe = struct {
        compute: *Cuda,
        snapshots: usize = 0,
        acquisitions: usize = 0,
        destroyed: bool = false,
        snapshot_error: bool = false,
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.destroyed = true;
        }
        fn acquire(raw: *anyopaque, _: Session, _: std.mem.Allocator, _: @import("../backends/session.zig").ComputeBackendOptions) !@import("../ops/ops.zig").ComputeBackend {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.acquisitions += 1;
            return error.TestUnexpectedResult;
        }
        fn accepts(actual: *const Provider.VTable) bool {
            return actual == &table;
        }
        fn snapshot(raw: *anyopaque, actual: Session, _: ?Control) !?Target {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.snapshots += 1;
            try std.testing.expectEqual(@as(usize, 2), actual.model_lifetime.?.references.load(.acquire));
            if (self.snapshot_error) return error.TestUnexpectedResult;
            const backend = self.compute.computeBackend();
            return .{ .cuda = .{ .implementation_context = self.compute, .implementation_table = backend.vtable, .primary_context = self.compute.ctx.ctx.?, .device = self.compute.ctx.device } };
        }
        const table = Provider.VTable{ .acquire = acquire, .cold_target_services = &.{ .accepts = accepts, .snapshot = snapshot } };
    };
    var compute: Cuda = undefined;
    compute.capability_profile = .embedding_gemma2;
    compute.cublaslt = null;
    compute.ctx.ctx = @ptrFromInt(0x1000);
    compute.ctx.device = 0;
    var probe = Probe{ .compute = &compute };
    var model = Session.ModelLifetime{ .owner = &probe, .destroy_fn = Probe.destroy };
    defer model.release();
    const session = Session{ .ptr = &probe, .vtable = undefined, .model_lifetime = &model, .compute_backend_provider = .{ .ptr = &probe, .services = &Probe.table } };
    const group: Group = .{ .content = &.{.{ .image = "metadata only; image bytes are not decoded here" }} };
    try std.testing.expectEqual(@as(?@import("../ops/ops.zig").SourceVisionGeometry, .legacy_dense), try cudaSourceVisionGeometry(session, group, .{}));
    compute.cublaslt = @as(@import("../ops/cuda/cublaslt.zig").CublasLt, undefined);
    compute.ctx.info.compute_major = 8;
    try std.testing.expectEqual(@as(?@import("../ops/ops.zig").SourceVisionGeometry, .source_padded), try cudaSourceVisionGeometry(session, group, .{}));
    try std.testing.expectEqual(@as(usize, 1), model.references.load(.acquire));
    probe.snapshot_error = true;
    try std.testing.expectError(error.TestUnexpectedResult, cudaSourceVisionGeometry(session, group, .{}));
    try std.testing.expectEqual(@as(usize, 1), model.references.load(.acquire));
    const snapshots = probe.snapshots;
    // Text never dereferences even a deliberately absent Session receiver.
    try std.testing.expect((try cudaSourceVisionGeometry(undefined, .{ .content = &.{.{ .text = "hello" }} }, .{})) == null);
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, cudaSourceVisionGeometry(session, group, .{ .check_fn = Cancel.check }));
    try std.testing.expectEqual(snapshots, probe.snapshots);
    try std.testing.expectEqual(@as(usize, 0), probe.acquisitions);
    try std.testing.expect(!probe.destroyed);
    try std.testing.expectEqual(@as(usize, 1), model.references.load(.acquire));
}

test "embeddinggemma2 live allocation retries preserve terminal admission diagnostics" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    const limits = memory.Limits{ .host_limit_bytes = 100 * 1024 };
    var weights = try controller.tryAcquire(.gpu, limits, .{ .host_weight_bytes = 90 * 1024 }, false);
    defer weights.release();
    var failure = memory.AdmissionFailure{};
    var marker: u8 = 0;
    const session = Session{ .ptr = &marker, .vtable = &PhaseTestSession.vtable, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = limits, .static_workspace_bytes = 0, .required_residency = weights.amounts, .failure = &failure, .check_live_memory = false } };
    const owner = try LiveAllocation.create(std.testing.allocator, session, .{});
    defer owner.deinit();
    const a = owner.allocator();
    const first = try a.alloc(u8, 512);
    defer a.free(first);
    try std.testing.expect(failure.snapshot() == null);
    const peer = memory.AdmissionAmounts.LimitExceeded{ .limit = .backend, .requested_bytes = 12, .limit_bytes = 10 };
    failure.record(peer);
    // Force a fresh growth attempt while retaining the first allocation.
    try owner.trim();
    const second = try a.alloc(u8, 512);
    defer a.free(second);
    try std.testing.expectEqualDeep(peer, failure.snapshot().?);
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 20 * 1024));
    try std.testing.expectEqual(error.ResourceLimitExceeded, owner.failure(error.OutOfMemory));
    try std.testing.expectEqual(.host, failure.snapshot().?.limit);
    try std.testing.expect(failure.snapshot().?.requested_bytes > limits.host_limit_bytes);
    try std.testing.expectEqual(limits.host_limit_bytes, failure.snapshot().?.limit_bytes);
}

const built_architectures = @import("../architectures/built.zig");
