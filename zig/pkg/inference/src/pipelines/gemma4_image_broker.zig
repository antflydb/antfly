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

//! Geometry-qualified images, audio towers and prepared mixed/video cohorts. Loaded generation handles, encoded
//! bytes/rasters, tokenizer and execution gate remain borrowed until submit
//! drains. Stage results never escape the admitted synchronous execution lane.
const std = @import("std");
const micro = @import("../server/executor_microbatch.zig");
const grouped = @import("embedding_gemma2.zig");
const projector = @import("../architectures/gemma4_projector.zig");
const factory = @import("../architectures/session_factory.zig");
const Session = @import("../backends/session.zig").Session;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Raster = @import("antfly_image").BorrowedRasterAttachment;

pub const Result = struct {
    allocator: std.mem.Allocator,
    items: []micro.ItemResult(grouped.Result),
    pub fn deinit(self: Result) void {
        for (self.items) |item| switch (item.result) {
            .value => |value| self.allocator.free(value.vector),
            .item_error => {},
        };
        self.allocator.free(self.items);
    }
};

pub fn shape(group: grouped.Group) !?micro.Shape {
    if (group.title != null or group.content.len != 1) return null;
    const part = group.content[0];
    if (part == .audio) {
        const clip = part.audio;
        const sequence = projector.embeddingGemma2EncodedAudioSequenceBoundWithOptions(clip.bytes, clip.decode_options) catch 1024;
        return .{ .bytes = clip.bytes.len, .tokens = @min(sequence, 1024) };
    }
    if (part != .image and part != .raster) return null;
    return try imageShape(part, try group.imageInfo(0));
}

fn imageShape(part: grouped.Part, dimensions: @import("image.zig").EncodedImageInfo) !micro.Shape {
    const geometry = try projector.embeddingGemma2ImageGeometry(dimensions.width, dimensions.height);
    return .{
        .geometry_key = projector.embeddingGemma2GeometryKey(geometry),
        .bytes = switch (part) {
            .image => |bytes| bytes.len,
            .raster => |raster| raster.bytes.len,
            else => unreachable,
        },
        .pixels = try dimensions.pixels(),
        .tokens = geometry.tokenCount() + 4,
    };
}

/// Header-only queue accounting. Video decode/index admission remains in the
/// executor; callers already validated source policies and decoded-pixel limits.
pub fn groupShape(group: grouped.Group) !micro.Shape {
    var result = micro.Shape{ .tokens = 128 };
    if (group.title) |title| {
        result.bytes = title.len;
        result.tokens = @min(8192, result.tokens +| title.len);
    }
    for (group.content, 0..) |part, index| switch (part) {
        .text => |text| {
            result.bytes = try std.math.add(usize, result.bytes, text.len);
            result.tokens = @min(@as(usize, 8192), try std.math.add(usize, result.tokens, text.len));
        },
        .image, .raster => {
            const item = try imageShape(part, try group.imageInfo(index));
            result.bytes = try std.math.add(usize, result.bytes, item.bytes);
            result.pixels = try std.math.add(u64, result.pixels, item.pixels);
            result.tokens = @min(@as(usize, 8192), try std.math.add(usize, result.tokens, item.tokens));
        },
        .audio => |clip| {
            result.bytes = try std.math.add(usize, result.bytes, clip.bytes.len);
            result.tokens = @min(@as(usize, 8192), try std.math.add(usize, result.tokens, try projector.embeddingGemma2EncodedAudioSequenceBoundWithOptions(clip.bytes, clip.decode_options)));
        },
        .pcm => |pcm| {
            result.bytes = try std.math.add(usize, result.bytes, try std.math.mul(usize, pcm.samples.len, @sizeOf(f32)));
            result.tokens = @min(@as(usize, 8192), result.tokens + try projector.embeddingGemma2PcmSequenceLength(pcm.samples.len, pcm.sample_rate));
        },
        .video, .sampled_video => {
            // Reader-backed windows without an admitted public request shape
            // run in their owning executor. Never queue unmeasured pixels.
            const movie = grouped.Group.encodedVideo(part) orelse return error.InvalidVideoReaderSelection;
            const item = group.inspection(movie) orelse return error.InvalidVideoReaderSelection;
            result.bytes = try std.math.add(usize, result.bytes, movie.bytes.len);
            result.pixels = try std.math.add(u64, result.pixels, item.pixels);
            result.tokens = if (item.portable) |entry| @min(8192, result.tokens + entry.plan.sequence_tokens) else 8192;
        },
    };
    return result;
}

const Ticket = struct {
    session: Session,
    tokenizer: Tokenizer,
    gate: ?*std.atomic.Mutex,
    options: grouped.Options,
    part: grouped.Part,
    group: ?grouped.Group = null,
    control: Control,
    input_tokens: usize,
    geometry_key: u64,
};

/// Options/timing compatibility and generation identity are part of admission.
/// A 200-us server default is bounded further by the broker's earliest deadline.
pub fn submit(broker: *micro.Broker, allocator: std.mem.Allocator, io: std.Io, model: []const u8, generation: usize, session: Session, tokenizer: Tokenizer, gate: ?*std.atomic.Mutex, control: Control, groups: []const grouped.Group, options: grouped.Options, max_wait_us: u64, max_bytes: usize, max_pixels: u64, max_batch: usize) !?Result {
    const cfg = factory.getEmbeddingGemma2Config(session) orelse return null;
    if (groups.len == 0 or !options.prepare_ahead or (session.backend() != .native and session.backend() != .metal and session.backend() != .cuda)) return null;
    // Per-request hooks, borrowed state and result storage cannot be forwarded
    // as shared options to an execution spanning multiple callers.
    if (options.execution_lane != null or options.timings != null or options.video_decoder.telemetry != null or
        options.video_ahead != null or options.video_prepared != null or options.video_prepared_frames != null or
        options.video_observer != null or options.video_coefficients != null or options.video_inspection_scope != null or
        options.video_cache_pins != null or options.video_encoded != null or options.video_composition != null) return null;
    var general = false;
    for (groups) |group| {
        grouped.validateGroup(group, options) catch return null;
        if (group.title != null or (group.content[0] != .image and group.content[0] != .raster and group.content[0] != .audio)) general = true;
        if (group.content.len != 1 or (groups[0].content.len == 1 and @backingInt(std.meta.activeTag(group.content[0])) != @backingInt(std.meta.activeTag(groups[0].content[0])))) general = true;
    }
    if (session.backend() == .cuda) {
        const media_batch = if (factory.getEmbeddingGemma2CudaPolicy(session)) |policy| policy.media_batch else false;
        // Audio uses the shared prepared-group scheduler so CUDA keeps its
        // reference resampling and BF16 backbone instead of the F32 route.
        if (groups[0].content[0] == .audio and media_batch) general = true;
        if (general and !media_batch) return null;
        if (general) for (groups) |group| for (group.content) |part| switch (part) {
            .text, .image, .audio => {},
            else => return null,
        };
    }
    const audio_mode = !general and groups[0].content.len == 1 and groups[0].content[0] == .audio;
    if (!general and ((audio_mode and (!cfg.audio or !options.resident_audio)) or (!audio_mode and !cfg.vision))) return null;
    if (session.backend() == .cuda and !general and (audio_mode or grouped.imageCohortLimit(session) == 1)) return null;
    var capacity: usize = @min(@as(usize, 4), max_batch);
    if (capacity == 0) return error.InvalidImageBatch;
    try control.check();
    const payloads = try allocator.alloc(Ticket, groups.len);
    defer allocator.free(payloads);
    const shapes = try allocator.alloc(micro.Shape, groups.len);
    defer allocator.free(shapes);
    const identities = try allocator.alloc(micro.Identity, groups.len);
    defer allocator.free(identities);
    var effective_options = options;
    effective_options.max_audio_decode_working_bytes = audioDecodeLimitKey(groups, options);
    var raster_mode: ?bool = null;
    var largest_input: usize = 0;
    var largest_scratch: usize = 0;
    var largest_patches: usize = 0;
    var largest_sequence: usize = 0;
    var largest_decoded: usize = 0;
    for (groups, 0..) |group, index| {
        const dimensions = if (!general and !audio_mode) group.imageInfo(0) catch return null else null;
        shapes[index] = if (general) (groupShape(group) catch return null) else if (dimensions) |info| imageShape(group.content[0], info) catch return null else (try shape(group)).?;
        // General queue bytes include captions and raw buffers. A valid item
        // may fit the executor's encoded-media cap but exceed this queue cap.
        if (general and shapes[index].bytes > max_bytes) return null;
        if (!general and (group.content[0] == .audio) != audio_mode) return null;
        const raw = group.content[0] == .raster;
        if (raster_mode) |mode| {
            if (!general and mode != raw) return null;
        } else raster_mode = raw;
        const part = group.content[0];
        largest_input = @max(largest_input, shapes[index].bytes);
        if (audio_mode) largest_sequence = @max(largest_sequence, shapes[index].tokens);
        if (dimensions) |info| {
            if (grouped.boundedVision(session.backend())) {
                const geometry = try projector.embeddingGemma2ImageGeometry(info.width, info.height);
                largest_patches = @max(largest_patches, geometry.grid_x * geometry.grid_y);
                largest_sequence = @max(largest_sequence, geometry.tokenCount() + 4);
                if (!raw) largest_decoded = @max(largest_decoded, try std.math.mul(usize, try std.math.mul(usize, info.width, info.height), 3));
            } else largest_scratch = @max(largest_scratch, try projector.embeddingGemma2ImageScratch(info.width, info.height, 2 * 1024 * 1024 * 1024));
        }
        payloads[index] = .{ .session = session, .tokenizer = tokenizer, .gate = gate, .options = effective_options, .part = part, .group = if (general) group else null, .control = control, .input_tokens = shapes[index].tokens, .geometry_key = shapes[index].geometry_key };
        identities[index] = if (raw) .{ .item_id = part.raster.item_id, .source_fingerprint = part.raster.source_fingerprint, .page_number = part.raster.page_number } else .{};
    }
    // Plan against immutable policy limits without reserving GPU scratch.
    // A tighter policy decreases occupancy; an ineligible singleton retains
    // the original executor instead of making a previously valid call fail.
    capacity = if (general) capacity else if (audio_mode) try fittingAudioCapacity(session, capacity, largest_input, largest_sequence) else try fittingCapacity(session, capacity, largest_input, largest_scratch, largest_patches, largest_sequence, largest_decoded);
    if (capacity == 0) return null;
    const Probe = struct {
        fn canceled(ptr: *const anyopaque) bool {
            const value: *const Control = @ptrCast(@alignCast(ptr));
            value.check() catch return true;
            return false;
        }
    };
    const shared = std.heap.smp_allocator;
    const items = try broker.submitBatchControlled(Ticket, grouped.Result, io, shared, .{ .model = model, .generation = generation, .task = .embed, .schema = options.task_type, .option_key = imageOptionsKey(options), .resource_limit_bytes = effective_options.max_audio_decode_working_bytes, .transform = if (general) "gemma4-prepared-groups" else if (audio_mode) "gemma4-audio" else if (raster_mode.?) "gemma4-rgba" else "gemma4-encoded", .resource_class = if (session.backend() == .metal or session.backend() == .cuda) .gpu else .cpu }, .{ .mode = .native, .preferred_items = capacity, .max_items = capacity, .max_bytes = if (!general and raster_mode.?) 512 * 1024 * 1024 else max_bytes, .max_pixels = max_pixels, .max_tokens = if (general) 4 * 8192 else if (audio_mode) 4096 else 2048, .max_wait_us = max_wait_us }, shapes, identities, try deadline(io, control.deadline_ns), .{ .ptr = &control, .is_cancelled_fn = Probe.canceled }, payloads, broker, execute);
    defer {
        for (items) |item| switch (item.result) {
            .value => |value| shared.free(value.vector),
            .item_error => {},
        };
        shared.free(items);
    }
    const owned = try allocator.alloc(micro.ItemResult(grouped.Result), items.len);
    var copied: usize = 0;
    errdefer {
        for (owned[0..copied]) |item| switch (item.result) {
            .value => |value| allocator.free(value.vector),
            .item_error => {},
        };
        allocator.free(owned);
    }
    for (items, owned) |item, *dest| {
        dest.* = item;
        if (item.result == .value) dest.result.value.vector = try allocator.dupe(f32, item.result.value.vector);
        copied += 1;
    }
    try control.check();
    return .{ .allocator = allocator, .items = owned };
}

fn fittingCapacity(session: Session, ceiling: usize, largest_input: usize, largest_scratch: usize, patches: usize, sequence: usize, decoded: usize) !usize {
    var capacity = ceiling;
    while (capacity != 0) : (capacity -= 1) {
        const input_bytes = std.math.mul(usize, largest_input, capacity) catch return 0;
        const vision_bytes = @min(std.math.mul(usize, largest_scratch, capacity) catch return 0, 2 * 1024 * 1024 * 1024);
        const request = if (patches != 0 and grouped.boundedVision(session.backend())) try grouped.imageHeaderRunRequest(session.backend(), input_bytes, try std.math.mul(usize, decoded, capacity), capacity, sequence, patches) else grouped.imageRunRequest(session.backend(), input_bytes, 0, capacity, vision_bytes);
        if (try session.fitsRun(request)) break;
    }
    return capacity;
}

fn fittingAudioCapacity(session: Session, ceiling: usize, largest_input: usize, sequence: usize) !usize {
    var capacity = ceiling;
    while (capacity != 0) : (capacity -= 1) {
        const bytes = std.math.mul(usize, largest_input, capacity) catch return 0;
        const request = if (grouped.boundedVision(session.backend()))
            try grouped.preparedAudioRunRequest(session.backend(), bytes, 0, capacity, sequence)
        else
            grouped.audioRunRequest(session.backend(), bytes, 0, capacity);
        if (try session.fitsRun(request)) break;
    }
    return capacity;
}

fn deadline(io: std.Io, monotonic: ?u64) !?std.Io.Clock.Timestamp {
    const ns = monotonic orelse return null;
    const remaining = ns -| @import("antfly_platform").time.monotonicNs();
    if (remaining == 0) return error.Timeout;
    return std.Io.Clock.Timestamp.now(io, .awake).addDuration(.{ .raw = .fromNanoseconds(@intCast(remaining)), .clock = .awake });
}

fn execute(_: *anyopaque, items: []const micro.ExecuteItem) void {
    executeChecked(items) catch |err| {
        for (items) |item| item.slot.fail(err);
    };
}

fn embedSingleton(a: std.mem.Allocator, items: *const [1]micro.ExecuteItem, group: grouped.Group) !grouped.Result {
    var execution = micro.ExecutionControl{ .items = items };
    const ticket = items[0].payloadAs(Ticket);
    const control = ticket.control.withCheckpoint(&execution, micro.ExecutionControl.check);
    try control.check();
    return grouped.embed(a, ticket.session, ticket.tokenizer, group, ticket.options, ticket.gate, control);
}

fn executeChecked(items: []const micro.ExecuteItem) !void {
    if (items.len == 0 or items.len > 4) return error.InvalidImageBatch;
    const first = items[0].payloadAs(Ticket);
    if (first.group == null and first.part != .audio and @import("antfly_platform").env.getenvBool("ANTFLY_GEMMA4_IMAGE_BROKER_TRACE")) {
        std.debug.print("gemma4-image-cohort items={d} geometry={d}\n", .{ items.len, first.geometry_key });
    }
    var cohort = micro.ExecutionControl{ .items = items };
    var control = first.control;
    // Keep the Node's hard-interruption boundary, but use the cohort's live
    // members rather than letting one submitter cancel all peer requests.
    control.deadline_ns = null;
    control.cancellation = null;
    control.cancellation_grace_ns = null;
    control = control.withCheckpoint(&cohort, micro.ExecutionControl.check);
    control.io = items[0].control.io;
    const shared = std.heap.smp_allocator;
    var errors: [4]?anyerror = @splat(null);
    var counts: [4]usize = undefined;
    for (items, 0..) |item, index| counts[index] = item.payloadAs(Ticket).input_tokens;
    const batch: grouped.RasterBatchResult = if (first.group != null) blk: {
        var groups: [4]grouped.Group = undefined;
        for (items, 0..) |item, index| groups[index] = item.payloadAs(Ticket).group.?;
        const result = grouped.embedGroupCohort(shared, first.session, first.tokenizer, groups[0..items.len], first.options, first.gate, control, errors[0..items.len]) catch |err| {
            // Stage owners have fully drained before pressure falls back. A
            // valid singleton must not fail solely because a cohort is larger.
            if (err != error.BatchIncompatible and err != error.MemoryBudgetExceeded and err != error.ResourceLimitExceeded and err != error.ResourceTemporarilyUnavailable) return err;
            const vectors = try shared.alloc([]f32, items.len);
            @memset(vectors, &.{});
            errdefer {
                for (vectors) |vector| shared.free(vector);
                shared.free(vectors);
            }
            @memset(errors[0..items.len], null);
            for (groups[0..items.len], 0..) |group, index| {
                const singleton = embedSingleton(shared, items[index..][0..1], group) catch |failure| {
                    errors[index] = failure;
                    continue;
                };
                vectors[index] = singleton.vector;
                counts[index] = singleton.input_tokens;
            }
            break :blk .{ .vectors = vectors, .execution = .fallback };
        };
        defer shared.free(result.input_tokens);
        var execution = result.execution;
        // The scheduler preserves finished peers and shrinks prepared encoder
        // cohorts before returning pressure errors. Once its prepared owners
        // drain, retry only the failed items; completed towers never replay.
        for (groups[0..items.len], 0..) |group, index| {
            const failure = errors[index] orelse continue;
            if (failure != error.MemoryBudgetExceeded and failure != error.ResourceLimitExceeded and failure != error.ResourceTemporarilyUnavailable) continue;
            const singleton = embedSingleton(shared, items[index..][0..1], group) catch |err| {
                errors[index] = err;
                continue;
            };
            shared.free(result.vectors[index]);
            result.vectors[index] = singleton.vector;
            result.input_tokens[index] = singleton.input_tokens;
            errors[index] = null;
            execution = .fallback;
        }
        if (@import("antfly_platform").env.getenvBool("ANTFLY_GEMMA4_GROUP_BROKER_TRACE")) std.debug.print("gemma4-group-cohort items={d} execution={s}\n", .{ items.len, @tagName(execution) });
        @memcpy(counts[0..items.len], result.input_tokens);
        break :blk .{ .vectors = result.vectors, .execution = execution };
    } else if (first.part == .audio) blk: {
        var clips: [4]@import("audio_preparation.zig").Clip = undefined;
        for (items, 0..) |item, index| clips[index] = .{ .bytes = item.payloadAs(Ticket).part.audio.bytes, .decode_options = item.payloadAs(Ticket).part.audio.decode_options };
        const result = try grouped.embedAudios(shared, first.session, first.tokenizer, clips[0..items.len], first.options, first.gate, control, errors[0..items.len]);
        defer shared.free(result.input_tokens);
        @memcpy(counts[0..items.len], result.input_tokens);
        if (@import("antfly_platform").env.getenvBool("ANTFLY_GEMMA4_AUDIO_BROKER_TRACE")) std.debug.print("gemma4-audio-cohort items={d} execution={s}\n", .{ items.len, @tagName(result.execution) });
        break :blk .{ .vectors = result.vectors, .execution = result.execution };
    } else if (first.part == .raster) blk: {
        var rasters: [4]Raster = undefined;
        for (items, 0..) |item, index| rasters[index] = item.payloadAs(Ticket).part.raster;
        break :blk try grouped.embedRasters(shared, first.session, first.tokenizer, rasters[0..items.len], first.options, first.gate, control);
    } else blk: {
        var images: [4][]const u8 = undefined;
        for (items, 0..) |item, index| images[index] = item.payloadAs(Ticket).part.image;
        break :blk try grouped.embedImages(shared, first.session, first.tokenizer, images[0..items.len], first.options, first.gate, control, errors[0..items.len]);
    };
    defer shared.free(batch.vectors);
    // Publishing moves each owned vector to its waiting item. No GPU tensor
    // or caller arena escapes the synchronous executor lifetime.
    for (items, batch.vectors, errors[0..items.len], counts[0..items.len]) |item, vector, failure, tokens| {
        if (failure) |err| {
            shared.free(vector);
            item.slot.fail(err);
            continue;
        }
        item.control.check() catch |err| {
            shared.free(vector);
            item.slot.fail(err);
            continue;
        };
        item.slot.setValue(grouped.Result, .{ .vector = vector, .input_tokens = tokens }, switch (batch.execution) {
            .native_batch => .native_batch,
            .serial => .serial,
            .fallback => .fallback,
        });
    }
}

test "embeddinggemma2 image broker stops singleton fallback with a live peer" {
    try built_architectures.skipUnless(.gpt);
    var ticket: Ticket = undefined;
    ticket.control = .{};
    var stopped = std.atomic.Value(bool).init(true);
    var items: [2]micro.ExecuteItem = @splat(.{ .allocator = std.testing.allocator, .identity = .{}, .payload = &ticket, .slot = undefined });
    items[0].control.cancel_requested = &stopped;
    var cohort = micro.ExecutionControl{ .items = &items };
    try micro.ExecutionControl.check(&cohort);
    try std.testing.expectError(error.Canceled, embedSingleton(std.testing.allocator, items[0..1], .{ .content = &.{} }));
}

test "gemma4 image broker rejects mixed prompts and distinguishes rotated grids" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(try shape(.{ .content = &.{.{ .text = "query" }} }) == null);
    try std.testing.expect(try shape(.{ .content = &.{ .{ .text = "query" }, .{ .image = "" } } }) == null);
    try std.testing.expect(try shape(.{ .title = "title", .content = &.{.{ .image = "" }} }) == null);
    const wide = try projector.embeddingGemma2ImageGeometry(540, 270);
    const tall = try projector.embeddingGemma2ImageGeometry(270, 540);
    try std.testing.expectEqual(wide.tokenCount(), tall.tokenCount());
    try std.testing.expect(projector.embeddingGemma2GeometryKey(wide) != projector.embeddingGemma2GeometryKey(tall));
}

test "embeddinggemma2 image broker shares bounded plan without source staging inflation" {
    try built_architectures.skipUnless(.gpt);
    const tensor = @import("../backends/tensor.zig");
    const memory = @import("../runtime/tier/memory.zig");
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
    var session = Session{ .ptr = &dummy, .vtable = &.{ .run = Mock.run, .inputInfo = Mock.info, .outputInfo = Mock.info, .backend = Mock.backend, .close = Mock.close }, .run_admission = .{ .controller = &controller, .backend_class = .gpu, .static_workspace_bytes = 0, .limits = .{ .scratch_limit_bytes = 1536 * 1024 * 1024 }, .check_live_memory = false } };
    const scratch = try projector.embeddingGemma2ImageScratch(512, 512, 2 * 1024 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 2), try fittingCapacity(session, 4, 1024, scratch, 0, 0, 0));
    const geometry = try projector.embeddingGemma2ImageGeometry(512, 512);
    try std.testing.expectEqual(@as(usize, 4), try fittingCapacity(session, 4, 1024, scratch, geometry.grid_x * geometry.grid_y, geometry.tokenCount() + 4, 0));
    try std.testing.expectEqual(@as(usize, 4), try fittingCapacity(session, 4, 128 * 1024 * 1024, scratch, geometry.grid_x * geometry.grid_y, geometry.tokenCount() + 4, 0));

    session.run_admission.?.limits.scratch_limit_bytes = 4 * 1024 * 1024 * 1024;
    try std.testing.expectEqual(@as(usize, 4), try fittingCapacity(session, 4, 1024, scratch, 0, 0, 0));
    session.run_admission.?.limits.scratch_limit_bytes = 256 * 1024 * 1024;
    try std.testing.expectEqual(@as(usize, 0), try fittingCapacity(session, 4, 1024, scratch, 0, 0, 0));

    // Probing the short audio shape must use the same request as execution.
    session.run_admission.?.limits.scratch_limit_bytes = 925 * 1024 * 1024;
    try std.testing.expectEqual(@as(usize, 4), try fittingAudioCapacity(session, 4, 1024, 7));
    try std.testing.expectEqual(@as(usize, 0), try fittingAudioCapacity(session, 4, 1024, 1024));
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().scratchTotalBytes());
}

test "gemma4 audio broker bounds unknown lengths and rejects mixed modalities" {
    try built_architectures.skipUnless(.gpt);
    const value = (try shape(.{ .content = &.{.{ .audio = .{ .bytes = "encoded" } }} })).?;
    try std.testing.expectEqual(@as(usize, 1024), value.tokens);
    try std.testing.expectEqual(@as(usize, 7), value.bytes);
    const samples: [1600]f32 = @splat(0);
    const wav = try @import("audio.zig").wav.encodeInterleaved(std.testing.allocator, &samples, 1, .{ .audio_format = 1, .sample_rate = 16000, .bits_per_sample = 16 });
    defer std.testing.allocator.free(wav);
    const known = (try shape(.{ .content = &.{.{ .audio = .{ .bytes = wav } }} })).?;
    try std.testing.expectEqual(@as(usize, 7), known.tokens);
    try std.testing.expectEqual(wav.len, known.bytes);
    try std.testing.expect(try shape(.{ .content = &.{ .{ .text = "query" }, .{ .audio = .{ .bytes = "encoded" } } } }) == null);
}

// Decoder limits affect execution only for encoded audio. Image and PCM-only
// tickets can continue sharing cohorts regardless of this unused policy.
fn audioDecodeLimitKey(groups: []const grouped.Group, options: grouped.Options) usize {
    for (groups) |group| for (group.content) |part| {
        if (part == .audio) return options.max_audio_decode_working_bytes;
    };
    return (grouped.Options{}).max_audio_decode_working_bytes;
}

test "embeddinggemma2 broker decoder limits distinguish encoded audio cohorts" {
    try built_architectures.skipUnless(.gpt);
    const encoded = [_]grouped.Group{.{ .content = &.{.{ .audio = .{ .bytes = "encoded" } }} }};
    const text = [_]grouped.Group{.{ .content = &.{.{ .text = "caption" }} }};
    try std.testing.expect(audioDecodeLimitKey(&encoded, .{ .max_audio_decode_working_bytes = 1 }) != audioDecodeLimitKey(&encoded, .{ .max_audio_decode_working_bytes = 2 }));
    try std.testing.expect(audioDecodeLimitKey(&encoded, .{ .max_audio_decode_working_bytes = 0 }) != audioDecodeLimitKey(&text, .{}));
    try std.testing.expectEqual(audioDecodeLimitKey(&text, .{ .max_audio_decode_working_bytes = 1 }), audioDecodeLimitKey(&text, .{ .max_audio_decode_working_bytes = 2 }));
}

fn imageOptionsKey(options: grouped.Options) u64 {
    return (@as(u64, @intCast(options.max_tokens)) << 16) | (@as(u64, @intCast(options.dimensions)) * 64 + @as(u64, @backingInt(options.video_decoder.policy)) * 8 + @as(u64, @intFromBool(options.resident_audio)) * 4 + @as(u64, @intFromBool(options.resident_images)) * 2 + @intFromBool(options.prepare_ahead));
}

test "gemma4 image broker isolates expanded token limits" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(imageOptionsKey(.{ .max_tokens = 256 }) != imageOptionsKey(.{ .max_tokens = 512 }));
    try std.testing.expect(imageOptionsKey(.{ .dimensions = 128 }) != imageOptionsKey(.{ .dimensions = 768 }));
}

test "embeddinggemma2 prepared broker accounts mixed and video groups before decoding" {
    try built_architectures.skipUnless(.gpt);
    const pixels: [16]u8 = @splat(0);
    const pcm: [321]f32 = @splat(0);
    const group = grouped.Group{ .title = "title", .content = &.{
        .{ .text = "caption" },
        .{ .raster = .{ .bytes = &pixels, .width = 2, .height = 2, .stride_bytes = 8, .format = .rgba8 } },
        .{ .pcm = .{ .samples = &pcm, .sample_rate = 16000 } },
    } };
    const header = try groupShape(group);
    try std.testing.expectEqual(@as(usize, 5 + 7 + 16 + 321 * 4), header.bytes);
    try std.testing.expectEqual(@as(u64, 4), header.pixels);
    try std.testing.expect(header.tokens <= 8192);
    // Invalid coded payloads have not entered decode or acquired device scratch.
    const parts = [_]grouped.Part{ .{ .video = "coded bytes" }, .{ .text = "caption" } };
    try std.testing.expectError(error.InvalidVideoReaderSelection, groupShape(.{ .content = &parts }));
    const inspection = @import("embedding_gemma2_video.zig").PixelInspection{ .bytes = parts[0].video, .pixels = 320 * 240 };
    const metadata = grouped.GroupMedia{ .videos = .{ .items = &.{&inspection} } };
    const video = try groupShape(.{ .content = &parts, .media = &metadata });
    try std.testing.expectEqual(@as(u64, 320 * 240), video.pixels);
    try std.testing.expectEqual(@as(usize, 8192), video.tokens);
    try std.testing.expectEqual(@as(usize, 18), video.bytes);

    const Width = struct {
        fn record(_: *anyopaque, batch: []const micro.ExecuteItem) void {
            for (batch) |item| item.slot.setValue(usize, batch.len, .serial);
        }
    };
    const a = std.testing.allocator;
    var broker = micro.Broker.init(a);
    defer broker.deinit();
    for ([_]u64{ 2 * video.pixels - 1, 2 * video.pixels }, [_]usize{ 1, 2 }) |limit, expected_width| {
        const results = try broker.submitBatchControlled(usize, usize, std.testing.io, a, .{ .model = "video", .task = .embed, .resource_class = .cpu }, .{ .mode = .native, .preferred_items = 2, .max_items = 2, .max_pixels = limit }, &.{ video, video }, &.{ .{}, .{} }, null, .{}, &.{ 0, 1 }, &broker, Width.record);
        defer a.free(results);
        for (results) |row| try std.testing.expectEqual(expected_width, row.result.value);
    }
}

const built_architectures = @import("../architectures/built.zig");
