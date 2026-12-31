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

const memory = @import("../runtime/tier/memory.zig");
const Submission = @import("../execution/submission.zig").Scope;
const PendingSubmission = @import("../execution/submission.zig").Pending;
const std = @import("std");
const audio = @import("../pipelines/audio.zig");
const inference_audio = @import("inference_audio");
const platform = @import("antfly_platform");
const image = @import("../pipelines/image.zig");
const antfly_image = @import("antfly_image");
const ops = @import("../ops/ops.zig");
const gguf_metadata = @import("../gguf/metadata.zig");
const gguf_format = @import("../gguf/format.zig");
const hf_weights = @import("gemma4_hf_weights.zig");
const embedding_gemma2_resample = @import("embedding_gemma2_resample.zig");
const logmel_plan = @import("audio_logmel_plan.zig");
const fft512 = @import("audio_fft512.zig");
const gemma4_mel_sparse = @import("gemma4_mel_sparse.zig");
const tensor_store_mod = @import("../models/tensor_store.zig");
const weight_source_mod = @import("../models/weight_source.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
const activations = @import("../backends/activations.zig");
const projector_format_mod = @import("projector_format.zig");

const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;
const prompt_rows = @import("../execution/decoder_prefill.zig");

fn cudaProjectorResidency(cb: *const ComputeBackend) bool {
    if (comptime !@import("build_options").enable_cuda) return false;
    const compute: *const @import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    return @import("../ops/cuda/families/gemma4/compute.zig").projectorResidencyRequested(compute);
}

fn cudaNativePlanSelected(cb: *const ComputeBackend) bool {
    if (comptime !@import("build_options").enable_cuda) return false;
    return @import("../ops/cuda/cuda_compute.zig").CudaCompute.nativePrefillPolicySelected(cb);
}

const default_spatial_merge_size: usize = @intCast(
    projector_format_mod.gemma4_spatial_merge_size,
);
pub const video_tokens_per_frame: usize = 70;
/// Maximum pooled image rows produced by the ordinary image processor.
/// Scheduling uses the same bound before decoding or projecting the image.
pub const default_max_image_tokens: usize = 280;
/// The soft-token budgets the Gemma 4 image processor takes
/// (`image_processor.max_soft_tokens`); a checkpoint's processor names one of
/// them as its default.
pub const image_token_budgets = [_]usize{ 70, 140, 280, 560, 1120 };

pub fn isImageTokenBudget(tokens: usize) bool {
    return std.mem.indexOfScalar(usize, &image_token_budgets, tokens) != null;
}
const default_max_direct_audio_tokens: usize = 16_384;

pub const ProjectedImages = struct {
    allocator: std.mem.Allocator,
    embeddings: []f32,
    tokens_per_image: []usize,
    hidden_size: usize,
    batches_executed: usize = 0,
    max_batch_executed: usize = 0,

    pub fn promptRows(self: *const ProjectedImages) prompt_rows.ProjectedInputRows {
        return .{ .rows_per_item = self.tokens_per_image, .width = self.hidden_size, .source = .{ .host = self.embeddings } };
    }

    pub fn deinit(self: *ProjectedImages) void {
        self.allocator.free(self.embeddings);
        self.allocator.free(self.tokens_per_image);
    }
};

/// Owned projected rows in input order. The creating backend must outlive this value.
pub const ResidentProjectedImages = struct {
    /// Semantic producer attestation only. Physical provenance and lifetime
    /// still require the actual backend/runtime owner checks at handoff.
    pub const OutputOwnership = enum { unknown, completed_fresh_destination };
    allocator: std.mem.Allocator,
    backend: *const ComputeBackend,
    embeddings: CT,
    tokens_per_image: []usize,
    hidden_size: usize,
    batches_executed: usize,
    max_batch_executed: usize,
    output_ownership: OutputOwnership = .unknown,

    pub fn promptRows(self: *const ResidentProjectedImages) prompt_rows.ProjectedInputRows {
        return .{ .rows_per_item = self.tokens_per_image, .width = self.hidden_size, .source = .{ .resident = .{ .backend = self.backend, .rows = self.embeddings } } };
    }

    pub fn deinit(self: *ResidentProjectedImages) void {
        self.backend.free(self.embeddings);
        self.allocator.free(self.tokens_per_image);
    }
};
const ResidentImage = struct { embeddings: CT, tokens: usize };

/// Own one projected still-image input across prompt expansion/assembly.
/// Resident math starts at the original early phase. A host request is only
/// prepared after video prompt expansion; this retains original failure and
/// allocation order rather than executing a producer merely to query a shape.
pub const PromptImageInput = struct {
    backend: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector: *ProjectorStore,
    images: []const []const u8,
    data: union(enum) { empty, host_pending, host: ProjectedImages, resident: ResidentProjectedImages },

    pub fn begin(backend: *const ComputeBackend, allocator: std.mem.Allocator, projector: *ProjectorStore, images: []const []const u8) !PromptImageInput {
        const placement = prompt_rows.PromptEmbeddingRows.projectionPlacement(backend, images.len, 8, false);
        return .{ .backend = backend, .allocator = allocator, .projector = projector, .images = images, .data = switch (placement) {
            .none => .empty,
            .host => .host_pending,
            .resident => .{ .resident = try encodeProjectedImagesResident(backend, allocator, projector, images) },
        } };
    }

    pub fn prepareHost(self: *PromptImageInput) !void {
        if (self.data == .host_pending) self.data = .{ .host = try encodeProjectedImages(self.backend, self.allocator, self.projector, self.images) };
    }

    pub fn rows(self: *const PromptImageInput) !?prompt_rows.ProjectedInputRows {
        return switch (self.data) {
            .empty => null,
            .host_pending => error.ProjectedInputNotPrepared,
            .host => |*value| value.promptRows(),
            .resident => |*value| value.promptRows(),
        };
    }

    /// Register at the original later host-projection phase, before video
    /// prompt retirement. The single owner remains safe if a prior error skips
    /// that phase; deinit below then consumes whatever was actually prepared.
    pub fn releaseHost(self: *PromptImageInput) void {
        if (self.data == .host) {
            self.data.host.deinit();
            self.data = .empty;
        }
    }

    pub fn deinit(self: *PromptImageInput) void {
        switch (self.data) {
            .host => |*value| value.deinit(),
            .resident => |*value| value.deinit(),
            .empty, .host_pending => {},
        }
        self.data = .empty;
    }
};

pub const ProjectedAudio = struct {
    allocator: std.mem.Allocator,
    embeddings: []f32,
    tokens_per_audio: []usize,
    hidden_size: usize,
    resident: ?prompt_rows.ProjectedInputRows.Resident = null,

    pub fn promptRows(self: *const ProjectedAudio) prompt_rows.ProjectedInputRows {
        return .{
            .rows_per_item = self.tokens_per_audio,
            .width = self.hidden_size,
            .source = if (self.resident) |value| .{ .resident = value } else .{ .host = self.embeddings },
        };
    }

    pub fn deinit(self: *ProjectedAudio) void {
        if (self.resident) |resident| resident.backend.free(resident.rows);
        self.allocator.free(self.embeddings);
        self.allocator.free(self.tokens_per_audio);
    }
};

const Config = struct {
    text_hidden: usize,
    vision_hidden: usize,
    intermediate_size: usize,
    block_count: usize,
    head_count: usize,
    direct_unified: bool = false,
    embedding_gemma2_f32_attention: bool = false,
    require_prepared_vision: bool = false,
    video_batch_after_first: bool = false,
    image_size: usize,
    patch_size: usize,
    layer_norm_eps: f32,
    rope_theta: f32 = 100.0,
    image_mean: [3]f32,
    image_std: [3]f32,
    spatial_merge_size: usize = default_spatial_merge_size,
    max_image_tokens: usize = default_max_image_tokens,
    position_embeddings_per_axis: usize = 0,
    /// Score planes one attention call holds, when the Metal source
    /// arithmetic splits a larger budget's heads (see
    /// `diffusion_gemma_vision.scorePlaneChunk`); every head otherwise.
    source_score_planes: usize = std.math.maxInt(usize),

    fn maxPatchCount(self: Config) usize {
        return self.max_image_tokens * self.spatial_merge_size * self.spatial_merge_size;
    }
};

const AudioConfig = struct {
    source_scalar_storage: ops.SourceScalarStorage = .full_f32,
    text_hidden: usize,
    audio_hidden: usize,
    output_hidden: usize,
    intermediate_size: usize,
    block_count: usize,
    head_count: usize,
    direct_unified: bool = false,
    raw_samples_per_token: usize = 640,
    max_direct_audio_tokens: usize = default_max_direct_audio_tokens,
    mel_bins: usize,
    layer_norm_eps: f32,
    max_audio_samples: usize = 480_000,
    reject_audio_truncation: bool = false,
    audio_decode_options: audio.DecodeOptions = .{},
    max_audio_decode_working_bytes: usize = audio.default_decode_working_bytes,
    conv_channels0: usize = 128,
    conv_channels1: usize = 32,
    conv_kernel_size: usize = 5,
    residual_weight: f32 = 0.5,
    attention_chunk_size: usize = 12,
    attention_context_left: usize = 13,
    attention_context_right: usize = 0,
    attention_logit_cap: f32 = 50.0,
    attention_invalid_logits_value: f32 = -1.0e9,
    exclude_farthest_key: bool = false,
    gradient_clipping: f32 = 1.0e10,

    fn headDim(self: AudioConfig) usize {
        return self.audio_hidden / self.head_count;
    }
};

pub const Geometry = struct {
    batches: usize = 1,
    width: usize,
    height: usize,
    grid_x: usize,
    grid_y: usize,
    pooled_x: usize,
    pooled_y: usize,

    pub fn tokenCount(self: Geometry) usize {
        return self.batches * self.pooled_x * self.pooled_y;
    }
};

pub const LoadedF32 = struct {
    store: ?*tensor_store_mod.GgufStore,
    name: []const u8,
    weight: ?weight_source_mod.LoadedWeight = null,
    converted: ?Tensor = null,
    data: []const f32,
    shape: []const i64,

    pub fn deinit(self: *LoadedF32) void {
        if (self.converted) |*converted| converted.deinit();
        if (self.weight) |*weight| weight.deinit();
        if (self.store) |store| store.discardTensorFileCache(self.name);
    }
};

pub fn isSupportedImageProjectorPath(allocator: std.mem.Allocator, projector_path: []const u8) !bool {
    return switch (try projector_format_mod.detectPath(allocator, projector_path)) {
        .clip_gemma4_image, .clip_gemma4_image_audio => true,
        else => false,
    };
}

pub fn isSupportedImageProjectorFile(file: *const gguf_format.File) bool {
    return switch (projector_format_mod.detectFile(file)) {
        .clip_gemma4_image, .clip_gemma4_image_audio => true,
        else => false,
    };
}

/// Run Gemma 4's external GGUF vision projector.
///
/// This supports the `gemma4v` image projector path and the `gemma4uv`
/// combined image/audio projector metadata used by Gemma 4 12B.
pub fn encodeProjectedImages(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector: *ProjectorStore,
    images: []const []const u8,
) !ProjectedImages {
    return encodeProjectedImagesWithResample(cb, allocator, projector, images, null);
}

pub fn encodeProjectedImagesWithResample(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector: *ProjectorStore,
    images: []const []const u8,
    resample: ?image.Resample,
) !ProjectedImages {
    var weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    return encodeProjectedImagesWithWeights(cb, allocator, &weights, images, resample);
}

/// Project GGUF images without exporting features to the host. Geometry cohorts
/// share the encoder; the returned rows remain in the original image order.
pub fn encodeProjectedImagesResident(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector: *ProjectorStore,
    images: []const []const u8,
) !ResidentProjectedImages {
    if (images.len == 0 or images.len > 8) return error.InvalidImageBatch;
    var weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    const cfg = try parseConfig(&projector.gguf.parsed);
    var prepared: [8]PreparedImage = undefined;
    var initialized: usize = 0;
    defer for (prepared[0..initialized]) |item| item.deinit();
    for (images, prepared[0..images.len]) |bytes, *item| {
        try cb.checkExecutionControl();
        const decoded = try image.decode(allocator, bytes);
        defer decoded.deinit(allocator);
        item.* = try prepareImageView(allocator, &weights, cfg, .{ .data = decoded.data, .width = decoded.width, .height = decoded.height, .format = .rgb8 });
        initialized += 1;
    }
    return encodePreparedImagesResidentWithWeights(cb, allocator, &weights, cfg, prepared[0..initialized], .{});
}

pub const ProjectedVideo = struct {
    images: ResidentProjectedImages,
    timestamps_us: []i64,
    stats: DecodeStats,

    pub const DecodeStats = struct {
        selected_frames: usize,
        /// Display callbacks and payload bytes submitted to the hardware parser.
        decoded_frames: ?usize = null,
        compressed_bytes: ?usize = null,
        /// Portable replay counts source reads, including dependency probes.
        decoder_source_bytes: ?u64 = null,

        fn fromNvdec(stats: @import("../ops/cuda/video.zig").Stats) DecodeStats {
            return .{ .selected_frames = stats.selected_frames, .decoded_frames = stats.decoded_frames, .compressed_bytes = stats.compressed_bytes };
        }
    };
    pub fn deinit(self: *ProjectedVideo) void {
        self.images.allocator.free(self.timestamps_us);
        self.images.deinit();
    }
};

/// Both decoders resize displayed RGB with this video-specific policy.
fn videoResample(cb: *const ComputeBackend, cfg: Config) image.Resample {
    if (comptime !@import("build_options").enable_cuda) return .bilinear;
    if (!cb.isDirect(.cuda) or cfg.patch_size != 16 or
        !std.mem.eql(f32, &cfg.image_mean, &.{ 0, 0, 0 }) or
        !std.mem.eql(f32, &cfg.image_std, &.{ 1, 1, 1 })) return .bilinear;
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (compute.ctx.info.compute_major >= 8 and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_VIDEO_BICUBIC", true))
        return .torchvision_bicubic;
    return .bilinear;
}

fn subsequentLongVideoBatch(projected_batches: usize, frames: usize, planned_frames: usize) bool {
    return projected_batches > 0 and frames == 4 and planned_frames >= 24;
}

test "Gemma4 long video selects wide scores only after a full projection" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(!subsequentLongVideoBatch(0, 4, 24));
    try std.testing.expect(!subsequentLongVideoBatch(1, 2, 24));
    try std.testing.expect(!subsequentLongVideoBatch(3, 4, 16));
    try std.testing.expect(subsequentLongVideoBatch(1, 4, 24));
}

/// Decode one bounded MP4 clip and project each selected frame directly from
/// CUDA memory. An admitted request may also retain one batch of host patch
/// values to identify exact repeated video projector inputs.
pub fn encodeProjectedVideoResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, projector: *ProjectorStore, bytes: []const u8, grow_automatic_scratch: bool) !ProjectedVideo {
    return encodeProjectedVideoWithSession(cb, allocator, projector, bytes, grow_automatic_scratch, null);
}

pub fn encodeProjectedVideoWithSession(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector: *ProjectorStore,
    bytes: []const u8,
    grow_automatic_scratch: bool,
    session: ?@import("../backends/session.zig").Session,
) !ProjectedVideo {
    return encodeProjectedVideoWithBudget(cb, allocator, projector, bytes, grow_automatic_scratch, session, null);
}

pub fn encodeProjectedVideoWithBudget(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector: *ProjectorStore,
    bytes: []const u8,
    grow_automatic_scratch: bool,
    session: ?@import("../backends/session.zig").Session,
    run_budget: ?*memory.RunBudget,
) !ProjectedVideo {
    if (comptime !@import("build_options").enable_cuda or @import("builtin").os.tag != .linux) return error.UnsupportedVideoBackend;
    if (!cb.isDirect(.cuda) or !cb.supportsCopyRows2D()) return error.UnsupportedVideoBackend;
    const video = @import("../ops/cuda/video.zig");
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const compute: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
    compute.ctx.video_cache_budget.grow_automatic_scratch = grow_automatic_scratch;
    // Surfaces held over the cap would refuse the next run, so don't retain them.
    defer {
        compute.ctx.video_cache_budget.grow_automatic_scratch = false;
        if (compute.ctx.video_cache_budget.exceedsScratchCap()) _ = compute.ctx.evictVideoDecoder() catch 0;
    }
    var weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    var cfg = try parseConfig(&projector.gguf.parsed);
    cfg.max_image_tokens = video_tokens_per_frame;
    const max_frames = @import("antfly_video").packet_sampling.gemma4_max_frames;
    const max_video_batch = 8;
    const State = struct {
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        weights: *ProjectorWeights,
        cfg: Config,
        preprocess: ?video.Preprocessor = null,
        resample: image.Resample,
        output: ?CT = null,
        tokens: [max_frames]usize = undefined,
        timestamps: [max_frames]i64 = undefined,
        count: usize = 0,
        rows: usize = 0,
        planned_frames: usize = 0,
        pending: [max_video_batch]PendingFrame = undefined,
        // During bicubic batched NVDEC the resize kernel writes each frame's
        // final patch rows directly into the matrix consumed by the projector.
        patch_batch: ?CT = null,
        direct_patch_batches: bool = false,
        direct_patch_frames: usize = 0,
        pending_count: usize = 0,
        geometry: ?Geometry = null,
        capacity: usize,
        batches: usize = 0,
        max_batch: usize = 0,

        reuse_enabled: bool,
        previous_pixels: ?[]f32 = null,
        previous_geometry: Geometry = undefined,
        previous_count: usize = 0,
        previous_rows: [max_video_batch]usize = undefined,

        trace_phases: bool,
        prepare_ns: u64 = 0,
        project_ns: u64 = 0,
        patch_assembly_ns: u64 = 0,
        projection_ns: u64 = 0,
        row_assembly_ns: u64 = 0,
        staging_event: @import("../ops/cuda/driver.zig").CUevent,

        session: ?@import("../backends/session.zig").Session,
        run_budget: ?*memory.RunBudget,
        batch_charge: ?memory.Estimate = null,
        batch_permit: ?@import("../backends/session.zig").RunPermit = null,
        reuse_charge: ?memory.Estimate = null,

        fn prepareBatch(raw: *anyopaque, frames: usize) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const gpu: *cuda.CudaCompute = @ptrCast(@alignCast(self.cb.ptr));
            if (self.session) |source| {
                // The qualified 24-frame schedule is the 1152-wide tower's
                // (Gemma 4 26B), whichever decoder runtime serves it.
                const qualified = frames == 24 and self.run_budget != null and
                    self.cfg.vision_hidden == 1152 and self.cfg.head_count == 16;
                self.direct_patch_batches = qualified and self.resample == .torchvision_bicubic and
                    self.cb.vtable.sliceRows2D == gpu.computeBackend().vtable.sliceRows2D and !self.cfg.direct_unified and platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_VIDEO_DIRECT_PATCH_BATCH");
                const four_frames = platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_VIDEO_BATCH_FOUR", qualified);
                const batch_override = platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_VIDEO_BATCH_SIZE");
                const requested = std.math.clamp(batch_override orelse @as(usize, if (four_frames) 4 else 2), 1, max_video_batch);
                const explicit_batch = four_frames or batch_override != null;
                if (!self.cfg.direct_unified and (cudaNativePlanSelected(self.cb) or explicit_batch)) {
                    const patch_width = try std.math.mul(usize, self.cfg.patch_size, self.cfg.patch_size * 3);
                    const bytes_per_patch = try std.math.mul(usize, patch_width, 2 * @sizeOf(f32));
                    var capacity: usize = requested;
                    while (capacity >= 2) : (capacity /= 2) {
                        const patches = try std.math.mul(usize, self.cfg.maxPatchCount(), capacity);
                        const ingress_bytes = try std.math.mul(usize, patches, bytes_per_patch);
                        const scratch = try std.math.add(usize, ingress_bytes, try imageScratchBytes(self.cfg, patches));
                        if (explicit_batch) if (self.run_budget) |budget| {
                            const estimate = memory.Estimate{ .prompt_tokens = 0, .retained_tokens = 0, .kv_bytes = 0, .kv_tier = .host, .scratch_bytes = scratch, .scratch_tier = .backend };
                            budget.reserveEstimate(estimate) catch continue;
                            self.batch_charge = estimate;
                        };
                        self.batch_permit = source.withAdmissionControl(self.cb.execution_control).admitRetainedMedia(0, scratch) catch {
                            if (self.batch_charge) |estimate| self.run_budget.?.releaseEstimate(estimate);
                            self.batch_charge = null;
                            try self.cb.checkExecutionControl();
                            continue;
                        };
                        self.capacity = capacity;
                        break;
                    }
                }
            }
            // Keep the previous joined input and the next comparison input at most.
            // If the caller cannot admit both, ordinary resident projection still fits.
            if (self.run_budget) |budget| {
                if (platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_VIDEO_REUSE_BATCH")) {
                    const lanes = try std.math.mul(usize, self.cfg.maxPatchCount(), self.capacity);
                    const pixels = try std.math.mul(usize, lanes, self.cfg.patch_size * self.cfg.patch_size * 3);
                    const estimate = memory.Estimate{ .prompt_tokens = 0, .retained_tokens = 0, .kv_bytes = 0, .kv_tier = .host, .scratch_bytes = try std.math.mul(usize, pixels, 2 * @sizeOf(f32)), .scratch_tier = .host };
                    if (budget.reserveEstimate(estimate)) |_| {
                        self.reuse_charge = estimate;
                    } else |_| {}
                }
            }
            self.reuse_enabled = self.reuse_charge != null;
        }

        fn ready(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const c: *cuda.CudaCompute = @ptrCast(@alignCast(self.cb.ptr));
            try c.ctx.driver.check(c.ctx.synchronizeEventResult(self.staging_event));
        }

        const PendingFrame = struct { patches: CT, timestamp: i64, repetitions: usize };

        fn flush(self: *@This()) !void {
            const count = self.pending_count;
            if (count == 0) return;
            const begin = if (self.trace_phases) platform.time.monotonicNs() else 0;
            const g = self.geometry.?;
            const patch_rows = g.grid_x * g.grid_y;
            const patch_width = self.cfg.patch_size * self.cfg.patch_size * 3;
            const patches = if (count == 1) self.pending[0].patches else if (self.patch_batch) |storage|
                try self.cb.sliceRows2D(self.allocator, storage, 0, count * patch_rows, patch_width)
            else joined: {
                const merged = (try self.cb.allocUninitF32Shape(&.{ @intCast(count * patch_rows), @intCast(patch_width) })) orelse return error.UnsupportedVideoBackend;
                errdefer self.cb.free(merged);
                for (self.pending[0..count], 0..) |entry, slot| {
                    if (!try self.cb.copyRows2D(self.allocator, merged, slot * patch_rows, entry.patches, 0, patch_rows, patch_width))
                        return error.UnsupportedVideoBackend;
                }
                break :joined merged;
            };
            defer if (count != 1) self.cb.free(patches);
            var current_pixels: ?[]f32 = null;
            defer if (current_pixels) |values| self.allocator.free(values);
            const matches = if (self.reuse_enabled and patch_rows <= self.cfg.maxPatchCount() and (self.count != 0 or count < self.planned_frames)) same: {
                current_pixels = try self.cb.toFloat32(patches, self.allocator);
                const previous = self.previous_pixels orelse break :same false;
                break :same count == self.previous_count and std.meta.eql(self.previous_geometry, g) and
                    std.mem.eql(u8, std.mem.sliceAsBytes(previous), std.mem.sliceAsBytes(current_pixels.?));
            } else false;
            // A four-frame batch that really runs after the first repays the
            // wider vision score schedule. Reused rows never enter the tower.
            var batch_cfg = self.cfg;
            batch_cfg.video_batch_after_first = subsequentLongVideoBatch(self.batches, count, self.planned_frames);
            const projection_start = if (self.trace_phases) timed: {
                try self.cb.synchronize();
                const now = platform.time.monotonicNs();
                self.patch_assembly_ns += now - begin;
                break :timed now;
            } else 0;
            const projected: ResidentImage = if (matches)
                .{ .embeddings = self.output.?, .tokens = self.tokens[0] }
            else
                try encodeResidentPatchBatch(self.cb, self.allocator, self.weights, batch_cfg, patches, g, count, self.resample == .torchvision_bicubic);
            const assembly_start = if (self.trace_phases) timed: {
                try self.cb.synchronize();
                const now = platform.time.monotonicNs();
                self.projection_ns += now - projection_start;
                break :timed now;
            } else 0;
            const distinct = for (self.pending[0..count]) |entry| {
                if (entry.repetitions != 1) break false;
            } else true;
            const direct = distinct and self.planned_frames == count and self.count == 0;
            defer if (!direct and !matches) self.cb.free(projected.embeddings);
            if (direct) self.output = projected.embeddings;
            if (self.output == null) self.output = (try self.cb.allocUninitF32Shape(&.{ @intCast(self.planned_frames * projected.tokens), @intCast(self.cfg.text_hidden) })) orelse return error.UnsupportedVideoBackend;
            const contiguous = distinct and !matches and !direct;
            if (contiguous) {
                if (count > self.planned_frames - self.count or (self.count != 0 and self.tokens[0] != projected.tokens)) return error.InvalidVideoGeometry;
                if (!try self.cb.copyRows2D(self.allocator, self.output.?, self.rows, projected.embeddings, 0, count * projected.tokens, self.cfg.text_hidden))
                    return error.UnsupportedVideoBackend;
            }
            for (self.pending[0..count], 0..) |entry, slot| {
                const source_row = if (matches) self.previous_rows[slot] else slot * projected.tokens;
                if (!matches) self.previous_rows[slot] = self.rows;
                if (entry.repetitions == 0 or entry.repetitions > self.planned_frames - self.count or (self.count != 0 and self.tokens[0] != projected.tokens)) return error.InvalidVideoGeometry;
                for (0..entry.repetitions) |_| {
                    if (!direct and !contiguous and !try self.cb.copyRows2D(self.allocator, self.output.?, self.rows, projected.embeddings, source_row, projected.tokens, self.cfg.text_hidden))
                        return error.UnsupportedVideoBackend;
                    self.tokens[self.count] = projected.tokens;
                    self.timestamps[self.count] = entry.timestamp;
                    self.count += 1;
                    self.rows += projected.tokens;
                }
            }
            for (self.pending[0..count]) |entry| self.cb.free(entry.patches);
            self.pending_count = 0;
            if (!matches) {
                if (self.previous_pixels) |values| self.allocator.free(values);
                self.previous_pixels = current_pixels;
                current_pixels = null;
                self.previous_geometry = g;
                self.previous_count = count;
                self.batches += 1;
            }
            if (self.trace_phases) {
                try self.cb.synchronize();
                const now = platform.time.monotonicNs();
                self.row_assembly_ns += now - assembly_start;
                self.project_ns += now - begin;
            }
            self.max_batch = @max(self.max_batch, count);
        }

        fn check(user_data: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(user_data));
            try self.cb.checkExecutionControl();
        }
        fn consume(user_data: *anyopaque, frame: video.Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(user_data));
            const display = try frame.displaySize();
            const g = targetGeometry(self.cfg, display[0], display[1]);
            if (self.geometry) |previous| if (!std.meta.eql(previous, g)) {
                try self.flush();
                if (self.patch_batch) |storage| self.cb.free(storage);
                self.patch_batch = null;
            };
            self.geometry = g;
            const gpu_compute: *cuda.CudaCompute = @ptrCast(@alignCast(self.cb.ptr));
            if (frame.planned_frames == 0 or frame.planned_frames > max_frames or (self.planned_frames != 0 and self.planned_frames != frame.planned_frames)) return error.UnsupportedVideoFormat;
            self.planned_frames = frame.planned_frames;
            const begin = if (self.trace_phases) platform.time.monotonicNs() else 0;
            if (self.preprocess == null) self.preprocess = try video.Preprocessor.init(self.allocator, &gpu_compute.ctx);
            const patches = if (self.resample == .torchvision_bicubic) resized: {
                const raster = frame.rasterSize();
                const rgb = try self.preprocess.?.rgb8Gemma4(gpu_compute, frame);
                defer self.cb.free(rgb);
                try gpu_compute.ctx.recordEvent(self.staging_event);
                if (self.direct_patch_batches and self.capacity > 1) {
                    const rows = g.grid_x * g.grid_y;
                    const width = self.cfg.patch_size * self.cfg.patch_size * 3;
                    if (self.patch_batch == null) self.patch_batch = (try self.cb.allocUninitF32Shape(&.{ @intCast(self.capacity * rows), @intCast(width) })) orelse return error.UnsupportedVideoBackend;
                    const destination = try self.cb.sliceRows2D(self.allocator, self.patch_batch.?, self.pending_count * rows, rows, width);
                    errdefer self.cb.free(destination);
                    try gpu_compute.preprocessResidentRgbInto(rgb, raster[0], raster[1], @intCast(g.width), @intCast(g.height), destination);
                    self.direct_patch_frames += 1;
                    break :resized destination;
                }
                break :resized try gpu_compute.preprocessResidentRgb(rgb, raster[0], raster[1], @intCast(g.width), @intCast(g.height), if (self.cfg.direct_unified) .channel_planar_unit else .channel_planar_centered);
            } else direct: {
                const owned = try self.preprocess.?.patches(self.cb, frame, @intCast(g.width), @intCast(g.height), @intCast(self.cfg.patch_size), self.cfg.image_mean, self.cfg.image_std);
                errdefer self.cb.free(owned);
                try gpu_compute.ctx.recordEvent(self.staging_event);
                break :direct owned;
            };
            self.pending[self.pending_count] = .{ .patches = patches, .timestamp = frame.timestamp_us, .repetitions = frame.repetitions };
            self.pending_count += 1;
            if (self.trace_phases) {
                try self.cb.synchronize();
                self.prepare_ns += platform.time.monotonicNs() - begin;
            }
            if (self.pending_count == self.capacity) try self.flush();
        }
    };
    const staging_event = try compute.ctx.createStreamEvent();
    defer _ = compute.ctx.driver.fns.cuEventDestroy(staging_event);
    var state = State{ .trace_phases = platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_VIDEO_TRACE_PHASES"), .session = session, .run_budget = run_budget, .reuse_enabled = false, .staging_event = staging_event, .cb = cb, .allocator = allocator, .weights = &weights, .cfg = cfg, .resample = videoResample(cb, cfg), .capacity = 1 };
    defer if (state.batch_charge) |estimate| run_budget.?.releaseEstimate(estimate);
    defer if (state.batch_permit) |*permit| {
        compute.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
        permit.deinit();
    };
    defer if (state.reuse_charge) |estimate| run_budget.?.releaseEstimate(estimate);
    defer if (state.previous_pixels) |values| allocator.free(values);
    defer if (state.preprocess) |*preprocess| preprocess.deinit();
    defer {
        for (state.pending[0..state.pending_count]) |entry| cb.free(entry.patches);
        if (state.patch_batch) |storage| cb.free(storage);
        if (state.output) |out| cb.free(out);
    }
    errdefer compute.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    const begin = if (state.trace_phases) platform.time.monotonicNs() else 0;
    const stats = try video.decodeMp4Sampled(allocator, &compute.ctx, bytes, .{ .context = &state, .consume = State.consume, .check = State.check, .surface_ready = State.ready, .sample_plan_ready = State.prepareBatch, .coalesce_repetitions = true }, .gemma4);
    try state.flush();
    if (state.trace_phases) {
        const total = platform.time.monotonicNs() - begin;
        std.log.info("gemma4_video_phases frames={d} decoded={d} batches={d} demux_decode_delivery_ns={d} prepare_pixels_ns={d} vision_and_row_copy_ns={d} total_ns={d} patch_assembly_ns={d} projection_ns={d} row_assembly_ns={d} direct_patch_frames={d}", .{ state.count, stats.decoded_frames, state.batches, total - state.prepare_ns - state.project_ns, state.prepare_ns, state.project_ns, total, state.patch_assembly_ns, state.projection_ns, state.row_assembly_ns, state.direct_patch_frames });
    }
    if (state.count != state.planned_frames) return error.InvalidVideoGeometry;
    const embeddings = state.output orelse return error.InvalidVideoGeometry;
    state.output = null;
    errdefer cb.free(embeddings);
    const counts = try allocator.dupe(usize, state.tokens[0..state.count]);
    errdefer allocator.free(counts);
    const timestamps = try allocator.dupe(i64, state.timestamps[0..state.count]);
    return .{ .images = .{ .allocator = allocator, .backend = cb, .embeddings = embeddings, .tokens_per_image = counts, .hidden_size = cfg.text_hidden, .batches_executed = state.batches, .max_batch_executed = state.max_batch }, .timestamps_us = timestamps, .stats = ProjectedVideo.DecodeStats.fromNvdec(stats) };
}

/// Frames decoded by the portable or Apple routes. Decoders call `prepare` from
/// their own delivery path, so preparation stays on the host and retains only
/// model-sized pixels. `project` runs afterward under the caller's execution lock.
pub const PortableVideoFrames = struct {
    allocator: std.mem.Allocator,
    weights: ?ProjectorWeights = null,
    cfg: Config,
    resample: image.Resample,
    prepared: []?PreparedImage,
    resize: antfly_image.processing.PillowResizeCache = .{},

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, projector: *ProjectorStore, frames: usize) !PortableVideoFrames {
        var result = try initMetadata(cb, allocator, &projector.gguf.parsed, frames);
        result.weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
        if ((cb.kind() == .cuda and projector.diffusion_source) or result.weights.?.metalDiffusionSource()) result.resample = .torchvision_bicubic;
        return result;
    }

    pub fn initMetadata(cb: *const ComputeBackend, allocator: std.mem.Allocator, metadata: *const gguf_format.File, frames: usize) !PortableVideoFrames {
        var cfg = try parseConfig(metadata);
        cfg.max_image_tokens = video_tokens_per_frame;
        const prepared = try allocator.alloc(?PreparedImage, frames);
        @memset(prepared, null);
        return .{ .allocator = allocator, .cfg = cfg, .resample = videoResample(cb, cfg), .prepared = prepared };
    }
    /// Retained CHW frames plus the largest projection batch and patch staging.
    /// The token bound covers variable presentation geometry within a clip.
    pub fn pixelWorkingBytes(self: *const PortableVideoFrames) !usize {
        const patch_area = try std.math.mul(usize, self.cfg.patch_size, self.cfg.patch_size);
        const frame = try std.math.mul(usize, try std.math.mul(usize, self.cfg.maxPatchCount(), patch_area), 3 * @sizeOf(f32));
        const batch: usize = @min(self.prepared.len, (ImageBatchOptions{}).max_batch);
        return std.math.mul(usize, frame, self.prepared.len + 2 * batch);
    }
    pub fn deinit(self: *PortableVideoFrames) void {
        self.resize.deinit();
        for (self.prepared) |item| if (item) |value| value.deinit();
        self.allocator.free(self.prepared);
        if (self.weights) |*weights| weights.deinit();
    }
    /// Model geometry follows the presentation size, so one resample corrects
    /// non-square pixels without an intermediate stretched raster.
    pub fn prepare(self: *PortableVideoFrames, slot: usize, frame: image.ImageU8, presentation_width: u32, presentation_height: u32) !void {
        if (slot >= self.prepared.len or self.prepared[slot] != null) return error.InvalidVideoFrame;
        if (@import("builtin").is_test) if (platform.env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_VIDEO_FRAMES")) |directory| {
            try frame.validate();
            const path = try std.fmt.allocPrint(self.allocator, "{s}/frame-{d}-{d}x{d}-{d}-{d}.u8", .{ directory, slot, frame.width, frame.height, frame.channels(), try frame.rowStride() });
            defer self.allocator.free(path);
            try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = frame.data });
        };
        const g = portableFrameGeometry(self.cfg, frame, presentation_width, presentation_height);
        const pixels = try antfly_image.processing.preprocessWithResizeCache(self.allocator, frame, @intCast(g.width), @intCast(g.height), self.cfg.image_mean, self.cfg.image_std, 1.0 / 255.0, self.resample, &self.resize);
        self.prepared[slot] = .{ .allocator = self.allocator, .geometry = g, .pixels = pixels };
    }
    /// Consumes `timestamps_us`. A repeated selection is delivered once, so its
    /// later slots stay empty and leave the prompt rather than repeat a frame.
    pub fn project(self: *PortableVideoFrames, timestamps_us: []i64, decoder_source_bytes: u64) !ProjectedVideo {
        self.resize.deinit();
        const a = self.allocator;
        const weights = if (self.weights) |*value| value else return error.MissingProjector;
        const cb = weights.cb;
        if (timestamps_us.len != self.prepared.len) return error.InvalidVideoFrame;
        var frames: std.ArrayList(PreparedImage) = .empty;
        defer frames.deinit(a);
        var kept: usize = 0;
        for (self.prepared, 0..) |item, slot| if (item) |value| {
            try frames.append(a, value);
            timestamps_us[kept] = timestamps_us[slot];
            kept += 1;
        };
        if (kept == 0) return error.EmptyVideo;
        const timestamps = try a.dupe(i64, timestamps_us[0..kept]);
        errdefer a.free(timestamps);
        // Portable decoders already retain prepared pixels on the host. The
        // exact comparison can reuse projected device rows without a readback.
        const reuse_batches = switch (cb.kind()) {
            .cuda => platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_VIDEO_REUSE_BATCH"),
            .metal => platform.env.getenvBool("ANTFLY_INFERENCE_METAL_VIDEO_REUSE_BATCHES"),
            else => false,
        };
        const images = try projectPreparedSequence(cb, a, weights, self.cfg, frames.items, .{}, reuse_batches);
        return .{ .images = images, .timestamps_us = timestamps, .stats = .{ .decoder_source_bytes = decoder_source_bytes, .selected_frames = kept } };
    }
};
test "gemma4 video pixel working set follows projector patch dimensions and frame count" {
    try built_architectures.skipUnless(.gpt);
    var frames: PortableVideoFrames = undefined;
    frames.cfg = embeddingGemma2ImageConfig();
    frames.cfg.max_image_tokens = video_tokens_per_frame;
    frames.cfg.patch_size = 64;
    frames.cfg.spatial_merge_size = 3;
    var slots: [32]?PreparedImage = @splat(null);
    frames.prepared = &slots;
    const per_frame: usize = 70 * 3 * 3 * 64 * 64 * 3 * @sizeOf(f32);
    try std.testing.expectEqual(40 * per_frame, try frames.pixelWorkingBytes());
    frames.prepared = slots[0..1];
    try std.testing.expectEqual(3 * per_frame, try frames.pixelWorkingBytes());
}

fn portableFrameGeometry(cfg: Config, frame: image.ImageU8, presentation_width: u32, presentation_height: u32) Geometry {
    if (presentation_width == 0 or presentation_height == 0) return targetGeometry(cfg, frame.width, frame.height);
    return targetGeometry(cfg, presentation_width, presentation_height);
}

test "gemma4 video frame geometry follows presentation size for non-square pixels" {
    try built_architectures.skipUnless(.gpt);
    var cfg = embeddingGemma2ImageConfig();
    cfg.max_image_tokens = video_tokens_per_frame;
    const raster: image.ImageU8 = .{ .data = &.{}, .width = 640, .height = 480, .format = .rgb8 };
    const coded = portableFrameGeometry(cfg, raster, 0, 0);
    const anamorphic = portableFrameGeometry(cfg, raster, 1280, 480);
    const square_ratio = @as(f64, @floatFromInt(coded.width)) / @as(f64, @floatFromInt(coded.height));
    const wide_ratio = @as(f64, @floatFromInt(anamorphic.width)) / @as(f64, @floatFromInt(anamorphic.height));
    try std.testing.expect(square_ratio < 1.5);
    try std.testing.expect(wide_ratio > 2.3 and wide_ratio < 3.0);
    const same = portableFrameGeometry(cfg, raster, 640, 480);
    try std.testing.expectEqual(coded.width, same.width);
    try std.testing.expectEqual(coded.height, same.height);
    // Rotated presentation swaps the axes the model sees.
    const rotated = portableFrameGeometry(cfg, raster, 480, 640);
    try std.testing.expect(rotated.height > rotated.width);
}

/// Native video uses 140 soft tokens per frame and a single joint encoder input.
pub fn encodeEmbeddingGemma2VideoResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, prepared: *const @import("../ops/cuda/video.zig").PreparedEmbedding, max_tokens: usize) !ProjectedVideo {
    if (comptime !@import("build_options").enable_cuda or @import("builtin").os.tag != .linux) return error.UnsupportedVideoBackend;
    if (cb.kind() != .cuda or !cb.supportsCopyRows2D() or cb.vtable.sliceRows2D == null) return error.UnsupportedVideoBackend;
    var cache_scope = if (cb.embedding_stage) |stage| try stage.videoCache(cb, prepared, max_tokens) else ops.EmbeddingCacheScope{};
    defer cache_scope.close();
    var consumer_scope = if (cb.embedding_stage) |stage| try stage.videoConsumer(cb) else ops.EmbeddingCacheScope{};
    defer consumer_scope.close();
    const video = @import("../ops/cuda/video.zig");
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const compute: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    var cfg = embeddingGemma2ImageConfig();
    cfg.max_image_tokens = 140;
    var preprocessor = try video.Preprocessor.init(allocator, &compute.ctx);
    defer preprocessor.deinit();
    const State = struct {
        const Pending = struct { hidden: ?CT, timestamp: i64, repetitions: usize };
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        weights: *ProjectorWeights,
        cfg: Config,
        preprocess: *video.Preprocessor,
        output: ?CT = null,
        max_tokens: usize,
        tokens: [video.max_frames]usize = undefined,
        timestamps: [video.max_frames]i64 = undefined,
        count: usize = 0,
        rows: usize = 0,
        planned_frames: usize,
        scheduled: usize = 0,
        scheduled_rows: usize = 0,
        pending: [4]Pending = undefined,
        pending_count: usize = 0,
        capacity: usize,
        geometry: ?Geometry = null,
        batches: usize = 0,
        maximum_batch: usize = 0,
        staging_event: @import("../ops/cuda/driver.zig").CUevent,
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.cb.checkExecutionControl();
        }
        fn ready(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const c: *cuda.CudaCompute = @ptrCast(@alignCast(self.cb.ptr));
            try c.ctx.driver.check(c.ctx.synchronizeEventResult(self.staging_event));
        }
        fn flush(self: *@This()) !void {
            if (self.pending_count == 0) return;
            try self.cb.checkExecutionControl();
            const g = self.geometry.?;
            const count = self.pending_count;
            const sequence = (try sourceVisionSequence(self.cb, self.cfg, g)) orelse g.grid_x * g.grid_y;
            // Position/tower ownership consumes this combined input. Stage
            // slots remain owned until all reads have entered the stream.
            const input = if (count == 1) self.pending[0].hidden.? else (try self.cb.allocUninitF32Shape(&.{ @intCast(count * sequence), @intCast(self.cfg.vision_hidden) })) orelse return error.UnsupportedVideoBackend;
            var owned = count != 1;
            errdefer if (owned) self.cb.free(input);
            if (count != 1) for (self.pending[0..count], 0..) |slot, i| {
                if (!try self.cb.copyRows2D(self.allocator, input, i * sequence, slot.hidden.?, 0, sequence, self.cfg.vision_hidden)) return error.UnsupportedVideoBackend;
            };
            if (count == 1) self.pending[0].hidden = null;
            owned = false;
            const projected = try encodeVisionHiddenResident(self.cb, self.allocator, self.weights, self.cfg, input, g, count);
            var transferred = false;
            defer if (!transferred) self.cb.free(projected.embeddings);
            if (projected.tokens != g.tokenCount()) return error.InvalidVideoGeometry;
            // A full batch already owns the exact result tensor.
            const direct = self.count == 0 and count == self.planned_frames;
            if (direct) {
                self.output = projected.embeddings;
                transferred = true;
            } else if (self.output == null) self.output = (try self.cb.allocUninitF32Shape(&.{ @intCast(self.planned_frames * projected.tokens), @intCast(self.cfg.text_hidden) })) orelse return error.UnsupportedVideoBackend;
            for (self.pending[0..count], 0..) |slot, i| {
                for (0..slot.repetitions) |_| {
                    if (!direct and !try self.cb.copyRows2D(self.allocator, self.output.?, self.rows, projected.embeddings, i * projected.tokens, projected.tokens, self.cfg.text_hidden)) return error.UnsupportedVideoBackend;
                    self.tokens[self.count] = projected.tokens;
                    self.timestamps[self.count] = slot.timestamp;
                    self.count += 1;
                    self.rows += projected.tokens;
                }
            }
            for (self.pending[0..count]) |slot| if (slot.hidden) |tensor| self.cb.free(tensor);
            self.pending_count = 0;
            self.batches += 1;
            self.maximum_batch = @max(self.maximum_batch, count);
        }
        fn consume(raw: *anyopaque, frame: video.Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const display = try frame.displaySize();
            const raster = frame.rasterSize();
            const g = targetGeometry(self.cfg, display[0], display[1]);
            const repeated_rows = std.math.mul(usize, frame.repetitions, g.tokenCount()) catch return error.EmbeddingInputTooLong;
            if (frame.repetitions == 0 or frame.repetitions > self.planned_frames - self.scheduled or self.scheduled_rows + repeated_rows + (self.scheduled + frame.repetitions) * 2 + 2 > self.max_tokens) return error.EmbeddingInputTooLong;
            if (self.geometry) |previous| if (embeddingGemma2GeometryKey(previous) != embeddingGemma2GeometryKey(g)) return error.UnsupportedVideoFormat;
            self.geometry = g;
            const c: *cuda.CudaCompute = @ptrCast(@alignCast(self.cb.ptr));
            const rgb = try self.preprocess.rgb8(c, frame);
            defer self.cb.free(rgb);
            // Only RGB conversion borrows NVDEC pixels. Everything after this
            // event reads owned storage, allowing decode/vision overlap.
            try c.ctx.recordEvent(self.staging_event);
            const patches = try c.preprocessEmbeddingGemma2ResidentRgb(rgb, raster[0], raster[1], @intCast(g.width), @intCast(g.height));
            defer self.cb.free(patches);
            const dim = self.cfg.patch_size * self.cfg.patch_size * 3;
            const weight = try projectorLinearWeightCt(self.cb, self.allocator, self.weights, "v.patch_embd.weight", dim, self.cfg.vision_hidden);
            const hidden = try sourcePatchProjection(self.cb, self.cfg, patches, weight, g, 1);
            self.pending[self.pending_count] = .{ .hidden = hidden, .timestamp = frame.timestamp_us, .repetitions = frame.repetitions };
            self.pending_count += 1;
            self.scheduled += frame.repetitions;
            self.scheduled_rows += repeated_rows;
            if (self.pending_count == self.capacity) try self.flush();
        }
    };
    const staging_event = try compute.ctx.createStreamEvent();
    defer _ = compute.ctx.driver.fns.cuEventDestroy(staging_event);
    var state = State{ .cb = cb, .allocator = allocator, .weights = &weights, .cfg = cfg, .preprocess = &preprocessor, .max_tokens = max_tokens, .planned_frames = prepared.inspection.frames, .staging_event = staging_event, .capacity = if (compute.embedding_gemma2.policy.image_batch) 4 else 1 };
    defer {
        for (state.pending[0..state.pending_count]) |slot| if (slot.hidden) |tensor| cb.free(tensor);
        if (state.output) |out| cb.free(out);
    }
    errdefer compute.ctx.synchronize() catch {};
    const stats = try video.decodeInspectedEmbedding(allocator, &compute.ctx, prepared, .{ .context = &state, .consume = State.consume, .check = State.check, .surface_ready = State.ready, .coalesce_repetitions = true });
    try state.flush();
    if (state.count != prepared.inspection.frames) return error.VideoDecodeFailed;
    const embeddings = state.output.?;
    state.output = null;
    errdefer cb.free(embeddings);
    const counts = try allocator.dupe(usize, state.tokens[0..state.count]);
    errdefer allocator.free(counts);
    const timestamps = try allocator.dupe(i64, state.timestamps[0..state.count]);
    return .{ .images = .{ .allocator = allocator, .backend = cb, .embeddings = embeddings, .tokens_per_image = counts, .hidden_size = cfg.text_hidden, .batches_executed = state.batches, .max_batch_executed = state.maximum_batch }, .timestamps_us = timestamps, .stats = ProjectedVideo.DecodeStats.fromNvdec(stats) };
}

fn encodeResidentPatches(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, patches: CT, g: Geometry) !ResidentImage {
    return encodeResidentPatchBatch(cb, a, store, cfg, patches, g, 1, false);
}

fn encodeResidentPatchBatch(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, patches: CT, g: Geometry, batch: usize, centered_input: bool) !ResidentImage {
    const dim = cfg.patch_size * cfg.patch_size * 3;
    if (cfg.direct_unified) {
        const normalized = try layerNormVisionTensor(cb, a, store, patches, g.tokenCount(), dim, "v.patch_norm.1");
        defer cb.free(normalized);
        return encodeUnifiedPatchesResident(cb, a, store, cfg, normalized, g, 1);
    }
    const weight = try store.cachedWeightCt("v.patch_embd.weight");
    const matrix = try cb.reshape2D(a, weight, cfg.vision_hidden, dim, cfg.vision_hidden, dim);
    defer cb.free(matrix);
    const centered = if (centered_input) patches else centered: {
        const doubled = (try cb.multiplyScalar(patches, 2)) orelse return error.UnsupportedVideoBackend;
        defer cb.free(doubled);
        break :centered (try cb.addScalar(doubled, -1)) orelse return error.UnsupportedVideoBackend;
    };
    defer if (!centered_input) cb.free(centered);
    const hidden = try cb.linearNoBias(centered, matrix, batch * g.grid_x * g.grid_y, dim, cfg.vision_hidden);
    return encodeVisionHiddenResident(cb, a, store, cfg, hidden, g, batch);
}

/// A projector file kept open for a model's loaded lifetime. Parsing the
/// GGUF header (hundreds of tensors) and re-reading the small `a.*` tensors
/// was a visible share of every audio request, so the model manager opens
/// one of these on the first media request and closes it with the model.
/// Reads are lock-free (the store is a read-only mapping); the scalar clamp
/// bounds resolved on first use share a small mutex. Allocations come from
/// the owner's allocator, never from a request.
var next_projector_cache_identity: std.atomic.Value(u64) = .init(1);

pub const ProjectorStore = struct {
    /// Distinguishes reopened stores even when their path or mmap address repeats.
    cache_identity: u64 = 0,
    allocator: std.mem.Allocator,
    path: []u8,
    gguf: *tensor_store_mod.GgufStore,
    owns_gguf: bool = true,
    diffusion_source: bool = false,
    diffusion_checkpoint: bool = false,
    /// Run the tower on the shared vision encoder block's RMS sandwich
    /// layers through a plan; null takes the backend's default
    /// (`sandwichTowerDefault`). The dev CLI sets it for its `--tower`
    /// qualification arms.
    sandwich_tower: ?bool = null,
    /// Run the audio encoder's layers and output projection as one planned
    /// forward over the ops; null takes the backend's default
    /// (`plannedAudioDefault`). The dev CLI sets it for its `--tower`
    /// qualification arms.
    planned_audio: ?bool = null,
    /// Soft tokens an image may take (one of `image_token_budgets`); a model
    /// sets it from its processor's `max_soft_tokens`. Video frames keep
    /// `video_tokens_per_frame`.
    max_image_tokens: usize = default_max_image_tokens,
    /// Scalar clamp bounds per linear prefix, resolved on first use.
    clamp_specs: std.StringHashMapUnmanaged(ClampSpec) = .empty,
    clamp_mutex: std.atomic.Mutex = .unlocked,
    /// Set by a model that keeps this store open for its lifetime: BF16
    /// matrices are bound in place under one source identity each, so the
    /// backend keeps their prepared linear slots between requests instead of
    /// copying and preparing every matrix again for each media request.
    provider_slot_sources: bool = false,
    source_identities: std.StringHashMapUnmanaged(u64) = .empty,
    /// Set by a CUDA model that keeps this store open for its lifetime: the
    /// source-arithmetic tower uploads each weight once (BF16 matrices as
    /// stored, small tensors widened as before) into `resident_weights`, and
    /// every request borrows them. The source linear packs F32 weights to
    /// BF16 before its GEMM, so a stored BF16 matrix gives the same bits
    /// without the widened copy. The owner calls `releaseResidentWeights`
    /// before its device goes away.
    cuda_resident_bf16_vision: bool = false,
    resident_weights: std.StringHashMapUnmanaged(CT) = .empty,
    resident_bytes: usize = 0,
    resident_mutex: std.atomic.Mutex = .unlocked,

    pub fn open(allocator: std.mem.Allocator, path: []const u8) !*ProjectorStore {
        const gguf = try tensor_store_mod.GgufStore.initAbsolute(allocator, path);
        errdefer gguf.tensorStore().deinit();
        const self = try borrow(allocator, path, gguf);
        self.owns_gguf = true;
        return self;
    }

    pub fn openDiffusion(allocator: std.mem.Allocator, path: []const u8) !*ProjectorStore {
        const self = try open(allocator, path);
        self.diffusion_checkpoint = true;
        self.diffusion_source = @import("diffusion_gemma_arithmetic.zig").cudaEnabled();
        return self;
    }

    /// Bytes of the projector file: the bound for one device copy of its
    /// weights as stored.
    pub fn fileBytes(self: *const ProjectorStore) usize {
        if (self.gguf.mmap_region) |region| return region.data.len;
        if (self.gguf.owned_bytes) |bytes| return bytes.len;
        return 0;
    }

    /// Free the weights `cuda_resident_bf16_vision` kept; borrowers still
    /// alive keep their own reference until they are freed.
    pub fn releaseResidentWeights(self: *ProjectorStore, cb: *const ComputeBackend) void {
        var it = self.resident_weights.iterator();
        while (it.next()) |entry| {
            cb.free(entry.value_ptr.*);
            self.allocator.free(entry.key_ptr.*);
        }
        self.resident_weights.deinit(self.allocator);
        self.resident_weights = .empty;
        self.resident_bytes = 0;
    }

    pub fn close(self: *ProjectorStore) void {
        const allocator = self.allocator;
        std.debug.assert(self.resident_weights.count() == 0);
        var it = self.clamp_specs.keyIterator();
        while (it.next()) |key| allocator.free(key.*);
        self.clamp_specs.deinit(allocator);
        var sources = self.source_identities.keyIterator();
        while (sources.next()) |key| allocator.free(key.*);
        self.source_identities.deinit(allocator);
        if (self.owns_gguf) self.gguf.tensorStore().deinit();
        allocator.free(self.path);
        allocator.destroy(self);
    }

    /// The containing session retains this verified source until after close.
    pub fn borrow(allocator: std.mem.Allocator, path: []const u8, source: *tensor_store_mod.GgufStore) !*ProjectorStore {
        const self = try allocator.create(ProjectorStore);
        errdefer allocator.destroy(self);
        const owned_path = try allocator.dupe(u8, path);
        self.* = .{ .allocator = allocator, .path = owned_path, .gguf = source, .owns_gguf = false, .cache_identity = next_projector_cache_identity.fetchAdd(1, .monotonic) };
        return self;
    }

    /// The identity every request binds `name` under; null when this store's
    /// matrices are loaded per request.
    fn sourceIdentity(self: *ProjectorStore, name: []const u8) !?u64 {
        if (!self.provider_slot_sources) return null;
        platform.sync.lockYielding(&self.clamp_mutex);
        defer self.clamp_mutex.unlock();
        if (self.source_identities.get(name)) |identity| return identity;
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const identity = @import("../execution/source_identity.zig").next();
        try self.source_identities.put(self.allocator, key, identity);
        return identity;
    }

    /// Cached scalar clamp bounds for `prefix`; null when the bounds are not
    /// all scalar (those keep the per-call tensor path).
    fn clampSpec(self: *ProjectorStore, prefix: []const u8) !?ClampSpec {
        platform.sync.lockYielding(&self.clamp_mutex);
        defer self.clamp_mutex.unlock();
        if (self.clamp_specs.get(prefix)) |spec| return spec;
        const spec = (try loadScalarClampSpec(self.allocator, self.gguf, prefix)) orelse return null;
        const key = try self.allocator.dupe(u8, prefix);
        errdefer self.allocator.free(key);
        try self.clamp_specs.put(self.allocator, key, spec);
        return spec;
    }
};

/// Request-scoped projector weights. Each linear / norm / conv weight is
/// fetched once per request (the session's resident copy when it has one,
/// else a load from the projector file) and stays alive until the request
/// ends: Metal caches its dynamic linear slots by tensor identity, so a
/// weight freed and reloaded mid-request could hand a later linear a stale
/// slot. `deinit` releases those slots before freeing the tensors.
const ProjectorWeights = struct {
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    gguf: ?*tensor_store_mod.GgufStore,
    huggingface: bool = false,
    require_resident_weights: bool = false,
    /// The model-owned store when the request has one (its clamp-bound
    /// cache); null for callers that bring a bare GGUF store.
    owner: ?*ProjectorStore,
    /// Run the Gemma 4 tower's backend ops even for a DiffusionGemma store
    /// whose own requests take the source arithmetic (`PlannedTowerWeights`).
    ops_tower: bool = false,
    entries: std.StringHashMapUnmanaged(CT) = .empty,
    compact_bf16_projections: std.StringHashMapUnmanaged(@import("../backends/metal_tensor.zig").MetalTensor) = .empty,

    fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, gguf: *tensor_store_mod.GgufStore, owner: ?*ProjectorStore) ProjectorWeights {
        return .{ .cb = cb, .allocator = allocator, .gguf = gguf, .owner = owner };
    }

    fn metalDiffusionSource(self: *const ProjectorWeights) bool {
        return !self.ops_tower and self.cb.kind() == .metal and self.owner != null and self.owner.?.diffusion_checkpoint and
            @import("diffusion_gemma_mps_reference.zig").active();
    }

    fn diffusionSource(self: *const ProjectorWeights) bool {
        return !self.ops_tower and self.cb.kind() == .cuda and self.owner != null and self.owner.?.diffusion_source;
    }

    fn source(self: *const ProjectorWeights) ProjectorWeightSource {
        return .{ .allocator = self.allocator, .gguf = self.gguf, .backend = if (self.huggingface) self.cb else null };
    }

    fn residentWeight(self: *const ProjectorWeights, name: []const u8) !CT {
        const model_owned = if (self.owner) |owner| !owner.owns_gguf else false;
        if (self.cb.auxiliaryWeights()) |provider| {
            if (self.gguf) |source_store| {
                if (model_owned or platform.env.getenvBool("ANTFLY_INFERENCE_METAL_RESIDENT_PROJECTOR"))
                    return (try provider.borrow(self.cb, source_store, name)) orelse error.MissingWeight;
            }
        }
        var buffer: [256]u8 = undefined;
        return self.cb.getWeight(if (self.huggingface and self.cb.kind() == .cuda) try hf_weights.resolve(&buffer, name) else name);
    }

    fn initHuggingFace(cb: *const ComputeBackend, allocator: std.mem.Allocator) ProjectorWeights {
        return .{ .cb = cb, .allocator = allocator, .gguf = null, .owner = null, .huggingface = true };
    }

    fn cudaCachedWeight(self: *ProjectorWeights, name: []const u8, linear_shape: ?[2]usize) !?CT {
        if (comptime !@import("build_options").enable_cuda) return null;
        if (self.cb.kind() != .cuda) return null;
        const owner = self.owner orelse return null;
        const gguf = self.gguf orelse return null;
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(self.cb.ptr));
        if (owner.cuda_resident_bf16_vision and self.diffusionSource()) return try self.residentSourceWeight(owner, gguf, name, linear_shape);
        if (!compute.gemma4.projector_cache_enabled or owner.cache_identity == 0) return null;
        var key_buffer: [384]u8 = undefined;
        const dims = linear_shape orelse .{ 0, 0 };
        const key = std.fmt.bufPrint(&key_buffer, "projector:{d}:{d}:{d}:{s}", .{ owner.cache_identity, dims[0], dims[1], name }) catch return null;
        if (try compute.borrowGemma4ProjectorWeight(key)) |weight| return weight;
        const weight = if (linear_shape) |shape|
            try loadLinearWeightCt(self.cb, self.allocator, gguf, name, shape[0], shape[1])
        else
            try loadWeightCt(self.cb, self.allocator, gguf, name);
        compute.retainGemma4ProjectorWeight(key, weight);
        return weight;
    }

    /// One device copy per projector tensor, kept by the model-owned store
    /// (`cuda_resident_bf16_vision`); the request gets a borrowed view.
    fn residentSourceWeight(self: *ProjectorWeights, owner: *ProjectorStore, gguf: *tensor_store_mod.GgufStore, name: []const u8, linear_shape: ?[2]usize) !CT {
        if (comptime !@import("build_options").enable_cuda) unreachable;
        const cuda = @import("../ops/cuda/cuda_compute.zig");
        const compute: *cuda.CudaCompute = @ptrCast(@alignCast(self.cb.ptr));
        var key_buffer: [320]u8 = undefined;
        const dims = linear_shape orelse .{ 0, 0 };
        const key = try std.fmt.bufPrint(&key_buffer, "{d}:{d}:{s}", .{ dims[0], dims[1], name });
        platform.sync.lockYielding(&owner.resident_mutex);
        defer owner.resident_mutex.unlock();
        if (owner.resident_weights.get(key)) |parent| return cuda.borrowModelConstant(compute, cuda.tensorFromCt(parent));
        try owner.resident_weights.ensureUnusedCapacity(owner.allocator, 1);
        const weight = if (linear_shape) |shape|
            try loadProjectorLinearWeight(self.cb, self.allocator, gguf, name, shape[0], shape[1], true)
        else
            try loadWeightCt(self.cb, self.allocator, gguf, name);
        errdefer self.cb.free(weight);
        const owned_key = try owner.allocator.dupe(u8, key);
        errdefer owner.allocator.free(owned_key);
        const view = try cuda.borrowModelConstant(compute, cuda.tensorFromCt(weight));
        owner.resident_weights.putAssumeCapacityNoClobber(owned_key, weight);
        const tensor = cuda.tensorFromCt(weight);
        owner.resident_bytes += tensor.elem_count * tensor.dtype.byteSize();
        return view;
    }

    fn weightCt(self: *ProjectorWeights, tensor_name: []const u8) !CT {
        if (self.require_resident_weights) return self.cb.getWeight(tensor_name);
        if (self.owner) |owner| {
            if (!owner.owns_gguf) if (self.cb.auxiliaryWeights()) |provider| {
                if (try provider.borrow(self.cb, owner.gguf, tensor_name)) |weight| return weight;
            };
        }
        if (try self.cudaCachedWeight(tensor_name, null)) |weight| return weight;
        if (self.gguf) |gguf| {
            var buffer: [256]u8 = undefined;
            const key = self.cudaWeightKey(&buffer, "raw", tensor_name);
            if (key) |name| if (try self.cb.modelConstant(name, null)) |hit| return hit;
            const weight = try loadWeightCt(self.cb, self.allocator, gguf, tensor_name);
            return self.publishCudaWeight(key, weight);
        }
        const mapped = try @import("embedding_gemma2_media_weights.zig").name(self.allocator, tensor_name);
        defer self.allocator.free(mapped);
        return self.cb.getWeight(mapped);
    }

    /// Borrow one resident raw weight throughout all video frames/cohorts.
    fn cachedWeightCt(self: *ProjectorWeights, tensor_name: []const u8) !CT {
        const key = try std.fmt.allocPrint(self.allocator, "raw:{s}", .{tensor_name});
        defer self.allocator.free(key);
        const Load = struct {
            store: *ProjectorWeights,
            name: []const u8,
            fn call(load: @This()) !CT {
                const weight = try load.store.weightCt(load.name);
                if (load.store.cb.kind() == .cuda or load.store.cb.kind() == .metal) return load.store.cb.ensureDeviceResidentOwned(weight);
                return weight;
            }
        };
        return self.cached(key, Load{ .store = self, .name = tensor_name });
    }

    fn linearCt(self: *ProjectorWeights, tensor_name: []const u8, in_dim: usize, out_dim: usize) !CT {
        if (self.require_resident_weights) {
            const tensor = try self.cb.getWeight(tensor_name);
            errdefer self.cb.free(tensor);
            if ((try self.cb.tensorShapeMatches(tensor, &.{ @intCast(out_dim), @intCast(in_dim) })) orelse false) return tensor;
            if ((try self.cb.tensorShapeMatches(tensor, &.{ @intCast(in_dim), @intCast(out_dim) })) orelse false) {
                const transposed = try self.cb.primTranspose(tensor, &.{ 1, 0 }, &.{ @intCast(in_dim), @intCast(out_dim) });
                self.cb.free(tensor);
                return transposed;
            }
            const shape = try self.cb.tensorShape(tensor, self.allocator);
            defer self.allocator.free(shape);
            if (shape.len > 2 and shape[0] == out_dim) {
                var width: usize = 1;
                for (shape[1..]) |axis| width = try std.math.mul(usize, width, std.math.cast(usize, axis) orelse return error.InvalidTensorShape);
                if (width == in_dim) {
                    const flattened = try self.cb.primReshape(tensor, &.{ @intCast(out_dim), @intCast(in_dim) });
                    self.cb.free(tensor);
                    return flattened;
                }
            }
            return error.InvalidTensorShape;
        }
        if (try self.cudaCachedWeight(tensor_name, .{ in_dim, out_dim })) |weight| return weight;
        if (try self.sourceBoundLinear(tensor_name, in_dim, out_dim)) |weight| return weight;
        if (self.gguf) |gguf| {
            var layout: [64]u8 = undefined;
            const compact = self.cb.kind() == .cuda and (platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_COMPACT_PROJECTOR") or
                cudaNativePlanSelected(self.cb));
            const kind = try std.fmt.bufPrint(&layout, "linear:{d}:{d}:{s}", .{ in_dim, out_dim, if (compact) "compact" else "f32" });
            var buffer: [256]u8 = undefined;
            const key = self.cudaWeightKey(&buffer, kind, tensor_name);
            if (key) |name| if (try self.cb.modelConstant(name, null)) |hit| return hit;
            const weight = try loadProjectorLinearWeight(self.cb, self.allocator, gguf, tensor_name, in_dim, out_dim, compact);
            return self.publishCudaWeight(key, weight);
        }
        const tensor = try self.weightCt(tensor_name);
        errdefer self.cb.free(tensor);
        if (!(try self.cb.tensorShapeMatches(tensor, &.{ @intCast(out_dim), @intCast(in_dim) }) orelse false)) return error.InvalidTensorShape;
        return tensor;
    }

    /// The tower matrix `loadProjectorLinearWeight` would copy, bound in place
    /// under the model-owned store's identity for it.
    fn sourceBoundLinear(self: *ProjectorWeights, name: []const u8, in_dim: usize, out_dim: usize) !?CT {
        if (comptime !@import("build_options").enable_metal) return null;
        const owner = self.owner orelse return null;
        const gguf = self.gguf orelse return null;
        if (self.cb.kind() != .metal or !owner.provider_slot_sources or owner.gguf != gguf) return null;
        if (!std.mem.startsWith(u8, name, "v.") and !std.mem.eql(u8, name, "mm.input_projection.weight")) return null;
        const Metal = @import("../ops/metal_compute.zig").MetalCompute;
        if (!Metal.acceptsEmbeddingStage(self.cb)) return null;
        const tensors = gguf.tensorStore();
        var ref = try tensors.describeTensor(self.allocator, name);
        defer ref.deinit(self.allocator);
        const mapped = tensors.mappedGgufDense(&ref) orelse return null;
        if (mapped.dtype != .bf16 or !std.mem.eql(u64, mapped.dimensions, &.{ in_dim, out_dim })) return null;
        const identity = (try owner.sourceIdentity(name)) orelse return null;
        return try Metal.bindSourceBf16Matrix(self.cb, mapped.payload, out_dim, in_dim, identity, .file_mapping);
    }

    fn compactBf16Projection(self: *ProjectorWeights, input: CT, name: []const u8, rows: usize, in_dim: usize, out_dim: usize) !?CT {
        if (comptime !@import("build_options").enable_metal) return null;
        const reference = @import("diffusion_gemma_mps_reference.zig");
        if (rows < 2 or !reference.compactVisionWeightsEnabled()) return null;
        const gguf = self.gguf orelse return null;
        if (!std.mem.startsWith(u8, name, "v.") and !std.mem.eql(u8, name, "mm.input_projection.weight")) return null;
        if (self.compact_bf16_projections.getPtr(name)) |weight| {
            return reference.linearResidentBf16(self.cb, input, weight, rows, in_dim, out_dim);
        }

        const tensors = gguf.tensorStore();
        var ref = try tensors.describeTensor(self.allocator, name);
        defer ref.deinit(self.allocator);
        const mapped = tensors.mappedGgufDense(&ref) orelse return null;
        if (mapped.dtype != .bf16 or !std.mem.eql(u64, mapped.dimensions, &.{ in_dim, out_dim })) return null;
        try self.cb.checkExecutionControl();
        const Metal = @import("../ops/metal_compute.zig").MetalCompute;
        if (!Metal.acceptsEmbeddingStage(self.cb)) return null;
        var weight = try Metal.uploadBf16ProjectionBytes(self.cb, mapped.payload, out_dim, in_dim);
        errdefer weight.deinit();
        const output = (try reference.linearResidentBf16(self.cb, input, &weight, rows, in_dim, out_dim)) orelse {
            weight.deinit();
            return null;
        };
        errdefer self.cb.free(output);
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        try self.compact_bf16_projections.put(self.allocator, key, weight);
        return output;
    }

    fn cudaWeightKey(self: *const ProjectorWeights, buffer: []u8, layout: []const u8, name: []const u8) ?[]const u8 {
        const owner = self.owner orelse return null;
        if (self.cb.kind() != .cuda or (!cudaProjectorResidency(self.cb) and !cudaNativePlanSelected(self.cb))) return null;
        return std.fmt.bufPrint(buffer, "projector.weight.{d}:{s}:{s}", .{ owner.cache_identity, layout, name }) catch null;
    }

    fn publishCudaWeight(self: *const ProjectorWeights, key: ?[]const u8, weight: CT) !CT {
        const name = key orelse return weight;
        errdefer self.cb.free(weight);
        if (try self.cb.modelConstant(name, weight)) |resident| {
            self.cb.free(weight);
            return resident;
        }
        return weight;
    }

    fn tensorF32(self: *ProjectorWeights, tensor_name: []const u8) !ProjectorF32 {
        if (self.gguf) |gguf| {
            const tensor = try loadTensorF32(gguf, tensor_name);
            return .{ .allocator = self.allocator, .gguf = tensor, .data = tensor.data, .shape = tensor.shape };
        }
        const tensor = try self.weightCt(tensor_name);
        defer self.cb.free(tensor);
        const values = try self.cb.toFloat32(tensor, self.allocator);
        errdefer self.allocator.free(values);
        return .{ .allocator = self.allocator, .data = values, .shape = try self.cb.tensorShape(tensor, self.allocator) };
    }

    fn optionalF32(self: *ProjectorWeights, tensor_name: []const u8) !?ProjectorF32 {
        if (self.gguf) |gguf| {
            const tensor = (try loadOptionalTensorF32(gguf, tensor_name)) orelse return null;
            return .{ .allocator = self.allocator, .gguf = tensor, .data = tensor.data, .shape = tensor.shape };
        }
        const mapped = @import("embedding_gemma2_media_weights.zig").name(self.allocator, tensor_name) catch |err| switch (err) {
            error.InvalidEmbeddingGemma2Weight => return null,
            else => return err,
        };
        self.allocator.free(mapped);
        return try self.tensorF32(tensor_name);
    }

    pub fn deinit(self: *ProjectorWeights) void {
        var it = self.entries.iterator();
        while (it.next()) |entry| {
            self.cb.freeProjectionInput(entry.value_ptr.*, .transient);
            self.allocator.free(entry.key_ptr.*);
        }
        self.entries.deinit(self.allocator);
        self.entries = .empty;
        // Only Metal builds can populate this cache or release its SDK buffers.
        if (comptime !@import("build_options").enable_metal) return;
        var compact = self.compact_bf16_projections.iterator();
        while (compact.next()) |entry| {
            entry.value_ptr.deinit();
            self.allocator.free(entry.key_ptr.*);
        }
        self.compact_bf16_projections.deinit(self.allocator);
        self.compact_bf16_projections = .empty;
    }

    /// The cached tensor for `name`, loading it through `load` on a miss.
    /// The returned tensor is owned by the cache; callers must not free it.
    fn cached(self: *ProjectorWeights, name: []const u8, load: anytype) !CT {
        if (self.entries.get(name)) |tensor| return tensor;
        const tensor = try load.call();
        errdefer self.cb.free(tensor);
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        try self.entries.put(self.allocator, key, tensor);
        return tensor;
    }

    fn releaseCompletedNativeLayer(self: *ProjectorWeights) void {
        // Native execution is synchronous and the returned layer output owns
        // its storage, for both resident HF weights and request-owned GGUF CT
        // copies. Retaining completed layers would make request scratch a
        // second F32 copy of the whole tower. Held aliases keep their own refs;
        // the original model-owned store and mapping stay alive independently.
        // Asynchronous backends retain their existing identity-based cache.
        if (self.cb.kind() == .native) self.deinit();
    }
};

const ProjectorWeightSource = struct {
    allocator: std.mem.Allocator,
    gguf: ?*tensor_store_mod.GgufStore = null,
    backend: ?*const ComputeBackend = null,
};

fn projectorWeightSource(store: anytype) ProjectorWeightSource {
    if (@TypeOf(store) == ProjectorWeightSource) return store;
    return .{ .allocator = store.allocator, .gguf = store };
}

const ProjectorF32 = struct {
    allocator: std.mem.Allocator,
    gguf: ?LoadedF32 = null,
    data: []const f32,
    shape: []const i64,
    fn deinit(self: *ProjectorF32) void {
        if (self.gguf) |*tensor| tensor.deinit() else {
            self.allocator.free(self.data);
            self.allocator.free(self.shape);
        }
    }
};

/// Original Hugging Face tower weights, using the shared native/Metal kernels.
pub fn encodeEmbeddingGemma2Image(cb: *const ComputeBackend, allocator: std.mem.Allocator, bytes: []const u8) !EncodedImage {
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    return encodeSingleImage(cb, allocator, &weights, embeddingGemma2ImageConfig(), bytes);
}

/// Renderer-owned pixels share the encoded-image projector after decoding.
pub fn encodeEmbeddingGemma2Raster(cb: *const ComputeBackend, allocator: std.mem.Allocator, raster: antfly_image.BorrowedRasterAttachment) !EncodedImage {
    const view = try raster.imageView();
    try image.DecodeLimits.inference_default.validate(view.width, view.height);
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    return encodeSingleImageView(cb, allocator, &weights, embeddingGemma2ImageConfig(), view);
}

/// Video uses the pinned 140-token policy rather than the image 280-token policy.
pub fn embeddingGemma2VideoGeometry(width: u32, height: u32) struct { width: u32, height: u32, tokens: usize } {
    const g = embeddingGemma2VideoGeometryFull(width, height);
    return .{ .width = @intCast(g.width), .height = @intCast(g.height), .tokens = g.tokenCount() };
}

fn embeddingGemma2VideoGeometryFull(width: u32, height: u32) Geometry {
    var cfg = embeddingGemma2ImageConfig();
    cfg.max_image_tokens = 140;
    return targetGeometry(cfg, width, height);
}
/// Same immutable geometry and selected-frame accounting as actual consume.
pub fn embeddingGemma2VideoCacheRecipe(probe: @import("../ops/cuda/video.zig").EmbeddingProbe, max_tokens: usize) !@import("../ops/cuda/prepared_cache.zig").VideoRecipe {
    const g = embeddingGemma2VideoGeometryFull(if (probe.display_width != 0) probe.display_width else probe.sequence.width, if (probe.display_height != 0) probe.display_height else probe.sequence.height);
    const rows = try std.math.mul(usize, probe.samples, g.tokenCount());
    const markers = try std.math.mul(usize, probe.samples, 2);
    if (try std.math.add(usize, try std.math.add(usize, rows, markers), 2) > max_tokens) return error.EmbeddingInputTooLong;
    const result: @import("../ops/cuda/prepared_cache.zig").VideoRecipe = .{ .sequence = probe.sequence, .samples = probe.samples, .unique_frames = probe.unique_frames, .resize = .{ .width = if (probe.raster_width != 0) probe.raster_width else probe.sequence.width, .height = if (probe.raster_height != 0) probe.raster_height else probe.sequence.height, .target_width = @intCast(g.width), .target_height = @intCast(g.height), .resident = true }, .grid_x = g.grid_x, .grid_y = g.grid_y };
    try result.validate();
    return result;
}

/// Input is the lib/video centered NHWC patch contract, one borrowed frame.
/// Native and Metal use the same vision transformer and projection weights.
pub fn encodeEmbeddingGemma2VideoPatches(cb: *const ComputeBackend, allocator: std.mem.Allocator, patches: []const f32, width: u32, height: u32) !EncodedImage {
    if (patches.len != @as(usize, width) * height * 3) return error.InvalidTensorShape;
    const input = try cb.fromFloat32Shape(patches, &.{ @intCast(patches.len / 768), 768 });
    defer cb.free(input);
    return encodeEmbeddingGemma2VideoTensor(cb, allocator, input, width, height);
}

/// Device tensors can enter the patch projection without a prepared-pixel readback.
pub const EncodedDeviceImage = struct { tensor: CT, tokens: usize };

pub const ImageTensorLayout = struct { geometry: Geometry, hidden: usize, patch: usize };

pub fn imageTensorLayout(file: *const gguf_format.File, width: usize, height: usize, batch: usize) !ImageTensorLayout {
    if (width == 0 or height == 0 or width > std.math.maxInt(u32) or height > std.math.maxInt(u32) or batch == 0 or batch > 8) return error.InvalidImageBatch;
    const cfg = try parseConfig(file);
    const block = cfg.patch_size * cfg.spatial_merge_size;
    if (block == 0 or width % block != 0 or height % block != 0) return error.InvalidTensorShape;
    const geometry = Geometry{ .width = width, .height = height, .grid_x = width / cfg.patch_size, .grid_y = height / cfg.patch_size, .pooled_x = width / block, .pooled_y = height / block };
    if (geometry.grid_x * geometry.grid_y > cfg.maxPatchCount()) return error.InvalidTensorShape;
    if (cfg.position_embeddings_per_axis != 0 and (geometry.grid_x > cfg.position_embeddings_per_axis or geometry.grid_y > cfg.position_embeddings_per_axis)) return error.InvalidTensorShape;
    return .{ .geometry = geometry, .hidden = cfg.text_hidden, .patch = cfg.patch_size };
}

pub fn videoProjectionWorkspace(file: *const gguf_format.File) !usize {
    var cfg = try parseConfig(file);
    cfg.max_image_tokens = video_tokens_per_frame;
    // Hardware decode may have two frame projections in flight.
    return std.math.mul(usize, 2, try imageScratchBytes(cfg, cfg.maxPatchCount()));
}

// One compact pair is live across all source vision layers in a grid.
fn diffusionRotaryTableBytes(cfg: Config, patches: usize) !usize {
    if (cfg.head_count == 0) return error.InvalidTensorShape;
    const dim = cfg.vision_hidden / cfg.head_count;
    return std.math.mul(usize, try std.math.mul(usize, patches, dim), 2 * @sizeOf(f32));
}

/// Source attention keeps the full padded head planes. During each cuBLAS
/// product a packed BF16 score plane can coexist with its widened F32 owner.
pub fn diffusionSourceVisionWorkspace(source: *const ProjectorStore, video: bool) !usize {
    var cfg = try parseConfig(&source.gguf.parsed);
    if (video) cfg.max_image_tokens = video_tokens_per_frame;
    const rows = cfg.maxPatchCount();
    const scores = try std.math.mul(usize, try std.math.mul(usize, rows, rows), cfg.head_count);
    const per_frame = try std.math.add(usize, try imageLayerScratchBytes(cfg, rows), try std.math.mul(usize, scores, @sizeOf(u16)));
    const batch_workspace = try std.math.mul(usize, per_frame, if (video) (ImageBatchOptions{}).max_batch else 1);
    return std.math.add(usize, batch_workspace, try diffusionRotaryTableBytes(cfg, rows));
}

/// The MPS softmax stages the source and result on the host and binds a
/// shared input and a graph output while the native score tensor is live.
pub fn diffusionMpsAttentionStaging(source: *const ProjectorStore, image_geometry: ?Geometry) !struct { host: usize, device: usize } {
    var cfg = try parseConfig(&source.gguf.parsed);
    if (image_geometry == null) cfg.max_image_tokens = video_tokens_per_frame;
    const rows = if (image_geometry) |g| try std.math.mul(usize, g.grid_x, g.grid_y) else cfg.maxPatchCount();
    const frames = if (image_geometry != null) 1 else (ImageBatchOptions{}).max_batch;
    const heads = try std.math.mul(usize, frames, cfg.head_count);
    const scores = try std.math.mul(usize, heads, try std.math.mul(usize, rows, rows));
    const bytes = try std.math.mul(usize, scores, 2 * @sizeOf(f32));
    return .{ .host = bytes, .device = try std.math.add(usize, bytes, try diffusionRotaryTableBytes(cfg, rows)) };
}

pub fn imageInputGeometry(file: *const gguf_format.File, width: u32, height: u32) !Geometry {
    const cfg = try parseConfig(file);
    return targetGeometry(cfg, width, height);
}

pub fn imageTensorWorkspace(file: *const gguf_format.File, width: usize, height: usize, batch: usize) !usize {
    const layout = try imageTensorLayout(file, width, height, batch);
    const cfg = try parseConfig(file);
    return std.math.mul(usize, batch, try imageScratchBytes(cfg, layout.geometry.grid_x * layout.geometry.grid_y));
}

/// Already preprocessed NCHW pixels remain runtime operands. Companion
/// weights use the session's immutable inventory, never literal HLO tensors.
pub fn encodeNamedPixelTensorResident(cb: *const ComputeBackend, a: std.mem.Allocator, metadata: *tensor_store_mod.GgufStore, pixels: CT, width: usize, height: usize, batch: usize) !EncodedDeviceImage {
    const layout = try imageTensorLayout(&metadata.parsed, width, height, batch);
    const cfg = try parseConfig(&metadata.parsed);
    const geometry = layout.geometry;
    var weights = ProjectorWeights{ .cb = cb, .allocator = a, .gguf = metadata, .owner = null, .require_resident_weights = true };
    defer weights.deinit();
    const patch = cfg.patch_size;
    const dim = 3 * patch * patch;
    const rows = batch * geometry.grid_x * geometry.grid_y;
    const source = if (cfg.direct_unified) pixels else centered: {
        const half = try cb.fromFloat32Shape(&.{0.5}, &.{});
        defer cb.free(half);
        const shifted = try cb.primSubtract(pixels, half);
        defer cb.free(shifted);
        break :centered (try cb.multiplyScalar(shifted, 2)) orelse return error.UnsupportedPrimitiveOp;
    };
    defer if (source != pixels) cb.free(source);
    const physical = [_]i64{ @intCast(batch), 3, @intCast(geometry.grid_y), @intCast(patch), @intCast(geometry.grid_x), @intCast(patch) };
    const shaped = try cb.primReshape(source, &physical);
    defer cb.free(shaped);
    // GGUF patch projections flatten channel before the two patch axes.
    const ordered = try cb.primTranspose(shaped, &.{ 0, 2, 4, 1, 3, 5 }, &physical);
    defer cb.free(ordered);
    const patches = try cb.primReshape(ordered, &.{ @intCast(rows), @intCast(dim) });
    defer cb.free(patches);
    const encoded = if (cfg.direct_unified) unified: {
        const normalized = try layerNormVisionTensor(cb, a, &weights, patches, rows, dim, "v.patch_norm.1");
        defer cb.free(normalized);
        break :unified try encodeUnifiedPatchesResident(cb, a, &weights, cfg, normalized, geometry, batch);
    } else vision: {
        const weight = try weights.linearCt("v.patch_embd.weight", dim, cfg.vision_hidden);
        defer cb.free(weight);
        const hidden = try cb.linearNoBias(patches, weight, rows, dim, cfg.vision_hidden);
        break :vision try encodeVisionHiddenResident(cb, a, &weights, cfg, hidden, geometry, batch);
    };
    return .{ .tensor = encoded.embeddings, .tokens = batch * encoded.tokens };
}

/// Normalized NCHW pixels enter the existing image tower using only shared
/// tensor operations. Spatial dimensions are processor-selected multiples of
/// 48; patch extraction remains a reshape/transpose in compiled execution.
pub fn encodeEmbeddingGemma2PixelTensorResident(cb: *const ComputeBackend, a: std.mem.Allocator, pixels: CT, width: usize, height: usize) !EncodedDeviceImage {
    return encodeEmbeddingGemma2PixelBatchTensorResident(cb, a, pixels, width, height, 1);
}

/// One independent attention batch per image; projection/FFN dispatch is shared.
pub fn encodeEmbeddingGemma2PixelBatchTensorResident(cb: *const ComputeBackend, a: std.mem.Allocator, pixels: CT, width: usize, height: usize, batch: usize) !EncodedDeviceImage {
    if (batch == 0 or batch > 8) return error.InvalidImageBatch;
    if (width == 0 or height == 0 or width % 48 != 0 or height % 48 != 0 or width / 48 * (height / 48) > 280) return error.InvalidTensorShape;
    const cfg = embeddingGemma2ImageConfig();
    const g = Geometry{ .width = width, .height = height, .grid_x = width / 16, .grid_y = height / 16, .pooled_x = width / 48, .pooled_y = height / 48 };
    const half = try cb.fromFloat32Shape(&.{0.5}, &.{});
    defer cb.free(half);
    const centered = try cb.primSubtract(pixels, half);
    defer cb.free(centered);
    const scaled_pixels = (try cb.multiplyScalar(centered, 2)) orelse return error.UnsupportedPrimitiveOp;
    defer cb.free(scaled_pixels);
    const layout = [_]i64{ @intCast(batch), 3, @intCast(g.grid_y), 16, @intCast(g.grid_x), 16 };
    const shaped = try cb.primReshape(scaled_pixels, &layout);
    defer cb.free(shaped);
    const ordered = try cb.primTranspose(shaped, &.{ 0, 2, 4, 3, 5, 1 }, &layout);
    defer cb.free(ordered);
    const patches = try cb.primReshape(ordered, &.{ @intCast(batch * g.grid_x * g.grid_y), 768 });
    defer cb.free(patches);
    var weights = ProjectorWeights.initHuggingFace(cb, a);
    defer weights.deinit();
    const weight = try weights.linearCt("v.patch_embd.weight", 768, cfg.vision_hidden);
    defer cb.free(weight);
    const hidden = try cb.linearNoBias(patches, weight, batch * g.grid_x * g.grid_y, 768, cfg.vision_hidden);
    const encoded = try encodeVisionHiddenResident(cb, a, &weights, cfg, hidden, g, batch);
    return .{ .tensor = encoded.embeddings, .tokens = batch * encoded.tokens };
}

pub fn encodeEmbeddingGemma2VideoTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, width: u32, height: u32) !EncodedImage {
    const result = try encodeEmbeddingGemma2VideoTensorResident(cb, allocator, input, width, height);
    defer cb.free(result.tensor);
    return .{ .embeddings = try cb.toFloat32(result.tensor, allocator), .tokens = result.tokens };
}

/// Returns an owned projected tensor without a Metal soft-token readback.
pub fn encodeEmbeddingGemma2VideoTensorResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: @import("../ops/ops.zig").CT, width: u32, height: u32) !EncodedDeviceImage {
    return encodeEmbeddingGemma2VideoBatchTensorResident(cb, allocator, input, width, height, 1);
}

/// Frames share projection/FFN dispatches; SDPA has an independent batch axis.
/// Input rows are frame-major NHWC patches. The returned tensor is frame-major.
/// Workspace includes bounded groups of two Metal vision layers.
pub fn embeddingGemma2VideoScratch(width: u32, height: u32) !usize {
    if (width == 0 or height == 0 or width % 48 != 0 or height % 48 != 0) return error.InvalidTensorShape;
    return imageScratchBytes(embeddingGemma2ImageConfig(), @as(usize, width / 16) * (height / 16));
}

/// Geometry-aware cohort limit. Includes conservative dense-attention scratch.
pub fn embeddingGemma2VideoBatchCapacity(width: u32, height: u32, budget: usize) !usize {
    return embeddingGemma2VideoBatchCapacityForBackend(width, height, budget, true);
}
pub fn embeddingGemma2VideoBatchCapacityForBackend(width: u32, height: u32, budget: usize, metal: bool) !usize {
    if (width == 0 or height == 0 or width % 48 != 0 or height % 48 != 0) return error.InvalidTensorShape;
    const patches = @as(usize, width / 16) * (height / 16);
    // CPU completes each layer synchronously and retains no command-frame
    // intermediates. Its cohort ceiling must not pay Metal's two-layer cost.
    const scratch = if (metal) try imageScratchBytes(embeddingGemma2ImageConfig(), patches) else try imageLayerScratchBytes(embeddingGemma2ImageConfig(), patches);
    if (scratch > budget) return error.ImageBatchBudgetExceeded;
    const count = @min(@as(usize, 8), budget / @max(@as(usize, 1), scratch));
    return if (metal) @import("../ops/embedding_vision_plan.zig").capacity(patches, count) else count;
}

/// Prepared-video geometry uses the same arena and transient contract as images.
pub fn embeddingGemma2VideoPreparedScratch(width: u32, height: u32, frames: usize) !usize {
    if (width == 0 or height == 0 or width % 48 != 0 or height % 48 != 0 or frames == 0 or frames > 8) return error.InvalidTensorShape;
    return @import("../ops/embedding_vision_plan.zig").transientBytes(@as(usize, width / 16) * (height / 16) * frames);
}
pub fn embeddingGemma2VideoPreparedCapacity(width: u32, height: u32, budget: usize) !usize {
    var frames: usize = 8;
    while (frames > 0) : (frames -= 1) {
        const scratch = embeddingGemma2VideoPreparedScratch(width, height, frames) catch |err| {
            if (err == error.InvalidVisionPlan) continue;
            return err;
        };
        if (scratch <= budget) return frames;
    }
    return error.ImageBatchBudgetExceeded;
}

pub fn encodeEmbeddingGemma2VideoBatchTensorResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, width: u32, height: u32, frames: usize) !EncodedDeviceImage {
    return encodeEmbeddingGemma2VideoBatchTensorWithPlan(cb, allocator, input, width, height, frames, false);
}
pub fn encodeEmbeddingGemma2VideoBatchTensorWithPlan(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, width: u32, height: u32, frames: usize, required: bool) !EncodedDeviceImage {
    return encodeEmbeddingGemma2VideoBatchTensorInto(cb, allocator, input, width, height, frames, required, null);
}

/// An optional output is borrowed; the caller owns it on success and failure.
pub fn encodeEmbeddingGemma2VideoBatchTensorInto(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, width: u32, height: u32, frames: usize, required: bool, output: ?CT) !EncodedDeviceImage {
    return encodeVideoBatchInput(cb, allocator, .{ .tensor = input }, width, height, frames, required, output);
}

pub const VideoBatchInput = union(enum) {
    tensor: CT,
    gather: []const @import("../ops/metal_compute.zig").VideoGatherInput,
};
/// Preparation/weight setup precedes the owned input frame. Gather, patch
/// projection and precise positional addition share one submission and fence.
pub fn encodeVideoBatchInput(cb: *const ComputeBackend, allocator: std.mem.Allocator, source: VideoBatchInput, width: u32, height: u32, frames: usize, required: bool, output: ?CT) !EncodedDeviceImage {
    var cfg = embeddingGemma2ImageConfig();
    cfg.max_image_tokens = 140;
    cfg.require_prepared_vision = required;
    if (frames == 0 or frames > 8) return error.InvalidTensorShape;
    if (source == .gather and source.gather.len != frames) return error.InvalidTensorShape;
    if (width == 0 or height == 0 or width % 48 != 0 or height % 48 != 0) return error.InvalidTensorShape;
    const g = Geometry{ .batches = frames, .width = width, .height = height, .grid_x = width / 16, .grid_y = height / 16, .pooled_x = width / 48, .pooled_y = height / 48 };
    if (g.tokenCount() / frames > 140) return error.InvalidTensorShape;
    if (required) {
        if (!try cb.setVisionWorkspace(.{ .rows = frames * g.grid_x * g.grid_y, .hidden = cfg.vision_hidden, .intermediate = cfg.intermediate_size })) return error.PreparedVisionUnavailable;
    }
    var store = ProjectorWeights.initHuggingFace(cb, allocator);
    defer store.deinit();
    // Input-only weights and temporaries must drain before the tower: a CPU
    // position table can otherwise stay pinned through every layer's scratch.
    const positioned = input_phase: {
        const weight = try store.linearCt("v.patch_embd.weight", 768, cfg.vision_hidden);
        defer cb.free(weight);
        const positions = try store.weightCt("v.position_embd.weight");
        defer cb.free(positions);
        if (cb.kind() == .metal) {
            const shape = try cb.tensorShape(positions, allocator);
            defer allocator.free(shape);
            if (shape.len != 3 or shape[0] != 2 or shape[1] <= 0 or shape[2] != 768) return error.InvalidPositionEmbeddingShape;
            try @import("../ops/metal_compute.zig").MetalCompute.prepareVideoInput(cb, weight, positions, @intCast(shape[1]));
        }
        var input_frame = try beginVisionBoundary(cb, &store, cfg);
        defer input_frame.deinit();
        const input = switch (source) {
            .tensor => |ct| ct,
            .gather => |sources| try @import("../ops/metal_compute.zig").MetalCompute.gatherVideoInputs(cb, sources, g.grid_x * g.grid_y, 768),
        };
        defer if (source == .gather) cb.free(input);
        const projected = if (try sourceVisionSequence(cb, cfg, singleGeometry(g))) |_| try sourcePatchProjection(cb, cfg, input, weight, singleGeometry(g), frames) else try cb.linearNoBias(input, weight, frames * g.grid_x * g.grid_y, 768, cfg.vision_hidden);
        defer cb.free(projected);
        const positioned = if (try sourceVisionSequence(cb, cfg, singleGeometry(g))) |_| try addPositionEmbeddingsBatchTensor(cb, allocator, &store, cfg, projected, singleGeometry(g), frames) else try addPositionEmbeddingsDevice(cb, allocator, projected, positions, cfg.vision_hidden, g);
        errdefer cb.free(positioned);
        try input_frame.finishWithActivationViews();
        break :input_phase positioned;
    };
    const result = try encodePositionedBatchResidentInto(cb, allocator, &store, cfg, positioned, singleGeometry(g), frames, output);
    return .{ .tensor = result.embeddings, .tokens = frames * result.tokens };
}

/// Header-only grouping identity. Both spatial axes matter for position/RoPE;
/// equal token counts alone must not merge differently shaped images.
pub fn embeddingGemma2ImageGeometry(width: u32, height: u32) !Geometry {
    try image.DecodeLimits.inference_default.validate(width, height);
    if (width == 0 or height == 0) return error.InvalidImageBatch;
    return targetGeometry(embeddingGemma2ImageConfig(), width, height);
}

pub fn embeddingGemma2GeometryKey(geometry: Geometry) u64 {
    return (@as(u64, @intCast(geometry.grid_x)) << 32) | @as(u64, @intCast(geometry.grid_y));
}

/// One image marker pair plus the tokenizer's BOS/EOS tokens.
pub fn embeddingGemma2RasterSequenceLength(raster: antfly_image.BorrowedRasterAttachment) !usize {
    try raster.validate();
    try image.DecodeLimits.inference_default.validate(raster.width, raster.height);
    return targetGeometry(embeddingGemma2ImageConfig(), raster.width, raster.height).tokenCount() + 4;
}

pub fn embeddingGemma2ImageSourceRows(width: u32, height: u32) !@import("../ops/kernel_geometry.zig").SourceGemmRows {
    if (width == 0 or height == 0) return error.InvalidImageDimensions;
    try image.DecodeLimits.inference_default.validate(width, height);
    const cfg = embeddingGemma2ImageConfig();
    const geometry = targetGeometry(cfg, width, height);
    const logical = try std.math.mul(usize, geometry.grid_x, geometry.grid_y);
    return @import("../ops/kernel_geometry.zig").SourceGemmRows.resolve(logical, cfg.maxPatchCount());
}

fn embeddingGemma2ImageConfig() Config {
    return .{
        .embedding_gemma2_f32_attention = true,
        .text_hidden = 512,
        .vision_hidden = 768,
        .intermediate_size = 3072,
        .block_count = 16,
        .head_count = 12,
        .image_size = 0,
        .patch_size = 16,
        .layer_norm_eps = 1e-6,
        .image_mean = .{ 0, 0, 0 },
        .image_std = .{ 1, 1, 1 },
        .position_embeddings_per_axis = 10240,
    };
}

const audio_schedule = @import("../execution/audio_schedule.zig");
const AudioCacheRecipe = audio_schedule.AudioRecipe;
fn audioCacheConfig(cfg: AudioConfig) AudioCacheRecipe {
    return .{
        .count = 0,
        .source_bf16 = cfg.source_scalar_storage == .bf16,
        .gradient_clipping_bits = @bitCast(cfg.gradient_clipping),
        .hidden = cfg.audio_hidden,
        .output_hidden = cfg.output_hidden,
        .intermediate = cfg.intermediate_size,
        .blocks = cfg.block_count,
        .heads = cfg.head_count,
        .mel_bins = cfg.mel_bins,
        .conv_kernel = cfg.conv_kernel_size,
        .norm_eps_bits = @bitCast(cfg.layer_norm_eps),
        .residual_bits = @bitCast(cfg.residual_weight),
        .chunk = cfg.attention_chunk_size,
        .context_left = cfg.attention_context_left,
        .context_right = cfg.attention_context_right,
        .logit_cap_bits = @bitCast(cfg.attention_logit_cap),
        .invalid_logits_bits = @bitCast(cfg.attention_invalid_logits_value),
        .exclude_farthest = cfg.exclude_farthest_key,
        .frontend_device = false,
        .force_dft = false,
        .force_unfused = false,
        .host_ops_empty = false,
        .graph_allowed = false,
        .packed_layers = 0,
    };
}

test "audio cache recipe shares exact execution key and original HF packed names" {
    try built_architectures.skipUnless(.gpt);
    var cfg = embeddingGemma2AudioConfig();
    cfg.source_scalar_storage = .full_f32; // Preserve the original arithmetic/key contract.
    const recipe = audioCacheConfig(cfg);
    const segments = [_]usize{ 11, 17, 5 };
    const Legacy = struct {
        fn key(value: AudioConfig, key_segments: []const usize, key_start: usize, key_end: usize) u64 {
            var legacy = std.hash.Wyhash.init(0x616e74666c796175);
            legacy.update(std.mem.sliceAsBytes(key_segments));
            std.hash.autoHash(&legacy, .{ key_start, key_end });
            std.hash.autoHash(&legacy, .{ value.audio_hidden, value.intermediate_size, value.head_count, value.conv_kernel_size, @as(u32, @bitCast(value.layer_norm_eps)), @as(u32, @bitCast(value.residual_weight)), value.attention_chunk_size, value.attention_context_left, @as(u32, @bitCast(value.attention_logit_cap)), @as(u32, @bitCast(value.attention_invalid_logits_value)), value.exclude_farthest_key });
            return legacy.final();
        }
    };
    const start: usize = 0;
    const end: usize = 12;
    try std.testing.expectEqual(Legacy.key(cfg, &segments, start, end), recipe.key(&segments, start, end));
    try std.testing.expect(recipe.key(&segments, 0, 12) != recipe.key(&segments, 0, 6));
    var right_context = cfg;
    right_context.attention_context_right = 1;
    try std.testing.expect(recipe.key(&segments, start, end) != audioCacheConfig(right_context).key(&segments, start, end));
    try std.testing.expect(audio_schedule.supportsCudaAudioGraph(2, cfg.attention_context_right));
    try std.testing.expect(audio_schedule.supportsCudaAudioGraph(4, cfg.attention_context_right));
    try std.testing.expect(audio_schedule.supportsCudaAudioGraph(1, cfg.attention_context_right));
    try std.testing.expect(!audio_schedule.supportsCudaAudioGraph(5, cfg.attention_context_right));
    try std.testing.expect(!audio_schedule.supportsCudaAudioGraph(2, right_context.attention_context_right));
    // Cold workspace admission describes exactly the tensor geometry of the
    // segmented producer, including odd frame counts and rank-one masks.
    var batch = recipe;
    batch.frames = .{ 41, 68, 19, 0 };
    batch.count = 3;
    try batch.validate();
    var invalid = batch;
    invalid.chunk = 0;
    try std.testing.expectError(error.InvalidPreparedAudioRecipe, invalid.validate());
    invalid = batch;
    invalid.conv_kernel = 0;
    try std.testing.expectError(error.InvalidPreparedAudioRecipe, invalid.validate());
    invalid = batch;
    invalid.context_right = std.math.maxInt(usize);
    try std.testing.expectError(error.InvalidPreparedAudioRecipe, invalid.validate());
    var measured: [3]usize = undefined;
    const rows = try batch.rowsAndSegments(&measured);
    try std.testing.expectEqualSlices(usize, &segments, &measured);
    try std.testing.expectEqual(@as(usize, 33), rows);
    const full_key = batch.key(&segments, 0, batch.blocks);
    try std.testing.expect(!try batch.matchesCudaDispatch(full_key, &segments, rows, 0, batch.blocks));
    batch.graph_allowed = true;
    batch.host_ops_empty = true;
    try std.testing.expect(try batch.matchesCudaDispatch(full_key, &segments, rows, 0, batch.blocks));
    var single = batch;
    single.count = 1;
    single.frames = .{ 41, 0, 0, 0 };
    const single_rows = try single.rows();
    const single_key = single.key(&.{}, 0, single.blocks);
    try std.testing.expectEqual(@as(usize, 2), audio_schedule.ExecutionInputs.cudaCount(single.count));
    try std.testing.expect(try single.matchesCudaDispatch(single_key, &.{}, single_rows, 0, single.blocks));
    try std.testing.expect(!try single.matchesCudaDispatch(single_key, &.{single_rows}, single_rows, 0, single.blocks));
    try std.testing.expect(!try single.matchesCudaDispatch(single_key, &.{}, single_rows + 1, 0, single.blocks));
    var declared = batch;
    declared.workspace = audio_schedule.WorkspaceDeclaration.init(&.{.{ .allocate = rows * batch.hidden * @sizeOf(f32) }}, 0);
    try std.testing.expect(try declared.matchesCudaDispatch(full_key, &segments, rows, 0, batch.blocks));
    try std.testing.expect(!try declared.matchesCudaDispatch(batch.key(&segments, 1, batch.blocks), &segments, rows, 1, batch.blocks));
    try std.testing.expect(!try declared.matchesCudaDispatch(full_key, &segments, rows + 1, 0, batch.blocks));
    try std.testing.expect(!try declared.matchesCudaDispatch(full_key, &.{ 17, 11, 5 }, rows, 0, batch.blocks));
    const grouping = try audio_schedule.GroupedRows.resolve(batch.frames[0..batch.count]);
    try std.testing.expectEqual(rows, grouping.total);
    try std.testing.expectEqualSlices(usize, &.{ 0, 11, 28 }, grouping.offsets[0..batch.count]);
    const Inputs = audio_schedule.ExecutionInputs;
    var shapes: [Inputs.count][2]i64 = undefined;
    const metadata = try Inputs.describe(&shapes, rows, batch.hidden, batch.context_left, batch.heads);
    try std.testing.expectEqualSlices(i64, &.{ 33, @intCast(batch.hidden) }, metadata[Inputs.hidden].shape);
    try std.testing.expectEqualSlices(i64, &.{ @intCast(batch.context_left), @intCast(batch.hidden) }, metadata[Inputs.relative].shape);
    for (metadata[Inputs.valid..Inputs.scales]) |mask| {
        try std.testing.expectEqualSlices(i64, &.{33}, mask.shape);
        try std.testing.expectEqual(rows, mask.elements);
    }
    for (metadata[Inputs.scales..Inputs.relative]) |scale| {
        try std.testing.expectEqualSlices(i64, &.{@intCast(batch.hidden / batch.heads)}, scale.shape);
        try std.testing.expectEqual(batch.hidden / batch.heads, scale.elements);
    }
    try std.testing.expectEqualSlices(i64, &.{33}, metadata[Inputs.segment_valid].shape);
    try std.testing.expectEqual(rows, metadata[Inputs.segment_valid].elements);
    try std.testing.expectEqual(Inputs.segment_start + 1, Inputs.cuda_count);
    for (0..12) |layer| for ([_][]const u8{ "q", "k", "v" }, 0..) |component, index| {
        var original: [128]u8 = undefined;
        const logical = try std.fmt.bufPrint(&original, "a.blk.{d}.attn_{s}.weight", .{ layer, component });
        const expected = try @import("embedding_gemma2_media_weights.zig").name(std.testing.allocator, logical);
        defer std.testing.allocator.free(expected);
        var actual: [128]u8 = undefined;
        try std.testing.expectEqualStrings(expected, try AudioCacheRecipe.qkvWeightName(&actual, layer, index));
    };
}

fn audioCacheRecipe(cb: *const ComputeBackend, cfg: AudioConfig, prepared: []const *const PreparedAudio) !AudioCacheRecipe {
    if (cb.kind() != .cuda or prepared.len == 0 or prepared.len > audio_schedule.GroupedRows.max_clips) return error.UnsupportedPreparedAudioCache;
    var recipe = audioCacheConfig(try audioConfigForBackend(cb, cfg));
    recipe.count = @intCast(prepared.len);
    for (prepared, 0..) |audio_input, index| {
        if (audio_input.mel_bins != recipe.mel_bins) return error.InvalidTensorShape;
        recipe.frames[index] = audio_input.frames;
    }
    try recipe.validate();
    const host = audioHostOps();
    recipe.frontend_device = !host.features and supportsGemma4LogMel(cb);
    recipe.force_dft = platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_DFT");
    recipe.force_unfused = platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_UNFUSED");
    recipe.host_ops_empty = std.meta.eql(host, AudioHostOps{});
    recipe.depthwise_cached = !host.dwconv and !host.resident and (cb.vtable.depthwiseCausalConv1d != null or (prepared.len > 1 and cb.vtable.depthwiseCausalConv1dSegmented != null));
    recipe.graph_allowed = platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null;
    if (recipe.source_bf16 or !cb.supportsLinearPackedNamed() or host.clamp or !audioQkvFits(try recipe.rows(), recipe.hidden)) return recipe;
    for (0..recipe.blocks) |layer| {
        var specs: [3]ClampSpec = undefined;
        var supported = true;
        for ([_][]const u8{ "q", "k", "v" }, 0..) |component, index| {
            var prefix_buffer: [128]u8 = undefined;
            const prefix = try std.fmt.bufPrint(&prefix_buffer, "a.blk.{d}.attn_{s}", .{ layer, component });
            switch (try loadResidentScalarClampSpec(cb, prefix)) {
                .spec => |spec| specs[index] = spec,
                .unsupported => {
                    supported = false;
                    break;
                },
            }
        }
        if (!supported) continue;
        for (specs[1..]) |spec| if (spec.input_min != specs[0].input_min or spec.input_max != specs[0].input_max) {
            supported = false;
            break;
        };
        if (supported) recipe.packed_layers |= @as(u16, 1) << @intCast(layer);
    }
    return recipe;
}

const AudioCacheLease = struct {
    scope: ops.EmbeddingCacheScope = .{},
    recipe: ?AudioCacheRecipe = null,

    fn close(self: *AudioCacheLease, allocator: std.mem.Allocator) void {
        self.scope.close();
        if (self.recipe) |recipe| if (recipe.workspace) |workspace| allocator.free(workspace.events);
        self.* = .{};
    }

    fn admitted(self: *const AudioCacheLease) ?*const AudioCacheRecipe {
        return if (self.recipe) |*recipe| recipe else null;
    }
};

fn beginAudioCache(cb: *const ComputeBackend, allocator: std.mem.Allocator, cfg: AudioConfig, prepared: []const *const PreparedAudio) !AudioCacheLease {
    if (cb.kind() != .cuda) return .{};
    const stage = cb.embedding_stage orelse return .{}; // explicit legacy/nonStage route
    if (stage.audio_cache_fn == null) return .{};
    // Invalid/empty input keeps its original numerical validation result and
    // creates no cache payload. Supported actual prepared inputs have rows.
    for (prepared) |value| if (value.frames == 0) return .{};
    var recipe = try audioCacheRecipe(cb, cfg, prepared);
    if (!platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_OBSERVE_WORKSPACE")) {
        recipe.workspace = GroupedAudioDeclaration.compile(cb, allocator, recipe) catch |err| switch (err) {
            error.UnsupportedGroupedAudioWorkspace => null,
            else => return err,
        };
    }
    errdefer if (recipe.workspace) |workspace| allocator.free(workspace.events);
    const scope = try stage.audioCache(cb, recipe, &.{});
    return .{ .scope = scope, .recipe = recipe };
}

fn audioConfigForBackend(cb: *const ComputeBackend, declared: AudioConfig) !AudioConfig {
    var actual = declared;
    if (declared.source_scalar_storage == .bf16) actual.source_scalar_storage = try cb.sourceScalarStorage(.audio);
    if (actual.source_scalar_storage == .bf16 and (actual.audio_hidden != 1024 or actual.intermediate_size != 4096 or actual.output_hidden != 1536 or
        actual.text_hidden != 512 or actual.block_count != 12 or actual.head_count != 8 or actual.mel_bins != 128 or
        actual.conv_channels0 != 128 or actual.conv_channels1 != 32 or actual.conv_kernel_size != 5 or
        actual.attention_chunk_size != 12 or actual.attention_context_left != 13 or actual.attention_context_right != 0 or
        actual.max_audio_samples > 8192 * 640 or !actual.reject_audio_truncation or
        !std.math.isFinite(actual.layer_norm_eps) or actual.layer_norm_eps <= 0 or
        !std.math.isFinite(actual.residual_weight) or !std.math.isFinite(actual.gradient_clipping) or actual.gradient_clipping <= 0)) return error.UnsupportedSourceAudioTopology;
    return actual;
}

/// Consumes an owned result and publishes the next source rounding boundary.
fn audioSourceRoundOwned(cb: *const ComputeBackend, cfg: AudioConfig, input: CT) !CT {
    if (cfg.source_scalar_storage != .bf16) return input;
    errdefer cb.free(input);
    if (try cb.tryRoundOwnedBf16F32(input)) return input;
    const result = (try cb.tryRoundBf16F32(input)) orelse return error.SourceArithmeticUnavailable;
    if (result == input) return error.InvalidSourceArithmeticOwnership;
    cb.free(input);
    return result;
}

fn audioSourceRms(cb: *const ComputeBackend, cfg: AudioConfig, input: CT, weight: ?CT, rows: usize, width: usize, layout: ops.SourceRmsLayout, rows_per_batch: usize) !CT {
    if (cfg.source_scalar_storage != .bf16) return cb.rmsNorm(input, weight orelse return error.InvalidTensorShape, width, cfg.layer_norm_eps);
    return (try cb.tryBf16SourceOperation(&.{ .rms_norm = .{
        .input = input,
        .weight = weight,
        .rows = rows,
        .width = width,
        .epsilon = cfg.layer_norm_eps,
        .reference_layout = layout,
        .reference_rows_per_batch = rows_per_batch,
    } })) orelse error.SourceArithmeticUnavailable;
}

fn audioSourceConv(
    cb: *const ComputeBackend,
    cfg: AudioConfig,
    input: CT,
    weight: CT,
    bias: CT,
    batch: usize,
    inputs: usize,
    outputs: usize,
    height: usize,
    width: usize,
) !CT {
    if (cfg.source_scalar_storage != .bf16) return cb.conv2d(input, weight, bias, batch, inputs, outputs, height, width, 3, 3, 2, 2, 1, 1, 1);
    return (try cb.tryBf16SourceOperation(&.{ .conv3x3_stride2 = .{
        .input = input,
        .weight = weight,
        .bias = null,
        .batch = batch,
        .inputs = inputs,
        .outputs = outputs,
        .height = height,
        .width = width,
        .reduction = .vendor_f32,
    } })) orelse error.SourceArithmeticUnavailable;
}

fn audioSourceChannelRms(
    cb: *const ComputeBackend,
    a: std.mem.Allocator,
    cfg: AudioConfig,
    input: CT,
    weight: CT,
    rows: usize,
    width: usize,
    segments: []const usize,
) !CT {
    if (cfg.source_scalar_storage != .bf16 or segments.len == 0)
        return audioSourceRms(cb, cfg, input, weight, rows, width, .channel_major, rows);
    audio_schedule.GroupedRows.validatePartition(segments, rows) catch return error.InvalidTensorShape;
    if (try cb.tryBf16SourceOperation(&.{ .rms_norm = .{
        .input = input,
        .weight = weight,
        .rows = rows,
        .width = width,
        .epsilon = cfg.layer_norm_eps,
        .reference_layout = .channel_major,
        .segments = segments,
    } })) |output| return output;
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(width) })) orelse return error.SourceArithmeticUnavailable;
    errdefer cb.free(output);
    var offset: usize = 0;
    for (segments) |length| {
        const view = try cb.sliceRows2D(a, input, offset, length, width);
        defer cb.free(view);
        const normalized = try audioSourceRms(cb, cfg, view, weight, length, width, .channel_major, length);
        defer cb.free(normalized);
        if (!try cb.copyRows2D(a, output, offset, normalized, 0, length, width)) return error.SourceArithmeticUnavailable;
        offset += length;
    }
    return output;
}

fn audioSourceClamp(cb: *const ComputeBackend, input: CT, low: ?f32, high: ?f32) !CT {
    return (try cb.tryBf16SourceOperation(&.{ .clamp = .{ .input = input, .min = low, .max = high } })) orelse error.SourceArithmeticUnavailable;
}
fn audioSourceGradientBounded(cb: *const ComputeBackend, cfg: AudioConfig, input: CT) !CT {
    if (cfg.source_scalar_storage != .bf16) return input;
    const finite_max: f32 = @bitCast(@as(u32, 0x7f7f0000));
    const limit = @min(cfg.gradient_clipping, finite_max);
    return audioSourceClamp(cb, input, -limit, limit);
}

fn usesPartitionedF32Audio(cb: *const ComputeBackend, store: *const ProjectorWeights, cfg: AudioConfig) bool {
    return cb.kind() == .cuda and store.huggingface and cfg.exclude_farthest_key and cfg.source_scalar_storage == .full_f32;
}

fn audioSourceLinear(
    cb: *const ComputeBackend,
    a: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: AudioConfig,
    input: CT,
    prefix: []const u8,
    segments: []const usize,
    rows: usize,
    width: usize,
    columns: usize,
    layout: ops.SourceMatrixLayout,
    silu_output: bool,
    with_bias: bool,
) !CT {
    if (cfg.source_scalar_storage != .bf16) {
        const partition = if (usesPartitionedF32Audio(cb, store, cfg)) segments else &.{};
        if (with_bias) return audioLinearWithBias(cb, a, store, input, prefix, rows, width, columns, partition);
        return linearNoBiasMaybeClippedInternal(cb, a, store, input, prefix, rows, width, columns, silu_output, partition);
    }
    const spec = switch (try loadResidentScalarClampSpec(cb, prefix)) {
        .spec => |value| value,
        .unsupported => (try loadScalarClampSpec(a, store.source(), prefix)) orelse return error.UnsupportedSourceClampShape,
    };
    const name = try std.fmt.allocPrint(a, "{s}.weight", .{prefix});
    defer a.free(name);
    const weight = try projectorLinearWeightCt(cb, a, store, name, width, columns);
    const bias = if (with_bias) bias: {
        const bias_name = try std.fmt.allocPrint(a, "{s}.bias", .{prefix});
        defer a.free(bias_name);
        break :bias try projectorVectorWeightCt(cb, a, store, bias_name, columns);
    } else null;
    return (try cb.tryBf16SourceOperation(&.{ .linear = .{
        .input = input,
        .weight = weight,
        .bias = bias,
        .input_bounds = .{ .min = spec.input_min, .max = spec.input_max },
        .epilogue = .{ .bounds = .{ .min = spec.output_min, .max = spec.output_max }, .silu = silu_output },
        .segments = segments,
        .rows = rows,
        .width = width,
        .columns = columns,
        .reuse_projection = .{ .width = cfg.audio_hidden, .columns = cfg.intermediate_size },
        .reference_input_layout = layout,
    } })) orelse return error.SourceArithmeticUnavailable;
}

fn embeddingGemma2AudioConfig() AudioConfig {
    return .{
        .source_scalar_storage = .bf16,
        .text_hidden = 512,
        .audio_hidden = 1024,
        .output_hidden = 1536,
        .exclude_farthest_key = true,
        .max_audio_samples = 8192 * 640,
        .reject_audio_truncation = true,
        .intermediate_size = 4096,
        .block_count = 12,
        .head_count = 8,
        .mel_bins = 128,
        .layer_norm_eps = 1e-6,
    };
}
pub fn encodeEmbeddingGemma2AudioBounded(cb: *const ComputeBackend, allocator: std.mem.Allocator, bytes: []const u8, decode_options: audio.DecodeOptions, max_decode_working_bytes: usize) !EncodedAudio {
    const result = try encodeEmbeddingGemma2AudioResidentBounded(cb, allocator, bytes, decode_options, max_decode_working_bytes);
    defer cb.free(result.embeddings);
    return .{ .embeddings = try cb.toFloat32(result.embeddings, allocator), .tokens = result.tokens };
}

pub const ResidentEncodedAudio = struct {
    embeddings: CT,
    tokens: usize,
    output_ownership: ResidentProjectedImages.OutputOwnership = .unknown,
};
pub fn encodePreparedEmbeddingGemma2AudioBatchResident(cb: *const ComputeBackend, a: std.mem.Allocator, prepared: []const *const PreparedAudio) !ResidentProjectedImages {
    if (prepared.len == 0 or prepared.len > audio_schedule.GroupedRows.max_clips) return error.InvalidInputShape;
    var cache = try beginAudioCache(cb, a, embeddingGemma2AudioConfig(), prepared);
    defer cache.close(a);
    var storage = try ops.AudioStorageScope.begin(cb);
    errdefer storage.close();
    const lengths = try a.alloc(usize, prepared.len);
    errdefer a.free(lengths);
    var count: usize = 0;
    const result = encode: {
        var weights = ProjectorWeights.initHuggingFace(cb, a);
        defer weights.deinit();
        var features: [audio_schedule.GroupedRows.max_clips]AudioFeatures = undefined;
        var pointers: [audio_schedule.GroupedRows.max_clips]*AudioFeatures = undefined;
        defer for (features[0..count]) |*feature| feature.deinit();
        count = try audioFeatureCohort(cb, a, prepared, &features);
        for (pointers[0..count], 0..) |*pointer, i| pointer.* = &features[i];
        // The outer storage lease also covers feature preparation; the cohort borrows it.
        break :encode try encodeAudioFeatureCohortResidentWithinStorage(cb, a, &weights, try audioConfigForBackend(cb, embeddingGemma2AudioConfig()), pointers[0..count], lengths, &storage, cache.admitted());
    };
    errdefer cb.free(result.embeddings);
    try storage.finish();
    return .{ .allocator = a, .backend = cb, .embeddings = result.embeddings, .tokens_per_image = lengths, .hidden_size = 512, .batches_executed = 1, .max_batch_executed = count, .output_ownership = result.output_ownership };
}

fn audioFeatureCohort(cb: *const ComputeBackend, a: std.mem.Allocator, prepared: []const *const PreparedAudio, features: *[audio_schedule.GroupedRows.max_clips]AudioFeatures) !usize {
    if (prepared.len == 0 or prepared.len > audio_schedule.GroupedRows.max_clips) return error.InvalidInputShape;
    var frame = try @import("../execution/submission.zig").Scope.beginIfNeeded(cb, cb.kind() == .metal);
    defer frame.deinit();
    var count: usize = 0;
    errdefer for (features[0..count]) |*feature| feature.deinit();
    for (prepared) |item| {
        features[count] = try audioFeaturesFromPrepared(cb, a, @constCast(item));
        count += 1;
    }
    try frame.finish();
    return count;
}

pub fn encodePreparedEmbeddingGemma2AudioResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, prepared: *const PreparedAudio) !ResidentEncodedAudio {
    var cache = try beginAudioCache(cb, allocator, embeddingGemma2AudioConfig(), &.{prepared});
    defer cache.close(allocator);
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    var features = try audioFeaturesFromPrepared(cb, allocator, prepared);
    defer features.deinit();
    return encodeAudioFeatureCohortResident(cb, allocator, &weights, embeddingGemma2AudioConfig(), &.{&features}, null, cache.admitted());
}

const ClampSpec = struct {
    input_min: ?f32 = null,
    input_max: ?f32 = null,
    output_min: ?f32 = null,
    output_max: ?f32 = null,

    fn clipsInput(self: ClampSpec) bool {
        return self.input_min != null or self.input_max != null;
    }

    pub fn clipsOutput(self: ClampSpec) bool {
        return self.output_min != null or self.output_max != null;
    }
};

/// `ANTFLY_GEMMA4_AUDIO_HOST_OPS=features,clamp,glu,dwconv,attention,scale,bias,channel_norm,flatten,resident`
/// (or `all`) keeps the named encoder steps on their host path; a debug
/// knob for bisecting a device kernel against the host reference.
const AudioHostOps = struct {
    features: bool = false,
    clamp: bool = false,
    glu: bool = false,
    dwconv: bool = false,
    attention: bool = false,
    scale: bool = false,
    bias: bool = false,
    channel_norm: bool = false,
    flatten: bool = false,
    resident: bool = false,

    fn parse(spec: []const u8) AudioHostOps {
        var ops_mask = AudioHostOps{};
        var it = std.mem.splitScalar(u8, spec, ',');
        while (it.next()) |raw| {
            const item = std.mem.trim(u8, raw, " ");
            if (item.len == 0) continue;
            const all = std.mem.eql(u8, item, "all");
            inline for (comptime std.meta.fieldNames(AudioHostOps)) |reflected_name| {
                if (all or std.mem.eql(u8, item, reflected_name)) @field(ops_mask, reflected_name) = true;
            }
        }
        return ops_mask;
    }
};

var audio_host_ops_cache: ?AudioHostOps = null;

fn audioHostOps() AudioHostOps {
    if (audio_host_ops_cache) |cached| return cached;
    const parsed = if (platform.env.getenvSlice("ANTFLY_GEMMA4_AUDIO_HOST_OPS")) |spec| AudioHostOps.parse(spec) else AudioHostOps{};
    audio_host_ops_cache = parsed;
    return parsed;
}

fn loadScalarClampSpec(allocator: std.mem.Allocator, store: anytype, prefix: []const u8) !?ClampSpec {
    var spec = ClampSpec{};
    const fields = [_]struct { suffix: []const u8, slot: *?f32 }{
        .{ .suffix = "input_min", .slot = &spec.input_min },
        .{ .suffix = "input_max", .slot = &spec.input_max },
        .{ .suffix = "output_min", .slot = &spec.output_min },
        .{ .suffix = "output_max", .slot = &spec.output_max },
    };
    for (fields) |field| {
        const name = try std.fmt.allocPrint(allocator, "{s}.{s}", .{ prefix, field.suffix });
        defer allocator.free(name);
        var tensor = (try loadOptionalTensorF32(store, name)) orelse continue;
        defer tensor.deinit();
        if (tensor.data.len != 1) return null;
        field.slot.* = tensor.data[0];
    }
    return spec;
}

const ResidentClampSpecLookup = union(enum) {
    unsupported,
    spec: ClampSpec,
};

/// Reads immutable scalar clamp metadata through a backend-owned model cache.
/// This avoids downloading the same Hugging Face scalar weights for every
/// projected audio token while keeping unsupported backends on the existing
/// tensor path. A supported negative lookup is a real missing bound, not a
/// signal to retry it through `getWeight`.
fn loadResidentScalarClampSpec(cb: *const ComputeBackend, prefix: []const u8) !ResidentClampSpecLookup {
    var spec = ClampSpec{};
    const fields = [_]struct { suffix: []const u8, slot: *?f32 }{
        .{ .suffix = "input_min", .slot = &spec.input_min },
        .{ .suffix = "input_max", .slot = &spec.input_max },
        .{ .suffix = "output_min", .slot = &spec.output_min },
        .{ .suffix = "output_max", .slot = &spec.output_max },
    };
    for (fields) |field| {
        var logical_name_buffer: [256]u8 = undefined;
        const logical_name = try std.fmt.bufPrint(&logical_name_buffer, "{s}.{s}", .{ prefix, field.suffix });
        var resolved_name_buffer: [256]u8 = undefined;
        const resolved_name = hf_weights.resolve(&resolved_name_buffer, logical_name) catch |err| switch (err) {
            // Clamp bounds are optional. Some official projections have a
            // mapped weight but deliberately have no corresponding bound
            // names, so an unmapped optional name is the same as a missing
            // bound. Other resolver failures remain fatal.
            error.TensorNotFound => continue,
            else => return err,
        };
        switch (try cb.immutableResidentScalarF32(resolved_name)) {
            .unsupported => return .unsupported,
            .missing => {},
            .value => |value| field.slot.* = value,
        }
    }
    return .{ .spec = spec };
}

/// One-off encode for callers without a model-owned store (fine-tuning,
/// tools): opens the projector for this call and closes it after.
pub fn encodeProjectedImagesFromPath(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector_path: []const u8,
    images: []const []const u8,
) !ProjectedImages {
    const projector = try ProjectorStore.open(allocator, projector_path);
    defer projector.close();
    return encodeProjectedImages(cb, allocator, projector, images);
}

pub fn encodeProjectedImagesFromStore(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    gguf: *tensor_store_mod.GgufStore,
    images: []const []const u8,
) !ProjectedImages {
    var weights = ProjectorWeights.init(cb, allocator, gguf, null);
    defer weights.deinit();
    return encodeProjectedImagesWithWeights(cb, allocator, &weights, images, null);
}

fn encodeProjectedImagesWithWeights(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    images: []const []const u8,
    resample: ?image.Resample,
) !ProjectedImages {
    const cfg = if (store.owner) |owner| try storeImageConfig(owner, store.metalDiffusionSource()) else try parseConfig(&store.gguf.?.parsed);
    const options = try budgetImageBatchOptions(cfg);

    var all_embeddings = std.ArrayListUnmanaged(f32).empty;
    errdefer all_embeddings.deinit(allocator);
    var tokens_per_image = std.ArrayListUnmanaged(usize).empty;
    errdefer tokens_per_image.deinit(allocator);

    var batches_executed: usize = 0;
    var max_batch_executed: usize = 0;
    var start: usize = 0;
    while (start < images.len) {
        const count = @min(images.len - start, 4);
        var prepared: [4]PreparedImage = undefined;
        var initialized: usize = 0;
        defer for (prepared[0..initialized]) |item| item.deinit();
        for (images[start..][0..count], prepared[0..count]) |bytes, *item| {
            try cb.checkExecutionControl();
            const decoded = try image.decode(allocator, bytes);
            defer decoded.deinit(allocator);
            item.* = try prepareImageViewWithResample(allocator, store, cfg, .{ .data = decoded.data, .width = decoded.width, .height = decoded.height, .format = .rgb8 }, resample);
            initialized += 1;
        }
        var projected = try encodePreparedImagesWithWeights(cb, allocator, store, cfg, prepared[0..initialized], options);
        defer projected.deinit();
        try all_embeddings.appendSlice(allocator, projected.embeddings);
        try tokens_per_image.appendSlice(allocator, projected.tokens_per_image);
        batches_executed += projected.batches_executed;
        max_batch_executed = @max(max_batch_executed, projected.max_batch_executed);
        start += count;
    }

    const lengths = try tokens_per_image.toOwnedSlice(allocator);
    errdefer allocator.free(lengths);
    return .{
        .allocator = allocator,
        .embeddings = try all_embeddings.toOwnedSlice(allocator),
        .tokens_per_image = lengths,
        .hidden_size = cfg.text_hidden,
        .batches_executed = batches_executed,
        .max_batch_executed = max_batch_executed,
    };
}

/// The tower's weights for forwards that run on another backend than the one
/// that holds them (a `PlanCompute` wrapping it): loaded once, on the wrapped
/// backend, by the first request and borrowed by every later one. The tower
/// takes the Gemma 4 backend ops (`ops_tower`), never the source arithmetic.
pub const PlannedTowerWeights = struct {
    weights: ProjectorWeights,

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, projector: *ProjectorStore) PlannedTowerWeights {
        var weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
        weights.ops_tower = true;
        return .{ .weights = weights };
    }

    pub fn deinit(self: *PlannedTowerWeights) void {
        self.weights.deinit();
    }
};

/// `encodeProjectedImagesWithResample` with the tower's operations on
/// `forward` (a plan over the backend that holds `weights`).
pub fn encodeProjectedImagesThrough(
    forward: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: *PlannedTowerWeights,
    images: []const []const u8,
    resample: ?image.Resample,
) !ProjectedImages {
    return encodeProjectedImagesWithWeights(forward, allocator, &weights.weights, images, resample);
}

pub fn encodeProjectedAudio(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector: *ProjectorStore,
    audio_clips: []const []const u8,
) !ProjectedAudio {
    var weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    return encodeProjectedAudioWithWeights(cb, allocator, &weights, audio_clips);
}

/// One-off encode for callers without a model-owned store.
pub fn encodeProjectedAudioFromPath(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector_path: []const u8,
    audio_clips: []const []const u8,
) !ProjectedAudio {
    const projector = try ProjectorStore.open(allocator, projector_path);
    defer projector.close();
    return encodeProjectedAudio(cb, allocator, projector, audio_clips);
}

pub fn encodeProjectedAudioFromStore(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    gguf: *tensor_store_mod.GgufStore,
    audio_clips: []const []const u8,
) !ProjectedAudio {
    var weights = ProjectorWeights.init(cb, allocator, gguf, null);
    defer weights.deinit();
    return encodeProjectedAudioWithWeights(cb, allocator, &weights, audio_clips);
}

/// Internal borrowed audio input. Encoded transports and already admitted PCM
/// share the same projector frontend, without re-encoding or decoding PCM.
pub const AudioInput = union(enum) { encoded: []const u8, pcm: audio.PcmAudio };

pub fn encodeProjectedAudioInputs(cb: *const ComputeBackend, allocator: std.mem.Allocator, projector: *ProjectorStore, inputs: []const AudioInput) !ProjectedAudio {
    var weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    return encodeProjectedAudioInputsWithWeights(cb, allocator, &weights, inputs);
}

fn promptAudioConfig(cb: *const ComputeBackend, file: *const gguf_format.File) !AudioConfig {
    var cfg = try parseAudioConfig(file);
    if (cb.execution_control) |*control| {
        const work = control.imageWorkControl();
        cfg.audio_decode_options.control = .{ .context = work.context, .check_fn = work.check_fn };
    }
    return cfg;
}

/// Prompt projection can hand rows directly to the decoder's device backend.
pub fn encodeProjectedAudioForPrompt(cb: *const ComputeBackend, allocator: std.mem.Allocator, projector: *ProjectorStore, inputs: []const AudioInput) !ProjectedAudio {
    const resident_handoff = switch (cb.kind()) {
        .cuda => cudaNativePlanSelected(cb),
        .metal => cb.supportsCopyRows2D() and cb.vtable.allocUninitF32Shape != null,
        else => false,
    };
    if (!resident_handoff) return encodeProjectedAudioInputs(cb, allocator, projector, inputs);
    const cfg = try promptAudioConfig(cb, &projector.gguf.parsed);
    if (inputs.len == 0) return error.EmptyEmbeddingInput;
    var weights = ProjectorWeights.init(cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    const counts = try allocator.alloc(usize, inputs.len);
    errdefer allocator.free(counts);
    const clips = try allocator.alloc(ResidentEncodedAudio, inputs.len);
    defer allocator.free(clips);
    var initialized: usize = 0;
    defer for (clips[0..initialized]) |clip| cb.free(clip.embeddings);
    var total: usize = 0;
    for (inputs, counts) |input, *count| {
        const projected: ?ResidentEncodedAudio = if (cfg.direct_unified)
            try encodeUnifiedDirectAudioResident(cb, allocator, &weights, cfg, input)
        else switch (input) {
            .encoded => |bytes| try encodeSingleAudioResident(cb, allocator, &weights, cfg, bytes),
            .pcm => |pcm| try encodeSingleAudioPcmResident(cb, allocator, &weights, cfg, pcm),
        };
        count.* = 0;
        if (projected) |clip| {
            clips[initialized] = clip;
            initialized += 1;
            count.* = clip.tokens;
            total = try std.math.add(usize, total, clip.tokens);
        }
    }
    if (total == 0) return .{ .allocator = allocator, .embeddings = &.{}, .tokens_per_audio = counts, .hidden_size = cfg.text_hidden };
    const rows = if (initialized == 1) single: {
        initialized = 0;
        break :single clips[0].embeddings;
    } else merged: {
        const shape = [_]i32{
            std.math.cast(i32, total) orelse return error.InvalidTensorShape,
            std.math.cast(i32, cfg.text_hidden) orelse return error.InvalidTensorShape,
        };
        const output = (try cb.allocUninitF32Shape(&shape)) orelse return error.UnsupportedResidentGemma4Audio;
        errdefer cb.free(output);
        var offset: usize = 0;
        for (clips[0..initialized]) |clip| {
            if (!try cb.copyRows2D(allocator, output, offset, clip.embeddings, 0, clip.tokens, cfg.text_hidden))
                return error.UnsupportedResidentGemma4Audio;
            offset += clip.tokens;
        }
        break :merged output;
    };
    return .{ .allocator = allocator, .embeddings = &.{}, .tokens_per_audio = counts, .hidden_size = cfg.text_hidden, .resident = .{ .backend = cb, .rows = rows } };
}

fn encodeProjectedAudioWithWeights(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    audio_clips: []const []const u8,
) !ProjectedAudio {
    const inputs = try allocator.alloc(AudioInput, audio_clips.len);
    defer allocator.free(inputs);
    for (inputs, audio_clips) |*input, bytes| input.* = .{ .encoded = bytes };
    return encodeProjectedAudioInputsWithWeights(cb, allocator, store, inputs);
}

fn encodeProjectedAudioInputsWithWeights(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, inputs: []const AudioInput) !ProjectedAudio {
    const cfg = try promptAudioConfig(cb, &store.gguf.?.parsed);

    var all_embeddings = std.ArrayListUnmanaged(f32).empty;
    errdefer all_embeddings.deinit(allocator);
    var tokens_per_audio = std.ArrayListUnmanaged(usize).empty;
    errdefer tokens_per_audio.deinit(allocator);

    for (inputs) |input| {
        const encoded = switch (input) {
            .encoded => |bytes| try encodeSingleAudio(cb, allocator, store, cfg, bytes),
            .pcm => |pcm| try encodeSingleAudioPcm(cb, allocator, store, cfg, pcm),
        };
        defer allocator.free(encoded.embeddings);
        try all_embeddings.appendSlice(allocator, encoded.embeddings);
        try tokens_per_audio.append(allocator, encoded.tokens);
    }

    const embeddings = try all_embeddings.toOwnedSlice(allocator);
    errdefer allocator.free(embeddings);
    return .{
        .allocator = allocator,
        .embeddings = embeddings,
        .tokens_per_audio = try tokens_per_audio.toOwnedSlice(allocator),
        .hidden_size = cfg.text_hidden,
    };
}

pub const EncodedImage = struct {
    embeddings: []f32,
    tokens: usize,
};

pub const EncodedAudio = struct {
    embeddings: []f32,
    tokens: usize,
};

// Real-model tests can compare the producer boundaries from the pinned
// upstream implementation. This hook is absent from production builds.
fn embeddingGemma2Stage(a: std.mem.Allocator, name: []const u8, values: []const f32) !void {
    if (comptime !@import("builtin").is_test) return;
    if (platform.env.getenv("ANTFLY_GEMMA4_AUDIO_CAPTURE_STAGES")) |directory| {
        const capture_path = try std.fmt.allocPrint(a, "{s}/{s}.f32", .{ directory, name });
        defer a.free(capture_path);
        const compat = @import("../io/compat.zig");
        try compat.cwd().writeFile(compat.io(), .{ .sub_path = capture_path, .data = std.mem.sliceAsBytes(values) });
    }
    const directory = platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") orelse return;
    const path = try std.fmt.allocPrint(a, "{s}/{s}.f32", .{ directory, name });
    defer a.free(path);
    const bytes = try @import("../util/c_file.zig").readFile(a, path);
    defer a.free(bytes);
    if (bytes.len != values.len * 4) return error.InvalidTensorShape;
    var dot: f64 = 0;
    var aa: f64 = 0;
    var bb: f64 = 0;
    var max_abs: f64 = 0;
    for (values, 0..) |actual, i| {
        const expected = std.mem.bytesToValue(f32, bytes[i * 4 ..][0..4]);
        dot += @as(f64, actual) * expected;
        aa += @as(f64, actual) * actual;
        bb += @as(f64, expected) * expected;
        max_abs = @max(max_abs, @abs(@as(f64, actual) - expected));
    }
    std.debug.print("embeddinggemma2 stage={s} cosine={d:.9} max_abs={d:.9}\n", .{ name, dot / @sqrt(aa * bb), max_abs });
}

fn embeddingGemma2StageTensor(cb: *const ComputeBackend, a: std.mem.Allocator, name: []const u8, tensor: CT) !void {
    if (comptime !@import("builtin").is_test) return;
    if (platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null and platform.env.getenv("ANTFLY_GEMMA4_AUDIO_CAPTURE_STAGES") == null) return;
    const values = try cb.toFloat32(tensor, a);
    defer a.free(values);
    try embeddingGemma2Stage(a, name, values);
}

fn encodeSingleAudio(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, audio_bytes: []const u8) !EncodedAudio {
    if (cfg.direct_unified) return encodeUnifiedDirectAudio(cb, allocator, store, cfg, .{ .encoded = audio_bytes });
    const result = try encodeSingleAudioResident(cb, allocator, store, cfg, audio_bytes);
    defer cb.free(result.embeddings);
    return .{ .embeddings = try cb.toFloat32(result.embeddings, allocator), .tokens = result.tokens };
}

fn encodeSingleAudioPcm(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, pcm: audio.PcmAudio) !EncodedAudio {
    if (cfg.direct_unified) return encodeUnifiedDirectAudio(cb, allocator, store, cfg, .{ .pcm = pcm });
    const result = try encodeSingleAudioPcmResident(cb, allocator, store, cfg, pcm);
    defer cb.free(result.embeddings);
    return .{ .embeddings = try cb.toFloat32(result.embeddings, allocator), .tokens = result.tokens };
}

fn encodeSingleAudioPcmResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, pcm: audio.PcmAudio) !ResidentEncodedAudio {
    for (pcm.samples) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;
    var prepared = try prepareAudioPcmBounded(allocator, pcm, cfg.mel_bins, cfg.reject_audio_truncation, !audioHostOps().features and supportsGemma4LogMel(cb), cfg.max_audio_samples, false);
    defer prepared.deinit();
    var features = try audioFeaturesFromPrepared(cb, allocator, &prepared);
    defer features.deinit();
    return encodeAudioFeaturesResident(cb, allocator, store, cfg, &features);
}

pub fn encodeEmbeddingGemma2AudioResidentBounded(cb: *const ComputeBackend, allocator: std.mem.Allocator, bytes: []const u8, decode_options: audio.DecodeOptions, max_decode_working_bytes: usize) !ResidentEncodedAudio {
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    var cfg = embeddingGemma2AudioConfig();
    cfg.audio_decode_options = decode_options;
    cfg.max_audio_decode_working_bytes = max_decode_working_bytes;
    return encodeSingleAudioResident(cb, allocator, &weights, cfg, bytes);
}

fn encodeSingleAudioResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, audio_bytes: []const u8) !ResidentEncodedAudio {
    var cache = AudioCacheLease{};
    defer cache.close(allocator);
    var features = if (store.huggingface and cb.kind() == .cuda) bounded: {
        var prepared = try prepareAudioCpuBounded(allocator, audio_bytes, cfg.audio_decode_options, cfg.mel_bins, cfg.reject_audio_truncation, !audioHostOps().features and supportsGemma4LogMel(cb), cfg.max_audio_samples, cfg.max_audio_decode_working_bytes, true);
        defer prepared.deinit();
        cache = try beginAudioCache(cb, allocator, cfg, &.{&prepared});
        break :bounded try audioFeaturesFromPrepared(cb, allocator, &prepared);
    } else try prepareGemma4AudioFeatures(cb, allocator, audio_bytes, cfg);
    defer features.deinit();
    return encodeAudioFeatureCohortResident(cb, allocator, store, cfg, &.{&features}, null, cache.admitted());
}

/// Each conformer sees one clip's mask/context. Only its compact projected rows
/// escape, still resident for a subsequent multi-row embedding encoder call.
fn encodeAudioFeaturesResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, features: *AudioFeatures) !ResidentEncodedAudio {
    return encodeAudioFeatureCohortResident(cb, allocator, store, cfg, &.{features}, null, null);
}

fn encodeAudioFeatureCohortResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, declared_cfg: AudioConfig, features_list: []const *AudioFeatures, lengths: ?[]usize, admitted_recipe: ?*const AudioCacheRecipe) !ResidentEncodedAudio {
    const cfg = try audioConfigForBackend(cb, declared_cfg);
    if (features_list.len == 0 or features_list.len > 4 or (lengths != null and lengths.?.len != features_list.len)) return error.InvalidInputShape;
    var storage = try ops.AudioStorageScope.begin(cb);
    errdefer storage.close();
    const resident = try encodeAudioFeatureCohortResidentWithinStorage(cb, allocator, store, cfg, features_list, lengths, &storage, admitted_recipe);
    errdefer cb.free(resident.embeddings);
    try storage.finish();
    return resident;
}

// Only the owning wrapper above and the prepared-batch lexical storage owner
// call this helper. It borrows their bank and never begins or retires storage.
fn encodeAudioFeatureCohortResidentWithinStorage(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, features_list: []const *AudioFeatures, lengths: ?[]usize, storage: *ops.AudioStorageScope, admitted_recipe: ?*const AudioCacheRecipe) !ResidentEncodedAudio {
    if (features_list.len == 0 or features_list.len > 4 or (lengths != null and lengths.?.len != features_list.len)) return error.InvalidInputShape;
    const features = features_list[0];
    const cohort = features_list.len > 1;

    var profile = AudioProfile{ .cb = cb };
    const profile_enabled = gemma4AudioMetalProfileEnabled();
    const previous_profile = active_audio_profile;
    if (profile_enabled) {
        profile.start();
        active_audio_profile = &profile;
    }
    defer if (profile_enabled) {
        active_audio_profile = previous_profile;
    };

    if (@import("builtin").is_test) {
        if (features.resident) |tensor| try embeddingGemma2StageTensor(cb, allocator, "audio_features", tensor) else try embeddingGemma2Stage(allocator, "audio_features", features.data);
    }
    audioProfileMark(.features);

    // From the conv stack to the output projection every op runs on device
    // over device-resident inputs: keep them in one Metal frame so the
    // runtime submits once instead of committing and waiting after every
    // op. The frame is owned only here; a caller that already composes one
    // keeps it.
    const planned_audio = if (store.owner) |owner| (owner.planned_audio orelse plannedAudioDefault(cb.kind())) and store.gguf != null and !cohort else false;
    var frame = try Submission.beginIfNeeded(cb, !cohort and cb.kind() == .metal and gemma4AudioEncoderFrameEnabled());
    errdefer frame.deinitChecked() catch platform.inference_process_supervisor.restartWorker();

    var subsampled = try audioSubsampleCohort(cb, allocator, store, cfg, features_list);
    defer subsampled.deinit(allocator);
    var hidden = subsampled.hidden;
    var hidden_live = true;
    errdefer if (hidden_live) cb.free(hidden);
    if (@import("builtin").is_test) try embeddingGemma2StageTensor(cb, allocator, "audio_subsample", subsampled.hidden);
    audioProfileMark(.subsample);

    const valid_count = if (lengths) |counts| block: {
        var offset: usize = 0;
        var total: usize = 0;
        const segments = if (subsampled.segments.len == 0) &[_]usize{subsampled.seq_len} else subsampled.segments;
        for (counts, segments) |*count, span| {
            count.* = countTrue(subsampled.valid_mask[offset..][0..span]);
            if (count.* == 0) return error.EmptyEmbeddingInput;
            total += count.*;
            offset += span;
        }
        break :block total;
    } else countTrue(subsampled.valid_mask);
    if (valid_count == 0) return error.EmptyEmbeddingInput;

    const projector_scope: ?ProjectorAudioParameters.Cuda.ProjectorAudioScope = if (comptime @import("build_options").enable_cuda)
        if (!planned_audio and cb.kind() == .cuda and store.gguf != null and store.owner != null and !cohort) ProjectorAudioParameters.Cuda.beginProjectorAudio(cb) else null
    else
        null;
    defer if (comptime @import("build_options").enable_cuda) {
        if (projector_scope) |scope| scope.close();
    };
    var layer_inputs = try AudioLayerInputs.initCached(cb, allocator, store, cfg, subsampled.valid_mask, subsampled.segments);
    defer layer_inputs.deinit(cb);

    const grouped_frames = cohort and cb.kind() == .metal and store.huggingface and cfg.exclude_farthest_key and
        !cb.decoderRuntimeHasActiveFrame() and !cb.decoderRuntimeHasSubmittedFrame() and !profile_enabled and std.meta.eql(audioHostOps(), AudioHostOps{}) and platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null and
        !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_PIPELINED_AUDIO");
    const frame_plan = if (grouped_frames) audio_schedule.audioFramePlan(subsampled.seq_len, cfg.audio_hidden, cfg.intermediate_size) else audio_schedule.AudioFramePlan{};
    const cohort_layer_span = if (grouped_frames) frame_plan.layers else 1;
    var defer_audio_arena = false;
    const schedule_span = if (cohort) cohort_layer_span else @max(cfg.block_count, 1);
    const schedule_count = if (cohort) @divCeil(cfg.block_count, schedule_span) else @as(usize, @intFromBool(cfg.block_count != 0));
    const fits_retained_schedules = schedule_count <= audio_schedule.retained_plan_capacity;
    if (!planned_audio and cb.kind() == .metal and fits_retained_schedules and audioExecutionEligible(cb, store, cfg, &layer_inputs)) {
        if (cb.embedding_stage) |stage| if (stage.audio_scratch_fn) |prepare| {
            const Boundary = struct {
                store: *ProjectorWeights,
                frame: *Submission,

                fn quiesce(raw: *anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try self.frame.finish();
                    // The completed subsampler's weight handles belong to the
                    // current compute owner. Only independent tensors cross.
                    self.store.deinit();
                }
            };
            var boundary = Boundary{ .store = store, .frame = &frame };
            const restart_frame = frame.owns;
            var keys: [audio_schedule.retained_plan_capacity]u64 = undefined;
            const recipe = audioCacheConfig(cfg);
            for (keys[0..schedule_count], 0..) |*key, index| {
                const start = index * schedule_span;
                const end = start + @min(cfg.block_count - start, schedule_span);
                key.* = recipe.key(layer_inputs.segments, start, end);
            }
            const values = audioExecutionInputs(hidden, &layer_inputs);
            defer_audio_arena = try prepare(stage.ptr, cb, keys[0..schedule_count], &values, .{
                .storage = storage,
                .owns_active_frame = frame.owns,
                .context = &boundary,
                .quiesce = Boundary.quiesce,
            });
            if (restart_frame and !frame.owns) frame = try Submission.begin(cb);
        };
    }
    const pipelined = grouped_frames and frame_plan.in_flight == 2 and cb.decoderRuntimeSetPipelinedFrames(true);
    var pending: PendingSubmission = .{ .backend = cb };
    var frame_snapshot: ?CT = null;
    errdefer if (frame_snapshot) |snapshot| cb.free(snapshot);
    // Drain before publishing or releasing a snapshot, layer inputs, or cached weights.
    defer {
        frame.deinitChecked() catch platform.inference_process_supervisor.restartWorker();
        pending.wait() catch {
            if (pending.active) platform.inference_process_supervisor.restartWorker();
        };
        if (pipelined) _ = cb.decoderRuntimeSetPipelinedFrames(false);
    }

    // The planned forward runs the layers and the output projection as one
    // submission. The subsampler's ops share the encoder frame, which
    // completes before the plan reads their rows.
    const planned_projection: ?CT = if (planned_audio) planned: {
        try frame.finish();
        break :planned try plannedAudioEncoder(cb, allocator, store, cfg, hidden, &layer_inputs, subsampled.segments, subsampled.seq_len);
    } else null;
    const planned = if (planned_audio)
        null
    else if (projector_scope != null)
        try tryProjectorAudioExecution(cb, allocator, store, cfg, hidden, &layer_inputs, features.frames)
    else if (cb.kind() == .metal and cohort) null else try tryAudioExecutionRange(cb, allocator, store, cfg, hidden, &layer_inputs, 0, cfg.block_count, defer_audio_arena, admitted_recipe);
    if (planned) |next| {
        cb.free(hidden);
        hidden = next;
    }
    var layer: usize = 0;
    if (planned == null and planned_projection == null) while (layer < cfg.block_count) {
        try cb.checkExecutionControl();
        const end = @min(cfg.block_count, layer + cohort_layer_span);
        if (cohort and cb.kind() == .metal and !cb.decoderRuntimeHasActiveFrame()) frame = if (pipelined) try Submission.beginPipelined(cb) else try Submission.begin(cb);
        const grouped = if (cohort and cb.kind() == .metal and fits_retained_schedules) try tryAudioExecutionRange(cb, allocator, store, cfg, hidden, &layer_inputs, layer, end, defer_audio_arena, null) else null;
        const next = grouped orelse try runAudioLayers(cb, allocator, store, cfg, hidden, &layer_inputs, layer, end);
        cb.free(hidden);
        hidden = next;
        layer = end;
        // One frame holds the whole encoder: stream each layer so the device
        // starts while the host encodes the next.
        if (!cohort and frame.owns) cb.decoderRuntimeStreamFrame();
        if (cohort and frame.owns and (layer % frame_plan.layers == 0 or layer == cfg.block_count)) {
            if (pipelined) {
                try frame.submitWithActivationViews(&pending);
            } else {
                try frame.finishWithActivationViews();
            }
        }
        store.releaseCompletedNativeLayer();
        if (@import("builtin").is_test) {
            var name_buf: [128]u8 = undefined;
            try embeddingGemma2StageTensor(cb, allocator, try fmt(&name_buf, "audio_layer_{d}", .{layer - 1}), hidden);
        }
    };

    if (cohort and cb.kind() == .metal and !cb.decoderRuntimeHasActiveFrame()) frame = if (pipelined) try Submission.beginPipelined(cb) else try Submission.begin(cb);
    const projected = planned_projection orelse try audioOutputProjection(cb, allocator, store, cfg, hidden, layer_inputs.ones, subsampled.segments, subsampled.seq_len, true);
    cb.free(hidden);
    hidden_live = false;
    var projected_owned = true;
    defer if (projected_owned) cb.free(projected);
    audioProfileMark(.tail);
    const publish_projection = valid_count == subsampled.seq_len and
        try isStandaloneAudioProjection(cb, projected, valid_count, cfg.text_hidden);

    // A contiguous copy owns its destination independently of the frame.
    // Encode it before submitting the last Metal frame to share its fence.
    const contiguous_first = if (!publish_projection and valid_count != 0 and (cb.kind() == .metal or cb.kind() == .cuda) and
        cb.supportsCopyRows2D() and try cb.tensorDType(projected) == .f32)
        contiguousValidAudioRows(subsampled.valid_mask, valid_count)
    else
        null;
    // Stage only the index map for a ragged mask. The projected rows stay
    // resident and the owned result crosses the frame boundary.
    const valid_rows = if (!publish_projection and contiguous_first == null and valid_count != 0) try allocator.alloc(u32, valid_count) else null;
    defer if (valid_rows) |rows| allocator.free(rows);
    if (valid_rows) |rows| {
        var dst: usize = 0;
        for (subsampled.valid_mask, 0..) |valid, row| {
            if (valid) {
                rows[dst] = @intCast(row);
                dst += 1;
            }
        }
    }
    if (frame.owns and cb.kind() == .metal) {
        if (contiguous_first) |first| {
            frame_snapshot = try cb.snapshotRows2D(allocator, projected, first, valid_count, cfg.text_hidden);
        } else if (valid_rows) |rows| {
            if (cb.vtable.takeRows != null and try cb.tensorDType(projected) == .f32) {
                frame_snapshot = try cb.takeRows(projected, rows, rows.len, cfg.text_hidden);
            }
        }
    }
    if (pending.active) {
        if (frame.owns) try cb.detachFrameActivationViews();
        try pending.wait();
    }
    if (frame.owns) {
        try frame.finish();
        if (cohort and cb.kind() == .metal) try cb.releaseFrameActivationViews();
    }

    if (@import("builtin").is_test) try embeddingGemma2StageTensor(cb, allocator, "audio_projected", projected);
    if (publish_projection) {
        projected_owned = false;
        audioProfileMark(.readback);
        if (profile_enabled) profile.finish(subsampled.seq_len);
        return .{ .embeddings = projected, .tokens = valid_count, .output_ownership = .completed_fresh_destination };
    }
    const resident: ?CT = frame_snapshot orelse if (contiguous_first) |first|
        try cb.snapshotRows2D(allocator, projected, first, valid_count, cfg.text_hidden)
    else if (cb.vtable.takeRows != null)
        (try cb.takeRows(projected, valid_rows.?, valid_count, cfg.text_hidden)) orelse return error.UnsupportedResidentGemma4Audio
    else
        null;
    if (resident) |output_rows| {
        audioProfileMark(.readback);
        if (profile_enabled) profile.finish(subsampled.seq_len);
        return .{ .embeddings = output_rows, .tokens = valid_count };
    }
    const values = try cb.toFloat32(projected, allocator);
    defer allocator.free(values);
    const packed_values = try allocator.alloc(f32, valid_count * cfg.text_hidden);
    defer allocator.free(packed_values);
    for (valid_rows.?, 0..) |row, index| @memcpy(packed_values[index * cfg.text_hidden ..][0..cfg.text_hidden], values[row * cfg.text_hidden ..][0..cfg.text_hidden]);
    return .{ .embeddings = try deviceResidentFromFloat32(cb, packed_values, &.{ @intCast(valid_count), @intCast(cfg.text_hidden) }), .tokens = valid_count };
}

fn isStandaloneAudioProjection(cb: *const ComputeBackend, projected: CT, rows: usize, width: usize) !bool {
    const kernels = cb.vtable.kernels orelse return false;
    if (!kernels.accepts(cb.vtable)) return false;
    const measure = kernels.standaloneOutputBytes orelse return false;
    const bytes = measure(cb.ptr, projected) orelse return false;
    const required = try std.math.mul(usize, try std.math.mul(usize, rows, width), @sizeOf(f32));
    if (required == 0 or bytes < required or try cb.tensorDType(projected) != .f32) return false;
    return (try cb.tensorShapeMatches(projected, &.{ @intCast(rows), @intCast(width) })) orelse false;
}

fn checkStandaloneAudioProjection(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const root = try deviceResidentFromFloat32(&cb, &.{ 1, 2, 3, 4, 5, 6 }, &.{ 3, 2 });
    defer cb.free(root);
    try std.testing.expect(try isStandaloneAudioProjection(&cb, root, 3, 2));
    try std.testing.expect(!try isStandaloneAudioProjection(&cb, root, 2, 3));
    {
        const view = try cb.sliceRows2D(a, root, 1, 2, 2);
        defer cb.free(view);
        try std.testing.expect(!try isStandaloneAudioProjection(&cb, view, 2, 2));
        try std.testing.expect(!try isStandaloneAudioProjection(&cb, root, 3, 2));
    }
    try std.testing.expect(try isStandaloneAudioProjection(&cb, root, 3, 2));
}

test "Native standalone audio projection rejects borrowed rows" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onNative(fixture.noWeights, checkStandaloneAudioProjection);
}

test "Metal standalone audio projection rejects borrowed rows" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onMetal(fixture.noWeights, checkStandaloneAudioProjection);
}

test "CUDA standalone audio projection rejects borrowed rows" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(fixture.noWeights, checkStandaloneAudioProjection);
}

fn encodeUnifiedDirectAudio(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, input: AudioInput) !EncodedAudio {
    const result = (try encodeUnifiedDirectAudioResident(cb, a, store, cfg, input)) orelse
        return .{ .embeddings = try a.alloc(f32, 0), .tokens = 0 };
    defer cb.free(result.embeddings);
    return .{ .embeddings = try cb.toFloat32(result.embeddings, a), .tokens = result.tokens };
}

fn encodeUnifiedDirectAudioResident(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, input: AudioInput) !?ResidentEncodedAudio {
    const frames = switch (input) {
        .encoded => |bytes| try prepareGemma4RawAudioFrames(a, bytes, cfg.audio_decode_options, cfg.raw_samples_per_token, cfg.max_direct_audio_tokens),
        .pcm => |pcm| pcm_frames: {
            for (pcm.samples) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;
            break :pcm_frames try prepareGemma4RawAudioFramesPcm(a, pcm, cfg.raw_samples_per_token, cfg.max_direct_audio_tokens);
        },
    };
    defer a.free(frames);
    const count = frames.len / cfg.raw_samples_per_token;
    if (count == 0) return null;
    const matrix = try deviceResidentFromFloat32(cb, frames, &.{ @intCast(count), @intCast(cfg.raw_samples_per_token) });
    defer cb.free(matrix);
    return try projectUnifiedAudioMatrix(cb, a, store, cfg, matrix, count);
}

fn projectUnifiedAudioMatrix(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, matrix: CT, frames: usize) !ResidentEncodedAudio {
    const width = cfg.raw_samples_per_token;
    const normalized = try rmsNormNoScaleCt(cb, a, matrix, frames, width, cfg.layer_norm_eps);
    defer cb.free(normalized);
    const weight = try store.linearCt("mm.a.input_projection.weight", width, cfg.text_hidden);
    defer cb.free(weight);
    return .{ .embeddings = try cb.linearNoBias(normalized, weight, frames, width, cfg.text_hidden), .tokens = frames };
}

fn prepareGemma4RawAudioFrames(
    allocator: std.mem.Allocator,
    audio_bytes: []const u8,
    options: audio.DecodeOptions,
    samples_per_token: usize,
    max_tokens: usize,
) ![]f32 {
    var decoded = try audio.decodeBounded(allocator, audio_bytes, options, audio.default_decode_working_bytes);
    defer decoded.deinit();
    return prepareGemma4RawAudioFramesPcm(allocator, .{ .samples = decoded.samples, .sample_rate = decoded.sample_rate }, samples_per_token, max_tokens);
}

fn prepareGemma4RawAudioFramesPcm(allocator: std.mem.Allocator, decoded: audio.PcmAudio, samples_per_token: usize, max_tokens: usize) ![]f32 {
    if (samples_per_token == 0) return error.InvalidTensorShape;
    const target_rate: u32 = 16_000;
    const max_samples = std.math.mul(usize, samples_per_token, max_tokens) catch return error.InvalidTensorShape;
    const source_limit = try sourceSampleLimitForResample(max_samples, decoded.sample_rate, target_rate);
    if (decoded.samples.len > source_limit) return error.AudioInputTooLong;
    const resampled: ?[]f32 = if (decoded.sample_rate != target_rate)
        try audio.copyOrResample(allocator, decoded.samples, decoded.sample_rate, target_rate)
    else
        null;
    defer if (resampled) |owned| allocator.free(owned);
    const samples: []const f32 = if (resampled) |owned| owned else decoded.samples;
    if (samples.len > max_samples) return error.AudioInputTooLong;
    const frames = std.math.divCeil(usize, samples.len, samples_per_token) catch return error.InvalidTensorShape;
    const out_len = std.math.mul(usize, frames, samples_per_token) catch return error.InvalidTensorShape;
    const out = try allocator.alloc(f32, out_len);
    @memcpy(out[0..samples.len], samples);
    @memset(out[samples.len..], 0.0);
    return out;
}

fn sourceSampleLimitForResample(target_samples: usize, source_rate: u32, target_rate: u32) !usize {
    if (source_rate == 0 or target_rate == 0) return error.UnsupportedAudioFormat;
    const numerator = std.math.mul(u128, @as(u128, target_samples), @as(u128, source_rate)) catch
        return error.AudioInputTooLong;
    const source_samples = numerator / @as(u128, target_rate);
    return std.math.cast(usize, source_samples) orelse error.AudioInputTooLong;
}

const UnifiedWaveformTest = struct {
    const helpers = @import("../ops/media_residency_test.zig");

    fn weights(store: *@import("../ops/native_compute.zig").WeightStore) !void {
        try helpers.putWeight(store, "mm.a.input_projection.weight", &.{ 64, 640 }, null);
    }

    fn check(backend: ComputeBackend, reference: ComputeBackend) !void {
        const a = std.testing.allocator;
        var cfg = embeddingGemma2AudioConfig();
        cfg.direct_unified = true;
        cfg.raw_samples_per_token = 640;
        cfg.text_hidden = 64;
        var source: ProjectorWeights = .{ .cb = &backend, .allocator = a, .gguf = null, .owner = null, .require_resident_weights = true };
        defer source.deinit();
        var host: ProjectorWeights = .{ .cb = &reference, .allocator = a, .gguf = null, .owner = null, .require_resident_weights = true };
        defer host.deinit();
        const empty: AudioInput = .{ .pcm = .{ .samples = &.{}, .sample_rate = 16000 } };
        try std.testing.expect(try encodeUnifiedDirectAudioResident(&backend, a, &source, cfg, empty) == null);
        const samples: [641]f32 = @splat(0.25);
        const input: AudioInput = .{ .pcm = .{ .samples = &samples, .sample_rate = 16000 } };
        const before = helpers.Transfers.snapshot(backend);
        const actual = (try encodeUnifiedDirectAudioResident(&backend, a, &source, cfg, input)) orelse return error.MissingResidentAudioProjection;
        defer backend.free(actual.embeddings);
        try before.expectUnchanged(backend);
        if (backend.kind() == .metal)
            try std.testing.expect(@import("../ops/metal_compute.zig").MetalCompute.debugHasDeviceTensor(&backend, actual.embeddings));
        const expected = try encodeUnifiedDirectAudio(&reference, a, &host, cfg, input);
        defer a.free(expected.embeddings);
        try std.testing.expectEqual(@as(usize, 2), actual.tokens);
        try std.testing.expectEqual(expected.tokens, actual.tokens);
        const values = try backend.toFloat32(actual.embeddings, a);
        defer a.free(values);
        try std.testing.expectEqual(expected.embeddings.len, values.len);
        for (expected.embeddings, values) |want, have| try std.testing.expectApproxEqAbs(want, have, 1e-4);
    }
};

test "Metal unified waveform projection shares host math and preserves empty clips" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(UnifiedWaveformTest.weights, UnifiedWaveformTest.check);
}

test "CUDA unified waveform projection shares host math and preserves empty clips" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(UnifiedWaveformTest.weights, UnifiedWaveformTest.check);
}

test "gemma4 direct audio frames preserve raw waveform samples" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const samples = [_]f32{ 0.0, 0.25, -0.5, 0.75, -0.25 };
    const wav_bytes = try audio.wav.encodeMono(allocator, &samples, .{
        .audio_format = 1,
        .sample_rate = 16_000,
        .bits_per_sample = 16,
    });
    defer allocator.free(wav_bytes);

    const frames = try prepareGemma4RawAudioFrames(allocator, wav_bytes, .{}, 4, 4);
    defer allocator.free(frames);

    try std.testing.expectEqual(@as(usize, 8), frames.len);
    for (samples, 0..) |expected, idx| {
        try std.testing.expectApproxEqAbs(expected, frames[idx], 1.0 / 32768.0);
    }
    try std.testing.expectEqual(@as(f32, 0.0), frames[5]);
    try std.testing.expectEqual(@as(f32, 0.0), frames[6]);
    try std.testing.expectEqual(@as(f32, 0.0), frames[7]);

    var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 1 });
    const frame_allocator = failing.allocator();
    const from_pcm = try prepareGemma4RawAudioFramesPcm(frame_allocator, .{
        .samples = &samples,
        .sample_rate = 16_000,
    }, 4, 4);
    defer frame_allocator.free(from_pcm);
    try std.testing.expectEqualSlices(f32, &samples, from_pcm[0..samples.len]);
    try std.testing.expectEqualSlices(f32, &.{ 0, 0, 0 }, from_pcm[samples.len..]);
}

test "gemma4 audio source window is bounded before resampling" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(@as(usize, 30), try sourceSampleLimitForResample(480_000, 1, 16_000));
    try std.testing.expectEqual(@as(usize, 1_440_000), try sourceSampleLimitForResample(480_000, 48_000, 16_000));
    try std.testing.expectError(error.UnsupportedAudioFormat, sourceSampleLimitForResample(480_000, 0, 16_000));
}

pub const AudioFeatures = struct {
    allocator: std.mem.Allocator,
    data: []f32,
    resident: ?CT = null,
    backend: ?*const ComputeBackend = null,
    mask: []bool,
    frames: usize,
    mel_bins: usize,

    pub fn deinit(self: *AudioFeatures) void {
        if (self.resident) |tensor| self.backend.?.free(tensor);
        self.allocator.free(self.data);
        self.allocator.free(self.mask);
    }
};

const SubsampledAudio = struct {
    hidden: CT,
    valid_mask: []bool,
    seq_len: usize,
    segments: []usize = &.{},

    pub fn deinit(self: *SubsampledAudio, allocator: std.mem.Allocator) void {
        allocator.free(self.valid_mask);
        allocator.free(self.segments);
    }
};

const AudioFrontendRecipe = struct {
    mutex: std.atomic.Mutex = .unlocked,
    ready: bool = false,
    basis_ready: bool = false,
    cpu_basis_ready: bool = false,
    fused_ready: bool = false,
    fused_plan: [logmel_plan.size]f32 = undefined,
    fft_ready: bool = false,
    fft_twiddles: [512]f32 = undefined,
    builds: usize = 0,
    basis_builds: usize = 0,
    window: [320]f32 = undefined,
    filters: [128 * 257]f32 = undefined,
    basis: [514 * 320]f32 = undefined,
    cpu_basis: [320 * 514]f32 = undefined,
    fn fused(self: *@This()) ![]const f32 {
        _ = self.get(128, false);
        const tw = self.fft();
        platform.sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (!self.fused_ready) {
            try logmel_plan.fill(&self.fused_plan, tw, &self.window, &self.filters);
            self.fused_ready = true;
        }
        return &self.fused_plan;
    }
    fn fft(self: *@This()) []const f32 {
        platform.sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (!self.fft_ready) {
            fft512.fillTwiddles(&self.fft_twiddles);
            self.fft_ready = true;
        }
        return &self.fft_twiddles;
    }
    fn cpuBasis(self: *@This(), frame_length: usize, fft_length: usize) ?[]const f32 {
        if (frame_length != 320 or fft_length != 512) return null;
        platform.sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (!self.basis_ready) {
            fillAudioDftBasis(&self.basis, 320, 512);
            self.basis_ready = true;
            self.basis_builds += 1;
        }
        if (!self.cpu_basis_ready) {
            for (0..320) |row| for (0..514) |col| {
                self.cpu_basis[row * 514 + col] = self.basis[col * 320 + row];
            };
            self.cpu_basis_ready = true;
        }
        return &self.cpu_basis;
    }
    const View = struct { window: []const f32, filters: []const f32, basis: []const f32 };
    fn get(self: *@This(), mel_bins: usize, want_basis: bool) ?View {
        if (mel_bins != 128) return null;
        platform.sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (!self.ready) {
            fillAudioWindow(&self.window);
            var points: [130]f32 = undefined;
            fillGemma4MelFilterbank(&self.filters, &points, 128, 512, 16000);
            self.ready = true;
            self.builds += 1;
        }
        if (want_basis and !self.basis_ready) {
            fillAudioDftBasis(&self.basis, 320, 512);
            self.basis_ready = true;
            self.basis_builds += 1;
        }
        return .{ .window = &self.window, .filters = &self.filters, .basis = if (want_basis) &self.basis else &.{} };
    }
};
// Less than 2 MiB of fixed process recipe storage. It contains no audio,
// model weights, request pointers or dynamically extensible cache entries.
var audio_frontend_recipe: AudioFrontendRecipe = .{};
fn fillAudioWindow(window: []f32) void {
    for (window, 0..) |*value, i| {
        const t = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(window.len));
        value.* = 0.5 - 0.5 * @cos(2.0 * std.math.pi * t);
    }
}
fn fillAudioDftBasis(basis: []f32, frame_length: usize, fft_length: usize) void {
    for (0..fft_length / 2 + 1) |bin| for (0..frame_length) |col| {
        const angle = 2.0 * std.math.pi * @as(f64, @floatFromInt(bin * col)) / @as(f64, @floatFromInt(fft_length));
        basis[(2 * bin) * frame_length + col] = @floatCast(@cos(angle));
        basis[(2 * bin + 1) * frame_length + col] = @floatCast(-@sin(angle));
    };
}

pub const PreparedAudio = struct {
    allocator: std.mem.Allocator,
    samples: []f32,
    window: []const f32,
    filters: []const f32,
    mask: []bool,
    frames: usize,
    mel_bins: usize,
    owns_frontend: bool = true,
    pub fn deinit(self: *PreparedAudio) void {
        self.allocator.free(self.samples);
        if (self.owns_frontend) {
            self.allocator.free(self.window);
            self.allocator.free(self.filters);
        }
        self.allocator.free(self.mask);
    }
    pub fn retainedBytes(self: PreparedAudio) usize {
        const owned_frontend = if (self.owns_frontend) self.window.len + self.filters.len else 0;
        return (self.samples.len + owned_frontend) * @sizeOf(f32) + self.mask.len;
    }
    pub fn tokenCount(self: PreparedAudio) usize {
        var count: usize = 0;
        var frame: usize = 0;
        while (frame < self.mask.len) : (frame += 4) count += @intFromBool(self.mask[frame]);
        return count;
    }
};
pub fn prepareEmbeddingGemma2Audio(allocator: std.mem.Allocator, bytes: []const u8, options: audio.DecodeOptions) !PreparedAudio {
    return prepareEmbeddingGemma2AudioWithPacking(allocator, bytes, options, true);
}
/// Inspect only trustworthy sample-count headers. Unknown durations retain the
/// full model envelope; admission must never infer a 30-second input limit.
pub fn embeddingGemma2EncodedAudioSequenceBound(bytes: []const u8) !usize {
    return embeddingGemma2EncodedAudioSequenceBoundWithOptions(bytes, .{});
}

const AudioSampleGeometry = struct { samples: usize, rate: u32 };

/// Trust the same validated sample-count headers for embedding and generation
/// admission. Unknown transport durations retain the model's declared bound.
fn encodedAudioSampleGeometry(bytes: []const u8, options: audio.DecodeOptions) !?AudioSampleGeometry {
    const generic = @import("inference_audio");
    const format = generic.detectFormatWithOptions(bytes, options) orelse return error.UnsupportedAudioFormat;
    return switch (format) {
        .wav => wav: {
            const parsed = try generic.wav.parseData(bytes);
            const frame_bytes = try std.math.mul(usize, parsed.channels, parsed.format.bits_per_sample / 8);
            if (frame_bytes == 0 or parsed.data.len % frame_bytes != 0) return error.InvalidAudioInput;
            break :wav .{ .samples = parsed.data.len / frame_bytes, .rate = parsed.format.sample_rate };
        },
        .flac => flac: {
            const parsed = try generic.flac.parseStreamInfo(bytes);
            break :flac if (parsed.total_samples != 0) .{ .samples = std.math.cast(usize, parsed.total_samples) orelse return error.AudioTooLarge, .rate = parsed.sample_rate } else null;
        },
        else => null,
    };
}

pub fn embeddingGemma2EncodedAudioSequenceBoundWithOptions(bytes: []const u8, options: audio.DecodeOptions) !usize {
    const info = try encodedAudioSampleGeometry(bytes, options);
    if (info) |known| {
        if (known.rate == 0) return error.UnsupportedAudioFormat;
        const samples = (try std.math.mul(u128, known.samples, 16000) + known.rate - 1) / known.rate;
        if (samples > embeddingGemma2AudioConfig().max_audio_samples) return error.EmbeddingSequenceTooLong;
        // ceil(samples/640) bounds output stride, plus BOS/EOS/media wrappers.
        return @min(@as(usize, 8192), @as(usize, @intCast((samples + 639) / 640)) + 4);
    }
    return 8192;
}

// A container's video duration cannot bound its soundtrack. Count the selected
// audio access units, including timestamp gaps, without constructing PCM.
fn containerAudioSampleBound(allocator: std.mem.Allocator, bytes: []const u8, options: audio.DecodeOptions) !?AudioSampleGeometry {
    const generic = @import("inference_audio");
    const kind = generic.detectFormatWithOptions(bytes, options) orelse return null;
    if (kind != .webm and kind != .mp4) return null;
    var budget = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = allocator, .limit = generic.default_decode_working_bytes };
    const control = @import("antfly_media").source.Control{ .context = options.control.context, .check_fn = options.control.check_fn };
    try control.check();
    if (kind == .webm) {
        var track = @import("antfly_media").webm_audio.demuxControlled(budget.allocator(), bytes, control) catch |err| return if (budget.denied) error.AudioTooLarge else err;
        defer track.deinit();
        const bound = (try generic.webm.sampleUpperBound(track, options.control)) orelse return null;
        return .{ .samples = bound.samples, .rate = bound.rate };
    }
    var track = @import("antfly_media").mp4_audio.demuxControlled(budget.allocator(), bytes, control) catch |err| return if (budget.denied) error.AudioTooLarge else err;
    defer track.deinit();
    try options.control.check();
    const frames: usize, const rate: u32 = switch (track.codec) {
        .alac => b: {
            const cookie = try generic.alac.parseMagicCookie(track.decoder_config);
            break :b .{ cookie.frame_length, cookie.sample_rate };
        },
        .aac => b: {
            const asc = try generic.aac.parseAudioSpecificConfig(track.decoder_config);
            if (asc.object_type != 2 or asc.sample_rate != track.sample_rate or asc.extension_sample_rate != null) return null;
            // AAC-LC carries at most 1024 core samples per access unit. Allow
            // a doubled output frame for implicit spectral band replication.
            break :b .{ 2048, asc.sample_rate };
        },
    };
    const upper = track.access_units.len *| frames;
    return .{ .samples = @min(upper, track.playable_frames orelse upper), .rate = rate };
}

/// Upper bound for soft audio rows and prompt wrappers, before projection.
/// Consume the loaded projector's frontend metadata instead of assuming an
/// embedding model's sample limit, stride, or raw-waveform layout.
pub fn projectedAudioPromptTokenAllowance(allocator: std.mem.Allocator, file: *const gguf_format.File, inputs: []const AudioInput, control: @import("inference_audio").work_control.Control) !usize {
    var cfg = try parseAudioConfig(file);
    cfg.audio_decode_options.control = control;
    return audioPromptTokenAllowanceForConfig(allocator, cfg, inputs);
}

fn audioPromptTokenAllowanceForConfig(allocator: std.mem.Allocator, cfg: AudioConfig, inputs: []const AudioInput) !usize {
    const stride = if (cfg.direct_unified) cfg.raw_samples_per_token else 640;
    if (stride == 0) return error.InvalidAudioInput;
    const maximum = if (cfg.direct_unified) cfg.max_direct_audio_tokens else (cfg.max_audio_samples + 639) / 640;
    var total: usize = 0;
    for (inputs) |input| {
        const geometry: ?AudioSampleGeometry = switch (input) {
            .encoded => |bytes| (try encodedAudioSampleGeometry(bytes, cfg.audio_decode_options)) orelse if (cfg.direct_unified) try containerAudioSampleBound(allocator, bytes, cfg.audio_decode_options) else null,
            .pcm => |pcm| .{ .samples = pcm.samples.len, .rate = pcm.sample_rate },
        };
        var rows = maximum;
        if (geometry) |known| {
            if (known.rate == 0) return error.UnsupportedAudioFormat;
            const samples = (try std.math.mul(u128, known.samples, 16000) + known.rate - 1) / known.rate;
            // Truncating standard frontends and rejecting raw frontends both
            // guarantee that every accepted invocation fits this bound.
            rows = @intCast(@min(@as(u128, maximum), (samples + stride - 1) / stride));
        }
        total = try std.math.add(usize, total, try std.math.add(usize, rows, 4));
    }
    return total;
}

test "unified soundtrack admission bounds decoded samples without charging the full context" {
    try built_architectures.skipUnless(.gpt);
    inline for (.{ "codecs/hevc-aac.mp4", "vp8-opus-speech.webm" }) |name| {
        const bytes = @embedFile("../testdata/video/" ++ name);
        const bound = (try containerAudioSampleBound(std.testing.allocator, bytes, .{})).?;
        var pcm = try audio.decodeBounded(std.testing.allocator, bytes, .{}, audio.default_decode_working_bytes);
        defer pcm.deinit();
        try std.testing.expect(@as(u128, bound.samples) * pcm.sample_rate >= @as(u128, pcm.samples.len) * bound.rate);
        try std.testing.expect(bound.samples < @as(usize, bound.rate) * 30);
    }
}

test "unified soundtrack preparation honors cancellation" {
    try built_architectures.skipUnless(.gpt);
    const Cancel = struct {
        fn check(_: ?*const anyopaque) !void {
            return error.Canceled;
        }
    };
    const bytes = @embedFile("../testdata/video/vp8-opus-speech.webm");
    try std.testing.expectError(error.Canceled, prepareGemma4RawAudioFrames(
        std.testing.allocator,
        bytes,
        .{ .control = .{ .check_fn = Cancel.check } },
        640,
        750,
    ));
}

pub fn prepareEmbeddingGemma2AudioForBackend(a: std.mem.Allocator, bytes: []const u8, options: audio.DecodeOptions, backend: @import("../backends/backends.zig").BackendType) !PreparedAudio {
    return prepareEmbeddingGemma2AudioForBackendBounded(a, bytes, options, backend, audio.default_decode_working_bytes);
}
pub fn prepareEmbeddingGemma2AudioForBackendBounded(a: std.mem.Allocator, bytes: []const u8, options: audio.DecodeOptions, backend: @import("../backends/backends.zig").BackendType, max_decode_working_bytes: usize) !PreparedAudio {
    if (backend != .cuda) return prepareEmbeddingGemma2AudioWithPackingBounded(a, bytes, options, backend != .native, max_decode_working_bytes);
    const cfg = embeddingGemma2AudioConfig();
    return prepareAudioCpuBounded(a, bytes, options, cfg.mel_bins, cfg.reject_audio_truncation, true, cfg.max_audio_samples, max_decode_working_bytes, true);
}
pub fn prepareEmbeddingGemma2AudioWithPacking(allocator: std.mem.Allocator, bytes: []const u8, options: audio.DecodeOptions, prewarm_device_recipe: bool) !PreparedAudio {
    return prepareEmbeddingGemma2AudioWithPackingBounded(allocator, bytes, options, prewarm_device_recipe, audio.default_decode_working_bytes);
}
pub fn prepareEmbeddingGemma2AudioWithPackingBounded(allocator: std.mem.Allocator, bytes: []const u8, options: audio.DecodeOptions, prewarm_device_recipe: bool, max_decode_working_bytes: usize) !PreparedAudio {
    return prepareAudioCpuBounded(allocator, bytes, options, 128, true, prewarm_device_recipe, 480_000, max_decode_working_bytes, false);
}
fn prepareAudioCpuBounded(allocator: std.mem.Allocator, audio_bytes: []const u8, decode_options: audio.DecodeOptions, mel_bins: usize, strict: bool, prewarm_device_recipe: bool, max_samples: usize, max_decode_working_bytes: usize, reference_resample: bool) !PreparedAudio {
    var decoded = audio.decodeBounded(allocator, audio_bytes, decode_options, max_decode_working_bytes) catch |err| switch (err) {
        error.OutOfMemory, error.AudioTooLarge => return err,
        else => return if (reference_resample) error.InvalidAudioInput else err,
    };
    defer decoded.deinit();
    if (audio.detectFormat(audio_bytes) == .flac) {
        // STREAMINFO is useful for admission only when decode agrees. Reject
        // a false duration before allocating resampling/packed feature buffers.
        const info = try @import("inference_audio").flac.parseStreamInfo(audio_bytes);
        if (info.total_samples != 0 and info.total_samples != decoded.samples.len) return error.InvalidAudioInput;
    }
    if (strict) for (decoded.samples) |sample| if (!std.math.isFinite(sample)) return error.InvalidAudioSamples;
    return prepareAudioPcmBounded(allocator, .{ .samples = decoded.samples, .sample_rate = decoded.sample_rate }, mel_bins, strict, prewarm_device_recipe, max_samples, reference_resample);
}

/// Matches resampling and the every-fourth-row feature mask without allocating
/// FFT/filterbank state. Used before admitting model-sized audio windows.
pub fn embeddingGemma2PcmSequenceLength(samples: usize, sample_rate: u32) !usize {
    if (sample_rate == 0 or sample_rate > 192000 or samples == 0) return error.UnsupportedAudioFormat;
    if (@as(u128, samples) * 16000 > @as(u128, sample_rate) * 480000) return error.AudioTooLong;
    const ratio = @as(f64, @floatFromInt(sample_rate)) / 16000.0;
    const real: usize = @intFromFloat(@as(f64, @floatFromInt(samples)) / ratio);
    if (real <= 160) return error.EmptyEmbeddingInput;
    return (real - 161) / 640 + 1 + 4;
}

pub fn prepareEmbeddingGemma2AudioPcm(allocator: std.mem.Allocator, pcm: audio.PcmAudio) !PreparedAudio {
    return prepareEmbeddingGemma2AudioPcmWithPacking(allocator, pcm, true);
}
pub fn prepareEmbeddingGemma2AudioPcmWithPacking(allocator: std.mem.Allocator, pcm: audio.PcmAudio, prewarm_device_recipe: bool) !PreparedAudio {
    if (pcm.sample_rate == 0 or pcm.sample_rate > 192000 or pcm.samples.len == 0) return error.UnsupportedAudioFormat;
    for (pcm.samples) |sample| if (!std.math.isFinite(sample)) return error.UnsupportedAudioFormat;
    return prepareAudioPcm(allocator, pcm, 128, true, prewarm_device_recipe);
}
fn prepareAudioPcm(allocator: std.mem.Allocator, pcm: audio.PcmAudio, mel_bins: usize, strict: bool, prewarm_device_recipe: bool) !PreparedAudio {
    return prepareAudioPcmBounded(allocator, pcm, mel_bins, strict, prewarm_device_recipe, 480_000, false);
}
fn prepareAudioPcmBounded(allocator: std.mem.Allocator, pcm: audio.PcmAudio, mel_bins: usize, strict: bool, prewarm_device_recipe: bool, max_samples: usize, reference_resample: bool) !PreparedAudio {
    const target_rate: u32 = 16_000;
    const frame_length: usize = 320;
    const hop_length: usize = 160;
    const fft_length: usize = 512;
    const pad_multiple: usize = 128;

    if (pcm.sample_rate == 0) return error.UnsupportedAudioFormat;
    if (strict and @as(u64, pcm.samples.len) * target_rate > @as(u64, pcm.sample_rate) * max_samples) return if (reference_resample) error.EmbeddingSequenceTooLong else error.AudioTooLong;
    const source_limit = try sourceSampleLimitForResample(max_samples, pcm.sample_rate, target_rate);
    const source_window = pcm.samples[0..@min(pcm.samples.len, source_limit)];
    const resampled = if (reference_resample) try embedding_gemma2_resample.resample(allocator, source_window, pcm.sample_rate, target_rate) else try audio.copyOrResample(allocator, source_window, pcm.sample_rate, target_rate);
    defer allocator.free(resampled);

    const real_samples: usize = @min(resampled.len, max_samples);
    var padded_samples_len: usize = real_samples;
    if (padded_samples_len % pad_multiple != 0) {
        padded_samples_len += pad_multiple - (padded_samples_len % pad_multiple);
    }
    const pad_left = frame_length / 2;
    const total_samples = padded_samples_len + pad_left;
    const frame_size_for_unfold = frame_length + 1;
    const frames = if (total_samples >= frame_size_for_unfold)
        (total_samples - frame_size_for_unfold) / hop_length + 1
    else
        0;
    if (reference_resample and (frames == 0 or real_samples <= frame_length / 2)) return error.EmptyAudioInput;

    const mask = try allocator.alloc(bool, frames);
    errdefer allocator.free(mask);
    if (frames == 0 and strict) return error.EmptyEmbeddingInput;
    const samples = try allocator.alloc(f32, total_samples);
    errdefer allocator.free(samples);
    @memset(samples, 0.0);
    @memcpy(samples[pad_left..][0..real_samples], resampled[0..real_samples]);

    // The device fallback borrows a process-wide basis, so warming it here
    // does not add buffers to the prepared clip.
    const recipe = audio_frontend_recipe.get(mel_bins, prewarm_device_recipe);
    const filters = if (recipe) |plan| plan.filters else try gemma4MelFilterbank(allocator, mel_bins, fft_length, target_rate);
    errdefer if (recipe == null) allocator.free(filters);
    const window: []const f32 = if (recipe) |plan| plan.window else create: {
        const values = try allocator.alloc(f32, frame_length);
        fillAudioWindow(values);
        break :create values;
    };
    errdefer if (recipe == null) allocator.free(window);
    for (0..frames) |frame| {
        const frame_end = frame * hop_length + frame_size_for_unfold - 1;
        mask[frame] = frame_end >= pad_left and frame_end < pad_left + real_samples;
    }
    const prepared = PreparedAudio{ .allocator = allocator, .samples = samples, .window = window, .filters = filters, .mask = mask, .frames = frames, .mel_bins = mel_bins, .owns_frontend = recipe == null };
    // The two stride-two subsampling layers retain every fourth mask row.
    // Padded frames alone do not guarantee any usable projected audio tokens.
    // Reject these clips before GPU execution so preparation can attribute the
    // error to one item rather than aborting its entire encoder cohort.
    if (prepared.tokenCount() == 0) return error.EmptyEmbeddingInput;
    return prepared;
}
fn prepareGemma4AudioFeatures(cb: *const ComputeBackend, allocator: std.mem.Allocator, bytes: []const u8, cfg: AudioConfig) !AudioFeatures {
    var prepared = try prepareAudioCpuBounded(allocator, bytes, cfg.audio_decode_options, cfg.mel_bins, cfg.reject_audio_truncation, !audioHostOps().features and supportsGemma4LogMel(cb), cfg.max_audio_samples, cfg.max_audio_decode_working_bytes, false);
    defer prepared.deinit();
    return audioFeaturesFromPrepared(cb, allocator, &prepared);
}
/// CPU processor output is a runtime operand of the compiled audio tower.
pub fn prepareEmbeddingGemma2AudioFeatures(allocator: std.mem.Allocator, prepared: *const PreparedAudio) !AudioFeatures {
    const out = try allocator.alloc(f32, prepared.frames * prepared.mel_bins);
    errdefer allocator.free(out);
    const mask = try allocator.dupe(bool, prepared.mask);
    errdefer allocator.free(mask);
    if (prepared.frames > 0) try gemma4LogMelFrames(allocator, prepared.samples, prepared.frames, 160, 320, 512, prepared.window, prepared.filters, prepared.mel_bins, 1e-3, mask, out, audio.blas_available);
    return .{ .allocator = allocator, .data = out, .mask = mask, .frames = prepared.frames, .mel_bins = prepared.mel_bins };
}

pub const NamedAudioLayout = struct { width: usize, hidden: usize, max_tokens: usize, raw: bool };

pub fn namedAudioLayout(file: *const gguf_format.File, frames: usize, width: usize) !NamedAudioLayout {
    const cfg = try parseAudioConfig(file);
    const expected = if (cfg.direct_unified) cfg.raw_samples_per_token else cfg.mel_bins;
    const maximum = if (cfg.direct_unified) cfg.max_direct_audio_tokens else cfg.max_audio_samples / 160 + 4;
    if (frames == 0 or frames > maximum or width != expected) return error.InvalidInputShape;
    return .{ .width = expected, .hidden = cfg.text_hidden, .max_tokens = if (cfg.direct_unified) frames else audio_schedule.subsampledRows(frames), .raw = cfg.direct_unified };
}

/// Host-only waveform decoding and the checkpoint's existing feature policy.
/// The returned values are supplied as runtime operands to the learned tower.
pub fn prepareNamedAudio(a: std.mem.Allocator, file: *const gguf_format.File, input: AudioInput) !AudioFeatures {
    const cfg = try parseAudioConfig(file);
    if (cfg.direct_unified) {
        const frames = switch (input) {
            .encoded => |bytes| try prepareGemma4RawAudioFrames(a, bytes, cfg.audio_decode_options, cfg.raw_samples_per_token, cfg.max_direct_audio_tokens),
            .pcm => |pcm| try prepareGemma4RawAudioFramesPcm(a, pcm, cfg.raw_samples_per_token, cfg.max_direct_audio_tokens),
        };
        errdefer a.free(frames);
        const count = frames.len / cfg.raw_samples_per_token;
        const mask = try a.alloc(bool, count);
        @memset(mask, true);
        return .{ .allocator = a, .data = frames, .mask = mask, .frames = count, .mel_bins = cfg.raw_samples_per_token };
    }
    var prepared = switch (input) {
        .encoded => |bytes| try prepareAudioCpuBounded(a, bytes, cfg.audio_decode_options, cfg.mel_bins, cfg.reject_audio_truncation, false, cfg.max_audio_samples, cfg.max_audio_decode_working_bytes, false),
        .pcm => |pcm| try prepareAudioPcmBounded(a, pcm, cfg.mel_bins, cfg.reject_audio_truncation, false, cfg.max_audio_samples, false),
    };
    defer prepared.deinit();
    return prepareEmbeddingGemma2AudioFeatures(a, &prepared);
}

pub fn encodeNamedAudioTensorResident(cb: *const ComputeBackend, a: std.mem.Allocator, metadata: *tensor_store_mod.GgufStore, input: CT, mask: []const bool, frames: usize, width: usize) !ResidentEncodedAudio {
    const layout = try namedAudioLayout(&metadata.parsed, frames, width);
    if (mask.len != frames) return error.InvalidInputShape;
    const cfg = try parseAudioConfig(&metadata.parsed);
    var weights = ProjectorWeights{ .cb = cb, .allocator = a, .gguf = metadata, .owner = null, .require_resident_weights = true };
    defer weights.deinit();
    if (layout.raw) {
        for (mask) |valid| if (!valid) return error.InvalidAttentionMask;
        const matrix = try cb.primReshape(input, &.{ @intCast(frames), @intCast(width) });
        defer cb.free(matrix);
        return projectUnifiedAudioMatrix(cb, a, &weights, cfg, matrix, frames);
    }
    var features = AudioFeatures{ .allocator = a, .data = &.{}, .resident = input, .backend = cb, .mask = @constCast(mask), .frames = frames, .mel_bins = width };
    return encodeAudioFeaturesResident(cb, a, &weights, cfg, &features);
}

/// Borrow runtime log-mel values; projection stays in the captured program.
pub fn encodeEmbeddingGemma2AudioFeatureTensorResident(cb: *const ComputeBackend, a: std.mem.Allocator, input: CT, mask: []const bool, frames: usize, mel_bins: usize) !ResidentEncodedAudio {
    if (frames == 0 or mel_bins != 128 or mask.len != frames) return error.InvalidInputShape;
    var weights = ProjectorWeights.initHuggingFace(cb, a);
    defer weights.deinit();
    var features = AudioFeatures{ .allocator = a, .data = &.{}, .resident = input, .backend = cb, .mask = @constCast(mask), .frames = frames, .mel_bins = mel_bins };
    return encodeAudioFeaturesResident(cb, a, &weights, embeddingGemma2AudioConfig(), &features);
}

fn audioFeaturesFromPrepared(cb: *const ComputeBackend, allocator: std.mem.Allocator, prepared: *const PreparedAudio) !AudioFeatures {
    const gpu = !audioHostOps().features and supportsGemma4LogMel(cb) and prepared.frames > 0;
    if (!gpu) return prepareEmbeddingGemma2AudioFeatures(allocator, prepared);
    const out = try allocator.alloc(f32, 0);
    errdefer allocator.free(out);
    const mask = try allocator.dupe(bool, prepared.mask);
    errdefer allocator.free(mask);
    var frame = try @import("../execution/submission.zig").Scope.beginIfNeeded(cb, cb.kind() == .metal);
    defer frame.deinit();
    const tensor = try gemma4LogMelTensor(cb, allocator, prepared.samples, prepared.frames, 160, 320, 512, prepared.window, prepared.filters, prepared.mel_bins, 1e-3, mask);
    errdefer cb.free(tensor);
    try frame.finish();
    return .{ .allocator = allocator, .data = out, .resident = tensor, .backend = cb, .mask = mask, .frames = prepared.frames, .mel_bins = prepared.mel_bins };
}

// The GPU front end uses the same zero-padded DFT and magnitude filterbank
// as the BLAS reference. Decode and resampling stay on CPU. Supported
// accelerators window PCM on device; unsupported routes retain CPU packing.
fn gemma4LogMelTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    samples: []const f32,
    frames: usize,
    hop: usize,
    frame_length: usize,
    fft_length: usize,
    window: []const f32,
    filters: []const f32,
    mel_bins: usize,
    floor: f32,
    mask: []const bool,
) !CT {
    const bins = fft_length / 2 + 1;
    if (frames == 0 or window.len != frame_length or filters.len != bins * mel_bins or mask.len != frames or samples.len < (frames - 1) * hop + frame_length) return error.InvalidTensorShape;
    try cb.checkExecutionControl();
    if (cb.vtable.audioFrontend != null and frame_length == 320 and fft_length == 512 and mel_bins == 128) {
        const pcm = try deviceResidentFromFloat32(cb, samples, &.{@intCast(samples.len)});
        defer cb.free(pcm);
        if (cb.supportsAudioLogMel() and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_DFT") and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_UNFUSED")) {
            const plan = try audioFrontendConstant(cb, allocator, "logmel_sparse_fft512_v1", try audio_frontend_recipe.fused(), &.{logmel_plan.size}, 512, 320, 128);
            defer cb.free(plan);
            const valid = try allocator.alloc(f32, frames);
            defer allocator.free(valid);
            for (valid, mask) |*v, flag| v.* = if (flag) 1 else 0;
            const mask_ct = try deviceResidentFromFloat32(cb, valid, &.{@intCast(frames)});
            defer cb.free(mask_ct);
            if (try cb.audioLogMel(pcm, plan, mask_ct, frames, hop, floor)) |result| return result;
        }
        const win = try audioFrontendConstant(cb, allocator, "window", window, &.{@intCast(frame_length)}, fft_length, frame_length, mel_bins);
        defer cb.free(win);
        if (try cb.audioFrontend(pcm, win, .{ .mode = 0, .rows = @intCast(frames), .width = @intCast(frame_length), .hop = @intCast(hop) })) |input| {
            defer cb.free(input);
            const basis = audio_frontend_recipe.get(128, true).?.basis;
            return gemma4LogMelInput(cb, allocator, input, basis, frames, frame_length, fft_length, filters, mel_bins, floor, mask);
        }
    }
    const packed_rows = try allocator.alloc(f32, frames * frame_length);
    defer allocator.free(packed_rows);
    for (0..frames) |row| for (0..frame_length) |col| {
        packed_rows[row * frame_length + col] = samples[row * hop + col] * window[col];
    };
    const recipe = if (frame_length == 320 and fft_length == 512) audio_frontend_recipe.get(mel_bins, true) else null;
    const basis: []const f32 = if (recipe) |plan| plan.basis else create: {
        const values = try allocator.alloc(f32, 2 * bins * frame_length);
        fillAudioDftBasis(values, frame_length, fft_length);
        break :create values;
    };
    defer if (recipe == null) allocator.free(basis);
    return gemma4LogMelPacked(cb, allocator, packed_rows, basis, frames, frame_length, fft_length, filters, mel_bins, floor, mask);
}

fn audioFrontendConstant(cb: *const ComputeBackend, allocator: std.mem.Allocator, kind: []const u8, data: []const f32, shape: []const i32, fft_length: usize, frame_length: usize, mel_bins: usize) !CT {
    _ = allocator;
    var key_buf: [192]u8 = undefined;
    const key = try AudioCacheRecipe.frontendKey(&key_buf, kind, fft_length, frame_length, mel_bins);
    if (try cb.modelConstant(key, null)) |hit| return hit;
    const source = try deviceResidentFromFloat32(cb, data, shape);
    return publishAudioConstant(cb, key, source, true);
}

fn gemma4LogMelPacked(cb: *const ComputeBackend, allocator: std.mem.Allocator, packed_rows: []const f32, basis: []const f32, frames: usize, frame_length: usize, fft_length: usize, filters: []const f32, mel_bins: usize, floor: f32, mask: []const bool) !CT {
    const bins = fft_length / 2 + 1;
    if (packed_rows.len != frames * frame_length or basis.len != 2 * bins * frame_length or filters.len != bins * mel_bins or mask.len != frames or frames == 0) return error.InvalidTensorShape;
    try cb.checkExecutionControl();
    const input = try deviceResidentFromFloat32(cb, packed_rows, &.{ @intCast(frames), @intCast(frame_length) });
    defer cb.free(input);
    return gemma4LogMelInput(cb, allocator, input, basis, frames, frame_length, fft_length, filters, mel_bins, floor, mask);
}
fn gemma4LogMelInput(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, basis: []const f32, frames: usize, frame_length: usize, fft_length: usize, filters: []const f32, mel_bins: usize, floor: f32, mask: []const bool) !CT {
    const bins = fft_length / 2 + 1;
    const rows = if (frame_length == 320 and fft_length == 512 and cb.supportsAudioFft512() and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_DFT")) fast: {
        const twiddles = try audioFrontendConstant(cb, allocator, "fft512_twiddles", audio_frontend_recipe.fft(), &.{512}, 512, 320, mel_bins);
        defer cb.free(twiddles);
        if (try cb.audioFft512(input, twiddles, frames)) |magnitudes| break :fast magnitudes;
        break :fast try gemma4SpectrumDft(cb, allocator, input, basis, frames, frame_length, bins, mel_bins);
    } else try gemma4SpectrumDft(cb, allocator, input, basis, frames, frame_length, bins, mel_bins);
    defer cb.free(rows);
    const filter_ct = try audioFrontendConstant(cb, allocator, "filters", filters, &.{ @intCast(mel_bins), @intCast(bins) }, fft_length, frame_length, mel_bins);
    defer cb.free(filter_ct);
    const mel = try cb.primDotGeneral(rows, filter_ct, &.{ @intCast(frames), @intCast(bins) }, &.{ @intCast(mel_bins), @intCast(bins) }, &.{1}, &.{1}, &.{}, &.{});
    defer cb.free(mel);
    if (cb.vtable.audioFrontend != null) {
        const valid = try allocator.alloc(f32, frames);
        defer allocator.free(valid);
        for (valid, mask) |*v, flag| v.* = if (flag) 1 else 0;
        const mask_tensor = try deviceResidentFromFloat32(cb, valid, &.{@intCast(frames)});
        defer cb.free(mask_tensor);
        if (try cb.audioFrontend(mel, mask_tensor, .{ .mode = 2, .rows = @intCast(frames), .width = @intCast(mel_bins), .floor = floor })) |result| return result;
    }
    const floor_ct = try deviceResidentFromFloat32(cb, &.{floor}, &.{1});
    defer cb.free(floor_ct);
    const floor_rows = try cb.primBroadcastInDim(floor_ct, &.{ @intCast(frames), @intCast(mel_bins) }, &.{1}, &.{1});
    defer cb.free(floor_rows);
    const floored = try cb.add(mel, floor_rows);
    defer cb.free(floored);
    const logged = try cb.primLog(floored);
    defer cb.free(logged);
    const mask_data = try allocator.alloc(f32, frames);
    defer allocator.free(mask_data);
    for (mask_data, mask) |*v, valid| v.* = if (valid) 1 else 0;
    const mask_ct = try deviceResidentFromFloat32(cb, mask_data, &.{@intCast(frames)});
    defer cb.free(mask_ct);
    const expanded = try cb.primBroadcastInDim(mask_ct, &.{ @intCast(frames), @intCast(mel_bins) }, &.{0}, &.{@intCast(frames)});
    defer cb.free(expanded);
    return cb.multiply(logged, expanded);
}

fn gemma4SpectrumDft(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, basis: []const f32, frames: usize, frame_length: usize, bins: usize, mel_bins: usize) !CT {
    const basis_ct = try audioFrontendConstant(cb, allocator, "basis", basis, &.{ @intCast(2 * bins), @intCast(frame_length) }, (bins - 1) * 2, frame_length, mel_bins);
    defer cb.free(basis_ct);
    const spectrum = try cb.primDotGeneral(input, basis_ct, &.{ @intCast(frames), @intCast(frame_length) }, &.{ @intCast(2 * bins), @intCast(frame_length) }, &.{1}, &.{1}, &.{}, &.{});
    defer cb.free(spectrum);
    return (try cb.audioFrontend(spectrum, null, .{ .mode = 1, .rows = @intCast(frames), .width = @intCast(bins) })) orelse legacy: {
        const squared = try cb.multiply(spectrum, spectrum);
        defer cb.free(squared);
        const shape = [_]i64{ @intCast(frames), @intCast(bins), 2 };
        const pairs = try cb.primReshape(squared, &shape);
        defer cb.free(pairs);
        const power = try cb.primReduceSum(pairs, &.{2}, &shape);
        defer cb.free(power);
        const magnitude = try cb.primSqrt(power);
        defer cb.free(magnitude);
        break :legacy try cb.primReshape(magnitude, &.{ @intCast(frames), @intCast(bins) });
    };
}

fn supportsGemma4LogMel(cb: *const ComputeBackend) bool {
    return (cb.kind() == .metal or cb.kind() == .cuda) and cb.vtable.dotGeneralOp != null and cb.vtable.reshapeOp != null and cb.vtable.reduceSumOp != null and cb.vtable.sqrtOp != null and cb.vtable.logOp != null and cb.vtable.broadcastInDimOp != null;
}

/// Log-mel rows for `frames` windows of `samples`. With BLAS the windowed
/// frames go through one matrix product against the zero-padded DFT basis
/// and the magnitudes through another against the filterbank; without it,
/// each frame takes the radix FFT. Both give the same rows within float
/// rounding. Masked-out frames are written as zero.
fn gemma4LogMelFrames(
    allocator: std.mem.Allocator,
    samples: []const f32,
    frames: usize,
    hop_length: usize,
    frame_length: usize,
    fft_length: usize,
    window: []const f32,
    filters: []const f32,
    mel_bins: usize,
    mel_floor: f32,
    mask: []const bool,
    out: []f32,
    use_blas: bool,
) !void {
    if (use_blas and audio.blas_available and frames > 0 and frames <= std.math.maxInt(c_int) and frame_length == 320 and fft_length == 512 and mel_bins == 128 and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_AUDIO_DFT")) {
        // Fix the arithmetic route for this geometry. A timing-based switch
        // changes rounded log-mel values for otherwise identical requests.
        return gemma4LogMelFramesFft(allocator, samples, frames, hop_length, window, filters, mel_bins, mel_floor, mask, out);
    }
    return gemma4LogMelFramesReference(allocator, samples, frames, hop_length, frame_length, fft_length, window, filters, mel_bins, mel_floor, mask, out, use_blas);
}
fn gemma4LogMelFramesFft(
    allocator: std.mem.Allocator,
    samples: []const f32,
    frames: usize,
    hop_length: usize,
    window: []const f32,
    filters: []const f32,
    mel_bins: usize,
    mel_floor: f32,
    mask: []const bool,
    out: []f32,
) !void {
    if (filters.len != try std.math.mul(usize, 257, mel_bins) or
        out.len != try std.math.mul(usize, frames, mel_bins) or mask.len != frames) return error.InvalidTensorShape;
    const mag = try allocator.alloc(f32, try std.math.mul(usize, frames, 257));
    defer allocator.free(mag);
    try fft512.magnitudes(samples, frames, hop_length, window, audio_frontend_recipe.fft(), mag);
    audio.blas.cblas_sgemm(audio.blas.row_major, audio.blas.no_trans, audio.blas.trans, @intCast(frames), @intCast(mel_bins), 257, 1, mag.ptr, 257, filters.ptr, 257, 0, out.ptr, @intCast(mel_bins));
    for (mask, 0..) |valid, frame| {
        const row = out[frame * mel_bins ..][0..mel_bins];
        if (valid) {
            for (row) |*value| value.* = @log(value.* + mel_floor);
        } else @memset(row, 0);
    }
}

fn gemma4LogMelFramesReference(
    allocator: std.mem.Allocator,
    samples: []const f32,
    frames: usize,
    hop_length: usize,
    frame_length: usize,
    fft_length: usize,
    window: []const f32,
    filters: []const f32,
    mel_bins: usize,
    mel_floor: f32,
    mask: []const bool,
    out: []f32,
    use_blas: bool,
) !void {
    const n_freq = fft_length / 2 + 1;
    if (filters.len != mel_bins * n_freq or out.len != frames * mel_bins or mask.len != frames) return error.InvalidTensorShape;
    if (frames == 0) return;
    if (use_blas and audio.blas_available and frames <= std.math.maxInt(c_int) / 2) {
        // Windowed frames [frames, frame_length].
        const frame_matrix = try allocator.alloc(f32, frames * frame_length);
        defer allocator.free(frame_matrix);
        for (0..frames) |frame| {
            const src = samples[frame * hop_length ..][0..frame_length];
            const row = frame_matrix[frame * frame_length ..][0..frame_length];
            for (row, src, window) |*value, sample, w| value.* = sample * w;
        }
        // DFT basis for the zero-padded transform [frame_length, 2 * n_freq]:
        // cos and -sin per bin, only the first `frame_length` rows matter.
        const basis_cols = 2 * n_freq;
        const cached_basis = audio_frontend_recipe.cpuBasis(frame_length, fft_length);
        const basis: []const f32 = cached_basis orelse create: {
            const values = try allocator.alloc(f32, frame_length * basis_cols);
            for (0..frame_length) |i| {
                for (0..n_freq) |k| {
                    const angle = 2.0 * std.math.pi * @as(f64, @floatFromInt(i * k)) / @as(f64, @floatFromInt(fft_length));
                    values[i * basis_cols + 2 * k] = @floatCast(@cos(angle));
                    values[i * basis_cols + 2 * k + 1] = @floatCast(-@sin(angle));
                }
            }
            break :create values;
        };
        defer if (cached_basis == null) allocator.free(basis);
        const spectrum = try allocator.alloc(f32, frames * basis_cols);
        defer allocator.free(spectrum);
        audio.blas.cblas_sgemm(audio.blas.row_major, audio.blas.no_trans, audio.blas.no_trans, @intCast(frames), @intCast(basis_cols), @intCast(frame_length), 1.0, frame_matrix.ptr, @intCast(frame_length), basis.ptr, @intCast(basis_cols), 0.0, spectrum.ptr, @intCast(basis_cols));
        // Magnitudes [frames, n_freq] (the front end feeds magnitudes, not power).
        const magnitudes = try allocator.alloc(f32, frames * n_freq);
        defer allocator.free(magnitudes);
        for (0..frames) |frame| {
            const src = spectrum[frame * basis_cols ..][0..basis_cols];
            const dst = magnitudes[frame * n_freq ..][0..n_freq];
            for (0..n_freq) |k| {
                const re = src[2 * k];
                const im = src[2 * k + 1];
                dst[k] = @sqrt(re * re + im * im);
            }
        }
        // Mel energies [frames, mel_bins] = magnitudes x filters^T.
        const mel = try allocator.alloc(f32, frames * mel_bins);
        defer allocator.free(mel);
        audio.blas.cblas_sgemm(audio.blas.row_major, audio.blas.no_trans, audio.blas.trans, @intCast(frames), @intCast(mel_bins), @intCast(n_freq), 1.0, magnitudes.ptr, @intCast(n_freq), filters.ptr, @intCast(n_freq), 0.0, mel.ptr, @intCast(mel_bins));
        for (0..frames) |frame| {
            for (0..mel_bins) |m| {
                out[frame * mel_bins + m] = if (mask[frame]) @log(mel[frame * mel_bins + m] + mel_floor) else 0.0;
            }
        }
        return;
    }

    const magnitudes = try allocator.alloc(f32, n_freq);
    defer allocator.free(magnitudes);
    var sparse_plan = try gemma4_mel_sparse.Plan.init(allocator, filters, mel_bins, n_freq);
    defer sparse_plan.deinit();
    const mel_sums = try allocator.alloc(f32, mel_bins);
    defer allocator.free(mel_sums);
    var fft = try FrameFft.init(allocator, frame_length, fft_length);
    defer fft.deinit(allocator);
    for (0..frames) |frame| {
        try fft.magnitudes(samples[frame * hop_length ..][0..frame_length], window, magnitudes);
        try gemma4_mel_sparse.melSums(filters, magnitudes, sparse_plan, mel_sums);
        for (mel_sums, 0..) |sum, m| {
            out[frame * mel_bins + m] = if (mask[frame]) @log(sum + mel_floor) else 0.0;
        }
    }
}

test "gemma4 blas log-mel matches the fft log-mel" {
    try built_architectures.skipUnless(.gpt);
    if (!audio.blas_available) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const frame_length: usize = 320;
    const hop_length: usize = 160;
    const fft_length: usize = 512;
    const mel_bins: usize = 128;
    const frames: usize = 40;
    const samples = try allocator.alloc(f32, hop_length * (frames - 1) + frame_length + 1);
    defer allocator.free(samples);
    var prng = std.Random.DefaultPrng.init(0x3e1);
    const random = prng.random();
    for (samples, 0..) |*value, i| {
        const t = @as(f32, @floatFromInt(i)) / 16000.0;
        value.* = 0.4 * @sin(2.0 * std.math.pi * 440.0 * t) + 0.2 * @sin(2.0 * std.math.pi * 3100.0 * t) + 0.05 * (random.float(f32) - 0.5);
    }
    const window = try allocator.alloc(f32, frame_length);
    defer allocator.free(window);
    for (window, 0..) |*value, i| {
        const t = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(frame_length));
        value.* = 0.5 - 0.5 * @cos(2.0 * std.math.pi * t);
    }
    const filters = try gemma4MelFilterbank(allocator, mel_bins, fft_length, 16000);
    defer allocator.free(filters);
    const mask = try allocator.alloc(bool, frames);
    defer allocator.free(mask);
    for (mask, 0..) |*flag, i| flag.* = i != 3;
    const via_blas = try allocator.alloc(f32, frames * mel_bins);
    defer allocator.free(via_blas);
    const via_fft = try allocator.alloc(f32, frames * mel_bins);
    defer allocator.free(via_fft);
    try gemma4LogMelFrames(allocator, samples, frames, hop_length, frame_length, fft_length, window, filters, mel_bins, 1e-3, mask, via_blas, true);
    try gemma4LogMelFramesReference(allocator, samples, frames, hop_length, frame_length, fft_length, window, filters, mel_bins, 1e-3, mask, via_fft, false);
    for (via_blas, via_fft, 0..) |a, b, i| {
        if (i / mel_bins == 3) {
            try std.testing.expectEqual(@as(f32, 0.0), a);
            continue;
        }
        try std.testing.expectApproxEqAbs(b, a, 2e-3);
    }
}

// Include transposes and frame-retained producers, not just the final rows.
// A singleton keeps the established route when even one clip exceeds this
// optional batching envelope.
fn subsampleBatchCapacity(cfg: AudioConfig, frames: usize, maximum: usize) usize {
    return subsampleBatchCapacityFor(cfg, frames, maximum, false, false);
}
fn subsampleBatchCapacityFor(cfg: AudioConfig, frames: usize, maximum: usize, direct: bool, masked: bool) usize {
    const bytes = audioSubsampleWorkspacePerClip(cfg, frames, direct, masked) catch return 1;
    if (bytes == 0) return 1;
    return @max(1, @min(maximum, (128 * 1024 * 1024) / bytes));
}

fn audioSubsampleWorkspacePerClip(cfg: AudioConfig, frames: usize, direct: bool, masked: bool) !usize {
    const Mul = std.math.mul;
    const Add = std.math.add;
    const h0 = frames / 2 + frames % 2;
    const h1 = h0 / 2 + h0 % 2;
    const w0 = cfg.mel_bins / 2 + cfg.mel_bins % 2;
    const w1 = w0 / 2 + w0 % 2;
    const input = try Mul(usize, frames, cfg.mel_bins);
    const conv0 = try Mul(usize, try Mul(usize, h0, w0), cfg.conv_channels0);
    const conv1 = try Mul(usize, try Mul(usize, h1, w1), cfg.conv_channels1);
    const output = try Mul(usize, h1, cfg.audio_hidden);
    var floats: usize = 0;
    for ([_]usize{ input, conv0, conv1, output }, (if (direct) [_]usize{ 3, if (masked) 3 else 2, 3, 3 } else [_]usize{ 3, 4, 5, 3 })) |n, copies| floats = try Add(usize, floats, try Mul(usize, n, copies));
    return Mul(usize, floats, @sizeOf(f32));
}

// Equal-length clips share convolutions and projection, with no artificial
// time padding or cross-clip normalization. Output stays in caller order.
fn audioSubsampleCohort(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, features: []const *AudioFeatures) !SubsampledAudio {
    if (features.len == 1) return audioSubsample(cb, a, store, cfg, features[0]);
    const Grouping = audio_schedule.GroupedRows;
    if (features.len == 0 or features.len > Grouping.max_clips) return error.InvalidInputShape;
    var frames: [Grouping.max_clips]usize = undefined;
    for (features, frames[0..features.len]) |feature, *count| count.* = feature.frames;
    const grouping = try Grouping.resolve(frames[0..features.len]);
    const segments = try a.dupe(usize, grouping.spans[0..features.len]);
    errdefer a.free(segments);
    const offsets = grouping.offsets;
    const rows = grouping.total;
    const valid = try a.alloc(bool, rows);
    errdefer a.free(valid);
    const hidden = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(cfg.audio_hidden) })) orelse return error.UnsupportedResidentGemma4Audio;
    errdefer cb.free(hidden);
    var done: [Grouping.max_clips]bool = @splat(false);
    const can_batch = (cb.kind() == .cuda or cb.kind() == .metal) and cb.vtable.channelLayerNormRelu != null and std.meta.eql(audioHostOps(), AudioHostOps{});
    for (features, 0..) |feature, first| {
        if (done[first]) continue;
        var indices: [Grouping.max_clips]usize = undefined;
        var cohort: [audio_schedule.GroupedRows.max_clips]*AudioFeatures = undefined;
        var count: usize = 0;
        var padded_frames = feature.frames;
        var min_frames = feature.frames;
        const capacity = if (can_batch) subsampleBatchCapacityFor(cfg, feature.frames, features.len, cb.supportsAudioBatchLayouts(), store.huggingface and cb.kind() == .cuda) else 1;
        for (features, 0..) |candidate, i| {
            if (count == capacity) break;
            if (done[i] or (i != first and (!can_batch or candidate.mel_bins != feature.mel_bins))) continue;
            const next_frames = @max(padded_frames, candidate.frames);
            const next_min = @min(min_frames, candidate.frames);
            if (candidate.frames != feature.frames and (cb.vtable.audioPad == null or next_frames - next_min > next_min / 8)) continue;
            if (count > 0 and subsampleBatchCapacityFor(cfg, next_frames, features.len, cb.supportsAudioBatchLayouts(), false) < count + 1) continue;
            padded_frames = next_frames;
            min_frames = next_min;
            indices[count] = i;
            cohort[count] = candidate;
            count += 1;
            done[i] = true;
        }
        var frame = try @import("../execution/submission.zig").Scope.beginIfNeeded(cb, cb.kind() == .metal);
        defer frame.deinit();
        var singleton: ?SubsampledAudio = null;
        defer if (singleton) |*clip| {
            cb.free(clip.hidden);
            clip.deinit(a);
        };
        const batch_hidden = if (count > 1) try audioSubsampleBatch(cb, a, store, cfg, cohort[0..count]) else blk: {
            singleton = try audioSubsample(cb, a, store, cfg, feature);
            break :blk singleton.?.hidden;
        };
        defer if (count > 1) cb.free(batch_hidden);
        for (indices[0..count], 0..) |index, slot| {
            const span = segments[index];
            for (0..span) |t| valid[offsets[index] + t] = features[index].mask[t * 4];
            if (!try cb.copyRows2D(a, hidden, offsets[index], batch_hidden, slot * audio_schedule.subsampledRows(padded_frames), span, cfg.audio_hidden)) return error.UnsupportedResidentGemma4Audio;
        }
        try frame.finishWithActivationViews();
    }
    return .{ .hidden = hidden, .valid_mask = valid, .seq_len = rows, .segments = segments };
}

fn audioSubsampleBatch(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, features: []const *AudioFeatures) !CT {
    const batch = features.len;
    var time: usize = 0;
    for (features) |f| time = @max(time, f.frames);
    const ragged = for (features) |f| {
        if (f.frames != time) break true;
    } else false;
    const packed_features = (try cb.allocUninitF32Shape(&.{ @intCast(batch * time), @intCast(cfg.mel_bins) })) orelse return error.UnsupportedResidentGemma4Audio;
    defer cb.free(packed_features);
    for (features, 0..) |f, i| {
        if (f.mel_bins != cfg.mel_bins) return error.InvalidTensorShape;
        const tensor = f.resident orelse upload: {
            const masked = try a.dupe(f32, f.data);
            defer a.free(masked);
            for (f.mask, 0..) |flag, row| if (!flag) {
                @memset(masked[row * cfg.mel_bins ..][0..cfg.mel_bins], 0);
            };
            break :upload try deviceResidentFromFloat32(cb, masked, &.{ @intCast(f.frames), @intCast(cfg.mel_bins) });
        };
        defer if (f.resident == null) cb.free(tensor);
        const padded = if (f.frames != time) (try cb.audioPad(tensor, .{ .batch = 1, .channels = 1, .rows = @intCast(f.frames), .width = @intCast(cfg.mel_bins), .output_rows = @intCast(time), .valid_rows = .{ @intCast(f.frames), 0, 0, 0 } })) orelse return error.UnsupportedResidentGemma4Audio else tensor;
        defer if (padded != tensor) cb.free(padded);
        if (!try cb.copyRows2D(a, packed_features, i * time, padded, 0, time, cfg.mel_bins)) return error.UnsupportedResidentGemma4Audio;
    }
    var hidden = try cb.primReshape(packed_features, &.{ @intCast(batch), 1, @intCast(time), @intCast(cfg.mel_bins) });
    var live = true;
    errdefer if (live) cb.free(hidden);
    var height = time;
    var width = cfg.mel_bins;
    var channels: usize = 1;
    for ([_]usize{ cfg.conv_channels0, cfg.conv_channels1 }, 0..) |out_channels, layer| {
        if (store.huggingface and cb.kind() == .cuda and layer != 0) {
            const host = try a.alloc(f32, batch * height);
            defer a.free(host);
            for (features, 0..) |f, b| for (0..height) |t| {
                const source_frame = t * 2;
                host[b * height + t] = if (source_frame < f.mask.len and f.mask[source_frame]) 1 else 0;
            };
            const mask = try deviceResidentFromFloat32(cb, host, &.{ @intCast(batch), 1, @intCast(height), 1 });
            defer cb.free(mask);
            const next = try cb.multiply(hidden, mask);
            cb.free(hidden);
            hidden = next;
        }
        var buf: [128]u8 = undefined;
        const weight = try projectorConv2dWeightCt(cb, a, store, try fmt(&buf, "a.conv1d.{d}.weight", .{layer}), 3, 3, channels, out_channels);
        const bias = try projectorZeroVectorCt(cb, a, store, try fmt(&buf, "#zero_bias.{d}", .{out_channels}), out_channels);
        const conv = try audioSourceConv(cb, cfg, hidden, weight, bias, batch, channels, out_channels, height, width);
        cb.free(hidden);
        hidden = conv;
        height = (height + 1) / 2;
        width = (width + 1) / 2;
        channels = out_channels;
        const norm = try projectorVectorWeightCt(cb, a, store, try fmt(&buf, "a.conv1d.{d}.norm.weight", .{layer}), channels);
        const normalized = if (cfg.source_scalar_storage == .bf16)
            (try cb.tryBf16SourceOperation(&.{ .channel_layer_norm_relu = .{
                .input = hidden,
                .weight = norm,
                .batch = batch,
                .positions = try std.math.mul(usize, height, width),
                .channels = channels,
                .epsilon = cfg.layer_norm_eps,
            } })) orelse return error.SourceArithmeticUnavailable
        else
            (try cb.channelLayerNormReluBatch(hidden, norm, batch, channels, height * width, cfg.layer_norm_eps)) orelse legacy: {
                if (cb.supportsAudioBatchLayouts()) return error.UnsupportedResidentGemma4Audio;
                const transposed = try cb.primTranspose(hidden, &.{ 1, 0, 2, 3 }, &.{ @intCast(batch), @intCast(channels), @intCast(height), @intCast(width) });
                defer cb.free(transposed);
                const value = (try cb.channelLayerNormRelu(transposed, norm, channels, batch * height * width, cfg.layer_norm_eps)) orelse return error.UnsupportedResidentGemma4Audio;
                defer cb.free(value);
                break :legacy try cb.primTranspose(value, &.{ 1, 0, 2, 3 }, &.{ @intCast(channels), @intCast(batch), @intCast(height), @intCast(width) });
            };
        cb.free(hidden);
        hidden = normalized;
        if (ragged and layer == 0) {
            var spans: [4]u32 = @splat(0);
            for (features, 0..) |f, i| spans[i] = @intCast((f.frames + 1) / 2);
            const trimmed = (try cb.audioPad(hidden, .{ .batch = @intCast(batch), .channels = @intCast(channels), .rows = @intCast(height), .width = @intCast(width), .output_rows = @intCast(height), .valid_rows = spans })) orelse return error.UnsupportedResidentGemma4Audio;
            cb.free(hidden);
            hidden = trimmed;
        }
    }
    const flat = (try cb.flattenChannelsTimeFreqBatch(hidden, batch, height, width, channels)) orelse legacy: {
        if (cb.supportsAudioBatchLayouts()) return error.UnsupportedResidentGemma4Audio;
        const nhwc = try cb.primTranspose(hidden, &.{ 0, 2, 3, 1 }, &.{ @intCast(batch), @intCast(channels), @intCast(height), @intCast(width) });
        defer cb.free(nhwc);
        break :legacy try cb.primReshape(nhwc, &.{ @intCast(batch * height), @intCast(width * channels) });
    };
    defer cb.free(flat);
    var spans: [2 * audio_schedule.GroupedRows.max_clips]usize = undefined;
    var span_count: usize = 0;
    for (features) |feature| {
        const rows = audio_schedule.subsampledRows(feature.frames);
        spans[span_count] = rows;
        span_count += 1;
        if (rows < height) {
            spans[span_count] = height - rows;
            span_count += 1;
        }
    }
    const projected = try audioSourceLinear(cb, a, store, cfg, flat, "a.input_projection", spans[0..span_count], batch * height, width * channels, cfg.audio_hidden, .row_major, false, false);
    cb.free(hidden);
    live = false;
    return projected;
}

fn audioSubsample(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: AudioConfig,
    features: *const AudioFeatures,
) !SubsampledAudio {
    if (features.mel_bins != cfg.mel_bins) return error.InvalidTensorShape;

    const shape = [_]i32{ 1, 1, @intCast(features.frames), @intCast(features.mel_bins) };
    var hidden = if (features.resident) |tensor|
        try cb.primReshape(tensor, &.{ 1, 1, @intCast(features.frames), @intCast(features.mel_bins) })
    else blk: {
        const masked_features = try allocator.dupe(f32, features.data);
        defer allocator.free(masked_features);
        for (features.mask, 0..) |valid, frame| {
            if (!valid) @memset(masked_features[frame * features.mel_bins ..][0..features.mel_bins], 0);
        }
        break :blk try deviceResidentFromFloat32(cb, masked_features, &shape);
    };
    var hidden_live = true;
    errdefer if (hidden_live) cb.free(hidden);
    var mask = try allocator.dupe(bool, features.mask);
    errdefer allocator.free(mask);
    var height = features.frames;
    var width = features.mel_bins;
    var channels: usize = 1;

    const layer_channels = [_]usize{ cfg.conv_channels0, cfg.conv_channels1 };
    for (layer_channels, 0..) |out_channels, layer| {
        // The qualified CUDA processor reapplies the updated time mask
        // before each convolution. Keep this BF16 preparation policy scoped
        // to CUDA alongside its backend-specific feature preparation.
        if (store.huggingface and cb.kind() == .cuda and layer != 0 and countTrue(mask) != mask.len) {
            const time_mask = try allocator.alloc(f32, mask.len);
            defer allocator.free(time_mask);
            for (mask, time_mask) |valid, *value| value.* = if (valid) 1 else 0;
            const mask_ct = try cb.fromFloat32Shape(time_mask, &.{ 1, 1, @intCast(height), 1 });
            defer cb.free(mask_ct);
            const masked = try cb.multiply(hidden, mask_ct);
            cb.free(hidden);
            hidden = masked;
        }
        var weight_buf: [128]u8 = undefined;
        var norm_buf: [128]u8 = undefined;
        var bias_buf: [128]u8 = undefined;
        const weight = try projectorConv2dWeightCt(cb, allocator, store, try fmt(&weight_buf, "a.conv1d.{d}.weight", .{layer}), 3, 3, channels, out_channels);
        const bias = try projectorZeroVectorCt(cb, allocator, store, try fmt(&bias_buf, "#zero_bias.{d}", .{out_channels}), out_channels);

        const conv = try audioSourceConv(cb, cfg, hidden, weight, bias, 1, channels, out_channels, height, width);
        cb.free(hidden);
        hidden = conv;
        const out_h = (height + 2 - 3) / 2 + 1;
        const out_w = (width + 2 - 3) / 2 + 1;

        const norm_name = try fmt(&norm_buf, "a.conv1d.{d}.norm.weight", .{layer});
        const normed = if (cfg.source_scalar_storage == .bf16) source: {
            const gamma = try projectorVectorWeightCt(cb, allocator, store, norm_name, out_channels);
            break :source (try cb.tryBf16SourceOperation(&.{ .channel_layer_norm_relu = .{
                .input = hidden,
                .weight = gamma,
                .positions = try std.math.mul(usize, out_h, out_w),
                .channels = out_channels,
                .epsilon = cfg.layer_norm_eps,
            } })) orelse return error.SourceArithmeticUnavailable;
        } else try channelNormRelu(cb, allocator, store, hidden, norm_name, out_channels, out_h, out_w, cfg.layer_norm_eps);
        cb.free(hidden);
        hidden = normed;

        const next_mask = try subsampleMaskEveryOther(allocator, mask, out_h);
        allocator.free(mask);
        mask = next_mask;
        height = out_h;
        width = out_w;
        channels = out_channels;
    }

    const flattened = try flattenAudioConvOutput(cb, allocator, hidden, height, width, channels);
    cb.free(hidden);
    hidden = flattened;

    const projected = try audioSourceLinear(cb, allocator, store, cfg, hidden, "a.input_projection", &.{}, height, width * channels, cfg.audio_hidden, .row_major, false, false);
    cb.free(hidden);
    hidden_live = false;

    return .{
        .hidden = projected,
        .valid_mask = mask,
        .seq_len = height,
    };
}

/// Layer norm over channels + relu for a `[1, channels, height, width]` conv
/// output, on device when the backend has the kernel.
fn channelNormRelu(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    input: CT,
    norm_name: []const u8,
    channels: usize,
    height: usize,
    width: usize,
    eps: f32,
) !CT {
    if (cb.vtable.channelLayerNormRelu != null and !audioHostOps().channel_norm) {
        const norm_w = try projectorVectorWeightCt(cb, allocator, store, norm_name, channels);
        if (try cb.channelLayerNormRelu(input, norm_w, channels, height * width, eps)) |normed| return normed;
    }
    const conv_data = try cb.toFloat32(input, allocator);
    defer allocator.free(conv_data);
    var norm = try store.tensorF32(norm_name);
    defer norm.deinit();
    try layerNormChannelsRelu(conv_data, 1, channels, height, width, norm.data, eps);
    const shape = [_]i32{ 1, @intCast(channels), @intCast(height), @intCast(width) };
    return cb.fromFloat32Shape(conv_data, &shape);
}

fn flattenAudioConvOutput(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    hidden: CT,
    time_steps: usize,
    freq_bins: usize,
    channels: usize,
) !CT {
    if (!audioHostOps().flatten) {
        if (try cb.flattenChannelsTimeFreq(hidden, time_steps, freq_bins, channels)) |flattened| return flattened;
    }
    const data = try cb.toFloat32(hidden, allocator);
    defer allocator.free(data);
    const flattened = try allocator.alloc(f32, time_steps * freq_bins * channels);
    defer allocator.free(flattened);
    for (0..time_steps) |t| {
        for (0..freq_bins) |f| {
            for (0..channels) |c| {
                flattened[(t * freq_bins + f) * channels + c] = data[(c * time_steps + t) * freq_bins + f];
            }
        }
    }
    const shape = [_]i32{ @intCast(time_steps), @intCast(freq_bins * channels) };
    return cb.fromFloat32Shape(flattened, &shape);
}

fn encodeSingleImage(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    image_bytes: []const u8,
) !EncodedImage {
    if (cfg.direct_unified) {
        return encodeUnifiedDirectImage(cb, allocator, store, cfg, image_bytes);
    }

    const decoded = try image.decode(allocator, image_bytes);
    defer decoded.deinit(allocator);

    return encodeSingleImageView(cb, allocator, store, cfg, .{ .data = decoded.data, .width = decoded.width, .height = decoded.height, .format = .rgb8 });
}

fn encodeSingleImageView(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    decoded: image.ImageU8,
) !EncodedImage {
    if (store.huggingface and cb.kind() == .cuda) {
        const geometry = targetGeometry(cfg, decoded.width, decoded.height);
        if (decoded.format == .rgb8 and cfg.patch_size == 16) {
            if (try cb.preprocessEmbeddingGemma2ImagePatches(decoded.data, decoded.width, decoded.height, try decoded.rowStride(), @intCast(geometry.width), @intCast(geometry.height))) |patches| {
                defer cb.free(patches);
                const dim = cfg.patch_size * cfg.patch_size * 3;
                const weight = try projectorLinearWeightCt(cb, allocator, store, "v.patch_embd.weight", dim, cfg.vision_hidden);
                const hidden = try sourcePatchProjection(cb, cfg, patches, weight, geometry, 1);
                const result = try encodeVisionHiddenResident(cb, allocator, store, cfg, hidden, geometry, 1);
                defer cb.free(result.embeddings);
                return .{ .embeddings = try cb.toFloat32(result.embeddings, allocator), .tokens = result.tokens };
            }
        }
        const pixels = try image.preprocessImageViewRectScaledWithResample(allocator, decoded, @intCast(geometry.width), @intCast(geometry.height), cfg.image_mean, cfg.image_std, 1.0 / 255.0, .pillow_bicubic);
        defer allocator.free(pixels);
        return encodePreparedImage(cb, allocator, store, cfg, .{ .allocator = allocator, .pixels = pixels, .geometry = geometry });
    }
    var prepared = try prepareImageView(allocator, store, cfg, decoded);
    defer prepared.deinit();
    return encodePreparedImage(cb, allocator, store, cfg, prepared);
}

pub const PreparedImage = struct {
    allocator: std.mem.Allocator,
    pixels: []f32,
    geometry: Geometry,
    /// Decoded RGB/RGBA input. Device preparation defers resize/patch extraction
    /// until consumption. Borrowed raster bytes outlive this prepared view.
    source: ?image.ImageU8 = null,
    source_owned: bool = true,
    pub fn retainedBytes(self: PreparedImage) usize {
        return self.pixels.len * @sizeOf(f32) + if (self.source_owned) (if (self.source) |view| view.data.len else 0) else 0;
    }
    pub fn deinit(self: PreparedImage) void {
        self.allocator.free(self.pixels);
        if (self.source_owned) if (self.source) |view| self.allocator.free(view.data);
    }
};

fn prepareImageView(allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, decoded: image.ImageU8) !PreparedImage {
    return prepareImageViewWithResample(allocator, store, cfg, decoded, null);
}

fn prepareImageViewWithResample(allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, decoded: image.ImageU8, specified: ?image.Resample) !PreparedImage {
    const resample: image.Resample = specified orelse if (store.gguf == null or (store.cb.kind() == .cuda and cfg.patch_size == 16 and !cfg.direct_unified and
        platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_IMAGE_BICUBIC", false))) .torchvision_bicubic else .bilinear;
    return prepareImageViewAtGeometry(allocator, store, cfg, decoded, targetGeometry(cfg, decoded.width, decoded.height), resample);
}

fn prepareImageViewAtGeometry(allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, decoded: image.ImageU8, geometry: Geometry, resample: image.Resample) !PreparedImage {
    try decoded.validate();
    if (store.cb.kind() == .metal and store.gguf == null and cfg.embedding_gemma2_f32_attention) return .{ .allocator = allocator, .pixels = &.{}, .geometry = geometry, .source = decoded, .source_owned = false };
    return prepareImagePixels(allocator, cfg, decoded, geometry, resample);
}

/// Codec, resize and rescale only. Learned patch normalization remains in
/// the semantic image stage, including unified projector checkpoints.
pub fn prepareProjectorImage(allocator: std.mem.Allocator, metadata: *const gguf_format.File, bytes: []const u8) !PreparedImage {
    const decoded = try image.decode(allocator, bytes);
    defer decoded.deinit(allocator);
    const cfg = try parseConfig(metadata);
    return prepareImagePixels(allocator, cfg, .{ .data = decoded.data, .width = decoded.width, .height = decoded.height, .format = .rgb8 }, targetGeometry(cfg, decoded.width, decoded.height), .bilinear);
}

fn prepareImagePixels(allocator: std.mem.Allocator, cfg: Config, decoded: image.ImageU8, geometry: Geometry, resample: image.Resample) !PreparedImage {
    const pixel_values = try image.preprocessImageViewRectScaledWithResample(
        allocator,
        decoded,
        @intCast(geometry.width),
        @intCast(geometry.height),
        cfg.image_mean,
        cfg.image_std,
        1.0 / 255.0,
        resample,
    );
    return .{ .allocator = allocator, .pixels = pixel_values, .geometry = geometry };
}

pub fn prepareEmbeddingGemma2Image(allocator: std.mem.Allocator, bytes: []const u8) !PreparedImage {
    return prepareEmbeddingGemma2ImageWithResample(allocator, bytes, .torchvision_bicubic);
}
pub fn prepareEmbeddingGemma2ImageWithResample(allocator: std.mem.Allocator, bytes: []const u8, resample: antfly_image.processing.Resample) !PreparedImage {
    const decoded = try image.decode(allocator, bytes);
    defer decoded.deinit(allocator);
    const cfg = embeddingGemma2ImageConfig();
    const geometry = targetGeometry(cfg, decoded.width, decoded.height);
    return .{ .allocator = allocator, .geometry = geometry, .pixels = try image.preprocessImageViewRectScaledWithResample(allocator, .{ .data = decoded.data, .width = decoded.width, .height = decoded.height, .format = .rgb8 }, @intCast(geometry.width), @intCast(geometry.height), cfg.image_mean, cfg.image_std, 1.0 / 255.0, resample) };
}

pub fn prepareEmbeddingGemma2Raster(a: std.mem.Allocator, raster: antfly_image.BorrowedRasterAttachment) !PreparedImage {
    return prepareEmbeddingGemma2RasterWithResample(a, raster, .torchvision_bicubic);
}
pub fn prepareEmbeddingGemma2RasterWithResample(a: std.mem.Allocator, raster: antfly_image.BorrowedRasterAttachment, resample: antfly_image.processing.Resample) !PreparedImage {
    const view = try raster.imageView();
    try image.DecodeLimits.inference_default.validate(view.width, view.height);
    const cfg = embeddingGemma2ImageConfig();
    const geometry = targetGeometry(cfg, view.width, view.height);
    return .{ .allocator = a, .geometry = geometry, .pixels = try image.preprocessImageViewRectScaledWithResample(a, view, @intCast(geometry.width), @intCast(geometry.height), cfg.image_mean, cfg.image_std, 1.0 / 255.0, resample) };
}

pub fn prepareEmbeddingGemma2ImageForBackend(a: std.mem.Allocator, bytes: []const u8, backend: @import("../backends/backends.zig").BackendType) !PreparedImage {
    if (backend != .cuda and backend != .metal) return prepareEmbeddingGemma2Image(a, bytes);
    const decoded = try image.decode(a, bytes);
    errdefer decoded.deinit(a);
    return .{ .allocator = a, .pixels = &.{}, .geometry = targetGeometry(embeddingGemma2ImageConfig(), decoded.width, decoded.height), .source = .{ .data = decoded.data, .width = decoded.width, .height = decoded.height, .format = .rgb8 } };
}
pub fn prepareEmbeddingGemma2RasterForBackend(a: std.mem.Allocator, raster: antfly_image.BorrowedRasterAttachment, backend: @import("../backends/backends.zig").BackendType) !PreparedImage {
    if (backend != .cuda and backend != .metal) return prepareEmbeddingGemma2Raster(a, raster);
    const view = try raster.imageView();
    try image.DecodeLimits.inference_default.validate(view.width, view.height);
    if (backend == .metal) return .{ .allocator = a, .pixels = &.{}, .geometry = targetGeometry(embeddingGemma2ImageConfig(), view.width, view.height), .source = view, .source_owned = false };
    const stride = try view.rowStride();
    const bytes = try a.alloc(u8, @as(usize, view.width) * view.height * 3);
    errdefer a.free(bytes);
    for (0..view.height) |y| {
        try antfly_image.work_control.check();
        for (0..view.width) |x| @memcpy(bytes[(y * view.width + x) * 3 ..][0..3], view.data[y * stride + x * view.channels() ..][0..3]);
    }
    return .{ .allocator = a, .pixels = &.{}, .geometry = targetGeometry(embeddingGemma2ImageConfig(), view.width, view.height), .source = .{ .data = bytes, .width = view.width, .height = view.height, .format = .rgb8 } };
}

/// Bound the supplied image cohort; no queue or cross-request wait is added.
pub const ImageBatchOptions = struct {
    max_batch: usize = 4,
    max_patch_tokens: usize = 10080,
    require_prepared_vision: bool = false,
    max_scratch_bytes: usize = 768 * 1024 * 1024,
    pub fn validate(self: ImageBatchOptions) !void {
        if (self.max_batch == 0 or self.max_batch > 8 or self.max_patch_tokens == 0 or self.max_scratch_bytes == 0) return error.InvalidImageBatch;
    }
};

fn validatePreparedImage(cfg: Config, prepared: PreparedImage) !void {
    const g = prepared.geometry;
    if (g.grid_x == 0 or g.grid_y == 0 or cfg.patch_size == 0 or cfg.spatial_merge_size == 0 or (cfg.position_embeddings_per_axis != 0 and (g.grid_x > cfg.position_embeddings_per_axis or g.grid_y > cfg.position_embeddings_per_axis))) return error.InvalidImageBatch;
    const patches = std.math.mul(usize, g.grid_x, g.grid_y) catch return error.InvalidImageBatch;
    if (patches > cfg.maxPatchCount() or g.grid_x % cfg.spatial_merge_size != 0 or g.grid_y % cfg.spatial_merge_size != 0 or g.width != g.grid_x * cfg.patch_size or g.height != g.grid_y * cfg.patch_size or g.pooled_x != g.grid_x / cfg.spatial_merge_size or g.pooled_y != g.grid_y / cfg.spatial_merge_size) return error.InvalidImageBatch;
    if (prepared.source) |view| {
        try view.validate();
        if (prepared.pixels.len != 0 or !std.meta.eql(g, targetGeometry(cfg, view.width, view.height))) return error.InvalidImageBatch;
        return;
    }
    const area = std.math.mul(usize, g.width, g.height) catch return error.InvalidImageBatch;
    if (prepared.pixels.len != (std.math.mul(usize, area, 3) catch return error.InvalidImageBatch)) return error.InvalidImageBatch;
}

fn imageLayerScratchBytes(cfg: Config, patches: usize) !usize {
    const attention = std.math.mul(usize, std.math.mul(usize, patches, patches) catch return error.InvalidImageBatch, @min(cfg.head_count, cfg.source_score_planes)) catch return error.InvalidImageBatch;
    const activations_count = std.math.mul(usize, patches, (std.math.add(usize, std.math.mul(usize, cfg.vision_hidden, 12) catch return error.InvalidImageBatch, std.math.mul(usize, cfg.intermediate_size, 3) catch return error.InvalidImageBatch) catch return error.InvalidImageBatch)) catch return error.InvalidImageBatch;
    return std.math.mul(usize, std.math.add(usize, attention, activations_count) catch return error.InvalidImageBatch, 4) catch return error.InvalidImageBatch;
}

/// Scratch a tower layer may hold while the layer ahead of it is still in
/// flight (see `encodePositionedBatchResidentInto`). On an M4 Max a 2,520-patch
/// image through a 768-wide, 12-head tower (estimate 490 MB) gained 16 ms of
/// 180 for 64 to 110 MB of peak footprint; through a 1,152-wide, 16-head
/// tower (estimate 676 MB) it gained nothing measurable for 390 MB.
const chained_layer_scratch_limit: usize = 512 * 1024 * 1024;

fn chainedLayerFits(cfg: Config, patches: usize, batch: usize) !bool {
    const scratch = std.math.mul(usize, try imageLayerScratchBytes(cfg, patches), batch) catch return error.InvalidImageBatch;
    return scratch <= chained_layer_scratch_limit;
}

fn deferTowerFrameWait(cb: *const ComputeBackend) bool {
    if (comptime !@import("build_options").enable_metal) return false;
    return @import("../ops/metal_compute.zig").MetalCompute.deferSubmittedFrameWait(cb);
}

/// Submit a tower's last frame behind the layer still in flight and leave
/// its wait to the runtime; a backend that cannot defer a wait is waited
/// for here. Either way `pending` holds nothing when this returns.
fn submitTowerTail(cb: *const ComputeBackend, tail: *Submission, pending: *PendingSubmission) !void {
    try tail.submitWithActivationViews(pending);
    if (deferTowerFrameWait(cb)) pending.active = false else try pending.wait();
}

test "a tower's tail frame is submitted behind the layer in flight and waited for where no wait can be deferred" {
    try built_architectures.skipUnless(.gpt);
    const Probe = struct {
        active: bool = false,
        submitted: bool = false,
        log: [8]u8 = undefined,
        len: usize = 0,
        fn note(self: *@This(), what: u8) void {
            self.log[self.len] = what;
            self.len += 1;
        }
        fn begin(ptr: *anyopaque) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.active = true;
            return true;
        }
        fn activeFrame(ptr: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.active;
        }
        fn submittedFrame(ptr: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.submitted;
        }
        fn submit(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(self.active and !self.submitted);
            self.active = false;
            self.submitted = true;
            self.note('s');
        }
        fn wait(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.submitted = false;
            self.note('w');
        }
        fn cancel(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.active = false;
            self.note('c');
        }
        fn detach(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.note('d');
        }
        fn backendKind(_: *anyopaque) ops.BackendKind {
            return .native;
        }
    };
    var probe = Probe{};
    var table: ComputeBackend.VTable = undefined;
    table.backendKind = Probe.backendKind;
    table.regions = .{ .commands = .{ .beginFrame = Probe.begin, .hasActiveFrame = Probe.activeFrame, .submitAndWaitFrame = Probe.submit, .submitFrame = Probe.submit, .waitSubmittedFrame = Probe.wait, .hasSubmittedFrame = Probe.submittedFrame, .cancelFrame = Probe.cancel, .detachActivationViews = Probe.detach } };
    const backend = ComputeBackend{ .ptr = &probe, .vtable = &table };

    // The layer ahead is in flight; the tail holds the last layer and the
    // projection in one open frame.
    var layer = try Submission.beginPipelined(&backend);
    var pending = PendingSubmission{ .backend = &backend };
    try layer.submitInto(&pending);
    var tail = try Submission.beginPipelined(&backend);
    try std.testing.expect(tail.owns and pending.active);
    try submitTowerTail(&backend, &tail, &pending);
    // Views detached, the layer ahead waited for, the tail submitted, and
    // (this backend defers nothing) the tail waited for.
    try std.testing.expectEqualStrings("sdwsw", probe.log[0..probe.len]);
    try std.testing.expect(!pending.active and !tail.owns and !probe.active and !probe.submitted);
    tail.deinit();
    try std.testing.expectEqualStrings("sdwsw", probe.log[0..probe.len]);
}

/// Whether a tower runs as chained one-layer frames, as far as the request
/// decides it: the runtime's frame state is the caller's to check.
fn chainedTowerSelected(cb: *const ComputeBackend, store: *const ProjectorWeights, cfg: Config, patches: usize, batch: usize) !bool {
    if (cb.kind() != .metal or store.gguf == null or store.metalDiffusionSource()) return false;
    // A tower that groups its own frames is not chained.
    if (cfg.embedding_gemma2_f32_attention and platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null) return false;
    return try chainedLayerFits(cfg, patches, batch) and
        !platform.env.getenvBool("ANTFLY_GEMMA4_VISION_PROFILE");
}

/// The first frame of a chained tower, opened before the patch projection
/// and the position rows so that they are encoded into it. Each of them was
/// a command buffer the host waited for (ten for one image), with the device
/// idle between them.
const TowerLead = struct {
    frame: Submission,

    fn begin(cb: *const ComputeBackend, store: *const ProjectorWeights, cfg: Config, geometry: Geometry, batch: usize) !TowerLead {
        var lead = TowerLead{ .frame = .{ .backend = cb } };
        // The sandwich tower's plan owns its frames.
        if (sandwichTowerSelected(store, cfg)) return lead;
        if (!try chainedTowerSelected(cb, store, cfg, geometry.grid_x * geometry.grid_y, batch) or
            cb.decoderRuntimeHasActiveFrame() or cb.decoderRuntimeHasSubmittedFrame() or
            !cb.decoderRuntimeSetPipelinedFrames(true)) return lead;
        errdefer _ = cb.decoderRuntimeSetPipelinedFrames(false);
        lead.frame = try Submission.beginPipelined(cb);
        if (!lead.frame.owns) _ = cb.decoderRuntimeSetPipelinedFrames(false);
        return lead;
    }

    /// The tower takes the open frame as its first layer's.
    fn take(self: *TowerLead) Submission {
        const frame = self.frame;
        self.frame = .{ .backend = frame.backend };
        return frame;
    }

    /// Cancel a frame the tower never took.
    fn deinit(self: *TowerLead) void {
        if (!self.frame.owns) return;
        const cb = self.frame.backend;
        self.frame.deinitChecked() catch platform.inference_process_supervisor.restartWorker();
        _ = cb.decoderRuntimeSetPipelinedFrames(false);
    }
};

test "a tower lead frame is cancelled once unless the tower takes it" {
    try built_architectures.skipUnless(.gpt);
    const Probe = struct {
        active: bool = false,
        pipelined: bool = false,
        starts: usize = 0,
        cancels: usize = 0,
        fn begin(ptr: *anyopaque) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.starts += 1;
            self.active = true;
            return true;
        }
        fn activeFrame(ptr: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.active;
        }
        fn submittedFrame(_: *anyopaque) bool {
            return false;
        }
        fn submit(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.active = false;
        }
        fn wait(_: *anyopaque) !void {}
        fn cancel(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.cancels += 1;
            self.active = false;
        }
        fn setPipelined(ptr: *anyopaque, enabled: bool) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.pipelined = enabled;
            return true;
        }
    };
    var probe = Probe{};
    var table: ComputeBackend.VTable = undefined;
    table.regions = .{ .commands = .{ .beginFrame = Probe.begin, .hasActiveFrame = Probe.activeFrame, .submitAndWaitFrame = Probe.submit, .submitFrame = Probe.submit, .waitSubmittedFrame = Probe.wait, .hasSubmittedFrame = Probe.submittedFrame, .cancelFrame = Probe.cancel, .setPipelinedFrames = Probe.setPipelined } };
    const backend = ComputeBackend{ .ptr = &probe, .vtable = &table };

    // A setup failure before the tower: the frame is cancelled and frames
    // stop being pipelined.
    probe.pipelined = true;
    var abandoned = TowerLead{ .frame = try Submission.beginPipelined(&backend) };
    try std.testing.expect(abandoned.frame.owns and probe.active);
    abandoned.deinit();
    abandoned.deinit();
    try std.testing.expectEqual(@as(usize, 1), probe.cancels);
    try std.testing.expect(!probe.active and !probe.pipelined);

    // The tower takes the frame: the lead has nothing left to cancel, and
    // the pipelined setting is the tower's to clear.
    probe.pipelined = true;
    var taken = TowerLead{ .frame = try Submission.beginPipelined(&backend) };
    var frame = taken.take();
    try std.testing.expect(frame.owns and !taken.frame.owns);
    taken.deinit();
    try std.testing.expectEqual(@as(usize, 1), probe.cancels);
    try std.testing.expect(probe.active and probe.pipelined);
    try frame.finish();
    try std.testing.expect(!probe.active);
    try std.testing.expectEqual(@as(usize, 2), probe.starts);
}

test "a queued vision layer is bounded by its scratch estimate" {
    try built_architectures.skipUnless(.gpt);
    // The 768-wide, 12-head generation tower at its largest image.
    var cfg = embeddingGemma2ImageConfig();
    try std.testing.expect(try chainedLayerFits(cfg, 2520, 1));
    try std.testing.expect(!try chainedLayerFits(cfg, 2520, 2));
    // The 1,152-wide, 16-head tower at the same image.
    cfg.vision_hidden = 1152;
    cfg.intermediate_size = 4304;
    cfg.head_count = 16;
    try std.testing.expect(!try chainedLayerFits(cfg, 2520, 1));
    try std.testing.expect(try chainedLayerFits(cfg, 1024, 1));
}

fn visionLayerGroup(cfg: Config, patches: usize) !usize {
    // Preserve large-image support: grouping must not turn a fitting single
    // layer into a mandatory >512-MiB per-image reservation.
    return if (cfg.embedding_gemma2_f32_attention and try imageLayerScratchBytes(cfg, patches) <= 256 * 1024 * 1024) 2 else 1;
}
fn imageScratchBytes(cfg: Config, patches: usize) !usize {
    return std.math.mul(usize, try imageLayerScratchBytes(cfg, patches), try visionLayerGroup(cfg, patches)) catch return error.InvalidImageBatch;
}

/// Conservative per-image estimate available before decoding for broker admission.
pub fn embeddingGemma2ImageScratch(width: u32, height: u32, limit: usize) !usize {
    const geometry = try embeddingGemma2ImageGeometry(width, height);
    const scratch = try imageScratchBytes(embeddingGemma2ImageConfig(), geometry.grid_x * geometry.grid_y);
    if (scratch > limit) return error.ImageBatchBudgetExceeded;
    return scratch;
}

pub fn embeddingGemma2PreparedScratch(images: []const PreparedImage, limit: usize) !usize {
    var sum: usize = 0;
    for (images) |item| {
        try validatePreparedImage(embeddingGemma2ImageConfig(), item);
        const scratch = try imageScratchBytes(embeddingGemma2ImageConfig(), item.geometry.grid_x * item.geometry.grid_y);
        if (scratch > limit) return error.ImageBatchBudgetExceeded;
        sum = std.math.add(usize, sum, scratch) catch return error.InvalidImageBatch;
    }
    return @min(sum, limit);
}

/// Minimum tower budget for one source-padded image. The batch slicer can
/// split a cohort, but cannot split the source GEMM rows of an individual image.
pub fn embeddingGemma2SourceVisionScratch(images: []const PreparedImage) !usize {
    const cfg = embeddingGemma2ImageConfig();
    var peak: usize = 0;
    for (images) |item| {
        const physical = try sourceVisionPhysicalRows(cfg, item.geometry);
        peak = @max(peak, try imageScratchBytes(cfg, physical));
    }
    return peak;
}

/// Additional CUDA source pooling bank: physical source rows, full pooled
/// output and original BLAS workspace. Serialized images reuse one bank.
pub fn embeddingGemma2SourcePoolScratch(images: []const PreparedImage, selected: bool) !usize {
    if (!selected) return 0;
    var peak: usize = 0;
    const cfg = embeddingGemma2ImageConfig();
    for (images) |prepared| {
        const g = prepared.geometry;
        const plan = try @import("../ops/cuda/spatial_pool_f32.zig").Plan.resolve(.{ .batch = 1, .grid_x = @intCast(g.grid_x), .grid_y = @intCast(g.grid_y), .merge = @intCast(cfg.spatial_merge_size), .dim = @intCast(cfg.vision_hidden), .physical_rows = @intCast(cfg.maxPatchCount()), .publication = .bf16_mean_scaled });
        peak = @max(peak, plan.bytes);
    }
    return peak;
}

/// Shared header/execution estimate for a uniform geometry. Includes all
/// retained projections and the largest bounded tower cohort, never a dense
/// score matrix. Header planners may use maximum axes/count conservatively.
pub fn embeddingGemma2GeometryPlanScratch(patches: usize, tokens: usize, count: usize) !usize {
    if (count == 0 or count > 8) return error.InvalidImageBatch;
    const take = @import("../ops/embedding_vision_plan.zig").capacity(patches, @min(count, 4));
    if (take == 0) return error.PreparedVisionUnavailable;
    return try std.math.add(usize, try @import("../ops/embedding_vision_plan.zig").transientBytes(take * patches), try std.math.mul(usize, try std.math.mul(usize, count, tokens), 512 * 4));
}

pub fn embeddingGemma2PreparedPlanScratch(images: []const PreparedImage) !usize {
    var peak: usize = 0;
    var output: usize = 0;
    var first: usize = 0;
    while (first < images.len) {
        const g = images[first].geometry;
        const patches = g.grid_x * g.grid_y;
        const capacity = @import("../ops/embedding_vision_plan.zig").capacity(patches, 4);
        if (capacity == 0) return error.PreparedVisionUnavailable;
        var count: usize = 0;
        while (first + count < images.len and count < capacity and std.meta.eql(g, images[first + count].geometry)) : (count += 1) {}
        peak = @max(peak, try @import("../ops/embedding_vision_plan.zig").transientBytes(count * patches));
        output = try std.math.add(usize, output, count * g.tokenCount() * 512 * 4);
        first += count;
    }
    return try std.math.add(usize, peak, output);
}

pub fn embeddingGemma2RasterScratch(rasters: []const antfly_image.BorrowedRasterAttachment, limit: usize) !usize {
    const cfg = embeddingGemma2ImageConfig();
    var sum: usize = 0;
    for (rasters) |raster| {
        try raster.validate();
        try image.DecodeLimits.inference_default.validate(raster.width, raster.height);
        const geometry = targetGeometry(cfg, raster.width, raster.height);
        const scratch = try imageScratchBytes(cfg, geometry.grid_x * geometry.grid_y);
        if (scratch > limit) return error.ImageBatchBudgetExceeded;
        sum = std.math.add(usize, sum, scratch) catch return error.InvalidImageBatch;
    }
    return @min(sum, limit);
}

fn imageBatchCount(cfg: Config, prepared: []const PreparedImage, options: ImageBatchOptions, metal: bool) !usize {
    try options.validate();
    if (prepared.len == 0) return 0;
    for (prepared) |item| try validatePreparedImage(cfg, item);
    const g = prepared[0].geometry;
    const capacity = try imageCohortCapacity(cfg, g, options, metal);
    var count: usize = 0;
    for (prepared[0..@min(prepared.len, capacity)]) |item| {
        if (!std.meta.eql(g, item.geometry)) break;
        count += 1;
    }
    return count;
}

/// Images of geometry `g` one tower pass takes together.
fn imageCohortCapacity(cfg: Config, g: Geometry, options: ImageBatchOptions, metal: bool) !usize {
    const patches = std.math.mul(usize, g.grid_x, g.grid_y) catch return error.InvalidImageBatch;
    if (patches == 0) return error.InvalidImageBatch;
    // Conservative dense-attention and activation estimate; providers may use
    // less scratch, but a larger batch must fit this bound before execution.
    const scratch = if (options.require_prepared_vision) try @import("../ops/embedding_vision_plan.zig").transientBytes(patches) else try imageScratchBytes(cfg, patches);
    const model_capacity = if (metal and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_VISION_PLAN") and cfg.embedding_gemma2_f32_attention and cfg.vision_hidden == 768 and cfg.intermediate_size == 3072) @import("../ops/embedding_vision_plan.zig").capacity(patches, options.max_batch) else options.max_batch;
    var capacity = @min(model_capacity, options.max_patch_tokens / patches);
    if (options.require_prepared_vision) {
        while (capacity > 0 and try @import("../ops/embedding_vision_plan.zig").transientBytes(capacity * patches) > options.max_scratch_bytes) capacity -= 1;
    } else capacity = @min(capacity, options.max_scratch_bytes / @max(scratch, 1));
    if (capacity == 0) return error.ImageBatchBudgetExceeded;
    return capacity;
}

/// The image configuration a store's model serves: the projector metadata
/// with the model's image budget, and on the Metal source arithmetic the
/// score planes one attention call holds.
fn storeImageConfig(source: *const ProjectorStore, metal_source: bool) !Config {
    var cfg = try parseConfig(&source.gguf.parsed);
    cfg.max_image_tokens = source.max_image_tokens;
    if (metal_source) cfg.source_score_planes = @import("diffusion_gemma_vision.zig").scorePlaneChunk(cfg.head_count, cfg.maxPatchCount());
    return cfg;
}

/// Cohort bounds for a budget: a budget over the default lets one image of
/// it run alone even where it outgrows the ordinary cohort bound (a
/// 1,120-token image's activations alone are over 1 GB); the default keeps
/// the ordinary bounds.
fn budgetImageBatchOptions(cfg: Config) !ImageBatchOptions {
    var options: ImageBatchOptions = .{};
    if (cfg.max_image_tokens <= default_max_image_tokens) return options;
    options.max_patch_tokens = @max(options.max_patch_tokens, cfg.maxPatchCount());
    options.max_scratch_bytes = @max(options.max_scratch_bytes, try imageScratchBytes(cfg, cfg.maxPatchCount()));
    return options;
}

/// Model-sized geometry of a `width` x `height` image under the store's budget.
pub fn storeImageGeometry(source: *const ProjectorStore, width: u32, height: u32) !Geometry {
    return targetGeometry(try storeImageConfig(source, false), width, height);
}

pub const ImageCohortPlan = struct { device: usize, host: usize };

/// The largest workspace one tower pass over these images needs, with the
/// passes formed as `encodeProjectedImagesWithResample` forms them: groups of
/// four in request order, each split into cohorts of equal geometry under the
/// budget's bounds. The tower frees a pass's scores and activations before
/// the next, so a request needs the largest pass, not the sum.
/// `mps_staging` adds the Metal source attention's host and device staging.
pub fn imageCohortPlan(source: *const ProjectorStore, geometries: []const Geometry, mps_staging: bool) !ImageCohortPlan {
    const cfg = try storeImageConfig(source, mps_staging);
    const options = try budgetImageBatchOptions(cfg);
    var peak: ImageCohortPlan = .{ .device = 0, .host = 0 };
    var start: usize = 0;
    while (start < geometries.len) {
        const group = geometries[start..][0..@min(geometries.len - start, 4)];
        var offset: usize = 0;
        while (offset < group.len) {
            const g = group[offset];
            const capacity = try imageCohortCapacity(cfg, g, options, true);
            var count: usize = 0;
            while (offset + count < group.len and count < capacity and std.meta.eql(g, group[offset + count])) count += 1;
            const patches = g.grid_x * g.grid_y;
            var pass: ImageCohortPlan = .{ .device = try std.math.mul(usize, count, try imageScratchBytes(cfg, patches)), .host = 0 };
            if (mps_staging) {
                const planes = @min(try std.math.mul(usize, count, cfg.head_count), cfg.source_score_planes);
                const bytes = try std.math.mul(usize, try std.math.mul(usize, planes, try std.math.mul(usize, patches, patches)), 2 * @sizeOf(f32));
                pass.host = bytes;
                pass.device = try std.math.add(usize, pass.device, try std.math.add(usize, bytes, try diffusionRotaryTableBytes(cfg, patches)));
            }
            peak.device = @max(peak.device, pass.device);
            peak.host = @max(peak.host, pass.host);
            offset += count;
        }
        start += group.len;
    }
    return peak;
}

/// Split only the selected source cohort by its actual full-plane footprint.
/// The original valid-row admission remains an additional independent bound.
fn sourceImageBatchCount(cb: *const ComputeBackend, cfg: Config, prepared: []const PreparedImage, options: ImageBatchOptions) !usize {
    const old = try imageBatchCount(cfg, prepared[0..@min(prepared.len, options.max_batch)], options, cb.kind() == .metal);
    if (old == 0) return 0;
    const physical = try sourceVisionSequence(cb, cfg, prepared[0].geometry) orelse return old;
    const scratch = try imageScratchBytes(cfg, physical);
    const pool = if (try cb.sourceScalarStorage(.linear) == .bf16) try embeddingGemma2SourcePoolScratch(prepared[0..1], true) else 0;
    const capacity = @min(old, @min(options.max_patch_tokens / physical, (options.max_scratch_bytes -| pool) / @max(scratch, 1)));
    if (capacity == 0) return error.ImageBatchBudgetExceeded;
    return capacity;
}

fn encodePreparedImagesWithWeights(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, prepared: []const PreparedImage, options: ImageBatchOptions) !ProjectedImages {
    try options.validate();
    var execution_cfg = cfg;
    execution_cfg.require_prepared_vision = options.require_prepared_vision;
    var embeddings = std.ArrayList(f32).empty;
    errdefer embeddings.deinit(allocator);
    const lengths = try allocator.alloc(usize, prepared.len);
    errdefer allocator.free(lengths);
    var offset: usize = 0;
    var batches: usize = 0;
    var maximum: usize = 0;
    while (offset < prepared.len) {
        try cb.checkExecutionControl();
        const count = try sourceImageBatchCount(cb, cfg, prepared[offset..], options);
        const result = try encodePreparedImageBatch(cb, allocator, store, execution_cfg, prepared[offset..][0..count]);
        defer allocator.free(result.embeddings);
        try embeddings.appendSlice(allocator, result.embeddings);
        @memset(lengths[offset..][0..count], result.tokens);
        offset += count;
        batches += 1;
        maximum = @max(maximum, count);
    }
    return .{ .allocator = allocator, .embeddings = try embeddings.toOwnedSlice(allocator), .tokens_per_image = lengths, .hidden_size = cfg.text_hidden, .batches_executed = batches, .max_batch_executed = maximum };
}

fn handoffCacheTensor(raw: *anyopaque, stage: *const ops.EmbeddingStageControl) anyerror!void {
    const value: *CT = @ptrCast(@alignCast(raw));
    try stage.handoffCacheInput(value);
}
fn bindCacheTensor(cb: *const ComputeBackend, value: *CT, node: *ops.EmbeddingCacheInputs) !ops.EmbeddingCacheScope {
    node.* = .{ .ptr = @ptrCast(value), .prepare_fn = handoffCacheTensor };
    if (cb.kind() == .cuda) if (cb.embedding_stage) |stage| return stage.cacheInputs(cb, node);
    return .{};
}
fn beginImageCache(cb: *const ComputeBackend, view: image.ImageU8, target: Geometry, inputs: []const *CT) !ops.EmbeddingCacheScope {
    if (cb.kind() != .cuda) return .{};
    const stage = cb.embedding_stage orelse return .{};
    return stage.imageCache(cb, .{ .width = view.width, .height = view.height, .stride = try view.rowStride(), .source_capacity = view.data.len, .target_width = @intCast(target.width), .target_height = @intCast(target.height) }, inputs);
}

fn encodePreparedImagesResidentWithWeights(cb: *const ComputeBackend, a: std.mem.Allocator, weights: *ProjectorWeights, cfg: Config, prepared: []const PreparedImage, options: ImageBatchOptions) !ResidentProjectedImages {
    if (prepared.len > 8) return error.InvalidImageBatch;
    return projectPreparedSequence(cb, a, weights, cfg, prepared, options, false);
}

/// Device-projected patches or decoded rasters need a separate identity contract.
fn equalPreparedVideoBatch(current: []const PreparedImage, previous: []const PreparedImage) bool {
    if (current.len != previous.len or current.len == 0) return false;
    for (current, previous) |left, right| {
        if (left.source != null or right.source != null or left.pixels.len == 0 or
            !std.meta.eql(left.geometry, right.geometry) or
            !std.mem.eql(u8, std.mem.sliceAsBytes(left.pixels), std.mem.sliceAsBytes(right.pixels))) return false;
    }
    return true;
}

test "portable video batch equality checks ordered normalized pixels and geometry" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const geometry = Geometry{ .width = 16, .height = 16, .grid_x = 1, .grid_y = 1, .pooled_x = 1, .pooled_y = 1 };
    var first = [_]f32{ 0, 1 };
    var other = [_]f32{ -0.0, 1 };
    const x = PreparedImage{ .allocator = a, .geometry = geometry, .pixels = &first };
    var y = PreparedImage{ .allocator = a, .geometry = geometry, .pixels = &other };
    try std.testing.expect(equalPreparedVideoBatch(&.{ x, y }, &.{ x, y }));
    try std.testing.expect(!equalPreparedVideoBatch(&.{ x, y }, &.{ y, x }));
    try std.testing.expect(!equalPreparedVideoBatch(&.{x}, &.{ x, x }));
    y = x;
    y.geometry.grid_x = 2;
    try std.testing.expect(!equalPreparedVideoBatch(&.{x}, &.{y}));
}

test "portable video Metal projection qualifies complete output rows" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    try qualifyPortableVideoProjection(.metal);
}

test "portable video CUDA projection qualifies complete output rows" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    try qualifyPortableVideoProjection(.cuda);
}

fn qualifyPortableVideoProjection(backend: @import("../backends/backends.zig").BackendType) !void {
    const projector_path = platform.env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_PROJECTOR") orelse return error.SkipZigTest;
    const clip_path = platform.env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_CLIP") orelse return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var device = try @import("../backends/compute_context.zig").BackendContext.init(allocator, backend, null);
    defer device.deinit(allocator);
    const cb = device.computeBackend();
    const projector = try ProjectorStore.open(allocator, projector_path);
    defer projector.close();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, clip_path, allocator, .limited(32 * 1024 * 1024));
    defer allocator.free(bytes);
    const begin = platform.time.monotonicNs();
    var video = try @import("../pipelines/gemma4_video.zig").encode(&cb, .{}, allocator, projector, bytes);
    defer video.deinit();
    const values = try cb.toFloat32(video.images.embeddings, allocator);
    defer allocator.free(values);
    const elapsed = platform.time.monotonicNs() - begin;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(values), &digest, .{});
    var rows: usize = 0;
    for (video.images.tokens_per_image) |count| rows += count;
    try std.testing.expect(values.len > 0 and values.len == rows * video.images.hidden_size and video.timestamps_us.len == video.images.tokens_per_image.len);
    std.debug.print("portable_video frames={d} rows={d} hidden={d} batches={d} max_batch={d} ns={d} embeddings_sha256={x} timestamps_us={any} rows_per_frame={any}\n", .{ video.timestamps_us.len, rows, video.images.hidden_size, video.images.batches_executed, video.images.max_batch_executed, elapsed, &digest, video.timestamps_us, video.images.tokens_per_image });
}

fn projectPreparedSequence(cb: *const ComputeBackend, a: std.mem.Allocator, weights: *ProjectorWeights, cfg: Config, prepared: []const PreparedImage, options: ImageBatchOptions, reuse_batches: bool) !ResidentProjectedImages {
    try options.validate();
    if (prepared.len == 0) return error.InvalidImageBatch;
    var execution_cfg = cfg;
    execution_cfg.require_prepared_vision = options.require_prepared_vision;
    const lengths = try a.alloc(usize, prepared.len);
    errdefer a.free(lengths);
    var total: usize = 0;
    for (prepared, lengths) |item, *length| {
        try validatePreparedImage(cfg, item);
        length.* = item.geometry.tokenCount();
        total = try std.math.add(usize, total, length.*);
    }
    const first_count = try sourceImageBatchCount(cb, cfg, prepared, options);
    if (first_count == prepared.len) {
        try cb.checkExecutionControl();
        const batch = try encodePreparedImageBatchResident(cb, a, weights, execution_cfg, prepared);
        errdefer cb.free(batch.embeddings);
        if (batch.tokens != lengths[0]) return error.InvalidImageBatch;
        return .{ .allocator = a, .backend = cb, .embeddings = batch.embeddings, .tokens_per_image = lengths, .hidden_size = cfg.text_hidden, .batches_executed = 1, .max_batch_executed = first_count };
    }
    if (!cb.supportsCopyRows2D()) return error.ResidentImageOperationUnavailable;
    var tensor = (try cb.allocUninitF32Shape(&.{ std.math.cast(i32, total) orelse return error.InvalidImageBatch, @intCast(cfg.text_hidden) })) orelse return error.ResidentImageOperationUnavailable;
    errdefer cb.free(tensor);
    var cache_node: ops.EmbeddingCacheInputs = undefined;
    var cache_inputs = try bindCacheTensor(cb, &tensor, &cache_node);
    defer cache_inputs.close();
    var rows: usize = 0;
    var offset: usize = 0;
    var batches: usize = 0;
    var previous: []const PreparedImage = &.{};
    var previous_row: usize = 0;
    var maximum: usize = 0;
    while (offset < prepared.len) {
        try cb.checkExecutionControl();
        const count = if (offset == 0) first_count else try sourceImageBatchCount(cb, cfg, prepared[offset..], options);
        const batch = prepared[offset..][0..count];
        const added = count * lengths[offset];
        if (reuse_batches and equalPreparedVideoBatch(batch, previous)) {
            // Source and destination cover disjoint rows of the already-owned
            // final output. The earlier projection is complete on this stream.
            if (!try cb.copyRows2D(a, tensor, rows, tensor, previous_row, added, cfg.text_hidden)) return error.ResidentImageOperationUnavailable;
        } else {
            const result = try encodePreparedImageBatchResident(cb, a, weights, execution_cfg, batch);
            defer cb.free(result.embeddings);
            if (result.tokens != lengths[offset]) return error.InvalidImageBatch;
            if (!try cb.copyRows2D(a, tensor, rows, result.embeddings, 0, added, cfg.text_hidden)) return error.ResidentImageOperationUnavailable;
            previous = batch;
            previous_row = rows;
            batches += 1;
            maximum = @max(maximum, count);
        }
        rows += added;
        offset += count;
    }
    return .{ .allocator = a, .backend = cb, .embeddings = tensor, .tokens_per_image = lengths, .hidden_size = cfg.text_hidden, .batches_executed = batches, .max_batch_executed = maximum, .output_ownership = .completed_fresh_destination };
}

pub fn encodePreparedEmbeddingGemma2ImagesResident(cb: *const ComputeBackend, a: std.mem.Allocator, prepared: []const PreparedImage, options: ImageBatchOptions) !ResidentProjectedImages {
    var weights = ProjectorWeights.initHuggingFace(cb, a);
    defer weights.deinit();
    return encodePreparedImagesResidentWithWeights(cb, a, &weights, embeddingGemma2ImageConfig(), prepared, options);
}

pub fn encodeEmbeddingGemma2RastersResident(cb: *const ComputeBackend, a: std.mem.Allocator, rasters: []const antfly_image.BorrowedRasterAttachment, options: ImageBatchOptions) !ResidentProjectedImages {
    if (rasters.len == 0 or rasters.len > 8) return error.InvalidImageBatch;
    var weights = ProjectorWeights.initHuggingFace(cb, a);
    defer weights.deinit();
    var prepared: [8]PreparedImage = undefined;
    var initialized: usize = 0;
    defer for (prepared[0..initialized]) |item| item.deinit();
    for (rasters) |raster| {
        try cb.checkExecutionControl();
        const view = try raster.imageView();
        try image.DecodeLimits.inference_default.validate(view.width, view.height);
        prepared[initialized] = try prepareImageView(a, &weights, embeddingGemma2ImageConfig(), view);
        initialized += 1;
    }
    return encodePreparedImagesResidentWithWeights(cb, a, &weights, embeddingGemma2ImageConfig(), prepared[0..initialized], options);
}

pub fn encodePreparedEmbeddingGemma2Images(cb: *const ComputeBackend, allocator: std.mem.Allocator, prepared: []const PreparedImage, options: ImageBatchOptions) !ProjectedImages {
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    return encodePreparedImagesWithWeights(cb, allocator, &weights, embeddingGemma2ImageConfig(), prepared, options);
}

pub fn encodeEmbeddingGemma2Rasters(cb: *const ComputeBackend, allocator: std.mem.Allocator, rasters: []const antfly_image.BorrowedRasterAttachment, options: ImageBatchOptions) !ProjectedImages {
    try options.validate();
    // Bound preprocessing as well as GPU scratch: larger callers split their
    // request into cohorts before entering this API.
    if (rasters.len > 8) return error.InvalidImageBatch;
    const prepared = try allocator.alloc(PreparedImage, rasters.len);
    defer allocator.free(prepared);
    var initialized: usize = 0;
    defer for (prepared[0..initialized]) |item| item.deinit();
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    for (rasters, prepared) |raster, *item| {
        try cb.checkExecutionControl();
        const view = try raster.imageView();
        try image.DecodeLimits.inference_default.validate(view.width, view.height);
        item.* = try prepareImageView(allocator, &weights, embeddingGemma2ImageConfig(), view);
        initialized += 1;
    }
    return encodePreparedImagesWithWeights(cb, allocator, &weights, embeddingGemma2ImageConfig(), prepared, options);
}

pub fn encodePreparedEmbeddingGemma2Image(cb: *const ComputeBackend, allocator: std.mem.Allocator, prepared: PreparedImage) !EncodedImage {
    var weights = ProjectorWeights.initHuggingFace(cb, allocator);
    defer weights.deinit();
    return encodePreparedImage(cb, allocator, &weights, embeddingGemma2ImageConfig(), prepared);
}

fn encodePreparedImage(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, prepared: PreparedImage) !EncodedImage {
    return encodePreparedImageBatch(cb, allocator, store, cfg, &.{prepared});
}

fn encodePreparedImageBatch(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, prepared: []const PreparedImage) !EncodedImage {
    const result = try encodePreparedImageBatchResident(cb, allocator, store, cfg, prepared);
    defer cb.free(result.embeddings);
    return .{ .embeddings = try cb.toFloat32(result.embeddings, allocator), .tokens = result.tokens };
}

fn encodePreparedImageBatchResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, prepared: []const PreparedImage) !ResidentImage {
    if (prepared.len == 0 or prepared.len > 8) return error.InvalidImageBatch;
    for (prepared) |item| try validatePreparedImage(cfg, item);
    if (cfg.direct_unified) return encodePreparedUnifiedBatchResident(cb, allocator, store, cfg, prepared);
    const batch = prepared.len;
    const geometry = prepared[0].geometry;
    if (cfg.require_prepared_vision) {
        const ready = try cb.setVisionWorkspace(.{ .rows = batch * geometry.grid_x * geometry.grid_y, .hidden = cfg.vision_hidden, .intermediate = cfg.intermediate_size });
        if (!ready) return error.PreparedVisionUnavailable;
    }
    var deferred = false;
    for (prepared) |item| {
        if (!std.meta.eql(geometry, item.geometry)) return error.IncompatibleImageBatch;
        deferred = deferred or item.source != null;
    }
    if (deferred) {
        if ((cb.kind() != .cuda and cb.kind() != .metal) or !store.huggingface or cb.vtable.concatRows2D == null) return error.UnsupportedResidentGemma4Vision;
        const sequence = (try sourceVisionSequence(cb, cfg, geometry)) orelse geometry.grid_x * geometry.grid_y;
        if ((batch > 1 or cb.kind() == .metal) and cb.vtable.allocUninitF32Shape != null and cb.supportsCopyRows2D()) {
            const patches = try prepareDeviceBatchPatches(cb, allocator, cfg, prepared);
            defer cb.free(patches);
            const dim = cfg.patch_size * cfg.patch_size * 3;
            const weight = try projectorLinearWeightCt(cb, allocator, store, "v.patch_embd.weight", dim, cfg.vision_hidden);
            const hidden = try sourcePatchProjection(cb, cfg, patches, weight, geometry, batch);
            return encodeVisionHiddenResident(cb, allocator, store, cfg, hidden, geometry, batch);
        }
        var combined: ?CT = null;
        errdefer if (combined) |tensor| cb.free(tensor);
        for (prepared, 0..) |item, index| {
            try cb.checkExecutionControl();
            const row = try prepareCudaImageHidden(cb, allocator, store, cfg, item, if (combined) |*value| value else null);
            if (combined) |previous| {
                defer cb.free(row);
                const next = try cb.concatRows2D(allocator, previous, row, index * sequence, sequence, cfg.vision_hidden);
                cb.free(previous);
                combined = next;
            } else combined = row;
        }
        const hidden = combined.?;
        combined = null; // encodeVisionHiddenResident consumes this tensor.
        return encodeVisionHiddenResident(cb, allocator, store, cfg, hidden, geometry, batch);
    }
    const pixel_count = geometry.width * geometry.height * 3;
    const pixel_values = try allocator.alloc(f32, batch * pixel_count);
    defer allocator.free(pixel_values);
    for (prepared, 0..) |item, b| {
        if (!std.meta.eql(geometry, item.geometry) or item.pixels.len != pixel_count) return error.IncompatibleImageBatch;
        @memcpy(pixel_values[b * pixel_count ..][0..pixel_count], item.pixels);
    }
    var lead = try TowerLead.begin(cb, store, cfg, geometry, batch);
    defer lead.deinit();
    const hidden = try patchEmbedBatchTensor(cb, allocator, store, cfg, pixel_values, geometry, batch);
    return encodeVisionHiddenResidentLed(cb, allocator, store, cfg, hidden, geometry, batch, &lead);
}

/// One bounded patch matrix. CUDA writes final row spans; Metal imports a
/// singleton or copies cohort patches on device. CPU fallback uploads only
/// that item's rows, without growing concatenations or per-item projections.
fn prepareDeviceBatchPatches(cb: *const ComputeBackend, a: std.mem.Allocator, cfg: Config, prepared: []const PreparedImage) !CT {
    if (prepared.len == 0 or prepared.len > 8) return error.InvalidImageBatch;
    const geometry = prepared[0].geometry;
    const sequence = geometry.grid_x * geometry.grid_y;
    const dim = cfg.patch_size * cfg.patch_size * 3;
    if (prepared.len == 1 and cb.kind() == .metal) if (prepared[0].source) |view| {
        if (try @import("../ops/metal_compute.zig").MetalCompute.prepareEmbeddingImagePatches(cb, view, @intCast(geometry.width), @intCast(geometry.height))) |patches| return patches;
    };
    var destination = (try cb.allocUninitF32Shape(&.{ @intCast(prepared.len * sequence), @intCast(dim) })) orelse return error.ResidentImageOperationUnavailable;
    errdefer cb.free(destination);
    if (cb.kind() == .metal and prepared.len > 1) async_batch: {
        var views: [8]image.ImageU8 = undefined;
        for (prepared, 0..) |item, index| {
            if (!std.meta.eql(geometry, item.geometry)) return error.IncompatibleImageBatch;
            views[index] = item.source orelse break :async_batch;
        }
        if (try @import("../ops/metal_compute.zig").MetalCompute.prepareEmbeddingImageBatchInto(cb, views[0..prepared.len], @intCast(geometry.width), @intCast(geometry.height), destination)) return destination;
    }
    for (prepared, 0..) |item, index| {
        try cb.checkExecutionControl();
        if (!std.meta.eql(geometry, item.geometry)) return error.IncompatibleImageBatch;
        if (item.source) |view| {
            var cache_scope = if (view.format == .rgb8) try beginImageCache(cb, view, geometry, &.{&destination}) else ops.EmbeddingCacheScope{};
            defer cache_scope.close();
            if (cb.kind() == .metal) {
                if (try @import("../ops/metal_compute.zig").MetalCompute.prepareEmbeddingImagePatches(cb, view, @intCast(geometry.width), @intCast(geometry.height))) |patches| {
                    defer cb.free(patches);
                    if (!try cb.copyRows2D(a, destination, index * sequence, patches, 0, sequence, dim)) return error.ResidentImageOperationUnavailable;
                    continue;
                }
            }
            if (view.format == .rgb8) if (try cb.preprocessEmbeddingGemma2ImagePatchesInto(destination, index * sequence, view.data, view.width, view.height, try view.rowStride(), @intCast(geometry.width), @intCast(geometry.height))) continue;
            if (view.format == .rgb8) if (try cb.preprocessEmbeddingGemma2ImagePatches(view.data, view.width, view.height, try view.rowStride(), @intCast(geometry.width), @intCast(geometry.height))) |patches| {
                defer cb.free(patches);
                if (!try cb.copyRows2D(a, destination, index * sequence, patches, 0, sequence, dim)) return error.ResidentImageOperationUnavailable;
                continue;
            };
        }
        const pixels = if (item.source) |view| try image.preprocessImageViewRectScaledWithResample(a, view, @intCast(geometry.width), @intCast(geometry.height), cfg.image_mean, cfg.image_std, 1.0 / 255.0, if (cb.kind() == .metal) .torchvision_bicubic else .pillow_bicubic) else try a.dupe(f32, item.pixels);
        defer a.free(pixels);
        const host = try hfPatchRows(a, pixels, cfg, geometry, 1, sourcePixelStorage(cb.kind(), cfg));
        defer a.free(host);
        const patches = try deviceResidentFromFloat32(cb, host, &.{ @intCast(sequence), @intCast(dim) });
        defer cb.free(patches);
        if (!try cb.copyRows2D(a, destination, index * sequence, patches, 0, sequence, dim)) return error.ResidentImageOperationUnavailable;
    }
    return destination;
}

fn prepareCudaImageHidden(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, prepared: PreparedImage, prior: ?*CT) !CT {
    const geometry = prepared.geometry;
    if (prepared.source) |view| {
        const inputs: []const *CT = if (prior) |value| &.{value} else &.{};
        var cache_scope = if (view.format == .rgb8) try beginImageCache(cb, view, geometry, inputs) else ops.EmbeddingCacheScope{};
        defer cache_scope.close();
        if (view.format == .rgb8) if (try cb.preprocessEmbeddingGemma2ImagePatches(view.data, view.width, view.height, try view.rowStride(), @intCast(geometry.width), @intCast(geometry.height))) |patches| {
            defer cb.free(patches);
            const dim = cfg.patch_size * cfg.patch_size * 3;
            const weight = try projectorLinearWeightCt(cb, a, store, "v.patch_embd.weight", dim, cfg.vision_hidden);
            return sourcePatchProjection(cb, cfg, patches, weight, geometry, 1);
        };
        const pixels = try image.preprocessImageViewRectScaledWithResample(a, view, @intCast(geometry.width), @intCast(geometry.height), cfg.image_mean, cfg.image_std, 1.0 / 255.0, .pillow_bicubic);
        defer a.free(pixels);
        return patchEmbedBatchTensor(cb, a, store, cfg, pixels, geometry, 1);
    }
    return patchEmbedBatchTensor(cb, a, store, cfg, prepared.pixels, geometry, 1);
}

/// Sample the same flattened coordinates as the full-checkpoint vision fixture.
fn diffusionVisionTraceLayer(layer: usize) bool {
    if (!@import("builtin").is_test) return false;
    const selected = platform.env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_VISION_LAYER") orelse return layer == 0;
    return layer == (std.fmt.parseInt(usize, selected, 10) catch return false);
}

fn diffusionVisionLayerStage(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, layer: usize, suffix: []const u8, tensor: CT) !void {
    if (!diffusionVisionTraceLayer(layer)) return;
    var name: [96]u8 = undefined;
    try diffusionVisionTestStage(cb, a, store, try std.fmt.bufPrint(&name, "layer{d}_{s}", .{ layer, suffix }), tensor);
}

fn diffusionVisionTestStage(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, name: []const u8, value: CT) !void {
    if (!@import("builtin").is_test or store.owner == null) return;
    const directory = platform.env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_VISION_STAGES") orelse return;
    const path = try std.fmt.allocPrint(a, "{s}/{s}.f32", .{ directory, name });
    defer a.free(path);
    const full = try cb.toFloat32(value, a);
    defer a.free(full);
    if (platform.env.getenv("ANTFLY_DIFFUSIONGEMMA_TEST_VISION_FULL_STAGES")) |names| {
        var selected = std.mem.tokenizeScalar(u8, names, ',');
        while (selected.next()) |candidate| if (std.mem.eql(u8, candidate, name)) {
            const full_path = try std.fmt.allocPrint(a, "{s}/{s}.full.f32", .{ directory, name });
            defer a.free(full_path);
            try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = full_path, .data = std.mem.sliceAsBytes(full) });
            break;
        };
    }
    const sample = try a.alloc(f32, std.math.divCeil(usize, full.len, 127) catch unreachable);
    defer a.free(sample);
    for (sample, 0..) |*v, i| v.* = full[127 * i];
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = std.mem.sliceAsBytes(sample) });
}

fn encodeVisionHiddenResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, input: CT, geometry: Geometry, batch: usize) !ResidentImage {
    return encodeVisionHiddenResidentLed(cb, allocator, store, cfg, input, geometry, batch, null);
}

fn encodeVisionHiddenResidentLed(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, input: CT, geometry: Geometry, batch: usize, lead: ?*TowerLead) !ResidentImage {
    var hidden = input;
    var hidden_live = true;
    errdefer if (hidden_live) cb.free(hidden);
    try diffusionVisionTestStage(cb, allocator, store, "linear", hidden);
    {
        const next = try addPositionEmbeddingsBatchTensor(cb, allocator, store, cfg, hidden, geometry, batch);
        cb.free(hidden);
        hidden = next;
    }

    try diffusionVisionTestStage(cb, allocator, store, "positioned", hidden);
    hidden_live = false;
    return encodePositionedBatchResidentLed(cb, allocator, store, cfg, hidden, geometry, batch, null, lead);
}

fn encodePositionedBatchResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, positioned: CT, geometry: Geometry, batch: usize) !ResidentImage {
    return encodePositionedBatchResidentInto(cb, allocator, store, cfg, positioned, geometry, batch, null);
}

fn encodePositionedBatchResidentInto(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, positioned: CT, geometry: Geometry, batch: usize, output: ?CT) !ResidentImage {
    return encodePositionedBatchResidentLed(cb, allocator, store, cfg, positioned, geometry, batch, output, null);
}

const AxialRotaryTables = @import("diffusion_gemma_vision.zig").AxialRotaryTables;

fn encodePositionedBatchResidentLed(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, positioned: CT, geometry: Geometry, batch: usize, output: ?CT, lead: ?*TowerLead) !ResidentImage {
    if (sandwichTowerSelected(store, cfg)) {
        const projected = try encodeSandwichTower(cb, allocator, store, cfg, positioned, geometry, batch);
        const target = output orelse return projected;
        defer cb.free(projected.embeddings);
        if (!try cb.copyRows2D(allocator, target, 0, projected.embeddings, 0, batch * geometry.tokenCount(), cfg.text_hidden)) return error.UnsupportedBackendOp;
        return .{ .embeddings = target, .tokens = projected.tokens };
    }
    var hidden = positioned;
    var hidden_live = true;
    errdefer if (hidden_live) cb.free(hidden);
    const source_sequence = try sourceVisionSequence(cb, cfg, geometry);
    var cache_scope = ops.EmbeddingCacheScope{};
    if (cb.kind() == .cuda) if (cb.embedding_stage) |stage| {
        cache_scope = try stage.visionCache(cb, .{ .batch = batch, .grid_x = geometry.grid_x, .grid_y = geometry.grid_y, .source_sequence = source_sequence, .allow_yield = output == null }, &.{&hidden});
    };
    defer cache_scope.close();
    if (cfg.embedding_gemma2_f32_attention) if (cb.vtable.embeddingRotaryPrepare) |prepare| try prepare(cb.ptr, .{ .vision = true, .dim = @intCast(cfg.vision_hidden / cfg.head_count), .x = @intCast(geometry.grid_x), .y = @intCast(geometry.grid_y), .theta = cfg.rope_theta });
    const previous = cb.requireVisionWorkspace(cfg.require_prepared_vision);
    defer _ = cb.requireVisionWorkspace(previous);

    if (visionFollowup(cb, store, cfg))
        _ = try cb.setVisionWorkspace(.{ .rows = batch * geometry.grid_x * geometry.grid_y, .hidden = cfg.vision_hidden, .intermediate = cfg.intermediate_size });
    defer _ = cb.setVisionWorkspace(null) catch false;

    // Group only our own frames. External frame owners keep their lifetime
    // boundary; stage diagnostics keep their synchronized per-layer behavior.
    // A lead frame is this tower's own: it opened as the chained tower's
    // first frame before the patch projection.
    const led = if (lead) |open| open.frame.owns else false;
    const can_group = !led and cb.kind() == .metal and !store.metalDiffusionSource() and cfg.embedding_gemma2_f32_attention and
        platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null and
        !cb.decoderRuntimeHasActiveFrame() and !cb.decoderRuntimeHasSubmittedFrame();
    const policy = @import("../pipelines/media_batch_policy.zig");
    const admitted_layers = try visionLayerGroup(cfg, geometry.grid_x * geometry.grid_y);
    // Two live one-layer groups fit the same admitted two-layer envelope.
    // Larger images that admit only one layer keep the synchronous route.
    const pipeline = can_group and admitted_layers >= 2 and store.gguf == null and
        !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_PIPELINED_VISION") and
        cb.decoderRuntimeSetPipelinedFrames(true);
    const group = if (pipeline) @max(@as(usize, 1), admitted_layers / 2) else if (can_group) policy.layerCapacity(@intCast(geometry.width), @intCast(geometry.height), batch, admitted_layers) else 1;
    // A generation tower keeps one frame a layer. Each layer is encoded
    // while the device runs the one before it, and its commands queue behind
    // that one's: waiting for a layer before encoding the next left the
    // device idle between every two layers, and an idle device clocks down.
    // The queued layer holds its own scratch while the one ahead still
    // holds its, so a layer whose scratch estimate is above
    // `chained_layer_scratch_limit` keeps the wait.
    // The profile keeps the wait, because it flushes at every phase.
    const chained = led or (!can_group and try chainedTowerSelected(cb, store, cfg, geometry.grid_x * geometry.grid_y, batch) and
        !cb.decoderRuntimeHasActiveFrame() and !cb.decoderRuntimeHasSubmittedFrame() and
        cb.decoderRuntimeSetPipelinedFrames(true));
    // Rows that stay on the device need no wait before this returns. The
    // last layer's frame then stays open for the pooling and projection, so
    // one frame is left in flight; the caller's host work runs under it, and
    // the next frame's submit (or the next command buffer that reads the
    // rows) waits for it.
    const defer_tail = chained and output == null;
    const started = platform.time.monotonicNs();
    var frame: Submission = if (led) lead.?.take() else .{ .backend = cb };
    var pending: PendingSubmission = .{ .backend = cb };
    defer {
        frame.deinitChecked() catch platform.inference_process_supervisor.restartWorker();
        pending.wait() catch {
            if (pending.active) platform.inference_process_supervisor.restartWorker();
        };
        if (pipeline) {
            _ = cb.decoderRuntimeSetPipelinedFrames(false);
            cb.releaseFrameActivationViews() catch {};
        }
        if (chained) _ = cb.decoderRuntimeSetPipelinedFrames(false);
    }
    const resident_tower = if (store.huggingface and cb.kind() == .cuda)
        if (source_sequence) |physical| try cb.runEmbeddingGemma2SourceVisionTower(hidden, geometry.grid_x * geometry.grid_y, physical, geometry.grid_x, geometry.grid_y, batch) else try cb.runEmbeddingGemma2VisionTower(hidden, geometry.grid_x * geometry.grid_y, geometry.grid_x, geometry.grid_y, batch)
    else
        null;
    if (resident_tower) |tower| {
        cb.free(hidden);
        hidden = tower;
    } else {
        if (source_sequence != null) return error.SourceStorageUnavailable;
        var rotary: ?AxialRotaryTables = if (store.diffusionSource() or store.metalDiffusionSource())
            try AxialRotaryTables.init(cb, allocator, geometry.grid_x, geometry.grid_y, cfg.vision_hidden / cfg.head_count, cfg.rope_theta)
        else
            null;
        defer if (rotary) |*tables| tables.deinit(cb);
        for (0..cfg.block_count) |layer| {
            try cb.checkExecutionControl();
            if ((can_group or chained) and !frame.owns) frame = if (pipeline or chained) try Submission.beginPipelined(cb) else try Submission.begin(cb);
            const next = try encoderBlockBatch(cb, allocator, store, cfg, hidden, geometry, layer, batch, if (rotary) |*tables| tables else null);
            cb.free(hidden);
            hidden = next;
            if (frame.owns and ((layer + 1) % group == 0 or layer + 1 == cfg.block_count)) {
                if (chained) cb.decoderRuntimeStreamFrameAhead();
                // A chained tower's last layer stays in flight under the
                // pooling and projection that follow it: streamed and still
                // open when they share its frame, submitted otherwise.
                if (defer_tail and layer + 1 == cfg.block_count) {
                    // Streamed above; the projection is encoded behind it.
                } else if (chained or (pipeline and layer + 1 < cfg.block_count)) {
                    try frame.submitWithActivationViews(&pending);
                } else {
                    try pending.wait();
                    try frame.finish();
                    if (store.gguf == null) try cb.releaseFrameActivationViews();
                }
            }
            if (@import("builtin").is_test) {
                var stage_buf: [24]u8 = undefined;
                try diffusionVisionTestStage(cb, allocator, store, try std.fmt.bufPrint(&stage_buf, "layer_{d}", .{layer}), hidden);
            }
            store.releaseCompletedNativeLayer();
            if (store.gguf == null) {
                var name_buf: [128]u8 = undefined;
                try embeddingGemma2StageTensor(cb, allocator, try fmt(&name_buf, "image_layer_{d}", .{layer}), hidden);
            }
        }
    }
    if (can_group and !pipeline) policy.layerCompleted(@intCast(geometry.width), @intCast(geometry.height), batch, group, cfg.block_count, platform.time.monotonicNs() - started);
    var projector_frame = if (defer_tail and frame.owns) tail: {
        const open = frame;
        frame = .{ .backend = cb };
        break :tail open;
    } else if (chained) try Submission.beginPipelined(cb) else try beginVisionBoundary(cb, store, cfg);
    defer projector_frame.deinit();
    // Preserve the source GEMM's physical reduction extent until pooling.
    const source_bf16 = store.diffusionSource() or (sourcePixelStorage(cb.kind(), cfg) == .bf16 and sourceSpatialPoolSelected(cb.kind(), cfg, try cb.sourceScalarStorage(.linear)));
    if (@import("build_options").enable_cuda and !source_bf16) if (source_sequence) |physical| {
        const logical = geometry.grid_x * geometry.grid_y;
        const compact = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.sourceImageRows(cb, hidden, batch, physical, logical, logical, cfg.vision_hidden, 0);
        cb.free(hidden);
        hidden = compact;
    };
    const pool_physical = if (store.diffusionSource()) cfg.maxPatchCount() else if (source_bf16) source_sequence else null;
    const pool_rows = geometry.grid_x * geometry.grid_y;
    const padded = if (store.diffusionSource() and cfg.maxPatchCount() > pool_rows)
        try @import("diffusion_gemma_vision.zig").padRows(cb, allocator, hidden, batch, pool_rows, cfg.maxPatchCount(), cfg.vision_hidden)
    else
        null;
    defer if (padded) |plane| cb.free(plane);
    const standardized = try prepareSpatialProjector(cb, allocator, store, padded orelse hidden, cfg, geometry, batch, source_bf16, pool_physical);
    cb.free(hidden);
    hidden_live = false;
    defer cb.free(standardized);
    try diffusionVisionTestStage(cb, allocator, store, "standardized", standardized);
    const normed_pooled = if (store.metalDiffusionSource())
        try @import("diffusion_gemma_vision.zig").normalize(cb, standardized, null, cfg.vision_hidden, cfg.layer_norm_eps)
    else
        try normalizeSpatialTensor(cb, allocator, standardized, batch * geometry.tokenCount(), cfg.vision_hidden, cfg.layer_norm_eps, source_bf16);
    defer cb.free(normed_pooled);
    try diffusionVisionTestStage(cb, allocator, store, "normalized_pooled", normed_pooled);

    const projection_w = try projectorLinearWeightCt(cb, allocator, store, "mm.input_projection.weight", cfg.vision_hidden, cfg.text_hidden);
    const projected = if (store.metalDiffusionSource()) projected: {
        const rows = batch * geometry.tokenCount();
        const value = try @import("diffusion_gemma_arithmetic.zig").linear(cb, normed_pooled, projection_w, rows, cfg.vision_hidden, cfg.text_hidden);
        if (output) |target| {
            defer cb.free(value);
            if (!try cb.copyRows2D(allocator, target, 0, value, 0, rows, cfg.text_hidden)) return error.SourceArithmeticUnavailable;
            break :projected target;
        }
        break :projected value;
    } else try projectSpatialTensor(cb, allocator, normed_pooled, projection_w, output, batch * geometry.tokenCount(), cfg.vision_hidden, cfg.text_hidden, source_bf16);
    errdefer if (output == null) cb.free(projected);
    try diffusionVisionTestStage(cb, allocator, store, "embeddings", projected);
    if (chained) {
        cb.decoderRuntimeStreamFrameAhead();
        if (defer_tail and projector_frame.owns) {
            try submitTowerTail(cb, &projector_frame, &pending);
        } else {
            try pending.wait();
            try projector_frame.finish();
        }
    } else try projector_frame.finishWithActivationViews();
    if (store.gguf == null) try embeddingGemma2StageTensor(cb, allocator, "image_projected", projected);

    return .{
        .embeddings = projected,
        .tokens = geometry.tokenCount(),
    };
}

fn encodeUnifiedDirectImage(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    image_bytes: []const u8,
) !EncodedImage {
    const decoded = try image.decode(allocator, image_bytes);
    defer decoded.deinit(allocator);

    const prepared = try prepareImageView(allocator, store, cfg, .{ .data = decoded.data, .width = decoded.width, .height = decoded.height, .format = .rgb8 });
    defer prepared.deinit();
    return encodePreparedUnifiedBatch(cb, allocator, store, cfg, &.{prepared});
}

fn encodePreparedUnifiedBatch(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, prepared: []const PreparedImage) !EncodedImage {
    const result = try encodePreparedUnifiedBatchResident(cb, allocator, store, cfg, prepared);
    defer cb.free(result.embeddings);
    return .{ .embeddings = try cb.toFloat32(result.embeddings, allocator), .tokens = result.tokens };
}

fn encodePreparedUnifiedBatchResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, prepared: []const PreparedImage) !ResidentImage {
    const batch = prepared.len;
    const geometry = prepared[0].geometry;
    const stride = geometry.tokenCount() * cfg.patch_size * cfg.patch_size * 3;
    const patches = try allocator.alloc(f32, batch * stride);
    defer allocator.free(patches);
    for (prepared, 0..) |item, b| {
        if (!std.meta.eql(geometry, item.geometry)) return error.IncompatibleImageBatch;
        const row = try extractDirectImagePatches(allocator, item.pixels, cfg, geometry);
        defer allocator.free(row);
        @memcpy(patches[b * stride ..][0..stride], row);
    }
    try applyLayerNormFromTensors(allocator, store, patches, batch * geometry.tokenCount(), cfg.patch_size * cfg.patch_size * 3, "v.patch_norm.1", 1e-5);

    const patch_dim = cfg.patch_size * cfg.patch_size * 3;
    const patch_shape = [_]i32{ @intCast(batch * geometry.tokenCount()), @intCast(patch_dim) };
    const patch_ct = try deviceResidentFromFloat32(cb, patches, &patch_shape);
    defer cb.free(patch_ct);
    return encodeUnifiedPatchesResident(cb, allocator, store, cfg, patch_ct, geometry, batch);
}

// Input has already passed patch_norm.1; ownership remains with the caller.
fn encodeUnifiedPatchesResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, patch_ct: CT, geometry: Geometry, batch: usize) !ResidentImage {
    const patch_dim = cfg.patch_size * cfg.patch_size * 3;
    const patch_w = try projectorLinearWeightCt(cb, allocator, store, "v.patch_embd.weight", patch_dim, cfg.vision_hidden);
    const patch_projected = try cb.linearNoBias(patch_ct, patch_w, batch * geometry.tokenCount(), patch_dim, cfg.vision_hidden);
    defer cb.free(patch_projected);

    const biased = try addVisionBiasTensor(cb, store, patch_projected, "v.patch_embd.bias", batch * geometry.tokenCount(), cfg.vision_hidden);
    defer cb.free(biased);
    const normed_patch = try layerNormVisionTensor(cb, allocator, store, biased, batch * geometry.tokenCount(), cfg.vision_hidden, "v.patch_norm.2");
    defer cb.free(normed_patch);
    const positioned = try addPositionEmbeddingsBatchTensor(cb, allocator, store, cfg, normed_patch, geometry, batch);
    defer cb.free(positioned);
    const hidden_ct = try layerNormVisionTensor(cb, allocator, store, positioned, batch * geometry.tokenCount(), cfg.vision_hidden, "v.patch_norm.3");
    defer cb.free(hidden_ct);
    const normed = try rmsNormNoScaleCt(cb, allocator, hidden_ct, batch * geometry.tokenCount(), cfg.vision_hidden, cfg.layer_norm_eps);
    defer cb.free(normed);
    const projection_w = try projectorLinearWeightCt(cb, allocator, store, "mm.input_projection.weight", cfg.vision_hidden, cfg.text_hidden);
    const projected = try cb.linearNoBias(normed, projection_w, batch * geometry.tokenCount(), cfg.vision_hidden, cfg.text_hidden);
    errdefer cb.free(projected);

    return .{
        .embeddings = projected,
        .tokens = geometry.tokenCount(),
    };
}

fn extractDirectImagePatches(
    allocator: std.mem.Allocator,
    pixel_values: []const f32,
    cfg: Config,
    geometry: Geometry,
) ![]f32 {
    const patch_dim = cfg.patch_size * cfg.patch_size * 3;
    const token_count = geometry.tokenCount();
    if (pixel_values.len != 3 * geometry.height * geometry.width) return error.InvalidPatchEmbeddingShape;
    if (geometry.grid_x != geometry.pooled_x or geometry.grid_y != geometry.pooled_y) return error.InvalidPatchEmbeddingShape;

    const out = try allocator.alloc(f32, token_count * patch_dim);
    for (0..geometry.grid_y) |grid_y| {
        for (0..geometry.grid_x) |grid_x| {
            const token = grid_y * geometry.grid_x + grid_x;
            const dst_base = token * patch_dim;
            var dst: usize = dst_base;
            for (0..3) |channel| {
                for (0..cfg.patch_size) |py| {
                    const src_y = grid_y * cfg.patch_size + py;
                    const src_row = channel * geometry.height * geometry.width + src_y * geometry.width;
                    const src_x = grid_x * cfg.patch_size;
                    @memcpy(out[dst..][0..cfg.patch_size], pixel_values[src_row + src_x ..][0..cfg.patch_size]);
                    dst += cfg.patch_size;
                }
            }
        }
    }
    return out;
}

fn applyLayerNormFromTensors(
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    data: []f32,
    rows: usize,
    dim: usize,
    prefix: []const u8,
    eps: f32,
) !void {
    const weight_name = try std.fmt.allocPrint(allocator, "{s}.weight", .{prefix});
    defer allocator.free(weight_name);
    const bias_name = try std.fmt.allocPrint(allocator, "{s}.bias", .{prefix});
    defer allocator.free(bias_name);
    var weight = try store.tensorF32(weight_name);
    defer weight.deinit();
    var bias = try store.tensorF32(bias_name);
    defer bias.deinit();
    try layerNormRowsInPlace(data, rows, dim, weight.data, bias.data, eps);
}

fn layerNormRowsInPlace(
    data: []f32,
    rows: usize,
    dim: usize,
    weight: []const f32,
    bias: []const f32,
    eps: f32,
) !void {
    if (data.len != rows * dim or weight.len != dim or bias.len != dim) return error.InvalidTensorShape;
    for (0..rows) |row| {
        const base = row * dim;
        var mean: f32 = 0.0;
        for (0..dim) |i| mean += data[base + i];
        mean /= @floatFromInt(dim);
        var variance: f32 = 0.0;
        for (0..dim) |i| {
            const delta = data[base + i] - mean;
            variance += delta * delta;
        }
        variance /= @floatFromInt(dim);
        const inv_std = 1.0 / @sqrt(variance + eps);
        for (0..dim) |i| {
            data[base + i] = (data[base + i] - mean) * inv_std * weight[i] + bias[i];
        }
    }
}

fn parseConfig(file: *const gguf_format.File) !Config {
    const view = gguf_metadata.View.init(file);
    const arch = view.getString("general.architecture") orelse return error.InvalidGgufProjector;
    if (!std.mem.eql(u8, arch, "clip")) return error.InvalidGgufProjector;
    const projector_type = view.getString("clip.vision.projector_type") orelse return error.InvalidGgufProjector;
    if (!projector_format_mod.isGemma4ImageProjectorType(projector_type)) return error.UnsupportedGgufProjector;
    const block_count: usize = @intCast(view.getU64("clip.vision.block_count") orelse return error.InvalidGgufProjector);
    const direct_unified = std.mem.eql(u8, projector_type, "gemma4uv") and block_count == 0;
    const projection_scale_factor = std.math.cast(
        usize,
        view.getU64("clip.vision.projector_scale_factor") orelse default_spatial_merge_size,
    ) orelse return error.InvalidGgufProjector;
    const metadata_patch_size = std.math.cast(
        usize,
        view.getU64("clip.vision.patch_size") orelse return error.InvalidGgufProjector,
    ) orelse return error.InvalidGgufProjector;
    if (metadata_patch_size == 0 or (direct_unified and projection_scale_factor == 0)) {
        return error.InvalidGgufProjector;
    }
    const patch_size = if (direct_unified)
        std.math.mul(usize, metadata_patch_size, projection_scale_factor) catch
            return error.InvalidGgufProjector
    else
        metadata_patch_size;
    const patch_area = std.math.mul(usize, patch_size, patch_size) catch
        return error.InvalidGgufProjector;
    const patch_input = std.math.mul(usize, patch_area, 3) catch
        return error.InvalidGgufProjector;
    if (patch_input > std.math.maxInt(i32)) return error.InvalidGgufProjector;
    const vision_hidden = std.math.cast(
        usize,
        view.getU64("clip.vision.embedding_length") orelse return error.InvalidGgufProjector,
    ) orelse return error.InvalidGgufProjector;
    const spatial_merge_size: usize = if (direct_unified) 1 else default_spatial_merge_size;
    const position_embeddings_per_axis = std.math.cast(
        usize,
        projector_format_mod.gemma4PositionEmbeddingCapacity(
            file,
            @intCast(vision_hidden),
        ) catch return error.InvalidGgufProjector,
    ) orelse return error.InvalidGgufProjector;
    if (position_embeddings_per_axis < spatial_merge_size) {
        return error.InvalidGgufProjector;
    }

    var image_mean = [3]f32{ 0.0, 0.0, 0.0 };
    var image_std = [3]f32{ 1.0, 1.0, 1.0 };
    if (metadataF32Triple(view, "clip.vision.image_mean")) |mean| {
        if (metadataF32Triple(view, "clip.vision.image_std")) |std_dev| {
            image_mean = mean;
            image_std = std_dev;
        }
    }

    return .{
        .text_hidden = @intCast(view.getU64("clip.vision.projection_dim") orelse return error.InvalidGgufProjector),
        .vision_hidden = vision_hidden,
        .intermediate_size = @intCast(view.getU64("clip.vision.feed_forward_length") orelse return error.InvalidGgufProjector),
        .block_count = block_count,
        .head_count = @intCast(view.getU64("clip.vision.attention.head_count") orelse return error.InvalidGgufProjector),
        .direct_unified = direct_unified,
        .image_size = @intCast(view.getU64("clip.vision.image_size") orelse return error.InvalidGgufProjector),
        .patch_size = patch_size,
        .layer_norm_eps = view.getF32("clip.vision.attention.layer_norm_epsilon") orelse 1e-6,
        .image_mean = image_mean,
        .image_std = image_std,
        .spatial_merge_size = spatial_merge_size,
        .position_embeddings_per_axis = position_embeddings_per_axis,
    };
}

/// Per-request tensors shared by every conformer block: the relative
/// position embeddings (input to each block's `attn_k_rel` projection) and
/// the frame validity mask as a 0/1 float row for the device attention kernel.
const AudioLayerInputs = struct {
    allocator: std.mem.Allocator,
    valid_mask: []const bool,
    segments: []const usize = &.{},
    relative_keys: []const CT = &.{},
    relative_key_start: usize = 0,
    rel_in: CT,
    valid_ct: CT,
    segment_starts: ?CT = null,
    segment_valid: ?CT = null,
    /// `[output_hidden]` ones for the final no-scale RMS norm.
    ones: CT,
    /// Per-block query scales (applying softplus only to original HF weights), host
    /// copies for the reference path and device tensors for the kernel.
    scales_host: [][]f32,
    scales: []CT,
    scales_cached: bool = false,

    fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, cfg: AudioConfig, valid_mask: []const bool, per_dim_scales: []const []const f32) !AudioLayerInputs {
        return initInternal(cb, allocator, null, cfg, valid_mask, &.{}, per_dim_scales);
    }

    fn initCached(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, valid_mask: []const bool, segments: []const usize) !AudioLayerInputs {
        return initInternal(cb, allocator, store, cfg, valid_mask, segments, &.{});
    }

    fn inputConstantKey(buffer: []u8, cfg: AudioConfig, identity: u64, kind: AudioCacheRecipe.Constant, layer: usize) ![]const u8 {
        const recipe = audioCacheConfig(cfg);
        if (identity == 0) return recipe.towerKey(buffer, kind, layer);
        return std.fmt.bufPrint(buffer, "projector.weight.{d}:audio-input:{s}:{d}:{d}:{d}:{d}:{d}", .{ identity, @tagName(kind), layer, cfg.audio_hidden, cfg.output_hidden, cfg.head_count, cfg.attention_context_left });
    }

    fn initInternal(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: ?*ProjectorWeights, declared_cfg: AudioConfig, valid_mask: []const bool, segments: []const usize, per_dim_scales: []const []const f32) !AudioLayerInputs {
        const cfg = try audioConfigForBackend(cb, declared_cfg);
        if (store == null and per_dim_scales.len != cfg.block_count) return error.InvalidTensorShape;
        const projector_identity = if (store) |weights| identity: {
            if (comptime @import("build_options").enable_cuda) {
                if (weights.gguf != null and weights.owner != null and cb.isDirect(.cuda) and ProjectorAudioParameters.Cuda.projectorAudioPolicy(cb) != null) {
                    const compute: *ProjectorAudioParameters.Cuda = @ptrCast(@alignCast(cb.ptr));
                    if (compute.projector_audio_prepared) break :identity weights.owner.?.cache_identity;
                }
                // A store whose projector weights are CUDA model constants
                // keeps these tables beside them, so a request does not
                // compute and upload them again (a planned forward replays
                // over them as it does over its weights).
                if (weights.gguf != null and weights.owner != null and cb.isDirect(.cuda) and (cudaProjectorResidency(cb) or cudaNativePlanSelected(cb)))
                    break :identity weights.owner.?.cache_identity;
            }
            break :identity @as(u64, 0);
        } else @as(u64, 0);
        const cached = if (store) |weights| weights.gguf == null or projector_identity != 0 else false;
        var key_buf: [192]u8 = undefined;
        const rel_key = try inputConstantKey(&key_buf, cfg, projector_identity, .relative, 0);
        const rel_in = if (cached) (try cb.modelConstant(rel_key, null)) orelse try prepareAudioRelative(cb, allocator, cfg, rel_key) else try prepareAudioRelative(cb, allocator, cfg, null);
        errdefer cb.free(rel_in);

        // Independent CUDA source attention receives clip spans and plain
        // validity. Only the combined segmented kernel reads a tagged mask.
        const mask = try bindMasks(cb, allocator, valid_mask, segments, cb.kind() != .cuda);
        errdefer {
            cb.free(mask.valid);
            if (mask.starts) |tensor| cb.free(tensor);
            if (mask.tags) |tensor| cb.free(tensor);
        }

        const ones_key = try inputConstantKey(&key_buf, cfg, projector_identity, .ones, 0);
        const ones = if (cached) (try cb.modelConstant(ones_key, null)) orelse try prepareAudioOnes(cb, allocator, cfg, ones_key) else try prepareAudioOnes(cb, allocator, cfg, null);
        errdefer cb.free(ones);

        const head_dim = cfg.headDim();
        var scales_host = std.ArrayListUnmanaged([]f32).empty;
        errdefer {
            for (scales_host.items) |item| allocator.free(item);
            scales_host.deinit(allocator);
        }
        var scales = std.ArrayListUnmanaged(CT).empty;
        errdefer {
            for (scales.items) |item| cb.free(item);
            scales.deinit(allocator);
        }
        var scales_cached = cached;
        for (0..cfg.block_count) |layer| {
            const key = try inputConstantKey(&key_buf, cfg, projector_identity, .query_scale, layer);
            var hit = if (cached) try cb.modelConstant(key, null) else null;
            errdefer if (hit) |tensor| cb.free(tensor);
            const host = if (hit != null) try allocator.alloc(f32, 0) else blk: {
                var loaded: ?ProjectorF32 = null;
                defer if (loaded) |*tensor| tensor.deinit();
                const per_dim = if (store) |weights| dims: {
                    var name_buf: [128]u8 = undefined;
                    const name = try std.fmt.bufPrint(&name_buf, "a.blk.{d}.per_dim_scale.weight", .{layer});
                    loaded = try weights.tensorF32(name);
                    break :dims loaded.?.data;
                } else per_dim_scales[layer];
                if (per_dim.len != head_dim) return error.InvalidTensorShape;
                // Source softplus is an actual BF16 CUDA node. Upload the
                // original BF16 parameter values, without precombining q_scale
                // or substituting host libm for the eager device operation.
                if (cfg.source_scalar_storage == .bf16) break :blk try allocator.dupe(f32, per_dim);
                break :blk try audioQueryDimScales(allocator, head_dim, per_dim, if (store) |weights| weights.gguf != null else false);
            };
            {
                errdefer allocator.free(host);
                try scales_host.append(allocator, host);
            }
            const ct = hit orelse blk: {
                const raw = try deviceResidentFromFloat32(cb, host, &.{@intCast(head_dim)});
                const source = if (cfg.source_scalar_storage == .bf16) source: {
                    defer cb.free(raw);
                    break :source (try cb.tryBf16SourceOperation(&.{ .softplus = .{ .input = raw } })) orelse return error.SourceArithmeticUnavailable;
                } else raw;
                errdefer cb.free(source);
                if (cached) if (try cb.modelConstant(key, source)) |snapshot| {
                    cb.free(source);
                    break :blk snapshot;
                };
                scales_cached = false;
                break :blk source;
            };
            hit = null;
            {
                errdefer cb.free(ct);
                if (cfg.source_scalar_storage == .bf16 and host.len != 0) {
                    // Preserve truthful host-reference metadata too; only this
                    // tiny cold table is copied, never a numerical activation.
                    const published = try cb.toFloat32(ct, allocator);
                    allocator.free(scales_host.items[scales_host.items.len - 1]);
                    scales_host.items[scales_host.items.len - 1] = published;
                }
                try scales.append(allocator, ct);
            }
        }
        const scales_host_slice = try scales_host.toOwnedSlice(allocator);
        errdefer {
            for (scales_host_slice) |item| allocator.free(item);
            allocator.free(scales_host_slice);
        }
        const scales_slice = try scales.toOwnedSlice(allocator);
        return .{
            .allocator = allocator,
            .valid_mask = valid_mask,
            .segments = segments,
            .rel_in = rel_in,
            .valid_ct = mask.valid,
            .segment_starts = mask.starts,
            .segment_valid = mask.tags,
            .ones = ones,
            .scales_host = scales_host_slice,
            .scales = scales_slice,
            .scales_cached = scales_cached,
        };
    }

    const MaskBindings = struct { valid: CT, starts: ?CT = null, tags: ?CT = null };

    fn bindMasks(cb: *const ComputeBackend, allocator: std.mem.Allocator, valid_mask: []const bool, segments: []const usize, include_tags: bool) !MaskBindings {
        const grouped = segments.len != 0 and (cb.kind() == .metal or cb.kind() == .cuda);
        const rows = valid_mask.len;
        if (grouped) {
            if (rows > 16777216) return error.InvalidTensorShape;
            audio_schedule.GroupedRows.validatePartition(segments, rows) catch return error.InvalidTensorShape;
        }
        const planes = try allocator.alloc(f32, if (grouped) rows * @as(usize, if (include_tags) 3 else 2) else rows);
        defer allocator.free(planes);
        const valid = planes[0..rows];
        for (valid, valid_mask) |*value, flag| value.* = if (flag) 1 else 0;
        if (!grouped) return .{ .valid = try deviceResidentFromFloat32(cb, valid, &.{@intCast(rows)}) };
        const starts = planes[rows .. 2 * rows];
        const tags = planes[2 * rows ..];
        var offset: usize = 0;
        for (segments) |span| {
            for (offset..offset + span) |row| {
                starts[row] = @floatFromInt(offset);
                if (include_tags) tags[row] = @as(f32, @floatFromInt(offset + 1)) * (2 * valid[row] - 1);
            }
            offset += span;
        }
        // These planes have one invocation lifetime and retain the same
        // upload, while individual kernels keep their original vector ABI.
        if (cb.kind() == .cuda) {
            const shape = [_]i64{@intCast(planes.len)};
            const bank = try deviceResidentFromFloat32(cb, planes, &.{@intCast(planes.len)});
            defer cb.free(bank);
            const valid_ct = try cb.primSlice(bank, &.{0}, &.{@intCast(rows)}, &.{1}, &shape);
            errdefer cb.free(valid_ct);
            const starts_ct = try cb.primSlice(bank, &.{@intCast(rows)}, &.{@intCast(2 * rows)}, &.{1}, &shape);
            errdefer cb.free(starts_ct);
            const tags_ct = if (include_tags) try cb.primSlice(bank, &.{@intCast(2 * rows)}, &shape, &.{1}, &shape) else null;
            return .{ .valid = valid_ct, .starts = starts_ct, .tags = tags_ct };
        }
        const bank = try deviceResidentFromFloat32(cb, planes, &.{ @intCast(planes.len), 1 });
        defer cb.free(bank);
        const valid_ct = try segmentVector(cb, allocator, bank, 0, rows);
        errdefer cb.free(valid_ct);
        const starts_ct = try segmentVector(cb, allocator, bank, rows, rows);
        errdefer cb.free(starts_ct);
        return .{ .valid = valid_ct, .starts = starts_ct, .tags = if (include_tags) try segmentVector(cb, allocator, bank, 2 * rows, rows) else null };
    }

    fn segmentVector(cb: *const ComputeBackend, allocator: std.mem.Allocator, bank: CT, offset: usize, rows: usize) !CT {
        const view = try cb.sliceRows2D(allocator, bank, offset, rows, 1);
        defer cb.free(view);
        return cb.primReshape(view, &.{@intCast(rows)});
    }

    pub fn deinit(self: *AudioLayerInputs, cb: *const ComputeBackend) void {
        cb.free(self.rel_in);
        cb.free(self.valid_ct);
        if (self.segment_starts) |tensor| cb.free(tensor);
        if (self.segment_valid) |tensor| cb.free(tensor);
        cb.free(self.ones);
        for (self.scales_host) |item| self.allocator.free(item);
        self.allocator.free(self.scales_host);
        for (self.scales) |item| cb.free(item);
        self.allocator.free(self.scales);
    }
};

/// Cache publication returns a distinct owned handle. Failure or admission
/// denial leaves the request's completed value usable and independently owned.
fn publishAudioConstant(cb: *const ComputeBackend, key: []const u8, source: CT, enabled: bool) !CT {
    errdefer cb.free(source);
    if (enabled) if (try cb.modelConstant(key, source)) |snapshot| {
        cb.free(source);
        return snapshot;
    };
    return source;
}
// Original Gemma4AudioRelPositionalEncoding CPU constructor, H=1024;
// F32 inv_timescales raw SHA256 3971875ed95eaa171aa7837656a09fccae91846abc599d9fd083be0ada949874.
// Actual original BF16 model buffer is this table narrowed to BF16:
// raw1024B SHA e92ecf6c10424d9c802fe22c18233bb0c113bafa6cf097bad0de1797d8470ba0.
// The source device node narrows frequency AND position product before sin/cos.
const audio_source_inverse_timescales: [512]f32 = @bitCast([_]u32{
    0x3f800000, 0x3f7b6d5a, 0x3f76ef9d, 0x3f72866a, 0x3f6e3162, 0x3f69f02a, 0x3f65c266, 0x3f61a7be,
    0x3f5d9fdb, 0x3f59aa67, 0x3f55c70d, 0x3f51f57a, 0x3f4e355e, 0x3f4a8668, 0x3f46e84b, 0x3f435ab8,
    0x3f3fdd64, 0x3f3c7006, 0x3f391254, 0x3f35c406, 0x3f3284d6, 0x3f2f547f, 0x3f2c32bd, 0x3f291f4e,
    0x3f2619ef, 0x3f232260, 0x3f203864, 0x3f1d5bba, 0x3f1a8c26, 0x3f17c96d, 0x3f151354, 0x3f1269a1,
    0x3f0fcc1c, 0x3f0d3a8b, 0x3f0ab4ba, 0x3f083a72, 0x3f05cb7f, 0x3f0367ac, 0x3f010ec7, 0x3efd813b,
    0x3ef8f9fe, 0x3ef48775, 0x3ef02943, 0x3eebdf0b, 0x3ee7a870, 0x3ee3851a, 0x3edf74b0, 0x3edb76dc,
    0x3ed78b48, 0x3ed3b1a2, 0x3ecfe997, 0x3ecc32d6, 0x3ec88d12, 0x3ec4f7fb, 0x3ec17346, 0x3ebdfea8,
    0x3eba99d6, 0x3eb7448a, 0x3eb3fe7b, 0x3eb0c766, 0x3ead9f03, 0x3eaa8513, 0x3ea7794f, 0x3ea47b7b,
    0x3ea18b53, 0x3e9ea89b, 0x3e9bd316, 0x3e990a86, 0x3e964eb1, 0x3e939f5b, 0x3e90fc4d, 0x3e8e654e,
    0x3e8bda27, 0x3e895aa1, 0x3e86e688, 0x3e847da6, 0x3e821fca, 0x3e7f9980, 0x3e7b08b0, 0x3e768cbf,
    0x3e722550, 0x3e6dd204, 0x3e69927f, 0x3e656668, 0x3e614d65, 0x3e5d4720, 0x3e595340, 0x3e557176,
    0x3e51a16a, 0x3e4de2cf, 0x3e4a3552, 0x3e4698a8, 0x3e430c80, 0x3e3f9094, 0x3e3c2494, 0x3e38c83c,
    0x3e357b40, 0x3e323d5c, 0x3e2f0e4c, 0x3e2bedcb, 0x3e28db97, 0x3e25d76e, 0x3e22e110, 0x3e1ff83d,
    0x3e1d1cb9, 0x3e1a4e46, 0x3e178ca8, 0x3e14d7a4, 0x3e122f03, 0x3e0f9289, 0x3e0d0200, 0x3e0a7d31,
    0x3e0803e7, 0x3e0595ec, 0x3e033310, 0x3e00db1b, 0x3dfd1bba, 0x3df8964c, 0x3df4258f, 0x3defc91c,
    0x3deb809a, 0x3de74baf, 0x3de32a04, 0x3ddf1b3a, 0x3ddb1efe, 0x3dd734fb, 0x3dd35ce2, 0x3dcf9659,
    0x3dcbe114, 0x3dc83cc5, 0x3dc4a91c, 0x3dc125d2, 0x3dbdb296, 0x3dba4f1f, 0x3db6fb28, 0x3db3b66c,
    0x3db0809e, 0x3dad5980, 0x3daa40cc, 0x3da73643, 0x3da439a0, 0x3da14aa5, 0x3d9e6914, 0x3d9b94b3,
    0x3d98cd40, 0x3d961282, 0x3d936440, 0x3d90c240, 0x3d8e2c4c, 0x3d8ba228, 0x3d8923a2, 0x3d86b084,
    0x3d84489b, 0x3d81ebb1, 0x3d7f332a, 0x3d7aa42c, 0x3d762a0a, 0x3d71c45d, 0x3d6d72cc, 0x3d6934fa,
    0x3d650a91, 0x3d60f331, 0x3d5cee87, 0x3d58fc3d, 0x3d551bfe, 0x3d514d7c, 0x3d4d9060, 0x3d49e45c,
    0x3d464922, 0x3d42be6a, 0x3d3f43e0, 0x3d3bd940, 0x3d387e3e, 0x3d353298, 0x3d31f600, 0x3d2ec836,
    0x3d2ba8f4, 0x3d2897fa, 0x3d259508, 0x3d229fd9, 0x3d1fb830, 0x3d1cddd0, 0x3d1a107e, 0x3d174ffa,
    0x3d149c0c, 0x3d11f47a, 0x3d0f590e, 0x3d0cc98b, 0x3d0a45be, 0x3d07cd71, 0x3d056072, 0x3d02fe88,
    0x3d00a783, 0x3cfcb663, 0x3cf832c5, 0x3cf3c3ce, 0x3cef691b, 0x3ceb2250, 0x3ce6ef14, 0x3ce2cf10,
    0x3cdec1e5, 0x3cdac742, 0x3cd6ded0, 0x3cd30841, 0x3ccf433c, 0x3ccb8f73, 0x3cc7ec99, 0x3cc45a62,
    0x3cc0d87d, 0x3cbd66a2, 0x3cba0487, 0x3cb6b1e5, 0x3cb36e78, 0x3cb039f4, 0x3cad1418, 0x3ca9fca1,
    0x3ca6f350, 0x3ca3f7df, 0x3ca10a11, 0x3c9e29a8, 0x3c9b5669, 0x3c989012, 0x3c95d66c, 0x3c93293f,
    0x3c90884a, 0x3c8df35f, 0x3c8b6a3e, 0x3c88ecba, 0x3c867a98, 0x3c8413a2, 0x3c81b7ac, 0x3c7ecd00,
    0x3c7a3fd1, 0x3c75c77a, 0x3c71638c, 0x3c6d13ba, 0x3c68d79e, 0x3c64aed9, 0x3c609920, 0x3c5c9616,
    0x3c58a55c, 0x3c54c6ae, 0x3c50f9ac, 0x3c4d3e12, 0x3c49938a, 0x3c45f9bf, 0x3c427071, 0x3c3ef74a,
    0x3c3b8e0a, 0x3c383463, 0x3c34ea08, 0x3c31aec0, 0x3c2e823e, 0x3c2b643a, 0x3c28547c, 0x3c2552ba,
    0x3c225ebc, 0x3c1f7840, 0x3c1c9f02, 0x3c19d2cf, 0x3c171363, 0x3c14608c, 0x3c11ba0c, 0x3c0f1fa7,
    0x3c0c912d, 0x3c0a0e64, 0x3c079712, 0x3c052b0b, 0x3c02ca13, 0x3c007400, 0x3bfc5139, 0x3bf7cf65,
    0x3bf36235, 0x3bef093c, 0x3beac42b, 0x3be692a1, 0x3be2743d, 0x3bde68b5, 0x3bda6fad, 0x3bd688c9,
    0x3bd2b3c3, 0x3bcef03c, 0x3bcb3df2, 0x3bc79c90, 0x3bc40bc1, 0x3bc08b46, 0x3bbd1ad0, 0x3bb9ba0c,
    0x3bb668c2, 0x3bb3269d, 0x3baff364, 0x3baccece, 0x3ba9b891, 0x3ba6b078, 0x3ba3b636, 0x3ba0c997,
    0x3b9dea57, 0x3b9b1834, 0x3b9852fd, 0x3b959a71, 0x3b92ee51, 0x3b904e6e, 0x3b8dba87, 0x3b8b326e,
    0x3b88b5e9, 0x3b8644be, 0x3b83dec3, 0x3b8183bb, 0x3b7e66f8, 0x3b79dba3, 0x3b75650e, 0x3b7102ea,
    0x3b6cb4d1, 0x3b687a61, 0x3b64534d, 0x3b603f30, 0x3b5c3dc0, 0x3b584ea2, 0x3b54717a, 0x3b50a604,
    0x3b4cebe8, 0x3b4942d1, 0x3b45aa7d, 0x3b422294, 0x3b3eaad6, 0x3b3b42f4, 0x3b37ea9f, 0x3b34a19c,
    0x3b316798, 0x3b2e3c5c, 0x3b2b1f9d, 0x3b281114, 0x3b25108b, 0x3b221dbc, 0x3b1f3864, 0x3b1c604f,
    0x3b199536, 0x3b16d6e8, 0x3b142526, 0x3b117fb1, 0x3b0ee65b, 0x3b0c58e3, 0x3b09d71b, 0x3b0760ca,
    0x3b04f5b7, 0x3b0295b8, 0x3b004094, 0x3afbec2f, 0x3af76c31, 0x3af300bf, 0x3aeea98b, 0x3aea6630,
    0x3ae6364c, 0x3ae21995, 0x3ade0fa5, 0x3ada1834, 0x3ad632e7, 0x3ad25f63, 0x3ace9d65, 0x3acaec96,
    0x3ac74ca1, 0x3ac3bd46, 0x3ac03e2c, 0x3abccf15, 0x3ab96fb2, 0x3ab61fb6, 0x3ab2dee5, 0x3aafacf4,
    0x3aac899b, 0x3aa974a0, 0x3aa66db8, 0x3aa374ac, 0x3aa08939, 0x3a9dab1a, 0x3a9ada1e, 0x3a9815fe,
    0x3a955e88, 0x3a92b37f, 0x3a9014a5, 0x3a8d81ca, 0x3a8afab5, 0x3a887f2a, 0x3a860efe, 0x3a83a9f4,
    0x3a814fe2, 0x3a7e0120, 0x3a797795, 0x3a7502d2, 0x3a70a267, 0x3a6c5608, 0x3a681d50, 0x3a63f7df,
    0x3a5fe56b, 0x3a5be596, 0x3a57f804, 0x3a541c6e, 0x3a505277, 0x3a4c99d9, 0x3a48f240, 0x3a455b56,
    0x3a41d4dd, 0x3a3e5e7c, 0x3a3af7f7, 0x3a37a0ff, 0x3a345946, 0x3a312093, 0x3a2df69c, 0x3a2adb16,
    0x3a27cdcc, 0x3a24ce72, 0x3a21dcd1, 0x3a1ef8a7, 0x3a1c21b0, 0x3a1957bb, 0x3a169a86, 0x3a13e9d3,
    0x3a114572, 0x3a0ead22, 0x3a0c20b4, 0x3a099fed, 0x3a072a94, 0x3a04c07d, 0x3a02616d, 0x3a000d39,
    0x39fb8755, 0x39f7091c, 0x39f29f77, 0x39ee4a00, 0x39ea0852, 0x39e5da23, 0x39e1bf0b, 0x39ddb6c0,
    0x39d9c0e6, 0x39d5dd20, 0x39d20b2c, 0x39ce4aa8, 0x39ca9b54, 0x39c6fcd8, 0x39c36ee4, 0x39bff136,
    0x39bc8380, 0x39b92570, 0x39b5d6ce, 0x39b29744, 0x39af669b, 0x39ac4483, 0x39a930ca, 0x39a62b18,
    0x39a33338, 0x39a048f4, 0x399d6bfc, 0x399a9c1b, 0x3997d917, 0x399522bc, 0x399278c0, 0x398fdaf2,
    0x398d4924, 0x398ac30e, 0x39884882, 0x3985d954, 0x3983753f, 0x39811c19, 0x397d9b71, 0x397913b7,
    0x3974a0b5, 0x3970420b, 0x396bf76b, 0x3967c05d, 0x39639c95, 0x395f8bc9, 0x395b8d87, 0x3957a188,
    0x3953c784, 0x394fff11, 0x394c47ea, 0x3948a1ce, 0x39450c54, 0x3941873e, 0x393e124d, 0x393aad1e,
    0x39375776, 0x3934110e, 0x3930d9ab, 0x392db0f2, 0x392a96ab, 0x39278a9f, 0x39248c78, 0x39219c00,
    0x391eb903, 0x391be32f, 0x39191a53, 0x39165e3c, 0x3913ae9c, 0x39110b46, 0x390e7400, 0x390be89b,
    0x390968d0, 0x3906f474, 0x39048b58, 0x39022d3b, 0x38ffb3e3, 0x38fb22a4, 0x38f6a638, 0x38f23e4f,
    0x38edea9c, 0x38e9aaa2, 0x38e57e18, 0x38e164a5, 0x38dd5dfe, 0x38d969b2, 0x38d5877c, 0x38d1b716,
});

fn prepareAudioRelative(cb: *const ComputeBackend, allocator: std.mem.Allocator, cfg: AudioConfig, key: ?[]const u8) !CT {
    if (cfg.source_scalar_storage == .bf16) {
        if (cfg.audio_hidden != 1024 or cfg.attention_chunk_size != 12 or cfg.attention_context_left != 13 or cfg.attention_context_right != 0) return error.UnsupportedSourceFrequencySchedule;
        const frequencies = try deviceResidentFromFloat32(cb, &audio_source_inverse_timescales, &.{512});
        defer cb.free(frequencies);
        const source = (try cb.tryBf16SourceOperation(&.{ .sinusoidal = .{
            .frequencies = frequencies,
            .positions = cfg.attention_context_left,
            .components = audio_source_inverse_timescales.len,
            .reverse = true,
            .frequency_storage = .bf16,
        } })) orelse return error.SourceArithmeticUnavailable;
        return publishAudioConstant(cb, key orelse "", source, key != null);
    }
    const host = try audioRelativePositionEmbeddings(allocator, cfg);
    defer allocator.free(host);
    const source = try deviceResidentFromFloat32(cb, host, &.{ @intCast(cfg.attention_context_left), @intCast(cfg.audio_hidden) });
    return publishAudioConstant(cb, key orelse "", source, key != null);
}
fn prepareAudioOnes(cb: *const ComputeBackend, allocator: std.mem.Allocator, cfg: AudioConfig, key: ?[]const u8) !CT {
    const host = try allocator.alloc(f32, cfg.output_hidden);
    defer allocator.free(host);
    @memset(host, 1);
    const source = try deviceResidentFromFloat32(cb, host, &.{@intCast(cfg.output_hidden)});
    return publishAudioConstant(cb, key orelse "", source, key != null);
}

/// A small host tensor pushed to the device now rather than by its first
/// consumer, so nothing uploads inside the encoder frame.
fn deviceResidentFromFloat32(cb: *const ComputeBackend, data: []const f32, shape: []const i32) !CT {
    const host = try cb.fromFloat32Shape(data, shape);
    return cb.ensureDeviceResidentOwned(host);
}

/// Per-stage accounting for one clip, printed with
/// ANTFLY_GEMMA4_AUDIO_METAL_PROFILE=1. Each mark flushes the open frame so
/// the elapsed time attributes to the ops since the previous mark; it
/// serializes the encoder and is for diagnosis only.
const AudioProfile = struct {
    const Bucket = enum { features, subsample, ffn, norms, attn_proj, attn_kernel, attn_out, lconv, tail, readback };
    cb: *const ComputeBackend,
    last_ns: u64 = 0,
    totals: [std.enums.values(Bucket).len]u64 = @as([std.enums.values(Bucket).len]u64, @splat(0)),

    fn start(self: *AudioProfile) void {
        self.last_ns = platform.time.monotonicNs();
    }

    fn mark(self: *AudioProfile, bucket: Bucket) void {
        if (self.cb.decoderRuntimeHasActiveFrame()) self.cb.decoderRuntimeFlushActiveFrame() catch {};
        const now = platform.time.monotonicNs();
        self.totals[@backingInt(bucket)] += now -| self.last_ns;
        self.last_ns = now;
    }

    fn finish(self: *const AudioProfile, rows: usize) void {
        std.debug.print("gemma4_audio_metal rows={d}", .{rows});
        inline for (std.enums.values(Bucket)) |bucket| {
            std.debug.print(" {s}={d}us", .{ @tagName(bucket), self.totals[@backingInt(bucket)] / std.time.ns_per_us });
        }
        std.debug.print("\n", .{});
    }
};

threadlocal var active_audio_profile: ?*AudioProfile = null;

fn audioProfileMark(bucket: AudioProfile.Bucket) void {
    if (active_audio_profile) |profile| profile.mark(bucket);
}

fn gemma4AudioMetalProfileEnabled() bool {
    return platform.env.getenvBool("ANTFLY_GEMMA4_AUDIO_METAL_PROFILE");
}

fn gemma4AudioEncoderFrameEnabled() bool {
    if (@import("builtin").target.cpu.arch.isWasm()) return false;
    return !platform.env.getenvBool("ANTFLY_GEMMA4_AUDIO_DISABLE_ENCODER_FRAME");
}

const grouped_audio_block = @import("../execution/grouped_audio_block.zig");

const GroupedAudioDeclaration = struct {
    const Scope = @import("../execution/stream_workspace.zig");
    const Event = Scope.Plan.Declaration;
    pub const Value = struct { slot: ?u15 = null, mirror: ?u15 = null, width: usize };

    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    query: *const fn (*anyopaque, grouped_audio_block.Physical) anyerror!?usize,
    projector: ?*ProjectorAudioParameters = null,
    recipe: AudioCacheRecipe,
    segments: []const usize,
    rows: usize,
    events: std.ArrayList(Event) = .empty,
    next: usize = 0,
    layer: usize = 0,

    fn addSlot(self: *GroupedAudioDeclaration, event: Event) !u15 {
        if (self.next == Scope.Plan.slot_capacity) return error.UnsupportedGroupedAudioWorkspace;
        // Reserve both events now so releasing a live value cannot fail.
        try self.events.ensureTotalCapacity(self.allocator, 2 * (self.next + 1));
        const slot: u15 = @intCast(self.next);
        self.next += 1;
        self.events.appendAssumeCapacity(event);
        return slot;
    }

    fn allocate(self: *GroupedAudioDeclaration, width: usize, scratch_bytes: usize) !Value {
        const bytes = try std.math.mul(usize, try std.math.mul(usize, self.rows, width), @sizeOf(f32));
        if (bytes > Scope.limit or scratch_bytes > Scope.limit) return error.UnsupportedGroupedAudioWorkspace;
        const slot = try self.addSlot(.{ .allocate = bytes });
        if (scratch_bytes != 0) {
            const temporary = try self.addSlot(.{ .allocate_scratch = scratch_bytes });
            self.events.appendAssumeCapacity(.{ .release = temporary });
        }
        return .{ .slot = slot, .width = width };
    }

    fn scratch(self: *GroupedAudioDeclaration, physical: grouped_audio_block.Physical) !usize {
        return (try self.query(self.cb.ptr, physical)) orelse error.UnsupportedGroupedAudioWorkspace;
    }

    pub fn release(self: *GroupedAudioDeclaration, value: Value) void {
        if (value.mirror) |slot| self.events.appendAssumeCapacity(.{ .release = slot });
        if (value.slot) |slot| self.events.appendAssumeCapacity(.{ .release = slot });
    }

    pub fn norm(self: *GroupedAudioDeclaration, kind: grouped_audio_block.Norm, second: bool, _: Value) !Value {
        var buffer: [128]u8 = undefined;
        const logical = try groupedNormName(&buffer, self.layer, kind, second);
        var resolved: [256]u8 = undefined;
        const name = try hf_weights.resolve(&resolved, logical);
        const width = self.recipe.hidden;
        return self.allocate(width, try self.scratch(.{ .norm = .{
            .name = name,
            .rows = self.rows,
            .width = width,
            .segments = if (kind == .convolution_post) self.segments else &.{},
        } }));
    }

    fn projectionScratch(self: *GroupedAudioDeclaration, logical: []const u8, geometry: AudioProjectionGeometry, column_major: bool, activation_mirror: bool) !usize {
        var name_buffer: [128]u8 = undefined;
        const logical_weight = try fmt(&name_buffer, "{s}.weight", .{logical});
        var resolved: [256]u8 = undefined;
        if (comptime @import("build_options").enable_cuda) {
            if (self.projector) |projector| {
                const borrowed = (try projector.existing(logical_weight)) orelse try projectorLinearWeightCt(self.cb, self.allocator, projector.store, logical_weight, geometry.width, geometry.columns);
                const weight = try projector.bind(logical_weight, borrowed);
                return (try projector.compute.projectorAudioLinearScratch(weight, self.rows, geometry.width, geometry.columns, activation_mirror)) orelse error.UnsupportedGroupedAudioWorkspace;
            }
        }
        const name = try hf_weights.resolve(&resolved, logical_weight);
        return self.scratch(.{ .linear = .{ .name = name, .rows = self.rows, .width = geometry.width, .columns = geometry.columns, .source_bf16 = self.recipe.source_bf16, .column_major = column_major } });
    }

    pub fn linear(self: *GroupedAudioDeclaration, kind: grouped_audio_block.Projection, second: bool, _: Value) !Value {
        var buffer: [128]u8 = undefined;
        const logical = try groupedProjectionName(&buffer, self.layer, kind, second);
        if (try loadResidentScalarClampSpec(self.cb, logical) == .unsupported) return error.UnsupportedGroupedAudioWorkspace;
        const geometry = groupedProjectionGeometry(self.recipe.hidden, self.recipe.intermediate, kind);
        return self.allocate(geometry.columns, try self.projectionScratch(logical, geometry, kind == .convolution_out, false));
    }

    pub fn unary(self: *GroupedAudioDeclaration, kind: grouped_audio_block.Unary, input: Value) !Value {
        return self.allocate(if (kind == .glu) self.recipe.hidden else input.width, 0);
    }

    pub fn add(self: *GroupedAudioDeclaration, lhs: Value, _: Value) !Value {
        return self.allocate(lhs.width, 0);
    }

    pub fn relativeKey(_: *GroupedAudioDeclaration) !void {}

    pub fn releaseRelativeKey(_: *GroupedAudioDeclaration, _: void) void {}

    pub fn attention(self: *GroupedAudioDeclaration, _: Value, _: Value, _: Value, _: void) !Value {
        const recipe = self.recipe;
        return self.allocate(recipe.hidden, try self.scratch(.{ .attention = .{
            .rows = self.rows,
            .heads = recipe.heads,
            .head_dim = recipe.hidden / recipe.heads,
            .chunk = recipe.chunk,
            .context = try audio_schedule.attentionContextRows(recipe.chunk, recipe.context_left, recipe.context_right),
            .left = recipe.context_left,
            .segments = self.segments,
        } }));
    }

    fn compile(cb: *const ComputeBackend, a: std.mem.Allocator, recipe: AudioCacheRecipe) !?audio_schedule.WorkspaceDeclaration {
        if (!recipe.depthwise_cached or !recipe.allowsCudaAudioGraph()) return null;
        // F32 declarations describe split Q/K/V, separate clipping, SiLU,
        // RMS and residual outputs. A provider with another epilogue can
        // learn its own recipe without changing the numerical program.
        if (!recipe.source_bf16 and
            (cb.vtable.clampSilu != null or cb.vtable.rmsNormClamped != null or cb.vtable.rmsNormResidual != null or
                cb.vtable.regions.audio_attention.packedLocalRelative != null or (recipe.count == 1 and cb.vtable.clippedLinear != null))) return null;
        const query = cb.vtable.regions.audio_execution.workspaceBytes orelse return null;
        if (try query(cb.ptr, .{ .admit = .{ .source_bf16 = recipe.source_bf16 } }) == null) return null;
        if (cb.vtable.regions.audio_execution.workspaceChoice) |lookup| switch (try lookup(cb.ptr, recipe)) {
            .compile => {},
            .observe => return null,
            .declared => |cached| return cached,
        };
        if (!recipe.source_bf16 and try query(cb.ptr, .{ .f32_plan = recipe }) == null) return null;
        const grouping = try recipe.groupedRows();
        const segments = grouping.spans[0..recipe.count];
        const rows = grouping.total;
        var self: GroupedAudioDeclaration = .{ .cb = cb, .allocator = a, .query = query, .recipe = recipe, .rows = rows, .segments = segments };
        return try self.compileLayers();
    }

    fn compileLayers(self: *GroupedAudioDeclaration) !audio_schedule.WorkspaceDeclaration {
        const a = self.allocator;
        const cb = self.cb;
        const recipe = self.recipe;
        defer self.events.deinit(a);
        var state: Value = .{ .width = recipe.hidden };
        for (0..recipe.blocks) |layer| {
            try cb.checkExecutionControl();
            self.layer = layer;
            const next = if (recipe.source_bf16)
                try grouped_audio_block.run(self, state)
            else run: {
                var f32_plan = F32AudioDeclaration{ .plan = self };
                break :run try grouped_audio_block.run(&f32_plan, state);
            };
            self.release(state);
            state = next;
        }
        // The last normalization publishes only its F32 plane.
        if (state.mirror) |slot| self.events.appendAssumeCapacity(.{ .release = slot });
        return audio_schedule.WorkspaceDeclaration.init(try self.events.toOwnedSlice(a), state.slot.?);
    }
};

const F32AudioDeclaration = struct {
    pub const Value = GroupedAudioDeclaration.Value;
    plan: *GroupedAudioDeclaration,

    pub fn release(self: *F32AudioDeclaration, value: Value) void {
        self.plan.release(value);
    }

    fn make(self: *F32AudioDeclaration, width: usize) !Value {
        return self.plan.allocate(width, 0);
    }

    fn normalizeStage(self: *F32AudioDeclaration, kind: grouped_audio_block.Norm, second: bool) !Value {
        var logical: [128]u8 = undefined;
        var resolved: [256]u8 = undefined;
        const norm_name = try groupedNormName(&logical, self.plan.layer, audioNormWeightKind(kind, self.plan.projector != null), second);
        const width = self.plan.recipe.hidden;
        const bytes = if (self.plan.projector) |projector| physical: {
            if (comptime !@import("build_options").enable_cuda) unreachable;
            const borrowed = (try projector.existing(norm_name)) orelse try projectorVectorWeightCt(self.plan.cb, self.plan.allocator, projector.store, norm_name, width);
            const weight = try projector.bind(norm_name, borrowed);
            break :physical (try projector.compute.projectorAudioNormMirror(weight, width)) orelse return error.UnsupportedGroupedAudioWorkspace;
        } else try self.plan.scratch(.{ .f32_norm = .{ .name = try hf_weights.resolve(&resolved, norm_name), .rows = self.plan.rows, .width = width } });
        var result = try self.make(width);
        if (bytes != 0) result.mirror = try self.plan.addSlot(.{ .allocate = bytes });
        return result;
    }

    fn bounds(self: *F32AudioDeclaration, kind: grouped_audio_block.Projection, second: bool) !ClampSpec {
        var logical: [128]u8 = undefined;
        const prefix = try groupedProjectionName(&logical, self.plan.layer, kind, second);
        if (self.plan.projector) |projector| return (try projector.store.owner.?.clampSpec(prefix)) orelse error.UnsupportedGroupedAudioWorkspace;
        return switch (try loadResidentScalarClampSpec(self.plan.cb, prefix)) {
            .spec => |spec| spec,
            .unsupported => error.UnsupportedGroupedAudioWorkspace,
        };
    }

    pub fn linear(self: *F32AudioDeclaration, kind: grouped_audio_block.Projection, second: bool, input: Value) !Value {
        const recipe = self.plan.recipe;
        const spec = try self.bounds(kind, second);
        const geometry = groupedProjectionGeometry(recipe.hidden, recipe.intermediate, kind);
        var logical: [128]u8 = undefined;
        const prefix = try groupedProjectionName(&logical, self.plan.layer, kind, second);
        const scratch_bytes = try self.plan.projectionScratch(prefix, geometry, false, input.mirror != null and !spec.clipsInput());
        if (kind == .ffn_up and self.plan.projector != null) {
            // GGUF applies SiLU after the clipped projection has returned.
            const up = up: {
                const clipped = if (spec.clipsInput()) try self.make(input.width) else null;
                defer if (clipped) |value| self.release(value);
                const projected = try self.plan.allocate(geometry.columns, scratch_bytes);
                if (!spec.clipsOutput()) break :up projected;
                const bounded = try self.make(projected.width);
                self.release(projected);
                break :up bounded;
            };
            defer self.release(up);
            return self.make(up.width);
        }
        const clipped_input = if (spec.clipsInput()) try self.make(input.width) else null;
        defer if (clipped_input) |value| self.release(value);
        const projected = try self.plan.allocate(geometry.columns, scratch_bytes);
        if (kind == .ffn_up) {
            const clamped = if (spec.clipsOutput()) try self.make(projected.width) else null;
            defer if (clamped) |value| self.release(value);
            const activated = try self.make(projected.width);
            self.release(projected);
            return activated;
        }
        if (!spec.clipsOutput()) return projected;
        const clamped = try self.make(projected.width);
        self.release(projected);
        return clamped;
    }

    pub fn normalize(self: *F32AudioDeclaration, kind: grouped_audio_block.Norm, _: Value) !Value {
        return self.normalizeStage(kind, false);
    }

    fn packedQkv(self: *F32AudioDeclaration, width: usize) ![3]Value {
        const kinds = [_]grouped_audio_block.Projection{ .query, .key, .value };
        const first = try self.bounds(.query, false);
        const clipped_input = if (first.clipsInput()) try self.make(width) else null;
        defer if (clipped_input) |value| self.release(value);
        const packed_rows = try self.make(3 * width);
        defer self.release(packed_rows);
        var specs: [3]ClampSpec = undefined;
        for (kinds, &specs) |kind, *spec| spec.* = try self.bounds(kind, false);
        return grouped_audio_block.splitPackedQkv(self, packed_rows, width, specs);
    }

    pub fn sliceQkv(self: *F32AudioDeclaration, _: Value, width: usize) ![3]Value {
        return .{ try self.make(width), try self.make(width), try self.make(width) };
    }

    pub fn clampQkv(self: *F32AudioDeclaration, _: Value, width: usize, _: ClampSpec) !Value {
        return self.make(width);
    }

    pub fn relativeKey(_: *F32AudioDeclaration) !void {}

    pub fn releaseRelativeKey(_: *F32AudioDeclaration, _: void) void {}

    pub fn attention(self: *F32AudioDeclaration, _: Value, _: Value, _: Value, _: void) !Value {
        return self.make(self.plan.recipe.hidden);
    }

    pub fn packedAttention(self: *F32AudioDeclaration, _: Value, _: void) !?Value {
        if (self.plan.recipe.packed_layers & (@as(u16, 1) << @intCast(self.plan.layer)) == 0) return null;
        const values = try self.packedQkv(self.plan.recipe.hidden);
        defer self.release(values[0]);
        defer self.release(values[1]);
        defer self.release(values[2]);
        return try self.make(self.plan.recipe.hidden);
    }

    pub fn attentionResidual(self: *F32AudioDeclaration, input: Value, _: Value) !Value {
        const normed = try self.normalizeStage(.attention_post, false);
        defer self.release(normed);
        return self.make(input.width);
    }

    pub fn norm(self: *F32AudioDeclaration, kind: grouped_audio_block.Norm, second: bool, _: Value) !Value {
        return self.normalizeStage(kind, second);
    }

    pub const normalizeBounded = norm;

    pub fn unary(self: *F32AudioDeclaration, kind: grouped_audio_block.Unary, input: Value) !Value {
        return self.plan.unary(kind, input);
    }

    pub fn add(self: *F32AudioDeclaration, lhs: Value, rhs: Value) !Value {
        return self.plan.add(lhs, rhs);
    }
};

fn audioNormWeightKind(kind: grouped_audio_block.Norm, gguf: bool) grouped_audio_block.Norm {
    if (!gguf) return kind;
    return switch (kind) {
        .convolution_pre => .convolution_post,
        .convolution_post => .convolution_pre,
        else => kind,
    };
}

fn groupedNormName(buffer: *[128]u8, layer: usize, kind: grouped_audio_block.Norm, second: bool) ![]const u8 {
    const stem: []const u8 = switch (kind) {
        .ffn_pre => "ffn_norm",
        .ffn_post => "ffn_post_norm",
        .attention_pre => "attn_pre_norm",
        .attention_post => "attn_post_norm",
        .convolution_pre => "norm_conv",
        .convolution_post => "conv_norm",
        .output => "ln2",
    };
    return fmt(buffer, "a.blk.{d}.{s}{s}.weight", .{ layer, stem, if (second) "_1" else "" });
}

fn groupedProjectionName(buffer: *[128]u8, layer: usize, kind: grouped_audio_block.Projection, second: bool) ![]const u8 {
    const stem: []const u8 = switch (kind) {
        .ffn_up => "ffn_up",
        .ffn_down => "ffn_down",
        .query => "attn_q",
        .key => "attn_k",
        .value => "attn_v",
        .attention_out => "attn_out",
        .convolution_in => "conv_pw1",
        .convolution_out => "conv_pw2",
    };
    return fmt(buffer, "a.blk.{d}.{s}{s}", .{ layer, stem, if (second) "_1" else "" });
}

const AudioProjectionGeometry = struct { width: usize, columns: usize };

fn groupedProjectionGeometry(hidden: usize, intermediate: usize, kind: grouped_audio_block.Projection) AudioProjectionGeometry {
    const width = if (kind == .ffn_down) intermediate else hidden;
    const columns = switch (kind) {
        .ffn_up => intermediate,
        .convolution_in => hidden * 2,
        else => hidden,
    };
    return .{ .width = width, .columns = columns };
}

const GroupedAudioBlock = struct {
    pub const Value = CT;
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: AudioConfig,
    inputs: *const AudioLayerInputs,
    layer: usize,

    pub fn release(self: *const GroupedAudioBlock, value: CT) void {
        self.cb.free(value);
    }

    pub fn norm(self: *const GroupedAudioBlock, kind: grouped_audio_block.Norm, second: bool, input: CT) !CT {
        return self.normWithBound(kind, second, input, false);
    }

    fn normWithBound(self: *const GroupedAudioBlock, kind: grouped_audio_block.Norm, second: bool, input: CT, apply_bound: bool) !CT {
        var buffer: [128]u8 = undefined;
        const weight_kind = audioNormWeightKind(kind, self.store.gguf != null);
        const name = try groupedNormName(&buffer, self.layer, weight_kind, second);
        const width = self.cfg.audio_hidden;
        const rows = self.inputs.valid_mask.len;
        const weight = try projectorVectorWeightCt(self.cb, self.allocator, self.store, name, width);
        const source = if (apply_bound) try audioSourceGradientBounded(self.cb, self.cfg, input) else input;
        defer if (source != input) self.cb.free(source);
        if (kind == .convolution_post)
            return audioSourceChannelRms(self.cb, self.allocator, self.cfg, source, weight, rows, width, self.inputs.segments);
        return audioSourceRms(self.cb, self.cfg, source, weight, rows, width, .contiguous, rows);
    }

    pub fn linear(self: *const GroupedAudioBlock, kind: grouped_audio_block.Projection, second: bool, input: CT) !CT {
        var buffer: [128]u8 = undefined;
        const name = try groupedProjectionName(&buffer, self.layer, kind, second);
        const geometry = groupedProjectionGeometry(self.cfg.audio_hidden, self.cfg.intermediate_size, kind);
        return audioSourceLinear(self.cb, self.allocator, self.store, self.cfg, input, name, self.inputs.segments, self.inputs.valid_mask.len, geometry.width, geometry.columns, if (kind == .convolution_out) .column_major else .row_major, kind == .ffn_up, false);
    }

    pub fn unary(self: *const GroupedAudioBlock, kind: grouped_audio_block.Unary, input: CT) !CT {
        const rows = self.inputs.valid_mask.len;
        const width = self.cfg.audio_hidden;
        var buffer: [128]u8 = undefined;
        const result = switch (kind) {
            .bound => return audioSourceGradientBounded(self.cb, self.cfg, input),
            .scale_residual => try scaleRows(self.cb, self.allocator, input, rows, width, self.cfg.residual_weight),
            .silu => try self.cb.silu(input),
            .glu => try applyGlu(self.cb, self.allocator, input, rows, width),
            .depthwise => try depthwiseCausalConvSegments(self.cb, self.allocator, self.store, input, rows, width, self.cfg.conv_kernel_size, self.inputs.segments, self.inputs.segment_starts, try fmt(&buffer, "a.blk.{d}.conv_dw.weight", .{self.layer})),
        };
        return audioSourceRoundOwned(self.cb, self.cfg, result);
    }

    pub fn add(self: *const GroupedAudioBlock, lhs: CT, rhs: CT) !CT {
        return audioSourceRoundOwned(self.cb, self.cfg, try self.cb.add(lhs, rhs));
    }

    pub fn relativeKey(self: *const GroupedAudioBlock) !CT {
        if (self.inputs.relative_keys.len != 0)
            return self.inputs.relative_keys[self.layer - self.inputs.relative_key_start];
        return (try audioRelativeKey(self.cb, self.allocator, self.store, self.cfg, self.inputs.rel_in, self.layer, false)).?;
    }

    pub fn releaseRelativeKey(self: *const GroupedAudioBlock, relative: CT) void {
        if (self.inputs.relative_keys.len == 0) self.cb.free(relative);
    }

    pub fn attention(self: *const GroupedAudioBlock, q: CT, k: CT, v: CT, relative: CT) !CT {
        return audioLocalAttention(self.cb, self.allocator, self.cfg, q, k, v, relative, self.layer, self.inputs);
    }
};

fn runAudioLayers(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, hidden: CT, inputs: *AudioLayerInputs, start: usize, end: usize) !CT {
    const shared_block = cfg.source_scalar_storage == .bf16 and (inputs.relative_keys.len != 0 or
        (cb.kind() == .cuda and store.huggingface and store.gguf == null and inputs.segments.len > 1 and
            std.meta.eql(audioHostOps(), AudioHostOps{}) and platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null));
    var state = hidden;
    var owned = false;
    errdefer if (owned) cb.free(state);
    for (start..end) |layer| {
        try cb.checkExecutionControl();
        const next = if (shared_block)
            try grouped_audio_block.run(&GroupedAudioBlock{ .cb = cb, .allocator = a, .store = store, .cfg = cfg, .inputs = inputs, .layer = layer }, state)
        else
            try grouped_audio_block.run(&AudioLayer{ .cb = cb, .allocator = a, .store = store, .cfg = cfg, .inputs = inputs, .layer = layer }, state);
        if (owned) cb.free(state);
        state = next;
        owned = true;
    }
    return state;
}
/// Weight handles in ProjectorWeights normally expire with the request. Before
/// recording the full tower, replace each transient handle with its model-owned
/// snapshot, or keep the original alias when its allocation is already retained.
const ProjectorAudioParameters = struct {
    const Cuda = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
    store: *ProjectorWeights,
    compute: *Cuda,
    signature: std.hash.Wyhash,
    policy: u64,

    fn snapshotKey(self: *const ProjectorAudioParameters, buffer: []u8, name: []const u8) ![]const u8 {
        return std.fmt.bufPrint(buffer, "projector.weight.{d}:audio:{x}:{s}", .{ self.store.owner.?.cache_identity, self.policy, name });
    }

    fn existing(self: *ProjectorAudioParameters, name: []const u8) !?CT {
        if (self.store.entries.get(name)) |value| return value;
        var key_storage: [256]u8 = undefined;
        const key = try self.snapshotKey(&key_storage, name);
        const value = (try self.store.cb.modelConstant(key, null)) orelse return null;
        errdefer self.store.cb.free(value);
        const owned_name = try self.store.allocator.dupe(u8, name);
        errdefer self.store.allocator.free(owned_name);
        try self.store.entries.putNoClobber(self.store.allocator, owned_name, value);
        return value;
    }

    fn bind(self: *ProjectorAudioParameters, name: []const u8, borrowed: CT) !CT {
        if (!Cuda.projectorAudioSnapshotSupported(borrowed)) return error.UnsupportedGroupedAudioWorkspace;
        var value = borrowed;
        if (self.compute.projectorAudioParameter(value) == null) {
            var key_storage: [256]u8 = undefined;
            const key = try self.snapshotKey(&key_storage, name);
            const retained = (try self.store.cb.modelConstant(key, null)) orelse
                (try self.store.cb.modelConstant(key, borrowed)) orelse return error.UnsupportedGroupedAudioWorkspace;
            errdefer self.store.cb.free(retained);
            if (self.compute.projectorAudioParameter(retained) == null) return error.UnsupportedGroupedAudioWorkspace;
            const slot = self.store.entries.getPtr(name) orelse return error.InvalidTensorShape;
            std.debug.assert(slot.* == borrowed);
            slot.* = retained;
            self.store.cb.free(borrowed);
            value = retained;
        }
        std.hash.autoHash(&self.signature, self.compute.projectorAudioParameter(value).?);
        return value;
    }
};

fn tryProjectorAudioExecution(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, hidden: CT, inputs: *AudioLayerInputs, frames: usize) !?CT {
    if (comptime !@import("build_options").enable_cuda) return null;
    const Cuda = ProjectorAudioParameters.Cuda;
    const policy = Cuda.projectorAudioPolicy(cb) orelse return null;
    const owner = store.owner orelse return null;
    if (owner.cache_identity == 0 or cfg.direct_unified or cfg.source_scalar_storage != .full_f32 or
        cfg.block_count != 12 or cfg.audio_hidden != 1024 or cfg.intermediate_size != 4096 or cfg.head_count != 8 or
        (cfg.text_hidden != 1536 and cfg.text_hidden != 2560) or cfg.attention_context_right != 0 or inputs.segments.len != 0 or
        inputs.scales.len != cfg.block_count or !std.meta.eql(audioHostOps(), AudioHostOps{}) or
        platform.env.getenv("ANTFLY_GEMMA4_AUDIO_CAPTURE_STAGES") != null or platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") != null or
        cb.vtable.clippedLinear != null or cb.vtable.clampSilu != null or !cb.supportsAudioExecution()) return null;
    var recipe = audioCacheConfig(cfg);
    recipe.frames[0] = frames;
    recipe.count = 1;
    recipe.graph_allowed = true;
    recipe.host_ops_empty = true;
    if (try recipe.rows() != inputs.valid_mask.len) return null;

    var parameters = ProjectorAudioParameters{ .store = store, .compute = @ptrCast(@alignCast(cb.ptr)), .policy = policy, .signature = std.hash.Wyhash.init(policy) };
    std.hash.autoHash(&parameters.signature, owner.cache_identity);
    std.hash.autoHash(&parameters.signature, cfg.output_hidden);
    var model = parameters.signature;
    std.hash.autoHash(&model, .{ recipe.key(&.{}, 0, cfg.block_count), inputs.valid_mask.len });
    recipe.projector_model = model.final();
    var values: [2 + audio_schedule.ExecutionInputs.scale_count]CT = undefined;
    values[0] = hidden;
    values[1] = inputs.valid_ct;
    @memcpy(values[2..], inputs.scales);
    if (try parameters.compute.projectorAudioReplay(recipe, &values)) |hit| {
        const Replay = struct {
            fn noCallback(_: *anyopaque, _: []const CT) !CT {
                return error.AudioPlanChanged;
            }
        };
        var fast = recipe;
        fast.replay_only = true;
        fast.projector_signature = hit.signature;
        fast.workspace = .{ .fingerprint = hit.fingerprint, .events = &.{}, .published_slot = 0 };
        if (try cb.audioExecutionWithArenaFunding(fast.key(&.{}, 0, cfg.block_count), &values, store, Replay.noCallback, false, .{ .recipe = &fast, .segments = &.{}, .rows = inputs.valid_mask.len })) |output| return output;
    }
    var relatives: [audio_schedule.ExecutionInputs.scale_count]CT = undefined;
    var count: usize = 0;
    defer for (relatives[0..count]) |value| cb.free(value);
    for (0..cfg.block_count) |layer| {
        try cb.checkExecutionControl();
        var buffer: [128]u8 = undefined;
        const name = try AudioCacheRecipe.depthwiseWeightName(&buffer, layer);
        const depthwise = (try parameters.existing(name)) orelse try depthwiseConvWeightCt(cb, a, store, name, cfg.conv_kernel_size, cfg.audio_hidden);
        _ = parameters.bind(name, depthwise) catch |err| switch (err) {
            error.UnsupportedGroupedAudioWorkspace => return null,
            else => return err,
        };
        var key_storage: [256]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_storage, "projector.weight.{d}:audio-relative:{x}:{d}:{d}", .{ owner.cache_identity, policy, cfg.attention_context_left, layer });
        relatives[count] = (try cb.modelConstant(key, null)) orelse prepare: {
            const source = (try audioRelativeKey(cb, a, store, cfg, inputs.rel_in, layer, false)).?;
            defer cb.free(source);
            break :prepare (try cb.modelConstant(key, source)) orelse return null;
        };
        count += 1;
        std.hash.autoHash(&parameters.signature, parameters.compute.projectorAudioParameter(relatives[layer]) orelse return null);
    }
    var declaration = GroupedAudioDeclaration{ .cb = cb, .allocator = a, .query = cb.vtable.regions.audio_execution.workspaceBytes orelse return null, .recipe = recipe, .rows = inputs.valid_mask.len, .segments = &.{}, .projector = &parameters };
    const workspace = declaration.compileLayers() catch |err| switch (err) {
        error.UnsupportedGroupedAudioWorkspace => return null,
        else => return err,
    };
    defer a.free(workspace.events);
    recipe.workspace = workspace;
    recipe.projector_signature = parameters.signature.final();
    if (recipe.projector_signature == 0) return null;
    const Run = struct {
        cb: *const ComputeBackend,
        a: std.mem.Allocator,
        store: *ProjectorWeights,
        cfg: AudioConfig,
        layer_inputs: AudioLayerInputs,
        fn call(raw: *anyopaque, bindings: []const CT) !CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var actual = self.layer_inputs;
            actual.valid_ct = bindings[1];
            var scales: [audio_schedule.ExecutionInputs.scale_count]CT = undefined;
            @memcpy(&scales, bindings[2..]);
            actual.scales = &scales;
            return runAudioLayers(self.cb, self.a, self.store, self.cfg, bindings[0], &actual, 0, self.cfg.block_count);
        }
    };
    var run = Run{ .cb = cb, .a = a, .store = store, .cfg = cfg, .layer_inputs = inputs.* };
    run.layer_inputs.relative_keys = &relatives;
    return cb.audioExecutionWithArenaFunding(recipe.key(&.{}, 0, cfg.block_count), &values, &run, Run.call, false, .{ .recipe = &recipe, .segments = &.{}, .rows = inputs.valid_mask.len });
}

fn tryAudioExecutionRange(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, hidden: CT, inputs: *AudioLayerInputs, start: usize, end: usize, defer_arena: bool, admitted_recipe: ?*const AudioCacheRecipe) !?CT {
    if (!audioExecutionEligible(cb, store, cfg, inputs)) return null;
    if (cb.kind() == .cuda and inputs.segments.len == 0 and admitted_recipe == null) return null;
    const local_recipe = audioCacheConfig(cfg);
    const key = local_recipe.key(inputs.segments, start, end);
    const recipe = if (admitted_recipe) |candidate| recipe: {
        if (!(try candidate.matchesCudaDispatch(key, inputs.segments, inputs.valid_mask.len, start, end))) return null;
        break :recipe candidate;
    } else &local_recipe;
    var relative_keys: [audio_schedule.ExecutionInputs.scale_count]CT = undefined;
    var relative_count: usize = 0;
    defer for (relative_keys[0..relative_count]) |ct| cb.free(ct);
    if (cb.kind() == .cuda) {
        const query = cb.vtable.regions.audio_execution.workspaceBytes orelse return null;
        if (try query(cb.ptr, .{ .admit = .{ .source_bf16 = recipe.source_bf16 } }) == null) return null;
        // Both allocation policies execute the same block using prepared
        // constants. An unfunded constant may still leave the eager path in
        // charge before any arena dispatch.
        for (start..end) |layer| {
            try cb.checkExecutionControl();
            relative_keys[relative_count] = (try audioRelativeKey(cb, a, store, cfg, inputs.rel_in, layer, true)) orelse return null;
            relative_count += 1;
            if (recipe.source_bf16 or recipe.workspace != null) {
                var name: [128]u8 = undefined;
                _ = try depthwiseConvWeightCt(cb, a, store, try AudioCacheRecipe.depthwiseWeightName(&name, layer), cfg.conv_kernel_size, cfg.audio_hidden);
            }
        }
    }
    const Run = struct {
        cb: *const ComputeBackend,
        a: std.mem.Allocator,
        store: *ProjectorWeights,
        cfg: AudioConfig,
        inputs: *AudioLayerInputs,
        relative_keys: []const CT,
        start: usize,
        end: usize,
        fn call(raw: *anyopaque, values: []const CT) !CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var layer_inputs = self.inputs.*;
            layer_inputs.relative_keys = self.relative_keys;
            layer_inputs.relative_key_start = self.start;
            const Input = audio_schedule.ExecutionInputs;
            if (self.relative_keys.len == 0) layer_inputs.rel_in = values[Input.relative];
            layer_inputs.segment_valid = if (self.inputs.segment_valid != null and values.len > Input.segment_valid) values[Input.segment_valid] else null;
            layer_inputs.valid_ct = values[audio_schedule.ExecutionInputs.valid];
            layer_inputs.segment_starts = if (self.inputs.segment_starts != null) values[audio_schedule.ExecutionInputs.segment_start] else null;
            var scales: [audio_schedule.ExecutionInputs.scale_count]CT = undefined;
            if (self.relative_keys.len == 0) {
                @memcpy(&scales, values[Input.scales..Input.relative]);
                layer_inputs.scales = &scales;
            }
            return runAudioLayers(self.cb, self.a, self.store, self.cfg, values[audio_schedule.ExecutionInputs.hidden], &layer_inputs, self.start, self.end);
        }
    };
    var run = Run{ .cb = cb, .a = a, .store = store, .cfg = cfg, .inputs = inputs, .relative_keys = relative_keys[0..relative_count], .start = start, .end = end };
    const values = audioExecutionInputs(hidden, inputs);
    const input_count = if (cb.kind() == .cuda) audio_schedule.ExecutionInputs.cudaCount(@max(inputs.segments.len, 1)) else values.len;
    return cb.audioExecutionWithArenaFunding(key, values[0..input_count], &run, Run.call, defer_arena, .{ .recipe = recipe, .segments = inputs.segments, .rows = inputs.valid_mask.len });
}

fn audioExecutionEligible(cb: *const ComputeBackend, store: *const ProjectorWeights, cfg: AudioConfig, inputs: *const AudioLayerInputs) bool {
    switch (cb.kind()) {
        .cuda => if (!audio_schedule.supportsCudaAudioGraph(@max(inputs.segments.len, 1), cfg.attention_context_right) or
            !inputs.scales_cached or (inputs.segments.len != 0 and inputs.segment_starts == null)) return false,
        .metal => {},
        else => return false,
    }
    return cb.supportsAudioExecution() and store.huggingface and std.meta.eql(audioHostOps(), AudioHostOps{}) and
        cfg.block_count == 12 and inputs.scales.len == 12 and platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null;
}

fn audioExecutionInputs(hidden: CT, inputs: *const AudioLayerInputs) [audio_schedule.ExecutionInputs.count]CT {
    var values: [audio_schedule.ExecutionInputs.count]CT = undefined;
    values[audio_schedule.ExecutionInputs.hidden] = hidden;
    values[audio_schedule.ExecutionInputs.relative] = inputs.rel_in;
    values[audio_schedule.ExecutionInputs.valid] = inputs.valid_ct;
    values[audio_schedule.ExecutionInputs.segment_start] = inputs.segment_starts orelse inputs.valid_ct;
    values[audio_schedule.ExecutionInputs.segment_valid] = inputs.segment_valid orelse inputs.valid_ct;
    @memcpy(values[audio_schedule.ExecutionInputs.scales..audio_schedule.ExecutionInputs.relative], inputs.scales);
    return values;
}
const AudioLayer = struct {
    pub const Value = CT;
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: AudioConfig,
    inputs: *const AudioLayerInputs,
    layer: usize,

    pub fn release(self: *const AudioLayer, value: CT) void {
        self.cb.free(value);
    }

    pub fn projectFfnUp(self: *const AudioLayer, input: CT, second: bool) !CT {
        const cb = self.cb;
        const cfg = self.cfg;
        const store = self.store;
        const allocator = self.allocator;
        const rows = self.inputs.valid_mask.len;
        var buffer: [128]u8 = undefined;
        const norm_w = try projectorVectorWeightCt(cb, allocator, store, try groupedNormName(&buffer, self.layer, .ffn_pre, second), cfg.audio_hidden);
        const up_name = try groupedProjectionName(&buffer, self.layer, .ffn_up, second);
        const partition = if (usesPartitionedF32Audio(cb, store, cfg)) self.inputs.segments else &.{};
        const preparation: AudioFfnPreparation = normalize: {
            const input_bounded = try audioSourceGradientBounded(cb, cfg, input);
            defer if (input_bounded != input) cb.free(input_bounded);
            break :normalize if (cfg.source_scalar_storage == .bf16)
                .{ .normed = try audioSourceRms(cb, cfg, input_bounded, norm_w, rows, cfg.audio_hidden, .contiguous, rows) }
            else
                try audioFfnPreparation(cb, allocator, store, input, norm_w, up_name, rows, cfg.audio_hidden, cfg.layer_norm_eps);
        };
        const normed = preparation.normed;
        defer cb.free(normed);
        return if (cfg.source_scalar_storage == .bf16)
            try audioSourceLinear(cb, allocator, store, cfg, normed, up_name, self.inputs.segments, rows, cfg.audio_hidden, cfg.intermediate_size, .row_major, true, false)
        else if (preparation.spec) |spec| fused: {
            const name = try std.fmt.allocPrint(allocator, "{s}.weight", .{up_name});
            defer allocator.free(name);
            break :fused try linearNoBiasScalarClipped(cb, allocator, store, normed, name, spec, rows, cfg.audio_hidden, cfg.intermediate_size, true, partition);
        } else if (store.gguf == null)
            try linearNoBiasMaybeClippedInternal(cb, allocator, store, normed, up_name, rows, cfg.audio_hidden, cfg.intermediate_size, true, partition)
        else blk: {
            const up = try audioSourceLinear(cb, allocator, store, cfg, normed, up_name, self.inputs.segments, rows, cfg.audio_hidden, cfg.intermediate_size, .row_major, false, false);
            defer cb.free(up);
            break :blk try cb.silu(up);
        };
    }

    pub fn finishFfnNorm(self: *const AudioLayer, input: CT, down: CT, second: bool) !grouped_audio_block.FfnPost(CT) {
        var buffer: [128]u8 = undefined;
        const name = try groupedNormName(&buffer, self.layer, .ffn_post, second);
        const weight = try projectorVectorWeightCt(self.cb, self.allocator, self.store, name, self.cfg.audio_hidden);
        if (self.cfg.source_scalar_storage == .full_f32 and self.store.gguf == null and !audioHostOps().scale) {
            if (try self.cb.rmsNormResidual(down, weight, input, self.cfg.audio_hidden, self.cfg.layer_norm_eps, self.cfg.residual_weight, 1)) |fused|
                return .{ .fused = fused };
        }
        return .{ .normalized = try self.boundedRms(down, weight) };
    }

    pub fn afterFeedForward(self: *const AudioLayer, result: CT, second: bool) !void {
        if (@import("builtin").is_test and self.layer == 0) {
            try embeddingGemma2StageTensor(self.cb, self.allocator, if (second) "audio_0_feed_forward2" else "audio_0_feed_forward1", result);
        }
        audioProfileMark(.ffn);
    }

    fn boundedRms(self: *const AudioLayer, input: CT, weight: CT) !CT {
        const bounded = try audioSourceGradientBounded(self.cb, self.cfg, input);
        defer if (bounded != input) self.cb.free(bounded);
        const rows = self.inputs.valid_mask.len;
        return audioSourceRms(self.cb, self.cfg, bounded, weight, rows, self.cfg.audio_hidden, .contiguous, rows);
    }

    pub fn normalize(self: *const AudioLayer, kind: grouped_audio_block.Norm, input: CT) !CT {
        var buffer: [128]u8 = undefined;
        const weight = try projectorVectorWeightCt(self.cb, self.allocator, self.store, try groupedNormName(&buffer, self.layer, kind, false), self.cfg.audio_hidden);
        const result = try self.boundedRms(input, weight);
        audioProfileMark(.norms);
        return result;
    }

    pub fn relativeKey(self: *const AudioLayer) !CT {
        return self.operations().relativeKey();
    }

    pub fn releaseRelativeKey(self: *const AudioLayer, relative: CT) void {
        self.operations().releaseRelativeKey(relative);
    }

    pub fn attention(self: *const AudioLayer, q: CT, k: CT, v: CT, relative: CT) !CT {
        audioProfileMark(.attn_proj);
        return self.operations().attention(q, k, v, relative);
    }

    pub fn afterAttention(_: *const AudioLayer) void {
        audioProfileMark(.attn_kernel);
    }

    pub fn packedAttention(self: *const AudioLayer, input: CT, rel: CT) !?CT {
        if (self.cfg.source_scalar_storage == .bf16) return null;
        const rows = self.inputs.valid_mask.len;
        const width = self.cfg.audio_hidden;
        const partition = if (usesPartitionedF32Audio(self.cb, self.store, self.cfg)) self.inputs.segments else &.{};
        const choice = (try packedAudioQkv(self.cb, self.allocator, self.store, input, rows, width, self.layer, partition)) orelse return null;
        const split = switch (choice) {
            .separate => |triple| triple,
            .interleaved => |interleaved| blk: {
                defer self.cb.free(interleaved.tensor);
                if (self.cfg.attention_context_right == 0 and (self.inputs.segments.len == 0 or self.inputs.segment_valid != null)) {
                    var params = try audioLocalAttentionParams(self.cfg, rows);
                    params.segmented = self.inputs.segments.len != 0;
                    params.packed_qkv = true;
                    for (interleaved.specs, 0..) |spec, i| {
                        if (spec.output_min) |v| {
                            params.packed_bounds[i * 2] = v;
                            params.packed_clamp_flags |= @as(u32, 1) << @intCast(i * 2);
                        }
                        if (spec.output_max) |v| {
                            params.packed_bounds[i * 2 + 1] = v;
                            params.packed_clamp_flags |= @as(u32, 2) << @intCast(i * 2);
                        }
                    }
                    const validity = if (params.segmented) self.inputs.segment_valid.? else self.inputs.valid_ct;
                    if (try self.cb.vtable.regions.audio_attention.packedLocalRelative.?(self.cb.ptr, interleaved.tensor, interleaved.tensor, interleaved.tensor, rel, self.inputs.scales[self.layer], validity, params)) |result| return result;
                }
                break :blk try splitAudioQkv(self.cb, self.allocator, interleaved.tensor, rows, width, interleaved.specs);
            },
        };
        defer self.release(split.first);
        defer self.release(split.second);
        defer self.release(split.third);
        return try self.attention(split.first, split.second, split.third, rel);
    }

    pub fn attentionResidual(self: *const AudioLayer, input: CT, attended: CT) !CT {
        if (@import("builtin").is_test and self.layer == 0) try embeddingGemma2StageTensor(self.cb, self.allocator, "audio_0_self_attn", attended);
        audioProfileMark(.attn_out);
        var buffer: [128]u8 = undefined;
        const name = try groupedNormName(&buffer, self.layer, .attention_post, false);
        const weight = try projectorVectorWeightCt(self.cb, self.allocator, self.store, name, self.cfg.audio_hidden);
        if (self.cfg.source_scalar_storage == .full_f32 and self.store.gguf == null) {
            if (try self.cb.rmsNormResidual(attended, weight, input, self.cfg.audio_hidden, self.cfg.layer_norm_eps, 1, 1)) |fused| return fused;
        }
        const normed = try self.boundedRms(attended, weight);
        defer self.cb.free(normed);
        return audioSourceRoundOwned(self.cb, self.cfg, try self.cb.add(input, normed));
    }

    fn operations(self: *const AudioLayer) GroupedAudioBlock {
        return .{ .cb = self.cb, .allocator = self.allocator, .store = self.store, .cfg = self.cfg, .inputs = self.inputs, .layer = self.layer };
    }

    pub fn norm(self: *const AudioLayer, kind: grouped_audio_block.Norm, second: bool, input: CT) !CT {
        return self.operations().norm(kind, second, input);
    }

    pub fn normalizeBounded(self: *const AudioLayer, kind: grouped_audio_block.Norm, second: bool, input: CT) !CT {
        return self.operations().normWithBound(kind, second, input, true);
    }

    pub fn linear(self: *const AudioLayer, kind: grouped_audio_block.Projection, second: bool, input: CT) !CT {
        return self.operations().linear(kind, second, input);
    }

    pub fn unary(self: *const AudioLayer, kind: grouped_audio_block.Unary, input: CT) !CT {
        return self.operations().unary(kind, input);
    }

    pub fn add(self: *const AudioLayer, lhs: CT, rhs: CT) !CT {
        return self.operations().add(lhs, rhs);
    }

    pub fn beforeConvolution(_: *const AudioLayer) void {
        audioProfileMark(.norms);
    }

    pub fn afterConvolution(self: *const AudioLayer, result: CT) !void {
        if (@import("builtin").is_test and self.layer == 0) try embeddingGemma2StageTensor(self.cb, self.allocator, "audio_0_lconv1d", result);
        audioProfileMark(.lconv);
    }
};

/// `input * scale`, on device when the backend keeps scalar multiplies there.
fn scaleRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, rows: usize, dim: usize, scale: f32) !CT {
    if (!audioHostOps().scale) {
        if (try cb.multiplyScalar(input, scale)) |scaled| return scaled;
    }
    const data = try cb.toFloat32(input, allocator);
    defer allocator.free(data);
    if (data.len != rows * dim) return error.InvalidTensorShape;
    for (data) |*value| value.* *= scale;
    const shape = [_]i32{ @intCast(rows), @intCast(dim) };
    return cb.fromFloat32Shape(data, &shape);
}

test "gemma4 audio HF and converted GGUF query scales agree without double softplus" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const raw = [_]f32{ -5, -2, 0, 1 };
    var converted: [4]f32 = undefined;
    for (raw, &converted) |x, *y| y.* = softplus(x);
    const hf = try audioQueryDimScales(a, raw.len, &raw, false);
    defer a.free(hf);
    const gguf = try audioQueryDimScales(a, raw.len, &converted, true);
    defer a.free(gguf);
    for (hf, gguf) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-7);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0048441), gguf[0], 1e-6);
}

test "gemma4 audio converted GGUF convolution norms preserve original HF roles" {
    try built_architectures.skipUnless(.gpt);
    var buf: [256]u8 = undefined;
    const hf_pre = try hf_weights.resolve(&buf, "a.blk.0.norm_conv.weight");
    try std.testing.expectEqualStrings("audio_tower.layers.0.lconv1d.pre_layer_norm.weight", hf_pre);
    try std.testing.expectEqual(.convolution_post, audioNormWeightKind(.convolution_pre, true));
    try std.testing.expectEqual(.convolution_pre, audioNormWeightKind(.convolution_post, true));
    try std.testing.expectEqual(.convolution_pre, audioNormWeightKind(.convolution_pre, false));
}

fn audioQkvFits(rows: usize, width: usize) bool {
    const bytes = std.math.mul(usize, std.math.mul(usize, rows, width) catch return false, 3 * @sizeOf(f32)) catch return false;
    return rows != 0 and width != 0 and bytes <= 64 * 1024 * 1024;
}

const AudioQkv = union(enum) {
    separate: ops.LinearTripleResult,
    interleaved: struct { tensor: CT, specs: [3]ClampSpec },
};
fn packedAudioQkv(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, input: CT, rows: usize, width: usize, layer: usize, segments: []const usize) !?AudioQkv {
    if (store.gguf != null or !cb.supportsLinearPackedNamed() or !audioQkvFits(rows, width) or audioHostOps().clamp) return null;
    var specs: [3]ClampSpec = undefined;
    var names: [3][]u8 = undefined;
    var count: usize = 0;
    defer for (names[0..count]) |name| a.free(name);
    for ([_][]const u8{ "q", "k", "v" }, 0..) |kind, i| {
        const prefix = try std.fmt.allocPrint(a, "a.blk.{d}.attn_{s}", .{ layer, kind });
        defer a.free(prefix);
        specs[i] = if (cb.kind() == .cuda) switch (try loadResidentScalarClampSpec(cb, prefix)) {
            .spec => |spec| spec,
            .unsupported => (try loadScalarClampSpec(a, store.source(), prefix)) orelse return null,
        } else cached: {
            const weight_name = try std.fmt.allocPrint(a, "{s}.weight", .{prefix});
            defer a.free(weight_name);
            if (try cb.modelScalarBounds(weight_name, null)) |bounds| break :cached ClampSpec{ .input_min = bounds[0], .input_max = bounds[1], .output_min = bounds[2], .output_max = bounds[3] };
            const spec = (try loadScalarClampSpec(a, store.source(), prefix)) orelse return null;
            _ = try cb.modelScalarBounds(weight_name, .{ spec.input_min, spec.input_max, spec.output_min, spec.output_max });
            break :cached spec;
        };
        const key = try std.fmt.allocPrint(a, "{s}.weight", .{prefix});
        defer a.free(key);
        names[i] = try @import("embedding_gemma2_media_weights.zig").name(a, key);
        count += 1;
    }
    for (specs[1..]) |spec| if (spec.input_min != specs[0].input_min or spec.input_max != specs[0].input_max) return null;
    const clipped = if (specs[0].clipsInput()) try clampScalarCt(cb, a, input, rows, width, specs[0].input_min, specs[0].input_max) else input;
    defer if (clipped != input) cb.free(clipped);
    const packed_rows = (try if (segments.len > 1)
        cb.partitionedLinear(&.{ .input = clipped, .weight = .{ .named = .{ .names = &names, .widths = &.{ width, width, width } } }, .rows = rows, .in_dim = width, .out_dim = 3 * width, .segments = segments })
    else
        cb.linearPackedNamed(clipped, &names, &.{ width, width, width }, rows, width)) orelse return null;
    if (cb.vtable.regions.audio_attention.packedLocalRelative != null and !audioHostOps().attention and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_METAL_DISABLE_FOLLOWUP") and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_METAL_DISABLE_PACKED_QKV")) return .{ .interleaved = .{ .tensor = packed_rows, .specs = specs } };
    defer cb.free(packed_rows);
    return .{ .separate = try splitAudioQkv(cb, a, packed_rows, rows, width, specs) };
}

fn splitAudioQkv(cb: *const ComputeBackend, a: std.mem.Allocator, packed_rows: CT, rows: usize, width: usize, specs: [3]ClampSpec) !ops.LinearTripleResult {
    const Split = struct {
        pub const Value = CT;
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        rows: usize,

        pub fn release(self: *const @This(), value: CT) void {
            self.cb.free(value);
        }

        pub fn sliceQkv(self: *const @This(), value: CT, columns: usize) ![3]CT {
            // CUDA provides a resident split. Metal's general triple split
            // can materialize on the host, so keep its resident slice route.
            if (self.cb.kind() == .cuda and self.cb.vtable.splitLastDim3 != null) {
                const slices = try self.cb.splitLastDim3(self.allocator, value, self.rows, columns);
                return .{ slices.first, slices.second, slices.third };
            }
            const q = try self.cb.sliceLastDim(value, 0, columns);
            errdefer self.cb.free(q);
            const k = try self.cb.sliceLastDim(value, columns, 2 * columns);
            errdefer self.cb.free(k);
            const v = try self.cb.sliceLastDim(value, 2 * columns, 3 * columns);
            return .{ q, k, v };
        }

        pub fn clampQkv(self: *const @This(), value: CT, columns: usize, spec: ClampSpec) !CT {
            return clampScalarCt(self.cb, self.allocator, value, self.rows, columns, spec.output_min, spec.output_max);
        }
    };
    const slices = try grouped_audio_block.splitPackedQkv(&Split{ .cb = cb, .allocator = a, .rows = rows }, packed_rows, width, specs);
    return .{ .first = slices[0], .second = slices[1], .third = slices[2] };
}

fn audioRelativeKey(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, relative: CT, layer: usize, require_cache: bool) !?CT {
    var key_buf: [192]u8 = undefined;
    const key = try audioCacheConfig(cfg).towerKey(&key_buf, .relative_key, layer);
    const cache = store.gguf == null;
    if (cache) {
        if (try cb.modelConstant(key, null)) |hit| return hit;
    } else if (require_cache) return null;
    var name: [128]u8 = undefined;
    const source = try audioSourceLinear(cb, a, store, cfg, relative, try fmt(&name, "a.blk.{d}.attn_k_rel", .{layer}), &.{}, cfg.attention_context_left, cfg.audio_hidden, cfg.audio_hidden, .row_major, false, false);
    if (!require_cache) return try publishAudioConstant(cb, key, source, cache);
    defer cb.free(source);
    return try cb.modelConstant(key, source);
}

fn audioQueryDimScales(allocator: std.mem.Allocator, head_dim: usize, per_dim_scale: []const f32, gguf: bool) ![]f32 {
    const q_scale = @as(f32, @floatFromInt(1)) / @sqrt(@as(f32, @floatFromInt(head_dim))) / @log(@as(f32, 2.0));
    const scales = try allocator.alloc(f32, head_dim);
    // GGUF conversion stores softplus(per_dim_scale), unlike the original HF
    // checkpoint. Applying softplus again inflates small learned query scales.
    for (scales, 0..) |*scale, i| scale.* = q_scale * (if (gguf) per_dim_scale[i] else softplus(per_dim_scale[i]));
    return scales;
}

fn audioSourceQueryScale(head_dim: usize) f32 {
    const width: f64 = @floatFromInt(head_dim);
    return @floatCast(std.math.pow(f64, width, -0.5) / @log(@as(f64, 2)));
}
fn audioSourceKeyScale() f32 {
    return @floatCast(@log(@as(f64, 1) + @as(f64, std.math.e)) / @log(@as(f64, 2)));
}

test "source audio attention scales round the original double expressions once" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(@as(u32, 0x3e0293ee), @as(u32, @bitCast(audioSourceQueryScale(128))));
    try std.testing.expectEqual(@as(u32, 0x3e38aa3b), @as(u32, @bitCast(audioSourceQueryScale(64))));
    try std.testing.expectEqual(@as(u32, 0x3ff28370), @as(u32, @bitCast(audioSourceKeyScale())));
}

fn audioKeyScale() f32 {
    return @log(@as(f32, 1.0) + std.math.e) / @log(@as(f32, 2.0));
}

/// Chunked local attention on device when the backend has the kernel, else
/// the host reference.
fn audioLocalAttention(cb: *const ComputeBackend, allocator: std.mem.Allocator, cfg: AudioConfig, q: CT, k: CT, v: CT, rel: CT, layer: usize, inputs: *const AudioLayerInputs) !CT {
    if (inputs.segments.len == 0) return audioLocalAttentionSingle(cb, allocator, cfg, q, k, v, rel, layer, inputs);
    if (layer >= inputs.scales.len) return error.InvalidTensorShape;
    audio_schedule.GroupedRows.validatePartition(inputs.segments, inputs.valid_mask.len) catch return error.InvalidInputShape;
    const device_attention = cfg.attention_context_right == 0 and !audioHostOps().attention;
    const params = if (device_attention) try audioLocalAttentionParams(cfg, inputs.valid_mask.len) else null;
    if (inputs.segment_valid) |validity| if (params) |regular| {
        // CUDA's independent source schedule takes explicit clip spans and
        // one destination, using the ordinary validity plane for each clip.
        if (!(cb.kind() == .cuda and regular.arithmetic == .independent_f32 and regular.publication == .bf16_values_f32)) {
            var segmented = regular;
            segmented.segmented = true;
            if (try cb.gemma4AudioLocalAttention(q, k, v, rel, inputs.scales[layer], validity, segmented)) |result| return result;
        }
    };
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(inputs.valid_mask.len), @intCast(cfg.audio_hidden) })) orelse return error.UnsupportedResidentGemma4Audio;
    errdefer cb.free(output);
    if (params) |regular| if (cb.vtable.regions.audio_attention.localRelativeInto != null) {
        try cb.checkExecutionControl();
        if (try cb.localRelativeAttentionInto(q, k, v, rel, inputs.scales[layer], inputs.valid_ct, regular, .{
            .tensor = output,
            .first_row = 0,
            .segments = inputs.segments,
        })) return output;
    };
    var offset: usize = 0;
    for (inputs.segments) |span| {
        try cb.checkExecutionControl();
        const qs = try cb.sliceRows2D(allocator, q, offset, span, cfg.audio_hidden);
        defer cb.free(qs);
        const ks = try cb.sliceRows2D(allocator, k, offset, span, cfg.audio_hidden);
        defer cb.free(ks);
        const vs = try cb.sliceRows2D(allocator, v, offset, span, cfg.audio_hidden);
        defer cb.free(vs);
        // Views reuse the one admitted mask upload across all tower layers.
        const valid_ct = try cb.sliceRows2D(allocator, inputs.valid_ct, offset, span, 1);
        defer cb.free(valid_ct);
        var clip = inputs.*;
        clip.valid_mask = inputs.valid_mask[offset..][0..span];
        clip.valid_ct = valid_ct;
        clip.segments = &.{};
        const result = try audioLocalAttentionSingle(cb, allocator, cfg, qs, ks, vs, rel, layer, &clip);
        defer cb.free(result);
        if (!try cb.copyRows2D(allocator, output, offset, result, 0, span, cfg.audio_hidden)) return error.UnsupportedResidentGemma4Audio;
        offset += span;
    }
    return output;
}

fn audioLocalAttentionSingle(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    cfg: AudioConfig,
    q: CT,
    k: CT,
    v: CT,
    rel: CT,
    layer: usize,
    inputs: *const AudioLayerInputs,
) !CT {
    const rows = inputs.valid_mask.len;
    if (layer >= inputs.scales.len) return error.InvalidTensorShape;
    if (cfg.attention_context_right == 0 and !audioHostOps().attention) {
        if (try cb.gemma4AudioLocalAttention(q, k, v, rel, inputs.scales[layer], inputs.valid_ct, try audioLocalAttentionParams(cfg, rows))) |out| return out;
    }

    if (cfg.source_scalar_storage == .bf16) return error.SourceArithmeticUnavailable;

    const q_data = try cb.toFloat32(q, allocator);
    defer allocator.free(q_data);
    const k_data = try cb.toFloat32(k, allocator);
    defer allocator.free(k_data);
    const v_data = try cb.toFloat32(v, allocator);
    defer allocator.free(v_data);
    const rel_data = try cb.toFloat32(rel, allocator);
    defer allocator.free(rel_data);
    if (cfg.attention_context_right != 0) return error.UnsupportedTensorType;
    // Resident paths never download cached query scales. Only an explicit
    // host/reference fallback materializes them, alongside its Q/K/V reads.
    const downloaded_scale = if (inputs.scales_host[layer].len == 0) try cb.toFloat32(inputs.scales[layer], allocator) else null;
    defer if (downloaded_scale) |values| allocator.free(values);
    const out = try audioLocalAttentionReference(allocator, try audioLocalAttentionParams(cfg, rows), q_data, k_data, v_data, rel_data, downloaded_scale orelse inputs.scales_host[layer], inputs.valid_mask);
    defer allocator.free(out);
    const out_shape = [_]i32{ @intCast(rows), @intCast(cfg.audio_hidden) };
    return cb.fromFloat32Shape(out, &out_shape);
}

/// Windowed frame magnitudes through the shared radix FFT: the frame is
/// zero-padded to `fft_len`, so this equals the direct DFT the front end used
/// to evaluate per bin (`rfftMagnitudeNaive`, kept as the test reference).
const FrameFft = struct {
    plan: inference_audio.FftPlan,
    padded: []f32,
    ones: []f32,
    power: []f32,

    fn init(allocator: std.mem.Allocator, frame_len: usize, fft_len: usize) !FrameFft {
        if (frame_len > fft_len) return error.InvalidTensorShape;
        var plan = try inference_audio.FftPlan.init(allocator, fft_len);
        errdefer plan.deinit(allocator);
        const padded = try allocator.alloc(f32, fft_len);
        errdefer allocator.free(padded);
        const ones = try allocator.alloc(f32, fft_len);
        errdefer allocator.free(ones);
        @memset(ones, 1.0);
        const power = try allocator.alloc(f32, plan.n_freq);
        return .{ .plan = plan, .padded = padded, .ones = ones, .power = power };
    }

    pub fn deinit(self: *FrameFft, allocator: std.mem.Allocator) void {
        self.plan.deinit(allocator);
        allocator.free(self.padded);
        allocator.free(self.ones);
        allocator.free(self.power);
    }

    fn magnitudes(self: *FrameFft, frame: []const f32, window: []const f32, out: []f32) !void {
        if (frame.len != window.len or frame.len > self.padded.len or out.len != self.plan.n_freq) return error.InvalidTensorShape;
        @memset(self.padded, 0.0);
        for (frame, window, 0..) |sample, w, i| self.padded[i] = sample * w;
        try self.plan.powerSpectrumWindowed(self.padded, self.ones, self.power);
        for (out, self.power[0..out.len]) |*value, p| value.* = @sqrt(p);
    }
};

test "gemma4 frame fft matches the direct dft" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const frame_len: usize = 320;
    const fft_len: usize = 512;
    var frame: [frame_len]f32 = undefined;
    var window: [frame_len]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(0x6e11);
    const random = prng.random();
    for (&frame, 0..) |*s, i| {
        const t = @as(f32, @floatFromInt(i)) / 16000.0;
        s.* = 0.5 * @sin(2.0 * std.math.pi * 440.0 * t) + 0.2 * @sin(2.0 * std.math.pi * 2750.0 * t) + 0.1 * (random.float(f32) - 0.5);
    }
    for (&window, 0..) |*w, i| {
        const t = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(frame_len));
        w.* = 0.5 - 0.5 * @cos(2.0 * std.math.pi * t);
    }
    var expected: [fft_len / 2 + 1]f32 = undefined;
    try rfftMagnitudeNaive(&frame, &window, &expected, fft_len);
    var fft = try FrameFft.init(allocator, frame_len, fft_len);
    defer fft.deinit(allocator);
    var got: [fft_len / 2 + 1]f32 = undefined;
    try fft.magnitudes(&frame, &window, &got);
    var peak: f32 = 0;
    for (expected) |e| peak = @max(peak, e);
    for (expected, got) |e, g| try std.testing.expect(@abs(e - g) <= 1e-3 * peak + 1e-4);
}

fn rfftMagnitudeNaive(frame: []const f32, window: []const f32, out: []f32, fft_len: usize) !void {
    if (frame.len != window.len or out.len != fft_len / 2 + 1) return error.InvalidTensorShape;
    const fft_len_f: f32 = @floatFromInt(fft_len);
    for (0..out.len) |k| {
        const k_f: f32 = @floatFromInt(k);
        var re: f32 = 0.0;
        var im: f32 = 0.0;
        for (frame, 0..) |sample, n| {
            const angle = -2.0 * std.math.pi * k_f * @as(f32, @floatFromInt(n)) / fft_len_f;
            const value = sample * window[n];
            re += value * @cos(angle);
            im += value * @sin(angle);
        }
        out[k] = @sqrt(re * re + im * im);
    }
}

fn gemma4MelFilterbank(allocator: std.mem.Allocator, n_mels: usize, n_fft: usize, sample_rate: u32) ![]f32 {
    const n_freq = n_fft / 2 + 1;
    const filters = try allocator.alloc(f32, n_mels * n_freq);
    errdefer allocator.free(filters);
    const hz_points = try allocator.alloc(f32, n_mels + 2);
    defer allocator.free(hz_points);
    fillGemma4MelFilterbank(filters, hz_points, n_mels, n_fft, sample_rate);
    return filters;
}
fn fillGemma4MelFilterbank(filters: []f32, hz_points: []f32, n_mels: usize, n_fft: usize, sample_rate: u32) void {
    const n_freq = n_fft / 2 + 1;
    @memset(filters, 0.0);

    const sr_f: f32 = @floatFromInt(sample_rate);
    const fft_f: f32 = @floatFromInt(n_fft);
    const mel_low = htkHzToMel(0.0);
    const mel_high = htkHzToMel(sr_f / 2.0);
    const points = n_mels + 2;
    for (0..points) |i| {
        const t = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(points - 1));
        hz_points[i] = htkMelToHz(mel_low + t * (mel_high - mel_low));
    }

    for (0..n_mels) |m| {
        const left = hz_points[m] * fft_f / sr_f;
        const center = hz_points[m + 1] * fft_f / sr_f;
        const right = hz_points[m + 2] * fft_f / sr_f;
        for (0..n_freq) |k| {
            const bin: f32 = @floatFromInt(k);
            filters[m * n_freq + k] = if (bin >= left and bin < center and center > left)
                (bin - left) / (center - left)
            else if (bin >= center and bin < right and right > center)
                (right - bin) / (right - center)
            else
                0.0;
        }
    }
}

fn htkHzToMel(hz: f32) f32 {
    return 2595.0 * std.math.log10(1.0 + hz / 700.0);
}

fn htkMelToHz(mel: f32) f32 {
    return 700.0 * (std.math.pow(f32, 10.0, mel / 2595.0) - 1.0);
}

/// A conv2d weight held for the request as `[out, in, kh, kw]`, pushed to
/// the device once so the conv joins the encoder frame without an upload of
/// its own.
fn projectorConv2dWeightCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    name: []const u8,
    kernel_h: usize,
    kernel_w: usize,
    in_channels: usize,
    out_channels: usize,
) !CT {
    // Cached weights load on the store's backend (`store.cb`).
    _ = cb;
    const Load = struct {
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        store: *ProjectorWeights,
        name: []const u8,
        kernel_h: usize,
        kernel_w: usize,
        in_channels: usize,
        out_channels: usize,
        fn call(self: @This()) !CT {
            if (self.store.gguf == null or self.store.require_resident_weights) {
                const tensor = try self.store.weightCt(self.name);
                errdefer self.cb.free(tensor);
                if (!(try self.cb.tensorShapeMatches(tensor, &.{ @intCast(self.out_channels), @intCast(self.in_channels), @intCast(self.kernel_h), @intCast(self.kernel_w) }) orelse false)) return error.InvalidTensorShape;
                return self.cb.ensureDeviceResidentOwned(tensor);
            }
            const host = try loadConv2dWeightCt(self.cb, self.allocator, self.store.gguf.?, self.name, self.kernel_h, self.kernel_w, self.in_channels, self.out_channels);
            return self.cb.ensureDeviceResidentOwned(host);
        }
    };
    return store.cached(name, Load{ .cb = store.cb, .allocator = allocator, .store = store, .name = name, .kernel_h = kernel_h, .kernel_w = kernel_w, .in_channels = in_channels, .out_channels = out_channels });
}

/// A zero vector of `len` held for the request under a synthetic name (the
/// conv stack's bias-free convolutions still take a bias operand).
fn projectorZeroVectorCt(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, name: []const u8, len: usize) !CT {
    // Cached weights load on the store's backend (`store.cb`).
    _ = cb;
    const Load = struct {
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        len: usize,
        fn call(self: @This()) !CT {
            const zeros = try self.allocator.alloc(f32, self.len);
            defer self.allocator.free(zeros);
            @memset(zeros, 0.0);
            const shape = [_]i32{@intCast(self.len)};
            return deviceResidentFromFloat32(self.cb, zeros, &shape);
        }
    };
    return store.cached(name, Load{ .cb = store.cb, .allocator = allocator, .len = len });
}

fn loadConv2dWeightCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: anytype,
    name: []const u8,
    kernel_h: usize,
    kernel_w: usize,
    in_channels: usize,
    out_channels: usize,
) !CT {
    var tensor = try loadTensorF32(store, name);
    defer tensor.deinit();
    if (tensor.shape.len != 4) return error.InvalidTensorShape;
    const d0: usize = @intCast(tensor.shape[0]);
    const d1: usize = @intCast(tensor.shape[1]);
    const d2: usize = @intCast(tensor.shape[2]);
    const d3: usize = @intCast(tensor.shape[3]);
    const out_shape = [_]i32{ @intCast(out_channels), @intCast(in_channels), @intCast(kernel_h), @intCast(kernel_w) };
    if (d0 == out_channels and d1 == in_channels and d2 == kernel_h and d3 == kernel_w) {
        return cb.fromFloat32Shape(tensor.data, &out_shape);
    }
    if (d0 == kernel_h and d1 == kernel_w and d2 == in_channels and d3 == out_channels) {
        const transposed = try allocator.alloc(f32, tensor.data.len);
        defer allocator.free(transposed);
        for (0..out_channels) |oc| {
            for (0..in_channels) |ic| {
                for (0..kernel_h) |ky| {
                    for (0..kernel_w) |kx| {
                        const src = (((ky * kernel_w + kx) * in_channels + ic) * out_channels) + oc;
                        const dst = (((oc * in_channels + ic) * kernel_h + ky) * kernel_w) + kx;
                        transposed[dst] = tensor.data[src];
                    }
                }
            }
        }
        return cb.fromFloat32Shape(transposed, &out_shape);
    }
    return error.InvalidTensorShape;
}

fn layerNormChannelsRelu(
    data: []f32,
    batch: usize,
    channels: usize,
    height: usize,
    width: usize,
    weight: []const f32,
    eps: f32,
) !void {
    if (data.len != batch * channels * height * width or weight.len != channels) return error.InvalidTensorShape;
    for (0..batch) |b| {
        for (0..height) |y| {
            for (0..width) |x| {
                var mean: f32 = 0.0;
                for (0..channels) |c| mean += data[((b * channels + c) * height + y) * width + x];
                mean /= @floatFromInt(channels);
                var variance: f32 = 0.0;
                for (0..channels) |c| {
                    const delta = data[((b * channels + c) * height + y) * width + x] - mean;
                    variance += delta * delta;
                }
                variance /= @floatFromInt(channels);
                const scale = 1.0 / @sqrt(variance + eps);
                for (0..channels) |c| {
                    const idx = ((b * channels + c) * height + y) * width + x;
                    data[idx] = @max((data[idx] - mean) * scale * weight[c], 0.0);
                }
            }
        }
    }
}

fn subsampleMaskEveryOther(allocator: std.mem.Allocator, mask: []const bool, out_len: usize) ![]bool {
    const out = try allocator.alloc(bool, out_len);
    for (out, 0..) |*valid, i| {
        const src = i * 2;
        valid.* = src < mask.len and mask[src];
    }
    return out;
}

fn audioRelativePositionEmbeddings(allocator: std.mem.Allocator, cfg: AudioConfig) ![]f32 {
    const num_timescales = cfg.audio_hidden / 2;
    if (num_timescales == 0) return error.InvalidTensorShape;
    const out = try allocator.alloc(f32, cfg.attention_context_left * cfg.audio_hidden);
    const denom = @max(num_timescales - 1, 1);
    const log_increment = @log(10000.0) / @as(f32, @floatFromInt(denom));
    for (0..cfg.attention_context_left) |pos_idx| {
        const position: f32 = @floatFromInt(cfg.attention_context_left - 1 - pos_idx);
        const base = pos_idx * cfg.audio_hidden;
        for (0..num_timescales) |i| {
            const inv_timescale = @exp(@as(f32, @floatFromInt(i)) * -log_increment);
            const scaled = position * inv_timescale;
            out[base + i] = @sin(scaled);
            out[base + num_timescales + i] = @cos(scaled);
        }
    }
    return out;
}

fn audioLinearWithBias(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    input: CT,
    prefix: []const u8,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    segments: []const usize,
) !CT {
    const linear = try linearNoBiasMaybeClippedInternal(cb, allocator, store, input, prefix, rows, in_dim, out_dim, false, segments);
    defer cb.free(linear);

    const bias_name = try std.fmt.allocPrint(allocator, "{s}.bias", .{prefix});
    defer allocator.free(bias_name);
    if (!audioHostOps().bias) {
        const bias = try projectorVectorWeightCt(cb, allocator, store, bias_name, out_dim);
        return cb.add(linear, bias);
    }
    const data = try cb.toFloat32(linear, allocator);
    defer allocator.free(data);
    var bias = try store.tensorF32(bias_name);
    defer bias.deinit();
    if (bias.data.len != out_dim or data.len != rows * out_dim) return error.InvalidTensorShape;
    for (0..rows) |row| {
        for (0..out_dim) |col| data[row * out_dim + col] += bias.data[col];
    }
    const shape = [_]i32{ @intCast(rows), @intCast(out_dim) };
    return cb.fromFloat32Shape(data, &shape);
}

fn contiguousValidAudioRows(mask: []const bool, count: usize) ?usize {
    const first = std.mem.findScalar(bool, mask, true) orelse return null;
    if (count > mask.len - first) return null;
    return if (std.mem.findScalar(bool, mask[first..][0..count], false) == null) first else null;
}

test "gemma4 audio publication bypasses gather only for contiguous valid rows" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(@as(?usize, 0), contiguousValidAudioRows(&.{ true, true }, 2));
    try std.testing.expectEqual(@as(?usize, 1), contiguousValidAudioRows(&.{ false, true, true, false }, 2));
    try std.testing.expectEqual(@as(?usize, null), contiguousValidAudioRows(&.{ true, false, true }, 2));
    try std.testing.expectEqual(@as(?usize, null), contiguousValidAudioRows(&.{ false, false }, 0));
}

fn countTrue(mask: []const bool) usize {
    var count: usize = 0;
    for (mask) |valid| {
        if (valid) count += 1;
    }
    return count;
}

fn applyGlu(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, rows: usize, hidden: usize) !CT {
    if (!audioHostOps().glu) {
        if (try cb.gluRows(input, rows, hidden)) |glu| return glu;
    }
    const data = try cb.toFloat32(input, allocator);
    defer allocator.free(data);
    if (data.len != rows * hidden * 2) return error.InvalidTensorShape;
    const out = try allocator.alloc(f32, rows * hidden);
    defer allocator.free(out);
    for (0..rows) |row| {
        const base = row * hidden * 2;
        for (0..hidden) |h| {
            out[row * hidden + h] = data[base + h] * sigmoid(data[base + hidden + h]);
        }
    }
    const shape = [_]i32{ @intCast(rows), @intCast(hidden) };
    return cb.fromFloat32Shape(out, &shape);
}

fn depthwiseCausalConvSegments(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, input: CT, rows: usize, hidden: usize, kernel_size: usize, segments: []const usize, starts: ?CT, name: []const u8) !CT {
    if (segments.len == 0) return depthwiseCausalConv1d(cb, allocator, store, input, rows, hidden, kernel_size, name);
    if (starts) |metadata| if (!audioHostOps().dwconv) if (cb.vtable.depthwiseCausalConv1dSegmented) |op| {
        const weight = try depthwiseConvWeightCt(cb, allocator, store, name, kernel_size, hidden);
        if (try op(cb.ptr, input, weight, metadata, rows, hidden, kernel_size)) |result| return result;
    };
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(hidden) })) orelse return error.UnsupportedResidentGemma4Audio;
    errdefer cb.free(output);
    var offset: usize = 0;
    for (segments) |span| {
        try cb.checkExecutionControl();
        const slice = try cb.sliceRows2D(allocator, input, offset, span, hidden);
        defer cb.free(slice);
        const result = try depthwiseCausalConv1d(cb, allocator, store, slice, span, hidden, kernel_size, name);
        defer cb.free(result);
        if (!try cb.copyRows2D(allocator, output, offset, result, 0, span, hidden)) return error.UnsupportedResidentGemma4Audio;
        offset += span;
    }
    if (offset != rows) return error.InvalidInputShape;
    return output;
}

fn depthwiseCausalConv1d(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    input: CT,
    rows: usize,
    hidden: usize,
    kernel_size: usize,
    weight_name: []const u8,
) !CT {
    if (cb.vtable.depthwiseCausalConv1d != null and !audioHostOps().dwconv) {
        const weight_ct = try depthwiseConvWeightCt(cb, allocator, store, weight_name, kernel_size, hidden);
        if (try cb.depthwiseCausalConv1d(input, weight_ct, rows, hidden, kernel_size)) |conv| return conv;
    }

    const input_data = try cb.toFloat32(input, allocator);
    defer allocator.free(input_data);
    if (input_data.len != rows * hidden) return error.InvalidTensorShape;
    var weight = try store.tensorF32(weight_name);
    defer weight.deinit();
    if (weight.data.len != kernel_size * hidden or weight.shape.len < 2) return error.InvalidTensorShape;
    const d0: usize = @intCast(weight.shape[0]);
    const d1: usize = @intCast(weight.shape[1]);
    const kernel_first = d0 == kernel_size and d1 == hidden;
    const hidden_first = d0 == hidden and (d1 == kernel_size or (store.gguf == null and weight.shape.len == 3 and d1 == 1 and weight.shape[2] == kernel_size));
    if (!kernel_first and !hidden_first) return error.InvalidTensorShape;

    const out = try allocator.alloc(f32, rows * hidden);
    defer allocator.free(out);
    const left_pad = kernel_size - 1;
    for (0..rows) |t| {
        for (0..hidden) |h| {
            var sum: f32 = 0.0;
            for (0..kernel_size) |k| {
                if (t + k < left_pad) continue;
                const src_t = t + k - left_pad;
                if (src_t >= rows) continue;
                const w = if (kernel_first) weight.data[k * hidden + h] else weight.data[h * kernel_size + k];
                sum += input_data[src_t * hidden + h] * w;
            }
            out[t * hidden + h] = sum;
        }
    }
    const shape = [_]i32{ @intCast(rows), @intCast(hidden) };
    return cb.fromFloat32Shape(out, &shape);
}

/// The depthwise conv weight as `[kernel_size, hidden]`: the session's
/// resident copy when it has that layout, else loaded (and transposed from
/// `[hidden, kernel_size]` when the file stores it that way).
fn depthwiseConvWeightCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    name: []const u8,
    kernel_size: usize,
    hidden: usize,
) !CT {
    // Cached weights load on the store's backend (`store.cb`).
    _ = cb;
    const Load = struct {
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        store: *ProjectorWeights,
        name: []const u8,
        kernel_size: usize,
        hidden: usize,
        fn finish(self: @This(), data: []const f32, shape: []const i32, key: []const u8, cache: bool) !CT {
            if (!cache) return self.cb.fromFloat32Shape(data, shape);
            const resident = try deviceResidentFromFloat32(self.cb, data, shape);
            return publishAudioConstant(self.cb, key, resident, true);
        }
        fn call(self: @This()) !CT {
            if (self.cb.kind() == .graph) {
                const raw = try self.store.weightCt(self.name);
                defer self.cb.free(raw);
                if ((try self.cb.tensorShapeMatches(raw, &.{ @intCast(self.kernel_size), @intCast(self.hidden) })) orelse false) return self.cb.primReshape(raw, &.{ @intCast(self.kernel_size), @intCast(self.hidden) });
                const valid = ((try self.cb.tensorShapeMatches(raw, &.{ @intCast(self.hidden), 1, @intCast(self.kernel_size) })) orelse false) or ((try self.cb.tensorShapeMatches(raw, &.{ @intCast(self.hidden), @intCast(self.kernel_size) })) orelse false);
                if (!valid) return error.InvalidTensorShape;
                const matrix = try self.cb.primReshape(raw, &.{ @intCast(self.hidden), @intCast(self.kernel_size) });
                defer self.cb.free(matrix);
                return self.cb.primTranspose(matrix, &.{ 1, 0 }, &.{ @intCast(self.hidden), @intCast(self.kernel_size) });
            }
            var key_buf: [256]u8 = undefined;
            const key = try AudioCacheRecipe.depthwiseKey(&key_buf, self.name, self.kernel_size, self.hidden);
            const cache = self.store.huggingface and !audioHostOps().resident and (self.cb.kind() == .metal or self.cb.kind() == .cuda);
            if (cache) if (try self.cb.modelConstant(key, null)) |hit| return hit;
            // A GGUF store on CUDA keeps the converted weight as a model
            // constant under its projector identity, as its linear weights
            // are, instead of reading and uploading it every request.
            var gguf_layout: [64]u8 = undefined;
            var gguf_key_buf: [256]u8 = undefined;
            const gguf_key = if (!self.store.huggingface and !audioHostOps().resident)
                self.store.cudaWeightKey(&gguf_key_buf, try std.fmt.bufPrint(&gguf_layout, "depthwise:{d}:{d}", .{ self.kernel_size, self.hidden }), self.name)
            else
                null;
            if (gguf_key) |constant_key| if (try self.cb.modelConstant(constant_key, null)) |hit| return hit;
            if (cache and self.cb.kind() == .cuda) {
                if (self.store.residentWeight(self.name)) |resident| {
                    defer self.cb.free(resident);
                    const hidden_dim: i64 = @intCast(self.hidden);
                    const kernel: i64 = @intCast(self.kernel_size);
                    const kernel_first = (try self.cb.tensorShapeMatches(resident, &.{ kernel, hidden_dim })) orelse false;
                    const hidden_first = ((try self.cb.tensorShapeMatches(resident, &.{ hidden_dim, kernel })) orelse false) or
                        ((try self.cb.tensorShapeMatches(resident, &.{ hidden_dim, 1, kernel })) orelse false);
                    if (kernel_first or hidden_first) {
                        const values = switch (try self.cb.tensorDType(resident)) {
                            .f32 => resident,
                            .bf16 => try self.cb.tryConvertDType(resident, .f32),
                            else => null,
                        };
                        if (values) |f32_values| {
                            if (kernel_first) {
                                const source = if (f32_values == resident)
                                    try self.cb.primReshape(resident, &.{ kernel, hidden_dim })
                                else
                                    f32_values;
                                return publishAudioConstant(self.cb, key, source, true);
                            }
                            defer if (f32_values != resident) self.cb.free(f32_values);
                            const transposed = try self.cb.primTranspose(f32_values, &.{ 1, 0 }, &.{ hidden_dim, kernel });
                            return publishAudioConstant(self.cb, key, transposed, true);
                        }
                    }
                } else |err| if (err != error.MissingWeight) return err;
            }
            if (!audioHostOps().resident and self.cb.kind() != .cuda) {
                if (self.store.residentWeight(self.name)) |resident| {
                    const expected = [_]i64{ @intCast(self.kernel_size), @intCast(self.hidden) };
                    if ((self.cb.tensorShapeMatches(resident, &expected) catch null) orelse false) return resident;
                    const hidden_first = (try self.cb.tensorShapeMatches(resident, &.{ @intCast(self.hidden), 1, @intCast(self.kernel_size) }) orelse false) or (try self.cb.tensorShapeMatches(resident, &.{ @intCast(self.hidden), @intCast(self.kernel_size) }) orelse false);
                    if (cache and hidden_first) {
                        defer self.cb.free(resident);
                        const matrix = try self.cb.primReshape(resident, &.{ @intCast(self.hidden), @intCast(self.kernel_size) });
                        defer self.cb.free(matrix);
                        const transposed = try self.cb.primTranspose(matrix, &.{ 1, 0 }, &.{ @intCast(self.hidden), @intCast(self.kernel_size) });
                        return publishAudioConstant(self.cb, key, transposed, true);
                    }
                    self.cb.free(resident);
                } else |_| {}
            }
            var weight = try self.store.tensorF32(self.name);
            defer weight.deinit();
            const geometry = try AudioCacheRecipe.depthwiseSource(weight.shape, self.kernel_size, self.hidden, self.store.gguf == null);
            if (weight.data.len != geometry.elements) return error.InvalidTensorShape;
            const shape = [_]i32{ @intCast(self.kernel_size), @intCast(self.hidden) };
            const transposed = if (geometry.layout == .kernel_first) null else try transposeMatrix(self.allocator, weight.data, self.hidden, self.kernel_size);
            defer if (transposed) |values| self.allocator.free(values);
            const data = transposed orelse weight.data;
            if (gguf_key) |constant_key| return self.store.publishCudaWeight(constant_key, try deviceResidentFromFloat32(self.cb, data, &shape));
            return self.finish(data, &shape, key, cache);
        }
    };
    return store.cached(name, Load{ .cb = store.cb, .allocator = allocator, .store = store, .name = name, .kernel_size = kernel_size, .hidden = hidden });
}

fn audioLocalAttentionParams(cfg: AudioConfig, rows: usize) !ops.Gemma4AudioLocalAttentionParams {
    return .{
        .rows = rows,
        .hidden = cfg.audio_hidden,
        .heads = cfg.head_count,
        .head_dim = cfg.headDim(),
        .arithmetic = if (cfg.source_scalar_storage == .bf16) .independent_f32 else .combined_f32,
        .publication = if (cfg.source_scalar_storage == .bf16) .bf16_values_f32 else .f32,
        .query_scale = if (cfg.source_scalar_storage == .bf16) audioSourceQueryScale(cfg.headDim()) else 1,
        .chunk = cfg.attention_chunk_size,
        .context_left = cfg.attention_context_left,
        .context = try audio_schedule.attentionContextRows(cfg.attention_chunk_size, cfg.attention_context_left, cfg.attention_context_right),
        .k_scale = if (cfg.source_scalar_storage == .bf16) audioSourceKeyScale() else audioKeyScale(),
        .logit_cap = cfg.attention_logit_cap,
        .invalid_value = cfg.attention_invalid_logits_value,
        .exclude_farthest_key = cfg.exclude_farthest_key,
    };
}

/// Host reference for the Gemma 4 audio local attention (the Metal kernel
/// is checked against it).
pub fn audioLocalAttentionReference(
    allocator: std.mem.Allocator,
    params: ops.Gemma4AudioLocalAttentionParams,
    q_data: []const f32,
    k_data: []const f32,
    v_data: []const f32,
    rel_data: []const f32,
    q_dim_scales: []const f32,
    valid_mask: []const bool,
) ![]f32 {
    if (params.arithmetic != .combined_f32 or params.publication != .f32) return error.SourceArithmeticUnavailable;
    const rows = valid_mask.len;
    const hidden = params.hidden;
    const head_dim = params.head_dim;
    const heads = params.heads;
    const context = params.context;
    const past = params.context_left - 1;
    const k_scale = params.k_scale;
    if (rows != params.rows or heads * head_dim != hidden) return error.InvalidTensorShape;
    if (q_data.len != rows * hidden or k_data.len != rows * hidden or v_data.len != rows * hidden) return error.InvalidTensorShape;
    if (rel_data.len != params.context_left * hidden or q_dim_scales.len != head_dim) return error.InvalidTensorShape;

    const out = try allocator.alloc(f32, rows * hidden);
    @memset(out, 0.0);
    errdefer allocator.free(out);
    const scores = try allocator.alloc(f32, context);
    defer allocator.free(scores);

    for (0..rows) |q_idx| {
        if (!valid_mask[q_idx]) continue;
        const block_start = (q_idx / params.chunk) * params.chunk;
        const q_off = q_idx - block_start;
        for (0..heads) |head| {
            const head_base = head * head_dim;
            var max_score = -std.math.inf(f32);
            var valid_score_count: usize = 0;
            for (0..context) |c| {
                const rel_idx_signed: isize = @as(isize, @intCast(c)) - @as(isize, @intCast(q_off));
                const k_idx_signed: isize = @as(isize, @intCast(block_start + c)) - @as(isize, @intCast(past));
                if (rel_idx_signed < 0 or rel_idx_signed >= @as(isize, @intCast(params.context_left)) or k_idx_signed < 0 or k_idx_signed >= @as(isize, @intCast(rows))) {
                    scores[c] = params.invalid_value;
                    continue;
                }
                const k_idx: usize = @intCast(k_idx_signed);
                if (!valid_mask[k_idx] or k_idx > q_idx or q_idx - k_idx > past - @intFromBool(params.exclude_farthest_key)) {
                    scores[c] = params.invalid_value;
                    continue;
                }
                const rel_idx: usize = @intCast(rel_idx_signed);
                var score: f32 = 0.0;
                const q_base = q_idx * hidden + head_base;
                const k_base = k_idx * hidden + head_base;
                const rel_base = rel_idx * hidden + head_base;
                for (0..head_dim) |d| {
                    const q = q_data[q_base + d] * q_dim_scales[d];
                    score += q * (k_data[k_base + d] * k_scale);
                    score += q * rel_data[rel_base + d];
                }
                score = std.math.tanh(score / params.logit_cap) * params.logit_cap;
                scores[c] = score;
                max_score = @max(max_score, score);
                valid_score_count += 1;
            }
            if (valid_score_count == 0) continue;

            var sum_exp: f32 = 0.0;
            for (scores) |*score| {
                score.* = @exp(score.* - max_score);
                sum_exp += score.*;
            }
            if (sum_exp == 0.0) continue;

            const out_base = q_idx * hidden + head_base;
            for (0..context) |c| {
                const prob = scores[c] / sum_exp;
                if (prob == 0.0) continue;
                const k_idx_signed: isize = @as(isize, @intCast(block_start + c)) - @as(isize, @intCast(past));
                if (k_idx_signed < 0 or k_idx_signed >= @as(isize, @intCast(rows))) continue;
                const k_idx: usize = @intCast(k_idx_signed);
                if (!valid_mask[k_idx] or k_idx > q_idx or q_idx - k_idx > past - @intFromBool(params.exclude_farthest_key)) continue;
                const v_base = k_idx * hidden + head_base;
                for (0..head_dim) |d| out[out_base + d] += prob * v_data[v_base + d];
            }
        }
    }

    return out;
}

test "embeddinggemma2 audio attention excludes the left window boundary" {
    try built_architectures.skipUnless(.gpt);
    const params = ops.Gemma4AudioLocalAttentionParams{
        .rows = 13,
        .hidden = 1,
        .heads = 1,
        .head_dim = 1,
        .chunk = 12,
        .context_left = 13,
        .context = 24,
        .k_scale = 1,
        .logit_cap = 50,
        .invalid_value = -1e9,
        .exclude_farthest_key = true,
    };
    const zeros: [13]f32 = @splat(0);
    const valid: [13]bool = @splat(true);
    var values: [13]f32 = @splat(0);
    // Query 12 must ignore key 0 (distance 12), while key 1 remains
    // visible (distance 11). Uniform logits make the expectation exact.
    values[0] = 1200;
    values[1] = 12;
    const out = try audioLocalAttentionReference(std.testing.allocator, params, &zeros, &zeros, &values, &zeros, &.{1}, &valid);
    defer std.testing.allocator.free(out);
    try std.testing.expectApproxEqAbs(@as(f32, 1), out[12], 1e-6);
}

fn sigmoid(x: f32) f32 {
    if (x >= 0.0) {
        const z = @exp(-x);
        return 1.0 / (1.0 + z);
    }
    const z = @exp(x);
    return z / (1.0 + z);
}

fn softplus(x: f32) f32 {
    if (x > 20.0) return x;
    if (x < -20.0) return @exp(x);
    return @log(1.0 + @exp(x));
}

fn parseAudioConfig(file: *const gguf_format.File) !AudioConfig {
    const view = gguf_metadata.View.init(file);
    const arch = view.getString("general.architecture") orelse return error.InvalidGgufProjector;
    if (!std.mem.eql(u8, arch, "clip")) return error.InvalidGgufProjector;
    const projector_type = view.getString("clip.audio.projector_type") orelse return error.AudioProjectorNotFound;
    if (!projector_format_mod.isGemma4AudioProjectorType(projector_type)) return error.UnsupportedGgufProjector;
    const block_count: usize = @intCast(view.getU64("clip.audio.block_count") orelse return error.InvalidGgufProjector);
    const direct_unified = std.mem.eql(u8, projector_type, "gemma4ua") or
        (std.mem.eql(u8, projector_type, "gemma4uv") and block_count == 0);
    const text_hidden: usize = @intCast(view.getU64("clip.audio.projection_dim") orelse return error.InvalidGgufProjector);
    const output_hidden = if (direct_unified)
        text_hidden
    else
        try audioProjectionInputWidth(file, text_hidden);

    return .{
        .text_hidden = text_hidden,
        .audio_hidden = @intCast(view.getU64("clip.audio.embedding_length") orelse return error.InvalidGgufProjector),
        .output_hidden = output_hidden,
        .intermediate_size = @intCast(view.getU64("clip.audio.feed_forward_length") orelse return error.InvalidGgufProjector),
        .block_count = block_count,
        .head_count = @intCast(view.getU64("clip.audio.attention.head_count") orelse return error.InvalidGgufProjector),
        .direct_unified = direct_unified,
        .raw_samples_per_token = if (direct_unified) @intCast(view.getU64("clip.audio.samples_per_token") orelse view.getU64("clip.audio.embedding_length") orelse 640) else 640,
        .max_direct_audio_tokens = @intCast(view.getU64("clip.audio.max_tokens") orelse default_max_direct_audio_tokens),
        .mel_bins = @intCast(view.getU64("clip.audio.num_mel_bins") orelse 128),
        .layer_norm_eps = view.getF32("clip.audio.attention.layer_norm_epsilon") orelse 1e-5,
        // Conformer attention admits distances strictly less than max_past=12.
        .exclude_farthest_key = !direct_unified,
        .reject_audio_truncation = !direct_unified,
    };
}

fn audioProjectionInputWidth(file: *const gguf_format.File, text_hidden: usize) !usize {
    for (file.tensors) |tensor| {
        if (!std.mem.eql(u8, tensor.name, "mm.a.input_projection.weight")) continue;
        if (tensor.dimensions.len != 2) return error.InvalidGgufProjector;
        const first = std.math.cast(usize, tensor.dimensions[0]) orelse return error.InvalidGgufProjector;
        const second = std.math.cast(usize, tensor.dimensions[1]) orelse return error.InvalidGgufProjector;
        const input = if (first == text_hidden)
            second
        else if (second == text_hidden)
            first
        else
            return error.InvalidGgufProjector;
        if (input == 0) return error.InvalidGgufProjector;
        return input;
    }
    return error.InvalidGgufProjector;
}

test "gemma4 unified projector metadata parses image and audio configs" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const metadata = [_]gguf_format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "clip" } },
        .{ .key = "clip.vision.projector_type", .value = .{ .string = "gemma4uv" } },
        .{ .key = "clip.vision.projection_dim", .value = .{ .u32 = 3840 } },
        .{ .key = "clip.vision.embedding_length", .value = .{ .u32 = 3840 } },
        .{ .key = "clip.vision.feed_forward_length", .value = .{ .u32 = 0 } },
        .{ .key = "clip.vision.block_count", .value = .{ .u32 = 0 } },
        .{ .key = "clip.vision.attention.head_count", .value = .{ .u32 = 0 } },
        .{ .key = "clip.vision.image_size", .value = .{ .u32 = 224 } },
        .{ .key = "clip.vision.patch_size", .value = .{ .u32 = 16 } },
        .{ .key = "clip.vision.attention.layer_norm_epsilon", .value = .{ .f32 = 0.000001 } },
        .{ .key = "clip.audio.projector_type", .value = .{ .string = "gemma4ua" } },
        .{ .key = "clip.audio.projection_dim", .value = .{ .u32 = 3840 } },
        .{ .key = "clip.audio.embedding_length", .value = .{ .u32 = 640 } },
        .{ .key = "clip.audio.feed_forward_length", .value = .{ .u32 = 0 } },
        .{ .key = "clip.audio.block_count", .value = .{ .u32 = 0 } },
        .{ .key = "clip.audio.attention.head_count", .value = .{ .u32 = 0 } },
        .{ .key = "clip.audio.num_mel_bins", .value = .{ .u32 = 128 } },
        .{ .key = "clip.audio.attention.layer_norm_epsilon", .value = .{ .f32 = 0.000001 } },
    };
    const position_dims = [_]u64{ 2, 64, 3840 };
    const tensors = [_]@import("../gguf/writer.zig").TensorSpec{
        .{
            .name = "v.position_embd.weight",
            .dimensions = &position_dims,
            .tensor_type = .{ .known = .F32 },
        },
    };
    var layout = try @import("../gguf/writer.zig").buildLayout(
        allocator,
        &metadata,
        &tensors,
    );
    defer layout.deinit(allocator);
    var parsed = try gguf_format.parse(allocator, layout.header_bytes);
    defer parsed.deinit(allocator);

    const image_cfg = try parseConfig(&parsed);
    try std.testing.expectEqual(@as(usize, 3840), image_cfg.text_hidden);
    try std.testing.expectEqual(@as(usize, 3840), image_cfg.vision_hidden);
    try std.testing.expectEqual(@as(usize, 224), image_cfg.image_size);
    try std.testing.expectEqual(@as(usize, 48), image_cfg.patch_size);
    try std.testing.expectEqual(@as(usize, 64), image_cfg.position_embeddings_per_axis);
    try std.testing.expect(image_cfg.direct_unified);

    const audio_cfg = try parseAudioConfig(&parsed);
    try std.testing.expectEqual(@as(usize, 3840), audio_cfg.text_hidden);
    try std.testing.expectEqual(@as(usize, 640), audio_cfg.audio_hidden);
    try std.testing.expectEqual(@as(usize, 640), audio_cfg.raw_samples_per_token);
    try std.testing.expect(audio_cfg.direct_unified);
}

test "regular gemma4 audio config derives its projection input width from GGUF" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const metadata = [_]gguf_format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "clip" } },
        .{ .key = "clip.audio.projector_type", .value = .{ .string = "gemma4a" } },
        .{ .key = "clip.audio.projection_dim", .value = .{ .u32 = 6 } },
        .{ .key = "clip.audio.embedding_length", .value = .{ .u32 = 4 } },
        .{ .key = "clip.audio.feed_forward_length", .value = .{ .u32 = 8 } },
        .{ .key = "clip.audio.block_count", .value = .{ .u32 = 1 } },
        .{ .key = "clip.audio.attention.head_count", .value = .{ .u32 = 2 } },
    };
    const projection_dims = [_]u64{ 6, 5 };
    const tensors = [_]@import("../gguf/writer.zig").TensorSpec{.{
        .name = "mm.a.input_projection.weight",
        .dimensions = &projection_dims,
        .tensor_type = .{ .known = .F32 },
    }};
    var layout = try @import("../gguf/writer.zig").buildLayout(allocator, &metadata, &tensors);
    defer layout.deinit(allocator);
    var parsed = try gguf_format.parse(allocator, layout.header_bytes);
    defer parsed.deinit(allocator);

    const cfg = try parseAudioConfig(&parsed);
    try std.testing.expect(cfg.exclude_farthest_key);
    try std.testing.expect(cfg.reject_audio_truncation);
    try std.testing.expectEqual(@as(usize, 4), cfg.audio_hidden);
    try std.testing.expectEqual(@as(usize, 5), cfg.output_hidden);
    try std.testing.expectEqual(@as(usize, 6), cfg.text_hidden);
    try std.testing.expect(!cfg.direct_unified);
}

test "gemma4 unified projector rejects invalid effective patch geometry" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const cases = [_]struct {
        patch_size: u32,
        scale_factor: u32,
    }{
        .{ .patch_size = 16, .scale_factor = 0 },
        .{ .patch_size = std.math.maxInt(u32), .scale_factor = std.math.maxInt(u32) },
    };
    for (cases) |case| {
        const metadata = [_]gguf_format.MetadataEntry{
            .{ .key = "general.architecture", .value = .{ .string = "clip" } },
            .{ .key = "clip.vision.projector_type", .value = .{ .string = "gemma4uv" } },
            .{ .key = "clip.vision.projection_dim", .value = .{ .u32 = 4 } },
            .{ .key = "clip.vision.embedding_length", .value = .{ .u32 = 4 } },
            .{ .key = "clip.vision.feed_forward_length", .value = .{ .u32 = 0 } },
            .{ .key = "clip.vision.block_count", .value = .{ .u32 = 0 } },
            .{ .key = "clip.vision.attention.head_count", .value = .{ .u32 = 0 } },
            .{ .key = "clip.vision.image_size", .value = .{ .u32 = 224 } },
            .{ .key = "clip.vision.patch_size", .value = .{ .u32 = case.patch_size } },
            .{ .key = "clip.vision.projector_scale_factor", .value = .{ .u32 = case.scale_factor } },
        };
        var layout = try @import("../gguf/writer.zig").buildLayout(allocator, &metadata, &.{});
        defer layout.deinit(allocator);
        var parsed = try gguf_format.parse(allocator, layout.header_bytes);
        defer parsed.deinit(allocator);

        try std.testing.expectError(error.InvalidGgufProjector, parseConfig(&parsed));
    }
}

fn metadataF32Triple(view: gguf_metadata.View, key: []const u8) ?[3]f32 {
    const entry = view.find(key) orelse return null;
    if (entry.value != .array or entry.value.array.values.len != 3) return null;
    var out: [3]f32 = undefined;
    for (entry.value.array.values, 0..) |value, i| {
        out[i] = switch (value) {
            .f32 => |v| v,
            .f64 => |v| @floatCast(v),
            .u8 => |v| @floatFromInt(v),
            .u16 => |v| @floatFromInt(v),
            .u32 => |v| @floatFromInt(v),
            .u64 => |v| @floatFromInt(v),
            .i8 => |v| @floatFromInt(v),
            .i16 => |v| @floatFromInt(v),
            .i32 => |v| @floatFromInt(v),
            .i64 => |v| @floatFromInt(v),
            else => return null,
        };
    }
    return out;
}

fn targetGeometry(cfg: Config, width_u32: u32, height_u32: u32) Geometry {
    const width = @max(@as(usize, @intCast(width_u32)), 1);
    const height = @max(@as(usize, @intCast(height_u32)), 1);
    const block = cfg.patch_size * cfg.spatial_merge_size;
    const max_patches = cfg.maxPatchCount();
    const target_pixels: f64 = @floatFromInt(max_patches * cfg.patch_size * cfg.patch_size);
    const src_pixels: f64 = @floatFromInt(width * height);
    const factor = @sqrt(target_pixels / src_pixels);
    const ideal_w = factor * @as(f64, @floatFromInt(width));
    const ideal_h = factor * @as(f64, @floatFromInt(height));

    var target_w = floorToMultiple(@intFromFloat(@floor(ideal_w)), block);
    var target_h = floorToMultiple(@intFromFloat(@floor(ideal_h)), block);
    const budget_max_grid =
        (max_patches / (cfg.spatial_merge_size * cfg.spatial_merge_size)) *
        cfg.spatial_merge_size;
    const position_max_grid = if (cfg.position_embeddings_per_axis == 0)
        budget_max_grid
    else
        floorToMultiple(
            @min(cfg.position_embeddings_per_axis, budget_max_grid),
            cfg.spatial_merge_size,
        );
    std.debug.assert(position_max_grid >= cfg.spatial_merge_size);
    const max_side = position_max_grid * cfg.patch_size;
    if (target_w == 0 and target_h == 0) {
        target_w = block;
        target_h = block;
    } else if (target_w == 0) {
        target_w = block;
        target_h = @min(floorToMultiple(height / width, 1) * block, max_side);
    } else if (target_h == 0) {
        target_h = block;
        target_w = @min(floorToMultiple(width / height, 1) * block, max_side);
    }
    target_w = @max(target_w, block);
    target_h = @max(target_h, block);
    if (target_w > max_side or target_h > max_side) {
        const position_scale = @min(
            @as(f64, @floatFromInt(max_side)) / @as(f64, @floatFromInt(target_w)),
            @as(f64, @floatFromInt(max_side)) / @as(f64, @floatFromInt(target_h)),
        );
        target_w = @min(
            @max(
                floorToMultiple(
                    @intFromFloat(@floor(@as(f64, @floatFromInt(target_w)) * position_scale)),
                    block,
                ),
                block,
            ),
            max_side,
        );
        target_h = @min(
            @max(
                floorToMultiple(
                    @intFromFloat(@floor(@as(f64, @floatFromInt(target_h)) * position_scale)),
                    block,
                ),
                block,
            ),
            max_side,
        );
    }
    while ((target_w / cfg.patch_size) * (target_h / cfg.patch_size) > max_patches) {
        if (target_w >= target_h and target_w > block) {
            target_w -= block;
        } else if (target_h > block) {
            target_h -= block;
        } else {
            break;
        }
    }
    const grid_x = target_w / cfg.patch_size;
    const grid_y = target_h / cfg.patch_size;
    return .{
        .width = target_w,
        .height = target_h,
        .grid_x = grid_x,
        .grid_y = grid_y,
        .pooled_x = grid_x / cfg.spatial_merge_size,
        .pooled_y = grid_y / cfg.spatial_merge_size,
    };
}

test "gemma4 target geometry respects learned position capacity" {
    try built_architectures.skipUnless(.gpt);
    const cfg = Config{
        .text_hidden = 4,
        .vision_hidden = 4,
        .intermediate_size = 0,
        .block_count = 0,
        .head_count = 0,
        .direct_unified = true,
        .image_size = 224,
        .patch_size = 2,
        .layer_norm_eps = 1e-6,
        .image_mean = .{ 0.0, 0.0, 0.0 },
        .image_std = .{ 1.0, 1.0, 1.0 },
        .spatial_merge_size = 1,
        .position_embeddings_per_axis = 8,
    };
    const geometry = targetGeometry(cfg, 4096, 64);
    try std.testing.expect(geometry.grid_x <= cfg.position_embeddings_per_axis);
    try std.testing.expect(geometry.grid_y <= cfg.position_embeddings_per_axis);
    try std.testing.expect(geometry.grid_x * geometry.grid_y <= cfg.maxPatchCount());
    try std.testing.expect(geometry.grid_x > 0);
    try std.testing.expect(geometry.grid_y > 0);
}

fn floorToMultiple(value: usize, multiple: usize) usize {
    if (multiple == 0) return value;
    return (value / multiple) * multiple;
}

fn patchEmbedTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, pixel_values: []const f32, geometry: Geometry) !CT {
    return patchEmbedBatchTensor(cb, allocator, store, cfg, pixel_values, geometry, 1);
}

/// Source row geometry follows the actual cold arithmetic capability, including
/// the separately identified full-F32 source fallback. Unselected paths stay dense.
fn sourceVisionSequence(cb: *const ComputeBackend, cfg: Config, geometry: Geometry) !?usize {
    if (sourcePixelStorage(cb.kind(), cfg) == .f32) return null;
    if (try cb.sourceVisionGeometry() != .source_padded) return null;
    _ = try cb.sourceScalarStorage(.linear);
    return try sourceVisionPhysicalRows(cfg, geometry);
}

fn sourceVisionPhysicalRows(cfg: Config, geometry: Geometry) !usize {
    const rows = try @import("../ops/kernel_geometry.zig").SourceGemmRows.resolve(try std.math.mul(usize, geometry.grid_x, geometry.grid_y), cfg.maxPatchCount());
    return rows.physical;
}

fn sourcePatchProjection(cb: *const ComputeBackend, cfg: Config, patches: CT, weight: CT, geometry: Geometry, batch: usize) !CT {
    if (comptime !@import("build_options").enable_cuda) return cb.linearNoBias(patches, weight, batch * geometry.grid_x * geometry.grid_y, cfg.patch_size * cfg.patch_size * 3, cfg.vision_hidden);
    const logical = try std.math.mul(usize, geometry.grid_x, geometry.grid_y);
    const width = cfg.patch_size * cfg.patch_size * 3;
    const physical = try sourceVisionSequence(cb, cfg, geometry) orelse return sourceLinearNoBias(cb, cfg, patches, weight, batch * logical, width, cfg.vision_hidden);
    // HF pads raw pixels with zero BEFORE affine 2*(x-.5), hence -1.
    // This happens once, before the full source-M projection, never per layer.
    const padded = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.sourceImageRows(cb, patches, batch, logical, physical, logical, width, -1);
    defer cb.free(padded);
    return sourceLinearNoBiasSelectedRows(cb, try cb.sourceScalarStorage(.linear), padded, weight, batch * logical, batch * physical, width, cfg.vision_hidden);
}

/// The actual cold capability, rather than a raw budget or backend tag,
/// selects source BF16 GEMM. Inputs/weights remain synchronous borrowers.
fn sourceLinearNoBias(cb: *const ComputeBackend, cfg: Config, input: CT, weight: CT, rows: usize, width: usize, columns: usize) !CT {
    if (sourcePixelStorage(cb.kind(), cfg) == .f32) return cb.linearNoBias(input, weight, rows, width, columns);
    const actual_storage = try cb.sourceScalarStorage(.linear);
    return sourceLinearNoBiasSelected(cb, actual_storage, input, weight, rows, width, columns);
}

fn sourceLinearNoBiasSelected(cb: *const ComputeBackend, actual_storage: ops.SourceScalarStorage, input: CT, weight: CT, rows: usize, width: usize, columns: usize) !CT {
    return sourceLinearNoBiasSelectedRows(cb, actual_storage, input, weight, rows, null, width, columns);
}

fn sourceLinearNoBiasSelectedRows(cb: *const ComputeBackend, actual_storage: ops.SourceScalarStorage, input: CT, weight: CT, rows: usize, source_rows: ?usize, width: usize, columns: usize) !CT {
    const shape = try @import("../ops/kernel_geometry.zig").SourceGemmRows.resolve(rows, source_rows);
    if (actual_storage == .bf16) {
        try @import("../ops/kernel_geometry.zig").SourcePatchProjectionLimits.validate(shape.physical, width, columns);
        const request = ops.Bf16SourceOperation{ .linear = .{ .input = input, .weight = weight, .rows = rows, .source_rows = source_rows, .width = width, .columns = columns, .reference_input_layout = .row_major } };
        return (try cb.tryBf16SourceOperation(&request)) orelse error.SourceStorageUnavailable;
    }
    // Library-off/unavailable keeps its separately identified full-F32
    // accumulation contract; eager output storage is still explicitly BF16.
    return publishSourceStoredTensor(cb, .bf16, try cb.linearNoBias(input, weight, shape.physical, width, columns));
}

/// Consume one owned numerical result, publishing the source's eager storage
/// boundary. The optional operation borrows its input and returns a NEW owner;
/// no source tensor or backend/request callback escapes this synchronous call.
fn publishSourceStoredTensor(cb: *const ComputeBackend, storage: @import("../ops/kernel_geometry.zig").PixelScaleStorage, owned: CT) !CT {
    if (storage == .f32) return owned;
    defer cb.free(owned);
    return (try cb.tryRoundBf16F32(owned)) orelse error.SourceStorageUnavailable;
}

/// Admission uses the same image preset and precision selection as execution.
pub fn embeddingGemma2SourcePoolSelected(kind: ops.BackendKind, linear: ops.SourceScalarStorage) bool {
    return sourceSpatialPoolSelected(kind, embeddingGemma2ImageConfig(), linear);
}

pub fn sourceSpatialPoolSelected(kind: ops.BackendKind, cfg: Config, linear: ops.SourceScalarStorage) bool {
    return sourcePixelStorage(kind, cfg) == .bf16 and linear == .bf16;
}

fn sourcePixelStorage(kind: ops.BackendKind, cfg: Config) @import("../ops/kernel_geometry.zig").PixelScaleStorage {
    return if (kind == .cuda and cfg.embedding_gemma2_f32_attention) .bf16 else .f32;
}

fn hfPatchRows(a: std.mem.Allocator, pixel_values: []const f32, cfg: Config, geometry: Geometry, batch: usize, storage: @import("../ops/kernel_geometry.zig").PixelScaleStorage) ![]f32 {
    const patch_dim = cfg.patch_size * cfg.patch_size * 3;
    const patches = try a.alloc(f32, batch * geometry.grid_x * geometry.grid_y * patch_dim);
    for (0..batch) |b| for (0..geometry.grid_y) |gy| for (0..geometry.grid_x) |gx| for (0..cfg.patch_size) |py| for (0..cfg.patch_size) |px| for (0..3) |c| {
        const value = pixel_values[(b * 3 + c) * geometry.height * geometry.width + (gy * cfg.patch_size + py) * geometry.width + gx * cfg.patch_size + px];
        patches[((b * geometry.grid_y * geometry.grid_x + gy * geometry.grid_x + gx) * patch_dim) + (py * cfg.patch_size + px) * 3 + c] = storage.scale(value);
    };
    return patches;
}

fn patchEmbedBatchTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    pixel_values: []const f32,
    geometry: Geometry,
    batch: usize,
) !CT {
    if (store.diffusionSource() or store.metalDiffusionSource()) {
        if (comptime @import("build_options").enable_cuda) if (store.diffusionSource())
            try @import("../ops/cuda/cuda_compute.zig").prepareBf16SourceOperations(cb);
        const rows = batch * geometry.grid_x * geometry.grid_y;
        const width = cfg.patch_size * cfg.patch_size * 3;
        const pixels = try hfPatchRows(allocator, pixel_values, cfg, geometry, batch, .bf16);
        defer allocator.free(pixels);
        const patches = try deviceResidentFromFloat32(cb, pixels, &.{ @intCast(rows), @intCast(width) });
        defer cb.free(patches);
        // The GGUF stores the source linear as an [out, C, Y, X] convolution.
        // Restore [out, Y, X, C] before the BF16 GEMM so K matches the checkpoint.
        const raw = try store.cachedWeightCt("v.patch_embd.weight");
        const shape = [_]i64{ @intCast(cfg.vision_hidden), 3, @intCast(cfg.patch_size), @intCast(cfg.patch_size) };
        const chw = try cb.primReshape(raw, &shape);
        defer cb.free(chw);
        const hwc = try cb.primTranspose(chw, &.{ 0, 2, 3, 1 }, &shape);
        defer cb.free(hwc);
        const weight = try cb.primReshape(hwc, &.{ @intCast(cfg.vision_hidden), @intCast(width) });
        defer cb.free(weight);
        return @import("diffusion_gemma_arithmetic.zig").linear(cb, patches, weight, rows, width, cfg.vision_hidden);
    }
    if (store.gguf == null) {
        // HF's patch linear flattens [patch_y, patch_x, channel]. GGUF's
        // convolution uses [channel, patch_y, patch_x]; preserve the source
        // layout instead of reinterpreting a same-size matrix.
        const patch_count = batch * geometry.grid_x * geometry.grid_y;
        const patch_dim = cfg.patch_size * cfg.patch_size * 3;
        const pixels = try hfPatchRows(allocator, pixel_values, cfg, geometry, batch, sourcePixelStorage(cb.kind(), cfg));
        defer allocator.free(pixels);
        try embeddingGemma2Stage(allocator, "image_patches", pixels);
        const input = try deviceResidentFromFloat32(cb, pixels, &.{ @intCast(patch_count), @intCast(patch_dim) });
        defer cb.free(input);
        const w = try projectorLinearWeightCt(cb, allocator, store, "v.patch_embd.weight", patch_dim, cfg.vision_hidden);
        return sourcePatchProjection(cb, cfg, input, w, geometry, batch);
    }

    // A convolution whose stride is its kernel is one product over patch
    // rows: the rows are gathered on the host in the weight's [C, Y, X] order
    // and take the dense projection kernels instead of the per-output
    // convolution (2,430 patches: about 1 ms against 13 to 19 on an M4 Max).
    // ANTFLY_GEMMA4_PATCH_EMBED_CONV=1 keeps the convolution.
    if (cb.kind() == .metal and cb.vtable.reshapeOp != null and !platform.env.getenvBool("ANTFLY_GEMMA4_PATCH_EMBED_CONV")) {
        const patch = cfg.patch_size;
        const dim = patch * patch * 3;
        const count = batch * geometry.grid_x * geometry.grid_y;
        const rows = try allocator.alloc(f32, count * dim);
        defer allocator.free(rows);
        const plane = geometry.height * geometry.width;
        for (0..batch) |b| for (0..geometry.grid_y) |gy| for (0..geometry.grid_x) |gx| {
            const row = rows[((b * geometry.grid_y + gy) * geometry.grid_x + gx) * dim ..][0..dim];
            for (0..3) |c| for (0..patch) |py| {
                const source = pixel_values[(b * 3 + c) * plane + (gy * patch + py) * geometry.width + gx * patch ..][0..patch];
                for (row[(c * patch + py) * patch ..][0..patch], source) |*out, value| out.* = 2.0 * (value - 0.5);
            };
        };
        const input = try deviceResidentFromFloat32(cb, rows, &.{ @intCast(count), @intCast(dim) });
        defer cb.free(input);
        const raw = try store.cachedWeightCt("v.patch_embd.weight");
        if ((try cb.tensorShapeMatches(raw, &.{ @intCast(cfg.vision_hidden), 3, @intCast(patch), @intCast(patch) })) orelse false) {
            const weight = try cb.primReshape(raw, &.{ @intCast(cfg.vision_hidden), @intCast(dim) });
            defer cb.free(weight);
            return cb.linearNoBias(input, weight, count, dim, cfg.vision_hidden);
        }
    }

    const scaled_pixels = try allocator.dupe(f32, pixel_values);
    defer allocator.free(scaled_pixels);
    for (scaled_pixels) |*value| value.* = 2.0 * (value.* - 0.5);

    const patch_w = try store.cachedWeightCt("v.patch_embd.weight");
    const zero_bias = try allocator.alloc(f32, cfg.vision_hidden);
    defer allocator.free(zero_bias);
    @memset(zero_bias, 0.0);
    const bias_shape = [_]i32{@intCast(cfg.vision_hidden)};
    const bias_ct = try cb.fromFloat32Shape(zero_bias, &bias_shape);
    defer cb.free(bias_ct);

    const pixel_shape = [_]i32{ @intCast(batch), 3, @intCast(geometry.height), @intCast(geometry.width) };
    const pixels_ct = try deviceResidentFromFloat32(cb, scaled_pixels, &pixel_shape);
    defer cb.free(pixels_ct);

    const conv = try cb.conv2d(
        pixels_ct,
        patch_w,
        bias_ct,
        batch,
        3,
        cfg.vision_hidden,
        geometry.height,
        geometry.width,
        cfg.patch_size,
        cfg.patch_size,
        cfg.patch_size,
        cfg.patch_size,
        0,
        0,
        1,
    );
    defer cb.free(conv);
    const patch_count = geometry.grid_x * geometry.grid_y;
    if (cb.vtable.reshapeOp == null or cb.vtable.transposeOp == null) {
        const data = try cb.toFloat32(conv, allocator);
        defer allocator.free(data);
        if (data.len != batch * cfg.vision_hidden * patch_count) return error.InvalidPatchEmbeddingShape;
        const embedded = try allocator.alloc(f32, data.len);
        defer allocator.free(embedded);
        for (0..batch) |b| for (0..cfg.vision_hidden) |channel| for (0..patch_count) |patch| {
            embedded[(b * patch_count + patch) * cfg.vision_hidden + channel] = data[(b * cfg.vision_hidden + channel) * patch_count + patch];
        };
        return cb.fromFloat32Shape(embedded, &.{ @intCast(batch * patch_count), @intCast(cfg.vision_hidden) });
    }
    const layout = [_]i64{ @intCast(batch), @intCast(cfg.vision_hidden), @intCast(patch_count) };
    const rows = try cb.primReshape(conv, &layout);
    defer cb.free(rows);
    const transposed = try cb.primTranspose(rows, &.{ 0, 2, 1 }, &layout);
    defer cb.free(transposed);
    return cb.primReshape(transposed, &.{ @intCast(batch * patch_count), @intCast(cfg.vision_hidden) });
}

fn fillHfPositionRowIds(x_ids: []i64, y_ids: []i64, geometry: Geometry, positions_per_axis: usize) void {
    std.debug.assert(x_ids.len == geometry.grid_x * geometry.grid_y and y_ids.len == x_ids.len);
    for (0..geometry.grid_y) |y| for (0..geometry.grid_x) |x| {
        const token = y * geometry.grid_x + x;
        x_ids[token] = @intCast(x);
        y_ids[token] = @intCast(positions_per_axis + y);
    };
}

test "embeddinggemma2 resident position rows preserve asymmetric x y order" {
    try built_architectures.skipUnless(.gpt);
    const geometry = Geometry{ .width = 6, .height = 4, .grid_x = 3, .grid_y = 2, .pooled_x = 3, .pooled_y = 2 };
    var x_ids: [6]i64 = undefined;
    var y_ids: [6]i64 = undefined;
    fillHfPositionRowIds(&x_ids, &y_ids, geometry, 8);
    try std.testing.expectEqualSlices(i64, &.{ 0, 1, 2, 0, 1, 2 }, &x_ids);
    try std.testing.expectEqualSlices(i64, &.{ 8, 8, 8, 9, 9, 9 }, &y_ids);
}

/// HF positions are axis-first. Gather only the x/y rows needed by this
/// frame and add their sum on device, preserving the host addition order.
fn beginVisionBoundary(cb: *const ComputeBackend, store: *const ProjectorWeights, cfg: Config) !Submission {
    return Submission.beginIfNeeded(cb, cb.kind() == .metal and visionFollowup(cb, store, cfg) and
        !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_VISION_BOUNDARY_FRAMES"));
}

fn addPositionEmbeddingsDevice(cb: *const ComputeBackend, allocator: std.mem.Allocator, patches: CT, positions: CT, hidden: usize, geometry: Geometry) !CT {
    const shape = try cb.tensorShape(positions, allocator);
    defer allocator.free(shape);
    if (shape.len != 3 or shape[0] != 2 or shape[1] <= 0 or shape[2] != @as(i64, @intCast(hidden))) return error.InvalidPositionEmbeddingShape;
    const per_axis: usize = @intCast(shape[1]);
    if (geometry.grid_x > per_axis or geometry.grid_y > per_axis) return error.InvalidPositionEmbeddingShape;
    const rows = geometry.batches * geometry.grid_x * geometry.grid_y;
    if (!(try cb.tensorShapeMatches(patches, &.{ @intCast(rows), @intCast(hidden) }) orelse false)) return error.InvalidPositionEmbeddingShape;
    if (cb.kind() == .native) if (try cb.hostFloat32Read(patches)) |input| if (try cb.hostFloat32Read(positions)) |table| {
        if (input.len != rows * hidden or table.len != 2 * per_axis * hidden) return error.InvalidPositionEmbeddingShape;
        const result = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(hidden) })) orelse return error.UnsupportedPrimitiveOp;
        errdefer cb.free(result);
        const target = (try cb.hostFloat32Write(result)) orelse return error.UnsupportedPrimitiveOp;
        // Portable SIMD preserves the reference's (x + y) + patch ordering.
        for (0..rows) |row| {
            const xbase = (row % geometry.grid_x) * hidden;
            const ybase = (per_axis + (row / geometry.grid_x) % geometry.grid_y) * hidden;
            const base = row * hidden;
            var h: usize = 0;
            while (h + 8 <= hidden) : (h += 8) {
                const x: @Vector(8, f32) = table[xbase + h ..][0..8].*;
                const y: @Vector(8, f32) = table[ybase + h ..][0..8].*;
                const patch: @Vector(8, f32) = input[base + h ..][0..8].*;
                target[base + h ..][0..8].* = patch + (x + y);
            }
            for (h..hidden) |tail| target[base + tail] = input[base + tail] + (table[xbase + tail] + table[ybase + tail]);
        }
        return result;
    };
    if (hidden == 768) if (try @import("../ops/metal_compute.zig").MetalCompute.videoPosition(cb, patches, positions, rows, geometry.grid_x, geometry.grid_y, per_axis)) |result| return result;
    const x = try allocator.alloc(i64, rows);
    defer allocator.free(x);
    const y = try allocator.alloc(i64, rows);
    defer allocator.free(y);
    for (0..rows) |i| {
        x[i] = @intCast(i % geometry.grid_x);
        y[i] = std.math.cast(i64, per_axis + (i / geometry.grid_x) % geometry.grid_y) orelse return error.InvalidPositionEmbeddingShape;
    }
    var frame = try Submission.beginIfNeeded(cb, cb.kind() == .metal and
        !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_VISION_FOLLOWUP") and
        !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_VISION_BOUNDARY_FRAMES"));
    defer frame.deinit();
    const xp = try cb.embeddingLookup(positions, x, rows, hidden);
    defer cb.free(xp);
    const yp = try cb.embeddingLookup(positions, y, rows, hidden);
    defer cb.free(yp);
    const offsets = try cb.add(xp, yp);
    defer cb.free(offsets);
    const result = try cb.add(patches, offsets);
    errdefer cb.free(result);
    try frame.finishWithActivationViews();
    return result;
}

fn addPositionEmbeddings(
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    patch_embeddings: []const f32,
    geometry: Geometry,
) ![]f32 {
    const patch_count = geometry.batches * geometry.grid_x * geometry.grid_y;
    const out = try allocator.alloc(f32, patch_count * cfg.vision_hidden);
    @memcpy(out, patch_embeddings);
    errdefer allocator.free(out);
    try addPositionEmbeddingsInPlace(allocator, store, cfg, out, geometry);
    return out;
}

fn addPositionEmbeddingsInPlace(
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    patch_embeddings: []f32,
    geometry: Geometry,
) !void {
    if (store.gguf == null and cfg.embedding_gemma2_f32_attention) {
        const table = try store.cb.getEmbeddingWeight("vision_tower.patch_embedder.position_embedding_table");
        defer store.cb.free(table);
        const source = try store.cb.fromFloat32Shape(patch_embeddings, &.{ @intCast(geometry.batches * geometry.grid_x * geometry.grid_y), @intCast(cfg.vision_hidden) });
        defer store.cb.free(source);
        const positioned = try addPositionEmbeddingsDevice(store.cb, allocator, source, table, cfg.vision_hidden, geometry);
        defer store.cb.free(positioned);
        const data = try store.cb.toFloat32(positioned, allocator);
        defer allocator.free(data);
        @memcpy(patch_embeddings, data);
        return;
    }
    var pos = try store.tensorF32("v.position_embd.weight");
    defer pos.deinit();
    const hidden_first = pos.shape.len == 3 and
        pos.shape[0] == @as(i64, @intCast(cfg.vision_hidden)) and
        pos.shape[2] == 2;
    const axis_first = pos.shape.len == 3 and
        pos.shape[0] == 2 and
        pos.shape[2] == @as(i64, @intCast(cfg.vision_hidden));
    if (!hidden_first and !axis_first) {
        return error.InvalidPositionEmbeddingShape;
    }
    const positions_per_axis: usize = @intCast(pos.shape[1]);
    if (geometry.grid_x > positions_per_axis or geometry.grid_y > positions_per_axis) {
        return error.InvalidPositionEmbeddingShape;
    }

    const patch_count = geometry.batches * geometry.grid_x * geometry.grid_y;
    if (patch_embeddings.len != patch_count * cfg.vision_hidden) return error.InvalidPositionEmbeddingShape;
    for (0..patch_count) |patch_idx| {
        const x = patch_idx % geometry.grid_x;
        const y = (patch_idx / geometry.grid_x) % geometry.grid_y;
        const dst = patch_idx * cfg.vision_hidden;
        for (0..cfg.vision_hidden) |h| {
            patch_embeddings[dst + h] += positionEmbeddingValue(pos.data, cfg.vision_hidden, positions_per_axis, 0, x, h, hidden_first) +
                positionEmbeddingValue(pos.data, cfg.vision_hidden, positions_per_axis, 1, y, h, hidden_first);
        }
    }
}

fn positionEmbeddingValue(
    data: []const f32,
    hidden: usize,
    positions_per_axis: usize,
    axis: usize,
    position: usize,
    h: usize,
    hidden_first: bool,
) f32 {
    return if (hidden_first)
        data[(h * positions_per_axis + position) * 2 + axis]
    else
        data[(axis * positions_per_axis + position) * hidden + h];
}

test "gemma4 position embedding indexes GGUF-normalized layouts" {
    try built_architectures.skipUnless(.gpt);
    const hidden: usize = 3;
    const positions: usize = 4;
    const axis_hidden_raw = [_]f32{
        100, 101, 102, 110, 111, 112, 120, 121, 122, 130, 131, 132,
        200, 201, 202, 210, 211, 212, 220, 221, 222, 230, 231, 232,
    };
    try std.testing.expectEqual(@as(f32, 111), positionEmbeddingValue(&axis_hidden_raw, hidden, positions, 0, 1, 1, false));
    try std.testing.expectEqual(@as(f32, 221), positionEmbeddingValue(&axis_hidden_raw, hidden, positions, 1, 2, 1, false));

    const hidden_axis_raw = [_]f32{
        100, 200, 110, 210, 120, 220, 130, 230,
        101, 201, 111, 211, 121, 221, 131, 231,
        102, 202, 112, 212, 122, 222, 132, 232,
    };
    try std.testing.expectEqual(@as(f32, 111), positionEmbeddingValue(&hidden_axis_raw, hidden, positions, 0, 1, 1, true));
    try std.testing.expectEqual(@as(f32, 221), positionEmbeddingValue(&hidden_axis_raw, hidden, positions, 1, 2, 1, true));
}

test "gemma4 12b real mmproj optional projector smoke" {
    try built_architectures.skipUnless(.gpt);
    const native_compute = @import("../ops/native_compute.zig");
    const compat = @import("../io/compat.zig");

    const mmproj_path = platform.env.getenvSlice("ANTFLY_GEMMA4_12B_MMPROJ_PATH") orelse return error.SkipZigTest;
    const image_path = platform.env.getenvSlice("ANTFLY_GEMMA4_12B_IMAGE_PATH");
    const audio_path = platform.env.getenvSlice("ANTFLY_GEMMA4_12B_AUDIO_PATH");
    if (image_path == null and audio_path == null) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    var store = try tensor_store_mod.GgufStore.initAbsolute(allocator, mmproj_path);
    defer store.tensorStore().deinit();

    var weight_store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_compute.deinitPrefetchQueue(&weight_store);
    var compute = native_compute.NativeCompute.init(allocator, &weight_store, null);
    defer compute.deinit();
    var cb = compute.computeBackend();

    if (image_path) |path| {
        const image_bytes = try std.Io.Dir.cwd().readFileAlloc(compat.testingIo(), path, allocator, .limited(64 * 1024 * 1024));
        defer allocator.free(image_bytes);
        var projected = try encodeProjectedImagesFromStore(&cb, allocator, store, &.{image_bytes});
        defer projected.deinit();

        try std.testing.expectEqual(@as(usize, 1), projected.tokens_per_image.len);
        try std.testing.expect(projected.tokens_per_image[0] > 0);
        try std.testing.expectEqual(projected.tokens_per_image[0] * projected.hidden_size, projected.embeddings.len);
    }

    if (audio_path) |path| {
        const audio_bytes = try std.Io.Dir.cwd().readFileAlloc(compat.testingIo(), path, allocator, .limited(128 * 1024 * 1024));
        defer allocator.free(audio_bytes);
        var projected = try encodeProjectedAudioFromStore(&cb, allocator, store, &.{audio_bytes});
        defer projected.deinit();

        try std.testing.expectEqual(@as(usize, 1), projected.tokens_per_audio.len);
        try std.testing.expect(projected.tokens_per_audio[0] > 0);
        try std.testing.expectEqual(projected.tokens_per_audio[0] * projected.hidden_size, projected.embeddings.len);
    }
}

/// Diagnostic pass only: flush at phase boundaries and report synchronized
/// command-buffer GPU time separately from CPU wall and transfer observations.
const VisionProfile = struct {
    enabled: bool,
    layer: usize,
    gpu_ns: u128,
    clock_ns: u64,
    downloads: u64,

    fn init(cb: *const ComputeBackend, layer: usize) VisionProfile {
        const enabled = platform.env.getenvBool("ANTFLY_GEMMA4_VISION_PROFILE");
        const stats = if (enabled) cb.debugTimingSnapshot().provider else @import("../ops/ops.zig").NativeQuantTimingStats{};
        return .{ .enabled = enabled, .layer = layer, .gpu_ns = stats.decoder_runtime_frame_gpu_nanos, .clock_ns = if (enabled) platform.time.monotonicNs() else 0, .downloads = if (enabled and cb.kind() == .cuda) cb.trainingRuntimeStats().d2h_bytes else stats.metal_tensor_host_mirror_download_bytes };
    }

    fn phase(self: *VisionProfile, cb: *const ComputeBackend, label: []const u8) !void {
        if (!self.enabled) return;
        if (cb.isDirect(.metal) and cb.decoderRuntimeHasActiveFrame()) try cb.decoderRuntimeFlushActiveFrame();
        if (comptime @import("build_options").enable_cuda) {
            if (cb.isDirect(.cuda)) {
                const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
                try compute.ctx.synchronize();
            }
        }
        const stats = cb.debugTimingSnapshot().provider;
        const clock = platform.time.monotonicNs();
        const downloads = if (cb.kind() == .cuda) cb.trainingRuntimeStats().d2h_bytes else stats.metal_tensor_host_mirror_download_bytes;
        if (cb.kind() == .cuda) {
            std.debug.print("gemma4-vision-profile layer={d} phase={s} wall_ns={d} download_bytes={d}\n", .{ self.layer, label, clock -| self.clock_ns, downloads -| self.downloads });
        } else {
            std.debug.print("gemma4-vision-profile layer={d} phase={s} wall_ns={d} gpu_ns={d} download_bytes={d}\n", .{ self.layer, label, clock -| self.clock_ns, stats.decoder_runtime_frame_gpu_nanos -| self.gpu_ns, downloads -| self.downloads });
        }
        self.gpu_ns = stats.decoder_runtime_frame_gpu_nanos;
        self.clock_ns = clock;
        self.downloads = downloads;
    }
};

fn visionFollowup(cb: *const ComputeBackend, store: *const ProjectorWeights, cfg: Config) bool {
    return cb.kind() == .metal and store.gguf == null and cfg.embedding_gemma2_f32_attention and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_VISION_FOLLOWUP") and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_METAL_DISABLE_FOLLOWUP");
}

fn visionNorm(cb: *const ComputeBackend, cfg: Config, store: *ProjectorWeights, input: CT, residual: ?CT, index: usize) !CT {
    if (visionFollowup(cb, store, cfg)) {
        if (cb.vtable.embeddingVisionNorm) |run| if (try run(cb.ptr, input, residual, cfg.layer_norm_eps, index)) |out| return out;
    }
    if (cfg.require_prepared_vision) return error.PreparedVisionUnavailable;
    var name: [128]u8 = undefined;
    const suffix = switch (index % 4) {
        0 => "ln1",
        1 => "attn_post_norm",
        2 => "ln2",
        else => "ffn_post_norm",
    };
    const weight = try store.cachedWeightCt(try std.fmt.bufPrint(&name, "v.blk.{d}.{s}.weight", .{ index / 4, suffix }));
    if (visionFollowup(cb, store, cfg)) {
        if (residual) |res| if (try cb.rmsNormResidual(input, weight, res, cfg.vision_hidden, cfg.layer_norm_eps, 1, 1)) |out| return out;
    }
    if (store.diffusionSource() or store.metalDiffusionSource()) {
        const normed = try @import("diffusion_gemma_vision.zig").normalize(cb, input, weight, cfg.vision_hidden, cfg.layer_norm_eps);
        if (residual) |res| {
            defer cb.free(normed);
            return publishSourceStoredTensor(cb, .bf16, try cb.add(res, normed));
        }
        return normed;
    }
    const normalized = try cb.rmsNorm(input, weight, cfg.vision_hidden, cfg.layer_norm_eps);
    if (residual) |res| {
        defer cb.free(normalized);
        return cb.add(res, normalized);
    }
    return normalized;
}

fn encoderBlockBatch(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    input: CT,
    geometry: Geometry,
    layer: usize,
    batch: usize,
    rotary: ?*AxialRotaryTables,
) !CT {
    const total = batch * geometry.grid_x * geometry.grid_y;
    var buf: [128]u8 = undefined;

    // One owned command frame per vision layer amortizes dispatch/wait costs.
    // Existing active-frame owners retain their boundary. Runtime frame leases
    // keep freed producer buffers alive until completion or cancellation. The
    // frame streams at each phase, so the device starts on the layer while
    // the host encodes the rest of it.
    var frame = try Submission.beginIfNeeded(cb, cb.kind() == .metal and !store.metalDiffusionSource());
    defer frame.deinit();
    var profile = VisionProfile.init(cb, layer);

    const normed1 = try visionNorm(cb, cfg, store, input, null, layer * 4);
    defer cb.free(normed1);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "attn_norm", normed1);

    try profile.phase(cb, "attention_pre_norm");
    if (frame.owns) cb.decoderRuntimeStreamFrame();
    const attn = try selfAttentionBatch(cb, allocator, store, cfg, normed1, geometry, layer, &buf, batch, &profile, rotary);
    defer cb.free(attn);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "attn_out", attn);
    const res1 = try visionNorm(cb, cfg, store, attn, input, layer * 4 + 1);
    errdefer cb.free(res1);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "attn_residual", res1);

    const normed2 = try visionNorm(cb, cfg, store, res1, null, layer * 4 + 2);
    defer cb.free(normed2);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "ffn_norm", normed2);

    try profile.phase(cb, "attention_post_norm_residual");
    if (frame.owns) cb.decoderRuntimeStreamFrame();
    const ffn = try feedForward(cb, allocator, store, cfg, normed2, total, layer, &buf);
    defer cb.free(ffn);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "ffn_out", ffn);
    try profile.phase(cb, "ffn");
    if (frame.owns) cb.decoderRuntimeStreamFrame();
    const res2 = try visionNorm(cb, cfg, store, ffn, res1, layer * 4 + 3);
    errdefer cb.free(res2);
    try profile.phase(cb, "ffn_post_norm_residual");
    if (frame.owns) {
        try frame.finish();
        // HF model-owned slots retain immutable weights, not each completed
        // layer's activations. Retire MPS views at the same boundary as the
        // backbone; otherwise every vision layer pins its large MLP buffers.
        if (store.gguf == null) try cb.releaseFrameActivationViews();
    }
    cb.free(res1);
    return res2;
}

fn selfAttentionBatch(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    input: CT,
    geometry: Geometry,
    layer: usize,
    buf: *[128]u8,
    batch: usize,
    profile: *VisionProfile,
    rotary: ?*AxialRotaryTables,
) !CT {
    const sequence = geometry.grid_x * geometry.grid_y;
    const total = batch * sequence;
    const head_dim = cfg.vision_hidden / cfg.head_count;

    if (rotary) |tables| {
        const source = @import("diffusion_gemma_vision.zig");
        var projected: [3]CT = undefined;
        var count: usize = 0;
        defer for (projected[0..count]) |t| cb.free(t);
        const projections = [_][]const u8{ "attn_q", "attn_k", "attn_v" };
        // One packed input serves the three projections (same bits; `=0`
        // packs it per projection).
        const shared = if (platform.env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_SHARE_VISION_QKV_INPUT", true))
            try tryUnclippedSourceProjections(3, cb, allocator, store, input, total, cfg.vision_hidden, cfg.vision_hidden, layer, projections)
        else
            null;
        defer if (shared) |values| for (values) |value| cb.free(value);
        if (shared != null) try profile.phase(cb, "attention_qkv_linear");
        for (projections, 0..) |name, index| {
            const raw = if (shared) |values| values[index] else try linearNoBiasMaybeClipped(cb, allocator, store, input, try fmt(buf, "v.blk.{d}.{s}", .{ layer, name }), total, cfg.vision_hidden, cfg.vision_hidden);
            defer if (shared == null) cb.free(raw);
            if (diffusionVisionTraceLayer(layer)) try diffusionVisionTestStage(cb, allocator, store, try fmt(buf, "layer{d}_{s}_linear", .{ layer, name }), raw);
            const weight = if (index < 2) try store.cachedWeightCt(try fmt(buf, "v.blk.{d}.{s}_norm.weight", .{ layer, name })) else null;
            const normed = try source.normalizeHeads(cb, raw, weight, total, cfg.head_count, head_dim, cfg.layer_norm_eps);
            if (diffusionVisionTraceLayer(layer)) {
                diffusionVisionTestStage(cb, allocator, store, try fmt(buf, "layer{d}_{s}_normalized", .{ layer, name }), normed) catch |err| {
                    cb.free(normed);
                    return err;
                };
            }
            projected[count] = if (index < 2) rotated: {
                defer cb.free(normed);
                break :rotated try tables.rotate(cb, normed, batch, cfg.head_count);
            } else normed;
            count += 1;
            try profile.phase(cb, name);
            if (diffusionVisionTraceLayer(layer)) try diffusionVisionTestStage(cb, allocator, store, try fmt(buf, "layer{d}_{s}_operand", .{ layer, name }), projected[count - 1]);
        }
        const mixed = try source.attend(cb, allocator, projected[0], projected[1], projected[2], batch, sequence, cfg.maxPatchCount(), cfg.head_count, head_dim);
        defer cb.free(mixed);
        try profile.phase(cb, "attention");
        try diffusionVisionLayerStage(cb, allocator, store, layer, "attention_mixed", mixed);
        return linearNoBiasMaybeClipped(cb, allocator, store, mixed, try fmt(buf, "v.blk.{d}.attn_out", .{layer}), total, cfg.vision_hidden, cfg.vision_hidden);
    }
    // EmbeddingGemma2 vision linears have no clipping or biases. The backend
    // may cache one admitted packed QKV projection for this immutable model.
    const direct_heads = if (visionFollowup(cb, store, cfg) and cb.vtable.embeddingVisionQKV != null) blk: {
        const params = visionNormRopeParams(total, cfg.vision_hidden, head_dim, geometry, cfg.layer_norm_eps, cfg.rope_theta, true) orelse break :blk null;
        break :blk try cb.vtable.embeddingVisionQKV.?(cb.ptr, input, layer, params);
    } else null;
    if (cfg.require_prepared_vision and direct_heads == null) return error.PreparedVisionUnavailable;
    var packed_qkv: ?@import("../ops/ops.zig").LinearTripleResult = if (direct_heads) |heads| .{ .first = heads.first, .second = heads.second, .third = heads.third } else null;
    if (direct_heads == null and cfg.embedding_gemma2_f32_attention and store.gguf == null) {
        var names: [3][128]u8 = undefined;
        const q_name = try std.fmt.bufPrint(&names[0], "vision_tower.encoder.layers.{d}.self_attn.q_proj.linear.weight", .{layer});
        const k_name = try std.fmt.bufPrint(&names[1], "vision_tower.encoder.layers.{d}.self_attn.k_proj.linear.weight", .{layer});
        const v_name = try std.fmt.bufPrint(&names[2], "vision_tower.encoder.layers.{d}.self_attn.v_proj.linear.weight", .{layer});
        packed_qkv = try cb.linearTripleNoBiasNamed(input, .{ q_name, k_name, v_name }, total, cfg.vision_hidden, cfg.vision_hidden);
    }
    var remaining_k = if (packed_qkv) |triple| @as(?CT, triple.second) else null;
    defer if (remaining_k) |tensor| cb.free(tensor);
    var remaining_v = if (packed_qkv) |triple| @as(?CT, triple.third) else null;
    defer if (remaining_v) |tensor| cb.free(tensor);
    var q = if (packed_qkv) |triple| triple.first else try linearNoBiasMaybeClipped(cb, allocator, store, input, try fmt(buf, "v.blk.{d}.attn_q", .{layer}), total, cfg.vision_hidden, cfg.vision_hidden);
    defer cb.free(q);
    if (direct_heads == null) {
        const q_norm_w = try store.cachedWeightCt(try fmt(buf, "v.blk.{d}.attn_q_norm.weight", .{layer}));
        const normed = try rmsNormHeadChunksAnd2dRope(cb, allocator, q, q_norm_w, total, cfg.vision_hidden, head_dim, geometry, cfg.layer_norm_eps, cfg.rope_theta, true);
        cb.free(q);
        q = normed;
    }

    try profile.phase(cb, "q_projection_norm_rope");
    var k = remaining_k orelse try linearNoBiasMaybeClipped(cb, allocator, store, input, try fmt(buf, "v.blk.{d}.attn_k", .{layer}), total, cfg.vision_hidden, cfg.vision_hidden);
    remaining_k = null;
    defer cb.free(k);
    if (direct_heads == null) {
        const k_norm_w = try store.cachedWeightCt(try fmt(buf, "v.blk.{d}.attn_k_norm.weight", .{layer}));
        const normed = try rmsNormHeadChunksAnd2dRope(cb, allocator, k, k_norm_w, total, cfg.vision_hidden, head_dim, geometry, cfg.layer_norm_eps, cfg.rope_theta, false);
        cb.free(k);
        k = normed;
    }

    try profile.phase(cb, "k_projection_norm_rope");
    var v = remaining_v orelse try linearNoBiasMaybeClipped(cb, allocator, store, input, try fmt(buf, "v.blk.{d}.attn_v", .{layer}), total, cfg.vision_hidden, cfg.vision_hidden);
    remaining_v = null;
    defer cb.free(v);
    if (direct_heads == null) {
        const normed = try rmsNormHeadChunksNoScale(cb, allocator, v, total, cfg.vision_hidden, head_dim, cfg.layer_norm_eps);
        cb.free(v);
        v = normed;
    }

    try profile.phase(cb, "v_projection_norm");
    // Cohorts have equal grids and no padded patch rows. An all-valid mask
    // unnecessarily prevents Metal's model-scoped Flash dispatch.
    const attn = if (store.huggingface and cb.kind() == .cuda)
        (try cb.tryScaledDotProductAttentionEmbeddingGemma2Vision(q, k, v, batch, sequence, cfg.head_count, head_dim)) orelse
            try cb.scaledDotProductAttentionQwen3VlVision(q, k, v, batch, sequence, cfg.head_count, head_dim)
    else if (cfg.embedding_gemma2_f32_attention)
        try cb.scaledDotProductAttentionEmbeddingGemma2Vision(q, k, v, batch, sequence, cfg.head_count, head_dim)
    else if (cb.kind() == .cuda and cfg.video_batch_after_first)
        try cb.scaledDotProductAttentionUnmaskedVideoBatch(q, k, v, batch, sequence, cfg.head_count, head_dim)
    else if (cb.kind() == .cuda)
        try cb.scaledDotProductAttentionUnmaskedReduced(q, k, v, batch, sequence, cfg.head_count, head_dim)
    else
        try cb.scaledDotProductAttentionUnmaskedF32(q, k, v, batch, sequence, cfg.head_count, head_dim);
    defer cb.free(attn);
    try profile.phase(cb, "attention");

    return linearNoBiasMaybeClipped(cb, allocator, store, attn, try fmt(buf, "v.blk.{d}.attn_out", .{layer}), total, cfg.vision_hidden, cfg.vision_hidden);
}

fn visionNormRopeParams(rows: usize, hidden: usize, head_dim: usize, geometry: Geometry, eps: f32, theta: f32, compensate: bool) ?@import("../ops/ops.zig").VisionNormRopeParams {
    if (head_dim == 0 or head_dim % 4 != 0 or hidden % head_dim != 0) return null;
    return .{ .rows = std.math.cast(u32, rows) orelse return null, .hidden = std.math.cast(u32, hidden) orelse return null, .head_dim = std.math.cast(u32, head_dim) orelse return null, .grid_x = std.math.cast(u32, geometry.grid_x) orelse return null, .grid_y = std.math.cast(u32, geometry.grid_y) orelse return null, .eps = eps, .theta = theta, .scale = if (compensate) @sqrt(@as(f32, @floatFromInt(head_dim))) else 1 };
}

fn rmsNormHeadChunksAnd2dRope(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    input: CT,
    weight: CT,
    rows: usize,
    hidden: usize,
    head_dim: usize,
    geometry: Geometry,
    eps: f32,
    rope_theta: f32,
    compensate_sdpa_scale: bool,
) !CT {
    if (visionNormRopeParams(rows, hidden, head_dim, geometry, eps, rope_theta, compensate_sdpa_scale)) |params| {
        if (try cb.visionNormRope(input, weight, params)) |output| return output;
    }
    if (head_dim % 4 == 0 and cb.vtable.visionRope != null and cb.vtable.reshapeOp != null and cb.vtable.transposeOp != null and cb.vtable.multiplyScalar != null) {
        const chunks = try cb.primReshape(input, &.{ @intCast(rows * (hidden / head_dim)), @intCast(head_dim) });
        defer cb.free(chunks);
        const normed = try cb.rmsNorm(chunks, weight, head_dim, eps);
        defer cb.free(normed);
        const layout = [_]i64{ @intCast(rows), @intCast(hidden / head_dim), 2, 2, @intCast(head_dim / 4) };
        const shaped = try cb.primReshape(normed, &layout);
        defer cb.free(shaped);
        const reordered = try cb.primTranspose(shaped, &.{ 0, 1, 3, 2, 4 }, &layout);
        defer cb.free(reordered);
        const flat = try cb.primReshape(reordered, &.{ @intCast(rows), @intCast(hidden) });
        defer cb.free(flat);
        const positions = try allocator.alloc(u32, 2 * rows);
        defer allocator.free(positions);
        for (0..rows) |row| {
            positions[row] = @intCast(row % geometry.grid_x);
            positions[rows + row] = @intCast((row / geometry.grid_x) % geometry.grid_y);
        }
        const rotated = try cb.visionRope(flat, rows, head_dim, rope_theta, positions) orelse return error.UnsupportedResidentGemma4Vision;
        defer cb.free(rotated);
        const rotated_shape = try cb.primReshape(rotated, &layout);
        defer cb.free(rotated_shape);
        const restored = try cb.primTranspose(rotated_shape, &.{ 0, 1, 3, 2, 4 }, &layout);
        defer cb.free(restored);
        const result = try cb.primReshape(restored, &.{ @intCast(rows), @intCast(hidden) });
        if (!compensate_sdpa_scale) return result;
        defer cb.free(result);
        return try cb.multiplyScalar(result, @sqrt(@as(f32, @floatFromInt(head_dim)))) orelse error.UnsupportedResidentGemma4Vision;
    }
    const input_data = try cb.toFloat32(input, allocator);
    defer allocator.free(input_data);
    const weight_data = try cb.toFloat32(weight, allocator);
    defer allocator.free(weight_data);
    if (input_data.len != rows * hidden or weight_data.len != head_dim) return error.InvalidTensorShape;
    activations.rmsNorm(input_data, weight_data, head_dim, eps);
    apply2dRope(input_data, rows, hidden, head_dim, geometry, rope_theta, compensate_sdpa_scale);
    const shape = [_]i32{ @intCast(rows), @intCast(hidden) };
    return cb.fromFloat32Shape(input_data, &shape);
}

fn rmsNormHeadChunksNoScale(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    input: CT,
    rows: usize,
    hidden: usize,
    head_dim: usize,
    eps: f32,
) !CT {
    if (cb.vtable.reshapeOp != null) {
        const chunks = try cb.primReshape(input, &.{ @intCast(rows * (hidden / head_dim)), @intCast(head_dim) });
        defer cb.free(chunks);
        const normed = try rmsNormNoScaleCt(cb, allocator, chunks, rows * (hidden / head_dim), head_dim, eps);
        defer cb.free(normed);
        return cb.primReshape(normed, &.{ @intCast(rows), @intCast(hidden) });
    }
    const input_data = try cb.toFloat32(input, allocator);
    defer allocator.free(input_data);
    if (input_data.len != rows * hidden) return error.InvalidTensorShape;
    const ones = try allocator.alloc(f32, head_dim);
    defer allocator.free(ones);
    @memset(ones, 1.0);
    activations.rmsNorm(input_data, ones, head_dim, eps);
    const shape = [_]i32{ @intCast(rows), @intCast(hidden) };
    return cb.fromFloat32Shape(input_data, &shape);
}

fn apply2dRope(
    data: []f32,
    rows: usize,
    hidden: usize,
    head_dim: usize,
    geometry: Geometry,
    rope_theta: f32,
    compensate_sdpa_scale: bool,
) void {
    const ndim: usize = 2;
    const channels_per_dim = 2 * (head_dim / (2 * ndim));
    if (channels_per_dim == 0) return;
    const half = channels_per_dim / 2;
    const spatial_dim = head_dim / 2;
    const heads = hidden / head_dim;
    const q_scale: f32 = if (compensate_sdpa_scale) @sqrt(@as(f32, @floatFromInt(head_dim))) else 1.0;

    for (0..rows) |token| {
        const x: f32 = @floatFromInt(token % geometry.grid_x);
        const y: f32 = @floatFromInt((token / geometry.grid_x) % geometry.grid_y);
        const positions = [2]f32{ x, y };
        for (0..heads) |head| {
            const base = token * hidden + head * head_dim;
            for (0..ndim) |axis| {
                const part = axis * channels_per_dim;
                var j: usize = 0;
                while (j < half) : (j += 1) {
                    const exponent = @as(f32, @floatFromInt(j * 2)) / @as(f32, @floatFromInt(spatial_dim));
                    const inv_freq = 1.0 / std.math.pow(f32, rope_theta, exponent);
                    const angle = positions[axis] * inv_freq;
                    const cos_v = @cos(angle);
                    const sin_v = @sin(angle);
                    const a_idx = base + part + j;
                    const b_idx = base + part + half + j;
                    const a = data[a_idx];
                    const b = data[b_idx];
                    data[a_idx] = (a * cos_v - b * sin_v) * q_scale;
                    data[b_idx] = (b * cos_v + a * sin_v) * q_scale;
                }
            }
        }
    }
}

fn tryUnclippedSourceProjections(
    comptime count: usize,
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    input: CT,
    rows: usize,
    width: usize,
    columns: usize,
    layer: usize,
    names: [count][]const u8,
) !?[count]CT {
    if (comptime !@import("build_options").enable_cuda) return null;
    if (cb.kind() != .cuda or !store.diffusionSource()) return null;
    const owner = store.owner orelse return null;
    var weights: [count]CT = undefined;
    for (names, &weights) |projection, *weight| {
        var prefix_buf: [128]u8 = undefined;
        const prefix = try std.fmt.bufPrint(&prefix_buf, "v.blk.{d}.{s}", .{ layer, projection });
        const bounds = (try owner.clampSpec(prefix)) orelse return null;
        if (bounds.clipsInput() or bounds.clipsOutput()) return null;
        var weight_buf: [128]u8 = undefined;
        const name = try std.fmt.bufPrint(&weight_buf, "{s}.weight", .{prefix});
        weight.* = try projectorLinearWeightCt(cb, allocator, store, name, width, columns);
    }
    const cache_workspace = @import("diffusion_gemma_arithmetic.zig").cacheCudaVisionLinearWorkspace();
    const result = try @import("../ops/cuda/cuda_compute.zig").sourceLinearSharedInput(count, cb, input, weights, rows, width, columns, cache_workspace);
    if (result != null and platform.env.getenvBool("ANTFLY_GEMMA4_VISION_PROFILE"))
        std.log.info("shared BF16 vision input projections={d} rows={d}", .{ count, rows });
    return result;
}

// The CUDA paired BF16 path packs the shared input once for both GEMMs.
fn tryVisionGateUpPair(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, input: CT, total: usize, layer: usize) !?ops.LinearNoBiasPairResult {
    if (store.diffusionSource()) {
        // Same bits as two separate projections; `=0` packs the input twice.
        if (!platform.env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_SHARE_VISION_GATE_UP_INPUT", true)) return null;
        const pair = (try tryUnclippedSourceProjections(2, cb, allocator, store, input, total, cfg.vision_hidden, cfg.intermediate_size, layer, .{ "ffn_gate", "ffn_up" })) orelse return null;
        return .{ .first = pair[0], .second = pair[1] };
    }
    if (cb.kind() != .cuda or store.gguf == null or cfg.embedding_gemma2_f32_attention or
        !platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_VIDEO_PAIR_GATE_UP") or audioHostOps().clamp) return null;
    const owner = store.owner orelse return null;
    var names: [2][128]u8 = undefined;
    var weights: [2]CT = undefined;
    for ([_][]const u8{ "ffn_gate", "ffn_up" }, 0..) |projection, index| {
        var prefix_buf: [128]u8 = undefined;
        const prefix = try std.fmt.bufPrint(&prefix_buf, "v.blk.{d}.{s}", .{ layer, projection });
        const bounds = (try owner.clampSpec(prefix)) orelse return null;
        if (bounds.clipsInput() or bounds.clipsOutput()) return null;
        const name = try std.fmt.bufPrint(&names[index], "{s}.weight", .{prefix});
        weights[index] = try projectorLinearWeightCt(cb, allocator, store, name, cfg.vision_hidden, cfg.intermediate_size);
    }
    return try cb.linearNoBiasPair(input, weights[0], weights[1], total, cfg.vision_hidden, cfg.intermediate_size);
}

fn feedForward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    cfg: Config,
    input: CT,
    total: usize,
    layer: usize,
    buf: *[128]u8,
) !CT {
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const select_cuda_layer = @import("build_options").enable_cuda and cb.kind() == .cuda and
        total == 2268 and cfg.vision_hidden == 1152 and cfg.intermediate_size == 4304 and !store.diffusionSource();
    const previous_layer = if (select_cuda_layer) cuda.setVideoFfnProjectionLayer(layer) else null;
    defer if (select_cuda_layer) {
        _ = cuda.setVideoFfnProjectionLayer(previous_layer);
    };
    if (visionFollowup(cb, store, cfg)) if (try cb.runEmbeddingVisionFFN(input, layer)) |out| return out;
    if (cfg.require_prepared_vision) return error.PreparedVisionUnavailable;
    if (cfg.embedding_gemma2_f32_attention and store.gguf == null) {
        var names: [2][128]u8 = undefined;
        if (try cb.linearPackedNamed(input, &.{
            try std.fmt.bufPrint(&names[0], "vision_tower.encoder.layers.{d}.mlp.gate_proj.linear.weight", .{layer}),
            try std.fmt.bufPrint(&names[1], "vision_tower.encoder.layers.{d}.mlp.up_proj.linear.weight", .{layer}),
        }, &.{ cfg.intermediate_size, cfg.intermediate_size }, total, cfg.vision_hidden)) |packed_rows| {
            defer cb.free(packed_rows);
            const product = blk: {
                if (cb.vtable.packedGeluMultiply) |op| if (try op(cb.ptr, packed_rows, total, cfg.intermediate_size)) |result| break :blk result;
                const gate = try cb.sliceLastDim(packed_rows, 0, cfg.intermediate_size);
                defer cb.free(gate);
                const up = try cb.sliceLastDim(packed_rows, cfg.intermediate_size, cfg.intermediate_size * 2);
                defer cb.free(up);
                break :blk (try cb.activationMultiply(gate, up, .gelu)) orelse return error.UnsupportedResidentGemma4Vision;
            };
            defer cb.free(product);
            return linearNoBiasMaybeClipped(cb, allocator, store, product, try fmt(buf, "v.blk.{d}.ffn_down", .{layer}), total, cfg.intermediate_size, cfg.vision_hidden);
        }
    }
    const projections = (try tryVisionGateUpPair(cb, allocator, store, cfg, input, total, layer)) orelse separate: {
        const gate = try linearNoBiasMaybeClipped(cb, allocator, store, input, try fmt(buf, "v.blk.{d}.ffn_gate", .{layer}), total, cfg.vision_hidden, cfg.intermediate_size);
        errdefer cb.free(gate);
        const up = try linearNoBiasMaybeClipped(cb, allocator, store, input, try fmt(buf, "v.blk.{d}.ffn_up", .{layer}), total, cfg.vision_hidden, cfg.intermediate_size);
        break :separate ops.LinearNoBiasPairResult{ .first = gate, .second = up };
    };
    const gate = projections.first;
    defer cb.free(gate);
    const up = projections.second;
    defer cb.free(up);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "ffn_gate", gate);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "ffn_up", up);

    const gated = if (store.diffusionSource() or store.metalDiffusionSource()) source: {
        const activated = try publishSourceStoredTensor(cb, .bf16, try cb.geluNew(gate));
        defer cb.free(activated);
        break :source try publishSourceStoredTensor(cb, .bf16, try cb.multiply(activated, up));
    } else (try cb.activationMultiply(gate, up, .gelu)) orelse blk: {
        const activated = try cb.gelu(gate);
        defer cb.free(activated);
        break :blk try cb.multiply(activated, up);
    };
    defer cb.free(gated);
    try diffusionVisionLayerStage(cb, allocator, store, layer, "ffn_gated", gated);

    return linearNoBiasMaybeClipped(cb, allocator, store, gated, try fmt(buf, "v.blk.{d}.ffn_down", .{layer}), total, cfg.intermediate_size, cfg.vision_hidden);
}

fn averagePoolSpatialDevice(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, cfg: Config, geometry: Geometry) !CT {
    const merge = cfg.spatial_merge_size;
    if (merge == 0 or geometry.grid_x != geometry.pooled_x * merge or geometry.grid_y != geometry.pooled_y * merge) return error.InvalidPatchEmbeddingShape;
    const shape = [_]i64{ @intCast(geometry.batches), @intCast(geometry.pooled_y), @intCast(merge), @intCast(geometry.pooled_x), @intCast(merge), @intCast(cfg.vision_hidden) };
    const view = try cb.primReshape(input, &shape);
    defer cb.free(view);
    const horizontal = try cb.primReduceMean(view, &.{4}, &shape);
    defer cb.free(horizontal);
    const horizontal_shape = [_]i64{ shape[0], shape[1], shape[2], shape[3], shape[5] };
    const vertical = try cb.primReduceMean(horizontal, &.{2}, &horizontal_shape);
    defer cb.free(vertical);
    const flat = try cb.primReshape(vertical, &.{ @intCast(geometry.tokenCount()), @intCast(cfg.vision_hidden) });
    defer cb.free(flat);
    _ = allocator;
    return (try cb.multiplyScalar(flat, @sqrt(@as(f32, @floatFromInt(cfg.vision_hidden))))) orelse error.UnsupportedOperation;
}

// Position tables are static weights; construct the per-image offsets on the
// host without exporting patch activations.
fn addPositionEmbeddingsTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, input: CT, geometry: Geometry) !CT {
    return addPositionEmbeddingsBatchTensor(cb, allocator, store, cfg, input, geometry, 1);
}

fn addPositionEmbeddingsBatchTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, input: CT, geometry: Geometry, batch: usize) !CT {
    if (store.diffusionSource() or store.metalDiffusionSource()) {
        const g = geometry;
        const rows = g.grid_x * g.grid_y;
        const offsets = try allocator.alloc(f32, rows * cfg.vision_hidden);
        defer allocator.free(offsets);
        @memset(offsets, 0);
        try addPositionEmbeddingsInPlace(allocator, store, cfg, offsets, g);
        for (offsets) |*v| v.* = @import("antfly_tile").fexpr.roundBf16Value(v.*);
        const t = try deviceResidentFromFloat32(cb, offsets, &.{ @intCast(rows), @intCast(cfg.vision_hidden) });
        defer cb.free(t);
        const shape = [_]i64{ @intCast(batch), @intCast(rows), @intCast(cfg.vision_hidden) };
        const repeated = try cb.primBroadcastInDim(t, &shape, &.{ 1, 2 }, shape[1..]);
        defer cb.free(repeated);
        const flat = try cb.primReshape(repeated, &.{ @intCast(batch * rows), @intCast(cfg.vision_hidden) });
        defer cb.free(flat);
        return publishSourceStoredTensor(cb, .bf16, try cb.add(input, flat));
    }
    if (cb.kind() == .metal and store.gguf == null and cfg.embedding_gemma2_f32_attention) {
        const table = try store.weightCt("v.position_embd.weight");
        defer cb.free(table);
        var batched = geometry;
        batched.batches = batch;
        return addPositionEmbeddingsDevice(cb, allocator, input, table, cfg.vision_hidden, batched);
    }
    if (store.huggingface and cb.kind() == .cuda) {
        const table = try store.cachedWeightCt("v.position_embd.weight");
        const expected = [_]i64{ 2, @intCast(cfg.position_embeddings_per_axis), @intCast(cfg.vision_hidden) };
        if (!((try cb.tensorShapeMatches(table, &expected)) orelse false)) return error.InvalidPositionEmbeddingShape;
        const sequence = geometry.grid_x * geometry.grid_y;
        const ids = try allocator.alloc(i64, batch * sequence);
        defer allocator.free(ids);
        for (ids, 0..) |*id, row| id.* = @intCast(row % geometry.grid_x);
        const x = try cb.embeddingLookup(table, ids, ids.len, cfg.vision_hidden);
        defer cb.free(x);
        for (ids, 0..) |*id, row| id.* = @intCast(cfg.position_embeddings_per_axis + (row % sequence) / geometry.grid_x);
        const y = try cb.embeddingLookup(table, ids, ids.len, cfg.vision_hidden);
        defer cb.free(y);
        const storage = sourcePixelStorage(cb.kind(), cfg);
        const offsets = try publishSourceStoredTensor(cb, storage, try cb.add(x, y));
        defer cb.free(offsets);
        if (@import("build_options").enable_cuda) if (try sourceVisionSequence(cb, cfg, geometry)) |physical| {
            const source_offsets = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.sourceImageRows(cb, offsets, batch, sequence, physical, sequence, cfg.vision_hidden, 0);
            defer cb.free(source_offsets);
            return publishSourceStoredTensor(cb, storage, try cb.add(input, source_offsets));
        };
        return publishSourceStoredTensor(cb, storage, try cb.add(input, offsets));
    }
    if ((cb.kind() == .cuda or cb.kind() == .metal or cb.kind() == .graph) and cb.vtable.takeRows != null and cb.vtable.reshapeOp != null and cb.vtable.transposeOp != null) {
        const request_cuda_table = cb.kind() == .cuda and store.owner != null and store.owner.?.owns_gguf and !store.require_resident_weights;
        if (cb.kind() == .metal or request_cuda_table) if (store.gguf) |gguf| {
            const name = "v.position_embd.weight";
            const catalog = @import("../gguf/tensor_catalog.zig").Catalog.init(&gguf.parsed);
            if (catalog.find(name)) |entry| {
                if (gguf.mmap_region != null and entry.tensor_type == .known and entry.tensor_type.known == .F32) {
                    var mapped = try loadTensorF32(gguf, name);
                    defer mapped.deinit();
                    // The store keeps the mapping. These image grids use only
                    // its short x/y prefixes, so leave clean pages reclaimable.
                    mapped.store = null;
                    return addCompactMappedPositionRows(cb, allocator, mapped.data, mapped.shape, cfg.vision_hidden, input, geometry, batch);
                }
            }
        };
        const table = try store.cachedWeightCt("v.position_embd.weight");
        return addPositionRowsResident(cb, allocator, table, cfg.vision_hidden, input, geometry, batch);
    }
    const stride = geometry.grid_x * geometry.grid_y * cfg.vision_hidden;
    const positions = try allocator.alloc(f32, batch * stride);
    defer allocator.free(positions);
    @memset(positions[0..stride], 0);
    try addPositionEmbeddingsInPlace(allocator, store, cfg, positions[0..stride], geometry);
    for (1..batch) |b| @memcpy(positions[b * stride ..][0..stride], positions[0..stride]);
    const offsets = try deviceResidentFromFloat32(cb, positions, &.{ @intCast(batch * geometry.grid_x * geometry.grid_y), @intCast(cfg.vision_hidden) });
    defer cb.free(offsets);
    return cb.add(input, offsets);
}

const PositionTableLayout = struct {
    positions: usize,
    hidden_first: bool,

    fn init(shape: []const i64, hidden: usize, geometry: Geometry, batch: usize) !PositionTableLayout {
        const hidden_first = shape.len == 3 and shape[0] == @as(i64, @intCast(hidden)) and shape[2] == 2;
        const axis_first = shape.len == 3 and shape[0] == 2 and shape[2] == @as(i64, @intCast(hidden));
        if ((!hidden_first and !axis_first) or shape[1] <= 0 or hidden == 0) return error.InvalidPositionEmbeddingShape;
        const positions: usize = @intCast(shape[1]);
        if (geometry.grid_x == 0 or geometry.grid_y == 0 or batch == 0 or
            geometry.grid_x > positions or geometry.grid_y > positions or
            positions > std.math.maxInt(u32) / 2) return error.InvalidPositionEmbeddingShape;
        return .{ .positions = positions, .hidden_first = hidden_first };
    }
};

fn addCompactMappedPositionRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, data: []const f32, shape: []const i64, hidden: usize, input: CT, geometry: Geometry, batch: usize) !CT {
    const layout = try PositionTableLayout.init(shape, hidden, geometry, batch);
    if (data.len != try std.math.mul(usize, 2 * layout.positions, hidden)) return error.InvalidPositionEmbeddingShape;
    const count = try std.math.add(usize, geometry.grid_x, geometry.grid_y);
    const rows = try allocator.alloc(f32, try std.math.mul(usize, count, hidden));
    defer allocator.free(rows);
    for ([_]usize{ geometry.grid_x, geometry.grid_y }, [_]usize{ 0, geometry.grid_x }, 0..) |length, offset, axis| {
        const destination = rows[offset * hidden ..][0 .. length * hidden];
        if (!layout.hidden_first) {
            @memcpy(destination, data[axis * layout.positions * hidden ..][0..destination.len]);
        } else {
            for (0..length) |position| {
                for (destination[position * hidden ..][0..hidden], 0..) |*value, h| {
                    value.* = positionEmbeddingValue(data, hidden, layout.positions, axis, position, h, true);
                }
            }
        }
    }
    const row_count = std.math.cast(i32, count) orelse return error.InvalidPositionEmbeddingShape;
    const row_width = std.math.cast(i32, hidden) orelse return error.InvalidPositionEmbeddingShape;
    const compact = try deviceResidentFromFloat32(cb, rows, &.{ row_count, row_width });
    defer cb.free(compact);
    return addPositionOffsetsFromRows(cb, allocator, compact, hidden, input, geometry, batch, geometry.grid_x);
}

fn addPositionRowsResident(cb: *const ComputeBackend, allocator: std.mem.Allocator, table: CT, hidden: usize, input: CT, geometry: Geometry, batch: usize) !CT {
    const shape = try cb.tensorShape(table, allocator);
    defer allocator.free(shape);
    const layout = try PositionTableLayout.init(shape, hidden, geometry, batch);

    // GGUF also permits [hidden, position, axis]; gathering needs contiguous
    // hidden rows, with x positions followed by y positions.
    const transposed = if (layout.hidden_first) try cb.primTranspose(table, &.{ 2, 1, 0 }, shape) else null;
    defer if (transposed) |tensor| cb.free(tensor);
    const rows = try cb.primReshape(transposed orelse table, &.{ @intCast(2 * layout.positions), @intCast(hidden) });
    defer cb.free(rows);
    return addPositionOffsetsFromRows(cb, allocator, rows, hidden, input, geometry, batch, layout.positions);
}

fn addPositionOffsetsFromRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: CT, hidden: usize, input: CT, geometry: Geometry, batch: usize, y_start: usize) !CT {
    const grid = try std.math.mul(usize, geometry.grid_x, geometry.grid_y);
    const count = try std.math.mul(usize, batch, grid);
    const indexes = try allocator.alloc(u32, count);
    defer allocator.free(indexes);
    for (indexes, 0..) |*index, row| index.* = @intCast(row % geometry.grid_x);
    const x = try cb.takeRows(rows, indexes, count, hidden) orelse return error.UnsupportedResidentGemma4Vision;
    defer cb.free(x);
    for (indexes, 0..) |*index, row| index.* = @intCast(y_start + (row / geometry.grid_x) % geometry.grid_y);
    const y = try cb.takeRows(rows, indexes, count, hidden) orelse return error.UnsupportedResidentGemma4Vision;
    defer cb.free(y);
    const offsets = try cb.add(x, y);
    defer cb.free(offsets);
    return cb.add(input, offsets);
}

fn checkGemma4ResidentPositions(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const hidden = 8;
    const positions = 6;
    var axis_data: [2 * positions * hidden]f32 = undefined;
    var hidden_data: [2 * positions * hidden]f32 = undefined;
    for (0..2) |axis| for (0..positions) |position| for (0..hidden) |h| {
        const value = @as(f32, @floatFromInt(axis * 100 + position * 10 + h)) * 0.01;
        axis_data[(axis * positions + position) * hidden + h] = value;
        hidden_data[(h * positions + position) * 2 + axis] = value;
    };
    var guarded_table = cb.vtable.*;
    guarded_table.toFloat32 = rejectGemma4VisionReadback;
    const guarded = ComputeBackend{ .ptr = cb.ptr, .vtable = &guarded_table };
    for ([_]bool{ false, true }) |hidden_first| {
        const shape: [3]i32 = if (hidden_first) .{ hidden, positions, 2 } else .{ 2, positions, hidden };
        const shape_i64: [3]i64 = .{ shape[0], shape[1], shape[2] };
        const table = try deviceResidentFromFloat32(&cb, if (hidden_first) &hidden_data else &axis_data, &shape);
        defer cb.free(table);
        for ([_]usize{ 1, 3 }) |batch| {
            for ([_]usize{ 4, 6 }) |grid_x| {
                const grid_y = 24 / grid_x;
                const geometry = Geometry{ .width = grid_x * 2, .height = grid_y * 2, .grid_x = grid_x, .grid_y = grid_y, .pooled_x = grid_x / 2, .pooled_y = grid_y / 2 };
                const data = try a.alloc(f32, batch * 24 * hidden);
                defer a.free(data);
                for (data, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i / (24 * hidden))) + 0.25;
                const input = try deviceResidentFromFloat32(&cb, data, &.{ @intCast(batch * 24), hidden });
                defer cb.free(input);
                const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
                const result = try addPositionRowsResident(&guarded, a, table, hidden, input, geometry, batch);
                defer cb.free(result);
                try before.expectUnchanged(cb);
                const compact = try addCompactMappedPositionRows(&guarded, a, if (hidden_first) &hidden_data else &axis_data, &shape_i64, hidden, input, geometry, batch);
                defer cb.free(compact);
                const actual = try cb.toFloat32(result, a);
                defer a.free(actual);
                const compact_values = try cb.toFloat32(compact, a);
                defer a.free(compact_values);
                try std.testing.expectEqualSlices(f32, actual, compact_values);
                for (actual, data, 0..) |value, original, i| {
                    const row = (i / hidden) % 24;
                    const x = row % grid_x;
                    const y = row / grid_x;
                    const h = i % hidden;
                    const expected = original + axis_data[x * hidden + h] + axis_data[(positions + y) * hidden + h];
                    try std.testing.expectApproxEqAbs(expected, value, 1e-6);
                }
                var invalid = geometry;
                invalid.grid_x = positions + 1;
                try std.testing.expectError(error.InvalidPositionEmbeddingShape, addPositionRowsResident(&guarded, a, table, hidden, input, invalid, batch));
            }
        }
    }
}

test "gemma4 resident position tables preserve layouts rectangular grids and cohorts on native" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onNative(fixture.noWeights, checkGemma4ResidentPositions);
}

test "gemma4 resident position tables preserve layouts rectangular grids and cohorts on CUDA" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(fixture.noWeights, checkGemma4ResidentPositions);
}

test "gemma4 resident position tables preserve layouts rectangular grids and cohorts on Metal" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onMetal(fixture.noWeights, checkGemma4ResidentPositions);
}

fn addVisionBiasTensor(cb: *const ComputeBackend, store: *ProjectorWeights, input: CT, name: []const u8, rows: usize, dim: usize) !CT {
    const bias = try store.cachedWeightCt(name);
    const expanded = try cb.primBroadcastInDim(bias, &.{ @intCast(rows), @intCast(dim) }, &.{1}, &.{@intCast(dim)});
    defer cb.free(expanded);
    return cb.add(input, expanded);
}

fn layerNormVisionTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, input: CT, rows: usize, dim: usize, prefix: []const u8) !CT {
    _ = rows;
    const weight_name = try std.fmt.allocPrint(allocator, "{s}.weight", .{prefix});
    defer allocator.free(weight_name);
    const bias_name = try std.fmt.allocPrint(allocator, "{s}.bias", .{prefix});
    defer allocator.free(bias_name);
    const weight = try store.cachedWeightCt(weight_name);
    const bias = try store.cachedWeightCt(bias_name);
    return cb.layerNorm(input, weight, bias, dim, 1e-5);
}

fn averagePoolSpatialTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, cfg: Config, geometry: Geometry) !CT {
    return averagePoolSpatialBatchTensor(cb, allocator, input, cfg, geometry, 1);
}

fn normalizeSpatialTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, rows: usize, width: usize, epsilon: f32, source_bf16: bool) !CT {
    if (!source_bf16) return rmsNormNoScaleCt(cb, allocator, input, rows, width, epsilon);
    return (try cb.tryBf16SourceOperation(&.{ .rms_norm = .{ .input = input, .weight = null, .rows = rows, .width = width, .epsilon = epsilon } })) orelse error.SourceArithmeticUnavailable;
}

/// Source GEMM widens its existing BF16 output scratch directly into assigned
/// storage when present. The borrowed target never becomes a temporary owner.
fn projectSpatialTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, weight: CT, output: ?CT, rows: usize, width: usize, columns: usize, source_bf16: bool) !CT {
    if (!source_bf16) {
        if (output) |target| {
            try cb.linearNoBiasInto(allocator, input, weight, target, rows, width, columns);
            return target;
        }
        return cb.linearNoBias(input, weight, rows, width, columns);
    }
    const result = (try cb.tryBf16SourceOperation(&.{ .linear = .{ .input = input, .weight = weight, .output = output, .rows = rows, .width = width, .columns = columns } })) orelse return error.SourceArithmeticUnavailable;
    if (output) |target| std.debug.assert(result == target);
    return result;
}

fn prepareSpatialProjector(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, input: CT, cfg: Config, geometry: Geometry, batch: usize, source_bf16: bool, physical_rows: ?usize) !CT {
    const metal_source = store.metalDiffusionSource();
    if (cb.vtable.spatialPoolPrepare != null and (!metal_source or platform.env.getenvBool("ANTFLY_DIFFUSIONGEMMA_METAL_SPARSE_POOL"))) {
        var bias: ?CT = null;
        var scale: ?CT = null;
        defer if (bias) |value| cb.free(value);
        defer if (scale) |value| cb.free(value);
        if (store.gguf) |gguf| {
            var b = try loadOptionalTensorF32(gguf, "v.std_bias");
            defer if (b) |*value| value.deinit();
            var sc = try loadOptionalTensorF32(gguf, "v.std_scale");
            defer if (sc) |*value| value.deinit();
            if (b != null or sc != null) {
                if (b == null or sc == null or b.?.data.len != cfg.vision_hidden or sc.?.data.len != cfg.vision_hidden) return error.InvalidStandardizationTensorShape;
                bias = try deviceResidentFromFloat32(cb, b.?.data, &.{@intCast(cfg.vision_hidden)});
                scale = try deviceResidentFromFloat32(cb, sc.?.data, &.{@intCast(cfg.vision_hidden)});
            }
        }
        if (try cb.spatialPoolPrepare(input, bias, scale, .{ .batch = @intCast(batch), .grid_x = @intCast(geometry.grid_x), .grid_y = @intCast(geometry.grid_y), .merge = @intCast(cfg.spatial_merge_size), .dim = @intCast(cfg.vision_hidden), .publication = if (source_bf16 or metal_source) .bf16_mean_scaled else .full_f32, .physical_rows = @intCast(physical_rows orelse 0), .batched_source_gemm = store.diffusionSource() and batch > 1 })) |result| return result;
    }
    if (metal_source) {
        const tokens = geometry.tokenCount();
        const patches = geometry.grid_x * geometry.grid_y;
        const elements = try std.math.mul(usize, tokens, patches);
        const coefficients = try allocator.alloc(f32, elements);
        defer allocator.free(coefficients);
        @memset(coefficients, 0);
        const merge = cfg.spatial_merge_size;
        const fraction = 1.0 / @as(f32, @floatFromInt(merge * merge));
        for (0..patches) |patch| {
            const row = (patch / geometry.grid_x / merge) * geometry.pooled_x + patch % geometry.grid_x / merge;
            coefficients[row * patches + patch] = fraction;
        }
        const weight_shape = [_]i64{ @intCast(tokens), @intCast(patches) };
        const weight = try deviceResidentFromFloat32(cb, coefficients, &.{ @intCast(tokens), @intCast(patches) });
        defer cb.free(weight);
        const input_shape = [_]i64{ @intCast(batch), @intCast(patches), @intCast(cfg.vision_hidden) };
        const view = try cb.primReshape(input, &input_shape);
        defer cb.free(view);
        const batched = [_]i64{ @intCast(batch), weight_shape[0], weight_shape[1] };
        const weights = try cb.primBroadcastInDim(weight, &batched, &.{ 1, 2 }, &weight_shape);
        defer cb.free(weights);
        const mean = try publishSourceStoredTensor(cb, .bf16, try cb.primDotGeneral(weights, view, &batched, &input_shape, &.{2}, &.{1}, &.{0}, &.{0}));
        defer cb.free(mean);
        const flat = try cb.primReshape(mean, &.{ @intCast(batch * tokens), @intCast(cfg.vision_hidden) });
        defer cb.free(flat);
        const scaled = (try cb.multiplyScalar(flat, @sqrt(@as(f32, @floatFromInt(cfg.vision_hidden))))) orelse return error.SourceArithmeticUnavailable;
        defer cb.free(scaled);
        return publishSourceStoredTensor(cb, .bf16, try standardizeSpatialTensor(cb, allocator, store, scaled, cfg));
    }
    // Never silently erase source eager-storage boundaries via the F32 fallback.
    if (source_bf16) return error.SourceArithmeticUnavailable;
    const pooled = try averagePoolSpatialBatchTensor(cb, allocator, input, cfg, geometry, batch);
    defer cb.free(pooled);
    return standardizeSpatialTensor(cb, allocator, store, pooled, cfg);
}

fn averagePoolSpatialBatchTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, cfg: Config, geometry: Geometry, batch: usize) !CT {
    if (cb.vtable.takeRows == null or cb.vtable.multiplyScalar == null) {
        const data = try cb.toFloat32(input, allocator);
        defer allocator.free(data);
        const pooled = try allocator.alloc(f32, batch * geometry.tokenCount() * cfg.vision_hidden);
        defer allocator.free(pooled);
        const stride = geometry.grid_x * geometry.grid_y * cfg.vision_hidden;
        for (0..batch) |image_index| {
            const rows = try averagePoolSpatial(allocator, data[image_index * stride ..][0..stride], cfg, geometry);
            defer allocator.free(rows);
            @memcpy(pooled[image_index * rows.len ..][0..rows.len], rows);
        }
        return cb.fromFloat32Shape(pooled, &.{ @intCast(batch * geometry.tokenCount()), @intCast(cfg.vision_hidden) });
    }
    const indices = try allocator.alloc(u32, batch * geometry.tokenCount());
    defer allocator.free(indices);
    var sum: ?CT = null;
    defer if (sum) |tensor| cb.free(tensor);
    for (0..cfg.spatial_merge_size) |dy| for (0..cfg.spatial_merge_size) |dx| {
        for (0..batch) |b| for (0..geometry.pooled_y) |py| for (0..geometry.pooled_x) |px| {
            indices[b * geometry.tokenCount() + py * geometry.pooled_x + px] = @intCast(b * geometry.grid_x * geometry.grid_y + (py * cfg.spatial_merge_size + dy) * geometry.grid_x + px * cfg.spatial_merge_size + dx);
        };
        const rows = try cb.takeRows(input, indices, batch * geometry.tokenCount(), cfg.vision_hidden) orelse return error.UnsupportedResidentGemma4Vision;
        if (sum) |previous| {
            defer cb.free(rows);
            const next = try cb.add(previous, rows);
            cb.free(previous);
            sum = next;
        } else sum = rows;
    };
    const scale = @sqrt(@as(f32, @floatFromInt(cfg.vision_hidden))) / @as(f32, @floatFromInt(cfg.spatial_merge_size * cfg.spatial_merge_size));
    return try cb.multiplyScalar(sum orelse return error.InvalidPatchEmbeddingShape, scale) orelse error.UnsupportedResidentGemma4Vision;
}

fn standardizeSpatialTensor(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, input: CT, cfg: Config) !CT {
    if (store.gguf) |gguf| {
        var scale = try loadOptionalTensorF32(gguf, "v.std_scale");
        defer if (scale) |*value| value.deinit();
        var bias = try loadOptionalTensorF32(gguf, "v.std_bias");
        defer if (bias) |*value| value.deinit();
        if (scale != null or bias != null) {
            if (scale == null or bias == null or scale.?.data.len != cfg.vision_hidden or bias.?.data.len != cfg.vision_hidden) return error.InvalidStandardizationTensorShape;
            const shape = try cb.tensorShape(input, allocator);
            defer allocator.free(shape);
            const target = [_]i64{ shape[0], @intCast(cfg.vision_hidden) };
            const bias_ct = try deviceResidentFromFloat32(cb, bias.?.data, &.{@intCast(cfg.vision_hidden)});
            defer cb.free(bias_ct);
            const scale_ct = try deviceResidentFromFloat32(cb, scale.?.data, &.{@intCast(cfg.vision_hidden)});
            defer cb.free(scale_ct);
            const bias_rows = try cb.primBroadcastInDim(bias_ct, &target, &.{1}, &.{@intCast(cfg.vision_hidden)});
            defer cb.free(bias_rows);
            const scale_rows = try cb.primBroadcastInDim(scale_ct, &target, &.{1}, &.{@intCast(cfg.vision_hidden)});
            defer cb.free(scale_rows);
            const centered = try cb.primSubtract(input, bias_rows);
            defer cb.free(centered);
            return cb.multiply(centered, scale_rows);
        }
    }
    const shape = try cb.tensorShape(input, allocator);
    defer allocator.free(shape);
    return cb.primReshape(input, &.{ shape[0], @intCast(cfg.vision_hidden) });
}

fn averagePoolSpatial(
    allocator: std.mem.Allocator,
    hidden: []const f32,
    cfg: Config,
    geometry: Geometry,
) ![]f32 {
    if (hidden.len != geometry.batches * geometry.grid_x * geometry.grid_y * cfg.vision_hidden) return error.InvalidPatchEmbeddingShape;
    const merge = cfg.spatial_merge_size;
    const pooled = try allocator.alloc(f32, geometry.tokenCount() * cfg.vision_hidden);
    for (0..geometry.tokenCount()) |dst_token| {
        const batch = dst_token / (geometry.pooled_x * geometry.pooled_y);
        const py = (dst_token / geometry.pooled_x) % geometry.pooled_y;
        const px = dst_token % geometry.pooled_x;
        const dst = dst_token * cfg.vision_hidden;
        @memset(pooled[dst..][0..cfg.vision_hidden], 0.0);
        for (0..merge) |dy| {
            for (0..merge) |dx| {
                const src_token = batch * geometry.grid_x * geometry.grid_y + (py * merge + dy) * geometry.grid_x + (px * merge + dx);
                const src = src_token * cfg.vision_hidden;
                for (0..cfg.vision_hidden) |h| pooled[dst + h] += hidden[src + h];
            }
        }
        const denom: f32 = @floatFromInt(merge * merge);
        const scale = @sqrt(@as(f32, @floatFromInt(cfg.vision_hidden)));
        for (0..cfg.vision_hidden) |h| pooled[dst + h] = (pooled[dst + h] / denom) * scale;
    }
    return pooled;
}

fn rmsNormNoScaleCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    input: CT,
    rows: usize,
    dim: usize,
    eps: f32,
) !CT {
    _ = rows;
    var key_buf: [96]u8 = undefined;
    const key = try std.fmt.bufPrint(&key_buf, "audio_tower.prepared.vision.ones.v1.{d}", .{dim});
    const weight = (try cb.modelConstant(key, null)) orelse create: {
        const ones = try allocator.alloc(f32, dim);
        defer allocator.free(ones);
        @memset(ones, 1.0);
        const tensor = try deviceResidentFromFloat32(cb, ones, &.{@intCast(dim)});
        break :create try publishAudioConstant(cb, key, tensor, true);
    };
    defer cb.free(weight);
    return cb.rmsNorm(input, weight, dim, eps);
}

/// A 1-D projector tensor (norm weight, bias, scale) of `len` elements: the
/// session's resident copy when it registered the projector's audio tensors,
/// else a per-call load.
fn projectorVectorWeightCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    name: []const u8,
    len: usize,
) !CT {
    // Cached weights load on the store's backend (`store.cb`).
    _ = cb;
    const Load = struct {
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        store: *ProjectorWeights,
        name: []const u8,
        len: usize,
        fn call(self: @This()) !CT {
            if (!audioHostOps().resident) {
                if (self.store.residentWeight(self.name)) |resident| {
                    const expected = [_]i64{@intCast(self.len)};
                    if ((self.cb.tensorShapeMatches(resident, &expected) catch null) orelse false) return resident;
                    self.cb.free(resident);
                } else |_| {}
            }
            return self.store.weightCt(self.name);
        }
    };
    return store.cached(name, Load{ .cb = store.cb, .allocator = allocator, .store = store, .name = name, .len = len });
}

pub fn loadWeightCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: anytype,
    name: []const u8,
) !CT {
    const source = projectorWeightSource(store);
    if (source.backend) |backend| {
        var buffer: [256]u8 = undefined;
        return backend.getWeight(try hf_weights.resolve(&buffer, name));
    }
    var tensor = try loadTensorF32(store, name);
    defer tensor.deinit();
    if (comptime @import("build_options").enable_cuda) {
        if (cb.isDirect(.cuda) and tensor.converted == null) {
            const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            if (compute.gemma4.e4b_sm89_qualified) if (tensor.weight) |*weight| {
                const result = try compute.uploadProjectorWeight(&weight.tensor);
                // The completed upload released our mapped pages. Keep the OS
                // file cache warm for the next request; model unload owns its
                // eventual eviction, not this request-local tensor wrapper.
                tensor.store = null;
                return result;
            };
        }
    }
    const shape = try shapeI32(allocator, tensor.shape);
    defer allocator.free(shape);
    return cb.fromFloat32Shape(tensor.data, shape);
}

fn linearNoBiasMaybeClipped(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, input: CT, prefix: []const u8, rows: usize, in_dim: usize, out_dim: usize) !CT {
    return linearNoBiasMaybeClippedInternal(cb, allocator, store, input, prefix, rows, in_dim, out_dim, false, &.{});
}

fn linearNoBiasRows(cb: *const ComputeBackend, input: CT, weight: CT, rows: usize, width: usize, columns: usize, segments: []const usize) !CT {
    if (segments.len <= 1) return cb.linearNoBias(input, weight, rows, width, columns);
    return (try cb.partitionedLinear(&.{ .input = input, .weight = .{ .tensor = weight }, .rows = rows, .in_dim = width, .out_dim = columns, .segments = segments })) orelse error.UnsupportedBackendOp;
}

fn linearNoBiasMaybeClippedInternal(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    input: CT,
    prefix: []const u8,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    silu_output: bool,
    segments: []const usize,
) !CT {
    const weight_name = try std.fmt.allocPrint(allocator, "{s}.weight", .{prefix});
    defer allocator.free(weight_name);
    if (store.diffusionSource()) {
        const spec = (try store.owner.?.clampSpec(prefix)) orelse return error.UnsupportedDiffusionVisionBounds;
        const weight = try projectorLinearWeightCt(cb, allocator, store, weight_name, in_dim, out_dim);
        return (try cb.tryBf16SourceOperation(&.{
            .linear = .{
                .input = input,
                .weight = weight,
                // The packed operands and vendor workspace come from the ordinary
                // temporary cache: otherwise every tower linear allocated and freed
                // its own (two driver calls each, about 190 a request).
                .cache_workspace = @import("diffusion_gemma_arithmetic.zig").cacheCudaVisionLinearWorkspace(),
                .rows = rows,
                .width = in_dim,
                .columns = out_dim,
                .input_bounds = .{ .min = spec.input_min, .max = spec.input_max },
                .epilogue = .{ .bounds = .{ .min = spec.output_min, .max = spec.output_max } },
            },
        })) orelse error.SourceArithmeticUnavailable;
    }
    if (!audioHostOps().clamp) {
        const scalar_spec = if (store.owner) |owner| try owner.clampSpec(prefix) else if (store.huggingface and cb.kind() == .cuda) resident: {
            switch (try loadResidentScalarClampSpec(cb, prefix)) {
                .unsupported => break :resident try loadScalarClampSpec(allocator, store.source(), prefix),
                .spec => |spec| break :resident spec,
            }
        } else null;
        if (scalar_spec) |spec| {
            return linearNoBiasScalarClipped(cb, allocator, store, input, weight_name, spec, rows, in_dim, out_dim, silu_output, segments);
        }
    }
    if (!audioHostOps().clamp and store.gguf == null) {
        if (try cb.modelScalarBounds(weight_name, null)) |bounds| return linearNoBiasScalarClipped(cb, allocator, store, input, weight_name, .{
            .input_min = bounds[0],
            .input_max = bounds[1],
            .output_min = bounds[2],
            .output_max = bounds[3],
        }, rows, in_dim, out_dim, silu_output, segments);
    }
    const input_min_name = try std.fmt.allocPrint(allocator, "{s}.input_min", .{prefix});
    defer allocator.free(input_min_name);
    const input_max_name = try std.fmt.allocPrint(allocator, "{s}.input_max", .{prefix});
    defer allocator.free(input_max_name);
    const output_min_name = try std.fmt.allocPrint(allocator, "{s}.output_min", .{prefix});
    defer allocator.free(output_min_name);
    const output_max_name = try std.fmt.allocPrint(allocator, "{s}.output_max", .{prefix});
    defer allocator.free(output_max_name);

    var input_min = try store.optionalF32(input_min_name);
    defer if (input_min) |*tensor| tensor.deinit();
    var input_max = try store.optionalF32(input_max_name);
    defer if (input_max) |*tensor| tensor.deinit();
    var output_min = try store.optionalF32(output_min_name);
    defer if (output_min) |*tensor| tensor.deinit();
    var output_max = try store.optionalF32(output_max_name);
    defer if (output_max) |*tensor| tensor.deinit();

    if (!audioHostOps().clamp and
        (input_min == null or input_min.?.data.len == 1) and
        (input_max == null or input_max.?.data.len == 1) and
        (output_min == null or output_min.?.data.len == 1) and
        (output_max == null or output_max.?.data.len == 1))
    {
        const bounds: [4]?f32 = .{ if (input_min) |t| t.data[0] else null, if (input_max) |t| t.data[0] else null, if (output_min) |t| t.data[0] else null, if (output_max) |t| t.data[0] else null };
        if (store.gguf == null) _ = cb.modelScalarBounds(weight_name, bounds) catch |err| switch (err) {
            error.OutOfMemory => null,
            else => return err,
        };
        return linearNoBiasScalarClipped(cb, allocator, store, input, weight_name, .{
            .input_min = bounds[0],
            .input_max = bounds[1],
            .output_min = bounds[2],
            .output_max = bounds[3],
        }, rows, in_dim, out_dim, silu_output, segments);
    }
    var linear_input = input;
    var free_linear_input = false;
    if (input_min != null or input_max != null) {
        const input_data = try cb.toFloat32(input, allocator);
        defer allocator.free(input_data);
        try applyClamp(input_data, rows, in_dim, if (input_min) |*t| t.data else null, if (input_max) |*t| t.data else null);
        const input_shape = [_]i32{ @intCast(rows), @intCast(in_dim) };
        linear_input = try cb.fromFloat32Shape(input_data, &input_shape);
        free_linear_input = true;
    }
    defer if (free_linear_input) cb.free(linear_input);

    const weight = try projectorLinearWeightCt(cb, allocator, store, weight_name, in_dim, out_dim);
    var output = try linearNoBiasRows(cb, linear_input, weight, rows, in_dim, out_dim, segments);
    errdefer cb.free(output);

    if (output_min != null or output_max != null) {
        const output_data = try cb.toFloat32(output, allocator);
        defer allocator.free(output_data);
        try applyClamp(output_data, rows, out_dim, if (output_min) |*t| t.data else null, if (output_max) |*t| t.data else null);
        const output_shape = [_]i32{ @intCast(rows), @intCast(out_dim) };
        const clipped_output = try cb.fromFloat32Shape(output_data, &output_shape);
        cb.free(output);
        output = clipped_output;
    }

    if (silu_output) {
        const result = try cb.silu(output);
        cb.free(output);
        return result;
    }
    return output;
}

/// `linearNoBiasMaybeClipped` for the common case of scalar clamp bounds:
/// the bounds come from the cache and the clamps stay on device when the
/// backend has a scalar clamp.
fn linearNoBiasScalarClipped(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    input: CT,
    weight_name: []const u8,
    spec: ClampSpec,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    silu_output: bool,
    segments: []const usize,
) !CT {
    const metal_source = store.metalDiffusionSource();
    if (!metal_source and segments.len <= 1 and !audioHostOps().clamp and cb.vtable.clippedLinear != null) {
        const weight = try projectorLinearWeightCt(cb, allocator, store, weight_name, in_dim, out_dim);
        if (try cb.clippedLinear(input, weight, .{
            .rows = std.math.cast(u32, rows) orelse return error.InvalidTensorShape,
            .in_dim = std.math.cast(u32, in_dim) orelse return error.InvalidTensorShape,
            .out_dim = std.math.cast(u32, out_dim) orelse return error.InvalidTensorShape,
            .flags = @as(u32, @intFromBool(spec.input_min != null)) | (@as(u32, @intFromBool(spec.input_max != null)) << 1) | (@as(u32, @intFromBool(spec.output_min != null)) << 2) | (@as(u32, @intFromBool(spec.output_max != null)) << 3) | (@as(u32, @intFromBool(silu_output)) << 4),
            .input_min = spec.input_min orelse 0,
            .input_max = spec.input_max orelse 0,
            .output_min = spec.output_min orelse 0,
            .output_max = spec.output_max orelse 0,
        })) |result| return result;
    }
    var linear_input = input;
    var free_linear_input = false;
    if (spec.clipsInput()) {
        linear_input = try clampScalarCt(cb, allocator, input, rows, in_dim, spec.input_min, spec.input_max);
        free_linear_input = true;
    }
    defer if (free_linear_input) cb.free(linear_input);

    const output = projection: {
        if (metal_source and platform.env.getenvBool("ANTFLY_DIFFUSIONGEMMA_METAL_FILE_PROJECTOR_MATRIX")) {
            if (try tryMetalFileProjectorMatrix(cb, allocator, store, linear_input, weight_name, rows, in_dim, out_dim)) |projected|
                break :projection projected;
        }
        if (metal_source) if (try store.compactBf16Projection(linear_input, weight_name, rows, in_dim, out_dim)) |compact_result|
            break :projection compact_result;
        const weight = try projectorLinearWeightCt(cb, allocator, store, weight_name, in_dim, out_dim);
        if (metal_source)
            break :projection try @import("diffusion_gemma_mps_reference.zig").linear(cb, linear_input, weight, rows, in_dim, out_dim);
        break :projection try linearNoBiasRows(cb, linear_input, weight, rows, in_dim, out_dim, segments);
    };
    errdefer cb.free(output);
    if (silu_output) {
        if (!audioHostOps().clamp) if (try cb.clampSilu(output, spec.output_min, spec.output_max)) |fused| {
            cb.free(output);
            return fused;
        };
        const clamped = if (spec.clipsOutput()) try clampScalarCt(cb, allocator, output, rows, out_dim, spec.output_min, spec.output_max) else output;
        defer if (clamped != output) cb.free(clamped);
        const result = try cb.silu(clamped);
        cb.free(output);
        return result;
    }
    if (!spec.clipsOutput()) return output;
    const result = try clampScalarCt(cb, allocator, output, rows, out_dim, spec.output_min, spec.output_max);
    cb.free(output);
    return result;
}

fn tryMetalFileProjectorMatrix(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *const ProjectorWeights,
    input: CT,
    name: []const u8,
    rows: usize,
    width: usize,
    columns: usize,
) !?CT {
    if (rows < 2 or store.require_resident_weights or store.huggingface) return null;
    const owner = store.owner orelse return null;
    if (!owner.owns_gguf or platform.env.getenvBool("ANTFLY_INFERENCE_METAL_RESIDENT_PROJECTOR")) return null;
    const gguf = store.gguf orelse return null;
    const tensors = gguf.tensorStore();
    const fd = tensors.streamedGgufDescriptor() orelse return null;
    var ref = try tensors.describeTensor(allocator, name);
    defer ref.deinit(allocator);
    const mapped = tensors.mappedGgufDense(&ref) orelse return null;
    if (mapped.dtype != .bf16 or !std.mem.eql(u64, mapped.dimensions, &.{ width, columns })) return null;
    const offset = @intFromPtr(mapped.payload.ptr) - @intFromPtr(mapped.mapping.ptr);
    return @import("diffusion_gemma_mps_reference.zig").linearProjectorFile(cb, input, fd, offset, rows, width, columns);
}

fn clampScalarCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    input: CT,
    rows: usize,
    dim: usize,
    min_value: ?f32,
    max_value: ?f32,
) !CT {
    if (try cb.clampScalar(input, min_value, max_value)) |clamped| return clamped;
    const data = try cb.toFloat32(input, allocator);
    defer allocator.free(data);
    const min_arr = [_]f32{min_value orelse 0.0};
    const max_arr = [_]f32{max_value orelse 0.0};
    try applyClamp(data, rows, dim, if (min_value != null) min_arr[0..] else null, if (max_value != null) max_arr[0..] else null);
    const shape = [_]i32{ @intCast(rows), @intCast(dim) };
    return cb.fromFloat32Shape(data, &shape);
}

fn applyClamp(data: []f32, rows: usize, dim: usize, maybe_min: ?[]const f32, maybe_max: ?[]const f32) !void {
    if (data.len != rows * dim) return error.InvalidTensorShape;
    if (maybe_min) |min_data| try validateClampLen(min_data.len, rows, dim);
    if (maybe_max) |max_data| try validateClampLen(max_data.len, rows, dim);
    for (0..rows) |row| {
        for (0..dim) |col| {
            const idx = row * dim + col;
            if (maybe_min) |min_data| data[idx] = @max(data[idx], clampValue(min_data, row, col, dim));
            if (maybe_max) |max_data| data[idx] = @min(data[idx], clampValue(max_data, row, col, dim));
        }
    }
}

fn validateClampLen(len: usize, rows: usize, dim: usize) !void {
    if (len == 1 or len == dim or len == rows * dim) return;
    return error.InvalidTensorShape;
}

fn clampValue(values: []const f32, row: usize, col: usize, dim: usize) f32 {
    if (values.len == 1) return values[0];
    if (values.len == dim) return values[col];
    return values[row * dim + col];
}

/// A projector linear weight as `[out_dim, in_dim]`: the session's resident
/// copy when the session registered the projector's audio tensors (quantized
/// storage and all), else a per-call load from the projector file.
fn projectorLinearWeightCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: *ProjectorWeights,
    name: []const u8,
    in_dim: usize,
    out_dim: usize,
) !CT {
    // Cached weights load on the store's backend (`store.cb`).
    _ = cb;
    const Load = struct {
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        store: *ProjectorWeights,
        name: []const u8,
        in_dim: usize,
        out_dim: usize,
        fn call(self: @This()) !CT {
            if (!audioHostOps().resident) {
                if (self.store.residentWeight(self.name)) |resident| {
                    const expected = [_]i64{ @intCast(self.out_dim), @intCast(self.in_dim) };
                    if ((self.cb.tensorShapeMatches(resident, &expected) catch null) orelse false) return resident;
                    self.cb.free(resident);
                } else |_| {}
            }
            return self.store.linearCt(self.name, self.in_dim, self.out_dim);
        }
    };
    return store.cached(name, Load{ .cb = store.cb, .allocator = allocator, .store = store, .name = name, .in_dim = in_dim, .out_dim = out_dim });
}

pub fn loadLinearWeightCt(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: anytype,
    name: []const u8,
    in_dim: usize,
    out_dim: usize,
) !CT {
    return loadProjectorLinearWeight(cb, allocator, store, name, in_dim, out_dim, false);
}

fn loadProjectorLinearWeight(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    store: anytype,
    name: []const u8,
    in_dim: usize,
    out_dim: usize,
    compact: bool,
) !CT {
    const source = projectorWeightSource(store);
    if (source.backend) |backend| {
        var buffer: [256]u8 = undefined;
        const resident = try backend.getWeight(try hf_weights.resolve(&buffer, name));
        errdefer backend.free(resident);
        const expected = [_]i64{ @intCast(out_dim), @intCast(in_dim) };
        if (!((try backend.tensorShapeMatches(resident, &expected)) orelse false)) return error.InvalidTensorShape;
        return resident;
    }
    if (comptime @import("build_options").enable_metal) {
        const Metal = @import("../ops/metal_compute.zig").MetalCompute;
        if (Metal.acceptsEmbeddingStage(cb) and (std.mem.startsWith(u8, name, "v.") or std.mem.eql(u8, name, "mm.input_projection.weight"))) {
            if (source.gguf) |gguf| {
                const tensors = gguf.tensorStore();
                var ref = try tensors.describeTensor(allocator, name);
                defer ref.deinit(allocator);
                if (tensors.mappedGgufDense(&ref)) |mapped| {
                    // GGUF lists the input dimension first. Transposed weights
                    // continue through the shape-normalizing loader below.
                    if (mapped.dtype == .bf16 and std.mem.eql(u64, mapped.dimensions, &.{ in_dim, out_dim }))
                        return Metal.copyBf16Matrix(cb, mapped.payload, out_dim, in_dim);
                }
            }
        }
    }
    if (comptime @import("build_options").enable_cuda) {
        if (cb.kind() == .cuda) {
            const gguf = source.gguf orelse return error.InvalidTensorShape;
            var tensor_ref = try gguf.tensorStore().describeTensor(allocator, name);
            defer tensor_ref.deinit(allocator);
            var loaded = try gguf.tensorStore().loadTensorRef(&tensor_ref);
            defer loaded.deinit();
            const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            if (compute.gemma4.e4b_sm89_qualified and loaded.tensor.dtype == .f32 and loaded.tensor.shape.len == 2) {
                const rows = loaded.tensor.shape[0];
                const cols = loaded.tensor.shape[1];
                if (rows == out_dim and cols == in_dim) return compute.uploadProjectorWeight(&loaded.tensor);
                if (rows == in_dim and cols == out_dim) {
                    const uploaded = try compute.uploadProjectorWeight(&loaded.tensor);
                    defer cb.free(uploaded);
                    return cb.primTranspose(uploaded, &.{ 1, 0 }, loaded.tensor.shape);
                }
                return error.InvalidTensorShape;
            }
            if ((loaded.tensor.dtype == .f16 or loaded.tensor.dtype == .bf16) and loaded.tensor.shape.len == 2) {
                const rows = loaded.tensor.shape[0];
                const cols = loaded.tensor.shape[1];
                if (rows == out_dim and cols == in_dim) {
                    const use_projector_weight = compute.gemma4.e4b_sm89_qualified or compute.gemma4.projector_precision != .standard or compute.gemma4.projector_lossless_f16;
                    if (use_projector_weight and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_PROJECTOR_COMPACT", true))
                        return compute.uploadProjectorWeight(&loaded.tensor);
                    // The tower's linears take the vendor GEMM on the stored
                    // 16-bit weights instead of a widened F32 copy: the resident
                    // A4B tower's, and every tower stored as BF16 (a BF16 GEMM
                    // reads the weight as stored; widening it bought only an F32
                    // input, at twice the weight bytes; DiffusionGemma's invoice
                    // projection 737 to 578 ms on the GB10).
                    // (The source tower, `compact`, keeps its own matrices.)
                    if (!compact and std.mem.startsWith(u8, name, "v.blk.") and platform.env.getenvBoolDefault(
                        "ANTFLY_INFERENCE_CUDA_GEMMA4_VISION_COMPACT_WEIGHTS",
                        loaded.tensor.dtype == .bf16,
                    )) {
                        const kept = try compute.uploadProjectorWeight(&loaded.tensor);
                        @import("../ops/cuda/cuda_compute.zig").tensorFromCt(kept).gemma4_projector_weight = false;
                        return kept;
                    }
                    return if (compact) compute.uploadProjectorMatrix16(&loaded.tensor) else compute.upload16BitAsF32(&loaded.tensor);
                }
                if (rows == in_dim and cols == out_dim) {
                    const uploaded = try compute.upload16BitAsF32(&loaded.tensor);
                    defer cb.free(uploaded);
                    return cb.primTranspose(uploaded, &.{ 1, 0 }, loaded.tensor.shape);
                }
                return error.InvalidTensorShape;
            }
        }
    }
    var tensor = try loadTensorF32(store, name);
    defer tensor.deinit();
    if (tensor.shape.len != 2) return error.InvalidTensorShape;
    const rows: usize = @intCast(tensor.shape[0]);
    const cols: usize = @intCast(tensor.shape[1]);
    if (rows == out_dim and cols == in_dim) {
        const shape = [_]i32{ @intCast(out_dim), @intCast(in_dim) };
        return cb.fromFloat32Shape(tensor.data, &shape);
    }
    if (rows == in_dim and cols == out_dim) {
        const transposed = try transposeMatrix(allocator, tensor.data, in_dim, out_dim);
        defer allocator.free(transposed);
        const shape = [_]i32{ @intCast(out_dim), @intCast(in_dim) };
        return cb.fromFloat32Shape(transposed, &shape);
    }
    return error.InvalidTensorShape;
}

fn loadOptionalTensorF32(store: anytype, name: []const u8) !?LoadedF32 {
    return loadTensorF32(store, name) catch |err| switch (err) {
        error.TensorNotFound, error.WeightNotFound, error.MissingWeight => null,
        else => return err,
    };
}

pub fn loadTensorF32(store: anytype, name: []const u8) !LoadedF32 {
    const source = projectorWeightSource(store);
    if (source.backend) |cb| {
        var buffer: [256]u8 = undefined;
        const tensor = try cb.getWeight(try hf_weights.resolve(&buffer, name));
        defer cb.free(tensor);
        const shape = try cb.tensorShape(tensor, source.allocator);
        defer source.allocator.free(shape);
        const data = try cb.toFloat32(tensor, source.allocator);
        errdefer source.allocator.free(data);
        const logical_shape: []const i64 = if (std.mem.endsWith(u8, name, "conv_dw.weight") and shape.len == 3 and shape[1] == 1) &.{ shape[0], shape[2] } else shape;
        const owned = try Tensor.initFloat32Owned(source.allocator, name, logical_shape, data);
        return .{ .store = null, .name = name, .converted = owned, .data = owned.asFloat32(), .shape = owned.shape };
    }
    const gguf = source.gguf orelse return error.TensorNotFound;
    var tensor_ref = try gguf.tensorStore().describeTensor(source.allocator, name);
    defer tensor_ref.deinit(source.allocator);
    var loaded = try gguf.tensorStore().loadTensorRef(&tensor_ref);
    errdefer loaded.deinit();

    if (loaded.tensor.dtype == .f32) {
        return .{
            .store = gguf,
            .name = name,
            .weight = loaded,
            .data = loaded.tensor.asFloat32(),
            .shape = loaded.tensor.shape,
        };
    }

    if (loaded.tensor.dtype == .f16 or loaded.tensor.dtype == .bf16) {
        const converted = try weight_source_mod.convertToF32(source.allocator, &loaded.tensor);
        errdefer converted.deinit();
        return .{
            .store = gguf,
            .name = name,
            .weight = loaded,
            .converted = converted,
            .data = converted.asFloat32(),
            .shape = converted.shape,
        };
    }

    return error.UnsupportedTensorType;
}

fn shapeI32(allocator: std.mem.Allocator, shape: []const i64) ![]i32 {
    const out = try allocator.alloc(i32, shape.len);
    for (shape, 0..) |dim, i| out[i] = @intCast(dim);
    return out;
}

fn transposeMatrix(allocator: std.mem.Allocator, input: []const f32, rows: usize, cols: usize) ![]f32 {
    if (input.len != rows * cols) return error.InvalidTensorShape;
    const transposed = try allocator.alloc(f32, input.len);
    for (0..rows) |row| {
        for (0..cols) |col| {
            transposed[col * rows + row] = input[row * cols + col];
        }
    }
    return transposed;
}

fn fmt(buf: *[128]u8, comptime format: []const u8, args: anytype) ![]const u8 {
    return std.fmt.bufPrint(buf, format, args) catch return error.WeightNameTooLong;
}

test "gemma4 audio device attention and depthwise conv match the host paths" {
    try built_architectures.skipUnless(.gpt);
    const build_options = @import("build_options");
    if (!build_options.enable_metal) return error.SkipZigTest;
    const gpu_hosted_store = @import("../ops/gpu_hosted_store.zig");
    const metal_compute_mod = @import("../ops/metal_compute.zig");
    const allocator = std.testing.allocator;

    var weight_store = gpu_hosted_store.WeightStore{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
    defer {
        metal_compute_mod.deinitPrefetchQueue(&weight_store);
        weight_store.lazy_weights.deinit(allocator);
    }
    var metal_compute = try metal_compute_mod.MetalCompute.init(allocator, &weight_store, null);
    defer metal_compute.deinit();
    const cb = metal_compute.computeBackend();
    if (!cb.decoderRuntimeReady()) return error.SkipZigTest;

    const cfg = AudioConfig{
        .text_hidden = 8,
        .audio_hidden = 1536,
        .output_hidden = 8,
        .intermediate_size = 8,
        .block_count = 1,
        .head_count = 12,
        .mel_bins = 128,
        .layer_norm_eps = 1e-6,
    };
    const rows: usize = 63;
    const hidden = cfg.audio_hidden;
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const random = prng.random();
    const q = try allocator.alloc(f32, rows * hidden);
    defer allocator.free(q);
    const k = try allocator.alloc(f32, rows * hidden);
    defer allocator.free(k);
    const v = try allocator.alloc(f32, rows * hidden);
    defer allocator.free(v);
    const rel = try allocator.alloc(f32, cfg.attention_context_left * hidden);
    defer allocator.free(rel);
    for (q) |*value| value.* = random.float(f32) * 2.0 - 1.0;
    for (k) |*value| value.* = random.float(f32) * 2.0 - 1.0;
    for (v) |*value| value.* = random.float(f32) * 2.0 - 1.0;
    for (rel) |*value| value.* = random.float(f32) * 2.0 - 1.0;
    var per_dim: [128]f32 = undefined;
    for (&per_dim, 0..) |*value, i| value.* = -0.5 + 0.01 * @as(f32, @floatFromInt(i));
    const valid_mask = try allocator.alloc(bool, rows);
    defer allocator.free(valid_mask);
    for (valid_mask, 0..) |*flag, i| flag.* = i < rows - 4;

    const per_dim_slices = [_][]const f32{&per_dim};
    var inputs = try AudioLayerInputs.init(&cb, allocator, cfg, valid_mask, &per_dim_slices);
    defer inputs.deinit(&cb);
    const shape = [_]i32{ @intCast(rows), @intCast(hidden) };
    const q_ct = try cb.fromFloat32Shape(q, &shape);
    defer cb.free(q_ct);
    const k_ct = try cb.fromFloat32Shape(k, &shape);
    defer cb.free(k_ct);
    const v_ct = try cb.fromFloat32Shape(v, &shape);
    defer cb.free(v_ct);
    const rel_shape = [_]i32{ @intCast(cfg.attention_context_left), @intCast(hidden) };
    const rel_ct = try cb.fromFloat32Shape(rel, &rel_shape);
    defer cb.free(rel_ct);

    const saved_ops = audio_host_ops_cache;
    defer audio_host_ops_cache = saved_ops;
    audio_host_ops_cache = .{ .attention = true };
    const host_out = try audioLocalAttention(&cb, allocator, cfg, q_ct, k_ct, v_ct, rel_ct, 0, &inputs);
    defer cb.free(host_out);
    audio_host_ops_cache = .{};
    const device_out = try audioLocalAttention(&cb, allocator, cfg, q_ct, k_ct, v_ct, rel_ct, 0, &inputs);
    defer cb.free(device_out);
    const host_data = try cb.toFloat32(host_out, allocator);
    defer allocator.free(host_data);
    const device_data = try cb.toFloat32(device_out, allocator);
    defer allocator.free(device_data);
    try std.testing.expectEqual(host_data.len, device_data.len);
    var max_diff: f32 = 0.0;
    for (host_data, device_data) |a, b| max_diff = @max(max_diff, @abs(a - b));
    try std.testing.expect(max_diff < 1e-3);

    // Depthwise causal conv through the op layer against the host loop.
    const kernel_size = cfg.conv_kernel_size;
    const weight = try allocator.alloc(f32, kernel_size * hidden);
    defer allocator.free(weight);
    for (weight) |*value| value.* = random.float(f32) - 0.5;
    const weight_shape = [_]i32{ @intCast(kernel_size), @intCast(hidden) };
    const weight_ct = try cb.fromFloat32Shape(weight, &weight_shape);
    defer cb.free(weight_ct);
    const conv = (try cb.depthwiseCausalConv1d(q_ct, weight_ct, rows, hidden, kernel_size)) orelse return error.UnexpectedNull;
    defer cb.free(conv);
    const conv_data = try cb.toFloat32(conv, allocator);
    defer allocator.free(conv_data);
    for (0..rows) |t| {
        for (0..hidden) |h| {
            var expected: f32 = 0.0;
            for (0..kernel_size) |kk| {
                if (t + kk < kernel_size - 1) continue;
                expected += q[(t + kk - (kernel_size - 1)) * hidden + h] * weight[kk * hidden + h];
            }
            try std.testing.expectApproxEqAbs(expected, conv_data[t * hidden + h], 1e-4);
        }
    }
}

/// Exercise the released tower with the two input representations used by HTTP
/// generation: uploaded audio and the decoded PCM soundtrack from a video.
fn qualifyReleasedProjectorAudio(comptime checkpoint: []const u8, width: usize) !void {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const models = platform.env.getenv("ANTFLY_TEST_RELEASED_GGUF_MODELS") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const path = try std.fs.path.join(a, &.{ models, "google", "gemma-4-" ++ checkpoint ++ "-it-qat-q4_0-gguf", "gemma-4-" ++ checkpoint ++ "-it-mmproj.gguf" });
    defer a.free(path);
    const projector = try ProjectorStore.open(a, path);
    defer projector.close();
    const cfg = try parseAudioConfig(&projector.gguf.parsed);
    try std.testing.expectEqual(width, cfg.text_hidden);
    try std.testing.expect(!cfg.direct_unified and cfg.block_count == 12);
    const resident = try AudioTestEnv.set("ANTFLY_INFERENCE_CUDA_PROJECTOR_RESIDENCY", "1");
    defer resident.deinit();
    const compact = try AudioTestEnv.set("ANTFLY_INFERENCE_CUDA_COMPACT_PROJECTOR", "1");
    defer compact.deinit();
    const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
    defer domain.release();
    var compute = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.initWithKernelJitForProfile(a, .{}, .gemma4);
    var owned = true;
    defer if (owned) compute.deinit();
    try compute.configureCacheAdmission(.{ .controller = &domain.controller, .limits = .{}, .check_live_memory = false });
    try compute.configureGemma4Dense(true, width == 2560);
    // The same opt-in used for a residual arithmetic qualification run.
    if (platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_GEMMA4_PROJECTOR_RESIDUAL") and !compute.gemma4.e4b_sm89_qualified)
        try compute.configureGemma4Projector(.qualification);
    const cb = compute.computeBackend();
    var samples: [2][6400]f32 = undefined;
    for (&samples, 0..) |*wave, variant| {
        for (wave, 0..) |*sample, index| {
            const phase = @as(f32, @floatFromInt(index)) * @as(f32, if (variant == 0) 0.035 else 0.077);
            sample.* = 0.58 * @sin(phase) + 0.16 * @cos(phase * 1.37);
        }
    }
    const wav = try audio.wav.encodeMono(a, &samples[0], .{ .audio_format = 1, .sample_rate = 16_000, .bits_per_sample = 16 });
    defer a.free(wav);
    const inputs: [2]AudioInput = .{ .{ .encoded = wav }, .{ .pcm = .{ .samples = &samples[1], .sample_rate = 16_000 } } };
    const Output = struct {
        fn read(backend: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorStore, input: AudioInput) ![]f32 {
            // Model admission and request reset match the normal generation receiver.
            try backend.beginRequest();
            var result = try encodeProjectedAudioForPrompt(backend, allocator, store, &.{input});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.tokens_per_audio.len);
            try std.testing.expect(result.tokens_per_audio[0] > 0);
            return if (result.resident) |value| backend.toFloat32(value.rows, allocator) else allocator.dupe(f32, result.embeddings);
        }
    };
    var reference: [2][]f32 = undefined;
    var initialized: usize = 0;
    defer for (reference[0..initialized]) |values| a.free(values);
    {
        const eager = try AudioTestEnv.set("ANTFLY_INFERENCE_CUDA_PROJECTOR_AUDIO_GRAPH", "0");
        defer eager.deinit();
        for (inputs, &reference) |input, *values| {
            values.* = try Output.read(&cb, a, projector, input);
            initialized += 1;
        }
    }
    try std.testing.expect(reference[0].len == reference[1].len and !std.mem.eql(f32, reference[0], reference[1]));
    const prepared = try AudioTestEnv.set("ANTFLY_INFERENCE_CUDA_PROJECTOR_AUDIO_GRAPH", "1");
    defer prepared.deinit();
    var captured = false;
    var replayed = [_]bool{ false, false };
    for (0..8) |iteration| {
        const variant = iteration % 2;
        var observation: @import("../execution/runtime_observation.zig").KernelScope = .{};
        const values = observed: {
            observation.begin();
            defer _ = observation.finish();
            break :observed try Output.read(&cb, a, projector, inputs[variant]);
        };
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, reference[variant], values);
        if (observation.cuda_audio_workspace) |report| {
            try std.testing.expectEqual(.declared, report.plan_origin);
            try std.testing.expect(report.planned_events > 0 and report.planned_arena_bytes <= report.bound_arena_bytes);
            if (compute.cublaslt != null and compute.gemma4.projector_precision != .standard and !compute.gemma4.projector_lossless_f16)
                try std.testing.expect(report.declared_operation_scratch_intervals > 0);
            captured = captured or report.route == .recorded_and_launched;
            if (report.route == .replayed) replayed[variant] = true;
        }
        if (captured and replayed[0] and replayed[1]) {
            const quota = domain.controller.snapshot();
            try std.testing.expect(quota.backend_scratch_bytes > 0 and quota.host_scratch_bytes > 0);
            compute.deinit();
            owned = false;
            try std.testing.expectEqualDeep(@import("../runtime/tier/memory.zig").AdmissionAmounts{}, domain.controller.snapshot());
            return;
        }
    }
    return error.ReleasedProjectorAudioGraphNotReplayed;
}

test "CUDA released GGUF conformer audio E2B captures and replays changed prompt inputs" {
    try built_architectures.skipUnless(.gpt);
    try qualifyReleasedProjectorAudio("E2B", 1536);
}

test "CUDA released GGUF conformer audio E4B captures and replays changed prompt inputs" {
    try built_architectures.skipUnless(.gpt);
    try qualifyReleasedProjectorAudio("E4B", 2560);
}

test "gemma4 real mmproj audio device ops match the host encoder" {
    try built_architectures.skipUnless(.gpt);
    const build_options = @import("build_options");
    if (!build_options.enable_metal) return error.SkipZigTest;
    const gpu_hosted_store = @import("../ops/gpu_hosted_store.zig");
    const metal_compute_mod = @import("../ops/metal_compute.zig");
    const compat = @import("../io/compat.zig");

    const mmproj_path = platform.env.getenvSlice("ANTFLY_GEMMA4_MMPROJ_PATH") orelse return error.SkipZigTest;
    const audio_path = platform.env.getenvSlice("ANTFLY_GEMMA4_AUDIO_PATH") orelse return error.SkipZigTest;
    const allocator = std.testing.allocator;

    var weight_store = gpu_hosted_store.WeightStore{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
    defer {
        metal_compute_mod.deinitPrefetchQueue(&weight_store);
        weight_store.lazy_weights.deinit(allocator);
    }
    var metal_compute = try metal_compute_mod.MetalCompute.init(allocator, &weight_store, null);
    defer metal_compute.deinit();
    const cb = metal_compute.computeBackend();
    if (!cb.decoderRuntimeReady()) return error.SkipZigTest;

    const audio_bytes = try compat.cwd().readFileAlloc(compat.io(), audio_path, allocator, .limited(128 * 1024 * 1024));
    defer allocator.free(audio_bytes);
    const projector = try ProjectorStore.open(allocator, mmproj_path);
    defer projector.close();

    const saved_ops = audio_host_ops_cache;
    defer audio_host_ops_cache = saved_ops;
    audio_host_ops_cache = AudioHostOps.parse("all");
    var reference = try encodeProjectedAudio(&cb, allocator, projector, &.{audio_bytes});
    defer reference.deinit();
    try std.testing.expect(reference.embeddings.len > 0);

    const configs = [_][]const u8{
        "glu,dwconv,attention,scale,bias,channel_norm,flatten,resident",
        "clamp,dwconv,attention,scale,bias,channel_norm,flatten,resident",
        "clamp,glu,attention,scale,bias,channel_norm,flatten,resident",
        "clamp,glu,dwconv,scale,bias,channel_norm,flatten,resident",
        "clamp,glu,dwconv,attention,bias,channel_norm,flatten,resident",
        "clamp,glu,dwconv,attention,scale,channel_norm,flatten,resident",
        "clamp,glu,dwconv,attention,scale,bias,flatten,resident",
        "clamp,glu,dwconv,attention,scale,bias,channel_norm,resident",
        "",
    };
    var worst: f32 = 0.0;
    for (configs) |spec| {
        audio_host_ops_cache = AudioHostOps.parse(spec);
        var projected = try encodeProjectedAudio(&cb, allocator, projector, &.{audio_bytes});
        defer projected.deinit();
        try std.testing.expectEqual(reference.embeddings.len, projected.embeddings.len);
        var max_diff: f32 = 0.0;
        var max_ref: f32 = 0.0;
        for (reference.embeddings, projected.embeddings) |a, b| {
            max_diff = @max(max_diff, @abs(a - b));
            max_ref = @max(max_ref, @abs(a));
        }
        std.debug.print("gemma4 audio device-vs-host host_ops='{s}' max_abs_diff={d:.6} max_abs_ref={d:.4}\n", .{ spec, max_diff, max_ref });
        if (spec.len == 0) {
            worst = max_diff;
            const inputs = [_]AudioInput{ .{ .encoded = audio_bytes }, .{ .encoded = audio_bytes } };
            for (1..inputs.len + 1) |clip_count| {
                var prompt = try encodeProjectedAudioForPrompt(&cb, allocator, projector, inputs[0..clip_count]);
                defer prompt.deinit();
                const resident = prompt.resident orelse return error.MissingResidentAudioProjection;
                try std.testing.expect(!cb.decoderRuntimeHasActiveFrame());
                try std.testing.expect(!cb.decoderRuntimeHasSubmittedFrame());
                try std.testing.expect(metal_compute_mod.MetalCompute.debugHasDeviceTensor(&cb, resident.rows));
                try std.testing.expectEqual(@as(usize, 0), prompt.embeddings.len);
                try std.testing.expectEqual(clip_count, prompt.tokens_per_audio.len);
                try std.testing.expectEqual(projected.hidden_size, prompt.hidden_size);
                const values = try cb.toFloat32(resident.rows, allocator);
                defer allocator.free(values);
                try std.testing.expectEqual(projected.embeddings.len * clip_count, values.len);
                for (prompt.tokens_per_audio, 0..) |tokens, clip| {
                    try std.testing.expectEqual(projected.tokens_per_audio[0], tokens);
                    try std.testing.expectEqualSlices(f32, projected.embeddings, values[clip * projected.embeddings.len ..][0..projected.embeddings.len]);
                }
            }
        }
    }
    try std.testing.expect(worst < 5e-2);

    const cfg = try parseAudioConfig(&projector.gguf.parsed);
    const frames = 33;
    const mel = try allocator.alloc(f32, frames * cfg.mel_bins);
    defer allocator.free(mel);
    for (mel, 0..) |*value, index| value.* = @as(f32, @floatFromInt(index % 31)) * 0.01;
    var mask: [frames]bool = @splat(true);
    @memset(mask[12..20], false);
    var features = AudioFeatures{ .allocator = allocator, .data = mel, .mask = &mask, .frames = frames, .mel_bins = cfg.mel_bins };
    var weights = ProjectorWeights.init(&cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    const standalone = block: {
        const disabled = try AudioTestEnv.set("ANTFLY_GEMMA4_AUDIO_DISABLE_ENCODER_FRAME", "1");
        defer disabled.deinit();
        break :block try encodeAudioFeaturesResident(&cb, allocator, &weights, cfg, &features);
    };
    defer cb.free(standalone.embeddings);
    const enabled = try AudioTestEnv.set("ANTFLY_GEMMA4_AUDIO_DISABLE_ENCODER_FRAME", "0");
    defer enabled.deinit();
    const submits_before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits;
    const framed = try encodeAudioFeaturesResident(&cb, allocator, &weights, cfg, &features);
    defer cb.free(framed.embeddings);
    try std.testing.expect(cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits > submits_before);
    try std.testing.expectEqual(@as(usize, 7), framed.tokens);
    try std.testing.expectEqual(standalone.tokens, framed.tokens);
    try std.testing.expect(!cb.decoderRuntimeHasActiveFrame());
    try std.testing.expect(!cb.decoderRuntimeHasSubmittedFrame());
    const expected_rows = try cb.toFloat32(standalone.embeddings, allocator);
    defer allocator.free(expected_rows);
    const actual_rows = try cb.toFloat32(framed.embeddings, allocator);
    defer allocator.free(actual_rows);
    try std.testing.expectEqual(expected_rows.len, actual_rows.len);
    for (expected_rows, actual_rows) |expected, actual| try std.testing.expectApproxEqAbs(expected, actual, 1e-4);

    @memset(mask[0..], false);
    try std.testing.expectError(error.EmptyEmbeddingInput, encodeAudioFeaturesResident(&cb, allocator, &weights, cfg, &features));
    try std.testing.expect(!cb.decoderRuntimeHasActiveFrame());
    try std.testing.expect(!cb.decoderRuntimeHasSubmittedFrame());
}

test "model-owned projector store serves requests with their own allocators" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var fixture = try tensor_store_mod.writeGemma4AudioProjectorFixture(allocator, "gemma4-projector-store-owned");
    defer fixture.deinit(allocator);

    // Opened by the model owner; requests come and go with scoped allocators.
    const projector = try ProjectorStore.open(allocator, fixture.projector_path);
    defer projector.close();
    try std.testing.expectEqualStrings(fixture.projector_path, projector.path);

    var first_arena = std.heap.ArenaAllocator.init(allocator);
    {
        defer first_arena.deinit();
        var weights = ProjectorWeights.init(undefined, first_arena.allocator(), projector.gguf, projector);
        defer weights.entries.deinit(first_arena.allocator());
        var tensor = try loadTensorF32(weights.gguf.?, "a.blk.0.ffn_up.weight");
        defer tensor.deinit();
        try std.testing.expectEqual(@as(usize, 2), tensor.data.len);
        const spec = (try weights.owner.?.clampSpec("a.blk.0.ffn_up")) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!spec.clipsInput() and !spec.clipsOutput());
    }

    // The first request's allocator is gone; the store and its clamp cache
    // are untouched by that.
    var second_arena = std.heap.ArenaAllocator.init(allocator);
    defer second_arena.deinit();
    var tensor = try loadTensorF32(projector.gguf, "a.blk.0.ffn_up.weight");
    defer tensor.deinit();
    try std.testing.expectApproxEqAbs(@as(f32, 5.0), tensor.data[0], 0.0);
    try std.testing.expectApproxEqAbs(@as(f32, 6.0), tensor.data[1], 0.0);
    try std.testing.expectEqual(@as(usize, 1), projector.clamp_specs.count());
    const spec = (try projector.clampSpec("a.blk.0.ffn_up")) orelse return error.TestUnexpectedResult;
    try std.testing.expect(!spec.clipsInput() and !spec.clipsOutput());
    try std.testing.expectEqual(@as(usize, 1), projector.clamp_specs.count());
}

fn initAudioLayerInputsUnderAllocationFaults(
    allocator: std.mem.Allocator,
    cfg: AudioConfig,
    valid_mask: []const bool,
    per_dim: []const []const f32,
) !void {
    const native_compute = @import("../ops/native_compute.zig");
    var store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_compute.deinitPrefetchQueue(&store);
    var compute = native_compute.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var inputs = try AudioLayerInputs.init(&cb, allocator, cfg, valid_mask, per_dim);
    inputs.deinit(&cb);
}

// Every allocation in the layer-input setup fails once; each item must be
// released exactly once whichever step fails (a local cleanup that outlived
// its list append used to free the item twice).
test "audio layer inputs survive allocation failures without leaks or double frees" {
    try built_architectures.skipUnless(.gpt);
    const cfg = AudioConfig{
        .text_hidden = 8,
        .audio_hidden = 16,
        .output_hidden = 8,
        .intermediate_size = 8,
        .block_count = 3,
        .head_count = 2,
        .mel_bins = 128,
        .layer_norm_eps = 1e-6,
    };
    const valid_mask = [_]bool{ true, true, false };
    const per_dim_row = [_]f32{ 0.1, -0.2, 0.3, 0.4, -0.5, 0.6, 0.7, 0.8 };
    const per_dim = [_][]const f32{ &per_dim_row, &per_dim_row, &per_dim_row };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(
        std.testing.allocator,
        initAudioLayerInputsUnderAllocationFaults,
        .{ cfg, @as([]const bool, &valid_mask), @as([]const []const f32, &per_dim) },
    );
}

const FailingUploadBackend = struct {
    const native_compute = @import("../ops/native_compute.zig");

    fn ensureDeviceResident(_: *anyopaque, _: CT) anyerror!?CT {
        return error.OutOfMemory;
    }

    fn vtable() ComputeBackend.VTable {
        var table = native_compute.vtable_impl;
        table.ensureDeviceResident = ensureDeviceResident;
        return table;
    }
};

// A failed upload must release the host tensor it was handed; the testing
// allocator reports the leak otherwise.
test "device residency helper releases the host tensor when the upload fails" {
    try built_architectures.skipUnless(.gpt);
    const native_compute = @import("../ops/native_compute.zig");
    const allocator = std.testing.allocator;
    var store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_compute.deinitPrefetchQueue(&store);
    var compute = native_compute.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    const table = FailingUploadBackend.vtable();
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &table };

    const data = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const shape = [_]i32{ 2, 2 };
    try std.testing.expectError(error.OutOfMemory, deviceResidentFromFloat32(&cb, &data, &shape));

    // A backend without device residency hands the host tensor back to the caller.
    const plain = compute.computeBackend();
    const kept = try deviceResidentFromFloat32(&plain, &data, &shape);
    defer plain.free(kept);
    const readback = try plain.toFloat32(kept, allocator);
    defer allocator.free(readback);
    try std.testing.expectEqualSlices(f32, &data, readback);
}

test "gemma4 video device normalization rope and pooling preserve host results without readback" {
    try built_architectures.skipUnless(.gpt);
    if (!@import("build_options").enable_metal) return error.SkipZigTest;
    const gpu_hosted_store = @import("../ops/gpu_hosted_store.zig");
    const metal_compute_mod = @import("../ops/metal_compute.zig");
    const a = std.testing.allocator;
    var store = gpu_hosted_store.WeightStore{ .allocator = a, .prefix = "", .lazy_weights = .empty };
    defer {
        metal_compute_mod.deinitPrefetchQueue(&store);
        store.lazy_weights.deinit(a);
    }
    metal_compute_mod.initPrefetchQueue(&store, a);
    var compute = try metal_compute_mod.MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    if (!cb.decoderRuntimeReady()) return error.SkipZigTest;
    const geometry = Geometry{ .batches = 2, .width = 126, .height = 168, .grid_x = 9, .grid_y = 12, .pooled_x = 3, .pooled_y = 4 };
    const rows = geometry.batches * geometry.grid_x * geometry.grid_y;
    const hidden = 192;
    const head_dim = 64;
    const values = try a.alloc(f32, rows * hidden);
    defer a.free(values);
    for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.017) + 0.2;
    var weights: [head_dim]f32 = undefined;
    for (&weights, 0..) |*w, i| w.* = 0.5 + @as(f32, @floatFromInt(i)) * 0.01;
    const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(values, &.{ @intCast(rows), hidden }));
    defer cb.free(input);
    const weight = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&weights, &.{head_dim}));
    defer cb.free(weight);
    for ([_]bool{ false, true }) |compensate| {
        const expected = try a.dupe(f32, values);
        defer a.free(expected);
        activations.rmsNorm(expected, &weights, head_dim, 1e-6);
        for (0..geometry.batches) |batch| {
            var single = geometry;
            single.batches = 1;
            const frame_rows = geometry.grid_x * geometry.grid_y;
            apply2dRope(expected[batch * frame_rows * hidden ..][0 .. frame_rows * hidden], frame_rows, hidden, head_dim, single, 100.0, compensate);
        }
        const before = cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes;
        const result = try rmsNormHeadChunksAnd2dRope(&cb, a, input, weight, rows, hidden, head_dim, geometry, 1e-6, 100.0, compensate);
        defer cb.free(result);
        try std.testing.expectEqual(before, cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes);
        const actual = try cb.toFloat32(result, a);
        defer a.free(actual);
        for (actual, expected) |got, want| try std.testing.expectApproxEqAbs(want, got, 3e-5);
    }
    var ones: [head_dim]f32 = undefined;
    @memset(&ones, 1.0);
    const expected_v = try a.dupe(f32, values);
    defer a.free(expected_v);
    activations.rmsNorm(expected_v, &ones, head_dim, 1e-6);
    const before_v = cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes;
    const v = try rmsNormHeadChunksNoScale(&cb, a, input, rows, hidden, head_dim, 1e-6);
    defer cb.free(v);
    try std.testing.expectEqual(before_v, cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes);
    const actual_v = try cb.toFloat32(v, a);
    defer a.free(actual_v);
    for (actual_v, expected_v) |got, want| try std.testing.expectApproxEqAbs(want, got, 2e-6);
    const cfg = Config{ .text_hidden = 8, .vision_hidden = hidden, .intermediate_size = 384, .block_count = 1, .head_count = 3, .image_size = 168, .patch_size = 14, .layer_norm_eps = 1e-6, .image_mean = .{ 0.5, 0.5, 0.5 }, .image_std = .{ 0.5, 0.5, 0.5 } };
    const axis_positions = 16;
    const position_values = try a.alloc(f32, 2 * axis_positions * hidden);
    defer a.free(position_values);
    for (position_values, 0..) |*value, i| value.* = @cos(@as(f32, @floatFromInt(i)) * 0.021);
    const position_tensor = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(position_values, &.{ 2, axis_positions, hidden }));
    defer cb.free(position_tensor);
    const before_positions = cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes;
    const positioned = try addPositionEmbeddingsDevice(&cb, a, input, position_tensor, hidden, geometry);
    defer cb.free(positioned);
    try std.testing.expectEqual(before_positions, cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes);
    const actual_positioned = try cb.toFloat32(positioned, a);
    defer a.free(actual_positioned);
    for (0..rows) |row| {
        const x = row % geometry.grid_x;
        const y = (row / geometry.grid_x) % geometry.grid_y;
        for (0..hidden) |h| {
            const i = row * hidden + h;
            const expected = values[i] + (positionEmbeddingValue(position_values, hidden, axis_positions, 0, x, h, false) + positionEmbeddingValue(position_values, hidden, axis_positions, 1, y, h, false));
            try std.testing.expectApproxEqAbs(expected, actual_positioned[i], 2e-6);
        }
    }
    const dense_name = "video-test.dense-position-embedding";
    {
        store.prefetch.lock();
        defer store.prefetch.unlock();
        try store.lazy_weights.put(a, dense_name, .{
            .tensor_ref = .{ .name = dense_name },
            .host_loaded = .{ .tensor = .{
                .data = std.mem.sliceAsBytes(position_values),
                .shape = &.{ 2, axis_positions, hidden },
                .dtype = .f32,
                .name = dense_name,
                .allocator = a,
                .owns_data = false,
                .owns_shape = false,
            } },
        });
    }
    const dense_weight = try cb.getWeight(dense_name);
    defer cb.free(dense_weight);
    const before_dense = cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes;
    const dense_positioned = try addPositionEmbeddingsDevice(&cb, a, input, dense_weight, hidden, geometry);
    defer cb.free(dense_positioned);
    try std.testing.expectEqual(before_dense, cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes);
    const actual_dense = try cb.toFloat32(dense_positioned, a);
    defer a.free(actual_dense);
    for (actual_dense, actual_positioned) |got, expected| try std.testing.expectApproxEqAbs(expected, got, 2e-6);
    const retained_shape = try cb.tensorShape(dense_weight, a);
    defer a.free(retained_shape);
    try std.testing.expectEqualSlices(i64, &.{ 2, axis_positions, hidden }, retained_shape);
    try std.testing.expectError(error.InvalidTensorShape, cb.embeddingLookup(dense_weight, &.{-1}, 1, hidden));
    try std.testing.expectError(error.InvalidTensorShape, cb.embeddingLookup(dense_weight, &.{0}, 2, hidden));
    try std.testing.expectError(error.InvalidTensorShape, cb.embeddingLookup(dense_weight, &.{2 * axis_positions}, 1, hidden));
    // Official position weights arrive as packed BF16 with three axes.
    // Exercise that storage contract as well as the F32 device tensor above.
    const position_bits = try a.alloc(u16, position_values.len);
    defer a.free(position_bits);
    const rounded_positions = try a.alloc(f32, position_values.len);
    defer a.free(rounded_positions);
    for (position_values, position_bits, rounded_positions) |value, *bits, *rounded| {
        bits.* = @intCast(@as(u32, @bitCast(value)) >> 16);
        rounded.* = @bitCast(@as(u32, bits.*) << 16);
    }
    const packed_name = "video-test.position-embedding";
    {
        store.prefetch.lock();
        defer store.prefetch.unlock();
        try store.lazy_weights.put(a, packed_name, .{
            .tensor_ref = .{ .name = packed_name },
            .quantized_storage = .{
                .tensor_type = .{ .known = .BF16 },
                .raw_bytes = std.mem.sliceAsBytes(position_bits),
                .shape = &.{ 2, axis_positions, hidden },
                .raw_owned = false,
                .allocator = a,
            },
        });
    }
    const packed_tensor = try cb.getWeight(packed_name);
    defer cb.free(packed_tensor);
    const before_packed = cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes;
    const packed_result = try addPositionEmbeddingsDevice(&cb, a, input, packed_tensor, hidden, geometry);
    defer cb.free(packed_result);
    try std.testing.expectEqual(before_packed, cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes);
    const actual_packed = try cb.toFloat32(packed_result, a);
    defer a.free(actual_packed);
    for (0..rows) |row| {
        const x = row % geometry.grid_x;
        const y = (row / geometry.grid_x) % geometry.grid_y;
        for (0..hidden) |h| {
            const i = row * hidden + h;
            const expected = values[i] + (positionEmbeddingValue(rounded_positions, hidden, axis_positions, 0, x, h, false) + positionEmbeddingValue(rounded_positions, hidden, axis_positions, 1, y, h, false));
            try std.testing.expectApproxEqAbs(expected, actual_packed[i], 2e-6);
        }
    }
    const invalid_geometry = Geometry{ .width = 252, .height = 168, .grid_x = 18, .grid_y = 12, .pooled_x = 6, .pooled_y = 4 };
    try std.testing.expectError(error.InvalidPositionEmbeddingShape, addPositionEmbeddingsDevice(&cb, a, input, position_tensor, hidden, invalid_geometry));
    const expected_pool = try a.alloc(f32, geometry.tokenCount() * hidden);
    for (0..geometry.batches) |batch| {
        var single = geometry;
        single.batches = 1;
        const frame_rows = geometry.grid_x * geometry.grid_y;
        const frame_pool = try averagePoolSpatial(a, values[batch * frame_rows * hidden ..][0 .. frame_rows * hidden], cfg, single);
        defer a.free(frame_pool);
        @memcpy(expected_pool[batch * single.tokenCount() * hidden ..][0..frame_pool.len], frame_pool);
    }
    defer a.free(expected_pool);
    const before_pool = cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes;
    const pooled = try averagePoolSpatialDevice(&cb, a, input, cfg, geometry);
    defer cb.free(pooled);
    try std.testing.expectEqual(before_pool, cb.debugTimingSnapshot().provider.metal_tensor_host_mirror_download_bytes);
    const actual_pool = try cb.toFloat32(pooled, a);
    defer a.free(actual_pool);
    for (actual_pool, expected_pool) |got, want| try std.testing.expectApproxEqAbs(want, got, 4e-6);
}

fn rejectGemma4VisionReadback(_: *anyopaque, _: CT, _: std.mem.Allocator) anyerror![]f32 {
    return error.UnexpectedGemma4VisionReadback;
}

fn checkGemma4VisionResidency(cb: ComputeBackend, reference: ComputeBackend) !void {
    const allocator = std.testing.allocator;
    var resident_table = cb.vtable.*;
    resident_table.toFloat32 = rejectGemma4VisionReadback;
    const resident = ComputeBackend{ .ptr = cb.ptr, .vtable = &resident_table };
    var host_table = reference.vtable.*;
    host_table.visionRope = null;
    host_table.reshapeOp = null;
    host_table.takeRows = null;
    const host = ComputeBackend{ .ptr = reference.ptr, .vtable = &host_table };
    // Exercise two heads, non-square geometry, both positions and merge factors.
    for ([_]usize{ 1, 2 }) |merge| {
        const geometry = Geometry{ .width = 6, .height = 4, .grid_x = 6, .grid_y = 4, .pooled_x = 6 / merge, .pooled_y = 4 / merge };
        const cfg = Config{ .image_size = 6, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 }, .text_hidden = 4, .vision_hidden = 16, .head_count = 2, .block_count = 1, .intermediate_size = 32, .patch_size = 1, .layer_norm_eps = 1e-6, .rope_theta = 10_000, .spatial_merge_size = merge };
        var data: [24 * 16]f32 = undefined;
        for (&data, 0..) |*v, i| v.* = (@as(f32, @floatFromInt((i * 13) % 37)) - 18) * 0.03;
        const weights = [_]f32{ 0.7, 1.1, 0.9, 1.3, 1, 0.8, 1.2, 0.6 };
        const input = try deviceResidentFromFloat32(&cb, &data, &.{ 24, 16 });
        defer cb.free(input);
        const weight = try deviceResidentFromFloat32(&cb, &weights, &.{8});
        defer cb.free(weight);
        const reference_input = try reference.fromFloat32Shape(&data, &.{ 24, 16 });
        defer reference.free(reference_input);
        const reference_weight = try reference.fromFloat32Shape(&weights, &.{8});
        defer reference.free(reference_weight);
        for ([_]u8{ 0, 1, 2, 3 }) |stage| {
            const before = cb.debugTimingSnapshot();
            const before_runtime = cb.trainingRuntimeStats();
            const actual_ct = switch (stage) {
                0, 1 => try rmsNormHeadChunksAnd2dRope(&resident, allocator, input, weight, 24, 16, 8, geometry, 1e-6, 10_000, stage == 0),
                2 => try rmsNormHeadChunksNoScale(&resident, allocator, input, 24, 16, 8, 1e-6),
                else => try averagePoolSpatialTensor(&resident, allocator, input, cfg, geometry),
            };
            defer cb.free(actual_ct);
            const after = cb.debugTimingSnapshot();
            if (cb.kind() == .metal) {
                try std.testing.expectEqual(before.provider.metal_tensor_host_mirror_download_bytes, after.provider.metal_tensor_host_mirror_download_bytes);
                try std.testing.expectEqual(before.provider.metal_tensor_to_host_device_calls, after.provider.metal_tensor_to_host_device_calls);
            }
            if (cb.kind() == .cuda) try std.testing.expectEqual(before_runtime.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
            const expected_ct = switch (stage) {
                0, 1 => try rmsNormHeadChunksAnd2dRope(&host, allocator, reference_input, reference_weight, 24, 16, 8, geometry, 1e-6, 10_000, stage == 0),
                2 => try rmsNormHeadChunksNoScale(&host, allocator, reference_input, 24, 16, 8, 1e-6),
                else => try averagePoolSpatialTensor(&host, allocator, reference_input, cfg, geometry),
            };
            defer reference.free(expected_ct);
            const actual = try cb.toFloat32(actual_ct, allocator);
            defer allocator.free(actual);
            const expected = try reference.toFloat32(expected_ct, allocator);
            defer allocator.free(expected);
            try std.testing.expectEqual(expected.len, actual.len);
            for (expected, actual) |e, a| try std.testing.expectApproxEqAbs(e, a, 2e-5);
        }
    }
}

test "gemma4 resident vision operations match host reference" {
    try built_architectures.skipUnless(.gpt);
    const native = @import("../ops/native_compute.zig");
    var weights = native.WeightStore{ .allocator = std.testing.allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.deinitOwned();
    try populateGemma4VisionTestWeights(&weights);
    var compute = native.NativeCompute.init(std.testing.allocator, &weights, null);
    defer compute.deinit();
    try checkGemma4VisionResidency(compute.computeBackend(), compute.computeBackend());
    try checkGemma4PatchResidency(compute.computeBackend(), compute.computeBackend());
}

test "gemma4 resident vision Metal parity on hardware" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const native = @import("../ops/native_compute.zig");
    const metal = @import("../ops/metal_compute.zig");
    const allocator = std.testing.allocator;
    var weights = native.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.deinitOwned();
    try populateGemma4VisionTestWeights(&weights);
    var reference = native.NativeCompute.init(allocator, &weights, null);
    defer reference.deinit();
    var store = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = allocator, .prefix = "", .lazy_weights = .{} };
    defer store.lazy_weights.deinit(allocator);
    metal.initPrefetchQueue(&store, allocator);
    defer metal.deinitPrefetchQueue(&store);
    defer metal.deinitSharedNativeProvider(&store);
    var it = weights.resident_weights.iterator();
    while (it.next()) |entry| {
        var borrowed = entry.value_ptr.tensor;
        borrowed.owns_data = false;
        borrowed.owns_shape = false;
        try store.lazy_weights.put(allocator, entry.key_ptr.*, .{ .tensor_ref = .{ .name = entry.key_ptr.* }, .host_loaded = .{ .tensor = borrowed } });
    }
    var compute = try metal.MetalCompute.init(allocator, &store, null);
    defer compute.deinit();
    try checkGemma4VisionResidency(compute.computeBackend(), reference.computeBackend());
    try checkGemma4PatchResidency(compute.computeBackend(), reference.computeBackend());
}

test "gemma4 resident vision CUDA parity on hardware" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const native = @import("../ops/native_compute.zig");
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const allocator = std.testing.allocator;
    var weights = native.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.deinitOwned();
    try populateGemma4VisionTestWeights(&weights);
    var reference = native.NativeCompute.init(allocator, &weights, null);
    defer reference.deinit();
    var compute = cuda.CudaCompute.init(allocator) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    try checkGemma4VisionResidency(compute.computeBackend(), reference.computeBackend());
}

fn populateGemma4VisionTestWeights(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const allocator = store.allocator;
    const TensorType = @import("../backends/tensor.zig").Tensor;
    for ([_][]const u8{ "v.patch_embd.weight", "v.position_embd.weight" }) |name| {
        const shape: []const i64 = if (std.mem.eql(u8, name, "v.patch_embd.weight")) &.{ 16, 12 } else &.{ 2, 6, 16 };
        const count: usize = 192;
        var data: [count]f32 = undefined;
        for (&data, 0..) |*v, i| v.* = (@as(f32, @floatFromInt(i % 19)) - 9) * 0.02;
        const key = try @import("embedding_gemma2_media_weights.zig").name(allocator, name);
        errdefer allocator.free(key);
        const tensor = try TensorType.initFloat32(allocator, key, shape, &data);
        try store.resident_weights.put(allocator, key, .{ .tensor = tensor });
    }
}

fn checkGemma4PatchResidency(cb: ComputeBackend, reference: ComputeBackend) !void {
    const allocator = std.testing.allocator;
    const cfg = Config{ .image_size = 12, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 }, .text_hidden = 4, .vision_hidden = 16, .head_count = 2, .block_count = 1, .intermediate_size = 32, .patch_size = 2, .layer_norm_eps = 1e-6, .spatial_merge_size = 2 };
    const geometry = Geometry{ .width = 12, .height = 8, .grid_x = 6, .grid_y = 4, .pooled_x = 3, .pooled_y = 2 };
    var pixels: [3 * 12 * 8]f32 = undefined;
    for (&pixels, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 37)) / 37;
    var store = ProjectorWeights.initHuggingFace(&cb, allocator);
    defer store.deinit();
    var reference_store = ProjectorWeights.initHuggingFace(&reference, allocator);
    defer reference_store.deinit();
    var table = cb.vtable.*;
    table.toFloat32 = rejectGemma4VisionReadback;
    const resident = ComputeBackend{ .ptr = cb.ptr, .vtable = &table };
    const before = cb.debugTimingSnapshot();
    const before_runtime = cb.trainingRuntimeStats();
    const patches = try patchEmbedTensor(&resident, allocator, &store, cfg, &pixels, geometry);
    defer cb.free(patches);
    const positioned = try addPositionEmbeddingsTensor(&cb, allocator, &store, cfg, patches, geometry);
    defer cb.free(positioned);
    const after = cb.debugTimingSnapshot();
    if (cb.kind() == .metal) {
        try std.testing.expectEqual(before.provider.metal_tensor_host_mirror_download_bytes, after.provider.metal_tensor_host_mirror_download_bytes);
        try std.testing.expectEqual(before.provider.metal_tensor_to_host_device_calls, after.provider.metal_tensor_to_host_device_calls);
    }
    if (cb.kind() == .cuda) try std.testing.expectEqual(before_runtime.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
    const ref_patches = try patchEmbedTensor(&reference, allocator, &reference_store, cfg, &pixels, geometry);
    defer reference.free(ref_patches);
    const patch_data = try reference.toFloat32(ref_patches, allocator);
    defer allocator.free(patch_data);
    const expected = try addPositionEmbeddings(allocator, &reference_store, cfg, patch_data, geometry);
    defer allocator.free(expected);
    const actual = try cb.toFloat32(positioned, allocator);
    defer allocator.free(actual);
    for (expected, actual) |e, a| try std.testing.expectApproxEqAbs(e, a, 2e-5);
}

fn checkGemma4AudioFeaturesResidency(cb: ComputeBackend, _: ComputeBackend) !void {
    const allocator = std.testing.allocator;
    const frames = 17;
    const hop = 160;
    const length = 320;
    const fft = 512;
    // Exercise the 128-bin production frontend, including fused CUDA FFT routing.
    const mel_bins = 128;
    var samples: [(frames - 1) * hop + length]f32 = undefined;
    for (&samples, 0..) |*v, i| v.* = 0.3 * @sin(@as(f32, @floatFromInt(i)) * 0.037) + 0.1 * @cos(@as(f32, @floatFromInt(i)) * 0.11);
    var window: [length]f32 = undefined;
    for (&window, 0..) |*v, i| v.* = 0.5 - 0.5 * @cos(2 * std.math.pi * @as(f32, @floatFromInt(i)) / length);
    const filters = try gemma4MelFilterbank(allocator, mel_bins, fft, 16_000);
    defer allocator.free(filters);
    var mask: [frames]bool = undefined;
    for (&mask, 0..) |*v, i| v.* = i % 5 != 0;
    var expected: [frames * mel_bins]f32 = undefined;
    try gemma4LogMelFrames(allocator, &samples, frames, hop, length, fft, &window, filters, mel_bins, 1e-3, &mask, &expected, false);
    const fixture = @import("../ops/media_residency_test.zig");
    const before = fixture.Transfers.snapshot(cb);
    const output = try gemma4LogMelTensor(&cb, allocator, &samples, frames, hop, length, fft, &window, filters, mel_bins, 1e-3, &mask);
    defer cb.free(output);
    try before.expectUnchanged(cb);
    const actual = try cb.toFloat32(output, allocator);
    defer allocator.free(actual);
    try std.testing.expectEqual(expected.len, actual.len);
    // Match the established DFT-vs-FFT tolerance near the mel floor.
    for (expected, actual) |e, a| try std.testing.expectApproxEqAbs(e, a, 2e-3);
}

test "media residency gemma4 audio log-mel native parity" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onNative(fixture.noWeights, checkGemma4AudioFeaturesResidency);
}

test "media residency gemma4 audio log-mel Metal parity" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onMetal(fixture.noWeights, checkGemma4AudioFeaturesResidency);
}

test "media residency gemma4 audio log-mel CUDA parity" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(fixture.noWeights, checkGemma4AudioFeaturesResidency);
}

fn populateGemma4BatchWeights(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const fixture = @import("../ops/media_residency_test.zig");
    try populateGemma4VisionTestWeights(store);
    const a = store.allocator;
    const projection = try @import("embedding_gemma2_media_weights.zig").name(a, "mm.input_projection.weight");
    defer a.free(projection);
    try fixture.putWeight(store, projection, &.{ 8, 16 }, null);
    for (0..2) |layer| {
        for ([_][]const u8{ "ln1", "ln2", "attn_post_norm", "ffn_post_norm", "attn_q_norm", "attn_k_norm", "attn_q", "attn_k", "attn_v", "attn_out", "ffn_gate", "ffn_up", "ffn_down" }) |suffix| {
            const source = try std.fmt.allocPrint(a, "v.blk.{d}.{s}.weight", .{ layer, suffix });
            defer a.free(source);
            const mapped = try @import("embedding_gemma2_media_weights.zig").name(a, source);
            defer a.free(mapped);
            const head_norm = std.mem.eql(u8, suffix, "attn_q_norm") or std.mem.eql(u8, suffix, "attn_k_norm");
            const norm = std.mem.indexOf(u8, suffix, "norm") != null or std.mem.startsWith(u8, suffix, "ln");
            const shape: []const i64 = if (head_norm) &.{8} else if (norm) &.{16} else if (std.mem.eql(u8, suffix, "ffn_down")) &.{ 16, 32 } else if (std.mem.startsWith(u8, suffix, "ffn_")) &.{ 32, 16 } else &.{ 16, 16 };
            try fixture.putWeight(store, mapped, shape, if (norm) @as(f32, 1.0) else null);
        }
    }
}

fn checkGemma4ImageBatch(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    const cfg = Config{ .text_hidden = 8, .vision_hidden = 16, .intermediate_size = 32, .block_count = 2, .head_count = 2, .image_size = 0, .patch_size = 2, .layer_norm_eps = 1e-6, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 }, .position_embeddings_per_axis = 6, .spatial_merge_size = 2 };
    const geometry = Geometry{ .width = 12, .height = 8, .grid_x = 6, .grid_y = 4, .pooled_x = 3, .pooled_y = 2 };
    var pixels: [8][288]f32 = undefined;
    var prepared: [8]PreparedImage = undefined;
    for (&pixels, &prepared, 0..) |*row, *item, b| {
        for (row, 0..) |*v, i| v.* = @as(f32, @floatFromInt((i * 13 + b * 19) % 97)) / 97;
        item.* = .{ .allocator = a, .pixels = row, .geometry = geometry };
    }
    var weights = ProjectorWeights.initHuggingFace(&cb, a);
    defer weights.deinit();
    var ref_weights = ProjectorWeights.initHuggingFace(&reference, a);
    defer ref_weights.deinit();
    const stride = geometry.tokenCount() * cfg.text_hidden;
    for ([_]usize{ 1, 2, 4, 8 }) |batch| {
        const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        var actual = try encodePreparedImagesWithWeights(&cb, a, &weights, cfg, prepared[0..batch], .{ .max_batch = batch });
        const after = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        if (cb.kind() == .metal) {
            try std.testing.expectEqual(@as(u64, @intCast(actual.embeddings.len * 4)), after.downloads - before.downloads);
            try std.testing.expectEqual(@as(u64, 1), after.accesses - before.accesses);
        }
        if (cb.kind() == .cuda) try std.testing.expectEqual(@as(u64, @intCast(actual.embeddings.len * 4)), after.cuda_bytes - before.cuda_bytes);
        defer actual.deinit();
        // Reject activation exports during projection, including multi-cohort
        // assembly. The host compatibility API above remains independently checked.
        var resident_vtable = cb.vtable.*;
        resident_vtable.toFloat32 = rejectGemma4VisionReadback;
        const resident_cb = ComputeBackend{ .ptr = cb.ptr, .vtable = &resident_vtable };
        var resident_weights = ProjectorWeights.initHuggingFace(if (cb.kind() == .native) &cb else &resident_cb, a);
        defer resident_weights.deinit();
        const resident_before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        var resident = try encodePreparedImagesResidentWithWeights(&resident_cb, a, &resident_weights, cfg, prepared[0..batch], .{ .max_batch = @min(batch, 2) });
        defer resident.deinit();
        try std.testing.expectEqual(@min(batch, 2), resident.max_batch_executed);
        try std.testing.expectEqual((batch + 1) / 2, resident.batches_executed);
        try resident_before.expectUnchanged(cb);
        const exported = try cb.toFloat32(resident.embeddings, a);
        defer a.free(exported);
        for (actual.embeddings, exported) |expected, value| try std.testing.expectApproxEqAbs(expected, value, 2e-4);
        try std.testing.expectEqual(batch, actual.max_batch_executed);
        try std.testing.expectEqual(@as(usize, 1), actual.batches_executed);
        for (prepared[0..batch], actual.tokens_per_image, 0..) |item, length, b| {
            const expected = try encodePreparedImage(&reference, a, &ref_weights, cfg, item);
            defer a.free(expected.embeddings);
            try std.testing.expectEqual(expected.tokens, length);
            for (actual.embeddings[b * stride ..][0..stride], expected.embeddings) |v, e| try std.testing.expectApproxEqAbs(e, v, 2e-4);
        }
    }
    // Equal token counts do not make rectangular grids compatible. Preserve
    // order across differently shaped cohorts and a singleton tail.
    prepared[2].geometry = .{ .width = 8, .height = 12, .grid_x = 4, .grid_y = 6, .pooled_x = 2, .pooled_y = 3 };
    var mixed = try encodePreparedImagesWithWeights(&cb, a, &weights, cfg, prepared[0..5], .{});
    defer mixed.deinit();
    try std.testing.expectEqual(@as(usize, 3), mixed.batches_executed);
    for (prepared[0..5], 0..) |item, b| {
        const expected = try encodePreparedImage(&reference, a, &ref_weights, cfg, item);
        defer a.free(expected.embeddings);
        for (mixed.embeddings[b * stride ..][0..stride], expected.embeddings) |v, e| try std.testing.expectApproxEqAbs(e, v, 2e-4);
    }
    try std.testing.expectEqual(@as(usize, 1), try imageBatchCount(cfg, prepared[0..2], .{ .max_patch_tokens = 24 }, false));
    try std.testing.expectError(error.ImageBatchBudgetExceeded, imageBatchCount(cfg, &.{prepared[0]}, .{ .max_scratch_bytes = 1 }, false));
    try std.testing.expectError(error.InvalidImageBatch, imageBatchCount(cfg, &.{prepared[0]}, .{ .max_batch = 0 }, false));
    try std.testing.expectError(error.IncompatibleImageBatch, encodePreparedImageBatch(&cb, a, &weights, cfg, prepared[1..3]));
    var invalid = prepared[0];
    invalid.geometry.grid_x = std.math.maxInt(usize);
    try std.testing.expectError(error.InvalidImageBatch, imageBatchCount(cfg, &.{invalid}, .{}, false));
}

test "gemma4 image batching native parity and isolation" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onNative(populateGemma4BatchWeights, checkGemma4ImageBatch);
}
test "gemma4 image batching Metal parity and isolation" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onMetal(populateGemma4BatchWeights, checkGemma4ImageBatch);
}
test "gemma4 image batching CUDA parity and isolation" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(populateGemma4BatchWeights, checkGemma4ImageBatch);
}

test "gemma4 prepared audio preserves encoded PCM geometry and drains allocation failures" {
    try built_architectures.skipUnless(.gpt);
    const Runner = struct {
        fn run(a: std.mem.Allocator) !void {
            var samples: [6400]f32 = undefined;
            for (&samples, 0..) |*sample, i| sample.* = @sin(@as(f32, @floatFromInt(i)) * 0.1);
            const bytes = try audio.wav.encodeInterleaved(a, &samples, 1, .{ .audio_format = 3, .sample_rate = 16000, .bits_per_sample = 32 });
            defer a.free(bytes);
            var encoded = try prepareEmbeddingGemma2Audio(a, bytes, .{});
            defer encoded.deinit();
            var pcm = try prepareEmbeddingGemma2AudioPcm(a, .{ .samples = &samples, .sample_rate = 16000 });
            defer pcm.deinit();
            try std.testing.expectEqual(encoded.frames, pcm.frames);
            try std.testing.expectEqual(encoded.tokenCount(), pcm.tokenCount());
            try std.testing.expect(encoded.tokenCount() > 0);
            try std.testing.expectEqualSlices(bool, encoded.mask, pcm.mask);
            try std.testing.expectEqualSlices(f32, encoded.samples, pcm.samples);
            try std.testing.expectError(error.UnsupportedAudioFormat, prepareEmbeddingGemma2AudioPcm(a, .{ .samples = &samples, .sample_rate = 0 }));
        }
    };
    try Runner.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "gemma4 prepared audio rejects empty subsampled masks and preserves the first usable token" {
    try built_architectures.skipUnless(.gpt);
    const Runner = struct {
        fn run(a: std.mem.Allocator) !void {
            const samples: [161]f32 = @splat(0.1);
            for ([_]usize{ 128, 129, 160, 161 }) |length| {
                const bytes = try audio.wav.encodeInterleaved(a, samples[0..length], 1, .{ .audio_format = 3, .sample_rate = 16000, .bits_per_sample = 32 });
                defer a.free(bytes);
                for ([_]bool{ false, true }) |encoded| {
                    var prepared = (if (encoded)
                        prepareEmbeddingGemma2Audio(a, bytes, .{})
                    else
                        prepareEmbeddingGemma2AudioPcm(a, .{ .samples = samples[0..length], .sample_rate = 16000 })) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        try std.testing.expectEqual(error.EmptyEmbeddingInput, err);
                        try std.testing.expect(length <= 160);
                        continue;
                    };
                    defer prepared.deinit();
                    try std.testing.expectEqual(@as(usize, 161), length);
                    try std.testing.expectEqual(@as(usize, 1), prepared.tokenCount());
                }
            }
        }
    };
    try Runner.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "Gemma4 CUDA mapped F32 projector linear preserves orientation and repeated loads" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const compat = @import("../io/compat.zig");
    var compute = @import("../ops/cuda/cuda_compute.zig").CudaCompute.init(a) catch |err| return @import("../ops/cuda/testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.gemma4.e4b_sm89_qualified = true;
    const cb = compute.computeBackend();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/projector.gguf", .{tmp.sub_path});
    defer a.free(path);
    try writeVideoTestProjector(a, path, false, 2);
    const absolute = try compat.cwd().realPathFileAlloc(compat.io(), path, a);
    defer a.free(absolute);
    const projector = try ProjectorStore.open(a, absolute);
    defer projector.close();
    const name = "v.blk.0.ffn_down.weight";
    var source = try loadTensorF32(projector.gguf, name);
    defer source.deinit();
    for (0..2) |_| {
        for ([_]bool{ false, true }) |transpose| {
            const in_dim: usize = if (transpose) 16 else 32;
            const out_dim: usize = if (transpose) 32 else 16;
            const weight = try loadLinearWeightCt(&cb, a, projector.gguf, name, in_dim, out_dim);
            defer cb.free(weight);
            const actual = try cb.toFloat32(weight, a);
            defer a.free(actual);
            for (0..out_dim) |row| for (0..in_dim) |col| {
                const expected = source.data[if (transpose) col * 32 + row else row * 32 + col];
                try std.testing.expectEqual(expected, actual[row * in_dim + col]);
            };
        }
        try std.testing.expectError(error.InvalidTensorShape, loadLinearWeightCt(&cb, a, projector.gguf, name, 17, 32));
    }
}

fn writeVideoTestProjector(a: std.mem.Allocator, path: []const u8, unified: bool, patch: u32) !void {
    const writer = @import("../gguf/writer.zig");
    const patch_dim = @as(u64, patch) * patch * 3;
    const metadata = [_]gguf_format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "clip" } },
        .{ .key = "clip.vision.projector_type", .value = .{ .string = if (unified) "gemma4uv" else "gemma4v" } },
        .{ .key = "clip.vision.projection_dim", .value = .{ .u32 = 8 } },
        .{ .key = "clip.vision.embedding_length", .value = .{ .u32 = 16 } },
        .{ .key = "clip.vision.feed_forward_length", .value = .{ .u32 = 32 } },
        .{ .key = "clip.vision.block_count", .value = .{ .u32 = if (unified) 0 else 1 } },
        .{ .key = "clip.vision.attention.head_count", .value = .{ .u32 = 2 } },
        .{ .key = "clip.vision.image_size", .value = .{ .u32 = patch * 6 } },
        .{ .key = "clip.vision.patch_size", .value = .{ .u32 = patch } },
        .{ .key = "clip.vision.projector_scale_factor", .value = .{ .u32 = 1 } },
    };
    const tensors = [_]writer.TensorSpec{
        .{ .name = "v.patch_embd.weight", .dimensions = if (unified) &.{ patch_dim, 16 } else &.{ patch, patch, 3, 16 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.position_embd.weight", .dimensions = &.{ 16, 6, 2 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "mm.input_projection.weight", .dimensions = &.{ 16, 8 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.patch_embd.bias", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.patch_norm.1.weight", .dimensions = &.{patch_dim}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.patch_norm.1.bias", .dimensions = &.{patch_dim}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.patch_norm.2.weight", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.patch_norm.2.bias", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.patch_norm.3.weight", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.patch_norm.3.bias", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.ln1.weight", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.ln2.weight", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_post_norm.weight", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.ffn_post_norm.weight", .dimensions = &.{16}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_q_norm.weight", .dimensions = &.{8}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_k_norm.weight", .dimensions = &.{8}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_q.weight", .dimensions = &.{ 16, 16 }, .tensor_type = .{ .known = .F16 } },
        .{ .name = "v.blk.0.attn_k.weight", .dimensions = &.{ 16, 16 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_v.weight", .dimensions = &.{ 16, 16 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_out.weight", .dimensions = &.{ 16, 16 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.ffn_gate.weight", .dimensions = &.{ 16, 32 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.ffn_up.weight", .dimensions = &.{ 32, 16 }, .tensor_type = .{ .known = .BF16 } },
        .{ .name = "v.blk.0.ffn_down.weight", .dimensions = &.{ 32, 16 }, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_q.input_min", .dimensions = &.{1}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.attn_q.input_max", .dimensions = &.{1}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.ffn_down.output_min", .dimensions = &.{1}, .tensor_type = .{ .known = .F32 } },
        .{ .name = "v.blk.0.ffn_down.output_max", .dimensions = &.{1}, .tensor_type = .{ .known = .F32 } },
    };
    var layout = try writer.buildLayout(a, &metadata, &tensors);
    defer layout.deinit(a);
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try bytes.appendSlice(a, layout.header_bytes);
    const data_start = std.mem.alignForward(usize, bytes.items.len, @intCast(layout.alignment));
    try bytes.appendNTimes(a, 0, data_start - bytes.items.len);
    for (tensors, layout.offsets) |tensor, offset| {
        try bytes.appendNTimes(a, 0, data_start + offset - bytes.items.len);
        var count: usize = 1;
        for (tensor.dimensions) |dim| count *= @intCast(dim);
        for (0..count) |i| {
            const norm = std.mem.indexOf(u8, tensor.name, "norm") != null;
            const bias = std.mem.endsWith(u8, tensor.name, ".bias");
            const value: f32 = if (std.mem.endsWith(u8, tensor.name, "_min")) -0.3 else if (std.mem.endsWith(u8, tensor.name, "_max")) 0.3 else if (bias) 0 else if (norm) 1 else (@as(f32, @floatFromInt((i * 11 + 7) % 29)) - 14) * 0.02;
            if (tensor.tensor_type == .known and (tensor.tensor_type.known == .F16 or tensor.tensor_type.known == .BF16)) {
                var raw: [2]u8 = undefined;
                const bits: u16 = if (tensor.tensor_type.known == .F16) @bitCast(@as(f16, @floatCast(value))) else @truncate(@as(u32, @bitCast(value)) >> 16);
                std.mem.writeInt(u16, &raw, bits, .little);
                try bytes.appendSlice(a, &raw);
            } else {
                var raw: [4]u8 = undefined;
                std.mem.writeInt(u32, &raw, @bitCast(value), .little);
                try bytes.appendSlice(a, &raw);
            }
        }
    }
    const compat = @import("../io/compat.zig");
    try compat.cwd().writeFile(compat.io(), .{ .sub_path = path, .data = bytes.items });
}

test "gemma4 video portable generation projects large edited AV1 and AVC transport streams" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    const compat = @import("../io/compat.zig");
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.deinitOwned();
    var compute = native.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/video.gguf", .{tmp.sub_path});
    defer a.free(path);
    try writeVideoTestProjector(a, path, false, 2);
    const absolute = try compat.cwd().realPathFileAlloc(compat.io(), path, a);
    defer a.free(absolute);
    const projector = try ProjectorStore.open(a, absolute);
    defer projector.close();

    const original = @embedFile("../testdata/video/codecs/av1.mp4");
    const bytes = try a.alloc(u8, 64 * 1024 * 1024 + 8);
    defer a.free(bytes);
    @memcpy(bytes[0..original.len], original);
    const padding = bytes[original.len..];
    @memset(padding, 0);
    std.mem.writeInt(u32, padding[0..4], @intCast(padding.len), .big);
    @memcpy(padding[4..8], "free");
    const edit = std.mem.indexOf(u8, original, "elst").? + 4;
    std.mem.writeInt(u32, bytes[edit + 8 ..][0..4], 2000, .big);
    std.mem.writeInt(i32, bytes[edit + 12 ..][0..4], 6144, .big);
    const video_input = @import("../pipelines/embedding_gemma2_video.zig");
    try std.testing.expectError(error.ResourceLimitExceeded, video_input.selectedPresentationUs(a, bytes, .{}, .{ .timestamps = .{} }, null));
    const reference = try video_input.selectedPresentationUs(a, bytes, .{}, .reference, null);
    defer a.free(reference);
    // The edit begins at 375 ms, inside the 250 ms picture. Reference
    // sampling selects that picture and the 1250 ms picture in source time.
    try std.testing.expectEqualSlices(i64, &.{ 0, 875000 }, reference);
    var projected = try @import("../pipelines/gemma4_video.zig").encode(&cb, .{}, a, projector, bytes);
    defer projected.deinit();
    try std.testing.expectEqualSlices(i64, &.{ 0, 1125000 }, projected.timestamps_us);
    try std.testing.expectEqual(@as(usize, 2), projected.images.tokens_per_image.len);
    try std.testing.expect(projected.stats.decoder_source_bytes.? > 0);
    try std.testing.expect(projected.stats.decoded_frames == null);

    // Append a valid AVC filler NAL to the last unbounded video PES. Every TS
    // continuation carries elementary stream bytes, including the final RBSP stop.
    const ts = @embedFile("../testdata/video/closed.ts");
    const extra_packets = 12 * 1024 * 1024 / 184;
    const large_ts = try a.alloc(u8, ts.len + extra_packets * 188);
    defer a.free(large_ts);
    @memcpy(large_ts[0..ts.len], ts);
    const last_header = ts[ts.len - 188 ..][0..4];
    for (0..extra_packets) |i| {
        const packet = large_ts[ts.len + i * 188 ..][0..188];
        @memcpy(packet[0..3], last_header[0..3]);
        packet[1] &= 0x1f;
        packet[3] = 0x10 | @as(u8, @intCast((@as(usize, last_header[3]) + i + 1) % 16));
        @memset(packet[4..], 0xff);
        if (i == 0) packet[4..8].* = .{ 0, 0, 1, 12 };
    }
    large_ts[large_ts.len - 1] = 0x80;
    var plain = try @import("../pipelines/gemma4_video.zig").encode(&cb, .{}, a, projector, ts);
    defer plain.deinit();
    var large = try @import("../pipelines/gemma4_video.zig").encode(&cb, .{}, a, projector, large_ts);
    defer large.deinit();
    try std.testing.expectEqualSlices(i64, plain.timestamps_us, large.timestamps_us);
    try std.testing.expectEqualSlices(usize, plain.images.tokens_per_image, large.images.tokens_per_image);
    const expected = try cb.toFloat32(plain.images.embeddings, a);
    defer a.free(expected);
    const actual = try cb.toFloat32(large.images.embeddings, a);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, expected, actual);
}

test "gemma4 video CUDA and portable preparation share the video resize policy" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda or @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    var compute = try cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .gemma4);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/video.gguf", .{tmp.sub_path});
    defer a.free(path);
    try writeVideoTestProjector(a, path, false, 16);
    const compat = @import("../io/compat.zig");
    const absolute = try compat.cwd().realPathFileAlloc(compat.io(), path, a);
    defer a.free(absolute);
    const projector = try ProjectorStore.open(a, absolute);
    defer projector.close();

    var frames = try PortableVideoFrames.init(&cb, a, projector, 1);
    defer frames.deinit();
    const rgb = @embedFile("../testdata/video/gemma4-rgb601.rgb");
    const view = image.ImageU8{ .data = rgb, .width = 32, .height = 16, .format = .rgb8 };
    try frames.prepare(0, view, 32, 16);
    const frame = frames.prepared[0].?;
    const w: u32 = @intCast(frame.geometry.width);
    const h: u32 = @intCast(frame.geometry.height);
    const expected_policy: image.Resample = if (compute.ctx.info.compute_major >= 8 and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_VIDEO_BICUBIC", true)) .torchvision_bicubic else .bilinear;
    const reference = try image.preprocessImageViewRectScaledWithResample(a, view, w, h, frames.cfg.image_mean, frames.cfg.image_std, 1.0 / 255.0, expected_policy);
    defer a.free(reference);
    try std.testing.expectEqualSlices(f32, reference, frame.pixels);
    if (expected_policy == .bilinear) return;

    const resident = try compute.createEmbeddingGemma2Tensor(&.{ 16, 32, 3 }, .u8);
    defer cb.free(resident);
    const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(resident));
    try tensor.buffer.copyFromHost(&compute.ctx, rgb);
    const patches = try compute.preprocessResidentRgb(resident, 32, 16, w, h, .channel_planar_centered);
    defer cb.free(patches);
    const actual = try cb.toFloat32(patches, a);
    defer a.free(actual);
    for (0..h) |y| for (0..w) |x| for (0..3) |c| {
        const patch = (y / 16) * (w / 16) + x / 16;
        const pixel = (y % 16) * 16 + x % 16;
        try std.testing.expectEqual(2 * frame.pixels[(c * h + y) * w + x] - 1, actual[(patch * 3 + c) * 256 + pixel]);
    };
}

test "gemma4 video CUDA projects resident frames and matches native patch projection" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda or @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const compat = @import("../io/compat.zig");
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const native = @import("../ops/native_compute.zig");
    var compute = try cuda.CudaCompute.init(a);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var native_weights = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_weights.deinitOwned();
    var reference = native.NativeCompute.init(a, &native_weights, null);
    defer reference.deinit();
    const ref_cb = reference.computeBackend();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/video.gguf", .{tmp.sub_path});
    defer a.free(path);
    for ([_]bool{ false, true }) |unified| {
        try writeVideoTestProjector(a, path, unified, 2);
        const absolute = try compat.cwd().realPathFileAlloc(compat.io(), path, a);
        defer a.free(absolute);
        const projector = try ProjectorStore.open(a, absolute);
        defer projector.close();
        var guarded_vtable = cb.vtable.*;
        guarded_vtable.toFloat32 = rejectGemma4VisionReadback;
        const guarded = ComputeBackend{ .ptr = cb.ptr, .vtable = &guarded_vtable };
        const before = cb.trainingRuntimeStats();
        var video = try encodeProjectedVideoResident(&guarded, a, projector, @embedFile("../testdata/video/closed.mp4"), false);
        defer video.deinit();
        try std.testing.expectEqual(before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
        try std.testing.expect(video.stats.selected_frames > 0);
        try std.testing.expect(video.stats.decoded_frames.? > video.stats.selected_frames);
        try std.testing.expectEqual(video.stats.selected_frames, video.timestamps_us.len);
        if (!unified) {
            const pipeline = @import("../pipelines/gemma4_video.zig");
            const long_clip = @embedFile("../testdata/video/h264-18001.mp4");
            try std.testing.expectError(error.DecoderEnvelopeExceeded, encodeProjectedVideoResident(&guarded, a, projector, long_clip, false));
            var fallback = try pipeline.encode(&cb, .{}, a, projector, long_clip);
            defer fallback.deinit();
            try std.testing.expectEqual(@as(usize, 32), fallback.timestamps_us.len);
            try std.testing.expectEqual(@as(i64, 0), fallback.timestamps_us[0]);
            try std.testing.expectEqual(@as(i64, 60000000), fallback.timestamps_us[31]);
            const prompt = try @import("gemma4_multimodal.zig").expandVideoPromptText(a, "<|video|>", fallback.timestamps_us, .none);
            defer a.free(prompt);
            try std.testing.expect(std.mem.endsWith(u8, prompt, "01:00 <|image|>"));
        }
        const cfg = try parseConfig(&projector.gguf.parsed);
        const g = targetGeometry(cfg, 160, 96);
        const pixels = try a.alloc(f32, 3 * g.width * g.height);
        defer a.free(pixels);
        for (pixels, 0..) |*value, i| value.* = @as(f32, @floatFromInt((i * 7) % 253)) / 255;
        const patches = try a.alloc(f32, pixels.len);
        defer a.free(patches);
        for (0..g.grid_y) |gy| for (0..g.grid_x) |gx| for (0..3) |c| for (0..cfg.patch_size) |py| for (0..cfg.patch_size) |px| {
            patches[(((gy * g.grid_x + gx) * 3 + c) * cfg.patch_size + py) * cfg.patch_size + px] = pixels[c * g.width * g.height + (gy * cfg.patch_size + py) * g.width + gx * cfg.patch_size + px];
        };
        var weights = ProjectorWeights.init(&guarded, a, projector.gguf, projector);
        defer weights.deinit();
        var ref_weights = ProjectorWeights.init(&ref_cb, a, projector.gguf, projector);
        defer ref_weights.deinit();
        const input = try cb.fromFloat32Shape(patches, &.{ @intCast(g.grid_x * g.grid_y), @intCast(cfg.patch_size * cfg.patch_size * 3) });
        defer cb.free(input);
        const got = try encodeResidentPatches(&guarded, a, &weights, cfg, input, g);
        defer cb.free(got.embeddings);
        const expected = try encodePreparedImageBatch(&ref_cb, a, &ref_weights, cfg, &.{.{ .allocator = a, .pixels = pixels, .geometry = g }});
        defer a.free(expected.embeddings);
        const actual = try cb.toFloat32(got.embeddings, a);
        defer a.free(actual);
        try std.testing.expectEqual(expected.embeddings.len, actual.len);
        for (expected.embeddings, actual) |want, value| try std.testing.expectApproxEqAbs(want, value, 0.0002);
    }
}

test "gemma4 video CUDA bicubic projection matches native embeddings for both projector formats" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda or @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const video = @import("../ops/cuda/video.zig");
    const native = @import("../ops/native_compute.zig");
    const compat = @import("../io/compat.zig");
    const a = std.testing.allocator;
    var compute = try cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .gemma4);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var native_weights = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_weights.deinitOwned();
    var reference = native.NativeCompute.init(a, &native_weights, null);
    defer reference.deinit();
    const ref_cb = reference.computeBackend();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/bicubic.gguf", .{tmp.sub_path});
    defer a.free(path);

    var preprocessor = try video.Preprocessor.init(a, &compute.ctx);
    defer preprocessor.deinit();
    const Oracle = struct {
        gpu: *cuda.CudaCompute,
        pre: *video.Preprocessor,
        weights: *ProjectorWeights,
        cfg: Config,
        embeddings: []const f32,
        timestamps: []const i64,
        counts: []const usize,
        frame_index: usize = 0,
        offset: usize = 0,

        // Layer norm largely cancels an affine input error. Also assert the
        // range at the actual patch_norm.1 boundary before comparing embeddings.
        fn checkUnifiedInput(raw: *anyopaque, input: CT, gamma: CT, beta: CT, dim: usize, eps: f32) !CT {
            const gpu: *cuda.CudaCompute = @ptrCast(@alignCast(raw));
            const backend = gpu.computeBackend();
            if (dim == 16 * 16 * 3) {
                const values = try backend.toFloat32(input, std.testing.allocator);
                defer std.testing.allocator.free(values);
                for (values) |value| try std.testing.expect(value >= 0 and value <= 1);
            }
            return backend.layerNorm(input, gamma, beta, dim, eps);
        }

        fn consume(raw: *anyopaque, frame: video.Frame) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const allocator = self.weights.allocator;
            const raster = frame.rasterSize();
            const display = try frame.displaySize();
            const rgb = try self.pre.rgb8Gemma4(self.gpu, frame);
            defer self.gpu.computeBackend().free(rgb);
            const bytes = try allocator.alloc(u8, @as(usize, raster[0]) * raster[1] * 3);
            defer allocator.free(bytes);
            const tensor: *cuda.CudaTensor = @ptrCast(@alignCast(rgb));
            try tensor.buffer.copyToHost(&self.gpu.ctx, bytes);
            try self.gpu.ctx.synchronize();
            const g = targetGeometry(self.cfg, display[0], display[1]);
            const prepared = try prepareImageViewAtGeometry(allocator, self.weights, self.cfg, .{ .data = bytes, .width = raster[0], .height = raster[1], .format = .rgb8 }, g, .torchvision_bicubic);
            defer prepared.deinit();
            const expected = try encodePreparedImageBatch(self.weights.cb, allocator, self.weights, self.cfg, &.{prepared});
            defer allocator.free(expected.embeddings);
            try std.testing.expect(self.frame_index < self.timestamps.len);
            try std.testing.expectEqual(frame.timestamp_us, self.timestamps[self.frame_index]);
            try std.testing.expectEqual(expected.tokens, self.counts[self.frame_index]);
            const end = self.offset + expected.embeddings.len;
            try std.testing.expect(end <= self.embeddings.len);
            for (expected.embeddings, self.embeddings[self.offset..end]) |e, v| try std.testing.expectApproxEqAbs(e, v, 0.0002);
            self.offset = end;
            self.frame_index += 1;
        }
    };
    for ([_]bool{ false, true }) |unified| {
        const clip: []const u8 = if (unified) @embedFile("../testdata/video/h264-two-pps.mp4") else @embedFile("../testdata/video/closed.mp4");
        try writeVideoTestProjector(a, path, unified, 16);
        const absolute = try compat.cwd().realPathFileAlloc(compat.io(), path, a);
        defer a.free(absolute);
        const projector = try ProjectorStore.open(a, absolute);
        defer projector.close();
        var cfg = try parseConfig(&projector.gguf.parsed);
        cfg.max_image_tokens = video_tokens_per_frame;
        if (videoResample(&cb, cfg) != .torchvision_bicubic) return error.SkipZigTest;
        var vtable = cb.vtable.*;
        if (unified) vtable.layerNorm = Oracle.checkUnifiedInput;
        const guarded = ComputeBackend{ .ptr = cb.ptr, .vtable = &vtable };
        var projected = try encodeProjectedVideoResident(&guarded, a, projector, clip, false);
        defer projected.deinit();
        const portable_times = try @import("../pipelines/embedding_gemma2_video.zig").selectedPresentationUs(a, clip, .{}, .gemma4, null);
        defer a.free(portable_times);
        if (unified) try std.testing.expectEqual(@as(usize, 1), projected.timestamps_us.len);
        try std.testing.expectEqualSlices(i64, portable_times, projected.timestamps_us);
        const actual = try cb.toFloat32(projected.images.embeddings, a);
        defer a.free(actual);
        var weights = ProjectorWeights.init(&ref_cb, a, projector.gguf, projector);
        defer weights.deinit();
        var oracle = Oracle{ .gpu = &compute, .pre = &preprocessor, .weights = &weights, .cfg = cfg, .embeddings = actual, .timestamps = projected.timestamps_us, .counts = projected.images.tokens_per_image };
        _ = try video.decodeMp4Sampled(a, &compute.ctx, clip, .{ .context = &oracle, .consume = Oracle.consume }, .gemma4);
        try std.testing.expectEqual(actual.len, oracle.offset);
        try std.testing.expectEqual(projected.timestamps_us.len, oracle.frame_index);
    }
}

const ScalarClampLookupBackend = struct {
    mode: enum { unsupported, missing },
    calls: usize = 0,

    fn lookup(ctx: *anyopaque, _: []const u8) anyerror!ops.ImmutableScalarF32Lookup {
        const self: *ScalarClampLookupBackend = @ptrCast(@alignCast(ctx));
        self.calls += 1;
        return switch (self.mode) {
            .unsupported => .unsupported,
            .missing => .missing,
        };
    }
};

test "resident scalar clamp lookup treats unmapped optional bounds as missing" {
    try built_architectures.skipUnless(.gpt);
    const native_compute = @import("../ops/native_compute.zig");
    var table = native_compute.vtable_impl;
    table.immutableResidentScalarF32 = ScalarClampLookupBackend.lookup;

    // The official input projection has a mapped weight and deliberately no
    // clamp-bound mappings. It must produce an empty clamp spec without ever
    // consulting the backend for a fabricated tensor name.
    var unmapped = ScalarClampLookupBackend{ .mode = .missing };
    const unmapped_cb = ComputeBackend{ .ptr = &unmapped, .vtable = &table };
    const unmapped_result = try loadResidentScalarClampSpec(&unmapped_cb, "a.input_projection");
    switch (unmapped_result) {
        .spec => |spec| try std.testing.expect(!spec.clipsInput() and !spec.clipsOutput()),
        .unsupported => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 0), unmapped.calls);

    // A mapped clipped projection still asks for all four optional bounds;
    // supported negative lookups remain a valid empty spec.
    var missing = ScalarClampLookupBackend{ .mode = .missing };
    const missing_cb = ComputeBackend{ .ptr = &missing, .vtable = &table };
    const missing_result = try loadResidentScalarClampSpec(&missing_cb, "a.blk.0.ffn_up_1");
    switch (missing_result) {
        .spec => |spec| try std.testing.expect(!spec.clipsInput() and !spec.clipsOutput()),
        .unsupported => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 4), missing.calls);

    // An unsupported backend remains distinguishable so callers retain the
    // existing host-tensor fallback.
    var unsupported = ScalarClampLookupBackend{ .mode = .unsupported };
    const unsupported_cb = ComputeBackend{ .ptr = &unsupported, .vtable = &table };
    try std.testing.expect((try loadResidentScalarClampSpec(&unsupported_cb, "a.blk.0.ffn_up_1")) == .unsupported);
    try std.testing.expectEqual(@as(usize, 1), unsupported.calls);
}

fn checkCudaEmbeddingVisionBatch(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const heads = 12;
    const dim = 64;
    for ([_]usize{ 9, 18 }) |sequence| {
        const stride = sequence * heads * dim;
        const values = try a.alloc(f32, 3 * stride);
        defer a.free(values);
        for (values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 0.017) * 0.2;
        const tensor = try cb.fromFloat32Shape(values, &.{ @intCast(3 * sequence), heads * dim });
        defer cb.free(tensor);
        const before = cb.trainingRuntimeStats();
        const batched = (try cb.tryScaledDotProductAttentionEmbeddingGemma2Vision(tensor, tensor, tensor, 3, sequence, heads, dim)) orelse return error.SkipZigTest;
        defer cb.free(batched);
        try std.testing.expectEqual(before.d2h_bytes, cb.trainingRuntimeStats().d2h_bytes);
        const actual = try cb.toFloat32(batched, a);
        defer a.free(actual);
        for (0..3) |index| {
            const row = try cb.fromFloat32Shape(values[index * stride ..][0..stride], &.{ @intCast(sequence), heads * dim });
            defer cb.free(row);
            const result = (try cb.tryScaledDotProductAttentionEmbeddingGemma2Vision(row, row, row, 1, sequence, heads, dim)) orelse return error.TestUnexpectedResult;
            defer cb.free(result);
            const expected = try cb.toFloat32(result, a);
            defer a.free(expected);
            for (expected, actual[index * stride ..][0..stride]) |e, v| try std.testing.expectApproxEqAbs(e, v, 1e-6);
        }
    }
}

test "gemma4 CUDA embedding vision attention batches preserve image isolation" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(fixture.noWeights, checkCudaEmbeddingVisionBatch);
}

test "gemma4 deferred CUDA raster preparation owns RGB rows and drains allocation failures" {
    try built_architectures.skipUnless(.gpt);
    const Runner = struct {
        fn run(a: std.mem.Allocator) !void {
            var source = [_]u8{ 1, 2, 3, 255, 4, 5, 6, 255, 99, 99, 99, 99, 7, 8, 9, 255, 10, 11, 12, 255, 99, 99, 99, 99 };
            const raster = antfly_image.BorrowedRasterAttachment{ .bytes = &source, .width = 2, .height = 2, .stride_bytes = 12 };
            const prepared = try prepareEmbeddingGemma2RasterForBackend(a, raster, .cuda);
            defer prepared.deinit();
            try std.testing.expectEqual(@as(usize, 0), prepared.pixels.len);
            try std.testing.expectEqual(@as(usize, 12), prepared.retainedBytes());
            @memset(&source, 0);
            try std.testing.expectEqualSlices(u8, &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 }, prepared.source.?.data);
            try validatePreparedImage(embeddingGemma2ImageConfig(), prepared);
        }
    };
    try Runner.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

fn singleGeometry(g: Geometry) Geometry {
    var single = g;
    single.batches = 1;
    return single;
}

fn populateVisionViewLifetimeWeights(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const fixture = @import("../ops/media_residency_test.zig");
    const a = store.allocator;
    for (0..2) |layer| {
        for ([_][]const u8{ "ln1", "ln2", "attn_post_norm", "ffn_post_norm", "attn_q_norm", "attn_k_norm", "attn_q", "attn_k", "attn_v", "attn_out", "ffn_gate", "ffn_up", "ffn_down" }) |suffix| {
            const source = try std.fmt.allocPrint(a, "v.blk.{d}.{s}.weight", .{ layer, suffix });
            defer a.free(source);
            const mapped = try @import("embedding_gemma2_media_weights.zig").name(a, source);
            defer a.free(mapped);
            const head_norm = std.mem.eql(u8, suffix, "attn_q_norm") or std.mem.eql(u8, suffix, "attn_k_norm");
            const norm = std.mem.indexOf(u8, suffix, "norm") != null or std.mem.startsWith(u8, suffix, "ln");
            const shape: []const i64 = if (head_norm) &.{32} else if (norm) &.{64} else if (std.mem.eql(u8, suffix, "ffn_down")) &.{ 64, 128 } else if (std.mem.startsWith(u8, suffix, "ffn_")) &.{ 128, 64 } else &.{ 64, 64 };
            try fixture.putWeight(store, mapped, shape, if (norm) @as(f32, 1) else null);
        }
    }
}

fn checkVisionViewLifetimeEncoderTile(cb: ComputeBackend, reference: ComputeBackend) !void {
    try checkVisionViewLifetime(cb, reference, .encoder_tile);
}

fn checkVisionViewLifetimeVendorMatrix(cb: ComputeBackend, reference: ComputeBackend) !void {
    try checkVisionViewLifetime(cb, reference, .vendor_matrix);
}

fn checkVisionViewLifetime(cb: ComputeBackend, reference: ComputeBackend, route: @import("../backends/metal_runtime.zig").TestF32LinearRoute) !void {
    const a = std.testing.allocator;
    const metal = @import("../ops/metal_compute.zig");
    const runtime = @import("../backends/metal_runtime.zig");
    const route_env = try route.apply();
    defer route_env.restore();
    const compute: *metal.MetalCompute = @ptrCast(@alignCast(cb.ptr));
    compute.require_f32_linears = true;
    const raw = compute.provider_impl.raw_decode_runtime;
    const cfg = Config{ .text_hidden = 64, .vision_hidden = 64, .intermediate_size = 128, .block_count = 2, .head_count = 2, .image_size = 0, .patch_size = 2, .layer_norm_eps = 1e-6, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 }, .position_embeddings_per_axis = 6, .spatial_merge_size = 2 };
    const geometry = Geometry{ .width = 12, .height = 8, .grid_x = 6, .grid_y = 4, .pooled_x = 3, .pooled_y = 2 };
    var values: [24 * 64]f32 = undefined;
    for (&values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 13) % 97)) - 48)) / 97;
    var actual = try deviceResidentFromFloat32(&cb, &values, &.{ 24, 64 });
    defer cb.free(actual);
    var expected = try reference.fromFloat32Shape(&values, &.{ 24, 64 });
    defer reference.free(expected);
    var weights = ProjectorWeights.initHuggingFace(&cb, a);
    defer weights.deinit();
    var reference_weights = ProjectorWeights.initHuggingFace(&reference, a);
    defer reference_weights.deinit();
    for (0..2) |layer| {
        const before = runtime.runtimeMemorySnapshot(raw);
        const next = try encoderBlockBatch(&cb, a, &weights, cfg, actual, geometry, layer, 1, null);
        cb.free(actual);
        actual = next;
        const reference_next = try encoderBlockBatch(&reference, a, &reference_weights, cfg, expected, geometry, layer, 1, null);
        reference.free(expected);
        expected = reference_next;
        // A layer's projections are vendor products with cached views, or
        // encoder tiles (24 rows) with neither.
        const vendor_calls = runtime.runtimeMemorySnapshot(raw).mps_dense_linear_active_frame_calls - before.mps_dense_linear_active_frame_calls;
        if (route == .vendor_matrix) try std.testing.expect(vendor_calls >= 7) else try std.testing.expectEqual(@as(u64, 0), vendor_calls);
        try std.testing.expectEqual(@as(u64, 0), runtime.antfly_metal_decode_runtime_linear_view_bytes(raw, runtime.decoder_runtime_linear_slot_capacity));
    }
    // An external frame owns its completion boundary. Its views must remain
    // valid through all queued consumers and may only retire after that wait.
    try std.testing.expect(try cb.decoderRuntimeBeginFrame());
    errdefer cb.decoderRuntimeCancelFrame() catch {};
    const external = try encoderBlockBatch(&cb, a, &weights, cfg, actual, geometry, 0, 1, null);
    defer cb.free(external);
    try std.testing.expect(cb.decoderRuntimeHasActiveFrame());
    try std.testing.expectEqual(route == .vendor_matrix, runtime.antfly_metal_decode_runtime_linear_view_bytes(raw, runtime.decoder_runtime_linear_slot_capacity) > 0);
    try cb.decoderRuntimeSubmitAndWaitFrame();
    try cb.releaseFrameActivationViews();
    const external_reference = try encoderBlockBatch(&reference, a, &reference_weights, cfg, expected, geometry, 0, 1, null);
    defer reference.free(external_reference);
    const got = try cb.toFloat32(external, a);
    defer a.free(got);
    const want = try reference.toFloat32(external_reference, a);
    defer a.free(want);
    try std.testing.expectEqual(want.len, got.len);
    for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);
}

test "embeddinggemma2 Metal video vision layers retire completed MPS views and preserve external frame ownership" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(populateVisionViewLifetimeWeights, checkVisionViewLifetimeEncoderTile);
    try @import("../ops/media_residency_test.zig").onMetal(populateVisionViewLifetimeWeights, checkVisionViewLifetimeVendorMatrix);
}

test "model aware media audio preflight matches independently prepared feature masks" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    for ([_]u32{ 8000, 16000, 44100, 48000 }) |rate| {
        for ([_]usize{ 11, 41, 97, 1000 }) |milliseconds| {
            const samples = try a.alloc(f32, @as(usize, rate) * milliseconds / 1000);
            defer a.free(samples);
            @memset(samples, 0.125);
            var prepared = try prepareAudioPcm(a, .{ .samples = samples, .sample_rate = rate }, 128, true, false);
            defer prepared.deinit();
            try std.testing.expectEqual(prepared.tokenCount() + 4, try embeddingGemma2PcmSequenceLength(samples.len, rate));
        }
    }
    try std.testing.expectError(error.AudioTooLong, embeddingGemma2PcmSequenceLength(480001, 16000));
}

test "embeddinggemma2 native SIMD audio local attention matches scalar masks tails chunks and parallel rows" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    for ([_]usize{ 1, 31, 65 }) |rows| for ([_]usize{ 7, 16 }) |dim| for ([_]bool{ false, true }) |exclude| for ([_]f32{ -1e9, -3 }) |invalid_value| {
        const heads = 2;
        const hidden = heads * dim;
        const params = @import("../ops/ops.zig").Gemma4AudioLocalAttentionParams{ .rows = rows, .hidden = hidden, .heads = heads, .head_dim = dim, .chunk = 12, .context_left = 13, .context = 24, .k_scale = audioKeyScale(), .logit_cap = 50, .invalid_value = invalid_value, .exclude_farthest_key = exclude };
        const values = try a.alloc(f32, rows * hidden * 3 + 13 * hidden + dim);
        defer a.free(values);
        for (values, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.173) * 0.4;
        const q = values[0 .. rows * hidden];
        const k = values[rows * hidden ..][0 .. rows * hidden];
        const v = values[2 * rows * hidden ..][0 .. rows * hidden];
        const rel = values[3 * rows * hidden ..][0 .. 13 * hidden];
        const scales = values[3 * rows * hidden + 13 * hidden ..];
        const valid = try a.alloc(bool, rows);
        defer a.free(valid);
        const mask = try a.alloc(f32, rows);
        defer a.free(mask);
        for (valid, mask, 0..) |*b, *m, i| {
            b.* = i % 7 != 0;
            m.* = if (b.*) 1 else 0;
        }
        const expected = try audioLocalAttentionReference(a, params, q, k, v, rel, scales, valid);
        defer a.free(expected);
        for ([_]?std.Io{ null, std.testing.io }) |io| {
            const actual = try @import("../ops/native_audio_attention.zig").forward(a, io, params, q, k, v, rel, scales, mask);
            defer a.free(actual);
            for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-6);
        }
    };
}

test "embeddinggemma2 fused vision normalization rotation preserves original axis layout" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var store = @import("../ops/native_compute.zig").WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = @import("../ops/native_compute.zig").NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const rows = 12;
    const dim = 64;
    var values: [rows * 2 * dim]f32 = undefined;
    var weights: [dim]f32 = undefined;
    for (&values, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.137);
    for (&weights, 0..) |*w, i| w.* = 0.5 + @as(f32, @floatFromInt(i)) / 64;
    const input = try cb.fromFloat32Shape(&values, &.{ rows, 2 * dim });
    defer cb.free(input);
    const weight = try cb.fromFloat32Shape(&weights, &.{dim});
    defer cb.free(weight);
    const geometry = Geometry{ .width = 48, .height = 32, .grid_x = 3, .grid_y = 2, .pooled_x = 3, .pooled_y = 2 };
    for ([_]bool{ false, true }) |compensate| {
        var expected = values;
        activations.rmsNorm(&expected, &weights, dim, 1e-6);
        apply2dRope(&expected, rows, 2 * dim, dim, geometry, 10000, compensate);
        const result = (try cb.visionNormRope(input, weight, visionNormRopeParams(rows, 2 * dim, dim, geometry, 1e-6, 10000, compensate).?)).?;
        defer cb.free(result);
        const actual = try cb.toFloat32(result, a);
        defer a.free(actual);
        for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 5e-6);
    }
}

fn checkFusedVisionKernels(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    var values: [12 * 128]f32 = undefined;
    var weights: [64]f32 = undefined;
    for (&values, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.173);
    for (&weights, 0..) |*x, i| x.* = 0.75 + @as(f32, @floatFromInt(i)) / 64;
    const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&values, &.{ 12, 128 }));
    defer cb.free(input);
    const weight = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&weights, &.{64}));
    defer cb.free(weight);
    const cpu_input = try reference.fromFloat32Shape(&values, &.{ 12, 128 });
    defer reference.free(cpu_input);
    const cpu_weight = try reference.fromFloat32Shape(&weights, &.{64});
    defer reference.free(cpu_weight);
    for ([_]bool{ false, true }) |frame| for ([_]f32{ 1, 8 }) |scale| {
        if (frame) try std.testing.expect(try cb.decoderRuntimeBeginFrame());
        var active = frame;
        defer if (active) cb.decoderRuntimeCancelFrame() catch {};
        const p = @import("../ops/ops.zig").VisionNormRopeParams{ .rows = 12, .hidden = 128, .head_dim = 64, .grid_x = 3, .grid_y = 2, .eps = 1e-6, .theta = 10000, .scale = scale };
        const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        const result = (try cb.visionNormRope(input, weight, p)).?;
        defer cb.free(result);
        const gated = (try cb.activationMultiply(result, input, .gelu)).?;
        defer cb.free(gated);
        if (active) {
            try cb.decoderRuntimeSubmitAndWaitFrame();
            active = false;
        }
        try before.expectUnchanged(cb);
        const cpu_result = (try reference.visionNormRope(cpu_input, cpu_weight, p)).?;
        defer reference.free(cpu_result);
        const cpu_gated = try reference.gelu(cpu_result);
        defer reference.free(cpu_gated);
        const cpu_product = try reference.multiply(cpu_gated, cpu_input);
        defer reference.free(cpu_product);
        const expected = try reference.toFloat32(cpu_product, a);
        defer a.free(expected);
        const actual = try cb.toFloat32(gated, a);
        defer a.free(actual);
        for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-5);
    };
}

test "embeddinggemma2 Metal fused vision RoPE and gated GELU retain frames without downloads" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onMetal(fixture.noWeights, checkFusedVisionKernels);
}

fn putSmallAudioWeight(store: *@import("../ops/native_compute.zig").WeightStore, source: []const u8, shape: []const i64, constant: ?f32) !void {
    const mapped = try @import("embedding_gemma2_media_weights.zig").name(store.allocator, source);
    defer store.allocator.free(mapped);
    try @import("../ops/media_residency_test.zig").putWeight(store, mapped, shape, constant);
}
fn populateAudioCohortWeights(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const a = store.allocator;
    try putSmallAudioWeight(store, "a.conv1d.0.weight", &.{ 4, 1, 3, 3 }, null);
    try putSmallAudioWeight(store, "a.conv1d.1.weight", &.{ 2, 4, 3, 3 }, null);
    try putSmallAudioWeight(store, "a.conv1d.0.norm.weight", &.{4}, 1);
    try putSmallAudioWeight(store, "a.conv1d.1.norm.weight", &.{2}, 1);
    try putSmallAudioWeight(store, "a.input_projection.weight", &.{ 16, 4 }, null);
    try putSmallAudioWeight(store, "a.pre_encode.out.weight", &.{ 24, 16 }, null);
    try putSmallAudioWeight(store, "a.pre_encode.out.bias", &.{24}, null);
    try putSmallAudioWeight(store, "mm.a.input_projection.weight", &.{ 8, 24 }, null);
    for (0..8) |layer| {
        for ([_][]const u8{ "ffn_norm", "ffn_post_norm", "ffn_norm_1", "ffn_post_norm_1", "attn_pre_norm", "attn_post_norm", "norm_conv", "conv_norm", "ln2" }) |suffix| {
            const name = try std.fmt.allocPrint(a, "a.blk.{d}.{s}.weight", .{ layer, suffix });
            defer a.free(name);
            try putSmallAudioWeight(store, name, &.{16}, 1);
        }
        var name_buf: [128]u8 = undefined;
        try putSmallAudioWeight(store, try fmt(&name_buf, "a.blk.{d}.conv_dw.weight", .{layer}), &.{ 16, 1, 5 }, null);
        try putSmallAudioWeight(store, try fmt(&name_buf, "a.blk.{d}.per_dim_scale.weight", .{layer}), &.{8}, 0);
        try putSmallAudioWeight(store, try fmt(&name_buf, "a.blk.{d}.attn_k_rel.weight", .{layer}), &.{ 16, 16 }, null);
        for ([_][]const u8{ "ffn_up", "ffn_down", "ffn_up_1", "ffn_down_1", "conv_pw1", "conv_pw2", "attn_q", "attn_k", "attn_v", "attn_out" }) |suffix| {
            const up = std.mem.startsWith(u8, suffix, "ffn_up") or std.mem.eql(u8, suffix, "conv_pw1");
            const down = std.mem.startsWith(u8, suffix, "ffn_down");
            const shape: []const i64 = if (up) &.{ 32, 16 } else if (down) &.{ 16, 32 } else &.{ 16, 16 };
            const name = try std.fmt.allocPrint(a, "a.blk.{d}.{s}.weight", .{ layer, suffix });
            defer a.free(name);
            try putSmallAudioWeight(store, name, shape, null);
            for ([_][]const u8{ "input_min", "input_max", "output_min", "output_max" }) |bound| {
                const key = try std.fmt.allocPrint(a, "a.blk.{d}.{s}.{s}", .{ layer, suffix, bound });
                defer a.free(key);
                try putSmallAudioWeight(store, key, &.{}, if (std.mem.endsWith(u8, bound, "min")) -10000 else 10000);
            }
        }
    }
}
fn checkAudioCohort(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    if (comptime @import("build_options").enable_metal) {
        if (cb.isDirect(.metal)) {
            const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
            compute.require_f32_linears = true;
        }
    }
    const cfg = AudioConfig{ .text_hidden = 8, .audio_hidden = 16, .output_hidden = 24, .intermediate_size = 32, .block_count = 8, .head_count = 2, .mel_bins = 8, .conv_channels0 = 4, .conv_channels1 = 2, .layer_norm_eps = 1e-6, .exclude_farthest_key = true };
    var first_data: [2105 * 8]f32 = undefined;
    var second_data: [13 * 8]f32 = undefined;
    for (&first_data, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.173);
    for (&second_data, 0..) |*x, i| x.* = @cos(@as(f32, @floatFromInt(i)) * 0.271);
    var first_mask: [2105]bool = @splat(true);
    var second_mask: [13]bool = @splat(true);
    first_mask[0] = false;
    first_mask[16] = false;
    second_mask[12] = false;
    var first = AudioFeatures{ .allocator = a, .data = &first_data, .resident = null, .mask = &first_mask, .frames = 2105, .mel_bins = 8 };
    var second = AudioFeatures{ .allocator = a, .data = &second_data, .resident = null, .mask = &second_mask, .frames = 13, .mel_bins = 8 };
    var weights = ProjectorWeights.initHuggingFace(&cb, a);
    defer weights.deinit();
    var ref_weights = ProjectorWeights.initHuggingFace(&reference, a);
    defer ref_weights.deinit();
    var lengths: [2]usize = undefined;
    const transfers = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    const submits_before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits;
    const combined = try encodeAudioFeatureCohortResident(&cb, a, &weights, cfg, &.{ &first, &second }, &lengths, null);
    defer cb.free(combined.embeddings);
    try transfers.expectUnchanged(cb);
    if (cb.kind() == .metal and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_PIPELINED_AUDIO") and !gemma4AudioMetalProfileEnabled() and platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_STAGES") == null) {
        const submits = cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits - submits_before;
        try std.testing.expect(submits > 0 and submits < cfg.block_count + 3);
        std.debug.print("embeddinggemma2 audio_cohort layers={} frame_submits={}\n", .{ cfg.block_count, submits });
        try std.testing.expect(!cb.decoderRuntimeHasActiveFrame() and !cb.decoderRuntimeHasSubmittedFrame());
        const Pending = struct {
            fn check(raw: ?*anyopaque) !void {
                const backend: *const ComputeBackend = @ptrCast(@alignCast(raw.?));
                if (backend.decoderRuntimeHasSubmittedFrame()) return error.Cancelled;
            }
        };
        var interrupted = cb;
        interrupted.execution_control = .{ .ptr = @constCast(&cb), .check_fn = Pending.check };
        var interrupted_weights = ProjectorWeights.initHuggingFace(&interrupted, a);
        defer interrupted_weights.deinit();
        try std.testing.expectError(error.Cancelled, encodeAudioFeatureCohortResident(&interrupted, a, &interrupted_weights, cfg, &.{ &first, &second }, &lengths, null));
        try std.testing.expect(!cb.decoderRuntimeHasActiveFrame() and !cb.decoderRuntimeHasSubmittedFrame());
    }

    const actual = try cb.toFloat32(combined.embeddings, a);
    defer a.free(actual);
    var offset: usize = 0;
    for ([_]*AudioFeatures{ &first, &second }, lengths) |features, count| {
        const single = try encodeAudioFeaturesResident(&reference, a, &ref_weights, cfg, features);
        defer reference.free(single.embeddings);
        const expected = try reference.toFloat32(single.embeddings, a);
        defer a.free(expected);
        try std.testing.expectEqual(single.tokens, count);
        for (actual[offset * cfg.text_hidden ..][0..expected.len], expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 3e-4);
        offset += count;
    }
    try std.testing.expectEqual(combined.tokens, offset);
    const Cancel = struct {
        var calls: usize = 0;
        fn check(_: ?*anyopaque) !void {
            calls += 1;
            if (calls == 4) return error.Cancelled;
        }
    };
    var canceled = cb;
    canceled.execution_control = .{ .check_fn = Cancel.check };
    var canceled_weights = ProjectorWeights.initHuggingFace(&canceled, a);
    defer canceled_weights.deinit();
    Cancel.calls = 0;
    try std.testing.expectError(error.Cancelled, encodeAudioFeatureCohortResident(&canceled, a, &canceled_weights, cfg, &.{ &first, &second }, &lengths, null));
    try std.testing.expect(!cb.decoderRuntimeHasActiveFrame());
    const retry = try encodeAudioFeatureCohortResident(&cb, a, &weights, cfg, &.{ &first, &second }, &lengths, null);
    defer cb.free(retry.embeddings);
    const retried = try cb.toFloat32(retry.embeddings, a);
    defer a.free(retried);
    for (actual, retried) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-6);
    if (cb.kind() == .metal) {
        try std.testing.expect(cb.decoderRuntimeSetPipelinedFrames(true));
        defer _ = cb.decoderRuntimeSetPipelinedFrames(false);
        var external_pending = false;
        defer if (external_pending) cb.decoderRuntimeWaitSubmittedFrame() catch {};
        try std.testing.expect(try cb.decoderRuntimeBeginFrame());
        const precursor = (try cb.multiplyScalar(combined.embeddings, 1)).?;
        defer cb.free(precursor);
        try cb.detachFrameActivationViews();
        try cb.decoderRuntimeSubmitFrame();
        external_pending = true;
        var external_active = try cb.decoderRuntimeBeginFrame();
        try std.testing.expect(external_active);
        defer if (external_active) cb.decoderRuntimeCancelFrame() catch {};
        const external = try encodeAudioFeatureCohortResident(&cb, a, &weights, cfg, &.{ &first, &second }, &lengths, null);
        defer cb.free(external.embeddings);
        try std.testing.expect(cb.decoderRuntimeHasActiveFrame());
        try std.testing.expect(cb.decoderRuntimeHasSubmittedFrame());
        try cb.detachFrameActivationViews();
        try cb.decoderRuntimeWaitSubmittedFrame();
        external_pending = false;
        try cb.decoderRuntimeSubmitAndWaitFrame();
        external_active = false;
        try cb.releaseFrameActivationViews();
        const external_values = try cb.toFloat32(external.embeddings, a);
        defer a.free(external_values);
        for (actual, external_values) |x, y| try std.testing.expectApproxEqAbs(x, y, 3e-4);
    }
}

test "embeddinggemma2 native conformer cohort preserves clip boundaries and cancellation retry" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onNative(populateAudioCohortWeights, checkAudioCohort);
}
test "embeddinggemma2 Metal conformer cohort preserves clip boundaries without activation downloads" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(populateAudioCohortWeights, checkAudioCohort);
}

test "embeddinggemma2 CUDA audio preparation accepts model-valid clips beyond thirty seconds" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const generic = @import("inference_audio");
    const samples = try a.alloc(f32, 40 * 16000);
    defer a.free(samples);
    @memset(samples, 0.125);
    const bytes = try generic.wav.encodeMono(a, samples, .{ .sample_rate = 16000, .audio_format = 1, .bits_per_sample = 16 });
    defer a.free(bytes);
    var prepared = try prepareEmbeddingGemma2AudioForBackend(a, bytes, .{}, .cuda);
    defer prepared.deinit();
    try std.testing.expect(prepared.tokenCount() > 750);
    const bound = try embeddingGemma2EncodedAudioSequenceBound(bytes);
    try std.testing.expect(bound >= prepared.tokenCount() + 4);
    try std.testing.expect(bound < 1100);
    try std.testing.expectEqual(@as(usize, 8192), try embeddingGemma2EncodedAudioSequenceBound("OggSxxxxxxxx"));
    // Same header with an invalid rate must fail before any PCM allocation.
    const rate: [4]u8 = bytes[24..28].*;
    @memset(bytes[24..28], 0);
    try std.testing.expectError(error.UnsupportedAudioFormat, embeddingGemma2EncodedAudioSequenceBound(bytes));
    @memcpy(bytes[24..28], &rate);
}

test "embeddinggemma2 audio QKV packing uses an overflow-safe activation budget" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(audioQkvFits(751, 1024));
    try std.testing.expect(audioQkvFits(4096, 1024));
    try std.testing.expect(!audioQkvFits(8192, 1024));
    try std.testing.expect(!audioQkvFits(std.math.maxInt(usize), 1024));
}

fn checkAudioSegmentKernels(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const rows = 53;
    const hidden = 32;
    const dim = 16;
    const spans = [_]usize{ 17, 31, 5 };
    var data: [rows * hidden]f32 = undefined;
    var rel: [13 * hidden]f32 = undefined;
    var scales: [dim]f32 = @splat(0.25);
    var starts: [rows]f32 = undefined;
    var mask: [rows]bool = undefined;
    for (&data, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.17) * 0.1;
    for (&rel, 0..) |*x, i| x.* = @cos(@as(f32, @floatFromInt(i)) * 0.13) * 0.1;
    var offset: usize = 0;
    for (spans) |span| {
        for (offset..offset + span) |row| {
            starts[row] = @floatFromInt(offset);
            mask[row] = row % 7 != 0;
        }
        offset += span;
    }
    const source = try cb.fromFloat32Shape(&data, &.{ rows, hidden });
    defer cb.free(source);
    const relative = try cb.fromFloat32Shape(&rel, &.{ 13, hidden });
    defer cb.free(relative);
    const scale = try cb.fromFloat32Shape(&scales, &.{dim});
    defer cb.free(scale);
    const transfer_audit = @import("../execution/transfer_audit.zig");
    var mask_transfers: transfer_audit.Audit = .{};
    const masks = bind: {
        try transfer_audit.begin(&mask_transfers);
        defer transfer_audit.end();
        break :bind try AudioLayerInputs.bindMasks(&cb, a, &mask, &spans, true);
    };
    defer cb.free(masks.valid);
    const validity = masks.tags.?;
    defer cb.free(validity);
    const metadata = masks.starts.?;
    defer cb.free(metadata);
    if (cb.kind() == .cuda) {
        try std.testing.expectEqual(@as(u64, 1), mask_transfers.upload_calls);
        try std.testing.expectEqual(@as(u64, 3 * rows * @sizeOf(f32)), mask_transfers.upload_bytes);
        try std.testing.expectEqual(@as(u64, 0), mask_transfers.device_copy_calls);
        var compact_transfers: transfer_audit.Audit = .{};
        const compact = bind: {
            try transfer_audit.begin(&compact_transfers);
            defer transfer_audit.end();
            break :bind try AudioLayerInputs.bindMasks(&cb, a, &mask, &spans, false);
        };
        defer cb.free(compact.valid);
        defer cb.free(compact.starts.?);
        try std.testing.expect(compact.tags == null);
        try std.testing.expectEqual(@as(u64, 1), compact_transfers.upload_calls);
        try std.testing.expectEqual(@as(u64, 2 * rows * @sizeOf(f32)), compact_transfers.upload_bytes);
        try std.testing.expectEqual(@as(u64, 0), compact_transfers.device_copy_calls);
    }
    for ([_]f32{ -1e9, -3 }) |invalid| {
        var params = ops.Gemma4AudioLocalAttentionParams{ .rows = rows, .hidden = hidden, .heads = 2, .head_dim = dim, .chunk = 12, .context_left = 13, .context = 24, .k_scale = audioKeyScale(), .logit_cap = 50, .invalid_value = invalid, .exclude_farthest_key = true, .segmented = true };
        const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        const result = (try cb.gemma4AudioLocalAttention(source, source, source, relative, scale, validity, params)) orelse return error.UnsupportedResidentGemma4Audio;
        defer cb.free(result);
        try before.expectUnchanged(cb);
        const actual = try cb.toFloat32(result, a);
        defer a.free(actual);
        if (cb.kind() == .cuda) {
            var scale_handles = [_]CT{scale};
            const inputs: AudioLayerInputs = .{
                .allocator = a,
                .valid_mask = &mask,
                .segments = &spans,
                .rel_in = relative,
                .valid_ct = masks.valid,
                .ones = scale,
                .scales_host = &.{},
                .scales = &scale_handles,
            };
            const cfg: AudioConfig = .{
                .text_hidden = hidden,
                .audio_hidden = hidden,
                .output_hidden = hidden,
                .intermediate_size = hidden,
                .block_count = 1,
                .head_count = 2,
                .mel_bins = 128,
                .layer_norm_eps = 1e-5,
                .attention_chunk_size = 12,
                .attention_context_left = 13,
                .attention_invalid_logits_value = invalid,
                .exclude_farthest_key = true,
            };
            const transfers = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
            const assigned = try audioLocalAttention(&cb, a, cfg, source, source, source, relative, 0, &inputs);
            defer cb.free(assigned);
            try transfers.expectUnchanged(cb);
            const assigned_values = try cb.toFloat32(assigned, a);
            defer a.free(assigned_values);
            for (actual, assigned_values) |expected, value| try std.testing.expectApproxEqAbs(expected, value, 2e-5);
        }
        offset = 0;
        for (spans) |span| {
            params.rows = span;
            params.segmented = false;
            const values = data[offset * hidden ..][0 .. span * hidden];
            const expected = try audioLocalAttentionReference(a, params, values, values, values, &rel, &scales, mask[offset..][0..span]);
            defer a.free(expected);
            for (expected, actual[offset * hidden ..][0 .. span * hidden]) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-5);
            offset += span;
        }
    }
    var weights: [3 * hidden]f32 = @splat(0.25);
    const weight = try cb.fromFloat32Shape(&weights, &.{ 3, hidden });
    defer cb.free(weight);
    const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    const op = cb.vtable.depthwiseCausalConv1dSegmented orelse return error.UnsupportedResidentGemma4Audio;
    const result = (try op(cb.ptr, source, weight, metadata, rows, hidden, 3)) orelse return error.UnsupportedResidentGemma4Audio;
    defer cb.free(result);
    try before.expectUnchanged(cb);
    const actual = try cb.toFloat32(result, a);
    defer a.free(actual);
    for (0..rows) |row| for (0..hidden) |col| {
        var expected: f32 = 0;
        for (0..3) |k| {
            if (row + k < 2 + @as(usize, @intFromFloat(starts[row]))) continue;
            expected += data[(row + k - 2) * hidden + col] * 0.25;
        }
        try std.testing.expectApproxEqAbs(expected, actual[row * hidden + col], 1e-6);
    };
}

test "embeddinggemma2 Metal segmented audio kernels match isolated clips with finite masks" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkAudioSegmentKernels);
}

test "embeddinggemma2 CUDA segmented audio kernels match isolated clips with finite masks" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkAudioSegmentKernels);
}

fn checkSpatialPoolPreparation(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    if (cb.isDirect(.cuda)) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        compute.capability_profile = .embedding_gemma2;
        compute.embedding_gemma2.policy.spatial_pool = true;
    }
    const a = std.testing.allocator;
    const fixture = @import("../ops/media_residency_test.zig");
    for ([_]usize{ 1, 2, 3 }) |merge| for ([_]usize{ 33, 768 }) |dim| {
        const geometry = Geometry{ .width = 6, .height = 6, .grid_x = 6, .grid_y = 6, .pooled_x = 6 / merge, .pooled_y = 6 / merge };
        const cfg = Config{ .image_size = 6, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 }, .text_hidden = 4, .vision_hidden = dim, .head_count = 1, .block_count = 1, .intermediate_size = dim * 2, .patch_size = 1, .layer_norm_eps = 1e-6, .rope_theta = 10000, .spatial_merge_size = merge };
        const values = try a.alloc(f32, 2 * 36 * dim);
        defer a.free(values);
        for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.037);
        const weights = try a.alloc(f32, dim * 2);
        defer a.free(weights);
        for (weights, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 7)) / 8;
        const input = try deviceResidentFromFloat32(&cb, values, &.{ 72, @intCast(dim) });
        defer cb.free(input);
        const bias = try deviceResidentFromFloat32(&cb, weights[0..dim], &.{@intCast(dim)});
        defer cb.free(bias);
        const scale = try deviceResidentFromFloat32(&cb, weights[dim..], &.{@intCast(dim)});
        defer cb.free(scale);
        const baseline = try averagePoolSpatialBatchTensor(&cb, a, input, cfg, geometry, 2);
        defer cb.free(baseline);
        const expected_pool = try cb.toFloat32(baseline, a);
        defer a.free(expected_pool);
        for ([_]bool{ false, true }) |standardize| {
            var active = if (cb.kind() == .metal) try cb.decoderRuntimeBeginFrame() else false;
            defer if (active) cb.decoderRuntimeCancelFrame() catch {};
            const before = fixture.Transfers.snapshot(cb);
            const result = (try cb.spatialPoolPrepare(input, if (standardize) bias else null, if (standardize) scale else null, .{ .batch = 2, .grid_x = 6, .grid_y = 6, .merge = @intCast(merge), .dim = @intCast(dim) })).?;
            defer cb.free(result);
            if (active) {
                try cb.decoderRuntimeSubmitAndWaitFrame();
                active = false;
            }
            try before.expectUnchanged(cb);
            const actual = try cb.toFloat32(result, a);
            defer a.free(actual);
            for (expected_pool, actual, 0..) |pooled, got, i| {
                const expected = if (standardize) (pooled - weights[i % dim]) * weights[dim + i % dim] else pooled;
                try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(got)));
            }
        }
        try std.testing.expectError(error.InvalidTensorShape, cb.spatialPoolPrepare(input, null, null, .{ .batch = 2, .grid_x = 6, .grid_y = 5, .merge = 3, .dim = @intCast(dim) }));
    };
}

test "embeddinggemma2 Metal spatial projector preparation is bitwise and stays resident in frames" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onMetal(fixture.noWeights, checkSpatialPoolPreparation);
}

test "embeddinggemma2 CUDA spatial projector preparation is bitwise and stays resident" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(fixture.noWeights, checkSpatialPoolPreparation);
}

test "embeddinggemma2 audio frontend recipe builds once under concurrent preparation and preserves borrowed owners" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const recipe = try a.create(AudioFrontendRecipe);
    defer a.destroy(recipe);
    recipe.* = .{};
    const Worker = struct {
        fn run(plan: *AudioFrontendRecipe) void {
            const view = plan.get(128, true).?;
            std.debug.assert(view.window.len == 320 and view.filters.len == 128 * 257 and view.basis.len == 514 * 320);
        }
    };
    {
        var futures: [4]std.Io.Future(void) = undefined;
        var started: usize = 0;
        defer for (futures[0..started]) |*future| future.await(std.testing.io);
        for (&futures) |*future| {
            future.* = try std.testing.io.concurrent(Worker.run, .{recipe});
            started += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 1), recipe.builds);
    try std.testing.expectEqual(@as(usize, 1), recipe.basis_builds);
    const reference_filters = try gemma4MelFilterbank(a, 128, 512, 16000);
    defer a.free(reference_filters);
    try std.testing.expectEqualSlices(f32, reference_filters, &recipe.filters);
    try std.testing.expect(recipe.get(64, true) == null);
    try std.testing.expect(@sizeOf(AudioFrontendRecipe) < 2 * 1024 * 1024);
    const samples: [3200]f32 = @splat(0.25);
    var first = try prepareEmbeddingGemma2AudioPcm(a, .{ .samples = &samples, .sample_rate = 16000 });
    var second = try prepareEmbeddingGemma2AudioPcm(a, .{ .samples = &samples, .sample_rate = 16000 });
    defer second.deinit();
    try std.testing.expect(!first.owns_frontend and !second.owns_frontend);
    try std.testing.expect(first.window.ptr == second.window.ptr and first.filters.ptr == second.filters.ptr);
    first.deinit();
    try std.testing.expectEqualSlices(f32, reference_filters, second.filters);
    try std.testing.expectEqual(second.samples.len * @sizeOf(f32) + second.mask.len, second.retainedBytes());
    const basis = recipe.get(128, true).?.basis;
    const reference_basis = try a.alloc(f32, basis.len);
    defer a.free(reference_basis);
    fillAudioDftBasis(reference_basis, 320, 512);
    try std.testing.expectEqualSlices(f32, reference_basis, basis);
}

fn populateBf16DepthwiseWeight(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const a = store.allocator;
    const name = "audio_tower.layers.0.lconv1d.depthwise_conv1d.weight";
    const key = try a.dupe(u8, name);
    errdefer a.free(key);
    // BF16 values 1..6, in hidden-first checkpoint layout.
    var tensor = try @import("../backends/tensor.zig").Tensor.initInt16(a, key, &.{ 2, 1, 3 }, &.{ 0x3f80, 0x4000, 0x4040, 0x4080, 0x40a0, 0x40c0 });
    errdefer tensor.deinit();
    tensor.dtype = .bf16;
    try store.resident_weights.put(a, key, .{ .tensor = tensor });
}

fn checkBf16DepthwiseWeight(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    for (0..2) |iteration| {
        // A fresh request-local store must reuse the device constant cache.
        var weights = ProjectorWeights.initHuggingFace(&cb, a);
        defer weights.deinit();
        const downloads = cb.trainingRuntimeStats().d2h_bytes;
        const hits = compute.embedding_gemma2.constant_hits;
        const result = try depthwiseConvWeightCt(&cb, a, &weights, "a.blk.0.conv_dw.weight", 3, 2);
        if (iteration == 0) {
            // Cold preparation widens and transposes on the device.
            try std.testing.expectEqual(downloads, cb.trainingRuntimeStats().d2h_bytes);
            try std.testing.expectEqual(hits, compute.embedding_gemma2.constant_hits);
        } else {
            // Check before the intentional result readback below.
            try std.testing.expectEqual(downloads, cb.trainingRuntimeStats().d2h_bytes);
            try std.testing.expectEqual(hits + 1, compute.embedding_gemma2.constant_hits);
        }
        const values = try cb.toFloat32(result, a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 1, 4, 2, 5, 3, 6 }, values);
        try std.testing.expect((try cb.tensorShapeMatches(result, &.{ 3, 2 })).?);
    }
}

test "embeddinggemma2 CUDA BF16 depthwise preparation widens before transpose and warm reuse" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer store.deinitOwned();
    try populateBf16DepthwiseWeight(&store);
    var compute = @import("../ops/cuda/cuda_compute.zig").CudaCompute.init(a) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    compute.capability_profile = .embedding_gemma2;
    var it = store.resident_weights.iterator();
    while (it.next()) |entry| {
        try compute.insertBf16WeightFromTensor(try a.dupe(u8, entry.key_ptr.*), &entry.value_ptr.tensor);
    }
    try checkBf16DepthwiseWeight(compute.computeBackend(), compute.computeBackend());
}

fn populateAudioScaleCacheWeights(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const cfg = embeddingGemma2AudioConfig();
    for (0..cfg.block_count) |layer| {
        var buf: [128]u8 = undefined;
        const name = try std.fmt.bufPrint(&buf, "a.blk.{d}.per_dim_scale.weight", .{layer});
        const mapped = try @import("embedding_gemma2_media_weights.zig").name(store.allocator, name);
        defer store.allocator.free(mapped);
        try @import("../ops/media_residency_test.zig").putWeight(store, mapped, &.{@intCast(cfg.headDim())}, null);
    }
}
fn checkAudioScaleCache(cb: ComputeBackend, _: ComputeBackend) !void {
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    compute.capability_profile = .embedding_gemma2;
    const a = std.testing.allocator;
    var weights = ProjectorWeights.initHuggingFace(&cb, a);
    defer weights.deinit();
    const cfg = embeddingGemma2AudioConfig();
    const valid: [17]bool = @splat(true);
    var first = try AudioLayerInputs.initCached(&cb, a, &weights, cfg, &valid, &.{});
    defer first.deinit(&cb);
    const before = cb.trainingRuntimeStats().d2h_bytes;
    var second = try AudioLayerInputs.initCached(&cb, a, &weights, cfg, &valid, &.{});
    defer second.deinit(&cb);
    try std.testing.expectEqual(before, cb.trainingRuntimeStats().d2h_bytes);
    try std.testing.expectEqual(@as(u64, 12), compute.embedding_gemma2.audio_constant_hits);
    for (first.scales, second.scales) |left, right| {
        const x = try cb.toFloat32(left, a);
        defer a.free(x);
        const y = try cb.toFloat32(right, a);
        defer a.free(y);
        try std.testing.expectEqualSlices(f32, x, y);
    }
}
test "embeddinggemma2 CUDA warm audio constants avoid all twelve query scale readbacks" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(populateAudioScaleCacheWeights, checkAudioScaleCache);
}

fn populateBatchedPatchWeight(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const mapped = try @import("embedding_gemma2_media_weights.zig").name(store.allocator, "v.patch_embd.weight");
    defer store.allocator.free(mapped);
    try @import("../ops/media_residency_test.zig").putWeight(store, mapped, &.{ 16, 768 }, null);
}
fn checkBatchedPatchPreparation(cb: ComputeBackend, _: ComputeBackend) !void {
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    try std.testing.expect(compute.capability_profile == .embedding_gemma2);
    const a = std.testing.allocator;
    var cfg = embeddingGemma2ImageConfig();
    cfg.vision_hidden = 16;
    const geometry = Geometry{ .width = 32, .height = 48, .grid_x = 2, .grid_y = 3, .pooled_x = 2, .pooled_y = 3 };
    var pixels: [3][23 * 19 * 3]u8 = undefined;
    var prepared: [3]PreparedImage = undefined;
    for (&pixels, &prepared, 0..) |*data, *item, b| {
        for (data, 0..) |*pixel, i| pixel.* = @truncate(i * 11 + b * 39);
        item.* = .{ .allocator = a, .pixels = &.{}, .geometry = geometry, .source = .{ .data = data, .width = 23, .height = 19, .format = .rgb8 } };
    }
    var weights = ProjectorWeights.initHuggingFace(&cb, a);
    defer weights.deinit();
    const before = compute.embedding_gemma2.patch_rows_written;
    const patches = try prepareDeviceBatchPatches(&cb, a, cfg, &prepared);
    defer cb.free(patches);
    try std.testing.expectEqual(@as(usize, 18), compute.embedding_gemma2.patch_rows_written - before);
    // The device pixel producer declares eager BF16 storage. Check each
    // actual final span against the independent finite-byte oracle before
    // comparing projection schedules; do not reuse its scalar implementation.
    const source_bits = @embedFile("../testdata/embeddinggemma2_pixel_source_bf16.bin");
    const patch_values = try cb.toFloat32(patches, a);
    defer a.free(patch_values);
    const legacy_patch_values = try a.alloc(f32, patch_values.len);
    defer a.free(legacy_patch_values);
    var source_boundary_differences: usize = 0;
    for (prepared, 0..) |item, batch_index| {
        const normalized = try image.preprocessImageViewRectScaledWithResample(a, item.source.?, @intCast(geometry.width), @intCast(geometry.height), cfg.image_mean, cfg.image_std, 1.0 / 255.0, .pillow_bicubic);
        defer a.free(normalized);
        for (0..geometry.grid_y) |gy| for (0..geometry.grid_x) |gx| for (0..16) |py| for (0..16) |px| for (0..3) |channel| {
            const value = normalized[channel * geometry.width * geometry.height + (gy * 16 + py) * geometry.width + gx * 16 + px];
            const byte: u8 = @intFromFloat(@round(value * 255));
            try std.testing.expectEqual(value, @as(f32, @floatFromInt(byte)) * @as(f32, 1.0 / 255.0));
            const expected_bits = std.mem.readInt(u16, source_bits[@as(usize, byte) * 2 ..][0..2], .little);
            const expected: f32 = @bitCast(@as(u32, expected_bits) << 16);
            const index = ((batch_index * 6 + gy * geometry.grid_x + gx) * 256 + py * 16 + px) * 3 + channel;
            try std.testing.expectEqual(expected, patch_values[index]);
            legacy_patch_values[index] = 2 * (value - 0.5);
            if (expected != legacy_patch_values[index]) source_boundary_differences += 1;
        };
    }
    try std.testing.expect(source_boundary_differences > 0);
    const weight = try projectorLinearWeightCt(&cb, a, &weights, "v.patch_embd.weight", 768, 16);
    // Both sides must use the same declared source recipe. The explicit
    // unselected arm retains the original full-F32 projection behavior.
    for ([_]bool{ true, false }) |source_projection| {
        var route_cfg = cfg;
        route_cfg.embedding_gemma2_f32_attention = source_projection;
        const projection_patches = if (source_projection) patches else try deviceResidentFromFloat32(&cb, legacy_patch_values, &.{ 18, 768 });
        defer if (!source_projection) cb.free(projection_patches);
        const phase_sequence = (try sourceVisionSequence(&cb, route_cfg, geometry)) orelse 6;
        const batch = try sourcePatchProjection(&cb, route_cfg, projection_patches, weight, geometry, prepared.len);
        defer cb.free(batch);
        const actual = try cb.toFloat32(batch, a);
        defer a.free(actual);
        var f32_projection_non_bf16: usize = 0;
        for (actual) |value| {
            if (source_projection) try std.testing.expectEqual(@as(u32, 0), @as(u32, @bitCast(value)) & 0xffff) else if ((@as(u32, @bitCast(value)) & 0xffff) != 0) f32_projection_non_bf16 += 1;
        }
        if (!source_projection) try std.testing.expect(f32_projection_non_bf16 > 0);
        for (prepared, 0..) |item, i| {
            const singleton = if (source_projection)
                try prepareCudaImageHidden(&cb, a, &weights, route_cfg, item, null)
            else legacy: {
                // Unselected projection receives the same explicit historical
                // F32-affine CPU pixels as its batched control, not source-BF16
                // pixels or a policy-dependent image-preparation fallback.
                const rows = try deviceResidentFromFloat32(&cb, legacy_patch_values[i * 6 * 768 ..][0 .. 6 * 768], &.{ 6, 768 });
                defer cb.free(rows);
                break :legacy try sourceLinearNoBias(&cb, route_cfg, rows, weight, 6, 768, 16);
            };
            defer cb.free(singleton);
            const expected = try cb.toFloat32(singleton, a);
            defer a.free(expected);
            try std.testing.expectEqual(prepared.len * phase_sequence * 16, actual.len);
            try std.testing.expectEqual(phase_sequence * 16, expected.len);
            for (actual[i * phase_sequence * 16 ..][0 .. phase_sequence * 16], expected) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-5);
        }
    }
    const destination = (try cb.allocUninitF32Shape(&.{ 18, 768 })).?;
    defer cb.free(destination);
    try std.testing.expectError(error.InvalidShape, cb.preprocessEmbeddingGemma2ImagePatchesInto(destination, 13, &pixels[0], 23, 19, 23 * 3, 32, 48));
}
test "embeddinggemma2 CUDA batch patches write final row spans and one projection matches singletons" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer store.deinitOwned();
    try populateBatchedPatchWeight(&store);
    var compute = @import("../ops/cuda/cuda_compute.zig").CudaCompute.initWithKernelJitForProfile(a, .{}, .embedding_gemma2) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    var it = store.resident_weights.iterator();
    while (it.next()) |entry| try compute.insertWeightFromTensor(try a.dupe(u8, entry.key_ptr.*), &entry.value_ptr.tensor);
    try checkBatchedPatchPreparation(compute.computeBackend(), compute.computeBackend());
}

fn checkAudioFrontend(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    if (comptime @import("build_options").enable_cuda) if (cb.isDirect(.cuda)) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        compute.capability_profile = .embedding_gemma2;
    };
    const samples = [_]f32{ 1, -2, 3, -4, 5, -6, 7, -8 };
    const window = [_]f32{ 0.25, 0.5, 0.75, 1 };
    const pcm = try deviceResidentFromFloat32(&cb, &samples, &.{8});
    defer cb.free(pcm);
    const win = try deviceResidentFromFloat32(&cb, &window, &.{4});
    defer cb.free(win);
    const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    const framed = (try cb.audioFrontend(pcm, win, .{ .mode = 0, .rows = 3, .width = 4, .hop = 2 })).?;
    defer cb.free(framed);
    try before.expectUnchanged(cb);
    const rows = try cb.toFloat32(framed, a);
    defer a.free(rows);
    for (rows, 0..) |x, i| try std.testing.expectEqual(samples[(i / 4) * 2 + i % 4] * window[i % 4], x);
    const mag = (try cb.audioFrontend(framed, null, .{ .mode = 1, .rows = 3, .width = 2 })).?;
    defer cb.free(mag);
    const mask = try deviceResidentFromFloat32(&cb, &.{ 1, 0, 1 }, &.{3});
    defer cb.free(mask);
    const logged = (try cb.audioFrontend(mag, mask, .{ .mode = 2, .rows = 3, .width = 2, .floor = 0.001 })).?;
    defer cb.free(logged);
    const values = try cb.toFloat32(logged, a);
    defer a.free(values);
    for (values, 0..) |x, i| {
        const expected = @log(@sqrt(rows[2 * i] * rows[2 * i] + rows[2 * i + 1] * rows[2 * i + 1]) + @as(f32, 0.001)) * @as(f32, if (i / 2 == 1) 0 else 1);
        try std.testing.expectApproxEqAbs(expected, x, 1e-6);
    }
    try std.testing.expectError(error.InvalidTensorShape, cb.audioFrontend(pcm, win, .{ .mode = 0, .rows = 4, .width = 4, .hop = 2 }));
}
test "embeddinggemma2 Metal audio frontend windows PCM and fuses magnitudes and masks" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkAudioFrontend);
}
test "embeddinggemma2 CUDA audio frontend windows PCM and fuses magnitudes and masks" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkAudioFrontend);
}
fn checkSegmentedDepthwiseRounding(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const above_one = 1.0 + 0x1p-23;
    const below_one = 1.0 - 0x1p-23;
    const input = try deviceResidentFromFloat32(&cb, &.{ -1.0, above_one, -1.0, above_one }, &.{ 4, 1 });
    defer cb.free(input);
    const weight = try deviceResidentFromFloat32(&cb, &.{ 1.0, below_one }, &.{ 2, 1 });
    defer cb.free(weight);
    const starts = try deviceResidentFromFloat32(&cb, &.{ 0, 0, 2, 2 }, &.{4});
    defer cb.free(starts);
    const output = (try cb.vtable.depthwiseCausalConv1dSegmented.?(cb.ptr, input, weight, starts, 4, 1, 2)).?;
    defer cb.free(output);
    const actual = try cb.toFloat32(output, a);
    defer a.free(actual);
    // The second row of each clip cancels only when the product rounds first.
    try std.testing.expectEqualSlices(f32, &.{ -below_one, 0, -below_one, 0 }, actual);
}

test "CUDA segmented audio depthwise convolution preserves source product rounding" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../ops/media_residency_test.zig");
    try fixture.onCuda(fixture.noWeights, checkSegmentedDepthwiseRounding);
}

fn checkSubsampleBatch(cb: ComputeBackend, reference: ComputeBackend) !void {
    // 12/13 changes compacted row counts; 14/15 requires zeroing the
    // artificial first-stage row before it reaches the second convolution.
    try checkSubsampleBatchGeometry(cb, reference, 13);
    try checkSubsampleBatchGeometry(cb, reference, 15);
}
fn checkSubsampleBatchGeometry(cb: ComputeBackend, _: ComputeBackend, base_frames: usize) !void {
    const a = std.testing.allocator;
    if (comptime @import("build_options").enable_cuda) if (cb.isDirect(.cuda)) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        compute.capability_profile = .embedding_gemma2;
    };
    if (comptime @import("build_options").enable_metal) if (cb.isDirect(.metal)) {
        const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
        compute.require_f32_linears = true;
    };
    const cfg = AudioConfig{ .text_hidden = 8, .audio_hidden = 16, .output_hidden = 24, .intermediate_size = 32, .block_count = 8, .head_count = 2, .mel_bins = 8, .conv_channels0 = 4, .conv_channels1 = 2, .layer_norm_eps = 1e-6 };
    var data: [4][15 * 8]f32 = undefined;
    var masks: [4][15]bool = @splat(@splat(true));
    var features: [audio_schedule.GroupedRows.max_clips]AudioFeatures = undefined;
    var pointers: [audio_schedule.GroupedRows.max_clips]*AudioFeatures = undefined;
    for (&data, &features, &pointers, 0..) |*values, *f, *ptr, i| {
        for (values, 0..) |*x, j| x.* = @sin(@as(f32, @floatFromInt(j + i * 17)) * 0.13);
        masks[i][0] = false;
        masks[i][8] = i % 2 == 0;
        const frames: usize = if (i == 1) base_frames - 1 else base_frames;
        f.* = .{ .allocator = a, .data = values[0 .. frames * 8], .resident = null, .frames = frames, .mel_bins = 8, .mask = masks[i][0..frames] };
        ptr.* = f;
    }
    var weights = ProjectorWeights.initHuggingFace(&cb, a);
    defer weights.deinit();
    var warm = try audioSubsample(&cb, a, &weights, cfg, &features[0]);
    cb.free(warm.hidden);
    warm.deinit(a);
    const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    var batch = try audioSubsampleCohort(&cb, a, &weights, cfg, &pointers);
    defer {
        cb.free(batch.hidden);
        batch.deinit(a);
    }
    try before.expectUnchanged(cb);
    {
        const transfers = @import("../execution/transfer_audit.zig");
        var audit: transfers.Audit = .{ .forbid_device_host_access = true };
        const inputs = bound: {
            try transfers.begin(&audit);
            defer transfers.end();
            break :bound try AudioLayerInputs.bindMasks(&cb, a, batch.valid_mask, batch.segments, true);
        };
        defer cb.free(inputs.valid);
        defer cb.free(inputs.starts.?);
        defer cb.free(inputs.tags.?);
        if (cb.kind() == .cuda) {
            try std.testing.expectEqual(@as(u64, 1), audit.upload_calls);
            try std.testing.expectEqual(@as(u64, batch.seq_len * 3 * @sizeOf(f32)), audit.upload_bytes);
        }
        const validity = try cb.toFloat32(inputs.valid, a);
        defer a.free(validity);
        for (batch.valid_mask, validity) |flag, value| try std.testing.expectEqual(@as(f32, if (flag) 1 else 0), value);
        const starts = try cb.toFloat32(inputs.starts.?, a);
        defer a.free(starts);
        const tags = try cb.toFloat32(inputs.tags.?, a);
        defer a.free(tags);
        try std.testing.expectEqual(batch.seq_len, starts.len);
        try std.testing.expectEqual(batch.seq_len, tags.len);
        var first: usize = 0;
        for (batch.segments) |span| {
            const base: f32 = @floatFromInt(first);
            for (first..first + span) |row| {
                try std.testing.expectEqual(base, starts[row]);
                try std.testing.expectEqual((base + 1) * @as(f32, if (batch.valid_mask[row]) 1 else -1), tags[row]);
            }
            first += span;
        }
    }

    const actual = try cb.toFloat32(batch.hidden, a);
    defer a.free(actual);
    var offset: usize = 0;
    for (&features, batch.segments) |*feature, span| {
        var single = try audioSubsample(&cb, a, &weights, cfg, feature);
        defer {
            cb.free(single.hidden);
            single.deinit(a);
        }
        const expected = try cb.toFloat32(single.hidden, a);
        defer a.free(expected);
        try std.testing.expectEqualSlices(bool, single.valid_mask, batch.valid_mask[offset..][0..span]);
        for (actual[offset * cfg.audio_hidden ..][0 .. span * cfg.audio_hidden], expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 1e-5);
        offset += span;
    }
}
test "embeddinggemma2 Metal audio subsample batches compatible clips and preserves mixed order" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(populateAudioCohortWeights, checkSubsampleBatch);
}
test "embeddinggemma2 CUDA audio subsample batches compatible clips and preserves mixed order" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(populateAudioCohortWeights, checkSubsampleBatch);
}

test "embeddinggemma2 packed audio rejects unavailable routes before reading metadata" {
    try built_architectures.skipUnless(.gpt);
    var backend: ComputeBackend = undefined;
    var table: ComputeBackend.VTable = undefined;
    table.linearPackedNamed = null;
    backend.vtable = &table;
    var weights: ProjectorWeights = undefined;
    weights.gguf = null;
    try std.testing.expect(try packedAudioQkv(&backend, std.testing.allocator, &weights, undefined, 1, 16, 0, &.{}) == null);
}

fn populatePackedAudioWeights(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    const a = store.allocator;
    for (0..12) |layer| for ([_][]const u8{ "q", "k", "v" }) |kind| {
        const name = try std.fmt.allocPrint(a, "a.blk.{d}.attn_{s}.weight", .{ layer, kind });
        defer a.free(name);
        try putSmallAudioWeight(store, name, &.{ 16, 16 }, null);
        for ([_][]const u8{ "input_min", "input_max", "output_min", "output_max" }) |bound| {
            const key = try std.fmt.allocPrint(a, "a.blk.{d}.attn_{s}.{s}", .{ layer, kind, bound });
            defer a.free(key);
            try putSmallAudioWeight(store, key, &.{}, if (std.mem.endsWith(u8, bound, "min")) -10000 else 10000);
        }
    };
}
fn checkPackedAudioScalars(cb: ComputeBackend, _: ComputeBackend) !void {
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    compute.capability_profile = .embedding_gemma2;
    compute.embedding_gemma2.policy.packed_projections = true;
    var weights = ProjectorWeights.initHuggingFace(&cb, std.testing.allocator);
    defer weights.deinit();
    const input = try deviceResidentFromFloat32(&cb, &@as([16]f32, @splat(0.25)), &.{ 1, 16 });
    defer cb.free(input);
    for (0..2) |pass| {
        const before = cb.trainingRuntimeStats().d2h_bytes;
        for (0..12) |layer| if (try packedAudioQkv(&cb, std.testing.allocator, &weights, input, 1, 16, layer, &.{})) |result| {
            cb.free(result.separate.first);
            cb.free(result.separate.second);
            cb.free(result.separate.third);
        };
        if (pass == 1) try std.testing.expectEqual(before, cb.trainingRuntimeStats().d2h_bytes);
    }
    compute.embedding_gemma2.policy.packed_projections = false;
    const before = cb.trainingRuntimeStats().d2h_bytes;
    try std.testing.expect(try packedAudioQkv(&cb, std.testing.allocator, &weights, input, 1, 16, 0, &.{}) == null);
    try std.testing.expectEqual(before, cb.trainingRuntimeStats().d2h_bytes);
}
test "embeddinggemma2 CUDA packed audio reuses all 144 clamp scalars across complete layer traversal" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(populatePackedAudioWeights, checkPackedAudioScalars);
}

test "embeddinggemma2 audio subsample batch capacity bounds retained convolution storage" {
    try built_architectures.skipUnless(.gpt);
    const cfg = embeddingGemma2AudioConfig();
    try std.testing.expectEqual(@as(usize, 4), subsampleBatchCapacity(cfg, 200, 4));
    try std.testing.expectEqual(@as(usize, 1), subsampleBatchCapacity(cfg, 32768, 4));
    try std.testing.expectEqual(@as(usize, 1), subsampleBatchCapacity(cfg, std.math.maxInt(usize), 4));
}

fn checkPlannedFft(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    if (comptime @import("build_options").enable_cuda) if (cb.isDirect(.cuda)) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        compute.capability_profile = .embedding_gemma2;
        compute.embedding_gemma2.policy.audio_fft = true;
    };
    const frames = 11;
    var samples: [(frames - 1) * 160 + 320]f32 = undefined;
    var window: [320]f32 = undefined;
    for (&samples, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.137) * 0.4;
    fillAudioWindow(&window);
    var rows: [frames * 320]f32 = undefined;
    for (0..frames) |r| for (0..320) |col| {
        rows[r * 320 + col] = samples[r * 160 + col] * window[col];
    };
    const input = try deviceResidentFromFloat32(&cb, &rows, &.{ frames, 320 });
    defer cb.free(input);
    const tw = try deviceResidentFromFloat32(&cb, audio_frontend_recipe.fft(), &.{512});
    defer cb.free(tw);
    const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
    const result = (try cb.audioFft512(input, tw, frames)).?;
    defer cb.free(result);
    try before.expectUnchanged(cb);
    const actual = try cb.toFloat32(result, a);
    defer a.free(actual);
    var expected: [frames * 257]f32 = undefined;
    try fft512.magnitudes(&samples, frames, 160, &window, audio_frontend_recipe.fft(), &expected);
    for (actual, expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 0.00004);
    try std.testing.expectError(error.InvalidTensorShape, cb.audioFft512(input, tw, frames + 1));
}
test "embeddinggemma2 Metal planned FFT512 preserves SIMD reference and frame tails" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkPlannedFft);
}
test "embeddinggemma2 CUDA planned FFT512 preserves SIMD reference and frame tails" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkPlannedFft);
}

// Force failure on any transpose: batching must consume NCHW directly.
fn rejectSubsampleTranspose(_: *anyopaque, _: CT, _: []const u8, _: []const i64) anyerror!CT {
    return error.UnexpectedSubsampleTranspose;
}
fn checkDirectSubsample(cb: ComputeBackend, reference: ComputeBackend) !void {
    var table = cb.vtable.*;
    table.transposeOp = rejectSubsampleTranspose;
    var direct = cb;
    direct.vtable = &table;
    try checkSubsampleBatch(direct, reference);
}
test "embeddinggemma2 Metal audio subsample uses direct batched layouts without transpose" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(populateAudioCohortWeights, checkDirectSubsample);
}
test "embeddinggemma2 CUDA audio subsample uses direct batched layouts without transpose" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(populateAudioCohortWeights, checkDirectSubsample);
}

fn checkTiledConvolution(cb: ComputeBackend, _: ComputeBackend) !void {
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    compute.capability_profile = .embedding_gemma2;
    const a = std.testing.allocator;
    // Official IC/OC layouts plus odd spatial tails and nonzero biases.
    for ([_]usize{ 1, 128 }) |ic| {
        const oc: usize = if (ic == 1) 128 else 32;
        const h = 9;
        const w = 7;
        const batch = 2;
        const values = try a.alloc(f32, batch * ic * h * w);
        defer a.free(values);
        const weights = try a.alloc(f32, oc * ic * 9);
        defer a.free(weights);
        const bias = try a.alloc(f32, oc);
        defer a.free(bias);
        for (values, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.139) * 0.2;
        for (weights, 0..) |*x, i| x.* = @cos(@as(f32, @floatFromInt(i)) * 0.173) * 0.01;
        for (bias, 0..) |*x, i| x.* = @as(f32, @floatFromInt(i % 7)) * 0.01;
        const input = try deviceResidentFromFloat32(&cb, values, &.{ batch, @intCast(ic), h, w });
        defer cb.free(input);
        const weight = try deviceResidentFromFloat32(&cb, weights, &.{ @intCast(oc), @intCast(ic), 3, 3 });
        defer cb.free(weight);
        const bias_ct = try deviceResidentFromFloat32(&cb, bias, &.{@intCast(oc)});
        defer cb.free(bias_ct);
        compute.embedding_gemma2.policy.audio_conv_gemm = false;
        compute.embedding_gemma2.policy.audio_conv_bf16 = false;
        const scalar = try cb.conv2d(input, weight, bias_ct, batch, ic, oc, h, w, 3, 3, 2, 2, 1, 1, 1);
        defer cb.free(scalar);
        const expected = try cb.toFloat32(scalar, a);
        defer a.free(expected);
        compute.embedding_gemma2.policy.audio_conv_gemm = true;
        const before = cb.trainingRuntimeStats().d2h_bytes;
        const tiled = try cb.conv2d(input, weight, bias_ct, batch, ic, oc, h, w, 3, 3, 2, 2, 1, 1, 1);
        defer cb.free(tiled);
        try std.testing.expectEqual(before, cb.trainingRuntimeStats().d2h_bytes);
        const actual = try cb.toFloat32(tiled, a);
        defer a.free(actual);
        for (actual, expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 0.00001);
        compute.embedding_gemma2.policy.audio_conv_bf16 = true;
        const tensorcore = try cb.conv2d(input, weight, bias_ct, batch, ic, oc, h, w, 3, 3, 2, 2, 1, 1, 1);
        defer cb.free(tensorcore);
        const tc = try cb.toFloat32(tensorcore, a);
        defer a.free(tc);
        // BF16 is a distinct qualified recipe; guard output drift here too.
        for (tc, expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 0.002);
    }
}
test "embeddinggemma2 CUDA implicit convolution and BF16 tiles match direct convolution" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkTiledConvolution);
}

fn measureSpectrum(cb: ComputeBackend, _: ComputeBackend) !void {
    if (!platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_BENCH_FFT")) return error.SkipZigTest;
    const a = std.testing.allocator;
    if (comptime @import("build_options").enable_metal) {
        const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
        compute.require_f32_linears = true;
    }
    for ([_]usize{ 40, 200, 1000 }) |frames| {
        const samples = try a.alloc(f32, (frames - 1) * 160 + 320);
        defer a.free(samples);
        for (samples, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.137) * 0.4;
        var window: [320]f32 = undefined;
        fillAudioWindow(&window);
        const filters = audio_frontend_recipe.get(128, true).?.filters;
        const mask = try a.alloc(bool, frames);
        defer a.free(mask);
        @memset(mask, true);
        const host = try a.alloc(f32, frames * 128);
        defer a.free(host);
        for (0..2) |route| {
            var elapsed: u64 = 0;
            for (0..8) |iteration| {
                const started = platform.time.monotonicNs();
                if (route == 0) try gemma4LogMelFramesReference(a, samples, frames, 160, 320, 512, &window, filters, 128, 1e-3, mask, host, true) else try gemma4LogMelFramesFft(a, samples, frames, 160, &window, filters, 128, 1e-3, mask, host);
                if (iteration >= 3) elapsed += platform.time.monotonicNs() - started;
            }
            std.debug.print("spectrum_cpu frames={} fft={} completed_ns={}\n", .{ frames, route == 1, elapsed / 5 });
        }
        const packed_frames = try a.alloc(f32, frames * 320);
        defer a.free(packed_frames);
        for (0..frames) |r| for (0..320) |col| {
            packed_frames[r * 320 + col] = samples[r * 160 + col] * window[col];
        };
        const input = try deviceResidentFromFloat32(&cb, packed_frames, &.{ @intCast(frames), 320 });
        defer cb.free(input);
        const tw = try deviceResidentFromFloat32(&cb, audio_frontend_recipe.fft(), &.{512});
        defer cb.free(tw);
        const basis = audio_frontend_recipe.get(128, true).?.basis;
        for (0..2) |route| {
            var elapsed: u64 = 0;
            var gpu: u128 = 0;
            for (0..8) |iteration| {
                const before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos;
                const started = platform.time.monotonicNs();
                const active = try cb.decoderRuntimeBeginFrame();
                const result = if (route == 0) try gemma4SpectrumDft(&cb, a, input, basis, frames, 320, 257, 128) else (try cb.audioFft512(input, tw, frames)).?;
                defer cb.free(result);
                if (active) try cb.decoderRuntimeSubmitAndWaitFrame() else return error.BenchmarkNeedsOwnedFrame;
                if (iteration >= 3) {
                    elapsed += platform.time.monotonicNs() - started;
                    gpu += cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos - before;
                }
            }
            std.debug.print("spectrum_metal frames={} fft={} completed_ns={} gpu_ns={}\n", .{ frames, route == 1, elapsed / 5, gpu / 5 });
        }
    }
}
test "embeddinggemma2 completed spectrum benchmark compares planned FFT and DFT" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, measureSpectrum);
}

fn checkFusedLogMel(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    if (comptime @import("build_options").enable_cuda) if (cb.isDirect(.cuda)) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        compute.capability_profile = .embedding_gemma2;
        compute.embedding_gemma2.policy.audio_frontend_fused = true;
        compute.embedding_gemma2.policy.audio_fft = true;
    };
    const frames = 11;
    const recipe = audio_frontend_recipe.get(128, false).?;
    var samples: [(frames - 1) * 160 + 320]f32 = undefined;
    for (0..3) |pattern| {
        for (&samples, 0..) |*x, i| x.* = if (pattern == 2) 0 else @sin(@as(f32, @floatFromInt(i)) * 0.137) * 0.4 + if (pattern == 1) @as(f32, 0) else (@as(f32, @floatFromInt((i * 37) % 101)) - 50) * 0.001;
        var mask: [frames]bool = @splat(true);
        mask[3] = false;
        var valid: [frames]f32 = @splat(1);
        valid[3] = 0;
        var expected: [frames * 128]f32 = undefined;
        const pcm = try deviceResidentFromFloat32(&cb, &samples, &.{samples.len});
        defer cb.free(pcm);
        const plan = try deviceResidentFromFloat32(&cb, try audio_frontend_recipe.fused(), &.{2048});
        defer cb.free(plan);
        const m = try deviceResidentFromFloat32(&cb, &valid, &.{frames});
        defer cb.free(m);
        const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        const result = (try cb.audioLogMel(pcm, plan, m, frames, 160, 1e-3)).?;
        defer cb.free(result);
        try before.expectUnchanged(cb);
        const actual = try cb.toFloat32(result, a);
        defer a.free(actual);
        if (pattern == 1) {
            // Tonal quiet bands amplify inherited F32 FFT rounding at the mel
            // floor. Qualify fusion against the established F32 transform and
            // dense ascending mel accumulation, independently of the fused CSR.
            var packed_frames: [frames * 320]f32 = undefined;
            for (0..frames) |r| for (0..320) |t| {
                packed_frames[r * 320 + t] = samples[r * 160 + t] * recipe.window[t];
            };
            const input = try deviceResidentFromFloat32(&cb, &packed_frames, &.{ frames, 320 });
            defer cb.free(input);
            const tw = try deviceResidentFromFloat32(&cb, audio_frontend_recipe.fft(), &.{512});
            defer cb.free(tw);
            const spectrum = (try cb.audioFft512(input, tw, frames)).?;
            defer cb.free(spectrum);
            const mag = try cb.toFloat32(spectrum, a);
            defer a.free(mag);
            for (0..frames) |r| for (0..128) |mel| {
                var sum: f32 = 0;
                for (0..257) |k| sum += mag[r * 257 + k] * recipe.filters[mel * 257 + k];
                expected[r * 128 + mel] = @log(sum + @as(f32, 1e-3)) * valid[r];
            };
            for (actual, expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 0.00002);
        } else {
            try gemma4LogMelFramesReference(a, &samples, frames, 160, 320, 512, recipe.window, recipe.filters, 128, 1e-3, &mask, &expected, false);
            for (actual, expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 0.0002);
        }
    }
    if (cb.kind() == .metal) {
        var prepared = try prepareAudioPcm(a, .{ .samples = &samples, .sample_rate = 16000 }, 128, true, true);
        defer prepared.deinit();
        var first = try audioFeaturesFromPrepared(&cb, a, &prepared);
        first.deinit();
        const start = cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits;
        var second = try audioFeaturesFromPrepared(&cb, a, &prepared);
        second.deinit();
        try std.testing.expectEqual(start + 1, cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits);
    }
}
test "embeddinggemma2 Metal fused sparse logmel matches reference masks and owns one warm frame" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkFusedLogMel);
}
test "embeddinggemma2 CUDA fused sparse logmel matches reference masks" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkFusedLogMel);
}
test "embeddinggemma2 direct batch admission retains masked and legacy storage within ceiling" {
    try built_architectures.skipUnless(.gpt);
    const cfg = embeddingGemma2AudioConfig();
    try std.testing.expectEqual(@as(usize, 1), subsampleBatchCapacityFor(cfg, 1000, 4, false, false));
    try std.testing.expectEqual(@as(usize, 3), subsampleBatchCapacityFor(cfg, 1000, 4, true, false));
    try std.testing.expectEqual(@as(usize, 2), subsampleBatchCapacityFor(cfg, 1000, 4, true, true));
    try std.testing.expectEqual(@as(usize, 1), subsampleBatchCapacityFor(cfg, std.math.maxInt(usize), 4, true, true));
}
fn checkMetalTiledConv(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    for ([_]usize{ 17, 128 }) |ic| {
        const oc = 19;
        const h = 9;
        const w = 7;
        const batch = 2;
        const x = try a.alloc(f32, batch * ic * h * w);
        defer a.free(x);
        for (x, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 23)) * 0.003 - 0.02;
        const weights = try a.alloc(f32, oc * ic * 9);
        defer a.free(weights);
        for (weights, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 17)) * 0.002 - 0.01;
        const bias: [oc]f32 = @splat(0.01);
        const gpu_x = try deviceResidentFromFloat32(&cb, x, &.{ batch, @intCast(ic), h, w });
        defer cb.free(gpu_x);
        const gpu_w = try deviceResidentFromFloat32(&cb, weights, &.{ oc, @intCast(ic), 3, 3 });
        defer cb.free(gpu_w);
        const gpu_b = try deviceResidentFromFloat32(&cb, &bias, &.{oc});
        defer cb.free(gpu_b);
        const cpu_x = try reference.fromFloat32Shape(x, &.{ batch, @intCast(ic), h, w });
        defer reference.free(cpu_x);
        const cpu_w = try reference.fromFloat32Shape(weights, &.{ oc, @intCast(ic), 3, 3 });
        defer reference.free(cpu_w);
        const cpu_b = try reference.fromFloat32Shape(&bias, &.{oc});
        defer reference.free(cpu_b);
        const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        const result = try cb.conv2d(gpu_x, gpu_w, gpu_b, batch, ic, oc, h, w, 3, 3, 2, 2, 1, 1, 1);
        defer cb.free(result);
        try before.expectUnchanged(cb);
        const expected = try reference.conv2d(cpu_x, cpu_w, cpu_b, batch, ic, oc, h, w, 3, 3, 2, 2, 1, 1, 1);
        defer reference.free(expected);
        const got = try cb.toFloat32(result, a);
        defer a.free(got);
        const want = try reference.toFloat32(expected, a);
        defer a.free(want);
        for (got, want) |g, v| try std.testing.expectApproxEqAbs(v, g, 0.00001);
    }
}
test "embeddinggemma2 Metal tiled convolution preserves channels spatial tails padding and batches" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkMetalTiledConv);
}
fn checkAudioExecution(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    compute.capability_profile = .embedding_gemma2;
    compute.embedding_gemma2.policy.audio_graph = true;
    const Run = struct {
        cb: ComputeBackend,
        cancel: bool = false,
        fn call(raw: *anyopaque, inputs: []const CT) !CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const sum = try self.cb.add(inputs[0], inputs[1]);
            defer self.cb.free(sum);
            if (self.cancel) return error.Cancelled;
            return self.cb.multiply(sum, inputs[1]);
        }
    };
    var run = Run{ .cb = cb };
    const scale_values: [64]f32 = @splat(2);
    const scale = try deviceResidentFromFloat32(&cb, &scale_values, &.{ 8, 8 });
    defer cb.free(scale);
    for (0..8) |iteration| {
        const values: [64]f32 = @splat(@floatFromInt(iteration));
        const input = try deviceResidentFromFloat32(&cb, &values, &.{ 8, 8 });
        defer cb.free(input);
        const transfers = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
        if (iteration == 1 or iteration == 2) {
            run.cancel = true;
            try std.testing.expectError(error.Cancelled, cb.audioExecution(17, &.{ input, scale }, &run, Run.call));
            run.cancel = false;
        }
        const out = (try cb.audioExecution(17, &.{ input, scale }, &run, Run.call)).?;
        defer cb.free(out);
        try transfers.expectUnchanged(cb);
        const data = try cb.toFloat32(out, a);
        defer a.free(data);
        for (data) |v| try std.testing.expectEqual(@as(f32, @floatFromInt((iteration + 2) * 2)), v);
    }
    try std.testing.expect(compute.audio_graph_replays > 0 and compute.audio_arena_executes > 0);
}
test "embeddinggemma2 CUDA audio execution refreshes stable inputs and replays learned lifetimes" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onCuda(@import("../ops/media_residency_test.zig").noWeights, checkAudioExecution);
}

fn benchmarkAudioKernels(cb: ComputeBackend, _: ComputeBackend) !void {
    if (!platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_BENCH_AUDIO")) return error.SkipZigTest;
    const Env = struct {
        extern "c" fn setenv([*:0]const u8, [*:0]const u8, c_int) c_int;
        extern "c" fn unsetenv([*:0]const u8) c_int;
    };
    const a = std.testing.allocator;
    if (comptime @import("build_options").enable_metal) {
        const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
        compute.require_f32_linears = true;
    }
    const recipe = audio_frontend_recipe.get(128, true).?;
    const old_direct = platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_METAL_DIRECT_CONV");
    const old_tiled = platform.env.getenv("ANTFLY_EMBEDDINGGEMMA2_METAL_TILED_CONV");
    const saved_tiled = if (old_tiled) |x| try a.dupeSentinel(u8, x, 0) else null;
    defer if (saved_tiled) |x| a.free(x);
    const saved_direct = if (old_direct) |v| try a.dupeSentinel(u8, v, 0) else null;
    defer if (saved_direct) |v| a.free(v);
    defer {
        if (saved_tiled) |x| {
            _ = Env.setenv("ANTFLY_EMBEDDINGGEMMA2_METAL_TILED_CONV", x.ptr, 1);
        } else {
            _ = Env.unsetenv("ANTFLY_EMBEDDINGGEMMA2_METAL_TILED_CONV");
        }
        if (saved_direct) |v| {
            _ = Env.setenv("ANTFLY_EMBEDDINGGEMMA2_METAL_DIRECT_CONV", v.ptr, 1);
        } else {
            _ = Env.unsetenv("ANTFLY_EMBEDDINGGEMMA2_METAL_DIRECT_CONV");
        }
    }
    for ([_]usize{ 40, 200, 1000 }) |frames| {
        const samples = try a.alloc(f32, (frames - 1) * 160 + 320);
        defer a.free(samples);
        for (samples, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.137) * 0.4;
        // Model constants and dynamic inputs are already resident. This
        // isolates completed device preparation from fixture upload/cache policy.
        const valid = try a.alloc(f32, frames);
        defer a.free(valid);
        @memset(valid, 1);
        const pcm = try deviceResidentFromFloat32(&cb, samples, &.{@intCast(samples.len)});
        defer cb.free(pcm);
        const mask = try deviceResidentFromFloat32(&cb, valid, &.{@intCast(frames)});
        defer cb.free(mask);
        const plan = try deviceResidentFromFloat32(&cb, try audio_frontend_recipe.fused(), &.{2048});
        defer cb.free(plan);
        const win = try deviceResidentFromFloat32(&cb, recipe.window, &.{320});
        defer cb.free(win);
        const tw = try deviceResidentFromFloat32(&cb, audio_frontend_recipe.fft(), &.{512});
        defer cb.free(tw);
        const filters = try deviceResidentFromFloat32(&cb, recipe.filters, &.{ 128, 257 });
        defer cb.free(filters);
        for (0..2) |route| {
            var elapsed: u64 = 0;
            var gpu: u128 = 0;
            for (0..8) |iteration| {
                const before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos;
                const started = platform.time.monotonicNs();
                try std.testing.expect(try cb.decoderRuntimeBeginFrame());
                const out = if (route == 1) (try cb.audioLogMel(pcm, plan, mask, frames, 160, 1e-3)).? else staged: {
                    const windowed = (try cb.audioFrontend(pcm, win, .{ .mode = 0, .rows = @intCast(frames), .width = 320, .hop = 160 })).?;
                    defer cb.free(windowed);
                    const magnitudes = (try cb.audioFft512(windowed, tw, frames)).?;
                    defer cb.free(magnitudes);
                    const mel = try cb.primDotGeneral(magnitudes, filters, &.{ @intCast(frames), 257 }, &.{ 128, 257 }, &.{1}, &.{1}, &.{}, &.{});
                    defer cb.free(mel);
                    break :staged (try cb.audioFrontend(mel, mask, .{ .mode = 2, .rows = @intCast(frames), .width = 128, .floor = 1e-3 })).?;
                };
                defer cb.free(out);
                try cb.decoderRuntimeSubmitAndWaitFrame();
                if (iteration >= 3) {
                    elapsed += platform.time.monotonicNs() - started;
                    gpu += cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos - before;
                }
            }
            std.debug.print("audio_frontend frames={} fused={} wall_ns={} gpu_ns={}\n", .{ frames, route == 1, elapsed / 5, gpu / 5 });
        }
        const height = (frames + 1) / 2;
        const batch = 2;
        const ic = 128;
        const oc = 32;
        const width = 64;
        const values = try a.alloc(f32, batch * ic * height * width);
        defer a.free(values);
        @memset(values, 0.125);
        const weights = try a.alloc(f32, oc * ic * 9);
        defer a.free(weights);
        @memset(weights, 0.003);
        const bias: [oc]f32 = @splat(0.01);
        const input = try deviceResidentFromFloat32(&cb, values, &.{ batch, ic, @intCast(height), width });
        defer cb.free(input);
        const w = try deviceResidentFromFloat32(&cb, weights, &.{ oc, ic, 3, 3 });
        defer cb.free(w);
        const b = try deviceResidentFromFloat32(&cb, &bias, &.{oc});
        defer cb.free(b);
        for (0..3) |route| {
            _ = Env.setenv("ANTFLY_EMBEDDINGGEMMA2_METAL_DIRECT_CONV", if (route == 0) "1" else "0", 1);
            _ = Env.setenv("ANTFLY_EMBEDDINGGEMMA2_METAL_TILED_CONV", if (route == 1) "1" else "0", 1);
            var elapsed: u64 = 0;
            var gpu: u128 = 0;
            for (0..8) |iteration| {
                const before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos;
                const started = platform.time.monotonicNs();
                try std.testing.expect(try cb.decoderRuntimeBeginFrame());
                const out = try cb.conv2d(input, w, b, batch, ic, oc, height, width, 3, 3, 2, 2, 1, 1, 1);
                defer cb.free(out);
                try cb.decoderRuntimeSubmitAndWaitFrame();
                if (iteration >= 3) {
                    elapsed += platform.time.monotonicNs() - started;
                    gpu += cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos - before;
                }
            }
            std.debug.print("audio_conv frames={} batch={} route={} wall_ns={} gpu_ns={}\n", .{ frames, batch, route, elapsed / 5, gpu / 5 });
        }
    }
}
test "embeddinggemma2 completed fused frontend and tiled Metal convolution benchmark" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, benchmarkAudioKernels);
}

fn populateLargeAudioSubsample(store: *@import("../ops/native_compute.zig").WeightStore) !void {
    try putSmallAudioWeight(store, "a.conv1d.0.weight", &.{ 128, 1, 3, 3 }, null);
    try putSmallAudioWeight(store, "a.conv1d.1.weight", &.{ 32, 128, 3, 3 }, null);
    try putSmallAudioWeight(store, "a.conv1d.0.norm.weight", &.{128}, 1);
    try putSmallAudioWeight(store, "a.conv1d.1.norm.weight", &.{32}, 1);
    try putSmallAudioWeight(store, "a.input_projection.weight", &.{ 1024, 1024 }, null);
}
fn checkAdmittedAudioPeak(cb: ComputeBackend, _: ComputeBackend) !void {
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    compute.require_f32_linears = true;
    const a = std.testing.allocator;
    const cfg = try audioConfigForBackend(&cb, embeddingGemma2AudioConfig());
    const frames = 1000;
    const batch = subsampleBatchCapacityFor(cfg, frames, 4, true, false);
    var samples: [3][]f32 = undefined;
    var masks: [3][]bool = undefined;
    var features: [3]AudioFeatures = undefined;
    var ptrs: [3]*AudioFeatures = undefined;
    var count: usize = 0;
    defer for (0..count) |i| {
        a.free(samples[i]);
        a.free(masks[i]);
    };
    for (0..batch) |i| {
        samples[i] = try a.alloc(f32, frames * 128);
        errdefer a.free(samples[i]);
        masks[i] = try a.alloc(bool, frames);
        count += 1;
        @memset(masks[i], true);
        for (samples[i], 0..) |*v, j| v.* = @sin(@as(f32, @floatFromInt(j + i * 17)) * 0.13);
        features[i] = .{ .allocator = a, .data = samples[i], .frames = frames, .mel_bins = 128, .mask = masks[i] };
        ptrs[i] = &features[i];
    }
    var store = ProjectorWeights.initHuggingFace(&cb, a);
    defer store.deinit();
    var warm = try audioSubsample(&cb, a, &store, cfg, ptrs[0]);
    cb.free(warm.hidden);
    warm.deinit(a);
    try cb.releaseFrameActivationViews();
    const runtime = @import("../backends/metal_runtime.zig");
    const before = runtime.currentAllocatedSize(compute.provider_impl.raw_decode_runtime);
    var active = try cb.decoderRuntimeBeginFrame();
    defer if (active) cb.decoderRuntimeCancelFrame() catch {};
    var out = try audioSubsampleCohort(&cb, a, &store, cfg, ptrs[0..batch]);
    defer {
        cb.free(out.hidden);
        out.deinit(a);
    }
    // An open Metal command buffer retains every used producer. Its end-of-
    // encoding footprint includes all buffers whose lifetimes admission counts.
    const retained = runtime.currentAllocatedSize(compute.provider_impl.raw_decode_runtime) -| before;
    std.debug.print("audio_batch_peak frames={} batch={} incremental_device_bytes={} ceiling={}\n", .{ frames, batch, retained, 128 * 1024 * 1024 });
    const planned = try std.math.mul(usize, batch, try audioSubsampleWorkspacePerClip(cfg, frames, true, false));
    try std.testing.expect(planned <= 128 * 1024 * 1024);
    try std.testing.expect(retained <= planned);
    try cb.decoderRuntimeSubmitAndWaitFrame();
    active = false;
    try std.testing.expectEqual(@as(usize, 3), out.segments.len);
}
test "embeddinggemma2 Metal admitted audio cohort measures retained peak within unchanged ceiling" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(populateLargeAudioSubsample, checkAdmittedAudioPeak);
}

const AudioTestEnv = struct {
    name: [:0]const u8,
    previous: ?[:0]u8,
    extern "c" fn setenv([*:0]const u8, [*:0]const u8, c_int) c_int;
    extern "c" fn unsetenv([*:0]const u8) c_int;
    fn set(name: [:0]const u8, value: [:0]const u8) !@This() {
        const old = if (platform.env.getenv(name)) |v| try std.testing.allocator.dupeSentinel(u8, v, 0) else null;
        _ = setenv(name.ptr, value.ptr, 1);
        return .{ .name = name, .previous = old };
    }
    fn deinit(self: @This()) void {
        if (self.previous) |old| {
            _ = setenv(self.name.ptr, old.ptr, 1);
            std.testing.allocator.free(old);
        } else _ = unsetenv(self.name.ptr);
    }
};
fn checkClippedProjection(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    compute.require_f32_linears = true;
    const force = try AudioTestEnv.set("ANTFLY_EMBEDDINGGEMMA2_METAL_FORCE_FUSED_LINEAR", "1");
    defer force.deinit();
    const enabled = try AudioTestEnv.set("ANTFLY_EMBEDDINGGEMMA2_METAL_UNFUSED_LINEAR", "0");
    defer enabled.deinit();
    for ([_]usize{ 7, 33 }) |rows| {
        const k = 35;
        const n = 39;
        const x = try a.alloc(f32, rows * k);
        defer a.free(x);
        var w: [n * k]f32 = undefined;
        for (x, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 37)) * 0.03 - 0.5;
        for (&w, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 31)) * 0.003 - 0.04;
        const input = try deviceResidentFromFloat32(&cb, x, &.{ @intCast(rows), k });
        defer cb.free(input);
        const weight = try cb.fromFloat32Shape(&w, &.{ n, k });
        defer cb.free(weight);
        const warm = (try cb.clippedLinear(input, weight, .{ .rows = @intCast(rows), .in_dim = k, .out_dim = n, .flags = 0, .input_min = 0, .input_max = 0, .output_min = 0, .output_max = 0 })).?;
        cb.free(warm);
        for ([_]u32{ 0, 1, 2, 4, 8, 15, 31 }) |flags| {
            const p = ops.ClippedLinearParams{ .rows = @intCast(rows), .in_dim = k, .out_dim = n, .flags = flags, .input_min = -0.12, .input_max = 0.13, .output_min = -0.025, .output_max = 0.03 };
            const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
            try std.testing.expect(try cb.decoderRuntimeBeginFrame());
            const result = (try cb.clippedLinear(input, weight, p)).?;
            defer cb.free(result);
            try cb.decoderRuntimeSubmitAndWaitFrame();
            try before.expectUnchanged(cb);
            const actual = try cb.toFloat32(result, a);
            defer a.free(actual);
            const values = try a.dupe(f32, x);
            defer a.free(values);
            for (values) |*v| {
                if (flags & 1 != 0) v.* = @max(v.*, -0.12);
                if (flags & 2 != 0) v.* = @min(v.*, 0.13);
            }
            const ri = try reference.fromFloat32Shape(values, &.{ @intCast(rows), k });
            defer reference.free(ri);
            const rw = try reference.fromFloat32Shape(&w, &.{ n, k });
            defer reference.free(rw);
            const ro = try reference.linearNoBias(ri, rw, rows, k, n);
            defer reference.free(ro);
            const expected = try reference.toFloat32(ro, a);
            defer a.free(expected);
            for (expected, actual) |v, g| {
                var y = v;
                if (flags & 4 != 0) y = @max(y, -0.025);
                if (flags & 8 != 0) y = @min(y, 0.03);
                if (flags & 16 != 0) y = y / (1 + @exp(-y));
                try std.testing.expectApproxEqAbs(y, g, 0.00001);
            }
        }
    }
}
test "embeddinggemma2 Metal clipped projections fuse scalar bounds and SiLU across row and channel tails" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkClippedProjection);
}
fn checkParallelAudioAttention(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const rows = 53;
    const heads = 2;
    for ([_]usize{ 128, 256, 512 }) |dim| {
        const hidden = heads * dim;
        const x = try a.alloc(f32, rows * hidden);
        defer a.free(x);
        const rel = try a.alloc(f32, 13 * hidden);
        defer a.free(rel);
        const scales = try a.alloc(f32, dim);
        defer a.free(scales);
        @memset(scales, 0.25);
        var tags: [rows]f32 = undefined;
        var valid: [rows]bool = undefined;
        for (x, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.1;
        for (rel, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.17) * 0.1;
        for (&tags, &valid, 0..) |*tag, *flag, i| {
            flag.* = i % 7 != 0;
            tag.* = @as(f32, if (flag.*) 1 else -1) * @as(f32, if (i < 17) 1 else 18);
        }
        const q = try deviceResidentFromFloat32(&cb, x, &.{ rows, @intCast(hidden) });
        defer cb.free(q);
        const r = try deviceResidentFromFloat32(&cb, rel, &.{ 13, @intCast(hidden) });
        defer cb.free(r);
        const sc = try deviceResidentFromFloat32(&cb, scales, &.{@intCast(dim)});
        defer cb.free(sc);
        const mask = try deviceResidentFromFloat32(&cb, &tags, &.{rows});
        defer cb.free(mask);
        for ([_]f32{ -1e9, -3 }) |invalid| {
            var p = ops.Gemma4AudioLocalAttentionParams{ .rows = rows, .hidden = hidden, .heads = heads, .head_dim = dim, .chunk = 12, .context_left = 13, .context = 24, .k_scale = audioKeyScale(), .logit_cap = 50, .invalid_value = invalid, .exclude_farthest_key = true, .segmented = true };
            const out = (try cb.gemma4AudioLocalAttention(q, q, q, r, sc, mask, p)).?;
            defer cb.free(out);
            const actual = try cb.toFloat32(out, a);
            defer a.free(actual);
            var offset: usize = 0;
            for ([_]usize{ 17, 36 }) |span| {
                p.rows = span;
                p.segmented = false;
                const values = x[offset * hidden ..][0 .. span * hidden];
                const expected = try audioLocalAttentionReference(a, p, values, values, values, rel, scales, valid[offset..][0..span]);
                defer a.free(expected);
                for (actual[offset * hidden ..][0 .. span * hidden], expected) |g, v| try std.testing.expectApproxEqAbs(v, g, 0.00001);
                offset += span;
            }
        }
    }
}
test "embeddinggemma2 Metal parallel local attention preserves segmented invalid-key semantics and reduction order" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkParallelAudioAttention);
}
fn checkAudioFrontendCohort(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    var samples: [2080]f32 = undefined;
    for (&samples, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.4;
    var prepared = try prepareAudioPcm(a, .{ .samples = &samples, .sample_rate = 16000 }, 128, true, true);
    defer prepared.deinit();
    var features: [audio_schedule.GroupedRows.max_clips]AudioFeatures = undefined;
    const before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits;
    const count = try audioFeatureCohort(&cb, a, &.{ &prepared, &prepared, &prepared }, &features);
    defer for (features[0..count]) |*f| f.deinit();
    try std.testing.expectEqual(before + 1, cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits);
    const expected = try cb.toFloat32(features[0].resident.?, a);
    defer a.free(expected);
    for (features[1..count]) |f| {
        const actual = try cb.toFloat32(f.resident.?, a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, expected, actual);
    }
    try std.testing.expect(try cb.decoderRuntimeBeginFrame());
    defer cb.decoderRuntimeCancelFrame() catch {};
    var external: [audio_schedule.GroupedRows.max_clips]AudioFeatures = undefined;
    const n = try audioFeatureCohort(&cb, a, &.{ &prepared, &prepared }, &external);
    defer for (external[0..n]) |*f| f.deinit();
    try std.testing.expect(cb.decoderRuntimeHasActiveFrame());
    try std.testing.expectEqual(before + 1, cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits);
}
test "embeddinggemma2 Metal audio frontends share one cohort submission and preserve external frame ownership" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkAudioFrontendCohort);
}
fn checkRetainedAudioStorage(cb: ComputeBackend, _: ComputeBackend) !void {
    const runtime = @import("../backends/metal_runtime.zig");
    const DeviceTensor = @import("../backends/metal_tensor.zig").MetalTensor;
    const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    const raw = compute.provider_impl.raw_decode_runtime;
    try std.testing.expectEqual(@as(c_int, 0), runtime.antfly_metal_audio_storage_scope(raw, 1));
    var scoped = true;
    defer if (scoped) {
        _ = runtime.antfly_metal_audio_storage_scope(raw, 0);
    };
    const hits = runtime.antfly_metal_audio_storage_hits(raw);
    for (0..2) |iteration| {
        try std.testing.expect(try cb.decoderRuntimeBeginFrame());
        var tensor = try DeviceTensor.deviceAllocate(raw.?, 1024 * 4, .private, &.{1024});
        const data: [1024]f32 = @splat(0.25);
        try tensor.uploadBytes(std.mem.sliceAsBytes(&data));
        tensor.deinit();
        try cb.decoderRuntimeSubmitAndWaitFrame();
        try std.testing.expect(runtime.antfly_metal_audio_storage_bytes(raw) <= 128 * 1024 * 1024);
        if (iteration == 1) try std.testing.expect(runtime.antfly_metal_audio_storage_hits(raw) > hits);
    }
    try std.testing.expectEqual(@as(c_int, -1), runtime.antfly_metal_audio_storage_clear(raw));
    try std.testing.expectEqual(@as(c_int, 0), runtime.antfly_metal_audio_storage_scope(raw, 0));
    scoped = false;
    try std.testing.expectEqual(@as(c_int, 0), runtime.antfly_metal_audio_storage_clear(raw));
    try std.testing.expectEqual(@as(usize, 0), runtime.antfly_metal_audio_storage_bytes(raw));
    // Cancellation never publishes an unexecuted generation into retained storage.
    try std.testing.expectEqual(@as(c_int, 0), runtime.antfly_metal_audio_storage_scope(raw, 1));
    scoped = true;
    try std.testing.expect(try cb.decoderRuntimeBeginFrame());
    var tensor = try DeviceTensor.deviceAllocate(raw.?, 4096, .private, &.{1024});
    const data: [1024]f32 = @splat(0.5);
    try tensor.uploadBytes(std.mem.sliceAsBytes(&data));
    tensor.deinit();
    try cb.decoderRuntimeCancelFrame();
    try std.testing.expectEqual(@as(usize, 0), runtime.antfly_metal_audio_storage_bytes(raw));
}
test "embeddinggemma2 Metal retained audio storage reuses completed generations and excludes cancellation" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkRetainedAudioStorage);
}

fn benchmarkAudioConformerKernels(cb: ComputeBackend, _: ComputeBackend) !void {
    if (!platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_BENCH_AUDIO")) return error.SkipZigTest;
    const a = std.testing.allocator;
    const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    compute.require_f32_linears = true;
    const enabled = try AudioTestEnv.set("ANTFLY_EMBEDDINGGEMMA2_METAL_UNFUSED_LINEAR", "0");
    defer enabled.deinit();
    for ([_]usize{ 25, 50, 250 }) |rows| for (0..2) |direction| {
        const k: usize = if (direction == 0) 1024 else 4096;
        const n: usize = if (direction == 0) 4096 else 1024;
        const values = try a.alloc(f32, rows * k);
        defer a.free(values);
        const weights = try a.alloc(f32, k * n);
        defer a.free(weights);
        for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.031) * 0.5;
        for (weights, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.013) * 0.01;
        const input = try deviceResidentFromFloat32(&cb, values, &.{ @intCast(rows), @intCast(k) });
        defer cb.free(input);
        const weight = try cb.fromFloat32Shape(weights, &.{ @intCast(n), @intCast(k) });
        defer cb.free(weight);
        const force = try AudioTestEnv.set("ANTFLY_EMBEDDINGGEMMA2_METAL_FORCE_FUSED_LINEAR", "1");
        defer force.deinit();
        for (0..2) |route| {
            var gpu: u128 = 0;
            var wall: u64 = 0;
            for (0..8) |iteration| {
                const before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos;
                const started = platform.time.monotonicNs();
                try std.testing.expect(try cb.decoderRuntimeBeginFrame());
                const out = if (route == 1) (try cb.clippedLinear(input, weight, .{ .rows = @intCast(rows), .in_dim = @intCast(k), .out_dim = @intCast(n), .flags = 31, .input_min = -0.3, .input_max = 0.3, .output_min = -2, .output_max = 2 })).? else staged: {
                    const clipped = (try cb.clampScalar(input, -0.3, 0.3)).?;
                    defer cb.free(clipped);
                    const projected = try cb.linearNoBias(clipped, weight, rows, k, n);
                    defer cb.free(projected);
                    break :staged (try cb.clampSilu(projected, -2, 2)).?;
                };
                defer cb.free(out);
                try cb.decoderRuntimeSubmitAndWaitFrame();
                if (iteration >= 3) {
                    gpu += cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos - before;
                    wall += platform.time.monotonicNs() - started;
                }
            }
            std.debug.print("audio_clipped_linear rows={} k={} n={} fused={} gpu_ns={} wall_ns={}\n", .{ rows, k, n, route == 1, gpu / 5, wall / 5 });
        }
    };
    for ([_]usize{ 25, 50, 250 }) |rows| {
        const hidden = 1024;
        const dim = 256;
        const values = try a.alloc(f32, rows * hidden);
        defer a.free(values);
        for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.1;
        var rel: [13 * hidden]f32 = undefined;
        for (&rel, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.17) * 0.1;
        const scales: [dim]f32 = @splat(0.25);
        const valid = try a.alloc(f32, rows);
        defer a.free(valid);
        @memset(valid, 1);
        const q = try deviceResidentFromFloat32(&cb, values, &.{ @intCast(rows), hidden });
        defer cb.free(q);
        const r = try deviceResidentFromFloat32(&cb, &rel, &.{ 13, hidden });
        defer cb.free(r);
        const sc = try deviceResidentFromFloat32(&cb, &scales, &.{dim});
        defer cb.free(sc);
        const m = try deviceResidentFromFloat32(&cb, valid, &.{@intCast(rows)});
        defer cb.free(m);
        for (0..2) |route| {
            const env = try AudioTestEnv.set("ANTFLY_EMBEDDINGGEMMA2_METAL_SERIAL_ATTENTION", if (route == 0) "1" else "0");
            defer env.deinit();
            var gpu: u128 = 0;
            var wall: u64 = 0;
            for (0..8) |iteration| {
                const before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos;
                const started = platform.time.monotonicNs();
                try std.testing.expect(try cb.decoderRuntimeBeginFrame());
                const out = (try cb.gemma4AudioLocalAttention(q, q, q, r, sc, m, .{ .rows = rows, .hidden = hidden, .heads = 4, .head_dim = dim, .chunk = 12, .context_left = 13, .context = 24, .k_scale = audioKeyScale(), .logit_cap = 50, .invalid_value = -1e9, .exclude_farthest_key = true })).?;
                defer cb.free(out);
                try cb.decoderRuntimeSubmitAndWaitFrame();
                if (iteration >= 3) {
                    gpu += cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos - before;
                    wall += platform.time.monotonicNs() - started;
                }
            }
            std.debug.print("audio_local_attention rows={} dim={} parallel={} gpu_ns={} wall_ns={}\n", .{ rows, dim, route == 1, gpu / 5, wall / 5 });
        }
    }
}
test "embeddinggemma2 completed clipped projection and context-parallel attention benchmark" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, benchmarkAudioConformerKernels);
}

const AudioFfnPreparation = struct { normed: CT, spec: ?ClampSpec = null };
fn audioFfnPreparation(cb: *const ComputeBackend, a: std.mem.Allocator, store: *ProjectorWeights, input: CT, weight: CT, prefix: []const u8, rows: usize, dim: usize, eps: f32) !AudioFfnPreparation {
    if (store.gguf == null and cb.vtable.rmsNormClamped != null and !audioHostOps().clamp) {
        const name = try std.fmt.allocPrint(a, "{s}.weight", .{prefix});
        defer a.free(name);
        const bounds = try cb.modelScalarBounds(name, null);
        const spec: ?ClampSpec = if (bounds) |b| .{ .input_min = b[0], .input_max = b[1], .output_min = b[2], .output_max = b[3] } else try loadScalarClampSpec(a, store.source(), prefix);
        if (spec) |source| {
            if (bounds == null) {
                _ = try cb.modelScalarBounds(name, .{ source.input_min, source.input_max, source.output_min, source.output_max });
            }
            if (source.clipsInput()) if (try cb.rmsNormClamped(input, weight, .{ .rows = std.math.cast(u32, rows) orelse return error.InvalidTensorShape, .dim = std.math.cast(u32, dim) orelse return error.InvalidTensorShape, .flags = @as(u32, @intFromBool(source.input_min != null)) | (@as(u32, @intFromBool(source.input_max != null)) << 1), .eps = eps, .lo = source.input_min orelse 0, .hi = source.input_max orelse 0 })) |normed| {
                var fused = source;
                fused.input_min = null;
                fused.input_max = null;
                return .{ .normed = normed, .spec = fused };
            };
        }
    }
    return .{ .normed = try cb.rmsNorm(input, weight, dim, eps) };
}

fn checkNormClamp(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    const compute: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    compute.require_f32_linears = true;
    const enabled = try AudioTestEnv.set("ANTFLY_EMBEDDINGGEMMA2_METAL_UNFUSED_LINEAR", "0");
    defer enabled.deinit();
    for ([_]usize{ 128, 1024 }) |dim| {
        const rows = 33;
        const values = try a.alloc(f32, rows * dim);
        defer a.free(values);
        const gamma = try a.alloc(f32, dim);
        defer a.free(gamma);
        for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.4;
        for (gamma, 0..) |*v, i| v.* = 1 + @cos(@as(f32, @floatFromInt(i)) * 0.17) * 0.1;
        const input = try deviceResidentFromFloat32(&cb, values, &.{ rows, @intCast(dim) });
        defer cb.free(input);
        const weight = try deviceResidentFromFloat32(&cb, gamma, &.{@intCast(dim)});
        defer cb.free(weight);
        const cpu_input = try reference.fromFloat32Shape(values, &.{ rows, @intCast(dim) });
        defer reference.free(cpu_input);
        const cpu_weight = try reference.fromFloat32Shape(gamma, &.{@intCast(dim)});
        defer reference.free(cpu_weight);
        const cpu_norm = try reference.rmsNorm(cpu_input, cpu_weight, dim, 1e-6);
        defer reference.free(cpu_norm);
        const normalized = try reference.toFloat32(cpu_norm, a);
        defer a.free(normalized);
        for ([_]u32{ 1, 2, 3 }) |flags| {
            const before = @import("../ops/media_residency_test.zig").Transfers.snapshot(cb);
            const out = (try cb.rmsNormClamped(input, weight, .{ .rows = rows, .dim = @intCast(dim), .flags = flags, .eps = 1e-6, .lo = -0.8, .hi = 0.9 })).?;
            defer cb.free(out);
            try before.expectUnchanged(cb);
            const got = try cb.toFloat32(out, a);
            defer a.free(got);
            for (got, normalized) |g, v| {
                var expected = v;
                if (flags & 1 != 0) expected = @max(expected, -0.8);
                if (flags & 2 != 0) expected = @min(expected, 0.9);
                try std.testing.expectApproxEqAbs(expected, g, 0.000002);
            }
        }
    }
    if (platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_BENCH_AUDIO")) for ([_]usize{ 25, 250 }) |rows| {
        const dim = 1024;
        const values = try a.alloc(f32, rows * dim);
        defer a.free(values);
        for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.4;
        const gamma: [dim]f32 = @splat(1);
        const input = try deviceResidentFromFloat32(&cb, values, &.{ @intCast(rows), dim });
        defer cb.free(input);
        const weight = try deviceResidentFromFloat32(&cb, &gamma, &.{dim});
        defer cb.free(weight);
        for (0..2) |route| {
            var gpu: u128 = 0;
            var wall: u64 = 0;
            for (0..8) |iteration| {
                const before = cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos;
                const started = platform.time.monotonicNs();
                try std.testing.expect(try cb.decoderRuntimeBeginFrame());
                const out = if (route == 1) (try cb.rmsNormClamped(input, weight, .{ .rows = @intCast(rows), .dim = dim, .flags = 3, .eps = 1e-6, .lo = -0.8, .hi = 0.9 })).? else staged: {
                    const norm = try cb.rmsNorm(input, weight, dim, 1e-6);
                    defer cb.free(norm);
                    break :staged (try cb.clampScalar(norm, -0.8, 0.9)).?;
                };
                defer cb.free(out);
                try cb.decoderRuntimeSubmitAndWaitFrame();
                if (iteration >= 3) {
                    gpu += cb.debugTimingSnapshot().provider.decoder_runtime_frame_gpu_nanos - before;
                    wall += platform.time.monotonicNs() - started;
                }
            }
            std.debug.print("audio_norm_clamp rows={} fused={} gpu_ns={} wall_ns={}\n", .{ rows, route == 1, gpu / 5, wall / 5 });
        }
    };
}
test "embeddinggemma2 Metal RMS input-clamp fusion preserves weighted normalization and bound semantics" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkNormClamp);
}

fn checkPackedVisionHeads(cb: ComputeBackend, _: ComputeBackend) !void {
    const a = std.testing.allocator;
    const rows = 12;
    const hidden = 128;
    const dim = 64;
    var values: [rows * hidden * 3]f32 = undefined;
    var weights: [dim]f32 = undefined;
    for (&values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 0.13);
    for (&weights, 0..) |*value, i| value.* = 0.5 + @as(f32, @floatFromInt(i)) / 64;
    const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&values, &.{ rows, hidden * 3 }));
    defer cb.free(input);
    const weight = try cb.fromFloat32Shape(&weights, &.{dim});
    defer cb.free(weight);
    const geometry = Geometry{ .width = 48, .height = 32, .grid_x = 3, .grid_y = 2, .pooled_x = 3, .pooled_y = 2 };
    for (0..3) |part| {
        var expected: [rows * hidden]f32 = undefined;
        for (0..rows) |row| @memcpy(expected[row * hidden ..][0..hidden], values[row * hidden * 3 + part * hidden ..][0..hidden]);
        var ones: [dim]f32 = @splat(1);
        activations.rmsNorm(&expected, if (part == 2) &ones else &weights, dim, 1e-6);
        if (part < 2) apply2dRope(&expected, rows, hidden, dim, geometry, 10000, part == 0);
        var params = visionNormRopeParams(rows, hidden, dim, geometry, 1e-6, 10000, part == 0).?;
        params.stride = hidden * 3;
        params.start = @intCast(part * hidden);
        params.rotate = @intFromBool(part < 2);
        params.weighted = @intFromBool(part < 2);
        const output = (try cb.visionNormRope(input, weight, params)).?;
        defer cb.free(output);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 5e-6);
        params.start = hidden * 3;
        try std.testing.expectError(error.InvalidTensorShape, cb.visionNormRope(input, weight, params));
    }
}
test "embeddinggemma2 packed vision heads preserve strided Q K V normalization rotation and batches on native" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onNative(@import("../ops/media_residency_test.zig").noWeights, checkPackedVisionHeads);
}
test "embeddinggemma2 packed vision heads preserve strided Q K V normalization rotation and batches on Metal" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onMetal(@import("../ops/media_residency_test.zig").noWeights, checkPackedVisionHeads);
}

/// Offline real-checkpoint ownership qualification. Interrupt an encoded layer,
/// drain both pipeline slots, then compare the retried projection with a warm run.
pub fn qualifyEmbeddingGemma2VisionCancellation(cb: *const ComputeBackend, a: std.mem.Allocator, raster: antfly_image.BorrowedRasterAttachment) !void {
    var prepared = try prepareEmbeddingGemma2Raster(a, raster);
    defer prepared.deinit();
    var expected = try encodePreparedEmbeddingGemma2ImagesResident(cb, a, &.{prepared}, .{});
    defer expected.deinit();
    const values = try cb.toFloat32(expected.embeddings, a);
    defer a.free(values);
    const Stop = struct {
        backend: *const ComputeBackend,
        checks: usize = 0,
        fn check(raw: ?*anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.backend.decoderRuntimeHasActiveFrame()) {
                self.checks += 1;
                if (self.checks >= 32) return error.Cancelled;
            }
        }
    };
    var stop = Stop{ .backend = cb };
    var cancelled = cb.*;
    cancelled.execution_control = .{ .ptr = &stop, .check_fn = Stop.check };
    try std.testing.expectError(error.Cancelled, encodePreparedEmbeddingGemma2ImagesResident(&cancelled, a, &.{prepared}, .{}));
    try std.testing.expect(stop.checks >= 32);
    try std.testing.expect(!cb.decoderRuntimeHasActiveFrame() and !cb.decoderRuntimeHasSubmittedFrame());
    var retry = try encodePreparedEmbeddingGemma2ImagesResident(cb, a, &.{prepared}, .{});
    defer retry.deinit();
    const actual = try cb.toFloat32(retry.embeddings, a);
    defer a.free(actual);
    for (values, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-3);
    std.debug.print("embeddinggemma2 vision_active_cancellation checks={d} retry_parity=true\n", .{stop.checks});
}

fn checkLazyVisionNormWeights(cb: ComputeBackend, _: ComputeBackend) !void {
    const Probe = struct {
        fn metal(_: *anyopaque) @import("../ops/ops.zig").BackendKind {
            return .metal;
        }
        fn prepared(_: *anyopaque, input: CT, _: ?CT, _: f32, _: usize) !?CT {
            return input;
        }
        fn decline(_: *anyopaque, _: CT, _: ?CT, _: f32, _: usize) !?CT {
            return null;
        }
        fn missing(_: *anyopaque, _: []const u8) !CT {
            return error.MissingVisionFallbackCoefficient;
        }
    };
    var vtable = cb.vtable.*;
    vtable.backendKind = Probe.metal;
    vtable.embeddingVisionNorm = Probe.prepared;
    vtable.getWeight = Probe.missing;
    const backend = ComputeBackend{ .ptr = cb.ptr, .vtable = &vtable };
    const a = std.testing.allocator;
    var weights = ProjectorWeights.initHuggingFace(&backend, a);
    defer weights.deinit();
    const input = try cb.fromFloat32Shape(&.{1}, &.{ 1, 1 });
    defer cb.free(input);
    const cfg = embeddingGemma2ImageConfig();
    for (0..64) |index| try std.testing.expectEqual(input, try visionNorm(&backend, cfg, &weights, input, null, index));
    try std.testing.expectEqual(@as(u32, 0), weights.entries.count());
    vtable.embeddingVisionNorm = Probe.decline;
    try std.testing.expectError(error.MissingVisionFallbackCoefficient, visionNorm(&backend, cfg, &weights, input, null, 0));
}
test "embeddinggemma2 prepared vision norms bypass all fallback coefficient loads and load only on decline" {
    try built_architectures.skipUnless(.gpt);
    try @import("../ops/media_residency_test.zig").onNative(@import("../ops/media_residency_test.zig").noWeights, checkLazyVisionNormWeights);
}

test "embeddinggemma2 FLAC duration admission rejects forged counts on every preparation path" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    // One valid mono 16-bit constant subframe with 1024 samples, including
    // header/frame CRCs. Keep this synthetic fixture local and dependency-free.
    var storage: [55]u8 = @splat(0);
    const bytes = &storage;
    @memcpy(bytes[0..8], "fLaC\x80\x00\x00\x22");
    std.mem.writeInt(u16, bytes[8..10], 1024, .big);
    std.mem.writeInt(u16, bytes[10..12], 1024, .big);
    @memcpy(bytes[42..55], &[_]u8{ 0xff, 0xf8, 0x70, 0x08, 0, 0x03, 0xff, 0xd6, 0, 0, 0, 0x6a, 0x77 });
    const without_count = (@as(u64, 16000) << 44) | (@as(u64, 15) << 36);
    std.mem.writeInt(u64, bytes[18..26], without_count | 1024, .big);
    var valid = try prepareEmbeddingGemma2AudioWithPacking(a, bytes, .{}, true);
    defer valid.deinit();
    try std.testing.expect(valid.tokenCount() > 1);
    std.mem.writeInt(u64, bytes[18..26], without_count | 640, .big);
    try std.testing.expectEqual(@as(usize, 5), try embeddingGemma2EncodedAudioSequenceBound(bytes));
    for ([_]bool{ false, true }) |device| {
        try std.testing.expectError(error.InvalidAudioInput, prepareEmbeddingGemma2AudioWithPacking(a, bytes, .{}, device));
    }
    // Unknown sample counts remain valid and keep the full sequence envelope.
    std.mem.writeInt(u64, bytes[18..26], without_count, .big);
    try std.testing.expectEqual(@as(usize, 8192), try embeddingGemma2EncodedAudioSequenceBound(bytes));
    var unknown = try prepareEmbeddingGemma2AudioWithPacking(a, bytes, .{}, true);
    defer unknown.deinit();
    try std.testing.expect(unknown.tokenCount() > 1);
}

// Opt-in real-weight diagnostic. Keep the raw projected audio boundary
// independently inspectable against the pinned upstream mtmd encoder.
test "gemma4 GGUF audio exports projected parity fixture" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const projector_path = platform.env.getenv("ANTFLY_GEMMA4_AUDIO_PARITY_PROJECTOR") orelse return error.SkipZigTest;
    const audio_path = platform.env.getenv("ANTFLY_GEMMA4_AUDIO_PARITY_INPUT") orelse return error.SkipZigTest;
    const output_path = platform.env.getenv("ANTFLY_GEMMA4_AUDIO_PARITY_OUTPUT") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const bytes = try @import("../util/c_file.zig").readFile(a, audio_path);
    defer a.free(bytes);
    var compute = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.initWithKernelJitForProfile(a, .{}, .gemma4);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var projected = try encodeProjectedAudioFromPath(&cb, a, projector_path, &.{bytes});
    defer projected.deinit();
    try std.testing.expectEqual(@as(usize, 1), projected.tokens_per_audio.len);
    try std.testing.expect(projected.tokens_per_audio[0] > 0);
    for (projected.embeddings) |value| try std.testing.expect(std.math.isFinite(value));
    const compat = @import("../io/compat.zig");
    try compat.cwd().writeFile(compat.io(), .{ .sub_path = output_path, .data = std.mem.sliceAsBytes(projected.embeddings) });
    std.debug.print("gemma4 audio projected tokens={d} hidden={d}\n", .{ projected.tokens_per_audio[0], projected.hidden_size });
}

test "gemma4 bounded audio rejects duration overflow before resampling" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const samples = try a.alloc(f32, 480001);
    defer a.free(samples);
    @memset(samples, 0);
    try std.testing.expectError(error.EmbeddingSequenceTooLong, prepareAudioPcmBounded(a, .{ .samples = samples, .sample_rate = 16000 }, 128, true, false, 480000, true));
    var weights = @import("../ops/native_compute.zig").WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = @import("../ops/native_compute.zig").NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var cfg = embeddingGemma2AudioConfig();
    cfg.max_audio_samples = 480000;
    // Exercise the encoded GGUF feature route, which must consume the config's
    // duration policy rather than silently applying the old truncating helper.
    const bytes = try audio.wav.encodeMono(a, samples, .{ .sample_rate = 16000, .audio_format = 3, .bits_per_sample = 32 });
    defer a.free(bytes);
    try std.testing.expectError(error.AudioTooLong, prepareGemma4AudioFeatures(&cb, a, bytes, cfg));
}

test "gemma4 decoded PCM frontend matches encoded audio without codec work" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var samples: [1600]f32 = undefined;
    for (&samples, 0..) |*v, i| v.* = 0.005 * @sin(@as(f32, @floatFromInt(i)) * 0.1);
    const bytes = try audio.wav.encodeMono(a, &samples, .{ .audio_format = 3, .bits_per_sample = 32, .sample_rate = 16000 });
    defer a.free(bytes);
    const pcm = audio.PcmAudio{ .samples = &samples, .sample_rate = 16000 };
    var encoded = try prepareAudioCpuBounded(a, bytes, .{}, 128, true, false, 480000, audio.default_decode_working_bytes, false);
    defer encoded.deinit();
    var decoded = try prepareAudioPcmBounded(a, pcm, 128, true, false, 480000, false);
    defer decoded.deinit();
    const encoded_frames = try prepareGemma4RawAudioFrames(a, bytes, .{}, 640, 750);
    defer a.free(encoded_frames);
    const pcm_frames = try prepareGemma4RawAudioFramesPcm(a, pcm, 640, 750);
    defer a.free(pcm_frames);
    try std.testing.expectEqualSlices(f32, encoded_frames, pcm_frames);
    try std.testing.expectEqualSlices(f32, encoded.samples, decoded.samples);
}

test "embedding video cache recipe shares actual140geometry and exact selected-frame token bound" {
    try built_architectures.skipUnless(.gpt);
    const sequence: @import("../ops/cuda/video.zig").Sequence = .{ .width = 160, .height = 96, .coded_width = 160, .coded_height = 96, .surfaces = 4, .codec = 4, .display_left = 0, .display_top = 0, .matrix = 1, .full_range = 0 };
    const actual = embeddingGemma2VideoGeometry(160, 96);
    const full = embeddingGemma2VideoGeometryFull(160, 96);
    const exact = 9 * (actual.tokens + 2) + 2;
    const recipe = try embeddingGemma2VideoCacheRecipe(.{ .sequence = sequence, .samples = 9, .unique_frames = 9 }, exact);
    try std.testing.expectEqual(actual.width, recipe.resize.target_width);
    try std.testing.expectEqual(actual.height, recipe.resize.target_height);
    try std.testing.expectEqual(full.grid_x, recipe.grid_x);
    try std.testing.expectEqual(full.grid_y, recipe.grid_y);
    try std.testing.expectEqual(@as(u6, 9), recipe.unique_frames);
    try std.testing.expectError(error.EmbeddingInputTooLong, embeddingGemma2VideoCacheRecipe(.{ .sequence = sequence, .samples = 9, .unique_frames = 9 }, exact - 1));
    try std.testing.expectError(error.InvalidPreparedVideoRecipe, embeddingGemma2VideoCacheRecipe(.{ .sequence = sequence, .samples = 0, .unique_frames = 0 }, exact));
}

test "video cold qualification preserves original row limit and independent wide aspect full partial eligibility" {
    try built_architectures.skipUnless(.gpt);
    const Cache = @import("../backends/embedding_gemma2_cuda.zig");
    const Vision = @import("../ops/cuda/families/embedding_gemma2/vision.zig");
    const original = embeddingGemma2VideoGeometryFull(160, 96);
    try std.testing.expectEqual(@as(usize, 45), original.grid_x);
    try std.testing.expectEqual(@as(usize, 27), original.grid_y);
    const original_sequence = original.grid_x * original.grid_y;
    try std.testing.expectEqual(@as(usize, 4860), 4 * original_sequence);
    const empty: Cache.Cache = .{};
    const rejected: @import("../ops/cuda/prepared_cache.zig").Arena = .{ .kind = .vision, .batch = 4, .sequence = original_sequence, .grid_x = original.grid_x, .grid_y = original.grid_y, .sizes = try Vision.scratchSizes(4 * original_sequence, true, true) };
    try std.testing.expect(try empty.selectArena(rejected) == null);
    var partial = rejected;
    partial.batch = 2;
    partial.sizes = try Vision.scratchSizes(2 * original_sequence, true, true);
    try std.testing.expect(try empty.selectArena(partial) != null);
    const wide = embeddingGemma2VideoGeometryFull(2048, 128);
    try std.testing.expectEqual(@as(usize, 141), wide.grid_x);
    try std.testing.expectEqual(@as(usize, 6), wide.grid_y);
    for ([_]usize{ 4, 2 }) |batch| {
        const sequence = wide.grid_x * wide.grid_y;
        const request: @import("../ops/cuda/prepared_cache.zig").Arena = .{ .kind = .vision, .batch = batch, .sequence = sequence, .grid_x = wide.grid_x, .grid_y = wide.grid_y, .sizes = try Vision.scratchSizes(batch * sequence, true, true) };
        const selected = (try empty.selectArena(request)).?;
        try std.testing.expect(selected.bytes <= Cache.arena_limit);
        try std.testing.expect(batch * sequence <= Cache.graph_rows_limit);
    }
}

fn checkPromptImageInputOwnership(a: std.mem.Allocator) !void {
    const native = @import("../ops/native_compute.zig");
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = native.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const expected = [_]f32{ 1, 2, 3, 4 };
    // Adoption/destruction operate on actual allocated producer payloads. No
    // producer is invoked, so the unused borrowed projector is never accessed.
    inline for (.{ false, true }) |resident| {
        var input = PromptImageInput{ .backend = &cb, .allocator = a, .projector = undefined, .images = &.{}, .data = .empty };
        defer input.deinit();
        var counts: ?[]usize = try a.dupe(usize, &.{2});
        defer if (counts) |value| a.free(value);
        if (resident) {
            var tensor: ?CT = try cb.fromFloat32Shape(&expected, &.{ 2, 2 });
            defer if (tensor) |value| cb.free(value);
            input.data = .{ .resident = .{ .allocator = a, .backend = &cb, .embeddings = tensor.?, .tokens_per_image = counts.?, .hidden_size = 2, .batches_executed = 1, .max_batch_executed = 1 } };
            tensor = null;
        } else {
            var values: ?[]f32 = try a.dupe(f32, &expected);
            defer if (values) |value| a.free(value);
            input.data = .{ .host = .{ .allocator = a, .embeddings = values.?, .tokens_per_image = counts.?, .hidden_size = 2 } };
            values = null;
        }
        counts = null;
        const rows = (try input.rows()).?;
        try std.testing.expectEqualSlices(usize, &.{2}, rows.rows_per_item);
        try std.testing.expectEqual(@as(usize, 2), rows.width);
        if (resident) {
            try std.testing.expect(rows.source == .resident);
            // The host-phase cleanup does not shorten resident payload life.
            input.releaseHost();
            const payload = (try input.rows()).?.source.resident;
            const values = try payload.backend.toFloat32(payload.rows, a);
            defer a.free(values);
            try std.testing.expectEqualSlices(f32, &expected, values);
        } else {
            try std.testing.expect(rows.source == .host);
            try std.testing.expectEqualSlices(f32, &expected, rows.source.host);
            input.releaseHost();
            input.releaseHost();
            try std.testing.expect((try input.rows()) == null);
        }
        input.deinit();
        try std.testing.expect((try input.rows()) == null);
    }
    var pending = PromptImageInput{ .backend = &cb, .allocator = a, .projector = undefined, .images = &.{}, .data = .host_pending };
    defer pending.deinit();
    try std.testing.expectError(error.ProjectedInputNotPrepared, pending.rows());
    pending.deinit();
    try std.testing.expect((try pending.rows()) == null);
}

test "typed prompt image input preserves actual host resident phase lifetimes and allocation failure ownership" {
    try built_architectures.skipUnless(.gpt);
    try checkPromptImageInputOwnership(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, checkPromptImageInputOwnership, .{});
}

fn nativeGgufLayerRetirementCase(allocator: std.mem.Allocator, projector: *ProjectorStore) !void {
    const native_compute = @import("../ops/native_compute.zig");
    var native_weights = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_compute.deinitPrefetchQueue(&native_weights);
    var compute = native_compute.NativeCompute.init(allocator, &native_weights, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var weights = ProjectorWeights.init(&cb, allocator, projector.gguf, projector);
    defer weights.deinit();
    const name = "a.blk.0.ffn_up.weight";
    const first = try weights.cachedWeightCt(name);
    const alias = (try cb.retainImmutableTensor(first, allocator)) orelse return error.TestUnexpectedResult;
    defer cb.free(alias);
    const held_output = try cb.add(first, first);
    defer cb.free(held_output);
    try std.testing.expectEqual(@as(usize, 1), weights.entries.count());

    // A non-Native receiver never enters the synchronous retirement path.
    // No numerical callback or CUDA opaque cast runs through this canary.
    const Async = struct {
        fn kind(_: *anyopaque) ops.BackendKind {
            return .cuda;
        }
    };
    var table = native_compute.vtable_impl;
    table.backendKind = Async.kind;
    const asynchronous = ComputeBackend{ .ptr = &compute, .vtable = &table };
    {
        const original = weights.cb;
        defer weights.cb = original;
        weights.cb = &asynchronous;
        weights.releaseCompletedNativeLayer();
        try std.testing.expectEqual(@as(usize, 1), weights.entries.count());
    }

    // The completed layer's output and independently retained source alias
    // both remain valid after the cache drops its own references.
    weights.releaseCompletedNativeLayer();
    try std.testing.expectEqual(@as(usize, 0), weights.entries.count());
    const actual = try cb.toFloat32(held_output, allocator);
    defer allocator.free(actual);
    try std.testing.expectEqualSlices(f32, &.{ 10, 12 }, actual);
    const aliased = try cb.toFloat32(alias, allocator);
    defer allocator.free(aliased);
    try std.testing.expectEqualSlices(f32, &.{ 5, 6 }, aliased);
    for (0..12) |_| {
        const reloaded = try weights.cachedWeightCt(name);
        try std.testing.expect(first != reloaded);
        const result = try cb.add(reloaded, reloaded);
        defer cb.free(result);
        weights.releaseCompletedNativeLayer();
        try std.testing.expectEqual(@as(usize, 0), weights.entries.count());
        const values = try cb.toFloat32(result, allocator);
        defer allocator.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 10, 12 }, values);
    }

    // Cancellation before a layer completes retains the ordinary error
    // unwind, rather than pretending the successful-layer boundary ran.
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
        fn run(a: std.mem.Allocator, backend: *const ComputeBackend, owner: *ProjectorStore) !void {
            var pending = ProjectorWeights.init(backend, a, owner.gguf, owner);
            defer pending.deinit();
            _ = try pending.cachedWeightCt("a.blk.0.ffn_up.weight");
            var canceled = backend.*;
            canceled.execution_control = .{ .check_fn = check };
            try canceled.checkExecutionControl();
        }
    };
    var saw_cancellation = false;
    Cancel.run(allocator, &cb, projector) catch |err| switch (err) {
        error.Cancelled => {
            saw_cancellation = true;
        },
        else => return err,
    };
    try std.testing.expect(saw_cancellation);
}

test "native GGUF completed layer cache releases copies and preserves held outputs" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var fixture = try tensor_store_mod.writeGemma4AudioProjectorFixture(a, "native-gguf-layer-retirement");
    defer fixture.deinit(a);
    const projector = try ProjectorStore.open(a, fixture.projector_path);
    defer projector.close();
    var bounded = @import("../runtime/bounded_allocator.zig").BoundedAllocator{ .backing = a, .limit = 1024 * 1024 };
    try nativeGgufLayerRetirementCase(bounded.allocator(), projector);
    try std.testing.expectEqual(@as(usize, 0), bounded.live);
    try std.testing.expect(!bounded.denied);
    var source = try loadTensorF32(projector.gguf, "a.blk.0.ffn_up.weight");
    defer source.deinit();
    try std.testing.expectEqualSlices(f32, &.{ 5, 6 }, source.data);
}

test "native GGUF layer retirement survives every request allocation failure" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var fixture = try tensor_store_mod.writeGemma4AudioProjectorFixture(a, "native-gguf-layer-retirement-oom");
    defer fixture.deinit(a);
    const projector = try ProjectorStore.open(a, fixture.projector_path);
    defer projector.close();
    try platform.allocator.checkAllAllocationFailures(a, nativeGgufLayerRetirementCase, .{projector});
}

fn sourcePixelFallbackAllocationCase(a: std.mem.Allocator) !void {
    const cfg = Config{ .patch_size = 1, .vision_hidden = 3, .text_hidden = 3, .intermediate_size = 0, .block_count = 0, .head_count = 1, .image_size = 1, .layer_norm_eps = 1e-6, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 } };
    const geometry = Geometry{ .width = 1, .height = 1, .grid_x = 1, .grid_y = 1, .pooled_x = 1, .pooled_y = 1 };
    const pixels = [_]f32{ @as(f32, 64) / 255, 0, 1 };
    var selected_cfg = cfg;
    selected_cfg.embedding_gemma2_f32_attention = true;
    const source = try hfPatchRows(a, &pixels, selected_cfg, geometry, 1, sourcePixelStorage(.cuda, selected_cfg));
    defer a.free(source);
    try std.testing.expectEqualSlices(f32, &.{ -0.49609375, -1, 1 }, source);
    const legacy = try hfPatchRows(a, &pixels, cfg, geometry, 1, sourcePixelStorage(.cuda, cfg));
    defer a.free(legacy);
    try std.testing.expectEqual(@import("../ops/kernel_geometry.zig").PixelScaleStorage.f32, sourcePixelStorage(.cuda, cfg));
    for ([_]ops.BackendKind{ .native, .metal }) |kind| {
        try std.testing.expectEqual(@import("../ops/kernel_geometry.zig").PixelScaleStorage.f32, sourcePixelStorage(kind, selected_cfg));
    }
    try std.testing.expect(source[0] != legacy[0]);
    try std.testing.expectEqualSlices(f32, &.{ @as(f32, 64) / 255, 0, 1 }, &pixels);
}

test "CUDA source pixel host fallback preserves layout input and exact allocation unwind" {
    try built_architectures.skipUnless(.gpt);
    try sourcePixelFallbackAllocationCase(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, sourcePixelFallbackAllocationCase, .{});
}

fn sourceStoredPublicationOwnershipCase(a: std.mem.Allocator) !void {
    const native = @import("../ops/native_compute.zig");
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = native.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const actual = compute.computeBackend();
    const Probe = struct {
        actual: *const ComputeBackend,
        allocator: std.mem.Allocator,
        calls: usize = 0,
        frees: usize = 0,
        mode: enum { copy, unavailable, fail },
        fn kind(_: *anyopaque) ops.BackendKind {
            return .graph;
        }
        fn free(ctx: *anyopaque, value: CT) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.frees += 1;
            self.actual.free(value);
        }
        fn round(ctx: *anyopaque, source: CT) anyerror!?CT {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.calls += 1;
            if (self.mode == .unavailable) return null;
            if (self.mode == .fail) return error.InjectedSourceStorageFailure;
            const values = try self.actual.toFloat32(source, self.allocator);
            defer self.allocator.free(values);
            // Exact BF16 values: this control tests real owner transfer and
            // error custody, not a second numerical implementation.
            return try self.actual.fromFloat32Shape(values, &.{ 2, 2 });
        }
    };
    for ([_]bool{ false, true }) |selected| {
        inline for (.{ .copy, .unavailable, .fail }) |mode| {
            var probe = Probe{ .actual = &actual, .allocator = a, .mode = mode };
            var table = native.vtable_impl;
            table.backendKind = Probe.kind;
            table.kernels = null;
            table.operation_services = null;
            table.cold_cleanup_services = null;
            table.freeTensor = Probe.free;
            table.roundBf16F32 = Probe.round;
            const receiver = ComputeBackend{ .ptr = &probe, .vtable = &table };
            const values = [_]f32{ 0.25, 0.5, 1, -1 };
            var source: ?CT = try actual.fromFloat32Shape(&values, &.{ 2, 2 });
            defer if (source) |value| actual.free(value);
            const alias = (try actual.retainImmutableTensor(source.?, a)) orelse return error.TestUnexpectedResult;
            defer actual.free(alias);
            const owned = source.?;
            source = null; // publication owns every exit immediately.
            if (!selected or mode == .copy) {
                const result = try publishSourceStoredTensor(&receiver, if (selected) .bf16 else .f32, owned);
                defer actual.free(result);
                try std.testing.expectEqual(@as(usize, @intFromBool(selected)), probe.calls);
                try std.testing.expectEqual(@as(usize, @intFromBool(selected)), probe.frees);
                if (!selected) try std.testing.expect(result == owned);
                const output = try actual.toFloat32(result, a);
                defer a.free(output);
                try std.testing.expectEqualSlices(f32, &values, output);
            } else {
                const expected = if (mode == .unavailable) error.SourceStorageUnavailable else error.InjectedSourceStorageFailure;
                try std.testing.expectError(expected, publishSourceStoredTensor(&receiver, .bf16, owned));
                try std.testing.expectEqual(@as(usize, 1), probe.calls);
                try std.testing.expectEqual(@as(usize, 1), probe.frees);
            }
            const retained = try actual.toFloat32(alias, a);
            defer a.free(retained);
            try std.testing.expectEqualSlices(f32, &values, retained);
        }
    }
}

test "source image publication consumes exactly one owner on copy refusal error and OOM" {
    try built_architectures.skipUnless(.gpt);
    try sourceStoredPublicationOwnershipCase(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, sourceStoredPublicationOwnershipCase, .{});
}

fn sourcePatchLinearBorrowCase(a: std.mem.Allocator) !void {
    const native = @import("../ops/native_compute.zig");
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = native.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const actual = compute.computeBackend();
    const Probe = struct {
        actual: *const ComputeBackend,
        allocator: std.mem.Allocator,
        expected_input: CT,
        expected_weight: CT,
        mode: enum { run, unavailable, fail },
        source_calls: usize = 0,
        compatibility_calls: usize = 0,
        round_calls: usize = 0,
        storage_calls: usize = 0,
        fn kind(_: *anyopaque) ops.BackendKind {
            return .graph;
        }
        fn free(ctx: *anyopaque, value: CT) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.actual.free(value);
        }
        fn storage(ctx: *anyopaque, _: ops.SourceScalarProgram) ops.SourceScalarStorage {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.storage_calls += 1;
            return .bf16;
        }
        fn compatibility(ctx: *anyopaque, input: CT, weight: CT, rows: usize, width: usize, columns: usize) anyerror!CT {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.compatibility_calls += 1;
            return self.actual.linearNoBias(input, weight, rows, width, columns);
        }
        fn round(ctx: *anyopaque, input: CT) anyerror!?CT {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.round_calls += 1;
            const values = try self.actual.toFloat32(input, self.allocator);
            defer self.allocator.free(values);
            return try self.actual.fromFloat32Shape(values, &.{ 2, 2 });
        }
        fn sourceOperation(ctx: *anyopaque, request: *const ops.Bf16SourceOperation) anyerror!?CT {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.source_calls += 1;
            const linear = switch (request.*) {
                .linear => |value| value,
                else => return error.TestUnexpectedSourceOperation,
            };
            try std.testing.expect(linear.input == self.expected_input and linear.weight == self.expected_weight);
            try std.testing.expectEqual(@as(usize, 2), linear.rows);
            try std.testing.expectEqual(@as(usize, 2), linear.width);
            try std.testing.expectEqual(@as(usize, 2), linear.columns);
            try std.testing.expectEqual(ops.SourceMatrixLayout.row_major, linear.reference_input_layout);
            try std.testing.expect(linear.bias == null);
            if (self.mode == .unavailable) return null;
            if (self.mode == .fail) return error.InjectedSourceLinearFailure;
            // Real allocated Native arithmetic on BF16-exact values isolates
            // borrowed-input/new-owner routing; no SDK equivalence is claimed.
            return self.actual.linearNoBias(linear.input, linear.weight, linear.rows, linear.width, linear.columns);
        }
    };
    const input_values = [_]f32{ 0.25, 0.5, 1, -1 };
    const weight_values = [_]f32{ 1, 0, 0, 1 };
    const input = try actual.fromFloat32Shape(&input_values, &.{ 2, 2 });
    defer actual.free(input);
    const weight = try actual.fromFloat32Shape(&weight_values, &.{ 2, 2 });
    defer actual.free(weight);
    inline for (.{ .run, .unavailable, .fail }) |mode| {
        var probe = Probe{ .actual = &actual, .allocator = a, .expected_input = input, .expected_weight = weight, .mode = mode };
        var table = native.vtable_impl;
        table.backendKind = Probe.kind;
        table.kernels = null;
        table.operation_services = null;
        table.cold_cleanup_services = null;
        table.freeTensor = Probe.free;
        table.linearNoBias = Probe.compatibility;
        table.roundBf16F32 = Probe.round;
        table.sourceScalarStorage = Probe.storage;
        table.bf16SourceOperation = Probe.sourceOperation;
        const receiver = ComputeBackend{ .ptr = &probe, .vtable = &table };
        if (mode == .run) {
            const result = try sourceLinearNoBiasSelected(&receiver, .bf16, input, weight, 2, 2, 2);
            defer actual.free(result);
            try std.testing.expect(result != input and result != weight);
            const values = try actual.toFloat32(result, a);
            defer a.free(values);
            try std.testing.expectEqualSlices(f32, &input_values, values);
        } else {
            const expected = if (mode == .unavailable) error.SourceStorageUnavailable else error.InjectedSourceLinearFailure;
            try std.testing.expectError(expected, sourceLinearNoBiasSelected(&receiver, .bf16, input, weight, 2, 2, 2));
        }
        try std.testing.expectEqual(@as(usize, 1), probe.source_calls);
        try std.testing.expectEqual(@as(usize, 0), probe.compatibility_calls);
        try std.testing.expectEqual(@as(usize, 0), probe.round_calls);
        probe.source_calls = 0;
        const fallback = try sourceLinearNoBiasSelected(&receiver, .full_f32, input, weight, 2, 2, 2);
        defer actual.free(fallback);
        try std.testing.expectEqual(@as(usize, 0), probe.source_calls);
        try std.testing.expectEqual(@as(usize, 1), probe.compatibility_calls);
        try std.testing.expectEqual(@as(usize, 1), probe.round_calls);
        const cfg = Config{ .text_hidden = 2, .vision_hidden = 2, .intermediate_size = 0, .block_count = 0, .head_count = 1, .image_size = 1, .patch_size = 1, .layer_norm_eps = 1e-6, .image_mean = .{ 0, 0, 0 }, .image_std = .{ 1, 1, 1 } };
        const unselected = try sourceLinearNoBias(&receiver, cfg, input, weight, 2, 2, 2);
        defer actual.free(unselected);
        try std.testing.expectEqual(@as(usize, 2), probe.compatibility_calls);
        try std.testing.expectEqual(@as(usize, 1), probe.round_calls);
        try std.testing.expectEqual(@as(usize, 0), probe.storage_calls);
        const unchanged_input = try actual.toFloat32(input, a);
        defer a.free(unchanged_input);
        const unchanged_weight = try actual.toFloat32(weight, a);
        defer a.free(unchanged_weight);
        try std.testing.expectEqualSlices(f32, &input_values, unchanged_input);
        try std.testing.expectEqualSlices(f32, &weight_values, unchanged_weight);
    }
}

test "source patch GEMM borrows real operands and separates capability fallback refusal OOM" {
    try built_architectures.skipUnless(.gpt);
    try sourcePatchLinearBorrowCase(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, sourcePatchLinearBorrowCase, .{});
    var receiver: ComputeBackend = undefined;
    try std.testing.expectError(error.InvalidShape, sourceLinearNoBiasSelected(&receiver, .bf16, undefined, undefined, 8 * 3136 + 1, 768, 768));
}

test "source audio immutable frequency schedule retains authenticated F32 constructor bits" {
    try built_architectures.skipUnless(.gpt);
    var bytes: [512 * 4]u8 = undefined;
    for (audio_source_inverse_timescales, 0..) |value, index| {
        std.mem.writeInt(u32, bytes[index * 4 ..][0..4], @bitCast(value), .little);
    }
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(&bytes, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    try std.testing.expectEqualStrings("3971875ed95eaa171aa7837656a09fccae91846abc599d9fd083be0ada949874", &hex);
    var narrowed: [512 * 2]u8 = undefined;
    for (audio_source_inverse_timescales, 0..) |value, index| {
        const bits: u32 = @bitCast(value);
        const rounded: u16 = @intCast((bits + 0x7fff + ((bits >> 16) & 1)) >> 16);
        std.mem.writeInt(u16, narrowed[index * 2 ..][0..2], rounded, .little);
    }
    std.crypto.hash.sha2.Sha256.hash(&narrowed, &digest, .{});
    const actual_bf16_hex = std.fmt.bytesToHex(digest, .lower);
    try std.testing.expectEqualStrings("e92ecf6c10424d9c802fe22c18233bb0c113bafa6cf097bad0de1797d8470ba0", &actual_bf16_hex);
    // The default full-F32 audio recipe remains numerically/cache compatible;
    // a selected source contract cannot reuse its old query/relative constants.
    var cfg = embeddingGemma2AudioConfig();
    const source = audioCacheConfig(cfg);
    cfg.source_scalar_storage = .full_f32;
    const original = audioCacheConfig(cfg);
    try std.testing.expect(source.key(&.{25}, 0, 12) != original.key(&.{25}, 0, 12));
    var a: [256]u8 = undefined;
    var b: [256]u8 = undefined;
    try std.testing.expect(!std.mem.eql(u8, try source.towerKey(&a, .relative, 0), try original.towerKey(&b, .relative, 0)));
    try std.testing.expect(!std.mem.eql(u8, try source.towerKey(&a, .query_scale, 0), try original.towerKey(&b, .query_scale, 0)));
    var weight_name: [128]u8 = undefined;
    const name = try AudioCacheRecipe.depthwiseWeightName(&weight_name, 0);
    try std.testing.expectEqualStrings(
        try AudioCacheRecipe.depthwiseKey(&a, name, source.conv_kernel, source.hidden),
        try source.towerKey(&b, .depthwise, 0),
    );
}

test "source eager publication consumes only its owned input on success decline and error" {
    try built_architectures.skipUnless(.gpt);
    const Probe = struct {
        frees: usize = 0,
        calls: usize = 0,
        freed: ?CT = null,
        mode: enum { selected, declined, failed, aliased } = .selected,
        fn free(raw: *anyopaque, tensor: CT) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.frees += 1;
            self.freed = tensor;
        }
        fn round(raw: *anyopaque, tensor: CT) anyerror!?CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return switch (self.mode) {
                .selected => @as(CT, @ptrFromInt(0x2000)),
                .declined => null,
                .failed => error.InjectedSourcePublicationFailure,
                .aliased => tensor,
            };
        }
    };
    var probe = Probe{};
    var table = @import("../ops/native_compute.zig").vtable_impl;
    table.operation_services = null; // genuinely custom pure fixture callback
    table.roundBf16F32 = &Probe.round;
    table.freeTensor = &Probe.free;
    const cb = ComputeBackend{ .ptr = &probe, .vtable = &table };
    var cfg = embeddingGemma2AudioConfig();
    const input: CT = @ptrFromInt(0x1000);
    cfg.source_scalar_storage = .full_f32;
    try std.testing.expect((try audioSourceRoundOwned(&cb, cfg, input)) == input);
    try std.testing.expect(probe.frees == 0 and probe.calls == 0);
    cfg.source_scalar_storage = .bf16;
    const selected = try audioSourceRoundOwned(&cb, cfg, input);
    try std.testing.expect(selected != input and probe.frees == 1 and probe.freed == input);
    cb.free(selected);
    try std.testing.expect(probe.frees == 2 and probe.freed == selected);
    for ([_]@TypeOf(probe.mode){ .declined, .failed, .aliased }) |mode| {
        probe = .{ .mode = mode };
        switch (mode) {
            .declined => try std.testing.expectError(error.SourceArithmeticUnavailable, audioSourceRoundOwned(&cb, cfg, input)),
            .failed => try std.testing.expectError(error.InjectedSourcePublicationFailure, audioSourceRoundOwned(&cb, cfg, input)),
            .aliased => try std.testing.expectError(error.InvalidSourceArithmeticOwnership, audioSourceRoundOwned(&cb, cfg, input)),
            else => unreachable,
        }
        try std.testing.expect(probe.frees == 1 and probe.freed == input and probe.calls == 1);
    }
}

test "legacy audio local reference refuses unimplemented source policy before payload access" {
    try built_architectures.skipUnless(.gpt);
    var params = ops.Gemma4AudioLocalAttentionParams{ .rows = 1, .hidden = 1, .heads = 1, .head_dim = 1, .chunk = 1, .context_left = 2, .context = 2, .k_scale = 1, .logit_cap = 1, .invalid_value = -1e30 };
    params.arithmetic = .independent_f32;
    try std.testing.expectError(error.SourceArithmeticUnavailable, audioLocalAttentionReference(undefined, params, undefined, undefined, undefined, undefined, undefined, undefined));
    params.arithmetic = .combined_f32;
    params.publication = .bf16_values_f32;
    try std.testing.expectError(error.SourceArithmeticUnavailable, audioLocalAttentionReference(undefined, params, undefined, undefined, undefined, undefined, undefined, undefined));
    params.publication = .f32;
    const output = try audioLocalAttentionReference(std.testing.allocator, params, &.{1}, &.{1}, &.{3}, &.{ 0, 0 }, &.{1}, &.{true});
    defer std.testing.allocator.free(output);
    try std.testing.expectEqualSlices(f32, &.{3}, output);
}

test "official image source row extent comes from the same processor configuration" {
    try built_architectures.skipUnless(.gpt);
    const cfg = embeddingGemma2ImageConfig();
    for ([_][2]u32{ .{ 1200, 360 }, .{ 864, 640 }, .{ 768, 864 }, .{ 1, 1 } }) |shape| {
        const actual = try embeddingGemma2ImageSourceRows(shape[0], shape[1]);
        const g = targetGeometry(cfg, shape[0], shape[1]);
        try std.testing.expectEqual(g.grid_x * g.grid_y, actual.logical);
        try std.testing.expectEqual(cfg.maxPatchCount(), actual.physical);
        try actual.validate();
    }
    try std.testing.expectError(error.InvalidImageDimensions, embeddingGemma2ImageSourceRows(0, 1));
}

fn spatialSourceProjectionOwnershipCase(a: std.mem.Allocator) !void {
    const native = @import("../ops/native_compute.zig");
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = native.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const actual = compute.computeBackend();
    const Probe = struct {
        actual: *const ComputeBackend,
        allocator: std.mem.Allocator,
        mode: enum { run, unavailable, fail } = .run,
        calls: usize = 0,
        fn source(ctx: *anyopaque, request: *const ops.Bf16SourceOperation) anyerror!?CT {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.calls += 1;
            const linear = switch (request.*) {
                .linear => |value| value,
                .rms_norm => |value| {
                    try std.testing.expect(value.weight == null);
                    try std.testing.expectEqual(@as(usize, 2), value.rows);
                    try std.testing.expectEqual(@as(usize, 2), value.width);
                    try std.testing.expectEqual(@as(f32, 1e-6), value.epsilon);
                    const values = try self.actual.toFloat32(value.input, self.allocator);
                    defer self.allocator.free(values);
                    return try self.actual.fromFloat32Shape(values, &.{ 2, 2 });
                },
                else => return error.TestUnexpectedSourceOperation,
            };
            try std.testing.expect(linear.bias == null and linear.source_rows == null);
            if (self.mode == .unavailable) return null;
            if (self.mode == .fail) return error.InjectedSourceLinearFailure;
            const result = try self.actual.linearNoBias(linear.input, linear.weight, linear.rows, linear.width, linear.columns);
            if (linear.output) |target| {
                defer self.actual.free(result);
                if (!try self.actual.copyRows2D(self.allocator, target, 0, result, 0, linear.rows, linear.columns)) return error.UnsupportedPrimitiveOp;
                return target;
            }
            return result;
        }
    };
    const input_values = [_]f32{ 0.25, 0.5, 1, -1 };
    const input = try actual.fromFloat32Shape(&input_values, &.{ 2, 2 });
    defer actual.free(input);
    const weight = try actual.fromFloat32Shape(&.{ 1, 0, 0, 1 }, &.{ 2, 2 });
    defer actual.free(weight);
    const target = try actual.fromFloat32Shape(&.{ 0, 0, 0, 0 }, &.{ 2, 2 });
    defer actual.free(target);
    var probe = Probe{ .actual = &actual, .allocator = a };
    var table = native.vtable_impl;
    table.operation_services = null;
    table.bf16SourceOperation = Probe.source;
    const receiver = ComputeBackend{ .ptr = &probe, .vtable = &table };
    const normed = try normalizeSpatialTensor(&receiver, a, input, 2, 2, 1e-6, true);
    defer actual.free(normed);
    try std.testing.expect(normed != input);
    const result = try projectSpatialTensor(&receiver, a, input, weight, null, 2, 2, 2, true);
    defer actual.free(result);
    try std.testing.expect(result != input and result != weight and result != target);
    try std.testing.expectEqual(target, try projectSpatialTensor(&receiver, a, input, weight, target, 2, 2, 2, true));
    for ([_]CT{ input, result, target }) |tensor| {
        const values = try actual.toFloat32(tensor, a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &input_values, values);
    }
    probe.mode = .unavailable;
    try std.testing.expectError(error.SourceArithmeticUnavailable, projectSpatialTensor(&receiver, a, input, weight, target, 2, 2, 2, true));
    probe.mode = .fail;
    try std.testing.expectError(error.InjectedSourceLinearFailure, projectSpatialTensor(&receiver, a, input, weight, target, 2, 2, 2, true));
    const retained = try actual.toFloat32(target, a);
    defer a.free(retained);
    try std.testing.expectEqualSlices(f32, &input_values, retained);
    try std.testing.expectEqual(@as(usize, 5), probe.calls);
}

test "source spatial projection preserves assigned ownership refusal error and every allocation failure" {
    try built_architectures.skipUnless(.gpt);
    try spatialSourceProjectionOwnershipCase(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, spatialSourceProjectionOwnershipCase, .{});
}

test "source spatial mean publication differs from fused scale and validates batched pooling geometry" {
    try built_architectures.skipUnless(.gpt);
    // Independent eager-boundary witness: a nonexact mean of 1.0038 narrows
    // to 1 before sqrt(3), which narrows to 1.734375. This differs from a
    // single final rounding. This checks the contract, not a vendor GEMM tree.
    const mean: f32 = 1.0038;
    const root = @sqrt(@as(f32, 3));
    const round = struct {
        fn bf16(value: f32) f32 {
            const bits: u32 = @bitCast(value);
            return @bitCast((bits + 0x7fff + ((bits >> 16) & 1)) & 0xffff0000);
        }
    }.bf16;
    try std.testing.expectEqual(@as(f32, 1.734375), round(round(mean) * root));
    try std.testing.expect(round(round(mean) * root) != round(mean * root));
    const geometry = ops.SpatialPoolParams{ .batch = 2, .grid_x = 6, .grid_y = 9, .merge = 3, .dim = 768, .publication = .bf16_mean_scaled };
    try geometry.validate();
    try std.testing.expectEqual(@as(usize, 12), geometry.rows());
    var invalid = geometry;
    invalid.grid_x = 7;
    try std.testing.expectError(error.InvalidTensorShape, invalid.validate());
    invalid = geometry;
    invalid.batch = std.math.maxInt(u32);
    try std.testing.expectError(error.InvalidTensorShape, invalid.validate());
}

test "source spatial pooling selection preserves F32 and non CUDA admission" {
    try built_architectures.skipUnless(.gpt);
    var cfg = embeddingGemma2ImageConfig();
    try std.testing.expect(sourceSpatialPoolSelected(.cuda, cfg, .bf16));
    try std.testing.expect(!sourceSpatialPoolSelected(.cuda, cfg, .full_f32));
    const images = [_]PreparedImage{.{ .allocator = std.testing.allocator, .pixels = &.{}, .geometry = .{ .width = 960, .height = 624, .grid_x = 60, .grid_y = 39, .pooled_x = 20, .pooled_y = 13 } }};
    try std.testing.expectEqual(@as(usize, 0), try embeddingGemma2SourcePoolScratch(&images, sourceSpatialPoolSelected(.cuda, cfg, .full_f32)));
    try std.testing.expectEqual(@as(usize, 44978432), try embeddingGemma2SourcePoolScratch(&images, sourceSpatialPoolSelected(.cuda, cfg, .bf16)));

    try std.testing.expect(!sourceSpatialPoolSelected(.metal, cfg, .bf16));
    cfg.embedding_gemma2_f32_attention = false;
    try std.testing.expect(!sourceSpatialPoolSelected(.cuda, cfg, .bf16));
}

test "Gemma4 CUDA projector request caches share weights only within one store identity" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const compat = @import("../io/compat.zig");
    var compute = @import("../ops/cuda/cuda_compute.zig").CudaCompute.init(a) catch |err| return @import("../ops/cuda/testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.capability_profile = .gemma4;
    compute.gemma4.e4b_sm89_qualified = true;
    compute.gemma4.projector_cache_enabled = true;
    const cb = compute.computeBackend();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/projector.gguf", .{tmp.sub_path});
    defer a.free(path);
    try writeVideoTestProjector(a, path, false, 2);
    const absolute = try compat.cwd().realPathFileAlloc(compat.io(), path, a);
    defer a.free(absolute);
    const first = try ProjectorStore.open(a, absolute);
    defer first.close();
    const second = try ProjectorStore.open(a, absolute);
    defer second.close();
    try std.testing.expect(first.cache_identity != second.cache_identity);
    for (0..2) |iteration| {
        const uploads_before = compute.stats.h2d_bytes;
        var request = ProjectorWeights.init(&cb, a, first.gguf, first);
        defer request.deinit();
        const weight = try request.linearCt("v.blk.0.ffn_down.weight", 32, 16);
        defer cb.free(weight);
        const transposed = try request.linearCt("v.blk.0.ffn_down.weight", 16, 32);
        defer cb.free(transposed);
        const actual = try cb.toFloat32(weight, a);
        defer a.free(actual);
        const actual_t = try cb.toFloat32(transposed, a);
        defer a.free(actual_t);
        for (0..16) |r| for (0..32) |c| try std.testing.expectEqual(actual[r * 32 + c], actual_t[c * 16 + r]);
        try std.testing.expectEqual(@as(usize, 2), compute.gemma4.projector_weight_count);
        if (iteration == 1) try std.testing.expectEqual(uploads_before, compute.stats.h2d_bytes);
    }
    var other = ProjectorWeights.init(&cb, a, second.gguf, second);
    defer other.deinit();
    const weight = try other.linearCt("v.blk.0.ffn_down.weight", 32, 16);
    defer cb.free(weight);
    try std.testing.expectEqual(@as(usize, 3), compute.gemma4.projector_weight_count);
}

test "Gemma4 CUDA fused audio frontend preserves FFT oracle and masked mel rows" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    const name = "ANTFLY_INFERENCE_CUDA_GEMMA4_AUDIO_LOGMEL_FUSED";
    const setting = try AudioTestEnv.set(name, "1");
    defer setting.deinit();
    var compute = cuda.CudaCompute.init(a) catch |err| return @import("../ops/cuda/testing/device.zig").unavailable(err);
    defer compute.deinit();
    try compute.configureGemma4Dense(true, true);
    const cb = compute.computeBackend();
    try std.testing.expect(cb.supportsAudioLogMel());
    try checkGemma4AudioFeaturesResidency(cb, cb);
    try std.testing.expect(compute.embedding_gemma2.module != null);
    try std.testing.expect(compute.embedding_gemma2.module.?.stats_.audio_frontend_fused_launches > 0);
    const rollback = try AudioTestEnv.set(name, "0");
    defer rollback.deinit();
    try std.testing.expect(!cb.supportsAudioLogMel());
}

test "Gemma4 CUDA audio prompt admission follows loaded frontend geometry" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const samples = @as([6400]f32, @splat(0.125));
    const bytes = try audio.wav.encodeInterleaved(a, &samples, 1, .{ .audio_format = 3, .sample_rate = 16000, .bits_per_sample = 32 });
    defer a.free(bytes);
    var cfg = AudioConfig{ .text_hidden = 4, .audio_hidden = 4, .output_hidden = 4, .intermediate_size = 8, .block_count = 1, .head_count = 1, .mel_bins = 128, .layer_norm_eps = 1e-5 };
    const encoded = [_]AudioInput{.{ .encoded = bytes }};
    const pcm = [_]AudioInput{.{ .pcm = .{ .samples = &samples, .sample_rate = 16000 } }};
    try std.testing.expectEqual(@as(usize, 14), try audioPromptTokenAllowanceForConfig(std.testing.allocator, cfg, &encoded));
    try std.testing.expectEqual(@as(usize, 14), try audioPromptTokenAllowanceForConfig(std.testing.allocator, cfg, &pcm));
    cfg.max_audio_samples = 3200;
    try std.testing.expectEqual(@as(usize, 9), try audioPromptTokenAllowanceForConfig(std.testing.allocator, cfg, &encoded));
    cfg.direct_unified = true;
    cfg.raw_samples_per_token = 320;
    cfg.max_direct_audio_tokens = 100;
    try std.testing.expectEqual(@as(usize, 24), try audioPromptTokenAllowanceForConfig(std.testing.allocator, cfg, &encoded));
    const combined = [_]AudioInput{ encoded[0], pcm[0] };
    try std.testing.expectEqual(@as(usize, 48), try audioPromptTokenAllowanceForConfig(std.testing.allocator, cfg, &combined));
    cfg.max_direct_audio_tokens = 12;
    try std.testing.expectEqual(@as(usize, 16), try audioPromptTokenAllowanceForConfig(std.testing.allocator, cfg, &pcm));
    try std.testing.expectError(error.UnsupportedAudioFormat, audioPromptTokenAllowanceForConfig(std.testing.allocator, cfg, &.{.{ .pcm = .{ .samples = &samples, .sample_rate = 0 } }}));
}

const built_architectures = @import("built.zig");

// The tower on the shared vision encoder block.

const vision_encoder = @import("vision_encoder_ops.zig");
const plan_mod = @import("../plan/root.zig");

/// A layer projection's clamp bounds: the store's cached scalar bounds, or
/// the projector file's when the store has no owner.
fn towerClampSpec(store: *ProjectorWeights, prefix: []const u8) !ClampSpec {
    if (store.owner) |owner| return (try owner.clampSpec(prefix)) orelse .{};
    const gguf = store.gguf orelse return .{};
    return (try loadScalarClampSpec(store.allocator, gguf, prefix)) orelse error.UnsupportedClampBounds;
}

fn towerProjection(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, layer: usize, part: []const u8, in_dim: usize, out_dim: usize) !vision_encoder.ClippedLinear {
    var prefix_buf: [96]u8 = undefined;
    const prefix = try std.fmt.bufPrint(&prefix_buf, "v.blk.{d}.{s}", .{ layer, part });
    var name_buf: [112]u8 = undefined;
    const weight = try projectorLinearWeightCt(cb, allocator, store, try std.fmt.bufPrint(&name_buf, "{s}.weight", .{prefix}), in_dim, out_dim);
    const spec = try towerClampSpec(store, prefix);
    return .{ .weight = weight, .input_min = spec.input_min, .input_max = spec.input_max, .output_min = spec.output_min, .output_max = spec.output_max };
}

fn towerNorm(store: *ProjectorWeights, layer: usize, part: []const u8) !CT {
    var name: [96]u8 = undefined;
    return store.cachedWeightCt(try std.fmt.bufPrint(&name, "v.blk.{d}.{s}.weight", .{ layer, part }));
}

/// `[dim]` ones, the weight of a unit RMS norm; the caller frees it.
fn unitNormWeight(cb: *const ComputeBackend, allocator: std.mem.Allocator, dim: usize) !CT {
    var key_buf: [96]u8 = undefined;
    const key = try std.fmt.bufPrint(&key_buf, "audio_tower.prepared.vision.ones.v1.{d}", .{dim});
    return (try cb.modelConstant(key, null)) orelse create: {
        const ones = try allocator.alloc(f32, dim);
        defer allocator.free(ones);
        @memset(ones, 1.0);
        const tensor = try deviceResidentFromFloat32(cb, ones, &.{@intCast(dim)});
        break :create try publishAudioConstant(cb, key, tensor, true);
    };
}

/// The Gemma 4 tower's weights as the shared block's RMS sandwich layers,
/// loaded on the store's backend: every layer up front for a plan, or one
/// at a time (`layers` empty) where each layer's converted weights are a
/// request-owned copy (native), which `ProjectorWeights` releases after it.
const SandwichTowerWeights = struct {
    layers: []vision_encoder.SandwichLayer,
    unit_norm: CT,
    projection: CT,

    fn layer(store: *ProjectorWeights, allocator: std.mem.Allocator, cfg: Config, unit_norm: CT, index: usize) !vision_encoder.SandwichLayer {
        const cb = store.cb;
        const w = cfg.vision_hidden;
        const inner = cfg.intermediate_size;
        return .{
            .attention_norm = try towerNorm(store, index, "ln1"),
            .q = try towerProjection(cb, allocator, store, index, "attn_q", w, w),
            .q_norm = try towerNorm(store, index, "attn_q_norm"),
            .k = try towerProjection(cb, allocator, store, index, "attn_k", w, w),
            .k_norm = try towerNorm(store, index, "attn_k_norm"),
            .v = try towerProjection(cb, allocator, store, index, "attn_v", w, w),
            .v_norm = unit_norm,
            .out = try towerProjection(cb, allocator, store, index, "attn_out", w, w),
            .attention_post_norm = try towerNorm(store, index, "attn_post_norm"),
            .mlp_norm = try towerNorm(store, index, "ln2"),
            .gate = try towerProjection(cb, allocator, store, index, "ffn_gate", w, inner),
            .up = try towerProjection(cb, allocator, store, index, "ffn_up", w, inner),
            .down = try towerProjection(cb, allocator, store, index, "ffn_down", inner, w),
            .mlp_post_norm = try towerNorm(store, index, "ffn_post_norm"),
        };
    }

    fn load(store: *ProjectorWeights, allocator: std.mem.Allocator, cfg: Config, all_layers: bool) !SandwichTowerWeights {
        const cb = store.cb;
        // A CUDA store keeps the head norm's ones beside its weights (the
        // key `unitNormWeight` uses is EmbeddingGemma 2's), so a replayed
        // tower reads it as a model constant.
        const unit_norm = unit: {
            var key_buf: [256]u8 = undefined;
            const dim = cfg.vision_hidden / cfg.head_count;
            const key = store.cudaWeightKey(&key_buf, "ones", "v.head_unit_norm") orelse break :unit try unitNormWeight(cb, allocator, dim);
            if (try cb.modelConstant(key, null)) |hit| break :unit hit;
            const ones = try allocator.alloc(f32, dim);
            defer allocator.free(ones);
            @memset(ones, 1.0);
            break :unit try store.publishCudaWeight(key, try deviceResidentFromFloat32(cb, ones, &.{@intCast(dim)}));
        };
        errdefer cb.free(unit_norm);
        const layers = try allocator.alloc(vision_encoder.SandwichLayer, if (all_layers) cfg.block_count else 0);
        errdefer allocator.free(layers);
        for (layers, 0..) |*l, index| {
            try cb.checkExecutionControl();
            l.* = try layer(store, allocator, cfg, unit_norm, index);
        }
        const projection = if (all_layers) try projectorLinearWeightCt(cb, allocator, store, "mm.input_projection.weight", cfg.vision_hidden, cfg.text_hidden) else undefined;
        return .{ .layers = layers, .unit_norm = unit_norm, .projection = projection };
    }

    fn deinit(self: *SandwichTowerWeights, cb: *const ComputeBackend, allocator: std.mem.Allocator) void {
        allocator.free(self.layers);
        cb.free(self.unit_norm);
    }
};

const SandwichTowerInput = struct {
    positioned: CT,
    geometry: Geometry,
    batch: usize,
    /// What the planned tower's spatial pool reads besides its rows; null
    /// for the source path (`prepareSpatialProjector`).
    pool: ?*const TowerPool = null,
};

/// The planned tower's spatial pool inputs, made on the store's backend
/// before the forward: each merge tap's source rows as a device index
/// table and the standardization bias and scale. On CUDA they are model
/// constants (one per geometry), so a replayed tower reads them as it reads
/// its weights; the forward itself then makes no upload and asks no shape.
const TowerPool = struct {
    indices: []CT,
    bias: ?CT = null,
    scale: ?CT = null,
    /// `[vision_hidden]` ones, the weight of the unit RMS norm before the
    /// input projection (`rmsNormNoScaleCt` makes it under a key only
    /// EmbeddingGemma 2's backends keep).
    ones: ?CT = null,

    fn load(store: *ProjectorWeights, allocator: std.mem.Allocator, cfg: Config, geometry: Geometry, batch: usize) !TowerPool {
        const cb = store.cb;
        const merge = cfg.spatial_merge_size;
        const tokens = geometry.tokenCount();
        // Metal's fused pool takes every F32 tower; CUDA's declines it
        // (`spatialPoolPrepareOp` pools F32 for EmbeddingGemma 2 only), so
        // only there are the taps gathered.
        const gathered = cb.kind() == .cuda;
        const indices = try allocator.alloc(CT, if (gathered) merge * merge else 0);
        var made: usize = 0;
        errdefer {
            for (indices[0..made]) |tensor| cb.free(tensor);
            allocator.free(indices);
        }
        const rows = try allocator.alloc(f32, batch * tokens);
        defer allocator.free(rows);
        if (gathered) for (0..merge) |dy| for (0..merge) |dx| {
            // As `averagePoolSpatialBatchTensor` takes them, tap by tap.
            for (0..batch) |b| for (0..geometry.pooled_y) |py| for (0..geometry.pooled_x) |px| {
                rows[b * tokens + py * geometry.pooled_x + px] = @floatFromInt(b * geometry.grid_x * geometry.grid_y + (py * merge + dy) * geometry.grid_x + px * merge + dx);
            };
            var layout: [96]u8 = undefined;
            var key_buf: [256]u8 = undefined;
            const key = store.cudaWeightKey(&key_buf, try std.fmt.bufPrint(&layout, "pool-index:{d}:{d}:{d}:{d}:{d}:{d}", .{ geometry.grid_x, geometry.grid_y, geometry.pooled_x, geometry.pooled_y, batch, dy * merge + dx }), "v.pool");
            const hit = if (key) |name| try cb.modelConstant(name, null) else null;
            indices[made] = hit orelse try store.publishCudaWeight(key, try deviceResidentFromFloat32(cb, rows, &.{@intCast(rows.len)}));
            made += 1;
        };
        var pool: TowerPool = .{ .indices = indices };
        errdefer pool.deinit(cb, allocator);
        {
            const ones = try allocator.alloc(f32, cfg.vision_hidden);
            defer allocator.free(ones);
            @memset(ones, 1.0);
            pool.ones = try standardizationConstant(store, "v.unit_norm_ones", ones);
        }
        if (store.gguf) |gguf| {
            var bias = try loadOptionalTensorF32(gguf, "v.std_bias");
            defer if (bias) |*value| value.deinit();
            var scale = try loadOptionalTensorF32(gguf, "v.std_scale");
            defer if (scale) |*value| value.deinit();
            if (bias != null or scale != null) {
                if (bias == null or scale == null or bias.?.data.len != cfg.vision_hidden or scale.?.data.len != cfg.vision_hidden) return error.InvalidStandardizationTensorShape;
                pool.bias = try standardizationConstant(store, "v.std_bias", bias.?.data);
                pool.scale = try standardizationConstant(store, "v.std_scale", scale.?.data);
            }
        }
        return pool;
    }

    fn standardizationConstant(store: *ProjectorWeights, name: []const u8, values: []const f32) !CT {
        var key_buf: [256]u8 = undefined;
        const key = store.cudaWeightKey(&key_buf, "standardize", name);
        if (key) |constant_key| if (try store.cb.modelConstant(constant_key, null)) |hit| return hit;
        return store.publishCudaWeight(key, try deviceResidentFromFloat32(store.cb, values, &.{@intCast(values.len)}));
    }

    /// The tensors a replayed tower reads from the pool.
    fn appendTensors(self: *const TowerPool, allocator: std.mem.Allocator, list: *std.ArrayList(CT)) !void {
        try list.appendSlice(allocator, self.indices);
        if (self.bias) |tensor| try list.append(allocator, tensor);
        if (self.scale) |tensor| try list.append(allocator, tensor);
        if (self.ones) |tensor| try list.append(allocator, tensor);
    }

    fn deinit(self: *TowerPool, cb: *const ComputeBackend, allocator: std.mem.Allocator) void {
        for (self.indices) |tensor| cb.free(tensor);
        allocator.free(self.indices);
        if (self.bias) |tensor| cb.free(tensor);
        if (self.scale) |tensor| cb.free(tensor);
        if (self.ones) |tensor| cb.free(tensor);
        self.* = undefined;
    }
};

/// `prepareSpatialProjector` for the planned tower: the backend's fused
/// pool where it takes the rows, otherwise the same merge-tap sum, scale
/// and standardization as `averagePoolSpatialBatchTensor` and
/// `standardizeSpatialTensor`, with each tap gathered through its device
/// index table (the same copy `takeRows` makes from host indices, which a
/// CUDA graph cannot record).
fn towerSpatialPool(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, input: CT, cfg: Config, geometry: Geometry, batch: usize, pool: *const TowerPool) !CT {
    if (cb.vtable.spatialPoolPrepare != null) {
        if (try cb.spatialPoolPrepare(input, pool.bias, pool.scale, .{ .batch = @intCast(batch), .grid_x = @intCast(geometry.grid_x), .grid_y = @intCast(geometry.grid_y), .merge = @intCast(cfg.spatial_merge_size), .dim = @intCast(cfg.vision_hidden), .publication = .full_f32, .physical_rows = 0, .batched_source_gemm = false })) |result| return result;
    }
    if (pool.indices.len == 0) return prepareSpatialProjector(cb, allocator, store, input, cfg, geometry, batch, false, null);
    const source_rows = batch * geometry.grid_x * geometry.grid_y;
    const source_shape = [_]i64{ @intCast(source_rows), @intCast(cfg.vision_hidden) };
    const source = try cb.primReshape(input, &source_shape);
    defer cb.free(source);
    var sum: ?CT = null;
    defer if (sum) |tensor| cb.free(tensor);
    for (pool.indices) |indices| {
        const rows = try cb.primGather(source, indices, 0, &source_shape);
        if (sum) |previous| {
            defer cb.free(rows);
            const next = try cb.add(previous, rows);
            cb.free(previous);
            sum = next;
        } else sum = rows;
    }
    const scale = @sqrt(@as(f32, @floatFromInt(cfg.vision_hidden))) / @as(f32, @floatFromInt(cfg.spatial_merge_size * cfg.spatial_merge_size));
    const pooled = (try cb.multiplyScalar(sum orelse return error.InvalidPatchEmbeddingShape, scale)) orelse return error.UnsupportedResidentGemma4Vision;
    defer cb.free(pooled);
    const target = [_]i64{ @intCast(batch * geometry.tokenCount()), @intCast(cfg.vision_hidden) };
    const bias = pool.bias orelse return cb.primReshape(pooled, &target);
    const bias_rows = try cb.primBroadcastInDim(bias, &target, &.{1}, &.{@intCast(cfg.vision_hidden)});
    defer cb.free(bias_rows);
    const scale_rows = try cb.primBroadcastInDim(pool.scale.?, &target, &.{1}, &.{@intCast(cfg.vision_hidden)});
    defer cb.free(scale_rows);
    const centered = try cb.primSubtract(pooled, bias_rows);
    defer cb.free(centered);
    return cb.multiply(centered, scale_rows);
}

/// The tower from positioned rows to projected tokens on the shared block:
/// its RMS sandwich layers, then the spatial pool, standardization, unit
/// norm and input projection. The caller keeps `input.positioned`.
fn sandwichTowerForward(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, weights: *const SandwichTowerWeights, cfg: Config, input: SandwichTowerInput) !CT {
    const geometry = input.geometry;
    const batch = input.batch;
    const rows = batch * geometry.grid_x * geometry.grid_y;
    const e: vision_encoder.Encoder = .{
        .cb = cb,
        .allocator = allocator,
        .config = .{
            .width = @intCast(cfg.vision_hidden),
            .heads = @intCast(cfg.head_count),
            .head_dim = @intCast(cfg.vision_hidden / cfg.head_count),
            .inner = @intCast(cfg.intermediate_size),
            .epsilon = cfg.layer_norm_eps,
            .precision = .f32,
            .rope_theta = cfg.rope_theta,
            .attention = if (cb.kind() == .cuda and cfg.video_batch_after_first) .video_batch else .reduced,
        },
        .shape = .{ .rows = @intCast(rows), .grid_x = @intCast(geometry.grid_x), .grid_y = @intCast(geometry.grid_y), .images = @intCast(batch) },
    };
    const encoded = if (weights.layers.len != 0) try e.sandwichLayers(input.positioned, weights.layers) else encoded: {
        var h = input.positioned;
        errdefer if (h != input.positioned) cb.free(h);
        for (0..cfg.block_count) |index| {
            try cb.checkExecutionControl();
            const l = try SandwichTowerWeights.layer(store, allocator, cfg, weights.unit_norm, index);
            const next = try e.sandwichLayer(h, &l);
            if (h != input.positioned) cb.free(h);
            h = next;
            store.releaseCompletedNativeLayer();
        }
        break :encoded h;
    };
    const standardized = blk: {
        defer if (encoded != input.positioned) cb.free(encoded);
        if (input.pool) |pool| break :blk try towerSpatialPool(cb, allocator, store, encoded, cfg, geometry, batch, pool);
        break :blk try prepareSpatialProjector(cb, allocator, store, encoded, cfg, geometry, batch, false, null);
    };
    defer cb.free(standardized);
    const tokens = batch * geometry.tokenCount();
    const normed = if (input.pool) |pool|
        try cb.rmsNorm(standardized, pool.ones.?, cfg.vision_hidden, cfg.layer_norm_eps)
    else
        try rmsNormNoScaleCt(cb, allocator, standardized, tokens, cfg.vision_hidden, cfg.layer_norm_eps);
    defer cb.free(normed);
    const projection = if (weights.layers.len != 0) weights.projection else try projectorLinearWeightCt(cb, allocator, store, "mm.input_projection.weight", cfg.vision_hidden, cfg.text_hidden);
    return cb.linearNoBias(normed, projection, tokens, cfg.vision_hidden, cfg.text_hidden);
}

/// The process-wide tower and audio plan caches' heap: a plan allocates a
/// handle and a node record per entry, which the page allocator made a
/// system call each.
fn planAllocator() std.mem.Allocator {
    return if (@import("builtin").single_threaded) std.heap.page_allocator else std.heap.smp_allocator;
}

/// Plans of the sandwich tower, one per image shape, kept between requests.
var sandwich_tower_plans: ?plan_mod.Cache = null;
var sandwich_tower_plans_lock: std.atomic.Mutex = .unlocked;

fn sandwichTowerPlans() *plan_mod.Cache {
    platform.sync.lockYielding(&sandwich_tower_plans_lock);
    defer sandwich_tower_plans_lock.unlock();
    if (sandwich_tower_plans == null) sandwich_tower_plans = .init(planAllocator(), .fromEnv());
    return &sandwich_tower_plans.?;
}

/// The Gemma 4 GGUF tower through a plan over `cb`: positioned rows in
/// (consumed), projected tokens `[batch * tokens, text_hidden]` out.
fn encodeSandwichTower(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: Config, positioned: CT, geometry: Geometry, batch: usize) !ResidentImage {
    defer cb.free(positioned);
    // Native runs the ops eagerly, one layer's converted weights at a time:
    // planned it was 2.0 against 1.9 s for a 280-token E2B image on an M4 Max
    // CPU, the same tokens (plan-execution.md, "Gemma 4 E2B and E4B on
    // native plans").
    const planned = plan_mod.requested() and cb.kind() != .native;
    var weights = try SandwichTowerWeights.load(store, allocator, cfg, planned);
    defer weights.deinit(cb, allocator);
    var pool: ?TowerPool = if (planned) try TowerPool.load(store, allocator, cfg, geometry, batch) else null;
    defer if (pool) |*value| value.deinit(cb, allocator);
    const input: SandwichTowerInput = .{ .positioned = positioned, .geometry = geometry, .batch = batch, .pool = if (pool) |*value| value else null };
    const Forward = struct {
        store: *ProjectorWeights,
        weights: *const SandwichTowerWeights,
        allocator: std.mem.Allocator,
        cfg: Config,
        input: SandwichTowerInput,

        pub fn run(f: @This(), backend: *ops.ComputeBackend) !CT {
            return sandwichTowerForward(backend, f.allocator, f.store, f.weights, f.cfg, f.input);
        }
    };
    const forward = Forward{ .store = store, .weights = &weights, .allocator = allocator, .cfg = cfg, .input = input };
    var options = plan_mod.optionsFor(cb);
    options.adopt_foreign = true;
    // The positioned rows and the request's weight handles are new tensors
    // each request: named by first use, one recording guides them all.
    options.foreign_by_order = true;
    // Backend rewrites (Metal's norm and residual fusions) bought nothing for
    // the tower and changed its bits: E2B 280 tokens 153.4 ms with and
    // without them on an M4 Max.
    options.rewrites = &.{};
    var hasher = std.hash.Wyhash.init(0x67347674);
    hasher.update(std.mem.asBytes(&[_]usize{ cfg.vision_hidden, cfg.intermediate_size, cfg.block_count, cfg.head_count, cfg.text_hidden, geometry.grid_x, geometry.grid_y, geometry.pooled_x, geometry.pooled_y, batch, @intFromBool(cfg.video_batch_after_first), @backingInt(cb.kind()) }));
    // A replayed tower reads the request's positioned rows and the model's
    // weights (model constants) and nothing else per request; the key
    // holds every host value its calls take.
    var replay_inputs: std.ArrayList(CT) = .empty;
    defer replay_inputs.deinit(allocator);
    try replay_inputs.append(allocator, positioned);
    if (pool) |*value| try value.appendTensors(allocator, &replay_inputs);
    const replay: plan_mod.Replay = .{ .inputs = replay_inputs.items, .host = 0 };
    const projected = if (planned)
        (try plan_mod.runDetachedReplayable(cb.*, sandwichTowerPlans(), hasher.final(), options, Forward, forward, replay)) orelse try sandwichTowerForward(cb, allocator, store, &weights, cfg, input)
    else
        try sandwichTowerForward(cb, allocator, store, &weights, cfg, input);
    return .{ .embeddings = projected, .tokens = geometry.tokenCount() };
}

/// Whether this request's tower runs on the shared block.
fn sandwichTowerSelected(store: *const ProjectorWeights, cfg: Config) bool {
    const owner = store.owner orelse return false;
    if (!(owner.sandwich_tower orelse sandwichTowerDefault(store.cb.kind()))) return false;
    return store.gguf != null and !store.huggingface and !store.diffusionSource() and !store.metalDiffusionSource() and
        !cfg.embedding_gemma2_f32_attention and !cfg.require_prepared_vision and !cfg.direct_unified;
}

/// Whether a backend runs the Gemma 4 audio encoder planned by default:
/// every backend. On CUDA the planned forward replays its recorded frame
/// without running its calls (`plan.runDetachedReplayable`) and is no
/// slower than the eager layers or the opt-in captured route (GB10,
/// identical rows; see plan-execution.md, "Forward replay"). Metal is at
/// parity planned (15.4 against 15.6 ms).
fn plannedAudioDefault(kind: ops.BackendKind) bool {
    _ = kind;
    return true;
}

test "the Gemma 4 audio encoder is planned by default on every backend" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(plannedAudioDefault(.metal));
    try std.testing.expect(plannedAudioDefault(.native));
    try std.testing.expect(plannedAudioDefault(.cuda));
    // A store takes the backend's default unless a caller chose an arm.
    try std.testing.expect(@FieldType(ProjectorStore, "planned_audio") == ?bool);
}

/// Whether a backend runs the Gemma 4 GGUF vision tower planned by default.
/// CUDA keeps the source tower for now: the planned tower replays its frame
/// and is faster at 280 tokens (E2B 80.6 against 83.7 ms on a GB10, the same
/// rows), but 1-4% slower at 1,120 tokens, where its device time inside the
/// frame is longer (see plan-execution.md, "Forward replay"). Metal and
/// native are at parity or faster planned.
fn sandwichTowerDefault(kind: ops.BackendKind) bool {
    return kind != .cuda;
}

test "the Gemma 4 vision tower is planned by default on Metal and native, the source tower on CUDA" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(sandwichTowerDefault(.metal));
    try std.testing.expect(sandwichTowerDefault(.native));
    try std.testing.expect(!sandwichTowerDefault(.cuda));
    // A store takes the backend's default unless a caller chose an arm.
    try std.testing.expect(@FieldType(ProjectorStore, "sandwich_tower") == ?bool);
}

/// Plans of the audio encoder's layers, one per clip length.
var audio_layer_plans: ?plan_mod.Cache = null;
var audio_layer_plans_lock: std.atomic.Mutex = .unlocked;

fn audioLayerPlans() *plan_mod.Cache {
    platform.sync.lockYielding(&audio_layer_plans_lock);
    defer audio_layer_plans_lock.unlock();
    if (audio_layer_plans == null) audio_layer_plans = .init(planAllocator(), .fromEnv());
    return &audio_layer_plans.?;
}

/// The encoder's output projection: `a.pre_encode.out`, the unit RMS norm
/// and the input projection into the text width. The caller keeps `hidden`.
fn audioOutputProjection(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, hidden: CT, ones: CT, segments: []const usize, rows: usize, stage: bool) !CT {
    const normed = normalize: {
        const output = try audioSourceLinear(cb, allocator, store, cfg, hidden, "a.pre_encode.out", segments, rows, cfg.audio_hidden, cfg.output_hidden, .row_major, false, true);
        defer cb.free(output);
        if (@import("builtin").is_test and stage) try embeddingGemma2StageTensor(cb, allocator, "audio_output", output);
        break :normalize try audioSourceRms(cb, cfg, output, ones, rows, cfg.output_hidden, .contiguous, rows);
    };
    defer cb.free(normed);
    const projection_w = try projectorLinearWeightCt(cb, allocator, store, "mm.a.input_projection.weight", cfg.output_hidden, cfg.text_hidden);
    return if (cfg.source_scalar_storage == .bf16)
        (try cb.tryBf16SourceOperation(&.{ .linear = .{
            .input = normed,
            .weight = projection_w,
            .segments = segments,
            .rows = rows,
            .width = cfg.output_hidden,
            .columns = cfg.text_hidden,
        } })) orelse error.SourceArithmeticUnavailable
    else
        linearNoBiasRows(cb, normed, projection_w, rows, cfg.output_hidden, cfg.text_hidden, if (usesPartitionedF32Audio(cb, store, cfg)) segments else &.{});
}

/// The audio encoder's layers (`runAudioLayers`) and output projection
/// through a plan over `cb`. The caller keeps `hidden`.
fn plannedAudioEncoder(cb: *const ComputeBackend, allocator: std.mem.Allocator, store: *ProjectorWeights, cfg: AudioConfig, hidden: CT, inputs: *AudioLayerInputs, segments: []const usize, rows: usize) !CT {
    const Forward = struct {
        store: *ProjectorWeights,
        allocator: std.mem.Allocator,
        cfg: AudioConfig,
        hidden: CT,
        inputs: *AudioLayerInputs,
        segments: []const usize,
        rows: usize,

        pub fn run(f: @This(), backend: *const ops.ComputeBackend) !CT {
            const layers = try runAudioLayers(backend, f.allocator, f.store, f.cfg, f.hidden, f.inputs, 0, f.cfg.block_count);
            defer backend.free(layers);
            return audioOutputProjection(backend, f.allocator, f.store, f.cfg, layers, f.inputs.ones, f.segments, f.rows, false);
        }
    };
    const forward = Forward{ .store = store, .allocator = allocator, .cfg = cfg, .hidden = hidden, .inputs = inputs, .segments = segments, .rows = rows };
    if (!plan_mod.requested()) return forward.run(cb);
    var options = plan_mod.optionsFor(cb);
    options.adopt_foreign = true;
    // Its rows and the request's weight handles are new tensors each
    // request: named by first use, one recording guides every request.
    options.foreign_by_order = true;
    // As for the vision tower: the backend's norm and residual fusions
    // change the encoder's bits.
    options.rewrites = &.{};
    var hasher = std.hash.Wyhash.init(0x67346175);
    hasher.update(std.mem.asBytes(&[_]usize{ cfg.audio_hidden, cfg.intermediate_size, cfg.block_count, cfg.head_count, cfg.output_hidden, cfg.text_hidden, inputs.valid_mask.len, segments.len, @backingInt(cb.kind()) }));
    // A replayed forward reads the request's rows and masks (and the
    // inputs' tables, model constants or not) and nothing else per
    // request; the host values its calls take are the mask and the spans.
    var replay_inputs: std.ArrayList(CT) = .empty;
    defer replay_inputs.deinit(allocator);
    try replay_inputs.appendSlice(allocator, &.{ hidden, inputs.valid_ct, inputs.rel_in, inputs.ones });
    if (inputs.segment_starts) |tensor| try replay_inputs.append(allocator, tensor);
    if (inputs.segment_valid) |tensor| try replay_inputs.append(allocator, tensor);
    try replay_inputs.appendSlice(allocator, inputs.scales);
    try replay_inputs.appendSlice(allocator, inputs.relative_keys);
    var host = std.hash.Wyhash.init(0x67346168);
    host.update(std.mem.sliceAsBytes(inputs.valid_mask));
    host.update(std.mem.sliceAsBytes(segments));
    host.update(std.mem.sliceAsBytes(inputs.segments));
    host.update(std.mem.asBytes(&[_]usize{ rows, inputs.relative_key_start, @intFromBool(inputs.segment_starts != null), @intFromBool(inputs.segment_valid != null), inputs.relative_keys.len }));
    const replay: plan_mod.Replay = .{ .inputs = replay_inputs.items, .host = host.final() };
    return (try plan_mod.runDetachedReplayable(cb.*, audioLayerPlans(), hasher.final(), options, Forward, forward, replay)) orelse forward.run(cb);
}
