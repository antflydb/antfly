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

//! Resident block-diffusion decoder. Routed experts borrow the open GGUF for the session lifetime.
const std = @import("std");
const backends = @import("../backends/backends.zig");
const Manifest = @import("../models/manifest.zig").ModelManifest;
const stores = @import("../models/tensor_store.zig");
const diffusion = @import("../pipelines/block_diffusion.zig");
const Scheduler = @import("../runtime/embedding_scheduler.zig").Scheduler;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const arithmetic = @import("diffusion_gemma_arithmetic.zig");

pub const max_active_requests = 1;

const media = @import("../pipelines/diffusion_media.zig");
const projector_mod = @import("gemma4_projector.zig");
const multimodal = @import("gemma4_multimodal.zig");
const video_pipeline = @import("../pipelines/gemma4_video.zig");

const MediaRequest = struct {
    images: std.ArrayList([]const u8) = .empty,
    rows: std.ArrayList(usize) = .empty,
    geometries: std.ArrayList(projector_mod.Geometry) = .empty,
    video: ?[]const u8 = null,
    allowance: usize = 0,
    /// Host and device bytes the media need while they are decoded and projected.
    host: usize = 0,
    workspace: usize = 0,
    /// Encoded media bytes, held for the whole request.
    retained: usize = 0,
    explicit_scratch_limit: usize = 0,

    fn deinit(self: *@This(), a: std.mem.Allocator) void {
        self.images.deinit(a);
        self.rows.deinit(a);
        self.geometries.deinit(a);
    }

    fn prepare(self: *@This(), a: std.mem.Allocator, messages: []const generation.Message, projector: ?*projector_mod.ProjectorStore, backend: media.ProjectionBackend, control: Control) !void {
        for (messages) |msg| {
            if (msg.hasAudio()) return error.UnsupportedDiffusionOption;
            const images = msg.image_bytes orelse &.{};
            if (msg.video_bytes) |bytes| {
                if (self.video != null) return error.VideoLimitExceeded;
                if (self.images.items.len != 0 or images.len != 0) return error.UnsupportedMixedVideoInput;
                const source = projector orelse return error.MissingProjector;
                self.video = bytes;
                self.retained +|= bytes.len;
                self.allowance = try video_pipeline.promptAllowance(a, bytes, control, null);
                const plan = try media.videoPlan(source, backend);
                self.workspace = plan.workspace;
                self.host = bytes.len +| plan.host;
                if (backend != .cuda) {
                    const reserved = try video_pipeline.reservationControlled(bytes, control);
                    self.host +|= reserved.host_bytes;
                    self.workspace +|= reserved.surface_bytes;
                }
            }
            for (images) |bytes| {
                try control.check();
                if (self.video != null) return error.UnsupportedMixedVideoInput;
                const plan = try media.imagePlan(projector orelse return error.MissingProjector, bytes, backend);
                try self.images.append(a, bytes);
                self.retained +|= bytes.len;
                try self.rows.append(a, plan.tokens);
                try self.geometries.append(a, plan.geometry);
                if (backend == .cuda) {
                    self.host +|= plan.host;
                    self.workspace +|= plan.workspace;
                } else self.host +|= plan.pixels;
            }
        }
        // Metal charges the request's largest tower pass once, not a pass
        // per image (8 images asked 22.3 GB against the 7.25 GB cap).
        if (backend != .cuda and self.geometries.items.len != 0) {
            const pass = try media.imagesWorkspace(projector.?, self.geometries.items, backend);
            self.host +|= pass.host;
            self.workspace +|= pass.device;
        }
    }
};

test "DiffusionGemma CUDA session bounds the waste of a reused temporary while its vision tower runs" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const env = @import("antfly_platform").env;
    if (env.getenv("ANTFLY_INFERENCE_CUDA_TEMP_FIT_SLACK_KB") != null or env.getenv("ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB") != null) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    var compute = cuda.CudaCompute.testing.init(std.testing.allocator) catch return error.SkipZigTest;
    defer compute.deinit();
    const ordinary = cuda.cudaTempCacheBudgetBytes(&compute);
    // The ordinary policy lets any request take any larger idle buffer.
    try std.testing.expect(compute.runtime_policy.tempFits(406425600, 11197440));
    const Temporaries = Runtime(.cuda).MediaTemporaries;
    const text_only = Temporaries.widen(&compute, false);
    try std.testing.expect(!text_only.cache and !text_only.fit);
    var temporaries = Temporaries.widen(&compute, true);
    // A 10.7 MiB activation no longer takes the 388 MiB score plane or the
    // 205 MiB score arena; a request still reuses a buffer of its own size.
    try std.testing.expect(!compute.runtime_policy.tempFits(406425600, 11197440));
    try std.testing.expect(!compute.runtime_policy.tempFits(214824960, 41834880));
    try std.testing.expect(compute.runtime_policy.tempFits(406425600, 406425600));
    try std.testing.expect(compute.runtime_policy.tempFits(11612160, 11197440));
    try std.testing.expectEqual(@as(usize, 3072) << 20, cuda.cudaTempCacheBudgetBytes(&compute));
    var plane = try cuda.allocDeviceBuffer(&compute, 1536 << 20);
    cuda.releaseDeviceBuffer(&compute, &plane);
    try std.testing.expect(compute.temp_buffers.bytes >= 1536 << 20);
    temporaries.restore(&compute);
    // Prefill and refinement get the ordinary policy and budget back, and the
    // plane the ordinary budget cannot hold is freed.
    try std.testing.expect(compute.runtime_policy.tempFits(406425600, 11197440));
    try std.testing.expectEqual(ordinary, cuda.cudaTempCacheBudgetBytes(&compute));
    try std.testing.expect(compute.temp_buffers.bytes <= ordinary);
}

test "DiffusionGemma resident video checks image attachments before projector admission" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const a = std.testing.allocator;
    var request = MediaRequest{};
    defer request.deinit(a);
    const video: generation.Message = .{ .role = "user", .content = "Name the colors.", .video_bytes = "clip" };
    for ([_]media.ProjectionBackend{ .metal, .metal_mps, .cuda }) |kind| {
        // A video reaches projector lookup even though its frames are visual.
        try std.testing.expectError(error.MissingProjector, request.prepare(a, &.{video}, null, kind, .{}));
        var mixed = video;
        mixed.image_bytes = &.{"image"};
        try std.testing.expectError(error.UnsupportedMixedVideoInput, request.prepare(a, &.{mixed}, null, kind, .{}));
        request.video = "earlier clip";
        try std.testing.expectError(error.VideoLimitExceeded, request.prepare(a, &.{video}, null, kind, .{}));
        try std.testing.expectError(error.UnsupportedMixedVideoInput, request.prepare(a, &.{.{ .role = "user", .content = "", .image_bytes = &.{"image"} }}, null, kind, .{}));
        request.video = null;
    }
}

/// The soft tokens an image may take: `ANTFLY_DIFFUSIONGEMMA_MAX_IMAGE_TOKENS`,
/// else the checkpoint processor's `image_processor.max_soft_tokens`
/// (`processor_config.json` beside the GGUF, where Transformers and vLLM read
/// their default), else 280, that processor's default. Each must be one of
/// the processor's budgets (70, 140, 280, 560, 1,120). CUDA serves 280: its
/// source tower's padded planes and workspace are qualified at 280 only.
fn imageTokenBudget(a: std.mem.Allocator, gguf_path: []const u8, kind: backends.BackendType) !usize {
    const env = @import("antfly_platform").env;
    const requested: usize = if (env.getenv("ANTFLY_DIFFUSIONGEMMA_MAX_IMAGE_TOKENS")) |text|
        std.fmt.parseInt(usize, text, 10) catch return error.InvalidImageTokenBudget
    else
        try processorImageTokenBudget(a, std.fs.path.dirname(gguf_path) orelse ".") orelse projector_mod.default_max_image_tokens;
    if (!projector_mod.isImageTokenBudget(requested)) return error.InvalidImageTokenBudget;
    if (kind == .cuda and requested != projector_mod.default_max_image_tokens) {
        std.log.warn("DiffusionGemma CUDA serves {d}-token images; the {d}-token budget is qualified on Metal only", .{ projector_mod.default_max_image_tokens, requested });
        return projector_mod.default_max_image_tokens;
    }
    return requested;
}

fn processorImageTokenBudget(a: std.mem.Allocator, dir: []const u8) !?usize {
    const path = try std.fs.path.join(a, &.{ dir, "processor_config.json" });
    defer a.free(path);
    const bytes = @import("../util/c_file.zig").readFile(a, path) catch return null;
    defer a.free(bytes);
    return parseProcessorImageTokenBudget(a, bytes);
}

fn parseProcessorImageTokenBudget(a: std.mem.Allocator, bytes: []const u8) !?usize {
    const parsed = std.json.parseFromSlice(std.json.Value, a, bytes, .{}) catch return error.InvalidImageTokenBudget;
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidImageTokenBudget;
    const processor = parsed.value.object.get("image_processor") orelse return null;
    if (processor != .object) return error.InvalidImageTokenBudget;
    const tokens = processor.object.get("max_soft_tokens") orelse return null;
    if (tokens != .integer or tokens.integer <= 0) return error.InvalidImageTokenBudget;
    return @intCast(tokens.integer);
}

test "DiffusionGemma reads its image budget from the checkpoint processor" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?usize, 280), try parseProcessorImageTokenBudget(a,
        \\{"image_processor":{"max_soft_tokens":280,"patch_size":16},"video_processor":{"max_soft_tokens":70}}
    ));
    try std.testing.expectEqual(@as(?usize, 1120), try parseProcessorImageTokenBudget(a,
        \\{"image_processor":{"max_soft_tokens":1120}}
    ));
    try std.testing.expectEqual(@as(?usize, null), try parseProcessorImageTokenBudget(a, "{}"));
    try std.testing.expectError(error.InvalidImageTokenBudget, parseProcessorImageTokenBudget(a,
        \\{"image_processor":{"max_soft_tokens":"280"}}
    ));
    for (projector_mod.image_token_budgets) |tokens| try std.testing.expect(projector_mod.isImageTokenBudget(tokens));
    try std.testing.expect(!projector_mod.isImageTokenBudget(300));
}

/// The store directory the DiffusionGemma checkpoint tests read when the
/// environment names no file, so a gate host that holds the checkpoint runs
/// them instead of skipping.
const test_store_model = ".antfly/inference/models/google/diffusiongemma-26B-A4B-it-bf16-gguf";

/// `ANTFLY_DIFFUSIONGEMMA_VISION_GGUF`, else the store's projector (a GGUF
/// with `mmproj` in its name), else null.
pub fn testProjectorPath(a: std.mem.Allocator) !?[]u8 {
    const env = @import("antfly_platform").env;
    if (env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_GGUF")) |path| return try a.dupe(u8, path);
    const home = env.getenv("HOME") orelse return null;
    const dir_path = try std.fs.path.join(a, &.{ home, test_store_model });
    defer a.free(dir_path);
    var dir = std.Io.Dir.cwd().openDir(std.testing.io, dir_path, .{ .iterate = true }) catch return null;
    defer dir.close(std.testing.io);
    var it = dir.iterate();
    while (try it.next(std.testing.io)) |entry| {
        if (entry.kind != .file and entry.kind != .sym_link) continue;
        if (std.mem.endsWith(u8, entry.name, ".gguf") and std.mem.indexOf(u8, entry.name, "mmproj") != null)
            return try std.fs.path.join(a, &.{ dir_path, entry.name });
    }
    return null;
}

/// `ANTFLY_GEMMA4_VIDEO_TEST_CLIP`, else a committed four-second 256 x 256
/// H.264 clip at one frame a second showing 1, 2, 3, 4.
fn testClip(a: std.mem.Allocator) ![]u8 {
    const path = @import("antfly_platform").env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_CLIP") orelse
        return a.dupe(u8, @embedFile("../testdata/video/counting-1fps-4s.mp4"));
    return std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, a, .limited(16 * 1024 * 1024));
}

test "DiffusionGemma resident video checks the real projector and MP4 before inference" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const a = std.testing.allocator;
    const vision = (try testProjectorPath(a)) orelse return error.SkipZigTest;
    defer a.free(vision);
    const source = try projector_mod.ProjectorStore.openDiffusion(a, vision);
    defer source.close();
    source.gguf.tensorStore().preserveFileCacheOnDeinit();
    const bytes = try testClip(a);
    defer a.free(bytes);
    const ordinary = try media.videoPlan(source, .metal);
    const mps_plan = try media.videoPlan(source, .metal_mps);
    const staging = try projector_mod.diffusionMpsAttentionStaging(source, null);
    try std.testing.expectEqual(ordinary.workspace + staging.device, mps_plan.workspace);
    try std.testing.expectEqual(ordinary.host + staging.host, mps_plan.host);
    for ([_]media.ProjectionBackend{ .metal, .metal_mps, .cuda }) |kind| {
        var prepared = MediaRequest{};
        defer prepared.deinit(a);
        try prepared.prepare(a, &.{.{ .role = "user", .content = "Name the colors.", .video_bytes = bytes }}, source, kind, .{});
        try std.testing.expectEqualSlices(u8, bytes, prepared.video.?);
        try std.testing.expectEqual(@as(usize, 0), prepared.images.items.len);
        try std.testing.expect(prepared.allowance > 0 and prepared.workspace > 0 and prepared.host >= bytes.len);
    }
}

test "DiffusionGemma resident video checks the Metal projector weight lookup lifecycle" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var device = try Runtime(.metal).initDevice(a);
    defer device.deinit(a);
    try std.testing.expect(device.metal_hosted.weight_store.prefetch_initialized);
    // An absent resident entry must return so the projector can load its GGUF tensor.
    const cb = device.computeBackend();
    try std.testing.expectError(error.MissingWeight, cb.getWeight("v.blk.0.attn_q.weight"));
}

test "DiffusionGemma resident Metal projects the real video clip from its separate checkpoint" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const vision = (try testProjectorPath(a)) orelse return error.SkipZigTest;
    defer a.free(vision);
    var device = try Runtime(.metal).initDevice(a);
    defer device.deinit(a);
    const cb = device.computeBackend();
    const source = try projector_mod.ProjectorStore.openDiffusion(a, vision);
    defer source.close();
    source.gguf.tensorStore().preserveFileCacheOnDeinit();
    const bytes = try testClip(a);
    defer a.free(bytes);
    var clip = try video_pipeline.encode(&cb, .{}, a, source, bytes);
    defer clip.deinit();
    try std.testing.expect(clip.timestamps_us.len > 0);
    try std.testing.expectEqual(clip.timestamps_us.len, clip.images.tokens_per_image.len);
    try std.testing.expectEqual(@as(usize, 2816), clip.images.hidden_size);
    for (clip.images.tokens_per_image) |rows| try std.testing.expect(rows > 0);
}

test "DiffusionGemma CUDA serving session selects the resident BF16 text path on a qualified device" {
    try built_architectures.skipUnless(.diffusion_gemma);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const manifest = Manifest{ .allocator = a, .gguf_path = path, .config_model_arch = "diffusion_gemma" };
    var session = try Runtime(.cuda).load(a, &manifest);
    defer session.close();
    const resident = Runtime(.cuda).fromSession(session).?;
    const info = resident.device.ctx.info;
    if (info.compute_major != 12 or info.compute_minor != 1) return error.SkipZigTest;
    // The session previously ran the slow reference path: experts stayed in
    // the mapped GGUF and no request saw the resident switches.
    try std.testing.expect(resident.resident_text);
    try std.testing.expect(resident.memory.backend_weights > 40 * 1024 * 1024 * 1024);
    try std.testing.expect(!arithmetic.cudaEnabled());
    const Sink = struct {
        emitted: usize = 0,
        sampled_on_device: bool = false,
        fn publish(raw: *anyopaque, block: []const u32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.emitted += block.len;
            self.sampled_on_device = arithmetic.cudaEnabled() and diffusion.model.cudaGroupedExpertTransfers();
        }
    };
    var sink: Sink = .{};
    const previous = resident.enterResidentText();
    defer _ = arithmetic.setResidentText(previous);
    var cb = resident.device.computeBackend();
    const prompt = [_]i64{ 2, 105, 2364, 107, 9259, 236764, 1902, 106, 107, 105, 4368, 107 };
    var request = try diffusion.TextRequest.init(a, &cb, &resident.weights, &prompt, 17, .{ .context = &sink, .publish = Sink.publish });
    defer request.deinit();
    try std.testing.expect(request.device_sampling);
    const result = try diffusion.generate(&request, diffusion.canvas_length, &.{}, .{});
    try std.testing.expectEqual(@as(usize, diffusion.canvas_length), result.emitted_tokens);
    try std.testing.expect(sink.sampled_on_device);
}

pub fn Runtime(comptime backend_kind: backends.BackendType) type {
    const Device = switch (backend_kind) {
        .metal => @import("../backends/compute_context.zig").BackendContext,
        .cuda => @import("../ops/cuda/cuda_compute.zig").CudaCompute,
        else => @compileError("unsupported diffusion device"),
    };
    return struct {
        const Self = @This();
        const mps = @import("diffusion_gemma_mps_reference.zig");
        allocator: std.mem.Allocator,
        store: stores.TensorStore,
        memory: diffusion.CheckpointMemory,
        device: Device,
        bf16_upload_fallbacks: ?@import("../ops/cuda/mapped_readonly_bank.zig").UploadFallbacks = null,
        weights: diffusion.model.TextModel,
        /// The planned text forward over `weights` (the default where the
        /// backend supports it; `ANTFLY_DIFFUSIONGEMMA_PLANNED=0` turns it
        /// off); null serves from the resident forward.
        planned: ?*planned_forward.Planned = null,
        source_provider: ?mps.Provider = null,
        projector: ?*projector_mod.ProjectorStore = null,
        scheduler: Scheduler = .{},
        gate: std.atomic.Mutex = .unlocked,
        /// The resident BF16 text path chosen at load (CUDA only). The
        /// arithmetic switch is thread-local, so load and every request
        /// select it for their own duration.
        resident_text: bool = false,

        fn enterResidentText(self: *const Self) bool {
            return arithmetic.setResidentText(self.resident_text);
        }

        fn initDevice(a: std.mem.Allocator) !Device {
            return if (backend_kind == .metal) Device.init(a, .metal, null) else Device.init(a);
        }

        fn deinitDevice(self: *Self) void {
            if (backend_kind == .metal) self.device.deinit(self.allocator) else self.device.deinit();
        }

        /// The vision tower keeps one copy of its weights on the device, as the
        /// projector stores them (BF16 matrices), and every image or video
        /// request borrows them instead of uploading and widening the
        /// projector again. The source linear consumes a BF16 matrix as it
        /// would its packed F32 copy, so the tower's output bits do not
        /// change. `ANTFLY_DIFFUSIONGEMMA_CUDA_PROJECTOR_CACHE=0` restores the
        /// per-request F32 upload.
        fn configureResidentVision(projector: *projector_mod.ProjectorStore) void {
            if (comptime backend_kind != .cuda) @compileError("CUDA only");
            projector.cuda_resident_bf16_vision = projector.diffusion_source and
                @import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_PROJECTOR_CACHE", true);
        }

        /// The temporary cache's policy while the vision tower runs, put back
        /// by `restore` once it is done, so prompt prefill, refinement and the
        /// idle server keep the ordinary policy (both measured slower with the
        /// tower's).
        ///
        /// - A cached temporary serves a request only when it wastes at most
        ///   the request or 1 MiB. Otherwise a small activation that outlives
        ///   its layer (the residual stream, a norm) takes a layer's 388 MiB
        ///   F32 score plane or 205 MiB BF16 score arena, every later layer
        ///   allocates both again, and an image request held 27 of each at its
        ///   peak (about 16 GB, measured with the CUDA memory breakdown).
        ///   `ANTFLY_DIFFUSIONGEMMA_CUDA_BOUNDED_TEMP_FIT=0` turns it off; an
        ///   explicit `ANTFLY_INFERENCE_CUDA_TEMP_FIT_SLACK_KB` is kept.
        /// - The cache may keep 3 GiB: a group of four images keeps a 1.6 GB
        ///   score plane and a 0.9 GB score arena live in every layer, more
        ///   than the ordinary 1 GiB, so each layer allocated and freed both.
        ///   `ANTFLY_DIFFUSIONGEMMA_CUDA_MEDIA_TEMP_CACHE_MB` sets it (0 off);
        ///   an explicit `ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB` is kept.
        const MediaTemporaries = struct {
            const cache_mb_default: usize = 3072;
            const fit_slack_bytes: usize = 1024 * 1024;
            cache: bool = false,
            fit: bool = false,

            fn widen(device: *Device, has_media: bool) MediaTemporaries {
                if (comptime backend_kind != .cuda) @compileError("CUDA only");
                var result: MediaTemporaries = .{};
                if (!has_media) return result;
                const env = @import("antfly_platform").env;
                if (device.runtime_policy.temp_cache_mb == null) {
                    const mb = env.getenvUsize("ANTFLY_DIFFUSIONGEMMA_CUDA_MEDIA_TEMP_CACHE_MB") orelse cache_mb_default;
                    if (mb != 0) {
                        device.runtime_policy.temp_cache_mb = mb;
                        result.cache = true;
                    }
                }
                if (device.runtime_policy.temp_fit_slack_bytes == null and
                    env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_BOUNDED_TEMP_FIT", true))
                {
                    device.runtime_policy.temp_fit_slack_bytes = fit_slack_bytes;
                    result.fit = true;
                }
                return result;
            }

            fn restore(self: *MediaTemporaries, device: *Device) void {
                if (comptime backend_kind != .cuda) @compileError("CUDA only");
                if (self.fit) device.runtime_policy.temp_fit_slack_bytes = null;
                if (self.cache) {
                    device.runtime_policy.temp_cache_mb = null;
                    const cuda = @import("../ops/cuda/cuda_compute.zig");
                    cuda.trimTemporaryCache(device, cuda.cudaTempCacheBudgetBytes(device)) catch
                        @import("antfly_platform").inference_process_supervisor.restartWorker();
                }
                self.* = .{};
            }
        };

        pub fn load(a: std.mem.Allocator, manifest: *const Manifest) !backends.Session {
            return loadWithHostAdmission(a, manifest, null, false, true);
        }

        /// `allow_automatic_plan` is false when load admission could not fund
        /// the resident expert banks (`load_plan.diffusionGemmaLoadPlan`).
        pub fn loadWithHostAdmission(a: std.mem.Allocator, manifest: *const Manifest, admission: ?@import("../ops/cuda/load_plan.zig").PlaneHostAdmission, host_funded: bool, allow_automatic_plan: bool) !backends.Session {
            const path = manifest.gguf_path orelse return error.MissingCheckpoint;
            const self = try a.create(Self);
            errdefer a.destroy(self);
            const gguf = try stores.GgufStore.initAbsolute(a, path);
            self.* = .{ .allocator = a, .store = gguf.tensorStore(), .memory = undefined, .device = undefined, .weights = undefined };
            self.store.preserveFileCacheOnDeinit();
            errdefer self.store.deinit();
            self.device = try initDevice(a);
            if (backend_kind == .cuda) self.device.request_high_water.enabled =
                @import("antfly_platform").env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_REQUEST_HIGH_WATER_REUSE", true);
            errdefer if (self.bf16_upload_fallbacks) |*fallbacks| fallbacks.deinit(a);
            errdefer self.deinitDevice();
            if (backend_kind == .cuda and allow_automatic_plan and !host_funded) {
                const cfg = try @import("model_definition.zig").diffusionGemmaBackboneFromStore(a, self.store);
                const info = self.device.ctx.info;
                if (arithmetic.residentTextQualified(self.store, cfg.num_hidden_layers, cfg.num_experts_per_tok, info.compute_major, info.compute_minor)) {
                    if (@import("../ops/cuda/cuda_compute.zig").prepareBf16SourceOperations(&self.device.computeBackend())) {
                        self.resident_text = true;
                        self.device.pinned_bf16_file_upload = true;
                        std.log.info("diffusion CUDA session using resident BF16 text weights and device sampling", .{});
                    } else |err| {
                        std.log.info("diffusion CUDA resident BF16 kernels unavailable: {s}", .{@errorName(err)});
                    }
                }
            }
            const previous_resident = self.enterResidentText();
            defer _ = arithmetic.setResidentText(previous_resident);
            self.memory = try diffusion.CheckpointMemory.inspect(self.store, backend_kind);
            if (backend_kind == .cuda and host_funded) {
                self.bf16_upload_fallbacks = .{ .policy = admission orelse return error.MemoryBudgetExceeded };
                self.device.mapped_bf16_funding = .{ .prepaid = &self.bf16_upload_fallbacks.? };
            }
            if (manifest.gguf_projector_path) |vision| {
                self.projector = try projector_mod.ProjectorStore.openDiffusion(a, vision);
                self.projector.?.gguf.tensorStore().preserveFileCacheOnDeinit();
                self.projector.?.max_image_tokens = try imageTokenBudget(a, path, backend_kind);
                if (comptime backend_kind == .cuda) configureResidentVision(self.projector.?);
            }
            errdefer if (self.projector) |source| source.close();
            if (backend_kind == .metal) self.source_provider = try mps.Provider.openConfigured(a, mps.select(self.store));
            errdefer if (self.source_provider) |*provider| provider.close();
            if (self.source_provider) |*provider| try provider.activate();
            defer if (self.source_provider) |*provider| provider.deactivate();
            const previous_site = enterMemorySite(.weights);
            defer _ = enterMemorySite(previous_site);
            self.weights = try diffusion.model.TextModel.loadGguf(&self.device.computeBackend(), a, self.store);
            if (planned_forward.requested() and planned_forward.supported(&self.device.computeBackend(), &self.weights)) {
                errdefer self.weights.deinit(&self.device.computeBackend());
                self.planned = try planned_forward.Planned.create(a, self.device.computeBackend(), &self.weights);
                if (self.projector) |projector| try self.planned.?.attachProjector(projector);
                std.log.info("diffusion text forward: planned, tower {s}", .{if (self.planned.?.hasTower()) "planned" else "resident"});
            }
            return self.asSession();
        }

        pub fn asSession(self: *Self) backends.Session {
            return .{ .ptr = self, .vtable = &vtable };
        }

        pub fn fromSession(session: backends.Session) ?*Self {
            return if (session.vtable == &vtable) @ptrCast(@alignCast(session.ptr)) else null;
        }

        pub fn generate(self: *Self, a: std.mem.Allocator, session: backends.Session, control: Control, prepared: *const MediaRequest, encoding: media.PromptEncoding, tokenizer: Tokenizer, rendered: []const u8, prompt: []const i64, prompt_count: *usize, limit: usize, stops: []const u32, sink: diffusion.TextRequest.Sink) !diffusion.Generation {
            const previous_resident = self.enterResidentText();
            defer _ = arithmetic.setResidentText(previous_resident);
            const cfg = self.weights.cfg;
            if (limit > cfg.max_position_embeddings) return error.PromptTooLong;
            const reserved = @min(encoding.limit, try std.math.add(usize, prompt.len, prepared.allowance));
            const has_media = prepared.video != null or prepared.images.items.len != 0;
            const aligned_output = std.mem.alignForward(usize, limit, diffusion.canvas_length);
            // The planned forward charges its own phases (the plan's measured
            // peaks or the forward's tensor bounds); the media phase runs
            // before the text phases, so it is charged against them, not added.
            if (self.planned) |planned| {
                var estimate = try planned.estimate(reserved, aligned_output, has_media, prepared.workspace);
                estimate.host_metadata_bytes +|= prepared.host;
                if (has_media) estimate.host_metadata_bytes +|= reserved *| @as(usize, cfg.hidden_size) *| 4;
                if (estimate.retained_tokens > cfg.max_position_embeddings) return error.PromptTooLong;
                return self.generateAdmitted(a, session, control, prepared, encoding, tokenizer, rendered, prompt, prompt_count, limit, stops, sink, estimate, has_media);
            }
            var estimate = try self.memory.requestEstimate(cfg, reserved, aligned_output, has_media);
            if (backend_kind == .cuda) diffusion.reserveCudaReferenceWorkspace(&estimate, cfg, has_media);
            const text_scratch = estimate.scratch_bytes;
            if (self.source_provider != null) mps.reserveWorkspace(&estimate, cfg.hidden_size, cfg.vocab_size, cfg.num_experts_per_tok);
            const source_scratch = estimate.scratch_bytes - text_scratch;
            if (estimate.retained_tokens > cfg.max_position_embeddings) return error.PromptTooLong;
            if (backend_kind == .metal) {
                // The tower (or the clip's decode and frame projection) runs
                // and frees its workspace before the text request allocates
                // anything: KV, prefill and refinement scratch, logits. Each
                // phase needs its own peak, so a component is charged the
                // larger of the two, plus the encoded media that outlive the
                // tower. Summing them refused 8 images (7.29 GB against the
                // 7.25 GB cap, host scratch included) though neither phase
                // came near it. CUDA keeps the sum: the tower's widened
                // temporary cache outlives the tower.
                estimate.scratch_bytes = @max(estimate.scratch_bytes, prepared.workspace);
                estimate.host_metadata_bytes = @max(estimate.host_metadata_bytes, prepared.host) +| prepared.retained;
            } else {
                estimate.host_metadata_bytes +|= prepared.host;
                estimate.scratch_bytes +|= prepared.workspace;
            }
            if (has_media) estimate.host_metadata_bytes +|= reserved *| @as(usize, cfg.hidden_size) *| 4;
            if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES"))
                std.log.info("diffusion admission prompt_rows={d} kv={d} scratch={d} (text {d}, source arithmetic {d}, media {d}) host={d} (media {d})", .{ reserved, estimate.kv_bytes, estimate.scratch_bytes, text_scratch, source_scratch, prepared.workspace, estimate.host_metadata_bytes, prepared.host });
            return self.generateAdmitted(a, session, control, prepared, encoding, tokenizer, rendered, prompt, prompt_count, limit, stops, sink, estimate, has_media);
        }

        fn generateAdmitted(self: *Self, a: std.mem.Allocator, session: backends.Session, control: Control, prepared: *const MediaRequest, encoding: media.PromptEncoding, tokenizer: Tokenizer, rendered: []const u8, prompt: []const i64, prompt_count: *usize, limit: usize, stops: []const u32, sink: diffusion.TextRequest.Sink, estimate: @import("../runtime/tier/memory.zig").Estimate, has_media: bool) !diffusion.Generation {
            const reserved = estimate.prompt_tokens;
            if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES"))
                std.log.info("diffusion admitted {s} prompt_rows={d} kv={d} scratch={d} host={d}", .{ if (self.planned != null) "planned" else "resident", reserved, estimate.kv_bytes, estimate.scratch_bytes, estimate.host_metadata_bytes });
            var waiter: Scheduler.Waiter = .{};
            try self.scheduler.selectReady(&waiter, &self.gate, control);
            defer Scheduler.leave(&waiter);
            var permit = try session.withAdmissionControl(control).admitRetainedStateWithWorkspace(estimate.host_metadata_bytes, estimate.kv_bytes, estimate.scratch_bytes);
            defer permit.deinit();
            try Scheduler.acquireSelected(&waiter, control);
            defer Scheduler.releaseGate(&waiter);
            // Prefill chunks and refinement passes repeat their temporaries;
            // the request keeps them under its own in-use peak.
            if (backend_kind == .cuda) @import("../ops/cuda/cuda_compute.zig").beginHighWaterRequest(&self.device);
            defer if (backend_kind == .cuda) @import("../ops/cuda/cuda_compute.zig").endHighWaterRequest(&self.device);
            if (self.source_provider) |*provider| try provider.activate();
            defer if (self.source_provider) |*provider| provider.deactivate();
            var controlled = sink;
            controlled.control = &control;
            var cb = self.device.computeBackend();
            cb.execution_control = control;
            diffusion.model.tracePhase("begin", "media_projection");
            const previous_site = enterMemorySite(.media_encoder);
            defer _ = enterMemorySite(previous_site);
            var temporaries: MediaTemporaries = if (comptime backend_kind == .cuda) .widen(&self.device, has_media) else .{};
            errdefer if (comptime backend_kind == .cuda) temporaries.restore(&self.device);
            const planned_tower = if (self.planned) |planned| planned.hasTower() else false;
            var images = if (prepared.images.items.len == 0)
                null
            else if (planned_tower)
                try self.planned.?.projectImages(a, prepared.images.items, .torchvision_bicubic)
            else
                try projector_mod.encodeProjectedImagesWithResample(&cb, a, self.projector.?, prepared.images.items, .torchvision_bicubic);
            defer if (images) |*rows| rows.deinit();
            if (images) |rows| if (!std.mem.eql(usize, rows.tokens_per_image, prepared.rows.items)) return error.ImagePlaceholderCountMismatch;
            var clip = if (prepared.video) |bytes| try video_pipeline.encode(&cb, .{
                .session = session.withAdmissionControl(control),
                .explicit_scratch_limit = prepared.explicit_scratch_limit,
            }, a, self.projector, bytes) else null;
            defer if (clip) |*v| v.deinit();
            if (comptime backend_kind == .cuda) temporaries.restore(&self.device);
            if (backend_kind == .cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES")) try cb.synchronize();
            diffusion.model.tracePhase("end", "media_projection");
            const video_ids = if (clip) |v| ids: {
                const expanded = try multimodal.expandDiffusionVideoPrompt(a, rendered, v.timestamps_us, v.images.tokens_per_image);
                defer a.free(expanded);
                break :ids try encoding.tokens(a, tokenizer, expanded);
            } else null;
            defer if (video_ids) |ids| a.free(ids);
            const final_ids = video_ids orelse prompt;
            if (final_ids.len > reserved) return error.PromptTooLong;
            prompt_count.* = final_ids.len;
            _ = enterMemorySite(.kv_cache);
            var request = try diffusion.TextRequest.init(a, &cb, &self.weights, final_ids, 17, controlled);
            defer request.deinit();
            request.planned = self.planned;
            const features = if (images) |*rows| rows.promptRows() else if (clip) |*v| v.images.promptRows() else null;
            if (features) |rows| request.vision = .{
                .start_id = try multimodal.singleTokenId(a, tokenizer, "<|image>"),
                .soft_id = try multimodal.singleTokenId(a, tokenizer, if (clip != null) "<|video|>" else "<|image|>"),
                .end_id = try multimodal.singleTokenId(a, tokenizer, "<image|>"),
                .rows = rows,
            };
            _ = enterMemorySite(.generation);
            return diffusion.generate(&request, limit, stops, .{});
        }

        const vtable: backends.Session.VTable = .{
            .run = run,
            .inputInfo = tensorInfo,
            .outputInfo = tensorInfo,
            .backend = backend,
            .close = close,
        };
        fn run(_: *anyopaque, _: []const backends.Tensor, _: std.mem.Allocator) anyerror![]backends.Tensor {
            return error.UnsupportedSessionRun;
        }
        fn tensorInfo(_: *anyopaque) []const backends.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) backends.BackendType {
            return backend_kind;
        }
        fn close(ptr: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const previous_resident = self.enterResidentText();
            defer _ = arithmetic.setResidentText(previous_resident);
            if (self.planned) |planned| planned.destroy();
            self.weights.deinit(&self.device.computeBackend());
            if (self.source_provider) |*provider| provider.close();
            if (self.projector) |source| source.releaseResidentWeights(&self.device.computeBackend());
            self.deinitDevice();
            if (self.bf16_upload_fallbacks) |*fallbacks| fallbacks.deinit(self.allocator);
            if (self.projector) |source| source.close();
            self.store.deinit();
            self.allocator.destroy(self);
        }
    };
}

/// Labels this thread's device allocations for the CUDA memory breakdown
/// (`ANTFLY_INFERENCE_CUDA_MEMORY_BREAKDOWN`); no effect on allocation.
const MemorySite = if (@import("build_options").enable_cuda) @import("../ops/cuda/allocation_ledger.zig").Site else enum { unattributed, weights, kv_cache, media_encoder, prompt_prefill, generation, workspace, residual_mixes, projections, attention, routed_experts };
fn enterMemorySite(site: MemorySite) MemorySite {
    if (comptime @import("build_options").enable_cuda) return @import("../ops/cuda/allocation_ledger.zig").enterSite(site);
    return site;
}

const generation = @import("../pipelines/generation.zig");
const channels = @import("../pipelines/gemma4_channels.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const planned_forward = @import("diffusion_gemma_ops.zig");

const Output = struct {
    allocator: std.mem.Allocator,
    tokenizer: Tokenizer,
    ids: std.ArrayList(i64) = .empty,
    projection: ?channels.Projection,
    callback: ?generation.TokenCallback,
    ctx: ?*anyopaque,
    emitted: usize = 0,

    fn text(self: *Output) ![]u8 {
        const ids = if (self.projection) |projection| projection.publicTokens(self.ids.items) else self.ids.items;
        const narrow = try self.allocator.alloc(i32, ids.len);
        defer self.allocator.free(narrow);
        for (narrow, ids) |*out, id| out.* = @intCast(id);
        return self.tokenizer.decodeText(self.allocator, narrow);
    }
    fn write(self: *Output, bytes: []const u8, end: usize) !void {
        if (self.callback) |callback| if (end > self.emitted) {
            if (!callback(self.ctx.?, bytes[self.emitted..end])) return error.Cancelled;
            self.emitted = end;
        };
    }
    fn publish(raw: *anyopaque, block: []const u32) !void {
        const self: *Output = @ptrCast(@alignCast(raw));
        for (block) |id| try self.ids.append(self.allocator, id);
        if (self.projection) |*projection| projection.update(self.ids.items);
        if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES")) {
            const public = if (self.projection) |projection| projection.publicTokens(self.ids.items).len else self.ids.items.len;
            std.log.info("diffusion_block committed={d} public={d} first_ids={any}", .{ self.ids.items.len, public, block[0..@min(block.len, 16)] });
        }
        if (self.callback != null) {
            const bytes = try self.text();
            defer self.allocator.free(bytes);
            try self.write(bytes, channels.stableRawStreamEnd(bytes, self.emitted));
        }
    }
};

pub fn ServingPipeline(comptime kind: backends.BackendType) type {
    return struct {
        const Self = @This();
        pub const serial_stream_checkpoints = true;
        allocator: std.mem.Allocator,
        resident: *Runtime(kind),
        session: backends.Session,
        manifest: *const Manifest,
        tokenizer: Tokenizer,
        template: *const generation.ChatTemplate,
        control: Control,
        input_limit: ?usize,
        explicit_scratch_limit: usize,
        continue_ctx: ?*anyopaque = null,
        continue_fn: ?*const fn (*anyopaque) bool = null,

        fn streamCheck(ptr: ?*anyopaque) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr.?));
            try self.control.check();
            if (!self.continue_fn.?(self.continue_ctx.?)) return error.Cancelled;
        }
        pub fn generate(self: *Self, messages: []const generation.Message, config: generation.GenerationConfig) !generation.GenerationResult {
            return self.generateText(messages, config, null, null);
        }
        pub fn generateStreaming(self: *Self, messages: []const generation.Message, config: generation.GenerationConfig, ctx: *anyopaque, callback: generation.TokenCallback) !generation.GenerationResult {
            return self.generateText(messages, config, ctx, callback);
        }
        fn generateText(self: *Self, messages: []const generation.Message, config: generation.GenerationConfig, ctx: ?*anyopaque, callback: ?generation.TokenCallback) !generation.GenerationResult {
            const a = self.allocator;
            var control = self.control;
            if (self.continue_fn != null) {
                control.ptr = self;
                control.check_fn = streamCheck;
                control.check_dispatch = (Control{}).check_dispatch;
            }
            try control.check();
            if (config.temperature != 0 or (config.top_p != 0 and config.top_p != 1) or config.min_p != 0 or config.top_k != 0 or config.repetition_penalty != 1 or config.frequency_penalty != 0 or config.presence_penalty != 0 or config.grammar != null or config.speculation_requested or config.cache_dtype != null or config.prompt_cache_enabled or config.kv_cache_mode != .exact_hybrid or config.cache_compaction_ratio != null or config.token_observer != null) return error.UnsupportedDiffusionOption;
            var prepared = MediaRequest{ .explicit_scratch_limit = self.explicit_scratch_limit };
            defer prepared.deinit(a);
            try prepared.prepare(a, messages, self.resident.projector, if (kind == .cuda) .cuda else if (self.resident.source_provider != null) .metal_mps else .metal, control);
            const prompt = try self.template.applyWithOptions(a, messages, .{ .enable_thinking = config.enable_thinking, .video_text_separator = "" });
            defer a.free(prompt);
            const limit: usize = @intCast(@max(0, config.max_tokens));
            const context: usize = self.resident.weights.cfg.max_position_embeddings;
            const input = @min(context -| std.mem.alignForward(usize, limit, diffusion.canvas_length), self.input_limit orelse context);
            const encoding = media.PromptEncoding{ .limit = input, .add_bos = self.manifest.add_bos_token, .bos = self.manifest.bos_token };
            const expanded = if (prepared.rows.items.len != 0) try multimodal.expandPromptText(a, prompt, prepared.rows.items, &.{}) else null;
            defer if (expanded) |text| a.free(text);
            const ids = try encoding.tokens(a, self.tokenizer, expanded orelse prompt);
            defer a.free(ids);
            var prompt_count = ids.len;
            const single = @import("gemma4_multimodal.zig").singleTokenId;
            const turn = try single(a, self.tokenizer, "<turn|>");
            const eos = try single(a, self.tokenizer, "<eos>");
            const tool = try single(a, self.tokenizer, "<|tool_response>");
            if (turn < 0 or eos < 0 or tool < 0) return error.InvalidStopTokenizer;
            const stops = [_]u32{ @intCast(turn), @intCast(eos), @intCast(tool) };
            const header = try self.tokenizer.encode(a, "<|channel>thought\n");
            defer a.free(header);
            if (header.len < 2) return error.InvalidChannelTokenizer;
            var output = Output{ .allocator = a, .tokenizer = self.tokenizer, .ctx = ctx, .callback = callback, .projection = if (generation.canonicalGemma4Prompt(prompt)) |private| channels.Projection.init(private, header[0], try single(a, self.tokenizer, "<channel|>"), turn, header) else null };
            defer output.ids.deinit(a);
            const result = try self.resident.generate(a, self.session, control, &prepared, encoding, self.tokenizer, prompt, ids, &prompt_count, limit, if (config.ignore_eos) &.{} else &stops, .{ .context = &output, .publish = Output.publish });
            const text = try output.text();
            errdefer a.free(text);
            try output.write(text, text.len);
            return .{ .allocator = a, .text = text, .tokens_used = result.emitted_tokens, .prompt_tokens = prompt_count, .finish_reason = if (result.reason == .length) "length" else "stop" };
        }
    };
}

const built_architectures = @import("built.zig");
