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

pub const max_active_requests = 1;

const media = @import("../pipelines/diffusion_media.zig");
const projector_mod = @import("gemma4_projector.zig");
const multimodal = @import("gemma4_multimodal.zig");
const video_pipeline = @import("../pipelines/gemma4_video.zig");

const MediaRequest = struct {
    images: std.ArrayList([]const u8) = .empty,
    rows: std.ArrayList(usize) = .empty,
    video: ?[]const u8 = null,
    allowance: usize = 0,
    host: usize = 0,
    workspace: usize = 0,
    explicit_scratch_limit: usize = 0,

    fn deinit(self: *@This(), a: std.mem.Allocator) void {
        self.images.deinit(a);
        self.rows.deinit(a);
    }

    fn prepare(self: *@This(), a: std.mem.Allocator, messages: []const generation.Message, projector: ?*projector_mod.ProjectorStore, kind: backends.BackendType, use_mps: bool, control: Control) !void {
        const profile: media.ProjectionProfile = if (kind == .cuda) .cuda else if (use_mps) .metal_mps else .metal;
        for (messages) |msg| {
            if (msg.hasAudio()) return error.UnsupportedDiffusionOption;
            const images = msg.image_bytes orelse &.{};
            if (msg.video_bytes) |bytes| {
                if (self.video != null) return error.VideoLimitExceeded;
                if (self.images.items.len != 0 or images.len != 0) return error.UnsupportedMixedVideoInput;
                const source = projector orelse return error.MissingProjector;
                self.video = bytes;
                self.allowance = try video_pipeline.promptAllowance(a, bytes, control, null);
                const plan = try media.videoPlan(source, profile);
                self.workspace = plan.workspace;
                self.host = bytes.len +| plan.host;
                if (kind != .cuda) {
                    const reserved = try video_pipeline.reservationControlled(bytes, control);
                    self.host +|= video_pipeline.portable_host_bytes +| reserved.host_bytes;
                    self.workspace +|= reserved.surface_bytes;
                }
            }
            for (images) |bytes| {
                try control.check();
                if (self.video != null) return error.UnsupportedMixedVideoInput;
                const plan = try media.imagePlan(projector orelse return error.MissingProjector, bytes, profile);
                try self.images.append(a, bytes);
                try self.rows.append(a, plan.tokens);
                self.host +|= plan.host;
                self.workspace +|= plan.workspace;
            }
        }
    }
};

test "DiffusionGemma resident video checks image attachments before projector admission" {
    const a = std.testing.allocator;
    var request = MediaRequest{};
    defer request.deinit(a);
    const video: generation.Message = .{ .role = "user", .content = "Name the colors.", .video_bytes = "clip" };
    for ([_]backends.BackendType{ .metal, .cuda }) |kind| {
        // A video reaches projector lookup even though its frames are visual.
        try std.testing.expectError(error.MissingProjector, request.prepare(a, &.{video}, null, kind, false, .{}));
        var mixed = video;
        mixed.image_bytes = &.{"image"};
        try std.testing.expectError(error.UnsupportedMixedVideoInput, request.prepare(a, &.{mixed}, null, kind, false, .{}));
        request.video = "earlier clip";
        try std.testing.expectError(error.VideoLimitExceeded, request.prepare(a, &.{video}, null, kind, false, .{}));
        try std.testing.expectError(error.UnsupportedMixedVideoInput, request.prepare(a, &.{.{ .role = "user", .content = "", .image_bytes = &.{"image"} }}, null, kind, false, .{}));
        request.video = null;
    }
}

test "DiffusionGemma resident video checks the real projector and MP4 before inference" {
    const env = @import("antfly_platform").env;
    const vision = env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_GGUF") orelse return error.SkipZigTest;
    const clip_path = env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_CLIP") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const source = try projector_mod.ProjectorStore.openDiffusion(a, vision);
    defer source.close();
    source.gguf.tensorStore().preserveFileCacheOnDeinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, clip_path, a, .limited(16 * 1024 * 1024));
    defer a.free(bytes);
    for ([_]backends.BackendType{ .metal, .cuda }) |kind| {
        var prepared = MediaRequest{};
        defer prepared.deinit(a);
        try prepared.prepare(a, &.{.{ .role = "user", .content = "Name the colors.", .video_bytes = bytes }}, source, kind, false, .{});
        try std.testing.expectEqualSlices(u8, bytes, prepared.video.?);
        try std.testing.expectEqual(@as(usize, 0), prepared.images.items.len);
        try std.testing.expect(prepared.allowance > 0 and prepared.workspace > 0 and prepared.host >= bytes.len);
        if (kind == .metal) {
            var source_prepared = MediaRequest{};
            defer source_prepared.deinit(a);
            try source_prepared.prepare(a, &.{.{ .role = "user", .content = "Name the colors.", .video_bytes = bytes }}, source, kind, true, .{});
            const staging = try projector_mod.diffusionMpsAttentionStaging(source, null);
            try std.testing.expectEqual(prepared.host + staging.host, source_prepared.host);
            try std.testing.expectEqual(prepared.workspace + staging.device, source_prepared.workspace);
        }
    }
}

test "DiffusionGemma resident video checks the Metal projector weight lookup lifecycle" {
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
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const env = @import("antfly_platform").env;
    const vision = env.getenv("ANTFLY_DIFFUSIONGEMMA_VISION_GGUF") orelse return error.SkipZigTest;
    const clip_path = env.getenv("ANTFLY_GEMMA4_VIDEO_TEST_CLIP") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var device = try Runtime(.metal).initDevice(a);
    defer device.deinit(a);
    const cb = device.computeBackend();
    const source = try projector_mod.ProjectorStore.openDiffusion(a, vision);
    defer source.close();
    source.gguf.tensorStore().preserveFileCacheOnDeinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, clip_path, a, .limited(16 * 1024 * 1024));
    defer a.free(bytes);
    var clip = try video_pipeline.encode(&cb, .{}, a, source, bytes);
    defer clip.deinit();
    try std.testing.expect(clip.timestamps_us.len > 0);
    try std.testing.expectEqual(clip.timestamps_us.len, clip.images.tokens_per_image.len);
    try std.testing.expectEqual(@as(usize, 2816), clip.images.hidden_size);
    for (clip.images.tokens_per_image) |rows| try std.testing.expect(rows > 0);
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
        source_provider: ?mps.Provider = null,
        projector: ?*projector_mod.ProjectorStore = null,
        scheduler: Scheduler = .{},
        gate: std.atomic.Mutex = .unlocked,

        fn initDevice(a: std.mem.Allocator) !Device {
            return if (backend_kind == .metal) Device.init(a, .metal, null) else Device.init(a);
        }

        fn deinitDevice(self: *Self) void {
            if (backend_kind == .metal) self.device.deinit(self.allocator) else self.device.deinit();
        }

        pub fn load(a: std.mem.Allocator, manifest: *const Manifest) !backends.Session {
            return loadWithHostAdmission(a, manifest, null, false);
        }

        pub fn loadWithHostAdmission(a: std.mem.Allocator, manifest: *const Manifest, admission: ?@import("../ops/cuda/load_plan.zig").PlaneHostAdmission, host_funded: bool) !backends.Session {
            const path = manifest.gguf_path orelse return error.MissingCheckpoint;
            const self = try a.create(Self);
            errdefer a.destroy(self);
            const gguf = try stores.GgufStore.initAbsolute(a, path);
            self.* = .{ .allocator = a, .store = gguf.tensorStore(), .memory = undefined, .device = undefined, .weights = undefined };
            self.store.preserveFileCacheOnDeinit();
            errdefer self.store.deinit();
            self.memory = try diffusion.CheckpointMemory.inspect(self.store, backend_kind);
            self.device = try initDevice(a);
            errdefer if (self.bf16_upload_fallbacks) |*fallbacks| fallbacks.deinit(a);
            errdefer self.deinitDevice();
            if (backend_kind == .cuda and host_funded) {
                self.bf16_upload_fallbacks = .{ .policy = admission orelse return error.MemoryBudgetExceeded };
                self.device.mapped_bf16_funding = .{ .prepaid = &self.bf16_upload_fallbacks.? };
            }
            if (manifest.gguf_projector_path) |vision| {
                self.projector = try projector_mod.ProjectorStore.openDiffusion(a, vision);
                self.projector.?.gguf.tensorStore().preserveFileCacheOnDeinit();
            }
            errdefer if (self.projector) |source| source.close();
            if (backend_kind == .metal) self.source_provider = try mps.Provider.openConfigured(a, mps.select(self.store));
            errdefer if (self.source_provider) |*provider| provider.close();
            self.weights = try diffusion.model.TextModel.loadGguf(&self.device.computeBackend(), a, self.store);
            return self.asSession();
        }

        pub fn asSession(self: *Self) backends.Session {
            return .{ .ptr = self, .vtable = &vtable };
        }

        pub fn fromSession(session: backends.Session) ?*Self {
            return if (session.vtable == &vtable) @ptrCast(@alignCast(session.ptr)) else null;
        }

        pub fn generate(self: *Self, a: std.mem.Allocator, session: backends.Session, control: Control, prepared: *const MediaRequest, encoding: media.PromptEncoding, tokenizer: Tokenizer, rendered: []const u8, prompt: []const i64, prompt_count: *usize, limit: usize, stops: []const u32, sink: diffusion.TextRequest.Sink) !diffusion.Generation {
            const cfg = self.weights.cfg;
            if (limit > cfg.max_position_embeddings) return error.PromptTooLong;
            const reserved = @min(encoding.limit, try std.math.add(usize, prompt.len, prepared.allowance));
            var estimate = try self.memory.requestEstimate(cfg, reserved, std.mem.alignForward(usize, limit, diffusion.canvas_length));
            if (backend_kind == .cuda) diffusion.reserveCudaReferenceWorkspace(&estimate, cfg);
            if (self.source_provider != null) mps.reserveWorkspace(&estimate, cfg.hidden_size, cfg.vocab_size, cfg.num_experts_per_tok);
            if (estimate.retained_tokens > cfg.max_position_embeddings) return error.PromptTooLong;
            estimate.host_metadata_bytes +|= prepared.host;
            estimate.scratch_bytes +|= prepared.workspace;
            if (prepared.video != null or prepared.images.items.len != 0) estimate.host_metadata_bytes +|= reserved *| @as(usize, cfg.hidden_size) *| 4;
            var waiter: Scheduler.Waiter = .{};
            try self.scheduler.selectReady(&waiter, &self.gate, control);
            defer Scheduler.leave(&waiter);
            var admitted_session = session.withAdmissionControl(control);
            var explicit_scratch_limit = prepared.explicit_scratch_limit;
            if (admitted_session.run_admission) |*admission| {
                if (!admission.allow_automatic_scratch_floor and explicit_scratch_limit == 0)
                    explicit_scratch_limit = admission.limits.scratch_limit_bytes;
                if (admission.allow_automatic_scratch_floor)
                    admission.limits = try @import("../runtime/tier/memory.zig").withAutomaticScratchFloor(admission.limits, explicit_scratch_limit, estimate.host_metadata_bytes, estimate.scratch_bytes);
            }
            var permit = try admitted_session.admitRetainedStateWithWorkspace(estimate.host_metadata_bytes, estimate.kv_bytes, estimate.scratch_bytes);
            defer permit.deinit();
            try Scheduler.acquireSelected(&waiter, control);
            defer Scheduler.releaseGate(&waiter);
            if (self.source_provider) |*provider| try provider.activate();
            defer if (self.source_provider) |*provider| provider.deactivate();
            var controlled = sink;
            controlled.control = &control;
            var cb = self.device.computeBackend();
            cb.execution_control = control;
            var images = if (prepared.images.items.len > 0) try projector_mod.encodeProjectedImagesWithResample(&cb, a, self.projector.?, prepared.images.items, .torchvision_bicubic) else null;
            defer if (images) |*rows| rows.deinit();
            if (images) |rows| if (!std.mem.eql(usize, rows.tokens_per_image, prepared.rows.items)) return error.ImagePlaceholderCountMismatch;
            var clip = if (prepared.video) |bytes| try video_pipeline.encode(&cb, .{
                .session = admitted_session,
                .explicit_scratch_limit = explicit_scratch_limit,
            }, a, self.projector, bytes) else null;
            defer if (clip) |*v| v.deinit();
            const video_ids = if (clip) |v| ids: {
                const expanded = try multimodal.expandDiffusionVideoPrompt(a, rendered, v.timestamps_us, v.images.tokens_per_image);
                defer a.free(expanded);
                break :ids try encoding.tokens(a, tokenizer, expanded);
            } else null;
            defer if (video_ids) |ids| a.free(ids);
            const final_ids = video_ids orelse prompt;
            if (final_ids.len > reserved) return error.PromptTooLong;
            prompt_count.* = final_ids.len;
            var request = try diffusion.TextRequest.init(a, &cb, &self.weights, final_ids, 17, controlled);
            defer request.deinit();
            const features = if (images) |*rows| rows.promptRows() else if (clip) |*v| v.images.promptRows() else null;
            if (features) |rows| request.vision = .{
                .start_id = try multimodal.singleTokenId(a, tokenizer, "<|image>"),
                .soft_id = try multimodal.singleTokenId(a, tokenizer, if (clip != null) "<|video|>" else "<|image|>"),
                .end_id = try multimodal.singleTokenId(a, tokenizer, "<image|>"),
                .rows = rows,
            };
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
            self.weights.deinit(&self.device.computeBackend());
            if (self.source_provider) |*provider| provider.close();
            self.deinitDevice();
            if (self.bf16_upload_fallbacks) |*fallbacks| fallbacks.deinit(self.allocator);
            if (self.projector) |source| source.close();
            self.store.deinit();
            self.allocator.destroy(self);
        }
    };
}

const generation = @import("../pipelines/generation.zig");
const channels = @import("../pipelines/gemma4_channels.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;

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
            try prepared.prepare(a, messages, self.resident.projector, kind, self.resident.source_provider != null, control);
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
