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

// Text generation pipeline.
//
// Native autoregressive decoding for native/GPU backends using the GPT arch
// forward pass. The pipeline runs gpt_arch.forward() to get logits, samples the next token,
// and loops until EOS or max_tokens. Matches Go inference's TextGenerationPipeline.

const decoder_routes = @import("../execution/decoder_routes.zig");
const decoder_checkpoint = @import("../execution/decoder_checkpoint.zig");
const pending_step = @import("../execution/decoder_pending_step.zig");
const decoder_prefill = @import("../execution/decoder_prefill.zig");
const lookup = @import("prompt_lookup.zig");
const speculative_activation = @import("../execution/speculative_activation.zig");
const planned_speculation = @import("../execution/planned_speculation.zig");
const speculative_round = @import("../execution/speculative_round.zig");
const decoder_storage = @import("../execution/decoder_storage.zig");
const decoder_forward = @import("../execution/decoder_forward.zig");
const std = @import("std");
const native_kv_checkpoint = @import("../runtime/kv/attention_match_checkpoint.zig");
const Gemma4Projection = @import("gemma4_channels.zig").Projection;
const execution_control_mod = @import("../execution_control.zig");
const InferenceExecutionControl = execution_control_mod.InferenceExecutionControl;
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const tokenizer_mod = @import("inference_tokenizer");
const gpt_arch = @import("../architectures/gpt.zig");
const plan_mod = @import("../plan/root.zig");
const gemma4_runtime = @import("../architectures/gemma4_runtime.zig");
const gpt_mod = @import("../models/gpt.zig");
const ops = @import("../ops/ops.zig");
const contracts = @import("../graph/backend_contracts.zig");
const ComputeBackend = ops.ComputeBackend;
const activations = @import("../backends/activations.zig");
const backends = @import("../backends/backends.zig");
const decoder_tail_runtime = @import("../backends/decoder_tail_runtime.zig");
const runtime = @import("../runtime/root.zig");
const session_factory = @import("../architectures/session_factory.zig");
const metal_runtime_mod = @import("../backends/metal_runtime.zig");
const jinja = @import("jinja");
const grammar_mod = @import("grammar.zig");
const media_prompt = @import("media_prompt.zig");
const gemma4_mm = @import("../architectures/gemma4_multimodal.zig");
const gemma4_mtp = @import("../architectures/gemma4_mtp.zig");
const gemma4_projector = @import("../architectures/gemma4_projector.zig");
const gemma4_video = @import("gemma4_video.zig");
const qwen3vl_projector = @import("../architectures/qwen3vl_projector.zig");
const qwen2vl_mm = @import("qwen2vl_multimodal.zig");
const projector_format_mod = @import("../architectures/projector_format.zig");
const hf_tokenizer = tokenizer_mod.hf;
const decode_batch = @import("../execution/decode_batch.zig");
const decoder_work = @import("../execution/decoder_work.zig");
const decoder_step_executor = @import("../execution/decoder_step_executor.zig");
const graph_mod = @import("../graph/root.zig");

fn setWorkloadProfileRegime(cb: *const ComputeBackend, regime: ops.WorkloadRegime) !void {
    cb.workloadProfileSetRegime(regime) catch |err| {
        // Profiling metadata must never turn an otherwise usable backend into
        // an inference failure when its optional profiler runtime is absent.
        if (err == error.WorkloadProfileUnavailable) return;
        return err;
    };
}

const ordinaryMetalGemmaDraftNeedsContiguousState = decoder_routes.ordinaryMetalGemmaDraftNeedsContiguousState;

const supportsSpeculativeTargetVerification = decoder_routes.supportsSpeculativeTargetVerification;

pub var gemma4_mtp_debug_override: bool = false;

pub const Message = struct {
    pub const ToolCall = jinja.ChatToolCall;
    pub const ContentPart = union(enum) {
        text: []const u8,
        image: usize,
        audio: usize,
    };

    role: []const u8,
    content: []const u8,
    reasoning_content: ?[]const u8 = null,
    content_is_null: bool = false,
    tool_calls: ?[]const ToolCall = null,
    tool_call_id: ?[]const u8 = null,
    /// Raw image bytes for multimodal messages (decoded from data URIs).
    /// Null or empty for text-only messages.
    image_bytes: ?[]const []const u8 = null,
    /// One video clip, sampled at one frame per second. CUDA takes H.264 MP4 up
    /// to 60s; CPU and Metal take the portable codecs, capped at 32 uniform frames.
    /// A request has one video, in its own message, with no image or audio parts.
    video_bytes: ?[]const u8 = null,
    /// Byte offset in the joined text at which the caller supplied the video.
    /// Legacy messages without ordered parts use the checkpoint's video prefix.
    video_text_offset: ?usize = null,
    /// Raw encoded audio bytes for multimodal messages.
    /// Null or empty for text/image-only messages.
    audio_bytes: ?[]const []const u8 = null,
    /// Trusted borrowed PCM, aligned with audio_bytes. Internal callers retain
    /// it until generation returns; public message parsing never supplies it.
    decoded_audio: ?[]const @import("audio.zig").PcmAudio = null,
    /// Optional structured content parts preserving text/image ordering.
    /// Image/audio parts store the index into `image_bytes`/`audio_bytes`.
    content_parts: ?[]const ContentPart = null,

    fn videoPromptParts(self: Message, prefix_separator: []const u8) ![4][]const u8 {
        const offset = self.video_text_offset orelse 0;
        if (offset > self.content.len) return error.InvalidMessageVideoOffset;
        return .{ self.content[0..offset], "<|video|>", if (self.video_text_offset == null) prefix_separator else "", self.content[offset..] };
    }

    pub fn textBytes(self: Message) usize {
        var bytes = self.content.len;
        if (self.reasoning_content) |text| bytes +|= text.len;
        if (self.tool_call_id) |id| bytes +|= id.len;
        if (self.tool_calls) |calls| for (calls) |call| {
            bytes +|= call.id.len;
            bytes +|= call.type.len;
            bytes +|= call.name.len;
            bytes +|= call.arguments.len;
        };
        return bytes;
    }

    pub fn hasImages(self: Message) bool {
        if (self.video_bytes != null) return true;
        if (self.image_bytes) |imgs| return imgs.len > 0;
        return false;
    }

    pub fn hasAudio(self: Message) bool {
        if (self.audio_bytes) |clips| return clips.len > 0;
        return false;
    }
};

/// Check if any message in the batch contains images.
pub fn messagesHaveImages(messages: []const Message) bool {
    for (messages) |m| {
        if (m.hasImages()) return true;
    }
    return false;
}

/// Check if any message in the batch contains audio.
pub fn messagesHaveAudio(messages: []const Message) bool {
    for (messages) |m| {
        if (m.hasAudio()) return true;
    }
    return false;
}

pub fn needsAudioProjectorMetadata(messages: []const Message) bool {
    for (messages) |message| if (message.hasAudio() or message.video_bytes != null) return true;
    return false;
}

/// Extra positions introduced when model-declared image placeholders expand.
/// Audio expansion is measured after projection because its token count varies
/// with the clip and projector metadata.
pub fn nativeGenerationMediaTokenAllowance(messages: []const Message, config: gpt_mod.Config) usize {
    var allowance = nativeGenerationImageTokenAllowance(messages, config);
    for (messages) |message| if (message.video_bytes != null) {
        allowance +|= gemma4_video.token_allowance;
    };
    return allowance;
}

test "dynamic image admission funds expanded rows without shortening the text window" {
    const images = [_][]const u8{ "first", "second" };
    const messages = [_]Message{.{ .role = "user", .content = "describe", .image_bytes = &images }};
    const config: gpt_mod.Config = .{ .family = .gemma, .gemma4_channel_protocol = true, .max_position_embeddings = 1024 };
    try std.testing.expectEqual(@as(usize, 562), nativeGenerationMediaTokenAllowance(&messages, config));
    try std.testing.expectEqual(@as(usize, 0), nativeGenerationPreliminaryMediaTokenAllowance(&messages, config));
    const admission = try nativeGenerationMediaAdmissionForBackend(std.testing.allocator, "", &messages, config, .generic, null);
    try std.testing.expectEqual(@as(usize, 585), try estimateNativeGenerationPromptTokenCount(23, admission.token_allowance, config, null, 32, 0));
    // The estimate is a reservation bound, not a rejection of a valid smaller
    // actual expansion close to the window. The expanded prompt is checked later.
    try std.testing.expectEqual(@as(usize, 992), try estimateNativeGenerationPromptTokenCount(900, admission.token_allowance, config, null, 32, 0));
    try std.testing.expectEqual(@as(usize, 0), nativeGenerationMediaTokenAllowance(&messages, .{ .family = .gemma }));
}

test "video prompt allowance is independent of the image token setting" {
    const messages = [_]Message{.{ .role = "user", .content = "describe", .video_bytes = "clip" }};
    try std.testing.expectEqual(@as(usize, 2848), nativeGenerationMediaTokenAllowance(&messages, .{ .family = .gemma }));
    try std.testing.expectEqual(@as(usize, 2848), nativeGenerationMediaTokenAllowance(&messages, .{ .family = .gemma, .mm_tokens_per_image = 280 }));
    try std.testing.expectEqual(@as(usize, 1120), try nativeGenerationPromptTokenLimit(.{ .family = .gemma, .max_position_embeddings = 4096 }, null, 128, 0, nativeGenerationMediaTokenAllowance(&messages, .{ .family = .gemma })));
    const short = [_]Message{.{ .role = "user", .content = "describe", .video_bytes = @embedFile("../testdata/video/h264-two-pps.mp4") }};
    const config = gpt_mod.Config{ .family = .gemma, .max_position_embeddings = 4096 };
    const actual = try nativeGenerationMediaAdmissionForBackend(std.testing.allocator, "", &short, config, .generic, null);
    try std.testing.expectEqual(@as(usize, 79), actual.token_allowance);
    const limit = try nativeGenerationPromptTokenLimit(config, null, 128, 0, nativeGenerationPreliminaryMediaTokenAllowance(&short, config));
    try std.testing.expectEqual(@as(usize, 1579), try estimateNativeGenerationPromptTokenCount(1500, actual.token_allowance, config, null, 128, 0));
    try std.testing.expectEqual(limit, try estimateNativeGenerationPromptTokenCount(limit - 1, actual.token_allowance, config, null, 128, 0));
    const rendered = try formatMessages(std.testing.allocator, &messages);
    defer std.testing.allocator.free(rendered);
    try std.testing.expect(std.mem.indexOf(u8, rendered, "<|video|> describe") != null);
}

fn usesUnifiedVideoProjector(file: *const @import("../gguf/format.zig").File) bool {
    const kind = @import("../gguf/metadata.zig").View.init(file).getString("clip.vision.projector_type") orelse return false;
    return std.mem.eql(u8, kind, "gemma4uv");
}

fn unifiedVideoVisibilityEnabled(file: *const @import("../gguf/format.zig").File) bool {
    return usesUnifiedVideoProjector(file) and platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_UNIFIED_VIDEO_VISIBILITY");
}

pub const NativeGenerationMediaAdmission = struct {
    token_allowance: usize = 0,
    unified_video_visibility: bool = false,
    host_scratch_bytes: usize = 0,
    backend_scratch_bytes: usize = 0,
    prompt_images: ?qwen3vl_projector.PromptImages = null,
    frame_workspace: qwen3vl_projector.FrameWorkspace = .{},

    pub fn accountVisibility(self: *NativeGenerationMediaAdmission, prompt_tokens: usize) !void {
        if (!self.unified_video_visibility) return;
        const bytes = try gemma4_mm.frameVisibilityMaskBytes(prompt_tokens);
        self.host_scratch_bytes = try std.math.add(usize, self.host_scratch_bytes, try std.math.mul(usize, bytes, 2));
        self.backend_scratch_bytes = try std.math.add(usize, self.backend_scratch_bytes, bytes);
    }

    pub fn imageLimits(self: *const NativeGenerationMediaAdmission) ?qwen3vl_projector.Limits {
        return if (self.prompt_images) |*images| images.limits else null;
    }

    pub fn residentImageWorkspace(self: *const NativeGenerationMediaAdmission, config: gpt_mod.Config, requested_output_tokens: usize, want_publication: bool, upload_limit: ?usize) !qwen3vl_projector.ImageWorkspace {
        const images = if (self.prompt_images) |*prepared| prepared else return .{};
        if (!config.hasQwen35VisionArchitectureContract()) return .{};
        const expanded_limit = try nativeGenerationPromptTokenLimit(config, null, requested_output_tokens, 0, 0);
        return images.workspace(config, expanded_limit, want_publication, upload_limit);
    }
};

/// The fallback owner is selected only without an external projector or the
/// integrated Qwen3-VL architecture contract. Other media owners budget their
/// own routes; do not prepay this owner's credit for those paths.
pub fn fallbackImagePreparationBytes(config: gpt_mod.Config, projector_path: ?[]const u8, media: NativeGenerationMediaAdmission) usize {
    return if (projector_path == null and config.family == .qwen3_5 and !config.hasQwen35VisionArchitectureContract()) media.host_scratch_bytes else 0;
}

pub fn nativeGenerationMediaAdmission(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    messages: []const Message,
    config: gpt_mod.Config,
) !NativeGenerationMediaAdmission {
    return nativeGenerationMediaAdmissionForBackend(allocator, model_dir, messages, config, .generic, null);
}

pub fn nativeGenerationMediaAdmissionForBackend(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    messages: []const Message,
    config: gpt_mod.Config,
    backend: qwen3vl_projector.AdmissionBackend,
    projector_file: ?*const @import("../gguf/format.zig").File,
) !NativeGenerationMediaAdmission {
    return nativeGenerationMediaAdmissionControlled(allocator, model_dir, messages, config, backend, projector_file, .{});
}

pub fn nativeGenerationMediaAdmissionControlled(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    messages: []const Message,
    config: gpt_mod.Config,
    backend: qwen3vl_projector.AdmissionBackend,
    projector_file: ?*const @import("../gguf/format.zig").File,
    control: InferenceExecutionControl,
) !NativeGenerationMediaAdmission {
    return nativeGenerationMediaAdmissionWithInspection(allocator, model_dir, messages, config, backend, projector_file, control, null);
}

pub fn nativeGenerationMediaAdmissionWithInspection(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    messages: []const Message,
    config: gpt_mod.Config,
    backend: qwen3vl_projector.AdmissionBackend,
    projector_file: ?*const @import("../gguf/format.zig").File,
    control: InferenceExecutionControl,
    inspection: ?*@import("embedding_gemma2_video.zig").InspectionScope,
) !NativeGenerationMediaAdmission {
    try control.check();
    const video_bytes = try singleVideoInput(messages);
    if (config.family == .qwen3_vl or config.hasQwen35VisionArchitectureContract()) {
        const images = try collectImagesInPromptOrder(allocator, messages);
        defer allocator.free(images);
        if (images.len == 0) return .{};
        const prepared = try qwen3vl_projector.PromptImages.inspect(images, try qwen3vl_projector.loadPreprocessorLimits(allocator, model_dir, config, backend));
        const projector = try prepared.estimate(config, backend);
        return .{
            .prompt_images = prepared,
            .frame_workspace = projector.frame_workspace,
            // The text encode already contains an image placeholder. Retaining
            // one additional token per image preserves the existing
            // conservative allowance contract while the visual span itself is
            // exact.
            .token_allowance = std.math.add(usize, projector.visual_tokens, images.len) catch
                return error.PromptTooLong,
            .host_scratch_bytes = projector.host_scratch_bytes,
            .backend_scratch_bytes = projector.backend_scratch_bytes,
        };
    }
    if (config.family == .qwen3_5) {
        if (nativeGenerationImageCount(messages) == 0) return .{};
        const images = try collectImagesInPromptOrder(allocator, messages);
        defer allocator.free(images);
        const prep_config = try qwen2vl_mm.loadPreprocessorConfig(allocator, model_dir);
        const image_admission = try qwen2vl_mm.imageAdmission(images, prep_config);
        return .{
            .token_allowance = std.math.add(usize, image_admission.visual_tokens, images.len) catch return error.PromptTooLong,
            .host_scratch_bytes = image_admission.host_working_bytes,
        };
    }
    var admission: NativeGenerationMediaAdmission = .{ .token_allowance = nativeGenerationImageTokenAllowance(messages, config) };
    const work = control.imageWorkControl();
    const audio_control: @import("inference_audio").work_control.Control = .{ .context = work.context, .check_fn = work.check_fn };
    if (projector_file) |file| if (messagesHaveAudio(messages)) {
        const inputs = try collectAudioInPromptOrder(allocator, messages);
        defer allocator.free(inputs);
        admission.token_allowance = try std.math.add(usize, admission.token_allowance, try gemma4_projector.projectedAudioPromptTokenAllowance(allocator, file, inputs, audio_control));
    };
    // CUDA decodes on the device. Portable decoding runs in host memory, and
    // CUDA's fallback to it admits that memory only when the fallback happens.
    if (video_bytes) |bytes| {
        // Malformed inputs retain the decoder's detailed diagnostic. The
        // scheduling estimate is permitted to be conservative in that case.
        if (backend == .cuda) if (projector_file) |file| {
            admission.unified_video_visibility = unifiedVideoVisibilityEnabled(file);
        };
        admission.token_allowance +|= gemma4_video.promptAllowance(allocator, bytes, control, inspection) catch |err| switch (err) {
            error.OutOfMemory, error.VideoInputTooLarge, error.Cancelled, error.Canceled, error.Timeout, error.DeadlineExceeded => return err,
            else => gemma4_video.token_allowance,
        };
        if (projector_file) |file| if (try gemma4_video.soundtrack(bytes, file, control)) |track| {
            admission.host_scratch_bytes = @import("inference_audio").default_decode_working_bytes;
            const extra = try gemma4_projector.projectedAudioPromptTokenAllowance(allocator, file, &.{track}, audio_control);
            admission.token_allowance = try std.math.add(usize, admission.token_allowance, extra);
        };
        if (backend != .cuda) {
            const reserved = try gemma4_video.reservationControlled(bytes, control);
            admission.host_scratch_bytes = @max(admission.host_scratch_bytes, reserved.host_bytes);
            admission.backend_scratch_bytes = reserved.surface_bytes;
        }
    }
    return admission;
}

fn singleVideoInput(messages: []const Message) !?[]const u8 {
    var video: ?[]const u8 = null;
    for (messages) |message| if (message.video_bytes) |bytes| {
        if (video != null) return error.VideoLimitExceeded;
        video = bytes;
    };
    return video;
}

test "native generation rejects multiple videos before sizing scratch" {
    const messages = [_]Message{
        .{ .role = "user", .content = "first", .video_bytes = "invalid" },
        .{ .role = "user", .content = "second", .video_bytes = "invalid" },
    };
    try std.testing.expectError(error.VideoLimitExceeded, nativeGenerationMediaAdmissionWithInspection(
        std.testing.allocator,
        "",
        &messages,
        .{ .family = .gemma },
        .cuda,
        null,
        .{},
        null,
    ));
}

/// Media allowance that can safely constrain the text-only encode before
/// dynamic image preprocessing determines the exact expanded prompt length.
pub fn nativeGenerationPreliminaryMediaTokenAllowance(messages: []const Message, config: gpt_mod.Config) usize {
    if (config.family == .qwen3_5 or config.family == .qwen3_vl or config.usesGemma4Channels()) return 0;
    return nativeGenerationImageTokenAllowance(messages, config);
}

fn nativeGenerationImageTokenAllowance(messages: []const Message, config: gpt_mod.Config) usize {
    const rows: usize = if (config.usesGemma4Channels()) gemma4_projector.default_max_image_tokens else config.mm_tokens_per_image;
    return if (rows == 0) 0 else nativeGenerationImageCount(messages) *| (rows +| 1);
}

fn nativeGenerationImageCount(messages: []const Message) usize {
    var image_count: usize = 0;
    for (messages) |message| {
        if (message.content_parts) |parts| {
            for (parts) |part| switch (part) {
                .image => image_count +|= 1,
                else => {},
            };
        } else if (message.image_bytes) |images| {
            image_count +|= images.len;
        }
    }
    return image_count;
}

pub fn userFacingErrorMessage(err: anyerror) []const u8 {
    return switch (err) {
        error.AudioInputTooLong => "audio input is too long for the Gemma4 direct audio projector; trim the clip or raise clip.audio.max_tokens in the projector metadata",
        else => @errorName(err),
    };
}

pub const SpeculationPolicy = enum {
    auto,
    force,
    off,

    pub fn name(self: SpeculationPolicy) []const u8 {
        return switch (self) {
            .auto => "auto",
            .force => "force",
            .off => "off",
        };
    }
};

pub fn parseSpeculationPolicy(raw: []const u8) ?SpeculationPolicy {
    if (std.mem.eql(u8, raw, "auto")) return .auto;
    if (std.mem.eql(u8, raw, "force")) return .force;
    if (std.mem.eql(u8, raw, "off")) return .off;
    return null;
}

pub const SpeculationCalibration = enum {
    none,
    probe,
    positive,

    pub fn name(self: SpeculationCalibration) []const u8 {
        return switch (self) {
            .none => "none",
            .probe => "probe",
            .positive => "positive",
        };
    }
};

pub fn parseSpeculationCalibration(raw: []const u8) ?SpeculationCalibration {
    if (std.mem.eql(u8, raw, "none") or std.mem.eql(u8, raw, "off")) return .none;
    if (std.mem.eql(u8, raw, "probe") or std.mem.eql(u8, raw, "calibrate")) return .probe;
    if (std.mem.eql(u8, raw, "positive") or std.mem.eql(u8, raw, "calibrated")) return .positive;
    return null;
}

pub const token_logprobs = @import("token_logprobs.zig");
const grounding_limit = @import("../readers/grounding_limit.zig");

fn tinyGroundingInput(messages: []const Message) bool {
    if (messages.len != 1) return false;
    const images = messages[0].image_bytes orelse return false;
    if (images.len != 1) return false;
    const info = @import("antfly_image").inspectEncoded(images[0]) catch return false;
    return @max(info.width, info.height) <= 160;
}

test "grounded OCR limits the zero probe to one known small image" {
    const a = std.testing.allocator;
    const pixels: [161 * 4]u8 = @splat(0);
    const tiny = try @import("antfly_image").png.encodeRgba(a, 160, 1, pixels[0 .. 160 * 4]);
    defer a.free(tiny);
    const wide = try @import("antfly_image").png.encodeRgba(a, 161, 1, &pixels);
    defer a.free(wide);
    var msg: Message = .{ .role = "user", .content = "grounding", .image_bytes = &.{tiny} };
    try std.testing.expect(tinyGroundingInput(&.{msg}));
    try std.testing.expect(!tinyGroundingInput(&.{ msg, msg }));
    msg.image_bytes = &.{ tiny, tiny };
    try std.testing.expect(!tinyGroundingInput(&.{msg}));
    msg.image_bytes = &.{wide};
    try std.testing.expect(!tinyGroundingInput(&.{msg}));
    msg.image_bytes = &.{"bad"};
    try std.testing.expect(!tinyGroundingInput(&.{msg}));
}

pub const GenerationConfig = struct {
    /// Internal reader policy. No effect on chat or unconstrained generation.
    grounded_read: bool = false,
    tiny_grounding_input: bool = false,
    token_observer: ?token_logprobs.Observer = null,
    max_tokens: i32 = 256,
    temperature: f32 = 0,
    top_p: f32 = 0,
    top_k: i32 = 0,
    min_p: f32 = 0,
    repetition_penalty: f32 = 1.0,
    frequency_penalty: f32 = 0,
    presence_penalty: f32 = 0,
    prefill_chunk_size: usize = 0,
    /// Borrowed immutable geometry produced by scheduler + memory admission.
    /// Empty preserves the scalar legacy path for embedders that do not yet
    /// participate in server admission.
    prefill_chunk_plan: ?runtime.scheduler.native_generate.PrefillChunkPlan = null,
    /// Grammar constraint mode. null = no constraint, "json" = JSON mode.
    grammar: ?[]const u8 = null,
    /// Path to a smaller draft model for speculative decoding. When set, the
    /// draft model generates `speculative_k` candidate tokens that are then
    /// verified by the target model in a single forward pass.
    draft_model: ?[]const u8 = null,
    /// Propose from committed text in this request. Mutually exclusive with draft_model.
    prompt_lookup: bool = false,
    /// Number of candidate tokens the draft model proposes per speculation
    /// round (default 4).
    speculative_k: u32 = 4,
    /// True when speculative decoding was requested even if policy prevents
    /// loading or using the draft backend.
    speculation_requested: bool = false,
    /// Speculation is expected to run as planned rounds
    /// (`plannedSpeculationRequested`); storage may then keep only the
    /// sliding window.
    planned_speculation: bool = false,
    /// Production policy for speculative decoding when a draft model is present.
    speculation_policy: SpeculationPolicy = .auto,
    /// Measurement and tests: adaptive planned rounds start from zero
    /// acceptance, so the request alternates plain steps and probe rounds.
    speculation_plain_first: bool = false,
    /// Measurement: planned rounds run one at a time instead of launching
    /// the next before the current one is read.
    speculation_unpipelined: bool = false,
    /// Measurement: a forced draft on the planned route runs planned rounds
    /// (`plannedRoundsRequested`) instead of planned greedy decode.
    planned_rounds: bool = false,
    /// Explicit calibration state for auto speculative decoding. Unknown Gemma4
    /// MTP buckets stay target-only unless callers opt into probing or provide
    /// a previously positive calibration result.
    speculation_calibration: SpeculationCalibration = .none,
    /// KV cache quantization format override. null = auto-select based on backend.
    cache_dtype: ?[]const u8 = null,
    /// KV cache compaction ratio after prefill. null = no compaction.
    /// 0.02 = 50x compression, 0.1 = 10x compression.
    cache_compaction_ratio: ?f32 = null,
    kv_cache_mode: KvCacheMode = .exact_hybrid,
    /// Honor a caller's explicit KV policy even if the resident worker has
    /// opted into experimental attention matching for requests with no policy.
    kv_cache_mode_explicit: bool = false,
    kv_cache_version: KvCacheVersion = .v1,
    /// Absolute token spans that lossy selection must retain (system prompt,
    /// tool schema, and any unresolved tool-call exchange).
    kv_protected_spans: []const runtime.kv.selection.ProtectedSpan = &.{},
    /// Internal admission ceiling covering selected device rows, one staged
    /// donor, bounded host key/scoring scratch, and all Q capture rings.
    kv_selection_peak_limit_bytes: usize = 1024 * 1024 * 1024,
    prompt_cache_enabled: bool = false,
    prompt_cache_key: ?[]const u8 = null,
    /// Benchmark/compatibility mode: continue decoding when the model emits an
    /// EOS token. Defaults to production stop-on-EOS behavior.
    ignore_eos: bool = false,
    /// Optional chat-template reasoning control. Null preserves the model's
    /// default; false asks templates that support `enable_thinking` to open a
    /// public/final response channel directly.
    enable_thinking: ?bool = null,
    reasoning_effort: ?std.json.Value = null,
    /// Writes deterministic Qwen3-VL preprocessing/expansion evidence for an
    /// offline qualification harness. Ordinary serving must leave this null.
    qwen3vl_parity_json_path: ?[]const u8 = null,
    /// Optional canonical little-endian f32 patch payload paired with the
    /// Qwen3-VL parity JSON. Requires qwen3vl_parity_json_path.
    qwen3vl_parity_patch_path: ?[]const u8 = null,
    /// Optional canonical little-endian f32 logits for the final Qwen3-VL
    /// prefill row. Qualification-only; requires qwen3vl_parity_json_path.
    qwen3vl_parity_logits_path: ?[]const u8 = null,
};

pub const KvCacheMode = enum {
    exact_hybrid,
    select_v1,
};

pub const KvCacheVersion = enum {
    v1,
};

/// Promotion requires Metal device qualification for the complete pipeline:
/// post-RoPE query capture, deterministic scoring, transactional repack, and
/// token/logit parity across prefill and decode. Source support remains
/// callable behind tests, but production admission stays closed until then.
/// Set only by an in-process Metal qualification harness. It is deliberately
/// absent from request/API configuration, so untrusted callers cannot bypass
/// production admission while parity and memory evidence is being collected.
pub var select_v1_qualification_override: bool = false;
pub var select_v1_gpu_oracle: bool = false;
/// Qualification-only opt-in for sampled/grammar decode over the exact SWA
/// ring. It is deliberately unavailable in request configuration.
pub var exact_hybrid_sampled_ring_qualification_override: bool = false;

pub fn selectV1RuntimeQualified() bool {
    return select_v1_qualification_override;
}

/// Conservative upper bound for select_v1 residency and compaction
/// transients, callable by serving admission before request KV allocation.
pub fn selectedV1PeakBytes(config: gpt_mod.Config, dtype: runtime.kv.pool.KvDType) !usize {
    return decoder_storage.selectedPeakBytes(config, dtype, select_v1_gpu_oracle);
}

test "select_v1 public peak estimate includes dtype-sensitive donor residency" {
    const config = gpt_mod.Config{
        .family = .gemma,
        .num_hidden_layers = 10,
        .num_kv_shared_layers = 5,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .num_global_key_value_heads = 2,
        .global_head_dim = 512,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
    };
    const f16_peak = try selectedV1PeakBytes(config, .f16);
    const f32_peak = try selectedV1PeakBytes(config, .f32);
    try std.testing.expect(f16_peak > 0);
    try std.testing.expect(f32_peak > f16_peak);
}

test "select_v1 generation policy remains fail closed before qualification" {
    try validateKvCachePolicy(.{});
    try std.testing.expectError(error.UnsupportedKvCachePolicy, validateKvCachePolicy(.{ .kv_cache_mode = .select_v1 }));
    try std.testing.expectError(error.IncompatibleKvCachePolicy, validateKvCachePolicy(.{
        .kv_cache_mode = .select_v1,
        .prompt_cache_enabled = true,
    }));
}

test "select_v1 query capture replaces chunk tails and deduplicates retries" {
    const allocator = std.testing.allocator;
    var state = NativeDecodeState.initContiguous(allocator);
    defer state.deinit();
    state.selection_capture_enabled = true;
    const chunk = try allocator.alloc(f32, runtime.kv.selection.defaults.query_horizon * 2);
    defer allocator.free(chunk);
    @memset(chunk, 1);
    try NativeDecodeState.captureSelectionQueries(&state, 3, 7, 448, 1, 2, chunk);
    try NativeDecodeState.captureSelectionQueries(&state, 3, 7, 960, 1, 2, chunk);
    try std.testing.expectEqual(@as(usize, 1), state.selection_queries.items.len);
    var entry = &state.selection_queries.items[0];
    try std.testing.expectEqual(@as(u64, 960), entry.positions.items[0]);
    try std.testing.expectEqual(@as(u64, 1023), entry.positions.items[63]);

    const one = [_]f32{ 2, 3 };
    try NativeDecodeState.captureSelectionQueries(&state, 3, 7, 1024, 1, 2, &one);
    try std.testing.expectEqual(@as(u64, 961), entry.positions.items[0]);
    try std.testing.expectEqual(@as(u64, 1024), entry.positions.items[63]);
    try NativeDecodeState.captureSelectionQueries(&state, 3, 7, 1024, 1, 2, &one);
    try std.testing.expectEqual(@as(usize, 64), entry.positions.items.len);
    try std.testing.expectEqualSlices(f32, &one, entry.values.items[entry.values.items.len - 2 ..]);
}

fn validateKvCachePolicy(config: GenerationConfig) !void {
    if (config.kv_cache_version != .v1) return error.UnsupportedKvCachePolicy;
    if (config.kv_cache_mode == .select_v1) {
        if (config.cache_compaction_ratio != null or config.prompt_cache_enabled or config.speculation_requested or config.draft_model != null)
            return error.IncompatibleKvCachePolicy;
        if (!selectV1RuntimeQualified()) return error.UnsupportedKvCachePolicy;
    }
}

pub const GenerationKvRoute = decoder_storage.Route;
pub const generationPagedKvRoute = decoder_storage.pagedRoute;

const generationKvCapacityPolicy = decoder_storage.capacityPolicy;

/// Resolves the KV geometry that both request admission and execution must use.
/// Keeping this decision route-scoped prevents a caller from budgeting a
/// different cache layout than the whole-model runtime will allocate.
pub fn generationKvCapacityPolicyForRoute(
    route: GenerationKvRoute,
    model_config: gpt_mod.Config,
    generation_config: GenerationConfig,
    kv_dtype: runtime.kv.pool.KvDType,
) runtime.tier.memory.GenerationKvCapacityPolicy {
    return decoder_storage.routeCapacityPolicy(route, model_config, decoderStorageRequest(generation_config), kv_dtype, exact_hybrid_sampled_ring_qualification_override);
}

/// Parsed chat template for rendering messages via Jinja2.
pub const ChatTemplate = struct {
    template: jinja.Template,
    bos_token: []const u8,
    eos_token: []const u8,
    unk_token: []const u8,
    pad_token: []const u8,

    pub fn init(
        allocator: std.mem.Allocator,
        source: []const u8,
        bos_token: []const u8,
        eos_token: []const u8,
        unk_token: []const u8,
        pad_token: []const u8,
    ) !ChatTemplate {
        return .{
            .template = try jinja.Template.initHuggingFace(allocator, source),
            .bos_token = bos_token,
            .eos_token = eos_token,
            .unk_token = unk_token,
            .pad_token = pad_token,
        };
    }

    pub const ApplyOptions = struct {
        video_text_separator: []const u8 = " ",
        add_generation_prompt: bool = true,
        enable_thinking: ?bool = null,
    };

    pub fn apply(self: *const ChatTemplate, allocator: std.mem.Allocator, messages: []const Message, add_generation_prompt: bool) ![]u8 {
        return self.applyWithOptions(allocator, messages, .{
            .add_generation_prompt = add_generation_prompt,
        });
    }

    pub fn applyWithOptions(self: *const ChatTemplate, allocator: std.mem.Allocator, messages: []const Message, options: ApplyOptions) ![]u8 {
        // Rendering builds a tree of temporary Jinja values and strings. Keep
        // those allocations in a request-local arena and return only the
        // duplicated result to the caller's allocator.
        var render_arena = std.heap.ArenaAllocator.init(allocator);
        defer render_arena.deinit();
        const arena = render_arena.allocator();

        // Convert Message into jinja.ChatMessage, preserving structured
        // image/text parts when available for multimodal chat templates.
        const chat_msgs = try arena.alloc(jinja.ChatMessage, messages.len);
        for (messages, 0..) |m, i| {
            if (m.video_bytes != null and m.content_parts != null) return error.UnsupportedMixedVideoInput;
            var parts: ?[]const jinja.ChatContentPart = null;
            if (m.content_parts) |message_parts| {
                const chat_parts = try arena.alloc(jinja.ChatContentPart, message_parts.len);
                for (message_parts, 0..) |part, part_idx| {
                    chat_parts[part_idx] = switch (part) {
                        .text => |text| .{ .text = text },
                        .image => .image,
                        .audio => .audio,
                    };
                }
                parts = chat_parts;
            } else if (m.video_bytes == null and (m.hasImages() or m.hasAudio())) {
                const images = m.image_bytes orelse &.{};
                const clips = m.audio_bytes orelse &.{};
                const chat_parts = try arena.alloc(jinja.ChatContentPart, images.len + clips.len + 1);
                for (chat_parts[0..images.len]) |*part| part.* = .image;
                for (chat_parts[images.len..][0..clips.len]) |*part| part.* = .audio;
                chat_parts[chat_parts.len - 1] = .{ .text = m.content };
                parts = chat_parts;
            }
            chat_msgs[i] = .{
                .role = m.role,
                .content = if (m.video_bytes != null) try std.mem.concat(arena, u8, &(try m.videoPromptParts(options.video_text_separator))) else m.content,
                .parts = parts,
                .content_is_null = m.content_is_null,
                .tool_calls = m.tool_calls,
                .tool_call_id = m.tool_call_id,
            };
        }

        var ctx = try jinja.chatTemplateContext(arena, chat_msgs, .{
            .add_generation_prompt = options.add_generation_prompt,
            .bos_token = self.bos_token,
            .eos_token = self.eos_token,
            .unk_token = self.unk_token,
            .pad_token = self.pad_token,
            .enable_thinking = options.enable_thinking,
        });

        const result = try self.template.render(arena, &ctx);
        return try allocator.dupe(u8, result);
    }

    pub fn deinit(self: *ChatTemplate) void {
        self.template.deinit();
    }
};

test "native checkpoint exact host plan sizes Gemma4 E4B and preserves the release ceiling" {
    if (comptime !build_options.enable_cuda and !runtime.kv.attention_match_host_fit.available) return error.SkipZigTest;
    const config: gpt_mod.Config = .{
        .family = .gemma,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .sliding_window = 512,
        .num_kv_shared_layers = 18,
        .ple_hidden_size = 256,
        .vocab_size = 262144,
        .max_position_embeddings = 131072,
    };
    const small = try decoder_checkpoint.PrepareRequest.hostPlan(config, 8189, .f16);
    const large = try decoder_checkpoint.PrepareRequest.hostPlan(config, 32752, .f16);
    const boundary = try decoder_checkpoint.PrepareRequest.hostPlan(config, 32768, .f16);
    for ([_]usize{ 8189, 32752, 32768 }) |tokens| {
        const fp16 = try decoder_checkpoint.PrepareRequest.hostPlan(config, tokens, .f16);
        const rotated = try decoder_checkpoint.PrepareRequest.hostPlan(config, tokens, .rotated4);
        try std.testing.expectEqual(fp16.source_bytes, rotated.source_bytes);
        try std.testing.expect(rotated.head_workspace_bytes > fp16.head_workspace_bytes);
        try std.testing.expect(rotated.fit_bytes <= decoder_checkpoint.PrepareRequest.max_transient_host_bytes);
        try std.testing.expect(rotated.workers <= fp16.workers);
        try std.testing.expectEqual(rotated.fit_bytes + decoder_checkpoint.PrepareRequest.auxiliary_host_bytes, rotated.reservation_bytes);
    }
    // Independently counted exact f32 host state: 24 donors, 48 heads,
    // eight global heads and forty local heads, including all metadata.
    const source = (32752 + 262144 + 42) * @as(usize, 4) +
        24 * @sizeOf(runtime.kv.attention_match_checkpoint.Donor) +
        48 * @sizeOf(runtime.kv.attention_match_checkpoint.Head) +
        8 * 32752 * (20 + 512 * 8) + 40 * 512 * (20 + 256 * 8);
    try std.testing.expectEqual(source, large.source_bytes);
    try std.testing.expect(small.fit_bytes < large.fit_bytes);
    try std.testing.expect(large.fit_bytes < boundary.fit_bytes);
    try std.testing.expect(boundary.fit_bytes <= decoder_checkpoint.PrepareRequest.max_transient_host_bytes);
    try std.testing.expectEqual(@as(usize, 4), small.workers);
    try std.testing.expect(large.workers > 0 and large.workers < decoder_checkpoint.PrepareRequest.fit_workers);
    // Another worst-case retry worker would exceed the unchanged ceiling.
    try std.testing.expect(large.fit_bytes + large.head_workspace_bytes > decoder_checkpoint.PrepareRequest.max_transient_host_bytes);
    // The live-host capacity observed in the failed campaign remains unchanged.
    try std.testing.expect(large.reservation_bytes < 4_153_092_096);
    try std.testing.expectEqual(large.fit_bytes + decoder_checkpoint.PrepareRequest.auxiliary_host_bytes, large.reservation_bytes);
    try std.testing.expectError(error.CompactionQueryLimit, decoder_checkpoint.PrepareRequest.hostPlan(config, 32769, .f16));
    try std.testing.expectError(error.CompactionQueryLimit, decoder_checkpoint.PrepareRequest.hostPlan(config, 1, .f16));
    var wider = config;
    wider.num_key_value_heads = 4;
    try std.testing.expectError(error.KvCheckpointLimit, decoder_checkpoint.PrepareRequest.hostPlan(wider, 32752, .f16));
    std.debug.print("native_checkpoint_host_plan_fixture tokens=32752 source_bytes={d} head_workspace_bytes={d} fit_bytes={d} reservation_bytes={d} workers={d}\n", .{ large.source_bytes, large.head_workspace_bytes, large.fit_bytes, large.reservation_bytes, large.workers });
}

/// The pipeline retires decoded host arrays after successful GPU restoration.
/// On failure the request scope still owns and releases them.
pub const NativeCheckpointResume = struct {
    checkpoint: ?runtime.kv.attention_match_checkpoint.Owned = null,
    restored_tokens: usize = 0,
    appended_tokens: usize = 0,
    pub fn deinit(self: *@This()) void {
        if (self.checkpoint) |*saved| saved.deinit();
        self.checkpoint = null;
    }
};

pub const GenerationResult = struct {
    text: []const u8,
    reasoning_text: ?[]const u8 = null,
    native_tool_calls: ?[]@import("tool_parser.zig").ToolCall = null,
    token_ids: ?[]i32 = null,
    prompt_tokens: usize = 0,
    tokens_used: usize,
    finish_reason: []const u8,
    cached_prompt_tokens: usize = 0,
    timing_ms: ?GenerationTimingMs = null,
    speculative: ?SpeculativeDecodeStats = null,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *GenerationResult) void {
        self.allocator.free(self.text);
        if (self.reasoning_text) |reasoning| self.allocator.free(reasoning);
        if (self.native_tool_calls) |calls| @import("tool_parser.zig").freeToolCalls(self.allocator, calls);
        if (self.token_ids) |ids| self.allocator.free(ids);
    }
};

/// Bounded diagnostics survive failures without retaining prompts or output.
const GenerationFailureTrace = struct {
    const Phase = enum { prompt_format, tokenize, multimodal_prepare, runtime_prepare, prefill, decode, text_decode };
    enabled: bool = false,
    phase: Phase = .prompt_format,
    started_ns: u64 = 0,
    phase_started_ns: u64 = 0,
    elapsed_ns: [7]u64 = @splat(0),
    decoded_tokens: usize = 0,

    fn init(enabled: bool) @This() {
        const now = if (enabled) platform.time.monotonicNs() else 0;
        return .{ .enabled = enabled, .started_ns = now, .phase_started_ns = now };
    }
    fn mark(self: *@This(), phase: Phase) void {
        if (self.enabled) self.markAt(phase, platform.time.monotonicNs());
    }
    fn markAt(self: *@This(), phase: Phase, now: u64) void {
        self.elapsed_ns[@backingInt(self.phase)] +|= now -| self.phase_started_ns;
        self.phase = phase;
        self.phase_started_ns = now;
    }
    fn format(self: @This(), buffer: []u8, err: anyerror, now: u64) ![]const u8 {
        var totals = self.elapsed_ns;
        totals[@backingInt(self.phase)] +|= now -| self.phase_started_ns;
        return std.fmt.bufPrint(buffer, "generate_failure error={s} phase={s} total_ms={d} prompt_format_ms={d} tokenize_ms={d} multimodal_prepare_ms={d} runtime_prepare_ms={d} prefill_ms={d} decode_ms={d} text_decode_ms={d} decoded_tokens={d}", .{
            @errorName(err),                @tagName(self.phase),           (now -| self.started_ns) / std.time.ns_per_ms,
            totals[0] / std.time.ns_per_ms, totals[1] / std.time.ns_per_ms, totals[2] / std.time.ns_per_ms,
            totals[3] / std.time.ns_per_ms, totals[4] / std.time.ns_per_ms, totals[5] / std.time.ns_per_ms,
            totals[6] / std.time.ns_per_ms, self.decoded_tokens,
        });
    }
    fn report(self: @This(), err: anyerror) void {
        if (!self.enabled) return;
        var buffer: [640]u8 = undefined;
        const line = self.format(&buffer, err, platform.time.monotonicNs()) catch return;
        std.debug.print("{s}\n", .{line});
    }
};

pub const GenerationTimingMs = struct {
    /// Elapsed until the first visible streaming delta, when observed by the CLI.
    first_delta: ?u64 = null,
    prompt_format: u64 = 0,
    tokenize: u64 = 0,
    /// Image/audio collection, preprocessing, projector execution, and
    /// construction of the expanded multimodal prompt embeddings.
    multimodal_prepare: u64 = 0,
    runtime_prepare: u64 = 0,
    prefill: u64 = 0,
    decode: u64 = 0,
    text_decode: u64 = 0,
    total: u64 = 0,

    /// Round cumulative milestones, then subtract adjacent boundaries. This
    /// keeps the exclusive phases additive even for sub-millisecond stages.
    fn fromElapsedMs(milestones: [7]u64) GenerationTimingMs {
        var elapsed = milestones;
        for (1..elapsed.len) |i| elapsed[i] = @max(elapsed[i], elapsed[i - 1]);
        return .{
            .prompt_format = elapsed[0],
            .tokenize = elapsed[1] - elapsed[0],
            .multimodal_prepare = elapsed[2] - elapsed[1],
            .runtime_prepare = elapsed[3] - elapsed[2],
            .prefill = elapsed[4] - elapsed[3],
            .decode = elapsed[5] - elapsed[4],
            .text_decode = elapsed[6] - elapsed[5],
            .total = elapsed[6],
        };
    }
};

test "generation timing excludes detokenization from decode and reconciles rounded phases" {
    const timing = GenerationTimingMs.fromElapsedMs(.{ 0, 1, 1, 2, 10, 23, 26 });
    try std.testing.expectEqual(@as(u64, 13), timing.decode);
    try std.testing.expectEqual(@as(u64, 3), timing.text_decode);
    try std.testing.expectEqual(@as(u64, 0), timing.multimodal_prepare);
    try std.testing.expectEqual(timing.total, timing.prompt_format + timing.tokenize +
        timing.multimodal_prepare + timing.runtime_prepare + timing.prefill +
        timing.decode + timing.text_decode);
}

pub const MtpQualityStats = struct {
    mismatches: usize = 0,
    mismatches_with_assistant_logits: usize = 0,
    target_in_assistant_top2: usize = 0,
    target_in_assistant_top4: usize = 0,
    target_in_assistant_top8: usize = 0,
    draft_in_target_top2: usize = 0,
    format_or_control_misses: usize = 0,
    near_tie_misses: usize = 0,
    confident_misses: usize = 0,
    assistant_target_margin_sum: f32 = 0,

    pub fn merge(self: *MtpQualityStats, other: MtpQualityStats) void {
        self.mismatches += other.mismatches;
        self.mismatches_with_assistant_logits += other.mismatches_with_assistant_logits;
        self.target_in_assistant_top2 += other.target_in_assistant_top2;
        self.target_in_assistant_top4 += other.target_in_assistant_top4;
        self.target_in_assistant_top8 += other.target_in_assistant_top8;
        self.draft_in_target_top2 += other.draft_in_target_top2;
        self.format_or_control_misses += other.format_or_control_misses;
        self.near_tie_misses += other.near_tie_misses;
        self.confident_misses += other.confident_misses;
        self.assistant_target_margin_sum += other.assistant_target_margin_sum;
    }

    pub fn averageAssistantTargetMargin(self: MtpQualityStats) f32 {
        if (self.mismatches_with_assistant_logits == 0) return 0;
        return self.assistant_target_margin_sum / @as(f32, @floatFromInt(self.mismatches_with_assistant_logits));
    }
};

pub const MtpProfileStats = struct {
    enabled: bool = false,
    sync_enabled: bool = false,
    draft_steps: usize = 0,
    cached_target_seeds: usize = 0,
    resident_draft_steps: usize = 0,
    host_draft_steps: usize = 0,
    target_verify_calls: usize = 0,
    target_verify_rows: usize = 0,
    target_verify_argmax_calls: usize = 0,
    target_verify_argmax_rows: usize = 0,
    target_verify_argmax_batched_calls: usize = 0,
    target_verify_argmax_syncs: usize = 0,
    dedicated_runtime_hits: usize = 0,
    dedicated_runtime_fallbacks: usize = 0,
    device_verify_commit_hits: usize = 0,
    device_verify_commit_fallbacks: usize = 0,
    device_verify_commit_result_downloads: usize = 0,
    target_choice_downloads: usize = 0,
    commit_forwards_required: usize = 0,
    commit_forwards_avoided: usize = 0,
    accepted_hidden_reuse_rows: usize = 0,
    activation_copies: usize = 0,
    materializations: usize = 0,
    materialization_hidden_only_hits: usize = 0,
    materialization_hidden_only_fallbacks: usize = 0,
    correction_materializations: usize = 0,
    bonus_materializations: usize = 0,
    deferred_materializations: usize = 0,
    pending_flushes: usize = 0,
    bonus_skips: usize = 0,
    fallback_calls: usize = 0,
    draft_embedding_cache_hits: usize = 0,
    draft_embedding_cache_misses: usize = 0,
    draft_embedding_cache_inserts: usize = 0,
    draft_embedding_cache_evictions: usize = 0,
    draft_embedding_cache_disabled: usize = 0,
    draft_target_embedding_cross_copies: usize = 0,
    draft_token_ns: u64 = 0,
    draft_target_embedding_ns: u64 = 0,
    draft_concat_ns: u64 = 0,
    draft_preprojection_ns: u64 = 0,
    draft_assistant_ns: u64 = 0,
    draft_postprojection_ns: u64 = 0,
    draft_argmax_ns: u64 = 0,
    draft_lm_head_ns: u64 = 0,
    draft_selection_ns: u64 = 0,
    target_verify_ns: u64 = 0,
    activation_copy_ns: u64 = 0,
    materialization_ns: u64 = 0,
    fallback_ns: u64 = 0,
};

pub const SpeculativeDecodeStats = struct {
    pub const PolicyDecision = enum {
        inactive,
        active,
        forced,
        disabled_off,
        disabled_unavailable,
        disabled_uncalibrated,
        disabled_low_acceptance,
        disabled_zero_match,
        disabled_slow,
        disabled_insufficient_probe,

        pub fn name(self: PolicyDecision) []const u8 {
            return switch (self) {
                .inactive => "inactive",
                .active => "active",
                .forced => "forced",
                .disabled_off => "disabled_off",
                .disabled_unavailable => "disabled_unavailable",
                .disabled_uncalibrated => "disabled_uncalibrated",
                .disabled_low_acceptance => "disabled_low_acceptance",
                .disabled_zero_match => "disabled_zero_match",
                .disabled_slow => "disabled_slow",
                .disabled_insufficient_probe => "disabled_insufficient_probe",
            };
        }
    };

    speculation_policy: SpeculationPolicy = .auto,
    speculation_calibration: SpeculationCalibration = .none,
    /// Tokens planned rounds left to plain planned greedy steps, where the
    /// adaptive draft length found drafting slower.
    planned_plain_tokens: usize = 0,
    /// Planned rounds launched behind another round whose prediction (every
    /// draft kept) held, and that did not.
    planned_pipeline_hits: usize = 0,
    planned_pipeline_misses: usize = 0,
    speculation_policy_decision: PolicyDecision = .inactive,
    draft_source: []const u8 = "model",
    lookup_attempts: usize = 0,
    lookup_hits: usize = 0,
    device_verification_passes: usize = 0,
    lookup_ns: u64 = 0,
    verification_ns: u64 = 0,
    fallback_reason: ?[]const u8 = null,
    rounds: usize = 0,
    drafted_tokens: usize = 0,
    matched_draft_tokens: usize = 0,
    accepted_tokens: usize = 0,
    correction_tokens: usize = 0,
    bonus_tokens: usize = 0,
    adaptive_fallbacks: usize = 0,
    mtp_enabled: bool = false,
    mtp_disabled_reason: ?[]const u8 = null,
    mtp_graph_replay_status: []const u8 = "off",
    mtp_acceptance_gate_fallbacks: usize = 0,
    mtp_quality: MtpQualityStats = .{},
    mtp_profile: MtpProfileStats = .{},

    pub fn rejectedDraftTokens(self: SpeculativeDecodeStats) usize {
        return self.drafted_tokens -| self.matched_draft_tokens;
    }

    pub fn acceptancePermille(self: SpeculativeDecodeStats) usize {
        if (self.drafted_tokens == 0) return 0;
        return (self.matched_draft_tokens * 1000) / self.drafted_tokens;
    }
};

/// Streaming token callback. Called with each decoded text delta.
/// Return `true` to continue generation, `false` to stop early.
pub const TokenCallback = *const fn (ctx: *anyopaque, token_text: []const u8) bool;

fn emitCompletedStreamingText(ctx: *anyopaque, on_token: TokenCallback, text: []const u8) bool {
    return on_token(ctx, text);
}

/// Reconcile the final buffered projection with deltas already emitted. This
/// preserves fail-closed streaming while supporting checkpoints that reveal
/// the public answer only through the bare-channel-close convention: their
/// content is emitted once generation proves that no later explicit header
/// supersedes it.
fn emitCompletedProjectionDelta(
    state: *const StreamingTextState,
    ctx: *anyopaque,
    on_token: TokenCallback,
    completed_text: []const u8,
) bool {
    if (!std.mem.startsWith(u8, completed_text, state.emitted_text)) return true;
    const delta = completed_text[state.emitted_text.len..];
    if (delta.len == 0) return true;
    return emitCompletedStreamingText(ctx, on_token, delta);
}

const StreamingTextState = struct {
    token_table: ?*const grammar_mod.TokenByteTable = null,
    emitted_text: []u8,
    canonical: ?Gemma4Projection = null,
    /// Set from the model contract, independently of tokenizer resolution.
    /// A channel-aware model must never fall back to decoding its raw generated
    /// tokens merely because one of the protocol tokens is missing or malformed.
    final_channel_required: bool = false,
    /// The prompt itself may already have opened the public final channel.
    /// Projection still remains active so a later channel/turn boundary can
    /// never expose private or malformed continuation text.
    final_channel_preopened: bool = false,
    final_channel_end_token_id: ?i32 = null,
    /// Exact token sequence for `<|channel>final\n<channel|>`. A bare
    /// `<channel|>` also terminates private/intermediate channel headers, so it
    /// is not sufficient evidence that subsequent content is public.
    final_channel_header_token_ids: []const i32 = &.{},
    channel_start_token_id: ?i32 = null,
    turn_end_token_id: ?i32 = null,
    inspected_token_count: usize = 0,
    final_channel_content_start: ?usize = null,
    final_channel_content_end: ?usize = null,
    saw_final_channel: bool = false,
};

const gemma4_thought_channel_prompt_suffix = "<|channel>thought\n<channel|>";
const gemma4_final_channel_prompt_suffix = "<|channel>final\n<channel|>";

/// Canonical Gemma 4 has ordinary public answer text and an optional thought
/// block. Older caller-supplied final-channel prompts retain their legacy
/// fail-closed projection; only recognized canonical continuations opt in.
pub fn canonicalGemma4Prompt(prompt: []const u8) ?bool {
    const trimmed = std.mem.trimEnd(u8, prompt, &std.ascii.whitespace);
    if (std.mem.endsWith(u8, trimmed, "<|channel>thought")) return true;
    if (std.mem.endsWith(u8, trimmed, "<|turn>model") or
        std.mem.endsWith(u8, trimmed, gemma4_thought_channel_prompt_suffix) or
        std.mem.endsWith(u8, trimmed, "<tool_response|>")) return false;
    return null;
}

fn promptOpensGemma4FinalChannel(prompt: []const u8) bool {
    return std.mem.endsWith(
        u8,
        std.mem.trimEnd(u8, prompt, &std.ascii.whitespace),
        gemma4_final_channel_prompt_suffix,
    );
}

fn configPromptOpensGemma4FinalChannel(config: gpt_mod.Config, prompt: []const u8) bool {
    return config.usesGemma4Channels() and promptOpensGemma4FinalChannel(prompt);
}

/// Grammar constraints apply from the first generated token. Close any thought
/// block in the prompt so its protocol delimiters do not enter the grammar.
pub fn openGemma4FinalChannelForGrammar(
    allocator: std.mem.Allocator,
    prompt: []const u8,
) ![]u8 {
    return std.mem.concat(allocator, u8, &.{ prompt, try gemma4GrammarSuffix(prompt) });
}

fn gemma4GrammarSuffix(prompt: []const u8) ![]const u8 {
    const trimmed = std.mem.trimEnd(u8, prompt, &std.ascii.whitespace);
    if (std.mem.endsWith(u8, trimmed, gemma4_thought_channel_prompt_suffix) or
        std.mem.endsWith(u8, trimmed, gemma4_final_channel_prompt_suffix)) return "";
    const private = canonicalGemma4Prompt(trimmed) orelse return error.GrammarRequiresGemma4ChannelPrompt;
    return if (private) "<channel|>" else gemma4_thought_channel_prompt_suffix;
}

fn finalChannelContentStart(token_ids: []const i64, marker_id: ?i32) ?usize {
    const marker = marker_id orelse return null;
    var start: ?usize = null;
    for (token_ids, 0..) |token_id, idx| {
        if (token_id == marker) start = idx + 1;
    }
    return start;
}

const FinalChannelRange = struct {
    start: usize,
    end: usize,
};

fn firstPublicChannelBoundary(
    token_ids: []const i64,
    channel_end_id: i32,
    channel_start_id: i32,
    turn_end_id: i32,
) ?usize {
    for (token_ids, 0..) |token_id, idx| {
        if (token_id == channel_end_id or
            token_id == channel_start_id or
            token_id == turn_end_id)
        {
            return idx;
        }
    }
    return null;
}

fn completeFinalChannelRange(
    token_ids: []const i64,
    final_header_token_ids: []const i32,
    channel_end_id: ?i32,
    channel_start_id: ?i32,
    turn_end_id: ?i32,
) ?FinalChannelRange {
    const start = findTokenSequenceEndingAtOrAfter(
        token_ids,
        final_header_token_ids,
        0,
    ) orelse return null;
    const marker = channel_end_id orelse return null;
    const channel_start = channel_start_id orelse return null;
    const turn_end = turn_end_id orelse return null;
    const end = if (firstPublicChannelBoundary(
        token_ids[start..],
        marker,
        channel_start,
        turn_end,
    )) |offset| start + offset else token_ids.len;
    return .{ .start = start, .end = end };
}

fn finalChannelTokenSlice(token_ids: []const i64, marker_id: ?i32) []const i64 {
    const start = finalChannelContentStart(token_ids, marker_id) orelse return token_ids;
    return token_ids[start..];
}

/// Public content for a checkpoint that never emits the explicit
/// `<|channel>final` header: the ggml-org Gemma4 GGUF conversions close the
/// prompt-opened private channel with a bare `<channel|>` and write the public
/// answer directly after it. Content before the first bare close stays
/// private; explicitly opened channels (any `<|channel>` header) keep their
/// content private; the public window ends at the next protocol boundary.
/// Callers must prefer the exact final-channel header when one is present.
fn bareChannelCloseRange(
    token_ids: []const i64,
    channel_end_id: i32,
    channel_start_id: i32,
    turn_end_id: i32,
) ?FinalChannelRange {
    var idx: usize = 0;
    var start: ?usize = null;
    while (idx < token_ids.len) : (idx += 1) {
        const token = token_ids[idx];
        if (token == channel_start_id) {
            // Explicit header: skip to its closing marker; the named channel
            // owns subsequent content, so it never becomes public here.
            while (idx < token_ids.len and token_ids[idx] != channel_end_id) : (idx += 1) {}
            if (idx >= token_ids.len) return null;
            continue;
        }
        if (token == channel_end_id) {
            start = idx + 1;
            break;
        }
    }
    const content_start = start orelse return null;
    var end = token_ids.len;
    for (token_ids[content_start..], content_start..) |token, i| {
        if (token == turn_end_id or token == channel_start_id or token == channel_end_id) {
            end = i;
            break;
        }
    }
    if (end <= content_start) return null;
    return .{ .start = content_start, .end = end };
}

fn finalResponseTokenSlice(
    token_ids: []const i64,
    final_channel_required: bool,
    final_channel_preopened: bool,
    marker_id: ?i32,
    final_header_token_ids: []const i32,
    channel_start_id: ?i32,
    turn_end_id: ?i32,
) []const i64 {
    if (!final_channel_required) return token_ids;
    if (marker_id == null or
        turn_end_id == null or
        channel_start_id == null or
        final_header_token_ids.len == 0)
    {
        return token_ids[0..0];
    }
    if (final_channel_preopened) {
        const end = firstPublicChannelBoundary(
            token_ids,
            marker_id.?,
            channel_start_id.?,
            turn_end_id.?,
        ) orelse token_ids.len;
        return token_ids[0..end];
    }
    if (completeFinalChannelRange(
        token_ids,
        final_header_token_ids,
        marker_id,
        channel_start_id,
        turn_end_id,
    )) |range| {
        return token_ids[range.start..range.end];
    }
    // No explicit final-channel header anywhere in the stream: accept the
    // bare-close convention (see bareChannelCloseRange). Streams that contain
    // headers were already handled above, so a stray bare close in a
    // header-emitting stream cannot leak private channel content here.
    if (bareChannelCloseRange(
        token_ids,
        marker_id.?,
        channel_start_id.?,
        turn_end_id.?,
    )) |range| {
        return token_ids[range.start..range.end];
    }
    // The generation prompt for a channel-aware model opens the private
    // `thought` channel. Without a recognized transition, every generated
    // token is private regardless of whether generation ended by length,
    // EOS, cancellation, or a malformed protocol boundary.
    return token_ids[0..0];
}

/// Private thought-channel content, excluding protocol headers. This mirrors
/// finalResponseTokenSlice so callers can expose reasoning separately without
/// ever decoding channel-control tokens into public text.
fn reasoningResponseTokenSlice(
    token_ids: []const i64,
    final_channel_required: bool,
    final_channel_preopened: bool,
    marker_id: ?i32,
    final_header_token_ids: []const i32,
    channel_start_id: ?i32,
    turn_end_id: ?i32,
) []const i64 {
    if (!final_channel_required or final_channel_preopened) return token_ids[0..0];
    const marker = marker_id orelse return token_ids[0..0];
    const channel_start = channel_start_id orelse return token_ids[0..0];
    const turn_end = turn_end_id orelse return token_ids[0..0];
    if (final_header_token_ids.len == 0) return token_ids[0..0];

    var reasoning_end = token_ids.len;
    if (completeFinalChannelRange(
        token_ids,
        final_header_token_ids,
        marker,
        channel_start,
        turn_end,
    )) |range| {
        reasoning_end = range.start - final_header_token_ids.len;
    } else if (bareChannelCloseRange(
        token_ids,
        marker,
        channel_start,
        turn_end,
    )) |range| {
        reasoning_end = range.start - 1;
    } else if (firstPublicChannelBoundary(
        token_ids,
        marker,
        channel_start,
        turn_end,
    )) |boundary| {
        reasoning_end = boundary;
    }

    // A model may explicitly open or reopen a private channel before
    // transitioning to final. Keep only that channel's content, not its
    // name/header tokens. A bare close or turn end is the first public
    // boundary even if an explicit final header appears later: otherwise the
    // marker and tentative public text would be decoded as reasoning.
    var reasoning_start: usize = 0;
    var idx: usize = 0;
    while (idx < reasoning_end) {
        if (token_ids[idx] == marker or token_ids[idx] == turn_end) {
            reasoning_end = idx;
            break;
        }
        if (token_ids[idx] != channel_start) {
            idx += 1;
            continue;
        }
        var close = idx + 1;
        while (close < reasoning_end and token_ids[close] != marker) : (close += 1) {}
        if (close >= reasoning_end) {
            reasoning_end = idx;
            break;
        }
        reasoning_start = close + 1;
        idx = close + 1;
    }
    while (reasoning_end > reasoning_start and
        (token_ids[reasoning_end - 1] == marker or
            token_ids[reasoning_end - 1] == channel_start or
            token_ids[reasoning_end - 1] == turn_end))
    {
        reasoning_end -= 1;
    }
    if (reasoning_end <= reasoning_start) return token_ids[0..0];
    return token_ids[reasoning_start..reasoning_end];
}

fn generationResultTokenSlice(
    raw_token_ids: []const i64,
    public_token_ids: []const i64,
    return_raw_token_ids: bool,
) []const i64 {
    return if (return_raw_token_ids) raw_token_ids else public_token_ids;
}

fn resolveTokenId(
    tokenizer: tokenizer_mod.Tokenizer,
    allocator: std.mem.Allocator,
    token_text: []const u8,
) !?i32 {
    const ids = try tokenizer.encode(allocator, token_text);
    defer allocator.free(ids);
    if (ids.len != 1) return null;
    return ids[0];
}

fn findTokenSequenceEndingAtOrAfter(
    token_ids: []const i64,
    pattern: []const i32,
    first_uninspected_end: usize,
) ?usize {
    if (pattern.len == 0 or token_ids.len < pattern.len) return null;
    const first_end = @max(first_uninspected_end, pattern.len - 1);
    for (first_end..token_ids.len) |end| {
        if (token_ids[end] != pattern[pattern.len - 1]) continue;
        const start = end + 1 - pattern.len;
        var matches = true;
        for (pattern, 0..) |expected, offset| {
            if (token_ids[start + offset] != expected) {
                matches = false;
                break;
            }
        }
        if (matches) return end + 1;
    }
    return null;
}

fn emitDecodedDeltaForTokenizer(
    tokenizer: tokenizer_mod.Tokenizer,
    allocator: std.mem.Allocator,
    generated_token_ids: []const i64,
    state: *StreamingTextState,
    on_token_fn: TokenCallback,
    on_token_ctx: *anyopaque,
) !bool {
    var projected_ids = generated_token_ids;
    if (state.canonical) |*projection| {
        projection.update(generated_token_ids);
        projected_ids = projection.publicTokens(generated_token_ids);
    } else if (state.final_channel_required) {
        if (state.final_channel_end_token_id == null) return true;
        const turn_end = state.turn_end_token_id orelse return true;
        const channel_start_token = state.channel_start_token_id orelse return true;
        if (state.final_channel_header_token_ids.len == 0) return true;

        if (state.final_channel_content_start == null) {
            // Generation grows monotonically. Only consider newly appended
            // sequence ends, while allowing the header itself to straddle
            // callbacks. This is O(new tokens * short header length) and never
            // rescans a potentially long reasoning prefix.
            const first_uninspected_end = @min(state.inspected_token_count, generated_token_ids.len);
            if (findTokenSequenceEndingAtOrAfter(
                generated_token_ids,
                state.final_channel_header_token_ids,
                first_uninspected_end,
            )) |content_start| {
                state.final_channel_content_start = content_start;
                state.saw_final_channel = true;
                // Let the turn-end scan below cover content appended in the
                // same speculative batch as the final-channel header.
                state.inspected_token_count = content_start;
            } else {
                state.inspected_token_count = generated_token_ids.len;
            }
        }

        const channel_start = state.final_channel_content_start orelse return true;
        if (state.final_channel_content_end == null) {
            const scan_start = @max(
                channel_start,
                @min(state.inspected_token_count, generated_token_ids.len),
            );
            const content_end_offset = firstPublicChannelBoundary(
                generated_token_ids[scan_start..],
                state.final_channel_end_token_id.?,
                channel_start_token,
                turn_end,
            );
            if (content_end_offset) |offset| {
                state.final_channel_content_end = scan_start + offset;
            }
            state.inspected_token_count = generated_token_ids.len;
        }
        const channel_end = state.final_channel_content_end orelse generated_token_ids.len;
        projected_ids = generated_token_ids[channel_start..channel_end];
    }

    const decoded_ids = try allocator.alloc(i32, projected_ids.len);
    defer allocator.free(decoded_ids);
    for (projected_ids, 0..) |token_id, idx| decoded_ids[idx] = @intCast(token_id);

    const decoded_text = if (state.token_table) |table| try table.decodeTokens(allocator, decoded_ids) else try tokenizer.decode(allocator, decoded_ids);
    defer allocator.free(decoded_text);

    const prefix_len = std.mem.indexOfDiff(u8, state.emitted_text, decoded_text) orelse @min(state.emitted_text.len, decoded_text.len);
    const delta = decoded_text[prefix_len..];

    try replaceStreamingEmittedText(allocator, state, decoded_text);
    if (delta.len == 0) return true;
    return on_token_fn(on_token_ctx, delta);
}

fn replaceStreamingEmittedText(
    allocator: std.mem.Allocator,
    state: *StreamingTextState,
    decoded_text: []const u8,
) !void {
    // Allocate first so an OOM leaves the old owned buffer intact for the
    // request-level cleanup path.
    const replacement = try allocator.dupe(u8, decoded_text);
    allocator.free(state.emitted_text);
    state.emitted_text = replacement;
}

const SamplingPenaltyState = struct {
    counts: std.AutoHashMapUnmanaged(u32, u32) = .empty,
    enabled: bool = true,

    fn init(enabled: bool) SamplingPenaltyState {
        return .{ .enabled = enabled };
    }

    pub fn deinit(self: *SamplingPenaltyState, allocator: std.mem.Allocator) void {
        self.counts.deinit(allocator);
        self.* = .{};
    }

    fn seedFromHistory(self: *SamplingPenaltyState, allocator: std.mem.Allocator, token_history: []const i64) !void {
        for (token_history) |token_id| try self.noteToken(allocator, token_id);
    }

    fn noteToken(self: *SamplingPenaltyState, allocator: std.mem.Allocator, token_id: i64) !void {
        if (!self.enabled) return;
        if (token_id < 0) return;
        const entry = try self.counts.getOrPut(allocator, @intCast(token_id));
        if (!entry.found_existing) entry.value_ptr.* = 0;
        entry.value_ptr.* += 1;
    }

    fn noteTokens(self: *SamplingPenaltyState, allocator: std.mem.Allocator, token_ids: []const i64) !void {
        for (token_ids) |token_id| try self.noteToken(allocator, token_id);
    }

    fn clone(self: *const SamplingPenaltyState, allocator: std.mem.Allocator) !SamplingPenaltyState {
        var copy = SamplingPenaltyState.init(self.enabled);
        errdefer copy.deinit(allocator);

        var it = self.counts.iterator();
        while (it.next()) |entry| {
            try copy.counts.put(allocator, entry.key_ptr.*, entry.value_ptr.*);
        }
        return copy;
    }

    fn isEmpty(self: *const SamplingPenaltyState) bool {
        return self.counts.count() == 0;
    }
};

fn enableGenerationStageDebug() bool {
    return getenvBool("ANTFLY_GEN_STAGE_DEBUG");
}

// Promoted default: the CUDA prefill-first-token path is default-on. The
// route is still guarded by shouldUsePrefillFirstTokenPath (CUDA backend,
// pure-greedy, non-speculative); explicit env values override both ways.
const enableCudaPrefillFirstToken = decoder_prefill.firstTokenEnabled;

const enableCudaPrefillGreedyToken = decoder_prefill.greedyTokenEnabled;

const metalFinalHiddenFrameOwnsResidentPrefix = decoder_forward.metalFinalHiddenFrameOwnsResidentPrefix;

const cudaReplayLastLogitsEnabled = decoder_forward.cudaReplayLastLogitsEnabled;

const shouldUseCudaPendingTokenReadback = decoder_routes.shouldUseCudaPendingTokenReadback;

fn pendingTokenReadbackStreamingArgsValid(
    on_token_fn: ?TokenCallback,
    on_token_ctx: ?*anyopaque,
    emitted_text: ?*StreamingTextState,
) bool {
    const any_present = on_token_fn != null or on_token_ctx != null or emitted_text != null;
    const all_present = on_token_fn != null and on_token_ctx != null and emitted_text != null;
    return !any_present or all_present;
}

// Promoted default: coalesce the whole prompt into the first-token prefill
// chunk for prompts up to 2048 tokens (tuned profile value; previously 8).
// Explicit env values override both ways; 0 disables coalescing.
const cudaPrefillFirstTokenCoalesceTokenLimit = decoder_prefill.firstTokenCoalesceLimit;

fn firstTokenTopKTraceCount() usize {
    return 0;
}

fn enableGemma4MtpDebug() bool {
    return gemma4_mtp_debug_override or getenvBool("ANTFLY_GEMMA4_MTP_DEBUG") or getenvBool("ANTFLY_DEBUG_GEMMA4_MTP");
}

const enableGemma4MtpVerifyTrace = decoder_forward.hiddenRowsTraceEnabled;

const Gemma4MtpPositionMode = enum {
    target_absolute,
    target_constant,
    legacy_one,

    pub fn name(self: Gemma4MtpPositionMode) []const u8 {
        return switch (self) {
            .target_absolute => "target_absolute",
            .target_constant => "target_constant",
            .legacy_one => "legacy_one",
        };
    }
};

const Gemma4MtpTargetHiddenSource = decoder_forward.HiddenSource;

fn parseGemma4MtpPositionMode(raw: ?[]const u8) Gemma4MtpPositionMode {
    const value = raw orelse return .target_constant;
    if (std.mem.eql(u8, value, "legacy_one")) return .legacy_one;
    if (std.mem.eql(u8, value, "target_constant")) return .target_constant;
    if (std.mem.eql(u8, value, "block_constant")) return .target_constant;
    if (std.mem.eql(u8, value, "target_absolute")) return .target_absolute;
    return .target_constant;
}

fn gemma4MtpPositionMode() Gemma4MtpPositionMode {
    return parseGemma4MtpPositionMode(platform.env.getenv("ANTFLY_GEMMA4_MTP_POSITION_MODE"));
}

fn parseGemma4MtpTargetHiddenSource(raw: ?[]const u8) Gemma4MtpTargetHiddenSource {
    const value = raw orelse return .final;
    if (std.mem.eql(u8, value, "pre_norm")) return .pre_norm;
    if (std.mem.eql(u8, value, "final")) return .final;
    return .final;
}

fn gemma4MtpTargetHiddenSource() Gemma4MtpTargetHiddenSource {
    return parseGemma4MtpTargetHiddenSource(platform.env.getenv("ANTFLY_GEMMA4_MTP_TARGET_HIDDEN_SOURCE"));
}

fn gemma4MtpAssistantTotalSequenceLen(mode: Gemma4MtpPositionMode, seq_len: usize, draft_count: usize) usize {
    return switch (mode) {
        .target_absolute => seq_len + draft_count,
        .target_constant => seq_len,
        .legacy_one => 1,
    };
}

fn gemma4MtpAssistantDecodeContext(
    decode_state: *NativeDecodeState,
    mode: Gemma4MtpPositionMode,
    seq_len: usize,
    draft_count: usize,
) gpt_arch.DecodeContext {
    const context_seq_len = switch (mode) {
        .target_absolute => seq_len + draft_count,
        .target_constant => seq_len,
        .legacy_one => seq_len,
    };
    var ctx = decode_state.gptDecodeContext(context_seq_len, 1);
    if (mode == .legacy_one) {
        ctx.total_sequence_len = 1;
        ctx.query_sequence_len = 1;
    }
    return ctx;
}

fn gemma4MtpTopKDiagnosticCount() usize {
    return @min(platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_TOPK") orelse 0, 16);
}

fn debugGenerationStage(comptime fmt: []const u8, args: anytype) void {
    if (!enableGenerationStageDebug()) return;
    std.debug.print("gen_debug: " ++ fmt ++ "\n", args);
}

// Unmeasured, opt-in host metadata only. These helpers never read a device
// tensor, acquire an operation/epoch, allocate, retain a borrow or change a
// numerical/selection policy. A complete trace also needs clean HTTP/process
// closure and the corresponding actual projector/work records.
const NativeWorkEligibility = struct {
    backend: ops.BackendKind,
    pure_greedy: bool,
    grammar: bool,
    speculation: bool,
    compiled: bool,
    checkpoint: bool,
    selected_kv: bool,
    positioned_batch: bool,
    prepared_other: bool,
    pub fn supported(self: @This()) bool {
        return self.backend == .cuda and self.pure_greedy and !self.grammar and
            !self.speculation and !self.compiled and !self.checkpoint and
            !self.selected_kv and !self.positioned_batch and !self.prepared_other;
    }
};

fn nativeWorkDigest(tokens: []const i64) [64]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var cell: [8]u8 = undefined;
    for (tokens) |token| {
        std.mem.writeInt(i64, &cell, token, .little);
        hasher.update(&cell);
    }
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return std.fmt.bytesToHex(digest, .lower);
}

fn debugNativeWorkIds(pipeline: usize, comptime kind: []const u8, tokens: []const i64) void {
    if (!enableGenerationStageDebug()) return;
    std.debug.print("native_work_ids: pipeline={d} kind=" ++ kind ++ " count={d} i64le_sha256={s}\n", .{ pipeline, tokens.len, nativeWorkDigest(tokens) });
    var offset: usize = 0;
    while (offset < tokens.len) {
        const count = @min(@as(usize, 16), tokens.len - offset);
        std.debug.print("native_work_ids_chunk: pipeline={d} kind=" ++ kind ++ " offset={d} ids={any}\n", .{ pipeline, offset, tokens[offset..][0..count] });
        offset += count;
    }
}

fn debugNativeWorkSelected(enabled: bool, pipeline: usize, token: usize, stop: bool) void {
    if (!enabled) return;
    std.debug.print("native_work_selected: pipeline={d} token={d} eos_stop={}\n", .{ pipeline, token, stop });
}

fn debugGemma4Mtp(comptime fmt: []const u8, args: anytype) void {
    if (!enableGemma4MtpDebug()) return;
    std.debug.print("gemma4_mtp_debug: " ++ fmt ++ "\n", args);
}

fn debugGemma4MtpLogitChoice(prefix: []const u8, index: usize, logits: []const f32, draft_token: ?i64, target_token: usize) void {
    if (!enableGemma4MtpDebug()) return;
    var top1_token: usize = 0;
    var top2_token: usize = 0;
    var top1_score = -std.math.inf(f32);
    var top2_score = -std.math.inf(f32);
    for (logits, 0..) |score, token| {
        if (score > top1_score) {
            top2_score = top1_score;
            top2_token = top1_token;
            top1_score = score;
            top1_token = token;
        } else if (score > top2_score) {
            top2_score = score;
            top2_token = token;
        }
    }
    const margin = top1_score - top2_score;
    if (draft_token) |draft| {
        std.debug.print(
            "gemma4_mtp_debug: {s} index={d} draft={d} target={d} top1={d} top2={d} margin={d:.6}\n",
            .{ prefix, index, draft, target_token, top1_token, top2_token, margin },
        );
    } else {
        std.debug.print(
            "gemma4_mtp_debug: {s} index={d} target={d} top1={d} top2={d} margin={d:.6}\n",
            .{ prefix, index, target_token, top1_token, top2_token, margin },
        );
    }
}

const DebugTopKEntry = struct {
    token: usize = 0,
    score: f32 = -std.math.inf(f32),
};

fn fillDebugTopK(logits: []const f32, entries: []DebugTopKEntry) usize {
    if (entries.len == 0 or logits.len == 0) return 0;
    const count = @min(entries.len, logits.len);
    for (entries[0..count]) |*entry| entry.* = .{};
    for (logits, 0..) |score, token| {
        var insert_at: usize = count;
        for (entries[0..count], 0..) |entry, idx| {
            if (score > entry.score or (score == entry.score and token < entry.token)) {
                insert_at = idx;
                break;
            }
        }
        if (insert_at == count) continue;
        var move_idx = count - 1;
        while (move_idx > insert_at) : (move_idx -= 1) {
            entries[move_idx] = entries[move_idx - 1];
        }
        entries[insert_at] = .{
            .token = token,
            .score = score,
        };
    }
    return count;
}

fn debugTopKRank(entries: []const DebugTopKEntry, token: usize) ?usize {
    for (entries, 0..) |entry, idx| {
        if (entry.token == token) return idx + 1;
    }
    return null;
}

fn debugTopKMargin(entries: []const DebugTopKEntry) f32 {
    if (entries.len < 2) return std.math.inf(f32);
    return entries[0].score - entries[1].score;
}

fn isLikelyMtpFormatOrControlToken(token: usize) bool {
    return token <= 255;
}

fn debugPrintTopK(label: []const u8, entries: []const DebugTopKEntry) void {
    std.debug.print(" {s}_topk=", .{label});
    for (entries, 0..) |entry, idx| {
        if (idx > 0) std.debug.print(",", .{});
        std.debug.print("{d}:{d:.4}", .{ entry.token, entry.score });
    }
}

fn debugPrintOptionalRank(label: []const u8, rank: ?usize) void {
    std.debug.print(" {s}=", .{label});
    if (rank) |value| {
        std.debug.print("{d}", .{value});
    } else {
        std.debug.print("none", .{});
    }
}

const MtpParityTrace = struct {
    top_k: usize,
    assistant_logits: []const ?[]f32,
    assistant_total_sequence_lens: []const usize,
    source_tokens: []const i64,
    logit_sources: []const gemma4_mtp.DraftLogitSource,
    hidden_source: Gemma4MtpTargetHiddenSource,
    concat_order: gemma4_mtp.ConcatOrder,
    kv_donor_mode: gemma4_mtp.KvDonorMode,
};

fn debugGemma4MtpParityTrace(
    trace: MtpParityTrace,
    index: usize,
    target_logits: []const f32,
    draft_token: i64,
    target_token: usize,
) void {
    if (trace.top_k == 0 or index >= trace.assistant_logits.len) return;
    const assistant_logits = trace.assistant_logits[index] orelse return;
    const top_k = @min(trace.top_k, @min(assistant_logits.len, target_logits.len));
    if (top_k == 0) return;
    var assistant_entries_buf: [16]DebugTopKEntry = undefined;
    var target_entries_buf: [16]DebugTopKEntry = undefined;
    const assistant_count = fillDebugTopK(assistant_logits, assistant_entries_buf[0..top_k]);
    const target_count = fillDebugTopK(target_logits, target_entries_buf[0..top_k]);
    const assistant_entries = assistant_entries_buf[0..assistant_count];
    const target_entries = target_entries_buf[0..target_count];
    const target_in_assistant_rank = debugTopKRank(assistant_entries, target_token);
    const draft_in_target_rank = if (draft_token >= 0)
        debugTopKRank(target_entries, @intCast(draft_token))
    else
        null;
    const assistant_total = if (index < trace.assistant_total_sequence_lens.len) trace.assistant_total_sequence_lens[index] else 0;
    const assistant_position = if (assistant_total > 0) assistant_total - 1 else 0;
    const source_token = if (index < trace.source_tokens.len) trace.source_tokens[index] else -1;
    const source_name = if (index < trace.logit_sources.len) trace.logit_sources[index].name() else "unknown";

    std.debug.print(
        "gemma4_mtp_topk: index={d} source={d} assistant_total={d} assistant_position={d} hidden_source={s} concat_order={s} kv_donor_mode={s} source_kind={s} draft={d} target={d}",
        .{ index, source_token, assistant_total, assistant_position, trace.hidden_source.name(), trace.concat_order.name(), trace.kv_donor_mode.name(), source_name, draft_token, target_token },
    );
    debugPrintOptionalRank("target_in_assistant_rank", target_in_assistant_rank);
    debugPrintOptionalRank("draft_in_target_rank", draft_in_target_rank);
    debugPrintTopK("assistant", assistant_entries);
    debugPrintTopK("target", target_entries);
    std.debug.print("\n", .{});
}

const mtp_near_tie_margin_threshold: f32 = 1.5;

fn classifyGemma4MtpMismatchWithoutTargetLogits(
    draft_token: i64,
    target_token: usize,
) MtpQualityStats {
    var stats = MtpQualityStats{ .mismatches = 1 };
    if (isLikelyMtpFormatOrControlToken(target_token) or
        (draft_token >= 0 and isLikelyMtpFormatOrControlToken(@intCast(draft_token))))
    {
        stats.format_or_control_misses = 1;
    }
    return stats;
}

fn classifyGemma4MtpMismatch(
    mtp_parity_trace: ?MtpParityTrace,
    index: usize,
    target_logits: []const f32,
    draft_token: i64,
    target_token: usize,
) MtpQualityStats {
    var stats = MtpQualityStats{ .mismatches = 1 };
    if (isLikelyMtpFormatOrControlToken(target_token) or
        (draft_token >= 0 and isLikelyMtpFormatOrControlToken(@intCast(draft_token))))
    {
        stats.format_or_control_misses = 1;
    }

    const trace = mtp_parity_trace orelse return stats;
    if (index >= trace.assistant_logits.len) return stats;
    const assistant_logits = trace.assistant_logits[index] orelse return stats;
    const top_k = @min(@as(usize, 8), @min(assistant_logits.len, target_logits.len));
    if (top_k == 0) return stats;

    var assistant_entries_buf: [8]DebugTopKEntry = undefined;
    var target_entries_buf: [8]DebugTopKEntry = undefined;
    const assistant_count = fillDebugTopK(assistant_logits, assistant_entries_buf[0..top_k]);
    const target_count = fillDebugTopK(target_logits, target_entries_buf[0..top_k]);
    const assistant_entries = assistant_entries_buf[0..assistant_count];
    const target_entries = target_entries_buf[0..target_count];
    const target_in_assistant_rank = debugTopKRank(assistant_entries, target_token);
    const draft_in_target_rank = if (draft_token >= 0)
        debugTopKRank(target_entries, @intCast(draft_token))
    else
        null;

    stats.mismatches_with_assistant_logits = 1;
    if (target_in_assistant_rank) |rank| {
        if (rank <= 2) stats.target_in_assistant_top2 = 1;
        if (rank <= 4) stats.target_in_assistant_top4 = 1;
        if (rank <= 8) stats.target_in_assistant_top8 = 1;
    }
    if (draft_in_target_rank) |rank| {
        if (rank <= 2) stats.draft_in_target_top2 = 1;
    }

    const assistant_margin = debugTopKMargin(assistant_entries);
    const target_margin = debugTopKMargin(target_entries);
    var assistant_target_margin = assistant_margin;
    if (target_token < assistant_logits.len and assistant_entries.len > 0) {
        assistant_target_margin = assistant_entries[0].score - assistant_logits[target_token];
        if (assistant_target_margin < 0) assistant_target_margin = 0;
        stats.assistant_target_margin_sum = assistant_target_margin;
    }

    const is_near_tie =
        (target_in_assistant_rank != null and target_in_assistant_rank.? <= 2) or
        (draft_in_target_rank != null and draft_in_target_rank.? <= 2) or
        assistant_margin <= mtp_near_tie_margin_threshold or
        target_margin <= mtp_near_tie_margin_threshold or
        assistant_target_margin <= mtp_near_tie_margin_threshold;
    if (is_near_tie) {
        stats.near_tie_misses = 1;
    } else {
        stats.confident_misses = 1;
    }
    return stats;
}

fn gemma4MtpMinAcceptancePermille() usize {
    const configured = platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_MIN_ACCEPTANCE_PERMILLE") orelse 200;
    return @min(configured, 1000);
}

fn gemma4MtpAcceptanceProbeDrafts() usize {
    return platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_ACCEPTANCE_PROBE_DRAFTS") orelse 64;
}

fn gemma4MtpAdaptiveKEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_ADAPTIVE_K", true);
}

fn gemma4MtpProbeK() usize {
    return platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_PROBE_K") orelse 2;
}

fn gemma4MtpAutoMaxK() usize {
    return platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_AUTO_MAX_K") orelse 2;
}

fn gemma4MtpAutoCostProbeRounds() usize {
    return platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_AUTO_COST_PROBE_ROUNDS") orelse 16;
}

fn gemma4MtpAutoMinAcceptedPerRoundMilli() usize {
    return platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_AUTO_MIN_ACCEPTED_PER_ROUND_MILLI") orelse 2000;
}

fn gemma4MtpHiddenOnlyMaterializeEnabled() bool {
    return decoder_forward.hiddenOnlyMaterializationEnabled();
}

fn gemma4MtpActiveMaterializeEnabled() bool {
    return decoder_forward.activeMaterializationEnabled();
}

fn gemma4MtpAcceptBonusDefault(kind: ops.BackendKind) bool {
    return kind != .metal;
}

fn gemma4MtpAcceptBonusEnabled(kind: ops.BackendKind) bool {
    return platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_ACCEPT_BONUS", gemma4MtpAcceptBonusDefault(kind));
}

fn gemma4MtpCachedFirstChoiceAllowed(actual_k: usize, canonical_materialize_available: bool) bool {
    // A cached choice is only safe when an accepted single draft can advance
    // through the canonical one-row target frame. Otherwise a short final
    // round can fall back to the older verifier and drift from target-only.
    return actual_k > 0 and canonical_materialize_available;
}

fn gemma4MtpCachedTargetSeedAllowed(actual_k: usize, trusted_activation: bool, resident: bool, deferred: bool) bool {
    // Keep the existing K=2 verification shape and adaptive acceptance accounting
    // unchanged. A seed is a target choice, not an assistant prediction.
    return actual_k == 2 and trusted_activation and resident and !deferred;
}

fn shouldAcceptSpeculativeBonus(enabled: bool, draft_count: usize, remaining_generation_tokens: usize) bool {
    return enabled and draft_count < remaining_generation_tokens;
}

fn shouldEnterSpeculativeDecodeLoop(callback_allows_generation: bool, first_is_eos: bool, grammar_complete: bool) bool {
    return callback_allows_generation and !first_is_eos and !grammar_complete;
}

const gemma4MtpMetalPrefillHiddenCaptureEnabled = decoder_routes.metalPreparedPrefillHiddenCaptureEnabled;

const gemma4MetalDirectGreedyDefault = decoder_forward.metalDirectTailDefault;

pub fn gemma4MtpAutoMinGenerationTokens() usize {
    return platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_AUTO_MIN_TOKENS") orelse 128;
}

const gemma4MtpUnsafeTargetReplayEnabled = decoder_forward.unsafeTargetReplayEnabled;

fn gemma4MtpGraphReplayStatusName() []const u8 {
    const raw = platform.env.getenv("ANTFLY_GEMMA4_MTP_TARGET_REPLAY") orelse "auto";
    if (std.mem.eql(u8, raw, "off") or std.mem.eql(u8, raw, "0") or std.mem.eql(u8, raw, "false")) return "off";
    if (!gemma4MtpUnsafeTargetReplayEnabled()) return "disabled_unsafe";
    if (std.mem.eql(u8, raw, "force") or std.mem.eql(u8, raw, "1") or std.mem.eql(u8, raw, "true")) return "forced";
    return "auto";
}

fn gemma4MtpEffectiveZeroMatchFallbackRounds(configured_rounds: usize, adaptive_k_enabled: bool) usize {
    if (!adaptive_k_enabled or configured_rounds == 0) return configured_rounds;
    return @max(configured_rounds, @as(usize, 2));
}

const MtpAdaptiveKDecision = enum {
    keep,
    ramped,
    fallback,
};

const MtpAdaptiveKPolicy = struct {
    enabled: bool,
    current_k: usize,
    max_k: usize,
    min_acceptance_permille: usize,
    acceptance_window_drafts: usize,
    window_drafted: usize = 0,
    window_matched: usize = 0,

    fn init(max_k_raw: usize, min_acceptance_permille: usize, acceptance_window_drafts: usize) MtpAdaptiveKPolicy {
        return initFromValues(
            max_k_raw,
            min_acceptance_permille,
            acceptance_window_drafts,
            gemma4MtpAdaptiveKEnabled(),
            gemma4MtpProbeK(),
        );
    }

    fn initFromValues(
        max_k_raw: usize,
        min_acceptance_permille: usize,
        acceptance_window_drafts: usize,
        enabled: bool,
        probe_k_raw: usize,
    ) MtpAdaptiveKPolicy {
        const max_k = std.math.clamp(max_k_raw, @as(usize, 1), @as(usize, 16));
        const probe_k = std.math.clamp(if (probe_k_raw == 0) @as(usize, 1) else probe_k_raw, @as(usize, 1), max_k);
        const policy_enabled = enabled and max_k > 1 and acceptance_window_drafts > 0;
        return .{
            .enabled = policy_enabled,
            .current_k = if (policy_enabled) probe_k else max_k,
            .max_k = max_k,
            .min_acceptance_permille = @min(min_acceptance_permille, 1000),
            .acceptance_window_drafts = acceptance_window_drafts,
        };
    }

    fn nextK(self: MtpAdaptiveKPolicy, remaining: usize) usize {
        return @min(self.current_k, remaining);
    }

    fn observe(self: *MtpAdaptiveKPolicy, drafted: usize, matched: usize) MtpAdaptiveKDecision {
        if (!self.enabled or drafted == 0) return .keep;
        self.window_drafted += drafted;
        self.window_matched += matched;
        if (self.acceptance_window_drafts == 0 or self.window_drafted < self.acceptance_window_drafts) return .keep;

        const acceptance_permille = (self.window_matched * 1000) / self.window_drafted;
        if (acceptance_permille < self.min_acceptance_permille) return .fallback;

        self.window_drafted = 0;
        self.window_matched = 0;
        if (self.current_k >= self.max_k) return .keep;
        self.current_k = @min(self.max_k, self.current_k * 2);
        return .ramped;
    }
};

fn gemma4MtpProfileEnabled() bool {
    return platform.env.getenvBool("ANTFLY_GEMMA4_MTP_PROFILE");
}

fn gemma4MtpProfileSyncEnabled() bool {
    return platform.env.getenvBool("ANTFLY_GEMMA4_MTP_PROFILE_SYNC");
}

const mtpProfileTimestamp = decoder_forward.profileTimestamp;

const mtpProfileElapsedNs = decoder_forward.profileElapsedNs;

fn accumulateMtpDraftStageProfile(profile: *MtpProfileStats, stage: gemma4_mtp.DraftStageProfile) void {
    if (!profile.enabled) return;
    profile.draft_target_embedding_ns +|= stage.target_embedding_ns;
    profile.draft_concat_ns +|= stage.concat_ns;
    profile.draft_preprojection_ns +|= stage.preprojection_ns;
    profile.draft_assistant_ns +|= stage.assistant_ns;
    profile.draft_postprojection_ns +|= stage.postprojection_ns;
    profile.draft_argmax_ns +|= stage.argmax_ns;
    profile.draft_lm_head_ns +|= stage.lm_head_ns;
    profile.draft_selection_ns +|= stage.selection_ns;
    profile.draft_target_embedding_cross_copies +|= stage.target_embedding_cross_copies;
}

fn getenvBool(comptime name: [*:0]const u8) bool {
    return platform.env.getenvBool(name);
}

fn decodeContinuation(model: *const gpt_mod.Config, config: GenerationConfig, remaining: usize) graph_mod.model_runtime.DecodeContinuation {
    return .{
        .remaining_tokens = remaining,
        .primary_stop_token = if (config.ignore_eos) -1 else model.eos_token_id,
        .extra_stop_tokens = if (config.ignore_eos) &.{} else model.extra_eos_token_ids[0..model.extra_eos_token_ids_len],
    };
}

fn isPureGreedyConfig(config: GenerationConfig) bool {
    return config.temperature <= 0 and !hasSamplingPenalties(config);
}

fn promptLookupConfigFallback(backend: ops.BackendKind, model: gpt_mod.Config, config: GenerationConfig, media: bool) ?[]const u8 {
    if (config.speculation_policy == .off) return "speculation_policy_off";
    if (config.max_tokens <= 1) return "output_too_short";
    if (media) return "multimodal";
    if (config.grammar != null or config.token_observer != null) return "constrained_generation";
    if (!isPureGreedyConfig(config)) return "non_greedy";
    if (!decoder_routes.supportsPromptLookupTarget(backend, model)) return "target_verification_unavailable";
    if (decoder_routes.promptLookupLimit(backend) == 0) return "unsupported_backend";
    if (model.qwen35_has_linear_attention or model.family == .deepseek_v4 or model.gemma4_mtp_assistant) return "unsupported_target_state";
    return null;
}

/// Reserve before constructing the decode state. Runtime-only gates can
/// still decline lookup, but cannot increase its admitted width.
pub fn promptLookupWorkspace(backend: runtime.kv.pool.BackendKind, model: gpt_mod.Config, config: GenerationConfig, media: bool) runtime.tier.memory.VerificationWorkspace {
    const kind: ops.BackendKind = switch (backend) {
        .cuda => .cuda,
        .native => .native,
        .metal => .metal,
    };
    if (!config.prompt_lookup or promptLookupConfigFallback(kind, model, config, media) != null or
        config.cache_compaction_ratio != null or config.kv_cache_mode != .exact_hybrid or config.prompt_cache_enabled) return .{};
    const remaining: usize = @intCast(config.max_tokens - 1);
    return .{ .rows = 1 + @min(config.speculative_k, remaining, decoder_routes.promptLookupLimit(kind)), .host_bytes = @sizeOf(lookup.Index) };
}

test "prompt lookup admission covers index and verification even with a one-row prefill" {
    const memory = runtime.tier.memory;
    const model: gpt_mod.Config = .{ .hidden_size = 64, .num_hidden_layers = 2, .num_attention_heads = 1, .num_key_value_heads = 1, .attention_head_dim = 64, .vocab_size = 1024, .position_encoding = .rope };
    var config: GenerationConfig = .{ .prompt_lookup = true, .temperature = 0, .speculative_k = 16, .max_tokens = 32 };
    var component: memory.GptGenerationBudgetComponent = .{ .backend = .cuda, .kv_dtype = .f16, .config = model };
    const base = try component.estimate(32, 32, 1);
    component.verification = promptLookupWorkspace(.cuda, model, config, false);
    try std.testing.expectEqual(@as(usize, 9), component.verification.rows);
    const estimate = try component.estimate(32, 32, 1);
    const row_bytes = @as(usize, model.vocab_size) * @sizeOf(f32);
    try std.testing.expectEqual(base.kv_bytes, estimate.kv_bytes);
    try std.testing.expectEqual(base.host_metadata_bytes + @sizeOf(lookup.Index) + 9 * row_bytes, estimate.host_metadata_bytes);
    try std.testing.expect(estimate.scratch_bytes > base.scratch_bytes + 8 * row_bytes);
    var budget = memory.RunBudget.init(.{ .scratch_limit_bytes = estimate.scratch_bytes - 1 });
    try std.testing.expectError(error.MemoryBudgetExceeded, memory.reserveGptGenerationAtLargestChunk(&budget, &.{component}, 32, 32, 32));
    try std.testing.expectEqual(@as(usize, 17), promptLookupWorkspace(.native, model, config, false).rows);
    config.max_tokens = 3;
    try std.testing.expectEqual(@as(usize, 3), promptLookupWorkspace(.cuda, model, config, false).rows);
    config.speculation_policy = .off;
    component.verification = promptLookupWorkspace(.cuda, model, config, false);
    try std.testing.expectEqualDeep(base, try component.estimate(32, 32, 1));
}

test "prompt lookup force declines incomplete Gemma layouts before reserving verification rows" {
    const models = [_]gpt_mod.Config{
        .{ .family = .gemma, .hidden_size = 1536, .num_hidden_layers = 35, .num_kv_shared_layers = 20 },
        .{ .family = .gemma, .hidden_size = 2560, .num_hidden_layers = 42, .num_kv_shared_layers = 18, .num_attention_heads = 8, .num_key_value_heads = 2, .attention_head_dim = 256, .global_head_dim = 512 },
        .{ .family = .gemma, .hidden_size = 3840, .num_hidden_layers = 48 },
    };
    for (models, [_]u32{ 16, 4, 2 }) |model, width| {
        const config: GenerationConfig = .{ .prompt_lookup = true, .speculation_policy = .force, .temperature = 0, .speculative_k = width, .max_tokens = 256 };
        inline for (.{ .native, .cuda }) |backend| {
            try std.testing.expectEqualStrings("target_verification_unavailable", promptLookupConfigFallback(backend, model, config, false).?);
            try std.testing.expectEqualDeep(runtime.tier.memory.VerificationWorkspace{}, promptLookupWorkspace(backend, model, config, false));
        }
    }
}

fn gemma4DefaultReplayConfigEligible(config: GenerationConfig, fit_probe: bool) bool {
    return isPureGreedyConfig(config) and config.grammar == null and
        config.cache_compaction_ratio == null and config.token_observer == null and !fit_probe;
}

test "Gemma4 CUDA default replay declines sampling transforms and compaction probes" {
    try std.testing.expect(gemma4DefaultReplayConfigEligible(.{ .temperature = 0 }, false));
    try std.testing.expect(!gemma4DefaultReplayConfigEligible(.{ .temperature = 0 }, true));
    for ([_]GenerationConfig{
        .{ .temperature = 0.2 },
        .{ .temperature = 0, .grammar = "json" },
        .{ .temperature = 0, .repetition_penalty = 1.1 },
        .{ .temperature = 0, .presence_penalty = 1 },
        .{ .temperature = 0, .cache_compaction_ratio = 0.5 },
    }) |config| try std.testing.expect(!gemma4DefaultReplayConfigEligible(config, false));
}

fn decoderRouteRequest(config: GenerationConfig) decoder_routes.Request {
    return .{ .storage = decoderStorageRequest(config), .has_token_observer = config.token_observer != null, .exact_hybrid = config.kv_cache_mode == .exact_hybrid };
}

fn decoderStorageRequest(config: GenerationConfig) decoder_storage.Request {
    return .{
        .pure_greedy = isPureGreedyConfig(config),
        .grammar = config.grammar != null,
        .prompt_cache = config.prompt_cache_enabled,
        .compaction = config.cache_compaction_ratio != null,
        .speculation = config.speculation_requested,
        .draft = config.draft_model != null,
        .planned_speculation = config.planned_speculation,
    };
}

/// Whether a model takes planned steps without `ANTFLY_GPT_PLAIN_KV=1`
/// asking for them: every family but Gemma, and Gemma 4 E2B, E4B (the
/// dense shared-KV layouts) and 26B-A4B on Metal. Other Gemma models ask
/// with it.
/// `ANTFLY_GEN_TRACE_TOP_LOGITS=1`: every decode step reads its logits (a
/// planned step takes its logits form instead of the device greedy token,
/// whose head screen picks the same argmax) and prints the 20 largest as
/// `gen_top_logits step=N: id:logit ...`, for reference comparisons (top-20
/// TVD against llama.cpp's `n_probs`).
fn topLogitsTraceRequested() bool {
    return platform.env.getenvBool("ANTFLY_GEN_TRACE_TOP_LOGITS");
}

fn traceTopLogits(step: usize, logits: []const f32) void {
    var ids: [20]u32 = @splat(0);
    var values: [20]f32 = @splat(-std.math.inf(f32));
    for (logits, 0..) |value, id| {
        if (!(value > values[values.len - 1])) continue;
        var at: usize = values.len - 1;
        while (at > 0 and value > values[at - 1]) : (at -= 1) {
            values[at] = values[at - 1];
            ids[at] = ids[at - 1];
        }
        values[at] = value;
        ids[at] = @intCast(id);
    }
    std.debug.print("gen_top_logits step={d}:", .{step});
    for (ids, values) |id, value| std.debug.print(" {d}:{d:.5}", .{ id, value });
    std.debug.print("\n", .{});
}

/// Models that always take planned steps where a step serves; no process
/// switch selects an eager decode for them. Every model on native, whose
/// planned steps replace its eager decoder (plan-execution.md, "Native CPU
/// kernels, round 7"), and Gemma 4 E2B, E4B and 26B-A4B on CUDA.
fn plannedStepsFixed(backend: ops.BackendKind, config: *const gpt_mod.Config) bool {
    if (backend == .native) return true;
    return backend == .cuda and config.family == .gemma and (!config.usesMoe() or gemma4_runtime.hasQualifiedA4bDecoder(config.*));
}

pub fn plannedStepsRequested(backend: ops.BackendKind, config: *const gpt_mod.Config) bool {
    const choice = platform.env.getenv("ANTFLY_GPT_PLAIN_KV") orelse "";
    // Gemma 4 E2B and E4B on CUDA decode at least as fast planned as through
    // the gated decoder (GB10, 4k and 18k: E2B 7.94 vs 8.07 and 9.10 vs 9.25
    // ms a token, E4B 14.51 vs 14.55 and 16.55 vs 16.57, same tokens).
    // Gemma 4 26B-A4B on CUDA decodes planned at least as fast as its
    // resident decode, with the same text (GB10, served, 400 to 130,902
    // tokens: 25.0 against 25.4 ms a token at 130,902; plan-execution.md,
    // "Gemma 4 26B-A4B planned decode on CUDA").
    // `ANTFLY_GPT_PLAIN_KV=0` no longer turns them off there: the gated
    // decode is not an arm for these models on CUDA (`plannedStepsFixed`).
    // On native E2B decodes 34.9 tok/s planned against 30.5 through the
    // eager decoder at 55 tokens and 24.4 against 22.0 at 1k, same tokens
    // (M4 Max CPU; plan-execution.md, "Gemma 4 E2B and E4B on native plans").
    if (plannedStepsFixed(backend, config)) return true;
    // On Metal every Gemma 4 layout the plain-KV step serves takes it too:
    // the dense layouts without shared KV (31B) have no other Metal decode
    // since the live executor was deleted.
    return config.family != .gemma or
        std.mem.eql(u8, choice, "1") or
        (backend == .metal and (config.metalE2bSharedKvPrefillDonorLayers() != null or config.sharedKvPrefillDonorLayers() != null or
            gemma4_runtime.hasQualifiedA4bDecoder(config.*) or gpt_arch.plainKvServes(config)));
}

/// Whether a model's prompt chunks (`media`: its prepared media prompts)
/// run as planned forwards over its paged KV views: where the backend
/// offers them (`BackendTraits.planned_prefill`). On CUDA Gemma 4 E2B, E4B
/// and 26B-A4B (text and media) take them, the models whose planned chunks
/// were measured at least as fast as their gated or resident prefill with
/// the same tokens (GB10, served), and Qwen 3.5 vision models (LightOnOCR-3),
/// whose recurrent chunks are admitted by `planned_recurrent_prefill`
/// (`plannedRecurrentPrefillEnabled`); other models keep their prefill there
/// until they are measured.
pub fn plannedPrefillRequested(traits: ops.BackendTraits, backend: ops.BackendKind, config: *const gpt_mod.Config, media: bool) bool {
    if (!traits.planned_prefill) return false;
    if (backend != .cuda) return true;
    if (config.family == .qwen3_5) return config.vision_hidden_size != 0;
    if (config.family != .gemma) return false;
    // 26B-A4B: planned chunks are level with the resident prefill, same text
    // (GB10, served, 400 to 130,902 tokens: 8,610 against 8,596 ms at
    // 31,772; an image prompt 280 against 278 ms to the first token, its
    // visible spans through `cacheAppendAttentionSpans`; plan-execution.md,
    // "Gemma 4 26B-A4B planned decode on CUDA").
    _ = media;
    if (config.usesMoe()) return gemma4_runtime.hasQualifiedA4bDecoder(config.*);
    // E2B and E4B media prompts: planned chunks give the gated prefill's text
    // at its speed or faster (GB10, served, image and 5 s audio: E2B 112.7
    // against 113.0 ms, E4B 133.2 against 142.3 ms to the first token).
    return config.metalE2bSharedKvPrefillDonorLayers() != null or config.sharedKvPrefillDonorLayers() != null;
}

test "planned prompt chunks follow the backend trait, and on CUDA only Gemma 4 and Qwen 3.5 vision models" {
    const llama: gpt_mod.Config = .{ .family = .llama, .hidden_size = 64, .num_hidden_layers = 1, .num_attention_heads = 1, .intermediate_size = 128, .vocab_size = 2 };
    const metal = ops.BackendTraits.forKind(.metal);
    const cuda = ops.BackendTraits.forKind(.cuda);
    try std.testing.expect(plannedPrefillRequested(metal, .metal, &llama, false));
    try std.testing.expect(plannedPrefillRequested(metal, .metal, &llama, true));
    try std.testing.expect(!plannedPrefillRequested(.{}, .metal, &llama, false));
    try std.testing.expect(cuda.planned_prefill);
    try std.testing.expect(!plannedPrefillRequested(cuda, .cuda, &llama, false));
    // Qwen 3.5: the vision models (LightOnOCR-3) only, text or media rows.
    var qwen35 = llama;
    qwen35.family = .qwen3_5;
    try std.testing.expect(!plannedPrefillRequested(cuda, .cuda, &qwen35, false));
    qwen35.vision_hidden_size = 1024;
    try std.testing.expect(plannedPrefillRequested(cuda, .cuda, &qwen35, false));
    try std.testing.expect(plannedPrefillRequested(cuda, .cuda, &qwen35, true));
}

/// Whether a request's draft belongs to the planned route: a Gemma 4
/// assistant drafting plain greedy text for a target that decodes through
/// planned steps on Metal or CUDA (the static half of
/// `plannedSpeculationServes`). On that route speculation is planned rounds
/// when the request forces it (`plannedRoundsRequested`), else planned
/// greedy decode without drafts; neither reads rejected history.
pub fn plannedSpeculationRequested(backend: ops.BackendKind, target: gpt_mod.Config, draft: ?gpt_mod.Config, config: GenerationConfig) bool {
    const draft_config = draft orelse return false;
    if (!draft_config.gemma4_mtp_assistant or (backend != .metal and backend != .cuda)) return false;
    if (!isPureGreedyConfig(config) or config.grammar != null or config.kv_cache_mode == .select_v1 or config.prompt_cache_enabled) return false;
    if (draft_config.sliding_window > target.sliding_window) return false;
    // On CUDA, as on Metal, drafting trails planned greedy decode: E2B
    // (GB10, 256 tokens) drafted through the gated decoder at 23-32 tok/s
    // and as planned rounds at 34-46 against 110-128 greedy, and neither
    // kept greedy's tokens at every depth (plan-execution.md, "Gemma 4
    // 26B-A4B planned decode on CUDA").
    return gpt_arch.plainKvServes(&target) and plannedStepsRequested(backend, &target);
}

/// Whether a request on the planned route (`plannedSpeculationRequested`)
/// drafts as planned rounds: only a measurement that forces speculation and
/// asks for them (`planned_rounds`). Every other request there decodes as
/// planned greedy steps, with the same tokens, and never loads the
/// assistant: at the Gemma 4 assistants' acceptance (0.36-0.42 at k = 2)
/// rounds trail planned greedy decode at every measured context
/// (docs/design/inference/plan-execution.md, "Forced drafts on the planned route").
pub fn plannedRoundsRequested(config: GenerationConfig) bool {
    return config.planned_speculation and config.planned_rounds and config.speculation_policy == .force;
}

const requiresCudaDecodeGraphBeforeEagerFallback = decoder_routes.requiresCudaDecodeGraphBeforeEagerFallback;

fn hasSamplingPenalties(config: GenerationConfig) bool {
    return config.repetition_penalty != 1.0 or
        config.frequency_penalty != 0 or
        config.presence_penalty != 0;
}

fn compiledSampleRequestEligible(
    config: GenerationConfig,
    has_grammar: bool,
    has_suppress_token_ids: bool,
) bool {
    return decoder_routes.compiledSampleRequestEligible(decoderRouteRequest(config), has_grammar, has_suppress_token_ids);
}

const metalCompiledSampledDecodeDefaultEligible = decoder_forward.compiledSampledDecodeDefaultEligible;

test "compiled sampled decode defaults only to qualified Gemma4 E2B geometry" {
    const e2b: gpt_mod.Config = .{
        .family = .gemma,
        .gemma4_channel_protocol = true,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .sliding_window = 512,
        .intermediate_size = 6144,
        .num_kv_shared_layers = 20,
    };
    try std.testing.expect(metalCompiledSampledDecodeDefaultEligible(e2b));
    inline for (.{ "hidden_size", "num_hidden_layers", "num_attention_heads", "num_key_value_heads", "attention_head_dim", "global_head_dim", "sliding_window", "intermediate_size", "num_kv_shared_layers" }) |field| {
        var other = e2b;
        @field(other, field) += 1;
        try std.testing.expect(!metalCompiledSampledDecodeDefaultEligible(other));
    }
    var other = e2b;
    other.family = .qwen3;
    try std.testing.expect(!metalCompiledSampledDecodeDefaultEligible(other));
    other = e2b;
    other.gemma4_channel_protocol = false;
    try std.testing.expect(!metalCompiledSampledDecodeDefaultEligible(other));
    other = e2b;
    other.gemma4_mtp_assistant = true;
    try std.testing.expect(!metalCompiledSampledDecodeDefaultEligible(other));
}

test "compiled sampled decode rejects grammar and static suppression before submission" {
    const sampled = GenerationConfig{ .temperature = 0.8, .top_p = 0.95 };
    try std.testing.expect(compiledSampleRequestEligible(sampled, false, false));
    try std.testing.expect(!compiledSampleRequestEligible(sampled, true, false));
    try std.testing.expect(!compiledSampleRequestEligible(sampled, false, true));
    try std.testing.expect(!compiledSampleRequestEligible(.{}, false, false));
}

/// The only materialization a prefill chunk is allowed to produce. Keeping
/// this separate from chunk position prevents an intermediate chunk from
/// accidentally invoking the vocabulary projection just because its output
/// is represented by the same forward API as the final chunk.
const PrefillOutputIntent = decoder_routes.PrefillOutputIntent;

const prefillOutputIntent = decoder_routes.prefillOutputIntent;

const shouldUsePrefillFirstTokenPath = decoder_routes.shouldUsePrefillFirstTokenPath;

fn shouldUseCudaPrefillGreedyToken(
    backend_kind: ops.BackendKind,
    config: GenerationConfig,
    allow_resident_greedy_token: bool,
    has_suppress_token_ids: bool,
    enabled: bool,
) bool {
    return decoder_routes.shouldUseCudaPrefillGreedyToken(backend_kind, decoderRouteRequest(config), allow_resident_greedy_token, has_suppress_token_ids, enabled);
}

fn shouldUsePreparedQwenPrefillGreedyToken(backend: ops.BackendKind, model: gpt_mod.Config, config: GenerationConfig, allow: bool, needs_host_logits: bool, enabled: bool) bool {
    return decoder_routes.shouldUsePreparedQwenPrefillGreedyToken(backend, model, decoderRouteRequest(config), allow, needs_host_logits, enabled);
}

const directPrefillExecutionMutex = decoder_routes.directPrefillExecutionMutex;

const prefillFinalChunkNeedsDirectExecution = decoder_routes.prefillFinalChunkNeedsDirectExecution;

const shouldUseMetalGemmaTargetLastLogits = decoder_routes.shouldUseMetalGemmaTargetLastLogits;

const shouldUseSingletonScheduledGemmaPrefillFrame = decoder_step_executor.shouldUseSingletonScheduledGemmaPrefillFrame;

/// A scheduled prefill chunk may be followed by a generic final-hidden/logits
/// forward or by another request. Keep the direct runtime's gathered KV span
/// strictly inside this attempt; paged KV storage remains the handoff boundary.
const runWithDecoderRuntimeResetBoundary = decoder_step_executor.runWithDecoderRuntimeResetBoundary;

const batchKvMutationMutex = decoder_routes.batchKvMutationMutex;

const coalescedPrefillChunkSizeForFirstToken = decoder_routes.coalescedPrefillChunkSizeForFirstToken;

const schedulerChunkForPrefillIteration = decoder_routes.schedulerChunkForPrefillIteration;

const wholeModelPrefillChunkSize = decoder_routes.wholeModelPrefillChunkSize;

/// Select the geometry used by whole-model prefill after request admission.
/// Split-SWA execution needs a bounded chunk even when no explicit value was
/// provided. Full-history execution preserves its legacy single-pass default,
/// but must honor a non-zero admitted chunk so execution cannot exceed the
/// scratch geometry reserved by the server.
const wholeModelExecutionPrefillChunkSize = decoder_routes.wholeModelExecutionPrefillChunkSize;

fn validateSpeculativeK(draft_requested: bool, speculative_k: u32) !void {
    if (draft_requested and
        (speculative_k == 0 or speculative_k > runtime.tier.memory.generation_max_speculative_k))
    {
        return error.InvalidSpeculativeK;
    }
}

pub const DecoderRuntimeDebugStats = struct {
    forward_attempts: u64 = 0,
    flag_disabled: u64 = 0,
    backend_not_device_decode: u64 = 0,
    scheduler_blocked: u64 = 0,
    graph_blocked: u64 = 0,
    first_token_blocked: u64 = 0,
    kv_missing: u64 = 0,
    non_greedy: u64 = 0,
    grammar_blocked: u64 = 0,
    device_token_handoff_attempts: u64 = 0,
    device_token_handoff_hits: u64 = 0,
    device_token_handoff_fallbacks: u64 = 0,
    device_token_handoff_seeds: u64 = 0,
    prepare_attempts: u64 = 0,
    prepare_flag_disabled: u64 = 0,
    prepare_backend_not_device_decode: u64 = 0,
    prepare_kv_missing: u64 = 0,
    prepare_scheduler_blocked: u64 = 0,
    prepare_graph_blocked: u64 = 0,
    prepare_arch_blocked: u64 = 0,
    prepare_model_blocked: u64 = 0,
    prepare_calls: u64 = 0,
    input_attempts: u64 = 0,
    input_flag_disabled: u64 = 0,
    input_backend_not_device_decode: u64 = 0,
    input_kv_missing: u64 = 0,
    input_arch_blocked: u64 = 0,
    input_model_blocked: u64 = 0,
    input_seq_empty: u64 = 0,
    input_successes: u64 = 0,
    replay_last_logits_fallbacks: u64 = 0,
};

var decoder_runtime_debug_stats = DecoderRuntimeDebugStats{};
const decoder_runtime_layer_count: usize = 2;

pub fn resetDecoderRuntimeDebugStats() void {
    decoder_runtime_debug_stats = .{};
}

pub fn getDecoderRuntimeDebugStats() DecoderRuntimeDebugStats {
    return decoder_runtime_debug_stats;
}

/// Exercise the retained 32K device envelope alongside the extended planner tests.
/// Reserve multi-chunk prefill and a bounded decode tail. Reserving a large
/// output limit for a short prompt wastes allocation time on early EOS.
/// Reservation uses the same 16-token page alignment as request admission.
const cudaE4bPrefillKvCapacity = decoder_routes.cudaE4bPrefillKvCapacity;

test "CUDA prefill KV reservation respects admitted length and supported geometry" {
    const config = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_kv_shared_layers = 18,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .max_position_embeddings = 32768,
    };
    try std.testing.expectEqual(@as(?usize, 8208), cudaE4bPrefillKvCapacity(config, 8189, 16, 32768));
    try std.testing.expectEqual(@as(?usize, 32768), cudaE4bPrefillKvCapacity(config, 32752, 16, 32768));
    try std.testing.expectEqual(@as(?usize, 8448), cudaE4bPrefillKvCapacity(config, 8192, 16384, 32768));
    try std.testing.expectEqual(@as(?usize, 8448), cudaE4bPrefillKvCapacity(config, 8192, 257, 32768));
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 2048, 16384, 32768) == null);
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 20, 4096, 32768) == null);
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 32753, 16, 32768) == null);
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, std.math.maxInt(usize), 16, 32768) == null);
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 1, 0, 32768) == null);
    var other = config;
    other.num_kv_shared_layers = 0;
    try std.testing.expect(cudaE4bPrefillKvCapacity(other, 100, 16, 32768) == null);
    other = config;
    other.max_position_embeddings = 4096;
    try std.testing.expect(cudaE4bPrefillKvCapacity(other, 8189, 16, 32768) == null);
}

pub const NativeDecodeState = graph_mod.decode_state_runtime.NativeDecodeState;

const BorrowedDecodeStateRuntime = graph_mod.decode_state_runtime.BorrowedDecodeStateRuntime;

const reserveSpeculativeTargetVerification = decoder_forward.reserveSpeculativeTargetVerification;

const retryDirectPrefillAfterMemoryBudgetExceeded = decoder_prefill.retryAfterMemoryBudgetExceeded;

const MixedBatchDecodeItem = decode_batch.Item;
const buildOwnedMixedBatchDecodeContextWithMrope = decode_batch.buildWithPositions;
const buildOwnedMixedBatchDecodeContextLayout = decode_batch.buildLayout;

const Qwen3VlParityImageJson = struct {
    source_width: usize,
    source_height: usize,
    resized_width: usize,
    resized_height: usize,
    grid_thw: [3]u32,
    patch_rows: usize,
    patch_columns: usize,
    spatial_patch_f32le_sha256: []const u8,
    positioned_embedding_f32le_sha256: []const u8,
    vision_trace_layer: ?usize,
    vision_trace_f32le_sha256: ?[]const u8,
};

const Qwen3VlParityTensorDigestJson = struct {
    value_count: usize,
    f32le_sha256: []const u8,
};

fn writeQwen3VlParityEvidence(
    allocator: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    patch_path: ?[]const u8,
    placeholder_token_ids: []const i32,
    prepared: *const qwen3vl_projector.PreparedPrompt,
    projected: *const qwen3vl_projector.ProjectedImages,
) !void {
    if (projected.preprocess_evidence.len != projected.grids.len or
        projected.preprocess_evidence.len != projected.tokens_per_image.len)
    {
        return error.MissingQwen3VlPreprocessEvidence;
    }
    const images = try allocator.alloc(Qwen3VlParityImageJson, projected.preprocess_evidence.len);
    defer allocator.free(images);
    for (projected.preprocess_evidence, 0..) |*evidence, i| {
        images[i] = .{
            .source_width = evidence.source_width,
            .source_height = evidence.source_height,
            .resized_width = evidence.resized_width,
            .resized_height = evidence.resized_height,
            .grid_thw = .{ evidence.grid.temporal, evidence.grid.height, evidence.grid.width },
            .patch_rows = evidence.patch_rows,
            .patch_columns = evidence.patch_columns,
            .spatial_patch_f32le_sha256 = &evidence.spatial_patch_f32le_sha256,
            .positioned_embedding_f32le_sha256 = &evidence.positioned_embedding_f32le_sha256,
            .vision_trace_layer = evidence.vision_trace_layer,
            .vision_trace_f32le_sha256 = if (evidence.vision_trace_f32le_sha256) |*digest| digest else null,
        };
    }
    var visual_token_count: usize = 0;
    for (projected.tokens_per_image) |count| {
        visual_token_count = std.math.add(usize, visual_token_count, count) catch return error.RequestTooLarge;
    }
    var patch_value_count: usize = 0;
    for (projected.preprocess_evidence) |evidence| {
        const image_values = std.math.mul(usize, evidence.patch_rows, evidence.patch_columns) catch
            return error.RequestTooLarge;
        patch_value_count = std.math.add(usize, patch_value_count, image_values) catch return error.RequestTooLarge;
    }
    if (projected.preprocess_spatial_patches.len != patch_value_count) {
        return error.MissingQwen3VlPreprocessEvidence;
    }
    const projected_digest = qwen3vl_projector.sha256F32LeHex(projected.embeddings);
    const deepstack_digest = qwen3vl_projector.sha256F32LeHex(projected.deepstack_embeddings);
    const deepstack_tap_value_count = std.math.mul(usize, visual_token_count, projected.hidden_size) catch
        return error.RequestTooLarge;
    const expected_deepstack_values = std.math.mul(
        usize,
        deepstack_tap_value_count,
        projected.deepstack_layer_count,
    ) catch return error.RequestTooLarge;
    if (projected.deepstack_embeddings.len != expected_deepstack_values) {
        return error.MissingQwen3VlPreprocessEvidence;
    }
    const deepstack_tap_hashes = try allocator.alloc([64]u8, projected.deepstack_layer_count);
    defer allocator.free(deepstack_tap_hashes);
    const deepstack_taps = try allocator.alloc(Qwen3VlParityTensorDigestJson, projected.deepstack_layer_count);
    defer allocator.free(deepstack_taps);
    for (deepstack_taps, deepstack_tap_hashes, 0..) |*tap, *digest, index| {
        const values = projected.deepstack_embeddings[index * deepstack_tap_value_count ..][0..deepstack_tap_value_count];
        digest.* = qwen3vl_projector.sha256F32LeHex(values);
        tap.* = .{ .value_count = values.len, .f32le_sha256 = digest[0..] };
    }
    if (patch_path) |raw_path| try writeF32LeFile(allocator, io, raw_path, projected.preprocess_spatial_patches);
    const json = try std.json.Stringify.valueAlloc(allocator, .{
        .schema = "antfly.qwen3vl.parity.v1",
        .placeholder_token_ids = placeholder_token_ids,
        .expanded_token_ids = prepared.token_ids,
        .mrope_position_ids = prepared.plan.mrope_positions,
        .images = images,
        .visual_token_count = visual_token_count,
        .deepstack_layer_count = prepared.deepstack_layer_count,
        .projected_embedding_value_count = projected.embeddings.len,
        .projected_embedding_f32le_sha256 = projected_digest[0..],
        .deepstack_embedding_value_count = projected.deepstack_embeddings.len,
        .deepstack_embedding_f32le_sha256 = deepstack_digest[0..],
        .deepstack_taps = deepstack_taps,
        .mrope_position_delta = prepared.plan.mrope_position_delta,
        .spatial_patch_f32le_path = patch_path,
        .spatial_patch_value_count = patch_value_count,
    }, .{});
    defer allocator.free(json);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = json });
}

const writeF32LeFile = @import("../util/c_file.zig").writeF32LeFile;

/// The literal marker is emitted by the fallback chat template. Released
/// Qwen templates already emit tokenizer-native vision start/pad/end tokens.
pub const QwenImageMarkers = struct {
    image: i32,
    start: i32,
    end: i32,

    const literal = "<start_of_image>";

    pub fn forPrompt(config: gpt_mod.Config, prompt: []const u8) ?QwenImageMarkers {
        if ((config.family != .qwen3_5 and config.family != .qwen3_vl) or
            std.mem.indexOf(u8, prompt, literal) == null) return null;
        return .{ .image = config.image_token_index, .start = config.boi_token_index, .end = config.eoi_token_index };
    }
};

/// Prompt tokenization computed before the pipeline runs (e.g. by server
/// admission). All slices are borrowed; the owner must keep them alive for the
/// whole generate call and frees them afterwards.
pub const PreEncodedPrompt = struct {
    ids: []const i32,
    attention_mask: []const i32,
    /// Truncation limit the encode was validated against. Reuse requires an
    /// exact match with the limit the pipeline derives for the request.
    prompt_token_limit: usize,
    qwen_markers: ?QwenImageMarkers = null,

    fn matches(self: PreEncodedPrompt, limit: usize, markers: ?QwenImageMarkers) bool {
        return self.ids.len == self.attention_mask.len and self.prompt_token_limit == limit and std.meta.eql(self.qwen_markers, markers);
    }
};

/// Native generation pipeline using ComputeBackend + GPT arch directly.
/// Runs autoregressive decoding: tokenize → loop(gpt_arch.forward → sample → append).
pub const QwenPrefillBatchHook = struct {
    ptr: *anyopaque,
    run_fn: *const fn (*anyopaque, *decoder_prefill.PositionedRequest) anyerror!decoder_prefill.Output,
};

pub const QwenVisionBatchHook = struct {
    ptr: *anyopaque,
    encode_fn: *const fn (*anyopaque, std.mem.Allocator, []const []const u8, qwen3vl_projector.Limits) anyerror!qwen3vl_projector.ProjectedImages,
};

pub const DecoderStepPublication = NativeGenerationPipeline.StepPublication;

const ExecutionScope = @import("../ops/execution_scope.zig").Scope;
pub const selectPjrtDecoderCache = @import("../execution/resident_decoder.zig").select;

/// Planned decode state of a pipeline (`plainKvLogits`): views of the
/// sequence's paged KV and the plan its steps run through.
const PlainKvDecode = struct {
    cache: gpt_arch.PlainKvCache,
    /// Recurrent layers' state for planned steps (`PlainRecurrentState`).
    recurrent: ?gpt_arch.PlainRecurrentState = null,
    /// The sequence's M-RoPE text position minus its cache row.
    position_delta: i64 = 0,
    plan: *plan_mod.PlanCompute,
    /// The paged sequence the views stand for.
    sequence_id: runtime.kv.manager.SequenceId,
    /// The request's decode state (`batchIdentity`): a server makes a KV
    /// manager per request, so sequence ids repeat across requests.
    owner: u64 = 0,
    /// A greedy step submitted ahead of its caller (`plainKvPipelinedStep`).
    pending: ?Pending = null,
    /// The token slot the next pipelined step stages into.
    next_slot: usize = 0,
    /// A pipelined step declined; this sequence takes ordinary steps.
    pipeline_declined: bool = false,
    /// The last pipelined step's forward ran unguided, so its final
    /// segment was not framed and could not stage the token; the next
    /// step, guided by it, can.
    pipeline_unguided: bool = false,
    /// On a backend that relaunches recorded segments (CUDA graphs), the
    /// one buffer every pipelined step reads its token from: outside the
    /// plan's arena, so no step's own allocations can alias it, and at one
    /// address, so the recording relaunches from the first step on.
    step_token: ?ops.CT = null,

    const Pending = struct {
        /// The token after the first `length` ids, on the device.
        token: ops.CT,
        /// The mapped slot its frame copies the token into.
        slot: usize,
        length: usize,
        /// The id the step was fed, `ids[length - 1]`.
        input: i64,
        /// False when `token` is the sequence's `step_token`, which the
        /// pending step does not own.
        owned: bool = true,

        fn release(self: Pending, cb: *const ComputeBackend) void {
            if (self.owned) cb.free(self.token);
        }
    };

    /// Pipelined greedy steps: the backend submits frames without waiting
    /// and stages a chosen token into mapped memory. A backend whose plan
    /// segments are recordings it launches without waiting (CUDA graphs)
    /// takes them where `segment_steps` (the step's token comes from a
    /// fused head, so it needs no `argmaxTokenTensor`).
    /// `ANTFLY_GPT_PLAIN_KV_PIPELINE=0` turns them off.
    fn pipelines(cb: *const ComputeBackend, segment_steps: bool) bool {
        if (!platform.env.getenvBoolDefault("ANTFLY_GPT_PLAIN_KV_PIPELINE", true)) return false;
        const commands = cb.vtable.regions.commands;
        const decoder = cb.vtable.regions.decoder;
        if (decoder.stageToken == null or decoder.stagedToken == null) return false;
        if (cb.vtable.regions.plan_segment.begin != null) return segment_steps;
        return commands.submitFrame != null and commands.waitSubmittedFrame != null and cb.vtable.argmaxTokenTensor != null;
    }

    /// Wait for a step in flight and drop its token. Its cache row is
    /// rewritten by whichever step next writes that position.
    fn drain(self: *PlainKvDecode, cb: *const ComputeBackend) void {
        const pending = self.pending orelse return;
        self.pending = null;
        self.plan.waitSubmitted() catch {};
        pending.release(cb);
    }

    /// Whether a model such a step serves (`gpt.plainKvServes`) decodes with
    /// planned steps. Unset, a sequence that has the backend to itself takes
    /// them where they beat the backend's own decode on release timing
    /// (`BackendTraits.planned_decode`). `ANTFLY_GPT_PLAIN_KV=0` turns them
    /// off, and `1` turns them on for a backend whose trait is off.
    fn enabled(cb: *const ComputeBackend, serves: bool, alone: bool, fixed: bool) bool {
        if (!serves) return false;
        const value = platform.env.getenv("ANTFLY_GPT_PLAIN_KV") orelse "";
        if (value.len == 0 or fixed) return alone and cb.traits().planned_decode;
        return std.mem.eql(u8, value, "1");
    }

    /// Which `PlainRecurrentState` slot a step at `position` reads: each parity
    /// is its own recording. 2 for a model without recurrent state.
    fn recurrentParity(self: *const PlainKvDecode, position: usize) u64 {
        return if (self.recurrent) |*state| state.slot(position) else 2;
    }

    /// Return the recurrent state to the sequence's eager cache and stop
    /// using the slots, before an eager step or at the end of the request.
    fn finishRecurrent(self: *PlainKvDecode, cb: *const ComputeBackend) void {
        const linear = if (self.recurrent) |*value| value else return;
        self.drain(cb);
        linear.writeBack(cb) catch |err| {
            std.log.err("plain kv: recurrent state write-back failed: {s}", .{@errorName(err)});
            platform.inference_process_supervisor.restartWorker();
        };
        linear.deinit(cb);
        self.recurrent = null;
    }

    fn deinit(self: *PlainKvDecode, cb: *const ComputeBackend) void {
        self.drain(cb);
        if (self.step_token) |token| cb.free(token);
        self.step_token = null;
        self.finishRecurrent(cb);
        self.plan.setPipelined(false) catch {};
        if (plan_mod.stats_requested()) plan_mod.logStats(self.plan);
        self.plan.destroy();
        self.cache.deinit(cb);
    }
};

pub const NativeGenerationPipeline = struct {
    /// Token publication is bounded; GPU steps reuse two frame/logit banks.
    pub const max_gpu_token_burst_width: usize = pending_step.AcceptedTokens.max_count;
    allocator: std.mem.Allocator,
    io: ?std.Io = null,
    cb: ComputeBackend,
    /// Batch-1 planned decode over views of the sequence's paged KV
    /// (`ANTFLY_GPT_PLAIN_KV`), made on the first step.
    plain_kv: ?*PlainKvDecode = null,
    /// The sequence length a request's last planned step ends at; a
    /// pipelined step submits no successor past it.
    plain_kv_stop_length: usize = std.math.maxInt(usize),
    /// The scheduler's decode-only steps as planned forwards, made on the
    /// first step that can take them.
    planned_batch: ?*@import("../execution/planned_batch.zig").PlannedBatch = null,
    memory_trace_plan: ?runtime.tier.memory.AdmissionAmounts = null,
    session: ?backends.Session = null,
    pjrt_decoder_cache: ?bool = null,
    pjrt_decoder_cache_used: bool = false,
    resident_prefill_steps: ?usize = null,
    resident_prefill_head_skips: ?usize = null,
    compiled_decoder: ?*@import("../execution/resident_decoder.zig").Decoder = null,
    compiled_media_prefix: ?*@import("../execution/media_prefix.zig").Prefix = null,
    /// Optional observation-only model capability; never changes provider,
    /// compiled graph, residency, numerical policy or Session attribution.
    diagnostics_binding: ?@import("../execution/invocation_observation.zig").Binding = null,
    draft_diagnostics_binding: ?@import("../execution/invocation_observation.zig").Binding = null,
    /// Borrowed invocation budget; portable video scratch is additional to the
    /// generation estimate and must also respect offline CLI memory limits.
    media_run_budget: ?*runtime.tier.memory.RunBudget = null,
    transport_inspection: ?*@import("embedding_gemma2_video.zig").InspectionScope = null,
    executor_prompt_limit: ?usize = null,
    /// Borrowed process credit for media preparation, held until generate returns.
    media_prepaid: @import("preprocessing_memory.zig").Credit = .{},
    /// An operator's scratch cap. Zero leaves the automatic cap free to grow.
    explicit_scratch_limit: usize = 0,
    gpt_config: gpt_mod.Config,
    kv_dtype: ?runtime.kv.pool.KvDType = null,
    /// Content-bound identity of this loaded model generation.
    attention_match_identity: ?runtime.kv.attention_match_checkpoint.Identity = null,
    checkpoint_prepare: ?*decoder_checkpoint.PrepareRequest = null,
    checkpoint_resume: ?*NativeCheckpointResume = null,
    shared_moe_cache: ?*runtime.moe.shared.SharedExpertCache = null,
    tokenizer: tokenizer_mod.Tokenizer,
    add_bos_token: bool = false,
    bos_token: []const u8 = "",
    chat_template: ?*const ChatTemplate = null,
    prompt_override: ?[]const u8 = null,
    /// Optional pre-rendered chat prompt (borrowed) from the caller's
    /// admission estimate. Only valid when rendered from the exact messages,
    /// template, and enable_thinking option this generate call receives;
    /// ignored when prompt_override is set.
    preformatted_prompt: ?[]const u8 = null,
    /// Optional pre-encoded tokenization of `preformatted_prompt`. Used only
    /// when its recorded token limit matches the request's derived limit.
    pre_encoded_prompt: ?PreEncodedPrompt = null,
    prompt_image_limits: ?qwen3vl_projector.Limits = null,
    /// Optional lightweight cancellation/progress hook. Unlike TokenCallback,
    /// this is polled for every decoded step even when channel projection is
    /// intentionally withholding private reasoning text.
    continue_ctx: ?*anyopaque = null,
    continue_fn: ?*const fn (ctx: *anyopaque) bool = null,
    execution_control: ?InferenceExecutionControl = null,
    /// Local diagnostics may request the complete generated sequence. Serving
    /// callers must keep the default so private Gemma4 channel tokens stay hidden.
    return_raw_token_ids: bool = false,
    /// Optional caller-owned vocabulary row for offline first-token qualification.
    /// Receives the final, softcapped prefill logits consumed by the sampler.
    prefill_logits_out: ?[]f32 = null,
    print_timing: bool = false,
    failure_trace: ?*GenerationFailureTrace = null,
    model_dir: ?[]const u8 = null,
    artifact_dir: ?[]const u8 = null,
    gguf_projector_path: ?[]const u8 = null,
    /// The model's open projector file for Gemma media prompts. Null makes
    /// the pipeline open (and parse) the projector for the request.
    projector_store: ?*gemma4_projector.ProjectorStore = null,
    projector_mapping_admission: ?ComputeBackend.AuxiliaryWeights.Admission = null,
    /// Preserve cached acquisition failures for media without penalizing a
    /// text-only request or retrying through an unbound pathname fallback.
    projector_store_error: ?anyerror = null,
    decode_state: ?*NativeDecodeState = null,
    scheduler: ?*runtime.scheduler.native_generate.NativeGenerateCoordinator = null,
    scheduler_lease: ?*runtime.scheduler.native_generate.Lease = null,
    qwen_vision_batch: ?QwenVisionBatchHook = null,
    qwen_prefill_batch: ?QwenPrefillBatchHook = null,
    /// Serializes the shared model backend for one claimed scheduler step.
    /// Request-local tokenization and sampling remain outside this lock.
    execution_lock: ?*std.atomic.Mutex = null,
    generation_admission: ?*runtime.scheduler.generation_admission.Lane = null,
    request_started_ns: u64 = 0,
    /// Optional FIFO/event admission for the same atomic backend mutex.
    execution_gate: ?*execution_control_mod.ExecutionLane = null,
    execution_pause: ?*const execution_control_mod.ExecutionPause = null,
    execution_cleanup_owner: ?*const @import("../execution/cleanup_owner.zig").Owner = null,
    vision_publication: ?*@import("../execution/architecture_session.zig").VisionPublicationStorage = null,
    /// Invocation-local receiver, never retained by a cached runtime or graph.
    request_finish: ?*graph_mod.model_runtime.RequestFinish = null,
    draft_execution_cleanup_owner: ?*const @import("../execution/cleanup_owner.zig").Owner = null,
    /// Optional bounded polling for a shared epoch gate; zero retains yielding.
    execution_contention_wait_ns: u64 = 0,
    prepared_lighton_decode: bool = false,
    single_frame_lighton_decode: bool = false,
    gpu_token_burst_lighton_decode: bool = false,
    gpu_token_burst_width: u8 = 2,
    packed_prefill_items: u8 = 1,
    /// Zero retains whole-prefix prefill; captured by the owning reader epoch.
    prepared_qwen_prefill_chunk_rows: u16 = 0,
    packed_shared_frame: bool = false,
    gpu_greedy_stream_lighton_decode: bool = false,
    executor_sequence_control: ?InferenceExecutionControl = null,
    execution_phase_waiters: ?*std.atomic.Value(usize) = null,
    execution_phase_wake: ?*std.Io.Event = null,
    execution_phase_wake_io: ?std.Io = null,
    executor_tail_steps: usize = 0,
    /// Optional smaller draft model for speculative decoding. When set
    /// together with `GenerationConfig.draft_model`, the generate loop
    /// proposes K tokens with the draft and verifies them against the
    /// target (this pipeline) in a single forward pass.
    draft_cb: ?ComputeBackend = null,
    draft_gpt_config: ?gpt_mod.Config = null,
    draft_decode_state: ?*NativeDecodeState = null,
    prompt_cache: ?*runtime.kv.prompt_cache.PromptPrefixCache = null,
    /// Borrowed exact request-local Native metadata; invalidated when generation returns.
    native_prefix_binding: ?decoder_storage.NativePrefixBinding = null,
    /// Optional graph cache for graph-mode execution. When non-null,
    /// the decode loop traces the forward pass once, caches the graph,
    /// and replays it through the interpreter on subsequent steps.
    graph_cache: ?*graph_mod.cache.GraphCache = null,
    /// Optional device mesh for multi-device inference. graphForward only
    /// dispatches through the multi-device executor when this is set and
    /// parallel_config requests real sharding across multiple devices.
    device_mesh: ?*graph_mod.device_mesh.DeviceMesh = null,
    /// Parallel execution strategy for multi-device graph execution.
    /// `.single` or null falls back to the normal single-device path.
    parallel_config: ?graph_mod.parallel_strategy.ParallelConfig = null,
    /// Optional explicit compiled partition backend. When set, graphForward
    /// partitions the single-device graph and compiles eligible subgraphs
    /// for the requested backend while the host backend handles fallbacks.
    compiled_partition_backend: ?ops.BackendKind = null,
    /// Whether the compiled backend should attach bounded partitions or
    /// only proceed when it can own the whole traced graph shape.
    compiled_attachment_target: graph_mod.compiled_backend.AttachmentTarget = .partitioned,
    /// Optional PJRT client for TPU/CPU partition execution. Type-erased
    /// pointer to pjrt.Client; used by the compiled backend registry.
    pjrt_client: ?*anyopaque = null,
    /// Defaults to the loaded PJRT session policy when a session owns the client.
    pjrt_media_bucket_rows: usize = 0,
    pjrt_precision: ?@import("../execution/precision.zig").Policy = null,
    pjrt_admission: ?*const @import("../graph/pjrt_admission_context.zig").Context = null,
    pjrt_plugin_path: ?[:0]const u8 = null,

    const prefetch_drain_budget_per_step: usize = 4;
    const default_mtp_zero_match_fallback_rounds: usize = 16;

    fn executionAccess(self: *const NativeGenerationPipeline, mutex: *std.atomic.Mutex) execution_control_mod.ExecutionAccess {
        const shared = self.execution_lock == mutex;
        return .{
            .mutex = mutex,
            .backend = if (shared) self.cb else null,
            .gate = if (shared) self.execution_gate else null,
            .pause = if (shared) self.execution_pause else null,
            .io = self.io,
            .control = self.execution_control,
            .contention_wait_ns = self.execution_contention_wait_ns,
            .phase_waiters = if (shared) self.execution_phase_waiters else null,
            .phase_wake = self.execution_phase_wake,
            .phase_wake_io = self.execution_phase_wake_io,
        };
    }

    fn lockExecution(self: *const NativeGenerationPipeline, mutex: *std.atomic.Mutex) !ExecutionScope {
        return (try self.executionAccess(mutex).acquireScope()).?;
    }

    fn storeGeneratedPrefixBestEffort(
        self: *const NativeGenerationPipeline,
        cache: *runtime.kv.prompt_cache.PromptPrefixCache,
        namespace: []const u8,
        tokens: []const i64,
        sequence_id: runtime.kv.manager.SequenceId,
    ) void {
        // Simple/block_hash modes do not retain continuations. Check under the
        // metadata lock before waiting for execution; store revalidates later.
        if (!cache.generatedPrefixStoreEnabled()) return;
        var scope = if (self.execution_lock) |mutex| self.lockExecution(mutex) catch |err| {
            // Optional publication must not fail an already completed result.
            std.log.warn("radix continuation cache scope unavailable: {s}", .{@errorName(err)});
            return;
        } else null;
        defer if (scope) |*active| active.deinit();
        cache.storeGeneratedPrefixFromSequence(namespace, tokens, sequence_id) catch |err| {
            std.log.warn("radix continuation cache store failed: {s}", .{@errorName(err)});
        };
    }

    fn lockKvMetadata(self: *const NativeGenerationPipeline, mutex: *std.atomic.Mutex) !ExecutionScope {
        return self.lockExecutionPhase(mutex, decoder_storage.kvMetadataPhase(&self.cb, self.prompt_cache != null));
    }

    fn lockExecutionPhase(self: *const NativeGenerationPipeline, mutex: *std.atomic.Mutex, phase: @import("../ops/execution_scope.zig").Phase) !ExecutionScope {
        return (try self.executionAccess(mutex).acquireScopeForPhase(phase)).?;
    }
    fn lockExecutionForCleanup(self: *const NativeGenerationPipeline, mutex: *std.atomic.Mutex) ExecutionScope {
        return self.executionAccess(mutex).acquireCleanupScope().?;
    }
    pub const AttentionMatchQueryOptions = decoder_checkpoint.QueryOptions;

    pub const AttentionMatchQueryStats = decoder_checkpoint.QueryStats;

    /// Restore a bounded, decoded checkpoint into a new request owner. The
    /// loaded model supplies identity and geometry; the uploaded header never
    /// grants compatibility. The caller supplies the complete rendered prompt.
    /// Returned logits belong to the caller and represent the saved boundary.
    pub fn validateAttentionMatchResume(self: *NativeGenerationPipeline, saved: runtime.kv.attention_match_checkpoint.State, full_prompt: []const u32, max_new_tokens: usize) !void {
        var executor = self.checkpointRuntime();
        return executor.validateAttentionMatchResume(saved, full_prompt, max_new_tokens);
    }

    pub fn restoreAttentionMatchState(self: *NativeGenerationPipeline, saved: runtime.kv.attention_match_checkpoint.State, full_prompt: []const u32, max_new_tokens: usize, diagnostic_only: bool, destination: *NativeDecodeState) ![]f32 {
        var executor = self.checkpointRuntime();
        return executor.restoreAttentionMatchState(saved, full_prompt, max_new_tokens, diagnostic_only, destination);
    }

    /// Private end-to-end portable restore check. Compare a fresh imported owner
    /// against an independent clone of the fitted cache, without replaying its
    /// prefix or mutating the live request. This checks restore parity, not the
    /// lossy fit's quality against original full KV (qualified separately).
    fn verifyRestoredAttentionMatch(self: *NativeGenerationPipeline, tokens: []const i64, logits: []const f32, source: *const NativeDecodeState) !void {
        var executor = self.checkpointRuntime();
        return executor.verifyRestoredAttentionMatch(tokens, logits, source);
    }

    fn resumeNativeCheckpoint(self: *NativeGenerationPipeline, request: *NativeCheckpointResume, tokens: []const i64, max_new_tokens: usize, state: *NativeDecodeState, config: GenerationConfig) !PrefillOutput {
        const saved = if (request.checkpoint) |owned| owned.state else return error.InvalidNativeCheckpointRequest;
        if (tokens.len < saved.tokens.len) return error.KvCheckpointPrefixMismatch;
        const restored_tokens = saved.tokens.len;
        const appended_tokens = tokens.len - restored_tokens;
        const ids = try self.allocator.alloc(u32, tokens.len);
        defer self.allocator.free(ids);
        for (tokens, ids) |token, *id| id.* = std.math.cast(u32, token) orelse return error.InvalidKvCheckpoint;
        var append_config = config;
        var append_plan: ?runtime.scheduler.native_generate.PrefillChunkPlan = null;
        defer if (append_plan) |*plan| plan.deinit(self.allocator);
        if (appended_tokens > 0) {
            append_plan = try decoder_checkpoint.planRestoredSuffix(
                self.allocator,
                config.prefill_chunk_plan,
                tokens.len,
                restored_tokens,
            );
            append_config.prefill_chunk_plan = append_plan.?;
            append_config.prefill_chunk_size = append_plan.?.max_chunk_rows;
        }
        const logits = try self.restoreAttentionMatchState(saved, ids, max_new_tokens, false, state);
        request.checkpoint.?.deinit();
        request.checkpoint = null;
        request.restored_tokens = restored_tokens;
        request.appended_tokens = appended_tokens;
        if (appended_tokens == 0) return .{ .last_logits = logits };
        self.allocator.free(logits);
        return self.executePrefill(tokens[restored_tokens..], tokens.len, restored_tokens, state, append_config, false, false, null);
    }

    fn prepareNativeCheckpoint(self: *NativeGenerationPipeline, request: *decoder_checkpoint.PrepareRequest, tokens: []const i64, logits: []const f32, source: *const NativeDecodeState) !void {
        var executor = self.checkpointRuntime();
        return executor.prepareNativeCheckpoint(request, tokens, logits, source);
    }

    fn probeAttentionMatchFit(
        self: *NativeGenerationPipeline,
        tokens: []const i64,
        logits: []const f32,
        source: *const NativeDecodeState,
        queries: *runtime.kv.attention_match_queries.Collector,
        query_ns: u64,
        probe_options: decoder_checkpoint.FitOptions,
    ) !runtime.kv.attention_match_engine.Stats {
        var executor = self.checkpointRuntime();
        return executor.probeAttentionMatchFit(tokens, logits, source, queries, query_ns, probe_options);
    }

    /// Diagnostic only: both branches start from the same original exact prefix.
    /// Each candidate is exported/imported and installed into the same private
    /// owner as the preceding cycle. The independent reference never compacts.
    /// Identical appended and teacher-forced answer tokens keep comparisons at
    /// the same logical positions, even when a candidate's greedy choice differs.
    fn probeAttentionMatchCycles(self: *NativeGenerationPipeline, tokens: []const i64, logits: []const f32, source: *const NativeDecodeState, cycles: usize, append_tokens: usize, answer_tokens: usize, minimum_savings: f64) !void {
        var executor = self.checkpointRuntime();
        return executor.probeAttentionMatchCycles(tokens, logits, source, cycles, append_tokens, answer_tokens, minimum_savings);
    }

    fn checkpointRuntime(self: *NativeGenerationPipeline) decoder_checkpoint.Runtime {
        return .{ .context = .{
            .allocator = self.allocator,
            .io = self.io,
            .backend = &self.cb,
            .model = &self.gpt_config,
            .kv_dtype = self.kv_dtype,
            .identity = self.attention_match_identity,
            .routes = .{ .graph_runtime = self.graph_cache != null, .compiled_partition = self.compiled_partition_backend != null, .draft = self.draft_cb != null, .prompt_cache = self.prompt_cache != null },
            .execution = if (self.execution_lock) |mutex| self.executionAccess(mutex) else .{ .io = self.io, .control = self.execution_control },
            .work_control = .{ .context = self, .check_fn = checkAttentionMatchQueryWork },
        } };
    }

    fn checkAttentionMatchQueryWork(raw: ?*anyopaque) !void {
        const self: *NativeGenerationPipeline = @ptrCast(@alignCast(raw orelse return error.InvalidCallbackContext));
        if (self.execution_control) |control| try control.check();
        if (self.continue_fn) |should_continue| {
            if (!should_continue(self.continue_ctx orelse return error.InvalidCallbackContext)) return error.CompactionCancelled;
        }
    }

    /// Export an exact, locked ingestion boundary from authoritative device
    /// storage. Identity must come from loaded model artifacts, never an upload.
    /// Logical positions, donor sharing and next-token logits are preserved.
    /// This does not authorize compacted-cache serving or bypass its route gates.
    pub fn snapshotAttentionMatchState(
        self: *NativeGenerationPipeline,
        tokens: []const u32,
        logits: []const f32,
        source: *const NativeDecodeState,
        identity: runtime.kv.attention_match_checkpoint.Identity,
        limits: runtime.kv.attention_match_checkpoint.Limits,
        max_host_bytes: usize,
    ) !runtime.kv.attention_match_checkpoint.Owned {
        var executor = self.checkpointRuntime();
        return executor.snapshotAttentionMatchState(tokens, logits, source, identity, limits, max_host_bytes);
    }

    /// Qualification adapter: clone an exact prefix into owned device buffers,
    /// then repeat its tokens at future logical positions. Replay remains an
    /// explicit reference mode. Caller owns the returned queries. This does not
    /// commit or serve a compacted cache; source must be locked and immutable.
    pub fn collectAttentionMatchQueries(
        self: *NativeGenerationPipeline,
        source_tokens: []const i64,
        source: *const NativeDecodeState,
        options: AttentionMatchQueryOptions,
    ) !runtime.kv.attention_match_queries.Collector {
        var executor = self.checkpointRuntime();
        return executor.collectAttentionMatchQueries(source_tokens, source, options);
    }

    fn shouldStopOnEos(self: *const NativeGenerationPipeline, config: GenerationConfig, token: usize, work_trace: bool) bool {
        const stop = !config.ignore_eos and self.gpt_config.isEosToken(token);
        debugNativeWorkSelected(work_trace, @intFromPtr(self), token, stop);
        return stop;
    }

    fn rejectUnsupportedDeepSeekV4GraphMode(self: *const NativeGenerationPipeline) !void {
        if (!NativeDecodeState.requiresDeepSeekV4CompressedCache(self.gpt_config)) return;
        if (self.graph_cache != null or self.compiled_partition_backend != null) {
            return error.DeepSeekV4CompressedGraphModeNotSupported;
        }
    }

    fn speculativeUsesDeepSeekV4CompressedCache(self: *const NativeGenerationPipeline) bool {
        if (NativeDecodeState.requiresDeepSeekV4CompressedCache(self.gpt_config)) return true;
        if (self.draft_gpt_config) |draft_config| {
            return NativeDecodeState.requiresDeepSeekV4CompressedCache(draft_config);
        }
        return false;
    }

    fn makeSpeculativeDraftPipeline(
        self: *const NativeGenerationPipeline,
        draft_cb: ComputeBackend,
        draft_gpt_config: gpt_mod.Config,
    ) NativeGenerationPipeline {
        return .{
            .allocator = self.allocator,
            .cb = draft_cb,
            .diagnostics_binding = self.draft_diagnostics_binding,
            .gpt_config = draft_gpt_config,
            .tokenizer = self.tokenizer,
            .artifact_dir = self.artifact_dir,
            // Graph caches and compiled attachments are model-scoped. A draft
            // model with different geometry must execute through its own
            // backend rather than the target model's traced A4B graph.
            .graph_cache = null,
            .compiled_partition_backend = null,
            .compiled_attachment_target = .partitioned,
            .pjrt_client = null,
        };
    }

    pub const PendingDecodeBatchWork = decoder_work.Decode;
    pub const PendingPrefillBatchWork = decoder_work.Prefill;

    fn preparedPrefix(prompt: *const qwen3vl_projector.PreparedPrompt) decoder_work.Prefix {
        return .{ .token_count = prompt.plan.tokenCount(), .positions = prompt.plan.mrope_positions, .embeddings = prompt.input_embeddings, .intermediate_layer_count = prompt.deepstack_layer_count };
    }

    fn pendingSequence(work: *const PendingDecodeBatchWork) ?*PendingGreedySequence {
        return @ptrCast(@alignCast(work.continuation_context orelse return null));
    }

    fn bindPendingSequence(work: *PendingDecodeBatchWork, sequence: *PendingGreedySequence) void {
        work.continuation_context = sequence;
        sequence.refreshPendingGeometry();
    }

    pub fn generate(self: *NativeGenerationPipeline, messages: []const Message, config: GenerationConfig) !GenerationResult {
        return self.generateWithCallback(messages, config, null, null);
    }

    pub fn generateStreaming(
        self: *NativeGenerationPipeline,
        messages: []const Message,
        config: GenerationConfig,
        on_token_ctx: *anyopaque,
        on_token: TokenCallback,
    ) !GenerationResult {
        return self.generateWithCallback(messages, config, on_token, on_token_ctx);
    }

    fn generateWithCallback(
        self: *NativeGenerationPipeline,
        messages: []const Message,
        config: GenerationConfig,
        on_token_fn: ?TokenCallback,
        on_token_ctx: ?*anyopaque,
    ) !GenerationResult {
        var trace = GenerationFailureTrace.init(self.print_timing);
        const previous = self.failure_trace;
        self.failure_trace = if (self.print_timing) &trace else null;
        defer self.failure_trace = previous;
        return self.generateWithCallbackTraced(messages, config, on_token_fn, on_token_ctx) catch |err| {
            trace.report(err);
            return err;
        };
    }

    fn generateWithCallbackTraced(
        self: *NativeGenerationPipeline,
        messages: []const Message,
        requested_config: GenerationConfig,
        on_token_fn: ?TokenCallback,
        on_token_ctx: ?*anyopaque,
    ) !GenerationResult {
        // The plain KV cache holds this request's sequence; its device
        // tensors must not outlive the request (the backend may close first).
        defer self.releasePlainKv();
        var config = requested_config;
        config.tiny_grounding_input = config.grounded_read and tinyGroundingInput(messages);
        var compiled_prefix: ?@import("../execution/media_prefix.zig").Prefix = null;
        var compiled_decoder: ?@import("../execution/resident_decoder.zig").Decoder = null;
        const previous_compiled_decoder = self.compiled_decoder;
        self.compiled_decoder = null;
        self.pjrt_decoder_cache_used = false;
        self.resident_prefill_steps = null;
        self.resident_prefill_head_skips = null;
        defer {
            self.compiled_decoder = previous_compiled_decoder;
            if (compiled_decoder) |*decoder| decoder.deinit();
        }
        const previous_compiled_prefix = self.compiled_media_prefix;
        self.compiled_media_prefix = null;
        defer {
            self.compiled_media_prefix = previous_compiled_prefix;
            if (compiled_prefix) |*prefix| prefix.deinit(self.allocator);
        }
        defer if (self.native_prefix_binding) |*binding| binding.deinit();
        if (config.prompt_lookup and (config.draft_model != null or config.speculation_requested or self.draft_cb != null))
            return error.ConflictingDraftSources;
        try validateKvCachePolicy(config);
        const native_checkpoint = self.checkpoint_prepare != null or self.checkpoint_resume != null;
        if (native_checkpoint) try decoder_checkpoint.validateAdmission(self.checkpointRuntime().context, .{
            .prepare = self.checkpoint_prepare != null,
            .restoring = self.checkpoint_resume != null,
            .scheduled = self.scheduler != null or self.scheduler_lease != null,
            .has_media = messagesHaveImages(messages) or messagesHaveAudio(messages),
            .exact_hybrid = config.kv_cache_mode == .exact_hybrid,
            .compaction = config.cache_compaction_ratio != null,
            .prompt_cache_requested = config.prompt_cache_enabled,
            .speculation = config.speculation_requested,
        });
        try decoder_storage.validateSelectedRoute(config.kv_cache_mode == .select_v1, self.cb.kind(), self.scheduler != null);
        try decoder_storage.validateSampledRingExecution(
            decoderStorageRequest(config),
            exact_hybrid_sampled_ring_qualification_override,
            self.scheduler != null or self.graph_cache != null or self.compiled_partition_backend != null,
        );
        if (self.execution_control) |control| try control.update(.tokenizing, 0, 1);
        const allocator = self.allocator;
        const started_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        const vocab_size = self.gpt_config.vocab_size;
        // Admit the grammar and finite vocabulary before prompt encoding, KV
        // allocation, or prefill. Unsupported values consume no model run.
        var json_grammar: ?grammar_mod.JsonGrammar = null;
        var gbnf_grammar: ?grammar_mod.GbnfGrammar = null;
        if (config.grammar) |g| {
            if (std.mem.eql(u8, g, "json")) {
                json_grammar = grammar_mod.JsonGrammar.init();
            } else {
                gbnf_grammar = grammar_mod.GbnfGrammar.parse(allocator, g) catch null;
            }
        }
        defer if (gbnf_grammar) |*gg| gg.deinit();

        const has_any_grammar = json_grammar != null or gbnf_grammar != null;
        var token_table: ?grammar_mod.TokenByteTable = if (has_any_grammar)
            try grammar_mod.TokenByteTable.init(allocator, self.tokenizer, vocab_size)
        else
            null;
        defer if (token_table) |*tt| tt.deinit(allocator);
        if (config.token_observer != null) {
            if (!has_any_grammar or token_table == null) return error.TokenEvidenceRequiresGrammar;
            if (gbnf_grammar) |*gg| try gg.admitTokenEvidence(if (token_table) |*tt| tt else return error.TokenEvidenceRequiresGrammar);
        }

        // Coordinated requests report occupancy under the step mutex instead.
        const ocr_profile_start = if (self.cb.kind() == .metal and self.execution_lock == null and
            platform.env.getenvBoolDefault("ANTFLY_GEMMA4_OCR_PROFILE", false)) self.cb.debugTimingSnapshot().provider else null;

        const grammar_opens_public_final_channel =
            config.grammar != null and
            self.gpt_config.usesGemma4Channels();
        var fallback_decode_state = NativeDecodeState.initContiguous(allocator);
        defer if (self.execution_cleanup_owner) |owner| {
            fallback_decode_state.deinitWithCleanup(.{ .boundary = owner.epoch(), .operation = self.cb.operationToken() }) catch platform.inference_process_supervisor.restartWorker();
        } else fallback_decode_state.deinit();
        // A cached whole-model executor can leave its next decode frame
        // submitted. Settle it on EOS, length, cancellation and errors before
        // request KV/provider cleanup consumes that physical frame behind it.
        var request_finish: graph_mod.model_runtime.RequestFinish = .{};
        const previous_finish = self.request_finish;
        self.request_finish = &request_finish;
        defer {
            self.finishModelRuntimeRequest() catch platform.inference_process_supervisor.restartWorker();
            self.request_finish = previous_finish;
        }
        const decode_state = self.decode_state orelse &fallback_decode_state;
        decode_state.configureForGptConfig(self.gpt_config);
        try self.rejectUnsupportedDeepSeekV4GraphMode();
        try decode_state.ensureDeepSeekV4CompressedCache(self.gpt_config);
        if (self.draft_decode_state) |draft_state| {
            if (self.draft_gpt_config) |draft_config| {
                draft_state.configureForGptConfig(draft_config);
                try draft_state.ensureDeepSeekV4CompressedCache(draft_config);
            }
        }

        // Format prompt. A caller-provided pre-render is borrowed as-is; see
        // the preformatted_prompt field contract.
        const use_preformatted_prompt = self.prompt_override == null and self.preformatted_prompt != null;
        var prompt: []const u8 = undefined;
        var prompt_borrowed = use_preformatted_prompt;
        if (self.prompt_override) |override| {
            prompt = try allocator.dupe(u8, override);
        } else if (self.preformatted_prompt) |preformatted| {
            prompt = preformatted;
        } else if (self.chat_template) |ct| {
            prompt = try ct.applyWithOptions(allocator, messages, .{ .enable_thinking = config.enable_thinking });
        } else {
            prompt = try formatMessages(allocator, messages);
        }
        defer if (!prompt_borrowed) allocator.free(prompt);
        const grammar_suffix = if (grammar_opens_public_final_channel) try gemma4GrammarSuffix(prompt) else "";
        if (grammar_suffix.len != 0) {
            const public_prompt = try std.mem.concat(allocator, u8, &.{ prompt, grammar_suffix });
            if (!prompt_borrowed) allocator.free(prompt);
            prompt = public_prompt;
            prompt_borrowed = false;
        }
        const prompt_opens_public_final_channel =
            configPromptOpensGemma4FinalChannel(self.gpt_config, prompt);
        const canonical_prompt = if (self.gpt_config.usesGemma4Channels()) canonicalGemma4Prompt(prompt) else null;
        const formatted_prompt_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        if (self.failure_trace) |trace| trace.mark(.tokenize);

        const video_bytes = try singleVideoInput(messages);
        if (video_bytes != null) {
            if (!self.cb.supportsCopyRows2D() or self.gpt_config.family != .gemma or !self.gpt_config.usesGemma4Channels() or self.gguf_projector_path == null) return error.UnsupportedVideoBackend;
            for (messages) |message| {
                if ((message.video_bytes != null and message.content_parts != null) or message.hasAudio() or (if (message.image_bytes) |imgs| imgs.len > 0 else false)) return error.UnsupportedMixedVideoInput;
            }
        }
        const has_images = messagesHaveImages(messages);
        const has_audio = messagesHaveAudio(messages);
        if ((config.qwen3vl_parity_patch_path != null or config.qwen3vl_parity_logits_path != null) and
            config.qwen3vl_parity_json_path == null or
            (config.qwen3vl_parity_json_path != null and
                (self.gpt_config.family != .qwen3_vl or !has_images or has_audio)))
        {
            return error.InvalidQwen3VlParityRequest;
        }
        const requested_max_tokens: usize = @intCast(@max(config.max_tokens, 1));

        // Decide whether the loaded draft participates before deriving the
        // shared context limit. An unavailable/disabled draft must not shorten
        // a target-only request.
        const draft_is_gemma4_mtp = if (self.draft_gpt_config) |cfg| cfg.gemma4_mtp_assistant else false;
        const draft_is_nextn_gemma4_mtp = if (self.draft_gpt_config) |cfg|
            cfg.gemma4_mtp_assistant and cfg.mtp_num_centroids == 0 and cfg.mtp_backbone_hidden_size == self.gpt_config.hidden_size
        else
            false;
        const allow_unshared_gemma4_mtp =
            platform.env.getenvBool("ANTFLY_GEMMA4_MTP_ALLOW_UNSHARED_TARGET") or
            config.speculation_policy == .force or
            config.speculation_calibration != .none;
        const disable_unshared_gemma4_mtp =
            draft_is_gemma4_mtp and
            !draft_is_nextn_gemma4_mtp and
            self.gpt_config.num_kv_shared_layers == 0 and
            !allow_unshared_gemma4_mtp;
        if (disable_unshared_gemma4_mtp) {
            std.log.warn("Gemma4 MTP disabled: target has no shared-KV metadata; set ANTFLY_GEMMA4_MTP_ALLOW_UNSHARED_TARGET=1 to force experimental MTP", .{});
        }
        const loaded_draft_requested = self.draft_cb != null and self.draft_gpt_config != null;
        const draft_requested = loaded_draft_requested or config.speculation_requested;
        try validateSpeculativeK(draft_requested or config.prompt_lookup, config.speculative_k);
        const speculation_policy = config.speculation_policy;
        // Planned rounds choose their draft length from measured round and
        // plain-step times (`speculative_round.Adaptive`), down to plain
        // planned greedy steps, so the unplanned rounds' auto gates do not
        // apply to them.
        const adaptive_planned_rounds = plannedRoundsRequested(config);
        const mtp_auto_uncalibrated =
            speculation_policy == .auto and
            !adaptive_planned_rounds and
            draft_is_gemma4_mtp and
            config.speculation_calibration == .none;
        const mtp_auto_too_short =
            speculation_policy == .auto and
            !adaptive_planned_rounds and
            draft_is_gemma4_mtp and
            requested_max_tokens < gemma4MtpAutoMinGenerationTokens();
        // A Gemma 4 assistant drafts on Metal only as planned rounds
        // (`plannedRoundsRequested`); its non-plan verify route is gone.
        const mtp_metal_off_plan =
            draft_is_gemma4_mtp and
            self.cb.kind() == .metal and
            !plannedRoundsRequested(config);
        // Planned rounds verify with one-row steps, which a qLen=1-only
        // target decode serves.
        const target_speculative_verification_unavailable =
            !config.planned_speculation and !supportsSpeculativeTargetVerification(self.cb.kind(), self.gpt_config);
        // On the planned route a draft runs only as forced planned rounds;
        // otherwise the request decodes as planned greedy steps.
        const planned_greedy_preferred = config.planned_speculation and !plannedRoundsRequested(config);
        const use_speculative = speculation_policy != .off and
            !planned_greedy_preferred and
            !mtp_auto_uncalibrated and
            !mtp_auto_too_short and
            !mtp_metal_off_plan and
            !target_speculative_verification_unavailable and
            loaded_draft_requested and
            !disable_unshared_gemma4_mtp;
        if ((has_images or has_audio) and use_speculative) return error.MultimodalSpeculativeDecodingNotSupported;
        if (use_speculative and self.speculativeUsesDeepSeekV4CompressedCache()) return error.DeepSeekV4CompressedSpeculativeDecodingNotSupported;

        const relevant_draft_config = if (use_speculative) self.draft_gpt_config else null;
        const speculative_bonus_tokens: usize = if (use_speculative and config.speculative_k > 0) 1 else 0;
        const expanded_prompt_token_limit = try nativeGenerationPromptTokenLimit(
            self.gpt_config,
            relevant_draft_config,
            requested_max_tokens,
            speculative_bonus_tokens,
            0,
        );
        // Qwen replaces textual image markers with exact visual-token spans
        // below, then validates the fully expanded prompt. Reserving its
        // coarse media allowance during this preliminary text-only encode can
        // reject text that the real multimodal encode accepts.
        const preliminary_media_allowance = nativeGenerationPreliminaryMediaTokenAllowance(messages, self.gpt_config);
        const text_prompt_token_limit = try nativeGenerationPromptTokenLimit(
            self.gpt_config,
            relevant_draft_config,
            requested_max_tokens,
            speculative_bonus_tokens,
            preliminary_media_allowance,
        );
        const shared_qwen_projector = if (has_images or has_audio) self.cb.session_projector else null;
        const projector_kind: ?projector_format_mod.Kind = if (shared_qwen_projector != null)
            .clip_qwen3vl_image
        else if (has_images or has_audio)
            if (self.gguf_projector_path) |path| try projector_format_mod.detectPath(allocator, path) else null
        else
            null;
        const qwen_markers = if (has_images and !has_audio and (projector_kind == null or projector_kind.? == .clip_qwen3vl_image))
            QwenImageMarkers.forPrompt(self.gpt_config, prompt)
        else
            null;
        // Reuse the caller's pre-encode only when it tokenized these exact
        // prompt bytes under this exact truncation limit; the grammar channel
        // rewrite above changes the prompt and invalidates both.
        const reusable_pre_encoded: ?PreEncodedPrompt = if (use_preformatted_prompt and grammar_suffix.len == 0)
            if (self.pre_encoded_prompt) |pre|
                (if (pre.matches(text_prompt_token_limit, qwen_markers)) pre else null)
            else
                null
        else
            null;
        var owned_encoded: ?tokenizer_mod.EncodeResult = null;
        defer if (owned_encoded) |*owned| owned.deinit();
        var encoded_ids: []const i32 = undefined;
        var encoded_attention_mask: []const i32 = undefined;
        if (reusable_pre_encoded) |pre| {
            encoded_ids = pre.ids;
            encoded_attention_mask = pre.attention_mask;
        } else {
            owned_encoded = try encodeNativePromptWithMarkers(
                self.tokenizer,
                allocator,
                prompt,
                text_prompt_token_limit,
                self.add_bos_token,
                self.bos_token,
                qwen_markers,
            );
            encoded_ids = owned_encoded.?.ids;
            encoded_attention_mask = owned_encoded.?.attention_mask;
        }
        if (self.execution_control) |control| try control.update(.tokenizing, 1, 1);
        const encoded_prompt_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        if (self.failure_trace) |trace| trace.mark(.multimodal_prepare);

        var actual_prompt_tokens: usize = 0;
        while (actual_prompt_tokens < encoded_attention_mask.len and encoded_attention_mask[actual_prompt_tokens] != 0) : (actual_prompt_tokens += 1) {}
        if (actual_prompt_tokens == 0) return error.EmptyPrompt;
        debugGenerationStage(
            "encoded prompt chars={d} actual_prompt_tokens={d}",
            .{ prompt.len, actual_prompt_tokens },
        );

        var image_memory = @import("preprocessing_memory.zig").Scope.init(allocator, if (self.session) |session| session.withAdmissionControl(self.execution_control) else null, self.media_prepaid, self.media_run_budget);
        defer image_memory.deinit();
        var prepared_multimodal_prompt: ?media_prompt.PreparedPrompt = null;
        defer if (prepared_multimodal_prompt) |*prepared| {
            var execution_scope = if (self.execution_lock) |mutex| self.lockExecutionForCleanup(mutex) else null;
            defer if (execution_scope) |*scope| scope.deinit();
            prepared.deinit(&self.cb);
        };
        var prepared_qwen3vl_prompt: ?qwen3vl_projector.PreparedPrompt = null;
        defer if (prepared_qwen3vl_prompt) |*prepared| {
            var execution_scope = if (self.execution_lock) |mutex| self.lockExecutionForCleanup(mutex) else null;
            defer if (execution_scope) |*scope| scope.deinit();
            prepared.deinit(&self.cb);
        };

        const prompt_token_count = blk: {
            if (!has_images and !has_audio) break :blk actual_prompt_tokens;
            debugGenerationStage("multimodal prompt begin has_images={} has_audio={}", .{ has_images, has_audio });
            const images = try collectImagesInPromptOrder(allocator, messages);
            defer allocator.free(images);
            const audio_clips = try collectAudioInPromptOrder(allocator, messages);
            defer allocator.free(audio_clips);
            debugGenerationStage("multimodal collected images={d} audio={d}", .{ images.len, audio_clips.len });

            if (shared_qwen_projector != null or self.gguf_projector_path != null) {
                const projector_path = self.gguf_projector_path orelse "";
                if (projector_kind.? == .clip_qwen3vl_image) {
                    if (has_audio or !has_images) return error.NativeAudioGenerationNotImplemented;
                    if ((self.gpt_config.family != .qwen3_vl and !self.gpt_config.hasQwen35VisionArchitectureContract()) or !decode_state.isPaged()) return error.InvalidModelForGeneration;
                    if (images.len == 0 or images.len > 8) return error.ImageLimitExceeded;
                    const vision_limits = if (self.gpt_config.isQwen35()) limits: {
                        const base = self.prompt_image_limits orelse try qwen3vl_projector.loadPreprocessorLimits(allocator, self.model_dir orelse return error.MissingModelDirForMultimodal, self.gpt_config, .forCompute(&self.cb));
                        break :limits try base.forPrompt(expanded_prompt_token_limit, images.len);
                    } else limits: {
                        const per_image_budget = expanded_prompt_token_limit / images.len;
                        if (per_image_budget < 64) return error.InputTokenLimitExceeded;
                        break :limits qwen3vl_projector.Limits{ .max_images = 8, .max_merged_tokens = @min(@as(usize, 576), per_image_budget) };
                    };
                    var projected = try qwen3vl_projector.encodeProjectedImagesQualified(
                        &self.cb,
                        allocator,
                        projector_path,
                        images,
                        vision_limits,
                        config.qwen3vl_parity_json_path != null,
                        if (self.gpt_config.isQwen35()) &self.gpt_config else null,
                    );
                    defer projected.deinit();
                    prepared_qwen3vl_prompt = try qwen3vl_projector.prepareExpandedPromptEmbeddings(
                        &self.cb,
                        allocator,
                        self.gpt_config,
                        encoded_ids[0..actual_prompt_tokens],
                        projected,
                        expanded_prompt_token_limit,
                    );
                    if (config.qwen3vl_parity_json_path) |path| {
                        try writeQwen3VlParityEvidence(
                            allocator,
                            self.io orelse return error.MissingIo,
                            path,
                            config.qwen3vl_parity_patch_path,
                            encoded_ids[0..actual_prompt_tokens],
                            &prepared_qwen3vl_prompt.?,
                            &projected,
                        );
                    }
                    decode_state.qwen3vl_mrope_position_delta = prepared_qwen3vl_prompt.?.plan.mrope_position_delta;
                    decode_state.qwen3vl_text_only = false;
                } else {
                    prepared_multimodal_prompt = try self.prepareGemma4MediaPrompt(allocator, projector_path, prompt, images, audio_clips, video_bytes, expanded_prompt_token_limit);
                }
            } else {
                if (has_audio) return error.NativeAudioGenerationNotImplemented;
                if (!self.gpt_config.isMultimodal()) return error.InvalidModelForGeneration;
                const model_dir = self.model_dir orelse return error.MissingModelDirForMultimodal;
                if (self.gpt_config.family == .qwen3_vl or self.gpt_config.hasQwen35VisionArchitectureContract()) {
                    if (!decode_state.isPaged() and !self.usesPjrtSession()) return error.InvalidModelForGeneration;
                    const base_limits = self.prompt_image_limits orelse try qwen3vl_projector.loadPreprocessorLimits(allocator, model_dir, self.gpt_config, .forCompute(&self.cb));
                    const vision_limits = try base_limits.forPrompt(expanded_prompt_token_limit, images.len);
                    // The shared vision owner collects compatible requests
                    // before taking the GPU lock. Prompt assembly stays under
                    // the ordinary lock after projected outputs return.
                    var batched: ?qwen3vl_projector.ProjectedImages = null;
                    errdefer if (batched) |*value| self.retireBatchedProjectedImages(value);
                    if (config.qwen3vl_parity_json_path == null) if (self.qwen_vision_batch) |hook| {
                        batched = try hook.encode_fn(hook.ptr, allocator, images, vision_limits);
                    };
                    var execution_scope = if (self.execution_lock) |mutex| try self.lockExecution(mutex) else null;
                    defer if (execution_scope) |*scope| scope.deinit();
                    var projected = if (batched) |value| take: {
                        batched = null;
                        break :take value;
                    } else if (config.qwen3vl_parity_json_path != null)
                        try qwen3vl_projector.encodeProjectedImagesResidentForQualification(
                            &self.cb,
                            allocator,
                            self.gpt_config,
                            images,
                            vision_limits,
                        )
                    else
                        try self.encodeResidentProjected(allocator, images, vision_limits);
                    defer projected.deinitWithCleanup(.{ .boundary = if (self.execution_cleanup_owner) |owner| owner.epoch() else null, .operation = self.cb.operationToken() });
                    prepared_qwen3vl_prompt = try qwen3vl_projector.prepareExpandedPromptEmbeddings(
                        &self.cb,
                        allocator,
                        self.gpt_config,
                        encoded_ids[0..actual_prompt_tokens],
                        projected,
                        expanded_prompt_token_limit,
                    );
                    if (config.qwen3vl_parity_json_path) |parity_path| {
                        try writeQwen3VlParityEvidence(
                            allocator,
                            self.io orelse return error.MissingIo,
                            parity_path,
                            config.qwen3vl_parity_patch_path,
                            encoded_ids[0..actual_prompt_tokens],
                            &prepared_qwen3vl_prompt.?,
                            &projected,
                        );
                    }
                    decode_state.qwen3vl_mrope_position_delta = prepared_qwen3vl_prompt.?.plan.mrope_position_delta;
                    decode_state.qwen3vl_text_only = false;
                } else if (self.gpt_config.family == .qwen3_5) {
                    debugGenerationStage("qwen3.5 multimodal load preprocessor", .{});
                    const prep_cfg = try qwen2vl_mm.loadPreprocessorConfig(allocator, model_dir);

                    debugGenerationStage("qwen3.5 multimodal prepare embeddings prompt_tokens={d}", .{actual_prompt_tokens});
                    const qwen_prepared = qwen2vl_mm.prepareExpandedPromptEmbeddings(
                        &self.cb,
                        try image_memory.allocator(),
                        self.gpt_config,
                        prep_cfg,
                        encoded_ids[0..actual_prompt_tokens],
                        images,
                    ) catch |err| return image_memory.failure(err);
                    debugGenerationStage("qwen3.5 multimodal prepared tokens={d}", .{qwen_prepared.token_ids.len});
                    prepared_multimodal_prompt = .{
                        .allocator = qwen_prepared.allocator,
                        .token_ids = qwen_prepared.token_ids,
                        .ple_token_ids = qwen_prepared.ple_token_ids,
                        .input_embeddings = qwen_prepared.input_embeddings,
                        .attn_or_mask = qwen_prepared.attn_or_mask,
                    };
                    // Decoder scratch has retired. Keep output credit, but do
                    // not hold unused growth throughout a long generation.
                    image_memory.trim() catch {};
                } else {
                    return error.InvalidModelForGeneration;
                }
            }
            break :blk if (prepared_qwen3vl_prompt) |prepared|
                prepared.token_ids.len
            else
                prepared_multimodal_prompt.?.token_ids.len;
        };
        try validateNativeGenerationPromptTokenCount(
            prompt_token_count,
            self.gpt_config,
            relevant_draft_config,
            requested_max_tokens,
            speculative_bonus_tokens,
        );

        if (self.executor_prompt_limit) |limit| {
            if (prompt_token_count > limit) return error.InferenceInputTokensExceeded;
        }

        // Build token sequence. Add slack only when speculative decoding is
        // active; the bonus token can write one position past max_tokens.
        const max_tokens = requested_max_tokens;
        const spec_slack: usize = if (use_speculative and config.speculative_k > 0) 1 else 0;
        const max_seq = prompt_token_count + max_tokens + spec_slack;
        try decoder_storage.preparePagedReplay(&self.cb, decode_state, self.kv_dtype, .{
            .exclusive = self.execution_lock == null,
            .compiled = self.graph_cache != null or self.compiled_partition_backend != null,
            .speculative = self.draft_cb != null or config.speculation_requested,
            .shared_prefix = self.prompt_cache != null or config.prompt_cache_enabled,
            .checkpoint = native_checkpoint,
            .exact_history = config.kv_cache_mode == .exact_hybrid,
            .allow_default = gemma4DefaultReplayConfigEligible(config, false) and
                (!self.gpt_config.usesMoe() or (!has_images and !has_audio and video_bytes == null)),
            .device_window = if (self.cb.kind() == .cuda) decoder_storage.cudaWindowRows(self.gpt_config) else 0,
        }, prompt_token_count, max_tokens);
        const lookup_fallback = if (config.prompt_lookup)
            self.promptLookupFallback(config, decode_state, max_seq, has_images or has_audio or video_bytes != null, native_checkpoint)
        else
            null;
        const use_lookup = config.prompt_lookup and lookup_fallback == null;
        // Batched planned steps write rows at each sequence's own position
        // too, so scheduled requests reserve ahead like a lone planned step.
        const scheduled_step = self.plannedStepServes() and self.execution_lock != null and self.scheduler_lease != null;
        decode_state.kv_reserve_ahead_tokens = if (!use_lookup and (self.plainKvEnabled() or scheduled_step))
            self.cb.traits().planned_step_reserve_tokens
        else
            0;
        try decoder_storage.validateSelectedTokenBudget(config.kv_cache_mode == .select_v1, max_seq, config.kv_protected_spans);
        var token_ids = try allocator.alloc(i64, max_seq);
        defer allocator.free(token_ids);
        if (prepared_qwen3vl_prompt) |prepared| {
            @memcpy(token_ids[0..prepared.token_ids.len], prepared.token_ids);
        } else if (prepared_multimodal_prompt) |prepared| {
            @memcpy(token_ids[0..prepared.token_ids.len], prepared.token_ids);
        } else {
            for (0..actual_prompt_tokens) |i| token_ids[i] = @intCast(encoded_ids[i]);
        }
        var seq_len = prompt_token_count;
        const native_work_enabled = enableGenerationStageDebug();
        const native_work_supported = if (native_work_enabled) (NativeWorkEligibility{
            .backend = self.cb.kind(),
            .pure_greedy = isPureGreedyConfig(config),
            .grammar = has_any_grammar,
            .speculation = draft_requested or use_speculative or use_lookup,
            .compiled = self.graph_cache != null or self.compiled_partition_backend != null,
            .checkpoint = native_checkpoint,
            .selected_kv = config.kv_cache_mode == .select_v1,
            .positioned_batch = self.qwen_prefill_batch != null,
            .prepared_other = prepared_multimodal_prompt != null,
        }).supported() else false;
        var native_work_closed = false;
        if (native_work_enabled) {
            std.debug.print("native_work_begin: pipeline={d} supported={} max_tokens={d}\n", .{ @intFromPtr(self), native_work_supported, max_tokens });
            debugNativeWorkIds(@intFromPtr(self), "prompt", token_ids[0..seq_len]);
        }
        defer if (native_work_enabled and !native_work_closed) {
            std.debug.print("native_work_incomplete: pipeline={d}\n", .{@intFromPtr(self)});
        };
        if (native_checkpoint) try decoder_checkpoint.validateAppendCapacity(seq_len, max_tokens);
        var prefill_parallel_rows = false;
        errdefer if (prefill_parallel_rows) self.cb.decoderRuntimeSetParallelRowKernels(false);
        // Qwen3 text prompts take Metal's chunked flash prefill and its
        // multi-row Q4_K/Q6_K matrix kernels: release runs at 3.6k and 14.4k
        // tokens kept the tokens and prefilled several times faster.
        // A prompt at the long-prompt threshold holds the greedy head's
        // Q4_0 screen until the request ends: a built copy is released
        // before the prefill and none is built, so the context-limit peak
        // stays near llama.cpp's.
        var greedy_head_hold = false;
        defer if (comptime build_options.enable_metal) if (greedy_head_hold) {
            var execution_scope = if (self.execution_lock) |mutex| self.lockExecutionForCleanup(mutex) else null;
            defer if (execution_scope) |*scope| scope.deinit();
            _ = @import("../ops/metal_compute.zig").MetalCompute.holdGreedyHeadScreen(&self.cb, false);
        };
        if (comptime build_options.enable_metal) {
            const Metal = @import("../ops/metal_compute.zig").MetalCompute;
            if (decoder_prefill.metalPromptHoldsGreedyHeadScreen(prompt_token_count) and Metal.owns(&self.cb)) {
                var execution_scope = if (self.execution_lock) |mutex| try self.lockExecution(mutex) else null;
                defer if (execution_scope) |*scope| scope.deinit();
                greedy_head_hold = Metal.holdGreedyHeadScreen(&self.cb, true);
            }
            if (self.gpt_config.family == .qwen3 and Metal.owns(&self.cb)) {
                _ = Metal.setPrefillSgAttention(&self.cb, true);
                _ = Metal.setHighRowQuantMatmul(&self.cb, true);
                // Prefill's many-row RMS norm takes the SIMD-group
                // reduction (`norm.RowRmsSchedule`); decode keeps its own
                // row policy, so the request ends when prefill does.
                prefill_parallel_rows = true;
                self.cb.decoderRuntimeSetParallelRowKernels(true);
            }
        }
        debugGenerationStage(
            "starting prefill prompt_token_count={d} seq_len={d} multimodal={}",
            .{ prompt_token_count, seq_len, prepared_multimodal_prompt != null or prepared_qwen3vl_prompt != null },
        );

        const runtime_prepare_started_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        if (self.failure_trace) |trace| trace.mark(.runtime_prepare);
        var selected_request = try decoder_storage.SelectedRequest.begin(config.kv_cache_mode == .select_v1, &self.cb, self.scheduler != null, decode_state, &self.gpt_config, self.kv_dtype, config.kv_selection_peak_limit_bytes, select_v1_gpu_oracle, config.kv_protected_spans);
        defer selected_request.deinit();
        const runtime_prepare_token_hint = self.prefillRuntime(decode_state, null).compiledPreparationRows(.{
            .storage = decoderStorageRequest(config),
            .query_tokens = prompt_token_count,
            .configured_chunk_rows = config.prefill_chunk_size,
            .scheduler_chunk_rows = if (self.scheduler_lease) |lease| lease.prefill_chunk_size else 0,
            .speculative_k = config.speculative_k,
            .sampled_ring_qualified = exact_hybrid_sampled_ring_qualification_override,
        });
        debugGenerationStage("prepare compiled generation runtime begin prompt_token_count={d} token_hint={d}", .{ prompt_token_count, runtime_prepare_token_hint });
        var prepared_decoder = self.physicalDecoder();
        const runtime_prepared = try prepared_decoder.prepareCompiledGenerationRuntime(runtime_prepare_token_hint);
        debugGenerationStage("prepare compiled generation runtime end prepared={}", .{runtime_prepared});
        if (self.memory_trace_plan) |plan| if (self.session) |session| {
            const model_key = std.hash.Wyhash.hash(0, self.model_dir orelse "");
            if (prepared_qwen3vl_prompt != null) session_factory.traceCudaMemoryPhase(session, model_key, .vision, plan);
            session_factory.traceCudaMemoryPhase(session, model_key, .prefill, plan);
        };
        const prefill_started_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        if (self.failure_trace) |trace| trace.mark(.prefill);
        // ANTFLY_METAL_TRACE_PREFILL_GPU_BUSY: device-busy time and command
        // buffer count of this prefill against its wall time.
        const trace_prefill_gpu_busy = comptime build_options.enable_metal;
        var prefill_gpu_busy_snapshot_before: [if (trace_prefill_gpu_busy) metal_runtime_mod.metal_telemetry_count else 0]u64 = undefined;
        if (trace_prefill_gpu_busy and getenvBool("ANTFLY_METAL_TRACE_PREFILL_GPU_BUSY")) {
            metal_runtime_mod.antfly_metal_telemetry_snapshot(&prefill_gpu_busy_snapshot_before);
        }
        if (runtime_prepared) {
            debugGenerationStage(
                "prepared compiled generation runtime prompt_token_count={d} token_hint={d}",
                .{ prompt_token_count, runtime_prepare_token_hint },
            );
        }

        const prefix_binding: ?*decoder_storage.NativePrefixBinding = if (self.native_prefix_binding) |*binding| binding else null;
        const prefix_request = decoder_storage.PrefixRequest{
            .enabled = config.prompt_cache_enabled,
            .namespace = config.prompt_cache_key,
            .has_media = prepared_multimodal_prompt != null or prepared_qwen3vl_prompt != null,
            .speculation = use_speculative,
            .compaction = config.cache_compaction_ratio != null,
            .compiled = self.compiled_partition_backend != null,
        };
        var cached_prompt_tokens = attach: {
            var cache_scope = if (self.prompt_cache != null) if (self.execution_lock) |mutex| try self.lockExecution(mutex) else null else null;
            defer if (cache_scope) |*scope| scope.deinit();
            break :attach try decoder_storage.attachPromptPrefix(&self.cb, prefix_binding, decode_state, &self.gpt_config, self.prompt_cache, prefix_request, token_ids[0..seq_len], self.execution_control);
        };
        debugGenerationStage("prompt prefix cache={} enabled={} keyed={} speculation={} compiled={} attached={d}", .{ self.prompt_cache != null, prefix_request.enabled, prefix_request.namespace != null, prefix_request.speculation, prefix_request.compiled, cached_prompt_tokens });
        const prefill_ids = token_ids[cached_prompt_tokens..seq_len];
        if (native_work_enabled) {
            std.debug.print("native_work_prefill_request: pipeline={d} source_tokens={d} cached_prefix={d} declared_query_tokens={d} prepared_qwen={} prepared_other={}\n", .{ @intFromPtr(self), seq_len, cached_prompt_tokens, prefill_ids.len, prepared_qwen3vl_prompt != null, prepared_multimodal_prompt != null });
            debugNativeWorkIds(@intFromPtr(self), "prefill_query", prefill_ids);
        }

        // Prefill
        try setWorkloadProfileRegime(&self.cb, .prefill);
        const allow_prefill_greedy_token = !use_speculative or draft_is_gemma4_mtp;
        // Planned rounds seed themselves, so their prefill is the
        // greedy request's: capturing the hidden rows takes the prompt off
        // the last-logits and shared-KV prefill (9.6 against 5.0 s at
        // 18,291 E2B tokens).
        const planned_rounds_seed_themselves = plannedRoundsRequested(config);
        const capture_mtp_prefill_hidden = use_speculative and draft_is_gemma4_mtp and gemma4MtpTargetHiddenSource() == .final and !planned_rounds_seed_themselves;
        if (self.usesPjrtSession()) {
            var input: ?@import("../execution/media_prefix.zig").Prefix.Prepared = null;
            if (prepared_qwen3vl_prompt) |*prepared| {
                if (prepared.deepstack_layer_count != 0) return error.UnsupportedResidentQwenVision;
                input = .{ .source = &prepared.input_embeddings, .rows = prepared.token_ids.len, .width = self.gpt_config.hidden_size, .bucket_rows = self.pjrt_media_bucket_rows, .positions = prepared.plan.mrope_positions, .position_delta = prepared.plan.mrope_position_delta };
            } else if (prepared_multimodal_prompt) |*prepared| {
                input = .{ .source = &prepared.input_embeddings, .rows = prepared.token_ids.len, .width = self.gpt_config.hidden_size, .bucket_rows = self.pjrt_media_bucket_rows, .ple = prepared.ple_token_ids, .visibility = prepared.attn_or_mask };
            }
            if (input) |prepared| {
                const access: execution_control_mod.ExecutionAccess = if (self.execution_lock) |mutex| self.executionAccess(mutex) else .{};
                compiled_prefix = try prepared.materialize(self.allocator, self.session.?, &self.cb, self.execution_control, access);
            }
            if (compiled_prefix) |*prefix| self.compiled_media_prefix = prefix;
        }
        if (self.usesPjrtSession()) {
            compiled_decoder = try @import("../execution/media_prefix.zig").prepareDecoder(
                self.allocator,
                self.session.?,
                self.pjrt_decoder_cache,
                if (compiled_prefix) |*prefix| prefix else null,
                seq_len,
                max_tokens,
                self.gpt_config.max_position_embeddings,
                config.prefill_chunk_size,
                self.execution_control,
            );
            if (compiled_decoder) |*decoder| {
                self.compiled_decoder = decoder;
                self.pjrt_decoder_cache_used = true;
            }
        }
        const prefill_output = if (self.usesPjrtSession())
            PrefillOutput{ .last_logits = try @import("../execution/media_prefix.zig").runStep(self.session.?, self.compiled_decoder, self.compiled_media_prefix, .prefill, token_ids[0..seq_len], allocator, self.execution_control) }
        else if (self.checkpoint_resume) |request|
            try self.resumeNativeCheckpoint(request, token_ids[0..seq_len], max_tokens, decode_state, config)
        else if (prepared_qwen3vl_prompt) |*prepared|
            try self.executePreparedQwen3VlPrefill(prepared, seq_len, decode_state, config, allow_prefill_greedy_token and !use_speculative and !has_any_grammar)
        else if (prepared_multimodal_prompt) |*prepared|
            try self.executePreparedMultimodalPrefill(prepared, seq_len, decode_state, capture_mtp_prefill_hidden, config, allow_prefill_greedy_token)
        else
            try self.executePrefill(prefill_ids, seq_len, cached_prompt_tokens, decode_state, config, allow_prefill_greedy_token, capture_mtp_prefill_hidden, null);
        if (prefill_parallel_rows) {
            self.cb.decoderRuntimeSetParallelRowKernels(false);
            prefill_parallel_rows = false;
        }
        if (self.compiled_decoder) |decoder| {
            self.resident_prefill_steps = decoder.prefill_steps;
            self.resident_prefill_head_skips = decoder.prefill_head_skips;
        }
        if (native_work_enabled) {
            std.debug.print("native_work_prefill_complete: pipeline={d} source_tokens={d} cached_prefix={d} declared_query_tokens={d}\n", .{ @intFromPtr(self), seq_len, cached_prompt_tokens, prefill_ids.len });
        }
        if (self.checkpoint_resume) |request| cached_prompt_tokens = request.restored_tokens;
        var prefill_last_logits = prefill_output.last_logits;
        var prefill_greedy_token = prefill_output.greedy_token;
        const prefill_last_hidden = prefill_output.last_hidden;
        const prefill_last_hidden_rows = prefill_output.last_hidden_rows;
        const finished_prefill_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        if (trace_prefill_gpu_busy and getenvBool("ANTFLY_METAL_TRACE_PREFILL_GPU_BUSY")) {
            var after: [metal_runtime_mod.metal_telemetry_count]u64 = undefined;
            metal_runtime_mod.antfly_metal_telemetry_snapshot(&after);
            std.debug.print(
                "metal_prefill_gpu_busy: wall_ms={d} gpu_busy_ms={d} command_buffers_completed={d} command_buffers_failed={d} gpu_timestamp_missing={d}\n",
                .{
                    timestampDurationMillis(prefill_started_at, finished_prefill_at),
                    @divTrunc(after[metal_runtime_mod.metal_telemetry_gpu_nanos_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_gpu_nanos_index], std.time.ns_per_ms),
                    after[metal_runtime_mod.metal_telemetry_command_completed_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_command_completed_index],
                    after[metal_runtime_mod.metal_telemetry_command_failed_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_command_failed_index],
                    after[metal_runtime_mod.metal_telemetry_gpu_timestamp_missing_index] -| prefill_gpu_busy_snapshot_before[metal_runtime_mod.metal_telemetry_gpu_timestamp_missing_index],
                },
            );
        }
        if (self.failure_trace) |trace| trace.mark(.decode);
        if (self.memory_trace_plan) |plan| if (self.session) |session|
            session_factory.traceCudaMemoryPhase(session, std.hash.Wyhash.hash(0, self.model_dir orelse ""), .decode, plan);
        defer if (prefill_last_logits) |logits| allocator.free(logits);
        defer if (prefill_last_hidden) |hidden| self.cb.free(hidden);
        if (self.prefill_logits_out) |dest| {
            const row = prefill_last_logits orelse return error.MissingLogitCapture;
            if (dest.len != self.gpt_config.vocab_size or dest.len != row.len) return error.InvalidLogitCapture;
            @memcpy(dest, row);
        }
        if (config.qwen3vl_parity_logits_path) |path| {
            if (prepared_qwen3vl_prompt == null or prefill_last_logits == null or
                prefill_last_logits.?.len != self.gpt_config.vocab_size)
            {
                return error.MissingQwen3VlPrefillLogits;
            }
            try writeF32LeFile(allocator, self.io orelse return error.MissingIo, path, prefill_last_logits.?);
        }
        debugGenerationStage(
            "finished prefill seq_len={d} cached_logits={} greedy_token={}",
            .{ seq_len, prefill_last_logits != null, prefill_greedy_token != null },
        );

        if (self.checkpoint_prepare) |request| {
            try self.prepareNativeCheckpoint(request, token_ids[0..seq_len], prefill_last_logits orelse return error.MissingCompactionResumeLogits, decode_state);
            return .{
                .text = try allocator.dupe(u8, ""),
                .prompt_tokens = seq_len,
                .tokens_used = 0,
                .finish_reason = "stop",
                .allocator = allocator,
            };
        }

        if (platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_REFERENCE_PROBE")) {
            if (prepared_multimodal_prompt != null or prepared_qwen3vl_prompt != null or use_speculative or
                config.kv_cache_mode == .select_v1 or config.cache_compaction_ratio != null or decode_state.isKvCompacted())
                return error.UnsupportedCompactionQueryRoute;
            const started = mtpProfileTimestamp(true, self.io);
            const original_tokens = decode_state.total_tokens;
            const original_sequence = decode_state.sequence_id;
            const prefix_mode = platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_PREFIX_MODE") orelse "clone";
            if (!std.mem.eql(u8, prefix_mode, "clone") and !std.mem.eql(u8, prefix_mode, "replay")) return error.UnsupportedCompactionQueryRoute;
            const repeat_mode_name = platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_REPEAT_MODE") orelse "reference";
            const repeat_mode: @FieldType(AttentionMatchQueryOptions, "repeat_mode") = if (std.mem.eql(u8, repeat_mode_name, "reference")) .reference else if (std.mem.eql(u8, repeat_mode_name, "exact")) .exact else if (std.mem.eql(u8, repeat_mode_name, "exact_split")) .exact_split else return error.UnsupportedCompactionQueryRoute;
            const query_samples = platform.env.getenvUsize("ANTFLY_INFERENCE_ATTENTION_MATCH_QUERY_SAMPLES") orelse 80;
            const repeat_chunk_size = platform.env.getenvUsize("ANTFLY_INFERENCE_ATTENTION_MATCH_REPEAT_CHUNK_SIZE") orelse 256;
            const suffix_limit = platform.env.getenvUsize("ANTFLY_INFERENCE_ATTENTION_MATCH_REFERENCE_SUFFIX_TOKENS") orelse 0;
            const max_repeat_tokens: ?usize = if (suffix_limit == 0) null else suffix_limit;
            const representative_repeat = platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_NATIVE_POLICY");
            if (query_samples < 2 or query_samples > 320 or (repeat_chunk_size != 256 and repeat_chunk_size != 512)) return error.CompactionQueryLimit;
            var query_stats = AttentionMatchQueryStats{};
            var queries = try self.collectAttentionMatchQueries(token_ids[0..seq_len], decode_state, .{
                .prefix_mode = if (std.mem.eql(u8, prefix_mode, "clone")) .clone else .replay,
                .stats = &query_stats,
                .repeat_mode = repeat_mode,
                .collection = .{ .samples_per_consumer = query_samples },
                .chunk_size = repeat_chunk_size,
                .max_repeat_tokens = max_repeat_tokens,
                .representative_repeat = representative_repeat,
            });
            defer queries.deinit();
            const query_elapsed_ns = mtpProfileElapsedNs(true, self.io, started);
            const verify_clone = platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_VERIFY_CLONE");
            var reference_ns: u64 = 0;
            if (verify_clone) {
                if (!std.mem.eql(u8, prefix_mode, "clone")) return error.UnsupportedCompactionQueryRoute;
                const reference_started = mtpProfileTimestamp(true, self.io);
                var reference = try self.collectAttentionMatchQueries(token_ids[0..seq_len], decode_state, .{ .prefix_mode = .replay, .repeat_mode = repeat_mode, .collection = .{ .samples_per_consumer = query_samples }, .chunk_size = repeat_chunk_size, .max_repeat_tokens = max_repeat_tokens, .representative_repeat = representative_repeat });
                defer reference.deinit();
                reference_ns = mtpProfileElapsedNs(true, self.io, reference_started);
                if (!std.mem.eql(u64, queries.train_positions, reference.train_positions) or
                    !std.mem.eql(u64, queries.heldout_positions, reference.heldout_positions) or
                    !std.mem.eql(u8, std.mem.sliceAsBytes(queries.values), std.mem.sliceAsBytes(reference.values)))
                    return error.CompactionCloneQueryMismatch;
            }
            const verify_repeat = platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_VERIFY_REPEAT");
            var agreement = runtime.kv.attention_match_queries.Agreement{};
            if (verify_repeat) {
                if (repeat_mode == .reference) return error.UnsupportedCompactionQueryRoute;
                const reference_started = mtpProfileTimestamp(true, self.io);
                var reference = try self.collectAttentionMatchQueries(token_ids[0..seq_len], decode_state, .{ .collection = .{ .samples_per_consumer = query_samples }, .chunk_size = repeat_chunk_size, .max_repeat_tokens = max_repeat_tokens, .representative_repeat = representative_repeat });
                reference_ns += mtpProfileElapsedNs(true, self.io, reference_started);
                defer reference.deinit();
                agreement = try queries.compare(&reference);
                // Every sampled query must preserve the established FP32 path.
                // This is not a fitted-cache quality gate.
                if (!std.mem.eql(u8, std.mem.sliceAsBytes(queries.values), std.mem.sliceAsBytes(reference.values))) {
                    std.log.err("attention_match_repeat_rejected max_absolute={d} max_relative_l2={d}", .{ agreement.max_absolute, agreement.max_relative_l2 });
                    var value_offset: usize = 0;
                    for (queries.consumers) |consumer| {
                        const values = consumer.query_heads * consumer.dim * queries.samples.len;
                        const row = try runtime.kv.attention_match_queries.compareRows(queries.values[value_offset..][0..values], reference.values[value_offset..][0..values], consumer.dim);
                        std.log.err("attention_match_repeat_consumer layer={d} max_absolute={d} max_relative_l2={d}", .{ consumer.layer, row.max_absolute, row.max_relative_l2 });
                        value_offset += values;
                    }
                    return error.CompactionRepeatQueryMismatch;
                }
            }
            if (decode_state.total_tokens != original_tokens or decode_state.sequence_id != original_sequence)
                return error.CompactionSourceChanged;
            var query_hash: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(queries.values), &query_hash, .{});
            std.log.info("attention_match_queries source_tokens={d} consumers={d} heads={d} train={d} heldout={d} host_query_peak_bytes={d} elapsed_ns={d} prefix_ns={d} repeat_ns={d} cloned_bytes={d} shadow_allocation_bound_bytes={d} verified_clone={d} reference_ns={d} prefix_mode={s} query_sha256={s} repeat_mode={s} verified_repeat={d} query_max_absolute={d} query_max_relative_l2={d} repeat_kernel_launches={d} split_kernel_launches={d} scratch_bytes={d} setup_ns={d} cleanup_ns={d} chunk_size={d} reference_tokens={d} ragged_repeat_calls={d}", .{
                seq_len,                           queries.consumers.len,     queries.batches.len,                       queries.train_positions.len,
                queries.heldout_positions.len,     queries.peak_bytes,        query_elapsed_ns,                          query_stats.prefix_ns,
                query_stats.repeat_ns,             query_stats.cloned_bytes,  query_stats.shadow_allocation_bound_bytes, @intFromBool(verify_clone),
                reference_ns,                      prefix_mode,               std.fmt.bytesToHex(query_hash, .lower),    repeat_mode_name,
                @intFromBool(verify_repeat),       agreement.max_absolute,    agreement.max_relative_l2,                 query_stats.repeat_kernel_launches,
                query_stats.split_kernel_launches, query_stats.scratch_bytes, query_stats.setup_ns,                      query_stats.cleanup_ns,
                repeat_chunk_size,                 queries.repeat_length,     query_stats.ragged_repeat_calls,
            });
            const cycles = platform.env.getenvUsize("ANTFLY_INFERENCE_ATTENTION_MATCH_CYCLES") orelse 0;
            if (cycles != 0) {
                const append_tokens = platform.env.getenvUsize("ANTFLY_INFERENCE_ATTENTION_MATCH_CYCLE_APPEND") orelse 1024;
                const answer_tokens = platform.env.getenvUsize("ANTFLY_INFERENCE_ATTENTION_MATCH_CYCLE_ANSWER") orelse 16;
                const minimum_savings = try std.fmt.parseFloat(f64, platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_CYCLE_MIN_SAVINGS") orelse "1.000001");
                try self.probeAttentionMatchCycles(token_ids[0..seq_len], prefill_last_logits orelse return error.MissingCompactionResumeLogits, decode_state, cycles, append_tokens, answer_tokens, minimum_savings);
            }
            if (platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_PROBE"))
                _ = try self.probeAttentionMatchFit(token_ids[0..seq_len], prefill_last_logits orelse return error.MissingCompactionResumeLogits, decode_state, &queries, query_elapsed_ns, .{});
            if (platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_VERIFY_RESTORE"))
                try self.verifyRestoredAttentionMatch(token_ids[0..seq_len], prefill_last_logits orelse return error.MissingCompactionResumeLogits, decode_state);
        }

        {
            var cache_scope = if (self.prompt_cache != null) if (self.execution_lock) |mutex| try self.lockExecution(mutex) else null else null;
            defer if (cache_scope) |*scope| scope.deinit();
            decoder_storage.storePromptPrefix(&self.cb, prefix_binding, decode_state, self.prompt_cache, prefix_request, token_ids[0..seq_len]);
        }

        if (self.scheduler) |scheduler| {
            if (self.scheduler_lease) |lease| {
                scheduler.beginDecode(lease, seq_len);
            }
        }

        // Compact KV cache after prefill if configured.
        if (config.cache_compaction_ratio) |ratio| {
            if (NativeDecodeState.requiresDeepSeekV4CompressedCache(self.gpt_config)) {
                return error.DeepSeekV4CompressedKvCompactionNotSupported;
            }
            var decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);
            try decode_runtime.compactKvCache(.{ .target_ratio = ratio });
        }

        var finish_reason: []const u8 = "length";
        var tokens_generated: usize = 0;
        var speculative_stats = SpeculativeDecodeStats{};
        speculative_stats.speculation_policy = speculation_policy;
        speculative_stats.speculation_calibration = config.speculation_calibration;
        speculative_stats.mtp_graph_replay_status = gemma4MtpGraphReplayStatusName();
        speculative_stats.mtp_profile.enabled = gemma4MtpProfileEnabled();
        speculative_stats.mtp_profile.sync_enabled = gemma4MtpProfileSyncEnabled();
        if (config.prompt_lookup) {
            speculative_stats.draft_source = "prompt_lookup";
            speculative_stats.fallback_reason = lookup_fallback;
            speculative_stats.speculation_policy_decision = if (speculation_policy == .off) .disabled_off else if (!use_lookup) .disabled_unavailable else if (speculation_policy == .force) .forced else .active;
        } else if (draft_requested) {
            if (draft_is_gemma4_mtp) speculative_stats.draft_source = "mtp";
            speculative_stats.mtp_enabled = use_speculative and draft_is_gemma4_mtp;
            speculative_stats.speculation_policy_decision = if (speculation_policy == .off)
                .disabled_off
            else if (mtp_auto_uncalibrated)
                .disabled_uncalibrated
            else if (!use_speculative)
                .disabled_unavailable
            else if (speculation_policy == .force)
                .forced
            else
                .active;
            if (disable_unshared_gemma4_mtp) {
                speculative_stats.mtp_disabled_reason = "target_missing_shared_kv_metadata";
            } else if (speculation_policy == .off) {
                speculative_stats.mtp_disabled_reason = "speculation_policy_off";
            } else if (planned_greedy_preferred) {
                speculative_stats.mtp_disabled_reason = "planned_greedy_route";
            } else if (mtp_auto_uncalibrated) {
                speculative_stats.mtp_disabled_reason = "speculation_calibration_required";
            } else if (mtp_auto_too_short) {
                speculative_stats.mtp_disabled_reason = "mtp_auto_min_tokens";
            } else if (mtp_metal_off_plan) {
                speculative_stats.mtp_disabled_reason = "metal_mtp_planned_greedy";
            } else if (target_speculative_verification_unavailable) {
                speculative_stats.mtp_disabled_reason = "a4b_metal_speculative_verify_unqualified";
            }
        }
        const stream_enabled = on_token_fn != null and on_token_ctx != null;
        const final_channel_required = self.gpt_config.usesGemma4Channels();
        // Resolve the channel protocol once for the whole request. Buffered and
        // streaming callers must use the same exact final-header projection;
        // resolving only the generic terminator at completion can expose a
        // malformed trailing private channel.
        const final_channel_end = if (final_channel_required)
            try self.resolveFinalChannelEndTokenId()
        else
            null;
        const turn_end = if (final_channel_end != null)
            try self.resolveTurnEndTokenId()
        else
            null;
        const channel_start = if (final_channel_end != null)
            try self.resolveChannelStartTokenId()
        else
            null;
        const owned_final_channel_header = if (final_channel_end) |marker|
            try self.resolveFinalChannelHeaderTokenIds(marker)
        else
            null;
        defer if (owned_final_channel_header) |ids| allocator.free(ids);
        const owned_thought_header = if (canonical_prompt != null and channel_start != null and final_channel_end != null and turn_end != null)
            try self.tokenizer.encode(allocator, "<|channel>thought\n")
        else
            null;
        defer if (owned_thought_header) |ids| allocator.free(ids);
        var streaming_text = StreamingTextState{
            .token_table = if (token_table) |*table| table else null,
            .emitted_text = if (stream_enabled) try allocator.dupe(u8, "") else &.{},
            .canonical = if (owned_thought_header) |header|
                if (header.len > 1 and header[0] == channel_start.?)
                    Gemma4Projection.init(canonical_prompt.?, channel_start.?, final_channel_end.?, turn_end.?, header)
                else
                    null
            else
                null,
            .final_channel_required = final_channel_required,
            .final_channel_preopened = prompt_opens_public_final_channel,
            .final_channel_end_token_id = final_channel_end,
            .final_channel_header_token_ids = owned_final_channel_header orelse &.{},
            .channel_start_token_id = channel_start,
            .turn_end_token_id = turn_end,
            .final_channel_content_start = if (prompt_opens_public_final_channel) 0 else null,
            .saw_final_channel = prompt_opens_public_final_channel,
        };
        defer if (stream_enabled) allocator.free(streaming_text.emitted_text);
        var penalty_state = SamplingPenaltyState.init(hasSamplingPenalties(config));
        defer penalty_state.deinit(allocator);
        try penalty_state.seedFromHistory(allocator, token_ids[0..seq_len]);

        // Pending token readback consumes the prefill result itself, keeps the
        // token resident, and resolves EOS before submitting the next graph.
        // Do not materialize the first
        // token through the ordinary prefill shortcut first: doing so advances
        // `tokens_generated` to one and permanently bypasses the pipelined
        // path for the rest of the request.
        const use_cuda_pending_token_readback = shouldUseCudaPendingTokenReadback(
            self.cb.kind(),
            true,
            isPureGreedyConfig(config),
            use_speculative or use_lookup,
            has_any_grammar,
            self.graph_cache != null or self.compiled_partition_backend != null,
            self.execution_lock != null,
            max_tokens,
        );
        var prefill_decode_complete = false;
        if (!use_speculative and !use_cuda_pending_token_readback) {
            if (try self.tryReturnPrefillFirstToken(
                token_ids,
                &seq_len,
                config,
                &prefill_last_logits,
                &prefill_greedy_token,
                &penalty_state,
                if (token_table) |*tt| tt else null,
                &json_grammar,
                if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                max_tokens,
                prompt_token_count,
                if (stream_enabled) on_token_fn else null,
                if (stream_enabled) on_token_ctx else null,
                if (stream_enabled) &streaming_text else null,
                native_work_enabled,
            )) |decode_result| {
                tokens_generated = decode_result.tokens_generated;
                finish_reason = decode_result.finish_reason;
                prefill_decode_complete = tokens_generated >= max_tokens or std.mem.eql(u8, finish_reason, "stop");
                if (!prefill_decode_complete and tokens_generated > 0) {
                    // The first token came from the prompt's final row. Clear
                    // that one-shot output before entering decode so it cannot
                    // be sampled twice, then advance the paged state exactly
                    // as standardDecode would after accepting the token.
                    if (prefill_last_logits) |logits| {
                        allocator.free(logits);
                        prefill_last_logits = null;
                    }
                    prefill_greedy_token = null;
                    var continued_decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);
                    const kv_mutation_mutex = batchKvMutationMutex(self.execution_lock, decode_state.kv_lock);
                    var execution_scope = if (kv_mutation_mutex) |mutex| try self.lockKvMetadata(mutex) else null;
                    defer if (execution_scope) |*scope| scope.deinit();
                    _ = try continued_decode_runtime.appendGeneratedToken();
                }
            }
        }

        if (use_speculative) {
            const draft_cb = self.draft_cb.?;
            const draft_gpt_config = self.draft_gpt_config.?;
            const use_gemma4_mtp = draft_gpt_config.gemma4_mtp_assistant;
            const mtp_hidden_source = gemma4MtpTargetHiddenSource();

            // Create a temporary draft pipeline (borrows self's allocator/tokenizer)
            var draft_fallback_state = NativeDecodeState.initContiguous(allocator);
            defer if (self.draft_execution_cleanup_owner) |owner| {
                draft_fallback_state.deinitWithCleanup(.{ .boundary = owner.epoch(), .operation = if (self.draft_cb) |backend| backend.operationToken() else null }) catch platform.inference_process_supervisor.restartWorker();
            } else draft_fallback_state.deinit();
            const attached_draft_state = self.draft_decode_state;
            const use_contiguous_draft_state = ordinaryMetalGemmaDraftNeedsContiguousState(
                draft_cb.kind(),
                draft_gpt_config,
                if (attached_draft_state) |state| state.isPaged() else false,
            );
            const draft_ds = if (use_contiguous_draft_state)
                &draft_fallback_state
            else
                attached_draft_state orelse &draft_fallback_state;
            var draft_runtime = BorrowedDecodeStateRuntime.init(draft_ds);
            var decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);

            // Prefill draft model with the same prompt
            try draft_runtime.notePrefill(seq_len);

            var draft_pipeline = self.makeSpeculativeDraftPipeline(draft_cb, draft_gpt_config);
            var draft_request_finish: graph_mod.model_runtime.RequestFinish = .{};
            draft_pipeline.request_finish = &draft_request_finish;
            draft_pipeline.execution_cleanup_owner = self.draft_execution_cleanup_owner;
            defer draft_pipeline.finishModelRuntimeRequest() catch platform.inference_process_supervisor.restartWorker();
            var mtp_activation = Gemma4MtpActivationState{
                .allocator = allocator,
                .draft_cb = &draft_pipeline.cb,
            };
            defer mtp_activation.deinit();

            const mtp_top_k_for_resident = gemma4MtpTopKDiagnosticCount();
            const can_use_resident_mtp =
                use_gemma4_mtp and
                gemma4_mtp.deviceResidentDraftAllowed(mtp_top_k_for_resident) and
                self.shouldUseGemma4MtpGreedyDeviceVerifier(
                    config,
                    if (token_table) |*tt| tt else null,
                    &json_grammar,
                    if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                    mtp_top_k_for_resident,
                ) and
                speculative_activation.residentDraftSupported(draft_pipeline.cb.kind());
            if (can_use_resident_mtp) debugGemma4Mtp("resident setup enabled", .{});

            // Prefill an ordinary draft model. Gemma 4 MTP assistants are not
            // standalone decoders: they are seeded from target activations and
            // target KV during each draft round.
            if (!use_gemma4_mtp) {
                try setWorkloadProfileRegime(&draft_pipeline.cb, .prefill);
                const draft_ctx = draft_runtime.makeDecodeContext(seq_len, seq_len);
                const draft_prefill_logits = try draft_pipeline.forwardAllLogits(token_ids[0..seq_len], 1, seq_len, &draft_ctx);
                allocator.free(draft_prefill_logits);
            }

            // Also prefill the target if we haven't yet (non-chunked path)
            var mtp_first_outcome: ?SampleOutcome = null;
            if (prefill_last_logits == null) {
                if (use_gemma4_mtp) {
                    if (prefill_greedy_token) |token| {
                        debugGemma4Mtp("first_token_prefill cached_greedy token={d}", .{token});
                        mtp_first_outcome = .{
                            .token = token,
                            .grammar_complete = false,
                        };
                    }
                    if (mtp_first_outcome) |_| {
                        // Planned rounds seed themselves; without a captured
                        // hidden row this seed reruns the whole prompt.
                        if (prefill_last_hidden != null or !planned_rounds_seed_themselves)
                            try mtp_activation.seedFromPrefill(self.physicalDecoder(), token_ids[0..seq_len], prefill_last_hidden, prefill_last_hidden_rows, mtp_hidden_source, can_use_resident_mtp, &draft_pipeline.cb);
                    } else {
                        debugGemma4Mtp("first_token_prefill host_logits_fallback", .{});
                        var seed_state = NativeDecodeState.initContiguous(allocator);
                        defer seed_state.deinit();
                        seed_state.configureForGptConfig(self.gpt_config);
                        var seed_runtime = BorrowedDecodeStateRuntime.init(&seed_state);
                        const target_ctx = seed_runtime.makeDecodeContext(seq_len, seq_len);
                        var verification_decoder = self.physicalDecoder();
                        var target_prefill = try verification_decoder.forwardAllLogitsAndHiddenHost(token_ids[0..seq_len], 1, seq_len, &target_ctx);
                        defer target_prefill.deinit();
                        prefill_last_logits = try allocator.dupe(
                            f32,
                            target_prefill.logits[(seq_len - 1) * vocab_size ..][0..vocab_size],
                        );
                        if (can_use_resident_mtp) {
                            try mtp_activation.seedFromPrefill(self.physicalDecoder(), token_ids[0..seq_len], prefill_last_hidden, prefill_last_hidden_rows, mtp_hidden_source, true, &draft_pipeline.cb);
                        } else {
                            mtp_activation.replaceHost(try verification_decoder.dupeTargetHiddenRow(&target_prefill, seq_len - 1, mtp_hidden_source));
                        }
                    }
                } else {
                    const target_ctx = decode_runtime.makeDecodeContext(seq_len, seq_len);
                    const target_prefill_logits = try self.forwardAllLogits(token_ids[0..seq_len], 1, seq_len, &target_ctx);
                    defer allocator.free(target_prefill_logits);
                    prefill_last_logits = try allocator.dupe(
                        f32,
                        target_prefill_logits[(seq_len - 1) * vocab_size ..][0..vocab_size],
                    );
                }
            } else if (use_gemma4_mtp and mtp_activation.host == null and mtp_activation.device == null and
                (prefill_last_hidden != null or !planned_rounds_seed_themselves))
            {
                // Planned rounds seed themselves (a first round without drafts)
                // rather than rerun the whole prompt for its last hidden row:
                // at 18,291 tokens that forward doubled the prefill.
                try mtp_activation.seedFromPrefill(self.physicalDecoder(), token_ids[0..seq_len], prefill_last_hidden, prefill_last_hidden_rows, mtp_hidden_source, can_use_resident_mtp, &draft_pipeline.cb);
            }

            // Use prefill last logits for the first token
            try setWorkloadProfileRegime(&self.cb, .decode);
            const first_outcome = mtp_first_outcome orelse try self.sampleNextToken(
                prefill_last_logits.?,
                config,
                &penalty_state,
                if (token_table) |*tt| tt else null,
                &json_grammar,
                if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
            );
            const first_token = first_outcome.token;
            const first_is_eos = self.shouldStopOnEos(config, first_token, native_work_enabled);
            var callback_allows_generation = true;
            if (!first_is_eos) {
                token_ids[seq_len] = @intCast(first_token);
                seq_len += 1;
                tokens_generated += 1;
                if (!use_gemma4_mtp) {
                    _ = try decode_runtime.appendGeneratedToken();
                    _ = try draft_runtime.appendGeneratedToken();
                }
                try penalty_state.noteToken(allocator, @intCast(first_token));
                if (stream_enabled) {
                    const keep_streaming = try self.emitDecodedDelta(
                        token_ids[prompt_token_count..seq_len],
                        &streaming_text,
                        on_token_fn.?,
                        on_token_ctx.?,
                    );
                    if (!keep_streaming) {
                        callback_allows_generation = false;
                        finish_reason = "stop";
                    }
                }
            }

            if (first_is_eos or first_outcome.grammar_complete) {
                finish_reason = "stop";
            }

            const enter_speculative_loop = shouldEnterSpeculativeDecodeLoop(
                callback_allows_generation,
                first_is_eos,
                first_outcome.grammar_complete,
            );
            var planned_mtp: ?PlannedMtp = if (use_gemma4_mtp and enter_speculative_loop and self.plannedSpeculationServes(
                config,
                decode_state,
                if (token_table) |*tt| tt else null,
                &json_grammar,
                if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
            ))
                try self.makePlannedMtp(&draft_pipeline.cb, draft_gpt_config, &mtp_activation)
            else
                null;
            defer if (planned_mtp) |*planned| {
                if (planned.pending != null) if (self.plain_kv) |plain| self.dropPendingRound(planned, plain.plan, decode_state);
                if (planned.activation) |t| self.cb.free(t);
                _ = self.cb.attachCompanionWeights(planned_speculation.companion_prefix, null) catch false;
            };
            if (planned_mtp != null) speculative_stats.mtp_graph_replay_status = "planned";
            // Storage chosen for planned rounds (a window ring or store) cannot
            // serve the non-plan rounds, which read rejected history.
            if (config.planned_speculation and planned_mtp == null and use_gemma4_mtp and enter_speculative_loop) return error.PlannedSpeculationUnavailable;
            if (use_gemma4_mtp and enter_speculative_loop and planned_mtp == null) {
                var accepted_decoder = self.physicalDecoder();
                mtp_activation.cached_target_choice = try accepted_decoder.materializeAcceptedTokenKvForMtp(token_ids, seq_len, decode_state, mtp_hidden_source);
            }

            // Speculative decode loop
            if (enter_speculative_loop) {
                var mtp_zero_match_rounds: usize = 0;
                const mtp_zero_match_fallback_rounds: usize = if (use_gemma4_mtp)
                    platform.env.getenvUsize("ANTFLY_GEMMA4_MTP_ZERO_MATCH_FALLBACK_ROUNDS") orelse default_mtp_zero_match_fallback_rounds
                else
                    default_mtp_zero_match_fallback_rounds;
                const mtp_acceptance_probe_drafts: usize = if (use_gemma4_mtp)
                    gemma4MtpAcceptanceProbeDrafts()
                else
                    0;
                const mtp_min_acceptance_permille: usize = if (use_gemma4_mtp)
                    gemma4MtpMinAcceptancePermille()
                else
                    0;
                const mtp_adaptive_enabled = use_gemma4_mtp and speculation_policy == .auto and gemma4MtpAdaptiveKEnabled();
                const mtp_policy_max_k: usize = if (use_gemma4_mtp and speculation_policy == .auto)
                    @max(@as(usize, 1), @min(@as(usize, @intCast(config.speculative_k)), gemma4MtpAutoMaxK()))
                else
                    @as(usize, @intCast(config.speculative_k));
                var mtp_adaptive_k = MtpAdaptiveKPolicy.initFromValues(
                    mtp_policy_max_k,
                    mtp_min_acceptance_permille,
                    mtp_acceptance_probe_drafts,
                    mtp_adaptive_enabled,
                    gemma4MtpProbeK(),
                );
                const mtp_effective_zero_match_fallback_rounds =
                    gemma4MtpEffectiveZeroMatchFallbackRounds(mtp_zero_match_fallback_rounds, use_gemma4_mtp and mtp_adaptive_k.enabled);
                const mtp_auto_cost_probe_rounds: usize = if (use_gemma4_mtp and speculation_policy == .auto)
                    gemma4MtpAutoCostProbeRounds()
                else
                    0;
                const mtp_auto_min_accepted_per_round_milli: usize = if (use_gemma4_mtp and speculation_policy == .auto)
                    gemma4MtpAutoMinAcceptedPerRoundMilli()
                else
                    0;
                var mtp_acceptance_gate_checked = false;
                // Planned rounds choose their draft length from measured
                // round and plain-step times; a draft length of 0 runs
                // pipelined planned greedy steps until the next probe.
                var deferred_k: ?usize = null;
                var planned_policy: ?speculative_round.Adaptive = if (planned_mtp != null and speculation_policy == .auto)
                    speculative_round.Adaptive.init(@min(mtp_policy_max_k, planned_speculation.maxDrafts(self.gpt_config)))
                else
                    null;
                if (planned_policy) |*policy| if (config.speculation_plain_first) {
                    policy.acceptance = 0;
                    policy.plain_streak = policy.probe_after;
                };
                while (tokens_generated < max_tokens) {
                    if (self.failure_trace) |trace| trace.decoded_tokens = tokens_generated;
                    if (self.execution_control) |control| try control.update(.executing, @intCast(tokens_generated), @intCast(max_tokens));
                    const remaining = max_tokens - tokens_generated;
                    // The policy's choice; a round that drafts after prefill or
                    // plain steps first needs a round without drafts to seed
                    // its activation, and takes the choice after it.
                    const chosen_k: usize = if (planned_mtp != null and planned_mtp.?.pending != null)
                        planned_mtp.?.pending.?.k
                    else if (deferred_k) |k| deferred: {
                        deferred_k = null;
                        break :deferred k;
                    } else if (planned_policy) |*policy|
                        policy.choose(remaining)
                    else
                        0;
                    const seeding = planned_policy != null and chosen_k > 0 and planned_mtp.?.pending == null and planned_mtp.?.activation == null;
                    if (seeding) deferred_k = chosen_k;
                    const step_k = if (planned_policy != null)
                        (if (seeding) 0 else chosen_k)
                    else if (use_gemma4_mtp)
                        mtp_adaptive_k.nextK(remaining)
                    else
                        @min(@as(usize, @intCast(config.speculative_k)), remaining);

                    if (planned_policy) |*policy| if (step_k == 0 and !seeding) {
                        // The rounds' frames are finished and the plan steps
                        // unpipelined, as the plain steps begin from it.
                        if (self.plain_kv) |plain| try plain.plan.setPipelined(false);
                        try accountNewestForPlainSteps(decode_state, seq_len);
                        const plain_tokens = @min(remaining, policy.probe_after);
                        const plain_started_at = mtpProfileTimestamp(true, self.io);
                        var plain_prefill_logits: ?[]f32 = null;
                        defer if (plain_prefill_logits) |logits| allocator.free(logits);
                        var plain_greedy_token: ?usize = null;
                        const plain = try self.standardDecode(
                            token_ids,
                            &seq_len,
                            decode_state,
                            &selected_request,
                            null,
                            config,
                            &plain_prefill_logits,
                            &plain_greedy_token,
                            &penalty_state,
                            if (token_table) |*tt| tt else null,
                            &json_grammar,
                            if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                            tokens_generated,
                            tokens_generated + plain_tokens,
                            prompt_token_count,
                            if (stream_enabled) on_token_fn else null,
                            if (stream_enabled) on_token_ctx else null,
                            if (stream_enabled) &streaming_text else null,
                            native_work_enabled,
                        );
                        const stepped = plain.tokens_generated - tokens_generated;
                        const plain_ns = mtpProfileElapsedNs(true, self.io, plain_started_at);
                        if (enableGemma4MtpVerifyTrace()) std.debug.print("mtp-plain-trace: tokens={d} us={d} probe_after={d}\n", .{ stepped, plain_ns / std.time.ns_per_us, policy.probe_after });
                        policy.observePlain(stepped, @as(f64, @floatFromInt(plain_ns)) / std.time.ns_per_s);
                        speculative_stats.planned_plain_tokens += stepped;
                        tokens_generated = plain.tokens_generated;
                        // The next round seeds itself from the newest token.
                        if (planned_mtp.?.activation) |activation| self.cb.free(activation);
                        planned_mtp.?.activation = null;
                        if (std.mem.eql(u8, plain.finish_reason, "stop") or stepped == 0) {
                            finish_reason = plain.finish_reason;
                            break;
                        }
                        continue;
                    };

                    const round_trace = enableGemma4MtpVerifyTrace();
                    const round_started_at = mtpProfileTimestamp(round_trace or planned_policy != null, self.io);
                    const result = if (planned_mtp) |*planned|
                        try self.speculativeDecodeGemma4MtpPlanned(planned, token_ids, &seq_len, decode_state, config, step_k, remaining, &penalty_state, if (planned_policy) |*policy| policy else null)
                    else if (use_gemma4_mtp)
                        try self.speculativeDecodeGemma4Mtp(
                            &draft_pipeline,
                            token_ids,
                            &seq_len,
                            decode_state,
                            config,
                            step_k,
                            remaining,
                            &penalty_state,
                            if (token_table) |*tt| tt else null,
                            &json_grammar,
                            if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                            &mtp_activation,
                            &speculative_stats.mtp_profile,
                        )
                    else
                        try self.speculativeDecode(
                            &draft_pipeline,
                            token_ids,
                            &seq_len,
                            decode_state,
                            draft_ds,
                            config,
                            step_k,
                            remaining,
                            &penalty_state,
                            if (token_table) |*tt| tt else null,
                            &json_grammar,
                            if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                        );

                    if (round_trace) {
                        std.debug.print(
                            "mtp-round-trace: round_us={d} drafted={d} accepted={d} bonus={}\n",
                            .{
                                @divTrunc(mtpProfileElapsedNs(true, self.io, round_started_at), std.time.ns_per_us),
                                result.drafted,
                                result.accepted,
                                result.had_bonus,
                            },
                        );
                    }
                    if (planned_policy) |*policy| if (result.drafted > 0) {
                        policy.observe(result.drafted, result.matched_drafts, @as(f64, @floatFromInt(mtpProfileElapsedNs(true, self.io, round_started_at))) / std.time.ns_per_s);
                    };
                    if (planned_mtp) |planned| {
                        speculative_stats.planned_pipeline_hits = planned.pipeline_hits;
                        speculative_stats.planned_pipeline_misses = planned.pipeline_misses;
                    }
                    speculative_stats.rounds += 1;
                    speculative_stats.drafted_tokens += result.drafted;
                    speculative_stats.matched_draft_tokens += result.matched_drafts;
                    speculative_stats.accepted_tokens += result.accepted;
                    speculative_stats.correction_tokens += @intFromBool(result.correction_added);
                    speculative_stats.bonus_tokens += @intFromBool(result.had_bonus);
                    speculative_stats.mtp_quality.merge(result.mtp_quality);

                    const mtp_adaptive_decision = if (use_gemma4_mtp)
                        mtp_adaptive_k.observe(result.drafted, result.matched_drafts)
                    else
                        MtpAdaptiveKDecision.keep;

                    if (use_gemma4_mtp and result.drafted > 0) {
                        if (result.matched_drafts == 0) {
                            mtp_zero_match_rounds += 1;
                        } else {
                            mtp_zero_match_rounds = 0;
                        }
                    }

                    tokens_generated += result.accepted;
                    if (stream_enabled and result.accepted > 0) {
                        const keep_streaming = try self.emitDecodedDelta(
                            token_ids[prompt_token_count..seq_len],
                            &streaming_text,
                            on_token_fn.?,
                            on_token_ctx.?,
                        );
                        if (!keep_streaming) {
                            finish_reason = "stop";
                            break;
                        }
                    }

                    if (self.scheduler) |scheduler| {
                        if (self.scheduler_lease) |lease| {
                            scheduler.noteDecodeProgress(lease, tokens_generated);
                        }
                    }

                    if (result.hit_eos or result.hit_grammar_stop) {
                        finish_reason = "stop";
                        break;
                    }

                    const mtp_accepted_per_round_milli: usize = if (speculative_stats.rounds == 0)
                        0
                    else
                        (speculative_stats.accepted_tokens * 1000) / speculative_stats.rounds;
                    const mtp_cost_gate_should_fallback = use_gemma4_mtp and
                        planned_policy == null and
                        speculation_policy == .auto and
                        mtp_auto_cost_probe_rounds > 0 and
                        mtp_auto_min_accepted_per_round_milli > 0 and
                        speculative_stats.rounds >= mtp_auto_cost_probe_rounds and
                        tokens_generated < max_tokens and
                        mtp_accepted_per_round_milli < mtp_auto_min_accepted_per_round_milli;

                    const mtp_acceptance_gate_should_fallback = use_gemma4_mtp and
                        planned_policy == null and
                        speculation_policy == .auto and
                        tokens_generated < max_tokens and
                        if (mtp_adaptive_k.enabled)
                            mtp_adaptive_decision == .fallback
                        else
                            (!mtp_acceptance_gate_checked and
                                mtp_acceptance_probe_drafts > 0 and
                                speculative_stats.drafted_tokens >= mtp_acceptance_probe_drafts and
                                speculative_stats.acceptancePermille() < mtp_min_acceptance_permille);

                    if (use_gemma4_mtp and
                        (mtp_cost_gate_should_fallback or mtp_acceptance_gate_should_fallback))
                    {
                        if (!mtp_adaptive_k.enabled) mtp_acceptance_gate_checked = true;
                        speculative_stats.adaptive_fallbacks += 1;
                        if (mtp_acceptance_gate_should_fallback) {
                            speculative_stats.mtp_acceptance_gate_fallbacks += 1;
                        }
                        speculative_stats.speculation_policy_decision = if (mtp_cost_gate_should_fallback)
                            .disabled_slow
                        else
                            .disabled_low_acceptance;
                        debugGemma4Mtp(
                            "auto gate fallback drafted={d} matched={d} acceptance_permille={d} threshold_permille={d} accepted_per_round_milli={d} threshold_accepted_per_round_milli={d}",
                            .{
                                speculative_stats.drafted_tokens,
                                speculative_stats.matched_draft_tokens,
                                speculative_stats.acceptancePermille(),
                                mtp_min_acceptance_permille,
                                mtp_accepted_per_round_milli,
                                mtp_auto_min_accepted_per_round_milli,
                            },
                        );
                        try self.flushPendingGemma4MtpMaterialize(
                            token_ids,
                            seq_len,
                            decode_state,
                            &mtp_activation,
                            mtp_hidden_source,
                            &speculative_stats.mtp_profile,
                        );
                        var fallback_prefill_logits: ?[]f32 = null;
                        defer if (fallback_prefill_logits) |logits| allocator.free(logits);
                        var fallback_greedy_token: ?usize = null;
                        const fallback_started_at = mtpProfileTimestamp(speculative_stats.mtp_profile.enabled, self.io);
                        try setWorkloadProfileRegime(&self.cb, .decode);
                        const fallback = try self.standardDecode(
                            token_ids,
                            &seq_len,
                            decode_state,
                            &selected_request,
                            null,
                            config,
                            &fallback_prefill_logits,
                            &fallback_greedy_token,
                            &penalty_state,
                            if (token_table) |*tt| tt else null,
                            &json_grammar,
                            if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                            0,
                            max_tokens - tokens_generated,
                            prompt_token_count,
                            if (stream_enabled) on_token_fn else null,
                            if (stream_enabled) on_token_ctx else null,
                            if (stream_enabled) &streaming_text else null,
                            native_work_enabled,
                        );
                        if (speculative_stats.mtp_profile.enabled) {
                            speculative_stats.mtp_profile.fallback_calls += 1;
                            speculative_stats.mtp_profile.fallback_ns +|= mtpProfileElapsedNs(true, self.io, fallback_started_at);
                        }
                        tokens_generated += fallback.tokens_generated;
                        finish_reason = fallback.finish_reason;
                        break;
                    }

                    if (use_gemma4_mtp and planned_policy == null and speculation_policy == .auto and mtp_effective_zero_match_fallback_rounds > 0 and mtp_zero_match_rounds >= mtp_effective_zero_match_fallback_rounds and tokens_generated < max_tokens) {
                        speculative_stats.adaptive_fallbacks += 1;
                        speculative_stats.speculation_policy_decision = .disabled_zero_match;
                        try self.flushPendingGemma4MtpMaterialize(
                            token_ids,
                            seq_len,
                            decode_state,
                            &mtp_activation,
                            mtp_hidden_source,
                            &speculative_stats.mtp_profile,
                        );
                        var fallback_prefill_logits: ?[]f32 = null;
                        defer if (fallback_prefill_logits) |logits| allocator.free(logits);
                        var fallback_greedy_token: ?usize = null;
                        const fallback_started_at = mtpProfileTimestamp(speculative_stats.mtp_profile.enabled, self.io);
                        try setWorkloadProfileRegime(&self.cb, .decode);
                        const fallback = try self.standardDecode(
                            token_ids,
                            &seq_len,
                            decode_state,
                            &selected_request,
                            null,
                            config,
                            &fallback_prefill_logits,
                            &fallback_greedy_token,
                            &penalty_state,
                            if (token_table) |*tt| tt else null,
                            &json_grammar,
                            if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                            0,
                            max_tokens - tokens_generated,
                            prompt_token_count,
                            if (stream_enabled) on_token_fn else null,
                            if (stream_enabled) on_token_ctx else null,
                            if (stream_enabled) &streaming_text else null,
                            native_work_enabled,
                        );
                        if (speculative_stats.mtp_profile.enabled) {
                            speculative_stats.mtp_profile.fallback_calls += 1;
                            speculative_stats.mtp_profile.fallback_ns +|= mtpProfileElapsedNs(true, self.io, fallback_started_at);
                        }
                        tokens_generated += fallback.tokens_generated;
                        finish_reason = fallback.finish_reason;
                        break;
                    }

                    if (result.accepted == 0) break; // safety valve
                }
            }
        }

        // Standard autoregressive loop (skipped when speculative decoding was used above)
        if (!use_speculative and !prefill_decode_complete) {
            try setWorkloadProfileRegime(&self.cb, .decode);
            debugGenerationStage(
                "entering standard decode max_tokens={d} prompt_token_count={d}",
                .{ max_tokens, prompt_token_count },
            );
            const decode_result = try self.standardDecode(
                token_ids,
                &seq_len,
                decode_state,
                &selected_request,
                if (use_lookup) &speculative_stats else null,
                config,
                &prefill_last_logits,
                &prefill_greedy_token,
                &penalty_state,
                if (token_table) |*tt| tt else null,
                &json_grammar,
                if (gbnf_grammar != null) &(gbnf_grammar.?) else null,
                tokens_generated,
                max_tokens,
                prompt_token_count,
                if (stream_enabled) on_token_fn else null,
                if (stream_enabled) on_token_ctx else null,
                if (stream_enabled) &streaming_text else null,
                native_work_enabled,
            );
            tokens_generated = decode_result.tokens_generated;
            finish_reason = decode_result.finish_reason;
            debugGenerationStage(
                "standard decode returned tokens_generated={d} finish_reason={s} seq_len={d}",
                .{ tokens_generated, finish_reason, seq_len },
            );
        }

        if (tokens_generated > 0) {
            if (self.prompt_cache) |cache| if (cache.generatedPrefixStoreEnabled()) {
                var cache_scope = if (self.execution_lock) |mutex| self.lockExecution(mutex) catch |err| unavailable: {
                    std.log.warn("radix continuation cache scope unavailable: {s}", .{@errorName(err)});
                    break :unavailable null;
                } else null;
                defer if (cache_scope) |*scope| scope.deinit();
                if (self.execution_lock == null or cache_scope != null)
                    decoder_storage.storeGeneratedPromptPrefix(&self.cb, prefix_binding, decode_state, &self.gpt_config, self.prompt_cache, prefix_request, token_ids[0 .. seq_len - 1]);
            };
        }

        // Decode only the generated tokens. By default channel-aware models
        // project public text and token IDs from the same slice. The explicit
        // local diagnostic opt-in may retain raw IDs while text stays public.
        const gen_start = prompt_token_count;
        const final_channel_end_token_id = streaming_text.final_channel_end_token_id;
        const turn_end_token_id = streaming_text.turn_end_token_id;
        const raw_gen_token_ids = token_ids[gen_start..seq_len];
        if (streaming_text.canonical) |*projection| projection.update(raw_gen_token_ids);
        const projected_gen_token_ids = if (streaming_text.canonical) |projection| projection.publicTokens(raw_gen_token_ids) else finalResponseTokenSlice(
            token_ids[gen_start..seq_len],
            streaming_text.final_channel_required,
            streaming_text.final_channel_preopened,
            final_channel_end_token_id,
            streaming_text.final_channel_header_token_ids,
            streaming_text.channel_start_token_id,
            turn_end_token_id,
        );
        const reasoning_gen_token_ids = if (streaming_text.canonical) |projection| projection.thoughtTokens(raw_gen_token_ids) else reasoningResponseTokenSlice(
            raw_gen_token_ids,
            streaming_text.final_channel_required,
            streaming_text.final_channel_preopened,
            final_channel_end_token_id,
            streaming_text.final_channel_header_token_ids,
            streaming_text.channel_start_token_id,
            turn_end_token_id,
        );
        const result_gen_token_ids = generationResultTokenSlice(
            raw_gen_token_ids,
            projected_gen_token_ids,
            self.return_raw_token_ids,
        );
        const result_gen_ids = try allocator.alloc(i32, result_gen_token_ids.len);
        errdefer allocator.free(result_gen_ids);
        for (result_gen_token_ids, 0..) |token_id, idx| result_gen_ids[idx] = @intCast(token_id);

        const text_gen_ids = if (self.return_raw_token_ids) blk: {
            const ids = try allocator.alloc(i32, projected_gen_token_ids.len);
            for (projected_gen_token_ids, 0..) |token_id, idx| ids[idx] = @intCast(token_id);
            break :blk ids;
        } else result_gen_ids;
        defer if (self.return_raw_token_ids) allocator.free(text_gen_ids);

        // Channel-protocol debugging: report whether the final-channel marker
        // tokens resolved against this tokenizer. A null marker means the
        // projection strips every generated token regardless of model output.
        // (Raw ids/text are available via return_raw_token_ids.)
        if (getenvBool("ANTFLY_GENERATION_DEBUG_RAW_OUTPUT")) {
            std.debug.print(
                "channel_protocol: required={} channel_end={?d} channel_start={?d} turn_end={?d} header_len={d} saw_final={}\n",
                .{
                    streaming_text.final_channel_required,
                    streaming_text.final_channel_end_token_id,
                    streaming_text.channel_start_token_id,
                    streaming_text.turn_end_token_id,
                    streaming_text.final_channel_header_token_ids.len,
                    streaming_text.saw_final_channel,
                },
            );
        }

        const text_decode_started_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        if (self.failure_trace) |trace| trace.mark(.text_decode);
        const text = if (token_table) |*table| try table.decodeTokens(allocator, text_gen_ids) else try self.tokenizer.decode(allocator, text_gen_ids);
        errdefer allocator.free(text);
        const reasoning_text = if (reasoning_gen_token_ids.len > 0) blk: {
            const reasoning_ids = try allocator.alloc(i32, reasoning_gen_token_ids.len);
            defer allocator.free(reasoning_ids);
            for (reasoning_gen_token_ids, 0..) |token_id, idx| reasoning_ids[idx] = @intCast(token_id);
            break :blk try self.tokenizer.decode(allocator, reasoning_ids);
        } else null;
        errdefer if (reasoning_text) |reasoning| allocator.free(reasoning);
        if (stream_enabled) {
            _ = emitCompletedProjectionDelta(
                &streaming_text,
                on_token_ctx.?,
                on_token_fn.?,
                text,
            );
        }
        const finished_generate_at = if (self.io) |io| std.Io.Timestamp.now(io, .awake) else std.Io.Timestamp.zero;
        const timing_ms: ?GenerationTimingMs = if (self.io != null) GenerationTimingMs.fromElapsedMs(.{
            timestampDurationMillis(started_at, formatted_prompt_at),
            timestampDurationMillis(started_at, encoded_prompt_at),
            timestampDurationMillis(started_at, runtime_prepare_started_at),
            timestampDurationMillis(started_at, prefill_started_at),
            timestampDurationMillis(started_at, finished_prefill_at),
            timestampDurationMillis(started_at, text_decode_started_at),
            timestampDurationMillis(started_at, finished_generate_at),
        }) else null;
        if (timing_ms) |timing| if (self.generation_admission) |lane| lane.notePipeline(timing.prefill, timing.decode);
        if (self.print_timing and timing_ms != null) {
            const timing = timing_ms.?;
            std.debug.print(
                "generate_timing_ms: prompt_format={d} tokenize={d} multimodal_prepare={d} runtime_prepare={d} prefill={d} decode={d} text_decode={d} total={d}\n",
                .{
                    timing.prompt_format,
                    timing.tokenize,
                    timing.multimodal_prepare,
                    timing.runtime_prepare,
                    timing.prefill,
                    timing.decode,
                    timing.text_decode,
                    timing.total,
                },
            );
        }
        if (ocr_profile_start) |before| {
            const after = self.cb.debugTimingSnapshot().provider;
            std.log.info("metal_ocr_profile: decode_attempts={d} decode_hits={d} decode_fallbacks={d} frame_submits={d} frame_wait_ns={d} frame_gpu_ns={d} host_download_bytes={d} to_host_calls={d}", .{
                after.active_decode_frame_attempts -| before.active_decode_frame_attempts,
                after.active_decode_frame_successes -| before.active_decode_frame_successes,
                after.active_decode_frame_fallbacks -| before.active_decode_frame_fallbacks,
                after.decoder_runtime_frame_submits -| before.decoder_runtime_frame_submits,
                after.decoder_runtime_frame_wait_nanos -| before.decoder_runtime_frame_wait_nanos,
                after.decoder_runtime_frame_gpu_nanos -| before.decoder_runtime_frame_gpu_nanos,
                after.metal_tensor_host_mirror_download_bytes -| before.metal_tensor_host_mirror_download_bytes,
                after.metal_tensor_to_host_device_calls -| before.metal_tensor_to_host_device_calls,
            });
        }
        const final_mtp_auto_cost_probe_rounds: usize = if (speculative_stats.mtp_enabled and speculation_policy == .auto)
            gemma4MtpAutoCostProbeRounds()
        else
            0;
        const final_mtp_auto_min_accepted_per_round_milli: usize = if (speculative_stats.mtp_enabled and speculation_policy == .auto)
            gemma4MtpAutoMinAcceptedPerRoundMilli()
        else
            0;
        if (speculative_stats.mtp_enabled and
            speculation_policy == .auto and
            speculative_stats.speculation_policy_decision == .active and
            final_mtp_auto_cost_probe_rounds > 0 and
            speculative_stats.rounds < final_mtp_auto_cost_probe_rounds)
        {
            speculative_stats.speculation_policy_decision = .disabled_insufficient_probe;
            speculative_stats.mtp_disabled_reason = "mtp_auto_insufficient_cost_probe";
        } else if (speculative_stats.mtp_enabled and
            speculation_policy == .auto and
            speculative_stats.speculation_policy_decision == .active and
            final_mtp_auto_cost_probe_rounds > 0 and
            final_mtp_auto_min_accepted_per_round_milli > 0 and
            speculative_stats.rounds >= final_mtp_auto_cost_probe_rounds)
        {
            const accepted_per_round_milli = (speculative_stats.accepted_tokens * 1000) / speculative_stats.rounds;
            if (accepted_per_round_milli < final_mtp_auto_min_accepted_per_round_milli) {
                speculative_stats.speculation_policy_decision = .disabled_slow;
                speculative_stats.mtp_disabled_reason = "mtp_auto_cost_probe_slow";
            }
        }
        if (speculative_stats.mtp_enabled and platform.env.getenvBoolDefault("ANTFLY_GEMMA4_OCR_PROFILE", false)) {
            std.log.info("metal_ocr_mtp_profile: rounds={d} drafted={d} matched={d} accepted={d} corrections={d} bonus={d}", .{
                speculative_stats.rounds,          speculative_stats.drafted_tokens,    speculative_stats.matched_draft_tokens,
                speculative_stats.accepted_tokens, speculative_stats.correction_tokens, speculative_stats.bonus_tokens,
            });
        }
        if (speculative_stats.mtp_profile.enabled) {
            const profile = speculative_stats.mtp_profile;
            // Report existing phase counters without inserting GPU fences.
            // These are wall times, not independent GPU kernel durations.
            std.log.info("mtp_phase_profile: sync={any} draft_ns={d} verify_ns={d} materialize_ns={d} activation_ns={d} fallback_ns={d} draft_steps={d} cached_seeds={d} verify_calls={d} verify_rows={d} materializations={d} corrections={d} bonus={d} deferred={d} runtime_hits={d} runtime_fallbacks={d}", .{
                profile.sync_enabled,                profile.draft_token_ns,            profile.target_verify_ns,
                profile.materialization_ns,          profile.activation_copy_ns,        profile.fallback_ns,
                profile.draft_steps,                 profile.cached_target_seeds,       profile.target_verify_calls,
                profile.target_verify_rows,          profile.materializations,          profile.correction_materializations,
                profile.bonus_materializations,      profile.deferred_materializations, profile.dedicated_runtime_hits,
                profile.dedicated_runtime_fallbacks,
            });
            std.log.info("mtp_draft_profile: embedding_ns={d} concat_ns={d} preprojection_ns={d} assistant_ns={d} postprojection_ns={d} head_ns={d} selection_ns={d} argmax_ns={d} resident_steps={d} host_steps={d} cross_copies={d}", .{
                profile.draft_target_embedding_ns, profile.draft_concat_ns,                     profile.draft_preprojection_ns,
                profile.draft_assistant_ns,        profile.draft_postprojection_ns,             profile.draft_lm_head_ns,
                profile.draft_selection_ns,        profile.draft_argmax_ns,                     profile.resident_draft_steps,
                profile.host_draft_steps,          profile.draft_target_embedding_cross_copies,
            });
        }
        if (native_work_enabled) {
            debugNativeWorkIds(@intFromPtr(self), "raw_output", raw_gen_token_ids);
            debugNativeWorkIds(@intFromPtr(self), "public_output", result_gen_token_ids);
            std.debug.print("native_work_end: pipeline={d} supported={} generated_tokens={d} cached_prefix={d} finish_reason={s}\n", .{ @intFromPtr(self), native_work_supported, tokens_generated, cached_prompt_tokens, finish_reason });
            native_work_closed = true;
        }
        return .{
            .text = text,
            .reasoning_text = reasoning_text,
            .token_ids = result_gen_ids,
            .prompt_tokens = prompt_token_count,
            .tokens_used = tokens_generated,
            .finish_reason = finish_reason,
            .cached_prompt_tokens = cached_prompt_tokens,
            .timing_ms = timing_ms,
            .speculative = if (use_speculative or draft_requested or config.prompt_lookup) speculative_stats else null,
            .allocator = allocator,
        };
    }

    pub const PrefillOutput = decoder_prefill.Output;
    const capturePreparedTailPostNormHidden = decoder_prefill.Forward.capturePreparedTailPostNormHidden;
    const metalPreparedTailOwnsWholePrefill = decoder_prefill.Forward.metalPreparedTailOwnsWholePrefill;

    fn prefillRuntime(self: *NativeGenerationPipeline, state: *NativeDecodeState, mutex: ?*std.atomic.Mutex) decoder_prefill.Runtime {
        return .{
            .forward = self.physicalDecoder(),
            .state = state,
            .setup_execution = if (self.execution_lock) |lock| self.executionAccess(lock) else .{},
            .execution = if (mutex) |lock| self.executionAccess(lock) else .{ .io = self.io, .control = self.execution_control },
            .work_control = .{ .context = self, .check_fn = checkAttentionMatchQueryWork },
        };
    }

    /// Run the prefill phase: process prompt tokens through the model,
    /// either chunked (for paged KV) or in one pass. Returns the logits
    /// for the last prompt position, or null if handled by the scheduler.
    fn executePrefill(
        self: *NativeGenerationPipeline,
        prompt_ids: []const i64,
        seq_len: usize,
        prefilled_tokens: usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        allow_resident_greedy_token: bool,
        capture_last_hidden: bool,
        prepared: ?PreparedPromptRows,
    ) !PrefillOutput {
        const work_trace = enableGenerationStageDebug();
        var work_complete = true;
        if (work_trace) {
            std.debug.print("native_work_prefill_dispatch: pipeline={d} route=text source_tokens={d} cached_prefix={d} query_tokens={d}\n", .{ @intFromPtr(self), seq_len, prefilled_tokens, prompt_ids.len });
            debugNativeWorkIds(@intFromPtr(self), "dispatch_query", prompt_ids);
        }
        defer if (work_trace) {
            std.debug.print("native_work_prefill_result: pipeline={d} route=text completed={} query_tokens={d}\n", .{ @intFromPtr(self), work_complete, prompt_ids.len });
        };
        errdefer work_complete = false;
        var prompt_runtime = self.prefillRuntime(decode_state, null);
        const request = self.promptRequest(config, seq_len, prompt_ids.len, prefilled_tokens, allow_resident_greedy_token, capture_last_hidden);
        const prompt_plan = try prompt_runtime.planPrompt(request);
        const exact_prefill_probe = prompt_plan.exact_repeat_probe;
        var exact_prefill_calls: usize = 0;
        defer if (exact_prefill_probe) {
            std.log.info("attention_match_exact_prefill source_tokens={d} split_launches={d} diagnostic_only=1", .{ seq_len, exact_prefill_calls });
        };

        var prefill_last_logits: ?[]f32 = null;
        var prefill_greedy_token: ?usize = null;
        var prefill_last_hidden: ?ops.CT = null;
        var prefill_last_hidden_rows: usize = 0;
        errdefer if (prefill_last_hidden) |hidden| self.cb.free(hidden);
        const use_prefill_greedy_token = prompt_plan.greedy();
        const allow_shared_kv_prefill = prompt_plan.shared_kv;
        try prompt_runtime.preparePromptState(.{
            .prompt_tokens = seq_len,
            .generated_tokens = config.max_tokens,
            .fresh_cuda_capacity = allow_shared_kv_prefill,
            .prefilled_tokens = prefilled_tokens,
            .prompt_cache_enabled = config.prompt_cache_enabled,
            .has_prompt_cache = self.prompt_cache != null,
            .has_draft = self.draft_cb != null,
            .speculation_requested = config.speculation_requested,
        });
        debugGenerationStage(
            "executePrefill enter seq_len={d} prefilled={d} query_len={d} paged={} scheduler={} compiled_whole_model={} prefill_greedy={}",
            .{
                seq_len,
                prefilled_tokens,
                prompt_ids.len,
                decode_state.isPaged(),
                self.scheduler != null,
                self.compiled_partition_backend != null and self.compiled_attachment_target == .whole_model and self.graph_cache != null,
                use_prefill_greedy_token,
            },
        );

        if (self.scheduler) |scheduler| {
            if (self.scheduler_lease) |lease| {
                scheduler.notePrefillProgress(lease, prefilled_tokens, seq_len);
            }
        }

        if (prompt_plan.compiled_whole_model) {
            const compiled = try prompt_runtime.prepareCompiledPrompt(request.compiled());
            const prefill_chunk_size = compiled.chunk_rows;
            debugGenerationStage(
                "executePrefill whole-model fast path seq_len={d} chunk_size={d} ring={}",
                .{ seq_len, prefill_chunk_size, decode_state.allow_swa_ring },
            );
            var window = try decoder_prefill.FixedWindow.init(prompt_ids.len, prefilled_tokens, prefill_chunk_size);
            while (window.next()) |attempt| {
                const chunk = prompt_ids[attempt.start..attempt.end];
                const total_chunk_end = attempt.total_end;
                const phase_timer = @import("antfly_readers").pipeline_metrics.start(.prefill);
                defer phase_timer.finish();
                var compiled_prefill = self.prefillRuntime(decode_state, null);
                const output = compiled_prefill.runCompiledChunk(.{
                    .token_ids = chunk,
                    .total_sequence_length = total_chunk_end,
                    .output = request.compiledOutputIntent(attempt.final),
                    .kv_backing_tokens = if (attempt.start == 0) decoder_prefill.knownSequenceTokens(seq_len, request.output_tokens) else 0,
                }) catch |err| {
                    debugGenerationStage("executePrefill whole-model chunk failed chunk_start={d} chunk_end={d} err={s}", .{ attempt.start, attempt.end, @errorName(err) });
                    return err;
                };
                if (output.greedy_token != null) {
                    if (self.scheduler) |scheduler| {
                        if (self.scheduler_lease) |lease| {
                            scheduler.notePrefillProgress(lease, total_chunk_end, seq_len);
                            scheduler.finishTurn(lease, .prefill);
                        }
                    }
                    return .{ .greedy_token = output.greedy_token.? };
                }
                if (output.last_logits) |logits| prefill_last_logits = logits;
                if (self.scheduler) |scheduler| {
                    if (self.scheduler_lease) |lease| {
                        scheduler.notePrefillProgress(lease, total_chunk_end, seq_len);
                        if (attempt.final) scheduler.finishTurn(lease, .prefill);
                    }
                }
            }
            return .{ .last_logits = prefill_last_logits };
        }

        if (decode_state.isPaged() and seq_len > 1) {
            const query_len = prompt_ids.len;
            var cursor = try decoder_prefill.ChunkCursor.selectNative(&self.cb, self.gpt_config, .{
                .query_tokens = query_len,
                .prefilled_tokens = prefilled_tokens,
                .prompt_tokens = seq_len,
                .greedy_output = use_prefill_greedy_token,
                .capture_hidden = capture_last_hidden,
                .execution_control = self.execution_control,
            }, .{
                .configured_plan = config.prefill_chunk_plan,
                .leased_plan = if (self.scheduler_lease) |lease| if (lease.prefill_chunk_plan.isAdmitted()) lease.prefill_chunk_plan else null else null,
                .configured_chunk_rows = config.prefill_chunk_size,
                .scheduler_chunk_rows = if (self.scheduler_lease) |lease| lease.prefill_chunk_size else 0,
                .selected_kv = config.kv_cache_mode == .select_v1,
                .checkpoint_resume = self.checkpoint_resume != null,
                .pure_greedy = isPureGreedyConfig(config) and config.grammar == null,
                .resident_greedy_allowed = request.allow_resident_greedy,
            });
            switch (cursor.plan_decision) {
                .none => {},
                .bypassed_prompt_cache => |plan| std.log.info(
                    "prefill_chunk_plan: status=bypassed reason=prompt_cache_hit fingerprint={x} cached_tokens={d}",
                    .{ plan.fingerprint, prefilled_tokens },
                ),
                .bypassed_geometry => |plan| std.log.info(
                    "prefill_chunk_plan: status=bypassed reason=prompt_token_mismatch fingerprint={x} plan_prompt_tokens={d} pipeline_prompt_tokens={d}",
                    .{ plan.fingerprint, plan.prompt_tokens, query_len },
                ),
                .execute => |plan| {
                    const tail = plan.tail();
                    std.log.info(
                        "prefill_chunk_plan: status=execute fingerprint={x} selection={s} fairness={s} prompt_tokens={d} chunks={d} max_chunk_rows={d} max_scratch_bytes={d} forced_drain_budget_bytes={d} tail_rows={d} tail_weight_route={s}",
                        .{ plan.fingerprint, @tagName(plan.selection), @tagName(plan.fairness), plan.prompt_tokens, plan.chunks.len, plan.max_chunk_rows, plan.max_scratch_bytes, plan.forced_drain_budget_bytes, tail.rows, @tagName(tail.weight_route_hint) },
                    );
                },
            }
            prompt_runtime.prepareChunkWindow(request, cursor.current_chunk_size);
            while (try cursor.next(nextChunkRows(&cursor, prepared, prefilled_tokens + cursor.processed, if (self.scheduler_lease) |lease| lease.prefill_chunk_size else cursor.current_chunk_size))) |attempt| {
                defer cursor.cancel(attempt) catch {};
                var direct_prefill_turn_acquired = false;
                defer if (direct_prefill_turn_acquired) {
                    self.scheduler.?.finishTurn(self.scheduler_lease.?, .prefill);
                };
                const planned_chunk = attempt.chunk;
                const total_chunk_end = attempt.total_end;
                const route = prompt_plan.bindChunk(request, &cursor, attempt, prompt_ids, self.execution_lock, select_v1_gpu_oracle, &exact_prefill_calls);
                // A planned chunk runs in this request's turn, as its planned
                // decode steps do, rather than in the scheduler's batch.
                const planned_prefill = self.plannedPrefillServes(decode_state, route.request, plannedRoundsRequested(config));
                // Assembled media rows have no eager chunk route here, and a
                // chunk plan that splits a visible span cannot serve them.
                if (prepared != null and (!planned_prefill or splitsVisibleSpan(prepared, prefilled_tokens + attempt.start, attempt.total_end))) return error.UnsupportedPreparedRows;
                const chunk = route.request.token_ids;
                const known_tokens = if (route.request.kv_backing_tokens > total_chunk_end and self.cb.kind() == .metal) route.request.kv_backing_tokens else 0;
                if (known_tokens != 0) decoder_prefill.holdKnownSequenceTokens(decode_state.kv_storage, known_tokens);
                defer if (known_tokens != 0) decoder_prefill.holdKnownSequenceTokens(decode_state.kv_storage, 0);
                debugGenerationStage(
                    "executePrefill chunk start processed={d} chunk_len={d} total_chunk_end={d} current_chunk_size={d} output={s} weight_route_hint={s} planned={}",
                    .{ attempt.start, chunk.len, total_chunk_end, cursor.current_chunk_size, @tagName(attempt.output_intent), @tagName(planned_chunk.weight_route_hint), planned_prefill },
                );
                if (self.scheduler) |scheduler| {
                    if (self.scheduler_lease) |lease| {
                        if (self.io) |io| {
                            if (route.scheduler_eligible and !planned_prefill) {
                                prefill_last_logits = self.runScheduledPrefillBatch(scheduler, lease, io, decode_state, chunk, total_chunk_end, total_chunk_end == seq_len, allow_shared_kv_prefill) catch |err| {
                                    if (try cursor.retryMemoryBudgetExceeded(attempt, err)) continue;
                                    return err;
                                };
                                try prompt_runtime.finishChunkState(config.kv_cache_mode == .select_v1, select_v1_gpu_oracle);
                                try cursor.commit(attempt);
                                scheduler.notePrefillProgress(lease, prefilled_tokens + cursor.processed, seq_len);
                                continue;
                            }
                        }
                    }
                }

                if (self.scheduler) |scheduler| {
                    if (self.scheduler_lease) |lease| {
                        if (self.io) |io| {
                            try scheduler.awaitTurnControlled(lease, .prefill, io, self.execution_control);
                            direct_prefill_turn_acquired = true;
                        }
                    }
                }
                const outcome: decoder_prefill.ChunkOutcome = if (planned_prefill)
                    .{ .complete = try self.plannedPrefillChunk(route.request, decode_state, route.execution_mutex, prepared) }
                else blk: {
                    var numerical = self.prefillRuntime(decode_state, route.execution_mutex);
                    break :blk try numerical.runChunk(route.request);
                };
                switch (outcome) {
                    .retry_chunk_size => |smaller| {
                        try cursor.retry(attempt, smaller);
                        continue;
                    },
                    .complete => |output| {
                        if (output.last_logits) |values| prefill_last_logits = values;
                        if (output.greedy_token) |token| prefill_greedy_token = token;
                        if (output.last_hidden) |hidden| {
                            prefill_last_hidden = hidden;
                            prefill_last_hidden_rows = output.last_hidden_rows;
                        }
                    },
                }
                try cursor.commit(attempt);
                if (self.scheduler) |scheduler| {
                    if (self.scheduler_lease) |lease| {
                        scheduler.notePrefillProgress(lease, prefilled_tokens + cursor.processed, seq_len);
                        scheduler.finishTurn(lease, .prefill);
                        // The scoped defer is the error/continue safety net.
                        // Once the successful path releases the turn, disarm
                        // it so every chunk performs exactly one coordinator
                        // lock/unlock pair for completion.
                        direct_prefill_turn_acquired = false;
                    }
                }
            }
            try cursor.finish();
        } else {
            if (prefilled_tokens != 0) return error.UnsupportedShape;
            const scheduled = scheduled: {
                const scheduler = self.scheduler orelse break :scheduled false;
                const lease = self.scheduler_lease orelse break :scheduled false;
                const io = self.io orelse break :scheduled false;
                prefill_last_logits = try self.runScheduledPrefillBatch(scheduler, lease, io, decode_state, prompt_ids, seq_len, true, allow_shared_kv_prefill);
                scheduler.notePrefillProgress(lease, seq_len, seq_len);
                break :scheduled true;
            };
            if (!scheduled) {
                var eager_prefill = self.prefillRuntime(decode_state, null);
                try eager_prefill.prepareWholePrompt(seq_len);
                if (self.scheduler) |scheduler| if (self.scheduler_lease) |lease| {
                    scheduler.notePrefillProgress(lease, seq_len, seq_len);
                    scheduler.finishTurn(lease, .prefill);
                };
            }
        }

        debugGenerationStage(
            "executePrefill exit cached_logits={} greedy_token={}",
            .{ prefill_last_logits != null, prefill_greedy_token != null },
        );
        return .{
            .last_logits = prefill_last_logits,
            .greedy_token = prefill_greedy_token,
            .last_hidden = prefill_last_hidden,
            .last_hidden_rows = prefill_last_hidden_rows,
        };
    }

    fn prefillNeedsHostLogits(self: *NativeGenerationPipeline, config: GenerationConfig) bool {
        return self.prefill_logits_out != null or self.checkpoint_prepare != null or config.token_observer != null or
            config.qwen3vl_parity_json_path != null or config.qwen3vl_parity_logits_path != null or
            firstTokenTopKTraceCount() > 0 or platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_PROBE") or
            platform.env.getenv("ANTFLY_METAL_DUMP_GENERATE_LOGITS_F32") != null or
            @import("../backends/decoder_tail_runtime.zig").repackQualityRawLogitsEnabled();
    }

    fn promptRequest(self: *NativeGenerationPipeline, config: GenerationConfig, seq_len: usize, query_tokens: usize, prefilled_tokens: usize, allow_resident_greedy_token: bool, capture_last_hidden: bool) decoder_prefill.PromptRequest {
        return .{
            .route = decoderRouteRequest(config),
            .prompt_tokens = seq_len,
            .query_tokens = query_tokens,
            .prefilled_tokens = prefilled_tokens,
            .allow_resident_greedy = allow_resident_greedy_token and !self.prefillNeedsHostLogits(config),
            .capture_hidden = capture_last_hidden,
            .selected_kv = config.kv_cache_mode == .select_v1,
            .checkpoint = self.checkpoint_prepare != null or self.checkpoint_resume != null,
            .has_draft = self.draft_cb != null,
            .has_prompt_cache = self.prompt_cache != null,
            .scheduler_peers = if (self.scheduler) |scheduler| scheduler.shouldCoordinateCurrentRequests() else false,
            .execution_serialized = self.execution_lock != null,
            .configured_chunk_rows = config.prefill_chunk_size,
            .scheduler_chunk_rows = if (self.scheduler_lease) |lease| lease.prefill_chunk_size else 0,
            .speculative_k = config.speculative_k,
            .sampled_ring_qualified = exact_hybrid_sampled_ring_qualification_override,
            .output_tokens = @intCast(@max(config.max_tokens, 0)),
        };
    }

    fn beginPreparedPrefillTurn(self: *NativeGenerationPipeline, seq_len: usize) !bool {
        const scheduler = self.scheduler orelse return false;
        const lease = self.scheduler_lease orelse return false;
        scheduler.notePrefillProgress(lease, 0, seq_len);
        const io = self.io orelse return false;
        try scheduler.awaitTurnControlled(lease, .prefill, io, self.execution_control);
        return true;
    }

    fn executePreparedMultimodalPrefill(
        self: *NativeGenerationPipeline,
        prepared: *media_prompt.PreparedPrompt,
        seq_len: usize,
        decode_state: *NativeDecodeState,
        capture_last_hidden: bool,
        config: GenerationConfig,
        allow_resident_greedy_token: bool,
    ) !PrefillOutput {
        if (self.plannedMediaPrefillServes(prepared, seq_len, decode_state, capture_last_hidden, config)) {
            const assembled = prepared.input_embeddings orelse return error.InvalidPreparedPrompt;
            prepared.input_embeddings = null;
            const resident = try self.cb.ensureDeviceResidentOwned(assembled);
            prepared.input_embeddings = resident;
            debugGenerationStage("prepared media prefill planned rows={d} spans={d}", .{ seq_len, if (prepared.visible_spans) |spans| spans.len else 0 });
            return self.executePrefill(prepared.token_ids[0..seq_len], seq_len, 0, decode_state, config, allow_resident_greedy_token, capture_last_hidden, .{
                .embeddings = resident,
                .ple_ids = (prepared.ple_token_ids orelse prepared.token_ids)[0..seq_len],
                .visible_spans = prepared.visible_spans,
            });
        }
        var numerical = self.prefillRuntime(decode_state, directPrefillExecutionMutex(true, false, false, self.execution_lock));
        const plan = try numerical.planEmbeddingPrompt(.{
            .route = decoderRouteRequest(config),
            .query_tokens = seq_len,
            .configured_chunk_rows = config.prefill_chunk_size,
            .scheduler_chunk_rows = if (self.scheduler_lease) |lease| lease.prefill_chunk_size else 0,
            .speculative_k = config.speculative_k,
            .sampled_ring_qualified = exact_hybrid_sampled_ring_qualification_override,
            .capture_hidden = capture_last_hidden,
            .has_draft = self.draft_cb != null,
            .needs_host_logits = self.prefillNeedsHostLogits(config),
        }, prepared.attn_or_mask);
        try numerical.resetRecurrentPrompt();
        const direct_prefill_turn_acquired = try self.beginPreparedPrefillTurn(seq_len);
        defer if (direct_prefill_turn_acquired) self.scheduler.?.finishTurn(self.scheduler_lease.?, .prefill);
        const logits = try numerical.runEmbeddingsOwned(.{
            .owner = &prepared.input_embeddings,
            .token_ids = prepared.ple_token_ids orelse prepared.token_ids,
            .sequence_length = seq_len,
            .plan = plan,
            .attention_mask = prepared.attn_or_mask,
            .frame_visibility_on_sliding_layers = prepared.frame_visibility_on_sliding_layers,
            .visible_spans = prepared.visible_spans,
        });
        errdefer if (logits.last_logits) |values| self.allocator.free(values);
        errdefer if (logits.last_hidden) |hidden| self.cb.free(hidden);
        if (self.scheduler) |scheduler| {
            if (self.scheduler_lease) |lease| scheduler.notePrefillProgress(lease, seq_len, seq_len);
        }
        return logits;
    }

    /// Runs prepared prompt rows through the layer stack and returns the
    /// last-row logits. Takes ownership of `input_embeddings`: the framed
    /// Metal route borrows the rows (it copies them into its own hidden
    /// buffer) and they are released here, while the generic forward
    /// consumes them, freeing them on success and on error, so ownership
    /// moves to it before that call. Only the last row feeds sampling:
    /// projecting every prompt row through the vocabulary and softcapping it
    /// on the host cost more than the layer stack for a media prompt.
    fn forwardPreparedEmbeddingsLastLogits(
        self: *NativeGenerationPipeline,
        input_embeddings: ops.CT,
        ple_token_ids: []const i64,
        seq_len: usize,
        decode_context: *const gpt_arch.DecodeContext,
        capture_last_hidden: bool,
    ) !PrefillOutput {
        var numerical = decoder_prefill.Forward{ .forward = self.physicalDecoder() };
        return numerical.forwardPreparedEmbeddingsOutput(input_embeddings, ple_token_ids, seq_len, decode_context, if (capture_last_hidden) .last_logits_and_hidden else .last_logits);
    }

    // Uniform-length pages only; the caller reserves the complete group peak.
    pub const default_prepared_qwen_prefill_items = decoder_routes.default_positioned_prefill_items;
    pub const max_prepared_qwen_prefill_items = decoder_routes.max_positioned_prefill_items;
    pub const max_prepared_qwen_prefill_rows = decoder_routes.max_positioned_prefill_rows;
    pub const packedQwenPrefillItemLimit = decoder_routes.positionedPrefillItemLimit;
    pub const preparedQwenPrefillBatchLimit = decoder_routes.positionedPrefillBatchLimit;
    pub const preparedQwenPrefillBatchLimitForBackend = decoder_routes.positionedPrefillBatchLimitForBackend;
    const preparedQwenPrefillGeometryLimit = decoder_routes.positionedPrefillGeometryLimit;

    pub const PreparedQwenPrefillItem = struct {
        pipeline: *NativeGenerationPipeline,
        prepared: *qwen3vl_projector.PreparedPrompt,
        state: *NativeDecodeState,
        seq_len: usize,
    };

    /// Group-owned CPU logits, their independent result copies, positions and
    /// bounded context metadata stay admitted until the batch forward returns.
    pub const preparedQwenPrefillHostScratch = decoder_routes.positionedPrefillHostScratch;
    pub const preparedQwenPrefillHostScratchForBackend = decoder_routes.positionedPrefillHostScratchForBackend;
    const preparedQwenPrefillHostScratchCapacity = decoder_routes.positionedPrefillHostScratchCapacity;

    /// The caller owns the shared provider step, independent page state, a
    /// complete group device envelope and the group's CPU scratch permit.
    /// No combined device tensor escapes; returned host rows are independent.
    fn positionedBatchItem(self: *NativeGenerationPipeline, prepared: *qwen3vl_projector.PreparedPrompt, state: *NativeDecodeState, seq: usize) decoder_prefill.PositionedEmbeddingBatchItem {
        return .{ .diagnostics_binding = if (self.session) |session| session.invocation_diagnostics else null, .request_id = if (self.scheduler_lease) |lease| lease.request_id else null, .allocator = self.allocator, .backend = &self.cb, .model = &self.gpt_config, .state = state, .embeddings_owner = &prepared.input_embeddings, .geometry_tokens = prepared.plan.tokenCount(), .position_ids = prepared.plan.mrope_positions, .deepstack_layer_count = prepared.deepstack_layer_count, .sequence_length = seq };
    }

    pub fn forwardPreparedQwenPrefillBatch(items: []const PreparedQwenPrefillItem) ![][]f32 {
        if (items.len > max_prepared_qwen_prefill_items) return error.InvalidBatchDecodeState;
        var requests: [max_prepared_qwen_prefill_items]decoder_prefill.PositionedEmbeddingBatchItem = undefined;
        for (items, requests[0..items.len]) |item, *request| request.* = item.pipeline.positionedBatchItem(item.prepared, item.state, item.seq_len);
        return decoder_prefill.forwardPositionedEmbeddingBatch(requests[0..items.len]);
    }

    fn executePreparedQwen3VlPrefill(
        self: *NativeGenerationPipeline,
        prepared: *qwen3vl_projector.PreparedPrompt,
        seq_len: usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        allow_resident_greedy: bool,
    ) !PrefillOutput {
        if (prepared.plan.tokenCount() != seq_len or !decode_state.isPaged()) return error.InvalidPreparedPrompt;
        if (self.plannedQwen3VlPrefillServes(prepared, seq_len, decode_state, config)) {
            const assembled = prepared.input_embeddings orelse return error.InvalidPreparedPrompt;
            prepared.input_embeddings = null;
            const resident = try self.cb.ensureDeviceResidentOwned(assembled);
            prepared.input_embeddings = resident;
            debugGenerationStage("prepared qwen3vl prefill planned rows={d} deepstack_layers={d}", .{ seq_len, prepared.deepstack_layer_count });
            return self.executePrefill(prepared.token_ids[0..seq_len], seq_len, 0, decode_state, config, allow_resident_greedy, false, .{
                .embeddings = resident,
                .ple_ids = prepared.token_ids[0..seq_len],
                .mrope_positions = prepared.plan.mrope_positions,
                .visual_mask = prepared.plan.visual_token_mask,
                .deepstack = if (prepared.deepstack_layer_count != 0) prepared.deepstack_embeddings else null,
                .deepstack_layer_count = prepared.deepstack_layer_count,
            });
        }
        const route = try decoder_prefill.PositionedRoute.select(
            self.prepared_qwen_prefill_chunk_rows,
            self.qwen_prefill_batch != null,
            prepared.deepstack_layer_count,
        );
        var numerical = self.prefillRuntime(decode_state, directPrefillExecutionMutex(true, false, false, self.execution_lock));
        try numerical.resetRecurrentPrompt();
        if (route == .scheduled) {
            const hook = self.qwen_prefill_batch.?;
            var publication = StepPublication{ .scheduler = self.scheduler orelse return error.InvalidBatchDecodeState, .lease = self.scheduler_lease orelse return error.InvalidBatchDecodeState, .vocab_size = self.gpt_config.vocab_size };
            const wants_greedy = numerical.positionedWantsGreedy(decoderRouteRequest(config), allow_resident_greedy, self.prefillNeedsHostLogits(config));
            var request = try self.positionedRequest(prepared, decode_state, seq_len, wants_greedy, publication.interface());
            defer self.mergeStepExecutor(&request.executor);
            return hook.run_fn(hook.ptr, &request);
        }
        const direct_prefill_turn_acquired = try self.beginPreparedPrefillTurn(seq_len);
        defer if (direct_prefill_turn_acquired) self.scheduler.?.finishTurn(self.scheduler_lease.?, .prefill);
        const work_trace = enableGenerationStageDebug();
        var work_complete = true;
        if (work_trace) {
            std.debug.print("native_work_prefill_dispatch: pipeline={d} route=prepared_qwen source_tokens={d} cached_prefix=0 query_tokens={d}\n", .{ @intFromPtr(self), seq_len, prepared.token_ids.len });
            debugNativeWorkIds(@intFromPtr(self), "dispatch_query", prepared.token_ids);
        }
        defer if (work_trace) {
            std.debug.print("native_work_prefill_result: pipeline={d} route=prepared_qwen completed={} query_tokens={d}\n", .{ @intFromPtr(self), work_complete, prepared.token_ids.len });
        };
        errdefer work_complete = false;
        // A Metal Qwen 3.5 prompt admitted at a smaller prefill chunk runs in
        // chunks of that many rows (a full-size LightOnOCR-3 page).
        const positioned_chunk_rows: usize = if (self.cb.kind() == .metal and self.gpt_config.isQwen35() and prepared.deepstack_layer_count == 0 and
            config.prefill_chunk_size != 0 and config.prefill_chunk_size < seq_len) config.prefill_chunk_size else 0;
        const output = try numerical.runEmbeddingsOwned(.{
            .owner = &prepared.input_embeddings,
            .token_ids = prepared.token_ids,
            .sequence_length = seq_len,
            .plan = .{ .chunk_rows = positioned_chunk_rows, .output_intent = .last_logits, .reserve_whole_prompt = true },
            .ensure_device_resident = false,
            .route = .ordinary_last_row,
            .positions = prepared.plan.mrope_positions,
            .visual_mask = prepared.plan.visual_token_mask,
            .deepstack_embeddings = prepared.deepstack_embeddings,
            .deepstack_layer_count = prepared.deepstack_layer_count,
        });
        if (self.scheduler) |scheduler| {
            if (self.scheduler_lease) |lease| scheduler.notePrefillProgress(lease, seq_len, seq_len);
        }
        return output;
    }

    const DecodeResult = struct {
        tokens_generated: usize,
        finish_reason: []const u8,
    };

    const DeviceDecodeOutcome = decoder_forward.DeviceTokenOutcome;

    fn noteDecodeProgressNoMicrobatch(self: *NativeGenerationPipeline, tokens_generated: usize) void {
        if (self.failure_trace) |trace| trace.decoded_tokens = tokens_generated;
        if (self.scheduler) |scheduler| {
            if (self.scheduler_lease) |lease| {
                scheduler.noteDecodeProgress(lease, tokens_generated);
                scheduler.finishTurn(lease, .decode);
            }
        }
    }

    fn resolveFinalChannelEndTokenId(self: *NativeGenerationPipeline) !?i32 {
        if (!self.gpt_config.usesGemma4Channels()) return null;
        return resolveTokenId(self.tokenizer, self.allocator, "<channel|>");
    }

    fn resolveFinalChannelHeaderTokenIds(
        self: *NativeGenerationPipeline,
        final_channel_end_token_id: i32,
    ) !?[]i32 {
        const ids = try self.tokenizer.encode(
            self.allocator,
            "<|channel>final\n<channel|>",
        );
        errdefer self.allocator.free(ids);
        if (ids.len == 0 or ids[ids.len - 1] != final_channel_end_token_id) {
            self.allocator.free(ids);
            return null;
        }
        return ids;
    }

    fn resolveChannelStartTokenId(self: *NativeGenerationPipeline) !?i32 {
        return resolveTokenId(self.tokenizer, self.allocator, "<|channel>");
    }

    fn resolveTurnEndTokenId(self: *NativeGenerationPipeline) !?i32 {
        if (!self.gpt_config.usesGemma4Channels()) return null;
        return resolveTokenId(self.tokenizer, self.allocator, "<turn|>");
    }

    fn emitDecodedDelta(
        self: *NativeGenerationPipeline,
        generated_token_ids: []const i64,
        state: *StreamingTextState,
        on_token_fn: TokenCallback,
        on_token_ctx: *anyopaque,
    ) !bool {
        if (self.continue_fn) |should_continue| {
            const continue_ctx = self.continue_ctx orelse return error.InvalidCallbackContext;
            if (!should_continue(continue_ctx)) return false;
        }
        return emitDecodedDeltaForTokenizer(
            self.tokenizer,
            self.allocator,
            generated_token_ids,
            state,
            on_token_fn,
            on_token_ctx,
        );
    }

    fn tryReturnPrefillFirstToken(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: *usize,
        config: GenerationConfig,
        prefill_last_logits: *?[]f32,
        prefill_greedy_token: *?usize,
        penalty_state: *SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
        max_tokens: usize,
        prompt_token_count: usize,
        on_token_fn: ?TokenCallback,
        on_token_ctx: ?*anyopaque,
        emitted_text: ?*StreamingTextState,
        work_trace: bool,
    ) !?DecodeResult {
        _ = max_tokens;
        if (!shouldUsePrefillFirstTokenPath(
            self.cb.kind(),
            isPureGreedyConfig(config) and config.grammar == null,
            false,
            enableCudaPrefillFirstToken(),
        )) {
            return null;
        }

        const has_grammar = json_grammar.* != null or gbnf_grammar != null;
        const outcome: SampleOutcome = blk: {
            if (!has_grammar) {
                if (prefill_greedy_token.*) |token| {
                    prefill_greedy_token.* = null;
                    break :blk .{ .token = token, .grammar_complete = false };
                }
            }
            if (prefill_last_logits.*) |cached_logits| {
                try self.debugFirstTokenTopLogits("first_token_top_logits_raw", cached_logits);
                const suppress_token_ids = self.gpt_config.suppressTokenIds();
                if (suppress_token_ids.len > 0 and firstTokenTopKTraceCount() > 0) {
                    const masked_logits = try self.allocator.dupe(f32, cached_logits);
                    defer self.allocator.free(masked_logits);
                    applySuppressTokenMask(masked_logits, suppress_token_ids);
                    try self.debugFirstTokenTopLogits("first_token_top_logits_post_suppress", masked_logits);
                }
                break :blk try self.sampleNextToken(
                    cached_logits,
                    config,
                    penalty_state,
                    token_table,
                    json_grammar,
                    gbnf_grammar,
                );
            }
            return null;
        };

        const next_token = outcome.token;
        if (self.shouldStopOnEos(config, next_token, work_trace)) {
            self.finishPrefillFirstTokenSchedulerTurn(0);
            return .{ .tokens_generated = 0, .finish_reason = "stop" };
        }

        token_ids[seq_len.*] = @intCast(next_token);
        seq_len.* += 1;
        try penalty_state.noteToken(self.allocator, @intCast(next_token));

        var finish_reason: []const u8 = "length";
        if (on_token_fn != null and on_token_ctx != null and emitted_text != null) {
            const keep_streaming = try self.emitDecodedDelta(
                token_ids[prompt_token_count..seq_len.*],
                emitted_text.?,
                on_token_fn.?,
                on_token_ctx.?,
            );
            if (!keep_streaming) finish_reason = "stop";
        }
        if (outcome.grammar_complete) finish_reason = "stop";

        self.finishPrefillFirstTokenSchedulerTurn(1);
        return .{ .tokens_generated = 1, .finish_reason = finish_reason };
    }

    fn finishPrefillFirstTokenSchedulerTurn(self: *NativeGenerationPipeline, tokens_generated: usize) void {
        if (self.scheduler) |scheduler| {
            if (self.scheduler_lease) |lease| {
                scheduler.noteDecodeProgress(lease, tokens_generated);
                scheduler.finishTurn(lease, .decode);
            }
        }
    }

    const FirstTokenTopLogit = struct {
        id: usize,
        logit: f32,
    };

    fn debugFirstTokenTopLogits(self: *NativeGenerationPipeline, label: []const u8, logits: []const f32) !void {
        const requested = firstTokenTopKTraceCount();
        if (requested == 0) return;
        const count = @min(requested, logits.len);
        var entries = try self.allocator.alloc(FirstTokenTopLogit, logits.len);
        defer self.allocator.free(entries);
        for (logits, 0..) |logit, idx| entries[idx] = .{ .id = idx, .logit = logit };
        std.mem.sort(FirstTokenTopLogit, entries, {}, struct {
            fn lessThan(_: void, lhs: FirstTokenTopLogit, rhs: FirstTokenTopLogit) bool {
                return lhs.logit > rhs.logit;
            }
        }.lessThan);

        std.debug.print("{s}:\n", .{label});
        for (entries[0..count], 0..) |entry, rank| {
            const token_id: i32 = @intCast(entry.id);
            const decoded = self.tokenizer.decode(self.allocator, &.{token_id}) catch |err| {
                std.debug.print("  rank={d} id={d} logit={d:.6} text=<decode_error:{s}>\n", .{
                    rank + 1,
                    entry.id,
                    entry.logit,
                    @errorName(err),
                });
                continue;
            };
            defer self.allocator.free(decoded);
            std.debug.print("  rank={d} id={d} logit={d:.6} text={s}\n", .{ rank + 1, entry.id, entry.logit, decoded });
        }
    }

    fn promptLookupFallback(self: *const NativeGenerationPipeline, config: GenerationConfig, state: *const NativeDecodeState, max_seq: usize, media: bool, checkpoint: bool) ?[]const u8 {
        if (promptLookupConfigFallback(self.cb.kind(), self.gpt_config, config, media)) |reason| return reason;
        if (decoder_routes.promptLookupVerification(self.cb.kind(), self.gpt_config) == .decode_rows) {
            if (self.kv_dtype != .f16) return "unsupported_cache";
            if (self.cb.kind() == .cuda and (self.cb.vtable.readTokenIds == null))
                return "target_verification_unavailable";
        }
        // Preserve the ordinary request's numerical route even on a miss.
        // CUDA graph replay can choose a different greedy token than eager
        // execution, and the graph cannot verify multiple pending rows.
        if (state.cuda_request_replay_capacity != null or
            (self.cb.kind() == .cuda and gpt_arch.cudaDecodeGraphReplayPrefersGraph(&self.cb))) return "cuda_graph_replay";
        if (self.graph_cache != null or self.compiled_partition_backend != null) return "compiled_execution";
        if (self.execution_lock != null or self.cb.execution_owner != 0 or state.kv_lock != null) return "shared_execution";
        if (state.force_full_recompute or platform.env.getenvBool("ANTFLY_DISABLE_PAGED_KV")) return "paged_kv_disabled";
        if (checkpoint or config.cache_compaction_ratio != null or config.kv_cache_mode != .exact_hybrid or
            self.prompt_cache != null or config.prompt_cache_enabled or !state.isPaged() or state.kv_compacted) return "unsupported_cache";
        if (state.kvSlidingWindowTokens()) |window| if (max_seq > window) return "sliding_window_trim";
        return null;
    }

    const VerifiedSuffix = struct {
        end: usize = 0,
        matched_end: usize = 0,
        eos: bool = false,
        bonus: bool = false,
    };

    // CUDA can partition split attention by physical KV capacity. Rollback
    // restores the logical length but leaves that allocation enlarged. Keep
    // all draft rows on the page containing the first new token so a rejected
    // suffix cannot grow the allocation ahead of the ordinary decode path.
    fn lookupPageLimit(start: usize, page: usize, requested: usize) !usize {
        if (page == 0) return error.InvalidPagedKvState;
        return @min(requested, page - start % page);
    }

    test "prompt lookup CUDA decode rows cannot grow KV past the first new token's page" {
        try std.testing.expectEqual(@as(usize, 1), try lookupPageLimit(63, 16, 8));
        try std.testing.expectEqual(@as(usize, 8), try lookupPageLimit(64, 16, 8));
        try std.testing.expectEqual(@as(usize, 3), try lookupPageLimit(125, 16, 4));
        try std.testing.expectEqual(@as(usize, 2), try lookupPageLimit(125, 16, 2));
        try std.testing.expectError(error.InvalidPagedKvState, lookupPageLimit(64, 0, 8));
    }

    fn lookupRound(self: *NativeGenerationPipeline, index: *lookup.Index, probe: *lookup.Probe, stats: *SpeculativeDecodeStats, tokens: []i64, start: usize, state: *NativeDecodeState, config: GenerationConfig, remaining: usize) !VerifiedSuffix {
        const automatic = config.speculation_policy == .auto;
        // tokens.len is the request's admitted context extent. The final
        // matched input may occupy its last row, in which case there is no bonus.
        const requested = @min(config.speculative_k, remaining, tokens.len - start, decoder_routes.promptLookupLimit(self.cb.kind()));
        const limit = if (self.cb.kind() == .cuda and decoder_routes.promptLookupVerification(.cuda, self.gpt_config) == .decode_rows)
            try lookupPageLimit(start, state.kvPageSizeTokens() orelse return error.InvalidPagedKvState, requested)
        else
            requested;
        const before = platform.time.monotonicNs();
        const proposal = index.propose(tokens[0..start], limit, if (automatic) 2 else 1);
        stats.lookup_attempts += 1;
        stats.lookup_ns +|= platform.time.monotonicNs() -| before;
        if (proposal.len == 0) {
            probe.misses += 1;
            if (automatic and probe.misses >= 16) {
                stats.fallback_reason = "no_recent_matches";
                stats.speculation_policy_decision = .disabled_zero_match;
                stats.adaptive_fallbacks += 1;
            }
            return .{};
        }
        probe.misses = 0;
        stats.lookup_hits += 1;
        stats.drafted_tokens += proposal.len;
        const started = platform.time.monotonicNs();
        var decoder = self.physicalDecoder();
        if (state.total_tokens != start or state.kvView() == null) return error.InvalidSpeculativeState;
        errdefer decoder.abortSuffix(state, start) catch platform.inference_process_supervisor.restartWorker();
        @memcpy(tokens[start..][0..proposal.len], proposal);
        // A sequence on planned steps verifies its drafts as one planned
        // forward of one-row steps (`planned_speculation.verifyHostDrafts`):
        // each row's logits are the planned step's.
        const verification: decoder_forward.Runtime.Verification = if (self.lookupVerifiesPlanned(state)) planned: {
            try decoder.appendGenerated(state, proposal.len);
            // A recurrent model's state cannot step back over a rejected
            // draft: its drafts run as the planned steps greedy decoding
            // takes, one row at a time, up to the first the target rejects.
            if (self.gpt_config.family == .qwen3_5) break :planned .{ .choices = try self.lookupStepsPlanned(tokens, start, proposal, state, config, remaining) };
            const plain = try self.plainKvState(state, start);
            plain.drain(&self.cb);
            const values = try planned_speculation.verifyHostDrafts(plain.plan, self.allocator, &self.gpt_config, &plain.cache, tokens[start - 1 .. start + proposal.len], start - 1, plain_kv_assumed_retries);
            break :planned .{ .logits = .{ .allocator = self.allocator, .values = values, .query_rows = proposal.len + 1, .vocabulary_size = self.gpt_config.vocab_size } };
        } else try decoder.verifyTarget(tokens, start + proposal.len, proposal.len, state, true);
        stats.rounds += 1;
        var penalties = SamplingPenaltyState.init(false);
        const bonus = shouldAcceptSpeculativeBonus(true, proposal.len, remaining);
        const result = switch (verification) {
            .choices => |choices| blk: {
                defer self.allocator.free(choices);
                stats.device_verification_passes += 1;
                break :blk try self.acceptVerifiedDraftTokenChoicesGreedy(tokens, start, proposal, choices, &penalties, bonus, config);
            },
            .logits => |rows| blk: {
                var logits = rows;
                defer logits.deinit();
                var grammar: ?grammar_mod.JsonGrammar = null;
                break :blk try self.acceptVerifiedDraftTokens(tokens, start, proposal, logits.values, logits.query_rows, config, &penalties, null, &grammar, null, bonus, null);
            },
        };
        if (self.execution_control) |control| try control.check();
        try decoder.truncateTo(state, start + result.matched_drafts);
        stats.verification_ns +|= platform.time.monotonicNs() -| started;
        if (automatic and probe.slow(stats.rounds, stats.verification_ns +| stats.lookup_ns, stats.accepted_tokens + result.accepted)) {
            stats.fallback_reason = "verification_cost";
            stats.speculation_policy_decision = .disabled_slow;
            stats.adaptive_fallbacks += 1;
        }
        return .{ .end = start + result.accepted, .matched_end = start + result.matched_drafts, .eos = result.hit_eos, .bonus = result.had_bonus };
    }

    /// Whether a prompt-lookup round verifies through planned steps: a
    /// native sequence whose ordinary steps are planned.
    fn lookupVerifiesPlanned(self: *const NativeGenerationPipeline, state: *const NativeDecodeState) bool {
        return self.cb.kind() == .native and self.plainKvEnabled() and !self.compiledWholeModel() and state.kv_manager != null and
            state.sequence_id != null and state.pool_id != null;
    }

    /// A recurrent model's lookup round on planned steps: the newest token
    /// and then each draft the target chose, one planned greedy step each,
    /// stopping at the first draft it rejects or at an end token. Every
    /// step's row is accepted, so the recurrent state never advances over a
    /// rejected draft. The bonus row runs only when it would be kept.
    /// Returns the choices (`proposal.len + 1`, unused entries zero).
    fn lookupStepsPlanned(self: *NativeGenerationPipeline, tokens: []const i64, start: usize, proposal: []const i64, state: *NativeDecodeState, config: GenerationConfig, remaining: usize) ![]u32 {
        const choices = try self.allocator.alloc(u32, proposal.len + 1);
        errdefer self.allocator.free(choices);
        @memset(choices, 0);
        const bonus = shouldAcceptSpeculativeBonus(true, proposal.len, remaining);
        for (0..proposal.len + 1) |row| {
            if (row == proposal.len and !bonus) break;
            const choice: u32 = switch (try self.plainKvStep(self.allocator, tokens[0 .. start + row], state, true)) {
                .token => |token| token,
                .logits => |logits| picked: {
                    defer self.allocator.free(logits);
                    break :picked @intCast(activations.argmaxSuppressedInPlace(logits, self.gpt_config.suppressTokenIds()));
                },
            };
            choices[row] = choice;
            if (row == proposal.len or choice != proposal[row] or self.shouldStopOnEos(config, choice, false)) break;
        }
        return choices;
    }

    /// Standard autoregressive decode loop: generate one token at a time
    /// with grammar masking, sampling, and scheduler coordination.
    fn standardDecode(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: *usize,
        decode_state: *NativeDecodeState,
        storage_request: *const decoder_storage.SelectedRequest,
        lookup_stats: ?*SpeculativeDecodeStats,
        config: GenerationConfig,
        prefill_last_logits: *?[]f32,
        prefill_greedy_token: *?usize,
        penalty_state: *SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
        initial_tokens_generated: usize,
        max_tokens: usize,
        prompt_token_count: usize,
        on_token_fn: ?TokenCallback,
        on_token_ctx: ?*anyopaque,
        emitted_text: ?*StreamingTextState,
        work_trace: bool,
    ) !DecodeResult {
        const allocator = self.allocator;
        var decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);
        var tokens_generated = initial_tokens_generated;
        var finish_reason: []const u8 = "length";
        var device_token = self.deviceTokenOwner();
        defer device_token.clear();
        debugGenerationStage(
            "standardDecode enter seq_len={d} max_tokens={d} prefill_cached={}",
            .{ seq_len.*, max_tokens, prefill_last_logits.* != null },
        );
        // The plain KV decode replaces the device decode loops it is asked
        // to stand in for.
        // Its views stand for the sequence's paged KV, which a compiled
        // whole-model prefill does not fill (that runtime keeps its own).
        // Planned steps can leave a successor in flight. A lookup round
        // must own the next write and any rollback of its pages exclusively.
        // A native prompt-lookup request takes planned steps between its
        // rounds, which verify through them too (`lookupVerifiesPlanned`).
        const plain_kv = (lookup_stats == null or self.lookupVerifiesPlanned(decode_state)) and self.plainKvEnabled() and !self.compiledWholeModel() and decode_state.kv_manager != null and
            decode_state.sequence_id != null and decode_state.pool_id != null;
        if (plan_mod.stats_requested()) std.log.info("plain kv: decode {s} (serves={} enabled={} whole_model={} paged={} lock={} scheduler={} lease={} io={})", .{
            if (plain_kv) "planned" else "unplanned",                                                              self.plannedStepServes(),    self.plainKvEnabled(),  self.compiledWholeModel(),
            decode_state.kv_manager != null and decode_state.sequence_id != null and decode_state.pool_id != null, self.execution_lock != null, self.scheduler != null, self.scheduler_lease != null,
            self.io != null,
        });
        if (lookup_stats == null and !plain_kv and initial_tokens_generated == 0 and self.execution_lock == null) {
            if (try self.standardDecodeCudaPendingTokenReadback(
                token_ids,
                seq_len,
                decode_state,
                config,
                prefill_last_logits,
                prefill_greedy_token,
                penalty_state,
                token_table,
                json_grammar,
                gbnf_grammar,
                max_tokens,
                prompt_token_count,
                on_token_fn,
                on_token_ctx,
                emitted_text,
                work_trace,
            )) |pending_result| {
                return pending_result;
            }
        }

        const index = if (lookup_stats != null) try allocator.create(lookup.Index) else null;
        defer if (index) |owned| allocator.destroy(owned);
        if (index) |owned| owned.* = .{};
        var probe: lookup.Probe = .{};
        var verified: VerifiedSuffix = .{};
        // A callback or cancellation can stop publication inside a verified
        // prefix. Keep only the rows whose tokens were actually committed.
        defer if (lookup_stats != null and decode_state.total_tokens > seq_len.*) {
            self.physicalDecoder().abortSuffix(decode_state, seq_len.*) catch platform.inference_process_supervisor.restartWorker();
        };
        while (tokens_generated < max_tokens) {
            if (config.grounded_read and grounding_limit.exhausted(self.tokenizer, token_ids[0..seq_len.*], tokens_generated, 1, config.tiny_grounding_input)) break;
            if (self.failure_trace) |trace| trace.decoded_tokens = tokens_generated;
            // One direct-step sample includes a declined device fast path and
            // its fallback, excluding scheduler waits and scheduled dispatch.
            var direct_ns: u64 = 0;
            var direct_attempted = false;
            defer if (direct_attempted) @import("antfly_readers").pipeline_metrics.observe(.decode, direct_ns);
            if (self.execution_control) |control| try control.update(.executing, @intCast(tokens_generated), @intCast(max_tokens));
            if (lookup_stats) |stats| {
                if (self.continue_fn) |check| {
                    if (!check(self.continue_ctx orelse return error.InvalidCallbackContext)) {
                        finish_reason = "stop";
                        break;
                    }
                }
                if (tokens_generated > 0 and seq_len.* >= verified.end and !verified.eos and stats.fallback_reason == null and
                    (config.speculation_policy == .force or probe.ordinary_steps >= 2))
                {
                    verified = try self.lookupRound(index.?, &probe, stats, token_ids, seq_len.*, decode_state, config, max_tokens - tokens_generated);
                }
                if (verified.eos and seq_len.* == verified.end) {
                    finish_reason = "stop";
                    break;
                }
            }
            const publishing = seq_len.* < verified.end;
            // The first decode can include one-time device setup. Charging
            // it to the baseline can keep an expensive proposer active.
            const measure_ordinary = lookup_stats != null and config.speculation_policy == .auto and
                !publishing and tokens_generated > 1 and lookup_stats.?.fallback_reason == null;
            const step_start = if (measure_ordinary) platform.time.monotonicNs() else 0;
            if (tokens_generated > 0 and self.executor_sequence_control != null and
                self.gpt_config.hasQwen35VisionArchitectureContract() and (self.cb.kind() == .metal or self.cb.kind() == .cuda) and
                self.execution_lock != null and self.io != null and self.scheduler_lease != null and
                self.scheduler != null and self.scheduler.?.hasExecutor() and self.scheduler.?.usesStepEvents() and
                isPureGreedyConfig(config) and !penalty_state.enabled and
                token_table == null and json_grammar.* == null and gbnf_grammar == null and
                on_token_fn == null and on_token_ctx == null and
                self.executor_sequence_control.?.progress == null and
                (self.execution_control == null or self.execution_control.?.progress == null))
            {
                return self.runExecutorGreedyTail(token_ids, seq_len, decode_state, config, tokens_generated, max_tokens, work_trace);
            }
            var used_decode_microbatch = false;
            var direct_decode_turn_acquired = false;
            defer if (direct_decode_turn_acquired) {
                self.scheduler.?.finishTurn(self.scheduler_lease.?, .decode);
            };
            var next_device_token = self.deviceTokenOwner();
            defer next_device_token.clear();
            debugGenerationStage(
                "standardDecode iter={d} seq_len={d} device_token_handoff={}",
                .{ tokens_generated, seq_len.*, device_token.tensor != null },
            );
            if (!plain_kv and tokens_generated > 0 and self.pipelinedGreedyEligible(config, token_table, json_grammar, gbnf_grammar, decode_state)) {
                if (try self.runPipelinedGreedyTail(
                    token_ids,
                    seq_len,
                    decode_state,
                    config,
                    penalty_state,
                    max_tokens,
                    prompt_token_count,
                    on_token_fn,
                    on_token_ctx,
                    emitted_text,
                    &tokens_generated,
                    &finish_reason,
                    work_trace,
                )) {
                    break;
                }
            }
            const outcome: SampleOutcome = blk: {
                if (publishing) break :blk .{ .token = @intCast(token_ids[seq_len.*]), .grammar_complete = false };
                if (tokens_generated == 0) {
                    if (prefill_greedy_token.*) |token| {
                        prefill_greedy_token.* = null;
                        break :blk .{ .token = token, .grammar_complete = false };
                    }
                }

                const has_cached_prefill_logits = tokens_generated == 0 and prefill_last_logits.* != null;
                // Once a second request is admitted inside the validated C2
                // envelope, keep both requests on the scheduler path. A
                // compatibility-only check here races with the later
                // enqueue/turn acquisition: one request can commit to a
                // direct step while its peer observes the old decode position
                // and waits for work that will never be enqueued. The
                // scheduler still admits only full-geometry-compatible work,
                // and incompatible peers do not pay a coalescing delay.
                const route_decode_through_scheduler = self.execution_lock != null and self.scheduler_lease != null and
                    (self.cb.execution_owner != 0 or (if (self.scheduler) |scheduler| scheduler.shouldCoordinateCurrentRequests() else false));
                // A cooperative CUDA request uses the same canonical logits
                // path while alone and shared. Admission/retirement of a peer
                // must not switch its numerical policy mid-generation.
                // Native requests sharing the model with peers batch their
                // greedy steps into the scheduler's planned forward
                // (`plannedBatch`), as on Metal; alone they take planned
                // steps in their own turn.
                if (route_decode_through_scheduler and (self.cb.kind() == .metal or self.cb.kind() == .native) and
                    isPureGreedyConfig(config) and token_table == null and json_grammar.* == null and gbnf_grammar == null and
                    !has_cached_prefill_logits)
                {
                    if (self.cb.kind() == .native) if (self.plain_kv) |plain| plain.drain(&self.cb);
                    const scheduled = try self.runScheduledDecodeBatch(self.scheduler.?, self.scheduler_lease.?, self.io.?, decode_state, token_ids[seq_len.* - 1], seq_len.*, true);
                    break :blk .{ .token = scheduled.token orelse return error.InvalidBatchDecodeState, .grammar_complete = false };
                }
                const allow_direct_device_decode = !route_decode_through_scheduler and !plain_kv;
                if (!has_cached_prefill_logits and allow_direct_device_decode and self.compiled_media_prefix == null) {
                    const direct_token = direct_token_blk: {
                        // Above the batching rollout cap the scheduler emits
                        // singleton work, but direct device decode must still
                        // claim its fair turn before taking the shared model.
                        if (self.execution_lock != null) {
                            if (self.scheduler) |scheduler| {
                                if (self.scheduler_lease) |lease| {
                                    if (self.io) |io| {
                                        try scheduler.awaitTurnControlled(lease, .decode, io, self.execution_control);
                                        direct_decode_turn_acquired = true;
                                    }
                                }
                            }
                        }
                        var execution_scope = if (self.execution_lock) |mutex| try self.lockExecution(mutex) else null;
                        defer if (execution_scope) |*scope| scope.deinit();
                        const phase_timer = @import("antfly_readers").pipeline_metrics.start(.decode);
                        direct_attempted = true;
                        defer direct_ns +|= platform.time.monotonicNs() -| phase_timer.started_ns;
                        break :direct_token_blk try self.forwardGreedyDeviceDecodeToken(
                            token_ids,
                            seq_len.*,
                            tokens_generated,
                            decode_state,
                            config,
                            penalty_state,
                            token_table,
                            json_grammar,
                            gbnf_grammar,
                            device_token.tensor,
                        );
                    };
                    if (direct_token) |token| {
                        next_device_token.replace(token.token_tensor);
                        break :blk .{ .token = token.token, .grammar_complete = false };
                    }
                    const fallback_query_seq_len = if (decode_runtime.kvView() != null and
                        (tokens_generated > 0 or prefill_last_logits.* == null)) 1 else seq_len.*;
                    if (requiresCudaDecodeGraphBeforeEagerFallback(
                        self.cb.kind(),
                        gpt_arch.cudaDecodeGraphReplayRequired(),
                        isPureGreedyConfig(config),
                        fallback_query_seq_len,
                        self.graph_cache != null or self.compiled_partition_backend != null,
                        token_table != null or json_grammar.* != null or gbnf_grammar != null,
                    )) return error.CudaGraphReplayRequired;
                }

                var owns_last_logits = false;
                const last_logits: []const f32 = logits_blk: {
                    if (tokens_generated == 0) {
                        if (prefill_last_logits.*) |cached| {
                            debugGenerationStage(
                                "standardDecode iter={d} using cached prefill logits len={d}",
                                .{ tokens_generated, cached.len },
                            );
                            break :logits_blk cached;
                        }
                    }

                    if (self.usesPjrtSession()) {
                        owns_last_logits = true;
                        break :logits_blk try @import("../execution/media_prefix.zig").runStep(self.session.?, self.compiled_decoder, self.compiled_media_prefix, .decode, token_ids[0..seq_len.*], self.allocator, self.execution_control);
                    }

                    if (plain_kv and plainKvStepServes(decode_state, seq_len.*)) {
                        // A shared model's step runs in this request's turn.
                        if (self.execution_lock != null and !direct_decode_turn_acquired) {
                            try self.scheduler.?.awaitTurnControlled(self.scheduler_lease.?, .decode, self.io.?, self.execution_control);
                            direct_decode_turn_acquired = true;
                        }
                        const phase_timer = @import("antfly_readers").pipeline_metrics.start(.decode);
                        defer phase_timer.finish();
                        // A greedy step picks its token on the device and reads
                        // back one id rather than the vocabulary's logits.
                        const greedy = isPureGreedyConfig(config) and config.kv_cache_mode != .select_v1 and config.grammar == null and
                            token_table == null and json_grammar.* == null and gbnf_grammar == null and !topLogitsTraceRequested();
                        self.plain_kv_stop_length = seq_len.* + (max_tokens - tokens_generated);
                        switch (try self.plainKvStep(allocator, token_ids[0..seq_len.*], decode_state, greedy)) {
                            .token => |token| break :blk .{ .token = token, .grammar_complete = false },
                            .logits => |logits| {
                                owns_last_logits = true;
                                break :logits_blk logits;
                            },
                        }
                    }

                    // An eager step reads the sequence's own recurrent state.
                    if (self.plain_kv) |plain| plain.finishRecurrent(&self.cb);

                    if (self.scheduler) |scheduler| {
                        if (self.scheduler_lease) |lease| {
                            if (self.io) |io| {
                                if (self.graph_cache == null and decode_runtime.kvView() != null and (tokens_generated > 0 or prefill_last_logits.* == null)) {
                                    used_decode_microbatch = true;
                                    owns_last_logits = true;
                                    break :logits_blk (try self.runScheduledDecodeBatch(scheduler, lease, io, decode_state, token_ids[seq_len.* - 1], seq_len.*, false)).logits.?;
                                }
                                try scheduler.awaitTurnControlled(lease, .decode, io, self.execution_control);
                                direct_decode_turn_acquired = true;
                            }
                        }
                    }

                    const phase_timer = @import("antfly_readers").pipeline_metrics.start(.decode);
                    direct_attempted = true;
                    defer direct_ns +|= platform.time.monotonicNs() -| phase_timer.started_ns;
                    const pure_greedy = isPureGreedyConfig(config);
                    const selected_kv = config.kv_cache_mode == .select_v1;
                    const has_grammar = token_table != null or json_grammar.* != null or gbnf_grammar != null;
                    const sampled_compiled = !selected_kv and !pure_greedy;
                    var numerical = self.physicalDecoder();
                    switch (try numerical.eagerStep(decode_state, .{
                        .token_history = token_ids[0..seq_len.*],
                        .sequence_length = seq_len.*,
                        .generated_tokens = tokens_generated,
                        .has_prefill_logits = prefill_last_logits.* != null,
                        .compiled_sampling = if (sampled_compiled) .{
                            .temperature = config.temperature,
                            .top_p = config.top_p,
                            .top_k = config.top_k,
                            .min_p = config.min_p,
                            .repetition_penalty = config.repetition_penalty,
                            .frequency_penalty = config.frequency_penalty,
                            .presence_penalty = config.presence_penalty,
                        } else null,
                        .compiled_sampling_eligible = sampled_compiled and compiledSampleRequestEligible(config, has_grammar, self.gpt_config.suppressTokenIds().len != 0),
                        .compiled_greedy_eligible = !selected_kv and pure_greedy and !has_grammar and config.grammar == null,
                        .prefetch_drain_budget = prefetch_drain_budget_per_step,
                        .continuation = if (self.compiled_partition_backend == .metal and self.compiled_attachment_target == .whole_model)
                            decodeContinuation(&self.gpt_config, config, max_tokens - tokens_generated)
                        else
                            null,
                    })) {
                        .token => |token| break :blk .{ .token = token, .grammar_complete = false },
                        .logits => |logits| {
                            owns_last_logits = true;
                            break :logits_blk logits;
                        },
                    }
                };

                defer if (owns_last_logits) allocator.free(@constCast(last_logits));
                if (topLogitsTraceRequested()) traceTopLogits(tokens_generated, last_logits);
                debugGenerationStage(
                    "standardDecode iter={d} logits ready len={d} owns={}",
                    .{ tokens_generated, last_logits.len, owns_last_logits },
                );

                break :blk try self.sampleNextToken(
                    last_logits,
                    config,
                    penalty_state,
                    token_table,
                    json_grammar,
                    gbnf_grammar,
                );
            };
            if (measure_ordinary) {
                probe.ordinary_ns +|= platform.time.monotonicNs() -| step_start;
                probe.ordinary_steps += 1;
            }
            const next_token = outcome.token;
            debugGenerationStage(
                "standardDecode iter={d} sampled next_token={d} grammar_complete={}",
                .{ tokens_generated, next_token, outcome.grammar_complete },
            );

            // Check EOS
            if (self.shouldStopOnEos(config, next_token, work_trace)) {
                finish_reason = "stop";
                break;
            }

            const matched = seq_len.* < verified.matched_end;
            if ((!publishing or (!matched and decoder_routes.promptLookupVerification(self.cb.kind(), self.gpt_config) == .decode_rows)) and
                next_device_token.tensor == null and self.shouldSeedDeviceTokenHandoff(tokens_generated, decode_state, config, token_table, json_grammar, gbnf_grammar))
            {
                try next_device_token.seed(next_token);
                decoder_runtime_debug_stats.device_token_handoff_seeds += 1;
            }
            device_token.replace(next_device_token.take());

            // Matched KV was already written in the target pass. Corrections
            // and bonuses are pending inputs, exactly like a normal step.
            if (!matched) _ = try storage_request.commitGeneratedToken(&decode_runtime, .{
                .has_prefix_cache = self.prompt_cache != null,
                .execution = if (self.execution_lock) |mutex| self.executionAccess(mutex) else .{ .io = self.io, .control = self.execution_control },
                .cleanup_owner = self.execution_cleanup_owner,
                .backend = &self.cb,
            });
            token_ids[seq_len.*] = @intCast(next_token);
            seq_len.* += 1;
            tokens_generated += 1;
            if (publishing) {
                const stats = lookup_stats.?;
                stats.accepted_tokens += 1;
                if (matched) stats.matched_draft_tokens += 1 else if (verified.bonus) stats.bonus_tokens += 1 else stats.correction_tokens += 1;
            }
            try penalty_state.noteToken(allocator, @intCast(next_token));
            debugGenerationStage(
                "standardDecode iter={d} appended token new_seq_len={d}",
                .{ tokens_generated, seq_len.* },
            );
            if (on_token_fn != null and on_token_ctx != null and emitted_text != null) {
                const keep_streaming = try self.emitDecodedDelta(
                    token_ids[prompt_token_count..seq_len.*],
                    emitted_text.?,
                    on_token_fn.?,
                    on_token_ctx.?,
                );
                if (!keep_streaming) {
                    finish_reason = "stop";
                    break;
                }
            }
            if (outcome.grammar_complete) {
                finish_reason = "stop";
                break;
            }
            if (self.scheduler) |scheduler| {
                if (self.scheduler_lease) |lease| {
                    scheduler.noteDecodeProgress(lease, tokens_generated);
                    if (!used_decode_microbatch) {
                        scheduler.finishTurn(lease, .decode);
                    }
                }
            }
        }

        debugGenerationStage(
            "standardDecode exit tokens_generated={d} finish_reason={s}",
            .{ tokens_generated, finish_reason },
        );
        return .{ .tokens_generated = tokens_generated, .finish_reason = finish_reason };
    }

    fn pipelinedGreedyEligible(
        self: *NativeGenerationPipeline,
        config: GenerationConfig,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *const ?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*const grammar_mod.GbnfGrammar,
        decode_state: *NativeDecodeState,
    ) bool {
        if (config.kv_cache_mode == .select_v1 or self.scheduler != null) return false;
        if (self.graph_cache != null or self.compiled_partition_backend != null) return false;
        if (!isPureGreedyConfig(config)) return false;
        if (token_table != null or json_grammar.* != null or gbnf_grammar != null) return false;
        return decoder_forward.metalPipelinedGreedyAvailable(&self.cb, &self.gpt_config, decode_state);
    }

    fn pendingStepContext(self: *NativeGenerationPipeline, state: *NativeDecodeState) pending_step.Context {
        return .{
            .observation = @import("../execution/pending_observation.zig").Source.fromSession(self.session, if (self.scheduler_lease) |lease| lease.request_id else null),
            .allocator = self.allocator,
            .boundary = if (self.execution_cleanup_owner) |owner| owner.epoch() else null,
            .backend = &self.cb,
            .model = &self.gpt_config,
            .state = state,
            .control = self.execution_control,
            .execution = if (self.execution_lock) |mutex| self.executionAccess(mutex) else .{ .io = self.io, .control = self.execution_control },
            .prefetch_drain_budget = prefetch_drain_budget_per_step,
        };
    }

    fn runPipelinedGreedyTail(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: *usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        penalty_state: *SamplingPenaltyState,
        max_tokens: usize,
        prompt_token_count: usize,
        on_token_fn: ?TokenCallback,
        on_token_ctx: ?*anyopaque,
        emitted_text: ?*StreamingTextState,
        tokens_generated: *usize,
        finish_reason: *[]const u8,
        work_trace: bool,
    ) !bool {
        if (tokens_generated.* >= max_tokens) return false;
        if (seq_len.* == 0) return false;
        var pending = try pending_step.GreedyFrame.init(self.pendingStepContext(decode_state));
        defer pending.deinit();
        pending.drainPrefetch();
        // A driver error may follow a committed submission. Cleanup owns the
        // lane until cancel/drain complete; only explicit false can decline.
        if (!try pending.arm(token_ids[seq_len.* - 1], seq_len.*)) return false;
        while (tokens_generated.* < max_tokens) {
            if (self.execution_control) |control| try control.update(.executing, @intCast(tokens_generated.*), @intCast(max_tokens));
            const remaining = max_tokens - tokens_generated.*;
            var next_token: i64 = -1;
            var stepped = false;
            if (remaining > 1) {
                _ = try pending.reserveLookahead();
                if (try pending.step(seq_len.* + 1)) |tok| {
                    next_token = tok;
                    stepped = true;
                } else {
                    next_token = (try pending.awaitToken()) orelse return error.InvalidModelOutput;
                }
            } else {
                next_token = (try pending.awaitToken()) orelse return error.InvalidModelOutput;
            }
            if (next_token < 0) return error.InvalidModelOutput;
            const token: usize = @intCast(next_token);
            if (self.shouldStopOnEos(config, token, work_trace)) {
                try pending.retire();
                finish_reason.* = "stop";
                return true;
            }
            if (stepped) {
                const submit_ok = try pending.submit();
                if (!submit_ok) {
                    try pending.cancelPending();
                    stepped = false;
                }
            }
            token_ids[seq_len.*] = @intCast(token);
            seq_len.* += 1;
            tokens_generated.* += 1;
            if (!pending.reserved_position) _ = try pending.reserveLookahead();
            try pending.commitPosition();
            try penalty_state.noteToken(self.allocator, @intCast(token));
            if (on_token_fn != null and on_token_ctx != null and emitted_text != null) {
                const keep_streaming = try self.emitDecodedDelta(
                    token_ids[prompt_token_count..seq_len.*],
                    emitted_text.?,
                    on_token_fn.?,
                    on_token_ctx.?,
                );
                if (!keep_streaming) {
                    try pending.retire();
                    finish_reason.* = "stop";
                    return true;
                }
            }
            if (!stepped) {
                if (tokens_generated.* >= max_tokens) break;
                const rearmed = try pending.arm(token_ids[seq_len.* - 1], seq_len.*);
                if (!rearmed) return true;
            }
        }
        return true;
    }

    fn standardDecodeCudaPendingTokenReadback(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: *usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        prefill_last_logits: *?[]f32,
        prefill_greedy_token: *?usize,
        penalty_state: *SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
        max_tokens: usize,
        prompt_token_count: usize,
        on_token_fn: ?TokenCallback,
        on_token_ctx: ?*anyopaque,
        emitted_text: ?*StreamingTextState,
        work_trace: bool,
    ) !?DecodeResult {
        if (self.cb.kind() != .cuda) return null;
        if (self.graph_cache != null or self.compiled_partition_backend != null) return null;
        if (!pendingTokenReadbackStreamingArgsValid(on_token_fn, on_token_ctx, emitted_text)) return null;
        if (!isPureGreedyConfig(config)) return null;
        if (token_table != null or json_grammar.* != null or gbnf_grammar != null) return null;
        if (max_tokens < 2) return null;

        const allocator = self.allocator;
        if (decode_state.kvView() == null) return null;
        const context = self.pendingStepContext(decode_state);
        const phase_timer = @import("antfly_readers").pipeline_metrics.start(.decode);
        defer phase_timer.finish();

        var tokens_generated: usize = 0;
        var finish_reason: []const u8 = "length";
        var input_token = self.deviceTokenOwner();
        var candidate_token = self.deviceTokenOwner();
        defer input_token.clear();
        defer candidate_token.clear();

        debugGenerationStage(
            "standardDecode pending-token-readback enter seq_len={d} max_tokens={d}",
            .{ seq_len.*, max_tokens },
        );

        while (tokens_generated < max_tokens) {
            if (config.grounded_read and grounding_limit.exhausted(self.tokenizer, token_ids[0..seq_len.*], tokens_generated, 1, config.tiny_grounding_input)) break;
            if (self.execution_control) |control| try control.update(.executing, @intCast(tokens_generated), @intCast(max_tokens));
            if (candidate_token.tensor == null) {
                if (tokens_generated == 0) {
                    if (prefill_greedy_token.*) |token| {
                        prefill_greedy_token.* = null;
                        if (self.shouldStopOnEos(config, token, work_trace)) {
                            finish_reason = "stop";
                            break;
                        }
                        if (self.shouldSeedDeviceTokenHandoff(tokens_generated, decode_state, config, token_table, json_grammar, gbnf_grammar)) {
                            try input_token.seed(token);
                            decoder_runtime_debug_stats.device_token_handoff_seeds += 1;
                        }
                        try self.commitReadbackToken(context, token, token_ids, seq_len, &tokens_generated, penalty_state);
                        if (!try self.emitCudaPendingTokenReadbackDelta(
                            token_ids,
                            seq_len.*,
                            prompt_token_count,
                            on_token_fn,
                            on_token_ctx,
                            emitted_text,
                        )) {
                            finish_reason = "stop";
                            break;
                        }
                        continue;
                    }
                    if (prefill_last_logits.*) |cached| {
                        const outcome = try self.sampleNextToken(
                            cached,
                            config,
                            penalty_state,
                            token_table,
                            json_grammar,
                            gbnf_grammar,
                        );
                        const token = outcome.token;
                        if (self.shouldStopOnEos(config, token, work_trace)) {
                            finish_reason = "stop";
                            break;
                        }
                        if (self.shouldSeedDeviceTokenHandoff(tokens_generated, decode_state, config, token_table, json_grammar, gbnf_grammar)) {
                            try input_token.seed(token);
                            decoder_runtime_debug_stats.device_token_handoff_seeds += 1;
                        }
                        try self.commitReadbackToken(context, token, token_ids, seq_len, &tokens_generated, penalty_state);
                        if (!try self.emitCudaPendingTokenReadbackDelta(
                            token_ids,
                            seq_len.*,
                            prompt_token_count,
                            on_token_fn,
                            on_token_ctx,
                            emitted_text,
                        )) {
                            finish_reason = "stop";
                            break;
                        }
                        if (outcome.grammar_complete) {
                            finish_reason = "stop";
                            break;
                        }
                        continue;
                    }
                }

                if (input_token.tensor) |input_tensor| {
                    var numerical = self.physicalDecoder();
                    var candidate_events = decoder_forward.PendingCandidateEvents{};
                    const candidate = numerical.pendingCandidate(decode_state, .{
                        .token_ids = token_ids,
                        .sequence_length = seq_len.*,
                        .generated_tokens = tokens_generated,
                        .input_token_tensor = input_tensor,
                        .pure_greedy = isPureGreedyConfig(config),
                        .grammar_active = token_table != null or json_grammar.* != null or gbnf_grammar != null,
                        .prefetch_drain_budget = prefetch_drain_budget_per_step,
                    }, &candidate_events) catch |err| {
                        notePendingCandidateEvents(work_trace, @intFromPtr(self), seq_len.*, false, candidate_events);
                        return err;
                    };
                    notePendingCandidateEvents(work_trace, @intFromPtr(self), seq_len.*, false, candidate_events);
                    if (candidate == .tensor) {
                        candidate_token.replace(candidate.tensor);
                        input_token.clear();
                        continue;
                    }
                    if (candidate == .scalar) {
                        const resolved = candidate.scalar;
                        var next_token = self.deviceTokenOwner();
                        next_token.replace(resolved.token_tensor);
                        defer next_token.clear();
                        if (self.shouldStopOnEos(config, resolved.token, work_trace)) {
                            finish_reason = "stop";
                            break;
                        }
                        if (next_token.tensor == null and self.shouldSeedDeviceTokenHandoff(tokens_generated, decode_state, config, token_table, json_grammar, gbnf_grammar)) {
                            try next_token.seed(resolved.token);
                            decoder_runtime_debug_stats.device_token_handoff_seeds += 1;
                        }
                        input_token.replace(next_token.take());
                        try self.commitReadbackToken(context, resolved.token, token_ids, seq_len, &tokens_generated, penalty_state);
                        if (!try self.emitCudaPendingTokenReadbackDelta(
                            token_ids,
                            seq_len.*,
                            prompt_token_count,
                            on_token_fn,
                            on_token_ctx,
                            emitted_text,
                        )) {
                            finish_reason = "stop";
                            break;
                        }
                        continue;
                    }
                }

                break;
            }

            const candidate = candidate_token.tensor.?;
            if (tokens_generated + 1 >= max_tokens) {
                const token = try candidate_token.resolve(allocator);
                if (self.shouldStopOnEos(config, token, work_trace)) {
                    finish_reason = "stop";
                    break;
                }
                try self.commitReadbackToken(context, token, token_ids, seq_len, &tokens_generated, penalty_state);
                if (!try self.emitCudaPendingTokenReadbackDelta(
                    token_ids,
                    seq_len.*,
                    prompt_token_count,
                    on_token_fn,
                    on_token_ctx,
                    emitted_text,
                )) {
                    finish_reason = "stop";
                    break;
                }
                input_token.replace(candidate_token.take());
                continue;
            }

            var pending = (try pending_step.Readback.begin(context, candidate)) orelse {
                const token = try candidate_token.resolve(allocator);
                if (self.shouldStopOnEos(config, token, work_trace)) {
                    finish_reason = "stop";
                    break;
                }
                try self.commitReadbackToken(context, token, token_ids, seq_len, &tokens_generated, penalty_state);
                if (!try self.emitCudaPendingTokenReadbackDelta(
                    token_ids,
                    seq_len.*,
                    prompt_token_count,
                    on_token_fn,
                    on_token_ctx,
                    emitted_text,
                )) {
                    finish_reason = "stop";
                    break;
                }
                input_token.replace(candidate_token.take());
                continue;
            };
            defer pending.deinit();

            // The current token remains resident for the following graph, but
            // its readback must establish continuation before any future KV
            // write. Otherwise EOS launches one whole unused decode step and
            // request retirement waits for it inside the first device free.
            const token = try pending.resolve();
            if (self.shouldStopOnEos(config, token, work_trace)) {
                candidate_token.clear();
                finish_reason = "stop";
                break;
            }

            token_ids[seq_len.*] = @intCast(token);
            seq_len.* += 1;
            var uncommitted_cursor = true;
            errdefer if (uncommitted_cursor) {
                seq_len.* -= 1;
            };
            _ = try pending.reservePosition();
            var lookahead_runtime = self.physicalDecoder();
            var lookahead_events = decoder_forward.PendingCandidateEvents{};
            const lookahead = pending.encodeLookahead(&lookahead_runtime, .{
                .token_ids = token_ids,
                .sequence_length = seq_len.*,
                .generated_tokens = tokens_generated + 1,
                .input_token_tensor = candidate,
                .pure_greedy = isPureGreedyConfig(config),
                .grammar_active = token_table != null or json_grammar.* != null or gbnf_grammar != null,
                .prefetch_drain_budget = prefetch_drain_budget_per_step,
            }, &candidate_token.tensor, &lookahead_events) catch |err| {
                notePendingCandidateEvents(work_trace, @intFromPtr(self), seq_len.*, true, lookahead_events);
                return err;
            };
            notePendingCandidateEvents(work_trace, @intFromPtr(self), seq_len.*, true, lookahead_events);
            if (!lookahead and candidate_token.tensor == null) {
                // The graph path retired its input after the gathers. The
                // completed scalar can seed an ordinary continuation.
                try candidate_token.seed(token);
            }

            try penalty_state.noteToken(allocator, @intCast(token));
            try pending.commit();
            uncommitted_cursor = false;
            tokens_generated += 1;
            self.noteDecodeProgressNoMicrobatch(tokens_generated);

            if (!try self.emitCudaPendingTokenReadbackDelta(
                token_ids,
                seq_len.*,
                prompt_token_count,
                on_token_fn,
                on_token_ctx,
                emitted_text,
            )) {
                try pending.discardLookahead();
                candidate_token.clear();
                finish_reason = "stop";
                break;
            }

            if (pending.takeLookahead()) |next| {
                candidate_token.replace(next);
            } else {
                input_token.replace(candidate_token.take());
            }
        }

        debugGenerationStage(
            "standardDecode pending-token-readback exit tokens_generated={d} finish_reason={s}",
            .{ tokens_generated, finish_reason },
        );
        return .{ .tokens_generated = tokens_generated, .finish_reason = finish_reason };
    }

    fn commitReadbackToken(self: *NativeGenerationPipeline, context: pending_step.Context, token: usize, token_ids: []i64, seq_len: *usize, generated: *usize, penalties: *SamplingPenaltyState) !void {
        const original = context.state.total_tokens;
        errdefer if (context.state.total_tokens > original) {
            context.state.truncateTokensWithCleanup(context.state.total_tokens - original, context.cleanup()) catch platform.inference_process_supervisor.restartWorker();
        };
        try context.state.appendGeneratedTokenWithCleanup(context.cleanup());
        try penalties.noteToken(self.allocator, @intCast(token));
        token_ids[seq_len.*] = @intCast(token);
        seq_len.* += 1;
        generated.* += 1;
        self.noteDecodeProgressNoMicrobatch(generated.*);
    }

    fn emitCudaPendingTokenReadbackDelta(
        self: *NativeGenerationPipeline,
        token_ids: []const i64,
        seq_len: usize,
        prompt_token_count: usize,
        on_token_fn: ?TokenCallback,
        on_token_ctx: ?*anyopaque,
        emitted_text: ?*StreamingTextState,
    ) !bool {
        if (on_token_fn) |callback| {
            return self.emitDecodedDelta(
                token_ids[prompt_token_count..seq_len],
                emitted_text.?,
                callback,
                on_token_ctx.?,
            );
        }
        return true;
    }

    fn forwardGreedyDeviceDecodeToken(
        self: *NativeGenerationPipeline,
        token_ids: []const i64,
        seq_len: usize,
        tokens_generated: usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        penalty_state: *const SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *const ?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*const grammar_mod.GbnfGrammar,
        input_token_tensor: ?ops.CT,
    ) !?DeviceDecodeOutcome {
        decoder_runtime_debug_stats.forward_attempts += 1;
        var numerical = self.physicalDecoder();
        if (!noteDeviceRoute(numerical.deviceRoute(decode_state, .{
            .mode = .scalar,
            .generated_tokens = tokens_generated,
            .pure_greedy = isPureGreedyConfig(config),
            .grammar_active = token_table != null or json_grammar.* != null or gbnf_grammar != null,
        }))) return null;
        const sampled = !isPureGreedyConfig(config);
        var events = decoder_forward.DeviceStepEvents{};
        defer noteDeviceStepEvents(events);
        const outcome = try numerical.forwardDeviceStep(decode_state, .{
            .token_ids = token_ids,
            .sequence_length = seq_len,
            .input_token_tensor = input_token_tensor,
            .sampling = if (sampled) .{
                .temperature = config.temperature,
                .top_p = config.top_p,
                .top_k = config.top_k,
                .min_p = config.min_p,
                .repetition_penalty = config.repetition_penalty,
                .frequency_penalty = config.frequency_penalty,
                .presence_penalty = config.presence_penalty,
            } else null,
            .prefetch_drain_budget = prefetch_drain_budget_per_step,
        }, &events);
        return switch (outcome) {
            .token => |token| token,
            .declined => blk: {
                if (sampled) decoder_runtime_debug_stats.non_greedy += 1;
                break :blk null;
            },
            .logits => |logits| blk: {
                defer self.allocator.free(logits);
                // Task penalties/model suppression stay on the canonical
                // sampler when the numerical frame cannot select a token.
                var no_json_grammar: ?grammar_mod.JsonGrammar = null;
                const selected = try self.sampleNextToken(logits, config, penalty_state, null, &no_json_grammar, null);
                break :blk .{ .token = selected.token };
            },
        };
    }

    fn notePendingCandidateEvents(work_trace: bool, pipeline: usize, sequence_length: usize, lookahead: bool, events: decoder_forward.PendingCandidateEvents) void {
        if (work_trace) std.debug.print("native_work_pending_candidate: pipeline={d} sequence_length={d} lookahead={} attempts={d} tensor_route={any} scalar_route={any} handoff_attempts={d} handoff_hits={d} handoff_fallbacks={d}\n", .{ pipeline, sequence_length, lookahead, events.attempts, events.tensor_route, events.scalar_route, events.handoff.handoff_attempts, events.handoff.handoff_hits, events.handoff.handoff_fallbacks });
        decoder_runtime_debug_stats.forward_attempts += events.attempts;
        if (events.tensor_route) |route| _ = noteDeviceRoute(route);
        if (events.scalar_route) |route| _ = noteDeviceRoute(route);
        noteDeviceStepEvents(events.handoff);
    }

    fn noteDeviceStepEvents(events: decoder_forward.DeviceStepEvents) void {
        decoder_runtime_debug_stats.device_token_handoff_attempts += events.handoff_attempts;
        decoder_runtime_debug_stats.device_token_handoff_hits += events.handoff_hits;
        decoder_runtime_debug_stats.device_token_handoff_fallbacks += events.handoff_fallbacks;
    }

    fn shouldSeedDeviceTokenHandoff(
        self: *NativeGenerationPipeline,
        tokens_generated: usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *const ?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*const grammar_mod.GbnfGrammar,
    ) bool {
        const numerical = self.physicalDecoder();
        return numerical.deviceRoute(decode_state, .{
            .mode = .seed,
            .generated_tokens = tokens_generated,
            .pure_greedy = isPureGreedyConfig(config),
            .grammar_active = token_table != null or json_grammar.* != null or gbnf_grammar != null,
        }) == .eligible;
    }

    fn noteDeviceRoute(route: decoder_forward.DeviceRoute) bool {
        switch (route) {
            .eligible => return true,
            .backend_not_device => decoder_runtime_debug_stats.backend_not_device_decode += 1,
            .graph_blocked => decoder_runtime_debug_stats.graph_blocked += 1,
            .first_token_blocked => decoder_runtime_debug_stats.first_token_blocked += 1,
            .kv_missing => decoder_runtime_debug_stats.kv_missing += 1,
            .non_greedy => decoder_runtime_debug_stats.non_greedy += 1,
            .grammar_blocked => decoder_runtime_debug_stats.grammar_blocked += 1,
            .handoff_disabled => {},
        }
        return false;
    }

    fn deviceTokenOwner(self: *NativeGenerationPipeline) decoder_forward.DeviceToken {
        return .{ .backend = &self.cb, .access = if (self.execution_lock) |mutex| self.executionAccess(mutex) else null };
    }

    fn forwardAllLogits(self: *NativeGenerationPipeline, input_ids: []const i64, batch: usize, seq_len: usize, decode_context: *const gpt_arch.DecodeContext) ![]f32 {
        return decoder_step_executor.forwardAll(&self.graphExecutionContext(), self.graph_cache, input_ids, batch, seq_len, decode_context, &decoder_runtime_debug_stats.replay_last_logits_fallbacks);
    }

    const ForwardAllWithHiddenDevice = decoder_forward.ForwardAllWithHiddenDevice;

    const Gemma4MtpActivationState = speculative_activation.State;

    fn cachedMtpDraftTargetEmbedding(
        self: *NativeGenerationPipeline,
        draft_pipeline: *NativeGenerationPipeline,
        activation: *Gemma4MtpActivationState,
        token_id: i64,
        mtp_profile: ?*MtpProfileStats,
    ) !?ops.CT {
        defer if (mtp_profile) |profile| {
            if (profile.enabled) switch (activation.cache_event.status) {
                .none => {},
                .disabled => profile.draft_embedding_cache_disabled += 1,
                .hit => profile.draft_embedding_cache_hits += 1,
                .miss => profile.draft_embedding_cache_misses += 1,
                .inserted => {
                    profile.draft_embedding_cache_misses += 1;
                    profile.draft_embedding_cache_inserts += 1;
                    profile.draft_embedding_cache_evictions += activation.cache_event.evictions;
                },
            };
        };
        return activation.cachedTargetEmbedding(self.physicalDecoder(), &draft_pipeline.gpt_config, token_id);
    }

    const PlainKvOutput = union(enum) { logits: []f32, token: u32 };

    /// A media prompt's assembled rows (`media_prompt.PreparedPrompt`) for its
    /// planned prefill chunks: text embeddings mixed with projected image,
    /// video or audio rows, `[prompt, hidden]` on the device.
    const PreparedPromptRows = struct {
        embeddings: ops.CT,
        /// Every prompt row's per-layer embedding id.
        ple_ids: []const i64,
        /// Runs `[first, end)` that see each other on sliding layers.
        visible_spans: ?[]const [2]u32 = null,
        /// Qwen3-VL: every row's three M-RoPE position axes, axis-major
        /// (`[3 * prompt]`), which rows are visual, and the DeepStack rows
        /// added to the first `deepstack_layer_count` layers' visual rows
        /// (`[layers][visual rows][hidden]`).
        mrope_positions: ?[]const u32 = null,
        visual_mask: ?[]const bool = null,
        deepstack: ?[]const f32 = null,
        deepstack_layer_count: usize = 0,

        /// The spans that reach into rows `[start, end)`, or null. A chunk
        /// never splits a span (`prefillChunkLimit`).
        fn chunkSpans(spans: ?[]const [2]u32, start: usize, end: usize) ?[]const [2]u32 {
            const runs = spans orelse return null;
            var first: usize = 0;
            while (first < runs.len and runs[first][1] <= start) first += 1;
            var last = first;
            while (last < runs.len and runs[last][0] < end) last += 1;
            return if (last == first) null else runs[first..last];
        }
    };

    /// One planned chunk's rows of a Qwen3-VL prompt's positioned inputs
    /// (`PreparedPromptRows.mrope_positions` and the rest): its positions
    /// axis-major, its visual mask, and its visual rows' DeepStack rows of
    /// each layer. A chunk without visual rows carries no mask.
    const PositionedChunk = struct {
        positions: ?[]u32 = null,
        visual_mask: ?[]const bool = null,
        deepstack: ?[]f32 = null,
        deepstack_layer_count: usize = 0,

        fn init(allocator: std.mem.Allocator, prepared: ?PreparedPromptRows, start: usize, end: usize, hidden_size: usize) !PositionedChunk {
            const rows = prepared orelse return .{};
            const all_positions = rows.mrope_positions orelse return .{};
            const prompt = all_positions.len / 3;
            if (all_positions.len != 3 * prompt or end > prompt) return error.InvalidQwen3VlMropeShape;
            const count = end - start;
            var out = PositionedChunk{ .positions = try allocator.alloc(u32, 3 * count) };
            errdefer out.deinit(allocator);
            for (0..3) |axis| @memcpy(out.positions.?[axis * count ..][0..count], all_positions[axis * prompt + start ..][0..count]);
            const mask = rows.visual_mask orelse return out;
            if (mask.len != prompt) return error.InvalidPreparedPrompt;
            var before: usize = 0;
            for (mask[0..start]) |visual| before += @intFromBool(visual);
            var inside: usize = 0;
            for (mask[start..end]) |visual| inside += @intFromBool(visual);
            if (inside == 0 or rows.deepstack_layer_count == 0) return out;
            var total: usize = before + inside;
            for (mask[end..]) |visual| total += @intFromBool(visual);
            const features = rows.deepstack orelse return error.InvalidDeepstackContext;
            const stride = total * hidden_size;
            if (features.len != stride * rows.deepstack_layer_count) return error.InvalidDeepstackContext;
            const chunk_stride = inside * hidden_size;
            const packed_rows = try allocator.alloc(f32, chunk_stride * rows.deepstack_layer_count);
            for (0..rows.deepstack_layer_count) |layer| {
                @memcpy(packed_rows[layer * chunk_stride ..][0..chunk_stride], features[layer * stride + before * hidden_size ..][0..chunk_stride]);
            }
            out.visual_mask = mask[start..end];
            out.deepstack = packed_rows;
            out.deepstack_layer_count = rows.deepstack_layer_count;
            return out;
        }

        fn deinit(self: *PositionedChunk, allocator: std.mem.Allocator) void {
            if (self.positions) |values| allocator.free(values);
            if (self.deepstack) |values| allocator.free(values);
            self.* = .{};
        }
    };

    /// The rows the next prompt chunk may take: `limit`, ending early so a
    /// chunk never splits a visible span (its rows attend to later ones). A
    /// span that starts the chunk and is longer than `limit` widens the
    /// chunk to the whole span (`ChunkCursor.widen_rows`).
    const ChunkLimit = struct { rows: usize, widen: usize = 0 };
    fn prefillChunkLimit(prepared: ?PreparedPromptRows, processed: usize, limit: usize) ChunkLimit {
        const rows = prepared orelse return .{ .rows = limit };
        const spans = rows.visible_spans orelse return .{ .rows = limit };
        var cut = processed + limit;
        for (spans) |span| if (span[0] < cut and span[1] > cut) {
            if (span[0] <= processed) return .{ .rows = limit, .widen = span[1] - processed };
            cut = span[0];
        };
        return .{ .rows = cut - processed };
    }

    /// `prefillChunkLimit` applied to the cursor's next chunk.
    fn nextChunkRows(cursor: *decoder_prefill.ChunkCursor, prepared: ?PreparedPromptRows, processed: usize, limit: usize) usize {
        const chosen = prefillChunkLimit(prepared, processed, limit);
        cursor.widen_rows = chosen.widen;
        return chosen.rows;
    }

    /// Whether rows `[start, end)` cut through a visible span.
    fn splitsVisibleSpan(prepared: ?PreparedPromptRows, start: usize, end: usize) bool {
        const spans = (prepared orelse return false).visible_spans orelse return false;
        for (spans) |span| if ((span[0] < start and span[1] > start) or (span[0] < end and span[1] > end)) return true;
        return false;
    }

    test "planned media prefill chunks end before a visible span they would split" {
        const spans = [_][2]u32{ .{ 4, 10 }, .{ 12, 20 } };
        const rows = PreparedPromptRows{ .embeddings = undefined, .ple_ids = &.{}, .visible_spans = &spans };
        // A chunk of 8 from 0 would cut [4, 10): it ends at 4.
        try std.testing.expectEqual(ChunkLimit{ .rows = 4 }, prefillChunkLimit(rows, 0, 8));
        try std.testing.expectEqual(ChunkLimit{ .rows = 8 }, prefillChunkLimit(rows, 4, 8));
        // From 10, 8 rows would cut [12, 20): it ends at 12.
        try std.testing.expectEqual(ChunkLimit{ .rows = 2 }, prefillChunkLimit(rows, 10, 8));
        try std.testing.expectEqual(ChunkLimit{ .rows = 8 }, prefillChunkLimit(rows, 12, 8));
        // A span longer than the chunk widens the chunk that starts it.
        try std.testing.expectEqual(ChunkLimit{ .rows = 4, .widen = 6 }, prefillChunkLimit(rows, 4, 4));
        try std.testing.expectEqual(ChunkLimit{ .rows = 3 }, prefillChunkLimit(null, 0, 3));
        var cursor = try decoder_prefill.ChunkCursor.init(.{ .query_tokens = 24, .prefilled_tokens = 0, .prompt_tokens = 24, .initial_chunk_rows = 4 });
        const first = (try cursor.next(nextChunkRows(&cursor, rows, 0, 4))).?;
        try std.testing.expectEqual(@as(usize, 4), first.end);
        try cursor.commit(first);
        const widened = (try cursor.next(nextChunkRows(&cursor, rows, 4, 4))).?;
        try std.testing.expectEqual(@as(usize, 10), widened.end);
        try cursor.commit(widened);
        const after = (try cursor.next(nextChunkRows(&cursor, rows, 10, 4))).?;
        try std.testing.expectEqual(@as(usize, 12), after.end);
        try std.testing.expect(splitsVisibleSpan(rows, 0, 6));
        try std.testing.expect(!splitsVisibleSpan(rows, 0, 4));
        try std.testing.expect(!splitsVisibleSpan(rows, 10, 12));
        try std.testing.expectEqualSlices([2]u32, spans[0..1], PreparedPromptRows.chunkSpans(&spans, 0, 10).?);
        try std.testing.expectEqualSlices([2]u32, spans[1..2], PreparedPromptRows.chunkSpans(&spans, 10, 20).?);
        try std.testing.expect(PreparedPromptRows.chunkSpans(&spans, 20, 24) == null);
    }

    /// Whether a Qwen3-VL media prompt takes planned prefill chunks with its
    /// M-RoPE positions and DeepStack rows, then planned decode.
    fn plannedQwen3VlPrefillServes(self: *const NativeGenerationPipeline, prepared: *const qwen3vl_projector.PreparedPrompt, seq_len: usize, decode_state: *const NativeDecodeState, config: GenerationConfig) bool {
        // A Qwen 3.5 vision prompt (LightOnOCR-3) carries its M-RoPE
        // positions into the planned chunks; its recurrent layers take the
        // slot pair (`plannedPrefillServes`).
        if (self.gpt_config.family == .qwen3_5) {
            if (prepared.deepstack_layer_count != 0 or prepared.input_embeddings == null or self.compiledWholeModel()) return false;
            if (self.qwen_prefill_batch != null or (self.draft_cb != null and !plannedRoundsRequested(config))) return false;
            if (prepared.token_ids.len < seq_len or prepared.plan.mrope_positions.len != 3 * seq_len) return false;
            return self.plannedRecurrentPrefillEnabled() and decode_state.isPaged() and seq_len > 1 and decode_state.total_tokens == 0;
        }
        if (self.gpt_config.family != .qwen3_vl or self.cb.kind() != .metal or !self.plainKvEnabled() or self.compiledWholeModel()) return false;
        if (self.qwen_prefill_batch != null or (self.draft_cb != null and !plannedRoundsRequested(config))) return false;
        if (prepared.input_embeddings == null or prepared.token_ids.len < seq_len or prepared.plan.mrope_positions.len != 3 * seq_len) return false;
        if (prepared.plan.visual_token_mask.len != seq_len) return false;
        return decode_state.isPaged() and seq_len > 1 and decode_state.total_tokens == 0;
    }

    /// Whether a prepared media prompt takes planned prefill chunks over the
    /// sequence's paged KV (the text route's `plannedPrefillServes`), and
    /// then planned decode steps.
    fn plannedMediaPrefillServes(self: *const NativeGenerationPipeline, prepared: *const media_prompt.PreparedPrompt, seq_len: usize, decode_state: *const NativeDecodeState, capture_last_hidden: bool, config: GenerationConfig) bool {
        if (!plannedPrefillRequested(self.cb.traits(), self.cb.kind(), &self.gpt_config, true) or !self.plainKvEnabled() or self.compiledWholeModel()) return false;
        if (self.draft_cb != null and !plannedRoundsRequested(config)) return false;
        if (capture_last_hidden or prepared.attn_or_mask != null or prepared.input_embeddings == null) return false;
        if (prepared.token_ids.len < seq_len or (prepared.ple_token_ids != null and prepared.ple_token_ids.?.len < seq_len)) return false;
        if (prepared.visible_spans) |spans| if (spans.len != 0 and !self.cb.traits().cache_attention_visible_spans) return false;
        return decode_state.isPaged() and seq_len > 1 and decode_state.total_tokens == 0;
    }

    /// Reruns of a planned step whose recording assumed an optional entry
    /// would answer and it declined; each rerun asks the entries that
    /// declined so far.
    const plain_kv_assumed_retries = 8;

    /// Whether a prompt chunk runs as a planned forward over the sequence's
    /// paged KV views (`plannedPrefillChunk`): where its decode steps will be
    /// planned, for chunks whose output is the KV, the last row's logits or
    /// its greedy token (`plannedPrefillRequested`). A request with a draft model takes it
    /// when its rounds are planned (`planned_rounds`): they seed themselves
    /// and read the target's KV through the same views.
    fn plannedPrefillServes(self: *const NativeGenerationPipeline, decode_state: *const NativeDecodeState, request: decoder_prefill.ChunkRequest, planned_rounds: bool) bool {
        if (!plannedPrefillRequested(self.cb.traits(), self.cb.kind(), &self.gpt_config, false)) return false;
        const recurrent = self.gpt_config.family == .qwen3_5;
        const enabled = if (recurrent) self.plannedRecurrentPrefillEnabled() else self.plainKvEnabled();
        if (!enabled or self.compiledWholeModel() or (self.draft_cb != null and !planned_rounds)) return false;
        // Qwen 3.5's recurrent layers read one slot of `PlainRecurrentState`
        // and write the other, committed once the chunk's frame ended, so a
        // rerun reads the same state. Another model's recurrent cache has no
        // such slots.
        if (recurrent and decode_state.recurrent_state_cache == null) return false;
        if (!recurrent and decode_state.recurrent_state_cache != null) return false;
        // The first chunk's append attaches the sequence.
        if (decode_state.kv_manager == null or decode_state.pool_id == null or (decode_state.sequence_id == null and decode_state.total_tokens != 0)) return false;
        // A sequence's view exists from its first chunk on: the first one
        // starts the sequence at position zero.
        if (decode_state.kvView()) |view| {
            if (view.position_offset != 0) return false;
        } else if (decode_state.total_tokens != 0) return false;
        // A Qwen3-VL prompt's chunks carry their positions; its delta shifts
        // only the text decoded after them.
        if (decode_state.selection_capture_enabled or ((decode_state.qwen3vl_mrope_position_delta orelse 0) != 0 and self.gpt_config.family != .qwen3_vl and !recurrent)) return false;
        // A prompt-cache hit's attached prefix is the sequence's first rows,
        // which the views read as any earlier chunk's.
        if (request.capture_hidden or request.compact_selected or request.exact_repeat_probe) return false;
        return switch (request.output_intent) {
            .kv_only, .last_logits, .greedy_token => true,
            else => false,
        };
    }

    /// One prompt chunk as a planned forward over views of the sequence's
    /// paged KV, under the plan its decode steps then take. Chunks of one
    /// row count share a recording, so the prompt's equal chunks after the
    /// first are guided. A model whose later layers read an earlier layer's
    /// KV runs them for the last row only, and not at all for a chunk whose
    /// output is the KV.
    fn plannedPrefillChunk(self: *NativeGenerationPipeline, request: decoder_prefill.ChunkRequest, decode_state: *NativeDecodeState, mutex: ?*std.atomic.Mutex, prepared: ?PreparedPromptRows) !decoder_prefill.Output {
        var access: execution_control_mod.ExecutionAccess = if (mutex) |lock| self.executionAccess(lock) else .{ .io = self.io, .control = self.execution_control };
        var scope = try access.acquireScope();
        defer if (scope) |*value| value.deinit();
        const chunk = request.token_ids;
        const end = request.total_chunk_end;
        if (chunk.len == 0 or chunk.len > end) return error.InvalidPrefillChunk;
        try decode_state.appendPrefillChunkWithCleanup(chunk.len, .{ .boundary = if (self.execution_cleanup_owner) |owner| owner.epoch() else null, .operation = self.cb.operationToken() });
        const start = end - chunk.len;
        const plain = try self.plainKvStateFrom(decode_state, start);
        plain.drain(&self.cb);
        try plain.plan.setPipelined(false);
        plain.cache.positions = start;
        defer plain.cache.positions = decode_state.total_tokens;
        // A media prompt's chunk reads its assembled rows. The slice is a
        // new tensor every chunk: the plan names it by its role, so equal
        // chunks of any prompt replay one recording.
        const part: ?ops.CT = if (prepared) |rows| part: {
            if (rows.ple_ids.len < end) return error.InvalidPreparedPrompt;
            break :part try self.cb.sliceRows2D(self.allocator, rows.embeddings, start, chunk.len, self.gpt_config.hidden_size);
        } else null;
        defer if (part) |tensor| self.cb.free(tensor);
        const spans = if (prepared) |rows| PreparedPromptRows.chunkSpans(rows.visible_spans, start, end) else null;
        var positioned = try PositionedChunk.init(self.allocator, prepared, start, end, self.gpt_config.hidden_size);
        defer positioned.deinit(self.allocator);
        const ctx = gpt_arch.DecodeContext{
            .total_sequence_len = end,
            .query_sequence_len = chunk.len,
            .kv_sequence_len = end,
            .plain_kv = &plain.cache,
            .plain_recurrent = if (plain.recurrent) |*state| state else null,
            .position_delta = plain.position_delta,
            .visible_spans = spans,
            .mrope_positions = positioned.positions,
            .qwen3vl_visual_mask = positioned.visual_mask,
            .qwen3vl_deepstack_embeddings = positioned.deepstack,
            .qwen3vl_deepstack_layer_count = positioned.deepstack_layer_count,
        };
        const plan = plain.plan;
        // A chunk's first recording asks each optional entry: assuming the
        // answer would rerun the whole chunk for each entry that declines.
        const assumed = plan.options.assume_optional_answers;
        plan.options.assume_optional_answers = false;
        defer plan.options.assume_optional_answers = assumed;
        // A sequence's first chunk runs without frames where a frame is a
        // device recording: its first write to each layer makes the layer's
        // device KV and block table, which a recording cannot allocate. In a
        // frame, every segment declined in turn and reran the chunk (26B-A4B,
        // 16 segments: 42 reruns), and segments that declined three times
        // ran unframed for good, so a server's later long prompts took twice
        // the prefill time (31,772 tokens: 16.1 s against 8.7 s).
        const framed = plan.options.frames;
        if (start == 0 and self.cb.traits().frames_are_recordings) plan.options.frames = false;
        defer plan.options.frames = framed;
        var forward = plan.backend();
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            // A recurrent model's chunk records once per slot it reads.
            plan.beginStepShifted(plan_mod.key("gpt-plain-prefill", &.{ chunk.len, @backingInt(request.output_intent), @intFromBool(part != null), if (spans) |runs| runs.len else 0, @intFromBool(positioned.positions != null), @intFromBool(positioned.deepstack != null), plain.recurrentParity(start) }), start, end, plain.position_delta);
            const failure: anyerror = blk: {
                const input: gpt_arch.PlainKvPrefillInput = if (part) |tensor| .{ .embeddings = .{
                    .hidden = plan.adoptAs(tensor, plan_mod.key("gpt-plain-prefill-rows", &.{})) catch |err| break :blk err,
                    .rows = chunk.len,
                    .ple_ids = prepared.?.ple_ids[start..end],
                } } else .{ .tokens = chunk };
                const out = gpt_arch.plainKvPrefill(&forward, self.allocator, self.gpt_config, input, &ctx, request.output_intent) catch |err| break :blk err;
                plan.end() catch |err| {
                    if (out.last_logits) |values| self.allocator.free(values);
                    break :blk err;
                };
                if (plain.recurrent) |*state| {
                    state.commit(start, end);
                    // The prompt's last chunk returns the state to the
                    // sequence, which eager steps, prompt caches and later
                    // requests read; planned steps go on from the slots.
                    if (request.output_intent != .kv_only) state.writeBack(&self.cb) catch |err| {
                        if (out.last_logits) |values| self.allocator.free(values);
                        return err;
                    };
                }
                if (plan_mod.stats_requested()) plan_mod.logStats(plan);
                debugGenerationStage("executePrefill planned rows={d} end={d} output={s}", .{ chunk.len, end, @tagName(request.output_intent) });
                return .{ .last_logits = out.last_logits, .greedy_token = out.greedy_token };
            };
            plan.abandon();
            if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt < plain_kv_assumed_retries) continue;
            return failure;
        }
    }

    /// The logits for the last of `ids`, from a planned step over views of
    /// the sequence's paged KV.
    fn plainKvLogits(self: *NativeGenerationPipeline, allocator: std.mem.Allocator, ids: []const i64, decode_state: *NativeDecodeState) ![]f32 {
        return (try self.plainKvStep(allocator, ids, decode_state, false)).logits;
    }

    /// A planned step over views of the sequence's paged KV. The storage
    /// holds every earlier row, so the step runs the newest token; its plan
    /// takes the cache position and length as dynamic inputs. With `greedy`
    /// the step picks the token on the backend where it can (the final
    /// softcap keeps the order, so the choice is the logits' argmax).
    fn plainKvStep(self: *NativeGenerationPipeline, allocator: std.mem.Allocator, ids: []const i64, decode_state: *NativeDecodeState, greedy: bool) !PlainKvOutput {
        const plain = try self.plainKvState(decode_state, ids.len);
        return self.plainKvStepWith(plain, allocator, ids, decode_state, greedy);
    }

    /// The sequence's planned-step state: its views of the paged KV and the
    /// plan its steps run under, made on its first planned step.
    /// The guides shared by every planned-step sequence of one model on one
    /// backend in this process (`plainKvState`), kept for the process.
    var plain_kv_guides_lock: std.atomic.Mutex = .unlocked;
    var plain_kv_guides: std.AutoHashMapUnmanaged(u64, *plan_mod.Guides) = .empty;

    fn plainKvGuides(config: *const gpt_mod.Config, backend: ops.BackendKind) ?*plan_mod.Guides {
        const key = config.fingerprint() ^ (@as(u64, @backingInt(backend)) *% 0x9e3779b97f4a7c15);
        platform.sync.lockYielding(&plain_kv_guides_lock);
        defer plain_kv_guides_lock.unlock();
        const entry = plain_kv_guides.getOrPut(std.heap.page_allocator, key) catch return null;
        if (!entry.found_existing) {
            const made = std.heap.page_allocator.create(plan_mod.Guides) catch {
                _ = plain_kv_guides.remove(key);
                return null;
            };
            made.* = plan_mod.Guides.init(std.heap.page_allocator);
            entry.value_ptr.* = made;
        }
        return entry.value_ptr.*;
    }

    fn plainKvState(self: *NativeGenerationPipeline, decode_state: *NativeDecodeState, length: usize) !*PlainKvDecode {
        return self.plainKvStateFrom(decode_state, length - 1);
    }

    /// `plainKvState` for a forward whose first row is `first_row`: a
    /// recurrent model's slots start from the state before that row.
    fn plainKvStateFrom(self: *NativeGenerationPipeline, decode_state: *NativeDecodeState, first_row: usize) !*PlainKvDecode {
        const sequence_id = decode_state.sequence_id orelse return error.InvalidPagedKvState;
        // The prefill already filled this sequence's paged KV; a new
        // sequence makes new views.
        const owner = graph_mod.decode_state_runtime.batchIdentity(decode_state);
        if (self.plain_kv) |plain| if (plain.sequence_id != sequence_id or plain.owner != owner) {
            // The earlier sequence's decode state may be gone: drop its
            // recurrent slots rather than write them back.
            plain.drain(&self.cb);
            if (plain.recurrent) |*state| state.deinit(&self.cb);
            plain.recurrent = null;
            self.releasePlainKv();
        };
        const plain = self.plain_kv orelse made: {
            const made = try self.allocator.create(PlainKvDecode);
            errdefer self.allocator.destroy(made);
            const manager = decode_state.kv_manager orelse return error.InvalidPagedKvState;
            const pool_id = decode_state.pool_id orelse return error.InvalidPagedKvState;
            var cache = (try gpt_arch.PlainKvCache.initPaged(&self.cb, self.allocator, &self.gpt_config, manager, decode_state.kv_storage, sequence_id, pool_id, if (decode_state.kv_view) |view| .{ .max_inflight_tokens = view.max_inflight_tokens, .allow_swa_ring = view.allow_swa_ring } else .{})) orelse return error.UnsupportedOperation;
            errdefer cache.deinit(&self.cb);
            var options = plan_mod.optionsFor(&self.cb);
            options.adopt_foreign = true;
            // The first step records as a guided one would, in frames,
            // instead of asking each optional entry at once with the device
            // idle between asks (Gemma 4 E2B on Metal: ~23 asks, 14 ms of a
            // 256-token request). An entry that declines diverges the step,
            // which then reruns asking it (`plain_kv_assumed_retries`). A
            // recurrent state would advance twice over a rerun, so a
            // recurrent model's first step still asks.
            options.assume_optional_answers = self.gpt_config.family != .qwen3_5;
            // Every sequence of the model shares one guide set: a chunk or
            // step at a row count this sequence has not run defers the
            // optional entries the model's plans always saw answer, instead
            // of ending a segment to ask each (E4B 4k: 21 asks on the last
            // chunk). A wrong guess diverges once and the loops rerun.
            options.guides = plainKvGuides(&self.gpt_config, self.cb.kind());
            options.share_entry_outcomes = true;
            made.* = .{ .cache = cache, .plan = try plan_mod.PlanCompute.create(self.allocator, self.cb, options), .sequence_id = sequence_id, .owner = owner };
            // The guides are shared, the views are this sequence's: name
            // them by layer and plane, so another sequence's recordings
            // guide this one's forwards instead of diverging at its first
            // read of a view.
            for (cache.k, cache.v, 0..) |key_view, value_view, layer| {
                made.plan.nameForeign(key_view, plan_mod.key("gpt-plain-kv-view", &.{ layer, 0 })) catch |err| {
                    made.plan.destroy();
                    return err;
                };
                made.plan.nameForeign(value_view, plan_mod.key("gpt-plain-kv-view", &.{ layer, 1 })) catch |err| {
                    made.plan.destroy();
                    return err;
                };
            }
            // The backend's arena layouts outlive this sequence's plan; the
            // step's scratch and block tables follow the sequence's reserved
            // KV, so a layout another request recorded at another bound
            // would miss a place on its first replay.
            // A restored native checkpoint attends through its fitted cache,
            // whose scratch differs from paged attention's: its forwards
            // keep their own layouts.
            const reserved: u64 = manager.reservedTokenCapacity(sequence_id) catch 0;
            made.plan.setArenaScope(if (self.checkpoint_resume != null) std.hash.Wyhash.hash(0x6669747465642d6b, std.mem.asBytes(&reserved)) else reserved);
            self.plain_kv = made;
            if (plan_mod.stats_requested()) std.log.info("plain kv: sequence {d} at {d} tokens, reserving {d} ahead, {d} blocks with reservations", .{
                sequence_id, decode_state.total_tokens, decode_state.kv_reserve_ahead_tokens, manager.logicalBlocksWithReservationsCount(sequence_id) catch 0,
            });
            break :made made;
        };
        plain.position_delta = decode_state.qwen3vl_mrope_position_delta orelse 0;
        if (plain.position_delta != 0 and self.gpt_config.family != .qwen3_5 and self.gpt_config.family != .qwen3_vl) return error.UnsupportedOperation;
        if (self.gpt_config.family == .qwen3_5) {
            const cache = if (decode_state.recurrent_state_cache) |*value| value else return error.UnsupportedOperation;
            if (plain.recurrent == null) {
                plain.recurrent = (try gpt_arch.PlainRecurrentState.borrow(&self.cb, self.allocator, &self.gpt_config, cache, first_row)) orelse return error.UnsupportedOperation;
                // Named by layer, plane and parity like the KV views: each
                // sequence's slots are new tensors, and read by address they
                // made every request's first chunk and step diverge from
                // the shared guides and record again (LightOnOCR-3 0.8B, a
                // 28-row chunk: 37 of 377 ms recording).
                const state = &plain.recurrent.?;
                for (state.conv, state.recurrent, 0..) |conv, recurrent, layer| for (0..2) |parity| {
                    if (conv[parity]) |tensor| try plain.plan.nameForeign(tensor, plan_mod.key("gpt-plain-recurrent-slot", &.{ layer, 0, parity }));
                    if (recurrent[parity]) |tensor| try plain.plan.nameForeign(tensor, plan_mod.key("gpt-plain-recurrent-slot", &.{ layer, 1, parity }));
                };
            }
        }
        return plain;
    }

    fn plainKvStepWith(self: *NativeGenerationPipeline, plain: *PlainKvDecode, allocator: std.mem.Allocator, ids: []const i64, decode_state: *NativeDecodeState, greedy: bool) !PlainKvOutput {
        // A recurrent model's pipelined steps run at a tenth of its ordinary
        // planned steps on Metal (LightOnOCR-3: 13 against 157 tok/s), so it
        // takes those there. On CUDA a step relaunches one graph, and the next
        // one is launched behind it rather than after its token is read.
        // Cache rows trail the sequence's positions by the rows a trim or
        // compaction dropped: the step writes row `ids.len - 1 - trimmed` and
        // rotates it at its position.
        const trimmed: usize = if (decode_state.kvView()) |view| view.position_offset else 0;
        if (trimmed == 0 and greedy and (plain.recurrent == null or self.cb.kind() == .cuda) and !plain.pipeline_declined and
            PlainKvDecode.pipelines(&self.cb, self.plannedStepFusedHead() or self.plannedStepDeviceToken()))
        {
            if (try self.plainKvPipelinedStep(plain, allocator, ids, decode_state)) |token| {
                if (plain.recurrent) |*state| state.commit(ids.len - 1, ids.len);
                return .{ .token = token };
            }
            // A model whose steps cannot hand their token over on the device
            // (a table the backend cannot gather from a device index)
            // declines every step the same way. A step whose forward was
            // still unguided only declines itself.
            if (plain.pipeline_unguided) {
                plain.pipeline_unguided = false;
            } else {
                debugGenerationStage("plain kv pipeline declined for the sequence", .{});
                plain.pipeline_declined = true;
            }
        }
        // An unpipelined step waits for its frame; one in flight finishes first.
        plain.drain(&self.cb);
        try plain.plan.setPipelined(false);
        const position = ids.len - 1;
        const rows = ids.len - trimmed;
        const start = rows - 1;
        const shift = plain.position_delta + @as(i64, @intCast(trimmed));
        plain.cache.positions = start;
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = rows, .query_sequence_len = 1, .kv_sequence_len = rows, .plain_kv = &plain.cache, .plain_recurrent = if (plain.recurrent) |*state| state else null, .position_delta = shift };
        const plan = plain.plan;
        const logits = planned: {
            var forward = plan.backend();
            // A step that diverged from its plan, or whose frame the backend
            // declined, runs again: it writes the same cache rows.
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                plan.beginStepShifted(plan_mod.key("gpt-plain-step", &.{ @intFromBool(greedy), plain.recurrentParity(position) }), start, rows, shift);
                const failure: anyerror = blk: {
                    const out = self.plainKvForward(&forward, allocator, ids[position..], &ctx, greedy) catch |err| break :blk err;
                    plan.end() catch |err| {
                        if (out == .logits) allocator.free(out.logits);
                        break :blk err;
                    };
                    if (plan_mod.stats_requested() and plan.stats.forwards % 16 == 0) plan_mod.logStats(plan);
                    break :planned out;
                };
                plan.abandon();
                if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
                if (failure == error.PlanDiverged and attempt < plain_kv_assumed_retries) continue;
                return failure;
            }
        };
        plain.cache.positions = rows;
        if (plain.recurrent) |*state| state.commit(ids.len - 1, ids.len);
        return logits;
    }

    /// A greedy step whose frame is submitted before the token of the step
    /// ahead of it is read: the host encodes step N+1 while the device runs
    /// step N, and reads N's token from a mapped slot. Each call returns the
    /// token after `ids` and leaves the next step in flight, fed with that
    /// token on the device. Null declines to the ordinary step.
    fn plainKvPipelinedStep(self: *NativeGenerationPipeline, plain: *PlainKvDecode, allocator: std.mem.Allocator, ids: []const i64, decode_state: *NativeDecodeState) !?u32 {
        const length = ids.len;
        if (plain.pending) |pending| {
            if (pending.length != length or pending.input != ids[length - 1]) {
                debugGenerationStage("plain kv pipeline miss pending_length={d} length={d} pending_input={d} last={d}", .{ pending.length, length, pending.input, ids[length - 1] });
                plain.drain(&self.cb);
            }
        }
        if (plain.pending == null) {
            const token = (try self.plainKvTokenStep(plain, allocator, .{ .id = ids[length - 1] }, length)) orelse return null;
            plain.pending = token;
        }
        const pending = plain.pending.?;
        // The step after this one writes cache row `length`, which must
        // already be reserved for the sequence.
        const manager = decode_state.kv_manager orelse return null;
        const reserved = manager.reservedTokenCapacity(plain.sequence_id) catch 0;
        var next: ?PlainKvDecode.Pending = null;
        debugGenerationStage("plain kv pipeline length={d} reserved={d}", .{ length, reserved });
        // The step at `length + 1` chooses the token after this one's: none
        // when this one is the request's last.
        if (reserved > length and length + 1 < self.plain_kv_stop_length) {
            next = self.plainKvTokenStep(plain, allocator, .{ .tensor = pending.token }, length + 1) catch |err| blk: {
                if (err == error.PlanDiverged) break :blk null;
                return err;
            };
        }
        // The step ahead has finished once its successor was handed over;
        // without one, wait for it here.
        if (next == null) try plain.plan.waitSubmitted();
        plain.pending = null;
        defer pending.release(&self.cb);
        const value = self.cb.decoderRuntimeStagedToken(pending.slot) orelse {
            if (next) |step| {
                plain.plan.waitSubmitted() catch {};
                step.release(&self.cb);
            }
            return error.InvalidModelOutput;
        };
        if (!(value >= 0) or value >= @as(f32, @floatFromInt(self.gpt_config.vocab_size))) return error.InvalidModelOutput;
        const token: u32 = @intFromFloat(value);
        if (next) |step| {
            var ahead = step;
            ahead.input = token;
            plain.pending = ahead;
        }
        plain.cache.positions = length;
        return token;
    }

    /// Record and submit one pipelined greedy step at cache row `length - 1`,
    /// attending over `length` rows. The frame copies its token into the
    /// next token slot; null when it could not (the step is dropped).
    fn plainKvTokenStep(self: *NativeGenerationPipeline, plain: *PlainKvDecode, allocator: std.mem.Allocator, input: gpt_arch.StepInput, length: usize) !?PlainKvDecode.Pending {
        const plan = plain.plan;
        try plan.setPipelined(true);
        plain.cache.positions = length - 1;
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = length, .query_sequence_len = 1, .kv_sequence_len = length, .plain_kv = &plain.cache, .plain_recurrent = if (plain.recurrent) |*state| state else null, .position_delta = plain.position_delta };
        var forward = plan.backend();
        const slot = plain.next_slot;
        // A host id goes up as the same kind of token tensor a step chooses,
        // so every step makes one call sequence and one recording guides all.
        const uploaded: ?ops.CT = switch (input) {
            .id => |id| uploaded: {
                const value = std.math.cast(i32, id) orelse return null;
                break :uploaded (try self.cb.fromConstantBytes(std.mem.asBytes(&value), .i32, &.{1})) orelse return null;
            },
            .tensor => null,
        };
        defer if (uploaded) |tensor| self.cb.free(tensor);
        const fed = uploaded orelse input.tensor;
        const segments = self.cb.vtable.regions.plan_segment.begin != null;
        if (segments and plain.step_token == null) {
            const zero: i32 = 0;
            plain.step_token = (try self.cb.fromConstantBytes(std.mem.asBytes(&zero), .i32, &.{1})) orelse return null;
        }
        // A host id goes into the step token; a step's own token is there
        // already (moved after the step that chose it, below).
        if (segments and fed != plain.step_token.?) {
            if (!try self.cb.copyElements(&.{ .dst = plain.step_token.?, .dst_first = 0, .src = fed, .src_first = 0, .count = 1 })) return null;
        }
        const source = if (segments) plain.step_token.? else fed;
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            plan.beginStepShifted(plan_mod.key("gpt-plain-token-step", &.{plain.recurrentParity(length - 1)}), length - 1, length, plain.position_delta);
            const guided_before = plan.stats.guided_forwards;
            const failure: anyerror = blk: {
                const step_input: gpt_arch.StepInput = .{ .tensor = plan.adoptAs(source, 1) catch |err| break :blk err };
                defer forward.free(step_input.tensor);
                const chosen = (gpt_arch.forwardGreedyTokenTensor(&forward, allocator, self.gpt_config, step_input, length, &ctx, self.plannedStepFusedHead()) catch |err| break :blk err) orelse {
                    debugGenerationStage("plain kv pipeline declined: no device token at length={d}", .{length});
                    plan.abandon();
                    _ = plan.takeTokenStaged();
                    return null;
                };
                plan.stageToken(chosen, slot) catch |err| {
                    forward.free(chosen);
                    break :blk err;
                };
                const detached = plan.detach(chosen) catch |err| {
                    forward.free(chosen);
                    break :blk err;
                };
                // On a backend that relaunches segments, the token moves into
                // the step token behind this step and its place is freed
                // before the forward ends, so it does not outlive the
                // forward and the arena plans it like every other place.
                var moved = true;
                const token = if (segments) step: {
                    moved = self.cb.copyElements(&.{ .dst = plain.step_token.?, .dst_first = 0, .src = detached, .src_first = 0, .count = 1 }) catch false;
                    self.cb.free(detached);
                    break :step plain.step_token.?;
                } else detached;
                plan.end() catch |err| {
                    if (!segments) self.cb.free(token);
                    break :blk err;
                };
                if (!moved) {
                    plan.waitSubmitted() catch {};
                    _ = plan.takeTokenStaged();
                    return null;
                }
                if (!plan.takeTokenStaged()) {
                    // The token's frame did not carry the copy (the step ran
                    // unframed); this step cannot be pipelined.
                    plain.pipeline_unguided = plan.stats.guided_forwards == guided_before;
                    debugGenerationStage("plain kv pipeline declined: token not staged at length={d} unguided={}", .{ length, plain.pipeline_unguided });
                    plan.waitSubmitted() catch {};
                    if (!segments) self.cb.free(token);
                    return null;
                }
                plain.next_slot = (slot + 1) % 2;
                return .{ .token = token, .slot = slot, .length = length, .input = if (input == .id) input.id else -1, .owned = !segments };
            };
            plan.abandon();
            _ = plan.takeTokenStaged();
            if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt < plain_kv_assumed_retries) continue;
            debugGenerationStage("plain kv pipelined step failed at length={d}: {s}", .{ length, @errorName(failure) });
            return failure;
        }
    }

    fn plainKvForward(self: *NativeGenerationPipeline, forward: *const ComputeBackend, allocator: std.mem.Allocator, ids: []const i64, ctx: *const gpt_arch.DecodeContext, greedy: bool) !PlainKvOutput {
        if (!greedy) return .{ .logits = try gpt_arch.forward(forward, allocator, self.gpt_config, ids, 1, 1, ctx) };
        // The head and argmax as the fused entry the eager decode takes, or
        // the device token choice, then one id read back after the frame:
        // the step's choice records with it and relaunches.
        if (ids.len == 1 and (self.plannedStepFusedHead() or self.plannedStepDeviceToken())) if (plan_mod.PlanCompute.fromBackend(forward)) |plan| {
            if (try gpt_arch.forwardGreedyTokenTensor(forward, allocator, self.gpt_config, .{ .id = ids[0] }, 1, ctx, self.plannedStepFusedHead())) |chosen| {
                const token = plan.detach(chosen) catch |err| {
                    forward.free(chosen);
                    return err;
                };
                defer self.cb.free(token);
                const value = try gpt_arch.resolveGreedyDeviceTokenTensor(&self.cb, allocator, token);
                if (value >= self.gpt_config.vocab_size) return error.InvalidModelOutput;
                return .{ .token = @intCast(value) };
            }
        };
        const logits = try gpt_arch.forwardLogitsTensor(forward, allocator, self.gpt_config, ids, 1, 1, ctx);
        defer forward.free(logits);
        const vocab = self.gpt_config.vocab_size;
        if (try forward.argmaxRowsSuppress(logits, 0, 1, vocab, self.gpt_config.suppressTokenIds(), allocator)) |picked| {
            defer allocator.free(picked);
            if (picked.len != 1) return error.UnexpectedOutputShape;
            return .{ .token = picked[0] };
        }
        const values = try forward.toFloat32(logits, allocator);
        gpt_arch.applyFinalLogitSoftcapInPlace(self.gpt_config, values);
        return .{ .logits = values };
    }

    fn physicalDecoder(self: *NativeGenerationPipeline) decoder_forward.Runtime {
        return .{
            .context = self.graphExecutionContext(),
            .graph_cache = self.graph_cache,
            .io = self.io,
            .replay_fallbacks = &decoder_runtime_debug_stats.replay_last_logits_fallbacks,
        };
    }

    fn graphExecutionContext(self: *NativeGenerationPipeline) graph_mod.execution.Context {
        return .{
            .cleanup_owner = self.execution_cleanup_owner,
            .request_finish = self.request_finish,
            .allocator = self.allocator,
            .cb = &self.cb,
            .gpt_config = &self.gpt_config,
            .weight_semantics = .traced_decoder,
            .execution_control = self.execution_control,
            .model_dir = self.model_dir,
            .artifact_dir = self.artifact_dir,
            .pjrt_client = self.pjrt_client,
            .pjrt_parameter_store = if (self.session) |session| @import("../architectures/session_factory.zig").getPjrtParameterStore(session) else null,
            .pjrt_precision = self.pjrt_precision orelse (if (self.session) |session| @import("../architectures/session_factory.zig").getPjrtPrecision(session) else null) orelse .f32,
            .session = self.session,
            .diagnostics_binding = self.diagnostics_binding,
            .kv_dtype = self.kv_dtype,
            .shared_moe_cache = self.shared_moe_cache,
            .device_mesh = self.device_mesh,
            .parallel_config = self.parallel_config,
            .compiled_partition_backend = self.compiled_partition_backend,
            .compiled_attachment_target = self.compiled_attachment_target,
        };
    }

    pub fn graphWeight(self: *NativeGenerationPipeline, name: []const u8) !ops.CT {
        const context = self.graphExecutionContext();
        return context.graphWeight(name);
    }

    /// Speculative decoding: use `draft_pipeline` to propose `k` candidate
    /// tokens, then verify them against the target model in one forward pass.
    ///
    /// Returns the number of accepted tokens (0..k+1, where k+1 means all
    /// drafts matched and the target model provided the bonus k+1-th token).
    /// The accepted tokens are written into `token_ids[seq_len..]` and
    /// `seq_len` is advanced accordingly.
    fn speculativeDecode(
        self: *NativeGenerationPipeline,
        draft_pipeline: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: *usize,
        decode_state: *NativeDecodeState,
        draft_decode_state: *NativeDecodeState,
        config: GenerationConfig,
        k: usize,
        remaining_generation_tokens: usize,
        penalty_state: *SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
    ) !SpeculativeRoundResult {
        const allocator = self.allocator;
        if (decode_state == draft_decode_state) return error.InvalidSpeculativeState;
        const round_start = seq_len.*;
        var target_decoder = self.physicalDecoder();
        var draft_decoder = draft_pipeline.physicalDecoder();
        const target_start = decode_state.total_tokens;
        const draft_start = draft_decode_state.total_tokens;
        errdefer target_decoder.abortSuffix(decode_state, target_start) catch platform.inference_process_supervisor.restartWorker();
        errdefer draft_decoder.abortSuffix(draft_decode_state, draft_start) catch platform.inference_process_supervisor.restartWorker();
        var round_penalties = try penalty_state.clone(allocator);
        defer round_penalties.deinit(allocator);

        // --- Draft phase: generate K candidate tokens autoregressively ---
        var draft_tokens: [16]i64 = undefined;
        const actual_k = @min(k, 16);
        var draft_count: usize = 0;

        try setWorkloadProfileRegime(&self.cb, .speculative_draft);
        try setWorkloadProfileRegime(&draft_pipeline.cb, .speculative_draft);

        for (0..actual_k) |di| {
            _ = di;
            // Run draft model forward on the last token
            const draft_seq = seq_len.* + draft_count;
            var draft_logits = try draft_decoder.speculativeDraftLogits(token_ids, draft_seq, draft_decode_state);
            defer draft_logits.deinit();

            // Greedy proposal remains task policy; the runtime selects the
            // physical query and returns its last logical vocabulary row.
            const draft_token = activations.argmax(draft_logits.last());

            draft_tokens[draft_count] = @intCast(draft_token);
            token_ids[seq_len.* + draft_count] = @intCast(draft_token);
            draft_count += 1;

            // Advance draft KV cache
            try draft_decoder.appendGenerated(draft_decode_state, 1);
        }

        if (draft_count == 0) return .{
            .drafted = 0,
            .matched_drafts = 0,
            .accepted = 0,
            .correction_added = false,
            .had_bonus = false,
            .hit_eos = false,
            .hit_grammar_stop = false,
        };

        try setWorkloadProfileRegime(&self.cb, .speculative_verify);

        // --- Verify phase: run target model on all draft positions at once ---
        // We need logits for positions seq_len-1 .. seq_len+draft_count-1
        // (seq_len-1 gives us the logit that should predict token_ids[seq_len],
        //  and so on through seq_len+draft_count-1 which predicts the bonus token)
        const verify_seq = seq_len.* + draft_count;

        var target_logits = try target_decoder.speculativeVerificationLogits(token_ids, verify_seq, draft_count, decode_state);
        defer target_logits.deinit();

        const verify_result = try self.acceptVerifiedDraftTokens(
            token_ids,
            seq_len.*,
            draft_tokens[0..draft_count],
            target_logits.values,
            target_logits.query_rows,
            config,
            &round_penalties,
            token_table,
            json_grammar,
            gbnf_grammar,
            shouldAcceptSpeculativeBonus(true, draft_count, remaining_generation_tokens),
            null,
        );
        const matched_drafts = verify_result.matched_drafts;
        const accepted = verify_result.accepted;
        const hit_eos = verify_result.hit_eos;
        const hit_grammar_stop = verify_result.hit_grammar_stop;
        const correction_added = verify_result.correction_added;
        const had_bonus = verify_result.had_bonus;

        // Roll back to the matched draft prefix. Any correction token or bonus
        // token must be materialized separately because the verify pass only
        // wrote KV for the actual draft inputs it consumed.
        if (matched_drafts > draft_count) return error.InvalidSpeculativeState;
        try target_decoder.truncateTo(decode_state, target_start + matched_drafts);
        try draft_decoder.truncateTo(draft_decode_state, draft_start + matched_drafts);

        if (correction_added or had_bonus) {
            const accepted_seq_len = seq_len.* + accepted;
            try target_decoder.materializeAcceptedTokenKv(token_ids, accepted_seq_len, decode_state);
            try draft_decoder.materializeAcceptedTokenKv(token_ids, accepted_seq_len, draft_decode_state);
        }

        try penalty_state.noteTokens(allocator, token_ids[round_start..][0..accepted]);
        seq_len.* += accepted;

        return .{
            .drafted = draft_count,
            .matched_drafts = matched_drafts,
            .accepted = accepted,
            .correction_added = correction_added,
            .had_bonus = had_bonus,
            .hit_eos = hit_eos,
            .hit_grammar_stop = hit_grammar_stop,
        };
    }

    fn speculativeDecodeGemma4Mtp(
        self: *NativeGenerationPipeline,
        draft_pipeline: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: *usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        k: usize,
        remaining_generation_tokens: usize,
        penalty_state: *SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
        mtp_activation: *Gemma4MtpActivationState,
        mtp_profile: *MtpProfileStats,
    ) !SpeculativeRoundResult {
        const allocator = self.allocator;
        const round_start = seq_len.*;
        var round_penalties = try penalty_state.clone(allocator);
        defer round_penalties.deinit(allocator);

        const round_policy = speculative_activation.RoundPolicy.configured();
        const defer_materialize = round_policy.defer_materialize;
        const entry_pending = mtp_activation.pendingCount();
        try mtp_activation.validateKvTokensInSync(decode_state, seq_len.*);

        var draft_tokens: [16]i64 = undefined;
        var draft_source_tokens: [16]i64 = undefined;
        var assistant_total_sequence_lens: [16]usize = undefined;
        var draft_logit_sources: [16]gemma4_mtp.DraftLogitSource = undefined;
        const actual_k = @min(k, 16);
        var draft_count: usize = 0;
        try setWorkloadProfileRegime(&self.cb, .speculative_draft);
        try setWorkloadProfileRegime(&draft_pipeline.cb, .speculative_draft);
        const position_mode = gemma4MtpPositionMode();
        const hidden_source = gemma4MtpTargetHiddenSource();
        const concat_order = gemma4_mtp.concatOrderFromEnv();
        const kv_donor_mode = gemma4_mtp.kvDonorModeFromEnv();
        const mtp_top_k = gemma4MtpTopKDiagnosticCount();
        const use_greedy_device_verifier = self.shouldUseGemma4MtpGreedyDeviceVerifier(config, token_table, json_grammar, gbnf_grammar, mtp_top_k);
        const canonical_materialize_available = gemma4MtpActiveMaterializeEnabled() and
            hidden_source == .final and
            self.cb.kind() == .metal;
        const cached_first_target_choice = if (use_greedy_device_verifier and decode_state.kvView() != null and gemma4MtpCachedFirstChoiceAllowed(actual_k, canonical_materialize_available))
            mtp_activation.cached_target_choice
        else
            null;
        // A pending round must take the full non-cached verify shape: its row 0
        // is the pending token, which the cached fast path would never forward.
        if (entry_pending != 0 and cached_first_target_choice != null) return error.InvalidSpeculativeState;
        const use_resident_draft =
            mtp_activation.residentReady() and
            gemma4_mtp.deviceResidentDraftAllowed(mtp_top_k) and
            use_greedy_device_verifier and
            speculative_activation.residentDraftSupported(draft_pipeline.cb.kind());
        if (!use_resident_draft and mtp_activation.host == null) return error.MissingGemma4MtpActivation;
        const seed_requested = platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_SEED_CACHED_TARGET", false) and
            actual_k == 2 and use_resident_draft and !defer_materialize and
            !gemma4MtpAdaptiveKEnabled() and position_mode == .target_constant and
            hidden_source == .final and mtp_top_k == 0 and canonical_materialize_available;
        const seed_cached_target = seed_requested and cached_first_target_choice != null and
            gemma4MtpCachedTargetSeedAllowed(actual_k, mtp_activation.cached_choice_matches_activation, use_resident_draft, defer_materialize);

        var draft_round = mtp_activation.beginRound(self.physicalDecoder(), draft_pipeline.physicalDecoder(), defer_materialize);
        defer draft_round.deinit();

        if (seed_cached_target) {
            const seed = cached_first_target_choice.?;
            draft_tokens[0] = @intCast(seed);
            token_ids[seq_len.*] = @intCast(seed);
            draft_source_tokens[0] = token_ids[seq_len.* - 1];
            assistant_total_sequence_lens[0] = gemma4MtpAssistantTotalSequenceLen(position_mode, seq_len.*, 0);
            draft_logit_sources[0] = .cached_target;
            draft_count = 1;
            if (mtp_profile.enabled) mtp_profile.cached_target_seeds += 1;
        }
        for (0..actual_k - draft_count) |_| {
            const source_token = token_ids[seq_len.* + draft_count - 1];
            const assistant_total_sequence_len = gemma4MtpAssistantTotalSequenceLen(position_mode, seq_len.*, draft_count);
            const assistant_ctx = gemma4MtpAssistantDecodeContext(decode_state, position_mode, seq_len.*, draft_count);
            const draft_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
            const target_embedding_on_draft = if (use_resident_draft)
                try self.cachedMtpDraftTargetEmbedding(draft_pipeline, mtp_activation, source_token, mtp_profile)
            else
                null;
            const draft_step = try draft_round.step(.{
                .index = draft_count,
                .token_id = source_token,
                .decode_context = &assistant_ctx,
                .resident = use_resident_draft,
                .target_embedding_on_draft = target_embedding_on_draft,
                .debug_top_k = mtp_top_k,
                .profile_enabled = mtp_profile.enabled,
                .profile_sync = mtp_profile.sync_enabled,
            });
            if (mtp_profile.enabled) {
                mtp_profile.draft_steps += 1;
                if (use_resident_draft) {
                    mtp_profile.resident_draft_steps += 1;
                } else {
                    mtp_profile.host_draft_steps += 1;
                }
                mtp_profile.draft_token_ns +|= mtpProfileElapsedNs(true, self.io, draft_started_at);
                accumulateMtpDraftStageProfile(mtp_profile, draft_step.profile);
            }
            draft_tokens[draft_count] = @intCast(draft_step.token);
            draft_source_tokens[draft_count] = source_token;
            assistant_total_sequence_lens[draft_count] = assistant_total_sequence_len;
            draft_logit_sources[draft_count] = draft_step.logit_source;
            token_ids[seq_len.* + draft_count] = @intCast(draft_step.token);
            draft_count += 1;
            if (draft_count == 1) {
                if (cached_first_target_choice) |cached_choice| {
                    if (draft_step.token != @as(usize, @intCast(cached_choice))) break;
                }
            }
        }
        if (enableGemma4MtpDebug()) {
            std.debug.print("gemma4_mtp_debug: seq={d} source={d} position_mode={s} hidden_source={s} concat_order={s} kv_donor_mode={s} topk={d} drafted", .{
                seq_len.*,
                token_ids[seq_len.* - 1],
                position_mode.name(),
                hidden_source.name(),
                concat_order.name(),
                kv_donor_mode.name(),
                mtp_top_k,
            });
            for (draft_tokens[0..draft_count]) |draft_token| {
                std.debug.print(" {d}", .{draft_token});
            }
            std.debug.print("\n", .{});
            for (0..draft_count) |idx| {
                const total = assistant_total_sequence_lens[idx];
                std.debug.print(
                    "gemma4_mtp_debug: draft index={d} source={d} assistant_total={d} assistant_position={d} logit_source={s}\n",
                    .{
                        idx,
                        draft_source_tokens[idx],
                        total,
                        if (total > 0) total - 1 else 0,
                        draft_logit_sources[idx].name(),
                    },
                );
            }
        }

        if (draft_count == 0) return .{
            .drafted = 0,
            .matched_drafts = 0,
            .accepted = 0,
            .correction_added = false,
            .had_bonus = false,
            .hit_eos = false,
            .hit_grammar_stop = false,
        };

        try setWorkloadProfileRegime(&self.cb, .speculative_verify);

        const verify_seq = seq_len.* + draft_count;
        var target_decoder = self.physicalDecoder();
        var verification = try target_decoder.beginPredictorVerification(decode_state, verify_seq, draft_count, entry_pending, cached_first_target_choice != null);
        errdefer verification.abort(&target_decoder, mtp_activation.pendingCount()) catch platform.inference_process_supervisor.restartWorker();
        mtp_activation.cached_target_choice = null;
        const verify_len = verification.logical_rows;
        const target_query_len = verification.query_rows;
        const target_ctx = verification.context;
        const verify_start = verification.input_start;

        var verify_result: SpeculativeVerificationResult = undefined;
        var next_cached_target_choice: ?u32 = null;
        var next_cached_choice_matches_activation = false;
        const accept_bonus = shouldAcceptSpeculativeBonus(
            gemma4MtpAcceptBonusEnabled(self.cb.kind()),
            draft_count,
            remaining_generation_tokens,
        );
        var used_cached_first_reject = false;
        if (cached_first_target_choice) |cached_choice| {
            if (try self.rejectMtpDraftFromCachedFirstChoice(
                token_ids,
                seq_len.*,
                draft_tokens[0..draft_count],
                cached_choice,
                config,
            )) |cached_reject| {
                verify_result = cached_reject;
                used_cached_first_reject = true;
            }
        }
        if (use_greedy_device_verifier and !used_cached_first_reject) {
            var used_fused_verify = false;
            // A cached k=1 match has already been target-verified for its
            // first choice. Advance that accepted token through the same
            // one-row frame as ordinary greedy decode so its next choice and
            // hidden state cannot drift from target-only generation.
            if (cached_first_target_choice) |cached_choice| {
                if (draft_count == 1 and target_query_len == 1) {
                    const verify_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                    var canonical_decoder = self.physicalDecoder();
                    const canonical_result = try canonical_decoder.materializeMtpCanonicalHidden(
                        token_ids,
                        verify_seq,
                        &target_ctx,
                        hidden_source,
                    );
                    {
                        var canonical_hidden = canonical_result;
                        defer canonical_hidden.deinit();
                        mtp_activation.notePendingKvWritten();

                        const next_choice = canonical_hidden.greedy_token_id orelse
                            try canonical_decoder.greedyTargetChoiceFromFinalHiddenDevice(canonical_hidden.hidden) orelse
                            return error.UnsupportedBackend;
                        const combined_choices = [2]u32{ cached_choice, next_choice };
                        if (verify_len != combined_choices.len) return error.InvalidSpeculativeState;
                        verify_result = try self.acceptVerifiedDraftTokenChoicesGreedy(
                            token_ids,
                            seq_len.*,
                            draft_tokens[0..draft_count],
                            &combined_choices,
                            &round_penalties,
                            accept_bonus,
                            config,
                        );
                        if (mtp_profile.sync_enabled) self.cb.evalTensor(canonical_hidden.hidden) catch {};
                        if (mtp_profile.enabled) {
                            mtp_profile.target_verify_calls += 1;
                            mtp_profile.target_verify_rows += 1;
                            mtp_profile.target_verify_argmax_calls += 1;
                            mtp_profile.target_verify_argmax_rows += 1;
                            mtp_profile.target_verify_argmax_syncs += 1;
                            mtp_profile.target_choice_downloads += 1;
                            mtp_profile.target_verify_ns +|= mtpProfileElapsedNs(true, self.io, verify_started_at);
                        }
                        if (!verify_result.correction_added and !verify_result.had_bonus and verify_result.accepted == 1) {
                            next_cached_target_choice = next_choice;
                        }

                        if (verify_result.accepted > 0 and
                            !verify_result.hit_eos and
                            !verify_result.hit_grammar_stop and
                            !verify_result.correction_added and
                            !verify_result.had_bonus)
                        {
                            const activation_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                            try draft_round.captureDevice(canonical_hidden.hiddenRows(), 0, hidden_source, use_resident_draft, mtp_profile.sync_enabled);
                            if (mtp_profile.enabled) {
                                mtp_profile.activation_copies += 1;
                                mtp_profile.accepted_hidden_reuse_rows += 1;
                                mtp_profile.activation_copy_ns +|= mtpProfileElapsedNs(true, self.io, activation_started_at);
                            }
                        }
                        used_fused_verify = true;
                    }
                }
            }
            if (!used_fused_verify) {
                const verify_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                const target_lm_rows = verification.forward_rows;
                const logit_base_row = target_query_len - target_lm_rows;
                const suppress_token_ids = self.gpt_config.suppressTokenIds();
                var target_hidden = try target_decoder.forwardPredictorHidden(&verification, token_ids, hidden_source);
                defer target_hidden.deinit();
                var prepared_tail_choices = target_hidden.prepared_tail_choices;
                target_hidden.prepared_tail_choices = null;
                target_hidden.choices_allocator = null;
                defer if (prepared_tail_choices) |choices| allocator.free(choices);
                mtp_activation.notePendingKvWritten();

                const verify_trace = enableGemma4MtpVerifyTrace();
                const tail_trace_started_at = mtpProfileTimestamp(verify_trace, self.io);
                var tail_trace = decoder_forward.HeadPreparationTrace{ .started_at = tail_trace_started_at };
                var numerical = self.physicalDecoder();
                var head = try numerical.prepareHeadRows(&target_hidden, logit_base_row, target_lm_rows, if (verify_trace) &tail_trace else null);
                defer head.deinit();
                const trace_slice_us = tail_trace.slice_us;
                const trace_lmw_us = tail_trace.weight_us;
                if (cached_first_target_choice) |cached_choice| {
                    const target_tail_choices = try numerical.requireHeadChoices(&head, target_lm_rows, suppress_token_ids, &prepared_tail_choices);
                    defer allocator.free(target_tail_choices);
                    if (verify_trace) {
                        const argmax_done_us = @divTrunc(mtpProfileElapsedNs(true, self.io, tail_trace_started_at), std.time.ns_per_us);
                        std.debug.print(
                            "mtp-verify-tail-trace: rows={d} slice_us={d} lmw_us={d} argmax_done_us={d}\n",
                            .{ target_lm_rows, trace_slice_us, trace_lmw_us, argmax_done_us },
                        );
                    }
                    if (target_tail_choices.len < target_lm_rows) return error.InvalidTensorShape;
                    var combined_choices_buf: [17]u32 = undefined;
                    if (verify_len > combined_choices_buf.len) return error.InvalidSpeculativeK;
                    combined_choices_buf[0] = cached_choice;
                    for (target_tail_choices[0..target_lm_rows], 0..) |choice, idx| {
                        combined_choices_buf[idx + 1] = choice;
                    }
                    const combined_choices = combined_choices_buf[0..verify_len];
                    verify_result = try self.acceptVerifiedDraftTokenChoicesGreedy(
                        token_ids,
                        seq_len.*,
                        draft_tokens[0..draft_count],
                        combined_choices,
                        &round_penalties,
                        accept_bonus,
                        config,
                    );
                    if (mtp_profile.sync_enabled) {
                        self.cb.evalTensor(target_hidden.hidden) catch {};
                        if (target_hidden.pre_norm_hidden) |pre_norm| self.cb.evalTensor(pre_norm) catch {};
                    }
                    if (mtp_profile.enabled) {
                        mtp_profile.target_verify_calls += 1;
                        mtp_profile.target_verify_rows += target_query_len;
                        mtp_profile.target_verify_argmax_calls += 1;
                        mtp_profile.target_verify_argmax_rows += verify_len;
                        mtp_profile.target_verify_argmax_batched_calls += 1;
                        mtp_profile.target_verify_argmax_syncs += 1;
                        mtp_profile.target_choice_downloads += 1;
                        mtp_profile.target_verify_ns +|= mtpProfileElapsedNs(true, self.io, verify_started_at);
                    }
                    if (!verify_result.correction_added and !verify_result.had_bonus and verify_result.accepted > 0 and verify_result.accepted < verify_len) {
                        next_cached_target_choice = combined_choices[verify_result.accepted];
                    }

                    if (verify_result.accepted > 0 and
                        !verify_result.hit_eos and
                        !verify_result.hit_grammar_stop and
                        !verify_result.correction_added and
                        !verify_result.had_bonus)
                    {
                        const row = logit_base_row + verify_result.accepted - 1;
                        const activation_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                        try draft_round.captureDevice(target_hidden.hiddenRows(), row, hidden_source, use_resident_draft, mtp_profile.sync_enabled);
                        if (mtp_profile.enabled) {
                            mtp_profile.activation_copies += 1;
                            mtp_profile.accepted_hidden_reuse_rows += 1;
                            mtp_profile.activation_copy_ns +|= mtpProfileElapsedNs(true, self.io, activation_started_at);
                        }
                    }
                    used_fused_verify = true;
                } else if (prepared_tail_choices == null and round_policy.dedicated_verify) {
                    // The dedicated-runtime verify commit recomputes lm_head
                    // logits internally through the dense fallback weight;
                    // when the prepared-slot argmax already produced the
                    // choices, the plain accept path below consumes them at a
                    // fraction of the cost.
                    var eos_token_ids_buf: [1 + gpt_mod.max_extra_eos_token_ids]i32 = @as([(1 + gpt_mod.max_extra_eos_token_ids)]i32, @splat(-1));
                    var eos_token_ids_len: usize = 0;
                    if (!config.ignore_eos and self.gpt_config.eos_token_id >= 0) {
                        eos_token_ids_buf[eos_token_ids_len] = self.gpt_config.eos_token_id;
                        eos_token_ids_len += 1;
                    }
                    if (!config.ignore_eos) {
                        for (self.gpt_config.extra_eos_token_ids[0..self.gpt_config.extra_eos_token_ids_len]) |eos| {
                            if (eos < 0 or eos_token_ids_len >= eos_token_ids_buf.len) continue;
                            eos_token_ids_buf[eos_token_ids_len] = eos;
                            eos_token_ids_len += 1;
                        }
                    }
                    if (try numerical.verifyHeadChoices(&head, verify_len, suppress_token_ids, draft_tokens[0..draft_count], eos_token_ids_buf[0..eos_token_ids_len], accept_bonus)) |runtime_result_owned| {
                        var runtime_result = runtime_result_owned;
                        defer runtime_result.deinit(allocator);
                        verify_result = try self.acceptGemma4MtpVerifyCommitResultGreedy(
                            token_ids,
                            seq_len.*,
                            draft_tokens[0..draft_count],
                            &runtime_result,
                            &round_penalties,
                        );
                        if (mtp_profile.sync_enabled) {
                            self.cb.evalTensor(target_hidden.hidden) catch {};
                            if (target_hidden.pre_norm_hidden) |pre_norm| self.cb.evalTensor(pre_norm) catch {};
                        }
                        if (mtp_profile.enabled) {
                            mtp_profile.target_verify_calls += 1;
                            mtp_profile.target_verify_rows += target_query_len;
                            mtp_profile.target_verify_argmax_calls += 1;
                            mtp_profile.target_verify_argmax_rows += verify_len;
                            mtp_profile.target_verify_argmax_batched_calls += 1;
                            mtp_profile.target_verify_argmax_syncs += 1;
                            mtp_profile.dedicated_runtime_hits += 1;
                            if (runtime_result.compact_device_result) {
                                mtp_profile.device_verify_commit_hits += 1;
                                mtp_profile.device_verify_commit_result_downloads += 1;
                            } else {
                                mtp_profile.target_choice_downloads += 1;
                            }
                            if (runtime_result.accepted_hidden_row != null) {
                                mtp_profile.accepted_hidden_reuse_rows += 1;
                            }
                            mtp_profile.target_verify_ns +|= mtpProfileElapsedNs(true, self.io, verify_started_at);
                        }

                        if (verify_result.accepted > 0 and
                            !verify_result.hit_eos and
                            !verify_result.hit_grammar_stop and
                            !verify_result.correction_added and
                            !verify_result.had_bonus)
                        {
                            const row = logit_base_row + verify_result.accepted - 1;
                            const activation_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                            try draft_round.captureDevice(target_hidden.hiddenRows(), row, hidden_source, use_resident_draft, mtp_profile.sync_enabled);
                            if (mtp_profile.enabled) {
                                mtp_profile.activation_copies += 1;
                                mtp_profile.accepted_hidden_reuse_rows += 1;
                                mtp_profile.activation_copy_ns +|= mtpProfileElapsedNs(true, self.io, activation_started_at);
                            }
                        }
                        used_fused_verify = true;
                    } else if (mtp_profile.enabled) {
                        mtp_profile.dedicated_runtime_fallbacks += 1;
                        if (round_policy.verify_device_result) {
                            mtp_profile.device_verify_commit_fallbacks += 1;
                        }
                    }
                }
                if (!used_fused_verify) {
                    const maybe_target_choices = try numerical.headChoices(&head, verify_len, suppress_token_ids, &prepared_tail_choices);
                    if (maybe_target_choices) |target_choices| {
                        defer allocator.free(target_choices);
                        verify_result = try self.acceptVerifiedDraftTokenChoicesGreedy(
                            token_ids,
                            seq_len.*,
                            draft_tokens[0..draft_count],
                            target_choices,
                            &round_penalties,
                            accept_bonus,
                            config,
                        );
                        if (!verify_result.correction_added and !verify_result.had_bonus and verify_result.accepted > 0 and verify_result.accepted < verify_len) {
                            next_cached_target_choice = target_choices[verify_result.accepted];
                        }
                        if (mtp_profile.sync_enabled) {
                            self.cb.evalTensor(target_hidden.hidden) catch {};
                            if (target_hidden.pre_norm_hidden) |pre_norm| self.cb.evalTensor(pre_norm) catch {};
                        }
                        if (mtp_profile.enabled) {
                            mtp_profile.target_verify_calls += 1;
                            mtp_profile.target_verify_rows += target_query_len;
                            mtp_profile.target_verify_argmax_calls += 1;
                            mtp_profile.target_verify_argmax_rows += verify_len;
                            mtp_profile.target_verify_argmax_batched_calls += 1;
                            mtp_profile.target_verify_argmax_syncs += 1;
                            mtp_profile.target_choice_downloads += 1;
                            mtp_profile.target_verify_ns +|= mtpProfileElapsedNs(true, self.io, verify_started_at);
                        }

                        if (verify_result.accepted > 0 and
                            !verify_result.hit_eos and
                            !verify_result.hit_grammar_stop and
                            !verify_result.correction_added and
                            !verify_result.had_bonus)
                        {
                            const row = logit_base_row + verify_result.accepted - 1;
                            const activation_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                            try draft_round.captureDevice(target_hidden.hiddenRows(), row, hidden_source, use_resident_draft, mtp_profile.sync_enabled);
                            if (mtp_profile.enabled) {
                                mtp_profile.activation_copies += 1;
                                mtp_profile.accepted_hidden_reuse_rows += 1;
                                mtp_profile.activation_copy_ns +|= mtpProfileElapsedNs(true, self.io, activation_started_at);
                            }
                        }
                        used_fused_verify = true;
                    }
                }
                if (used_fused_verify and
                    defer_materialize and
                    round_policy.reuse_deferred_target_activation and
                    (verify_result.correction_added or verify_result.had_bonus) and
                    !verify_result.hit_eos and
                    !verify_result.hit_grammar_stop)
                {
                    // Option C: the verify already produced the target hidden
                    // that scored the pending token, so reuse it directly.
                    const activation_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                    try draft_round.captureDeferredTarget(target_hidden.hiddenRows(), .{
                        .cached_first = cached_first_target_choice != null,
                        .logit_base_row = logit_base_row,
                        .accepted = verify_result.accepted,
                        .source = hidden_source,
                        .resident = use_resident_draft,
                        .sync = mtp_profile.sync_enabled,
                    });
                    if (mtp_profile.enabled) {
                        mtp_profile.activation_copies += 1;
                        mtp_profile.accepted_hidden_reuse_rows += 1;
                        mtp_profile.activation_copy_ns +|= mtpProfileElapsedNs(true, self.io, activation_started_at);
                    }
                }
            }

            if (!used_fused_verify) {
                const verify_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                var verification_decoder = self.physicalDecoder();
                var target_result = try verification_decoder.forwardAllLogitsAndHiddenDevice(
                    token_ids[verify_start..verify_seq],
                    1,
                    verify_seq,
                    &target_ctx,
                );
                defer target_result.deinit();
                mtp_activation.notePendingKvWritten();

                verify_result = try self.acceptVerifiedDraftTokensGreedyDevice(
                    token_ids,
                    seq_len.*,
                    draft_tokens[0..draft_count],
                    &target_result,
                    target_query_len,
                    &round_penalties,
                    accept_bonus,
                    mtp_profile,
                    config,
                );
                if (mtp_profile.sync_enabled) {
                    self.cb.evalTensor(target_result.logits) catch {};
                    self.cb.evalTensor(target_result.hidden) catch {};
                }
                if (mtp_profile.enabled) {
                    mtp_profile.target_verify_calls += 1;
                    mtp_profile.target_verify_rows += target_query_len;
                    mtp_profile.target_verify_ns +|= mtpProfileElapsedNs(true, self.io, verify_started_at);
                }

                if (verify_result.accepted > 0 and
                    !verify_result.hit_eos and
                    !verify_result.hit_grammar_stop and
                    !verify_result.correction_added and
                    !verify_result.had_bonus)
                {
                    const row = verify_result.accepted - 1;
                    const activation_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                    try draft_round.captureDevice(target_result.hiddenRows(), row, hidden_source, use_resident_draft, mtp_profile.sync_enabled);
                    if (mtp_profile.enabled) {
                        mtp_profile.activation_copies += 1;
                        mtp_profile.accepted_hidden_reuse_rows += 1;
                        mtp_profile.activation_copy_ns +|= mtpProfileElapsedNs(true, self.io, activation_started_at);
                    }
                }
            }
        } else if (!used_cached_first_reject) {
            const verify_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
            var verification_decoder = self.physicalDecoder();
            var target_result = try verification_decoder.forwardAllLogitsAndHiddenHost(
                token_ids[verify_start..verify_seq],
                1,
                verify_seq,
                &target_ctx,
            );
            defer target_result.deinit();
            mtp_activation.notePendingKvWritten();

            const parity_trace: ?MtpParityTrace = if (mtp_top_k > 0)
                .{
                    .top_k = mtp_top_k,
                    .assistant_logits = draft_round.logits[0..draft_count],
                    .assistant_total_sequence_lens = assistant_total_sequence_lens[0..draft_count],
                    .source_tokens = draft_source_tokens[0..draft_count],
                    .logit_sources = draft_logit_sources[0..draft_count],
                    .hidden_source = hidden_source,
                    .concat_order = concat_order,
                    .kv_donor_mode = kv_donor_mode,
                }
            else
                null;

            verify_result = try self.acceptVerifiedDraftTokens(
                token_ids,
                seq_len.*,
                draft_tokens[0..draft_count],
                target_result.logits,
                target_query_len,
                config,
                &round_penalties,
                token_table,
                json_grammar,
                gbnf_grammar,
                accept_bonus,
                parity_trace,
            );
            if (mtp_profile.enabled) {
                mtp_profile.target_verify_calls += 1;
                mtp_profile.target_verify_rows += target_query_len;
                mtp_profile.target_verify_ns +|= mtpProfileElapsedNs(true, self.io, verify_started_at);
            }

            if (verify_result.accepted > 0 and
                !verify_result.hit_eos and
                !verify_result.hit_grammar_stop and
                !verify_result.correction_added and
                !verify_result.had_bonus)
            {
                const row = verify_result.accepted - 1;
                const activation_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                try draft_round.captureAllHost(&target_result, row, hidden_source);
                if (mtp_profile.enabled) {
                    mtp_profile.activation_copies += 1;
                    mtp_profile.accepted_hidden_reuse_rows += 1;
                    mtp_profile.activation_copy_ns +|= mtpProfileElapsedNs(true, self.io, activation_started_at);
                }
            }
        }

        const matched_drafts = verify_result.matched_drafts;
        const accepted = verify_result.accepted;
        if (mtp_profile.enabled and verify_result.bonus_skipped) {
            mtp_profile.bonus_skips += 1;
        }
        if (mtp_profile.enabled) {
            if (verify_result.correction_added or verify_result.had_bonus) {
                mtp_profile.commit_forwards_required += 1;
            } else if (verify_result.accepted > 0) {
                mtp_profile.commit_forwards_avoided += 1;
            }
        }
        try verification.commitMatched(&target_decoder, matched_drafts);

        if (verify_result.correction_added or verify_result.had_bonus) {
            if (defer_materialize) {
                // Fold: leave the committed token un-forwarded. The next
                // round's verify prepends it as row 0 (the non-cached verify
                // shape) and the suffix write materializes its KV. Draft
                // quality only (the verify still decides every token): the
                // next round drafts without the committed token's donor KV
                // row. The target verify activation above is preferred; this
                // retained assistant-chain activation is its fallback.
                if (draft_round.next_device == null and draft_round.next_host == null) {
                    const step_index = if (verify_result.correction_added) matched_drafts else draft_count - 1;
                    try draft_round.retainStep(step_index, use_resident_draft);
                }
                next_cached_target_choice = null;
                try mtp_activation.notePendingUnmaterialized();
                if (mtp_profile.enabled) {
                    mtp_profile.deferred_materializations += 1;
                }
            } else {
                const accepted_seq_len = seq_len.* + accepted;
                const materialization_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
                const hidden_only_materialize = gemma4MtpHiddenOnlyMaterializeEnabled();
                const have_predictor_activation = draft_round.next_device != null or draft_round.next_host != null;
                if (have_predictor_activation and !(seed_requested and use_resident_draft and !defer_materialize)) {
                    var accepted_decoder = self.physicalDecoder();
                    next_cached_target_choice = try accepted_decoder.materializeAcceptedTokenKvForMtp(token_ids, accepted_seq_len, decode_state, hidden_source);
                } else {
                    next_cached_target_choice = try draft_round.materializeNext(token_ids, accepted_seq_len, decode_state, hidden_source, use_resident_draft, mtp_profile.sync_enabled);
                    next_cached_choice_matches_activation = next_cached_target_choice != null;
                }
                if (mtp_profile.enabled) {
                    mtp_profile.materializations += 1;
                    if (verify_result.correction_added) {
                        mtp_profile.correction_materializations += 1;
                    } else if (verify_result.had_bonus) {
                        mtp_profile.bonus_materializations += 1;
                    }
                    if (hidden_only_materialize) {
                        mtp_profile.materialization_hidden_only_hits += 1;
                    } else {
                        mtp_profile.materialization_hidden_only_fallbacks += 1;
                    }
                    mtp_profile.materialization_ns +|= mtpProfileElapsedNs(true, self.io, materialization_started_at);
                }
            }
        }

        draft_round.publishActivation();
        mtp_activation.cached_target_choice = next_cached_target_choice;
        mtp_activation.cached_choice_matches_activation = next_cached_choice_matches_activation;
        seq_len.* += accepted;
        try mtp_activation.validateKvTokensInSync(decode_state, seq_len.*);
        try penalty_state.noteTokens(allocator, token_ids[round_start..seq_len.*]);

        return .{
            .drafted = draft_count,
            .matched_drafts = matched_drafts,
            .accepted = accepted,
            .correction_added = verify_result.correction_added,
            .had_bonus = verify_result.had_bonus,
            .hit_eos = verify_result.hit_eos,
            .hit_grammar_stop = verify_result.hit_grammar_stop,
            .mtp_quality = verify_result.mtp_quality,
        };
    }

    const SampleOutcome = struct {
        token: usize,
        grammar_complete: bool,
    };

    /// A Gemma 4 assistant drafting in the target's plan
    /// (`planned_speculation`): its weights served by the target's backend,
    /// and the activation that feeds the next round's first draft, on the
    /// target's backend.
    const PlannedMtp = struct {
        assistant: planned_speculation.Assistant,
        /// The hidden row that chose the newest token; null until the first
        /// round (one without drafts) gives it.
        activation: ?ops.CT,
        /// `ANTFLY_INFERENCE_SPECULATION_CHECK_ROWS` ran on a round.
        checked_rows: bool = false,
        /// The round launched behind the last one, predicted to follow it
        /// keeping every draft; its frame may still be in flight.
        pending: ?PendingRound = null,
        /// Alternates the token slots of rounds in flight.
        parity: usize = 0,
        /// Rounds launched behind another that held, and that did not.
        pipeline_hits: usize = 0,
        pipeline_misses: usize = 0,
    };

    /// Whether planned rounds can run pipelined on `cb`: a round's frame is
    /// submitted before the one ahead of it is read, as planned greedy
    /// steps are (`PlainKvDecode.pipelines`).
    fn pipelinedRounds(cb: *const ComputeBackend, config: GenerationConfig) bool {
        return PlainKvDecode.pipelines(cb, false) and !config.speculation_unpipelined;
    }

    /// Plain planned steps inside speculative decode: the newest token
    /// (`token_ids[seq_len - 1]`, chosen by the prefill or a round) is in the
    /// sequence but, straight after the prefill, not yet accounted in its KV;
    /// a round accounts it before it writes the row, and plain steps, which
    /// account the token after each one they choose, would otherwise run one
    /// row past the sequence's reserved capacity (KvCapacityTooSmall).
    fn accountNewestForPlainSteps(decode_state: *NativeDecodeState, seq_len: usize) !void {
        if (decode_state.total_tokens + 1 == seq_len) try decode_state.appendGeneratedToken();
        if (decode_state.total_tokens != seq_len) return error.InvalidSpeculativeState;
    }

    const PendingRound = struct {
        round: planned_speculation.Round,
        k: usize,
        start: usize,
        /// Its inputs, held until its frame has finished: the round ahead's
        /// last choice and a view of the row that chose it.
        newest: ops.CT,
        activation: ops.CT,
    };

    /// Free a pending round once its frame has finished, and give back the
    /// rows it accounted.
    fn dropPendingRound(self: *NativeGenerationPipeline, planned: *PlannedMtp, plan: *plan_mod.PlanCompute, decode_state: *NativeDecodeState) void {
        var pending = planned.pending orelse return;
        planned.pending = null;
        plan.waitSubmitted() catch {};
        planned_speculation.discard(&self.cb, &pending.round);
        self.cb.free(pending.newest);
        self.cb.free(pending.activation);
        decode_state.truncateTokens(pending.k + 1) catch platform.inference_process_supervisor.restartWorker();
    }

    /// Speculative rounds take planned draft and verify steps where the
    /// target decodes through planned steps (`plainKvEnabled`) and the
    /// request is plain greedy text that forces speculation
    /// (`plannedRoundsRequested`).
    fn plannedSpeculationServes(
        self: *const NativeGenerationPipeline,
        config: GenerationConfig,
        decode_state: *const NativeDecodeState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *const ?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*const grammar_mod.GbnfGrammar,
    ) bool {
        if (!plannedRoundsRequested(config)) return false;
        const draft_config = self.draft_gpt_config orelse return false;
        if (!draft_config.gemma4_mtp_assistant) return false;
        if (self.cb.kind() != .metal and self.cb.kind() != .cuda) return false;
        if (!isPureGreedyConfig(config) or config.grammar != null or token_table != null or json_grammar.* != null or gbnf_grammar != null) return false;
        if (config.kv_cache_mode == .select_v1 or self.compiledWholeModel() or !self.plainKvEnabled()) return false;
        return decode_state.kv_manager != null and decode_state.sequence_id != null and decode_state.pool_id != null and
            (decode_state.qwen3vl_mrope_position_delta orelse 0) == 0;
    }

    fn makePlannedMtp(
        self: *NativeGenerationPipeline,
        draft_cb: *const ops.ComputeBackend,
        draft_config: gpt_mod.Config,
        seed: *const speculative_activation.State,
    ) !?PlannedMtp {
        const allocator = self.allocator;
        const mapped = try gemma4_mtp.assistantConfigForTarget(self.gpt_config, draft_config);
        if (!try self.cb.attachCompanionWeights(planned_speculation.companion_prefix, draft_cb)) return null;
        const backbone: usize = self.gpt_config.hidden_size;
        const assistant = planned_speculation.Assistant.init(mapped, gemma4_mtp.screenedHead(draft_config));
        // The seed is the prompt's last hidden row, on the assistant's
        // backend or the host; the round reads it on the target's. Without
        // one, the first round verifies the newest token alone.
        if (seed.device == null and seed.host == null) return .{ .assistant = assistant, .activation = null };
        const values = if (seed.device) |device| try draft_cb.toFloat32(device, allocator) else try allocator.dupe(f32, seed.host.?);
        defer allocator.free(values);
        if (values.len != backbone) return error.InvalidTensorShape;
        return .{
            .assistant = assistant,
            .activation = try self.cb.fromFloat32Shape(values, &.{ 1, @intCast(backbone) }),
        };
    }

    /// One speculative round as planned steps: `k` planned draft steps on
    /// the assistant's backend, then one planned verify step of `k + 1`
    /// rows on the target's. Keeps the decode state's token count equal to
    /// `seq_len` (the newest token's row is reserved, written by the next
    /// verify).
    /// Diagnosis: one assistant step from the same inputs on the target's
    /// backend (companion weights) and on the assistant's own backend, both
    /// reading the rows before `start`.
    fn compareCompanionDraft(self: *NativeGenerationPipeline, planned: *PlannedMtp, plain: *PlainKvDecode, decode_state: *NativeDecodeState, newest: i64, start: usize) !void {
        const allocator = self.allocator;
        const activation = planned.activation orelse return;
        const draft_cb = self.draft_cb orelse return error.MissingDraftModel;
        const backbone: usize = self.gpt_config.hidden_size;
        const embed_w = try gpt_arch.getEmbeddingWeight(&self.cb, self.gpt_config);
        defer self.cb.free(embed_w);
        const embedded = try self.cb.embeddingLookup(embed_w, &.{newest}, 1, backbone);
        const scaled = try gpt_arch.maybeScaleTokenEmbeddings(&self.cb, allocator, self.gpt_config, embedded, 1, backbone);
        defer self.cb.free(scaled);
        const on_target = try planned_speculation.debugDraftToken(&self.cb, allocator, self.gpt_config, &planned.assistant, &plain.cache, start, start, scaled, activation);
        var plain_assistant = planned.assistant;
        plain_assistant.config.weight_prefix = "";
        plain_assistant.name_prefix = "";
        const manager = decode_state.kv_manager orelse return error.InvalidPagedKvState;
        var draft_view = (try gpt_arch.PlainKvCache.initPaged(&draft_cb, allocator, &self.gpt_config, manager, decode_state.kv_storage, decode_state.sequence_id.?, decode_state.pool_id.?, .{})) orelse return error.UnsupportedOperation;
        defer draft_view.deinit(&draft_cb);
        const emb_d = (try draft_cb.copyTensorFromBackend(&self.cb, scaled)) orelse return error.UnsupportedBackend;
        defer draft_cb.free(emb_d);
        const act_d = (try draft_cb.copyTensorFromBackend(&self.cb, activation)) orelse return error.UnsupportedBackend;
        defer draft_cb.free(act_d);
        const on_draft = try planned_speculation.debugDraftToken(&draft_cb, allocator, self.gpt_config, &plain_assistant, &draft_view, start, start, emb_d, act_d);
        std.debug.print("speculation compare start={d} source={d}: target backend token={d} norm={d:.4}; assistant backend token={d} norm={d:.4}\n", .{ start, newest, on_target.token, on_target.norm, on_draft.token, on_draft.norm });
    }

    fn speculativeDecodeGemma4MtpPlanned(
        self: *NativeGenerationPipeline,
        planned: *PlannedMtp,
        token_ids: []i64,
        seq_len: *usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        k: usize,
        remaining: usize,
        penalty_state: *SamplingPenaltyState,
        /// The adaptive draft length: with it, the round after this one is
        /// launched before this one is read (`pipelinedRounds`).
        policy: ?*speculative_round.Adaptive,
    ) !SpeculativeRoundResult {
        const allocator = self.allocator;
        if (remaining == 0) return error.InvalidSpeculativeState;
        const start = seq_len.* - 1;
        const plain = try self.plainKvState(decode_state, seq_len.*);
        const suppress = self.gpt_config.suppressTokenIds();
        var count: usize = undefined;
        var preappend = false;
        var launched: planned_speculation.Round = undefined;
        if (planned.pending) |pending| {
            // Launched behind the last round, which kept every draft: its
            // rows (the newest token and its drafts) are accounted.
            planned.pending = null;
            if (pending.start != start or decode_state.total_tokens != seq_len.* + pending.k) return error.InvalidSpeculativeState;
            self.cb.free(pending.newest);
            self.cb.free(pending.activation);
            launched = pending.round;
            count = pending.k;
            preappend = count > 0;
        } else {
            count = if (planned.activation == null) 0 else @min(@min(k, planned_speculation.maxDrafts(self.gpt_config)), remaining - 1);
            if (start + count + 1 > token_ids.len) return error.InvalidSpeculativeState;
            if (decode_state.total_tokens + 1 == seq_len.*) try decode_state.appendGeneratedToken();
            if (decode_state.total_tokens != seq_len.*) return error.InvalidSpeculativeState;
            plain.drain(&self.cb);
            try plain.plan.setPipelined(policy != null and pipelinedRounds(&self.cb, config));
            if (platform.env.getenvBool("ANTFLY_INFERENCE_SPECULATION_COMPARE_DRAFT")) self.compareCompanionDraft(planned, plain, decode_state, token_ids[start], start) catch |err| std.debug.print("speculation compare failed: {s}\n", .{@errorName(err)});

            // The verify writes rows start..start+count: account them first, as
            // the paged views read through the sequence's token count, and give
            // back the rejected ones after.
            preappend = count > 0 and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_SPECULATION_PREAPPEND", true);
            if (preappend) try decode_state.appendGeneratedTokens(count);
            const slot_base = if (plain.plan.pipelined) planned_speculation.roundSlotBase(planned.parity) else null;
            planned.parity +%= 1;
            launched = planned_speculation.launch(plain.plan, &self.cb, allocator, &self.gpt_config, &planned.assistant, &plain.cache, .{ .id = token_ids[start] }, start, count, planned.activation, suppress, slot_base) catch |err| {
                if (preappend) decode_state.truncateTokens(count) catch platform.inference_process_supervisor.restartWorker();
                return err;
            };
        }
        var launched_live = true;
        errdefer if (launched_live) {
            plain.plan.waitSubmitted() catch {};
            planned_speculation.discard(&self.cb, &launched);
        };

        // The next round, launched now as if this one keeps every draft:
        // the host encodes it while the device runs this one.
        const next_start = start + count + 1;
        const after = remaining -| (count + 1);
        const next_k: usize = if (policy) |adaptive| if (plain.plan.pipelined and launched.staged and preappend and after > 1 and
            next_start + after <= token_ids.len)
            @min(@min(adaptive.choose(after), planned_speculation.maxDrafts(self.gpt_config)), after - 1)
        else
            0 else 0;
        if (next_k > 0) launch_next: {
            const inputs = (planned_speculation.predictedNext(&self.cb, allocator, self.gpt_config, &launched, count) catch break :launch_next) orelse break :launch_next;
            // The next round's rows: its newest token (this round's last
            // choice) and its drafts.
            decode_state.appendGeneratedTokens(next_k + 1) catch {
                self.cb.free(inputs.activation);
                break :launch_next;
            };
            const slot_base = planned_speculation.roundSlotBase(planned.parity);
            planned.parity +%= 1;
            const next = planned_speculation.launch(plain.plan, &self.cb, allocator, &self.gpt_config, &planned.assistant, &plain.cache, .{ .device = inputs.newest }, next_start, next_k, inputs.activation, suppress, slot_base) catch |err| {
                self.cb.free(inputs.activation);
                decode_state.truncateTokens(next_k + 1) catch platform.inference_process_supervisor.restartWorker();
                if (err == error.PlanDiverged) break :launch_next;
                return err;
            };
            // The newest token stays the device's until the next round's
            // frame has finished.
            launched.choice_tokens[count] = null;
            planned.pending = .{ .round = next, .k = next_k, .start = next_start, .newest = inputs.newest, .activation = inputs.activation };
        }
        // The next round's frame waited for this one's before it went to the
        // device; without one, wait here.
        if (planned.pending == null and plain.plan.pipelined) try plain.plan.waitSubmitted();
        launched_live = false;
        const verified = planned_speculation.finish(&self.cb, allocator, self.gpt_config, &launched, count) catch |err| {
            self.dropPendingRound(planned, plain.plan, decode_state);
            return err;
        };
        if (planned.activation) |t| self.cb.free(t);
        planned.activation = verified.activation;
        if (count + 1 >= 5 and !planned.checked_rows and platform.env.getenvBool("ANTFLY_INFERENCE_SPECULATION_CHECK_ROWS")) {
            planned.checked_rows = true;
            var row_ids: [planned_speculation.max_rows]i64 = undefined;
            row_ids[0] = token_ids[start];
            for (0..count) |i| row_ids[i + 1] = verified.drafts[i];
            planned_speculation.checkRows(&self.cb, allocator, self.gpt_config, &plain.cache, row_ids[0 .. count + 1], start) catch |err| std.debug.print("speculation check rows failed: {s}\n", .{@errorName(err)});
        }
        for (0..count) |i| token_ids[seq_len.* + i] = verified.drafts[i];
        if (enableGemma4MtpDebug()) {
            std.debug.print("gemma4_mtp_debug: planned round start={d} source={d} drafts=", .{ start, token_ids[start] });
            for (verified.drafts[0..count]) |draft| std.debug.print(" {d}", .{draft});
            std.debug.print(" choices=", .{});
            for (verified.choices[0 .. count + 1]) |choice| std.debug.print(" {d}", .{choice});
            std.debug.print(" matched={d}\n", .{verified.matched});
        }
        var round_penalties = try penalty_state.clone(allocator);
        defer round_penalties.deinit(allocator);
        const result = self.acceptVerifiedDraftTokenChoicesGreedy(token_ids, seq_len.*, verified.drafts[0..count], verified.choices[0 .. count + 1], &round_penalties, true, config) catch |err| {
            self.dropPendingRound(planned, plain.plan, decode_state);
            return err;
        };
        if (!result.hit_eos and result.matched_drafts != verified.matched) {
            self.dropPendingRound(planned, plain.plan, decode_state);
            return error.InvalidSpeculativeState;
        }

        // The pending round holds if this one kept every draft and the
        // target's token after them: then its rows follow this round's.
        const ahead: usize = if (planned.pending) |pending| ahead: {
            if (!result.hit_eos and result.accepted == count + 1) break :ahead pending.k;
            self.dropPendingRound(planned, plain.plan, decode_state);
            break :ahead 0;
        } else 0;
        if (planned.pending == null) {
            planned.pipeline_misses += @intFromBool(next_k > 0);
            const accounted: usize = if (preappend) count else 0;
            if (result.accepted > accounted) {
                try decode_state.appendGeneratedTokens(result.accepted - accounted);
            } else if (result.accepted < accounted) {
                try decode_state.truncateTokens(accounted - result.accepted);
            }
        } else planned.pipeline_hits += 1;
        if (decode_state.total_tokens != seq_len.* + result.accepted + ahead) return error.InvalidSpeculativeState;
        plain.cache.positions = seq_len.* + result.accepted - 1;
        const round_start = seq_len.*;
        seq_len.* += result.accepted;
        try penalty_state.noteTokens(allocator, token_ids[round_start..seq_len.*]);
        return .{
            .drafted = count,
            .matched_drafts = result.matched_drafts,
            .accepted = result.accepted,
            .correction_added = result.correction_added,
            .had_bonus = result.had_bonus,
            .hit_eos = result.hit_eos,
            .hit_grammar_stop = false,
            .mtp_quality = result.mtp_quality,
        };
    }

    const SpeculativeRoundResult = struct {
        drafted: usize,
        matched_drafts: usize,
        accepted: usize,
        correction_added: bool,
        had_bonus: bool,
        hit_eos: bool,
        hit_grammar_stop: bool,
        mtp_quality: MtpQualityStats = .{},
    };

    const SpeculativeVerificationResult = struct {
        matched_drafts: usize,
        accepted: usize,
        hit_eos: bool,
        hit_grammar_stop: bool,
        correction_added: bool,
        had_bonus: bool,
        bonus_skipped: bool = false,
        mtp_quality: MtpQualityStats = .{},
    };

    fn shouldUseGemma4MtpGreedyDeviceVerifier(
        self: *const NativeGenerationPipeline,
        config: GenerationConfig,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *const ?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*const grammar_mod.GbnfGrammar,
        mtp_top_k: usize,
    ) bool {
        if (!speculative_activation.residentDraftSupported(self.cb.kind())) return false;
        if (self.graph_cache != null or self.compiled_partition_backend != null) return false;
        if (mtp_top_k != 0) return false;
        if (!isPureGreedyConfig(config)) return false;
        if (config.grammar != null) return false;
        if (token_table != null or json_grammar.* != null or gbnf_grammar != null) return false;
        if (!gpt_arch.canUseFastGreedyArgmaxForConfig(self.gpt_config)) return false;
        return true;
    }

    fn rejectMtpDraftFromCachedFirstChoice(
        self: *const NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: usize,
        draft_tokens: []const i64,
        cached_choice: u32,
        config: GenerationConfig,
    ) !?SpeculativeVerificationResult {
        if (draft_tokens.len == 0) return null;
        const first_draft_raw = draft_tokens[0];
        if (first_draft_raw < 0) return error.InvalidModelOutput;
        const first_draft: usize = @intCast(first_draft_raw);
        const target_choice: usize = @intCast(cached_choice);
        if (target_choice == first_draft) return null;
        if (seq_len >= token_ids.len) return error.InvalidTensorShape;

        const hit_eos = self.shouldStopOnEos(config, target_choice, false);
        if (!hit_eos) token_ids[seq_len] = @intCast(cached_choice);
        return .{
            .matched_drafts = 0,
            .accepted = @intFromBool(!hit_eos),
            .hit_eos = hit_eos,
            .hit_grammar_stop = false,
            .correction_added = !hit_eos,
            .had_bonus = false,
            .bonus_skipped = false,
            .mtp_quality = classifyGemma4MtpMismatchWithoutTargetLogits(first_draft_raw, target_choice),
        };
    }

    fn acceptVerifiedDraftTokensGreedyDevice(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: usize,
        draft_tokens: []const i64,
        target_result: *const ForwardAllWithHiddenDevice,
        target_query_len: usize,
        round_penalties: *SamplingPenaltyState,
        accept_bonus: bool,
        mtp_profile: *MtpProfileStats,
        config: GenerationConfig,
    ) !SpeculativeVerificationResult {
        const verify_len = draft_tokens.len + 1;
        if (target_query_len < verify_len or target_result.rows < target_query_len) return error.InvalidTensorShape;
        const logit_base_row = target_query_len - verify_len;
        var numerical = self.physicalDecoder();
        const batched_choices = try numerical.greedyLogitRows(target_result.logits, logit_base_row, verify_len);
        defer if (batched_choices) |choices| self.allocator.free(choices);
        if (batched_choices != null and mtp_profile.enabled) {
            mtp_profile.target_verify_argmax_calls += 1;
            mtp_profile.target_verify_argmax_rows += verify_len;
            mtp_profile.target_verify_argmax_batched_calls += 1;
            mtp_profile.target_verify_argmax_syncs += 1;
            mtp_profile.target_choice_downloads += 1;
        }

        if (batched_choices) |choices| {
            return try self.acceptVerifiedDraftTokenChoicesGreedy(
                token_ids,
                seq_len,
                draft_tokens,
                choices,
                round_penalties,
                accept_bonus,
                config,
            );
        }

        var fallback_choices_buf: [17]u32 = undefined;
        if (verify_len > fallback_choices_buf.len) return error.InvalidSpeculativeK;
        for (0..verify_len) |i| {
            if (mtp_profile.enabled) {
                mtp_profile.target_verify_argmax_calls += 1;
                mtp_profile.target_verify_argmax_rows += 1;
                mtp_profile.target_verify_argmax_syncs += 1;
                mtp_profile.target_choice_downloads += 1;
            }
            fallback_choices_buf[i] = @intCast(try numerical.greedyLogitRow(target_result, logit_base_row + i));
        }
        return try self.acceptVerifiedDraftTokenChoicesGreedy(
            token_ids,
            seq_len,
            draft_tokens,
            fallback_choices_buf[0..verify_len],
            round_penalties,
            accept_bonus,
            config,
        );
    }

    fn acceptVerifiedDraftTokenChoicesGreedy(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: usize,
        draft_tokens: []const i64,
        target_choices: []const u32,
        round_penalties: *SamplingPenaltyState,
        accept_bonus: bool,
        config: GenerationConfig,
    ) !SpeculativeVerificationResult {
        const verify_len = draft_tokens.len + 1;
        if (target_choices.len < verify_len) return error.InvalidTensorShape;
        var matched_drafts: usize = 0;
        var accepted: usize = 0;
        var hit_eos = false;
        var correction_added = false;
        var mtp_quality = MtpQualityStats{};

        for (0..draft_tokens.len) |i| {
            const target_choice = @as(usize, @intCast(target_choices[i]));
            debugGemma4Mtp("verify_device index={d} draft={d} target={d}", .{
                i,
                draft_tokens[i],
                target_choice,
            });

            if (target_choice == @as(usize, @intCast(draft_tokens[i]))) {
                if (self.shouldStopOnEos(config, target_choice, false)) {
                    hit_eos = true;
                    break;
                }
                matched_drafts += 1;
                accepted += 1;
                try round_penalties.noteToken(self.allocator, draft_tokens[i]);
            } else {
                mtp_quality.merge(classifyGemma4MtpMismatchWithoutTargetLogits(draft_tokens[i], target_choice));
                if (self.shouldStopOnEos(config, target_choice, false)) {
                    hit_eos = true;
                } else {
                    token_ids[seq_len + matched_drafts] = @intCast(target_choice);
                    accepted = matched_drafts + 1;
                    correction_added = true;
                }
                break;
            }
        }

        const can_bonus = matched_drafts == draft_tokens.len and !hit_eos;
        var had_bonus = false;
        const bonus_skipped = can_bonus and !accept_bonus;
        if (can_bonus and accept_bonus) {
            const bonus_token = @as(usize, @intCast(target_choices[draft_tokens.len]));
            debugGemma4Mtp("bonus_device index={d} target={d}", .{
                draft_tokens.len,
                bonus_token,
            });

            if (self.shouldStopOnEos(config, bonus_token, false)) {
                hit_eos = true;
            } else {
                token_ids[seq_len + accepted] = @intCast(bonus_token);
                accepted += 1;
                had_bonus = true;
            }
        }

        return .{
            .matched_drafts = matched_drafts,
            .accepted = accepted,
            .hit_eos = hit_eos,
            .hit_grammar_stop = false,
            .correction_added = correction_added,
            .had_bonus = had_bonus,
            .bonus_skipped = bonus_skipped,
            .mtp_quality = mtp_quality,
        };
    }

    fn acceptGemma4MtpVerifyCommitResultGreedy(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: usize,
        draft_tokens: []const i64,
        runtime_result: *const ops.Gemma4MtpVerifyCommitResult,
        round_penalties: *SamplingPenaltyState,
    ) !SpeculativeVerificationResult {
        const verify_len = draft_tokens.len + 1;
        const has_target_choices = runtime_result.target_choices.len != 0;
        if (has_target_choices and runtime_result.target_choices.len < verify_len) return error.InvalidTensorShape;
        if (!has_target_choices and !runtime_result.compact_device_result) return error.InvalidTensorShape;
        if (runtime_result.matched_drafts > draft_tokens.len) return error.InvalidTensorShape;
        if (runtime_result.accepted > verify_len) return error.InvalidTensorShape;
        if (runtime_result.correction_added and runtime_result.had_bonus) return error.InvalidSpeculativeState;
        if (runtime_result.correction_added) {
            if (runtime_result.accepted != runtime_result.matched_drafts + 1) return error.InvalidSpeculativeState;
        } else if (runtime_result.had_bonus) {
            if (runtime_result.matched_drafts != draft_tokens.len) return error.InvalidSpeculativeState;
            if (runtime_result.accepted != draft_tokens.len + 1) return error.InvalidSpeculativeState;
        } else {
            if (runtime_result.accepted != runtime_result.matched_drafts) return error.InvalidSpeculativeState;
        }
        if (runtime_result.bonus_skipped and
            (runtime_result.correction_added or runtime_result.had_bonus or runtime_result.matched_drafts != draft_tokens.len))
        {
            return error.InvalidSpeculativeState;
        }
        if (runtime_result.accepted_hidden_row) |row| {
            if (row >= verify_len) return error.InvalidTensorShape;
            if (runtime_result.correction_added or runtime_result.had_bonus) return error.InvalidSpeculativeState;
            if (runtime_result.accepted == 0 or row != runtime_result.accepted - 1) return error.InvalidSpeculativeState;
        }

        var matched_drafts = runtime_result.matched_drafts;
        var accepted = runtime_result.accepted;
        var correction_added = runtime_result.correction_added;
        var had_bonus = runtime_result.had_bonus;
        if (runtime_result.hit_eos) {
            if (accepted == 0) return error.InvalidSpeculativeState;
            accepted -= 1;
            if (correction_added) {
                correction_added = false;
            } else if (had_bonus) {
                had_bonus = false;
            } else {
                if (matched_drafts == 0) return error.InvalidSpeculativeState;
                matched_drafts -= 1;
            }
        }

        var mtp_quality = MtpQualityStats{};
        for (0..matched_drafts) |i| {
            if (draft_tokens[i] < 0) return error.InvalidModelOutput;
            if (has_target_choices and runtime_result.target_choices[i] != @as(u32, @intCast(draft_tokens[i]))) return error.InvalidSpeculativeState;
            try round_penalties.noteToken(self.allocator, draft_tokens[i]);
        }

        if (runtime_result.correction_added) {
            if (runtime_result.matched_drafts >= draft_tokens.len) return error.InvalidSpeculativeState;
            if (draft_tokens[runtime_result.matched_drafts] < 0) return error.InvalidModelOutput;
            const target_choice = if (has_target_choices)
                @as(usize, @intCast(runtime_result.target_choices[runtime_result.matched_drafts]))
            else
                @as(usize, @intCast(runtime_result.correction_token orelse return error.InvalidSpeculativeState));
            if (correction_added) token_ids[seq_len + matched_drafts] = @intCast(target_choice);
            mtp_quality.merge(classifyGemma4MtpMismatchWithoutTargetLogits(
                draft_tokens[runtime_result.matched_drafts],
                target_choice,
            ));
        }

        if (had_bonus) {
            if (runtime_result.matched_drafts != draft_tokens.len) return error.InvalidSpeculativeState;
            const bonus_token = if (has_target_choices)
                @as(usize, @intCast(runtime_result.target_choices[draft_tokens.len]))
            else
                @as(usize, @intCast(runtime_result.bonus_token orelse return error.InvalidSpeculativeState));
            token_ids[seq_len + draft_tokens.len] = @intCast(bonus_token);
        }

        return .{
            .matched_drafts = matched_drafts,
            .accepted = accepted,
            .hit_eos = runtime_result.hit_eos,
            .hit_grammar_stop = false,
            .correction_added = correction_added,
            .had_bonus = had_bonus,
            .bonus_skipped = runtime_result.bonus_skipped,
            .mtp_quality = mtp_quality,
        };
    }

    fn sampleNextToken(
        self: *NativeGenerationPipeline,
        logits: []const f32,
        config: GenerationConfig,
        penalty_state: *const SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
    ) !SampleOutcome {
        const has_grammar = json_grammar.* != null or gbnf_grammar != null;
        if (config.token_observer != null and !has_grammar) return error.TokenEvidenceRequiresGrammar;
        const suppress_token_ids = self.gpt_config.suppressTokenIds();
        const needs_mutable_logits = has_grammar or suppress_token_ids.len > 0;
        const working_logits = if (needs_mutable_logits)
            try self.allocator.dupe(f32, logits)
        else
            @constCast(logits);
        defer if (needs_mutable_logits) self.allocator.free(working_logits);

        if (has_grammar) {
            try self.applyGrammarMask(working_logits, token_table, json_grammar, gbnf_grammar);
        }
        applySuppressTokenMask(working_logits, suppress_token_ids);

        const next_token = sample(working_logits, config, penalty_state, self.allocator);
        if (config.token_observer) |observer| {
            // Evidence is the finite grammar-constrained model distribution,
            // before temperature/top-k sampling (including at temperature 0).
            // The sampler applies penalties on its own copy; mirror those
            // adjustments for the observed decoder scores after sampling.
            if (hasSamplingPenalties(config) and !penalty_state.isEmpty()) applyRepetitionPenalties(working_logits, penalty_state, config);
            try observer.record(observer.ptr, token_table orelse return error.TokenEvidenceRequiresGrammar, working_logits, @intCast(next_token));
        }
        const grammar_complete = if (has_grammar)
            try self.advanceGrammarWithToken(next_token, token_table, json_grammar, gbnf_grammar)
        else
            false;

        return .{
            .token = next_token,
            .grammar_complete = grammar_complete,
        };
    }

    const applySuppressTokenMask = activations.applySuppressTokenMask;

    fn isSuppressedToken(token_id: u32, token_ids: []const i32) bool {
        return decoder_forward.isSuppressedToken(token_id, token_ids);
    }

    fn acceptVerifiedDraftTokens(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: usize,
        draft_tokens: []const i64,
        target_logits: []const f32,
        target_query_len: usize,
        config: GenerationConfig,
        round_penalties: *SamplingPenaltyState,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
        accept_bonus: bool,
        mtp_parity_trace: ?MtpParityTrace,
    ) !SpeculativeVerificationResult {
        const vocab_size = self.gpt_config.vocab_size;
        const verify_len = draft_tokens.len + 1;
        const logit_base_offset = (target_query_len - verify_len) * vocab_size;

        var matched_drafts: usize = 0;
        var accepted: usize = 0;
        var hit_eos = false;
        var hit_grammar_stop = false;
        var correction_added = false;
        var mtp_quality = MtpQualityStats{};

        for (0..draft_tokens.len) |i| {
            const pos_offset = logit_base_offset + i * vocab_size;
            const pos_logits = target_logits[pos_offset..][0..vocab_size];
            const outcome = try self.sampleNextToken(
                pos_logits,
                config,
                round_penalties,
                token_table,
                json_grammar,
                gbnf_grammar,
            );
            const target_choice = outcome.token;
            debugGemma4MtpLogitChoice("verify", i, pos_logits, draft_tokens[i], target_choice);
            debugGemma4Mtp("verify index={d} draft={d} target={d}", .{
                i,
                draft_tokens[i],
                target_choice,
            });
            if (mtp_parity_trace) |trace| {
                debugGemma4MtpParityTrace(trace, i, pos_logits, draft_tokens[i], target_choice);
            }

            if (target_choice == @as(usize, @intCast(draft_tokens[i]))) {
                if (self.shouldStopOnEos(config, target_choice, false)) {
                    hit_eos = true;
                    break;
                }
                matched_drafts += 1;
                accepted += 1;
                try round_penalties.noteToken(self.allocator, draft_tokens[i]);
                if (outcome.grammar_complete) {
                    hit_grammar_stop = true;
                    break;
                }
            } else {
                mtp_quality.merge(classifyGemma4MtpMismatch(mtp_parity_trace, i, pos_logits, draft_tokens[i], target_choice));
                if (self.shouldStopOnEos(config, target_choice, false)) {
                    hit_eos = true;
                } else {
                    token_ids[seq_len + matched_drafts] = @intCast(target_choice);
                    accepted = matched_drafts + 1;
                    correction_added = true;
                }
                if (outcome.grammar_complete) {
                    hit_grammar_stop = true;
                }
                break;
            }
        }

        const can_bonus = matched_drafts == draft_tokens.len and !hit_eos and !hit_grammar_stop;
        var had_bonus = false;
        const bonus_skipped = can_bonus and !accept_bonus;
        if (can_bonus and accept_bonus) {
            const bonus_offset = logit_base_offset + draft_tokens.len * vocab_size;
            const bonus_logits = target_logits[bonus_offset..][0..vocab_size];
            const outcome = try self.sampleNextToken(
                bonus_logits,
                config,
                round_penalties,
                token_table,
                json_grammar,
                gbnf_grammar,
            );
            const bonus_token = outcome.token;
            debugGemma4MtpLogitChoice("bonus", draft_tokens.len, bonus_logits, null, bonus_token);
            debugGemma4Mtp("bonus index={d} target={d}", .{
                draft_tokens.len,
                bonus_token,
            });

            if (self.shouldStopOnEos(config, bonus_token, false)) {
                hit_eos = true;
            } else {
                token_ids[seq_len + accepted] = @intCast(bonus_token);
                accepted += 1;
                had_bonus = true;
            }
            if (outcome.grammar_complete) {
                hit_grammar_stop = true;
            }
        }

        return .{
            .matched_drafts = matched_drafts,
            .accepted = accepted,
            .hit_eos = hit_eos,
            .hit_grammar_stop = hit_grammar_stop,
            .correction_added = correction_added,
            .had_bonus = had_bonus,
            .bonus_skipped = bonus_skipped,
            .mtp_quality = mtp_quality,
        };
    }

    fn applyGrammarMask(
        self: *NativeGenerationPipeline,
        logits: []f32,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *const ?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*const grammar_mod.GbnfGrammar,
    ) !void {
        if (json_grammar.* != null) {
            const mask = if (token_table) |tt|
                try json_grammar.*.?.allowedTokenMaskFast(self.allocator, tt, self.gpt_config.vocab_size)
            else
                try json_grammar.*.?.allowedTokenMask(self.allocator, self.tokenizer, self.gpt_config.vocab_size);
            defer self.allocator.free(mask);
            try self.finishGrammarMask(mask, json_grammar.*.?.isComplete());
            grammar_mod.JsonGrammar.applyMask(mask, logits);
        } else if (gbnf_grammar) |gg| {
            const mask = if (token_table) |tt|
                try gg.allowedTokenMaskFast(self.allocator, tt, self.gpt_config.vocab_size)
            else
                try gg.allowedTokenMask(self.allocator, self.tokenizer, self.gpt_config.vocab_size);
            defer self.allocator.free(mask);
            try self.finishGrammarMask(mask, try gg.isComplete());
            grammar_mod.GbnfGrammar.applyMask(mask, logits);
        }
    }

    // End tokens are legal only after a complete grammar match. Never sample
    // an all-negative-infinity distribution, including an empty-language mask.
    fn finishGrammarMask(self: *NativeGenerationPipeline, mask: []bool, complete: bool) !void {
        const primary = self.gpt_config.eos_token_id;
        if (primary >= 0 and primary < mask.len) mask[@intCast(primary)] = complete;
        for (self.gpt_config.extra_eos_token_ids[0..self.gpt_config.extra_eos_token_ids_len]) |eos| {
            if (eos >= 0 and eos < mask.len) mask[@intCast(eos)] = complete;
        }
        if (std.mem.indexOfScalar(bool, mask, true) == null) return error.GrammarNoValidToken;
    }

    fn advanceGrammarWithToken(
        self: *NativeGenerationPipeline,
        token_id: usize,
        token_table: ?*const grammar_mod.TokenByteTable,
        json_grammar: *?grammar_mod.JsonGrammar,
        gbnf_grammar: ?*grammar_mod.GbnfGrammar,
    ) !bool {
        const at_start = if (json_grammar.*) |jg| jg.at_start else if (gbnf_grammar) |gg| gg.at_start else return false;
        const decoded = if (token_table == null)
            try self.tokenizer.decodeToken(self.allocator, @intCast(token_id), at_start)
        else
            null;
        defer if (decoded) |bytes| self.allocator.free(bytes);
        const token_bytes = if (token_table) |table| table.getTokenBytesAtPosition(token_id, at_start) else decoded.?;

        if (json_grammar.* != null) json_grammar.*.?.advance(token_bytes);
        if (gbnf_grammar) |gg| try gg.advance(token_bytes);

        if (json_grammar.* != null) return json_grammar.*.?.isComplete();
        if (gbnf_grammar) |gg| return gg.isComplete();
        return false;
    }

    /// Flush a pending unmaterialized token (defer-materialize fold) before
    /// entering any decode path that assumes decode_state.total_tokens ==
    /// seq_len — e.g. the mid-generation standardDecode fallbacks. Restores
    /// exactly the fold-off state: the token's KV written via a one-row
    /// materialize forward.
    fn flushPendingGemma4MtpMaterialize(
        self: *NativeGenerationPipeline,
        token_ids: []const i64,
        seq_len: usize,
        decode_state: *NativeDecodeState,
        mtp_activation: *Gemma4MtpActivationState,
        hidden_source: Gemma4MtpTargetHiddenSource,
        mtp_profile: *MtpProfileStats,
    ) !void {
        if (mtp_activation.pendingCount() == 0) return;
        try mtp_activation.validateKvTokensInSync(decode_state, seq_len);
        const flush_started_at = mtpProfileTimestamp(mtp_profile.enabled, self.io);
        var accepted_decoder = self.physicalDecoder();
        mtp_activation.cached_target_choice = try accepted_decoder.materializeAcceptedTokenKvForMtp(token_ids, seq_len, decode_state, hidden_source);
        mtp_activation.notePendingKvWritten();
        try mtp_activation.validateKvTokensInSync(decode_state, seq_len);
        if (mtp_profile.enabled) {
            mtp_profile.pending_flushes += 1;
            mtp_profile.materialization_ns +|= mtpProfileElapsedNs(true, self.io, flush_started_at);
        }
    }

    const MtpMaterializedHostActivation = decoder_forward.Runtime.MtpMaterializedHostActivation;

    const MtpMaterializedDeviceActivation = decoder_forward.Runtime.MtpMaterializedDeviceActivation;

    fn usesPjrtSession(self: *const NativeGenerationPipeline) bool {
        return if (self.session) |session| session.backend() == .pjrt else false;
    }

    fn encodeResidentProjected(self: *NativeGenerationPipeline, allocator: std.mem.Allocator, images: []const []const u8, limits: qwen3vl_projector.Limits) !qwen3vl_projector.ProjectedImages {
        if (self.usesPjrtSession()) return @import("../execution/media_projection.zig").patchImages(self.session.?, allocator, self.gpt_config, images, limits, self.execution_control);
        if (self.vision_publication) |publication| {
            const owner = self.execution_cleanup_owner orelse return error.MissingCurrentCleanupEpoch;
            const current = @import("../execution/cleanup_context.zig").Context{ .boundary = owner.epoch(), .operation = self.cb.operationToken() };
            const admission = qwen3vl_projector.FeaturePublicationAdmission{ .capability = try publication.bind(&self.cb, current), .expected_target = publication.target.target, .cleanup = current };
            return qwen3vl_projector.encodeProjectedImagesResidentWithPublication(&self.cb, allocator, self.gpt_config, images, limits, admission);
        }
        return qwen3vl_projector.encodeProjectedImagesResident(&self.cb, allocator, self.gpt_config, images, limits);
    }

    fn retireBatchedProjectedImages(self: *NativeGenerationPipeline, projected: *qwen3vl_projector.ProjectedImages) void {
        const device = projected.device_embeddings != null;
        var execution_scope: ?ExecutionScope = if (device) (if (self.execution_lock) |mutex| self.lockExecutionForCleanup(mutex) else null) else null;
        defer if (execution_scope) |*scope| scope.deinit();
        projected.deinitWithCleanup(.{ .boundary = if (self.execution_cleanup_owner) |owner| owner.epoch() else null, .operation = self.cb.operationToken() });
    }

    fn finishModelRuntimeRequest(self: *NativeGenerationPipeline) !void {
        const finish = self.request_finish orelse return;
        try finish.finishWithAccess(
            &self.cb,
            if (self.execution_lock) |mutex| self.executionAccess(mutex) else null,
            self.execution_cleanup_owner,
        );
    }

    /// Unset, a model whose step is its cache and nothing else takes planned
    /// steps while it has the backend to itself: a shared model's steps
    /// belong to the scheduler, which batches them across requests.
    /// A compiled whole-model runtime keeps its own KV, so its sequences'
    /// paged storage holds no rows for planned steps to read.
    fn compiledWholeModel(self: *const NativeGenerationPipeline) bool {
        return self.compiled_partition_backend != null and self.compiled_attachment_target == .whole_model and self.graph_cache != null;
    }

    /// A request that shares the model takes the planned step only where it
    /// can claim the scheduler's decode turn for each step: on Metal, whose
    /// server requests otherwise decode eagerly (about 13 against 357 tok/s
    /// on Qwen3-0.6B), and on native, whose isolated server requests share
    /// the model's execution lock. CUDA's shared requests keep one numeric
    /// path while peers come and go (cooperative decode).
    fn plainKvEnabled(self: *const NativeGenerationPipeline) bool {
        return PlainKvDecode.enabled(&self.cb, self.plannedStepServes(), self.takesStepTurns(), plannedStepsFixed(self.cb.kind(), &self.gpt_config));
    }

    /// Whether this request has the backend to itself for each planned step:
    /// it owns it outright, or it shares the model and claims the
    /// scheduler's decode turn before each step (Metal and native).
    fn takesStepTurns(self: *const NativeGenerationPipeline) bool {
        return self.execution_lock == null or
            ((self.cb.kind() == .metal or self.cb.kind() == .native) and self.scheduler != null and self.scheduler_lease != null and self.io != null);
    }

    /// Whether Qwen 3.5's prompt chunks run planned (`plannedPrefillChunk`)
    /// on a backend that offers planned chunks: its recurrent layers read
    /// and write `PlainRecurrentState`'s slot pair. They do so whether or
    /// not the sequence's steps are planned; eager steps read the state the
    /// last chunk wrote back. A backend opts in through
    /// `BackendTraits.planned_recurrent_prefill` (Metal, CUDA and native);
    /// off native, `ANTFLY_GPT_PLAIN_KV=1` turns them on and `=0` off.
    fn plannedRecurrentPrefillEnabled(self: *const NativeGenerationPipeline) bool {
        if (!self.cb.traits().planned_prefill or !gpt_arch.qwen35PlainStepServes(&self.gpt_config)) return false;
        if (!gpt_arch.PlainRecurrentState.backendSupported(&self.cb)) return false;
        if (self.cb.kind() == .native) return self.takesStepTurns();
        const choice = platform.env.getenv("ANTFLY_GPT_PLAIN_KV") orelse "";
        if (std.mem.eql(u8, choice, "0")) return false;
        if (!self.cb.traits().planned_recurrent_prefill and !std.mem.eql(u8, choice, "1")) return false;
        return self.takesStepTurns();
    }

    /// Whether a greedy planned step takes the backend's fused head and
    /// argmax (`gpt.forwardGreedyTokenTensor`): where the model's eager
    /// decode takes the same kernel, so the step's tokens are the eager
    /// decode's. Gemma 4 on CUDA: A4B, and the dense E2B and E4B, whose Q6_K
    /// head and argmax over the same q8_1 activation are one fused stage, so
    /// the step's token stays on the device and planned steps pipeline.
    fn plannedStepFusedHead(self: *const NativeGenerationPipeline) bool {
        if (self.cb.kind() != .cuda) return false;
        return gemma4_runtime.isQualifiedA4bArchitecture(self.gpt_config) or
            (self.gpt_config.family == .gemma and !self.gpt_config.usesMoe() and gpt_arch.plainKvServes(&self.gpt_config));
    }

    /// A CUDA Qwen 3.5 step (LightOnOCR-3) chooses its greedy token on the
    /// device inside the step's frame (`argmaxTokenTensor`), so the step is
    /// one submission rather than a frame and an eager argmax.
    fn plannedStepDeviceToken(self: *const NativeGenerationPipeline) bool {
        return self.cb.kind() == .cuda and self.gpt_config.family == .qwen3_5;
    }

    /// Whether this model decodes through planned steps by default
    /// (`plannedStepsRequested`). A Gemma 4 step's first recording costs
    /// about 9 ms (E2B) once per process.
    fn plannedStepServes(self: *const NativeGenerationPipeline) bool {
        const gemma_requested = plannedStepsRequested(self.cb.kind(), &self.gpt_config);
        // Qwen 3.5's step (LightOnOCR-3) is the default on Metal, where it
        // decodes 155 tok/s against the eager decode's 144 with the same
        // tokens (M4 Max, 0.8B, text and image prompts), and on CUDA for the
        // vision models, where it decodes 107 tok/s against 83 at 4,000 to
        // 7,000 tokens with the same text (GB10, 0.8B, dense page). The
        // Decider's text Qwen 3.5 on CUDA is opt-in until measured.
        // ANTFLY_GPT_PLAIN_KV_QWEN35=0/1 overrides.
        // Qwen3-VL's planned steps are qualified on Metal only.
        if (self.gpt_config.family == .qwen3_vl and self.cb.kind() != .metal) return false;
        if (gpt_arch.qwen35PlainStepServes(&self.gpt_config)) {
            // Native decodes Qwen 3.5 only through planned steps
            // (`plannedStepsFixed`): the same tokens as its eager decode at
            // its speed (LightOnOCR-3 0.8B, M4 Max CPU; plan-execution.md,
            // "Native CPU kernels, round 8").
            if (self.cb.kind() == .native) return true;
            const choice = platform.env.getenv("ANTFLY_GPT_PLAIN_KV_QWEN35") orelse
                return self.cb.kind() == .metal or (self.cb.kind() == .cuda and self.gpt_config.hasQwen35VisionArchitectureContract());
            return std.mem.eql(u8, choice, "1");
        }
        return gpt_arch.plainKvServes(&self.gpt_config) and gemma_requested;
    }

    /// Paged views read cache row `r` as position `r` plus the rows a trim
    /// or compaction dropped (`plainKvStepWith` takes them as its shift; an
    /// M-RoPE text position after an image runs ahead by the sequence's
    /// delta as well). A step that captures its queries for KV selection
    /// decodes through its own attention.
    fn plainKvStepServes(decode_state: *const NativeDecodeState, seq_len: usize) bool {
        const view = decode_state.kvView() orelse return false;
        const end = view.token_count + view.position_offset;
        return !decode_state.selection_capture_enabled and end <= seq_len and end + 1 >= seq_len;
    }

    fn releasePlainKv(self: *NativeGenerationPipeline) void {
        const plain = self.plain_kv orelse return;
        plain.deinit(&self.cb);
        self.allocator.destroy(plain);
        self.plain_kv = null;
    }

    pub fn deinit(self: *NativeGenerationPipeline) void {
        self.releasePlainKv();
        if (self.planned_batch) |batch| batch.destroy();
        self.planned_batch = null;
        // ComputeBackend and tokenizer are borrowed — caller manages their lifetime.
    }

    const ScheduledDecodeResult = struct { logits: ?[]f32 = null, token: ?u32 = null };

    /// The dedicated executor owns this continuation until EOS, the length
    /// limit, failure, or idle cancellation. Its caller parks once rather than
    /// handing each sampled token through a request thread and back again.
    const PendingGreedySequence = struct {
        work: PendingDecodeBatchWork,
        scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        lease: *runtime.scheduler.native_generate.Lease,
        control: InferenceExecutionControl,
        model_config: gpt_mod.Config,
        ignore_eos: bool,
        grounding_tokenizer: ?tokenizer_mod.Tokenizer = null,
        tiny_grounding_input: bool = false,
        trace_pipeline: usize = 0,
        trace_enabled: bool = false,
        token_ids: []i64,
        seq_len: *usize,
        generated: usize,
        max_tokens: usize,
        finish_reason: []const u8 = "length",

        fn remainingTokens(self: *const @This()) usize {
            if (self.generated >= self.max_tokens or self.seq_len.* > self.token_ids.len) return 0;
            return @min(self.max_tokens - self.generated, self.token_ids.len - self.seq_len.*);
        }

        /// Refresh only while the executor owns the continuation. The published
        /// range cannot change again until this work has been claimed.
        fn refreshPendingGeometry(self: *@This()) void {
            self.work.remaining_tokens = self.remainingTokens();
            // Stopping sequences never publish EOS. Leave ignore-EOS callers
            // on ordinary greedy execution, even if EOS recurs in their text.
            self.work.published_tail = if (self.ignore_eos or self.generated > self.seq_len.* or self.seq_len.* > self.token_ids.len)
                &.{}
            else
                self.token_ids[self.seq_len.* - @min(self.generated, decoder_work.Decode.history_limit) .. self.seq_len.*];
        }

        fn acceptTokens(self: *@This(), tokens: []const u32, reserved: usize, current: @import("../execution/cleanup_context.zig").Context) !void {
            var accepted = try pending_step.AcceptedTokens.init(self.work.decode_state, tokens.len, reserved);
            accepted.current = current;
            errdefer accepted.discardUnpublished() catch platform.inference_process_supervisor.restartWorker();
            // Publish every accepted output while the work is still borrowed;
            // enqueue exactly once, after the last accepted output. Enqueue
            // may transfer this stack continuation to an idle canceller.
            if (self.trace_enabled) std.debug.print("native_work_executor_batch: pipeline={d} selected_count={d} reserved_positions={d}\n", .{ self.trace_pipeline, tokens.len, reserved });
            for (tokens) |token| {
                try self.control.check();
                const stop = !self.ignore_eos and self.model_config.isEosToken(token);
                debugNativeWorkSelected(self.trace_enabled, self.trace_pipeline, token, stop);
                if (stop) {
                    self.finish_reason = "stop";
                    try accepted.discardUnpublished();
                    self.work.ready.store(true, .release);
                    return;
                }
                if (self.seq_len.* >= self.token_ids.len) return error.InvalidBatchDecodeState;
                try accepted.commitNext();
                self.token_ids[self.seq_len.*] = @intCast(token);
                self.seq_len.* += 1;
                self.generated += 1;
                self.scheduler.noteDecodeProgress(self.lease, self.generated);
                if (self.generated >= self.max_tokens) {
                    try accepted.discardUnpublished();
                    self.work.ready.store(true, .release);
                    return;
                }
            }
            // Check after committing a whole burst. No unpublished KV
            // reservations remain, and no subsequent work has been enqueued.
            if (self.grounding_tokenizer) |tokenizer| {
                if (grounding_limit.exhausted(tokenizer, self.token_ids[0..self.seq_len.*], self.generated, tokens.len, self.tiny_grounding_input)) {
                    self.work.ready.store(true, .release);
                    return;
                }
            }
            var decode_runtime = BorrowedDecodeStateRuntime.init(self.work.decode_state);
            const context = decode_runtime.makeDecodeContext(self.seq_len.*, 1);
            self.work.token_id = @intCast(tokens[tokens.len - 1]);
            self.work.seq_len = self.seq_len.*;
            self.refreshPendingGeometry();
            // Enqueue transfers the borrow back to the coordinator. On
            // success an idle canceller may immediately free this stack work:
            // do not touch self after enqueue returns successfully.
            return self.scheduler.enqueueDecodeWork(self.lease.*, &self.work, self.work.seq_len, context.kv_sequence_len, context.kv_position_offset, pendingWorkOptionsFromState(self.work.decode_state, 1));
        }
    };

    fn cancelledDecodeWork(work: *PendingDecodeBatchWork) bool {
        if (work.decode_state.execution_control) |control| control.check() catch |err| {
            work.failure = err;
            work.ready.store(true, .release);
            return true;
        };
        return false;
    }

    fn publishGreedyToken(work: *PendingDecodeBatchWork, token: u32, current: @import("../execution/cleanup_context.zig").Context) void {
        if (cancelledDecodeWork(work)) return;
        if (pendingSequence(work)) |sequence| {
            sequence.acceptTokens(&.{token}, 0, current) catch |err| {
                work.failure = err;
                work.ready.store(true, .release);
            };
        } else {
            work.greedy_token = token;
            work.ready.store(true, .release);
        }
    }

    fn runExecutorGreedyTail(
        self: *NativeGenerationPipeline,
        token_ids: []i64,
        seq_len: *usize,
        decode_state: *NativeDecodeState,
        config: GenerationConfig,
        generated: usize,
        max_tokens: usize,
        work_trace: bool,
    ) !DecodeResult {
        const scheduler = self.scheduler.?;
        const lease = self.scheduler_lease.?;
        const io = self.io.?;
        var sequence: PendingGreedySequence = .{
            .work = .{ .allocator = self.allocator, .decode_state = decode_state, .token_id = token_ids[seq_len.* - 1], .seq_len = seq_len.*, .wants_greedy = true },
            .scheduler = scheduler,
            .lease = lease,
            .control = self.executor_sequence_control.?,
            .model_config = self.gpt_config,
            .ignore_eos = config.ignore_eos,
            .grounding_tokenizer = if (config.grounded_read) self.tokenizer else null,
            .tiny_grounding_input = config.tiny_grounding_input,
            .trace_pipeline = @intFromPtr(self),
            .trace_enabled = work_trace,
            .token_ids = token_ids,
            .seq_len = seq_len,
            .generated = generated,
            .max_tokens = max_tokens,
        };
        NativeGenerationPipeline.bindPendingSequence(&sequence.work, &sequence);
        defer if (sequence.work.logits) |logits| self.allocator.free(logits);
        var decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);
        const context = decode_runtime.makeDecodeContext(seq_len.*, 1);
        try scheduler.enqueueDecodeWork(lease.*, &sequence.work, seq_len.*, context.kv_sequence_len, context.kv_position_offset, pendingWorkOptionsFromState(decode_state, 1));
        defer if (!sequence.work.ready.load(.acquire)) scheduler.cancelDecodeWork(&sequence.work);
        var driver = DecodeStepDriver{ .pipeline = self, .scheduler = scheduler, .work = &sequence.work, .decode_state = decode_state };
        try runStepLoop(self.allocator, scheduler, lease, &sequence.work, .decode, io, null, &driver);
        if (sequence.work.failure) |err| return err;
        return .{ .tokens_generated = sequence.generated, .finish_reason = sequence.finish_reason };
    }

    fn runScheduledDecodeBatch(
        self: *NativeGenerationPipeline,
        scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        lease: *runtime.scheduler.native_generate.Lease,
        io: std.Io,
        decode_state: *NativeDecodeState,
        token_id: i64,
        seq_len: usize,
        wants_greedy: bool,
    ) !ScheduledDecodeResult {
        var decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);
        const decode_ctx = decode_runtime.makeDecodeContext(seq_len, 1);
        var work = PendingDecodeBatchWork{
            .allocator = self.allocator,
            .decode_state = decode_state,
            .token_id = token_id,
            .seq_len = seq_len,
            .wants_greedy = wants_greedy,
        };
        defer if (work.logits) |logits| work.allocator.free(logits);
        const pending_options = pendingWorkOptionsFromState(decode_state, 1);
        try scheduler.enqueueDecodeWork(lease.*, @ptrCast(&work), seq_len, decode_ctx.kv_sequence_len, decode_ctx.kv_position_offset, pending_options);
        defer if (!work.ready.load(.acquire)) scheduler.cancelDecodeWork(@ptrCast(&work));

        const coalesce_delay_us = if (self.execution_lock != null)
            scheduler.decodeCoalesceDelayUs(lease.*)
        else
            0;
        var coalesce_wait_error: ?anyerror = null;
        if (coalesce_delay_us > 0) {
            scheduler.noteDecodeCoalesceWait(coalesce_delay_us);
            io.sleep(std.Io.Duration.fromMicroseconds(coalesce_delay_us), .awake) catch |err| {
                coalesce_wait_error = err;
            };
        }

        var driver = DecodeStepDriver{
            .pipeline = self,
            .scheduler = scheduler,
            .work = &work,
            .decode_state = decode_state,
        };
        try runStepLoop(self.allocator, scheduler, lease, @ptrCast(&work), .decode, io, coalesce_wait_error, &driver);

        if (work.failure) |err| return err;
        if (work.greedy_token) |token| return .{ .token = token };
        const logits = work.logits orelse return error.InvalidBatchDecodeState;
        if (wants_greedy) {
            applySuppressTokenMask(logits, self.gpt_config.suppressTokenIds());
            return .{ .token = @intCast(activations.argmax(logits)) };
        }
        work.logits = null;
        return .{ .logits = logits };
    }

    fn runScheduledPrefillBatch(
        self: *NativeGenerationPipeline,
        scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        lease: *runtime.scheduler.native_generate.Lease,
        io: std.Io,
        decode_state: *NativeDecodeState,
        token_ids: []const i64,
        seq_len: usize,
        wants_last_logits: bool,
        allow_shared_kv_prefill: bool,
    ) !?[]f32 {
        var executor = self.stepExecutor();
        defer self.mergeStepExecutor(&executor);
        var publication = StepPublication{ .scheduler = scheduler, .lease = lease, .vocab_size = self.gpt_config.vocab_size };
        return (decoder_prefill.ScheduledStep{
            .scheduler = scheduler,
            .lease = lease,
            .io = io,
            .execution_control = self.execution_control,
            .executor = &executor,
            .publication = publication.interface(),
            // CUDA token prefill uses singleton scheduling.
            .exclusive = self.execution_lock != null,
        }).runTokens(self.allocator, decode_state, token_ids, seq_len, wants_last_logits, allow_shared_kv_prefill);
    }

    /// Queue a resident visual prefix alongside ordinary decode work. The
    /// scheduler owns the stack-backed work until it publishes completion.
    fn positionedRequest(self: *NativeGenerationPipeline, prepared: *qwen3vl_projector.PreparedPrompt, state: *NativeDecodeState, seq: usize, wants_greedy: bool, publication: decoder_step_executor.Executor.Publication) !decoder_prefill.PositionedRequest {
        return .{
            .item = self.positionedBatchItem(prepared, state, seq),
            .prefix = preparedPrefix(prepared),
            .scheduler = self.scheduler orelse return error.InvalidBatchDecodeState,
            .lease = self.scheduler_lease orelse return error.InvalidBatchDecodeState,
            .io = self.io orelse return error.MissingIo,
            .control = self.execution_control,
            .continuation = self.continuationControl(),
            .wants_greedy = wants_greedy,
            .executor = self.stepExecutor(),
            .publication = publication,
        };
    }
    /// Output of a successful step forward pass: the heap-allocated logits row
    /// buffer and the maximum query sequence length used to size each row.
    /// Caller owns the logits buffer.
    const packed_head_rows = decoder_step_executor.packed_head_rows;
    const PrefixLogitsLayout = packed_head_rows.PrefixLogitsLayout;
    const prefillHasHostRow = decoder_step_executor.Executor.prefillHasHostRow;
    const StepForwardResult = decoder_step_executor.Result;

    const preparedQwenPrefillStart = decoder_work.preparedPrefixStart;
    const copyPreparedQwenChunkPositions = decoder_work.copyPrefixPositions;

    fn continuationControl(self: *const NativeGenerationPipeline) InferenceExecutionControl {
        const Continue = struct {
            fn check(raw: ?*anyopaque) !void {
                const pipeline: *const NativeGenerationPipeline = @ptrCast(@alignCast(raw.?));
                if (pipeline.execution_control) |control| try control.check();
                if (pipeline.continue_fn) |should_continue| {
                    if (!should_continue(pipeline.continue_ctx orelse return error.InvalidCallbackContext)) return error.Cancelled;
                }
            }
        };
        return .{ .ptr = @constCast(self), .check_fn = Continue.check };
    }

    fn checkPreparedQwenContinuation(self: *const NativeGenerationPipeline) !void {
        try self.continuationControl().check();
    }

    fn stepExecutor(self: *NativeGenerationPipeline) decoder_step_executor.Executor {
        var context = self.graphExecutionContext();
        context.weights = null;
        return .{
            .context = context,
            .batch_diagnostics = if (self.session) |session| session.invocation_diagnostics else null,
            .graph_cache = self.graph_cache,
            .pad_token = self.tokenizer.specialTokens().pad_id,
            .continuation = self.continuationControl(),
            .access = if (self.execution_lock) |mutex| self.executionAccess(mutex) else .{},
            .prepared_lighton_decode = self.prepared_lighton_decode,
            .single_frame_lighton_decode = self.single_frame_lighton_decode,
            .gpu_token_burst_lighton_decode = self.gpu_token_burst_lighton_decode,
            .gpu_token_burst_width = self.gpu_token_burst_width,
            .gpu_greedy_stream_lighton_decode = self.gpu_greedy_stream_lighton_decode,
            .packed_prefill_items = self.packed_prefill_items,
            .packed_shared_frame = self.packed_shared_frame,
            .prepared_qwen_prefill_chunk_rows = self.prepared_qwen_prefill_chunk_rows,
            .planned_batch = self.plannedBatch(),
        };
    }

    /// Scheduled steps take planned forwards where a planned step serves the
    /// model and the backend's trait (or `ANTFLY_GPT_PLAIN_KV=1`) asks for
    /// them; the scheduler shares the backend, so unlike `plainKvEnabled`
    /// this does not ask for it alone.
    fn plannedBatch(self: *NativeGenerationPipeline) ?*@import("../execution/planned_batch.zig").PlannedBatch {
        if (self.planned_batch) |batch| return batch;
        if (self.compiledWholeModel() or !PlainKvDecode.enabled(&self.cb, self.plannedStepServes(), true, plannedStepsFixed(self.cb.kind(), &self.gpt_config))) return null;
        self.planned_batch = @import("../execution/planned_batch.zig").PlannedBatch.create(self.allocator, self.cb) catch return null;
        return self.planned_batch;
    }

    fn completeClaimedStepBeforePublish(
        scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        lease: *runtime.scheduler.native_generate.Lease,
        claimed: []const runtime.scheduler.native_generate.StepItem,
        publisher: anytype,
    ) void {
        scheduler.completeStep(lease, claimed);
        publisher.publish(claimed);
        scheduler.notifyWaiters();
    }

    const FailedStepPublisher = struct {
        err: anyerror,

        fn publish(self: @This(), claimed: []const runtime.scheduler.native_generate.StepItem) void {
            markStepFailed(claimed, self.err);
        }
    };

    /// A request-owned fallback must preserve the same proof as the cached
    /// projector. In particular, a failed cached acquisition cannot silently
    /// reopen a replacement installation through its old pathname.
    pub fn prepareGemma4MediaPrompt(
        self: *NativeGenerationPipeline,
        allocator: std.mem.Allocator,
        projector_path: []const u8,
        prompt: []const u8,
        images: []const []const u8,
        audio_clips: []const gemma4_projector.AudioInput,
        video_bytes: ?[]const u8,
        expanded_prompt_token_limit: usize,
    ) !media_prompt.PreparedPrompt {
        var execution_scope = if (self.execution_lock) |mutex| try self.lockExecution(mutex) else null;
        defer if (execution_scope) |*scope| scope.deinit();
        const pjrt_session = if (self.usesPjrtSession()) self.session else null;
        const needs_host_projector = pjrt_session == null;
        const request_projector = if (needs_host_projector and self.projector_store == null)
            try self.openRequestProjector(allocator, projector_path)
        else
            null;
        defer if (request_projector) |store| store.close();
        const projector = if (self.projector_store != null) self.projector_store else request_projector;
        var media_backend = self.cb.forAuxiliaryWeights(if (projector) |store| if (!store.owns_gguf) store.gguf else null else null, self.projector_mapping_admission);
        if (self.execution_control) |control| media_backend.execution_control = control;
        var projected_video = if (video_bytes) |bytes| try gemma4_video.encode(&media_backend, .{ .session = self.session, .run_budget = self.media_run_budget, .explicit_scratch_limit = self.explicit_scratch_limit, .transport_inspection = self.transport_inspection }, allocator, projector, bytes) else null;
        defer if (projected_video) |*video| video.deinit();
        var compiled_images = if (pjrt_session != null and images.len != 0)
            try @import("../execution/media_projection.zig").companionImages(pjrt_session.?, allocator, images, self.execution_control)
        else
            null;
        defer if (compiled_images) |*projected| projected.deinit();
        var native_images = if (pjrt_session == null)
            try gemma4_projector.PromptImageInput.begin(&media_backend, allocator, projector.?, images)
        else
            null;
        defer if (native_images) |*projected| projected.deinit();
        var soundtrack_marker: gemma4_mm.VideoSoundtrack = .none;
        const video_audio: ?gemma4_projector.AudioInput = if (video_bytes) |bytes| track: {
            const metadata = if (projector) |store| &store.gguf.parsed else session_factory.getAuxiliaryProjectorMetadata(pjrt_session.?) orelse break :track null;
            const clip = try gemma4_video.soundtrack(bytes, metadata, self.execution_control orelse .{});
            if (clip != null) soundtrack_marker = if (usesUnifiedVideoProjector(metadata)) .adjacent else .separate;
            break :track clip;
        } else null;
        const soundtrack_clip = [1]gemma4_projector.AudioInput{video_audio orelse undefined};
        const prompt_audio: []const gemma4_projector.AudioInput = if (video_audio != null) &soundtrack_clip else audio_clips;
        const video_prompt = if (projected_video) |*video|
            try gemma4_mm.expandVideoPromptText(allocator, prompt, video.timestamps_us, soundtrack_marker)
        else
            null;
        defer if (video_prompt) |text| allocator.free(text);
        if (native_images) |*projected| try projected.prepareHost();
        defer if (native_images) |*projected| projected.releaseHost();
        const image_rows: ?decoder_prefill.ProjectedInputRows = if (projected_video) |*video| video.images.promptRows() else if (compiled_images) |*projected| projected.promptRows() else if (native_images) |*projected| try projected.rows() else null;
        var projected_audio = if (prompt_audio.len > 0)
            (if (pjrt_session) |session| try @import("../execution/media_projection.zig").companionAudio(session, allocator, prompt_audio, self.execution_control) else try gemma4_projector.encodeProjectedAudioForPrompt(&media_backend, allocator, projector.?, prompt_audio))
        else
            null;
        defer if (projected_audio) |*projected| projected.deinit();
        const expanded_prompt = try gemma4_mm.expandPromptText(
            allocator,
            video_prompt orelse prompt,
            if (image_rows) |rows| rows.rows_per_item else &.{},
            if (projected_audio) |*projected| projected.tokens_per_audio else &.{},
        );
        defer allocator.free(expanded_prompt);
        var expanded_encoded = try encodeNativeGenerationPrompt(
            self.tokenizer,
            allocator,
            expanded_prompt,
            expanded_prompt_token_limit,
            self.add_bos_token,
            self.bos_token,
        );
        defer expanded_encoded.deinit();
        var expanded_prompt_tokens: usize = 0;
        while (expanded_prompt_tokens < expanded_encoded.attention_mask.len and expanded_encoded.attention_mask[expanded_prompt_tokens] != 0) : (expanded_prompt_tokens += 1) {}
        if (expanded_prompt_tokens == 0) return error.EmptyPrompt;

        if (projected_video) |video| debugGenerationStage("video projection frames={d} batches={d} max_batch={d}", .{
            video.timestamps_us.len, video.images.batches_executed, video.images.max_batch_executed,
        });
        if (image_rows) |rows| debugGenerationStage("visual prefill expanded_tokens={d} rows_per_input={any} timestamps_us={any}", .{
            expanded_prompt_tokens,
            rows.rows_per_item,
            if (projected_video) |*video| video.timestamps_us else @as([]const i64, &.{}),
        });
        var prepared = try gemma4_mm.prepareExpandedPromptEmbeddingsFromRows(
            &self.cb,
            allocator,
            self.tokenizer,
            self.gpt_config,
            expanded_encoded.ids[0..expanded_prompt_tokens],
            image_rows,
            if (projected_audio) |*audio| audio.promptRows() else null,
        );
        errdefer prepared.deinit(&self.cb);
        if (video_bytes != null and self.cb.kind() == .cuda) if (projector) |store| {
            if (unifiedVideoVisibilityEnabled(&store.gguf.parsed)) {
                const image_id = try gemma4_mm.singleTokenId(allocator, self.tokenizer, "<|image|>");
                prepared.attn_or_mask = try gemma4_mm.frameVisibilityMask(allocator, expanded_encoded.ids[0..expanded_prompt_tokens], image_id);
                prepared.frame_visibility_on_sliding_layers = true;
            }
        };
        // An image's soft tokens see each other on the sliding layers of the
        // checkpoints whose reference does so, on every backend: Metal and
        // CUDA apply the runs in their prefill attention, and the prefill
        // runtime turns them into a sliding-layer mask for a backend that
        // takes no spans (`spansVisibilityMask`). Against the BF16 oracle the
        // causal mask is 1.5 times as far off (image TVD 0.100 against 0.067).
        if (image_rows != null and prepared.attn_or_mask == null and
            gemma4_mm.imageVisibilityOnSlidingLayers(self.gpt_config))
        {
            const image_id = try gemma4_mm.singleTokenId(allocator, self.tokenizer, "<|image|>");
            const spans = try gemma4_mm.frameVisibleSpans(allocator, expanded_encoded.ids[0..expanded_prompt_tokens], image_id);
            if (spans.len == 0) allocator.free(spans) else prepared.visible_spans = spans;
        }
        return prepared;
    }

    fn openRequestProjector(self: *NativeGenerationPipeline, allocator: std.mem.Allocator, path: []const u8) !*gemma4_projector.ProjectorStore {
        if (self.projector_store_error) |err| return err;
        const model_dir = self.model_dir orelse std.fs.path.dirname(path) orelse ".";
        const io = self.io orelse std.Options.debug_io;
        const control = self.execution_control orelse InferenceExecutionControl{};
        var lease = try @import("../registry/publication_lease.zig").Lease.shared(allocator, io, model_dir);
        defer lease.deinit(io);
        try control.verifyModelSelection(allocator, io, model_dir);
        const store = try gemma4_projector.ProjectorStore.open(allocator, path);
        errdefer store.close();
        try control.verifyModelSelection(allocator, io, model_dir);
        // The request releases its mapping while the model remains installed.
        // Leave the clean pages reclaimable for the next visual request.
        store.gguf.tensorStore().preserveFileCacheOnDeinit();
        return store;
    }

    const SuccessfulStepPublisher = struct {
        current: @import("../execution/cleanup_context.zig").Context = .{},
        vocab_size: usize,
        greedy_tokens: ?[]const u32 = null,
        packed_greedy_tokens: ?[]const u32 = null,
        prefix_logits_layout: PrefixLogitsLayout = .all_host_rows,
        second_greedy_tokens: ?[]const u32 = null,
        logits: ?[]f32,
        max_query_seq_len: usize,

        last_rows_only: bool = false,

        fn publish(self: @This(), claimed: []const runtime.scheduler.native_generate.StepItem) void {
            for (claimed) |item| {
                if (item.phase == .decode) {
                    const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    work.decode_state.max_native_step_items = @max(work.decode_state.max_native_step_items, claimed.len);
                    if (claimed.len > 1) work.decode_state.batched_decode_steps += 1;
                }
            }
            if (self.packed_greedy_tokens) |tokens| {
                dispatchPackedGreedyResultsWithLayout(self.vocab_size, claimed, self.logits, tokens, self.prefix_logits_layout, self.current);
                return;
            }
            if (self.greedy_tokens) |tokens| {
                for (claimed, tokens, 0..) |item, token, row| {
                    const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    if (self.second_greedy_tokens) |second| {
                        const sequence = pendingSequence(work) orelse {
                            work.failure = error.InvalidBatchDecodeState;
                            work.ready.store(true, .release);
                            continue;
                        };
                        const count = 1 + second.len / claimed.len;
                        if (second.len % claimed.len != 0 or count < 2 or count > max_gpu_token_burst_width) {
                            work.failure = error.InvalidBatchDecodeState;
                            work.ready.store(true, .release);
                            continue;
                        }
                        var choices: [max_gpu_token_burst_width]u32 = undefined;
                        choices[0] = token;
                        for (1..count) |step| choices[step] = second[(step - 1) * claimed.len + row];
                        sequence.acceptTokens(choices[0..count], count - 1, self.current) catch |err| {
                            work.failure = err;
                            work.ready.store(true, .release);
                        };
                    } else publishGreedyToken(work, token, self.current);
                }
                return;
            }
            dispatchStepLogitsLayout(self.vocab_size, claimed, self.logits, self.max_query_seq_len, self.last_rows_only, self.current);
        }
    };

    /// Task publication adapter; the physical executor owns submission/drain.
    pub const StepPublication = struct {
        scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        lease: *runtime.scheduler.native_generate.Lease,
        vocab_size: usize,

        pub fn interface(self: *StepPublication) decoder_step_executor.Executor.Publication {
            return .{ .ptr = self, .publish_fn = publish };
        }

        fn publish(raw: *anyopaque, claimed: []const runtime.scheduler.native_generate.StepItem, outcome: anyerror!StepForwardResult, current: @import("../execution/cleanup_context.zig").Context) void {
            const self: *StepPublication = @ptrCast(@alignCast(raw));
            const result = outcome catch |err| {
                completeClaimedStepBeforePublish(self.scheduler, self.lease, claimed, FailedStepPublisher{ .err = err });
                return;
            };
            completeClaimedStepBeforePublish(self.scheduler, self.lease, claimed, SuccessfulStepPublisher{
                .current = current,
                .vocab_size = self.vocab_size,
                .logits = result.logits,
                .greedy_tokens = result.greedy_tokens,
                .packed_greedy_tokens = result.packed_greedy_tokens,
                .second_greedy_tokens = result.second_greedy_tokens,
                .max_query_seq_len = result.max_query_seq_len,
                .last_rows_only = result.last_rows_only,
                .prefix_logits_layout = result.prefix_logits_layout,
            });
        }
    };

    fn mergeStepExecutor(self: *NativeGenerationPipeline, executor: *const decoder_step_executor.Executor) void {
        decoder_runtime_debug_stats.replay_last_logits_fallbacks += executor.replay_last_logits_fallbacks;
        self.executor_tail_steps += executor.tail_steps;
    }

    pub fn executeClaimedStep(self: *NativeGenerationPipeline, scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator, lease: *runtime.scheduler.native_generate.Lease, claimed: []const runtime.scheduler.native_generate.StepItem) void {
        var executor = self.stepExecutor();
        defer self.mergeStepExecutor(&executor);
        var publication = StepPublication{ .scheduler = scheduler, .lease = lease, .vocab_size = self.gpt_config.vocab_size };
        executor.execute(claimed, scheduler.usesStepEvents(), publication.interface());
    }

    const reserveScheduledPrefillState = decoder_step_executor.Executor.reserveScheduledPrefillState;
    const reserveAndRefreshScheduledPrefill = decoder_step_executor.Executor.reserveAndRefreshScheduledPrefill;
    const refreshReservedPrefillGeometry = decoder_step_executor.Executor.refreshReservedPrefillGeometry;
    const rollbackScheduledPrefillState = decoder_step_executor.Executor.rollbackScheduledPrefillState;
    const rollbackPrefillReservations = decoder_step_executor.Executor.rollbackPrefillReservations;

    const markStepFailed = decoder_work.markStepFailed;

    /// Slice a flat logits buffer into per-item rows and dupe each row onto
    /// the owning work. A per-work `dupe` failure is recorded as that work's
    /// `failure` only — peer works in the same step have already executed and
    /// must still complete cleanly.
    fn dispatchStepLogits(
        vocab_size: usize,
        claimed: []const runtime.scheduler.native_generate.StepItem,
        logits: ?[]f32,
        max_query_seq_len: usize,
    ) void {
        dispatchStepLogitsLayout(vocab_size, claimed, logits, max_query_seq_len, false, .{});
    }

    fn dispatchPackedGreedyResults(vocab_size: usize, claimed: []const runtime.scheduler.native_generate.StepItem, logits: ?[]const f32, tokens: []const u32) void {
        dispatchPackedGreedyResultsWithLayout(vocab_size, claimed, logits, tokens, .all_host_rows, .{});
    }

    fn dispatchPackedGreedyResultsWithLayout(vocab_size: usize, claimed: []const runtime.scheduler.native_generate.StepItem, logits: ?[]const f32, tokens: []const u32, layout: PrefixLogitsLayout, current: @import("../execution/cleanup_context.zig").Context) void {
        var prefills: usize = 0;
        var valid = tokens.len == claimed.len;
        for (claimed) |item| switch (item.phase) {
            .prefill => {
                const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                if (work.wants_greedy) {
                    valid = valid and work.wants_last_logits;
                } else if (prefillHasHostRow(work, layout)) prefills += 1;
            },
            .decode => {
                const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                valid = valid and work.wants_greedy;
            },
            .waiting => valid = false,
        };
        if (valid) for (claimed, tokens) |item, token| {
            if (item.phase == .prefill) {
                const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                if (work.wants_greedy and token >= vocab_size) valid = false;
            }
        };
        const expected = std.math.mul(usize, prefills, vocab_size) catch {
            markStepFailed(claimed, error.InvalidBatchDecodeState);
            return;
        };
        if (!valid or logits == null or logits.?.len != expected) {
            markStepFailed(claimed, error.InvalidBatchDecodeState);
            return;
        }
        var row: usize = 0;
        for (claimed, tokens) |item, token| switch (item.phase) {
            .decode => publishGreedyToken(@ptrCast(@alignCast(item.work_ptr)), token, current),
            .prefill => {
                const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                if (work.wants_greedy) {
                    work.greedy_token = token;
                } else if (work.wants_last_logits) {
                    work.logits = work.allocator.dupe(f32, logits.?[row * vocab_size ..][0..vocab_size]) catch |err| blk: {
                        work.failure = err;
                        break :blk null;
                    };
                }
                row += @intFromBool(prefillHasHostRow(work, layout));
                work.ready.store(true, .release);
            },
            .waiting => unreachable,
        };
    }

    fn dispatchStepLogitsLayout(vocab_size: usize, claimed: []const runtime.scheduler.native_generate.StepItem, logits: ?[]f32, max_query_seq_len: usize, last_rows_only: bool, current: @import("../execution/cleanup_context.zig").Context) void {
        const logits_buf = logits orelse {
            for (claimed) |item| {
                switch (item.phase) {
                    .decode => {
                        const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                        if (cancelledDecodeWork(work)) continue;
                        work.failure = error.InvalidBatchDecodeState;
                        work.ready.store(true, .release);
                    },
                    .prefill => {
                        const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                        if (work.wants_last_logits) work.failure = error.InvalidBatchDecodeState;
                        work.ready.store(true, .release);
                    },
                    .waiting => {},
                }
            }
            return;
        };
        for (claimed, 0..) |item, idx| {
            switch (item.phase) {
                .decode => {
                    const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    if (cancelledDecodeWork(work)) continue;
                    const slice = decoder_work.lastLogitRow(logits_buf, item, idx, max_query_seq_len, vocab_size, last_rows_only) catch |err| {
                        work.failure = err;
                        work.ready.store(true, .release);
                        continue;
                    };
                    if (pendingSequence(work)) |sequence| {
                        // Each ordinal owns a disjoint row until publication returns.
                        const token = activations.argmaxSuppressedInPlace(slice, sequence.model_config.suppressTokenIds());
                        publishGreedyToken(work, @intCast(token), current);
                        continue;
                    }
                    if (work.allocator.dupe(f32, slice)) |buf| {
                        work.logits = buf;
                    } else |dupe_err| {
                        work.failure = dupe_err;
                    }
                    work.ready.store(true, .release);
                },
                .prefill => {
                    const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    if (work.wants_last_logits) {
                        const slice = decoder_work.lastLogitRow(logits_buf, item, idx, max_query_seq_len, vocab_size, last_rows_only) catch |err| {
                            work.failure = err;
                            work.ready.store(true, .release);
                            continue;
                        };
                        if (work.allocator.dupe(f32, slice)) |buf| {
                            work.logits = buf;
                        } else |dupe_err| {
                            work.failure = dupe_err;
                        }
                    }
                    work.ready.store(true, .release);
                },
                .waiting => {},
            }
        }
    }
};

/// Drive a request's step loop to completion. Each iteration consults the
/// driver for a per-step KV-aware budget, asks the scheduler to claim a step,
/// dispatches the claim through the driver's executor, and yields when no
/// step is currently claimable.
///
/// Driver contract (duck-typed via `anytype`, must be a pointer):
/// - `fn isReady(self) bool`           — when to exit the loop
/// - `fn stepBudget(self) StepBudget`  — recomputed each iteration
/// - `fn execute(self, scheduler, lease, claimed)` — dispatch a claimed step
/// - `fn preStep(self) void`           — optional, runs before each claim
const runStepLoop = @import("../runtime/scheduler/step_wait.zig").run;

const DecodeStepDriver = struct {
    pipeline: *NativeGenerationPipeline,
    scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
    work: *NativeGenerationPipeline.PendingDecodeBatchWork,
    decode_state: *NativeDecodeState,

    pub fn checkControl(self: *DecodeStepDriver) !void {
        if (self.pipeline.execution_control) |control| try control.check();
    }

    pub fn isReady(self: *const DecodeStepDriver) bool {
        return self.work.ready.load(.acquire);
    }

    pub fn stepBudget(self: *const DecodeStepDriver) runtime.scheduler.native_generate.StepBudget {
        return stepBudgetFromState(self.scheduler, self.decode_state);
    }

    pub fn preStep(self: *DecodeStepDriver) void {
        if (self.pipeline.execution_lock != null) return;
        self.pipeline.cb.drainPrefetchBudget(NativeGenerationPipeline.prefetch_drain_budget_per_step);
    }

    pub fn execute(
        self: *DecodeStepDriver,
        scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        lease: *runtime.scheduler.native_generate.Lease,
        claimed: []const runtime.scheduler.native_generate.StepItem,
    ) void {
        self.pipeline.executeClaimedStep(scheduler, lease, claimed);
    }
};

/// Per-step admission budget reflecting the live KV pool headroom for the
/// requesting state. When the underlying pool has no soft cap configured,
/// `max_kv_blocks` stays unset and the scheduler treats the pool as
/// unbounded. When a cap is configured, we shave a single-block safety margin
/// so a step never admits the very last block under contention.
const stepBudgetFromState = decoder_work.stepBudget;

/// Tag the just-enqueued pending work with its KV-block cost so the scheduler
/// can apply per-step KV admission against pool headroom. A no-op when the
/// state has no kv_manager wired (non-paged backends).
fn notePendingKvBlocksFromState(
    scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
    decode_state: *NativeDecodeState,
    work_ptr: *anyopaque,
    phase: runtime.scheduler.native_generate.Phase,
    additional_tokens: usize,
) void {
    const est = decode_state.estimateAdditionalKvBlocks(additional_tokens) orelse return;
    scheduler.notePendingKvBlocks(work_ptr, phase, est);
}

const pendingWorkOptionsFromState = decoder_work.pendingOptions;

fn notePendingExclusiveStepFromState(
    scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
    decode_state: *const NativeDecodeState,
    work_ptr: *anyopaque,
    phase: runtime.scheduler.native_generate.Phase,
) void {
    if (decode_state.requiresExclusiveStep()) {
        scheduler.notePendingExclusiveStep(work_ptr, phase, true);
    }
}

fn timestampDurationMillis(from: std.Io.Timestamp, to: std.Io.Timestamp) u64 {
    return @intCast(@divTrunc(std.Io.Timestamp.durationTo(from, to).nanoseconds, std.time.ns_per_ms));
}

pub fn sampleTokenFromLogits(
    allocator: std.mem.Allocator,
    logits: []const f32,
    config: GenerationConfig,
    token_history: []const i64,
) usize {
    var penalty_state = SamplingPenaltyState{};
    defer penalty_state.deinit(allocator);
    penalty_state.seedFromHistory(allocator, token_history) catch {};
    return sample(@constCast(logits), config, &penalty_state, allocator);
}

pub fn encodePromptForGeneration(
    tokenizer: tokenizer_mod.Tokenizer,
    allocator: std.mem.Allocator,
    prompt: []const u8,
    max_length: usize,
    add_bos_token: bool,
    bos_token: []const u8,
) !tokenizer_mod.EncodeResult {
    if (add_bos_token and bos_token.len > 0 and std.mem.startsWith(u8, prompt, bos_token)) {
        return tokenizer.encodeForGenerationConfigured(
            allocator,
            prompt,
            max_length,
            false,
        );
    }
    return tokenizer.encodeForGenerationConfigured(
        allocator,
        prompt,
        max_length,
        shouldAddBosToken(prompt, add_bos_token, bos_token),
    );
}

/// Maximum text tokens that can be admitted without exceeding either model's
/// context after generation and known multimodal expansion.
pub fn nativeGenerationPromptTokenLimit(
    target_config: gpt_mod.Config,
    draft_config: ?gpt_mod.Config,
    requested_output_tokens: usize,
    speculative_bonus_tokens: usize,
    media_token_allowance: usize,
) !usize {
    var context_tokens: usize = @intCast(target_config.max_position_embeddings);
    if (draft_config) |draft| {
        context_tokens = @min(context_tokens, @as(usize, @intCast(draft.max_position_embeddings)));
    }
    const output_tokens = std.math.add(
        usize,
        @max(requested_output_tokens, 1),
        speculative_bonus_tokens,
    ) catch return error.PromptTooLong;
    const reserved_tokens = std.math.add(
        usize,
        output_tokens,
        media_token_allowance,
    ) catch return error.PromptTooLong;
    if (context_tokens <= reserved_tokens) return error.PromptTooLong;
    return context_tokens - reserved_tokens;
}

/// Conservative planning count for an accepted dynamically expanded prompt.
/// Anything beyond the model/output boundary is rejected after expansion, so
/// no successful request can retain more input than this bounded reservation.
/// Keep this estimate separate from the exact post-expansion validation.
pub fn estimateNativeGenerationPromptTokenCount(
    text_tokens: usize,
    media_token_allowance: usize,
    target_config: gpt_mod.Config,
    draft_config: ?gpt_mod.Config,
    requested_output_tokens: usize,
    speculative_bonus_tokens: usize,
) !usize {
    const limit = try nativeGenerationPromptTokenLimit(target_config, draft_config, requested_output_tokens, speculative_bonus_tokens, 0);
    if (text_tokens > limit) return error.PromptTooLong;
    return @min(text_tokens +| media_token_allowance, limit);
}

pub fn validateNativeGenerationPromptTokenCount(
    prompt_tokens: usize,
    target_config: gpt_mod.Config,
    draft_config: ?gpt_mod.Config,
    requested_output_tokens: usize,
    speculative_bonus_tokens: usize,
) !void {
    const limit = try nativeGenerationPromptTokenLimit(
        target_config,
        draft_config,
        requested_output_tokens,
        speculative_bonus_tokens,
        0,
    );
    if (prompt_tokens > limit) return error.PromptTooLong;
}

pub fn encodeNativePromptWithMarkers(tokenizer: tokenizer_mod.Tokenizer, allocator: std.mem.Allocator, prompt: []const u8, limit: usize, add_bos: bool, bos: []const u8, markers: ?QwenImageMarkers) !tokenizer_mod.EncodeResult {
    if (markers) |ids| return encodeQwenPromptWithImagePlaceholders(tokenizer, allocator, prompt, limit, add_bos, bos, ids);
    return encodeNativeGenerationPrompt(tokenizer, allocator, prompt, limit, add_bos, bos);
}

/// Encode one native-generation prompt without silently dropping tokens at the
/// model boundary. The extra slot distinguishes an exact fit from overflow.
pub fn encodeNativeGenerationPrompt(
    tokenizer: tokenizer_mod.Tokenizer,
    allocator: std.mem.Allocator,
    prompt: []const u8,
    prompt_token_limit: usize,
    add_bos_token: bool,
    bos_token: []const u8,
) !tokenizer_mod.EncodeResult {
    if (prompt_token_limit == 0) return error.PromptTooLong;
    const detection_limit = std.math.add(usize, prompt_token_limit, 1) catch prompt_token_limit;
    var encoded = try tokenizer.encodeForGenerationUnpadded(allocator, prompt, detection_limit, shouldAddBosToken(prompt, add_bos_token, bos_token));
    errdefer encoded.deinit();

    var token_count: usize = 0;
    while (token_count < encoded.attention_mask.len and encoded.attention_mask[token_count] != 0) : (token_count += 1) {}
    if (token_count > prompt_token_limit) return error.PromptTooLong;
    return encoded;
}

fn shouldAddBosToken(prompt: []const u8, add_bos_token: bool, bos_token: []const u8) bool {
    if (!add_bos_token) return false;
    if (bos_token.len == 0) return true;
    return !std.mem.startsWith(u8, prompt, bos_token);
}

fn encodeQwenPromptWithImagePlaceholders(
    tokenizer: tokenizer_mod.Tokenizer,
    allocator: std.mem.Allocator,
    prompt: []const u8,
    max_length: usize,
    add_bos_token: bool,
    bos_token: []const u8,
    markers: QwenImageMarkers,
) !tokenizer_mod.EncodeResult {
    const marker = QwenImageMarkers.literal;
    var ids = std.ArrayListUnmanaged(i32).empty;
    errdefer ids.deinit(allocator);

    var read_pos: usize = 0;
    var first_text = true;
    while (std.mem.indexOfPos(u8, prompt, read_pos, marker)) |idx| {
        try appendQwenPromptTextTokens(
            tokenizer,
            allocator,
            &ids,
            prompt[read_pos..idx],
            max_length,
            if (first_text) add_bos_token else false,
            if (first_text) bos_token else "",
        );
        first_text = false;
        try appendQwenVisualPlaceholderTokens(allocator, &ids, max_length, markers);
        read_pos = idx + marker.len;
    }

    try appendQwenPromptTextTokens(
        tokenizer,
        allocator,
        &ids,
        prompt[read_pos..],
        max_length,
        if (first_text) add_bos_token else false,
        if (first_text) bos_token else "",
    );

    const mask = try allocator.alloc(i32, ids.items.len);
    errdefer allocator.free(mask);
    @memset(mask, 1);
    return .{
        .ids = try ids.toOwnedSlice(allocator),
        .attention_mask = mask,
        .allocator = allocator,
    };
}

fn appendQwenPromptTextTokens(
    tokenizer: tokenizer_mod.Tokenizer,
    allocator: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(i32),
    text: []const u8,
    max_length: usize,
    add_bos_token: bool,
    bos_token: []const u8,
) !void {
    if (text.len == 0 and !add_bos_token) return;
    if (out.items.len >= max_length) return error.PromptTooLong;
    const remaining = max_length - out.items.len;
    var encoded = try encodeNativeGenerationPrompt(tokenizer, allocator, text, remaining, add_bos_token, bos_token);
    defer encoded.deinit();
    var token_count: usize = 0;
    while (token_count < encoded.attention_mask.len and encoded.attention_mask[token_count] != 0) : (token_count += 1) {}
    try out.appendSlice(allocator, encoded.ids[0..token_count]);
}

fn appendQwenVisualPlaceholderTokens(
    allocator: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(i32),
    max_length: usize,
    markers: QwenImageMarkers,
) !void {
    if (markers.image < 0) return error.InvalidMultimodalConfig;
    const needed: usize = 1 +
        (if (markers.start >= 0) @as(usize, 1) else 0) +
        (if (markers.end >= 0) @as(usize, 1) else 0);
    if (out.items.len + needed > max_length) return error.PromptTooLong;
    if (markers.start >= 0) try out.append(allocator, markers.start);
    try out.append(allocator, markers.image);
    if (markers.end >= 0) try out.append(allocator, markers.end);
}

test "completed streaming fallback emits full text exactly once when callback stops" {
    const CallbackContext = struct {
        expected: []const u8,
        calls: usize = 0,
        matched: bool = false,

        fn onToken(raw_ctx: *anyopaque, text: []const u8) bool {
            const ctx: *@This() = @ptrCast(@alignCast(raw_ctx));
            ctx.calls += 1;
            ctx.matched = std.mem.eql(u8, ctx.expected, text);
            return false;
        }
    };

    var ctx = CallbackContext{ .expected = "complete multimodal response" };
    try std.testing.expect(!emitCompletedStreamingText(&ctx, CallbackContext.onToken, ctx.expected));
    try std.testing.expectEqual(@as(usize, 1), ctx.calls);
    try std.testing.expect(ctx.matched);
}

test "plain steps after a speculative prefill account the newest token once" {
    var manager = runtime.kv.manager.KvManager.init(std.testing.allocator);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 2 });
    var state = NativeDecodeState.initPaged(std.testing.allocator, &manager, pool, null);
    defer state.deinit();
    // The prefill accounts the prompt; its chosen token makes the sequence
    // one longer, unaccounted.
    try state.notePrefill(5);
    try NativeGenerationPipeline.accountNewestForPlainSteps(&state, 6);
    try std.testing.expectEqual(@as(usize, 6), state.total_tokens);
    try std.testing.expect(try manager.reservedTokenCapacity(state.sequence_id.?) >= 6);
    // After a round the newest token is accounted already: nothing changes.
    try NativeGenerationPipeline.accountNewestForPlainSteps(&state, 6);
    try std.testing.expectEqual(@as(usize, 6), state.total_tokens);
    try std.testing.expectError(error.InvalidSpeculativeState, NativeGenerationPipeline.accountNewestForPlainSteps(&state, 9));
}

test "first token callback cancellation prevents speculative entry" {
    try std.testing.expect(shouldEnterSpeculativeDecodeLoop(true, false, false));
    try std.testing.expect(!shouldEnterSpeculativeDecodeLoop(false, false, false));
    try std.testing.expect(!shouldEnterSpeculativeDecodeLoop(true, true, false));
    try std.testing.expect(!shouldEnterSpeculativeDecodeLoop(true, false, true));
}

test "shouldAddBosToken skips duplicate literal bos prefix" {
    try std.testing.expect(!shouldAddBosToken("<bos><start_of_turn>user\nHello", true, "<bos>"));
}

test "native generation prompt limit reserves output media and draft context" {
    const target = gpt_mod.Config{ .max_position_embeddings = 8192 };
    const draft = gpt_mod.Config{ .max_position_embeddings = 4096 };
    try std.testing.expectEqual(
        @as(usize, 3775),
        try nativeGenerationPromptTokenLimit(target, draft, 64, 1, 256),
    );
    try std.testing.expectEqual(
        @as(usize, 8128),
        try nativeGenerationPromptTokenLimit(target, null, 64, 0, 0),
    );
    try std.testing.expectError(
        error.PromptTooLong,
        nativeGenerationPromptTokenLimit(.{ .max_position_embeddings = 64 }, null, 64, 0, 0),
    );
    try std.testing.expectEqual(
        @as(usize, 1),
        try nativeGenerationPromptTokenLimit(.{ .max_position_embeddings = 65 }, null, 64, 0, 0),
    );
    try std.testing.expectError(
        error.PromptTooLong,
        nativeGenerationPromptTokenLimit(.{ .max_position_embeddings = 65 }, null, 64, 1, 0),
    );
    try std.testing.expectError(
        error.PromptTooLong,
        nativeGenerationPromptTokenLimit(target, null, std.math.maxInt(usize), 1, 0),
    );
    try validateNativeGenerationPromptTokenCount(4031, target, draft, 64, 1);
    try std.testing.expectError(
        error.PromptTooLong,
        validateNativeGenerationPromptTokenCount(4032, target, draft, 64, 1),
    );

    const images = [_][]const u8{ "a", "b" };
    const messages = [_]Message{.{ .role = "user", .content = "describe", .image_bytes = &images }};
    try std.testing.expectEqual(
        @as(usize, 514),
        nativeGenerationMediaTokenAllowance(&messages, .{ .mm_tokens_per_image = 256 }),
    );
    try std.testing.expectEqual(
        @as(usize, 0),
        nativeGenerationPreliminaryMediaTokenAllowance(&messages, .{
            .family = .qwen3_5,
            .mm_tokens_per_image = 256,
        }),
    );
    try std.testing.expectEqual(
        @as(usize, 514),
        nativeGenerationPreliminaryMediaTokenAllowance(&messages, .{
            .family = .gemma,
            .mm_tokens_per_image = 256,
        }),
    );
}

test "Qwen3-VL media admission uses exact image geometry before scheduling" {
    var png_header = @as([24]u8, @splat(0));
    @memcpy(png_header[0..8], "\x89PNG\r\n\x1a\n");
    std.mem.writeInt(u32, png_header[8..12], 13, .big);
    @memcpy(png_header[12..16], "IHDR");
    std.mem.writeInt(u32, png_header[16..20], 2048, .big);
    std.mem.writeInt(u32, png_header[20..24], 1416, .big);
    const images = [_][]const u8{&png_header};
    const messages = [_]Message{.{
        .role = "user",
        .content = "describe",
        .image_bytes = &images,
    }};
    const config = gpt_mod.Config{
        .family = .qwen3_vl,
        .hidden_size = 2048,
        .vision_hidden_size = 1024,
        .vision_intermediate_size = 4096,
        .vision_num_attention_heads = 16,
        .vision_patch_size = 16,
        .vision_spatial_merge_size = 2,
        .vision_deepstack_visual_indexes_len = 3,
    };
    const admission = try nativeGenerationMediaAdmission(
        std.testing.allocator,
        "unused-for-qwen3-vl",
        &messages,
        config,
    );
    try std.testing.expectEqual(@as(usize, 533), admission.token_allowance);
    try std.testing.expect(admission.host_scratch_bytes > 0);
    try std.testing.expect(admission.backend_scratch_bytes > 0);
    try std.testing.expectEqual(
        @as(usize, 0),
        nativeGenerationPreliminaryMediaTokenAllowance(&messages, config),
    );
}

test "Qwen fallback admission budgets actual ordered visual rows" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "preprocessor_config.json", .data = "{}" });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);

    var header: [24]u8 = @splat(0);
    @memcpy(header[0..8], "\x89PNG\r\n\x1a\n");
    std.mem.writeInt(u32, header[8..12], 13, .big);
    @memcpy(header[12..16], "IHDR");
    std.mem.writeInt(u32, header[16..20], 56, .big);
    std.mem.writeInt(u32, header[20..24], 56, .big);

    const messages = [_]Message{.{
        .role = "user",
        .content = "compare",
        .image_bytes = &.{&header},
        .content_parts = &.{ .{ .image = 0 }, .{ .text = "compare" }, .{ .image = 0 } },
    }};
    const admission = try nativeGenerationMediaAdmission(a, path, &messages, .{ .family = .qwen3_5 });
    try std.testing.expectEqual(@as(usize, 10), admission.token_allowance);
    try std.testing.expect(admission.host_scratch_bytes > 0);
}

test "encodePromptForGeneration does not duplicate literal bos prefix" {
    const allocator = std.testing.allocator;
    const tokenizer_json =
        \\{
        \\  "model": {
        \\    "type": "BPE",
        \\    "vocab": {"<bos>": 2, "Hello": 3},
        \\    "merges": []
        \\  },
        \\  "added_tokens": [
        \\    {"id": 2, "content": "<bos>", "special": true}
        \\  ]
        \\}
    ;

    var tok = try hf_tokenizer.HfTokenizer.loadFromBytes(allocator, tokenizer_json);
    defer tok.deinitSelf();

    var encoded = try encodePromptForGeneration(tok.tokenizer(), allocator, "<bos>Hello", 8, true, "<bos>");
    defer encoded.deinit();

    try std.testing.expectEqual(@as(i32, 2), encoded.ids[0]);
    try std.testing.expectEqual(@as(i32, 3), encoded.ids[1]);
    try std.testing.expectEqual(@as(i32, 0), encoded.attention_mask[2]);

    var storage: [32 * 1024]u8 = undefined;
    var fixed: std.heap.FixedBufferAllocator = .init(&storage);
    var compact = try encodeNativeGenerationPrompt(tok.tokenizer(), fixed.allocator(), "<bos>Hello", 259072, true, "<bos>");
    defer compact.deinit();
    try std.testing.expectEqualSlices(i32, &.{ 2, 3 }, compact.ids);
    try std.testing.expectEqualSlices(i32, &.{ 1, 1 }, compact.attention_mask);

    try std.testing.expectError(
        error.PromptTooLong,
        encodeNativeGenerationPrompt(tok.tokenizer(), allocator, "<bos>Hello", 1, true, "<bos>"),
    );
}

test "grammar prompt opens Gemma4 public answer after an empty thought block" {
    const allocator = std.testing.allocator;
    const thought_prompt =
        "<bos><|turn>user\nReturn JSON<turn|>\n<|turn>model\n" ++
        gemma4_thought_channel_prompt_suffix ++ "\n";
    const expected = thought_prompt;
    const opened = try openGemma4FinalChannelForGrammar(allocator, thought_prompt);
    defer allocator.free(opened);
    try std.testing.expectEqualStrings(expected, opened);

    const already_open = try openGemma4FinalChannelForGrammar(allocator, expected);
    defer allocator.free(already_open);
    try std.testing.expectEqualStrings(expected, already_open);

    const bare_prompt = "<bos><|turn>user\nReturn JSON<turn|>\n<|turn>model\n";
    const bare_opened = try openGemma4FinalChannelForGrammar(allocator, bare_prompt);
    defer allocator.free(bare_opened);
    try std.testing.expectEqualStrings(bare_prompt ++ gemma4_thought_channel_prompt_suffix, bare_opened);
    const private_opened = try openGemma4FinalChannelForGrammar(allocator, bare_prompt ++ "<|channel>thought\n");
    defer allocator.free(private_opened);
    try std.testing.expectEqualStrings(bare_opened, private_opened);

    try std.testing.expectError(
        error.GrammarRequiresGemma4ChannelPrompt,
        openGemma4FinalChannelForGrammar(allocator, "<bos>raw prompt"),
    );
}

test "chat template video marker follows the checkpoint text separator" {
    const a = std.testing.allocator;
    var template = try ChatTemplate.init(a, "{{ messages[0].content }}", "", "", "", "");
    defer template.deinit();
    const messages = [_]Message{.{ .role = "user", .content = "Name the colors.", .video_bytes = "clip" }};
    const regular = try template.applyWithOptions(a, &messages, .{});
    defer a.free(regular);
    const diffusion = try template.applyWithOptions(a, &messages, .{ .video_text_separator = "" });
    defer a.free(diffusion);
    try std.testing.expectEqualStrings("<|video|> Name the colors.", regular);
    try std.testing.expectEqualStrings("<|video|>Name the colors.", diffusion);
}

test "ordered video stays between the caller's text parts" {
    const a = std.testing.allocator;
    var template = try ChatTemplate.init(a, "{{ messages[0].content }}", "", "", "", "");
    defer template.deinit();
    var message = Message{ .role = "user", .content = "beforeafter", .video_bytes = "clip", .video_text_offset = 6 };
    const ordered = try template.applyWithOptions(a, &.{message}, .{});
    defer a.free(ordered);
    try std.testing.expectEqualStrings("before<|video|>after", ordered);
    const plain = try formatMessages(a, &.{message});
    defer a.free(plain);
    try std.testing.expect(std.mem.indexOf(u8, plain, "before<|video|>after") != null);
    message.video_text_offset = 0;
    const first = try template.applyWithOptions(a, &.{message}, .{});
    defer a.free(first);
    try std.testing.expectEqualStrings("<|video|>beforeafter", first);
    message.video_text_offset = message.content.len;
    const last = try template.applyWithOptions(a, &.{message}, .{});
    defer a.free(last);
    try std.testing.expectEqualStrings("beforeafter<|video|>", last);
}

test "chat template preserves tool history and structured arguments" {
    const alloc = std.testing.allocator;
    var template = try ChatTemplate.init(alloc, "{% for m in messages %}{% if m.tool_calls %}{% if m.content is none %}null:{% endif %}{% for c in m.tool_calls %}{{ c.id }}:{{ c.type }}:{{ c.function.name }}:{{ c.function.arguments.query }}:{{ c.function.arguments.limit }}:{{ c.function.arguments.filters.tags[0] }}{% endfor %}{% elif m.role == 'tool' %}|{{ m.tool_call_id }}:{{ m.content }}{% endif %}{% endfor %}", "", "", "", "");
    defer template.deinit();
    const messages = [_]Message{
        .{ .role = "assistant", .content = "", .content_is_null = true, .tool_calls = &.{.{
            .id = "call_1",
            .name = "search",
            .arguments = "{\"query\":\"anatomy\",\"limit\":3,\"filters\":{\"tags\":[\"science\"]}}",
        }} },
        .{ .role = "tool", .content = "AZURE-731", .tool_call_id = "call_1" },
    };
    const prompt = try template.apply(alloc, &messages, true);
    defer alloc.free(prompt);
    try std.testing.expectEqualStrings("null:call_1:function:search:anatomy:3:science|call_1:AZURE-731", prompt);
    try std.testing.expectError(error.ToolHistoryRequiresChatTemplate, formatMessages(alloc, &messages));
}

test "chat template enable_thinking false opens an explicit final channel" {
    const allocator = std.testing.allocator;
    const source =
        "{{ bos_token }}" ++
        "{%- if add_generation_prompt -%}" ++
        "{%- if enable_thinking is defined and not enable_thinking -%}" ++
        "{{ '<|channel>final\\n<channel|>' }}" ++
        "{%- else -%}" ++
        "{{ '<|channel>thought\\n<channel|>' }}" ++
        "{%- endif -%}" ++
        "{%- endif -%}";
    var template = try ChatTemplate.init(allocator, source, "<bos>", "", "", "");
    defer template.deinit();

    const messages = [_]Message{.{ .role = "user", .content = "hello" }};
    const default_prompt = try template.apply(allocator, &messages, true);
    defer allocator.free(default_prompt);
    try std.testing.expectEqualStrings(
        "<bos><|channel>thought\n<channel|>",
        default_prompt,
    );
    try std.testing.expect(!promptOpensGemma4FinalChannel(default_prompt));

    const final_prompt = try template.applyWithOptions(allocator, &messages, .{
        .enable_thinking = false,
    });
    defer allocator.free(final_prompt);
    try std.testing.expectEqualStrings(
        "<bos><|channel>final\n<channel|>",
        final_prompt,
    );
    try std.testing.expect(promptOpensGemma4FinalChannel(final_prompt));
    try std.testing.expect(promptOpensGemma4FinalChannel(
        "<bos><|channel>final\n<channel|>\n",
    ));
    try std.testing.expect(configPromptOpensGemma4FinalChannel(.{
        .family = .gemma,
        .gemma4_channel_protocol = true,
    }, final_prompt));
    try std.testing.expect(!configPromptOpensGemma4FinalChannel(.{
        .family = .gemma,
    }, final_prompt));
}

test "serving chat templates preserve ChatML Llama and Gemma prompt bytes" {
    const allocator = std.testing.allocator;
    const messages = [_]Message{
        .{ .role = "user", .content = "Hello" },
        .{ .role = "assistant", .content = "Hi" },
    };
    const cases = [_]struct {
        source: []const u8,
        bos: []const u8,
        expected: []const u8,
    }{
        .{
            .source = "{%- for message in messages %}\n{{ '<|im_start|>' + message['role'] + '\\n' + message['content'] + '<|im_end|>\\n' }}\n{%- endfor %}\n{%- if add_generation_prompt %}\n{{ '<|im_start|>assistant\\n' }}\n{%- endif %}",
            .bos = "",
            .expected = "<|im_start|>user\nHello<|im_end|>\n<|im_start|>assistant\nHi<|im_end|>\n<|im_start|>assistant\n",
        },
        .{
            .source = "{{ bos_token }}{%- for message in messages %}\n{{ '<|start_header_id|>' + message['role'] + '<|end_header_id|>\\n\\n' + message['content'] + '<|eot_id|>' }}\n{%- endfor %}\n{%- if add_generation_prompt %}{{ '<|start_header_id|>assistant<|end_header_id|>\\n\\n' }}{%- endif %}",
            .bos = "<|begin_of_text|>",
            .expected = "<|begin_of_text|><|start_header_id|>user<|end_header_id|>\n\nHello<|eot_id|><|start_header_id|>assistant<|end_header_id|>\n\nHi<|eot_id|><|start_header_id|>assistant<|end_header_id|>\n\n",
        },
        .{
            .source = "{{ bos_token }}{%- for message in messages %}\n{{ '<start_of_turn>' + message['role'] + '\\n' + message['content'] + '<end_of_turn>\\n' }}\n{%- endfor %}\n{%- if add_generation_prompt %}{{ '<start_of_turn>assistant\\n' }}{%- endif %}",
            .bos = "<bos>",
            .expected = "<bos><start_of_turn>user\nHello<end_of_turn>\n<start_of_turn>assistant\nHi<end_of_turn>\n<start_of_turn>assistant\n",
        },
    };
    for (cases) |case| {
        var template = try ChatTemplate.init(allocator, case.source, case.bos, "", "", "");
        defer template.deinit();
        const prompt = try template.apply(allocator, &messages, true);
        defer allocator.free(prompt);
        try std.testing.expectEqualStrings(case.expected, prompt);
    }
}

test "final channel projection requires exact header and stops before trailing channels" {
    const header = [_]i32{ 102, 103, 104, 101 };
    const ids = [_]i64{ 7, 101, 9, 102, 103, 104, 101, 10, 106 };
    try std.testing.expectEqual(@as(?usize, 7), finalChannelContentStart(&ids, 101));
    try std.testing.expectEqualSlices(i64, &.{ 10, 106 }, finalChannelTokenSlice(&ids, 101));
    try std.testing.expectEqualSlices(i64, &ids, finalChannelTokenSlice(&ids, null));
    try std.testing.expectEqualSlices(i64, &ids, finalChannelTokenSlice(&ids, 999));
    const range = completeFinalChannelRange(&ids, &header, 101, 102, 106) orelse
        return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(usize, 7), range.start);
    try std.testing.expectEqual(@as(usize, 8), range.end);
    try std.testing.expectEqualSlices(
        i64,
        &.{10},
        finalResponseTokenSlice(&ids, true, false, 101, &header, 102, 106),
    );

    const malformed_trailing = [_]i64{
        7,   101, 9,   102, 103, 104, 101, 10,
        102, 103, 104, 101, 7,   106,
    };
    try std.testing.expectEqualSlices(
        i64,
        &.{10},
        finalResponseTokenSlice(&malformed_trailing, true, false, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{10},
        finalResponseTokenSlice(&.{ 102, 103, 104, 101, 10, 101, 7 }, true, false, 101, &header, 102, 106),
    );
    // Without any explicit header in the stream, the bare-close convention
    // applies: content after the first bare <channel|> is the public answer.
    try std.testing.expectEqualSlices(
        i64,
        &.{10},
        finalResponseTokenSlice(&.{ 7, 101, 10 }, true, false, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        finalResponseTokenSlice(&.{ 7, 8 }, true, false, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        finalResponseTokenSlice(&.{ 7, 8 }, true, false, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        finalResponseTokenSlice(&.{ 7, 8 }, true, false, null, &.{}, null, null),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{ 7, 8 },
        finalResponseTokenSlice(&.{ 7, 8 }, false, false, null, &.{}, null, null),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{ 10, 11 },
        finalResponseTokenSlice(&.{ 10, 11, 101, 7 }, true, true, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        finalResponseTokenSlice(&.{ 10, 11 }, true, true, null, &.{}, null, null),
    );
}

test "bare channel close projects public content when no final header exists" {
    const header = [_]i32{ 102, 103, 104, 101 };
    // ggml-org Gemma4 GGUF convention: thought tokens, bare <channel|>,
    // public answer, then <turn|> (possibly repeated as EOS padding).
    try std.testing.expectEqualSlices(
        i64,
        &.{ 20, 21, 22 },
        finalResponseTokenSlice(&.{ 7, 8, 9, 101, 20, 21, 22, 106, 106 }, true, false, 101, &header, 102, 106),
    );
    // Only the first bare close opens public content; a later boundary ends it.
    try std.testing.expectEqualSlices(
        i64,
        &.{20},
        finalResponseTokenSlice(&.{ 7, 101, 20, 101, 21 }, true, false, 101, &header, 102, 106),
    );
    // An explicit final header anywhere still wins over the bare-close rule.
    try std.testing.expectEqualSlices(
        i64,
        &.{30},
        finalResponseTokenSlice(&.{ 7, 101, 20, 102, 103, 104, 101, 30, 106 }, true, false, 101, &header, 102, 106),
    );
    // Content of an explicitly opened non-final channel stays private; content
    // after its bare close is public.
    try std.testing.expectEqualSlices(
        i64,
        &.{40},
        finalResponseTokenSlice(&.{ 102, 103, 105, 101, 7, 8, 101, 40, 106 }, true, false, 101, &header, 102, 106),
    );
    // A bare close with nothing after it fails closed.
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        finalResponseTokenSlice(&.{ 7, 101 }, true, false, 101, &header, 102, 106),
    );
    // An unterminated explicit header fails closed.
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        finalResponseTokenSlice(&.{ 102, 103, 7, 8 }, true, false, 101, &header, 102, 106),
    );
}

test "reasoning channel projection separates private thought from public content" {
    const header = [_]i32{ 102, 103, 104, 101 };
    try std.testing.expectEqualSlices(
        i64,
        &.{ 7, 8, 9 },
        reasoningResponseTokenSlice(&.{ 7, 8, 9, 101, 20, 21, 106 }, true, false, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{ 7, 8 },
        reasoningResponseTokenSlice(&.{ 7, 8, 102, 103, 104, 101, 20, 106 }, true, false, 101, &header, 102, 106),
    );
    // A late explicit final header must not retroactively classify the prior
    // bare-close marker or tentative public text as private reasoning.
    try std.testing.expectEqualSlices(
        i64,
        &.{ 7, 8 },
        reasoningResponseTokenSlice(&.{ 7, 8, 101, 20, 102, 103, 104, 101, 21, 106 }, true, false, 101, &header, 102, 106),
    );
    // The same malformed transition remains bounded when reasoning begins
    // with an explicit private-channel header.
    try std.testing.expectEqualSlices(
        i64,
        &.{ 7, 8 },
        reasoningResponseTokenSlice(&.{ 102, 103, 105, 101, 7, 8, 101, 20, 102, 103, 104, 101, 21, 106 }, true, false, 101, &header, 102, 106),
    );
    // An explicitly emitted private header is protocol, not reasoning text.
    try std.testing.expectEqualSlices(
        i64,
        &.{ 7, 8 },
        reasoningResponseTokenSlice(&.{ 102, 103, 105, 101, 7, 8, 101, 20, 106 }, true, false, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{ 7, 8 },
        reasoningResponseTokenSlice(&.{ 7, 8 }, true, false, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        reasoningResponseTokenSlice(&.{ 20, 21 }, true, true, 101, &header, 102, 106),
    );
    try std.testing.expectEqualSlices(
        i64,
        &.{},
        reasoningResponseTokenSlice(&.{ 7, 8 }, false, false, null, &.{}, null, null),
    );
}

test "streaming completion emits bare-channel public content once" {
    const Capture = struct {
        text: std.ArrayListUnmanaged(u8) = .empty,

        fn callback(ctx: *anyopaque, delta: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.text.appendSlice(std.testing.allocator, delta) catch return false;
            return true;
        }
    };

    var capture = Capture{};
    defer capture.text.deinit(std.testing.allocator);
    const emitted = try std.testing.allocator.dupe(u8, "");
    defer std.testing.allocator.free(emitted);
    const state = StreamingTextState{ .emitted_text = emitted };

    try std.testing.expect(emitCompletedProjectionDelta(&state, &capture, Capture.callback, "public answer"));
    try std.testing.expectEqualStrings("public answer", capture.text.items);

    const already_emitted = StreamingTextState{ .emitted_text = capture.text.items };
    try std.testing.expect(emitCompletedProjectionDelta(&already_emitted, &capture, Capture.callback, "public answer"));
    try std.testing.expectEqualStrings("public answer", capture.text.items);
}

test "streaming emitted text replacement preserves ownership on OOM" {
    const allocator = std.testing.allocator;
    const original = try allocator.dupe(u8, "already emitted");
    var state = StreamingTextState{ .emitted_text = original };
    defer allocator.free(state.emitted_text);

    var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
    try std.testing.expectError(
        error.OutOfMemory,
        replaceStreamingEmittedText(failing.allocator(), &state, "replacement"),
    );
    try std.testing.expect(state.emitted_text.ptr == original.ptr);
    try std.testing.expectEqualStrings("already emitted", state.emitted_text);
}

test "raw token diagnostics retain private generated ids" {
    const raw = [_]i64{ 7, 8 };
    const public = finalResponseTokenSlice(&raw, true, false, 101, &.{ 102, 103, 104, 101 }, 102, 106);
    try std.testing.expectEqual(@as(usize, 0), public.len);
    try std.testing.expectEqualSlices(i64, &raw, generationResultTokenSlice(&raw, public, true));
    try std.testing.expectEqualSlices(i64, public, generationResultTokenSlice(&raw, public, false));
}

test "streaming final channel projection ignores intermediate boundaries and streams final text" {
    const allocator = std.testing.allocator;
    const tokenizer_json =
        \\{
        \\  "model": {
        \\    "type": "BPE",
        \\    "vocab": {
        \\      "<unk>": 0,
        \\      "reasoning": 7,
        \\      "answer": 8,
        \\      " follows": 9,
        \\      "<channel|>": 101,
        \\      "<turn|>": 106
        \\    },
        \\    "merges": []
        \\  },
        \\  "added_tokens": [
        \\    {"id": 101, "content": "<channel|>", "special": true},
        \\    {"id": 106, "content": "<turn|>", "special": true}
        \\  ]
        \\}
    ;

    var tok = try hf_tokenizer.HfTokenizer.loadFromBytes(allocator, tokenizer_json);
    defer tok.deinitSelf();
    const tokenizer = tok.tokenizer();
    try std.testing.expectEqual(@as(?i32, 101), try resolveTokenId(tokenizer, allocator, "<channel|>"));
    try std.testing.expectEqual(@as(?i32, 106), try resolveTokenId(tokenizer, allocator, "<turn|>"));

    const Capture = struct {
        allocator: std.mem.Allocator,
        text: std.ArrayListUnmanaged(u8) = .empty,

        fn callback(ctx: *anyopaque, delta: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.text.appendSlice(self.allocator, delta) catch return false;
            return true;
        }
    };

    var capture = Capture{ .allocator = allocator };
    defer capture.text.deinit(allocator);
    var state = StreamingTextState{
        .emitted_text = try allocator.dupe(u8, ""),
        .final_channel_required = true,
        .final_channel_end_token_id = 101,
        .final_channel_header_token_ids = &.{ 102, 103, 104, 101 },
        .channel_start_token_id = 102,
        .turn_end_token_id = 106,
    };
    defer allocator.free(state.emitted_text);

    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{7},
        &state,
        Capture.callback,
        &capture,
    ));
    try std.testing.expectEqualStrings("", capture.text.items);
    try std.testing.expect(!state.saw_final_channel);

    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{ 7, 101, 8 },
        &state,
        Capture.callback,
        &capture,
    ));
    try std.testing.expectEqualStrings("", capture.text.items);
    try std.testing.expect(!state.saw_final_channel);

    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{ 7, 101, 8, 102, 103 },
        &state,
        Capture.callback,
        &capture,
    ));
    try std.testing.expectEqualStrings("", capture.text.items);
    try std.testing.expect(!state.saw_final_channel);

    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{ 7, 101, 8, 102, 103, 104, 101, 8 },
        &state,
        Capture.callback,
        &capture,
    ));
    try std.testing.expectEqualStrings("answer", capture.text.items);
    try std.testing.expect(state.saw_final_channel);

    // The normal autoregressive decoder consumes the turn token as EOS without
    // appending it, while speculative paths may retain it. Neither path should
    // delay or duplicate the final streamed text.
    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{ 7, 101, 8, 102, 103, 104, 101, 8, 9, 106 },
        &state,
        Capture.callback,
        &capture,
    ));
    try std.testing.expectEqualStrings("answer follows", capture.text.items);

    // A malformed continuation after the final channel must fail closed before
    // any subsequent channel name or private content reaches the callback.
    var trailing_capture = Capture{ .allocator = allocator };
    defer trailing_capture.text.deinit(allocator);
    var trailing_state = StreamingTextState{
        .emitted_text = try allocator.dupe(u8, ""),
        .final_channel_required = true,
        .final_channel_end_token_id = 101,
        .final_channel_header_token_ids = &.{ 102, 103, 104, 101 },
        .channel_start_token_id = 102,
        .turn_end_token_id = 106,
    };
    defer allocator.free(trailing_state.emitted_text);
    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{ 7, 101, 8, 102, 103, 104, 101, 8, 9, 101, 7 },
        &trailing_state,
        Capture.callback,
        &trailing_capture,
    ));
    try std.testing.expectEqualStrings("answer follows", trailing_capture.text.items);

    // When the prompt already opened the public final channel, stream content
    // immediately but retain the same fail-closed boundary enforcement.
    var preopened_capture = Capture{ .allocator = allocator };
    defer preopened_capture.text.deinit(allocator);
    var preopened_state = StreamingTextState{
        .emitted_text = try allocator.dupe(u8, ""),
        .final_channel_required = true,
        .final_channel_preopened = true,
        .final_channel_end_token_id = 101,
        .final_channel_header_token_ids = &.{ 102, 103, 104, 101 },
        .channel_start_token_id = 102,
        .turn_end_token_id = 106,
        .final_channel_content_start = 0,
        .saw_final_channel = true,
    };
    defer allocator.free(preopened_state.emitted_text);
    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{8},
        &preopened_state,
        Capture.callback,
        &preopened_capture,
    ));
    try std.testing.expectEqualStrings("answer", preopened_capture.text.items);
    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{ 8, 9, 101, 7 },
        &preopened_state,
        Capture.callback,
        &preopened_capture,
    ));
    try std.testing.expectEqualStrings("answer follows", preopened_capture.text.items);

    // Tokenizer metadata is part of the security boundary. A channel-aware
    // model with an incomplete protocol vocabulary must buffer indefinitely
    // rather than falling back to raw reasoning text.
    var incomplete_capture = Capture{ .allocator = allocator };
    defer incomplete_capture.text.deinit(allocator);
    var incomplete_state = StreamingTextState{
        .emitted_text = try allocator.dupe(u8, ""),
        .final_channel_required = true,
        .final_channel_end_token_id = 101,
        .final_channel_header_token_ids = &.{ 102, 103, 104, 101 },
        .channel_start_token_id = 102,
        .turn_end_token_id = null,
    };
    defer allocator.free(incomplete_state.emitted_text);
    try std.testing.expect(try emitDecodedDeltaForTokenizer(
        tokenizer,
        allocator,
        &.{ 7, 101, 8 },
        &incomplete_state,
        Capture.callback,
        &incomplete_capture,
    ));
    try std.testing.expectEqualStrings("", incomplete_capture.text.items);
}

test "shouldAddBosToken keeps bos when prompt lacks literal prefix" {
    try std.testing.expect(shouldAddBosToken("Hello", true, "<bos>"));
    try std.testing.expect(!shouldAddBosToken("Hello", false, "<bos>"));
}

test "markStepFailed marks every claimed work failed and ready" {
    const allocator = std.testing.allocator;
    var dummy_state = NativeDecodeState.initContiguous(allocator);
    defer dummy_state.kv_block_ids.deinit(allocator);
    defer dummy_state.moe_runtime.deinit();

    var dec_a = NativeGenerationPipeline.PendingDecodeBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_id = 7,
        .seq_len = 4,
    };
    var pre_a = NativeGenerationPipeline.PendingPrefillBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_ids = &.{},
        .seq_len = 4,
        .query_seq_len = 2,
        .wants_last_logits = true,
    };

    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = @ptrCast(&dec_a), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 4, .kv_sequence_len = 4, .kv_position_offset = 0 },
        .{ .work_ptr = @ptrCast(&pre_a), .phase = .prefill, .query_sequence_len = 2, .total_sequence_len = 4, .kv_sequence_len = 2, .kv_position_offset = 0 },
    };

    NativeGenerationPipeline.markStepFailed(&items, error.OutOfMemory);

    try std.testing.expect(dec_a.ready.load(.acquire));
    try std.testing.expectEqual(@as(?anyerror, error.OutOfMemory), dec_a.failure);
    try std.testing.expect(dec_a.logits == null);

    try std.testing.expect(pre_a.ready.load(.acquire));
    try std.testing.expectEqual(@as(?anyerror, error.OutOfMemory), pre_a.failure);
    try std.testing.expect(pre_a.logits == null);
}

test "completeClaimedStepBeforePublish removes scheduler work before ready publication" {
    const allocator = std.testing.allocator;
    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    var lease = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease);
    var peer_lease = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(peer_lease);

    var dummy_state = NativeDecodeState.initContiguous(allocator);
    defer dummy_state.deinit();
    var work = NativeGenerationPipeline.PendingDecodeBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_id = 7,
        .seq_len = 4,
    };

    coordinator.beginDecode(&lease, 4);
    try coordinator.enqueueDecodeWork(lease, @ptrCast(&work), 5, 5, 0, .{});
    var peer_work: u8 = 0;
    coordinator.beginDecode(&peer_lease, 4);
    try coordinator.enqueueDecodeWork(peer_lease, @ptrCast(&peer_work), 5, 5, 0, .{});

    var claimed = std.ArrayListUnmanaged(runtime.scheduler.native_generate.StepItem).empty;
    defer claimed.deinit(allocator);
    try std.testing.expect(try coordinator.claimStep(
        allocator,
        &lease,
        @ptrCast(&work),
        .decode,
        .{ .max_items = 1, .max_query_tokens = 1 },
        &claimed,
    ));
    try std.testing.expectEqual(@as(usize, 1), claimed.items.len);

    var pending_was_removed = false;
    var ownership_was_released = false;
    var ready_was_clear = false;
    const ProbePublisher = struct {
        scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        work: *NativeGenerationPipeline.PendingDecodeBatchWork,
        peer_lease: *runtime.scheduler.native_generate.Lease,
        pending_was_removed: *bool,
        ownership_was_released: *bool,
        ready_was_clear: *bool,

        fn publish(self: @This(), _: []const runtime.scheduler.native_generate.StepItem) void {
            self.pending_was_removed.* = self.scheduler.pendingKvBlocksEstimate(@ptrCast(self.work), .decode) == null;
            self.ownership_was_released.* = self.scheduler.tryAcquireTurn(self.peer_lease, .decode);
            if (self.ownership_was_released.*) self.scheduler.finishTurn(self.peer_lease, .decode);
            self.ready_was_clear.* = !self.work.ready.load(.acquire);
            self.work.ready.store(true, .release);
        }
    };

    NativeGenerationPipeline.completeClaimedStepBeforePublish(
        &coordinator,
        &lease,
        claimed.items,
        ProbePublisher{
            .scheduler = &coordinator,
            .work = &work,
            .peer_lease = &peer_lease,
            .pending_was_removed = &pending_was_removed,
            .ownership_was_released = &ownership_was_released,
            .ready_was_clear = &ready_was_clear,
        },
    );

    try std.testing.expect(pending_was_removed);
    try std.testing.expect(ownership_was_released);
    try std.testing.expect(ready_was_clear);
    try std.testing.expect(work.ready.load(.acquire));
}

test "Metal greedy step publishes independent page choices without vocabulary rows" {
    const a = std.testing.allocator;
    var state = NativeDecodeState.initContiguous(a);
    defer state.deinit();
    var first = NativeGenerationPipeline.PendingDecodeBatchWork{ .allocator = a, .decode_state = &state, .token_id = 7, .seq_len = 9, .wants_greedy = true };
    var second = NativeGenerationPipeline.PendingDecodeBatchWork{ .allocator = a, .decode_state = &state, .token_id = 11, .seq_len = 31, .wants_greedy = true };
    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = @ptrCast(&first), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 9, .kv_sequence_len = 9, .kv_position_offset = 0 },
        .{ .work_ptr = @ptrCast(&second), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 31, .kv_sequence_len = 31, .kv_position_offset = 0 },
    };
    const publisher = NativeGenerationPipeline.SuccessfulStepPublisher{ .vocab_size = 262144, .logits = null, .max_query_seq_len = 1, .greedy_tokens = &.{ 17, 29 } };
    publisher.publish(&items);
    try std.testing.expect(first.ready.load(.acquire) and second.ready.load(.acquire));
    try std.testing.expectEqual(@as(u32, 17), first.greedy_token.?);
    try std.testing.expectEqual(@as(u32, 29), second.greedy_token.?);
    try std.testing.expect(first.logits == null and second.logits == null);
    try std.testing.expectEqual(@as(usize, 2), state.max_native_step_items);
    const singleton = NativeGenerationPipeline.SuccessfulStepPublisher{ .vocab_size = 262144, .logits = null, .max_query_seq_len = 1, .greedy_tokens = &.{17} };
    singleton.publish(items[0..1]);
    // A singleton tail cannot erase the earlier measured multirow step.
    try std.testing.expectEqual(@as(usize, 2), state.max_native_step_items);
    state.max_native_step_items = 0;
    singleton.publish(items[0..1]);
    try std.testing.expectEqual(@as(usize, 1), state.max_native_step_items);
}

test "dispatchStepLogits dupes per-item rows and respects wants_last_logits" {
    const allocator = std.testing.allocator;
    var dummy_state = NativeDecodeState.initContiguous(allocator);
    defer dummy_state.kv_block_ids.deinit(allocator);
    defer dummy_state.moe_runtime.deinit();

    var dec_w = NativeGenerationPipeline.PendingDecodeBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_id = 0,
        .seq_len = 4,
    };
    var pre_with_logits = NativeGenerationPipeline.PendingPrefillBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_ids = &.{},
        .seq_len = 4,
        .query_seq_len = 2,
        .wants_last_logits = true,
    };
    var pre_no_logits = NativeGenerationPipeline.PendingPrefillBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_ids = &.{},
        .seq_len = 4,
        .query_seq_len = 2,
        .wants_last_logits = false,
    };
    defer if (dec_w.logits) |buf| allocator.free(buf);
    defer if (pre_with_logits.logits) |buf| allocator.free(buf);

    // Vocab size 2, max_query_seq_len 2 → each item contributes 2 rows of 2
    // floats. The dispatch reads the (query_sequence_len - 1)th row.
    const vocab_size: usize = 2;
    const max_query: usize = 2;
    var logits = [_]f32{
        // Item 0 (decode, q=1) → row 0 starts at 0; (q-1) = 0
        10, 11, 0,  0,
        // Item 1 (prefill q=2, wants logits) → (q-1)=1 → row at idx*max_query + 1 = 3
        0,  0,  22, 23,
        // Item 2 (prefill q=2, no logits) → row 5
        0,  0,  33, 34,
    };

    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = @ptrCast(&dec_w), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 4, .kv_sequence_len = 4, .kv_position_offset = 0 },
        .{ .work_ptr = @ptrCast(&pre_with_logits), .phase = .prefill, .query_sequence_len = 2, .total_sequence_len = 4, .kv_sequence_len = 2, .kv_position_offset = 0 },
        .{ .work_ptr = @ptrCast(&pre_no_logits), .phase = .prefill, .query_sequence_len = 2, .total_sequence_len = 4, .kv_sequence_len = 2, .kv_position_offset = 0 },
    };

    NativeGenerationPipeline.dispatchStepLogits(vocab_size, &items, &logits, max_query);

    try std.testing.expect(dec_w.ready.load(.acquire));
    try std.testing.expectEqualSlices(f32, &.{ 10, 11 }, dec_w.logits.?);
    try std.testing.expect(pre_with_logits.ready.load(.acquire));
    try std.testing.expectEqualSlices(f32, &.{ 22, 23 }, pre_with_logits.logits.?);
    try std.testing.expect(pre_no_logits.ready.load(.acquire));
    try std.testing.expect(pre_no_logits.logits == null);
}

test "dispatchStepLogits records dupe failure per-work without aborting peers" {
    const allocator = std.testing.allocator;
    var dummy_state = NativeDecodeState.initContiguous(allocator);
    defer dummy_state.kv_block_ids.deinit(allocator);
    defer dummy_state.moe_runtime.deinit();

    // Configure a failing allocator that refuses its very first allocation,
    // so the dupe for the middle work fails while peers still succeed.
    var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
    const failing_alloc = failing.allocator();

    var dec_a = NativeGenerationPipeline.PendingDecodeBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_id = 0,
        .seq_len = 1,
    };
    var dec_b = NativeGenerationPipeline.PendingDecodeBatchWork{
        .allocator = failing_alloc,
        .decode_state = &dummy_state,
        .token_id = 0,
        .seq_len = 1,
    };
    var dec_c = NativeGenerationPipeline.PendingDecodeBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_id = 0,
        .seq_len = 1,
    };
    defer if (dec_a.logits) |buf| allocator.free(buf);
    defer if (dec_c.logits) |buf| allocator.free(buf);

    const vocab_size: usize = 2;
    var logits = [_]f32{ 1, 2, 3, 4, 5, 6 };
    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = @ptrCast(&dec_a), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
        .{ .work_ptr = @ptrCast(&dec_b), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
        .{ .work_ptr = @ptrCast(&dec_c), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
    };

    NativeGenerationPipeline.dispatchStepLogits(vocab_size, &items, &logits, 1);

    try std.testing.expect(dec_a.ready.load(.acquire));
    try std.testing.expect(dec_a.failure == null);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, dec_a.logits.?);

    try std.testing.expect(dec_b.ready.load(.acquire));
    try std.testing.expect(dec_b.failure != null);
    try std.testing.expect(dec_b.logits == null);

    // The failing dupe must not stop dec_c's dispatch.
    try std.testing.expect(dec_c.ready.load(.acquire));
    try std.testing.expect(dec_c.failure == null);
    try std.testing.expectEqualSlices(f32, &.{ 5, 6 }, dec_c.logits.?);
}

test "rollbackPrefillReservations is a no-op when reserved_count is 0" {
    const allocator = std.testing.allocator;
    var dummy_state = NativeDecodeState.initContiguous(allocator);
    defer dummy_state.kv_block_ids.deinit(allocator);
    defer dummy_state.moe_runtime.deinit();

    // Even though the prefill pending work has a non-zero reserved entry,
    // reserved_count = 0 means no rollback should be attempted. We can
    // exercise this without a real KvManager because the rollback function
    // returns early before touching decode_state.
    var pre = NativeGenerationPipeline.PendingPrefillBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_ids = &.{},
        .seq_len = 4,
        .query_seq_len = 2,
        .wants_last_logits = false,
    };
    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = @ptrCast(&pre), .phase = .prefill, .query_sequence_len = 2, .total_sequence_len = 4, .kv_sequence_len = 2, .kv_position_offset = 0 },
    };
    const reserved = [_]usize{42};

    NativeGenerationPipeline.rollbackPrefillReservations(&items, &reserved, 0);
    // No assertion needed: success means we did not attempt a rollback that
    // would have touched the unconfigured dummy_state. If the function had
    // attempted to call truncateGeneratedTokens with reserved=42, the
    // unconfigured state would have crashed.
}

test "runStepLoop drives stub driver to completion and reports per-iteration budget" {
    const allocator = std.testing.allocator;
    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    var lease = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease);

    var work_byte: u8 = 1;
    coordinator.beginDecode(&lease, 4);
    try coordinator.enqueueDecodeWork(lease, @ptrCast(&work_byte), 5, 5, 0, .{});

    const StubDriver = struct {
        coordinator: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        ready: bool = false,
        budget_calls: usize = 0,
        execute_calls: usize = 0,
        last_claim_size: usize = 0,
        prestep_calls: usize = 0,

        pub fn isReady(self: *const @This()) bool {
            return self.ready;
        }

        pub fn stepBudget(self: *@This()) runtime.scheduler.native_generate.StepBudget {
            self.budget_calls += 1;
            return self.coordinator.defaultStepBudget();
        }

        pub fn preStep(self: *@This()) void {
            self.prestep_calls += 1;
        }

        pub fn execute(
            self: *@This(),
            scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
            lease_ptr: *runtime.scheduler.native_generate.Lease,
            claimed: []const runtime.scheduler.native_generate.StepItem,
        ) void {
            self.execute_calls += 1;
            self.last_claim_size = claimed.len;
            scheduler.completeStep(lease_ptr, claimed);
            self.ready = true;
        }
    };

    var driver = StubDriver{ .coordinator = &coordinator };
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();

    try runStepLoop(allocator, &coordinator, &lease, @ptrCast(&work_byte), .decode, io_impl.io(), null, &driver);

    try std.testing.expect(driver.ready);
    try std.testing.expectEqual(@as(usize, 1), driver.execute_calls);
    try std.testing.expectEqual(@as(usize, 1), driver.last_claim_size);
    try std.testing.expectEqual(@as(usize, 1), driver.prestep_calls);
    try std.testing.expectEqual(@as(usize, 1), driver.budget_calls);
    try std.testing.expectEqual(@as(usize, 0), coordinator.pending_decode.items.len);
}

test "generation deadline cancels queued steps in inline and dedicated execution" {
    const Coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator;
    for ([_]bool{ false, true }) |dedicated| {
        var threaded = std.Io.Threaded.init(std.testing.allocator, .{});
        defer threaded.deinit();
        const io = threaded.io();
        var coordinator = Coordinator.init(std.testing.allocator);
        defer coordinator.deinit();
        var wake: std.Io.Event = .unset;
        if (dedicated) coordinator.registerExecutor(&wake, io);
        defer if (dedicated) coordinator.unregisterExecutor();
        var lease = try coordinator.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .max_tokens = 1 });
        defer coordinator.release(lease);
        coordinator.beginDecode(&lease, 4);
        var work: u8 = 0;
        try coordinator.enqueueDecodeWork(lease, &work, 5, 4, 0, .{});
        const Driver = struct {
            checks: usize = 0,
            allowed_checks: usize,
            pub fn checkControl(self: *@This()) !void {
                self.checks += 1;
                if (self.checks > self.allowed_checks) return error.Timeout;
            }
            pub fn isReady(_: *const @This()) bool {
                return false;
            }
            pub fn stepBudget(_: *const @This()) runtime.scheduler.native_generate.StepBudget {
                unreachable;
            }
            pub fn execute(_: *@This(), _: *Coordinator, _: *runtime.scheduler.native_generate.Lease, _: []const runtime.scheduler.native_generate.StepItem) void {
                unreachable;
            }
        };
        // Dedicated execution first waits for a peer that never claims work.
        // Its timed event wait must wake and recheck the caller's deadline.
        var driver: Driver = .{ .allowed_checks = if (dedicated) 1 else 0 };
        try std.testing.expectError(error.Timeout, runStepLoop(std.testing.failing_allocator, &coordinator, &lease, &work, .decode, io, null, &driver));
        try std.testing.expectEqual(@as(usize, 0), coordinator.pending_decode.items.len);
        try std.testing.expect(coordinator.in_turn == null);
        try std.testing.expect(coordinator.waiters == null);
    }
}

test "runStepLoop cancellation removes idle stack work without executing it" {
    const allocator = std.testing.allocator;
    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    var lease = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease);

    var work_byte: u8 = 1;
    coordinator.beginDecode(&lease, 4);
    try coordinator.enqueueDecodeWork(lease, @ptrCast(&work_byte), 5, 5, 0, .{});

    const StubDriver = struct {
        pub fn isReady(_: *const @This()) bool {
            return false;
        }

        pub fn stepBudget(_: *@This()) runtime.scheduler.native_generate.StepBudget {
            unreachable;
        }

        pub fn execute(
            _: *@This(),
            _: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
            _: *runtime.scheduler.native_generate.Lease,
            _: []const runtime.scheduler.native_generate.StepItem,
        ) void {
            unreachable;
        }
    };

    var driver = StubDriver{};
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();

    try std.testing.expectError(
        error.Canceled,
        runStepLoop(
            allocator,
            &coordinator,
            &lease,
            @ptrCast(&work_byte),
            .decode,
            io_impl.io(),
            error.Canceled,
            &driver,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), coordinator.pending_decode.items.len);
    try std.testing.expectEqual(@as(?runtime.scheduler.native_generate.RequestId, null), coordinator.in_turn);
}

test "runStepLoop yields when no step is currently claimable" {
    const allocator = std.testing.allocator;
    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    var lease = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease);

    // Build a leader work pointer that is NOT enqueued — claimStep will fail.
    // After two yields, the driver reports ready to terminate the loop.
    var ghost_work: u8 = 0;

    const StubDriver = struct {
        ready_after: usize,
        cycles: usize = 0,

        pub fn isReady(self: *@This()) bool {
            self.cycles += 1;
            return self.cycles > self.ready_after;
        }

        pub fn stepBudget(_: *@This()) runtime.scheduler.native_generate.StepBudget {
            return .{ .max_items = 8, .max_query_tokens = 64 };
        }

        pub fn execute(
            _: *@This(),
            _: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
            _: *runtime.scheduler.native_generate.Lease,
            _: []const runtime.scheduler.native_generate.StepItem,
        ) void {
            // Should never run because the leader is not enqueued.
            unreachable;
        }
    };

    var driver = StubDriver{ .ready_after = 2 };
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();

    try runStepLoop(allocator, &coordinator, &lease, @ptrCast(&ghost_work), .decode, io_impl.io(), null, &driver);

    // The loop should have spun until isReady() returned true after ~3 calls
    // (the count begins at 1 inside isReady; ready_after=2 means: cycles 1,2
    // return false, cycle 3 returns true).
    try std.testing.expect(driver.cycles >= 3);
}

test "runStepLoop drains a multi-item step from a stub driver" {
    const allocator = std.testing.allocator;
    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    var lease_a = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease_a);
    var lease_b = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease_b);

    var work_a: u8 = 1;
    var work_b: u8 = 2;

    coordinator.beginDecode(&lease_a, 4);
    coordinator.beginDecode(&lease_b, 4);
    try coordinator.enqueueDecodeWork(lease_a, @ptrCast(&work_a), 5, 5, 0, .{});
    try coordinator.enqueueDecodeWork(lease_b, @ptrCast(&work_b), 5, 5, 0, .{});

    const StubDriver = struct {
        coordinator: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
        leader_ptr: *anyopaque,
        ready: bool = false,
        observed_size: usize = 0,

        pub fn isReady(self: *const @This()) bool {
            return self.ready;
        }

        pub fn stepBudget(self: *const @This()) runtime.scheduler.native_generate.StepBudget {
            return self.coordinator.defaultStepBudget();
        }

        pub fn execute(
            self: *@This(),
            scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
            lease_ptr: *runtime.scheduler.native_generate.Lease,
            claimed: []const runtime.scheduler.native_generate.StepItem,
        ) void {
            self.observed_size = claimed.len;
            scheduler.completeStep(lease_ptr, claimed);
            self.ready = true;
        }
    };

    var driver = StubDriver{ .coordinator = &coordinator, .leader_ptr = @ptrCast(&work_a) };
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();

    try runStepLoop(allocator, &coordinator, &lease_a, @ptrCast(&work_a), .decode, io_impl.io(), null, &driver);

    try std.testing.expect(driver.ready);
    // Both pending decodes should have been packed into the single step.
    try std.testing.expectEqual(@as(usize, 2), driver.observed_size);
    try std.testing.expectEqual(@as(usize, 0), coordinator.pending_decode.items.len);
}

test "stepBudgetFromState reflects KV pool headroom and applies safety margin" {
    const allocator = std.testing.allocator;

    var kv_manager = runtime.kv.manager.KvManager.init(allocator);
    defer kv_manager.deinit();
    const pool_id = try kv_manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_kv_heads = 1,
        .head_dim = 4,
    });

    var decode_state = NativeDecodeState.initPaged(allocator, &kv_manager, pool_id, null);
    defer {
        decode_state.kv_block_ids.deinit(allocator);
        decode_state.moe_runtime.deinit();
    }
    try decode_state.ensureAttached();

    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    // No cap configured → no max_kv_blocks plumbed, scheduler treats unbounded.
    var budget = stepBudgetFromState(&coordinator, &decode_state);
    try std.testing.expect(budget.max_kv_blocks == null);

    kv_manager.setPoolTargetMaxBlocks(pool_id, 8);
    budget = stepBudgetFromState(&coordinator, &decode_state);
    // Pool empty: 8 available, minus 1 safety margin = 7.
    try std.testing.expectEqual(@as(?usize, 7), budget.max_kv_blocks);

    // Consume some pool blocks; the budget should shrink correspondingly.
    if (decode_state.sequence_id) |sid| {
        try kv_manager.appendTokens(sid, 12); // 12 / 4 page_size = 3 live blocks
    }
    budget = stepBudgetFromState(&coordinator, &decode_state);
    // 8 cap - 3 live = 5 grow_room + 0 free = 5; minus safety = 4.
    try std.testing.expectEqual(@as(?usize, 4), budget.max_kv_blocks);

    // Saturate the cap; budget should clamp to zero.
    kv_manager.setPoolTargetMaxBlocks(pool_id, 1);
    budget = stepBudgetFromState(&coordinator, &decode_state);
    // 1 cap - 3 live = 0 (clamped) + 0 free = 0; safety subtraction also clamps to 0.
    try std.testing.expectEqual(@as(?usize, 0), budget.max_kv_blocks);
}

test "notePendingKvBlocksFromState plumbs estimate to scheduler" {
    const allocator = std.testing.allocator;

    var kv_manager = runtime.kv.manager.KvManager.init(allocator);
    defer kv_manager.deinit();
    const pool_id = try kv_manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_kv_heads = 1,
        .head_dim = 4,
    });

    var decode_state = NativeDecodeState.initPaged(allocator, &kv_manager, pool_id, null);
    defer {
        decode_state.kv_block_ids.deinit(allocator);
        decode_state.moe_runtime.deinit();
    }
    try decode_state.ensureAttached();
    if (decode_state.sequence_id) |sid| {
        // Sequence holds 6 tokens — tail has 2 tokens of slack in a 4-page.
        try kv_manager.appendTokens(sid, 6);
    }

    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    const lease = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease);

    var work_a: u8 = 0;
    try coordinator.enqueueDecodeWork(lease, @ptrCast(&work_a), 7, 7, 0, .{});

    notePendingKvBlocksFromState(&coordinator, &decode_state, @ptrCast(&work_a), .decode, 1);

    // 1 token fits in the existing tail slack → 0 new blocks.
    try std.testing.expectEqual(@as(?usize, 0), coordinator.pendingKvBlocksEstimate(@ptrCast(&work_a), .decode));

    // A larger overflow: 5 tokens vs 2-token slack → 1 new block.
    var work_b: u8 = 1;
    try coordinator.enqueueDecodeWork(lease, @ptrCast(&work_b), 11, 11, 0, .{});
    notePendingKvBlocksFromState(&coordinator, &decode_state, @ptrCast(&work_b), .decode, 5);
    try std.testing.expectEqual(@as(?usize, 1), coordinator.pendingKvBlocksEstimate(@ptrCast(&work_b), .decode));
}

test "notePendingExclusiveStepFromState marks DeepSeek V4 compressed cache work" {
    const allocator = std.testing.allocator;
    var decode_state = NativeDecodeState.initContiguous(allocator);
    defer decode_state.deinit();

    var coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
    defer coordinator.deinit();

    const lease = try coordinator.acquire(.{
        .requested_units = 1,
        .prompt_bytes = 64,
        .max_tokens = 8,
    });
    defer coordinator.release(lease);

    var normal_work: u8 = 0;
    try coordinator.enqueueDecodeWork(lease, @ptrCast(&normal_work), 7, 7, 0, .{});
    notePendingExclusiveStepFromState(&coordinator, &decode_state, @ptrCast(&normal_work), .decode);
    try std.testing.expectEqual(@as(?bool, false), coordinator.pendingRequiresExclusiveStep(@ptrCast(&normal_work), .decode));

    decode_state.deepseek_v4_compressed_cache = try gpt_arch.DeepSeekV4CompressedCache.init(allocator, 1);

    var compressed_work: u8 = 1;
    try coordinator.enqueueDecodeWork(lease, @ptrCast(&compressed_work), 8, 8, 0, .{});
    notePendingExclusiveStepFromState(&coordinator, &decode_state, @ptrCast(&compressed_work), .decode);
    try std.testing.expectEqual(@as(?bool, true), coordinator.pendingRequiresExclusiveStep(@ptrCast(&compressed_work), .decode));
}

test "rollbackPrefillReservations skips decode-phase entries within bounds" {
    const allocator = std.testing.allocator;
    var dummy_state = NativeDecodeState.initContiguous(allocator);
    defer dummy_state.kv_block_ids.deinit(allocator);
    defer dummy_state.moe_runtime.deinit();

    var dec = NativeGenerationPipeline.PendingDecodeBatchWork{
        .allocator = allocator,
        .decode_state = &dummy_state,
        .token_id = 0,
        .seq_len = 1,
    };
    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = @ptrCast(&dec), .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
    };
    const reserved = [_]usize{99};

    // reserved_count = 1 means "the first item was processed"; since that
    // item is a decode (no reservation made), the rollback must not call
    // truncateGeneratedTokens. The fact that this returns cleanly without
    // touching the unconfigured state proves the skip works.
    NativeGenerationPipeline.rollbackPrefillReservations(&items, &reserved, 1);
}

test "scheduled prefill refreshes KV geometry after chunk reservation" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 16,
        .num_kv_heads = 1,
        .head_dim = 8,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    var first_chunk = MixedBatchDecodeItem{
        .state = &state,
        .total_sequence_len = 128,
        .query_sequence_len = 128,
        .kv_sequence_len = 0,
        .kv_position_offset = 99,
        .attention_mode = .paged_prefill,
    };
    const first_reserved = try NativeGenerationPipeline.reserveAndRefreshScheduledPrefill(&first_chunk, 128);
    try std.testing.expectEqual(@as(usize, 128), first_reserved);
    try std.testing.expectEqual(@as(usize, 128), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 128), first_chunk.kv_sequence_len);
    try std.testing.expectEqual(@as(usize, 0), first_chunk.kv_position_offset);

    var second_chunk = MixedBatchDecodeItem{
        .state = &state,
        .total_sequence_len = 256,
        .query_sequence_len = 128,
        // This is the geometry captured while the first chunk was current.
        .kv_sequence_len = 128,
        .kv_position_offset = 99,
        .attention_mode = .paged_prefill,
    };

    const second_reserved = try NativeGenerationPipeline.reserveAndRefreshScheduledPrefill(&second_chunk, 256);

    try std.testing.expectEqual(@as(usize, 128), second_reserved);
    try std.testing.expectEqual(@as(usize, 256), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 256), second_chunk.kv_sequence_len);
    try std.testing.expectEqual(@as(usize, 0), second_chunk.kv_position_offset);
    try std.testing.expectEqual(@as(usize, 128), second_chunk.kv_sequence_len - second_chunk.query_sequence_len);

    var work = NativeGenerationPipeline.PendingPrefillBatchWork{
        .allocator = allocator,
        .decode_state = &state,
        .token_ids = &.{},
        .seq_len = 256,
        .query_seq_len = 128,
        .wants_last_logits = false,
    };
    const claimed = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = @ptrCast(&work), .phase = .prefill, .query_sequence_len = 128, .total_sequence_len = 256, .kv_sequence_len = 128, .kv_position_offset = 0 },
    };
    const reserved = [_]usize{second_reserved};

    NativeGenerationPipeline.rollbackPrefillReservations(&claimed, &reserved, 1);

    try std.testing.expectEqual(@as(usize, 128), state.total_tokens);
    const rolled_back = state.kvView().?;
    try std.testing.expectEqual(@as(usize, 128), rolled_back.token_count);
    try std.testing.expectEqual(@as(usize, 8), rolled_back.logical_block_count);
    try std.testing.expectEqual(@as(usize, 8), rolled_back.logical_blocks.?.len);
    try std.testing.expectEqual(@as(u16, 16), rolled_back.tail_tokens);
    try std.testing.expectEqual(@as(usize, 0), rolled_back.position_offset);
}

test "native decode state paged kv grows in pages" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_kv_heads = 8,
        .head_dim = 128,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    try state.notePrefill(6);
    var view = state.kvView().?;
    try std.testing.expectEqual(@as(usize, 2), view.logical_block_count);
    try std.testing.expectEqual(@as(u16, 2), view.tail_tokens);

    try state.appendGeneratedToken();
    view = state.kvView().?;
    try std.testing.expectEqual(@as(usize, 2), view.logical_block_count);
    try std.testing.expectEqual(@as(u16, 3), view.tail_tokens);
}

test "native decode state batched append refreshes paged block table" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_kv_heads = 8,
        .head_dim = 128,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    try state.notePrefill(6);
    try state.appendGeneratedTokens(3);
    var view = state.kvView().?;
    try std.testing.expectEqual(@as(usize, 3), view.logical_block_count);
    try std.testing.expectEqual(@as(usize, 3), view.logical_blocks.?.len);
    try std.testing.expectEqual(@as(usize, 9), view.token_count);

    try state.truncateTokens(5);
    view = state.kvView().?;
    try std.testing.expectEqual(@as(usize, 1), view.logical_block_count);
    try std.testing.expectEqual(@as(usize, 1), view.logical_blocks.?.len);
    try std.testing.expectEqual(@as(usize, 4), view.token_count);
}

test "native decode state compaction publishes the replacement block table" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 2,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    try state.notePrefill(6);
    const old_sequence_id = state.sequence_id.?;
    const old_blocks = state.kvView().?.logical_blocks.?;
    var old_block_ids: [2]runtime.kv.block.KvBlockId = undefined;
    @memcpy(&old_block_ids, old_blocks);

    const layer_kv = [_]f32{ 1, 0, 0, 1, 1, 1, 2, 1, 1, 2, 2, 2 };
    try manager.writeFullLayerKv(old_sequence_id, 0, 6, &layer_kv, &layer_kv);

    try std.testing.expectEqual(@as(usize, 6), try state.compactKvCache(.{ .target_ratio = 1.0 }));
    const view = state.kvView().?;
    try std.testing.expect(state.sequence_id.? != old_sequence_id);
    try std.testing.expectEqual(@as(usize, 6), view.token_count);
    try std.testing.expectEqual(@as(usize, 0), view.position_offset);
    try std.testing.expectEqual(@as(usize, 2), view.logical_blocks.?.len);
    try std.testing.expect(!std.mem.eql(runtime.kv.block.KvBlockId, &old_block_ids, view.logical_blocks.?));
}

test "native decode state sliding-window view stays block-aligned" {
    // Regression: the paged kernels index the front-trimmed block table with
    // view-relative positions, so the decode view offset must always equal
    // the block-aligned dropped-token count. A token-granular offset
    // (total - window) misaligns every KV read and write by offset % page.
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const page_size: usize = 4;
    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = page_size,
        .num_kv_heads = 8,
        .head_dim = 128,
        .sliding_window_size = 8,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    try state.notePrefill(10);
    var step: usize = 0;
    while (step < 20) : (step += 1) {
        try state.appendGeneratedToken();
        const view = state.kvView().?;
        // Offset must be page-aligned so view-relative kernel indexing maps
        // exactly onto the compacted block table.
        try std.testing.expectEqual(@as(usize, 0), view.position_offset % page_size);
        // The view must cover exactly the retained suffix of the sequence.
        try std.testing.expectEqual(state.total_tokens, view.position_offset + view.token_count);
        try std.testing.expectEqual(manager.tokenCount(state.sequence_id.?).?, view.token_count);
        // Trimming keeps at least the window and less than window + one page.
        try std.testing.expect(view.token_count >= 8);
        try std.testing.expect(view.token_count < 8 + page_size);
    }
}

test "native decode state disables SWA ring when the KV pool trims history" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_kv_heads = 1,
        .head_dim = 8,
        .sliding_window_size = 8,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    state.allow_swa_ring = true;
    state.configureKvMaxInflightTokens(4, true);
    try std.testing.expect(!state.allow_swa_ring);
    try std.testing.expectEqual(@as(usize, 0), state.kv_max_inflight_tokens);
}

test "native decode state clears an existing KV view ring policy" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_kv_heads = 1,
        .head_dim = 8,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    state.allow_swa_ring = true;
    state.configureKvMaxInflightTokens(4, true);
    try state.notePrefill(4);
    try std.testing.expect(state.kvView().?.allow_swa_ring);

    state.configureKvMaxInflightTokens(4, true);
    try std.testing.expect(!state.allow_swa_ring);
    try std.testing.expectEqual(@as(usize, 0), state.kv_max_inflight_tokens);
    try std.testing.expect(!state.kvView().?.allow_swa_ring);
    try std.testing.expectEqual(@as(usize, 0), state.kvView().?.max_inflight_tokens);
}

test "native decode state chunked prefill appends incrementally" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_kv_heads = 8,
        .head_dim = 128,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    try state.appendPrefillChunk(3);
    try std.testing.expectEqual(@as(usize, 3), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 3), manager.tokenCount(state.sequence_id.?).?);

    try state.appendPrefillChunk(2);
    try std.testing.expectEqual(@as(usize, 5), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 5), manager.tokenCount(state.sequence_id.?).?);
}

test "direct paged prefill OOM retry rolls back its exact reservation" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_kv_heads = 1,
        .head_dim = 8,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();
    var decode_runtime = BorrowedDecodeStateRuntime.init(&state);

    try decode_runtime.appendPrefillChunk(3);
    try decode_runtime.appendPrefillChunk(6);
    var current_chunk_size: usize = 8;

    try std.testing.expect(try retryDirectPrefillAfterMemoryBudgetExceeded(
        &decode_runtime,
        6,
        8,
        &current_chunk_size,
        true,
        error.MemoryBudgetExceeded,
    ));
    try std.testing.expectEqual(@as(usize, 4), current_chunk_size);
    try std.testing.expectEqual(@as(usize, 3), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 3), manager.tokenCount(state.sequence_id.?).?);
    try std.testing.expectEqual(@as(usize, 1), state.kvView().?.logical_block_count);
}

test "native decode state maps to gpt decode context" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 8,
        .num_kv_heads = 8,
        .head_dim = 128,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();
    try state.notePrefill(10);

    const ctx = state.gptDecodeContext(10, 10);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.paged_prefill, ctx.attention_mode);
    try std.testing.expect(ctx.kv_cache != null);
    try std.testing.expectEqual(@as(usize, 10), ctx.total_sequence_len);

    const decode_ctx = state.gptDecodeContext(10, 1);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.paged_decode, decode_ctx.attention_mode);
    try std.testing.expectEqual(@as(usize, 1), decode_ctx.query_sequence_len);
}

test "native decode state attaches DeepSeek V4 compressed cache without disabling paged kv" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 8,
        .num_kv_heads = 1,
        .head_dim = 512,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    const config = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
        .deepseek_v4_compressed_sparse_attention_layers = 1,
    };
    state.configureForGptConfig(config);
    try state.ensureDeepSeekV4CompressedCache(config);
    try std.testing.expect(!state.requiresFullRecompute());
    try std.testing.expect(state.isPaged());

    try state.notePrefill(10);
    try std.testing.expectEqual(@as(usize, 10), state.total_tokens);
    try std.testing.expect(state.kvView() != null);

    const decode_ctx = state.gptDecodeContext(10, 1);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.paged_decode, decode_ctx.attention_mode);
    try std.testing.expectEqual(@as(usize, 1), decode_ctx.query_sequence_len);
    try std.testing.expectEqual(@as(usize, 10), decode_ctx.kv_sequence_len);
    try std.testing.expect(decode_ctx.kv_cache != null);
    try std.testing.expect(decode_ctx.deepseek_v4_compressed_cache != null);
}

test "native decode state truncation invalidates DeepSeek V4 compressed cache" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 8,
        .num_kv_heads = 1,
        .head_dim = 512,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    const config = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
        .deepseek_v4_heavily_compressed_attention_layers = 1,
    };
    state.configureForGptConfig(config);
    try state.ensureDeepSeekV4CompressedCache(config);
    try state.notePrefill(10);
    try state.truncateTokens(2);

    try std.testing.expect(state.requiresFullRecompute());
    const decode_ctx = state.gptDecodeContext(8, 1);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.full_recompute, decode_ctx.attention_mode);
    try std.testing.expect(decode_ctx.deepseek_v4_compressed_cache != null);
}

test "native decode state derives DeepSeek V4 compressed cache requirement from attention schedule" {
    var scheduled = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 2,
    };
    scheduled.deepseek_v4_attention_schedule_len = 2;
    scheduled.deepseek_v4_attention_schedule[0] = .sliding_attention;
    scheduled.deepseek_v4_attention_schedule[1] = .heavily_compressed_attention;
    try std.testing.expect(NativeDecodeState.requiresDeepSeekV4CompressedCache(scheduled));

    var schedule_overrides_counters = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
        .deepseek_v4_compressed_sparse_attention_layers = 1,
    };
    schedule_overrides_counters.deepseek_v4_attention_schedule_len = 1;
    schedule_overrides_counters.deepseek_v4_attention_schedule[0] = .sliding_attention;
    try std.testing.expect(!NativeDecodeState.requiresDeepSeekV4CompressedCache(schedule_overrides_counters));

    const counter_fallback = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
        .deepseek_v4_compressed_sparse_attention_layers = 1,
    };
    try std.testing.expect(NativeDecodeState.requiresDeepSeekV4CompressedCache(counter_fallback));
}

test "native decode state clears DeepSeek V4 compressed cache when reconfigured" {
    const allocator = std.testing.allocator;
    var state = NativeDecodeState.initContiguous(allocator);
    defer state.deinit();

    const deepseek_config = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
        .deepseek_v4_heavily_compressed_attention_layers = 1,
    };
    try state.ensureDeepSeekV4CompressedCache(deepseek_config);
    try std.testing.expect(state.deepseek_v4_compressed_cache != null);

    state.configureForGptConfig(.{ .family = .llama });
    try std.testing.expect(state.deepseek_v4_compressed_cache == null);
    try std.testing.expect(!state.requiresFullRecompute());
}

test "native decode state rejects KV compaction for DeepSeek V4 compressed cache" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 8,
        .num_kv_heads = 1,
        .head_dim = 512,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    const config = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
        .deepseek_v4_heavily_compressed_attention_layers = 1,
    };
    try state.ensureDeepSeekV4CompressedCache(config);
    try state.notePrefill(10);

    try std.testing.expectError(
        error.DeepSeekV4CompressedKvCompactionNotSupported,
        state.compactKvCache(.{ .target_ratio = 0.5 }),
    );
}

test "CUDA prefill KV reservation keeps manager and storage counts aligned" {
    const allocator = std.testing.allocator;
    const config = runtime.kv.pool.KvPoolConfig{
        .backend = .cuda,
        .dtype = .f16,
        .page_size_tokens = 16,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
        .store_cpu_bytes = false,
    };
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();
    const pool = try manager.addPool(config);
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, config);
    defer storage.deinit();
    var state = NativeDecodeState.initPaged(allocator, &manager, pool, null);
    state.kv_storage = &storage;
    defer state.deinit();
    try state.reserveFreshCudaKvCapacity(48, 64);
    const sequence = state.sequence_id.?;
    try std.testing.expectEqual(@as(usize, 0), state.total_tokens);
    try std.testing.expectEqual(@as(?usize, 0), manager.tokenCount(sequence));
    try std.testing.expectEqual(@as(?usize, 0), storage.tokenCount(sequence));
    try std.testing.expect(state.kvView() == null);
    try state.appendPrefillChunk(17);
    try state.appendGeneratedToken();
    try std.testing.expectEqual(@as(?usize, 18), manager.tokenCount(sequence));
    try std.testing.expectEqual(@as(?usize, 18), storage.tokenCount(sequence));
    try std.testing.expectEqual(@as(usize, 18), state.kvView().?.token_count);
    try std.testing.expectEqual(@as(usize, 4), (try storage.logicalBlocksWithReservations(sequence)).len);
    try state.appendPrefillChunk(31);
    try std.testing.expectEqual(@as(?usize, 49), manager.tokenCount(sequence));
    try std.testing.expectEqual(@as(?usize, 49), storage.tokenCount(sequence));
    try std.testing.expectEqual(@as(usize, 4), (try storage.logicalBlocksWithReservations(sequence)).len);
    try std.testing.expectError(error.InvalidPagedKvState, state.reserveFreshCudaKvCapacity(64, 64));
}

test "attention match checkpoint owner retains logical history without host KV mirrors" {
    const allocator = std.testing.allocator;
    const config = decoder_storage.checkpointPool(.cuda, .f16, .{
        .family = .gemma,
        .num_hidden_layers = 2,
        .num_attention_heads = 2,
        .num_key_value_heads = 1,
        .attention_head_dim = 8,
        .sliding_window = 4,
    });
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();
    const pool = try manager.addPool(config);
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, config);
    defer storage.deinit();
    var state = NativeDecodeState.initPaged(allocator, &manager, pool, null);
    state.kv_storage = &storage;
    defer state.deinit();
    try std.testing.expectEqual(@as(usize, 0), storage.sequences.items.len);
    try std.testing.expect(!storage.storage.config.store_cpu_bytes);
    try state.notePrefill(32763);
    const sequence = state.sequence_id.?;
    try state.appendPrefillChunk(2);
    try std.testing.expectEqual(@as(usize, 32765), state.total_tokens);
    try std.testing.expectEqual(@as(?usize, 32765), storage.tokenCount(sequence));
    // Exercise the actual decode append path, which applies sliding-window
    // trimming. Zero is a window of zero tokens; only null disables trimming.
    // Crossing the next page boundary previously erased the KV view entirely.
    for (32766..32769) |logical_tokens| {
        try state.appendGeneratedToken();
        try std.testing.expectEqual(@as(?usize, logical_tokens), manager.tokenCount(sequence));
        try std.testing.expectEqual(@as(?usize, logical_tokens), storage.tokenCount(sequence));
        const view = state.kvView() orelse return error.MissingRestoredKvView;
        try std.testing.expectEqual(logical_tokens, view.token_count);
        try std.testing.expectEqual(@as(usize, 0), view.position_offset);
        try std.testing.expectEqual((logical_tokens + 15) / 16, view.logical_block_count);
    }
    for ([_]*runtime.kv.pool.KvPool{ manager.getPoolMut(pool).?.hostPool().?, storage.storage.hostPool().? }) |metadata| {
        for (metadata.blocks.items) |block| {
            try std.testing.expectEqual(@as(usize, 0), block.k_data.len);
            try std.testing.expectEqual(@as(usize, 0), block.v_data.len);
        }
        try std.testing.expectError(error.KvBytesUnavailable, metadata.readToken(0, 0, 0));
    }
}

test "attention match request CUDA metadata pool preserves storage through append and rollback" {
    const allocator = std.testing.allocator;
    const config = runtime.kv.pool.KvPoolConfig{
        .backend = .cuda,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 2,
    };
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();
    const pool_id = try manager.addPool(decoder_storage.requestMetadataPool(config));
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, config);
    defer storage.deinit();
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    state.kv_storage = &storage;
    defer state.deinit();
    try state.notePrefill(4);
    const sequence = state.sequence_id.?;
    const keys = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8 };
    const values = [_]f32{ 8, 7, 6, 5, 4, 3, 2, 1 };
    try storage.writeFullLayerKv(sequence, 0, 4, &keys, &values);
    for (0..20) |_| {
        try state.appendPrefillChunk(5);
        try state.truncateTokens(5);
        try std.testing.expectEqual(@as(usize, 4), state.total_tokens);
        const gathered = try storage.gatherLayerKv(allocator, sequence, 0, 4);
        defer allocator.free(gathered.k);
        defer allocator.free(gathered.v);
        try std.testing.expectEqualSlices(f32, &keys, gathered.k);
        try std.testing.expectEqualSlices(f32, &values, gathered.v);
        const metadata = manager.getPoolMut(pool_id).?.hostPool().?;
        for (metadata.blocks.items) |block| {
            try std.testing.expectEqual(@as(usize, 0), block.k_data.len);
            try std.testing.expectEqual(@as(usize, 0), block.v_data.len);
        }
        try std.testing.expect(metadata.blocks.items.len <= 3);
        try std.testing.expectError(error.KvBytesUnavailable, metadata.readToken(0, 0, 0));
    }
}

test "native decode state rejects KV compaction when device storage is attached" {
    const allocator = std.testing.allocator;
    const pool_config = runtime.kv.pool.KvPoolConfig{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 8,
    };

    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();
    const pool_id = try manager.addPool(pool_config);
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, pool_config);
    defer storage.deinit();

    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    state.kv_storage = &storage;
    defer state.deinit();
    try state.notePrefill(4);

    try std.testing.expectError(
        error.KvStorageCompactionNotSupported,
        state.compactKvCache(.{ .target_ratio = 0.5 }),
    );
}

test "native generation pipeline rejects graph modes for DeepSeek V4 compressed cache" {
    const allocator = std.testing.allocator;
    const compressed_config = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
        .deepseek_v4_heavily_compressed_attention_layers = 1,
    };
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = compressed_config,
        .tokenizer = undefined,
    };
    try pipeline.rejectUnsupportedDeepSeekV4GraphMode();

    var graph_cache: graph_mod.cache.GraphCache = undefined;
    pipeline.graph_cache = &graph_cache;
    try std.testing.expectError(error.DeepSeekV4CompressedGraphModeNotSupported, pipeline.rejectUnsupportedDeepSeekV4GraphMode());

    pipeline.graph_cache = null;
    pipeline.compiled_partition_backend = .metal;
    try std.testing.expectError(error.DeepSeekV4CompressedGraphModeNotSupported, pipeline.rejectUnsupportedDeepSeekV4GraphMode());

    pipeline.compiled_partition_backend = null;
    pipeline.gpt_config = .{ .family = .deepseek_v4, .num_hidden_layers = 1 };
    pipeline.graph_cache = &graph_cache;
    try pipeline.rejectUnsupportedDeepSeekV4GraphMode();
}

test "native generation pipeline rejects speculative decoding when draft requires DeepSeek V4 compressed cache" {
    const allocator = std.testing.allocator;
    const plain_config = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
    };
    var draft_config = gpt_mod.Config{
        .family = .deepseek_v4,
        .num_hidden_layers = 1,
    };
    draft_config.deepseek_v4_attention_schedule_len = 1;
    draft_config.deepseek_v4_attention_schedule[0] = .compressed_sparse_attention;

    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = plain_config,
        .draft_gpt_config = draft_config,
        .tokenizer = undefined,
    };
    try std.testing.expect(pipeline.speculativeUsesDeepSeekV4CompressedCache());

    pipeline.draft_gpt_config = null;
    try std.testing.expect(!pipeline.speculativeUsesDeepSeekV4CompressedCache());
}

test "speculative draft pipeline does not inherit target execution attachments" {
    var target_graph_cache: graph_mod.cache.GraphCache = undefined;
    var pjrt_sentinel: u8 = 0;
    const draft_config = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 2048,
        .num_hidden_layers = 26,
    };
    const target = NativeGenerationPipeline{
        .allocator = std.testing.allocator,
        .cb = undefined,
        .gpt_config = .{
            .family = .gemma,
            .hidden_size = 2816,
            .num_hidden_layers = 30,
        },
        .tokenizer = undefined,
        .graph_cache = &target_graph_cache,
        .compiled_partition_backend = .metal,
        .compiled_attachment_target = .whole_model,
        .pjrt_client = @ptrCast(&pjrt_sentinel),
    };

    const draft = target.makeSpeculativeDraftPipeline(undefined, draft_config);
    try std.testing.expectEqual(@as(u32, 2048), draft.gpt_config.hidden_size);
    try std.testing.expect(draft.graph_cache == null);
    try std.testing.expect(draft.compiled_partition_backend == null);
    try std.testing.expectEqual(
        graph_mod.compiled_backend.AttachmentTarget.partitioned,
        draft.compiled_attachment_target,
    );
    try std.testing.expect(draft.pjrt_client == null);
}

test "speculative draft Metal Gemma uses contiguous state until KV storage is attached" {
    var config = gpt_mod.Config{ .family = .gemma };
    try std.testing.expect(ordinaryMetalGemmaDraftNeedsContiguousState(.metal, config, false));
    try std.testing.expect(!ordinaryMetalGemmaDraftNeedsContiguousState(.metal, config, true));
    try std.testing.expect(!ordinaryMetalGemmaDraftNeedsContiguousState(.cuda, config, false));

    config.gemma4_mtp_assistant = true;
    try std.testing.expect(!ordinaryMetalGemmaDraftNeedsContiguousState(.metal, config, false));
    config = .{ .family = .llama };
    try std.testing.expect(!ordinaryMetalGemmaDraftNeedsContiguousState(.metal, config, false));
}

test "qualified A4B Metal target disables speculative verification upfront" {
    const a4b_config = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 2816,
        .num_hidden_layers = 30,
        .num_local_experts = 128,
        .num_experts_per_tok = 8,
        .num_shared_experts = 1,
        .expert_intermediate_size = 704,
    };
    try std.testing.expect(!supportsSpeculativeTargetVerification(.metal, a4b_config));
    try std.testing.expect(supportsSpeculativeTargetVerification(.cuda, a4b_config));
    // Its text decodes through planned steps on Metal and CUDA without
    // being asked.
    if (platform.env.getenv("ANTFLY_GPT_PLAIN_KV") == null) {
        try std.testing.expect(plannedStepsRequested(.metal, &a4b_config));
        try std.testing.expect(plannedStepsRequested(.cuda, &a4b_config));
        // A dense Gemma 4 decodes through planned steps on CUDA.
        try std.testing.expect(plannedStepsRequested(.cuda, &.{ .family = .gemma, .hidden_size = 1536, .num_hidden_layers = 35 }));
        // On Metal every Gemma 4 layout the plain-KV step serves does,
        // dense layouts without shared KV (31B) included.
        const dense: gpt_mod.Config = .{ .family = .gemma, .gemma4_channel_protocol = true, .position_encoding = .rope, .hidden_size = 5376, .num_hidden_layers = 60 };
        try std.testing.expect(gpt_arch.plainKvServes(&dense));
        try std.testing.expect(plannedStepsRequested(.metal, &dense));
    }
    try std.testing.expect(supportsSpeculativeTargetVerification(.metal, .{
        .family = .gemma,
        .hidden_size = 2048,
        .num_hidden_layers = 26,
    }));
}

test "contiguous speculative draft state keeps full-recompute query shape in sync" {
    var state = NativeDecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    var draft_runtime = BorrowedDecodeStateRuntime.init(&state);

    try draft_runtime.notePrefill(2);
    const prefill_ctx = draft_runtime.makeDecodeContext(2, 2);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.full_recompute, prefill_ctx.attention_mode);
    try std.testing.expectEqual(@as(usize, 2), prefill_ctx.query_sequence_len);
    try std.testing.expect(prefill_ctx.kv_cache == null);

    _ = try draft_runtime.appendGeneratedToken();
    const next_ctx = draft_runtime.makeDecodeContext(3, 3);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.full_recompute, next_ctx.attention_mode);
    try std.testing.expectEqual(@as(usize, 3), next_ctx.query_sequence_len);
    try std.testing.expectEqual(@as(usize, 3), state.total_tokens);
}

test "speculative draft A4B multi-row verification fails before target state mutation" {
    const a4b_config = gpt_mod.Config{
        .family = .gemma,
        .hidden_size = 2816,
        .num_hidden_layers = 30,
        .num_local_experts = 128,
        .num_experts_per_tok = 8,
        .num_shared_experts = 1,
        .expert_intermediate_size = 704,
    };
    try std.testing.expect(gemma4_runtime.isQualifiedA4bArchitecture(a4b_config));

    var blocked_state = NativeDecodeState.initContiguous(std.testing.allocator);
    defer blocked_state.deinit();
    try blocked_state.notePrefill(2);
    var blocked_runtime = BorrowedDecodeStateRuntime.init(&blocked_state);
    try std.testing.expectError(
        error.Gemma4A4bMetalSpeculativeVerificationNotQualified,
        reserveSpeculativeTargetVerification(&blocked_runtime, .metal, a4b_config, 5, 4, .{}),
    );
    try std.testing.expectEqual(@as(usize, 2), blocked_state.total_tokens);

    var allowed_state = NativeDecodeState.initContiguous(std.testing.allocator);
    defer allowed_state.deinit();
    try allowed_state.notePrefill(2);
    var allowed_runtime = BorrowedDecodeStateRuntime.init(&allowed_state);
    try reserveSpeculativeTargetVerification(&allowed_runtime, .cuda, a4b_config, 5, 4, .{});
    try std.testing.expectEqual(@as(usize, 6), allowed_state.total_tokens);

    if (comptime !build_options.enable_native) return;
    // A pre-forward capability refusal must leave both states alone.
    // The model proposer owns any draft rollback. The kind override
    // only exercises refusal; no Metal numerical callback is invoked.
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(std.testing.allocator);
    defer model.deinit(std.testing.allocator);
    var pipeline = model.pipeline(std.testing.allocator, a4b_config);
    const Refused = struct {
        fn kind(_: *anyopaque) ops.BackendKind {
            return .metal;
        }
    };
    var table = PreparedEmbeddingsTestModel.native_compute.vtable_impl;
    table.backendKind = Refused.kind;
    pipeline.cb.vtable = &table;
    var decoder = pipeline.physicalDecoder();
    var draft_state = NativeDecodeState.initContiguous(std.testing.allocator);
    defer draft_state.deinit();
    try draft_state.notePrefill(3);
    try std.testing.expectError(error.Gemma4A4bMetalSpeculativeVerificationNotQualified, decoder.speculativeVerificationLogits(&.{ 0, 0, 0 }, 3, 1, &blocked_state));
    try std.testing.expectEqual(@as(usize, 2), blocked_state.total_tokens);
    try std.testing.expectEqual(@as(usize, 3), draft_state.total_tokens);
}

extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern fn unsetenv(name: [*:0]const u8) c_int;

const PromotedEnvGuard = struct {
    name: [:0]const u8,
    saved: ?[:0]u8,

    fn captureAndClear(allocator: std.mem.Allocator, name: [:0]const u8) !PromotedEnvGuard {
        const saved: ?[:0]u8 = if (platform.env.getenv(name.ptr)) |value|
            try allocator.dupeSentinel(u8, value, 0)
        else
            null;
        _ = unsetenv(name.ptr);
        return .{ .name = name, .saved = saved };
    }

    pub fn restore(self: *PromotedEnvGuard, allocator: std.mem.Allocator) void {
        if (self.saved) |value| {
            _ = setenv(self.name.ptr, value.ptr, 1);
            allocator.free(value);
        } else {
            _ = unsetenv(self.name.ptr);
        }
    }
};

test "cuda prefill first token path supports multi-token pure greedy generation" {
    try std.testing.expect(shouldUsePrefillFirstTokenPath(.cuda, true, false, true));
    try std.testing.expect(!shouldUsePrefillFirstTokenPath(.cuda, false, false, true));
    try std.testing.expect(!shouldUsePrefillFirstTokenPath(.cuda, true, true, true));
    try std.testing.expect(!shouldUsePrefillFirstTokenPath(.native, true, false, true));
    try std.testing.expect(!shouldUsePrefillFirstTokenPath(.metal, true, false, true));
    try std.testing.expect(!shouldUsePrefillFirstTokenPath(.cuda, true, false, false));
}

test "pending readback penalty allocation failure leaves the unpublished KV and token cursor unchanged" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    var pipeline = model.pipeline(failing.allocator(), .{});
    var state = NativeDecodeState.initContiguous(a);
    defer state.deinit();
    try state.notePrefill(1);
    var tokens = [_]i64{ 4, -1 };
    var length: usize = 1;
    var generated: usize = 0;
    var penalties = SamplingPenaltyState.init(true);
    defer penalties.deinit(failing.allocator());
    try std.testing.expectError(error.OutOfMemory, pipeline.commitReadbackToken(pipeline.pendingStepContext(&state), 7, &tokens, &length, &generated, &penalties));
    try std.testing.expectEqual(@as(usize, 1), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 1), length);
    try std.testing.expectEqual(@as(usize, 0), generated);
    try std.testing.expectEqual(@as(i64, -1), tokens[1]);
}

test "cuda pending token readback owns the eligible prefill result" {
    try std.testing.expect(shouldUseCudaPendingTokenReadback(
        .cuda,
        true,
        true,
        false,
        false,
        false,
        false,
        300,
    ));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.cuda, false, true, false, false, false, false, 300));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.cuda, true, false, false, false, false, false, 300));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.cuda, true, true, true, false, false, false, 300));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.cuda, true, true, false, true, false, false, 300));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.cuda, true, true, false, false, true, false, 300));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.cuda, true, true, false, false, false, true, 300));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.metal, true, true, false, false, false, false, 300));
    try std.testing.expect(!shouldUseCudaPendingTokenReadback(.cuda, true, true, false, false, false, false, 1));
}

test "cuda pending token readback accepts complete streaming callbacks" {
    const Callback = struct {
        fn call(_: *anyopaque, _: []const u8) bool {
            return true;
        }
    };
    var callback_ctx: u8 = 0;
    var streaming_state = StreamingTextState{ .emitted_text = &.{} };

    try std.testing.expect(pendingTokenReadbackStreamingArgsValid(null, null, null));
    try std.testing.expect(pendingTokenReadbackStreamingArgsValid(
        &Callback.call,
        @ptrCast(&callback_ctx),
        &streaming_state,
    ));
    try std.testing.expect(!pendingTokenReadbackStreamingArgsValid(&Callback.call, null, null));
    try std.testing.expect(!pendingTokenReadbackStreamingArgsValid(null, @ptrCast(&callback_ctx), &streaming_state));
}

test "prefill output intent never materializes intermediate logits" {
    try std.testing.expectEqual(PrefillOutputIntent.kv_only, prefillOutputIntent(false, false, false));
    try std.testing.expectEqual(PrefillOutputIntent.kv_only, prefillOutputIntent(false, true, true));
    try std.testing.expectEqual(PrefillOutputIntent.last_logits, prefillOutputIntent(true, false, false));
    try std.testing.expectEqual(PrefillOutputIntent.greedy_token, prefillOutputIntent(true, true, false));
    try std.testing.expectEqual(PrefillOutputIntent.last_logits_and_hidden, prefillOutputIntent(true, false, true));
    try std.testing.expectEqual(PrefillOutputIntent.greedy_token_and_hidden, prefillOutputIntent(true, true, true));
}

test "required cuda decode graph blocks only eligible eager fallbacks" {
    try std.testing.expect(requiresCudaDecodeGraphBeforeEagerFallback(.cuda, true, true, 1, false, false));
    try std.testing.expect(!requiresCudaDecodeGraphBeforeEagerFallback(.cuda, false, true, 1, false, false));
    try std.testing.expect(!requiresCudaDecodeGraphBeforeEagerFallback(.metal, true, true, 1, false, false));
    try std.testing.expect(!requiresCudaDecodeGraphBeforeEagerFallback(.cuda, true, false, 1, false, false));
    try std.testing.expect(!requiresCudaDecodeGraphBeforeEagerFallback(.cuda, true, true, 2, false, false));
    try std.testing.expect(!requiresCudaDecodeGraphBeforeEagerFallback(.cuda, true, true, 1, true, false));
    try std.testing.expect(!requiresCudaDecodeGraphBeforeEagerFallback(.cuda, true, true, 1, false, true));
}

test "cuda prefill greedy token path is pure greedy only" {
    const greedy: GenerationConfig = .{ .max_tokens = 32, .temperature = 0 };
    try std.testing.expect(shouldUseCudaPrefillGreedyToken(.cuda, greedy, true, false, true));
    try std.testing.expect(!shouldUseCudaPrefillGreedyToken(.native, greedy, true, false, true));
    try std.testing.expect(!shouldUseCudaPrefillGreedyToken(.cuda, greedy, false, false, true));
    try std.testing.expect(shouldUseCudaPrefillGreedyToken(.cuda, greedy, true, true, true));
    try std.testing.expect(!shouldUseCudaPrefillGreedyToken(.cuda, greedy, true, false, false));

    var sampled = greedy;
    sampled.temperature = 0.7;
    try std.testing.expect(!shouldUseCudaPrefillGreedyToken(.cuda, sampled, true, false, true));

    var penalized = greedy;
    penalized.repetition_penalty = 1.1;
    try std.testing.expect(!shouldUseCudaPrefillGreedyToken(.cuda, penalized, true, false, true));

    var grammar = greedy;
    grammar.grammar = "json";
    try std.testing.expect(!shouldUseCudaPrefillGreedyToken(.cuda, grammar, true, false, true));
}

test "prefill logits capture requires host output for text and prepared media" {
    var row: [4]f32 = undefined;
    var pipeline = NativeGenerationPipeline{ .allocator = std.testing.allocator, .cb = undefined, .tokenizer = undefined, .gpt_config = .{}, .prefill_logits_out = &row };
    try std.testing.expect(pipeline.prefillNeedsHostLogits(.{}));
    try std.testing.expect(!pipeline.promptRequest(.{}, 1, 1, 0, true, false).allow_resident_greedy);
}

test "direct prepared prefill serializes multimodal CUDA and Metal execution" {
    var mutex: std.atomic.Mutex = .unlocked;
    try std.testing.expect(directPrefillExecutionMutex(true, false, false, &mutex) == &mutex);
    try std.testing.expect(directPrefillExecutionMutex(false, true, false, &mutex) == &mutex);
    try std.testing.expect(directPrefillExecutionMutex(false, false, true, &mutex) == &mutex);
    try std.testing.expect(directPrefillExecutionMutex(false, false, false, &mutex) == null);
    try std.testing.expect(directPrefillExecutionMutex(true, true, true, null) == null);
}

test "Metal Gemma target final-row logits path is narrowly gated" {
    var config = gpt_mod.Config{ .family = .gemma, .ple_hidden_size = 256 };
    try std.testing.expect(shouldUseMetalGemmaTargetLastLogits(.metal, &config, false));
    try std.testing.expect(!shouldUseMetalGemmaTargetLastLogits(.cuda, &config, false));
    try std.testing.expect(!shouldUseMetalGemmaTargetLastLogits(.metal, &config, true));
    config.gemma4_mtp_assistant = true;
    try std.testing.expect(!shouldUseMetalGemmaTargetLastLogits(.metal, &config, false));
    config.gemma4_mtp_assistant = false;
    config.ple_hidden_size = 0;
    try std.testing.expect(!shouldUseMetalGemmaTargetLastLogits(.metal, &config, false));
    config.ple_hidden_size = 256;
    config.family = .llama;
    try std.testing.expect(!shouldUseMetalGemmaTargetLastLogits(.metal, &config, false));
}

test "scheduled prefill sends final direct-only work through direct execution" {
    try std.testing.expect(!prefillFinalChunkNeedsDirectExecution(32, 64, .greedy_token_and_hidden, true, true));
    try std.testing.expect(!prefillFinalChunkNeedsDirectExecution(64, 64, .last_logits, false, false));
    try std.testing.expect(prefillFinalChunkNeedsDirectExecution(64, 64, .greedy_token, false, false));
    try std.testing.expect(prefillFinalChunkNeedsDirectExecution(64, 64, .last_logits_and_hidden, false, false));
    try std.testing.expect(prefillFinalChunkNeedsDirectExecution(64, 64, .last_logits, true, false));
    try std.testing.expect(prefillFinalChunkNeedsDirectExecution(64, 64, .last_logits, false, true));
}

test "scheduled Gemma prefill frame only owns singleton non-logit chunks" {
    var config = gpt_mod.Config{
        .family = .gemma,
        .ple_hidden_size = 256,
    };
    try std.testing.expect(shouldUseSingletonScheduledGemmaPrefillFrame(.metal, &config, 1, .prefill, 128, false));
    try std.testing.expect(!shouldUseSingletonScheduledGemmaPrefillFrame(.metal, &config, 2, .prefill, 128, false));
    try std.testing.expect(!shouldUseSingletonScheduledGemmaPrefillFrame(.metal, &config, 1, .prefill, 128, true));
    try std.testing.expect(!shouldUseSingletonScheduledGemmaPrefillFrame(.metal, &config, 1, .prefill, 1, false));
    try std.testing.expect(!shouldUseSingletonScheduledGemmaPrefillFrame(.metal, &config, 1, .decode, 128, false));
    try std.testing.expect(!shouldUseSingletonScheduledGemmaPrefillFrame(.cuda, &config, 1, .prefill, 128, false));

    config.ple_hidden_size = 0;
    try std.testing.expect(!shouldUseSingletonScheduledGemmaPrefillFrame(.metal, &config, 1, .prefill, 128, false));
    config.ple_hidden_size = 256;
    config.num_local_experts = 2;
    config.num_experts_per_tok = 1;
    try std.testing.expect(!shouldUseSingletonScheduledGemmaPrefillFrame(.metal, &config, 1, .prefill, 128, false));
}

test "scheduled prefill frame resets decoder runtime after hit miss and error" {
    const Probe = struct {
        reset_calls: usize = 0,

        fn reset(context: *anyopaque) anyerror!void {
            const probe: *@This() = @ptrCast(@alignCast(context));
            probe.reset_calls += 1;
        }
    };
    const Attempt = struct {
        const Outcome = enum { hit, miss, fail };

        outcome: Outcome,
        run_calls: usize = 0,

        fn run(context: *anyopaque) anyerror!bool {
            const attempt: *@This() = @ptrCast(@alignCast(context));
            attempt.run_calls += 1;
            return switch (attempt.outcome) {
                .hit => true,
                .miss => false,
                .fail => error.ScheduledPrefillProbeFailure,
            };
        }
    };

    var probe = Probe{};
    var vtable: ops.ComputeBackend.VTable = undefined;
    vtable.regions.decoder.resetState = Probe.reset;
    const cb = ComputeBackend{ .ptr = @ptrCast(&probe), .vtable = &vtable };

    var hit = Attempt{ .outcome = .hit };
    try std.testing.expect(try runWithDecoderRuntimeResetBoundary(&cb, @ptrCast(&hit), Attempt.run));
    try std.testing.expectEqual(@as(usize, 1), hit.run_calls);
    try std.testing.expectEqual(@as(usize, 2), probe.reset_calls);

    var miss = Attempt{ .outcome = .miss };
    try std.testing.expect(!try runWithDecoderRuntimeResetBoundary(&cb, @ptrCast(&miss), Attempt.run));
    try std.testing.expectEqual(@as(usize, 1), miss.run_calls);
    try std.testing.expectEqual(@as(usize, 4), probe.reset_calls);

    var failed = Attempt{ .outcome = .fail };
    try std.testing.expectError(
        error.ScheduledPrefillProbeFailure,
        runWithDecoderRuntimeResetBoundary(&cb, @ptrCast(&failed), Attempt.run),
    );
    try std.testing.expectEqual(@as(usize, 1), failed.run_calls);
    try std.testing.expectEqual(@as(usize, 6), probe.reset_calls);
}

test "metal final-hidden frame rejects retained prompt-cache prefixes" {
    try std.testing.expect(metalFinalHiddenFrameOwnsResidentPrefix(0));
    try std.testing.expect(!metalFinalHiddenFrameOwnsResidentPrefix(512));
}

test "metal prepared tail rejects chunked and cached-prefix prefill" {
    var ctx = gpt_arch.DecodeContext{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 64,
        .query_sequence_len = 64,
        .kv_sequence_len = 64,
    };
    try std.testing.expect(NativeGenerationPipeline.metalPreparedTailOwnsWholePrefill(64, 64, &ctx));

    ctx.query_sequence_len = 32;
    try std.testing.expect(!NativeGenerationPipeline.metalPreparedTailOwnsWholePrefill(32, 64, &ctx));

    ctx.query_sequence_len = 64;
    ctx.kv_position_offset = 1;
    try std.testing.expect(!NativeGenerationPipeline.metalPreparedTailOwnsWholePrefill(64, 64, &ctx));
}

test "shared batch KV mutations use the model execution lock" {
    var execution_mutex: std.atomic.Mutex = .unlocked;
    var kv_mutex: std.atomic.Mutex = .unlocked;
    try std.testing.expect(batchKvMutationMutex(&execution_mutex, &kv_mutex) == &execution_mutex);
    try std.testing.expect(batchKvMutationMutex(&execution_mutex, null) == null);
    try std.testing.expect(batchKvMutationMutex(null, &kv_mutex) == null);
}

test "execution scope KV metadata requires an attached cache and drain capability" {
    const Probe = struct {
        entries: usize = 0,
        drains: usize = 0,
        fn enter(raw: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.entries += 1;
        }
        fn drain(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.drains += 1;
        }
    };
    var probe = Probe{};
    var mutex: std.atomic.Mutex = .unlocked;
    var cache = runtime.kv.prompt_cache.PromptPrefixCache.init(std.testing.allocator);
    defer cache.deinit();
    var pipeline = NativeGenerationPipeline{
        .allocator = std.testing.allocator,
        .cb = .{ .ptr = &probe, .vtable = undefined, .execution_enter = Probe.enter, .execution_batch_drain = Probe.drain, .execution_owner = 1 },
        .gpt_config = .{},
        .tokenizer = undefined,
        .execution_lock = &mutex,
    };
    {
        var scope = try pipeline.lockKvMetadata(&mutex);
        defer scope.deinit();
    }
    try std.testing.expectEqual(@as(usize, 1), probe.entries);
    try std.testing.expectEqual(@as(usize, 0), probe.drains);
    pipeline.prompt_cache = &cache;
    {
        var scope = try pipeline.lockKvMetadata(&mutex);
        defer scope.deinit();
    }
    try std.testing.expectEqual(@as(usize, 1), probe.entries);
    try std.testing.expectEqual(@as(usize, 1), probe.drains);
    pipeline.cb.execution_batch_drain = null;
    {
        var scope = try pipeline.lockKvMetadata(&mutex);
        defer scope.deinit();
    }
    try std.testing.expectEqual(@as(usize, 2), probe.entries);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
}

test "prompt cache continuation publication skips unused modes and preserves completed results" {
    const Probe = struct {
        const Failure = enum { none, timeout, cancelled, enter };
        failure: Failure = .none,
        checks: usize = 0,
        entries: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            switch (self.failure) {
                .timeout => return error.Timeout,
                .cancelled => return error.Cancelled,
                else => {},
            }
        }
        fn enter(raw: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.entries += 1;
            if (self.failure == .enter) return error.TestScopeUnavailable;
        }
    };
    var probe = Probe{ .failure = .timeout };
    var mutex: std.atomic.Mutex = .unlocked;
    var cache = runtime.kv.prompt_cache.PromptPrefixCache.init(std.testing.allocator);
    defer cache.deinit();
    cache.configure(.{ .enabled = true, .mode = .simple, .min_tokens = 2 });
    const pool = (try cache.ensurePool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 2 })).?;
    const sequence = try cache.manager.attachSequence(pool);
    try cache.manager.appendTokens(sequence, 4);
    const pipeline = NativeGenerationPipeline{
        .allocator = std.testing.allocator,
        .cb = .{ .ptr = &probe, .vtable = undefined, .execution_enter = Probe.enter, .execution_owner = 1 },
        .gpt_config = .{},
        .tokenizer = undefined,
        .execution_lock = &mutex,
        .execution_control = .{ .ptr = &probe, .check_fn = Probe.check },
    };
    for ([_]runtime.kv.prompt_cache.Mode{ .simple, .block_hash }) |mode| {
        cache.configure(.{ .enabled = true, .mode = mode, .min_tokens = 2 });
        pipeline.storeGeneratedPrefixBestEffort(&cache, "tenant", &.{ 1, 2, 3, 4 }, sequence);
        try std.testing.expectEqual(@as(usize, 0), probe.checks);
        try std.testing.expectEqual(@as(usize, 0), probe.entries);
        try std.testing.expectEqual(@as(usize, 0), cache.stats().live_entries);
    }
    cache.configure(.{ .enabled = true, .mode = .radix, .min_tokens = 2 });
    for ([_]Probe.Failure{ .timeout, .cancelled, .enter }) |failure| {
        probe = .{ .failure = failure };
        pipeline.storeGeneratedPrefixBestEffort(&cache, "tenant", &.{ 1, 2, 3, 4 }, sequence);
        try std.testing.expect(probe.checks > 0);
        try std.testing.expectEqual(@as(usize, 0), cache.stats().live_entries);
        try std.testing.expect(mutex.tryLock());
        mutex.unlock();
    }
    probe = .{};
    pipeline.storeGeneratedPrefixBestEffort(&cache, "tenant", &.{ 1, 2, 3, 4 }, sequence);
    try std.testing.expectEqual(@as(usize, 1), probe.entries);
    try std.testing.expectEqual(@as(usize, 1), cache.stats().live_entries);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
}

test "cuda prefill first token coalesces only short eligible legacy prompts" {
    try std.testing.expectEqual(@as(usize, 2), coalescedPrefillChunkSizeForFirstToken(.cuda, true, false, true, 2, 1, 8));
    try std.testing.expectEqual(@as(usize, 1), coalescedPrefillChunkSizeForFirstToken(.cuda, true, false, true, 16, 1, 8));
    try std.testing.expectEqual(@as(usize, 1), coalescedPrefillChunkSizeForFirstToken(.cuda, true, false, true, 2, 1, 0));
    try std.testing.expectEqual(@as(usize, 1), coalescedPrefillChunkSizeForFirstToken(.cuda, false, false, true, 2, 1, 8));
    try std.testing.expectEqual(@as(usize, 1), coalescedPrefillChunkSizeForFirstToken(.cuda, true, true, true, 2, 1, 8));
    try std.testing.expectEqual(@as(usize, 1), coalescedPrefillChunkSizeForFirstToken(.native, true, false, true, 2, 1, 8));
}

test "admitted prefill never enlarges scheduler geometry" {
    try std.testing.expectEqual(@as(usize, 128), schedulerChunkForPrefillIteration(128, 449, false));
    try std.testing.expectEqual(@as(usize, 449), schedulerChunkForPrefillIteration(128, 449, true));
    try std.testing.expectEqual(@as(usize, 449), schedulerChunkForPrefillIteration(0, 449, false));
}

test "whole-model prefill stays bounded and speculative width is validated" {
    try std.testing.expectEqual(@as(usize, 256), wholeModelPrefillChunkSize(0, 0, 2000));
    try std.testing.expectEqual(@as(usize, 128), wholeModelPrefillChunkSize(512, 128, 2000));
    try std.testing.expectEqual(@as(usize, 64), wholeModelPrefillChunkSize(256, 0, 64));
    // Full-history whole-model execution remains a single pass when callers
    // provide no admitted chunk, preserving the legacy direct-CLI behavior.
    try std.testing.expectEqual(
        @as(usize, 4031),
        wholeModelExecutionPrefillChunkSize(.metal, 0, 0, 4031, false),
    );
    // Once admission supplies a non-zero geometry, runtime preparation and
    // execution must both use it for full-history as well as split-SWA KV.
    try std.testing.expectEqual(
        @as(usize, 2048),
        wholeModelExecutionPrefillChunkSize(.metal, 2048, 0, 4031, false),
    );
    try std.testing.expectEqual(
        @as(usize, 1024),
        wholeModelExecutionPrefillChunkSize(.metal, 2048, 1024, 4031, false),
    );
    try std.testing.expectEqual(
        @as(usize, 256),
        wholeModelExecutionPrefillChunkSize(.metal, 0, 0, 4031, true),
    );
    // PJRT whole-model runtimes do not retain incremental prefill state
    // across calls, so admission geometry must not split their prompt.
    try std.testing.expectEqual(
        @as(usize, 4031),
        wholeModelExecutionPrefillChunkSize(.pjrt, 2048, 1024, 4031, false),
    );
    try validateSpeculativeK(true, runtime.tier.memory.generation_max_speculative_k);
    try std.testing.expectError(
        error.InvalidSpeculativeK,
        validateSpeculativeK(true, runtime.tier.memory.generation_max_speculative_k + 1),
    );
    try validateSpeculativeK(false, runtime.tier.memory.generation_max_speculative_k + 1);
}

test "Metal ring admission excludes decode paths that require materialized KV" {
    try std.testing.expect(decoder_storage.ringRequestEligible(decoderStorageRequest(.{ .temperature = 0 }), false));
    const model_config = gpt_mod.Config{ .family = .gemma, .num_hidden_layers = 6, .position_encoding = .rope, .sliding_window = 512, .sliding_window_pattern = 6, .ple_hidden_size = 256 };
    for ([_]GenerationConfig{
        .{ .temperature = 0.7 },
        .{ .temperature = 0, .grammar = "json" },
        .{ .temperature = 0, .frequency_penalty = 0.1 },
        .{ .temperature = 0, .repetition_penalty = 1.1 },
        .{ .temperature = 0, .prompt_cache_enabled = true },
        .{ .temperature = 0, .cache_compaction_ratio = 0.5 },
    }) |config| {
        try std.testing.expect(!decoder_storage.ringRequestEligible(decoderStorageRequest(config), false));
        try std.testing.expectEqual(.full_history, generationKvCapacityPolicyForRoute(.metal_whole_model, model_config, config, .f16));
    }
}

test "a Metal request off the whole-model route budgets the split window ring its paged storage keeps" {
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_kv_storage.zig").MetalKvStorage.splitSwaKvRingEnabled())
        return error.SkipZigTest;
    const model_config = gpt_mod.Config{ .family = .gemma, .num_hidden_layers = 6, .position_encoding = .rope, .sliding_window = 512, .sliding_window_pattern = 6, .ple_hidden_size = 256 };
    const greedy = GenerationConfig{ .temperature = 0 };
    // The planned/eager Metal storage rings exactly when the request is ring
    // eligible (`prepareChunkWindow`), so admission must not budget history.
    try std.testing.expectEqual(generationKvCapacityPolicyForRoute(.metal_whole_model, model_config, greedy, .f16), generationKvCapacityPolicyForRoute(generationPagedKvRoute(.metal), model_config, greedy, .f16));
    try std.testing.expectEqual(.split_swa_ring, generationKvCapacityPolicyForRoute(generationPagedKvRoute(.metal), model_config, greedy, .f16));
    try std.testing.expectEqual(.full_history, generationKvCapacityPolicyForRoute(generationPagedKvRoute(.metal), model_config, .{ .temperature = 0, .prompt_cache_enabled = true }, .f16));
    try std.testing.expectEqual(.full_history, generationKvCapacityPolicyForRoute(generationPagedKvRoute(.native), model_config, greedy, .f16));
}

test "qualification-only exact hybrid ring admits sampled and grammar eager decode" {
    try std.testing.expect(decoder_storage.ringRequestEligible(decoderStorageRequest(.{ .temperature = 0.7 }), true));
    try std.testing.expect(decoder_storage.ringRequestEligible(decoderStorageRequest(.{ .temperature = 0, .grammar = "json" }), true));
    try std.testing.expect(!decoder_storage.ringRequestEligible(decoderStorageRequest(.{ .temperature = 0.7, .prompt_cache_enabled = true }), true));
    try std.testing.expect(!decoder_storage.ringRequestEligible(decoderStorageRequest(.{ .temperature = 0.7, .speculation_requested = true }), true));
    for ([_]GenerationConfig{ .{ .temperature = 0.7 }, .{ .temperature = 0, .grammar = "json" } }) |config| {
        const request = decoderStorageRequest(config);
        try decoder_storage.validateSampledRingExecution(request, true, false);
        try decoder_storage.validateSampledRingExecution(request, false, true);
        try std.testing.expectError(error.UnsupportedKvCachePolicy, decoder_storage.validateSampledRingExecution(request, true, true));
    }
}

test "generation KV capacity policy is route and device-format aware" {
    const config = gpt_mod.Config{
        .family = .gemma,
        .num_hidden_layers = 6,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 6,
        .ple_hidden_size = 256,
    };

    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.split_swa_ring,
        generationKvCapacityPolicy(.metal_whole_model, true),
    );
    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.full_history,
        generationKvCapacityPolicy(.standard, true),
    );

    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.full_history,
        generationKvCapacityPolicyForRoute(.standard, config, .{}, .f16),
    );
    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.full_history,
        generationKvCapacityPolicyForRoute(.metal_whole_model, config, .{}, .int4),
    );
    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.full_history,
        generationKvCapacityPolicyForRoute(.metal_whole_model, config, .{
            .prompt_cache_enabled = true,
        }, .f16),
    );
}

test "native generation suppress token mask removes configured logits" {
    var logits = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    NativeGenerationPipeline.applySuppressTokenMask(&logits, &.{ 1, 3, 99, -1 });
    try std.testing.expectEqual(@as(f32, 1.0), logits[0]);
    try std.testing.expect(std.math.isInf(logits[1]) and logits[1] < 0);
    try std.testing.expectEqual(@as(f32, 3.0), logits[2]);
    try std.testing.expect(std.math.isInf(logits[3]) and logits[3] < 0);
    try std.testing.expect(NativeGenerationPipeline.isSuppressedToken(1, &.{ 1, 3, 99, -1 }));
    try std.testing.expect(!NativeGenerationPipeline.isSuppressedToken(2, &.{ 1, 3, 99, -1 }));
}

test "native decode state deinit releases paged sequence" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_kv_heads = 8,
        .head_dim = 128,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    try state.notePrefill(5);
    const sequence_id = state.sequence_id.?;
    try std.testing.expect(manager.tokenCount(sequence_id).? > 0);

    state.deinit();
    try std.testing.expectEqual(@as(?runtime.kv.manager.SequenceId, null), state.sequence_id);
    try std.testing.expectEqual(@as(?usize, null), manager.tokenCount(sequence_id));
}

test "native decode state reports retained kv window offsets after trim" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f16,
        .page_size_tokens = 2,
        .num_kv_heads = 8,
        .head_dim = 128,
        .sliding_window_size = 4,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();
    try state.notePrefill(4);

    try state.appendGeneratedToken();
    try state.appendGeneratedToken();

    const view = state.kvView().?;
    try std.testing.expectEqual(@as(usize, 4), view.token_count);
    try std.testing.expectEqual(@as(usize, 2), view.position_offset);

    const ctx = state.gptDecodeContext(6, 1);
    try std.testing.expectEqual(@as(usize, 6), ctx.total_sequence_len);
    try std.testing.expectEqual(@as(usize, 4), ctx.kv_sequence_len);
    try std.testing.expectEqual(@as(usize, 2), ctx.kv_position_offset);
    try std.testing.expectEqual(@as(usize, 2), ctx.kv_cache.?.position_offset);
}

test "native decode state can disable an initialized SWA ring policy" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .metal,
        .dtype = .f16,
        .page_size_tokens = runtime.tier.memory.generation_kv_page_size_tokens,
        .num_kv_heads = 4,
        .head_dim = 256,
    });
    var state = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer state.deinit();

    state.allow_swa_ring = true;
    state.configureKvMaxInflightTokens(512, true);
    try std.testing.expect(state.allow_swa_ring);

    state.configureKvMaxInflightTokens(0, false);
    try std.testing.expect(!state.allow_swa_ring);
    try std.testing.expectEqual(@as(usize, 0), state.kv_max_inflight_tokens);
}

test "owned batch decode context captures per-item kv bindings" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 2,
        .num_kv_heads = 8,
        .head_dim = 64,
    });
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 2,
        .num_kv_heads = 8,
        .head_dim = 64,
    });
    defer storage.deinit();

    var first = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    first.kv_storage = &storage;
    defer first.deinit();
    var second = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    second.kv_storage = &storage;
    defer second.deinit();

    first.allow_swa_ring = true;
    first.configureKvMaxInflightTokens(128, true);
    second.allow_swa_ring = true;
    second.configureKvMaxInflightTokens(512, true);
    try first.notePrefill(6);
    try second.notePrefill(6);
    try std.testing.expectEqual(@as(usize, 128), first.kvView().?.max_inflight_tokens);
    try std.testing.expectEqual(@as(usize, 512), second.kvView().?.max_inflight_tokens);
    try std.testing.expect(first.kvView().?.allow_swa_ring);
    try std.testing.expect(second.kvView().?.allow_swa_ring);

    var owned = try decode_batch.buildUniform(allocator, &.{ &first, &second }, 6, 1);
    defer owned.deinit();

    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.paged_decode, owned.context.attention_mode);
    try std.testing.expectEqual(@as(usize, 2), owned.kv_batch.?.len);
    try std.testing.expect(owned.context.kv_batch != null);
    try std.testing.expectEqual(first.sequence_id.?, owned.kv_batch.?[0].kv_cache.sequence_id);
    try std.testing.expectEqual(second.sequence_id.?, owned.kv_batch.?[1].kv_cache.sequence_id);
    try std.testing.expectEqual(@as(usize, 128), owned.kv_batch.?[0].kv_cache.max_inflight_tokens);
    try std.testing.expectEqual(@as(usize, 512), owned.kv_batch.?[1].kv_cache.max_inflight_tokens);
    try std.testing.expect(owned.kv_batch.?[0].kv_cache.allow_swa_ring);
    try std.testing.expect(owned.kv_batch.?[1].kv_cache.allow_swa_ring);
    try std.testing.expectEqual(@as(?*runtime.kv.storage_runtime.KvStorageRuntime, &storage), owned.context.kv_storage);
    try std.testing.expectEqual(@as(?*runtime.kv.storage_runtime.KvStorageRuntime, &storage), owned.kv_batch.?[0].kv_storage);
    try std.testing.expectEqual(@as(?*runtime.kv.storage_runtime.KvStorageRuntime, &storage), owned.kv_batch.?[0].kv_cache.kv_storage);
}

test "mixed batch decode context captures per-item overrides" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 2,
        .num_kv_heads = 8,
        .head_dim = 64,
    });
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 2,
        .num_kv_heads = 8,
        .head_dim = 64,
    });
    defer storage.deinit();

    var prefill = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    prefill.kv_storage = &storage;
    defer prefill.deinit();
    var decode = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    decode.kv_storage = &storage;
    defer decode.deinit();

    try prefill.notePrefill(8);
    try decode.notePrefill(6);

    var owned = try decode_batch.buildMixed(allocator, &.{
        .{
            .state = &decode,
            .total_sequence_len = 7,
            .query_sequence_len = 1,
            .kv_sequence_len = 6,
            .kv_position_offset = 0,
            .attention_mode = .paged_decode,
        },
        .{
            .state = &prefill,
            .total_sequence_len = 10,
            .query_sequence_len = 2,
            .kv_sequence_len = 8,
            .kv_position_offset = 0,
            .attention_mode = .paged_prefill,
        },
    });
    defer owned.deinit();

    try std.testing.expectEqual(@as(usize, 2), owned.kv_batch.?.len);
    try std.testing.expectEqual(@as(?usize, 1), owned.kv_batch.?[0].per_item_query_len);
    try std.testing.expectEqual(@as(?usize, 2), owned.kv_batch.?[1].per_item_query_len);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.paged_prefill, owned.context.attention_mode);
    try std.testing.expectEqual(@as(?contracts.AttentionMode, .paged_decode), owned.kv_batch.?[0].per_item_mode);
    try std.testing.expectEqual(@as(?contracts.AttentionMode, .paged_prefill), owned.kv_batch.?[1].per_item_mode);
    try std.testing.expectEqual(@as(?*runtime.kv.storage_runtime.KvStorageRuntime, &storage), owned.context.kv_storage);
    try std.testing.expectEqual(@as(?*runtime.kv.storage_runtime.KvStorageRuntime, &storage), owned.kv_batch.?[0].kv_storage);
    try std.testing.expectEqual(@as(?*runtime.kv.storage_runtime.KvStorageRuntime, &storage), owned.kv_batch.?[1].kv_cache.kv_storage);
}

test "mixed batch decode context keeps single item on direct kv cache path" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();

    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 2,
        .num_kv_heads = 8,
        .head_dim = 64,
    });

    var decode = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer decode.deinit();

    try decode.notePrefill(6);

    var owned = try decode_batch.buildMixed(allocator, &.{
        .{
            .state = &decode,
            .total_sequence_len = 7,
            .query_sequence_len = 1,
            .kv_sequence_len = 6,
            .kv_position_offset = 0,
            .attention_mode = .paged_decode,
        },
    });
    defer owned.deinit();

    try std.testing.expect(owned.kv_batch == null);
    try std.testing.expect(owned.context.kv_batch == null);
    try std.testing.expect(owned.context.kv_cache != null);
    try std.testing.expectEqual(gpt_arch.DecodeContext.AttentionMode.paged_decode, owned.context.attention_mode);
    try std.testing.expectEqual(@as(usize, 7), owned.context.total_sequence_len);
    try std.testing.expectEqual(@as(usize, 1), owned.context.query_sequence_len);
    try std.testing.expectEqual(@as(usize, 6), owned.context.kv_sequence_len);
}

test "gemma4 mtp assistant position mode computes target absolute positions" {
    try std.testing.expectEqual(Gemma4MtpPositionMode.target_constant, parseGemma4MtpPositionMode(null));
    try std.testing.expectEqual(Gemma4MtpPositionMode.target_constant, parseGemma4MtpPositionMode("unknown"));
    try std.testing.expectEqual(Gemma4MtpPositionMode.target_constant, parseGemma4MtpPositionMode("block_constant"));
    try std.testing.expectEqual(Gemma4MtpPositionMode.target_absolute, parseGemma4MtpPositionMode("target_absolute"));
    try std.testing.expectEqual(Gemma4MtpPositionMode.legacy_one, parseGemma4MtpPositionMode("legacy_one"));

    try std.testing.expectEqual(
        @as(usize, 21),
        gemma4MtpAssistantTotalSequenceLen(.target_absolute, 21, 0),
    );
    try std.testing.expectEqual(
        @as(usize, 23),
        gemma4MtpAssistantTotalSequenceLen(.target_absolute, 21, 2),
    );
    try std.testing.expectEqual(
        @as(usize, 21),
        gemma4MtpAssistantTotalSequenceLen(.target_constant, 21, 2),
    );
    try std.testing.expectEqual(
        @as(usize, 1),
        gemma4MtpAssistantTotalSequenceLen(.legacy_one, 21, 2),
    );
}

test "gemma4 mtp target hidden source parser defaults safely" {
    try std.testing.expectEqual(Gemma4MtpTargetHiddenSource.final, parseGemma4MtpTargetHiddenSource(null));
    try std.testing.expectEqual(Gemma4MtpTargetHiddenSource.final, parseGemma4MtpTargetHiddenSource("final"));
    try std.testing.expectEqual(Gemma4MtpTargetHiddenSource.pre_norm, parseGemma4MtpTargetHiddenSource("pre_norm"));
    try std.testing.expectEqual(Gemma4MtpTargetHiddenSource.final, parseGemma4MtpTargetHiddenSource("unknown"));
}

test "workload regime tagging tolerates an unavailable optional profiler" {
    const Probe = struct {
        calls: usize = 0,
        failure: anyerror,

        fn set(ctx: *anyopaque, _: ops.WorkloadRegime) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.calls += 1;
            return self.failure;
        }
    };

    var vtable: ops.ComputeBackend.VTable = undefined;
    vtable.workloadProfileSetRegime = Probe.set;

    var unavailable = Probe{ .failure = error.WorkloadProfileUnavailable };
    const unavailable_cb = ComputeBackend{ .ptr = &unavailable, .vtable = &vtable };
    try setWorkloadProfileRegime(&unavailable_cb, .decode);
    try std.testing.expectEqual(@as(usize, 1), unavailable.calls);

    var broken = Probe{ .failure = error.BackendBroken };
    const broken_cb = ComputeBackend{ .ptr = &broken, .vtable = &vtable };
    try std.testing.expectError(error.BackendBroken, setWorkloadProfileRegime(&broken_cb, .decode));
}

test "prepared tail MTP capture applies the final RMS norm contract" {
    const Probe = struct {
        called: bool = false,
        input: ?ops.CT = null,
        slot: usize = 0,
        hidden_size: usize = 0,
        eps: f32 = 0.0,
        output: ops.CT,

        fn applyRmsNorm(ctx: *anyopaque, request: *const ops.DecoderRuntimeApplyRmsNormRequest) anyerror!?ops.CT {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            self.input = request.input;
            self.slot = request.slot;
            self.hidden_size = request.hidden_size;
            self.eps = request.eps;
            return self.output;
        }
    };

    var pre_norm_storage: u8 = 0;
    var post_norm_storage: u8 = 0;
    const pre_norm: ops.CT = @ptrCast(&pre_norm_storage);
    const post_norm: ops.CT = @ptrCast(&post_norm_storage);
    var probe = Probe{ .output = post_norm };
    var vtable: ops.ComputeBackend.VTable = undefined;
    vtable.regions.decoder.applyRmsNorm = Probe.applyRmsNorm;
    const cb = ComputeBackend{ .ptr = @ptrCast(&probe), .vtable = &vtable };

    try std.testing.expect((try NativeGenerationPipeline.capturePreparedTailPostNormHidden(
        &cb,
        false,
        pre_norm,
        7,
        1536,
        1e-6,
    )) == null);
    try std.testing.expect(!probe.called);

    const captured = (try NativeGenerationPipeline.capturePreparedTailPostNormHidden(
        &cb,
        true,
        pre_norm,
        7,
        1536,
        1e-6,
    )) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(post_norm, captured);
    try std.testing.expect(probe.called);
    try std.testing.expectEqual(pre_norm, probe.input.?);
    try std.testing.expectEqual(@as(usize, 7), probe.slot);
    try std.testing.expectEqual(@as(usize, 1536), probe.hidden_size);
    try std.testing.expectEqual(@as(f32, 1e-6), probe.eps);
}

test "speculation calibration parser is explicit" {
    try std.testing.expectEqual(SpeculationCalibration.none, parseSpeculationCalibration("none").?);
    try std.testing.expectEqual(SpeculationCalibration.none, parseSpeculationCalibration("off").?);
    try std.testing.expectEqual(SpeculationCalibration.probe, parseSpeculationCalibration("probe").?);
    try std.testing.expectEqual(SpeculationCalibration.probe, parseSpeculationCalibration("calibrate").?);
    try std.testing.expectEqual(SpeculationCalibration.positive, parseSpeculationCalibration("positive").?);
    try std.testing.expectEqual(SpeculationCalibration.positive, parseSpeculationCalibration("calibrated").?);
    try std.testing.expect(parseSpeculationCalibration("true") == null);
}

test "Gemma4 MTP bonus default remains conservative on Metal" {
    try std.testing.expectEqual(false, gemma4MtpAcceptBonusDefault(.metal));
    try std.testing.expectEqual(true, gemma4MtpAcceptBonusDefault(.cuda));
    try std.testing.expectEqual(true, gemma4MtpAcceptBonusDefault(.native));
}

test "Gemma4 MTP active materialization is default" {
    try std.testing.expectEqual(true, gemma4MtpActiveMaterializeEnabled());
}

test "Gemma4 MTP deferred materialization defaults off" {
    const policy = speculative_activation.RoundPolicy.configured();
    try std.testing.expect(!policy.defer_materialize);
    try std.testing.expect(!policy.reuse_deferred_target_activation);
}

test "Gemma4 MTP Metal auto defaults off" {
    try std.testing.expectEqual(false, gemma4MtpMetalPrefillHiddenCaptureEnabled());
    try std.testing.expectEqual(@as(usize, 2), gemma4MtpAutoMaxK());
    try std.testing.expectEqual(@as(usize, 16), gemma4MtpAutoCostProbeRounds());
    try std.testing.expectEqual(@as(usize, 2000), gemma4MtpAutoMinAcceptedPerRoundMilli());
}

test "gemma4 mtp pending token bookkeeping holds kv invariant across round shapes" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();
    const pool_id = try manager.addPool(.{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 2,
        .head_dim = 8,
    });
    var decode = NativeDecodeState.initPaged(allocator, &manager, pool_id, null);
    defer decode.deinit();

    var mtp_activation = NativeGenerationPipeline.Gemma4MtpActivationState{
        .allocator = allocator,
        .draft_cb = undefined, // no device tensors touched in this test
    };
    defer mtp_activation.deinit();

    // Prefill + materialized first token: nothing pending, total == seq_len.
    try decode.notePrefill(8);
    var seq_len: usize = 8;
    try std.testing.expectEqual(@as(usize, 0), mtp_activation.pendingCount());
    try std.testing.expectEqual(seq_len, decode.total_tokens + mtp_activation.pendingCount());
    try mtp_activation.validateKvTokensInSync(&decode, seq_len);
    try std.testing.expectError(
        error.InvalidSpeculativeState,
        mtp_activation.validateKvTokensInSync(&decode, seq_len + 1),
    );

    // Round A: k=2, mismatch at draft index 1 -> correction committed, fold
    // leaves it pending instead of materializing.
    {
        const draft_count: usize = 2;
        const matched_drafts: usize = 1;
        try decode.appendGeneratedTokens(draft_count + mtp_activation.pendingCount());
        mtp_activation.notePendingKvWritten(); // verify forward succeeded
        try decode.truncateTokens(draft_count - matched_drafts);
        try mtp_activation.notePendingUnmaterialized();
        try std.testing.expectError(error.InvalidSpeculativeState, mtp_activation.notePendingUnmaterialized());
        seq_len += matched_drafts + 1;
        try std.testing.expectEqual(@as(usize, 1), mtp_activation.pendingCount());
        try std.testing.expectEqual(seq_len, decode.total_tokens + mtp_activation.pendingCount());
        try mtp_activation.validateKvTokensInSync(&decode, seq_len);
    }

    // Round B: enters pending; k=2 pure accept. The verify appends k+1 slots
    // (row 0 writes the pending token's KV) and rolls back only the tail.
    {
        const draft_count: usize = 2;
        const entry_pending = mtp_activation.pendingCount();
        try std.testing.expectEqual(@as(usize, 1), entry_pending);
        try decode.appendGeneratedTokens(draft_count + entry_pending);
        try std.testing.expectEqual(seq_len + draft_count, decode.total_tokens);
        mtp_activation.notePendingKvWritten();
        const matched_drafts: usize = 2;
        try decode.truncateTokens(draft_count - matched_drafts);
        seq_len += matched_drafts;
        try std.testing.expectEqual(@as(usize, 0), mtp_activation.pendingCount());
        try std.testing.expectEqual(seq_len, decode.total_tokens + mtp_activation.pendingCount());
    }

    // Round C: k=2 all matched + bonus -> bonus token pending.
    {
        const draft_count: usize = 2;
        try decode.appendGeneratedTokens(draft_count + mtp_activation.pendingCount());
        mtp_activation.notePendingKvWritten();
        try mtp_activation.notePendingUnmaterialized();
        seq_len += draft_count + 1;
        try std.testing.expectEqual(seq_len, decode.total_tokens + mtp_activation.pendingCount());
        try mtp_activation.validateKvTokensInSync(&decode, seq_len);
    }

    // Round D: verify forward fails while pending -> roll back the entire
    // reservation (drafts + pending slot); the pending token stays pending.
    {
        const draft_count: usize = 2;
        const entry_pending = mtp_activation.pendingCount();
        try std.testing.expectEqual(@as(usize, 1), entry_pending);
        try decode.appendGeneratedTokens(draft_count + entry_pending);
        try decode.truncateTokens(draft_count + mtp_activation.pendingCount());
        try std.testing.expectEqual(@as(usize, 1), mtp_activation.pendingCount());
        try std.testing.expectEqual(seq_len, decode.total_tokens + mtp_activation.pendingCount());
    }

    // Fallback flush: one-token materialize restores total == seq_len before
    // standardDecode runs.
    try decode.appendGeneratedTokens(1);
    mtp_activation.notePendingKvWritten();
    try std.testing.expectEqual(@as(usize, 0), mtp_activation.pendingCount());
    try std.testing.expectEqual(seq_len, decode.total_tokens + mtp_activation.pendingCount());

    // Final round ends with a correction (pending) and generation stops:
    // deinit with a pending token is a clean exit.
    try decode.appendGeneratedTokens(1 + mtp_activation.pendingCount());
    mtp_activation.notePendingKvWritten();
    try decode.truncateTokens(1);
    try mtp_activation.notePendingUnmaterialized();
    seq_len += 1;
    try std.testing.expectEqual(seq_len, decode.total_tokens + mtp_activation.pendingCount());
    try mtp_activation.validateKvTokensInSync(&decode, seq_len);
}

test "Gemma4 MTP cached first choice covers single draft" {
    try std.testing.expectEqual(false, gemma4MtpCachedFirstChoiceAllowed(0, true));
    try std.testing.expectEqual(false, gemma4MtpCachedFirstChoiceAllowed(1, false));
    try std.testing.expectEqual(true, gemma4MtpCachedFirstChoiceAllowed(1, true));
    try std.testing.expectEqual(true, gemma4MtpCachedFirstChoiceAllowed(2, true));
}

test "Gemma4 Metal direct greedy is default" {
    try std.testing.expectEqual(true, gemma4MetalDirectGreedyDefault());
}

test "Metal pipelined greedy EOS policy honors ignore_eos" {
    const pipeline = NativeGenerationPipeline{
        .allocator = std.testing.allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 16, .eos_token_id = 7 },
        .tokenizer = undefined,
    };

    try std.testing.expect(pipeline.shouldStopOnEos(.{}, 7, false));
    try std.testing.expect(!pipeline.shouldStopOnEos(.{ .ignore_eos = true }, 7, false));
    try std.testing.expect(!pipeline.shouldStopOnEos(.{}, 6, false));
}

test "gemma4 mtp adaptive k starts with probe and ramps on accepted windows" {
    var policy = MtpAdaptiveKPolicy.initFromValues(8, 750, 4, true, 1);

    try std.testing.expect(policy.enabled);
    try std.testing.expectEqual(@as(usize, 1), policy.nextK(16));
    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(1, 1));
    try std.testing.expectEqual(@as(usize, 1), policy.nextK(16));
    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(1, 1));
    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(1, 1));
    try std.testing.expectEqual(MtpAdaptiveKDecision.ramped, policy.observe(1, 0));
    try std.testing.expectEqual(@as(usize, 2), policy.nextK(16));

    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(2, 2));
    try std.testing.expectEqual(MtpAdaptiveKDecision.ramped, policy.observe(2, 2));
    try std.testing.expectEqual(@as(usize, 4), policy.nextK(16));
}

test "gemma4 mtp adaptive k falls back on low rolling acceptance" {
    var policy = MtpAdaptiveKPolicy.initFromValues(4, 750, 4, true, 1);

    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(1, 1));
    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(1, 0));
    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(1, 1));
    try std.testing.expectEqual(MtpAdaptiveKDecision.fallback, policy.observe(1, 0));
    try std.testing.expectEqual(@as(usize, 1), policy.nextK(16));
}

test "gemma4 mtp adaptive k can be disabled for fixed-k diagnostics" {
    var policy = MtpAdaptiveKPolicy.initFromValues(4, 750, 4, false, 1);

    try std.testing.expect(!policy.enabled);
    try std.testing.expectEqual(@as(usize, 4), policy.nextK(16));
    try std.testing.expectEqual(MtpAdaptiveKDecision.keep, policy.observe(4, 0));
    try std.testing.expectEqual(@as(usize, 4), policy.nextK(16));
}

test "gemma4 mtp adaptive k disables when acceptance probe window is zero" {
    var policy = MtpAdaptiveKPolicy.initFromValues(4, 750, 0, true, 1);

    try std.testing.expect(!policy.enabled);
    try std.testing.expectEqual(@as(usize, 4), policy.nextK(16));
}

test "gemma4 mtp adaptive zero-match fallback allows a second probe" {
    try std.testing.expectEqual(
        @as(usize, 2),
        gemma4MtpEffectiveZeroMatchFallbackRounds(1, true),
    );
    try std.testing.expectEqual(
        @as(usize, 3),
        gemma4MtpEffectiveZeroMatchFallbackRounds(3, true),
    );
    try std.testing.expectEqual(
        @as(usize, 0),
        gemma4MtpEffectiveZeroMatchFallbackRounds(0, true),
    );
    try std.testing.expectEqual(
        @as(usize, 1),
        gemma4MtpEffectiveZeroMatchFallbackRounds(1, false),
    );
}

test "debug top k helper is stable and ranks tokens" {
    var logits = [_]f32{ 1.0, 5.0, 5.0, -1.0, 7.0 };
    var entries: [3]DebugTopKEntry = undefined;
    const count = fillDebugTopK(logits[0..], entries[0..]);

    try std.testing.expectEqual(@as(usize, 3), count);
    try std.testing.expectEqual(@as(usize, 4), entries[0].token);
    try std.testing.expectEqual(@as(usize, 1), entries[1].token);
    try std.testing.expectEqual(@as(usize, 2), entries[2].token);
    try std.testing.expectEqual(@as(?usize, 1), debugTopKRank(entries[0..count], 4));
    try std.testing.expectEqual(@as(?usize, 3), debugTopKRank(entries[0..count], 2));
    try std.testing.expectEqual(@as(?usize, null), debugTopKRank(entries[0..count], 0));
}

test "gemma4 mtp mismatch quality tracks near top-k format misses" {
    var assistant_logits = [_]f32{ 0.0, 3.0, 2.8, -1.0 };
    var target_logits = [_]f32{ 0.0, 1.8, 2.0, -1.0 };
    const assistant_rows = [_]?[]f32{assistant_logits[0..]};
    const assistant_totals = [_]usize{11};
    const source_tokens = [_]i64{42};
    const logit_sources = [_]gemma4_mtp.DraftLogitSource{.host_argmax};
    const trace = MtpParityTrace{
        .top_k = 4,
        .assistant_logits = assistant_rows[0..],
        .assistant_total_sequence_lens = assistant_totals[0..],
        .source_tokens = source_tokens[0..],
        .logit_sources = logit_sources[0..],
        .hidden_source = .final,
        .concat_order = .embedding_activation,
        .kv_donor_mode = .shared_type,
    };

    const stats = classifyGemma4MtpMismatch(trace, 0, target_logits[0..], 1, 2);

    try std.testing.expectEqual(@as(usize, 1), stats.mismatches);
    try std.testing.expectEqual(@as(usize, 1), stats.mismatches_with_assistant_logits);
    try std.testing.expectEqual(@as(usize, 1), stats.target_in_assistant_top2);
    try std.testing.expectEqual(@as(usize, 1), stats.target_in_assistant_top4);
    try std.testing.expectEqual(@as(usize, 1), stats.target_in_assistant_top8);
    try std.testing.expectEqual(@as(usize, 1), stats.draft_in_target_top2);
    try std.testing.expectEqual(@as(usize, 1), stats.format_or_control_misses);
    try std.testing.expectEqual(@as(usize, 1), stats.near_tie_misses);
    try std.testing.expectEqual(@as(usize, 0), stats.confident_misses);
    try std.testing.expectApproxEqAbs(@as(f32, 0.2), stats.averageAssistantTargetMargin(), 0.0001);
}

test "sampling penalties reuse incremental token counts" {
    const allocator = std.testing.allocator;
    var penalty_state = SamplingPenaltyState{};
    defer penalty_state.deinit(allocator);

    try penalty_state.seedFromHistory(allocator, &.{ 1, 2, 1 });

    var logits = [_]f32{ 0.0, 1.0, 1.0, 1.0 };
    applyRepetitionPenalties(logits[0..], &penalty_state, .{
        .repetition_penalty = 2.0,
        .frequency_penalty = 0.5,
        .presence_penalty = 0.25,
    });

    try std.testing.expectEqual(@as(f32, 0.0), logits[0]);
    try std.testing.expectApproxEqAbs(@as(f32, -0.75), logits[1], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, -0.25), logits[2], 0.0001);
    try std.testing.expectEqual(@as(f32, 1.0), logits[3]);
}

test "speculative verification applies grammar mask before accepting draft tokens" {
    const allocator = std.testing.allocator;
    const tokenizer_json =
        \\{
        \\  "model": {
        \\    "type": "WordPiece",
        \\    "unk_token": "[UNK]",
        \\    "continuing_subword_prefix": "##",
        \\    "vocab": {
        \\      "[PAD]": 0,
        \\      "[UNK]": 1,
        \\      "[CLS]": 2,
        \\      "[SEP]": 3,
        \\      "hello": 4,
        \\      "world": 5
        \\    }
        \\  },
        \\  "added_tokens": [
        \\    {"id": 0, "content": "[PAD]", "special": true},
        \\    {"id": 1, "content": "[UNK]", "special": true},
        \\    {"id": 2, "content": "[CLS]", "special": true},
        \\    {"id": 3, "content": "[SEP]", "special": true}
        \\  ]
        \\}
    ;

    var tok = try hf_tokenizer.HfTokenizer.loadFromBytes(allocator, tokenizer_json);
    defer tok.deinitSelf();

    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{
            .vocab_size = @intCast(tok.tokenizer().vocabSize()),
        },
        .tokenizer = tok.tokenizer(),
    };

    var token_ids = [_]i64{ 2, 0, 0 };
    var penalties = SamplingPenaltyState{};
    defer penalties.deinit(allocator);
    var json_grammar: ?grammar_mod.JsonGrammar = null;

    // The first generated token uses standalone decoding, even after a
    // prompt. Continuation pieces retain their word separator independently.
    var grammar = try grammar_mod.GbnfGrammar.parse(allocator, "root ::= \"hello\"");
    defer grammar.deinit();
    var token_table = try grammar_mod.TokenByteTable.init(allocator, pipeline.tokenizer, pipeline.gpt_config.vocab_size);
    defer token_table.deinit(allocator);
    try std.testing.expectEqualStrings("hello", token_table.getTokenBytesAtPosition(4, grammar.at_start));
    try std.testing.expectEqualStrings("world", token_table.getTokenBytesAtPosition(5, grammar.at_start));
    try std.testing.expectEqualStrings(" hello", token_table.getTokenBytesAtPosition(4, false));
    try std.testing.expectEqualStrings(" world", token_table.getTokenBytesAtPosition(5, false));
    const mask = try grammar.allowedTokenMaskFast(allocator, &token_table, pipeline.gpt_config.vocab_size);
    defer allocator.free(mask);
    try std.testing.expect(mask[4]);
    try std.testing.expect(!mask[5]);

    var target_logits = [_]f32{
        -10.0, -10.0, -10.0, -10.0, 5.0, 9.0, // verification position: world would win without grammar
        -10.0, -10.0, -10.0, -10.0, 1.0, 2.0, // bonus position, should not be used
    };

    const result = try pipeline.acceptVerifiedDraftTokens(
        token_ids[0..],
        1,
        &.{5},
        target_logits[0..],
        2,
        .{ .temperature = 0 },
        &penalties,
        &token_table,
        &json_grammar,
        &grammar,
        true,
        null,
    );

    try std.testing.expectEqual(@as(usize, 0), result.matched_drafts);
    try std.testing.expectEqual(@as(usize, 1), result.accepted);
    try std.testing.expectEqual(true, result.correction_added);
    try std.testing.expectEqual(true, result.hit_grammar_stop);
    try std.testing.expectEqual(false, result.had_bonus);
    try std.testing.expectEqual(@as(i64, 4), token_ids[1]);
}

test "speculative bonus is disabled at generation budget boundary" {
    try std.testing.expectEqual(false, shouldAcceptSpeculativeBonus(false, 1, 2));
    try std.testing.expectEqual(true, shouldAcceptSpeculativeBonus(true, 1, 2));
    try std.testing.expectEqual(false, shouldAcceptSpeculativeBonus(true, 1, 1));
    try std.testing.expectEqual(false, shouldAcceptSpeculativeBonus(true, 2, 1));
}

test "speculative verification can skip target bonus token" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 6 },
        .tokenizer = undefined,
    };

    var token_ids = [_]i64{ 2, 0, 0 };
    var penalties = SamplingPenaltyState{};
    defer penalties.deinit(allocator);
    var json_grammar: ?grammar_mod.JsonGrammar = null;

    var target_logits = [_]f32{
        -10.0, -10.0, -10.0, -10.0, 9.0, 1.0, // draft token 4 matches
        -10.0, -10.0, -10.0, -10.0, 1.0, 9.0, // bonus token 5 would win
    };

    const result = try pipeline.acceptVerifiedDraftTokens(
        token_ids[0..],
        1,
        &.{4},
        target_logits[0..],
        2,
        .{ .temperature = 0 },
        &penalties,
        null,
        &json_grammar,
        null,
        false,
        null,
    );

    try std.testing.expectEqual(@as(usize, 1), result.matched_drafts);
    try std.testing.expectEqual(@as(usize, 1), result.accepted);
    try std.testing.expectEqual(false, result.correction_added);
    try std.testing.expectEqual(false, result.had_bonus);
    try std.testing.expectEqual(true, result.bonus_skipped);
    try std.testing.expectEqual(@as(i64, 0), token_ids[2]);
}

test "speculative greedy verification excludes EOS from accepted tokens" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 8, .eos_token_id = 7 },
        .tokenizer = undefined,
    };

    var correction_tokens = [_]i64{ 2, 0, 0 };
    var correction_penalties = SamplingPenaltyState{};
    defer correction_penalties.deinit(allocator);
    const correction = try pipeline.acceptVerifiedDraftTokenChoicesGreedy(
        correction_tokens[0..],
        1,
        &.{4},
        &.{ 7, 6 },
        &correction_penalties,
        true,
        .{},
    );
    try std.testing.expectEqual(@as(usize, 0), correction.accepted);
    try std.testing.expectEqual(@as(usize, 0), correction.matched_drafts);
    try std.testing.expect(!correction.correction_added);
    try std.testing.expect(correction.hit_eos);
    try std.testing.expectEqual(@as(i64, 0), correction_tokens[1]);

    var bonus_tokens = [_]i64{ 2, 4, 0 };
    var bonus_penalties = SamplingPenaltyState{};
    defer bonus_penalties.deinit(allocator);
    const bonus = try pipeline.acceptVerifiedDraftTokenChoicesGreedy(
        bonus_tokens[0..],
        1,
        &.{4},
        &.{ 4, 7 },
        &bonus_penalties,
        true,
        .{},
    );
    try std.testing.expectEqual(@as(usize, 1), bonus.accepted);
    try std.testing.expectEqual(@as(usize, 1), bonus.matched_drafts);
    try std.testing.expect(!bonus.had_bonus);
    try std.testing.expect(bonus.hit_eos);
    try std.testing.expectEqual(@as(i64, 0), bonus_tokens[2]);
}

test "gemma4 mtp cached first choice rejects mismatched draft" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 16, .eos_token_id = 7 },
        .tokenizer = undefined,
    };

    var matching_tokens = [_]i64{ 2, 0, 0 };
    const matching = try pipeline.rejectMtpDraftFromCachedFirstChoice(
        matching_tokens[0..],
        1,
        &.{4},
        4,
        .{},
    );
    try std.testing.expect(matching == null);
    try std.testing.expectEqual(@as(i64, 0), matching_tokens[1]);

    var rejected_tokens = [_]i64{ 2, 0, 0 };
    const rejected = (try pipeline.rejectMtpDraftFromCachedFirstChoice(
        rejected_tokens[0..],
        1,
        &.{4},
        7,
        .{},
    )) orelse return error.TestExpectedNonNull;

    try std.testing.expectEqual(@as(usize, 0), rejected.matched_drafts);
    try std.testing.expectEqual(@as(usize, 0), rejected.accepted);
    try std.testing.expectEqual(false, rejected.correction_added);
    try std.testing.expectEqual(false, rejected.had_bonus);
    try std.testing.expectEqual(true, rejected.hit_eos);
    try std.testing.expectEqual(@as(i64, 0), rejected_tokens[1]);
    try std.testing.expectEqual(@as(usize, 1), rejected.mtp_quality.mismatches);

    var ignored_tokens = [_]i64{ 2, 0, 0 };
    const ignored = (try pipeline.rejectMtpDraftFromCachedFirstChoice(
        ignored_tokens[0..],
        1,
        &.{4},
        7,
        .{ .ignore_eos = true },
    )) orelse return error.TestExpectedNonNull;
    try std.testing.expectEqual(false, ignored.hit_eos);
    try std.testing.expectEqual(@as(usize, 1), ignored.accepted);
    try std.testing.expectEqual(true, ignored.correction_added);
    try std.testing.expectEqual(@as(i64, 7), ignored_tokens[1]);
}

test "gemma4 mtp verify-commit adapter handles correction metadata" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 16 },
        .tokenizer = undefined,
    };

    var token_ids = [_]i64{ 2, 4, 0, 0 };
    var penalties = SamplingPenaltyState{};
    defer penalties.deinit(allocator);
    var target_choices = [_]u32{ 4, 7, 9 };
    var runtime_result = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = target_choices[0..],
        .matched_drafts = 1,
        .accepted = 2,
        .correction_added = true,
        .had_bonus = false,
        .bonus_skipped = false,
        .hit_eos = false,
        .commit_forward_required = true,
        .accepted_hidden_row = null,
    };

    const result = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        token_ids[0..],
        1,
        &.{ 4, 5 },
        &runtime_result,
        &penalties,
    );

    try std.testing.expectEqual(@as(usize, 1), result.matched_drafts);
    try std.testing.expectEqual(@as(usize, 2), result.accepted);
    try std.testing.expectEqual(true, result.correction_added);
    try std.testing.expectEqual(false, result.had_bonus);
    try std.testing.expectEqual(@as(i64, 7), token_ids[2]);
}

test "gemma4 mtp verify-commit adapter excludes EOS metadata" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 16, .eos_token_id = 7 },
        .tokenizer = undefined,
    };

    var correction_tokens = [_]i64{ 2, 4, 0, 0 };
    var correction_penalties = SamplingPenaltyState{};
    defer correction_penalties.deinit(allocator);
    var correction_choices = [_]u32{ 4, 7, 9 };
    var correction_runtime = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = correction_choices[0..],
        .matched_drafts = 1,
        .accepted = 2,
        .correction_added = true,
        .had_bonus = false,
        .bonus_skipped = false,
        .hit_eos = true,
        .commit_forward_required = true,
        .accepted_hidden_row = null,
    };
    const correction = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        correction_tokens[0..],
        1,
        &.{ 4, 5 },
        &correction_runtime,
        &correction_penalties,
    );
    try std.testing.expectEqual(@as(usize, 1), correction.accepted);
    try std.testing.expectEqual(@as(usize, 1), correction.matched_drafts);
    try std.testing.expect(!correction.correction_added);
    try std.testing.expect(correction.hit_eos);
    try std.testing.expectEqual(@as(i64, 0), correction_tokens[2]);

    var matched_tokens = [_]i64{ 2, 4, 7, 0 };
    var matched_penalties = SamplingPenaltyState{};
    defer matched_penalties.deinit(allocator);
    var matched_choices = [_]u32{ 4, 7, 9 };
    var matched_runtime = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = matched_choices[0..],
        .matched_drafts = 2,
        .accepted = 2,
        .correction_added = false,
        .had_bonus = false,
        .bonus_skipped = false,
        .hit_eos = true,
        .commit_forward_required = false,
        .accepted_hidden_row = 1,
    };
    const matched = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        matched_tokens[0..],
        1,
        &.{ 4, 7 },
        &matched_runtime,
        &matched_penalties,
    );
    try std.testing.expectEqual(@as(usize, 1), matched.accepted);
    try std.testing.expectEqual(@as(usize, 1), matched.matched_drafts);
    try std.testing.expect(matched.hit_eos);

    var bonus_tokens = [_]i64{ 2, 4, 5, 0 };
    var bonus_penalties = SamplingPenaltyState{};
    defer bonus_penalties.deinit(allocator);
    var bonus_choices = [_]u32{ 4, 5, 7 };
    var bonus_runtime = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = bonus_choices[0..],
        .matched_drafts = 2,
        .accepted = 3,
        .correction_added = false,
        .had_bonus = true,
        .bonus_skipped = false,
        .hit_eos = true,
        .commit_forward_required = true,
        .accepted_hidden_row = null,
    };
    const bonus = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        bonus_tokens[0..],
        1,
        &.{ 4, 5 },
        &bonus_runtime,
        &bonus_penalties,
    );
    try std.testing.expectEqual(@as(usize, 2), bonus.accepted);
    try std.testing.expectEqual(@as(usize, 2), bonus.matched_drafts);
    try std.testing.expect(!bonus.had_bonus);
    try std.testing.expect(bonus.hit_eos);
    try std.testing.expectEqual(@as(i64, 0), bonus_tokens[3]);
}

test "gemma4 mtp verify-commit adapter handles compact device metadata" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 16 },
        .tokenizer = undefined,
    };

    var correction_tokens = [_]i64{ 2, 4, 0, 0 };
    var correction_penalties = SamplingPenaltyState{};
    defer correction_penalties.deinit(allocator);
    var correction_runtime = ops.Gemma4MtpVerifyCommitResult{
        .compact_device_result = true,
        .correction_token = 7,
        .matched_drafts = 1,
        .accepted = 2,
        .correction_added = true,
        .had_bonus = false,
        .bonus_skipped = false,
        .hit_eos = false,
        .commit_forward_required = true,
        .accepted_hidden_row = null,
    };

    const correction_result = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        correction_tokens[0..],
        1,
        &.{ 4, 5 },
        &correction_runtime,
        &correction_penalties,
    );
    try std.testing.expectEqual(@as(usize, 2), correction_result.accepted);
    try std.testing.expectEqual(true, correction_result.correction_added);
    try std.testing.expectEqual(@as(i64, 7), correction_tokens[2]);

    var bonus_tokens = [_]i64{ 2, 4, 5, 0 };
    var bonus_penalties = SamplingPenaltyState{};
    defer bonus_penalties.deinit(allocator);
    var bonus_runtime = ops.Gemma4MtpVerifyCommitResult{
        .compact_device_result = true,
        .bonus_token = 6,
        .matched_drafts = 2,
        .accepted = 3,
        .correction_added = false,
        .had_bonus = true,
        .bonus_skipped = false,
        .hit_eos = false,
        .commit_forward_required = true,
        .accepted_hidden_row = null,
    };

    const bonus_result = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        bonus_tokens[0..],
        1,
        &.{ 4, 5 },
        &bonus_runtime,
        &bonus_penalties,
    );
    try std.testing.expectEqual(@as(usize, 3), bonus_result.accepted);
    try std.testing.expectEqual(true, bonus_result.had_bonus);
    try std.testing.expectEqual(@as(i64, 6), bonus_tokens[3]);
}

test "gemma4 mtp verify-commit adapter handles bonus and skipped bonus metadata" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 16 },
        .tokenizer = undefined,
    };

    var bonus_tokens = [_]i64{ 2, 4, 5, 0 };
    var bonus_penalties = SamplingPenaltyState{};
    defer bonus_penalties.deinit(allocator);
    var bonus_choices = [_]u32{ 4, 5, 6 };
    var bonus_runtime = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = bonus_choices[0..],
        .matched_drafts = 2,
        .accepted = 3,
        .correction_added = false,
        .had_bonus = true,
        .bonus_skipped = false,
        .hit_eos = false,
        .commit_forward_required = true,
        .accepted_hidden_row = null,
    };

    const bonus_result = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        bonus_tokens[0..],
        1,
        &.{ 4, 5 },
        &bonus_runtime,
        &bonus_penalties,
    );

    try std.testing.expectEqual(@as(usize, 2), bonus_result.matched_drafts);
    try std.testing.expectEqual(@as(usize, 3), bonus_result.accepted);
    try std.testing.expectEqual(true, bonus_result.had_bonus);
    try std.testing.expectEqual(@as(i64, 6), bonus_tokens[3]);

    var skipped_tokens = [_]i64{ 2, 4, 5, 0 };
    var skipped_penalties = SamplingPenaltyState{};
    defer skipped_penalties.deinit(allocator);
    var skipped_choices = [_]u32{ 4, 5, 6 };
    var skipped_runtime = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = skipped_choices[0..],
        .matched_drafts = 2,
        .accepted = 2,
        .correction_added = false,
        .had_bonus = false,
        .bonus_skipped = true,
        .hit_eos = false,
        .commit_forward_required = false,
        .accepted_hidden_row = 1,
    };

    const skipped_result = try pipeline.acceptGemma4MtpVerifyCommitResultGreedy(
        skipped_tokens[0..],
        1,
        &.{ 4, 5 },
        &skipped_runtime,
        &skipped_penalties,
    );

    try std.testing.expectEqual(@as(usize, 2), skipped_result.accepted);
    try std.testing.expectEqual(false, skipped_result.had_bonus);
    try std.testing.expectEqual(true, skipped_result.bonus_skipped);
    try std.testing.expectEqual(@as(i64, 0), skipped_tokens[3]);
}

test "gemma4 mtp verify-commit adapter rejects inconsistent metadata" {
    const allocator = std.testing.allocator;
    var pipeline = NativeGenerationPipeline{
        .allocator = allocator,
        .cb = undefined,
        .gpt_config = .{ .vocab_size = 16 },
        .tokenizer = undefined,
    };

    var token_ids = [_]i64{ 2, 4, 0, 0 };
    var penalties = SamplingPenaltyState{};
    defer penalties.deinit(allocator);
    var target_choices = [_]u32{ 4, 7, 9 };
    var bad_accepted = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = target_choices[0..],
        .matched_drafts = 1,
        .accepted = 3,
        .correction_added = true,
        .had_bonus = false,
        .bonus_skipped = false,
        .hit_eos = false,
        .commit_forward_required = true,
        .accepted_hidden_row = null,
    };

    try std.testing.expectError(
        error.InvalidSpeculativeState,
        pipeline.acceptGemma4MtpVerifyCommitResultGreedy(token_ids[0..], 1, &.{ 4, 5 }, &bad_accepted, &penalties),
    );

    var mismatched_choices = [_]u32{ 9, 5, 6 };
    var bad_match = ops.Gemma4MtpVerifyCommitResult{
        .target_choices = mismatched_choices[0..],
        .matched_drafts = 1,
        .accepted = 1,
        .correction_added = false,
        .had_bonus = false,
        .bonus_skipped = false,
        .hit_eos = false,
        .commit_forward_required = false,
        .accepted_hidden_row = 0,
    };

    try std.testing.expectError(
        error.InvalidSpeculativeState,
        pipeline.acceptGemma4MtpVerifyCommitResultGreedy(token_ids[0..], 1, &.{ 4, 5 }, &bad_match, &penalties),
    );
}

/// Sample next token from logits using the full sampling pipeline.
/// Order (matching llama.cpp): repetition/frequency/presence penalty → temperature → top-k → top-p → min-p → sample.
fn sample(logits: []const f32, config: GenerationConfig, penalty_state: *const SamplingPenaltyState, allocator: std.mem.Allocator) usize {
    // Greedy (temperature=0 or default) with no penalties — fast path
    const has_penalties = hasSamplingPenalties(config);
    if (config.temperature <= 0 and !has_penalties) {
        return activations.argmax(logits);
    }

    const vocab_size = logits.len;
    const working = allocator.alloc(f32, vocab_size) catch return activations.argmax(logits);
    defer allocator.free(working);
    @memcpy(working, logits);

    // Step 1: Repetition / frequency / presence penalties (applied to raw logits before softmax)
    if (has_penalties and !penalty_state.isEmpty()) {
        applyRepetitionPenalties(working, penalty_state, config);
    }

    // Greedy after penalties
    if (config.temperature <= 0) {
        return activations.argmax(working);
    }

    // Step 2: Temperature scaling
    const inv_temp = 1.0 / config.temperature;
    for (working) |*v| v.* *= inv_temp;

    // Softmax
    activations.softmax(working, vocab_size);

    // Step 3: Top-k filtering
    if (config.top_k > 0 and @as(usize, @intCast(config.top_k)) < vocab_size) {
        activations.topK(working, @intCast(config.top_k), allocator);
    }

    // Step 4: Top-p (nucleus) filtering
    if (config.top_p > 0 and config.top_p < 1.0) {
        activations.topP(working, config.top_p, allocator);
    }

    // Step 5: Min-p filtering
    if (config.min_p > 0 and config.min_p < 1.0) {
        applyMinP(working, config.min_p);
    }

    // Step 6: Sample from the filtered distribution
    return activations.sampleFromProbs(working);
}

/// Apply repetition, frequency, and presence penalties to raw logits.
/// Repetition penalty: multiplicative scaling of logits for tokens in history.
/// Frequency penalty: additive penalty proportional to token count.
/// Presence penalty: additive penalty for any token that appeared.
fn applyRepetitionPenalties(logits: []f32, penalty_state: *const SamplingPenaltyState, config: GenerationConfig) void {
    var it = penalty_state.counts.iterator();
    while (it.next()) |entry| {
        const token_id = entry.key_ptr.*;
        const count = entry.value_ptr.*;
        if (token_id >= logits.len) continue;

        // Repetition penalty (multiplicative, applied to raw logit)
        if (config.repetition_penalty != 1.0) {
            const logit = logits[token_id];
            // If logit > 0, divide by penalty; if logit <= 0, multiply by penalty
            // This matches llama.cpp / HuggingFace convention
            if (logit > 0) {
                logits[token_id] = logit / config.repetition_penalty;
            } else {
                logits[token_id] = logit * config.repetition_penalty;
            }
        }

        // Frequency penalty (additive, proportional to count)
        if (config.frequency_penalty != 0) {
            logits[token_id] -= config.frequency_penalty * @as(f32, @floatFromInt(count));
        }

        // Presence penalty (additive, binary — count > 0)
        if (config.presence_penalty != 0) {
            logits[token_id] -= config.presence_penalty;
        }
    }
}

/// Min-p filtering: zero out tokens where probability < min_p * max_probability.
fn applyMinP(probs: []f32, min_p: f32) void {
    // Find the maximum probability
    var max_prob: f32 = 0;
    for (probs) |p| {
        if (p > max_prob) max_prob = p;
    }

    const threshold = min_p * max_prob;
    for (probs) |*p| {
        if (p.* < threshold) p.* = 0;
    }
}

/// Format chat messages into a simple prompt string.
pub fn formatMessages(allocator: std.mem.Allocator, messages: []const Message) ![]u8 {
    var buf = std.ArrayListUnmanaged(u8).empty;
    defer buf.deinit(allocator);

    for (messages) |msg| {
        // Tool syntax is model-specific. Never silently erase call history
        // when the model has no usable chat template.
        if (msg.tool_calls != null or msg.tool_call_id != null or std.mem.eql(u8, msg.role, "tool"))
            return error.ToolHistoryRequiresChatTemplate;
        if (std.mem.eql(u8, msg.role, "system")) {
            try buf.appendSlice(allocator, "System: ");
        } else if (std.mem.eql(u8, msg.role, "developer")) {
            try buf.appendSlice(allocator, "Developer: ");
        } else if (std.mem.eql(u8, msg.role, "user")) {
            try buf.appendSlice(allocator, "User: ");
        } else if (std.mem.eql(u8, msg.role, "assistant")) {
            try buf.appendSlice(allocator, "Assistant: ");
        }
        if (msg.video_bytes != null) {
            if (msg.content_parts != null) return error.UnsupportedMixedVideoInput;
            for (try msg.videoPromptParts(" ")) |segment| try buf.appendSlice(allocator, segment);
        } else if (msg.content_parts) |parts| {
            for (parts) |part| {
                switch (part) {
                    .text => |text| try buf.appendSlice(allocator, text),
                    .image => try buf.appendSlice(allocator, "<start_of_image>"),
                    .audio => try buf.appendSlice(allocator, "<|audio|>"),
                }
            }
        } else {
            if (msg.image_bytes) |images| for (images) |_| {
                try buf.appendSlice(allocator, "<start_of_image>");
            };
            if (msg.audio_bytes) |clips| for (clips) |_| {
                try buf.appendSlice(allocator, "<|audio|>");
            };
            try buf.appendSlice(allocator, msg.content);
        }
        try buf.appendSlice(allocator, "\n\n");
    }
    try buf.appendSlice(allocator, "Assistant: ");

    return try allocator.dupe(u8, buf.items);
}

test "context fallback formatting preserves developer role" {
    const messages = [_]Message{
        .{ .role = "system", .content = "system policy" },
        .{ .role = "developer", .content = "developer policy" },
        .{ .role = "user", .content = "question" },
    };
    const prompt = try formatMessages(std.testing.allocator, &messages);
    defer std.testing.allocator.free(prompt);
    try std.testing.expectEqualStrings("System: system policy\n\nDeveloper: developer policy\n\nUser: question\n\nAssistant: ", prompt);
}

test "qwen image placeholders encode from config token ids" {
    const allocator = std.testing.allocator;
    const ByteTokenizer = struct {
        const Self = @This();

        fn tokenizer(self: *Self) tokenizer_mod.Tokenizer {
            return .{ .ptr = self, .vtable = &vtable };
        }

        const vtable = tokenizer_mod.Tokenizer.VTable{
            .encode = encode,
            .encodeInto = encodeInto,
            .encodeForModel = encodeForModel,
            .encodeGeneration = encodeGeneration,
            .decode = decode,
            .specialTokens = specialTokens,
            .vocabSize = vocabSize,
            .deinit = deinit,
        };

        fn encode(_: *anyopaque, alloc: std.mem.Allocator, text: []const u8) ![]i32 {
            const ids = try alloc.alloc(i32, text.len);
            for (text, 0..) |ch, i| ids[i] = ch;
            return ids;
        }

        fn encodeInto(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32)) !void {
            const ids = try encode(ptr, alloc, text);
            defer alloc.free(ids);
            try out.appendSlice(alloc, ids);
        }

        fn encodeForModel(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8, max_length: usize) !tokenizer_mod.EncodeResult {
            return encodeGeneration(ptr, alloc, text, max_length, false);
        }

        fn encodeGeneration(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8, max_length: usize, add_bos_token: bool) !tokenizer_mod.EncodeResult {
            const raw = try encode(ptr, alloc, text);
            defer alloc.free(raw);
            const prefix: usize = if (add_bos_token) 1 else 0;
            const total = @min(max_length, prefix + raw.len);
            const ids = try alloc.alloc(i32, max_length);
            const mask = try alloc.alloc(i32, max_length);
            var pos: usize = 0;
            if (add_bos_token and pos < total) {
                ids[pos] = 101;
                mask[pos] = 1;
                pos += 1;
            }
            for (raw) |id| {
                if (pos >= total) break;
                ids[pos] = id;
                mask[pos] = 1;
                pos += 1;
            }
            for (pos..max_length) |i| {
                ids[i] = 0;
                mask[i] = 0;
            }
            return .{ .ids = ids, .attention_mask = mask, .allocator = alloc };
        }

        fn decode(_: *anyopaque, alloc: std.mem.Allocator, ids: []const i32) ![]u8 {
            const text = try alloc.alloc(u8, ids.len);
            for (ids, 0..) |id, i| text[i] = @intCast(id);
            return text;
        }

        fn specialTokens(_: *anyopaque) tokenizer_mod.SpecialTokens {
            return .{ .cls_id = 101, .pad_id = 0 };
        }

        fn vocabSize(_: *anyopaque) usize {
            return 256;
        }

        pub fn deinit(_: *anyopaque) void {}
    };

    var byte_tokenizer = ByteTokenizer{};
    const cfg = gpt_mod.Config{ .family = .qwen3_5, .image_token_index = 248056, .boi_token_index = 248053, .eoi_token_index = 248054 };
    const prompt = "User: <start_of_image>Read";
    const markers = QwenImageMarkers.forPrompt(cfg, prompt) orelse return error.MissingQwenMarkers;
    try std.testing.expect(QwenImageMarkers.forPrompt(cfg, "<|vision_start|><|image_pad|><|vision_end|>") == null);
    var encoded = try encodeNativePromptWithMarkers(byte_tokenizer.tokenizer(), allocator, prompt, 128, true, "", markers);
    defer encoded.deinit();
    const pre = PreEncodedPrompt{ .ids = encoded.ids, .attention_mask = encoded.attention_mask, .prompt_token_limit = 128, .qwen_markers = markers };
    try std.testing.expect(pre.matches(128, markers));
    try std.testing.expect(!pre.matches(127, markers));
    try std.testing.expect(!pre.matches(128, null));
    var other = markers;
    other.image += 1;
    try std.testing.expect(!pre.matches(128, other));

    try std.testing.expectEqual(@as(i32, 101), encoded.ids[0]);
    try std.testing.expectEqual(@as(i32, 'U'), encoded.ids[1]);
    try std.testing.expectEqual(@as(i32, 248053), encoded.ids[7]);
    try std.testing.expectEqual(@as(i32, 248056), encoded.ids[8]);
    try std.testing.expectEqual(@as(i32, 248054), encoded.ids[9]);
    try std.testing.expectEqual(@as(i32, 'R'), encoded.ids[10]);

    const adjacent = "<start_of_image><start_of_image>";
    var exact = try encodeNativePromptWithMarkers(byte_tokenizer.tokenizer(), allocator, adjacent, 7, true, "", markers);
    defer exact.deinit();
    try std.testing.expectEqualSlices(i32, &.{ 101, markers.start, markers.image, markers.end, markers.start, markers.image, markers.end }, exact.ids);
    try std.testing.expectError(error.PromptTooLong, encodeNativePromptWithMarkers(byte_tokenizer.tokenizer(), allocator, adjacent, 6, true, "", markers));
    try std.testing.expectError(error.PromptTooLong, encodeNativePromptWithMarkers(byte_tokenizer.tokenizer(), allocator, "<start_of_image>X", 3, false, "", markers));
    try std.testing.expectError(error.InvalidMultimodalConfig, encodeNativePromptWithMarkers(byte_tokenizer.tokenizer(), allocator, "<start_of_image>", 3, false, "", .{ .image = -1, .start = -1, .end = -1 }));
}

fn collectImagesInPromptOrder(allocator: std.mem.Allocator, messages: []const Message) ![]const []const u8 {
    var images = std.ArrayListUnmanaged([]const u8).empty;
    errdefer images.deinit(allocator);

    for (messages) |msg| {
        if (msg.content_parts) |parts| {
            const msg_images = msg.image_bytes orelse &.{};
            for (parts) |part| {
                switch (part) {
                    .text => {},
                    .image => |image_idx| {
                        if (image_idx >= msg_images.len) return error.InvalidMessageImageIndex;
                        try images.append(allocator, msg_images[image_idx]);
                    },
                    .audio => {},
                }
            }
        } else if (msg.image_bytes) |msg_images| {
            for (msg_images) |image_bytes| try images.append(allocator, image_bytes);
        }
    }

    return try images.toOwnedSlice(allocator);
}

fn collectAudioInPromptOrder(allocator: std.mem.Allocator, messages: []const Message) ![]const gemma4_projector.AudioInput {
    var clips = std.ArrayListUnmanaged(gemma4_projector.AudioInput).empty;
    errdefer clips.deinit(allocator);

    for (messages) |msg| {
        if (msg.decoded_audio) |pcm| if (pcm.len != (if (msg.audio_bytes) |bytes| bytes.len else 0)) return error.InvalidMessageAudioIndex;
        if (msg.content_parts) |parts| {
            const msg_audio = msg.audio_bytes orelse &.{};
            for (parts) |part| {
                switch (part) {
                    .text => {},
                    .image => {},
                    .audio => |audio_idx| {
                        if (audio_idx >= msg_audio.len) return error.InvalidMessageAudioIndex;
                        try clips.append(allocator, if (msg.decoded_audio) |pcm| .{ .pcm = pcm[audio_idx] } else .{ .encoded = msg_audio[audio_idx] });
                    },
                }
            }
        } else if (msg.audio_bytes) |msg_audio| {
            for (msg_audio, 0..) |audio_bytes, i| try clips.append(allocator, if (msg.decoded_audio) |pcm| .{ .pcm = pcm[i] } else .{ .encoded = audio_bytes });
        }
    }

    return try clips.toOwnedSlice(allocator);
}

const ml_graph = @import("ml").graph;
const TestGraph = ml_graph.Graph;
const TestBuilder = ml_graph.Builder;
const TestShape = ml_graph.Shape;
const TestNodeId = ml_graph.NodeId;

test "cached compiled_partitions attaches executors and sets owns_executors false" {
    // Simulates attaching cached partition executors:
    // given a CacheEntry with pre-populated compiled_partitions, verify
    // that partition executors are attached and owns_executors is false.
    const allocator = std.testing.allocator;

    var g = TestGraph.init(allocator);
    defer g.deinit();
    var b = TestBuilder.init(&g);
    const x = try b.parameter("x", TestShape.init(.f32, &.{ 2, 4 }));
    const w = try b.parameter("w", TestShape.init(.f32, &.{4}));
    const normed = try b.rmsNorm(x, w, 4, 1e-5);
    const out = try b.gelu(normed);
    try g.markOutput(out);

    // Build a 2-partition plan: [0]=native, [1]=pjrt-eligible.
    const partition_mod = graph_mod.partition;
    const caps = [_]partition_mod.Capability{
        .{ .backend = .pjrt, .priority = 2, .supports = &partition_mod.supportsPjrt },
        .{ .backend = .native, .priority = 1, .supports = &partition_mod.supportsAll },
    };
    const plan = try partition_mod.partition(allocator, &g, &caps);

    // Wrap in DevicePartitionPlan.
    const dev_assign = try allocator.alloc(graph_mod.device_mesh.DeviceId, plan.partitions.len);
    @memset(dev_assign, 0);

    var dpp = graph_mod.multi_executor.DevicePartitionPlan{
        .base = plan,
        .device_assignment = dev_assign,
        .allocator = allocator,
    };
    defer dpp.deinit();

    // Find a partition index with an eligible compiled backend.
    var compiled_pidx: ?u32 = null;
    for (dpp.base.partitions, 0..) |p, i| {
        if (isPartitionPjrtEligible(&g, p)) {
            compiled_pidx = @intCast(i);
            break;
        }
    }
    // There should be at least one eligible partition.
    try std.testing.expect(compiled_pidx != null);
    const pidx = compiled_pidx.?;

    // Simulate what executor attachment does on second call: pre-populate
    // the cache entry's compiled_partitions, then run the attach logic.
    var deinit_count: usize = 0;
    const MockCtx = struct {
        count: *usize,
        const vt = graph_mod.partition.PartitionExecutor.VTable{
            .execute = &noopExec,
            .deinit = &countDeinit,
        };
        fn noopExec(
            _: *anyopaque,
            _: []?ops.CT,
            _: []graph_mod.device_mesh.DeviceId,
            _: []const TestNodeId,
            _: graph_mod.device_mesh.DeviceId,
            _: graph_mod.partition.PartitionExecutor.ExecutionContext,
        ) anyerror!void {}
        fn countDeinit(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.count.* += 1;
        }
    };
    var mock = MockCtx{ .count = &deinit_count };

    const cps = try allocator.alloc(graph_mod.cache.CompiledPartition, 1);
    cps[0] = .{
        .partition_idx = pidx,
        .executor = .{ .ptr = @ptrCast(&mock), .vtable = &MockCtx.vt },
    };

    // Manually populate entry.compiled_partitions (simulating first-call cache).
    var entry = graph_mod.cache.CacheEntry{
        .key = .{ .config_hash = 1, .batch = 1, .seq_len = 1, .attention_mode = .paged_decode },
        .graph = TestGraph.init(allocator), // dummy, not used by attach logic
        .compiled_partitions = cps,
    };
    defer entry.graph.deinit();

    // Before attach: no executor on the partition, owns_executors = true.
    try std.testing.expect(dpp.base.partitions[pidx].executor == null);
    try std.testing.expect(dpp.base.owns_executors);

    // Run the attach logic (same as the "Attach cached executors" block).
    if (entry.compiled_partitions) |cached_cps| {
        for (cached_cps) |*cp| {
            dpp.base.partitions[cp.partition_idx].executor = &cp.executor;
        }
        dpp.base.owns_executors = false;
    }

    // After attach: executor is set, owns_executors is false.
    try std.testing.expect(dpp.base.partitions[pidx].executor != null);
    try std.testing.expect(!dpp.base.owns_executors);

    // Cleanup: free compiled_partitions manually (mirrors freeCompiledPartitions).
    if (entry.compiled_partitions) |cached_cps| {
        for (cached_cps) |*cp| cp.executor.deinitExecutor();
        allocator.free(cached_cps);
        entry.compiled_partitions = null;
    }
    try std.testing.expectEqual(@as(usize, 1), deinit_count);
}

/// Check if all computation nodes in a partition are PJRT-eligible
/// (supported by supportsPjrt).
fn isPartitionPjrtEligible(
    graph: *const @import("ml").graph.Graph,
    part: graph_mod.partition.Partition,
) bool {
    const partition_mod = graph_mod.partition;
    for (part.node_ids) |nid| {
        const op = graph.node(nid).op;
        // Skip parameter/constant nodes — they're inputs, not compute ops.
        if (op == .parameter or op == .constant) continue;
        if (!partition_mod.supportsPjrt(op)) return false;
    }
    return part.node_ids.len > 0;
}

const PreparedEmbeddingsTestModel = struct {
    const native_compute = @import("../ops/native_compute.zig");
    const tensor_mod = @import("../backends/tensor.zig");
    const weight_source_mod = @import("../models/weight_source.zig");

    store: native_compute.WeightStore,
    compute: native_compute.NativeCompute,

    fn init(self: *PreparedEmbeddingsTestModel, allocator: std.mem.Allocator) void {
        self.store = .{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
        self.compute = native_compute.NativeCompute.init(allocator, &self.store, null);
    }

    pub fn deinit(self: *PreparedEmbeddingsTestModel, allocator: std.mem.Allocator) void {
        self.compute.deinit();
        native_compute.deinitPrefetchQueue(&self.store);
        var it = self.store.resident_weights.iterator();
        while (it.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit();
        }
        self.store.resident_weights.deinit(allocator);
        self.store.lazy_weights.deinit(allocator);
    }

    fn putWeight(self: *PreparedEmbeddingsTestModel, allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const f32) !void {
        const owned_name = try allocator.dupe(u8, name);
        errdefer allocator.free(owned_name);
        var tensor = try tensor_mod.Tensor.initFloat32(allocator, owned_name, shape, data);
        errdefer tensor.deinit();
        try self.store.resident_weights.put(allocator, owned_name, weight_source_mod.LoadedWeight{ .tensor = tensor });
    }

    fn pipeline(self: *PreparedEmbeddingsTestModel, allocator: std.mem.Allocator, config: gpt_mod.Config) NativeGenerationPipeline {
        return .{
            .allocator = allocator,
            .cb = self.compute.computeBackend(),
            .gpt_config = config,
            .tokenizer = undefined,
        };
    }
};

test "graph forward executes the decoder once on cache miss and hit" {
    inline for (.{ true, false }) |wrapped| {
        const a = std.testing.allocator;
        const native = PreparedEmbeddingsTestModel.native_compute;
        const Probe = struct {
            var calls: usize = 0;
            fn assigned(ctx: *anyopaque, request: ops.kernel_descriptor.Invocation) anyerror!bool {
                const executed = try native.vtable_impl.kernels.?.runAssignedKernel.?(ctx, request);
                if (executed and request.output != null and request.descriptor.operation == .linear) calls += 1;
                return executed;
            }
            fn linear(ctx: *anyopaque, input: ops.CT, weight: ops.CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!ops.CT {
                calls += 1;
                return native.vtable_impl.linearNoBias(ctx, input, weight, rows, in_dim, out_dim);
            }
        };
        var model: PreparedEmbeddingsTestModel = undefined;
        model.init(a);
        defer model.deinit(a);
        try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
        try model.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 0, 0, 0, 0, 1, 2, 3, 4 });
        var pipeline = model.pipeline(a, .{
            .family = .llama,
            .hidden_size = 4,
            .vocab_size = 2,
            .num_hidden_layers = 0,
            .num_attention_heads = 1,
            .position_encoding = .rope,
            .norm_type = .rms_norm,
        });
        var vtable = native.vtable_impl;
        vtable.linearNoBias = &Probe.linear;
        var functions = vtable.kernels.?.*;
        functions.runAssignedKernel = &Probe.assigned;
        vtable.kernels = &functions;
        pipeline.cb.vtable = if (wrapped) &vtable else &native.vtable_impl;
        try std.testing.expectEqual(!wrapped, pipeline.cb.vtable.kernels.?.accepts(pipeline.cb.vtable));
        var cache = graph_mod.cache.GraphCache.init(a);
        defer cache.deinitWithBackend(&pipeline.cb);
        const context = gpt_arch.DecodeContext{ .attention_mode = .full_recompute, .total_sequence_len = 2, .query_sequence_len = 2, .kv_sequence_len = 2 };
        const expected = try gpt_arch.forward(&pipeline.cb, a, pipeline.gpt_config, &.{ 0, 1 }, 1, 2, &context);
        defer a.free(expected);
        Probe.calls = 0;
        var prepared: ?*@import("../execution/executable.zig").Executable = null;
        for (0..2) |iteration| {
            var test_decoder = pipeline.physicalDecoder();
            const actual = try test_decoder.graphForward(&cache, &.{ 0, 1 }, 1, 2, &context);
            defer a.free(actual);
            if (wrapped) try std.testing.expectEqual(iteration + 1, Probe.calls);
            const current = cache.specializations.entries.items[0].single_device_executable.?;
            if (prepared) |previous| {
                try std.testing.expectEqual(previous, current);
                const stats = current.diagnostics.snapshot().?.execution orelse return error.ExpectedProgramExecutionStats;
                try std.testing.expectEqual(@as(u64, 0), stats.physical_storage_allocations);
                if (wrapped) {
                    // The spy proves single execution but deliberately lacks the
                    // canonical table authority required by prepared native routes.
                    try std.testing.expectEqual(@as(u64, 0), stats.physical_storage_reuses);
                } else {
                    try std.testing.expect(stats.assigned_kernel_dispatches > 0);
                    try std.testing.expect(stats.physical_storage_reuses > 0);
                }
            } else {
                prepared = current;
                current.diagnostics.configure(true);
            }
            try std.testing.expectEqual(@as(usize, 2), actual.len);
            for (actual, expected[expected.len - 2 ..]) |got, want| try std.testing.expectApproxEqAbs(want, got, 1e-5);
        }
    }
}

fn preparedEmbeddingsTestRows(cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: usize, hidden: usize) !ops.CT {
    const data = try allocator.alloc(f32, rows * hidden);
    defer allocator.free(data);
    for (data, 0..) |*value, i| value.* = 0.25 + 0.01 * @as(f32, @floatFromInt(i % 7));
    const shape = [_]i32{ @intCast(rows), @intCast(hidden) };
    return cb.fromFloat32Shape(data, &shape);
}

// Ownership of the prepared rows on the generic (non-Metal) route: the
// forward takes them, so a failure inside it must not leave the rows to
// be freed twice, and a success must not leave them behind. The testing
// allocator reports a leak or a double free either way.
test "prepared embeddings prefill releases its rows once when the generic forward fails" {
    const allocator = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(allocator);
    defer model.deinit(allocator);
    // The declared absolute context is checked before weights are touched,
    // after the forward has already taken ownership.
    var pipeline = model.pipeline(allocator, .{
        .family = .llama,
        .hidden_size = 4,
        .vocab_size = 6,
        .num_hidden_layers = 0,
        .position_encoding = .absolute,
        .max_position_embeddings = 2048,
    });
    const rows: usize = 2049;
    const input = try preparedEmbeddingsTestRows(&pipeline.cb, allocator, rows, 4);
    const ids = try allocator.alloc(i64, rows);
    defer allocator.free(ids);
    @memset(ids, 1);
    const decode_context = gpt_arch.DecodeContext{ .attention_mode = .full_recompute, .kv_sequence_len = rows, .total_sequence_len = rows, .query_sequence_len = rows };
    try std.testing.expectError(error.SequenceTooLong, pipeline.forwardPreparedEmbeddingsLastLogits(input, ids, rows, &decode_context, false));
}

test "prepared embeddings prefill releases its rows once when the generic forward succeeds" {
    const allocator = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(allocator);
    defer model.deinit(allocator);
    try model.putWeight(allocator, "model.norm.weight", &.{4}, &.{ 1.0, 1.0, 1.0, 1.0 });
    try model.putWeight(allocator, "lm_head.weight", &.{ 6, 4 }, &.{
        1.0, 0.0, 0.0, 0.0,
        0.0, 1.0, 0.0, 0.0,
        0.0, 0.0, 1.0, 0.0,
        0.0, 0.0, 0.0, 1.0,
        0.5, 0.5, 0.0, 0.0,
        0.0, 0.0, 0.5, 0.5,
    });
    var pipeline = model.pipeline(allocator, .{
        .family = .llama,
        .hidden_size = 4,
        .vocab_size = 6,
        .num_hidden_layers = 0,
        .position_encoding = .rope,
    });
    const rows: usize = 3;
    const input = try preparedEmbeddingsTestRows(&pipeline.cb, allocator, rows, 4);
    const ids = [_]i64{ 1, 2, 3 };
    const decode_context = gpt_arch.DecodeContext{ .attention_mode = .full_recompute, .kv_sequence_len = rows, .total_sequence_len = rows, .query_sequence_len = rows };
    const output = try pipeline.forwardPreparedEmbeddingsLastLogits(input, &ids, rows, &decode_context, false);
    const logits = output.last_logits.?;
    defer allocator.free(logits);
    try std.testing.expectEqual(@as(usize, 6), logits.len);
    for (logits) |value| try std.testing.expect(std.math.isFinite(value));
}

test "prepared embeddings MTP requires the image hidden state and releases rows on rejection" {
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    var pipeline = model.pipeline(a, .{ .family = .gemma, .hidden_size = 4, .vocab_size = 6, .num_hidden_layers = 0 });
    const input = try preparedEmbeddingsTestRows(&pipeline.cb, a, 3, 4);
    const context = gpt_arch.DecodeContext{ .attention_mode = .full_recompute, .kv_sequence_len = 3, .total_sequence_len = 3, .query_sequence_len = 3 };
    try std.testing.expectError(error.MultimodalMtpPrefillUnavailable, pipeline.forwardPreparedEmbeddingsLastLogits(input, &.{ 1, 2, 3 }, 3, &context, true));
}

test "MTP canonical hidden falls back when the active backend route is unavailable" {
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 0, 0, 0, 0, 1, 2, 3, 4 });
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .vocab_size = 2, .num_hidden_layers = 0, .position_encoding = .rope });
    const context = gpt_arch.DecodeContext{ .attention_mode = .full_recompute, .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1 };
    var test_decoder = pipeline.physicalDecoder();
    var result = try test_decoder.materializeMtpCanonicalHidden(&.{1}, 1, &context, .final);
    defer result.deinit();
    const values = try pipeline.cb.toFloat32(result.hidden, a);
    defer a.free(values);
    try std.testing.expectEqual(@as(usize, 1), result.rows);
    try std.testing.expectEqual(@as(usize, 4), values.len);
    for (values, 1..) |value, index| try std.testing.expectApproxEqAbs(@as(f32, @floatFromInt(index)) / @sqrt(@as(f32, 7.5) + pipeline.gpt_config.norm_eps), value, 1e-5);
}

test "Gemma4 MTP cached target seed requires paired activation and fixed two token shape" {
    try std.testing.expect(gemma4MtpCachedTargetSeedAllowed(2, true, true, false));
    for ([_]usize{ 0, 1, 3, 16 }) |k| {
        try std.testing.expect(!gemma4MtpCachedTargetSeedAllowed(k, true, true, false));
    }
    try std.testing.expect(!gemma4MtpCachedTargetSeedAllowed(2, false, true, false));
    try std.testing.expect(!gemma4MtpCachedTargetSeedAllowed(2, true, false, false));
    try std.testing.expect(!gemma4MtpCachedTargetSeedAllowed(2, true, true, true));
}

test "Gemma4 MTP activation replacement invalidates cached target pairing" {
    const allocator = std.testing.allocator;
    // This host-only lifetime test never calls the backend; an empty cache and
    // null device avoid introducing a fake GPU into the pairing contract.
    const draft_cb: ComputeBackend = undefined;
    var state = NativeGenerationPipeline.Gemma4MtpActivationState{
        .allocator = allocator,
        .draft_cb = &draft_cb,
    };
    defer state.deinit();
    state.replaceHost(try allocator.alloc(f32, 2));
    state.cached_target_choice = 42;
    state.cached_choice_matches_activation = true;
    state.replaceHost(try allocator.alloc(f32, 2));
    try std.testing.expectEqual(@as(?u32, null), state.cached_target_choice);
    try std.testing.expect(!state.cached_choice_matches_activation);
    try std.testing.expect(!state.residentReady());
}

test "attention match collector rejects CPU before accessing source state" {
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(std.testing.allocator);
    defer model.deinit(std.testing.allocator);
    var pipeline = model.pipeline(std.testing.allocator, .{ .family = .gemma });
    var source: NativeDecodeState = undefined;
    try std.testing.expectError(error.UnsupportedCompactionQueryModel, pipeline.collectAttentionMatchQueries(&.{ 1, 2 }, &source, .{ .repeat_mode = .exact }));
}

test "attention match snapshot pipeline adapter compiles" {
    std.mem.doNotOptimizeAway(&NativeGenerationPipeline.snapshotAttentionMatchState);
}

test "raw token bytes keep grammar streaming aligned with the constrained output" {
    const a = std.testing.allocator;
    const Fixture = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn decode(_: *anyopaque, alloc: std.mem.Allocator, _: []const i32) anyerror![]u8 {
            return alloc.dupe(u8, "x1"); // A sequence decoder may clean token boundaries.
        }
        fn emit(ptr: *anyopaque, bytes: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.bytes.appendSlice(std.testing.allocator, bytes) catch return false;
            return true;
        }
    };
    const offsets = [_]u32{ 0, 1 };
    const lengths = [_]u16{ 1, 2 };
    const table = grammar_mod.TokenByteTable{ .byte_data = @constCast("x 1"), .token_offsets = @constCast(&offsets), .token_lengths = @constCast(&lengths) };
    var vtable: tokenizer_mod.Tokenizer.VTable = undefined;
    vtable.decode = Fixture.decode;
    var fixture = Fixture{};
    defer fixture.bytes.deinit(a);
    const tokenizer = tokenizer_mod.Tokenizer{ .ptr = &fixture, .vtable = &vtable };
    var state = StreamingTextState{ .emitted_text = try a.dupe(u8, ""), .token_table = &table };
    defer a.free(state.emitted_text);
    try std.testing.expect(try emitDecodedDeltaForTokenizer(tokenizer, a, &.{0}, &state, Fixture.emit, &fixture));
    try std.testing.expect(try emitDecodedDeltaForTokenizer(tokenizer, a, &.{ 0, 1 }, &state, Fixture.emit, &fixture));
    try std.testing.expectEqualStrings("x 1", fixture.bytes.items);
    try std.testing.expectEqualStrings("x 1", state.emitted_text);
}

test "LightOnOCR3 decoder cohorts preserve page caches and heterogeneous image positions" {
    const allocator = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(allocator);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 2 });
    const cfg = gpt_mod.Config{ .family = .qwen3_5, .hidden_size = 4, .num_hidden_layers = 1, .qwen35_has_linear_attention = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 2, .qwen35_linear_value_head_dim = 2, .qwen35_linear_conv_kernel_dim = 4 };
    var first = NativeDecodeState.initPaged(allocator, &manager, pool, null);
    defer first.deinit();
    var second = NativeDecodeState.initPaged(allocator, &manager, pool, null);
    defer second.deinit();
    try first.ensureRecurrentStateCache(cfg);
    try second.ensureRecurrentStateCache(cfg);
    try first.notePrefill(6);
    try second.notePrefill(10);
    first.qwen3vl_mrope_position_delta = -3;
    second.qwen3vl_mrope_position_delta = -6;
    first.recurrent_state_cache.?.layers[0].recurrent[0] = 42;
    second.recurrent_state_cache.?.layers[0].recurrent[0] = 99;
    var cohort = try decode_batch.buildMixed(allocator, &.{
        .{ .state = &first, .total_sequence_len = 7, .query_sequence_len = 1, .kv_sequence_len = 6, .kv_position_offset = 0, .attention_mode = .paged_decode },
        .{ .state = &second, .total_sequence_len = 11, .query_sequence_len = 1, .kv_sequence_len = 10, .kv_position_offset = 0, .attention_mode = .paged_decode },
    });
    defer cohort.deinit();
    try std.testing.expectEqualSlices(u32, &.{ 3, 4, 3, 4, 3, 4 }, cohort.context.mrope_positions.?);
    try std.testing.expectEqual(&first.recurrent_state_cache.?, cohort.context.qwen35_linear_batch.?[0].?);
    try std.testing.expectEqual(&second.recurrent_state_cache.?, cohort.context.qwen35_linear_batch.?[1].?);
    cohort.context.qwen35_linear_batch.?[0].?.reset();
    try std.testing.expectEqual(@as(f32, 99), second.recurrent_state_cache.?.layers[0].recurrent[0]);
    const prefill_items = [_]MixedBatchDecodeItem{
        .{ .state = &first, .total_sequence_len = 9, .query_sequence_len = 3, .kv_sequence_len = 6, .kv_position_offset = 0, .attention_mode = .paged_prefill },
        .{ .state = &second, .total_sequence_len = 13, .query_sequence_len = 3, .kv_sequence_len = 10, .kv_position_offset = 0, .attention_mode = .paged_prefill },
    };
    var complete_positions = [_]u32{ 3, 4, 5, 7, 8, 9, 3, 3, 4, 5, 6, 7, 3, 5, 6, 8, 9, 10 };
    const expected_positions = complete_positions;
    var prefill = try buildOwnedMixedBatchDecodeContextWithMrope(allocator, &prefill_items, &complete_positions);
    defer prefill.deinit();
    complete_positions[0] = 999;
    try std.testing.expectEqualSlices(u32, &expected_positions, prefill.context.mrope_positions.?);
    try std.testing.expect(prefill.context.kv_batch.?[0].kv_cache.sequence_id != prefill.context.kv_batch.?[1].kv_cache.sequence_id);
    try std.testing.expectEqual(&first.recurrent_state_cache.?, prefill.context.qwen35_linear_batch.?[0].?);
    try std.testing.expectEqual(&second.recurrent_state_cache.?, prefill.context.qwen35_linear_batch.?[1].?);
    try std.testing.expectError(error.InvalidQwen3VlMropeShape, buildOwnedMixedBatchDecodeContextWithMrope(allocator, &prefill_items, complete_positions[0..17]));
    try std.testing.expectError(error.Qwen3VlMixedBatchMropeUnsupported, decode_batch.buildMixed(allocator, &prefill_items));
    const packed_items = [_]MixedBatchDecodeItem{
        .{ .state = &first, .total_sequence_len = 9, .query_sequence_len = 3, .kv_sequence_len = 6, .kv_position_offset = 0, .attention_mode = .paged_prefill },
        .{ .state = &second, .total_sequence_len = 12, .query_sequence_len = 1, .kv_sequence_len = 11, .kv_position_offset = 0, .attention_mode = .paged_decode },
    };
    const packed_lengths = [_]usize{ 3, 1 };
    var packed_positions = [_]u32{ 3, 4, 5, 9, 3, 3, 4, 8, 3, 5, 6, 7 };
    var packed_context = try buildOwnedMixedBatchDecodeContextLayout(allocator, &packed_items, &packed_positions, &packed_lengths);
    defer packed_context.deinit();
    packed_positions[0] = 999;
    try std.testing.expectEqual(@as(usize, 4), packed_context.context.query_sequence_len);
    try std.testing.expectEqualSlices(usize, &packed_lengths, packed_context.context.packed_query_lengths.?);
    try std.testing.expectEqual(@as(u32, 3), packed_context.context.mrope_positions.?[0]);
    try std.testing.expectEqual(@as(?usize, 3), packed_context.context.kv_batch.?[0].per_item_query_len);
    try std.testing.expectEqual(@as(?usize, 1), packed_context.context.kv_batch.?[1].per_item_query_len);
    try std.testing.expectError(error.InvalidPackedQueryShape, buildOwnedMixedBatchDecodeContextLayout(allocator, &packed_items, &packed_positions, &.{ 2, 2 }));
    try std.testing.expectError(error.InvalidQwen3VlMropeShape, buildOwnedMixedBatchDecodeContextLayout(allocator, &packed_items, packed_positions[0..11], &packed_lengths));
    var tail = try decode_batch.buildMixed(allocator, &.{
        .{ .state = &second, .total_sequence_len = 12, .query_sequence_len = 1, .kv_sequence_len = 11, .kv_position_offset = 0, .attention_mode = .paged_decode },
    });
    defer tail.deinit();
    try std.testing.expect(tail.context.kv_batch == null);
    try std.testing.expectEqual(&second.recurrent_state_cache.?, tail.context.recurrent_state_cache.?);
    try std.testing.expectEqualSlices(u32, &.{ 5, 5, 5 }, tail.context.mrope_positions.?);
    var peer = NativeDecodeState.initPaged(allocator, &manager, pool, null);
    defer peer.deinit();
    try peer.ensureRecurrentStateCache(cfg);
    try peer.notePrefill(6);
    peer.qwen3vl_mrope_position_delta = -1;
    var uniform = try decode_batch.buildUniform(allocator, &.{ &first, &peer }, 7, 1);
    defer uniform.deinit();
    try std.testing.expectEqualSlices(u32, &.{ 3, 5, 3, 5, 3, 5 }, uniform.context.mrope_positions.?);
    try std.testing.expectEqual(&peer.recurrent_state_cache.?, uniform.context.qwen35_linear_batch.?[1].?);
}

test "LightOnOCR3 dedicated executor publishes without request-side execution" {
    const Coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator;
    const StepItem = runtime.scheduler.native_generate.StepItem;
    const Lease = runtime.scheduler.native_generate.Lease;
    var coordinator = Coordinator.init(std.testing.allocator);
    defer coordinator.deinit();
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var wake: std.Io.Event = .unset;
    coordinator.registerExecutor(&wake, io);
    defer coordinator.unregisterExecutor();
    var lease = try coordinator.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .max_tokens = 1 });
    defer coordinator.release(lease);
    coordinator.beginDecode(&lease, 4);
    var ready: std.atomic.Value(bool) = .init(false);
    try coordinator.enqueueDecodeWork(lease, &ready, 5, 4, 0, .{});
    const Driver = struct {
        ready: *std.atomic.Value(bool),
        pub fn isReady(self: *const @This()) bool {
            return self.ready.load(.acquire);
        }
        pub fn stepBudget(_: *const @This()) runtime.scheduler.native_generate.StepBudget {
            unreachable;
        }
        pub fn execute(_: *@This(), _: *Coordinator, _: *Lease, _: []const StepItem) void {
            unreachable;
        }
    };
    const Worker = struct {
        fn run(scheduler: *Coordinator, result: *std.atomic.Value(bool)) void {
            var storage: [16]StepItem = undefined;
            var step = std.ArrayListUnmanaged(StepItem).empty;
            var claimed = scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step).?;
            scheduler.completeStep(&claimed, step.items);
            result.store(true, .release);
            scheduler.notifyWaiters();
        }
    };
    var driver = Driver{ .ready = &ready };
    const worker = try std.Thread.spawn(.{}, Worker.run, .{ &coordinator, &ready });
    defer worker.join();
    try runStepLoop(std.testing.failing_allocator, &coordinator, &lease, &ready, .decode, io, null, &driver);
    try std.testing.expect(ready.load(.acquire));
}

test "LightOnOCR3 dedicated executor cancels idle stack work without executing it" {
    const Coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator;
    var coordinator = Coordinator.init(std.testing.allocator);
    defer coordinator.deinit();
    var wake: std.Io.Event = .unset;
    coordinator.registerExecutor(&wake, std.testing.io);
    defer coordinator.unregisterExecutor();
    var lease = try coordinator.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .max_tokens = 1 });
    defer coordinator.release(lease);
    coordinator.beginDecode(&lease, 4);
    var work: u8 = 0;
    try coordinator.enqueueDecodeWork(lease, &work, 5, 4, 0, .{});
    const Driver = struct {
        pub fn isReady(_: *const @This()) bool {
            return false;
        }
        pub fn stepBudget(_: *const @This()) runtime.scheduler.native_generate.StepBudget {
            unreachable;
        }
        pub fn execute(_: *@This(), _: *Coordinator, _: *runtime.scheduler.native_generate.Lease, _: []const runtime.scheduler.native_generate.StepItem) void {
            unreachable;
        }
    };
    var driver: Driver = .{};
    try std.testing.expectError(error.Cancelled, runStepLoop(std.testing.failing_allocator, &coordinator, &lease, &work, .decode, std.testing.io, error.Cancelled, &driver));
    try std.testing.expectEqual(@as(usize, 0), coordinator.pending_decode.items.len);
    try std.testing.expect(coordinator.waiters == null);
}

test "LightOnOCR3 dedicated cancellation drains an unrelated claimed turn" {
    const Coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator;
    const StepItem = runtime.scheduler.native_generate.StepItem;
    const Lease = runtime.scheduler.native_generate.Lease;
    var coordinator = Coordinator.init(std.testing.allocator);
    defer coordinator.deinit();
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var wake: std.Io.Event = .unset;
    coordinator.registerExecutor(&wake, io);
    defer coordinator.unregisterExecutor();
    var owner = try coordinator.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .max_tokens = 1 });
    defer coordinator.release(owner);
    var cancelled = try coordinator.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .max_tokens = 1 });
    defer coordinator.release(cancelled);
    coordinator.beginDecode(&owner, 4);
    coordinator.beginDecode(&cancelled, 4);
    var owner_work: u8 = 0;
    var cancelled_work: u8 = 0;
    try coordinator.enqueueDecodeWork(owner, &owner_work, 5, 4, 0, .{});
    try coordinator.enqueueDecodeWork(cancelled, &cancelled_work, 5, 4, 0, .{});
    var storage: [16]StepItem = undefined;
    var step: std.ArrayListUnmanaged(StepItem) = .initBuffer(&storage);
    var budget = coordinator.defaultStepBudget();
    budget.max_items = 1;
    try std.testing.expect(try coordinator.claimStep(std.testing.failing_allocator, &owner, &owner_work, .decode, budget, &step));
    var draining: std.Io.Event = .unset;
    const Driver = struct {
        io: std.Io,
        draining: *std.Io.Event,
        checks: std.atomic.Value(usize) = .init(0),
        pub fn isReady(self: *const @This()) bool {
            // The second predicate check follows markDraining and the failed
            // idle-cancel attempt. Release the unrelated owner at that point.
            if (@constCast(&self.checks).fetchAdd(1, .monotonic) == 1) self.draining.set(self.io);
            return false;
        }
        pub fn stepBudget(_: *const @This()) runtime.scheduler.native_generate.StepBudget {
            unreachable;
        }
        pub fn execute(_: *@This(), _: *Coordinator, _: *Lease, _: []const StepItem) void {
            unreachable;
        }
    };
    const Worker = struct {
        fn run(scheduler: *Coordinator, lease: *Lease, claimed: []const StepItem, parked: *std.Io.Event, worker_io: std.Io) void {
            parked.waitUncancelable(worker_io);
            // The cancelled request has no ready result. Turn completion must
            // wake its drainer so it can remove its still-idle stack work.
            scheduler.completeStep(lease, claimed);
        }
    };
    var driver = Driver{ .io = io, .draining = &draining };
    const worker = try std.Thread.spawn(.{}, Worker.run, .{ &coordinator, &owner, step.items, &draining, io });
    defer worker.join();
    try std.testing.expectError(error.Cancelled, runStepLoop(std.testing.failing_allocator, &coordinator, &cancelled, &cancelled_work, .decode, io, error.Cancelled, &driver));
    try std.testing.expectEqual(@as(usize, 0), coordinator.pending_decode.items.len);
    try std.testing.expect(coordinator.waiters == null);
}

test "LightOnOCR3 executor tail preserves per-page tokens EOS length and KV geometry" {
    const Coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator;
    const StepItem = runtime.scheduler.native_generate.StepItem;
    var scheduler = Coordinator.init(std.testing.allocator);
    defer scheduler.deinit();
    scheduler.setPolicy(.{ .max_step_items = 4, .allow_mixed_sequence_lengths = true });
    var manager = runtime.kv.manager.KvManager.init(std.testing.allocator);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 2 });
    var a = NativeDecodeState.initPaged(std.testing.allocator, &manager, pool, null);
    defer a.deinit();
    var b = NativeDecodeState.initPaged(std.testing.allocator, &manager, pool, null);
    defer b.deinit();
    try a.notePrefill(5);
    try b.notePrefill(5);
    try a.appendGeneratedToken();
    try b.appendGeneratedToken();
    var lease_a = try scheduler.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .prompt_tokens = 5, .max_tokens = 8 });
    defer scheduler.release(lease_a);
    var lease_b = try scheduler.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .prompt_tokens = 5, .max_tokens = 4 });
    defer scheduler.release(lease_b);
    scheduler.beginDecode(&lease_a, 5);
    scheduler.beginDecode(&lease_b, 5);
    var tokens_a: [16]i64 = @splat(0);
    var tokens_b: [16]i64 = @splat(0);
    var len_a: usize = 6;
    var len_b: usize = 6;
    var sequence_a: NativeGenerationPipeline.PendingGreedySequence = .{
        .work = .{ .allocator = std.testing.allocator, .decode_state = &a, .token_id = 10, .seq_len = 6, .wants_greedy = true },
        .scheduler = &scheduler,
        .lease = &lease_a,
        .control = .{},
        .model_config = .{ .eos_token_id = 99 },
        .ignore_eos = false,
        .token_ids = &tokens_a,
        .seq_len = &len_a,
        .generated = 1,
        .max_tokens = 8,
    };
    var sequence_b: NativeGenerationPipeline.PendingGreedySequence = .{
        .work = .{ .allocator = std.testing.allocator, .decode_state = &b, .token_id = 20, .seq_len = 6, .wants_greedy = true },
        .scheduler = &scheduler,
        .lease = &lease_b,
        .control = .{},
        .model_config = .{ .eos_token_id = 99 },
        .ignore_eos = false,
        .token_ids = &tokens_b,
        .seq_len = &len_b,
        .generated = 1,
        .max_tokens = 4,
    };
    NativeGenerationPipeline.bindPendingSequence(&sequence_a.work, &sequence_a);
    NativeGenerationPipeline.bindPendingSequence(&sequence_b.work, &sequence_b);
    try scheduler.enqueueDecodeWork(lease_a, &sequence_a.work, 6, 6, 0, .{});
    try scheduler.enqueueDecodeWork(lease_b, &sequence_b.work, 6, 6, 0, .{});
    var storage: [16]StepItem = undefined;
    var step = std.ArrayListUnmanaged(StepItem).empty;
    for (0..3) |round| {
        var lease = scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step).?;
        try std.testing.expectEqual(@as(usize, if (round < 2) 2 else 1), step.items.len);
        var choices: [2]u32 = undefined;
        for (step.items, 0..) |item, row| {
            const is_a = item.work_ptr == @as(*anyopaque, @ptrCast(&sequence_a.work));
            choices[row] = if (is_a) (if (round == 0) 11 else 99) else @intCast(21 + round);
            try std.testing.expectEqual(@as(usize, 6 + round), item.total_sequence_len);
            try std.testing.expectEqual(@as(usize, 6 + round), item.kv_sequence_len);
        }
        NativeGenerationPipeline.completeClaimedStepBeforePublish(&scheduler, &lease, step.items, NativeGenerationPipeline.SuccessfulStepPublisher{ .vocab_size = 128, .logits = null, .greedy_tokens = choices[0..step.items.len], .max_query_seq_len = 1 });
        if (round == 0) {
            try std.testing.expect(!sequence_a.work.ready.load(.acquire));
            try std.testing.expect(!sequence_b.work.ready.load(.acquire));
        }
    }
    try std.testing.expect(sequence_a.work.ready.load(.acquire));
    try std.testing.expect(sequence_b.work.ready.load(.acquire));
    try std.testing.expectEqualStrings("stop", sequence_a.finish_reason);
    try std.testing.expectEqualStrings("length", sequence_b.finish_reason);
    try std.testing.expectEqual(@as(usize, 2), sequence_a.generated);
    try std.testing.expectEqual(@as(usize, 4), sequence_b.generated);
    try std.testing.expectEqual(@as(usize, 7), a.total_tokens);
    try std.testing.expectEqual(@as(usize, 9), b.total_tokens);
    try std.testing.expectEqualSlices(i64, &.{11}, tokens_a[6..len_a]);
    try std.testing.expectEqualSlices(i64, &.{ 21, 22, 23 }, tokens_b[6..len_b]);
    try std.testing.expect(scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step) == null);
}

test "LightOnOCR3 executor tail cancellation drains a claimed token or removes its idle continuation" {
    const Coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator;
    const StepItem = runtime.scheduler.native_generate.StepItem;
    const Cancel = struct {
        fn check(raw: ?*anyopaque) !void {
            const flag: *bool = @ptrCast(@alignCast(raw.?));
            if (flag.*) return error.Cancelled;
        }
    };
    for ([_]bool{ false, true }) |cancel_inflight| {
        var scheduler = Coordinator.init(std.testing.allocator);
        defer scheduler.deinit();
        var manager = runtime.kv.manager.KvManager.init(std.testing.allocator);
        defer manager.deinit();
        const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 2 });
        var state = NativeDecodeState.initPaged(std.testing.allocator, &manager, pool, null);
        defer state.deinit();
        try state.notePrefill(5);
        var lease = try scheduler.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .prompt_tokens = 4, .max_tokens = 8 });
        defer scheduler.release(lease);
        scheduler.beginDecode(&lease, 4);
        var cancelled = false;
        var tokens: [16]i64 = @splat(0);
        var len: usize = 5;
        var sequence: NativeGenerationPipeline.PendingGreedySequence = .{
            .work = .{ .allocator = std.testing.allocator, .decode_state = &state, .token_id = 10, .seq_len = 5, .wants_greedy = true },
            .scheduler = &scheduler,
            .lease = &lease,
            .control = .{ .ptr = &cancelled, .check_fn = Cancel.check },
            .model_config = .{},
            .ignore_eos = false,
            .token_ids = &tokens,
            .seq_len = &len,
            .generated = 1,
            .max_tokens = 8,
        };
        NativeGenerationPipeline.bindPendingSequence(&sequence.work, &sequence);
        try scheduler.enqueueDecodeWork(lease, &sequence.work, 5, 5, 0, .{});
        var storage: [16]StepItem = undefined;
        var step = std.ArrayListUnmanaged(StepItem).empty;
        var turn = scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step).?;
        if (cancel_inflight) {
            cancelled = true;
            try std.testing.expect(!scheduler.cancelPendingWorkIfIdle(&sequence.work, .decode));
        }
        NativeGenerationPipeline.completeClaimedStepBeforePublish(&scheduler, &turn, step.items, NativeGenerationPipeline.SuccessfulStepPublisher{ .vocab_size = 128, .logits = null, .greedy_tokens = &.{11}, .max_query_seq_len = 1 });
        if (cancel_inflight) {
            try std.testing.expect(sequence.work.ready.load(.acquire));
            try std.testing.expectEqual(error.Cancelled, sequence.work.failure.?);
            try std.testing.expectEqual(@as(usize, 5), state.total_tokens);
        } else {
            try std.testing.expect(!sequence.work.ready.load(.acquire));
            try std.testing.expectEqual(@as(usize, 6), state.total_tokens);
            try std.testing.expect(scheduler.cancelPendingWorkIfIdle(&sequence.work, .decode));
        }
        try std.testing.expect(scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step) == null);
    }
}

test "LightOnOCR3 compact KV storage and admission retain every attention layer and recurrent history" {
    for ([_]runtime.kv.pool.BackendKind{ .metal, .cuda }) |backend| {
        const dtype: runtime.kv.pool.KvDType = if (backend == .cuda) .f32 else .f16;
        for ([_][]const u8{
            @embedFile("../models/testdata/lightonocr3/config.json"),
            @embedFile("../models/testdata/lightonocr3/config-4b.json"),
        }) |json| {
            var cfg = try gpt_mod.parseConfig(std.testing.allocator, json);
            const original_count = cfg.num_hidden_layers;
            const original_recurrent = cfg.qwen35_linear_num_value_heads;
            const original = decoder_storage.poolPlan(backend, dtype, &cfg, .{});
            const original_estimate = try runtime.tier.memory.estimateGptGeneration(backend, dtype, cfg, 662, 256, 662);
            try std.testing.expectEqual(@as(?usize, 3), cfg.compactQwen35KvStorageLayerIndex(3));
            cfg.compact_qwen35_kv = true;
            const compact = decoder_storage.poolPlan(backend, dtype, &cfg, .{});
            const compact_estimate = try runtime.tier.memory.estimateGptGeneration(backend, dtype, cfg, 662, 256, 662);
            try std.testing.expectEqual(original_count / 4, compact.num_layers_packed);
            try std.testing.expectEqual(original_estimate.kv_bytes, compact_estimate.kv_bytes * 4);
            try std.testing.expectEqual(original_estimate.scratch_bytes, compact_estimate.scratch_bytes);
            try std.testing.expectEqual(original.page_size_tokens, compact.page_size_tokens);
            try std.testing.expectEqual(original.num_kv_heads, compact.num_kv_heads);
            try std.testing.expectEqual(original.head_dim, compact.head_dim);
            try std.testing.expectEqual(original_count, cfg.num_hidden_layers);
            try std.testing.expectEqual(original_recurrent, cfg.qwen35_linear_num_value_heads);
            var original_storage = try runtime.kv.storage.initHost(std.testing.allocator, original);
            defer original_storage.deinit(std.testing.allocator);
            var compact_storage = try runtime.kv.storage.initHost(std.testing.allocator, compact);
            defer compact_storage.deinit(std.testing.allocator);
            try std.testing.expectEqual(original_storage.bytesPerBlock(), compact_storage.bytesPerBlock() * 4);
            for (0..original_count) |layer| {
                if ((layer + 1) % 4 == 0) {
                    try std.testing.expectEqual(@as(?usize, layer / 4), cfg.compactQwen35KvStorageLayerIndex(layer));
                } else {
                    try std.testing.expect(cfg.layerUsesQwen35LinearAttention(layer));
                    try std.testing.expect(cfg.compactQwen35KvStorageLayerIndex(layer) == null);
                }
            }
            try std.testing.expect(cfg.compactQwen35KvStorageLayerIndex(original_count) == null);
            cfg.family = .llama;
            try std.testing.expect(!cfg.usesCompactQwen35Kv());
            try std.testing.expectEqual(@as(usize, original_count), cfg.kvStorageLayerCount());
        }
    }
}

test "LightOnOCR3 phase priority releases its waiter on cancellation and permits cleanup" {
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var mutex: std.atomic.Mutex = .unlocked;
    var waiters: std.atomic.Value(usize) = .init(0);
    var wake: std.Io.Event = .unset;
    var pipeline: NativeGenerationPipeline = undefined;
    pipeline.cb = .{ .ptr = &mutex, .vtable = undefined }; // Lock-only fixture: no compute ops.
    pipeline.execution_lock = &mutex;
    pipeline.execution_gate = null;
    pipeline.execution_pause = null;
    pipeline.execution_phase_wake = &wake;
    pipeline.execution_phase_wake_io = std.testing.io;
    pipeline.io = std.testing.io;
    pipeline.execution_phase_waiters = &waiters;
    pipeline.execution_contention_wait_ns = 100 * std.time.ns_per_us;
    pipeline.execution_control = .{ .check_fn = Cancel.check };
    for ([_]bool{ false, true }) |busy| {
        wake.reset();
        if (busy) try std.testing.expect(mutex.tryLock());
        try std.testing.expectError(error.Cancelled, pipeline.lockExecution(&mutex));
        try std.testing.expectEqual(@as(usize, 0), waiters.load(.acquire));
        try std.testing.expect(wake.isSet());
        if (busy) mutex.unlock();
        try std.testing.expect(mutex.tryLock());
        mutex.unlock();
    }
    // A cancelled page still has to retire backend state. This acquisition
    // ignores its cancelled control and clears the priority borrow on success.
    wake.reset();
    var cleanup_scope = pipeline.lockExecutionForCleanup(&mutex);
    try std.testing.expect(wake.isSet());
    try std.testing.expectEqual(@as(usize, 0), waiters.load(.acquire));
    try std.testing.expect(!mutex.tryLock());
    cleanup_scope.deinit();
}

test "LightOnOCR3 event execution gate removes cancelled waiters and drains cleanup" {
    const Cancel = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls >= 3) return error.Cancelled;
        }
    };
    var mutex: std.atomic.Mutex = .unlocked;
    var gate: execution_control_mod.ExecutionLane = .{};
    var waiters: std.atomic.Value(usize) = .init(0);
    var cancel = Cancel{};
    var pipeline: NativeGenerationPipeline = undefined;
    pipeline.cb = .{ .ptr = &mutex, .vtable = undefined }; // Lock-only fixture: no compute ops.
    pipeline.io = std.testing.io;
    pipeline.execution_lock = &mutex;
    pipeline.execution_gate = &gate;
    pipeline.execution_pause = null;
    pipeline.execution_phase_wake = null;
    pipeline.execution_phase_wake_io = null;
    pipeline.execution_phase_waiters = &waiters;
    pipeline.execution_contention_wait_ns = std.time.ns_per_ms;
    pipeline.execution_control = .{ .io = std.testing.io, .ptr = &cancel, .check_fn = Cancel.check };
    const held = try gate.acquire(.{});
    try std.testing.expect(mutex.tryLock());
    // The first two checks enqueue and park; the third cancels the event wait.
    try std.testing.expectError(error.Cancelled, pipeline.lockExecution(&mutex));
    try std.testing.expect(gate.event_waits > 0 and gate.head == null and gate.tail == null);
    try std.testing.expect(gate.owned and !mutex.tryLock());
    try std.testing.expectEqual(@as(usize, 0), waiters.load(.acquire));
    mutex.unlock();
    held.release();
    // Cancellation after queue admission still releases both ownership levels.
    cancel.calls = 0;
    try std.testing.expectError(error.Cancelled, pipeline.lockExecution(&mutex));
    try std.testing.expect(!gate.owned and mutex.tryLock());
    mutex.unlock();
    // Cleanup cannot abandon borrowed GPU state when the page is cancelled.
    var cleanup_scope = pipeline.lockExecutionForCleanup(&mutex);
    try std.testing.expect(gate.owned and !mutex.tryLock());
    cleanup_scope.deinit();
    try std.testing.expect(!gate.owned and gate.head == null);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
}

test "LightOnOCR3 batched prefill CPU scratch is admitted before allocations and released on failure" {
    const memory = runtime.tier.memory;
    const bytes = try NativeGenerationPipeline.preparedQwenPrefillHostScratch(2, 662, 248320);
    try std.testing.expect(bytes >= 2 * 2 * 248320 * @sizeOf(f32) + 3 * 2 * 662 * @sizeOf(u32));
    try std.testing.expectError(error.InvalidBatchDecodeState, NativeGenerationPipeline.preparedQwenPrefillHostScratch(9, 662, 248320));
    const wide_bytes = try NativeGenerationPipeline.preparedQwenPrefillHostScratch(8, 662, 248320);
    try std.testing.expectEqual(4 * (bytes - 32 * 1024) + 32 * 1024, wide_bytes);
    try std.testing.expectError(error.InvalidBatchDecodeState, NativeGenerationPipeline.forwardPreparedQwenPrefillBatch(&.{}));
    var too_many: [NativeGenerationPipeline.max_prepared_qwen_prefill_items + 1]NativeGenerationPipeline.PreparedQwenPrefillItem = undefined;
    try std.testing.expectError(error.InvalidBatchDecodeState, NativeGenerationPipeline.forwardPreparedQwenPrefillBatch(&too_many));
    try std.testing.expectError(error.ResourceLimitExceeded, NativeGenerationPipeline.preparedQwenPrefillHostScratch(4, std.math.maxInt(usize), 248320));
    try std.testing.expectError(error.ResourceLimitExceeded, NativeGenerationPipeline.preparedQwenPrefillHostScratch(4, 662, std.math.maxInt(usize)));
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var session = backends.Session{
        .ptr = undefined,
        .vtable = undefined,
        .run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .host_limit_bytes = bytes - 1 }, .static_workspace_bytes = 0, .check_live_memory = false },
    };
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitHostPreprocess(bytes));
    try std.testing.expectEqualDeep(memory.AdmissionAmounts{}, controller.snapshot());
    session.run_admission.?.limits.host_limit_bytes = bytes;
    {
        var permit = try session.admitHostPreprocess(bytes);
        defer permit.deinit();
        try std.testing.expectEqual(bytes, controller.snapshot().host_scratch_bytes);
        // A failed group output allocation must unwind its host reservation.
        try std.testing.expectError(error.OutOfMemory, std.testing.failing_allocator.alloc(f32, 2 * 248320));
    }
    try std.testing.expectEqualDeep(memory.AdmissionAmounts{}, controller.snapshot());
}

test "LightOnOCR3 prefill group size respects the complete packed input row budget" {
    const P = NativeGenerationPipeline;
    try std.testing.expectEqual(@as(usize, 8), try P.preparedQwenPrefillBatchLimit(8, 432));
    try std.testing.expectEqual(@as(usize, 7), try P.preparedQwenPrefillBatchLimit(8, 554));
    try std.testing.expectEqual(@as(usize, 6), try P.preparedQwenPrefillBatchLimit(8, 662));
    try std.testing.expectEqual(@as(usize, 4), try P.preparedQwenPrefillBatchLimit(8, 1024));
    try std.testing.expectEqual(@as(usize, 1), try P.preparedQwenPrefillBatchLimit(8, 4097));
    try std.testing.expectEqual(@as(usize, 2), try P.preparedQwenPrefillBatchLimit(2, 432));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillBatchLimit(0, 432));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillBatchLimit(9, 432));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillBatchLimit(8, 0));
    for ([_]usize{ 1, 432, 554, 662, 1024, 2048, 4096 }) |seq| {
        const limit = try P.preparedQwenPrefillBatchLimit(8, seq);
        try std.testing.expect(limit * seq <= P.max_prepared_qwen_prefill_rows);
    }
}

test "LightOnOCR3 GPU token burst publishes widths two through eight with EOS length cancellation and KV accounting" {
    const Coordinator = runtime.scheduler.native_generate.NativeGenerateCoordinator;
    const StepItem = runtime.scheduler.native_generate.StepItem;
    const Cancel = struct {
        calls: usize = 0,
        limit: usize,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls >= self.limit) return error.Cancelled;
        }
    };
    // First EOS, second EOS, exact length, continuing pair, cancellation before
    // either output, and cancellation between outputs all retain one borrow.
    for (2..NativeGenerationPipeline.max_gpu_token_burst_width + 1) |width| {
        for (0..8) |scenario| {
            var scheduler = Coordinator.init(std.testing.allocator);
            defer scheduler.deinit();
            var manager = runtime.kv.manager.KvManager.init(std.testing.allocator);
            defer manager.deinit();
            const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 2 });
            var state = NativeDecodeState.initPaged(std.testing.allocator, &manager, pool, null);
            defer state.deinit();
            try state.notePrefill(5);
            try state.appendGeneratedToken();
            var lease = try scheduler.acquire(.{ .requested_units = 1, .prompt_bytes = 1, .prompt_tokens = 5, .max_tokens = 16 });
            defer scheduler.release(lease);
            scheduler.beginDecode(&lease, 5);
            var tokens: [16]i64 = @splat(-1);
            var len: usize = 6;
            var cancel = Cancel{ .limit = if (scenario == 4) 1 else if (scenario == 5) 2 else if (scenario == 7) width else 100 };
            var sequence: NativeGenerationPipeline.PendingGreedySequence = .{
                .work = .{ .allocator = std.testing.allocator, .decode_state = &state, .token_id = 10, .seq_len = 6, .wants_greedy = true },
                .scheduler = &scheduler,
                .lease = &lease,
                .control = .{ .ptr = &cancel, .check_fn = Cancel.check },
                .model_config = .{ .eos_token_id = 99 },
                .ignore_eos = false,
                .token_ids = &tokens,
                .seq_len = &len,
                .generated = 1,
                .max_tokens = if (scenario == 2) 1 + width else 16,
            };
            NativeGenerationPipeline.bindPendingSequence(&sequence.work, &sequence);
            try scheduler.enqueueDecodeWork(lease, &sequence.work, 6, 6, 0, .{});
            var storage: [16]StepItem = undefined;
            var step = std.ArrayListUnmanaged(StepItem).empty;
            var turn = scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step).?;
            try std.testing.expect(!scheduler.cancelPendingWorkIfIdle(&sequence.work, .decode));
            // Reserve every sampled output consumed by a subsequent GPU step.
            for (1..width) |_| try state.appendGeneratedToken();
            const first: u32 = if (scenario == 0) 99 else 11;
            var second: [NativeGenerationPipeline.max_gpu_token_burst_width - 1]u32 = undefined;
            for (&second, 0..) |*token, i| token.* = @intCast(12 + i);
            if (scenario == 1) second[width - 2] = 99;
            if (scenario == 6) second[width / 2 - 1] = 99;
            NativeGenerationPipeline.completeClaimedStepBeforePublish(&scheduler, &turn, step.items, NativeGenerationPipeline.SuccessfulStepPublisher{
                .vocab_size = 128,
                .logits = null,
                .greedy_tokens = &.{first},
                .second_greedy_tokens = second[0 .. width - 1],
                .max_query_seq_len = 1,
            });
            const accepted: usize = if (scenario == 0 or scenario == 4) 0 else if (scenario == 1 or scenario == 7) width - 1 else if (scenario == 5) 1 else if (scenario == 6) width / 2 else width;
            try std.testing.expectEqual(@as(usize, 6) + accepted, len);
            try std.testing.expectEqual(@as(usize, 1) + accepted, sequence.generated);
            try std.testing.expectEqual(@as(usize, 6 + accepted), state.total_tokens);
            try std.testing.expectEqual(state.total_tokens, manager.tokenCount(state.sequence_id.?).?);
            for (0..accepted) |i| try std.testing.expectEqual(@as(i64, @intCast(11 + i)), tokens[6 + i]);
            try std.testing.expectEqual(@as(i64, -1), tokens[len]);
            if (scenario == 3) {
                try std.testing.expect(!sequence.work.ready.load(.acquire));
                // Exactly one continuation, with both outputs reflected in geometry.
                var next = scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step).?;
                try std.testing.expectEqual(@as(usize, 1), step.items.len);
                try std.testing.expectEqual(@as(usize, 6 + width), step.items[0].total_sequence_len);
                try std.testing.expectEqual(@as(usize, 6 + width), step.items[0].kv_sequence_len);
                scheduler.completeStep(&next, step.items);
            } else {
                try std.testing.expect(sequence.work.ready.load(.acquire));
                if (scenario == 4 or scenario == 5 or scenario == 7) try std.testing.expectEqual(error.Cancelled, sequence.work.failure.?);
                if (scenario < 2 or scenario == 6) try std.testing.expectEqualStrings("stop", sequence.finish_reason);
                if (scenario == 2) try std.testing.expectEqualStrings("length", sequence.finish_reason);
            }
            try std.testing.expect(scheduler.claimNextStep(scheduler.defaultStepBudget(), &storage, &step) == null);
        }
    }
}

test "LightOnOCR3 packed last logits publish independent rows for unequal query lengths" {
    const a = std.testing.allocator;
    var state = NativeDecodeState.initContiguous(a);
    defer state.deinit();
    var decode = NativeGenerationPipeline.PendingDecodeBatchWork{ .allocator = a, .decode_state = &state, .token_id = 1, .seq_len = 701 };
    defer if (decode.logits) |row| a.free(row);
    var prefill = NativeGenerationPipeline.PendingPrefillBatchWork{ .allocator = a, .decode_state = &state, .token_ids = &.{}, .seq_len = 554, .query_seq_len = 554, .wants_last_logits = true };
    defer if (prefill.logits) |row| a.free(row);
    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = &decode, .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 701, .kv_sequence_len = 701, .kv_position_offset = 0 },
        .{ .work_ptr = &prefill, .phase = .prefill, .query_sequence_len = 554, .total_sequence_len = 554, .kv_sequence_len = 0, .kv_position_offset = 0 },
    };
    var logits = [_]f32{ 1, 2, 3, 4, 5, 6 };
    NativeGenerationPipeline.dispatchStepLogitsLayout(3, &items, &logits, 555, true, .{});
    logits[0] = 99;
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3 }, decode.logits.?);
    try std.testing.expectEqualSlices(f32, &.{ 4, 5, 6 }, prefill.logits.?);
    try std.testing.expect(decode.ready.load(.acquire) and prefill.ready.load(.acquire));
    a.free(decode.logits.?);
    a.free(prefill.logits.?);
    decode.logits = null;
    prefill.logits = null;
    decode.ready.store(false, .release);
    prefill.ready.store(false, .release);

    var short_row = [_]f32{ 7, 8, 9 };
    NativeGenerationPipeline.dispatchStepLogitsLayout(3, &items, &short_row, 555, true, .{});
    try std.testing.expectEqualSlices(f32, &.{ 7, 8, 9 }, decode.logits.?);
    try std.testing.expectEqual(error.InvalidBatchDecodeState, prefill.failure.?);
    try std.testing.expect(prefill.logits == null and prefill.ready.load(.acquire));
}

test "LightOnOCR3 packed greedy publication keeps only independent prefix logits in either order" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |reverse| {
        var state = NativeDecodeState.initContiguous(a);
        defer state.deinit();
        var decode = NativeGenerationPipeline.PendingDecodeBatchWork{ .allocator = a, .decode_state = &state, .token_id = 1, .seq_len = 701, .wants_greedy = true };
        var prefill = NativeGenerationPipeline.PendingPrefillBatchWork{ .allocator = a, .decode_state = &state, .token_ids = &.{}, .seq_len = 554, .query_seq_len = 554, .wants_last_logits = true };
        defer if (prefill.logits) |row| a.free(row);
        const d: runtime.scheduler.native_generate.StepItem = .{ .work_ptr = &decode, .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 701, .kv_sequence_len = 701, .kv_position_offset = 0 };
        const p: runtime.scheduler.native_generate.StepItem = .{ .work_ptr = &prefill, .phase = .prefill, .query_sequence_len = 554, .total_sequence_len = 554, .kv_sequence_len = 0, .kv_position_offset = 0 };
        const items = if (reverse) [_]runtime.scheduler.native_generate.StepItem{ p, d } else [_]runtime.scheduler.native_generate.StepItem{ d, p };
        var logits = [_]f32{ 4, 5, 6 };
        NativeGenerationPipeline.dispatchPackedGreedyResults(3, &items, &logits, if (reverse) &.{ 99, 2 } else &.{ 2, 99 });
        logits[0] = 100;
        try std.testing.expectEqual(@as(?u32, 2), decode.greedy_token);
        try std.testing.expect(decode.logits == null);
        try std.testing.expectEqualSlices(f32, &.{ 4, 5, 6 }, prefill.logits.?);
        try std.testing.expect(decode.ready.load(.acquire) and prefill.ready.load(.acquire));
    }
}

test "LightOnOCR3 prepared chunks preserve visual axes independent KV histories and reject replay" {
    const P = NativeGenerationPipeline;
    const a = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 2 });
    var state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    var peer = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer peer.deinit();
    try peer.notePrefill(5);
    var marker: u8 = 0;
    var ids: [7]i64 = @splat(1);
    var causal: [7]u32 = undefined;
    var axes: [21]u32 = undefined;
    var visual: [7]bool = @splat(true);
    for (&causal, 0..) |*value, i| value.* = @intCast(i);
    for (0..3) |axis| {
        for (0..7) |i| axes[axis * 7 + i] = @intCast(axis * 1000 + i);
    }
    // Metadata validation never dereferences this opaque embedding handle.
    var prompt = qwen3vl_projector.PreparedPrompt{ .allocator = a, .token_ids = &ids, .input_embeddings = @ptrCast(&marker), .plan = .{ .allocator = a, .mrope_positions = &axes, .causal_positions = &causal, .visual_token_mask = &visual, .visual_spans = &.{}, .mrope_position_delta = 0 }, .deepstack_embeddings = &.{}, .deepstack_layer_count = 0 };
    var previous: usize = 0;
    for ([_]usize{ 3, 6, 7 }) |end| {
        const query = end - previous;
        var work = P.PendingPrefillBatchWork{ .allocator = a, .decode_state = &state, .token_ids = &.{}, .seq_len = end, .query_seq_len = query, .wants_last_logits = end == 7, .prepared_prefix = P.preparedPrefix(&prompt) };
        var item = runtime.scheduler.native_generate.StepItem{ .work_ptr = &work, .phase = .prefill, .query_sequence_len = query, .total_sequence_len = end, .kv_sequence_len = previous, .kv_position_offset = 0 };
        const start = try P.preparedQwenPrefillStart(&work, item);
        try std.testing.expectEqual(previous, start);
        // Both a preceding and a following peer occupy the packed destination.
        const total = query + 2;
        var output: [15]u32 = @splat(0xfeedbeef);
        P.copyPreparedQwenChunkPositions(&work, start, output[0 .. 3 * total], total, 1);
        for (0..3) |axis| {
            try std.testing.expectEqual(@as(u32, 0xfeedbeef), output[axis * total]);
            try std.testing.expectEqual(@as(u32, 0xfeedbeef), output[axis * total + query + 1]);
            try std.testing.expectEqualSlices(u32, axes[axis * 7 + previous ..][0..query], output[axis * total + 1 ..][0..query]);
        }
        item.total_sequence_len += 1;
        try std.testing.expectError(error.InvalidPreparedPrompt, P.preparedQwenPrefillStart(&work, item));
        item.total_sequence_len -= 1;
        var mixed = MixedBatchDecodeItem{ .state = &state, .total_sequence_len = end, .query_sequence_len = query, .kv_sequence_len = previous, .kv_position_offset = 0, .attention_mode = .paged_prefill };
        const reserved = try P.reserveAndRefreshScheduledPrefill(&mixed, end);
        try std.testing.expectEqual(query, reserved);
        try std.testing.expectEqual(end, state.total_tokens);
        try std.testing.expectEqual(end, mixed.kv_sequence_len);
        try std.testing.expectEqual(@as(usize, 5), peer.total_tokens);
        try std.testing.expectError(error.InvalidPreparedPrompt, P.preparedQwenPrefillStart(&work, item));
        if (end == 6) {
            // A failed continuation releases only its new suffix reservation.
            P.rollbackPrefillReservations(&.{item}, &.{reserved}, 1);
            try std.testing.expectEqual(previous, state.total_tokens);
            try std.testing.expectEqual(previous, state.kvView().?.token_count);
            try std.testing.expectEqual(@as(usize, 5), peer.kvView().?.token_count);
            _ = try P.preparedQwenPrefillStart(&work, item);
            _ = try P.reserveAndRefreshScheduledPrefill(&mixed, end);
        }
        previous = end;
    }
}

test "LightOnOCR3 prepared chunk cancellation stops before another prefix reservation" {
    const Stop = struct {
        calls: usize = 0,
        fn check(raw: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return self.calls < 2;
        }
    };
    var stop = Stop{};
    const pipeline = NativeGenerationPipeline{ .allocator = std.testing.allocator, .cb = undefined, .gpt_config = .{}, .tokenizer = undefined, .continue_ctx = &stop, .continue_fn = Stop.check };
    try pipeline.checkPreparedQwenContinuation();
    try std.testing.expectError(error.Cancelled, pipeline.checkPreparedQwenContinuation());
    try std.testing.expectEqual(@as(usize, 2), stop.calls);
}

test "LightOnOCR3 bounded chunk workspace rejects direct fallback before cache mutation" {
    const a = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 2 });
    var state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    var ids = [_]i64{1};
    var axes = [_]u32{ 0, 0, 0 };
    var causal = [_]u32{0};
    var visual = [_]bool{true};
    var prompt = qwen3vl_projector.PreparedPrompt{ .allocator = a, .token_ids = &ids, .input_embeddings = null, .plan = .{ .allocator = a, .mrope_positions = &axes, .causal_positions = &causal, .visual_token_mask = &visual, .visual_spans = &.{}, .mrope_position_delta = 0 }, .deepstack_embeddings = &.{}, .deepstack_layer_count = 0 };
    var pipeline = NativeGenerationPipeline{ .allocator = a, .cb = undefined, .gpt_config = .{}, .tokenizer = undefined, .prepared_qwen_prefill_chunk_rows = 128 };
    try std.testing.expectError(error.InvalidPreparedPrompt, pipeline.executePreparedQwen3VlPrefill(&prompt, 1, &state, .{}, false));
    try std.testing.expectEqual(@as(usize, 0), state.total_tokens);
    prompt.deepstack_layer_count = 1;
    try std.testing.expectError(error.InvalidPreparedPrompt, pipeline.executePreparedQwen3VlPrefill(&prompt, 1, &state, .{}, false));
    try std.testing.expectEqual(@as(usize, 0), state.total_tokens);
}

test "LightOnOCR3 CUDA wide prefill preserves legacy bounds and caps complete groups at 8192 rows" {
    const P = NativeGenerationPipeline;
    const wide_scratch = try P.preparedQwenPrefillHostScratchCapacity(16, 432, 248320);
    const legacy_scratch = try P.preparedQwenPrefillHostScratch(8, 432, 248320);
    try std.testing.expectEqual(2 * (legacy_scratch - 32 * 1024) + 32 * 1024, wide_scratch);
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillHostScratch(16, 432, 248320));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillHostScratchForBackend(.metal, 16, 432, 248320));
    for ([_]usize{ 432, 554, 662, 1024, 4096, 8192, 8193 }) |seq| {
        const limit = try P.preparedQwenPrefillGeometryLimit(16, seq, true);
        try std.testing.expectEqual(@min(@as(usize, 16), @max(@as(usize, 1), 8192 / seq)), limit);
        if (limit > 1) try std.testing.expect(limit * seq <= 8192);
    }
    try std.testing.expectEqual(@as(usize, 16), try P.preparedQwenPrefillGeometryLimit(16, 432, true));
    try std.testing.expectEqual(@as(usize, 12), try P.preparedQwenPrefillGeometryLimit(16, 662, true));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillGeometryLimit(17, 432, true));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillGeometryLimit(16, 432, false));
    try std.testing.expectEqual(@as(usize, 6), try P.preparedQwenPrefillGeometryLimit(8, 662, false));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillBatchLimitForBackend(.metal, 16, 432));
    try std.testing.expectError(error.InvalidBatchDecodeState, P.preparedQwenPrefillBatchLimitForBackend(.native, 16, 432));
}

test "LightOnOCR3 packed 128 page decode publication accepts empty prefix logits and preserves independent IDs" {
    const a = std.testing.allocator;
    const P = NativeGenerationPipeline;
    var states: [128]NativeDecodeState = undefined;
    for (&states) |*state| state.* = NativeDecodeState.initContiguous(a);
    defer for (&states) |*state| state.deinit();
    var work: [128]P.PendingDecodeBatchWork = undefined;
    var items: [128]runtime.scheduler.native_generate.StepItem = undefined;
    var tokens: [128]u32 = undefined;
    for (&states, &work, &items, &tokens, 0..) |*state, *pending, *item, *token, index| {
        pending.* = .{ .allocator = a, .decode_state = state, .token_id = 1, .seq_len = 701 + index, .wants_greedy = true };
        item.* = .{ .work_ptr = pending, .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 701 + index, .kv_sequence_len = 701 + index, .kv_position_offset = 0 };
        token.* = @intCast(index % 257);
    }
    const empty = try a.alloc(f32, 0);
    defer a.free(empty);
    P.dispatchPackedGreedyResults(257, &items, empty, &tokens);
    for (&work, tokens) |*pending, token| {
        try std.testing.expect(pending.ready.load(.acquire));
        try std.testing.expectEqual(@as(?u32, token), pending.greedy_token);
        try std.testing.expect(pending.logits == null and pending.failure == null);
    }
}

test "LightOnOCR3 CUDA packed prefix capacity preserves legacy limits and total row budget" {
    try std.testing.expectEqual(@as(usize, 16), NativeGenerationPipeline.packedQwenPrefillItemLimit(.cuda, true));
    try std.testing.expectEqual(@as(usize, 8), NativeGenerationPipeline.packedQwenPrefillItemLimit(.cuda, false));
    try std.testing.expectEqual(@as(usize, 8), NativeGenerationPipeline.packedQwenPrefillItemLimit(.metal, true));
    try std.testing.expectEqual(@as(usize, 8), NativeGenerationPipeline.packedQwenPrefillItemLimit(.native, true));
    try std.testing.expectEqual(@as(usize, 4096), NativeGenerationPipeline.max_prepared_qwen_prefill_rows);
}

test "LightOnOCR3 CUDA wide graph contexts own explicit unequal page positions through tail execution" {
    const a = std.testing.allocator;
    const config = runtime.kv.pool.KvPoolConfig{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 2,
    };
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(config);
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(a, config);
    defer storage.deinit();
    var states: [128]NativeDecodeState = undefined;
    var initialized: usize = 0;
    defer for (states[0..initialized]) |*state| state.deinit();
    var items: [128]MixedBatchDecodeItem = undefined;
    const lengths: [128]usize = @splat(1);
    for (&states, &items, 0..) |*state, *item, i| {
        state.* = NativeDecodeState.initPaged(a, &manager, pool, null);
        state.kv_storage = &storage;
        initialized += 1;
        const tokens = 4 + i % 3;
        try state.notePrefill(tokens);
        state.qwen3vl_mrope_position_delta = @as(i64, @intCast(100 + i));
        item.* = .{ .state = state, .total_sequence_len = tokens, .query_sequence_len = 1, .kv_sequence_len = tokens, .kv_position_offset = 0, .attention_mode = .paged_decode };
    }
    try std.testing.expectError(error.InvalidPackedQueryShape, buildOwnedMixedBatchDecodeContextLayout(a, &items, null, &lengths));
    for ([_]usize{ 66, 128 }) |rows| {
        var workspace: decode_batch.PackedDecodeWorkspace = .{};
        const context = try workspace.build(items[0..rows]);
        try std.testing.expectEqual(rows, context.query_sequence_len);
        try std.testing.expectEqual(rows, context.kv_batch.?.len);
        try std.testing.expectEqualSlices(usize, lengths[0..rows], context.packed_query_lengths.?);
        for (0..3) |axis| for (0..rows) |i| {
            try std.testing.expectEqual(@as(u32, @intCast(4 + i % 3 - 1 + 100 + i)), context.mrope_positions.?[axis * rows + i]);
        };
        @memset(&states[0].qwen3vl_decode_positions, 99999);
        try std.testing.expectEqual(@as(u32, 103), context.mrope_positions.?[0]);
    }
}

test "LightOnOCR3 prepared prefill greedy eligibility preserves sampled constrained and raw output requests" {
    const model = try gpt_mod.parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config.json"));
    try std.testing.expect(!shouldUsePreparedQwenPrefillGreedyToken(.native, model, .{}, true, false, true));
    var softcap = model;
    softcap.final_logit_softcapping = 10;
    for ([_]ops.BackendKind{ .metal, .cuda }) |backend| {
        try std.testing.expect(shouldUsePreparedQwenPrefillGreedyToken(backend, model, .{}, true, false, true));
        for ([_]GenerationConfig{ .{ .temperature = 0.2 }, .{ .grammar = "json" }, .{ .repetition_penalty = 1.1 }, .{ .presence_penalty = 1 }, .{ .kv_cache_mode = .select_v1 }, .{ .cache_compaction_ratio = 0.5 } }) |config| try std.testing.expect(!shouldUsePreparedQwenPrefillGreedyToken(backend, model, config, true, false, true));
        try std.testing.expect(!shouldUsePreparedQwenPrefillGreedyToken(backend, model, .{}, false, false, true));
        try std.testing.expect(!shouldUsePreparedQwenPrefillGreedyToken(backend, model, .{}, true, true, true));
        try std.testing.expect(!shouldUsePreparedQwenPrefillGreedyToken(backend, model, .{}, true, false, false));
        try std.testing.expect(!shouldUsePreparedQwenPrefillGreedyToken(backend, softcap, .{}, true, false, true));
    }
}

test "LightOnOCR3 packed prefix publication separates device choices host logits and intermediate chunks" {
    const P = NativeGenerationPipeline;
    const a = std.testing.allocator;
    // Per-work host allocation failure must not erase a completed GPU choice
    // or leave an intermediate chunk waiting. Invalid GPU IDs fail the whole
    // claim before any result is published.
    for ([_]u8{ 0, 1, 2, 3 }) |mode| {
        var decode_state = NativeDecodeState.initContiguous(a);
        defer decode_state.deinit();
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
        var sampled = P.PendingPrefillBatchWork{ .allocator = if (mode == 1) failing.allocator() else a, .decode_state = undefined, .token_ids = &.{}, .seq_len = 1, .query_seq_len = 1, .wants_last_logits = true };
        defer if (sampled.logits) |values| sampled.allocator.free(values);
        var greedy = P.PendingPrefillBatchWork{ .allocator = a, .decode_state = undefined, .token_ids = &.{}, .seq_len = 1, .query_seq_len = 1, .wants_last_logits = mode != 3, .wants_greedy = true };
        var middle = P.PendingPrefillBatchWork{ .allocator = a, .decode_state = undefined, .token_ids = &.{}, .seq_len = 1, .query_seq_len = 1, .wants_last_logits = false };
        var decode = P.PendingDecodeBatchWork{ .allocator = a, .decode_state = &decode_state, .token_id = 0, .seq_len = 1, .wants_greedy = true };
        const Item = runtime.scheduler.native_generate.StepItem;
        const items = [_]Item{
            .{ .work_ptr = &sampled, .phase = .prefill, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
            .{ .work_ptr = &decode, .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
            .{ .work_ptr = &greedy, .phase = .prefill, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
            .{ .work_ptr = &middle, .phase = .prefill, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
        };
        const logits = [_]f32{ 0.3, 0.2, 0.1, 111, 222, 333 };
        P.dispatchPackedGreedyResults(3, &items, &logits, &.{ 99, 1, if (mode == 2) 3 else 2, 99 });
        try std.testing.expect(sampled.ready.load(.acquire) and greedy.ready.load(.acquire) and middle.ready.load(.acquire) and decode.ready.load(.acquire));
        if (mode >= 2) {
            try std.testing.expectEqual(error.InvalidBatchDecodeState, sampled.failure.?);
            try std.testing.expectEqual(error.InvalidBatchDecodeState, greedy.failure.?);
            try std.testing.expectEqual(error.InvalidBatchDecodeState, middle.failure.?);
            try std.testing.expectEqual(error.InvalidBatchDecodeState, decode.failure.?);
            try std.testing.expect(greedy.greedy_token == null and decode.greedy_token == null and sampled.logits == null);
            continue;
        }
        try std.testing.expectEqual(@as(?u32, 2), greedy.greedy_token);
        try std.testing.expectEqual(@as(?u32, 1), decode.greedy_token);
        try std.testing.expect(greedy.logits == null and middle.logits == null and middle.greedy_token == null);
        if (mode == 1) {
            try std.testing.expectEqual(error.OutOfMemory, sampled.failure.?);
        } else {
            try std.testing.expectEqualSlices(f32, logits[0..3], sampled.logits.?);
            try std.testing.expect(sampled.failure == null);
        }
    }
}

test "LightOnOCR3 CUDA final prefix logits layout skips intermediate rows and preserves sampled peer bytes" {
    const P = NativeGenerationPipeline;
    const a = std.testing.allocator;
    var sampled = P.PendingPrefillBatchWork{ .allocator = a, .decode_state = undefined, .token_ids = &.{}, .seq_len = 1, .query_seq_len = 1, .wants_last_logits = true };
    defer if (sampled.logits) |values| a.free(values);
    var greedy = P.PendingPrefillBatchWork{ .allocator = a, .decode_state = undefined, .token_ids = &.{}, .seq_len = 1, .query_seq_len = 1, .wants_last_logits = true, .wants_greedy = true };
    var middle = P.PendingPrefillBatchWork{ .allocator = a, .decode_state = undefined, .token_ids = &.{}, .seq_len = 1, .query_seq_len = 1, .wants_last_logits = false };
    const Item = runtime.scheduler.native_generate.StepItem;
    const items = [_]Item{
        .{ .work_ptr = &middle, .phase = .prefill, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
        .{ .work_ptr = &greedy, .phase = .prefill, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
        .{ .work_ptr = &sampled, .phase = .prefill, .query_sequence_len = 1, .total_sequence_len = 1, .kv_sequence_len = 1, .kv_position_offset = 0 },
    };
    var logits = [_]f32{ 0.3, 0.2, 0.1 };
    const publisher = P.SuccessfulStepPublisher{ .vocab_size = 3, .logits = &logits, .max_query_seq_len = 1, .packed_greedy_tokens = &.{ 0, 2, 1 }, .prefix_logits_layout = .final_host_rows };
    publisher.publish(&items);
    try std.testing.expect(middle.ready.load(.acquire) and greedy.ready.load(.acquire) and sampled.ready.load(.acquire));
    try std.testing.expect(middle.failure == null and greedy.failure == null and sampled.failure == null);
    try std.testing.expect(middle.logits == null and middle.greedy_token == null and greedy.logits == null);
    try std.testing.expectEqual(@as(?u32, 2), greedy.greedy_token);
    try std.testing.expectEqualSlices(f32, &logits, sampled.logits.?);
    @memset(&logits, 999);
    try std.testing.expectEqual(@as(f32, 0.3), sampled.logits.?[0]);
}

test "LightOnOCR3 CUDA reader epoch logical pools retain positions across growth and reset without host mirrors" {
    const allocator = std.testing.allocator;
    for ([_]runtime.kv.pool.BackendKind{ .cuda, .metal }) |backend| {
        const config = decoder_storage.requestMetadataPool(decoder_storage.poolPlan(backend, .f16, &.{
            .family = .gemma,
            .num_hidden_layers = 2,
            .num_attention_heads = 2,
            .num_key_value_heads = 1,
            .attention_head_dim = 8,
        }, .{}));
        var manager = runtime.kv.manager.KvManager.init(allocator);
        defer manager.deinit();
        const pool = try manager.addPool(config);
        var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, config);
        defer storage.deinit();
        for (0..2) |_| {
            var state = NativeDecodeState.initPaged(allocator, &manager, pool, null);
            state.kv_storage = &storage;
            defer state.deinit();
            try state.notePrefill(17);
            for (0..40) |_| try state.appendGeneratedToken();
            const sequence = state.sequence_id.?;
            try std.testing.expectEqual(@as(?usize, 57), manager.tokenCount(sequence));
            try std.testing.expectEqual(@as(?usize, 57), storage.tokenCount(sequence));
            try std.testing.expectEqual(@as(usize, 57), state.kvView().?.token_count);
            for ([_]*runtime.kv.pool.KvPool{ manager.pools.items[pool].hostPool().?, storage.storage.hostPool().? }) |owner| {
                try std.testing.expect(owner.blocks.items.len >= 4);
                for (owner.blocks.items) |page| {
                    if (backend == .cuda) {
                        try std.testing.expectEqual(@as(usize, 0), page.k_data.len);
                        try std.testing.expectEqual(@as(usize, 0), page.v_data.len);
                    } else {
                        try std.testing.expect(page.k_data.len > 0 and page.v_data.len > 0);
                    }
                }
            }
        }
    }
}

test "LightOnOCR3 CUDA burst readback releases the execution lane and reacquires for cancelled cleanup" {
    const Fake = struct {
        mutex: *std.atomic.Mutex,
        fail: bool,
        waited: bool = false,
        pub fn wait(self: *@This()) !void {
            try std.testing.expect(self.mutex.tryLock());
            self.mutex.unlock();
            self.waited = true;
            if (self.fail) return error.Cancelled;
        }
        fn cancel(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    for ([_]bool{ false, true }) |event_gate| for ([_]bool{ false, true }) |fail| {
        var mutex: std.atomic.Mutex = .unlocked;
        var gate: execution_control_mod.ExecutionLane = .{};
        var pipeline: NativeGenerationPipeline = undefined;
        pipeline.cb = .{ .ptr = &mutex, .vtable = undefined };
        pipeline.execution_lock = &mutex;
        pipeline.execution_gate = if (event_gate) &gate else null;
        pipeline.execution_pause = null;
        pipeline.execution_phase_waiters = null;
        pipeline.execution_phase_wake = null;
        pipeline.execution_phase_wake_io = null;
        pipeline.execution_control = null;
        pipeline.execution_contention_wait_ns = 100 * std.time.ns_per_us;
        pipeline.io = std.testing.io;
        var execution_scope = try pipeline.lockExecution(&mutex);
        defer execution_scope.deinit();
        pipeline.execution_control = .{ .check_fn = Fake.cancel };
        var pending = Fake{ .mutex = &mutex, .fail = fail };
        var executor = decoder_step_executor.Executor{ .context = undefined, .access = pipeline.executionAccess(&mutex), .claimed_execution_scope = &execution_scope };
        if (fail) {
            try std.testing.expectError(error.Cancelled, executor.waitOutsideLightOnExecution(&pending));
        } else try executor.waitOutsideLightOnExecution(&pending);
        try std.testing.expect(pending.waited);
        try std.testing.expect(!mutex.tryLock());
    };
}

test "LightOnOCR3 device vision cancellation retires independent page features once under the execution lane" {
    const Probe = struct {
        mutex: *std.atomic.Mutex,
        markers: [2]usize = .{ 7, 9 },
        freed: [2]bool = .{ false, false },
        fn free(raw: *anyopaque, tensor: ops.CT) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(!self.mutex.tryLock());
            for (&self.markers, 0..) |*marker, i| if (tensor == @as(ops.CT, @ptrCast(marker))) {
                std.debug.assert(!self.freed[i]);
                self.freed[i] = true;
                return;
            };
            unreachable;
        }
        fn cancel(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    for ([_]bool{ false, true }) |event_gate| {
        var mutex: std.atomic.Mutex = .unlocked;
        var gate: execution_control_mod.ExecutionLane = .{};
        var probe = Probe{ .mutex = &mutex };
        var table = @import("../ops/native_compute.zig").vtable_impl;
        table.freeTensor = Probe.free;
        const cb = ops.ComputeBackend{ .ptr = &probe, .vtable = &table };
        var pipeline = NativeGenerationPipeline{
            .allocator = std.testing.allocator,
            .cb = cb,
            .gpt_config = .{},
            .tokenizer = undefined,
            .execution_lock = &mutex,
            .execution_gate = if (event_gate) &gate else null,
            .execution_control = .{ .check_fn = Probe.cancel },
            .execution_contention_wait_ns = 100 * std.time.ns_per_us,
            .io = std.testing.io,
        };
        var pages: [2]qwen3vl_projector.ProjectedImages = undefined;
        for (&pages, 0..) |*page, i| page.* = .{
            .allocator = std.testing.allocator,
            .embeddings = &.{},
            .device_embeddings = @ptrCast(&probe.markers[i]),
            .device_backend = .{ .ptr = cb.ptr, .release_fn = cb.vtable.freeTensor },
            .deepstack_embeddings = &.{},
            .tokens_per_image = &.{},
            .grids = &.{},
            .preprocess_evidence = &.{},
            .preprocess_spatial_patches = &.{},
            .hidden_size = 1,
            .deepstack_layer_count = 0,
        };
        // This models a completed broker value whose receiver was cancelled
        // before it could acquire the ordinary prompt-assembly lane.
        pipeline.retireBatchedProjectedImages(&pages[0]);
        try std.testing.expect(probe.freed[0] and !probe.freed[1]);
        try std.testing.expect(pages[0].device_embeddings == null and pages[1].device_embeddings != null);
        pipeline.retireBatchedProjectedImages(&pages[1]);
        try std.testing.expect(probe.freed[1]);
        try std.testing.expect(mutex.tryLock());
        mutex.unlock();
    }
}

test "physical materialization rolls back paged KV reservations on failed forwards" {
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .vocab_size = 2, .num_hidden_layers = 0, .position_encoding = .rope });
    var decoder = pipeline.physicalDecoder();
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 4 });
    var state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    try state.notePrefill(2);
    const ids = [_]i64{ 1, 1, 1 };
    // Each path reserves the next token before forward; missing immutable
    // weights force failure after that reservation, including at a page edge.
    try std.testing.expectError(error.MissingWeight, decoder.materializeAcceptedTokenKv(&ids, 3, &state));
    try std.testing.expectEqual(@as(usize, 2), state.total_tokens);
    try std.testing.expectError(error.MissingWeight, decoder.materializeAcceptedTokenKvForMtp(&ids, 3, &state, .final));
    try std.testing.expectEqual(@as(usize, 2), state.total_tokens);
    try std.testing.expectError(error.MissingWeight, decoder.materializeAcceptedTokenKvAndReturnHidden(&ids, 3, &state, .final));
    try std.testing.expectEqual(@as(usize, 2), state.total_tokens);
    try std.testing.expectError(error.MissingWeight, decoder.materializeAcceptedTokenKvAndCopyHiddenToBackend(&ids, 3, &state, .final, &pipeline.cb));
    try std.testing.expectEqual(@as(usize, 2), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 2), manager.tokenCount(state.sequence_id.?).?);
    try std.testing.expectEqual(@as(usize, 1), state.kvView().?.logical_block_count);
    var draft_state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer draft_state.deinit();
    try draft_state.notePrefill(3);
    try std.testing.expectError(error.MissingWeight, decoder.speculativeVerificationLogits(&ids, 3, 1, &state));
    try std.testing.expectEqual(@as(usize, 2), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 3), draft_state.total_tokens);
    try std.testing.expectEqual(@as(usize, 2), manager.tokenCount(state.sequence_id.?).?);
    try std.testing.expectEqual(@as(usize, 3), manager.tokenCount(draft_state.sequence_id.?).?);
}

test "pipelined arm enters the execution lane and propagates a possible committed submission" {
    try expectPipelinedCommittedFault(.arm);
}
test "pipelined step error cancels and drains before releasing its lane" {
    try expectPipelinedCommittedFault(.step);
}
test "pipelined submit error cannot rearm or replay a possibly committed step" {
    try expectPipelinedCommittedFault(.submit);
}
test "pipelined rearm error cannot report successful task completion" {
    try expectPipelinedCommittedFault(.rearm);
}
const PipelinedCommittedFault = enum { arm, step, submit, rearm };
fn expectPipelinedCommittedFault(mode: PipelinedCommittedFault) !void {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const Probe = struct {
        mode: PipelinedCommittedFault,
        lane: *execution_control_mod.ExecutionLane,
        mutex: *std.atomic.Mutex,
        arms: usize = 0,
        steps: usize = 0,
        submits: usize = 0,
        cancels: usize = 0,
        awaits_after_failure: usize = 0,
        replays_after_failure: usize = 0,
        injected: bool = false,
        callbacks_owned_lane: bool = true,
        fn kind(_: *anyopaque) ops.BackendKind {
            return .metal;
        }
        fn weight(_: *anyopaque, _: []const u8) !ops.CT {
            return @ptrFromInt(8);
        }
        fn free(_: *anyopaque, _: ops.CT) void {}
        fn drain(_: *anyopaque, _: usize) void {}
        fn checkLane(self: *@This()) void {
            const acquired = self.mutex.tryLock();
            if (acquired) self.mutex.unlock();
            self.callbacks_owned_lane = self.callbacks_owned_lane and self.lane.owned and !acquired;
        }
        fn decode(raw: *anyopaque, request: *const ops.DecoderRuntimeDecodeRequest) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.injected and request.phase != .cancel_pending and request.phase != .await_only) {
                self.replays_after_failure += 1;
                return false; // Bound a legacy fallback; never allow an infinite canary.
            }
            request.output_token_ids[0] = 7;
            switch (request.phase) {
                .submit_only => {
                    self.checkLane();
                    self.arms += 1;
                    if (self.mode == .arm or (self.mode == .rearm and self.arms == 2)) {
                        self.injected = true; // Simulate a driver returning after possible commit.
                        return error.InjectedCommittedDecode;
                    }
                },
                .step => {
                    self.steps += 1;
                    if (self.mode == .step) {
                        self.injected = true;
                        return error.InjectedCommittedDecode;
                    }
                    if (self.mode == .rearm) return false; // Explicit pre-submission decline.
                },
                .submit_pending => {
                    self.submits += 1;
                    if (self.mode == .submit) {
                        self.injected = true;
                        return error.InjectedCommittedDecode;
                    }
                },
                .cancel_pending => {
                    self.cancels += 1;
                    self.checkLane();
                },
                .await_only => if (self.injected) {
                    self.awaits_after_failure += 1;
                    self.checkLane();
                },
                else => return error.UnexpectedTestDecodePhase,
            }
            return true;
        }
    };
    var lane = execution_control_mod.ExecutionLane{};
    var mutex: std.atomic.Mutex = .unlocked;
    var probe = Probe{ .mode = mode, .lane = &lane, .mutex = &mutex };
    var table = @import("../ops/native_compute.zig").vtable_impl;
    table.backendKind = Probe.kind;
    table.getWeight = Probe.weight;
    table.getEmbeddingWeight = Probe.weight;
    table.freeTensor = Probe.free;
    table.drainPrefetchBudget = Probe.drain;
    table.regions.decoder.decode = Probe.decode;
    var pipeline = NativeGenerationPipeline{
        .allocator = std.testing.allocator,
        .cb = .{ .ptr = &probe, .vtable = &table },
        .gpt_config = .{ .family = .gemma, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 16, .ple_hidden_size = 1 },
        .tokenizer = undefined,
        .execution_lock = &mutex,
        .execution_gate = &lane,
    };
    var state = NativeDecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    try state.notePrefill(2);
    state.kv_view = .{ .sequence_id = 0, .pool_id = 0, .logical_block_count = 1, .tail_tokens = 2, .token_count = 2, .position_offset = 0 };
    var tokens = [_]i64{ 1, 2, 0, 0 };
    var length: usize = 2;
    var generated: usize = 0;
    var reason: []const u8 = "length";
    var penalty = SamplingPenaltyState.init(false);
    defer penalty.deinit(std.testing.allocator);
    try std.testing.expectError(error.InjectedCommittedDecode, pipeline.runPipelinedGreedyTail(&tokens, &length, &state, .{}, &penalty, 2, 2, null, null, null, &generated, &reason, false));
    try std.testing.expect(probe.injected);
    try std.testing.expectEqual(@as(usize, 0), probe.replays_after_failure);
    try std.testing.expectEqual(@as(usize, 1), probe.cancels);
    try std.testing.expectEqual(@as(usize, 1), probe.awaits_after_failure);
    try std.testing.expect(probe.callbacks_owned_lane);
    try std.testing.expect(!lane.owned);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
}

test "prepared positioned prefill retains its actual tensor owner when lane acquisition is cancelled" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    var pipeline = model.pipeline(a, .{ .family = .qwen3_vl, .hidden_size = 4, .num_hidden_layers = 1, .num_attention_heads = 1, .num_key_value_heads = 1, .intermediate_size = 8, .vocab_size = 16 });
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var mutex: std.atomic.Mutex = .unlocked;
    pipeline.execution_lock = &mutex;
    pipeline.execution_control = .{ .check_fn = Cancel.check };
    const tensor = try pipeline.cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 1, 4 });
    var prepared = qwen3vl_projector.PreparedPrompt{
        .allocator = a,
        .token_ids = try a.dupe(i64, &.{1}),
        .input_embeddings = tensor,
        .plan = .{
            .allocator = a,
            .mrope_positions = try a.dupe(u32, &.{ 0, 0, 0 }),
            .causal_positions = try a.dupe(u32, &.{0}),
            .visual_token_mask = try a.dupe(bool, &.{false}),
            .visual_spans = try a.alloc(@import("../architectures/qwen3vl_plan.zig").VisualSpan, 0),
            .mrope_position_delta = 0,
        },
        .deepstack_embeddings = try a.alloc(f32, 0),
        .deepstack_layer_count = 0,
    };
    defer {
        // Retain bounded fixture cleanup even when the old route loses its
        // original owner. The assertion below independently exposes that loss.
        if (prepared.input_embeddings == null) pipeline.cb.free(tensor);
        prepared.deinit(&pipeline.cb);
    }
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 4, .store_cpu_bytes = false });
    var state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    try std.testing.expectError(error.Cancelled, pipeline.executePreparedQwen3VlPrefill(&prepared, 1, &state, .{}, false));
    try std.testing.expect(prepared.input_embeddings != null);
    try std.testing.expectEqual(tensor, prepared.input_embeddings.?);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
}

test "prefill chunk runtime matches actual native eager logits and state advancement" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 1, 0, 0, 0, 0, 1, 0, 0 });
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 2, .weight_tying = true, .norm_type = .rms_norm, .position_encoding = .rope });
    var legacy_state = NativeDecodeState.initContiguous(a);
    defer legacy_state.deinit();
    const ids = [_]i64{ 0, 1 };
    var legacy_runtime = BorrowedDecodeStateRuntime.init(&legacy_state);
    try legacy_runtime.appendPrefillChunk(ids.len);
    const legacy_context = legacy_runtime.makeDecodeContext(ids.len, ids.len);
    // Exercise the independent canonical eager implementation, rather than
    // calling the task adapter which now delegates to the runtime under test.
    const eager_logits = try gpt_arch.forward(&pipeline.cb, a, pipeline.gpt_config, &ids, 1, ids.len, &legacy_context);
    defer a.free(eager_logits);
    const eager_last = eager_logits[(ids.len - 1) * pipeline.gpt_config.vocab_size ..][0..pipeline.gpt_config.vocab_size];
    var physical_state = NativeDecodeState.initContiguous(a);
    defer physical_state.deinit();
    var physical = decoder_prefill.Runtime{ .forward = pipeline.physicalDecoder(), .state = &physical_state };
    const outcome = try physical.runChunk(.{
        .token_ids = &ids,
        .total_chunk_end = ids.len,
        .prompt_tokens = ids.len,
        .already_prefilled = 0,
        .processed_rows = 0,
        .output_intent = .last_logits,
        .capture_hidden = false,
        .shared_kv_pruning = false,
        .prepared_metal_whole_prompt = false,
        .metal_target_last_logits = false,
        .cuda_direct_last_logits = false,
        .typed_outputs = false,
        .attempted_chunk_size = ids.len,
        .allow_resize = false,
    });
    try std.testing.expect(outcome == .complete);
    const actual = outcome.complete;
    defer if (actual.last_logits) |values| a.free(values);
    defer if (actual.last_hidden) |hidden| pipeline.cb.free(hidden);
    try std.testing.expectEqualSlices(f32, eager_last, actual.last_logits.?);
    try std.testing.expectEqual(@as(usize, 2), legacy_state.total_tokens);
    try std.testing.expectEqual(legacy_state.total_tokens, physical_state.total_tokens);
    try std.testing.expectEqual(legacy_state.isPaged(), physical_state.isPaged());
}

test "decoder runtime weight semantics bind actual backend and model without a pipeline callback" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    const values = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8 };
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &values);
    try model.putWeight(a, "override.weight", &.{2}, &.{ 11, 12 });
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .vocab_size = 2, .weight_tying = true });
    var context = pipeline.graphExecutionContext();
    try std.testing.expect(context.weights == null);
    try std.testing.expectEqual(.traced_decoder, context.weight_semantics);
    try std.testing.expect(context.cb == &pipeline.cb);
    try std.testing.expect(context.gpt_config == &pipeline.gpt_config);
    // Missing tied head resolves through the same real model helper; no new
    // tensor adapter or synthetic registry stands in for backend weight lookup.
    const direct = try gpt_arch.getTracedWeight(a, &pipeline.cb, &pipeline.gpt_config, "lm_head.weight");
    defer pipeline.cb.free(direct);
    const resolved = try context.graphWeight("lm_head.weight");
    defer pipeline.cb.free(resolved);
    const expected = try pipeline.cb.toFloat32(direct, a);
    defer a.free(expected);
    const actual = try pipeline.cb.toFloat32(resolved, a);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, &values, expected);
    try std.testing.expectEqualSlices(f32, expected, actual);
    const Probe = struct {
        backend: *const ComputeBackend,
        value: ops.CT,
        calls: usize = 0,
        fn get(raw: *anyopaque, name: []const u8) !ops.CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!std.mem.eql(u8, name, "lm_head.weight")) return error.UnexpectedTestWeight;
            self.calls += 1;
            return (try self.backend.retainImmutableTensor(self.value, std.testing.allocator)) orelse error.UnsupportedImmutableBorrow;
        }
    };
    const custom_value = try pipeline.cb.getWeight("override.weight");
    defer pipeline.cb.free(custom_value);
    var probe = Probe{ .backend = &pipeline.cb, .value = custom_value };
    context.weights = .{ .ptr = &probe, .get_fn = Probe.get };
    const custom = try context.graphWeight("lm_head.weight");
    defer pipeline.cb.free(custom);
    const custom_data = try pipeline.cb.toFloat32(custom, a);
    defer a.free(custom_data);
    try std.testing.expectEqualSlices(f32, &.{ 11, 12 }, custom_data);
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
}

test "generation prefill entry honors admitted cursor shapes and eager logits with actual paged state" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 1, 0, 0, 0, 0, 1, 0, 0 });
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 2, .weight_tying = true, .norm_type = .rms_norm, .position_encoding = .rope });
    const ids = [_]i64{ 0, 1, 0 };
    var eager_state = NativeDecodeState.initContiguous(a);
    defer eager_state.deinit();
    var eager_runtime = BorrowedDecodeStateRuntime.init(&eager_state);
    try eager_runtime.appendPrefillChunk(ids.len);
    const eager_context = eager_runtime.makeDecodeContext(ids.len, ids.len);
    const eager = try gpt_arch.forward(&pipeline.cb, a, pipeline.gpt_config, &ids, 1, ids.len, &eager_context);
    defer a.free(eager);
    const Probe = struct {
        var rows: [8]usize = @splat(0);
        var count: usize = 0;
        fn embedding(ctx: *anyopaque, weight: ops.CT, input_ids: []const i64, total: usize, dim: usize) !ops.CT {
            if (count >= rows.len) return error.UnexpectedPrefillDispatch;
            rows[count] = input_ids.len;
            count += 1;
            return PreparedEmbeddingsTestModel.native_compute.vtable_impl.embeddingLookup(ctx, weight, input_ids, total, dim);
        }
    };
    var table = PreparedEmbeddingsTestModel.native_compute.vtable_impl;
    table.embeddingLookup = Probe.embedding;
    pipeline.cb.vtable = &table;
    Probe.count = 0;
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 4, .store_cpu_bytes = false });
    var state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    var plan = try runtime.scheduler.native_generate.PrefillChunkPlan.init(a, ids.len, 2, 4096, .shared, .fixed_ceiling);
    defer plan.deinit(a);
    const result = try pipeline.executePrefill(&ids, ids.len, 0, &state, .{ .max_tokens = 2, .prefill_chunk_size = 99, .prefill_chunk_plan = plan }, false, false, null);
    // The planned chunks' sequence state goes before the KV manager it views.
    defer pipeline.releasePlainKv();
    defer if (result.last_logits) |values| a.free(values);
    defer if (result.last_hidden) |hidden| pipeline.cb.free(hidden);
    try std.testing.expectEqualSlices(usize, &.{ 2, 1 }, Probe.rows[0..Probe.count]);
    try std.testing.expectEqualSlices(f32, eager[(ids.len - 1) * pipeline.gpt_config.vocab_size ..][0..pipeline.gpt_config.vocab_size], result.last_logits.?);
    try std.testing.expectEqual(@as(usize, 3), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 3), manager.tokenCount(state.sequence_id.?).?);
    try plan.validate();
    // An invalid admitted envelope must be rejected by the actual task entry
    // before another model dispatch or numerical KV reservation takes place.
    var rejected_state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer rejected_state.deinit();
    var invalid = plan;
    invalid.fingerprint ^= 1;
    const before = Probe.count;
    try std.testing.expectError(error.InvalidPrefillChunkPlan, pipeline.executePrefill(&ids, ids.len, 0, &rejected_state, .{ .max_tokens = 2, .prefill_chunk_plan = invalid }, false, false, null));
    try std.testing.expectEqual(before, Probe.count);
    try std.testing.expectEqual(@as(usize, 0), rejected_state.total_tokens);
    try std.testing.expect(rejected_state.sequence_id == null);
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    pipeline.execution_control = .{ .check_fn = Cancel.check };
    try std.testing.expectError(error.Cancelled, pipeline.executePrefill(&ids, ids.len, 0, &rejected_state, .{ .max_tokens = 2, .prefill_chunk_plan = plan }, false, false, null));
    try std.testing.expectEqual(before, Probe.count);
    try std.testing.expectEqual(@as(usize, 0), rejected_state.total_tokens);
    try std.testing.expect(rejected_state.sequence_id == null);
}

// The actual speculative adapter must bind the draft model's publication owner
// without acquiring any of the target Session's numerical capabilities.
test "actual Native speculative forwardAll observes independent target and draft owners with unchanged disabled callbacks" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    const diagnostics_mod = @import("../execution/diagnostics.zig");
    const native = PreparedEmbeddingsTestModel.native_compute;
    var target: PreparedEmbeddingsTestModel = undefined;
    target.init(a);
    defer target.deinit(a);
    var assistant: PreparedEmbeddingsTestModel = undefined;
    assistant.init(a);
    defer assistant.deinit(a);
    try target.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try target.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 1, 0, 0, 0, 0, 1, 0, 0 });
    try assistant.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try assistant.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 0, 0, 2, 0, 0, 0, 0, 2 });
    const cfg = gpt_mod.Config{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 2, .weight_tying = true, .norm_type = .rms_norm, .position_encoding = .rope };
    var target_diagnostics = diagnostics_mod.Diagnostics{};
    var draft_diagnostics = diagnostics_mod.Diagnostics{};
    var pipeline = target.pipeline(a, cfg);
    pipeline.diagnostics_binding = .{ .diagnostics = &target_diagnostics };
    pipeline.draft_diagnostics_binding = .{ .diagnostics = &draft_diagnostics };
    var draft = pipeline.makeSpeculativeDraftPipeline(assistant.compute.computeBackend(), cfg);
    try std.testing.expect(draft.session == null and draft.graph_cache == null and draft.compiled_partition_backend == null);
    try std.testing.expect(draft.diagnostics_binding.?.diagnostics == &draft_diagnostics);
    const Probe = struct {
        var calls: usize = 0;
        var observed: bool = false;
        var failing_context: ?*anyopaque = null;
        fn embedding(ctx: *anyopaque, weight: ops.CT, ids: []const i64, total: usize, width: usize) !ops.CT {
            if (@import("../execution/allocation_registry.zig").enabled() != observed) return error.SpeculativeDisabledPathChanged;
            calls += 1;
            if (ctx == failing_context) return error.Cancelled;
            return native.vtable_impl.embeddingLookup(ctx, weight, ids, total, width);
        }
    };
    Probe.calls = 0;
    Probe.observed = false;
    Probe.failing_context = null;
    var table = native.vtable_impl;
    table.embeddingLookup = Probe.embedding;
    pipeline.cb.vtable = &table;
    draft.cb.vtable = &table;
    const ids = [_]i64{ 0, 1 };
    const decode = gpt_arch.DecodeContext{ .attention_mode = .full_recompute, .total_sequence_len = ids.len, .query_sequence_len = ids.len, .kv_sequence_len = ids.len };
    const target_expected = try pipeline.forwardAllLogits(&ids, 1, ids.len, &decode);
    defer a.free(target_expected);
    const draft_expected = try draft.forwardAllLogits(&ids, 1, ids.len, &decode);
    defer a.free(draft_expected);
    try std.testing.expect(target_diagnostics.snapshot() == null and draft_diagnostics.snapshot() == null);
    try std.testing.expectEqual(@as(usize, 2), Probe.calls);
    try std.testing.expect(!std.mem.eql(f32, target_expected, draft_expected));
    target_diagnostics.configureBackend(true, &pipeline.cb);
    draft_diagnostics.configureBackend(true, &draft.cb);
    Probe.observed = true;
    const target_values = try pipeline.forwardAllLogits(&ids, 1, ids.len, &decode);
    defer a.free(target_values);
    try std.testing.expectEqualSlices(f32, target_expected, target_values);
    const first = target_diagnostics.snapshot().?;
    try std.testing.expect(first.outcome == .success and first.operation == .forward);
    try std.testing.expect(first.context_runtime_scope == .borrowed_execution_backend_context);
    try std.testing.expect(draft_diagnostics.snapshot() == null);
    const draft_values = try draft.forwardAllLogits(&ids, 1, ids.len, &decode);
    defer a.free(draft_values);
    try std.testing.expectEqualSlices(f32, draft_expected, draft_values);
    const second = draft_diagnostics.snapshot().?;
    try std.testing.expect(second.outcome == .success and second.operation == .forward);
    try std.testing.expect(first.runtime.native_allocations.?.compute.?.owner_identity != second.runtime.native_allocations.?.compute.?.owner_identity);
    try std.testing.expectEqual(@as(usize, 4), Probe.calls);
    Probe.failing_context = draft.cb.ptr;
    if (draft.forwardAllLogits(&ids, 1, ids.len, &decode)) |unexpected| {
        a.free(unexpected);
        return error.ExpectedSpeculativeCancellation;
    } else |err| try std.testing.expectEqual(error.Cancelled, err);
    const failed = draft_diagnostics.snapshot().?;
    try std.testing.expect(failed.outcome == .failed);
    try std.testing.expectEqualStrings("Cancelled", failed.error_name.?.view());
    try std.testing.expect(target_diagnostics.snapshot().?.outcome == .success);
    Probe.failing_context = null;
    target_diagnostics.configure(false);
    draft_diagnostics.configure(false);
    Probe.observed = false;
    const after_disable = try draft.forwardAllLogits(&ids, 1, ids.len, &decode);
    defer a.free(after_disable);
    try std.testing.expectEqualSlices(f32, draft_expected, after_disable);
    try std.testing.expect(draft_diagnostics.snapshot() == null);
    try std.testing.expect(!@import("../execution/allocation_registry.zig").enabled());
}

test "Native full generation prefix reuse matches uncached cold warm and evicted requests with owned one layer weights" {
    const a = std.testing.allocator;
    const decoder_fixture = @import("../execution/testing/decoder.zig");
    const tokenizer_json =
        \\{"model":{"type":"WordPiece","unk_token":"[UNK]","continuing_subword_prefix":"##","vocab":{"[UNK]":0,"hello":1}},"pre_tokenizer":{"type":"Whitespace"},"decoder":{"type":"WordPiece","prefix":"##","cleanup":false},"added_tokens":[{"id":0,"content":"[UNK]","special":true}]}
    ;
    var tokenizer = try hf_tokenizer.HfTokenizer.loadFromBytes(a, tokenizer_json);
    defer tokenizer.deinitSelf();
    var budget = runtime.tier.memory.RunBudget.init(.{ .host_limit_bytes = 16 * 1024 * 1024, .combined_limit_bytes = 16 * 1024 * 1024, .scratch_limit_bytes = 8 * 1024 * 1024 });
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    var model_owned = true;
    defer if (model_owned) model.deinit(a);
    model.compute.run_budget = &budget;
    try decoder_fixture.populate(&model.store);
    var model_config = decoder_fixture.config();
    model_config.eos_token_id = -1;
    const storage_config = decoder_storage.poolPlan(.native, .f32, &model_config, .{});
    var cache = runtime.kv.prompt_cache.PromptPrefixCache.init(a);
    var cache_owned = true;
    defer if (cache_owned) cache.deinit();
    const cache_config = runtime.kv.prompt_cache.Config{ .enabled = true, .mode = .block_hash, .min_tokens = 16, .max_bytes = 1 << 20 };
    cache.configure(cache_config);
    const cached_pool = (try cache.ensurePool(storage_config)).?;
    var expected: ?GenerationResult = null;
    defer if (expected) |*result| result.deinit();
    const prompt = "hello world hello world hello world hello world hello world hello world hello world hello world hello world hello world hello world hello world hello world hello world hello world hello world hello";
    for (0..4) |arm| {
        if (arm == 3) {
            var eviction = cache_config;
            eviction.max_bytes = 0;
            cache.configure(eviction);
            try std.testing.expectEqual(@as(usize, 0), cache.stats().live_entries);
            cache.configure(cache_config);
        }
        var manager = runtime.kv.manager.KvManager.init(a);
        defer manager.deinit();
        const active_manager = if (arm == 0) &manager else cache.managerPtr();
        const pool_id = if (arm == 0) try manager.addPool(decoder_storage.requestMetadataPool(storage_config)) else cached_pool;
        // Exactly the Native server construction: ensurePool owns payloads,
        // each request owns a separate, initially empty metadata object.
        var metadata = try runtime.kv.storage_runtime.KvStorageRuntime.init(a, storage_config);
        defer metadata.deinit();
        var state = NativeDecodeState.initPaged(a, active_manager, pool_id, null);
        defer state.deinit();
        state.kv_storage = &metadata;
        var pipeline = model.pipeline(a, model_config);
        pipeline.kv_dtype = .f32;
        pipeline.tokenizer = tokenizer.tokenizer();
        pipeline.prompt_override = prompt;
        pipeline.return_raw_token_ids = true;
        pipeline.decode_state = &state;
        pipeline.prompt_cache = if (arm == 0) null else &cache;
        pipeline.native_prefix_binding = decoder_storage.NativePrefixBinding.init(&pipeline.cb, pipeline.prompt_cache, &state, &metadata);
        if (arm != 0) try std.testing.expect(pipeline.native_prefix_binding != null);
        var result = try pipeline.generate(&.{.{ .role = "user", .content = "hello" }}, .{ .max_tokens = 3, .temperature = 0, .prompt_cache_enabled = arm != 0, .prompt_cache_key = "request-private-namespace" });
        var result_owned = true;
        defer if (result_owned) result.deinit();
        try std.testing.expectEqual(@as(usize, 33), result.prompt_tokens);
        try std.testing.expectEqual(@as(usize, 3), result.token_ids.?.len);
        try std.testing.expectEqualStrings("length", result.finish_reason);
        if (arm == 2) {
            try std.testing.expect(result.cached_prompt_tokens > 0);
            try std.testing.expectEqual(@as(usize, 16), result.cached_prompt_tokens);
            try std.testing.expect(state.kv_storage == null);
            try std.testing.expectEqual(@as(usize, 0), metadata.storage.liveBlocks());
        } else try std.testing.expectEqual(@as(usize, 0), result.cached_prompt_tokens);
        if (pipeline.native_prefix_binding) |binding| try std.testing.expect(binding.phase == .closed);
        try std.testing.expectEqual(@as(usize, 0), budget.scratchTotalBytes());
        try std.testing.expectEqual(@as(u64, 0), budget.denials);
        if (expected) |reference| {
            try std.testing.expectEqualSlices(i32, reference.token_ids.?, result.token_ids.?);
            try std.testing.expectEqualStrings(reference.text, result.text);
            try std.testing.expectEqualStrings(reference.finish_reason, result.finish_reason);
            try std.testing.expectEqual(reference.tokens_used, result.tokens_used);
        } else {
            expected = result;
            result_owned = false;
        }
    }
    // No completed request retains sequence ownership. Only cache entries own
    // prefix blocks until cache teardown; completed output text/IDs are copied.
    for (cache.manager.sequences.items) |sequence| try std.testing.expect(!sequence.active);
    cache.deinit();
    cache_owned = false;
    model.deinit(a);
    model_owned = false;
    try std.testing.expectEqual(@as(usize, 0), budget.hostTotalBytes());
    try std.testing.expectEqual(@as(usize, 0), budget.backendTotalBytes());
    try std.testing.expectEqual(@as(usize, 3), expected.?.token_ids.?.len);
    try std.testing.expectEqualStrings("length", expected.?.finish_reason);
}

test "native shared requests take planned steps in the scheduler's turn with the unshared request's tokens" {
    const a = std.testing.allocator;
    const decoder_fixture = @import("../execution/testing/decoder.zig");
    const tokenizer_json =
        \\{"model":{"type":"WordPiece","unk_token":"[UNK]","continuing_subword_prefix":"##","vocab":{"[UNK]":0,"hello":1}},"pre_tokenizer":{"type":"Whitespace"},"decoder":{"type":"WordPiece","prefix":"##","cleanup":false},"added_tokens":[{"id":0,"content":"[UNK]","special":true}]}
    ;
    var tokenizer = try hf_tokenizer.HfTokenizer.loadFromBytes(a, tokenizer_json);
    defer tokenizer.deinitSelf();
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    try decoder_fixture.populate(&model.store);
    var model_config = decoder_fixture.config();
    model_config.eos_token_id = -1;
    try std.testing.expect(gpt_arch.plainKvServes(&model_config));
    const storage_config = decoder_storage.poolPlan(.native, .f32, &model_config, .{});
    var scheduler = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(a);
    defer scheduler.deinit();
    var mutex: std.atomic.Mutex = .unlocked;
    var expected: ?GenerationResult = null;
    defer if (expected) |*result| result.deinit();
    // Arm 0 owns the backend; arm 1 shares the model as a native server's
    // isolated request does (execution lock, scheduler and lease).
    for (0..2) |arm| {
        var manager = runtime.kv.manager.KvManager.init(a);
        defer manager.deinit();
        const pool_id = try manager.addPool(decoder_storage.requestMetadataPool(storage_config));
        var metadata = try runtime.kv.storage_runtime.KvStorageRuntime.init(a, storage_config);
        defer metadata.deinit();
        var state = NativeDecodeState.initPaged(a, &manager, pool_id, null);
        defer state.deinit();
        state.kv_storage = &metadata;
        var lease = try scheduler.acquire(.{ .requested_units = 1, .prompt_bytes = 64, .prompt_tokens = 4, .max_tokens = 6 });
        defer scheduler.release(lease);
        var pipeline = model.pipeline(a, model_config);
        pipeline.kv_dtype = .f32;
        pipeline.io = std.testing.io;
        pipeline.tokenizer = tokenizer.tokenizer();
        pipeline.prompt_override = "hello hello hello hello";
        pipeline.return_raw_token_ids = true;
        pipeline.decode_state = &state;
        if (arm == 1) {
            pipeline.execution_lock = &mutex;
            pipeline.scheduler = &scheduler;
            pipeline.scheduler_lease = &lease;
        }
        try std.testing.expect(pipeline.plainKvEnabled());
        var result = try pipeline.generate(&.{.{ .role = "user", .content = "hello" }}, .{ .max_tokens = 6, .temperature = 0 });
        var result_owned = true;
        defer if (result_owned) result.deinit();
        try std.testing.expectEqual(@as(usize, 6), result.token_ids.?.len);
        if (expected) |reference| {
            try std.testing.expectEqualSlices(i32, reference.token_ids.?, result.token_ids.?);
        } else {
            expected = result;
            result_owned = false;
        }
    }
}

test "generation audio PCM follows content part order and validates alignment" {
    const a = std.testing.allocator;
    const samples = [_]f32{0.001};
    const pcm = [_]@import("audio.zig").PcmAudio{ .{ .samples = &samples, .sample_rate = 16000 }, .{ .samples = &.{0}, .sample_rate = 8000 } };
    const encoded = [_][]const u8{ "first", "second" };
    const parts = [_]Message.ContentPart{ .{ .audio = 1 }, .{ .text = "transcribe" }, .{ .audio = 0 } };
    var message = Message{ .role = "user", .content = "transcribe", .audio_bytes = &encoded, .decoded_audio = &pcm, .content_parts = &parts };
    const inputs = try collectAudioInPromptOrder(a, &.{message});
    defer a.free(inputs);
    try std.testing.expectEqual(@as(u32, 8000), inputs[0].pcm.sample_rate);
    try std.testing.expectEqual(@intFromPtr(samples[0..].ptr), @intFromPtr(inputs[1].pcm.samples.ptr));
    message.decoded_audio = pcm[0..1];
    try std.testing.expectError(error.InvalidMessageAudioIndex, collectAudioInPromptOrder(a, &.{message}));
}

test "LightOn cold pinned patch hint reuses admitted image geometry and matches the prompt limited spatial upload" {
    const a = std.testing.allocator;
    var cfg = try gpt_mod.parseConfig(a, @embedFile("../models/testdata/lightonocr3/config.json"));
    cfg.max_position_embeddings = 1024;
    var fail = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    const text = try nativeGenerationMediaAdmissionForBackend(fail.allocator(), "missing-must-not-be-read", &.{.{ .role = "user", .content = "text only" }}, cfg, .cuda, null);
    try std.testing.expectEqual(@as(usize, 0), (try text.residentImageWorkspace(cfg, 128, false, std.math.maxInt(usize))).upload_bytes);
    try std.testing.expect(!fail.has_induced_failure);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "preprocessor_config.json", .data = @embedFile("../models/testdata/lightonocr3/preprocessor_config.json") });
    const model_dir = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..] });
    defer a.free(model_dir);
    const image = @embedFile("../models/testdata/lightonocr3/invoice.png");
    const messages = [_]Message{.{ .role = "user", .content = "read", .image_bytes = &.{ image, image }, .content_parts = &.{ .{ .image = 0 }, .{ .image = 1 }, .{ .text = "read" } } }};
    const media = try nativeGenerationMediaAdmissionForBackend(a, model_dir, &messages, cfg, .cuda, null);
    try dir.dir.deleteFile(std.testing.io, "preprocessor_config.json");
    const bytes = (try media.residentImageWorkspace(cfg, 128, false, std.math.maxInt(usize))).upload_bytes;
    var limits = media.imageLimits().?;
    limits.max_merged_tokens = @min(limits.max_merged_tokens, (1024 - 128) / 2);
    var actual = try qwen3vl_projector.prepareProjectedImageResident(a, cfg, image, limits, .{});
    defer actual.deinit();
    try std.testing.expectEqual(std.mem.sliceAsBytes(actual.patch_rows).len, bytes); // two images never sum their upload spans
    try std.testing.expect(bytes > 1024 * 1024);
    try std.testing.expectEqual(bytes, try actual.cudaPatchUploadBytes(cfg, limits));
    // Two real request policies can select different exact spans. A larger
    // ineligible upload must not hide a smaller eligible page in their cohort.
    const small = (try media.residentImageWorkspace(cfg, 600, false, std.math.maxInt(usize))).upload_bytes;
    try std.testing.expect(small > 0 and small < bytes);
    const maximum = small + (bytes - small) / 2;
    const large_bounded = (try media.residentImageWorkspace(cfg, 128, false, maximum)).upload_bytes;
    const small_bounded = (try media.residentImageWorkspace(cfg, 600, false, maximum)).upload_bytes;
    try std.testing.expectEqual(@as(usize, 0), large_bounded);
    try std.testing.expectEqual(small, @max(large_bounded, small_bounded));
}

test "cooperative decode publication cancels only the expired row after a shared step" {
    const a = std.testing.allocator;
    var expired = NativeDecodeState.initContiguous(a);
    defer expired.deinit();
    var healthy = NativeDecodeState.initContiguous(a);
    defer healthy.deinit();
    const Probe = struct {
        fn check(_: ?*anyopaque) !void {
            return error.DeadlineExceeded;
        }
    };
    expired.execution_control = .{ .check_fn = Probe.check };
    var x = NativeGenerationPipeline.PendingDecodeBatchWork{ .allocator = a, .decode_state = &expired, .token_id = 1, .seq_len = 100 };
    var y = NativeGenerationPipeline.PendingDecodeBatchWork{ .allocator = a, .decode_state = &healthy, .token_id = 2, .seq_len = 9000 };
    NativeGenerationPipeline.publishGreedyToken(&x, 17, .{});
    NativeGenerationPipeline.publishGreedyToken(&y, 29, .{});
    try std.testing.expectEqual(@as(?anyerror, error.DeadlineExceeded), x.failure);
    try std.testing.expect(x.greedy_token == null and x.ready.load(.acquire));
    try std.testing.expect(y.failure == null and y.ready.load(.acquire));
    try std.testing.expectEqual(@as(?u32, 29), y.greedy_token);
    // Buffered/sampling results obey the same per-row lifetime contract.
    x.ready.store(false, .release);
    y.ready.store(false, .release);
    const items = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = &x, .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 100, .kv_sequence_len = 100, .kv_position_offset = 0 },
        .{ .work_ptr = &y, .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 9000, .kv_sequence_len = 9000, .kv_position_offset = 0 },
    };
    var logits = [_]f32{ 1, 2, 3, 4, 5, 6 };
    NativeGenerationPipeline.dispatchStepLogitsLayout(3, &items, &logits, 1, false, .{});
    try std.testing.expect(x.logits == null and x.ready.load(.acquire));
    defer a.free(y.logits.?);
    try std.testing.expectEqualSlices(f32, &.{ 4, 5, 6 }, y.logits.?);
}

test "speculative runtime query windows match original cached and recomputed physical forwards" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 1, 0, 0, 0, 0, 1, 0, 0 });
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 2, .weight_tying = true, .norm_type = .rms_norm, .position_encoding = .rope });
    var decoder = pipeline.physicalDecoder();
    const ids = [_]i64{ 0, 1, 0, 1 };
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 4, .store_cpu_bytes = false });
    for ([_]bool{ false, true }) |paged| {
        var target = if (paged) NativeDecodeState.initPaged(a, &manager, pool, null) else NativeDecodeState.initContiguous(a);
        defer target.deinit();
        var draft = if (paged) NativeDecodeState.initPaged(a, &manager, pool, null) else NativeDecodeState.initContiguous(a);
        defer draft.deinit();
        try target.notePrefill(2);
        try draft.notePrefill(2);
        var draft_physical = BorrowedDecodeStateRuntime.init(&draft);
        const draft_rows: usize = if (paged) 1 else 2;
        const draft_context = draft_physical.makeDecodeContext(2, draft_rows);
        const expected_draft = try pipeline.forwardAllLogits(ids[2 - draft_rows .. 2], 1, 2, &draft_context);
        defer a.free(expected_draft);
        // The draft output allocator is deliberately distinct from the target
        // task allocator. Retirement must use the real producer's allocator.
        var draft_outputs = std.testing.FailingAllocator.init(a, .{});
        var draft_pipeline = model.pipeline(draft_outputs.allocator(), pipeline.gpt_config);
        var draft_decoder = draft_pipeline.physicalDecoder();
        {
            var actual_draft = try draft_decoder.speculativeDraftLogits(&ids, 2, &draft);
            defer actual_draft.deinit();
            try std.testing.expectEqual(draft_rows, actual_draft.query_rows);
            try std.testing.expectEqualSlices(f32, expected_draft, actual_draft.values);
            try std.testing.expectEqualSlices(f32, expected_draft[(draft_rows - 1) * 2 ..][0..2], actual_draft.last());
        }
        try std.testing.expect(draft_outputs.allocated_bytes > 0);
        try std.testing.expectEqual(draft_outputs.allocated_bytes, draft_outputs.freed_bytes);
        try std.testing.expectEqual(@as(usize, 2), draft.total_tokens);
        try draft.appendGeneratedTokens(2);
        var actual_verify = try decoder.speculativeVerificationLogits(&ids, 4, 2, &target);
        defer actual_verify.deinit();
        const verify_rows: usize = if (paged) 3 else 4;
        var target_physical = BorrowedDecodeStateRuntime.init(&target);
        const verify_context = target_physical.makeDecodeContext(4, verify_rows);
        const expected_verify = try pipeline.forwardAllLogits(ids[4 - verify_rows ..], 1, 4, &verify_context);
        defer a.free(expected_verify);
        try std.testing.expectEqual(verify_rows, actual_verify.query_rows);
        try std.testing.expectEqualSlices(f32, expected_verify, actual_verify.values);
        try std.testing.expectEqual(@as(usize, 4), target.total_tokens);
        try std.testing.expectEqual(@as(usize, 4), draft.total_tokens);
        if (paged) {
            try std.testing.expectEqual(@as(usize, 4), manager.tokenCount(target.sequence_id.?).?);
            try std.testing.expectEqual(@as(usize, 4), manager.tokenCount(draft.sequence_id.?).?);
        }
    }
}

fn populatePredictorRoundModel(model: *PreparedEmbeddingsTestModel, assistant: bool, correction: bool) !void {
    const a = std.testing.allocator;
    const identity = [_]f32{ 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1 };
    const zero: [16]f32 = @splat(0);
    try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 4, 4 }, if (correction) &zero else &identity);
    if (assistant) {
        var pre: [32]f32 = @splat(0);
        for (0..4) |row| pre[row * 8 + row] = 1;
        try model.putWeight(a, "pre_projection.weight", &.{ 4, 8 }, &pre);
        try model.putWeight(a, "post_projection.weight", &.{ 4, 4 }, &identity);
    }
}

test "production predictor round keeps target-only tokens across matched and correction physical handoffs" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |correction| {
        var target_model: PreparedEmbeddingsTestModel = undefined;
        target_model.init(a);
        defer target_model.deinit(a);
        try populatePredictorRoundModel(&target_model, false, false);
        var assistant_model: PreparedEmbeddingsTestModel = undefined;
        assistant_model.init(a);
        defer assistant_model.deinit(a);
        try populatePredictorRoundModel(&assistant_model, true, correction);
        const config = gpt_mod.Config{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .vocab_size = 4, .weight_tying = true, .norm_type = .rms_norm, .position_encoding = .rope };
        var assistant_config = config;
        assistant_config.gemma4_mtp_assistant = true;
        assistant_config.mtp_backbone_hidden_size = 4;
        var target = target_model.pipeline(a, config);
        var assistant = assistant_model.pipeline(a, assistant_config);
        var manager = runtime.kv.manager.KvManager.init(a);
        defer manager.deinit();
        const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 4, .store_cpu_bytes = false });
        var state = NativeDecodeState.initPaged(a, &manager, pool, null);
        defer state.deinit();
        try state.notePrefill(2);
        var tokens: [8]i64 = @splat(0);
        tokens[1] = 1;
        const seed_context = state.gptDecodeContext(2, 2);
        const hidden = try gpt_arch.hiddenForward(&target.cb, a, config, tokens[0..2], 1, 2, &seed_context);
        defer a.free(hidden);
        var activation = NativeGenerationPipeline.Gemma4MtpActivationState{ .allocator = a, .draft_cb = &assistant.cb };
        defer activation.deinit();
        activation.replaceHost(try a.dupe(f32, hidden[4..8]));
        var penalties = SamplingPenaltyState.init(false);
        defer penalties.deinit(a);
        var json: ?grammar_mod.JsonGrammar = null;
        var profile = MtpProfileStats{};
        var length: usize = 2;
        var total_matched: usize = 0;
        var corrections: usize = 0;
        while (length < 6) {
            const remaining = 6 - length;
            const before = length;
            const result = try target.speculativeDecodeGemma4Mtp(&assistant, &tokens, &length, &state, .{ .temperature = 0, .ignore_eos = true }, @min(@as(usize, 2), remaining), remaining, &penalties, null, &json, null, &activation, &profile);
            try std.testing.expect(result.accepted > 0 and result.accepted <= remaining);
            try std.testing.expectEqual(before + result.accepted, length);
            total_matched += result.matched_drafts;
            corrections += @intFromBool(result.correction_added);
            try activation.validateKvTokensInSync(&state, length);
            try std.testing.expectEqual(state.total_tokens, manager.tokenCount(state.sequence_id.?).?);
        }
        // Independent target-only forwards use their own state and the original
        // architecture entry, without any predictor or new round helper.
        var expected: [8]i64 = @splat(0);
        expected[1] = 1;
        var reference_state = NativeDecodeState.initContiguous(a);
        defer reference_state.deinit();
        try reference_state.notePrefill(2);
        for (2..6) |position| {
            const decode = reference_state.gptDecodeContext(position, position);
            const values = try gpt_arch.forward(&target.cb, a, config, expected[0..position], 1, position, &decode);
            defer a.free(values);
            expected[position] = @intCast(activations.argmax(values[(position - 1) * 4 ..][0..4]));
            try reference_state.appendGeneratedToken();
        }
        try std.testing.expectEqualSlices(i64, expected[0..6], tokens[0..6]);
        if (correction) try std.testing.expect(corrections > 0) else try std.testing.expect(total_matched > 0);
    }
}

test "production predictor verification failure rolls back actual reserved target rows without replacing seed activation" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var target_model: PreparedEmbeddingsTestModel = undefined;
    target_model.init(a);
    defer target_model.deinit(a);
    try populatePredictorRoundModel(&target_model, false, false);
    var assistant_model: PreparedEmbeddingsTestModel = undefined;
    assistant_model.init(a);
    defer assistant_model.deinit(a);
    try populatePredictorRoundModel(&assistant_model, true, false);
    const config = gpt_mod.Config{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .vocab_size = 4, .weight_tying = true, .norm_type = .rms_norm, .position_encoding = .rope };
    var assistant_config = config;
    assistant_config.gemma4_mtp_assistant = true;
    assistant_config.mtp_backbone_hidden_size = 4;
    var target = target_model.pipeline(a, config);
    var assistant = assistant_model.pipeline(a, assistant_config);
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 4, .store_cpu_bytes = false });
    var state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    try state.notePrefill(2);
    var tokens: [5]i64 = .{ 0, 1, 0, 0, 0 };
    var activation = NativeGenerationPipeline.Gemma4MtpActivationState{ .allocator = a, .draft_cb = &assistant.cb };
    defer activation.deinit();
    activation.replaceHost(try a.dupe(f32, &.{ 0, 1, 0, 0 }));
    const old_seed = activation.host.?.ptr;
    const Probe = struct {
        var calls: usize = 0;
        fn embedding(raw: *anyopaque, weight: ops.CT, ids: []const i64, total: usize, width: usize) !ops.CT {
            calls += 1;
            // The first target lookup belongs to the assistant's true target
            // embedding; the second is the real target verify after reservation.
            if (calls == 2) return error.InjectedPredictorVerifyFailure;
            return PreparedEmbeddingsTestModel.native_compute.vtable_impl.embeddingLookup(raw, weight, ids, total, width);
        }
    };
    Probe.calls = 0;
    var table = PreparedEmbeddingsTestModel.native_compute.vtable_impl;
    table.embeddingLookup = Probe.embedding;
    target.cb.vtable = &table;
    var penalties = SamplingPenaltyState.init(false);
    defer penalties.deinit(a);
    var json: ?grammar_mod.JsonGrammar = null;
    var profile = MtpProfileStats{};
    var length: usize = 2;
    try std.testing.expectError(error.InjectedPredictorVerifyFailure, target.speculativeDecodeGemma4Mtp(&assistant, &tokens, &length, &state, .{ .temperature = 0, .ignore_eos = true }, 1, 2, &penalties, null, &json, null, &activation, &profile));
    try std.testing.expectEqual(@as(usize, 2), Probe.calls);
    try std.testing.expectEqual(@as(usize, 2), length);
    try std.testing.expectEqual(@as(usize, 2), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 2), manager.tokenCount(state.sequence_id.?).?);
    try std.testing.expectEqual(old_seed, activation.host.?.ptr);
    try std.testing.expectEqualSlices(f32, &.{ 0, 1, 0, 0 }, activation.host.?);
}

test "model selection request projector fallback cannot reopen a replacement publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = "decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = ".antfly-download-complete.json", .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7}]}" });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const publication = try @import("../registry/managed_receipt.zig").publicationGeneration(a, io, root);
    const selected = @import("../registry/model_selection.zig").ResolvedModel{ .path = root, .publication = publication };
    try tmp.dir.writeFile(io, .{ .sub_path = ".antfly-download-complete.json", .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7}]}\n" });
    var pipeline: NativeGenerationPipeline = undefined;
    pipeline.model_dir = root;
    pipeline.io = io;
    pipeline.projector_store_error = null;
    pipeline.execution_control = selected.bind(InferenceExecutionControl{ .io = io });
    const path = try std.fs.path.join(a, &.{ root, "model.gguf" });
    defer a.free(path);
    try std.testing.expectError(error.ModelArtifactsChanging, pipeline.openRequestProjector(a, path));
    // Offline pipelines can supply only an absolute projector path. Deriving
    // its directory still enforces a supplied model-selection constraint.
    pipeline.model_dir = null;
    try std.testing.expectError(error.ModelArtifactsChanging, pipeline.openRequestProjector(a, path));
    pipeline.execution_control = null;
    pipeline.projector_store_error = error.ModelArtifactsChanging;
    try std.testing.expectError(error.ModelArtifactsChanging, pipeline.openRequestProjector(a, path));
    pipeline.projector_store_error = error.Cancelled;
    try std.testing.expectError(error.Cancelled, pipeline.openRequestProjector(a, path));
}

fn generationRequestFinishCase(a: std.mem.Allocator) !void {
    const model_runtime = graph_mod.model_runtime;
    const cleanup_mod = @import("../execution/cleanup_context.zig");
    const sink = @import("../execution/retirement_sink.zig");
    const Owner = @import("../execution/cleanup_owner.zig").Owner;
    const EpochOwner = struct {
        fn create() !Owner {
            var stable = try sink.Ref.create();
            errdefer stable.release();
            var held = try stable.enter();
            errdefer held.finish();
            const epoch = try held.retainEpoch();
            return .{ .retained_sink = stable, .guard = held, .owned_epoch = epoch };
        }
    };
    var cleanup = try EpochOwner.create();
    defer cleanup.finishAfterUnlock();
    const Probe = struct {
        expected: *const sink.Epoch,
        calls: usize = 0,
        armed: bool = false,
        closed: bool = false,
        pipeline: ?*NativeGenerationPipeline = null,
        value: model_runtime.ModelRuntime = undefined,
        fail_on_execute: ?anyerror = null,
        failure: ?anyerror = null,
        fn progress(raw: ?*anyopaque, value: execution_control_mod.Progress) void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (value.phase == .tokenizing and value.completed == 1) {
                const pipeline = self.pipeline orelse unreachable;
                const receiver = pipeline.request_finish orelse unreachable;
                receiver.receive(&self.value) catch |err| {
                    self.failure = err;
                };
            }
            if (value.phase == .executing) if (self.fail_on_execute) |err| {
                self.failure = err;
            };
        }
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.failure) |err| return err;
        }
        fn capabilities(_: *anyopaque) model_runtime.RuntimeCapabilities {
            return .{ .state_ownership = .runtime_owned_host_cache };
        }
        fn accepts(table: *const model_runtime.ModelRuntime.VTable) bool {
            return table == &vtable;
        }
        fn finish(raw: *anyopaque, current: cleanup_mod.Context) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(current.boundary == self.expected);
            try std.testing.expect(!self.closed);
            self.calls += 1;
            self.armed = false;
        }
        fn prefill(_: *anyopaque, _: std.mem.Allocator, _: model_runtime.PrefillRequest) !model_runtime.ModelOutput {
            return error.UnusedFinishFixtureRuntime;
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closed = true;
        }
        fn closeCurrent(raw: *anyopaque, _: cleanup_mod.Context) void {
            close(raw);
        }
        const services = model_runtime.ModelRuntime.ColdCleanupServices{ .accepts = accepts, .deinit = closeCurrent, .finish_request = finish };
        const vtable = model_runtime.ModelRuntime.VTable{ .prefill = prefill, .deinit = close, .capabilities = capabilities, .cold_cleanup_services = &services };
    };
    const probe = try a.create(Probe);
    defer a.destroy(probe);
    probe.* = .{ .expected = cleanup.epoch().? };
    probe.value = .{ .ptr = probe, .vtable = &Probe.vtable };
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    const decoder_fixture = @import("../execution/testing/decoder.zig");
    try decoder_fixture.populate(&model.store);
    // Both decoder output IDs must produce text so streaming cancellation is
    // actually exercised. Unknown and padding IDs lie outside its two-token output.
    const tokenizer_json =
        \\{"model":{"type":"WordPiece","unk_token":"[UNK]","continuing_subword_prefix":"##","vocab":{"world":0,"hello":1,"[UNK]":2,"[PAD]":3}},"pre_tokenizer":{"type":"Whitespace"},"decoder":{"type":"WordPiece","prefix":"##","cleanup":false},"added_tokens":[{"id":2,"content":"[UNK]","special":true},{"id":3,"content":"[PAD]","special":true}]}
    ;
    var tokenizer = try hf_tokenizer.HfTokenizer.loadFromBytes(a, tokenizer_json);
    defer tokenizer.deinitSelf();
    // Existing control callbacks exercise the invocation-local receiver only;
    // they never replace a numerical backend or claim an actual GPU frame.
    var cfg = decoder_fixture.config();
    cfg.eos_token_id = -1;
    var eager = model.pipeline(a, cfg);
    eager.prompt_override = "hello";
    eager.tokenizer = tokenizer.tokenizer();
    eager.return_raw_token_ids = true;
    var reference = try eager.generate(&.{.{ .role = "user", .content = "hello" }}, .{ .max_tokens = 2, .temperature = 0 });
    defer reference.deinit();
    try std.testing.expectEqual(@as(usize, 2), reference.token_ids.?.len);
    try std.testing.expect(reference.text.len > 0);
    const Stop = struct {
        calls: usize = 0,
        fn stream(raw: *anyopaque, _: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return false;
        }
    };
    for ([_]enum { length, eos, stream_stop, cancel, failure }{ .length, .eos, .stream_stop, .cancel, .failure }, 0..) |mode, index| {
        var pipeline = model.pipeline(a, cfg);
        pipeline.prompt_override = "hello";
        pipeline.tokenizer = tokenizer.tokenizer();
        pipeline.return_raw_token_ids = true;
        pipeline.execution_cleanup_owner = &cleanup;
        if (mode == .eos) pipeline.gpt_config.eos_token_id = reference.token_ids.?[0];
        var stop = Stop{};
        probe.pipeline = &pipeline;
        probe.failure = null;
        probe.fail_on_execute = if (mode == .failure) error.InjectedGenerationRequestFailure else if (mode == .cancel) error.Cancelled else null;
        pipeline.execution_control = .{ .ptr = probe, .check_fn = Probe.check, .progress = .{ .ptr = probe, .update_fn = Probe.progress }, .native_call_policy = .in_process };
        probe.armed = true;
        const result = if (mode == .stream_stop)
            pipeline.generateStreaming(&.{.{ .role = "user", .content = "hello" }}, .{ .max_tokens = 2, .temperature = 0 }, &stop, Stop.stream)
        else
            pipeline.generate(&.{.{ .role = "user", .content = "hello" }}, .{ .max_tokens = 2, .temperature = 0 });
        if (result) |value| {
            var output = value;
            defer output.deinit();
            if (mode == .failure or mode == .cancel) return error.ExpectedGenerationRequestFailure;
            if (mode == .length) {
                try std.testing.expectEqualStrings("length", output.finish_reason);
                try std.testing.expectEqualSlices(i32, reference.token_ids.?, output.token_ids.?);
            } else try std.testing.expectEqualStrings("stop", output.finish_reason);
            if (mode == .stream_stop) try std.testing.expectEqual(@as(usize, 1), stop.calls);
        } else |err| {
            const expected: anyerror = if (mode == .cancel) error.Cancelled else error.InjectedGenerationRequestFailure;
            if ((mode != .failure and mode != .cancel) or err != expected) return err;
        }
        try std.testing.expectEqual(index + 1, probe.calls);
        try std.testing.expect(!probe.armed and !probe.closed);
    }
}

test "generation invocation settles received runtime on EOS length streaming stop cancellation and error" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    try generationRequestFinishCase(std.testing.allocator);
}

test "generation invocation finish retains received runtime through allocation failure unwind" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, generationRequestFinishCase, .{});
}

test "decode continuation uses actual remaining count and model EOS policy" {
    var model = gpt_mod.Config{};
    model.eos_token_id = 2;
    model.extra_eos_token_ids_len = 3;
    model.extra_eos_token_ids[0..3].* = .{ 7, -1, 11 };
    for ([_]usize{ 1, 2, 32 }) |remaining| {
        const policy = decodeContinuation(&model, .{}, remaining);
        try policy.check();
        try std.testing.expectEqual(remaining == 1, policy.isLast());
        try std.testing.expect(policy.extra_stop_tokens.ptr == model.extra_eos_token_ids[0..3].ptr);
        for (0..16) |token| try std.testing.expectEqual(model.isEosToken(token), policy.stops(@intCast(token)));
        const ignore = decodeContinuation(&model, .{ .ignore_eos = true }, remaining);
        try std.testing.expectEqual(remaining == 1, ignore.isLast());
        for (0..16) |token| try std.testing.expect(!ignore.stops(@intCast(token)));
        try std.testing.expectEqual(@as(usize, 0), ignore.extra_stop_tokens.len);
    }
    try std.testing.expectError(error.InvalidDecodeContinuation, decodeContinuation(&model, .{}, 0).check());
}

test "native work trace digest authenticates signed i64 little endian IDs" {
    const signed = nativeWorkDigest(&.{ 1, 2, -1 });
    const empty = nativeWorkDigest(&.{});
    try std.testing.expectEqualStrings("fcc4cc05323d8851a676a44e87879ee41dff197698e6054d955b561c2bf62df6", &signed);
    try std.testing.expectEqualStrings("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", &empty);
}

test "native work coverage declines unsupported numerical or ownership scopes" {
    const ordinary = NativeWorkEligibility{ .backend = .cuda, .pure_greedy = true, .grammar = false, .speculation = false, .compiled = false, .checkpoint = false, .selected_kv = false, .positioned_batch = false, .prepared_other = false };
    try std.testing.expect(ordinary.supported());
    inline for (.{ "grammar", "speculation", "compiled", "checkpoint", "selected_kv", "positioned_batch", "prepared_other" }) |field| {
        var unsupported = ordinary;
        @field(unsupported, field) = true;
        try std.testing.expect(!unsupported.supported());
    }
    var non_greedy = ordinary;
    non_greedy.pure_greedy = false;
    try std.testing.expect(!non_greedy.supported());
    var other_backend = ordinary;
    other_backend.backend = .native;
    try std.testing.expect(!other_backend.supported());
    other_backend.backend = .metal;
    try std.testing.expect(!other_backend.supported());
}

test "execution batch phase metrics include coordinator backed direct prefill and decode fallback once" {
    const a = std.testing.allocator;
    const metrics = @import("antfly_readers").pipeline_metrics;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 0, 0, 0, 0, 1, 2, 3, 4 });
    try model.putWeight(a, "lm_head.weight", &.{ 2, 4 }, &.{ 1, 0, 0, 0, 0, 1, 0, 0 });
    var scheduler = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(a);
    defer scheduler.deinit();
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .vocab_size = 2, .num_hidden_layers = 0, .position_encoding = .rope });
    // The decode step makes the pipeline's plan.
    defer pipeline.deinit();
    pipeline.scheduler = &scheduler;
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 4 });
    var state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    const before = metrics.snapshot();
    const prefill = try pipeline.executePrefill(&.{ 1, 1 }, 2, 0, &state, .{ .max_tokens = 1 }, false, false, null);
    defer if (prefill.last_logits) |v| a.free(v);
    const after_prefill = metrics.snapshot();
    try std.testing.expectEqual(before.counts[@backingInt(metrics.Phase.prefill)] + 1, after_prefill.counts[@backingInt(metrics.Phase.prefill)]);
    try std.testing.expect(after_prefill.totals_ns[@backingInt(metrics.Phase.prefill)] > before.totals_ns[@backingInt(metrics.Phase.prefill)]);
    var tokens = [_]i64{ 1, 1, 0 };
    var len: usize = 2;
    var no_logits: ?[]f32 = null;
    var no_greedy: ?usize = null;
    var grammar: ?grammar_mod.JsonGrammar = null;
    var penalties = SamplingPenaltyState.init(false);
    defer penalties.deinit(a);
    var storage_request = try decoder_storage.SelectedRequest.begin(false, &pipeline.cb, pipeline.scheduler != null, &state, &pipeline.gpt_config, pipeline.kv_dtype, 0, false, &.{});
    defer storage_request.deinit();
    const result = try pipeline.standardDecode(&tokens, &len, &state, &storage_request, null, .{ .max_tokens = 1, .ignore_eos = true }, &no_logits, &no_greedy, &penalties, null, &grammar, null, 0, 1, 2, null, null, null, false);
    try std.testing.expectEqual(@as(usize, 1), result.tokens_generated);
    const after = metrics.snapshot();
    try std.testing.expectEqual(after_prefill.counts[@backingInt(metrics.Phase.decode)] + 1, after.counts[@backingInt(metrics.Phase.decode)]);
    try std.testing.expect(after.totals_ns[@backingInt(metrics.Phase.decode)] > after_prefill.totals_ns[@backingInt(metrics.Phase.decode)]);
}

test "model processor resampling rejects native projector mismatch" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const config = gpt_mod.Config{ .family = .qwen3_5, .vision_patch_size = 16, .vision_spatial_merge_size = 2, .vision_temporal_patch_size = 2 };
    for ([_]u8{ 0, 2, 3 }) |resample| {
        const json = try std.fmt.allocPrint(a, "{{\"image_processor\":{{\"resample\":{d},\"patch_size\":16,\"merge_size\":2,\"temporal_patch_size\":2,\"image_mean\":[0.5,0.5,0.5],\"image_std\":[0.5,0.5,0.5]}}}}", .{resample});
        defer a.free(json);
        try tmp.dir.writeFile(io, .{ .sub_path = "processor_config.json", .data = json });
        if (resample == 3) {
            const limits = try qwen3vl_projector.loadPreprocessorLimits(a, path, config, .metal);
            try std.testing.expect(limits.max_merged_tokens > 0);
        } else try std.testing.expectError(error.UnsupportedQwen2VlPreprocessorConfig, qwen3vl_projector.loadPreprocessorLimits(a, path, config, .metal));
    }
}

test "image decode admission planning credit follows the fallback image executor" {
    const media = NativeGenerationMediaAdmission{ .host_scratch_bytes = 4096 };
    try std.testing.expectEqual(@as(usize, 4096), fallbackImagePreparationBytes(.{ .family = .qwen3_5 }, null, media));
    try std.testing.expectEqual(@as(usize, 0), fallbackImagePreparationBytes(.{ .family = .qwen3_5 }, "external.gguf", media));
    for ([_]gpt_mod.ModelFamily{ .gemma, .qwen3_vl }) |family| {
        try std.testing.expectEqual(@as(usize, 0), fallbackImagePreparationBytes(.{ .family = family }, null, media));
    }
}

test "generation failure diagnostics retain active phase and bounded decode progress" {
    var trace = GenerationFailureTrace{ .enabled = true, .started_ns = 0, .phase_started_ns = 0 };
    trace.markAt(.prefill, 3 * std.time.ns_per_ms);
    trace.markAt(.decode, 13 * std.time.ns_per_ms);
    trace.decoded_tokens = 17;
    var buffer: [640]u8 = undefined;
    const line = try trace.format(&buffer, error.Timeout, 20 * std.time.ns_per_ms);
    for ([_][]const u8{ "error=Timeout", "phase=decode", "total_ms=20", "prompt_format_ms=3", "prefill_ms=10", "decode_ms=7", "decoded_tokens=17" }) |expected|
        try std.testing.expect(std.mem.indexOf(u8, line, expected) != null);
}

test "multimodal messages preserve implicit image and audio parts" {
    const a = std.testing.allocator;
    const messages = [_]Message{.{ .role = "user", .content = "describe", .image_bytes = &.{ "image-one", "image-two" }, .audio_bytes = &.{"audio-one"} }};
    const fallback = try formatMessages(a, &messages);
    defer a.free(fallback);
    try std.testing.expectEqualStrings("User: <start_of_image><start_of_image><|audio|>describe\n\nAssistant: ", fallback);
    var template = try ChatTemplate.init(a, "{% for m in messages %}{% for part in m.content %}{% if part.type == 'image' %}I{% elif part.type == 'audio' %}A{% else %}{{part.text}}{% endif %}{% endfor %}{% endfor %}", "", "", "", "");
    defer template.deinit();
    const actual = try template.applyWithOptions(a, &messages, .{});
    defer a.free(actual);
    try std.testing.expectEqualStrings("IIAdescribe", actual);
}

test "native generation dynamic media admission preserves the full context boundary" {
    const config = gpt_mod.Config{ .max_position_embeddings = 131072 };
    const messages = [_]Message{.{ .role = "user", .content = "describe", .video_bytes = "clip" }};
    try std.testing.expectEqual(@as(usize, 0), nativeGenerationPreliminaryMediaTokenAllowance(&messages, config));
    const allowance = nativeGenerationMediaTokenAllowance(&messages, config);
    try std.testing.expectEqual(@as(usize, 131040), try estimateNativeGenerationPromptTokenCount(130744, allowance, config, null, 32, 0));
    try std.testing.expectEqual(100 + allowance, try estimateNativeGenerationPromptTokenCount(100, allowance, config, null, 32, 0));
    try std.testing.expectEqual(@as(usize, 65504), try estimateNativeGenerationPromptTokenCount(65000, allowance, config, .{ .max_position_embeddings = 65536 }, 32, 0));
    try std.testing.expectError(error.PromptTooLong, estimateNativeGenerationPromptTokenCount(131041, allowance, config, null, 32, 0));
    // An exact expanded input still must fit; no truncation or spare output
    // token waiver accompanies the conservative pre-execution estimate.
    try validateNativeGenerationPromptTokenCount(131040, config, null, 32, 0);
    try std.testing.expectError(error.PromptTooLong, validateNativeGenerationPromptTokenCount(131041, config, null, 32, 0));
}

test "prompt lookup matches greedy IDs, stream and finish across KV pages" {
    if (comptime !build_options.enable_native) return;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    // "zero" and "one" both predict "one". The separate sequence
    // two -> three -> four -> zero tests EOS inside a verified suffix.
    try model.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try model.putWeight(a, "model.embed_tokens.weight", &.{ 5, 4 }, &.{
        1, 0, 0, 0,
        1, 0, 0, 0,
        0, 1, 0, 0,
        0, 0, 1, 0,
        0, 0, 0, 1,
    });
    try model.putWeight(a, "lm_head.weight", &.{ 5, 4 }, &.{
        0, 0, 0, 1,
        1, 0, 0, 0,
        0, 0, 0, 0,
        0, 1, 0, 0,
        0, 0, 1, 0,
    });
    const tokenizer_json =
        \\{"model":{"type":"WordPiece","unk_token":"[UNK]","continuing_subword_prefix":"##","vocab":{"zero":0,"one":1,"two":2,"three":3,"four":4,"[UNK]":5,"[PAD]":6}},"pre_tokenizer":{"type":"Whitespace"},"decoder":{"type":"WordPiece","prefix":"##","cleanup":false},"added_tokens":[{"id":5,"content":"[UNK]","special":true},{"id":6,"content":"[PAD]","special":true}]}
    ;
    var tokenizer = try hf_tokenizer.HfTokenizer.loadFromBytes(a, tokenizer_json);
    defer tokenizer.deinitSelf();
    const Stream = struct {
        bytes: std.ArrayList(u8) = .empty,
        stop: bool,
        fn cancelAfterTwo(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (std.mem.endsWith(u8, self.bytes.items, "one one")) return error.Cancelled;
        }
        fn emit(raw: *anyopaque, delta: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.bytes.appendSlice(std.testing.allocator, delta) catch return false;
            return !self.stop or !std.mem.endsWith(u8, self.bytes.items, "one one one");
        }
    };
    const Case = enum { miss, reject, partial, full, automatic, eos, stop, cancel, disabled, sampled, unsupported };
    for ([_]Case{ .miss, .reject, .partial, .full, .automatic, .eos, .stop, .cancel, .disabled, .sampled, .unsupported }) |case| {
        var reference: ?GenerationResult = null;
        defer if (reference) |*value| value.deinit();
        var baseline: Stream = .{ .stop = case == .stop };
        defer baseline.bytes.deinit(a);
        var actual: Stream = .{ .stop = case == .stop };
        defer actual.bytes.deinit(a);
        for ([_]bool{ false, true }) |enabled| {
            var manager = runtime.kv.manager.KvManager.init(a);
            defer manager.deinit();
            const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 4 });
            var state = NativeDecodeState.initPaged(a, &manager, pool, null);
            defer state.deinit();
            var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 5, .weight_tying = false, .norm_type = .rms_norm, .position_encoding = .rope, .eos_token_id = if (case == .eos) 0 else -1 });
            defer pipeline.deinit();
            pipeline.decode_state = &state;
            if (case == .unsupported) pipeline.decode_state = null;
            pipeline.tokenizer = tokenizer.tokenizer();
            pipeline.return_raw_token_ids = true;
            pipeline.prompt_override = switch (case) {
                .miss => "zero zero",
                .eos => "three four zero two",
                .automatic => "zero one one one one one one one one zero",
                .reject => "zero one zero",
                .partial => "zero one one zero zero",
                else => "zero one one one one one zero",
            };
            const config: GenerationConfig = .{
                .temperature = if (case == .sampled) 0.1 else 0,
                .top_k = 1,
                .max_tokens = if (case == .miss) 2 else 7,
                .prompt_lookup = enabled,
                .speculative_k = 4,
                .speculation_policy = if (case == .disabled) .off else if (case == .automatic) .auto else .force,
            };
            const stream = if (enabled) &actual else &baseline;
            const messages = [_]Message{.{ .role = "user", .content = "test" }};
            if (case == .cancel) {
                pipeline.execution_control = .{ .ptr = stream, .check_fn = Stream.cancelAfterTwo, .native_call_policy = .in_process };
                try std.testing.expectError(error.Cancelled, pipeline.generateStreaming(&messages, config, stream, Stream.emit));
                try std.testing.expectEqualStrings("one one", stream.bytes.items);
                try std.testing.expectEqual(@as(usize, 9), state.total_tokens);
                try std.testing.expectEqual(state.total_tokens, manager.tokenCount(state.sequence_id.?).?);
                continue;
            }
            var result = try pipeline.generateStreaming(&messages, config, stream, Stream.emit);
            if (!enabled) {
                reference = result;
                try std.testing.expect(result.speculative == null);
                continue;
            }
            defer result.deinit();
            try std.testing.expectEqualSlices(i32, reference.?.token_ids.?, result.token_ids.?);
            try std.testing.expectEqualStrings(reference.?.text, result.text);
            try std.testing.expectEqualStrings(reference.?.finish_reason, result.finish_reason);
            try std.testing.expectEqualStrings(baseline.bytes.items, actual.bytes.items);
            if (case != .unsupported) {
                try std.testing.expectEqual(result.prompt_tokens + result.token_ids.?.len, state.total_tokens);
                try std.testing.expectEqual(state.total_tokens, manager.tokenCount(state.sequence_id.?).?);
            }
            const stats = result.speculative.?;
            try std.testing.expectEqualStrings("prompt_lookup", stats.draft_source);
            switch (case) {
                .miss => try std.testing.expect(stats.lookup_attempts == 1 and stats.rounds == 0),
                .reject => try std.testing.expect(stats.correction_tokens > 0 and stats.rounds > 1),
                .partial => try std.testing.expect(stats.correction_tokens > 0 and stats.matched_draft_tokens > 0),
                .full => try std.testing.expect(stats.bonus_tokens > 0 and stats.matched_draft_tokens >= 4),
                .automatic => try std.testing.expect(stats.rounds == 1 and stats.matched_draft_tokens == 3),
                .eos => {
                    try std.testing.expectEqualStrings("stop", result.finish_reason);
                    try std.testing.expectEqualSlices(i32, &.{ 3, 4 }, result.token_ids.?);
                    try std.testing.expect(stats.rounds == 1 and stats.matched_draft_tokens == 1);
                },
                .stop => {
                    try std.testing.expectEqualStrings("stop", result.finish_reason);
                    try std.testing.expectEqual(@as(usize, 2), stats.matched_draft_tokens);
                    try std.testing.expectEqual(@as(usize, 3), result.token_ids.?.len);
                },
                .cancel => unreachable,
                .unsupported => try std.testing.expectEqualStrings("unsupported_cache", stats.fallback_reason.?),
                .disabled => try std.testing.expectEqualStrings("speculation_policy_off", stats.fallback_reason.?),
                .sampled => try std.testing.expectEqualStrings("non_greedy", stats.fallback_reason.?),
            }
        }
    }
}

test "prompt lookup preserves causal attention across rejected drafts and page reuse" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    const Fixture = @import("../execution/decoder_test_fixture.zig").Model;
    var model = try Fixture.init(a);
    defer model.data.deinitOwned();
    var compute = PreparedEmbeddingsTestModel.native_compute.NativeCompute.init(a, &model.data, null);
    defer compute.deinit();
    const tokenizer_json =
        \\{"model":{"type":"WordPiece","unk_token":"[UNK]","continuing_subword_prefix":"##","vocab":{"a":0,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7,"i":8,"j":9,"k":10,"l":11,"m":12,"n":13,"o":14,"p":15,"[UNK]":16,"[PAD]":17}},"pre_tokenizer":{"type":"Whitespace"},"decoder":{"type":"WordPiece","prefix":"##","cleanup":false},"added_tokens":[{"id":16,"content":"[UNK]","special":true},{"id":17,"content":"[PAD]","special":true}]}
    ;
    var tokenizer = try hf_tokenizer.HfTokenizer.loadFromBytes(a, tokenizer_json);
    defer tokenizer.deinitSelf();
    var reference: ?GenerationResult = null;
    defer if (reference) |*value| value.deinit();
    for ([_]u32{ 0, 1, 4, 16 }) |width| {
        var manager = runtime.kv.manager.KvManager.init(a);
        defer manager.deinit();
        const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 4 });
        var state = NativeDecodeState.initPaged(a, &manager, pool, null);
        defer state.deinit();
        var pipeline: NativeGenerationPipeline = .{
            .allocator = a,
            .cb = compute.computeBackend(),
            .gpt_config = Fixture.config(),
            .kv_dtype = .f32,
            .decode_state = &state,
            .tokenizer = tokenizer.tokenizer(),
            .prompt_override = "a b c d e f g h i j k l m n o p a b",
            .return_raw_token_ids = true,
        };
        defer pipeline.deinit();
        var result = try pipeline.generate(&.{.{ .role = "user", .content = "test" }}, .{
            .temperature = 0,
            .ignore_eos = true,
            .max_tokens = 48,
            .prompt_lookup = width != 0,
            .speculation_policy = .force,
            .speculative_k = width,
        });
        if (width == 0) {
            reference = result;
            continue;
        }
        defer result.deinit();
        try std.testing.expectEqualSlices(i32, reference.?.token_ids.?, result.token_ids.?);
        try std.testing.expectEqual(result.prompt_tokens + 48, manager.tokenCount(state.sequence_id.?).?);
        const stats = result.speculative.?;
        try std.testing.expect(stats.correction_tokens > 0 and stats.rounds > 1);
    }
}

test "prompt lookup force requires F16 paged KV for Gemma 4 decode rows" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    var pipeline = model.pipeline(a, .{
        .family = .gemma,
        .vocab_size = 262144,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_kv_shared_layers = 18,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
    });
    defer pipeline.deinit();
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const config: GenerationConfig = .{ .prompt_lookup = true, .temperature = 0, .speculation_policy = .force };
    for ([_]runtime.kv.pool.KvDType{ .fp8, .f16 }) |dtype| {
        pipeline.kv_dtype = dtype;
        const pool = try manager.addPool(.{ .backend = .native, .dtype = dtype, .page_size_tokens = 2, .num_kv_heads = 2, .head_dim = 256 });
        var state = NativeDecodeState.initPaged(a, &manager, pool, null);
        defer state.deinit();
        const reason = pipeline.promptLookupFallback(config, &state, 8, false, false);
        if (dtype == .f16) try std.testing.expect(reason == null) else try std.testing.expectEqualStrings("unsupported_cache", reason.?);
    }
}

test "prompt lookup rejects a model draft request even when no assistant was loaded" {
    if (comptime !build_options.enable_native) return;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    var pipeline = model.pipeline(a, .{});
    defer pipeline.deinit();
    try std.testing.expectError(error.ConflictingDraftSources, pipeline.generate(&.{}, .{ .prompt_lookup = true, .speculation_requested = true }));
}

test "prompt lookup and model verification errors restore the exact entry pages" {
    if (comptime !build_options.enable_native) return;
    const a = std.testing.allocator;
    var model: PreparedEmbeddingsTestModel = undefined;
    model.init(a);
    defer model.deinit(a);
    var pipeline = model.pipeline(a, .{ .family = .llama, .hidden_size = 4, .vocab_size = 2, .num_hidden_layers = 0, .position_encoding = .rope });
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 4 });
    var target = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer target.deinit();
    // A native round verifies through planned steps, whose state the
    // pipeline keeps until it ends.
    defer pipeline.deinit();
    target.cuda_request_replay_capacity = 8;
    try std.testing.expectEqualStrings("cuda_graph_replay", pipeline.promptLookupFallback(.{ .temperature = 0 }, &target, 8, false, false).?);
    target.cuda_request_replay_capacity = null;
    try target.notePrefill(4);
    var ids = [_]i64{ 1, 0, 0, 1, -1, -1, -1, -1 };
    var index: lookup.Index = .{};
    var probe: lookup.Probe = .{};
    var stats: SpeculativeDecodeStats = .{};
    try std.testing.expectError(error.MissingWeight, pipeline.lookupRound(&index, &probe, &stats, &ids, 4, &target, .{ .speculation_policy = .force }, 4));
    try std.testing.expectEqual(@as(usize, 4), target.total_tokens);
    try std.testing.expectEqual(@as(usize, 2), target.kvView().?.logical_block_count);
    try std.testing.expectEqual(@as(usize, 4), manager.tokenCount(target.sequence_id.?).?);

    // The model proposer must unwind its own state when only the target fails.
    var assistant: PreparedEmbeddingsTestModel = undefined;
    assistant.init(a);
    defer assistant.deinit(a);
    try assistant.putWeight(a, "model.norm.weight", &.{4}, &.{ 1, 1, 1, 1 });
    try assistant.putWeight(a, "model.embed_tokens.weight", &.{ 2, 4 }, &.{ 1, 0, 0, 0, 0, 1, 0, 0 });
    var draft = assistant.pipeline(a, .{ .family = .llama, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 2, .weight_tying = true, .norm_type = .rms_norm, .position_encoding = .rope });
    var draft_state = NativeDecodeState.initPaged(a, &manager, pool, null);
    defer draft_state.deinit();
    try draft_state.notePrefill(4);
    var penalties = SamplingPenaltyState.init(false);
    var grammar: ?grammar_mod.JsonGrammar = null;
    var length: usize = 4;
    try std.testing.expectError(error.MissingWeight, pipeline.speculativeDecode(&draft, &ids, &length, &target, &draft_state, .{}, 2, 4, &penalties, null, &grammar, null));
    try std.testing.expectEqual(@as(usize, 4), length);
    for ([_]*NativeDecodeState{ &target, &draft_state }) |state| {
        try std.testing.expectEqual(@as(usize, 4), state.total_tokens);
        try std.testing.expectEqual(@as(usize, 2), state.kvView().?.logical_block_count);
        try std.testing.expectEqual(@as(usize, 4), manager.tokenCount(state.sequence_id.?).?);
    }
}
