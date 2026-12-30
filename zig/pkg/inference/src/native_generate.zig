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

const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const httpx = @import("httpx");
const api = @import("inference_api");
const backends = @import("backends/backends.zig");
const metal_runtime = if (build_options.enable_metal) @import("backends/metal_runtime.zig") else struct {};
const decoder_gated_runtime = @import("backends/decoder_gated_runtime.zig");
const debug_timing = @import("debug_timing.zig");
const ops = @import("ops/ops.zig");
const gpt_arch = @import("architectures/gpt.zig");
const gemma4_runtime = @import("architectures/gemma4_runtime.zig");
const session_factory = @import("architectures/session_factory.zig");
const decoder_prefill = @import("execution/decoder_prefill.zig");
const generation = @import("pipelines/generation.zig");
const decoder_storage = @import("execution/decoder_storage.zig");
const graph_mod = @import("graph/root.zig");
const kernel_jit = graph_mod.kernel_jit;
const quant_matmul = @import("graph/quant_matmul.zig");
const model_manager_mod = @import("server/model_manager.zig");
const manifest_mod = @import("models/manifest.zig");
const gpt_mod = @import("models/gpt.zig");
const runtime = @import("runtime/root.zig");
const c_file = @import("util/c_file.zig");
const native_backend_choice = @import("native_backend_choice.zig");
const native_run_artifact = @import("native_run_artifact.zig");
const compiled_artifact = @import("compiled_artifact.zig");
const metal_generated_quant_stats = @import("metal_generated_quant_stats.zig");
const kernel_jit_profile_output = @import("kernel_jit_profile_output.zig");
const cuda_context = if (build_options.enable_cuda) @import("ops/cuda/context.zig") else struct {};
const hf_tokenizer = @import("inference_hf_tokenizer");
const sentencepiece = @import("inference_tokenizer").sentencepiece;
const tokenizer_mod = @import("inference_tokenizer");
const pjrt_lib = if (build_options.enable_pjrt) @import("pjrt") else struct {
    pub const pjrt = struct {
        pub const Client = struct {
            pub fn init(_: [:0]const u8) !@This() {
                return error.PjrtNotEnabled;
            }
            pub fn deinit(_: *@This()) void {}
        };
    };
};

const print = std.debug.print;
const BackendChoice = native_backend_choice.Choice;

const ExecutionMode = enum {
    eager,
    compiled,
};

const CompiledTarget = graph_mod.compiled_backend.AttachmentTarget;

fn debugGenerateSetup(comptime fmt: []const u8, args: anytype) void {
    if (!platform.env.getenvBool("ANTFLY_GEN_STAGE_DEBUG")) return;
    std.debug.print("generate-setup: " ++ fmt ++ "\n", args);
}

fn drainCudaGenerationProfiles(target_session: backends.Session, draft_session: ?backends.Session) void {
    if (comptime !build_options.enable_cuda) return;
    session_factory.drainCudaProfile(target_session);
    if (draft_session) |session| session_factory.drainCudaProfile(session);
}

fn shouldSkipAutoMtpDraftLoad(opts: Options, draft_cfg: gpt_mod.Config) bool {
    if (opts.speculation_policy != .auto) return false;
    if (!draft_cfg.gemma4_mtp_assistant) return false;
    if (opts.speculation_calibration == .none) return true;
    const requested_max_tokens: usize = @intCast(@max(opts.max_tokens, 1));
    return requested_max_tokens < generation.gemma4MtpAutoMinGenerationTokens();
}

/// Opted-in planned rounds of a Gemma 4 assistant take auto speculation on
/// their own (an adaptive draft length, down to plain planned greedy steps):
/// the unplanned rounds' auto gates do not skip loading the assistant.
fn adaptivePlannedRounds(draft_cfg: gpt_mod.Config) bool {
    return draft_cfg.gemma4_mtp_assistant and generation.plannedSpeculationOptIn() and
        std.mem.eql(u8, platform.env.getenv("ANTFLY_GPT_PLAIN_KV") orelse "", "1");
}

/// A Gemma 4 assistant on the planned route (`generation.plannedSpeculationRequested`)
/// drafts only as opted-in planned rounds; otherwise the request decodes as planned
/// greedy steps and the assistant is not loaded at all.
fn shouldSkipPlannedRouteDraftLoad(opts: Options, draft_cfg: gpt_mod.Config) bool {
    if (!draft_cfg.gemma4_mtp_assistant or generation.plannedSpeculationOptIn()) return false;
    if (opts.backend != .metal and opts.backend != .cuda) return false;
    if (!std.mem.eql(u8, platform.env.getenv("ANTFLY_GPT_PLAIN_KV") orelse "", "1")) return false;
    if (opts.temperature > 0 or opts.repetition_penalty != 1.0) return false;
    return opts.image_count == 0 and opts.audio_count == 0 and opts.video_path == null;
}

const Options = struct {
    model_dir: []const u8,
    prompt: []const u8,
    prompt_file: ?[]const u8 = null,
    image_paths: [8][]const u8 = @splat(""),
    image_count: usize = 0,
    video_path: ?[]const u8 = null,
    audio_paths: [8][]const u8 = @splat(""),
    audio_count: usize = 0,
    backend: BackendChoice = .auto,
    max_tokens: i32 = 128,
    temperature: f32 = 0,
    top_p: f32 = 0,
    top_k: i32 = 0,
    repetition_penalty: f32 = 1.0,
    prefill_chunk_size: usize = 0,
    draft_model: ?[]const u8 = null,
    prompt_lookup: bool = false,
    speculative_k: u32 = 4,
    speculation_policy: generation.SpeculationPolicy = .auto,
    /// Measurement: adaptive rounds start from zero acceptance, so the
    /// request alternates plain steps and probe rounds.
    speculation_plain_first: bool = false,
    /// Measurement: planned rounds one at a time (no pipelined next round).
    speculation_unpipelined: bool = false,
    speculation_calibration: generation.SpeculationCalibration = .none,
    no_chat_template: bool = false,
    enable_thinking: ?bool = null,
    print_finish_reason: bool = false,
    print_token_count: bool = false,
    print_token_ids: bool = false,
    print_prompt_token_ids: bool = false,
    print_prompt: bool = false,
    print_chat_template_status: bool = false,
    print_timing: bool = false,
    debug_mtp: bool = false,
    debug_gemma4_target: bool = false,
    disable_gemma_embedding_scale: bool = false,
    host_budget_mb: usize = 0,
    backend_budget_mb: usize = 0,
    combined_budget_mb: usize = 0,
    kv_budget_mb: usize = 0,
    scratch_budget_mb: usize = 0,
    a4b_residency_mode: ops.A4bResidencyMode = .auto,
    a4b_memory_budget_mb: u32 = 0,
    a4b_kv_budget_mb: u32 = 0,
    a4b_scratch_reserve_mb: u32 = 0,
    a4b_load_strategy: ops.A4bLoadStrategy = .auto,
    a4b_load_workers: u8 = 0,
    a4b_load_staging_mb: u32 = 0,
    a4b_prepared_pack: ops.A4bPreparedPackMode = .auto,
    a4b_drop_host_cache_after_load: bool = false,
    a4b_options_explicit: bool = false,
    raw_prompt: bool = false,
    no_bos: bool = false,
    raw_decode_bench: bool = false,
    pipeline_stage: ?[2]u16 = null,
    stage_expected_gguf: ?[]const u8 = null,
    stage_forwarded_prompt: bool = false,
    stage_device_kv: enum { automatic, text, media } = .automatic,
    ignore_eos: bool = false,
    cache_dtype: ?[]const u8 = null,
    cache_compaction_ratio: ?f32 = null,
    mode: ?ExecutionMode = null,
    compiled_target: ?CompiledTarget = null,
    artifact_dir: ?[]const u8 = null,
    server_url: ?[]const u8 = null,
    require_server: bool = false,
    stream: bool = false,
    json_timing_path: ?[]const u8 = null,
    qwen3vl_parity_json_path: ?[]const u8 = null,
    qwen3vl_parity_patch_path: ?[]const u8 = null,
    qwen3vl_parity_logits_path: ?[]const u8 = null,
    kernel_jit: kernel_jit.Config = .{},
    kernel_jit_options_explicit: bool = false,
    kernel_jit_mode_explicit: bool = false,
    kernel_jit_profile_out: ?[]const u8 = null,
    kernel_jit_draft_profile_out: ?[]const u8 = null,
    kernel_jit_draft_qualified_profile: ?[]const u8 = null,
};

fn kernelJitProfileOutputPathsAlias(io: std.Io, left: []const u8, right: []const u8) !bool {
    if (!std.mem.eql(u8, std.fs.path.basename(left), std.fs.path.basename(right))) return false;

    var left_parent_buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const left_parent_len = try std.Io.Dir.cwd().realPathFile(
        io,
        std.fs.path.dirname(left) orelse ".",
        &left_parent_buffer,
    );
    var right_parent_buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const right_parent_len = try std.Io.Dir.cwd().realPathFile(
        io,
        std.fs.path.dirname(right) orelse ".",
        &right_parent_buffer,
    );
    return std.mem.eql(
        u8,
        left_parent_buffer[0..left_parent_len],
        right_parent_buffer[0..right_parent_len],
    );
}

fn validateKernelJitOptions(io: std.Io, opts: Options) !kernel_jit.Config {
    var config = opts.kernel_jit;
    const draft_profile_requested = opts.kernel_jit_draft_profile_out != null or
        opts.kernel_jit_draft_qualified_profile != null;
    if (draft_profile_requested and opts.draft_model == null) {
        return error.KernelJitDraftProfileRequiresDraftModel;
    }
    const capture_requested = opts.kernel_jit_profile_out != null or
        opts.kernel_jit_draft_profile_out != null;
    if (opts.kernel_jit_profile_out != null and
        opts.kernel_jit_draft_profile_out != null and
        try kernelJitProfileOutputPathsAlias(io, opts.kernel_jit_profile_out.?, opts.kernel_jit_draft_profile_out.?))
    {
        return error.KernelJitTargetDraftProfileOutputConflict;
    }
    const qualified_profile_requested = config.qualified_profile_path != null or
        opts.kernel_jit_draft_qualified_profile != null;
    config.mode = try kernel_jit.resolveProfileCaptureMode(
        config.mode,
        opts.kernel_jit_mode_explicit,
        capture_requested,
        qualified_profile_requested,
    );
    config.profile_capture_only = capture_requested;
    try kernel_jit.validateMetalProfileBackend(
        opts.backend == .metal and build_options.enable_metal,
        capture_requested,
        qualified_profile_requested,
    );
    try config.validate();
    return config;
}

fn draftKernelJitConfig(
    target: kernel_jit.Config,
    qualified_profile_path: ?[]const u8,
    profile_capture_requested: bool,
) !kernel_jit.Config {
    var config = target;
    config.qualified_profile_path = qualified_profile_path;
    config.profile_capture_only = profile_capture_requested;
    // The target and draft have independent qualification contracts. Required
    // target activation must not make an unprofiled draft component fail just
    // because the draft has no eligible quantized routes. Supplying a draft
    // profile keeps required mode fail-closed for that component.
    if (!profile_capture_requested and qualified_profile_path == null and config.mode.failClosed()) {
        config.mode = .off;
    }
    try config.validate();
    return config;
}

fn hasLocalKernelJitOptions(opts: Options) bool {
    const defaults = kernel_jit.Config{};
    return opts.kernel_jit_options_explicit or
        opts.kernel_jit_profile_out != null or
        opts.kernel_jit_draft_profile_out != null or
        opts.kernel_jit_draft_qualified_profile != null or
        opts.kernel_jit.mode != defaults.mode or
        opts.kernel_jit.cache_dir != null or
        opts.kernel_jit.qualified_profile_path != null or
        opts.kernel_jit.profile_capture_only != defaults.profile_capture_only or
        opts.kernel_jit.max_cache_bytes_mb != defaults.max_cache_bytes_mb or
        opts.kernel_jit.preload_budget_ms != defaults.preload_budget_ms;
}

fn selectedServerUrl(opts: Options, ambient_server_url: ?[]const u8) ?[]const u8 {
    if (opts.server_url) |url| return url;
    if (opts.prompt_lookup or hasLocalKernelJitOptions(opts)) return null;
    return ambient_server_url;
}

fn writeKernelJitWorkloadProfile(
    allocator: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    session: backends.Session,
    requested_tokens: u64,
    effective_tokens: u64,
    mtp_k: ?u32,
) !void {
    if (comptime !build_options.enable_metal) return error.MetalWorkloadProfileUnavailable;
    var capture = (try session_factory.endMetalWorkloadProfile(session, allocator, true)) orelse
        return error.MetalWorkloadProfileUnavailable;
    defer capture.deinit();
    const report = capture.report(.{
        .requested_tokens = requested_tokens,
        .effective_tokens = effective_tokens,
        .batch = 1,
        .mtp_k = mtp_k,
    });
    try kernel_jit_profile_output.writeFile(allocator, io, path, report);
    kernel_jit_profile_output.logWriteSummary(path, report);
}

fn shouldSkipMetalAutoDraftLoadWithGate(opts: Options, draft_is_gemma4_mtp: bool, metal_auto_enabled: bool) bool {
    return opts.backend == .metal and
        opts.speculation_policy == .auto and
        (!draft_is_gemma4_mtp or !metal_auto_enabled);
}

fn shouldSkipMetalAutoDraftLoad(opts: Options, draft_is_gemma4_mtp: bool) bool {
    return shouldSkipMetalAutoDraftLoadWithGate(opts, draft_is_gemma4_mtp, generation.gemma4MtpMetalAutoEnabled());
}

fn validateCacheCompactionOption(ratio: ?f32) !void {
    const value = ratio orelse return;
    try (runtime.kv.compaction.CompactionConfig{ .target_ratio = value }).validate();
    return error.KvStorageCompactionNotSupported;
}

/// How `antfly inference generate` runs a decoder request on a loaded
/// session: the prepared Metal runtime, an explicit compiled partition, or
/// the eager route. The dev CLI's `gpt generate` takes the same selection,
/// prewarm and KV pool, so both decode through one route.
pub const GenerationRoute = struct {
    automatic_prepared_runtime: bool,
    explicit_partition_backend: ?ops.BackendKind,
    compiled_attachment_target: CompiledTarget,
    graph_mode: bool,

    pub const Request = struct {
        backend: BackendChoice = .auto,
        mode: ?ExecutionMode = null,
        compiled_target: ?CompiledTarget = null,
        /// The requested KV dtype; null takes the session's recommendation.
        cache_dtype: ?runtime.kv.pool.KvDType = null,
        prompt_cache_enabled: bool = false,
        speculation_requested: bool = false,
        has_draft: bool = false,
    };

    pub fn select(session: backends.Session, gpt_config: gpt_mod.Config, request: Request) GenerationRoute {
        // Qualified prepared native execution shares the same pipeline for text and
        // media. Explicit modes and diagnostic live execution keep their policies.
        const compiled_mode_requested = if (request.mode) |mode| mode == .compiled else false;
        const automatic_prepared_runtime = build_options.enable_metal and session.backend() == .metal and
            request.mode == null and request.compiled_target == null and
            platform.env.getenv("ANTFLY_METAL_DUMP_GENERATE_LOGITS_F32") == null and
            platform.env.getenv("ANTFLY_METAL_TEACHER_FORCE_TOKEN_IDS") == null and
            @import("execution/decoder_routes.zig").prefersPreparedMediaRuntime(gpt_config, request.cache_dtype orelse session_factory.recommendedKvDTypeForSession(session, .metal)) and graph_mod.metal_executor.supportsSession(session) and !forcePrefillHostLogits() and
            !request.prompt_cache_enabled and !request.speculation_requested and !request.has_draft and
            (request.backend == .auto or request.backend == .metal);
        const explicit_partition_backend = blk: {
            const requested = native_backend_choice.compiledPartitionBackendForMode(
                request.backend,
                compiled_mode_requested,
            );
            if (requested) |backend| break :blk backend;
            if (automatic_prepared_runtime) break :blk ops.BackendKind.metal;
            if (compiled_mode_requested and request.backend == .auto and build_options.enable_metal and session.backend() == .metal) {
                break :blk ops.BackendKind.metal;
            }
            break :blk @as(?ops.BackendKind, null);
        };
        const compiled_attachment_target: CompiledTarget = request.compiled_target orelse blk: {
            if (automatic_prepared_runtime or explicit_partition_backend == .pjrt or (compiled_mode_requested and explicit_partition_backend == .metal)) break :blk .whole_model;
            break :blk .partitioned;
        };
        return .{
            .automatic_prepared_runtime = automatic_prepared_runtime,
            .explicit_partition_backend = explicit_partition_backend,
            .compiled_attachment_target = compiled_attachment_target,
            .graph_mode = native_backend_choice.forcesGraphMode(request.backend) or
                automatic_prepared_runtime or compiled_mode_requested or graphModeEnabled(),
        };
    }

    /// Prepares the shared Metal decoder runtime (its weight slots) for a
    /// whole-model text route; a failure leaves the first request to do it.
    pub fn prewarm(self: GenerationRoute, allocator: std.mem.Allocator, session: backends.Session, gpt_config: gpt_mod.Config, model_dir: []const u8, request: struct { has_draft: bool = false, media: bool = false }) void {
        if (build_options.enable_metal and
            self.graph_mode and
            self.explicit_partition_backend == .metal and
            self.compiled_attachment_target == .whole_model and
            !request.has_draft and !request.media and
            graph_mod.metal_executor.supportsSession(session))
        {
            _ = graph_mod.metal_executor.prewarmSharedDecoderRuntime(allocator, session, gpt_config) catch |err| {
                std.log.warn("metal decoder-runtime prewarm failed for {s}: {s}", .{ model_dir, @errorName(err) });
            };
        }
    }

    /// The KV pool this route decodes with: a backend-owned (PJRT) or
    /// whole-model Metal route keeps no host copy.
    pub fn poolPlan(self: GenerationRoute, backend: runtime.kv.pool.BackendKind, dtype: runtime.kv.pool.KvDType, gpt_config: *const gpt_mod.Config) runtime.kv.pool.KvPoolConfig {
        var plan = decoder_storage.generationPoolPlan(backend, dtype, gpt_config);
        if (self.explicit_partition_backend == .pjrt or (self.explicit_partition_backend == .metal and self.compiled_attachment_target == .whole_model)) plan.store_cpu_bytes = false;
        return plan;
    }
};

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (generateHelpRequested(args)) {
        printUsage();
        return;
    }
    for (args) |arg| {
        if (std.mem.eql(u8, arg, "--a4b-worker")) {
            return @import("a4b_pipeline_launcher.zig").generate(allocator, io, args);
        }
    }
    var opts = try parseArgs(args);
    const file_prompt = if (opts.prompt_file) |path| try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(16 * 1024 * 1024)) else null;
    defer if (file_prompt) |bytes| allocator.free(bytes);
    if (file_prompt) |bytes| opts.prompt = bytes;
    try validateVideoOptions(opts);
    const jit_config = try validateKernelJitOptions(io, opts);
    try validateCacheCompactionOption(opts.cache_compaction_ratio);
    try native_backend_choice.validate(opts.backend);
    if (opts.raw_decode_bench and (opts.image_count > 0 or opts.audio_count > 0 or opts.video_path != null)) return error.RawDecodeBenchRequiresTextOnly;
    if (opts.raw_decode_bench and opts.draft_model != null and opts.speculation_policy != .off) return error.RawDecodeBenchSpeculationUnsupported;
    if (opts.raw_decode_bench and opts.stream) return error.RawDecodeBenchStreamingUnsupported;
    const stage_media = opts.pipeline_stage != null and (opts.video_path != null or opts.image_count != 0);
    if (opts.stage_expected_gguf != null and !stage_media) return error.InvalidArguments;
    if (opts.stage_device_kv != .automatic and
        (opts.pipeline_stage == null or opts.pipeline_stage.?[0] == 0 or (opts.stage_device_kv == .media) != stage_media))
        return error.InvalidArguments;
    if (opts.stage_forwarded_prompt and (!stage_media or opts.pipeline_stage.?[0] == 0)) return error.InvalidArguments;
    if (opts.pipeline_stage != null and (opts.backend != .metal or opts.mode != .eager or opts.max_tokens < 1 or
        opts.temperature != 0 or !opts.ignore_eos or (stage_media and opts.raw_prompt) or opts.draft_model != null or
        opts.stream or opts.raw_decode_bench or opts.server_url != null or opts.require_server or
        opts.audio_count != 0))
        return error.InvalidArguments;
    const require_server = requireWarmServer(opts);
    if (selectedServerUrl(opts, platform.env.getenv("ANTFLY_INFERENCE_SERVER_URL"))) |server_url| {
        if (opts.pipeline_stage != null) return error.InvalidArguments;
        if (opts.video_path != null) return error.VideoRequiresLocalBackend;
        if (opts.raw_decode_bench) return error.RawDecodeBenchRequiresLocalBackend;
        var server_opts = opts;
        server_opts.server_url = server_url;
        if (defaultServerModelName(opts.model_dir)) |model_name| server_opts.model_dir = model_name;
        return try runServerGenerate(allocator, io, server_opts, false);
    }
    if (require_server) {
        if (!serverGenerateSupportsOptions(opts)) return error.UnsupportedServerGenerateOption;
        return error.WarmInferenceServerUnavailable;
    }

    if (try selectsDiffusionGemma(allocator, opts.model_dir)) return runDiffusionText(allocator, io, opts);

    var preflight_draft_gpt_config: ?gpt_mod.Config = null;
    const effective_draft_model = if (opts.speculation_policy == .off) null else if (opts.backend == .metal or opts.backend == .cuda) blk: {
        const draft_model_dir = opts.draft_model orelse break :blk null;
        const metal_auto = opts.backend == .metal and opts.speculation_policy == .auto;
        // Outside Metal auto the draft's config only decides the planned
        // route; a draft it cannot read is loaded as before.
        var draft_manifest = manifest_mod.loadFromDir(allocator, draft_model_dir) catch |err| if (metal_auto) return err else break :blk draft_model_dir;
        defer draft_manifest.deinit();
        const draft_cfg = session_factory.loadGptConfigFromModelDir(allocator, draft_model_dir, draft_manifest) catch |err| if (metal_auto) return err else break :blk draft_model_dir;
        if ((metal_auto and !adaptivePlannedRounds(draft_cfg) and (shouldSkipAutoMtpDraftLoad(opts, draft_cfg) or shouldSkipMetalAutoDraftLoad(opts, draft_cfg.gemma4_mtp_assistant))) or
            shouldSkipPlannedRouteDraftLoad(opts, draft_cfg))
        {
            preflight_draft_gpt_config = draft_cfg;
            break :blk null;
        }
        break :blk draft_model_dir;
    } else opts.draft_model;
    const started_at = std.Io.Timestamp.now(io, .awake);

    const local_video_path = if (opts.stage_forwarded_prompt) null else opts.video_path;
    const local_image_count = if (opts.stage_forwarded_prompt) 0 else opts.image_count;
    const loaded_video = if (local_video_path) |path| try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(256 * 1024 * 1024)) else null;
    defer if (loaded_video) |bytes| allocator.free(bytes);
    var loaded_images = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (loaded_images.items) |image_bytes| allocator.free(image_bytes);
        loaded_images.deinit(allocator);
    }
    var loaded_audio = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (loaded_audio.items) |audio_bytes| allocator.free(audio_bytes);
        loaded_audio.deinit(allocator);
    }
    var message_images = std.ArrayListUnmanaged([]const u8).empty;
    defer message_images.deinit(allocator);
    var message_audio = std.ArrayListUnmanaged([]const u8).empty;
    defer message_audio.deinit(allocator);
    var content_parts = std.ArrayListUnmanaged(generation.Message.ContentPart).empty;
    defer content_parts.deinit(allocator);

    for (0..local_image_count) |idx| {
        const image_bytes = try std.Io.Dir.cwd().readFileAlloc(io, opts.image_paths[idx], allocator, .limited(std.math.maxInt(usize)));
        try loaded_images.append(allocator, image_bytes);
        try message_images.append(allocator, image_bytes);
        try content_parts.append(allocator, .{ .image = idx });
    }
    for (0..opts.audio_count) |idx| {
        const audio_bytes = try std.Io.Dir.cwd().readFileAlloc(io, opts.audio_paths[idx], allocator, .limited(std.math.maxInt(usize)));
        try loaded_audio.append(allocator, audio_bytes);
        try message_audio.append(allocator, audio_bytes);
        try content_parts.append(allocator, .{ .audio = idx });
    }
    if ((local_image_count > 0 or opts.audio_count > 0) and opts.prompt.len > 0) {
        try content_parts.append(allocator, .{ .text = opts.prompt });
    }

    const message_image_slice: ?[]const []const u8 = if (message_images.items.len > 0)
        try allocator.dupe([]const u8, message_images.items)
    else
        null;
    defer if (message_image_slice) |slice| allocator.free(slice);
    const message_audio_slice: ?[]const []const u8 = if (message_audio.items.len > 0)
        try allocator.dupe([]const u8, message_audio.items)
    else
        null;
    defer if (message_audio_slice) |slice| allocator.free(slice);
    const content_part_slice: ?[]const generation.Message.ContentPart = if (content_parts.items.len > 0)
        try allocator.dupe(generation.Message.ContentPart, content_parts.items)
    else
        null;
    defer if (content_part_slice) |slice| allocator.free(slice);

    const messages = [_]generation.Message{
        .{
            .role = "user",
            .content = opts.prompt,
            .image_bytes = message_image_slice,
            .video_bytes = loaded_video,
            .audio_bytes = message_audio_slice,
            .content_parts = content_part_slice,
        },
    };

    var config = generation.GenerationConfig{
        .max_tokens = opts.max_tokens,
        .temperature = opts.temperature,
        .top_p = opts.top_p,
        .top_k = opts.top_k,
        .repetition_penalty = opts.repetition_penalty,
        .prefill_chunk_size = opts.prefill_chunk_size,
        .draft_model = effective_draft_model,
        .prompt_lookup = opts.prompt_lookup,
        .speculative_k = opts.speculative_k,
        .speculation_requested = opts.draft_model != null and opts.speculation_policy != .off,
        .speculation_policy = opts.speculation_policy,
        .speculation_plain_first = opts.speculation_plain_first,
        .speculation_unpipelined = opts.speculation_unpipelined,
        .speculation_calibration = opts.speculation_calibration,
        .cache_compaction_ratio = opts.cache_compaction_ratio,
        .ignore_eos = opts.ignore_eos,
        .enable_thinking = opts.enable_thinking,
        .qwen3vl_parity_json_path = opts.qwen3vl_parity_json_path,
        .qwen3vl_parity_patch_path = opts.qwen3vl_parity_patch_path,
        .qwen3vl_parity_logits_path = opts.qwen3vl_parity_logits_path,
    };

    const artifact_backend = switch (opts.backend) {
        .xla => "xla",
        else => null,
    };
    if (artifact_backend != null and (opts.compiled_target == .partitioned or opts.raw_decode_bench or effective_draft_model != null or opts.video_path != null or opts.image_count != 0 or opts.audio_count != 0)) {
        print("error: bounded XLA generation requires whole-model executable artifacts and text-only generation without a draft model\n", .{});
        return error.UnsupportedPjrtFeature;
    }
    const resolved_artifact_dir = if (artifact_backend != null)
        if (opts.artifact_dir) |artifact_dir|
            try allocator.dupe(u8, artifact_dir)
        else
            try compiled_artifact.defaultArtifactDirForModel(allocator, opts.model_dir, artifact_backend.?)
    else
        null;
    defer if (resolved_artifact_dir) |path| allocator.free(path);

    var session_manager = backends.SessionManager.initWithIo(allocator, io);
    // A command-line run owns its process: uninterruptible native calls (the
    // Gemma 4 A4B runtime) run in it, as `read`, `embed` and `transcribe` do.
    session_manager.native_call_policy = .in_process;
    session_manager.process_termination_available = false;
    session_manager.load_inkling2_draft = !opts.prompt_lookup;
    configureBackendPreference(&session_manager, opts.backend);
    session_manager.a4b_inference_request = a4bInferenceRequest(opts);
    session_manager.kernel_jit = jit_config;
    session_manager.kernel_jit_load_context = .startup_preload;

    try native_backend_choice.validateRequiredCompiledBackend(
        &session_manager,
        if (artifact_backend != null) .pjrt else null,
    );

    var load_resources = try model_manager_mod.ModelManager.SharedResources.init(allocator, try budgetOverrides(opts).toByteLimits());
    defer load_resources.deinit();
    var model_manager = model_manager_mod.ModelManager.init(allocator, session_manager);
    defer model_manager.deinit();
    var load_budget = ModelLoadBudget{ .allocator = allocator, .io = io, .options = opts, .resources = &load_resources };
    try load_budget.configure(&model_manager);

    var draft_session_manager = backends.SessionManager.initWithIo(allocator, io);
    draft_session_manager.native_call_policy = .in_process;
    draft_session_manager.process_termination_available = false;
    configureBackendPreference(&draft_session_manager, opts.backend);
    const draft_jit_config = try draftKernelJitConfig(
        jit_config,
        opts.kernel_jit_draft_qualified_profile,
        opts.kernel_jit_draft_profile_out != null,
    );
    draft_session_manager.kernel_jit = draft_jit_config;
    draft_session_manager.kernel_jit_load_context = .startup_preload;
    var draft_model_manager = model_manager_mod.ModelManager.init(allocator, draft_session_manager);
    defer draft_model_manager.deinit();
    try load_budget.configure(&draft_model_manager);

    generation.gemma4_mtp_debug_override = opts.debug_mtp;
    debugGenerateSetup("load model begin dir={s}", .{opts.model_dir});
    const model = load: {
        // Let CPU model discovery and admission run during cold CUDA startup.
        // Hold the primary-context reference until the session has acquired its
        // own. Joining here also fences failed loads before driver teardown.
        const WarmContext = if (build_options.enable_cuda) cuda_context.CudaContext else void;
        var pending_context: ?std.Io.Future(?WarmContext) = null;
        if (comptime build_options.enable_cuda) {
            const host = @import("builtin").target;
            const overlap_default = host.os.tag == .linux and host.cpu.arch == .aarch64 and
                opts.raw_prompt and std.mem.endsWith(u8, opts.model_dir, ".gguf");
            if (opts.backend == .cuda and platform.env.getenvBoolDefault(
                "ANTFLY_INFERENCE_CUDA_OVERLAP_CONTEXT_INIT",
                overlap_default,
            )) {
                pending_context = io.concurrent(warmInitCudaBeforeLargeModelScan, .{opts.backend}) catch null;
            }
        }
        var warm_context = if (pending_context == null) warmInitCudaBeforeLargeModelScan(opts.backend) else null;
        defer if (build_options.enable_cuda) {
            if (pending_context) |*pending| warm_context = pending.await(io);
            if (warm_context) |*ctx| ctx.deinit();
        };
        break :load model_manager.loadFromDir(opts.model_dir) catch |err| {
            debugGenerateSetup("load model failed err={s}", .{@errorName(err)});
            print("error: failed to load model {s} with backend {s}: {s}\n", .{ opts.model_dir, @tagName(opts.backend), @errorName(err) });
            return err;
        };
    };
    debugGenerateSetup("load model done backend={s}", .{@tagName(model.session.backend())});
    const loaded_model_at = std.Io.Timestamp.now(io, .awake);
    if (comptime build_options.enable_cuda) {
        const Qwen4 = @import("architectures/qwen4_session.zig");
        const Inkling = @import("architectures/inkling2_session.zig");
        if (Qwen4.Runtime.fromSession(model.session)) |resident|
            return runResidentGenerate(Qwen4.Pipeline, allocator, io, opts, model, resident, &messages, config, started_at, loaded_model_at);
        if (Inkling.Runtime.fromSession(model.session)) |resident|
            return runResidentGenerate(Inkling.Pipeline, allocator, io, opts, model, resident, &messages, config, started_at, loaded_model_at);
    }
    var gpt_config = session_factory.getGptConfig(model.session) orelse return error.InvalidModelForGeneration;
    if (opts.disable_gemma_embedding_scale and gpt_config.family == .gemma) {
        gpt_config.disable_token_embedding_scale = true;
    }
    const tokenizer = model.getTokenizer();
    if (effective_draft_model != null and (opts.image_count > 0 or opts.audio_count > 0 or opts.video_path != null)) {
        return error.MultimodalSpeculativeDecodingNotSupported;
    }
    var draft_gpt_config = preflight_draft_gpt_config;
    const draft_model = if (effective_draft_model) |draft_model_dir| blk: {
        if (opts.speculation_policy == .auto) {
            var draft_manifest = try manifest_mod.loadFromDir(allocator, draft_model_dir);
            defer draft_manifest.deinit();
            const draft_cfg = try session_factory.loadGptConfigFromModelDir(allocator, draft_model_dir, draft_manifest);
            if (!adaptivePlannedRounds(draft_cfg) and (shouldSkipAutoMtpDraftLoad(opts, draft_cfg) or shouldSkipMetalAutoDraftLoad(opts, draft_cfg.gemma4_mtp_assistant))) {
                draft_gpt_config = draft_cfg;
                break :blk null;
            }
        }
        debugGenerateSetup("load draft model begin dir={s}", .{draft_model_dir});
        const loaded = draft_model_manager.loadFromDir(draft_model_dir) catch |err| {
            debugGenerateSetup("load draft model failed err={s}", .{@errorName(err)});
            return err;
        };
        debugGenerateSetup("load draft model done backend={s}", .{@tagName(loaded.session.backend())});
        const draft_cfg = session_factory.getGptConfig(loaded.session) orelse return error.InvalidDraftModelForGeneration;
        try validateDraftTokenizerCompatibility(tokenizer, loaded.getTokenizer(), gpt_config, draft_cfg);
        draft_gpt_config = draft_cfg;
        break :blk loaded;
    } else null;

    const apply_chat_template = !opts.raw_prompt and !opts.no_chat_template and model.chat_tmpl != null;
    const rendered_prompt = if (opts.raw_prompt)
        try allocator.dupe(u8, opts.prompt)
    else if (apply_chat_template)
        try model.chat_tmpl.?.applyWithOptions(allocator, &messages, .{
            .enable_thinking = opts.enable_thinking,
        })
    else
        try generation.formatMessages(allocator, &messages);
    defer allocator.free(rendered_prompt);
    const prompt_projector = if (generation.needsAudioProjectorMetadata(&messages)) try model.ensureProjectorStore() else null;
    var transport_inspection = @import("pipelines/gemma4_video.zig").transportInspection(allocator);
    defer transport_inspection.deinit();
    var prompt_media_admission = try generation.nativeGenerationMediaAdmissionWithInspection(
        allocator,
        opts.model_dir,
        &messages,
        gpt_config,
        @import("architectures/qwen3vl_projector.zig").AdmissionBackend.forBackend(model.session.backend()),
        if (prompt_projector) |store| &store.gguf.parsed else null,
        .{},
        &transport_inspection,
    );
    const preliminary_media_allowance = generation.nativeGenerationPreliminaryMediaTokenAllowance(&messages, gpt_config);
    const prompt_token_limit = try generation.nativeGenerationPromptTokenLimit(
        gpt_config,
        if (draft_model != null and opts.speculation_policy != .off) draft_gpt_config else null,
        @intCast(@max(opts.max_tokens, 1)),
        if (draft_model != null and opts.speculation_policy != .off and opts.speculative_k > 0) 1 else 0,
        preliminary_media_allowance,
    );
    var prompt_encoded = try generation.encodeNativeGenerationPrompt(
        tokenizer,
        allocator,
        rendered_prompt,
        prompt_token_limit,
        !opts.no_bos and model.manifest.add_bos_token,
        model.manifest.bos_token,
    );
    const encoded_prompt_at = std.Io.Timestamp.now(io, .awake);
    defer prompt_encoded.deinit();
    // A suffix consumes projected activations. Admit the actual prefix length
    // without inspecting the media again or reserving a vision workspace.
    const pipeline_stage = @import("a4b_pipeline_stage.zig");
    const forwarded_prompt = if (opts.stage_forwarded_prompt) descriptor: {
        // The coordinator waits for AFS1 before sending the run mode.
        var buffer: [40]u8 = undefined;
        var input = std.Io.File.stdin().readerStreaming(io, &buffer);
        break :descriptor try pipeline_stage.ForwardedPrompt.read(&input.interface, prompt_token_limit);
    } else null;
    const prompt_tokens = if (forwarded_prompt) |descriptor| descriptor.count else try generation.estimateNativeGenerationPromptTokenCount(
        countPromptTokens(prompt_encoded.attention_mask),
        prompt_media_admission.token_allowance,
        gpt_config,
        if (draft_model != null and opts.speculation_policy != .off) draft_gpt_config else null,
        @intCast(@max(opts.max_tokens, 1)),
        if (draft_model != null and opts.speculation_policy != .off and opts.speculative_k > 0) 1 else 0,
    );

    try prompt_media_admission.accountVisibility(prompt_tokens);

    if (opts.print_chat_template_status) {
        print("chat_template={}\n", .{apply_chat_template});
    }
    if (opts.print_prompt) {
        print("prompt:\n{s}\n", .{rendered_prompt});
    }
    if (opts.print_prompt_token_ids) {
        print("prompt_token_ids:", .{});
        for (prompt_encoded.ids[0..countPromptTokens(prompt_encoded.attention_mask)]) |id| {
            print(" {d}", .{id});
        }
        print("\n", .{});
    }

    const route = GenerationRoute.select(model.session, gpt_config, .{
        .backend = opts.backend,
        .mode = opts.mode,
        .compiled_target = opts.compiled_target,
        .cache_dtype = if (opts.cache_dtype) |name| runtime.kv.pool.parseKvDType(name) orelse .f32 else null,
        .prompt_cache_enabled = config.prompt_cache_enabled,
        .speculation_requested = config.speculation_requested,
        .has_draft = effective_draft_model != null,
    });
    const automatic_prepared_runtime = route.automatic_prepared_runtime;
    const explicit_partition_backend = route.explicit_partition_backend;
    try native_backend_choice.validateRequiredCompiledBackend(&session_manager, explicit_partition_backend);
    const compiled_attachment_target = route.compiled_attachment_target;
    const graph_mode = route.graph_mode;
    if (graph_mode and generation.NativeDecodeState.requiresDeepSeekV4CompressedCache(gpt_config)) {
        return error.DeepSeekV4CompressedGraphModeNotSupported;
    }
    route.prewarm(allocator, model.session, gpt_config, opts.model_dir, .{
        .has_draft = effective_draft_model != null,
        .media = opts.video_path != null or opts.image_count != 0 or opts.audio_count != 0,
    });

    const backend_kind: runtime.kv.pool.BackendKind = switch (model.session.backend()) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        .pjrt => return error.UnexpectedPjrtBackend,
        .wasm => return error.UnexpectedWasmBackend,
    };
    const idle_prefill_ceiling = @import("execution/architecture_session.zig").cudaTextPrefillCeiling(
        model.session,
        prompt_tokens,
        opts.video_path != null or opts.image_count != 0 or opts.audio_count != 0,
        decoder_prefill.idleChunkCeilingForPrompt(
            backend_kind,
            gpt_config,
            (runtime.scheduler.native_generate.Policy{}).max_idle_prefill_chunk_size,
            prompt_tokens,
        ),
    );
    const decoder_runtime_scheduler_override = false;
    var native_generate_lease: ?runtime.scheduler.native_generate.Lease = null;
    defer if (native_generate_lease) |lease| {
        if (model.native_generate_coordinator) |coordinator| coordinator.release(lease);
    };
    if (!decoder_runtime_scheduler_override) {
        if (model.native_generate_coordinator) |coordinator| {
            native_generate_lease = try coordinator.acquire(.{
                .requested_units = 1,
                .prompt_bytes = rendered_prompt.len,
                .prompt_tokens = prompt_tokens,
                .prefill_chunk_limit = if (opts.prefill_chunk_size == 0) idle_prefill_ceiling else 0,
                .max_tokens = opts.max_tokens,
            });
        }
    }
    const acquired_scheduler_at = std.Io.Timestamp.now(io, .awake);

    const draft_backend_kind: ?runtime.kv.pool.BackendKind = if (draft_model) |loaded|
        generationKvBackendKind(loaded.session.backend()) orelse return error.SpeculativeDecodingRequiresNativeBackend
    else
        null;
    const requested_kv_dtype = if (opts.cache_dtype) |name|
        runtime.kv.pool.parseKvDType(name) orelse return error.InvalidCacheDtype
    else
        session_factory.recommendedKvDTypeForSession(model.session, backend_kind);
    const kv_dtype = effectiveGenerationKvDType(
        requested_kv_dtype,
        backend_kind,
        gpt_config,
        prompt_tokens,
        @intCast(@max(opts.max_tokens, 1)),
    );
    const a4b_flags = @import("util/resident_experts.zig");
    const previous_resident_request = a4b_flags.resident_decode_request;
    const resident_decode = if (comptime build_options.enable_metal)
        backend_kind == .metal and kv_dtype == .f16 and (opts.mode orelse .eager) == .eager and
            a4bResidentRequested(opts) and opts.pipeline_stage == null and
            opts.raw_prompt and opts.image_count == 0 and opts.audio_count == 0 and opts.video_path == null and
            draft_model == null and !config.speculation_requested and isPureGreedyConfig(config) and
            ((prompt_tokens <= 870 and opts.max_tokens > 0 and opts.max_tokens <= 512) or
                qualifiesMetalLongPrefill(opts, prompt_tokens)) and
            gemma4_runtime.isQualifiedA4bArchitecture(gpt_config) and metal_runtime.appleSimdgroupDeviceDefault() and
            platform.env.getenv("ANTFLY_METAL_ENABLE_A4B_HIGH_MEMORY_FAST_PATH") == null and
            platform.env.getenv("ANTFLY_METAL_DISABLE_A4B_HIGH_MEMORY_FAST_PATH") == null and
            platform.env.getenv("ANTFLY_METAL_ENABLE_A4B_PREPARED_DECODE") == null
    else
        false;
    const previous_metal_request = if (comptime build_options.enable_metal) blk: {
        if (!resident_decode) break :blk false;
        a4b_flags.resident_decode_request = true;
        if (opts.print_timing) print("metal_a4b_resident_decode: enabled\n", .{});
        break :blk metal_runtime.antfly_metal_set_resident_decode_request(true);
    } else false;
    defer if (comptime build_options.enable_metal) {
        if (resident_decode) {
            _ = metal_runtime.antfly_metal_set_resident_decode_request(previous_metal_request);
            a4b_flags.resident_decode_request = previous_resident_request;
        }
    };
    if (opts.print_timing and kv_dtype != requested_kv_dtype) {
        print("cache_dtype_effective: requested={s} effective={s}\n", .{ @tagName(requested_kv_dtype), @tagName(kv_dtype) });
    }
    const budget_backend_class: runtime.tier.memory.BackendClass =
        if (backend_kind != .native or (draft_backend_kind != null and draft_backend_kind.? != .native))
            .gpu
        else
            .cpu;
    var automatic_limits = runtime.tier.memory.defaultLimitsForBackend(budget_backend_class);
    var budget_sessions: [2]backends.Session = undefined;
    budget_sessions[0] = model.session;
    var budget_session_count: usize = 1;
    if (draft_model) |loaded| {
        const draft_budget_backend_class: runtime.tier.memory.BackendClass = switch (draft_backend_kind.?) {
            .native => .cpu,
            else => .gpu,
        };
        automatic_limits = runtime.tier.memory.maxCompositeLimits(automatic_limits, runtime.tier.memory.defaultLimitsForBackend(draft_budget_backend_class));
        budget_sessions[1] = loaded.session;
        budget_session_count = 2;
    }
    const budget_limits = try session_factory.resolveBudgetLimitsForSessions(budget_sessions[0..budget_session_count], automatic_limits, try budgetOverrideLimits(opts));
    var run_budget = runtime.tier.memory.RunBudget.init(budget_limits);
    const media_host_bytes = if (prompt_media_admission.unified_video_visibility)
        prompt_media_admission.host_scratch_bytes
    else
        generation.fallbackImagePreparationBytes(gpt_config, model.manifest.gguf_projector_path, prompt_media_admission);
    var media_budget_credit = try @import("pipelines/preprocessing_memory.zig").BudgetCredit.reserve(&run_budget, media_host_bytes);
    defer media_budget_credit.deinit();
    const media_backend_bytes = if (prompt_media_admission.unified_video_visibility) prompt_media_admission.backend_scratch_bytes else 0;
    const media_device_reservation: runtime.tier.memory.Estimate = .{
        .prompt_tokens = 0,
        .retained_tokens = 0,
        .kv_bytes = 0,
        .kv_tier = .backend,
        .scratch_bytes = media_backend_bytes,
        .scratch_tier = .backend,
    };
    try run_budget.reserveEstimate(media_device_reservation);
    defer run_budget.releaseEstimate(media_device_reservation);
    const media_amounts: runtime.tier.memory.AdmissionAmounts = .{
        .host_scratch_bytes = media_host_bytes,
        .backend_scratch_bytes = media_backend_bytes,
    };
    const preparation_budget = run_budget;
    print("budget: host={d}MiB backend={d}MiB combined={d}MiB\n", .{
        budget_limits.host_limit_bytes / (1024 * 1024),
        budget_limits.backend_limit_bytes / (1024 * 1024),
        budget_limits.combined_limit_bytes / (1024 * 1024),
    });
    const compiled_whole_model_route = graph_mode and
        explicit_partition_backend == .metal and
        compiled_attachment_target == .whole_model and
        backend_kind == .metal and
        graph_mod.metal_executor.supportsSession(model.session);
    const live_whole_model_route = liveWholeModelExecutorRequested(&opts, gpt_config) and
        backend_kind == .metal and
        !generation.NativeDecodeState.requiresDeepSeekV4CompressedCache(gpt_config) and
        config.draft_model == null and
        !config.speculation_requested and
        opts.video_path == null and opts.image_count == 0 and
        opts.audio_count == 0;
    config.planned_speculation = generation.plannedSpeculationRequested(switch (backend_kind) {
        .cuda => .cuda,
        .metal => .metal,
        .native => .native,
    }, gpt_config, draft_gpt_config, config);
    // Opted-in planned rounds read only rows inside the window, so their
    // storage is the whole-model route's (its window ring): a full history
    // made an assistant's 18,291-token prefill 3.3 times the GPU time of the
    // same prompt without one.
    const planned_rounds_ring = backend_kind == .metal and config.planned_speculation and generation.plannedSpeculationOptIn();
    const kv_capacity_policy = generation.generationKvCapacityPolicyForRoute(
        if (compiled_whole_model_route or live_whole_model_route or planned_rounds_ring)
            .metal_whole_model
        else if (backend_kind == .cuda)
            .cuda_device
        else
            .standard,
        gpt_config,
        config,
        kv_dtype,
    );
    const draft_kv_dtype = if (draft_model) |loaded| blk: {
        const requested_draft_kv_dtype = if (opts.cache_dtype) |name|
            runtime.kv.pool.parseKvDType(name) orelse return error.InvalidCacheDtype
        else
            session_factory.recommendedKvDTypeForSession(loaded.session, draft_backend_kind.?);
        break :blk if (draft_gpt_config) |draft_cfg|
            effectiveGenerationKvDType(
                requested_draft_kv_dtype,
                draft_backend_kind.?,
                draft_cfg,
                prompt_tokens,
                @intCast(@max(opts.max_tokens, 1)),
            )
        else
            requested_draft_kv_dtype;
    } else null;
    const prepared_prompt_inputs = @import("execution/decoder_routes.zig").retainsPreparedPromptInputs(backend_kind, gpt_config) and explicit_partition_backend != .pjrt and
        (opts.image_count != 0 or opts.audio_count != 0 or opts.video_path != null);
    var budget_components: [2]runtime.tier.memory.GptGenerationBudgetComponent = undefined;
    budget_components[0] = .{
        .backend = backend_kind,
        .kv_dtype = kv_dtype,
        .config = gpt_config,
        .kv_capacity_policy = kv_capacity_policy,
        .verification = if (graph_mode) .{} else generation.promptLookupWorkspace(backend_kind, gpt_config, config, opts.image_count != 0 or opts.audio_count != 0 or opts.video_path != null),
        .workspace_capacity = model.session.generationWorkspaceCapacity(),
        .backend_owns_kv = explicit_partition_backend == .pjrt,
        .fixed_prefill_shape = explicit_partition_backend == .pjrt,
        .prompt_input_copies = if (prepared_prompt_inputs) 2 else 0,
        .host_prompt_input_copies = if (prepared_prompt_inputs) 1 else 0,
    };
    var budget_component_count: usize = 1;
    if (draft_gpt_config) |draft_cfg| {
        if (draft_backend_kind != null and draft_kv_dtype != null) {
            budget_components[1] = .{
                .backend = draft_backend_kind.?,
                .kv_dtype = draft_kv_dtype.?,
                .config = draft_cfg,
                .workspace_capacity = draft_model.?.session.generationWorkspaceCapacity(),
            };
            budget_component_count = 2;
        }
    }
    const scheduler_prefill_ceiling = if (native_generate_lease) |lease|
        lease.prefill_chunk_size
    else
        @min(
            prompt_tokens,
            if (opts.prefill_chunk_size == 0)
                idle_prefill_ceiling
            else
                (runtime.scheduler.native_generate.Policy{}).max_idle_prefill_chunk_size,
        );
    if (explicit_partition_backend == .pjrt and opts.prefill_chunk_size != 0 and opts.prefill_chunk_size < prompt_tokens) return error.UnsupportedPjrtFeature;
    const admission_prefill_ceiling = if (opts.prefill_chunk_size > 0)
        @min(opts.prefill_chunk_size, scheduler_prefill_ceiling)
    else
        scheduler_prefill_ceiling;
    const speculative_budget_bonus: usize = if (draft_model != null and
        opts.speculation_policy != .off and
        opts.speculative_k > 0) 1 else 0;
    const budget_max_tokens = @as(usize, @intCast(@max(opts.max_tokens, 1))) + speculative_budget_bonus;
    config.prefill_chunk_size = runtime.tier.memory.reserveGptGenerationAtLargestChunk(
        &run_budget,
        budget_components[0..budget_component_count],
        prompt_tokens,
        budget_max_tokens,
        admission_prefill_ceiling,
    ) catch |err| {
        if (err == error.MemoryBudgetExceeded) {
            printBudgetExceeded(model.session, &run_budget);
        }
        return err;
    };

    var generation_resources = try acquireCliGenerationResources(
        &model_manager,
        model.session,
        if (draft_model) |draft| draft.session else null,
        budget_components[0..budget_component_count],
        budget_limits,
        prompt_tokens,
        budget_max_tokens,
        &config.prefill_chunk_size,
        &run_budget,
        media_amounts,
    );
    defer generation_resources.release();

    // The live executor is an alternate implementation of this admitted
    // route, not an admission bypass. Reuse the effective KV dtype, capacity
    // policy, scheduler lease, and selected prefill geometry above.
    debugGenerateSetup("live whole-model executor probe begin", .{});
    const live_whole_model_executed = if (automatic_prepared_runtime) false else tryRunLiveWholeModelExecutorGenerate(
        allocator,
        io,
        &opts,
        model,
        gpt_config,
        tokenizer,
        config,
        kv_dtype,
        kv_capacity_policy,
        prompt_encoded.ids[0..countPromptTokens(prompt_encoded.attention_mask)],
        prompt_tokens,
        started_at,
        loaded_model_at,
        encoded_prompt_at,
    ) catch |err| {
        print("error: live whole-model generate failed for {s} with backend {s}: {s}\n", .{
            opts.model_dir,
            @tagName(opts.backend),
            @errorName(err),
        });
        return err;
    };
    if (live_whole_model_executed) {
        debugGenerateSetup("live whole-model executor handled request", .{});
        return;
    }
    debugGenerateSetup("live whole-model executor skipped", .{});

    // A requested live route can decline when the installed executor lacks an
    // operation. Re-admit the actual fallback route before it allocates a cache;
    // a split-ring estimate must never leak into a full-history execution.
    const fallback_kv_capacity_policy = generation.generationKvCapacityPolicyForRoute(
        if (compiled_whole_model_route or planned_rounds_ring) .metal_whole_model else if (backend_kind == .cuda) .cuda_device else .standard,
        gpt_config,
        config,
        kv_dtype,
    );
    if (fallback_kv_capacity_policy != kv_capacity_policy) {
        generation_resources.release();
        budget_components[0].kv_capacity_policy = fallback_kv_capacity_policy;
        run_budget = preparation_budget;
        config.prefill_chunk_size = runtime.tier.memory.reserveGptGenerationAtLargestChunk(
            &run_budget,
            budget_components[0..budget_component_count],
            prompt_tokens,
            budget_max_tokens,
            admission_prefill_ceiling,
        ) catch |err| {
            if (err == error.MemoryBudgetExceeded) {
                printBudgetExceeded(model.session, &run_budget);
            }
            return err;
        };
        generation_resources = try acquireCliGenerationResources(
            &model_manager,
            model.session,
            if (draft_model) |draft| draft.session else null,
            budget_components[0..budget_component_count],
            budget_limits,
            prompt_tokens,
            budget_max_tokens,
            &config.prefill_chunk_size,
            &run_budget,
            media_amounts,
        );
    }

    if (!graph_mode) {
        graph_mod.executor_stats.printBypass("inference.generate", "native_generation_direct_decoder_runtime");
    }

    const VisionPublication = @import("execution/architecture_session.zig").VisionPublicationStorage;
    var vision_publication: ?VisionPublication = null;
    defer if (vision_publication) |*publication| publication.deinit();
    if (generation_resources.resources) |*primary| {
        const publication_bytes = if ((backend_kind == .cuda or backend_kind == .metal) and draft_model == null and config.qwen3vl_parity_json_path == null) (prompt_media_admission.residentImageWorkspace(gpt_config, @intCast(@max(config.max_tokens, 1)), true, null) catch @import("architectures/qwen3vl_projector.zig").ImageWorkspace{}).publication_bytes else 0;
        vision_publication = try VisionPublication.prepareVisionPublication(model.session, primary, publication_bytes, 1, budget_limits, .{});
    }
    var publication_cleanup: ?@import("execution/cleanup_owner.zig").Owner = if (vision_publication != null) try @import("execution/cleanup_owner.zig").Owner.beginAdmitted(model.session) else null;
    defer if (publication_cleanup) |*owner| owner.finishAfterUnlock();

    var kv_manager = runtime.kv.manager.KvManager.init(allocator);
    defer kv_manager.deinit();

    debugGenerateSetup("compute backend begin", .{});
    var cb = (if (publication_cleanup) |*owner|
        @import("execution/architecture_session.zig").getComputeBackendWithBudgetAndCleanup(model.session, allocator, &run_budget, .{ .boundary = owner.epoch() })
    else
        session_factory.getComputeBackendWithBudget(model.session, allocator, &run_budget)) catch |err| {
        debugGenerateSetup("compute backend failed err={s}", .{@errorName(err)});
        if (err == error.MemoryBudgetExceeded) {
            printBudgetExceeded(model.session, &run_budget);
        }
        return err;
    };
    debugGenerateSetup("compute backend done", .{});
    const created_backend_at = std.Io.Timestamp.now(io, .awake);
    defer if (publication_cleanup) |*owner| cb.deinitWithCleanup(.{ .boundary = owner.epoch(), .operation = cb.operationToken() }) else cb.deinit();
    if (opts.debug_gemma4_target) {
        try printGemma4TargetDebug(&cb, tokenizer, model.manifest, gpt_config, prompt_encoded.ids[0..countPromptTokens(prompt_encoded.attention_mask)]);
    }
    var draft_cb: ?ops.ComputeBackend = if (draft_model) |loaded|
        session_factory.getComputeBackendWithBudget(loaded.session, allocator, &run_budget) catch |err| {
            if (err == error.MemoryBudgetExceeded) {
                printBudgetExceeded(loaded.session, &run_budget);
            }
            return err;
        }
    else
        null;
    defer if (draft_cb) |*backend| backend.deinit();

    const kv_pool_config = route.poolPlan(backend_kind, kv_dtype, &gpt_config);
    const pool_id = try kv_manager.addPool(kv_pool_config);
    var kv_storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, kv_pool_config);
    defer kv_storage.deinit();
    if (opts.stage_device_kv != .automatic and kv_dtype != .f16) return error.InvalidArguments;
    if (opts.stage_device_kv != .automatic or @import("a4b_pipeline_stage.zig").usesDeviceKv(opts.pipeline_stage, stage_media, kv_dtype == .f16, gpt_config.num_hidden_layers, getenvBool("ANTFLY_METAL_ENABLE_A4B_SUFFIX_DEVICE_KV"))) {
        try cb.provisionKvDeviceWriteHook(&kv_storage);
        if (opts.stage_device_kv != .automatic) {
            if (kv_storage.device_write_hook == null) return error.StageDeviceKvUnavailable;
            if (comptime build_options.enable_metal) {
                if (opts.a4b_residency_mode == .streamed) {
                    // Streamed layers can otherwise enter single-row decode with host
                    // activations while the preceding prompt KV lives on Metal.
                    const metal: *@import("ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
                    metal.upload_f32_inputs = true;
                }
            }
            std.log.info("a4b_stage_device_kv: layers={d}:{d}", .{ opts.pipeline_stage.?[0], opts.pipeline_stage.?[1] });
        }
    }

    var cuda_gemma_prefill_prewarm_ms: u64 = 0;
    if (cudaGemmaPrefillPrewarmEnabled()) {
        const prewarm_started_at = std.Io.Timestamp.now(io, .awake);
        // Prewarm is a pure residency optimization; a failure must not
        // abort the generation the real prefill could still serve.
        const prewarmed = prewarmCudaGemmaPrefillResidency(
            allocator,
            &cb,
            gpt_config,
            prompt_tokens,
        ) catch |err| blk: {
            std.log.warn("cuda_gemma_prefill_prewarm_failed: err={s}", .{@errorName(err)});
            break :blk false;
        };
        const prewarm_finished_at = std.Io.Timestamp.now(io, .awake);
        if (prewarmed) {
            cuda_gemma_prefill_prewarm_ms = durationMillis(prewarm_started_at, prewarm_finished_at);
        }
    }

    var decode_state = generation.NativeDecodeState.initPaged(allocator, &kv_manager, pool_id, model.shared_moe_cache);
    decode_state.kv_storage = &kv_storage;
    const created_decode_state_at = std.Io.Timestamp.now(io, .awake);
    defer decode_state.deinit();
    if (opts.pipeline_stage) |range| {
        if (kv_dtype != .f16 or graph_mode or opts.a4b_residency_mode == .auto) return error.InvalidArguments;
        if (!stage_media) return @import("a4b_pipeline_stage.zig").run(allocator, io, &cb, gpt_config, range, prompt_encoded.ids[0..prompt_tokens], null, null, @intCast(opts.max_tokens), config.prefill_chunk_size, &decode_state, tokenizer);
        if (forwarded_prompt != null) return pipeline_stage.run(allocator, io, &cb, gpt_config, range, &.{}, null, forwarded_prompt, @intCast(opts.max_tokens), config.prefill_chunk_size, &decode_state, tokenizer);
    }
    var draft_kv_manager: ?runtime.kv.manager.KvManager = null;
    defer if (draft_kv_manager) |*manager| manager.deinit();
    var draft_decode_state: ?generation.NativeDecodeState = null;
    defer if (draft_decode_state) |*state| state.deinit();
    if (draft_model != null) {
        if (draft_gpt_config) |draft_cfg| {
            draft_kv_manager = runtime.kv.manager.KvManager.init(allocator);
            const draft_pool_config = decoder_storage.poolPlan(draft_backend_kind.?, draft_kv_dtype.?, &draft_cfg, .{ .force_sliding_trim = decoder_storage.slidingTrimForced() });
            const draft_pool_id = try draft_kv_manager.?.addPool(draft_pool_config);
            draft_decode_state = generation.NativeDecodeState.initPaged(allocator, &draft_kv_manager.?, draft_pool_id, null);
        }
    }
    if (native_generate_lease) |lease| {
        if (config.prefill_chunk_size == 0) {
            config.prefill_chunk_size = lease.prefill_chunk_size;
        }
    }

    const use_scheduler = !generation.NativeDecodeState.requiresDeepSeekV4CompressedCache(gpt_config) and !graph_mode and !decoder_runtime_scheduler_override and nativeGenerateSchedulerEnabled();
    var graph_cache = graph_mod.cache.GraphCache.init(allocator);
    defer graph_cache.deinit();
    const pjrt_admission_policy = @import("graph/pjrt_admission.zig").Context{ .allocator = allocator, .manager = &model_manager, .policy = try load_budget.policy(), .decode_steps_limit = @as(usize, @intCast(@max(opts.max_tokens, 1))) - 1 };
    var pjrt_plugin_path: ?[:0]u8 = null;
    defer if (pjrt_plugin_path) |path| allocator.free(path);
    if (explicit_partition_backend == .pjrt) {
        pjrt_plugin_path = try native_backend_choice.pjrtPluginPathFromEnv(allocator);
        const plugin_path = pjrt_plugin_path orelse return error.MissingPjrtPluginPath;
        _ = plugin_path;
        if (compiled_attachment_target != .whole_model or draft_model != null or opts.video_path != null or opts.image_count != 0 or opts.audio_count != 0) return error.UnsupportedPjrtFeature;
    }

    defer if (vision_publication) |*publication| publication.finish(.{ .boundary = if (publication_cleanup) |*owner| owner.epoch() else null, .operation = cb.operationToken() });
    var pipeline = generation.NativeGenerationPipeline{
        .vision_publication = if (vision_publication) |*publication| publication else null,
        .execution_cleanup_owner = if (publication_cleanup) |*owner| owner else null,
        .allocator = allocator,
        .io = io,
        .cb = cb,
        .session = model.session,
        .media_run_budget = &run_budget,
        .transport_inspection = &transport_inspection,
        .media_prepaid = .{ .process_bytes = media_budget_credit.bytes, .budget_bytes = media_budget_credit.bytes },
        .explicit_scratch_limit = if (opts.scratch_budget_mb != 0) budget_limits.scratch_limit_bytes else 0,
        .gpt_config = gpt_config,
        .kv_dtype = kv_dtype,
        .shared_moe_cache = model.shared_moe_cache,
        .tokenizer = tokenizer,
        .add_bos_token = !opts.no_bos and model.manifest.add_bos_token,
        .bos_token = model.manifest.bos_token,
        .chat_template = if (opts.no_chat_template) null else model.chat_tmpl,
        .prompt_override = if (opts.raw_prompt and explicit_partition_backend != .pjrt) rendered_prompt else null,
        .preformatted_prompt = if (explicit_partition_backend == .pjrt) rendered_prompt else null,
        .prompt_image_limits = prompt_media_admission.imageLimits(),
        .pre_encoded_prompt = if (explicit_partition_backend == .pjrt) .{ .ids = prompt_encoded.ids, .attention_mask = prompt_encoded.attention_mask, .prompt_token_limit = prompt_token_limit } else null,
        .return_raw_token_ids = opts.print_token_ids,
        .print_timing = opts.print_timing,
        .model_dir = opts.model_dir,
        .artifact_dir = resolved_artifact_dir,
        .gguf_projector_path = model.manifest.gguf_projector_path,
        .projector_store = prompt_projector,
        .decode_state = &decode_state,
        .scheduler = if (use_scheduler) model.native_generate_coordinator else null,
        .scheduler_lease = if (use_scheduler) if (native_generate_lease) |*lease| lease else null else null,
        .draft_cb = if (draft_cb) |draft_backend| draft_backend else null,
        .draft_diagnostics_binding = if (draft_model) |loaded| loaded.session.invocation_diagnostics else null,
        .draft_gpt_config = draft_gpt_config,
        .draft_decode_state = if (draft_decode_state) |*state| state else null,
        .graph_cache = if (graph_mode) &graph_cache else null,
        .compiled_partition_backend = explicit_partition_backend,
        .compiled_attachment_target = compiled_attachment_target,
        .pjrt_client = null,
        .pjrt_admission = if (explicit_partition_backend == .pjrt) &pjrt_admission_policy else null,
        .pjrt_plugin_path = pjrt_plugin_path,
    };

    if (opts.pipeline_stage) |range| {
        if (!@import("architectures/gemma4_runtime.zig").isQualifiedA4bArchitecture(gpt_config)) return error.UnsupportedShape;
        const path = model.manifest.gguf_projector_path orelse return error.MissingModelDirForMultimodal;
        const limit = try generation.nativeGenerationPromptTokenLimit(gpt_config, null, @intCast(opts.max_tokens), 0, 0);
        var prepared = try pipeline.prepareGemma4MediaPrompt(allocator, path, rendered_prompt, message_image_slice orelse &.{}, &.{}, loaded_video, limit);
        defer prepared.deinit(&cb);
        if (prepared.attn_or_mask != null or prepared.token_ids.len > prompt_tokens) return error.InvalidPreparedPrompt;
        const stage_ids = try allocator.alloc(i32, prepared.token_ids.len);
        defer allocator.free(stage_ids);
        for (prepared.token_ids, stage_ids) |id, *target| target.* = std.math.cast(i32, id) orelse return error.InvalidTokenId;
        if (range[0] != 0) {
            if (prepared.input_embeddings) |embeddings| cb.free(embeddings);
            prepared.input_embeddings = null;
        }
        return @import("a4b_pipeline_stage.zig").run(allocator, io, &cb, gpt_config, range, stage_ids, prepared.input_embeddings, null, @intCast(opts.max_tokens), config.prefill_chunk_size, &decode_state, tokenizer);
    }

    const profile_started = if (opts.kernel_jit_profile_out != null)
        try session_factory.beginMetalWorkloadProfile(model.session, .prefill)
    else
        false;
    if (opts.kernel_jit_profile_out != null and !profile_started) return error.MetalWorkloadProfileUnavailable;
    const draft_profile_started = if (opts.kernel_jit_draft_profile_out != null)
        if (draft_model) |loaded|
            try session_factory.beginMetalWorkloadProfile(loaded.session, .prefill)
        else
            false
    else
        false;
    if (opts.kernel_jit_draft_profile_out != null and !draft_profile_started) {
        return error.MetalDraftWorkloadProfileUnavailable;
    }

    if (build_options.enable_metal and
        (opts.print_timing or opts.json_timing_path != null) and
        model.session.backend().usesGpuHostedSession())
    {
        debug_timing.resetLiveGpuTimingStats(&cb);
        generation.resetDecoderRuntimeDebugStats();
    }
    gpt_arch.resetDebugTimingStats();

    const cuda_stats_before_generate = if (comptime build_options.enable_cuda)
        session_factory.getCudaRuntimeStats(model.session)
    else
        null;
    const draft_cuda_stats_before_generate = if (comptime build_options.enable_cuda)
        if (draft_model) |loaded_draft| session_factory.getCudaRuntimeStats(loaded_draft.session) else null
    else
        null;
    const graph_stats_before_generate = graph_mod.executor_stats.snapshot();
    if (opts.raw_decode_bench) {
        const bench_result = runRawDecodeBench(
            allocator,
            io,
            &cb,
            gpt_config,
            prompt_encoded.ids[0..countPromptTokens(prompt_encoded.attention_mask)],
            @intCast(@max(opts.max_tokens, 0)),
            config.prefill_chunk_size,
            &decode_state,
        ) catch |err| {
            drainCudaGenerationProfiles(
                model.session,
                if (draft_model) |loaded_draft| loaded_draft.session else null,
            );
            if (err == error.MemoryBudgetExceeded) {
                printBudgetExceeded(model.session, &run_budget);
            }
            return err;
        };
        const finished_generate_at = std.Io.Timestamp.now(io, .awake);
        drainCudaGenerationProfiles(
            model.session,
            if (draft_model) |loaded_draft| loaded_draft.session else null,
        );
        const cuda_stats_after_generate = if (comptime build_options.enable_cuda)
            session_factory.getCudaRuntimeStats(model.session)
        else
            null;
        const cuda_generate_stats = if (comptime build_options.enable_cuda)
            if (cuda_stats_after_generate) |after|
                if (cuda_stats_before_generate) |before| session_factory.cudaStatsDelta(after, before) else null
            else
                null
        else
            null;
        const graph_generate_stats = graph_mod.executor_stats.delta(graph_mod.executor_stats.snapshot(), graph_stats_before_generate);
        const metal_stats_after_generate: ?ops.BackendDebugTimingSnapshot = if (comptime build_options.enable_metal) blk: {
            if (cb.kind() == .metal) break :blk cb.debugTimingSnapshot();
            break :blk null;
        } else null;

        if (opts.print_token_count) print("tokens={d}\n", .{bench_result.tokens});
        if (opts.print_timing) {
            print(
                "timing_ms: load_model={d} prompt_prep={d} scheduler={d} backend_setup={d} decode_setup={d} prefill={d} device_warmup={d} warmup={d} decode={d} total={d}\n",
                .{
                    durationMillis(started_at, loaded_model_at),
                    durationMillis(loaded_model_at, encoded_prompt_at),
                    durationMillis(encoded_prompt_at, acquired_scheduler_at),
                    durationMillis(acquired_scheduler_at, created_backend_at),
                    durationMillis(created_backend_at, created_decode_state_at),
                    bench_result.prefill_ms,
                    bench_result.device_warmup_ms,
                    bench_result.warmup_ms,
                    bench_result.decode_ms,
                    durationMillis(started_at, finished_generate_at),
                },
            );
            print("raw_decode_tok_per_s={d:.3}\n", .{tokensPerSecond(bench_result.tokens, bench_result.decode_ms)});
            print("raw_decode_scope={s}\n", .{bench_result.scope});
        }
        if (opts.json_timing_path) |path| {
            try writeRawDecodeBenchJson(
                allocator,
                io,
                path,
                opts.model_dir,
                @tagName(model.session.backend()),
                bench_result,
                durationMillis(started_at, loaded_model_at),
                durationMillis(loaded_model_at, encoded_prompt_at),
                durationMillis(encoded_prompt_at, acquired_scheduler_at),
                durationMillis(acquired_scheduler_at, created_backend_at),
                durationMillis(created_backend_at, created_decode_state_at),
                durationMillis(started_at, finished_generate_at),
                metal_stats_after_generate,
                graph_generate_stats,
                cuda_stats_after_generate,
                cuda_generate_stats,
            );
        }
        if (opts.kernel_jit_profile_out) |path| {
            try writeKernelJitWorkloadProfile(
                allocator,
                io,
                path,
                model.session,
                @intCast(@max(opts.max_tokens, 0)),
                bench_result.tokens,
                null,
            );
        }
        return;
    }
    var result = generateWithOptionalStreaming(&pipeline, &messages, config, opts.stream) catch |err| {
        drainCudaGenerationProfiles(
            model.session,
            if (draft_model) |loaded_draft| loaded_draft.session else null,
        );
        if (err == error.MemoryBudgetExceeded) {
            printBudgetExceeded(model.session, &run_budget);
        } else if (err == error.AudioInputTooLong) {
            print("error: {s}\n", .{generation.userFacingErrorMessage(err)});
        }
        return err;
    };
    const finished_generate_at = std.Io.Timestamp.now(io, .awake);
    // Drain buffered per-op profile events (single host sync, off the hot path)
    // so the prefill/decode profile counters below reflect the whole request.
    drainCudaGenerationProfiles(
        model.session,
        if (draft_model) |loaded_draft| loaded_draft.session else null,
    );
    const cuda_stats_after_generate = if (comptime build_options.enable_cuda)
        session_factory.getCudaRuntimeStats(model.session)
    else
        null;
    const draft_cuda_stats_after_generate = if (comptime build_options.enable_cuda)
        if (draft_model) |loaded_draft| session_factory.getCudaRuntimeStats(loaded_draft.session) else null
    else
        null;
    const cuda_generate_stats = if (comptime build_options.enable_cuda)
        if (cuda_stats_after_generate) |after|
            if (cuda_stats_before_generate) |before| session_factory.cudaStatsDelta(after, before) else null
        else
            null
    else
        null;
    const draft_cuda_generate_stats = if (comptime build_options.enable_cuda)
        if (draft_cuda_stats_after_generate) |after|
            if (draft_cuda_stats_before_generate) |before| session_factory.cudaStatsDelta(after, before) else null
        else
            null
    else
        null;
    const graph_generate_stats = graph_mod.executor_stats.delta(graph_mod.executor_stats.snapshot(), graph_stats_before_generate);
    defer result.deinit();

    if (opts.kernel_jit_profile_out) |path| {
        try writeKernelJitWorkloadProfile(
            allocator,
            io,
            path,
            model.session,
            @intCast(@max(opts.max_tokens, 0)),
            result.tokens_used,
            if (draft_model != null) opts.speculative_k else null,
        );
    }
    if (opts.kernel_jit_draft_profile_out) |path| {
        const loaded_draft = draft_model orelse return error.MetalDraftWorkloadProfileUnavailable;
        try writeKernelJitWorkloadProfile(
            allocator,
            io,
            path,
            loaded_draft.session,
            @intCast(@max(opts.max_tokens, 0)),
            result.tokens_used,
            opts.speculative_k,
        );
    }

    printGenerationResult(opts, &result);
    if (opts.print_timing) {
        if (build_options.enable_metal and explicit_partition_backend == .metal and compiled_attachment_target == .whole_model) {
            printLiveWholeModelExecutorDetails(graph_cache.getSessionCompiledModelRuntime(.metal, .whole_model));
        }
        print(
            "timing_ms: load_model={d} prompt_prep={d} scheduler={d} backend_setup={d} decode_setup={d} generate={d} total={d}\n",
            .{
                durationMillis(started_at, loaded_model_at),
                durationMillis(loaded_model_at, encoded_prompt_at),
                durationMillis(encoded_prompt_at, acquired_scheduler_at),
                durationMillis(acquired_scheduler_at, created_backend_at),
                durationMillis(created_backend_at, created_decode_state_at),
                durationMillis(created_decode_state_at, finished_generate_at),
                durationMillis(started_at, finished_generate_at),
            },
        );
        if (cuda_gemma_prefill_prewarm_ms != 0) {
            print("cuda_gemma_prefill_prewarm_ms: runtime_prepare={d}\n", .{cuda_gemma_prefill_prewarm_ms});
        }
        const decode_ms = if (result.timing_ms) |timing| timing.decode else durationMillis(created_decode_state_at, finished_generate_at);
        print("decode_tok_per_s={d:.3}\n", .{tokensPerSecond(result.tokens_used, decode_ms)});
        if (build_options.enable_metal and model.session.backend().usesGpuHostedSession() and detailedGpuTimingEnabled()) {
            printGpuHostedTimingDetails(&cb);
        }
        if (build_options.enable_metal and cb.kind() == .metal) {
            const metal_snapshot = cb.debugTimingSnapshot();
            print(
                "metal_direct_paths: gated_direct_ok={d} gated_direct_fail={d} gated_direct_fail_replace={d} gated_direct_fail_attn={d} gated_direct_fail_prefix={d} gated_direct_fail_ffn={d} dense_fast_attempts={d} gated_fast_attempts={d}\n",
                .{
                    metal_snapshot.provider.compressed_block_gated_direct_successes,
                    metal_snapshot.provider.compressed_block_gated_direct_runtime_failures,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_replace_span,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_attention_span,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_attention_prefix,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_gated_ffn,
                    metal_snapshot.quant.dense_block_fast_attempts,
                    metal_snapshot.quant.gated_block_fast_attempts,
                },
            );
            printMetalQuantDispatchSummary(
                metal_snapshot,
                metalStatsWithRuntimePlanCounters(graph_generate_stats, metal_snapshot.provider),
            );
            print(
                "metal_gated_quantized_block: calls={d} quantized_branch={d} attn_calls={d} attn_nulls={d} attn_prefill_nulls={d} attn_decode_nulls={d} norm_nulls={d} f32_kv_calls={d} f32_kv_ok={d} f32_kv_nulls={d} f32_quant_direct_ok={d} f32_quant_direct_fail={d} compressed_f32_reroutes={d} active_bootstrap_misses={d}\n",
                .{
                    metal_snapshot.provider.compressed_block_gated_calls,
                    metal_snapshot.provider.compressed_block_gated_quantized_branch_calls,
                    metal_snapshot.provider.compressed_block_quantized_attention_calls,
                    metal_snapshot.provider.compressed_block_gated_quantized_attention_nulls,
                    metal_snapshot.provider.compressed_block_gated_quantized_attention_prefill_nulls,
                    metal_snapshot.provider.compressed_block_gated_quantized_attention_decode_nulls,
                    metal_snapshot.provider.compressed_block_gated_quantized_norm_nulls,
                    metal_snapshot.provider.f32_kv_gated_block_calls,
                    metal_snapshot.provider.f32_kv_gated_block_successes,
                    metal_snapshot.provider.f32_kv_gated_block_nulls,
                    metal_snapshot.provider.f32_kv_quant_direct_block_successes,
                    metal_snapshot.provider.f32_kv_quant_direct_block_failures,
                    metal_snapshot.provider.compressed_block_active_frame_f32_reroutes,
                    metal_snapshot.provider.compressed_block_active_frame_bootstrap_misses,
                },
            );
            print(
                "metal_decoder_frame: begins={d} submits={d} wait_ms={d} gpu_ms={d} last_compute_encoders={d} last_blit_encoders={d} total_compute_encoders={d} total_blit_encoders={d}\n",
                .{
                    metal_snapshot.provider.decoder_runtime_frame_begins,
                    metal_snapshot.provider.decoder_runtime_frame_submits,
                    @divTrunc(metal_snapshot.provider.decoder_runtime_frame_wait_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.decoder_runtime_frame_gpu_nanos, std.time.ns_per_ms),
                    metal_snapshot.provider.metal_runtime_last_frame_compute_encoder_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_encoder_count,
                    metal_snapshot.provider.metal_runtime_compute_encoder_count,
                    metal_snapshot.provider.metal_runtime_blit_encoder_count,
                },
            );
            printMetalStageTiming(metal_snapshot.provider);
            print(
                "metal_decoder_frame_blits: upload={d} copy={d} slice={d} attention_span={d} ffn_copy={d} embedding={d} other={d}\n",
                .{
                    metal_snapshot.provider.metal_runtime_last_frame_blit_buffer_upload_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_buffer_copy_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_buffer_slice_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_attention_span_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_ffn_copy_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_embedding_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_other_count,
                },
            );
            print(
                "metal_decoder_frame_compute_sources: quant_linear={d} quant_qkv={d} quant_pair_act={d} attention={d} rms_norm={d} head_rope={d} ffn={d} ple={d} tail={d} embedding={d} dense_linear={d} layer={d} other={d}\n",
                .{
                    metal_snapshot.provider.metal_runtime_last_frame_compute_quant_linear_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_quant_qkv_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_quant_pair_act_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_attention_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_rms_norm_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_head_rope_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_ffn_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_ple_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_tail_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_embedding_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_dense_linear_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_layer_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_other_count,
                },
            );
            print(
                "metal_decoder_frame_compute_regions: attention={d} attention_project={d} ffn_norm={d} ffn={d} ple={d} tail={d} embedding={d} layer={d} other={d}\n",
                .{
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_attention_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_attention_project_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_ffn_norm_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_ffn_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_ple_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_tail_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_embedding_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_layer_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_other_count,
                },
            );
            print(
                "metal_active_decode_kernels: attention_f32={d} quant_linear={d} quant_attn_linear={d} quant_ffn_down={d} quant_ple={d} quant_gate_up_pair={d} rms_norm={d} rms_norm_add={d} layer_norm={d} add={d} head_norm_rope_fused={d} blit={d}\n",
                .{
                    metal_snapshot.provider.active_decode_attention_f32_kernels,
                    metal_snapshot.provider.active_decode_quant_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_attention_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_ffn_down_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_ple_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_gate_up_pair_kernels,
                    metal_snapshot.provider.active_decode_rms_norm_kernels,
                    metal_snapshot.provider.active_decode_rms_norm_add_kernels,
                    metal_snapshot.provider.active_decode_layer_norm_kernels,
                    metal_snapshot.provider.active_decode_add_kernels,
                    metal_snapshot.provider.active_decode_head_norm_rope_fused_kernels,
                    metal_snapshot.provider.active_decode_blit_copies,
                },
            );
            print(
                "metal_active_decode_ops: layers={d} layer_input_direct={d}/{d} attn_norm={d} q_linear={d} qkv={d} head_norm={d} rope={d} head_norm_rope_fused={d} ple={d} final_fused_argmax={d} final_split_argmax={d}\n",
                .{
                    metal_snapshot.provider.active_decode_layers,
                    metal_snapshot.provider.active_decode_layer_input_direct_hits,
                    metal_snapshot.provider.active_decode_layer_input_direct_attempts,
                    metal_snapshot.provider.active_decode_attn_norm_ops,
                    metal_snapshot.provider.active_decode_q_linear_ops,
                    metal_snapshot.provider.active_decode_qkv_ops,
                    metal_snapshot.provider.active_decode_head_norm_ops,
                    metal_snapshot.provider.active_decode_rope_ops,
                    metal_snapshot.provider.active_decode_head_norm_rope_fused_ops,
                    metal_snapshot.provider.active_decode_ple_ops,
                    metal_snapshot.provider.active_decode_final_fused_argmax_ops,
                    metal_snapshot.provider.active_decode_final_split_argmax_ops,
                },
            );
            print(
                "metal_frame_fallbacks: decode_attempts={d} decode_success={d} decode_disabled={d} decode_scratch_fail={d} decode_fallback={d} decode_batch={d} decode_initial={d} decode_layer={d} decode_tail={d} prefill_plan={d}/{d} prefill_plan_fail={d} prefill_execute={d}/{d} prefill_execute_fail={d} prefill_missing_ple={d}\n",
                .{
                    metal_snapshot.provider.active_decode_frame_attempts,
                    metal_snapshot.provider.active_decode_frame_successes,
                    metal_snapshot.provider.active_decode_frame_disabled,
                    metal_snapshot.provider.active_decode_frame_scratch_failures,
                    metal_snapshot.provider.active_decode_frame_fallbacks,
                    metal_snapshot.provider.active_decode_frame_batch_fallbacks,
                    metal_snapshot.provider.active_decode_frame_initial_tensor_fallbacks,
                    metal_snapshot.provider.active_decode_frame_layer_fallbacks,
                    metal_snapshot.provider.active_decode_frame_tail_fallbacks,
                    metal_snapshot.provider.prefill_frame_plan_successes,
                    metal_snapshot.provider.prefill_frame_plan_attempts,
                    metal_snapshot.provider.prefill_frame_plan_failures,
                    metal_snapshot.provider.prefill_frame_execute_successes,
                    metal_snapshot.provider.prefill_frame_execute_attempts,
                    metal_snapshot.provider.prefill_frame_execute_failures,
                    metal_snapshot.provider.prefill_frame_execute_missing_ple,
                },
            );
            print(
                "metal_frame_contract: ops={d} scopes={d} barriers={d} windows={d} full_frames={d} layer_contracts={d} tail_contracts={d} local_plan_bypass={d} scope_links={d} layer_runtime={d}/{d} layer_runtime_fail={d} layer_staged_path={d} tail_hits={d} tail_misses={d} no_runtime={d} no_active={d} invalid_contract={d} invalid_shape={d} missing_plan={d} plan_mismatch={d} output_hidden_set={d}\n",
                .{
                    metal_snapshot.provider.prefill_frame_contract_ops,
                    metal_snapshot.provider.prefill_frame_contract_scopes,
                    metal_snapshot.provider.prefill_frame_contract_barriers,
                    metal_snapshot.provider.prefill_frame_contract_windows,
                    metal_snapshot.provider.prefill_frame_contract_full_frames,
                    metal_snapshot.provider.prefill_frame_executor_layer_contracts,
                    metal_snapshot.provider.prefill_frame_executor_tail_contracts,
                    metal_snapshot.provider.prefill_frame_executor_local_plan_bypasses,
                    metal_snapshot.provider.prefill_frame_executor_scope_links,
                    metal_snapshot.provider.prefill_frame_executor_layer_runtime_successes,
                    metal_snapshot.provider.prefill_frame_executor_layer_runtime_calls,
                    metal_snapshot.provider.prefill_frame_executor_layer_runtime_failures,
                    metal_snapshot.provider.prefill_frame_executor_layer_staged_paths,
                    metal_snapshot.provider.prefill_frame_tail_contract_hits,
                    metal_snapshot.provider.prefill_frame_tail_contract_misses,
                    metal_snapshot.provider.prefill_frame_execute_no_runtime,
                    metal_snapshot.provider.prefill_frame_execute_no_active_frame,
                    metal_snapshot.provider.prefill_frame_execute_invalid_contract,
                    metal_snapshot.provider.prefill_frame_execute_invalid_shape,
                    metal_snapshot.provider.prefill_frame_execute_missing_plan,
                    metal_snapshot.provider.prefill_frame_execute_plan_mismatch,
                    metal_snapshot.provider.prefill_frame_execute_output_hidden_set,
                },
            );
            print(
                "metal_quant_block_apply_ms: total={d} replace_span={d} attention_span={d} attention_prefix={d} gated_ffn={d} command_wait={d} gpu={d}\n",
                .{
                    @divTrunc(metal_snapshot.provider.compressed_block_apply_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_replace_span_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_attention_span_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_attention_prefix_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_gated_ffn_residual_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_command_wait_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_gpu_nanos, std.time.ns_per_ms),
                },
            );
            print(
                "metal_gated_quantized_failures: span_update={d} span_attn={d} post_linear_fail={d} ffn_direct_ok={d} ffn_direct_fallback={d} ffn_backend_fallback={d} ffn_runtime_fail={d}\n",
                .{
                    metal_snapshot.provider.compressed_attention_residual_update_span_failures,
                    metal_snapshot.provider.compressed_attention_residual_attention_span_failures,
                    metal_snapshot.provider.compressed_attention_residual_post_linear_failures,
                    metal_snapshot.provider.quantized_gated_ffn_direct_successes,
                    metal_snapshot.provider.quantized_gated_ffn_direct_fallbacks,
                    metal_snapshot.provider.quantized_gated_ffn_backend_fallbacks,
                    metal_snapshot.provider.quantized_gated_ffn_runtime_failures,
                },
            );
        }
        const gpt_stats = gpt_arch.getDebugTimingStats();
        print(
            "gpt_timing_ms: attention={d} attn_norm={d} attn_qkv={d} attn_core={d} attn_rope={d} attn_gqa={d} attn_out_proj={d} ffn={d} moe_router_weight_fetch={d} moe_router_proj={d} moe_route_select={d} moe_router_download={d} moe_expert_scale_download={d} moe_expert_weight_fetch={d} moe_input_download={d} moe_prepare_layer={d} moe_append_route={d} moe_finalize_layer={d} moe_prefetch_hint={d}\n",
            .{
                @divTrunc(gpt_stats.attention_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.attention_norm_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.attention_qkv_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.attention_core_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.attention_rope_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.attention_gqa_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.attention_out_proj_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.ffn_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_router_weight_fetch_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_router_proj_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_route_select_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_router_download_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_expert_scale_download_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_expert_weight_fetch_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_input_download_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_prepare_layer_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_append_route_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_finalize_layer_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_prefetch_hint_nanos, std.time.ns_per_ms),
            },
        );
        print(
            "gpt_moe_timing_ms: grouped_attempts={d} grouped_successes={d} moe_grouped={d} moe_fallback={d} moe_grouped_input_copy={d} moe_grouped_input_upload={d} moe_grouped_ops={d} moe_grouped_sync_w1={d} moe_grouped_sync_w3={d} moe_grouped_sync_gate={d} moe_grouped_sync_w2={d} moe_grouped_sync_ops={d} moe_grouped_output_download={d} moe_grouped_scatter={d} moe_grouped_sync_scatter={d} moe_grouped_cleanup={d}\n",
            .{
                gpt_stats.moe_grouped_attempts,
                gpt_stats.moe_grouped_successes,
                @divTrunc(gpt_stats.moe_grouped_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_fallback_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_input_copy_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_input_upload_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_ops_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_sync_w1_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_sync_w3_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_sync_gate_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_sync_w2_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_sync_ops_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_output_download_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_scatter_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_sync_scatter_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.moe_grouped_cleanup_nanos, std.time.ns_per_ms),
            },
        );
        print(
            "gpt_overhead_ms: eval={d} eval_count={d} shared_expert_ffn={d} norm={d}\n",
            .{
                @divTrunc(gpt_stats.eval_nanos, std.time.ns_per_ms),
                gpt_stats.eval_count,
                @divTrunc(gpt_stats.shared_expert_ffn_nanos, std.time.ns_per_ms),
                @divTrunc(gpt_stats.norm_nanos, std.time.ns_per_ms),
            },
        );
        print(
            "gpt_block_counts: dense_attempts={d} dense_successes={d} gated_attempts={d} gated_successes={d} gated_input_attempts={d} gated_input_successes={d} gated_qkv_attempts={d} gated_qkv_successes={d}\n",
            .{
                gpt_stats.dense_block_attempts,
                gpt_stats.dense_block_successes,
                gpt_stats.gated_block_attempts,
                gpt_stats.gated_block_successes,
                gpt_stats.gated_block_input_attempts,
                gpt_stats.gated_block_input_successes,
                gpt_stats.gated_block_qkv_attempts,
                gpt_stats.gated_block_qkv_successes,
            },
        );
        if (comptime build_options.enable_cuda) {
            if (cuda_stats_after_generate) |cuda_stats| {
                print(
                    "cuda_runtime_counts: launches={d} syncs={d} upload_syncs={d} download_syncs={d} eval_syncs={d} alloc_calls={d} free_calls={d} temp_hits={d} temp_misses={d} temp_releases={d} temp_evictions={d} temp_cached_mb={d} deferred_free_queued={d} deferred_free_drains={d} deferred_free_forced_drains={d} deferred_free_pending_mb={d} deferred_free_reclaimed_mb={d}\n",
                    .{
                        cuda_stats.kernel_launches,
                        cuda_stats.stream_syncs,
                        cuda_stats.upload_syncs,
                        cuda_stats.download_syncs,
                        cuda_stats.eval_syncs,
                        cuda_stats.device_alloc_calls,
                        cuda_stats.device_free_calls,
                        cuda_stats.temp_buffer_hits,
                        cuda_stats.temp_buffer_misses,
                        cuda_stats.temp_buffer_releases,
                        cuda_stats.temp_buffer_evictions,
                        cuda_stats.temp_buffer_cached_bytes / (1024 * 1024),
                        cuda_stats.deferred_free_queued,
                        cuda_stats.deferred_free_drains,
                        cuda_stats.deferred_free_forced_drains,
                        cuda_stats.deferred_free_pending_bytes / (1024 * 1024),
                        cuda_stats.deferred_free_reclaimed_bytes / (1024 * 1024),
                    },
                );
                print(
                    "cuda_runtime_rates: launches_per_token={d:.3} syncs_per_token={d:.3}\n",
                    .{
                        perToken(cuda_stats.kernel_launches, result.tokens_used),
                        perToken(cuda_stats.stream_syncs, result.tokens_used),
                    },
                );
                if (cuda_generate_stats) |generate_stats| {
                    print(
                        "cuda_generate_counts: launches={d} syncs={d} upload_syncs={d} download_syncs={d} eval_syncs={d} alloc_calls={d} free_calls={d} temp_hits={d} temp_misses={d} temp_releases={d} temp_evictions={d} h2d={d} d2h={d} to_f32_calls={d} to_f32_bytes={d} argmax={d} norm={d} elementwise={d} scalar={d} qkv={d} linear={d} attention={d} deferred_free_queued={d} deferred_free_drains={d} deferred_free_forced_drains={d}\n",
                        .{
                            generate_stats.kernel_launches,
                            generate_stats.stream_syncs,
                            generate_stats.upload_syncs,
                            generate_stats.download_syncs,
                            generate_stats.eval_syncs,
                            generate_stats.device_alloc_calls,
                            generate_stats.device_free_calls,
                            generate_stats.temp_buffer_hits,
                            generate_stats.temp_buffer_misses,
                            generate_stats.temp_buffer_releases,
                            generate_stats.temp_buffer_evictions,
                            generate_stats.h2d_bytes,
                            generate_stats.d2h_bytes,
                            generate_stats.to_float32_calls,
                            generate_stats.to_float32_bytes,
                            generate_stats.launch_argmax,
                            generate_stats.launch_norm,
                            generate_stats.launch_elementwise,
                            generate_stats.launch_scalar,
                            generate_stats.launch_linear_qkv,
                            generate_stats.launch_linear,
                            generate_stats.launch_attention,
                            generate_stats.deferred_free_queued,
                            generate_stats.deferred_free_drains,
                            generate_stats.deferred_free_forced_drains,
                        },
                    );
                    print(
                        "cuda_generate_cross_backend_copy: copies={d} bytes={d} event_records={d} event_waits={d} sync_fallbacks={d}\n",
                        .{
                            generate_stats.cross_backend_copies,
                            generate_stats.cross_backend_copy_bytes,
                            generate_stats.cross_backend_event_records,
                            generate_stats.cross_backend_event_waits,
                            generate_stats.cross_backend_sync_fallbacks,
                        },
                    );
                    print(
                        "cuda_generate_pinned_scalar_transfers: uploads={d} upload_bytes={d} upload_fallbacks={d} upload_wrap_syncs={d} downloads={d} download_bytes={d} download_fallbacks={d}\n",
                        .{
                            generate_stats.pinned_scalar_uploads,
                            generate_stats.pinned_scalar_upload_bytes,
                            generate_stats.pinned_scalar_upload_fallbacks,
                            generate_stats.pinned_scalar_upload_wrap_syncs,
                            generate_stats.pinned_scalar_downloads,
                            generate_stats.pinned_scalar_download_bytes,
                            generate_stats.pinned_scalar_download_fallbacks,
                        },
                    );
                    print(
                        "cuda_generate_norm_launch_breakdown: layer={d} add_layer={d} rms={d} rms_add={d} rms_add_mul_scalar={d} rms_add_output_scale={d} rms_bare={d} head_rope={d}\n",
                        .{
                            generate_stats.launch_norm_layer,
                            generate_stats.launch_norm_add_layer,
                            generate_stats.launch_norm_rms,
                            generate_stats.launch_norm_rms_add,
                            generate_stats.launch_norm_rms_add_mul_scalar,
                            generate_stats.launch_norm_rms_add_output_scale,
                            generate_stats.launch_norm_rms_bare,
                            generate_stats.launch_norm_head_rope,
                        },
                    );
                    print(
                        "cuda_generate_attention_launch_breakdown: gqa_decode={d} gqa_generated={d} gqa_score_prework={d} gqa_score_prework_serial={d} gqa_score_prework_serial_hd256={d} gqa_score_prework_serial_hd512={d} gqa_score_prework_tiled64={d} gqa_score_prework_tiled64_hd256={d} gqa_score_prework_tiled64_hd512={d} gqa_score_prework_tiled64_fallbacks={d} gqa_score_prework_tiled64_forbidden_routes={d} gqa_score_prework_tiled64_symbol_fallbacks={d} gqa_fast={d} gqa_wide={d} gqa_shared={d} gqa_fast_fallbacks={d} gqa_prefill_fast={d} gqa_prefill_tiled={d} gqa_prefill_mma={d} gqa_prefill_mma_m32={d} gqa_prefill_paged_f16_d256={d} gqa_prefill_tiled_f16_exact={d} gqa_prefill_tiled_f16_exact_hd256={d} gqa_prefill_tiled_f16_exact_hd512={d} gqa_prefill_tiled_f16_warp={d} gqa_prefill_tiled_f16_warp_hd256={d} gqa_prefill_tiled_f16_warp_hd512={d}",
                        .{
                            generate_stats.launch_attention_gqa_decode,
                            generate_stats.launch_attention_gqa_decode_generated,
                            generate_stats.launch_attention_gqa_decode_score_prework,
                            generate_stats.launch_attention_gqa_decode_score_prework_serial,
                            generate_stats.launch_attention_gqa_decode_score_prework_serial_hd256,
                            generate_stats.launch_attention_gqa_decode_score_prework_serial_hd512,
                            generate_stats.launch_attention_gqa_decode_score_prework_tiled64,
                            generate_stats.launch_attention_gqa_decode_score_prework_tiled64_hd256,
                            generate_stats.launch_attention_gqa_decode_score_prework_tiled64_hd512,
                            generate_stats.launch_attention_gqa_decode_score_prework_tiled64_fallbacks,
                            generate_stats.launch_attention_gqa_decode_score_prework_tiled64_forbidden_routes,
                            generate_stats.launch_attention_gqa_decode_score_prework_tiled64_symbol_fallbacks,
                            generate_stats.launch_attention_gqa_decode_fast,
                            generate_stats.launch_attention_gqa_decode_wide,
                            generate_stats.launch_attention_gqa_decode_shared,
                            generate_stats.launch_attention_gqa_decode_fast_fallbacks,
                            generate_stats.launch_attention_gqa_prefill_fast,
                            generate_stats.launch_attention_gqa_prefill_tiled,
                            generate_stats.launch_attention_gqa_prefill_mma,
                            generate_stats.launch_attention_gqa_prefill_mma_m32,
                            generate_stats.launch_attention_gqa_prefill_paged_f16_d256,
                            generate_stats.launch_attention_gqa_prefill_tiled_f16_exact,
                            generate_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd256,
                            generate_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd512,
                            generate_stats.launch_attention_gqa_prefill_tiled_f16_warp,
                            generate_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd256,
                            generate_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd512,
                        },
                    );
                    print(
                        " gqa_prefill_flash_f16_sm89={d} gqa_prefill_flash_hd256_q512={d} gqa_prefill_flash_hd256_q3={d} gqa_prefill_flash_hd512_q512={d} gqa_prefill_flash_hd512_q3={d} gqa_prefill_flash_fallbacks={d} gqa_prefill_flash_ineligible_fallbacks={d} gqa_prefill_flash_symbol_fallbacks={d} gqa_prefill_flash_fallback_hd256_q512={d} gqa_prefill_flash_fallback_hd256_q3={d} gqa_prefill_flash_fallback_hd512_q512={d} gqa_prefill_flash_fallback_hd512_q3={d} gqa_scalar={d}\n",
                        .{
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallbacks,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512,
                            generate_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3,
                            generate_stats.launch_attention_gqa_scalar,
                        },
                    );
                    print(
                        "cuda_generate_decode_splitk_online_sm89: active={d} hd256={d} hd512={d} fallbacks={d} ineligible_fallbacks={d} symbol_fallbacks={d} forbidden_routes={d}\n",
                        .{
                            generate_stats.launch_attention_gqa_decode_splitk_online_sm89,
                            generate_stats.launch_attention_gqa_decode_splitk_online_sm89_hd256,
                            generate_stats.launch_attention_gqa_decode_splitk_online_sm89_hd512,
                            generate_stats.launch_attention_gqa_decode_splitk_online_sm89_fallbacks,
                            generate_stats.launch_attention_gqa_decode_splitk_online_sm89_ineligible_fallbacks,
                            generate_stats.launch_attention_gqa_decode_splitk_online_sm89_symbol_fallbacks,
                            generate_stats.launch_attention_gqa_decode_splitk_online_sm89_forbidden_routes,
                        },
                    );
                    print(
                        "cuda_generate_rates: launches_per_token={d:.3} syncs_per_token={d:.3}\n",
                        .{
                            perToken(generate_stats.kernel_launches, result.tokens_used),
                            perToken(generate_stats.stream_syncs, result.tokens_used),
                        },
                    );
                    print(
                        "cuda_generate_graph_capture_counts: begins={d} replays={d} discards={d} instantiates={d} update_successes={d} update_failures={d} update_unavailable={d} scalar_updates={d} persistent_replays={d} capacity_skips={d} route_downgrades={d}\n",
                        .{
                            generate_stats.cuda_graph_capture_begins,
                            generate_stats.cuda_graph_capture_replays,
                            generate_stats.cuda_graph_capture_discards,
                            generate_stats.cuda_graph_capture_instantiates,
                            generate_stats.cuda_graph_capture_update_successes,
                            generate_stats.cuda_graph_capture_update_failures,
                            generate_stats.cuda_graph_capture_update_unavailable,
                            generate_stats.cuda_graph_capture_scalar_updates,
                            generate_stats.cuda_graph_capture_persistent_replays,
                            generate_stats.cuda_graph_capture_capacity_skips,
                            generate_stats.capture_route_downgrades,
                        },
                    );
                    print(
                        "cuda_generate_temp_arena_plan: observations={d} activations={d} invalidations={d} slots={d}\n",
                        .{
                            generate_stats.cuda_temp_arena_plan_observations,
                            generate_stats.cuda_temp_arena_plan_activations,
                            generate_stats.cuda_temp_arena_plan_invalidations,
                            generate_stats.cuda_temp_arena_plan_slots,
                        },
                    );
                    print(
                        "cuda_generate_lm_head_argmax_counts: fused_q8={d} fused_q4_0={d} fused_q4_0_q8_1={d} q4_0_q8_1_fallbacks={d} fused_q4={d} fused_q6={d} generated_q6_k_q8_1_hits={d} generated_q6_k_q8_1_fallbacks={d} fallbacks={d}\n",
                        .{
                            generate_stats.lm_head_argmax_fused_q8,
                            generate_stats.lm_head_argmax_fused_q4_0,
                            generate_stats.lm_head_argmax_fused_q4_0_q8_1,
                            generate_stats.lm_head_argmax_q4_0_q8_1_fallbacks,
                            generate_stats.lm_head_argmax_fused_q4,
                            generate_stats.lm_head_argmax_fused_q6,
                            generate_stats.lm_head_argmax_generated_q6_k_q8_1_hits,
                            generate_stats.lm_head_argmax_generated_q6_k_q8_1_fallbacks,
                            generate_stats.lm_head_argmax_fallbacks,
                        },
                    );
                    print(
                        "cuda_generate_epilogue_fusion_counts: activation_multiply={d} linear_activation_slice_q4_0={d} add_mul_scalar={d} rms_norm_add={d} rms_norm_add_output_scale={d} rms_norm_add_weighted_embedding_q6_k={d} rms_norm_add_output_scale_fallbacks={d} gated_down_q8={d} gated_down_q4_0={d} gated_down_q4_0_precompute={d} gated_down_q4_0_tile4={d} gated_down_q4_0_tile8={d} gated_down_q4_0_tile16={d} gated_down_q4={d} gated_down_fallbacks={d}\n",
                        .{
                            generate_stats.activation_multiply_fused,
                            generate_stats.linear_activation_slice_fused_q4_0,
                            generate_stats.add_mul_scalar_fused,
                            generate_stats.rms_norm_add_fused,
                            generate_stats.rms_norm_add_output_scale_fused,
                            generate_stats.rms_norm_add_weighted_embedding_fused_q6_k,
                            generate_stats.rms_norm_add_output_scale_fallbacks,
                            generate_stats.gated_down_fused_q8,
                            generate_stats.gated_down_fused_q4_0,
                            generate_stats.gated_down_fused_q4_0_precompute,
                            generate_stats.gated_down_fused_q4_0_tile4,
                            generate_stats.gated_down_fused_q4_0_tile8,
                            generate_stats.gated_down_fused_q4_0_tile16,
                            generate_stats.gated_down_fused_q4,
                            generate_stats.gated_down_fallbacks,
                        },
                    );
                    print(
                        "cuda_generate_ple_gate_prefill: mirror_first_hits={d} mirror_first_ineligible={d} decode_q4_fused_preserved={d}\n",
                        .{
                            generate_stats.ple_gate_prefill_bf16_mirror_first_hits,
                            generate_stats.ple_gate_prefill_bf16_mirror_first_ineligible,
                            generate_stats.ple_gate_decode_q4_fused_preserved,
                        },
                    );
                    print(
                        "cuda_generate_decoder_runtime_counts: linear_prepares={d} linear_prepare_misses={d} rms_prepares={d} rms_prepare_misses={d} linear_apply_hits={d} linear_apply_misses={d} linear_pair_apply_hits={d} linear_qkv_apply_hits={d} rms_apply_hits={d} rms_apply_misses={d} attention_residual_attempts={d} attention_residual_hits={d} attention_residual_misses={d} gated_ffn_attempts={d} gated_ffn_hits={d} gated_ffn_misses={d} pinned_eviction_skips={d}\n",
                        .{
                            generate_stats.decoder_runtime_linear_slot_prepares,
                            generate_stats.decoder_runtime_linear_slot_prepare_misses,
                            generate_stats.decoder_runtime_rms_norm_slot_prepares,
                            generate_stats.decoder_runtime_rms_norm_slot_prepare_misses,
                            generate_stats.decoder_runtime_linear_apply_hits,
                            generate_stats.decoder_runtime_linear_apply_misses,
                            generate_stats.decoder_runtime_linear_pair_apply_hits,
                            generate_stats.decoder_runtime_linear_qkv_apply_hits,
                            generate_stats.decoder_runtime_rms_norm_apply_hits,
                            generate_stats.decoder_runtime_rms_norm_apply_misses,
                            generate_stats.decoder_runtime_attention_residual_attempts,
                            generate_stats.decoder_runtime_attention_residual_hits,
                            generate_stats.decoder_runtime_attention_residual_misses,
                            generate_stats.decoder_runtime_gated_ffn_attempts,
                            generate_stats.decoder_runtime_gated_ffn_hits,
                            generate_stats.decoder_runtime_gated_ffn_misses,
                            generate_stats.decoder_runtime_pinned_eviction_skips,
                        },
                    );
                    var cuda_profile_line_buf: [768]u8 = undefined;
                    print("{s}\n", .{session_factory.formatCudaDecodeProfileLine(&cuda_profile_line_buf, generate_stats)});
                    print("{s}\n", .{session_factory.formatCudaPrefillProfileLine(&cuda_profile_line_buf, generate_stats)});
                }
                print(
                    "cuda_eval_breakdown: requests={d} skipped_eager={d} forced_syncs={d}\n",
                    .{
                        cuda_stats.eval_requests,
                        cuda_stats.eval_skipped_eager,
                        cuda_stats.eval_forced_syncs,
                    },
                );
                print(
                    "cuda_runtime_bytes: h2d={d} d2h={d} d2d={d} resident_weights={d} device_allocated={d}\n",
                    .{
                        cuda_stats.h2d_bytes,
                        cuda_stats.d2h_bytes,
                        cuda_stats.d2d_bytes,
                        cuda_stats.resident_weight_bytes,
                        cuda_stats.device_allocated_bytes,
                    },
                );
                if (cuda_stats.a4b_resident_source_count != 0) {
                    print(
                        "cuda_a4b_runtime: resident_source_bytes={d} resident_source_count={d} route_calls={d} decode_calls={d} prefill_calls={d} fallbacks=0\n",
                        .{
                            cuda_stats.a4b_resident_source_bytes,
                            cuda_stats.a4b_resident_source_count,
                            cuda_stats.a4b_route_calls,
                            cuda_stats.a4b_decode_calls,
                            cuda_stats.a4b_prefill_calls,
                        },
                    );
                }
                print(
                    "cuda_cross_backend_copy: copies={d} bytes={d} event_records={d} event_waits={d} sync_fallbacks={d}\n",
                    .{
                        cuda_stats.cross_backend_copies,
                        cuda_stats.cross_backend_copy_bytes,
                        cuda_stats.cross_backend_event_records,
                        cuda_stats.cross_backend_event_waits,
                        cuda_stats.cross_backend_sync_fallbacks,
                    },
                );
                print(
                    "cuda_lazy_profile: prefetch_enqueues={d} prefetch_duplicates={d} prefetch_missing={d} prefetch_cancelled_for_demand={d} drain_calls={d} demand_loads={d} host_prefetch_hits={d} host_load_ms={d} page_touch_ms={d} upload_ms={d} uploaded_mb={d}\n",
                    .{
                        cuda_stats.lazy_prefetch_enqueues,
                        cuda_stats.lazy_prefetch_duplicates,
                        cuda_stats.lazy_prefetch_missing,
                        cuda_stats.lazy_prefetch_cancelled_for_demand,
                        cuda_stats.lazy_prefetch_drain_calls,
                        cuda_stats.lazy_demand_loads,
                        cuda_stats.lazy_host_prefetch_hits,
                        cuda_stats.lazy_host_load_ns / 1_000_000,
                        cuda_stats.lazy_host_page_touch_ns / 1_000_000,
                        cuda_stats.lazy_upload_ns / 1_000_000,
                        cuda_stats.lazy_uploaded_bytes / (1024 * 1024),
                    },
                );
                print(
                    "cuda_ffn_stream_profile: requests={d} hits={d} misses={d} fallbacks={d} evictions={d} read_ms={d} h2d_ms={d} read_mb={d} uploaded_mb={d} resident_mb={d} fadvise_calls={d}\n",
                    .{
                        cuda_stats.ffn_stream_requests,
                        cuda_stats.ffn_stream_hits,
                        cuda_stats.ffn_stream_misses,
                        cuda_stats.ffn_stream_fallbacks,
                        cuda_stats.ffn_stream_evictions,
                        cuda_stats.ffn_stream_read_ns / 1_000_000,
                        cuda_stats.ffn_stream_h2d_ns / 1_000_000,
                        cuda_stats.ffn_stream_read_bytes / (1024 * 1024),
                        cuda_stats.ffn_stream_uploaded_bytes / (1024 * 1024),
                        cuda_stats.ffn_stream_resident_bytes / (1024 * 1024),
                        cuda_stats.ffn_stream_fadvise_calls,
                    },
                );
                print(
                    "cuda_dense_stream_profile: requests={d} hits={d} misses={d} fallbacks={d} evictions={d} read_ms={d} h2d_ms={d} read_mb={d} uploaded_mb={d} resident_mb={d} fadvise_calls={d} attention_loads={d} mlp_loads={d}\n",
                    .{
                        cuda_stats.dense_stream_requests,
                        cuda_stats.dense_stream_hits,
                        cuda_stats.dense_stream_misses,
                        cuda_stats.dense_stream_fallbacks,
                        cuda_stats.dense_stream_evictions,
                        cuda_stats.dense_stream_read_ns / 1_000_000,
                        cuda_stats.dense_stream_h2d_ns / 1_000_000,
                        cuda_stats.dense_stream_read_bytes / (1024 * 1024),
                        cuda_stats.dense_stream_uploaded_bytes / (1024 * 1024),
                        cuda_stats.dense_stream_resident_bytes / (1024 * 1024),
                        cuda_stats.dense_stream_fadvise_calls,
                        cuda_stats.dense_stream_attention_loads,
                        cuda_stats.dense_stream_mlp_loads,
                    },
                );
                print(
                    "cuda_dense_prefetch_profile: enqueues={d} duplicates={d} ready_hits={d} inflight_steals={d} sync_reads={d} evictions={d} failures={d} host_read_ms={d} demand_wait_ms={d} upload_ms={d} resident_mb={d} read_mb={d}\n",
                    .{
                        cuda_stats.dense_prefetch_enqueues,
                        cuda_stats.dense_prefetch_duplicates,
                        cuda_stats.dense_prefetch_ready_hits,
                        cuda_stats.dense_prefetch_inflight_steals,
                        cuda_stats.dense_prefetch_sync_reads,
                        cuda_stats.dense_prefetch_evictions,
                        cuda_stats.dense_prefetch_failures,
                        cuda_stats.dense_prefetch_host_read_ns / 1_000_000,
                        cuda_stats.dense_prefetch_demand_wait_ns / 1_000_000,
                        cuda_stats.dense_prefetch_upload_ns / 1_000_000,
                        cuda_stats.dense_prefetch_resident_bytes / (1024 * 1024),
                        cuda_stats.dense_prefetch_read_bytes / (1024 * 1024),
                    },
                );
                const attributed_launches =
                    cuda_stats.launch_embedding +
                    cuda_stats.launch_linear +
                    cuda_stats.launch_linear_qkv +
                    cuda_stats.launch_norm +
                    cuda_stats.launch_rope +
                    cuda_stats.launch_attention +
                    cuda_stats.launch_elementwise +
                    cuda_stats.launch_scalar +
                    cuda_stats.launch_argmax +
                    cuda_stats.launch_other;
                const unattributed_launches = if (cuda_stats.kernel_launches >= attributed_launches)
                    cuda_stats.kernel_launches - attributed_launches
                else
                    0;
                print(
                    "cuda_launch_breakdown: embedding={d} linear={d} qkv={d} norm={d} rope={d} attention={d} elementwise={d} scalar={d} argmax={d} other={d} unattributed={d}\n",
                    .{
                        cuda_stats.launch_embedding,
                        cuda_stats.launch_linear,
                        cuda_stats.launch_linear_qkv,
                        cuda_stats.launch_norm,
                        cuda_stats.launch_rope,
                        cuda_stats.launch_attention,
                        cuda_stats.launch_elementwise,
                        cuda_stats.launch_scalar,
                        cuda_stats.launch_argmax,
                        cuda_stats.launch_other,
                        unattributed_launches,
                    },
                );
                print(
                    "cuda_norm_launch_breakdown: layer={d} add_layer={d} rms={d} rms_add={d} rms_add_mul_scalar={d} rms_add_output_scale={d} rms_bare={d} head_rope={d}\n",
                    .{
                        cuda_stats.launch_norm_layer,
                        cuda_stats.launch_norm_add_layer,
                        cuda_stats.launch_norm_rms,
                        cuda_stats.launch_norm_rms_add,
                        cuda_stats.launch_norm_rms_add_mul_scalar,
                        cuda_stats.launch_norm_rms_add_output_scale,
                        cuda_stats.launch_norm_rms_bare,
                        cuda_stats.launch_norm_head_rope,
                    },
                );
                print(
                    "cuda_attention_launch_breakdown: gqa_decode={d} gqa_generated={d} gqa_score_prework={d} gqa_score_prework_serial={d} gqa_score_prework_serial_hd256={d} gqa_score_prework_serial_hd512={d} gqa_score_prework_tiled64={d} gqa_score_prework_tiled64_hd256={d} gqa_score_prework_tiled64_hd512={d} gqa_score_prework_tiled64_fallbacks={d} gqa_score_prework_tiled64_forbidden_routes={d} gqa_score_prework_tiled64_symbol_fallbacks={d} gqa_fast={d} gqa_wide={d} gqa_shared={d} gqa_fast_fallbacks={d} gqa_prefill_fast={d} gqa_prefill_tiled={d} gqa_prefill_mma={d} gqa_prefill_mma_m32={d} gqa_prefill_paged_f16_d256={d} gqa_prefill_tiled_f16_exact={d} gqa_prefill_tiled_f16_exact_hd256={d} gqa_prefill_tiled_f16_exact_hd512={d} gqa_prefill_tiled_f16_warp={d} gqa_prefill_tiled_f16_warp_hd256={d} gqa_prefill_tiled_f16_warp_hd512={d}",
                    .{
                        cuda_stats.launch_attention_gqa_decode,
                        cuda_stats.launch_attention_gqa_decode_generated,
                        cuda_stats.launch_attention_gqa_decode_score_prework,
                        cuda_stats.launch_attention_gqa_decode_score_prework_serial,
                        cuda_stats.launch_attention_gqa_decode_score_prework_serial_hd256,
                        cuda_stats.launch_attention_gqa_decode_score_prework_serial_hd512,
                        cuda_stats.launch_attention_gqa_decode_score_prework_tiled64,
                        cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_hd256,
                        cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_hd512,
                        cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_fallbacks,
                        cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_forbidden_routes,
                        cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_symbol_fallbacks,
                        cuda_stats.launch_attention_gqa_decode_fast,
                        cuda_stats.launch_attention_gqa_decode_wide,
                        cuda_stats.launch_attention_gqa_decode_shared,
                        cuda_stats.launch_attention_gqa_decode_fast_fallbacks,
                        cuda_stats.launch_attention_gqa_prefill_fast,
                        cuda_stats.launch_attention_gqa_prefill_tiled,
                        cuda_stats.launch_attention_gqa_prefill_mma,
                        cuda_stats.launch_attention_gqa_prefill_mma_m32,
                        cuda_stats.launch_attention_gqa_prefill_paged_f16_d256,
                        cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact,
                        cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd256,
                        cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd512,
                        cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp,
                        cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd256,
                        cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd512,
                    },
                );
                print(
                    " gqa_prefill_flash_f16_sm89={d} gqa_prefill_flash_hd256_q512={d} gqa_prefill_flash_hd256_q3={d} gqa_prefill_flash_hd512_q512={d} gqa_prefill_flash_hd512_q3={d} gqa_prefill_flash_fallbacks={d} gqa_prefill_flash_ineligible_fallbacks={d} gqa_prefill_flash_symbol_fallbacks={d} gqa_prefill_flash_fallback_hd256_q512={d} gqa_prefill_flash_fallback_hd256_q3={d} gqa_prefill_flash_fallback_hd512_q512={d} gqa_prefill_flash_fallback_hd512_q3={d} gqa_scalar={d}\n",
                    .{
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallbacks,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512,
                        cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3,
                        cuda_stats.launch_attention_gqa_scalar,
                    },
                );
                print(
                    "cuda_decode_splitk_online_sm89: active={d} hd256={d} hd512={d} fallbacks={d} ineligible_fallbacks={d} symbol_fallbacks={d} forbidden_routes={d}\n",
                    .{
                        cuda_stats.launch_attention_gqa_decode_splitk_online_sm89,
                        cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_hd256,
                        cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_hd512,
                        cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_fallbacks,
                        cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_ineligible_fallbacks,
                        cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_symbol_fallbacks,
                        cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_forbidden_routes,
                    },
                );
                print(
                    "cuda_scalar_launch_breakdown: multiply_immediate={d} add_immediate={d} device_broadcast={d}\n",
                    .{
                        cuda_stats.launch_scalar_multiply_immediate,
                        cuda_stats.launch_scalar_add_immediate,
                        cuda_stats.launch_scalar_device_broadcast,
                    },
                );
                print(
                    "cuda_transfer_breakdown: from_f32_calls={d} from_f32_bytes={d} to_f32_calls={d} to_f32_bytes={d} upload_owned_calls={d} upload_owned_bytes={d} download_alloc_calls={d} download_alloc_bytes={d}\n",
                    .{
                        cuda_stats.from_float32_calls,
                        cuda_stats.from_float32_bytes,
                        cuda_stats.to_float32_calls,
                        cuda_stats.to_float32_bytes,
                        cuda_stats.upload_owned_host_calls,
                        cuda_stats.upload_owned_host_bytes,
                        cuda_stats.download_alloc_calls,
                        cuda_stats.download_alloc_bytes,
                    },
                );
                print(
                    "cuda_pinned_scalar_transfers: uploads={d} upload_bytes={d} upload_fallbacks={d} upload_wrap_syncs={d} downloads={d} download_bytes={d} download_fallbacks={d}\n",
                    .{
                        cuda_stats.pinned_scalar_uploads,
                        cuda_stats.pinned_scalar_upload_bytes,
                        cuda_stats.pinned_scalar_upload_fallbacks,
                        cuda_stats.pinned_scalar_upload_wrap_syncs,
                        cuda_stats.pinned_scalar_downloads,
                        cuda_stats.pinned_scalar_download_bytes,
                        cuda_stats.pinned_scalar_download_fallbacks,
                    },
                );
                print(
                    "cuda_transfer_buckets: upload_le16={d} upload_le1k={d} upload_le8k={d} upload_le32k={d} upload_le256k={d} upload_gt256k={d} download_le16={d} download_le1k={d} download_le8k={d} download_le32k={d} download_le256k={d} download_gt256k={d}\n",
                    .{
                        cuda_stats.upload_bucket_le_16,
                        cuda_stats.upload_bucket_le_1k,
                        cuda_stats.upload_bucket_le_8k,
                        cuda_stats.upload_bucket_le_32k,
                        cuda_stats.upload_bucket_le_256k,
                        cuda_stats.upload_bucket_gt_256k,
                        cuda_stats.download_bucket_le_16,
                        cuda_stats.download_bucket_le_1k,
                        cuda_stats.download_bucket_le_8k,
                        cuda_stats.download_bucket_le_32k,
                        cuda_stats.download_bucket_le_256k,
                        cuda_stats.download_bucket_gt_256k,
                    },
                );
                print(
                    "cuda_device_op_counts: add_scalar={d} rms_norm_bare={d}\n",
                    .{
                        cuda_stats.add_scalar_calls,
                        cuda_stats.rms_norm_bare_calls,
                    },
                );
                print("cuda_upload_top_sizes:", .{});
                for (cuda_stats.upload_top_sizes, cuda_stats.upload_top_counts) |size, count| {
                    if (size != 0 and count != 0) print(" {d}x{d}", .{ count, size });
                }
                print("\n", .{});
                print("cuda_download_top_sizes:", .{});
                for (cuda_stats.download_top_sizes, cuda_stats.download_top_counts) |size, count| {
                    if (size != 0 and count != 0) print(" {d}x{d}", .{ count, size });
                }
                print("\n", .{});
                print(
                    "cuda_fallback_counts: host_attention={d} rope={d} rope_per_item={d} gqa_dense={d} paged_attention={d}\n",
                    .{
                        cuda_stats.host_attention_fallbacks,
                        cuda_stats.rope_host_fallbacks,
                        cuda_stats.rope_per_item_host_fallbacks,
                        cuda_stats.gqa_dense_host_fallbacks,
                        cuda_stats.paged_attention_host_fallbacks,
                    },
                );
                print(
                    "cuda_qkv_counts: fused_q8={d} fused_q4_0={d} fused_q4_0_tile4={d} fused_q4_0_tile8={d} fused_q4={d} fused_q4_q4_f32={d} fused_f32={d} fused_f16={d} fallback_unsupported={d} kernel_unavailable={d}\n",
                    .{
                        cuda_stats.qkv_fused_q8,
                        cuda_stats.qkv_fused_q4_0,
                        cuda_stats.qkv_fused_q4_0_tile4,
                        cuda_stats.qkv_fused_q4_0_tile8,
                        cuda_stats.qkv_fused_q4,
                        cuda_stats.qkv_fused_q4_q4_f32,
                        cuda_stats.qkv_fused_f32,
                        cuda_stats.qkv_fused_f16,
                        cuda_stats.qkv_fallback_unsupported,
                        cuda_stats.qkv_kernel_unavailable,
                    },
                );
                print(
                    "cuda_q4_0_q8_1_prefill_counts: linear={d} linear_rows2={d} linear_rows4={d} linear_rows8_c4={d} linear_e4b_down_rows={d} linear_generic_rows={d} linear_tile8_rows={d} qkv={d} qkv_rows4={d} qkv_tile8_rows={d} qkv_tile8_w8_rows={d} pair={d} pair_rows2={d} pair_rows4={d} pair_rows8_c2={d} pair_rows16_c1={d} pair_generic_rows={d} pair_tile8_rows={d} gated_down={d} gated_down_rows2={d} gated_down_rows4={d} gated_down_rows8_c4={d} gated_down_e4b_down_rows={d} gated_down_generic_rows={d} gated_down_tile8_rows={d}\n",
                    .{
                        cuda_stats.q4_0_q8_1_prefill_linear_hits,
                        cuda_stats.q4_0_q8_1_prefill_linear_rows2_hits,
                        cuda_stats.q4_0_q8_1_prefill_linear_rows4_hits,
                        cuda_stats.q4_0_q8_1_prefill_linear_rows8_c4_hits,
                        cuda_stats.q4_0_q8_1_prefill_linear_e4b_down_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_linear_generic_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_linear_tile8_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_qkv_hits,
                        cuda_stats.q4_0_q8_1_prefill_qkv_rows4_hits,
                        cuda_stats.q4_0_q8_1_prefill_qkv_tile8_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_qkv_tile8_w8_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_pair_hits,
                        cuda_stats.q4_0_q8_1_prefill_pair_rows2_hits,
                        cuda_stats.q4_0_q8_1_prefill_pair_rows4_hits,
                        cuda_stats.q4_0_q8_1_prefill_pair_rows8_c2_hits,
                        cuda_stats.q4_0_q8_1_prefill_pair_rows16_c1_hits,
                        cuda_stats.q4_0_q8_1_prefill_pair_generic_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_pair_tile8_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_gated_down_hits,
                        cuda_stats.q4_0_q8_1_prefill_gated_down_rows2_hits,
                        cuda_stats.q4_0_q8_1_prefill_gated_down_rows4_hits,
                        cuda_stats.q4_0_q8_1_prefill_gated_down_rows8_c4_hits,
                        cuda_stats.q4_0_q8_1_prefill_gated_down_e4b_down_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_gated_down_generic_rows_hits,
                        cuda_stats.q4_0_q8_1_prefill_gated_down_tile8_rows_hits,
                    },
                );
                print(
                    "cuda_linear_pair_counts: fused_q8={d} fused_q4_0={d} fused_q4_0_activation={d} fused_q4_0_tile4={d} fused_q4_0_tile8={d} fused_q4={d} fallbacks={d}\n",
                    .{
                        cuda_stats.linear_pair_fused_q8,
                        cuda_stats.linear_pair_fused_q4_0,
                        cuda_stats.linear_pair_fused_q4_0_activation,
                        cuda_stats.linear_pair_fused_q4_0_tile4,
                        cuda_stats.linear_pair_fused_q4_0_tile8,
                        cuda_stats.linear_pair_fused_q4,
                        cuda_stats.linear_pair_fallbacks,
                    },
                );
                print(
                    "cuda_lm_head_argmax_counts: fused_q8={d} fused_q4_0={d} fused_q4_0_q8_1={d} q4_0_q8_1_fallbacks={d} fused_q4={d} fused_q6={d} generated_q6_k_q8_1_hits={d} generated_q6_k_q8_1_fallbacks={d} fallbacks={d}\n",
                    .{
                        cuda_stats.lm_head_argmax_fused_q8,
                        cuda_stats.lm_head_argmax_fused_q4_0,
                        cuda_stats.lm_head_argmax_fused_q4_0_q8_1,
                        cuda_stats.lm_head_argmax_q4_0_q8_1_fallbacks,
                        cuda_stats.lm_head_argmax_fused_q4,
                        cuda_stats.lm_head_argmax_fused_q6,
                        cuda_stats.lm_head_argmax_generated_q6_k_q8_1_hits,
                        cuda_stats.lm_head_argmax_generated_q6_k_q8_1_fallbacks,
                        cuda_stats.lm_head_argmax_fallbacks,
                    },
                );
                print(
                    "cuda_epilogue_fusion_counts: activation_multiply={d} linear_activation_slice_q4_0={d} add_mul_scalar={d} rms_norm_add={d} rms_norm_add_output_scale={d} rms_norm_add_weighted_embedding_q6_k={d} rms_norm_add_output_scale_fallbacks={d} gated_down_q8={d} gated_down_q4_0={d} gated_down_q4_0_precompute={d} gated_down_q4_0_tile4={d} gated_down_q4_0_tile8={d} gated_down_q4_0_tile16={d} gated_down_q4={d} gated_down_fallbacks={d}\n",
                    .{
                        cuda_stats.activation_multiply_fused,
                        cuda_stats.linear_activation_slice_fused_q4_0,
                        cuda_stats.add_mul_scalar_fused,
                        cuda_stats.rms_norm_add_fused,
                        cuda_stats.rms_norm_add_output_scale_fused,
                        cuda_stats.rms_norm_add_weighted_embedding_fused_q6_k,
                        cuda_stats.rms_norm_add_output_scale_fallbacks,
                        cuda_stats.gated_down_fused_q8,
                        cuda_stats.gated_down_fused_q4_0,
                        cuda_stats.gated_down_fused_q4_0_precompute,
                        cuda_stats.gated_down_fused_q4_0_tile4,
                        cuda_stats.gated_down_fused_q4_0_tile8,
                        cuda_stats.gated_down_fused_q4_0_tile16,
                        cuda_stats.gated_down_fused_q4,
                        cuda_stats.gated_down_fallbacks,
                    },
                );
                print(
                    "cuda_ple_gate_prefill: mirror_first_hits={d} mirror_first_ineligible={d} decode_q4_fused_preserved={d}\n",
                    .{
                        cuda_stats.ple_gate_prefill_bf16_mirror_first_hits,
                        cuda_stats.ple_gate_prefill_bf16_mirror_first_ineligible,
                        cuda_stats.ple_gate_decode_q4_fused_preserved,
                    },
                );
                print(
                    "cuda_decoder_runtime_counts: linear_prepares={d} linear_prepare_misses={d} rms_prepares={d} rms_prepare_misses={d} linear_apply_hits={d} linear_apply_misses={d} linear_pair_apply_hits={d} linear_qkv_apply_hits={d} rms_apply_hits={d} rms_apply_misses={d} attention_residual_attempts={d} attention_residual_hits={d} attention_residual_misses={d} gated_ffn_attempts={d} gated_ffn_hits={d} gated_ffn_misses={d} pinned_eviction_skips={d}\n",
                    .{
                        cuda_stats.decoder_runtime_linear_slot_prepares,
                        cuda_stats.decoder_runtime_linear_slot_prepare_misses,
                        cuda_stats.decoder_runtime_rms_norm_slot_prepares,
                        cuda_stats.decoder_runtime_rms_norm_slot_prepare_misses,
                        cuda_stats.decoder_runtime_linear_apply_hits,
                        cuda_stats.decoder_runtime_linear_apply_misses,
                        cuda_stats.decoder_runtime_linear_pair_apply_hits,
                        cuda_stats.decoder_runtime_linear_qkv_apply_hits,
                        cuda_stats.decoder_runtime_rms_norm_apply_hits,
                        cuda_stats.decoder_runtime_rms_norm_apply_misses,
                        cuda_stats.decoder_runtime_attention_residual_attempts,
                        cuda_stats.decoder_runtime_attention_residual_hits,
                        cuda_stats.decoder_runtime_attention_residual_misses,
                        cuda_stats.decoder_runtime_gated_ffn_attempts,
                        cuda_stats.decoder_runtime_gated_ffn_hits,
                        cuda_stats.decoder_runtime_gated_ffn_misses,
                        cuda_stats.decoder_runtime_pinned_eviction_skips,
                    },
                );
                print(
                    "cuda_bf16_counts: cublaslt_linear={d} cublaslt_qkv={d} cublaslt_activation_staging={d} cublaslt_activation_mirror={d} cublaslt_fallbacks={d} cublaslt_tuning_tuned={d} cublaslt_tuning_heuristic={d} cublaslt_tuning_api_fallbacks={d} scalar_linear={d} scalar_qkv={d} rms_norm_bf16_mirror={d}\n",
                    .{
                        cuda_stats.bf16_cublaslt_linear_calls,
                        cuda_stats.bf16_cublaslt_qkv_calls,
                        cuda_stats.bf16_cublaslt_activation_staging_calls,
                        cuda_stats.bf16_cublaslt_activation_mirror_hits,
                        cuda_stats.bf16_cublaslt_fallbacks,
                        cuda_stats.bf16_cublaslt_tuning_tuned_calls,
                        cuda_stats.bf16_cublaslt_tuning_heuristic_calls,
                        cuda_stats.bf16_cublaslt_tuning_api_fallbacks,
                        cuda_stats.bf16_scalar_linear_calls,
                        cuda_stats.bf16_scalar_qkv_calls,
                        cuda_stats.rms_norm_bf16_mirror_hits,
                    },
                );
                print(
                    "cuda_q4k_fast_counts: decode_hits={d} decode_fallbacks={d}\n",
                    .{
                        cuda_stats.q4k_decode_fast_hits,
                        cuda_stats.q4k_decode_fast_fallbacks,
                    },
                );
                print(
                    "cuda_q4_0_generated_counts: mmv_hits={d} mmv_fallbacks={d} mm_hits={d} mm_fallbacks={d} pair_hits={d} pair_fallbacks={d} pair_q8_hits={d} pair_q8_fallbacks={d} down_q8_hits={d} down_q8_fallbacks={d} e2b_pair_q8_hits={d} e2b_pair_q8_fallbacks={d} e2b_down_q8_hits={d} e2b_down_q8_fallbacks={d} e2b_pair_only_hits={d} e2b_pair_only_fallbacks={d} e2b_exact_pair_f32_hits={d} e2b_exact_pair_f32_fallbacks={d} e2b_exact_down_f32_hits={d} e2b_exact_down_f32_fallbacks={d} catalog_resolve_attempts={d} catalog_resolve_misses={d} catalog_hits={d} catalog_fallbacks={d}\n",
                    .{
                        cuda_stats.q4_0_generated_mmv_hits,
                        cuda_stats.q4_0_generated_mmv_fallbacks,
                        cuda_stats.q4_0_generated_mm_hits,
                        cuda_stats.q4_0_generated_mm_fallbacks,
                        cuda_stats.q4_0_generated_pair_hits,
                        cuda_stats.q4_0_generated_pair_fallbacks,
                        cuda_stats.q4_0_generated_pair_q8_hits,
                        cuda_stats.q4_0_generated_pair_q8_fallbacks,
                        cuda_stats.q4_0_generated_down_q8_hits,
                        cuda_stats.q4_0_generated_down_q8_fallbacks,
                        cuda_stats.q4_0_generated_e2b_pair_q8_hits,
                        cuda_stats.q4_0_generated_e2b_pair_q8_fallbacks,
                        cuda_stats.q4_0_generated_e2b_down_q8_hits,
                        cuda_stats.q4_0_generated_e2b_down_q8_fallbacks,
                        cuda_stats.q4_0_generated_e2b_pair_only_hits,
                        cuda_stats.q4_0_generated_e2b_pair_only_fallbacks,
                        cuda_stats.q4_0_generated_e2b_exact_pair_f32_hits,
                        cuda_stats.q4_0_generated_e2b_exact_pair_f32_fallbacks,
                        cuda_stats.q4_0_generated_e2b_exact_down_f32_hits,
                        cuda_stats.q4_0_generated_e2b_exact_down_f32_fallbacks,
                        cuda_stats.generated_kernel_catalog_resolve_attempts,
                        cuda_stats.generated_kernel_catalog_resolve_misses,
                        cuda_stats.generated_kernel_catalog_hits,
                        cuda_stats.generated_kernel_catalog_fallbacks,
                    },
                );
                print(
                    "cuda_q4_0_ggml_q8_1_counts: e2b_ffn_hits={d} e2b_ffn_fallbacks={d} quantize_fallbacks={d} pair_fallbacks={d} down_fallbacks={d}\n",
                    .{
                        cuda_stats.q4_0_ggml_q8_1_e2b_ffn_hits,
                        cuda_stats.q4_0_ggml_q8_1_e2b_ffn_fallbacks,
                        cuda_stats.q4_0_ggml_q8_1_quantize_fallbacks,
                        cuda_stats.q4_0_ggml_q8_1_pair_fallbacks,
                        cuda_stats.q4_0_ggml_q8_1_down_fallbacks,
                    },
                );
                print(
                    "cuda_quant_kernel_plan: planned={d} handwritten_production={d} generated_production={d} unsupported_routes={d} generated_candidates={d} generated_artifact_missing={d} generated_runtime_not_wired={d} unsupported={d} unsupported_format={d} unsupported_shape={d} unsupported_epilogue={d} unsupported_backend={d} tensor_core_repack_required={d}\n",
                    .{
                        cuda_stats.quant_kernel_planned_ops,
                        cuda_stats.quant_kernel_handwritten_production,
                        cuda_stats.quant_kernel_generated_production,
                        cuda_stats.quant_kernel_unsupported_routes,
                        cuda_stats.quant_kernel_generated_candidates,
                        cuda_stats.quant_kernel_fallback_generated_artifact_missing,
                        cuda_stats.quant_kernel_fallback_generated_runtime_not_wired,
                        cuda_stats.quant_kernel_fallback_unsupported,
                        cuda_stats.quant_kernel_fallback_unsupported_format,
                        cuda_stats.quant_kernel_fallback_unsupported_shape,
                        cuda_stats.quant_kernel_fallback_unsupported_epilogue,
                        cuda_stats.quant_kernel_fallback_unsupported_backend,
                        cuda_stats.quant_kernel_fallback_tensor_core_repack_required,
                    },
                );
                print(
                    "cuda_head_norm_rope_counts: fused_hits={d} fused_fallbacks={d}\n",
                    .{
                        cuda_stats.head_norm_rope_fused_hits,
                        cuda_stats.head_norm_rope_fused_fallbacks,
                    },
                );
                print(
                    "cuda_mtp_counts: preproject_fused_hits={d} preproject_fused_f32_weight_hits={d} preproject_fused_bf16_weight_hits={d} preproject_fused_f16_weight_hits={d} preproject_fused_fallbacks={d} verify_device_hits={d} verify_device_fallbacks={d} verify_result_downloads={d} verify_choice_downloads={d}\n",
                    .{
                        cuda_stats.mtp_preproject_fused_hits,
                        cuda_stats.mtp_preproject_fused_f32_weight_hits,
                        cuda_stats.mtp_preproject_fused_bf16_weight_hits,
                        cuda_stats.mtp_preproject_fused_f16_weight_hits,
                        cuda_stats.mtp_preproject_fused_fallbacks,
                        cuda_stats.mtp_verify_commit_device_hits,
                        cuda_stats.mtp_verify_commit_device_fallbacks,
                        cuda_stats.mtp_verify_commit_result_downloads,
                        cuda_stats.mtp_verify_commit_choice_downloads,
                    },
                );
                print(
                    "cuda_device_kv_counts: attempts={d} successes={d} writes={d} reads={d} compressed_v_writes={d} compressed_v_reads={d} compressed_v_bytes={d} block_table_uploads={d} block_table_bytes={d} identity_attention_reads={d} fail_batch={d} fail_no_cache={d} fail_no_storage={d} fail_no_hook={d} fail_write={d} fail_read={d} fail_shape={d}\n",
                    .{
                        cuda_stats.device_kv_attempts,
                        cuda_stats.device_kv_successes,
                        cuda_stats.device_kv_writes,
                        cuda_stats.device_kv_reads,
                        cuda_stats.device_kv_compressed_v_writes,
                        cuda_stats.device_kv_compressed_v_reads,
                        cuda_stats.device_kv_compressed_v_bytes,
                        cuda_stats.device_kv_paged_block_table_uploads,
                        cuda_stats.device_kv_paged_block_table_bytes,
                        cuda_stats.device_kv_paged_identity_attention_reads,
                        cuda_stats.device_kv_fail_batch,
                        cuda_stats.device_kv_fail_no_cache,
                        cuda_stats.device_kv_fail_no_storage,
                        cuda_stats.device_kv_fail_no_hook,
                        cuda_stats.device_kv_fail_write,
                        cuda_stats.device_kv_fail_read,
                        cuda_stats.device_kv_fail_shape,
                    },
                );
            }
            if (draft_model) |loaded_draft| {
                if (session_factory.getCudaRuntimeStats(loaded_draft.session)) |draft_cuda_stats| {
                    print(
                        "draft_cuda_counts: launches={d} syncs={d} upload_syncs={d} download_syncs={d} linear={d} argmax={d} h2d={d} d2h={d} cross_backend_copies={d} cross_backend_bytes={d} cross_backend_event_records={d} cross_backend_event_waits={d} cross_backend_sync_fallbacks={d} mtp_preproject_fused_hits={d} mtp_preproject_fused_fallbacks={d} device_kv_attempts={d} device_kv_successes={d} device_kv_reads={d} device_kv_writes={d} device_kv_fail_read={d} device_kv_fail_shape={d}\n",
                        .{
                            draft_cuda_stats.kernel_launches,
                            draft_cuda_stats.stream_syncs,
                            draft_cuda_stats.upload_syncs,
                            draft_cuda_stats.download_syncs,
                            draft_cuda_stats.launch_linear,
                            draft_cuda_stats.launch_argmax,
                            draft_cuda_stats.h2d_bytes,
                            draft_cuda_stats.d2h_bytes,
                            draft_cuda_stats.cross_backend_copies,
                            draft_cuda_stats.cross_backend_copy_bytes,
                            draft_cuda_stats.cross_backend_event_records,
                            draft_cuda_stats.cross_backend_event_waits,
                            draft_cuda_stats.cross_backend_sync_fallbacks,
                            draft_cuda_stats.mtp_preproject_fused_hits,
                            draft_cuda_stats.mtp_preproject_fused_fallbacks,
                            draft_cuda_stats.device_kv_attempts,
                            draft_cuda_stats.device_kv_successes,
                            draft_cuda_stats.device_kv_reads,
                            draft_cuda_stats.device_kv_writes,
                            draft_cuda_stats.device_kv_fail_read,
                            draft_cuda_stats.device_kv_fail_shape,
                        },
                    );
                }
            }
        }
    }
    if (opts.json_timing_path) |path| {
        const metal_stats_after_generate: ?ops.BackendDebugTimingSnapshot = if (comptime build_options.enable_metal) blk: {
            if (cb.kind() == .metal) break :blk cb.debugTimingSnapshot();
            break :blk null;
        } else null;
        try writeJsonTiming(
            allocator,
            io,
            path,
            opts.model_dir,
            @tagName(model.session.backend()),
            &result,
            durationMillis(started_at, loaded_model_at),
            durationMillis(loaded_model_at, encoded_prompt_at),
            durationMillis(encoded_prompt_at, acquired_scheduler_at),
            durationMillis(acquired_scheduler_at, created_backend_at),
            durationMillis(created_backend_at, created_decode_state_at),
            durationMillis(created_decode_state_at, finished_generate_at),
            durationMillis(started_at, finished_generate_at),
            metal_stats_after_generate,
            graph_generate_stats,
            cuda_stats_after_generate,
            cuda_generate_stats,
            draft_cuda_stats_after_generate,
            draft_cuda_generate_stats,
        );
    }
}

fn printGenerationResult(opts: Options, result: *const generation.GenerationResult) void {
    if (!opts.stream) print("{s}\n", .{result.text});
    if (opts.print_token_ids) {
        if (result.token_ids) |ids| {
            print("token_ids:", .{});
            for (ids) |id| print(" {d}", .{id});
            print("\n", .{});
        } else {
            print("token_ids=unavailable\n", .{});
        }
    }
    if (opts.print_finish_reason or opts.print_token_count) {
        if (opts.print_finish_reason and opts.print_token_count) {
            print("finish_reason={s} tokens={d}\n", .{ result.finish_reason, result.tokens_used });
        } else if (opts.print_finish_reason) {
            print("finish_reason={s}\n", .{result.finish_reason});
        } else {
            print("tokens={d}\n", .{result.tokens_used});
        }
    }
    if (opts.print_timing) printSpeculativeStats(result);
}

fn runResidentGenerate(
    comptime Pipeline: type,
    allocator: std.mem.Allocator,
    io: std.Io,
    opts: Options,
    model: *model_manager_mod.LoadedModel,
    resident: anytype,
    messages: []const generation.Message,
    requested: generation.GenerationConfig,
    started_at: std.Io.Timestamp,
    loaded_at: std.Io.Timestamp,
) !void {
    if (opts.mode == .compiled or opts.compiled_target != null or opts.raw_prompt or opts.no_bos or
        opts.raw_decode_bench or opts.no_chat_template or opts.print_prompt or opts.print_prompt_token_ids or
        opts.print_chat_template_status or opts.prefill_chunk_size != 0 or opts.draft_model != null or
        opts.video_path != null or opts.audio_count != 0 or opts.pipeline_stage != null) return error.InvalidArguments;
    var config = requested;
    config.cache_dtype = opts.cache_dtype;
    var pipeline = try Pipeline.init(allocator, resident, model.session, model.getTokenizer(), .{ .io = io, .native_call_policy = .in_process }, messages, config, null);
    defer pipeline.deinit();
    const prepared_at = std.Io.Timestamp.now(io, .awake);
    var result = try generateWithOptionalStreaming(&pipeline, messages, config, opts.stream);
    defer result.deinit();
    const finished_at = std.Io.Timestamp.now(io, .awake);
    const elapsed = durationMillis(prepared_at, finished_at);
    if (result.timing_ms) |*timing| timing.total = elapsed;
    printGenerationResult(opts, &result);
    if (opts.print_timing) print("timing_ms: load_model={d} prompt_prep={d} generate={d} total={d}\n", .{
        durationMillis(started_at, loaded_at), durationMillis(loaded_at, prepared_at), elapsed, durationMillis(started_at, finished_at),
    });
    if (opts.json_timing_path) |path| try writeJsonTiming(
        allocator,
        io,
        path,
        opts.model_dir,
        @tagName(model.session.backend()),
        &result,
        durationMillis(started_at, loaded_at),
        durationMillis(loaded_at, prepared_at),
        0,
        0,
        0,
        elapsed,
        durationMillis(started_at, finished_at),
        null,
        .{},
        null,
        null,
        null,
        null,
    );
}

fn generateHelpRequested(args: []const []const u8) bool {
    if (args.len == 1 and std.mem.eql(u8, args[0], "help")) return true;
    for (args) |arg| {
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) return true;
    }
    return false;
}

fn warmInitCudaBeforeLargeModelScan(backend: BackendChoice) ?(if (build_options.enable_cuda) cuda_context.CudaContext else void) {
    if (!build_options.enable_cuda or backend != .cuda) return null;
    return cuda_context.CudaContext.initDefault() catch |err| {
        std.log.err("CUDA warm init before model load failed: {s}", .{@errorName(err)});
        return null;
    };
}

fn nanosToMillis(nanos: i128) u64 {
    return @intCast(@divTrunc(nanos, std.time.ns_per_ms));
}

fn durationMillis(from: std.Io.Timestamp, to: std.Io.Timestamp) u64 {
    return nanosToMillis(std.Io.Timestamp.durationTo(from, to).nanoseconds);
}

fn tokensPerSecond(tokens: usize, millis: u64) f64 {
    if (tokens == 0 or millis == 0) return 0.0;
    return @as(f64, @floatFromInt(tokens)) * 1000.0 / @as(f64, @floatFromInt(millis));
}

const RawDecodeBenchResult = struct {
    tokens: usize,
    warmup_tokens: usize,
    prompt_tokens: usize,
    scope: []const u8,
    device_warmup_ms: u64,
    prefill_ms: u64,
    warmup_ms: u64,
    decode_ms: u64,
};

fn runRawDecodeBench(
    allocator: std.mem.Allocator,
    io: std.Io,
    cb: *const ops.ComputeBackend,
    gpt_config: gpt_mod.Config,
    prompt_ids_i32: []const i32,
    tokens: usize,
    prefill_chunk_size: usize,
    decode_state: *generation.NativeDecodeState,
) !RawDecodeBenchResult {
    const prompt_ids = try allocator.alloc(i64, prompt_ids_i32.len);
    defer allocator.free(prompt_ids);
    for (prompt_ids_i32, 0..) |id, idx| prompt_ids[idx] = id;

    var last_hidden: ?ops.CT = null;
    defer if (last_hidden) |hidden| cb.free(hidden);
    var last_token_tensor: ?ops.CT = null;
    defer if (last_token_tensor) |token| cb.free(token);
    const include_greedy_token = rawDecodeBenchGreedyTokenTensorEnabled();
    const scope = if (include_greedy_token)
        "greedy_token_tensor_no_host_resolution"
    else
        "hidden_decode_no_lm_head_sampler";

    const prefill_started_at = std.Io.Timestamp.now(io, .awake);
    var offset: usize = 0;
    const chunk_size = if (prefill_chunk_size > 0) prefill_chunk_size else prompt_ids.len;
    while (offset < prompt_ids.len) {
        const remaining = prompt_ids.len - offset;
        const query_len = @min(remaining, chunk_size);
        try decode_state.appendPrefillChunk(query_len);
        const seq_len = decode_state.total_tokens;
        var decode_context = decode_state.gptDecodeContext(seq_len, query_len);
        if (last_hidden) |hidden| {
            cb.free(hidden);
            last_hidden = null;
        }
        last_hidden = try gpt_arch.forwardHiddenTensorWithCudaReplay(
            cb,
            allocator,
            gpt_config,
            prompt_ids[offset..][0..query_len],
            1,
            seq_len,
            &decode_context,
            "gpt.raw_hidden_decode",
        );
        offset += query_len;
    }
    const finished_prefill_at = std.Io.Timestamp.now(io, .awake);

    var token_buf: [1]i64 = undefined;
    var token_buf_i32: [1]i32 = undefined;
    const token_shape = [_]i32{1};
    const warmup_tokens = rawDecodeBenchWarmupTokens();
    const total_decode_steps = try std.math.add(usize, warmup_tokens, tokens);
    var resident_token_tensors = std.ArrayListUnmanaged(ops.CT).empty;
    defer {
        for (resident_token_tensors.items) |token_tensor| cb.free(token_tensor);
        resident_token_tensors.deinit(allocator);
    }
    if (rawDecodeBenchResidentTokenInputsEnabled()) {
        var idx: usize = 0;
        while (idx < total_decode_steps) : (idx += 1) {
            const token_id = rawDecodeBenchToken(idx, gpt_config.vocab_size);
            const token_id_i32 = std.math.cast(i32, token_id) orelse return error.InvalidTokenId;
            token_buf_i32[0] = token_id_i32;
            const token_tensor = (try cb.fromInt32Shape(token_buf_i32[0..], &token_shape)) orelse break;
            try resident_token_tensors.append(allocator, token_tensor);
        }
        if (resident_token_tensors.items.len != total_decode_steps) {
            for (resident_token_tensors.items) |token_tensor| cb.free(token_tensor);
            resident_token_tensors.clearRetainingCapacity();
        }
    }
    const use_resident_token_tensors = resident_token_tensors.items.len == total_decode_steps;
    const device_warmup_ms = try runRawDecodeDeviceWarmup(allocator, io, cb);

    const warmup_started_at = std.Io.Timestamp.now(io, .awake);
    for (0..warmup_tokens) |idx| {
        try decode_state.appendGeneratedToken();
        const seq_len = decode_state.total_tokens;
        var decode_context = decode_state.gptDecodeContext(seq_len, 1);
        const need_hidden = idx + 1 == warmup_tokens;
        token_buf[0] = rawDecodeBenchToken(idx, gpt_config.vocab_size);
        if (last_hidden) |hidden| {
            cb.free(hidden);
            last_hidden = null;
        }
        if (last_token_tensor) |token| {
            cb.free(token);
            last_token_tensor = null;
        }
        token_buf_i32[0] = std.math.cast(i32, token_buf[0]) orelse return error.InvalidTokenId;
        const token_tensor_opt: ?ops.CT = if (use_resident_token_tensors)
            resident_token_tensors.items[idx]
        else
            try cb.fromInt32Shape(token_buf_i32[0..], &token_shape);
        if (token_tensor_opt) |token_tensor| {
            defer if (!use_resident_token_tensors) cb.free(token_tensor);
            if (include_greedy_token) {
                last_token_tensor = (try gpt_arch.forwardGreedyLastTokenTensorOnlyFromTokenTensor(
                    cb,
                    allocator,
                    gpt_config,
                    token_tensor,
                    1,
                    seq_len,
                    &decode_context,
                    null,
                )) orelse return error.RawDecodeGreedyTokenTensorUnavailable;
                continue;
            }
            if (!need_hidden and try gpt_arch.forwardHiddenOnlyFromTokenTensorWithCudaReplayDiscard(
                cb,
                allocator,
                gpt_config,
                token_tensor,
                1,
                seq_len,
                &decode_context,
                "gpt.raw_hidden_decode",
            )) {
                continue;
            }
            if (try gpt_arch.forwardHiddenTensorFromTokenTensorWithCudaReplay(
                cb,
                allocator,
                gpt_config,
                token_tensor,
                1,
                seq_len,
                &decode_context,
                "gpt.raw_hidden_decode",
            )) |hidden| {
                last_hidden = hidden;
                continue;
            }
        }
        last_hidden = try gpt_arch.forwardHiddenTensorWithCudaReplay(cb, allocator, gpt_config, token_buf[0..], 1, seq_len, &decode_context, "gpt.raw_hidden_decode");
    }
    if (last_hidden) |hidden| try cb.evalTensor(hidden);
    if (last_token_tensor) |token| try cb.evalTensor(token);
    const finished_warmup_at = std.Io.Timestamp.now(io, .awake);

    const decode_started_at = std.Io.Timestamp.now(io, .awake);
    for (0..tokens) |idx| {
        const token_index = warmup_tokens + idx;
        try decode_state.appendGeneratedToken();
        const seq_len = decode_state.total_tokens;
        var decode_context = decode_state.gptDecodeContext(seq_len, 1);
        const need_hidden = idx + 1 == tokens;
        token_buf[0] = rawDecodeBenchToken(token_index, gpt_config.vocab_size);
        if (last_hidden) |hidden| {
            cb.free(hidden);
            last_hidden = null;
        }
        if (last_token_tensor) |token| {
            cb.free(token);
            last_token_tensor = null;
        }
        token_buf_i32[0] = std.math.cast(i32, token_buf[0]) orelse return error.InvalidTokenId;
        const token_tensor_opt: ?ops.CT = if (use_resident_token_tensors)
            resident_token_tensors.items[token_index]
        else
            try cb.fromInt32Shape(token_buf_i32[0..], &token_shape);
        if (token_tensor_opt) |token_tensor| {
            defer if (!use_resident_token_tensors) cb.free(token_tensor);
            if (include_greedy_token) {
                last_token_tensor = (try gpt_arch.forwardGreedyLastTokenTensorOnlyFromTokenTensor(
                    cb,
                    allocator,
                    gpt_config,
                    token_tensor,
                    1,
                    seq_len,
                    &decode_context,
                    null,
                )) orelse return error.RawDecodeGreedyTokenTensorUnavailable;
                continue;
            }
            if (!need_hidden and try gpt_arch.forwardHiddenOnlyFromTokenTensorWithCudaReplayDiscard(
                cb,
                allocator,
                gpt_config,
                token_tensor,
                1,
                seq_len,
                &decode_context,
                "gpt.raw_hidden_decode",
            )) {
                continue;
            }
            if (try gpt_arch.forwardHiddenTensorFromTokenTensorWithCudaReplay(
                cb,
                allocator,
                gpt_config,
                token_tensor,
                1,
                seq_len,
                &decode_context,
                "gpt.raw_hidden_decode",
            )) |hidden| {
                last_hidden = hidden;
                continue;
            }
        }
        last_hidden = try gpt_arch.forwardHiddenTensorWithCudaReplay(cb, allocator, gpt_config, token_buf[0..], 1, seq_len, &decode_context, "gpt.raw_hidden_decode");
    }
    if (last_hidden) |hidden| try cb.evalTensor(hidden);
    if (last_token_tensor) |token| try cb.evalTensor(token);
    const finished_decode_at = std.Io.Timestamp.now(io, .awake);

    return .{
        .tokens = tokens,
        .warmup_tokens = warmup_tokens,
        .prompt_tokens = prompt_ids.len,
        .scope = scope,
        .device_warmup_ms = device_warmup_ms,
        .prefill_ms = durationMillis(prefill_started_at, finished_prefill_at),
        .warmup_ms = durationMillis(warmup_started_at, finished_warmup_at),
        .decode_ms = durationMillis(decode_started_at, finished_decode_at),
    };
}

fn runRawDecodeDeviceWarmup(
    allocator: std.mem.Allocator,
    io: std.Io,
    cb: *const ops.ComputeBackend,
) !u64 {
    _ = allocator;
    const target_ms = platform.env.getenvUsize("ANTFLY_INFERENCE_RAW_DECODE_DEVICE_WARMUP_MS") orelse 0;
    const fixed_iters = platform.env.getenvUsize("ANTFLY_INFERENCE_RAW_DECODE_DEVICE_WARMUP_ITERS") orelse 0;
    if (target_ms == 0 and fixed_iters == 0) return 0;

    const warmup_mb = platform.env.getenvUsize("ANTFLY_INFERENCE_RAW_DECODE_DEVICE_WARMUP_MB") orelse 256;
    const warmup_bytes = try std.math.mul(usize, warmup_mb, 1024 * 1024);
    const iterations = if (fixed_iters != 0) fixed_iters else @max(target_ms, 1);
    const started_at = std.Io.Timestamp.now(io, .awake);
    if (!(try cb.debugCudaDeviceWarmup(warmup_bytes, iterations))) return 0;
    return durationMillis(started_at, std.Io.Timestamp.now(io, .awake));
}

fn rawDecodeBenchWarmupTokens() usize {
    return platform.env.getenvUsize("ANTFLY_INFERENCE_RAW_DECODE_WARMUP_TOKENS") orelse 0;
}

fn rawDecodeBenchResidentTokenInputsEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_INFERENCE_RAW_DECODE_RESIDENT_TOKEN_INPUTS", false);
}

fn rawDecodeBenchGreedyTokenTensorEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_INFERENCE_RAW_DECODE_GREEDY_TOKEN_TENSOR", false);
}

fn rawDecodeBenchToken(index: usize, vocab_size: u32) i64 {
    if (vocab_size <= 1) return 0;
    var x: u64 = @as(u64, @intCast(index)) +% 1;
    x = x *% 6364136223846793005 +% 1442695040888963407;
    return @intCast((x % @as(u64, vocab_size - 1)) + 1);
}

fn writeRawDecodeBenchJson(
    allocator: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    model_dir: []const u8,
    backend_name: []const u8,
    result: RawDecodeBenchResult,
    load_model_ms: u64,
    prompt_prep_ms: u64,
    scheduler_ms: u64,
    backend_setup_ms: u64,
    decode_setup_ms: u64,
    total_ms: u64,
    metal_stats_opt: ?ops.BackendDebugTimingSnapshot,
    graph_stats: graph_mod.executor_stats.ExecutionStats,
    cuda_stats_opt: ?session_factory.CudaRuntimeStats,
    cuda_generate_stats_opt: ?session_factory.CudaRuntimeStats,
) !void {
    const metal_json = try metalStatsCompactJson(allocator, metal_stats_opt, graph_stats);
    defer allocator.free(metal_json);

    const cuda_json = if (comptime build_options.enable_cuda)
        try cudaStatsCompactJson(allocator, cuda_stats_opt, result.tokens)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(cuda_json);

    const cuda_generate_json = if (comptime build_options.enable_cuda)
        try cudaStatsCompactJson(allocator, cuda_generate_stats_opt, result.tokens)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(cuda_generate_json);

    const json = try std.fmt.allocPrint(
        allocator,
        \\{{
        \\"model_dir":{f},
        \\"backend":{f},
        \\"tokens":{d},
        \\"warmup_tokens":{d},
        \\"prompt_tokens":{d},
        \\"benchmark_type":"raw_decode",
        \\"benchmark_scope":{f},
        \\"raw_decode_tok_per_s":{d:.6},
        \\"timing_ms":{{
        \\"load_model":{d},
        \\"prompt_prep":{d},
        \\"scheduler":{d},
        \\"backend_setup":{d},
        \\"decode_setup":{d},
        \\"prefill":{d},
        \\"device_warmup":{d},
        \\"warmup":{d},
        \\"decode":{d},
        \\"total":{d}
        \\}},
        \\"metal":{s},
        \\"cuda":{s},
        \\"cuda_generate":{s}
        \\}}
        \\
    ,
        .{
            std.json.fmt(model_dir, .{}),
            std.json.fmt(backend_name, .{}),
            result.tokens,
            result.warmup_tokens,
            result.prompt_tokens,
            std.json.fmt(result.scope, .{}),
            tokensPerSecond(result.tokens, result.decode_ms),
            load_model_ms,
            prompt_prep_ms,
            scheduler_ms,
            backend_setup_ms,
            decode_setup_ms,
            result.prefill_ms,
            result.device_warmup_ms,
            result.warmup_ms,
            result.decode_ms,
            total_ms,
            metal_json,
            cuda_json,
            cuda_generate_json,
        },
    );
    defer allocator.free(json);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = json });
}

fn perToken(count: usize, tokens: usize) f64 {
    if (tokens == 0) return 0.0;
    return @as(f64, @floatFromInt(count)) / @as(f64, @floatFromInt(tokens));
}

fn appendFmt(
    allocator: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    comptime fmt: []const u8,
    args: anytype,
) !void {
    const chunk = try std.fmt.allocPrint(allocator, fmt, args);
    defer allocator.free(chunk);
    try out.appendSlice(allocator, chunk);
}

fn tokenIdsJson(allocator: std.mem.Allocator, ids_opt: ?[]i32) ![]u8 {
    if (!platform.env.getenvBool("ANTFLY_INFERENCE_JSON_TOKEN_IDS")) return allocator.dupe(u8, "null");
    const ids = ids_opt orelse return allocator.dupe(u8, "null");
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(allocator);
    try out.append(allocator, '[');
    for (ids, 0..) |id, idx| {
        if (idx > 0) try out.append(allocator, ',');
        try appendFmt(allocator, &out, "{d}", .{id});
    }
    try out.append(allocator, ']');
    return out.toOwnedSlice(allocator);
}

fn cudaStatsCompactJson(
    allocator: std.mem.Allocator,
    stats_opt: ?session_factory.CudaRuntimeStats,
    tokens: usize,
) ![]u8 {
    const stats = stats_opt orelse return allocator.dupe(u8, "null");
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(allocator);
    try appendFmt(
        allocator,
        &out,
        \\{{
        \\"kernel_launches":{d},
        \\"launches_per_token":{d:.6},
        \\"stream_syncs":{d},
        \\"syncs_per_token":{d:.6},
        \\"upload_syncs":{d},
        \\"pinned_scalar_uploads":{d},
        \\"pinned_scalar_upload_bytes":{d},
        \\"pinned_scalar_upload_fallbacks":{d},
        \\"pinned_scalar_upload_wrap_syncs":{d},
        \\"pinned_scalar_downloads":{d},
        \\"pinned_scalar_download_bytes":{d},
        \\"pinned_scalar_download_fallbacks":{d},
        \\"download_syncs":{d},
        \\"eval_syncs":{d},
        \\"h2d_bytes":{d},
        \\"d2h_bytes":{d},
        \\"d2d_bytes":{d},
        \\"cross_backend_copies":{d},
        \\"cross_backend_copy_bytes":{d},
        \\"cross_backend_event_records":{d},
        \\"cross_backend_event_waits":{d},
        \\"cross_backend_sync_fallbacks":{d},
        \\
    ,
        .{
            stats.kernel_launches,
            perToken(stats.kernel_launches, tokens),
            stats.stream_syncs,
            perToken(stats.stream_syncs, tokens),
            stats.upload_syncs,
            stats.pinned_scalar_uploads,
            stats.pinned_scalar_upload_bytes,
            stats.pinned_scalar_upload_fallbacks,
            stats.pinned_scalar_upload_wrap_syncs,
            stats.pinned_scalar_downloads,
            stats.pinned_scalar_download_bytes,
            stats.pinned_scalar_download_fallbacks,
            stats.download_syncs,
            stats.eval_syncs,
            stats.h2d_bytes,
            stats.d2h_bytes,
            stats.d2d_bytes,
            stats.cross_backend_copies,
            stats.cross_backend_copy_bytes,
            stats.cross_backend_event_records,
            stats.cross_backend_event_waits,
            stats.cross_backend_sync_fallbacks,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"a4b_resident_source_bytes":{d},
        \\"a4b_resident_source_count":{d},
        \\"a4b_load_plan_ns":{d},
        \\"a4b_load_dense_upload_ns":{d},
        \\"a4b_load_dense_weight_count":{d},
        \\"a4b_load_dense_mmap_weight_count":{d},
        \\"a4b_load_host_stage_ns":{d},
        \\"a4b_load_h2d_ns":{d},
        \\"a4b_load_finalize_ns":{d},
        \\"a4b_load_total_ns":{d},
        \\"a4b_load_workers":{d},
        \\"a4b_load_staging_bytes":{d},
        \\"a4b_load_chunks":{d},
        \\"a4b_load_pipeline_attempts":{d},
        \\"a4b_load_pipeline_successes":{d},
        \\"a4b_load_pipeline_fallbacks":{d},
        \\"a4b_load_prepared_pack_hits":{d},
        \\"a4b_load_prepared_pack_misses":{d},
        \\"a4b_route_calls":{d},
        \\"a4b_decode_calls":{d},
        \\"a4b_prefill_calls":{d},
        \\"a4b_prefill_plane_calls":{d},
        \\"a4b_router_f32_prefill_calls":{d},
        \\"a4b_compact_down_hits":{d},
        \\"a4b_compact_down_fallbacks":{d},
        \\"a4b_exact_lm_head_hits":{d},
        \\"a4b_exact_lm_head_fallbacks":{d},
        \\
    ,
        .{
            stats.a4b_resident_source_bytes,
            stats.a4b_resident_source_count,
            stats.a4b_load_plan_ns,
            stats.a4b_load_dense_upload_ns,
            stats.a4b_load_dense_weight_count,
            stats.a4b_load_dense_mmap_weight_count,
            stats.a4b_load_host_stage_ns,
            stats.a4b_load_h2d_ns,
            stats.a4b_load_finalize_ns,
            stats.a4b_load_total_ns,
            stats.a4b_load_workers,
            stats.a4b_load_staging_bytes,
            stats.a4b_load_chunks,
            stats.a4b_load_pipeline_attempts,
            stats.a4b_load_pipeline_successes,
            stats.a4b_load_pipeline_fallbacks,
            stats.a4b_load_prepared_pack_hits,
            stats.a4b_load_prepared_pack_misses,
            stats.a4b_route_calls,
            stats.a4b_decode_calls,
            stats.a4b_prefill_calls,
            stats.a4b_prefill_plane_calls,
            stats.a4b_router_f32_prefill_calls,
            stats.a4b_compact_down_hits,
            stats.a4b_compact_down_fallbacks,
            stats.a4b_exact_lm_head_hits,
            stats.a4b_exact_lm_head_fallbacks,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"graph_capture_begins":{d},
        \\"graph_capture_replays":{d},
        \\"graph_capture_discards":{d},
        \\"graph_capture_instantiates":{d},
        \\"graph_capture_update_successes":{d},
        \\"graph_capture_update_failures":{d},
        \\"graph_capture_update_unavailable":{d},
        \\"graph_capture_scalar_updates":{d},
        \\"graph_capture_persistent_replays":{d},
        \\"graph_capture_capacity_skips":{d},
        \\"graph_capture_route_downgrades":{d},
        \\"temp_arena_plan_observations":{d},
        \\"temp_arena_plan_activations":{d},
        \\"temp_arena_plan_invalidations":{d},
        \\"temp_arena_plan_slots":{d},
        \\"launch_linear":{d},
        \\"launch_linear_qkv":{d},
        \\"launch_norm":{d},
        \\"launch_attention":{d},
        \\"launch_elementwise":{d},
        \\"launch_scalar":{d},
        \\"launch_argmax":{d},
        \\"launch_qwen3vl_mrope":{d},
        \\"launch_qwen3vl_vision_rope":{d},
        \\"launch_qwen3vl_vision_attention":{d},
        \\"decoder_runtime_linear_apply_hits":{d},
        \\"decoder_runtime_linear_pair_apply_hits":{d},
        \\"decoder_runtime_linear_qkv_apply_hits":{d},
        \\"decoder_runtime_rms_norm_apply_hits":{d},
        \\"decoder_runtime_attention_residual_hits":{d},
        \\"decoder_runtime_gated_ffn_hits":{d},
        \\
    ,
        .{
            stats.cuda_graph_capture_begins,
            stats.cuda_graph_capture_replays,
            stats.cuda_graph_capture_discards,
            stats.cuda_graph_capture_instantiates,
            stats.cuda_graph_capture_update_successes,
            stats.cuda_graph_capture_update_failures,
            stats.cuda_graph_capture_update_unavailable,
            stats.cuda_graph_capture_scalar_updates,
            stats.cuda_graph_capture_persistent_replays,
            stats.cuda_graph_capture_capacity_skips,
            stats.capture_route_downgrades,
            stats.cuda_temp_arena_plan_observations,
            stats.cuda_temp_arena_plan_activations,
            stats.cuda_temp_arena_plan_invalidations,
            stats.cuda_temp_arena_plan_slots,
            stats.launch_linear,
            stats.launch_linear_qkv,
            stats.launch_norm,
            stats.launch_attention,
            stats.launch_elementwise,
            stats.launch_scalar,
            stats.launch_argmax,
            stats.launch_qwen3vl_mrope,
            stats.launch_qwen3vl_vision_rope,
            stats.launch_qwen3vl_vision_attention,
            stats.decoder_runtime_linear_apply_hits,
            stats.decoder_runtime_linear_pair_apply_hits,
            stats.decoder_runtime_linear_qkv_apply_hits,
            stats.decoder_runtime_rms_norm_apply_hits,
            stats.decoder_runtime_attention_residual_hits,
            stats.decoder_runtime_gated_ffn_hits,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"launch_attention_gqa_prefill_tiled_f16_exact":{d},
        \\"launch_attention_gqa_prefill_tiled_f16_exact_hd256":{d},
        \\"launch_attention_gqa_prefill_tiled_f16_exact_hd512":{d},
        \\"launch_attention_gqa_prefill_tiled_f16_warp":{d},
        \\"launch_attention_gqa_prefill_tiled_f16_warp_hd256":{d},
        \\"launch_attention_gqa_prefill_tiled_f16_warp_hd512":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_fallbacks":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512":{d},
        \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3":{d},
        \\
    ,
        .{
            stats.launch_attention_gqa_prefill_tiled_f16_exact,
            stats.launch_attention_gqa_prefill_tiled_f16_exact_hd256,
            stats.launch_attention_gqa_prefill_tiled_f16_exact_hd512,
            stats.launch_attention_gqa_prefill_tiled_f16_warp,
            stats.launch_attention_gqa_prefill_tiled_f16_warp_hd256,
            stats.launch_attention_gqa_prefill_tiled_f16_warp_hd512,
            stats.launch_attention_gqa_prefill_flash_f16_sm89,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_fallbacks,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512,
            stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"decode_profile_events":{d},
        \\"decode_profile_qkv_us":{d},
        \\"decode_profile_gqa_attention_us":{d},
        \\"decode_profile_attention_output_us":{d},
        \\"decode_profile_attention_norm_residual_us":{d},
        \\"decode_profile_ffn_gate_up_us":{d},
        \\"decode_profile_ffn_gated_down_us":{d},
        \\"decode_profile_ffn_post_norm_us":{d},
        \\"decode_profile_lm_head_argmax_us":{d},
        \\"decode_profile_graph_replay_us":{d},
        \\"lm_head_argmax_fused_q8":{d},
        \\"lm_head_argmax_fused_q4_0":{d},
        \\"lm_head_argmax_fused_q4_0_q8_1":{d},
        \\"lm_head_argmax_q4_0_q8_1_fallbacks":{d},
        \\"lm_head_argmax_fused_q4":{d},
        \\"lm_head_argmax_fused_q6":{d},
        \\"lm_head_argmax_generated_q6_k_q8_1_hits":{d},
        \\"lm_head_argmax_generated_q6_k_q8_1_fallbacks":{d},
        \\"lm_head_argmax_fallbacks":{d},
        \\"q4_0_generated_e2b_pair_q8_hits":{d},
        \\"q4_0_generated_e2b_pair_q8_fallbacks":{d},
        \\"q4_0_generated_e2b_down_q8_hits":{d},
        \\"q4_0_generated_e2b_down_q8_fallbacks":{d},
        \\"q4_0_generated_e2b_exact_pair_f32_hits":{d},
        \\"q4_0_generated_e2b_exact_pair_f32_fallbacks":{d},
        \\"q4_0_generated_e2b_exact_down_f32_hits":{d},
        \\"q4_0_generated_e2b_exact_down_f32_fallbacks":{d},
        \\"generated_kernel_catalog_resolve_attempts":{d},
        \\"generated_kernel_catalog_resolve_misses":{d},
        \\"generated_kernel_catalog_hits":{d},
        \\"generated_kernel_catalog_fallbacks":{d},
        \\
    ,
        .{
            stats.decode_profile_events,
            stats.decode_profile_qkv_us,
            stats.decode_profile_gqa_attention_us,
            stats.decode_profile_attention_output_us,
            stats.decode_profile_attention_norm_residual_us,
            stats.decode_profile_ffn_gate_up_us,
            stats.decode_profile_ffn_gated_down_us,
            stats.decode_profile_ffn_post_norm_us,
            stats.decode_profile_lm_head_argmax_us,
            stats.decode_profile_graph_replay_us,
            stats.lm_head_argmax_fused_q8,
            stats.lm_head_argmax_fused_q4_0,
            stats.lm_head_argmax_fused_q4_0_q8_1,
            stats.lm_head_argmax_q4_0_q8_1_fallbacks,
            stats.lm_head_argmax_fused_q4,
            stats.lm_head_argmax_fused_q6,
            stats.lm_head_argmax_generated_q6_k_q8_1_hits,
            stats.lm_head_argmax_generated_q6_k_q8_1_fallbacks,
            stats.lm_head_argmax_fallbacks,
            stats.q4_0_generated_e2b_pair_q8_hits,
            stats.q4_0_generated_e2b_pair_q8_fallbacks,
            stats.q4_0_generated_e2b_down_q8_hits,
            stats.q4_0_generated_e2b_down_q8_fallbacks,
            stats.q4_0_generated_e2b_exact_pair_f32_hits,
            stats.q4_0_generated_e2b_exact_pair_f32_fallbacks,
            stats.q4_0_generated_e2b_exact_down_f32_hits,
            stats.q4_0_generated_e2b_exact_down_f32_fallbacks,
            stats.generated_kernel_catalog_resolve_attempts,
            stats.generated_kernel_catalog_resolve_misses,
            stats.generated_kernel_catalog_hits,
            stats.generated_kernel_catalog_fallbacks,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"q4_0_generated_e2b_pair_only_hits":{d},
        \\"q4_0_generated_e2b_pair_only_fallbacks":{d},
        \\"q4_0_ggml_q8_1_e2b_ffn_hits":{d},
        \\"q4_0_ggml_q8_1_e2b_ffn_fallbacks":{d},
        \\"q4_0_ggml_q8_1_quantize_fallbacks":{d},
        \\"q4_0_ggml_q8_1_pair_fallbacks":{d},
        \\"q4_0_ggml_q8_1_down_fallbacks":{d},
        \\"bf16_cublaslt_tuning_tuned_calls":{d},
        \\"bf16_cublaslt_tuning_heuristic_calls":{d},
        \\"bf16_cublaslt_tuning_api_fallbacks":{d},
        \\"ple_gate_prefill_bf16_mirror_first_hits":{d},
        \\"ple_gate_prefill_bf16_mirror_first_ineligible":{d},
        \\"ple_gate_decode_q4_fused_preserved":{d},
        \\
    ,
        .{
            stats.q4_0_generated_e2b_pair_only_hits,
            stats.q4_0_generated_e2b_pair_only_fallbacks,
            stats.q4_0_ggml_q8_1_e2b_ffn_hits,
            stats.q4_0_ggml_q8_1_e2b_ffn_fallbacks,
            stats.q4_0_ggml_q8_1_quantize_fallbacks,
            stats.q4_0_ggml_q8_1_pair_fallbacks,
            stats.q4_0_ggml_q8_1_down_fallbacks,
            stats.bf16_cublaslt_tuning_tuned_calls,
            stats.bf16_cublaslt_tuning_heuristic_calls,
            stats.bf16_cublaslt_tuning_api_fallbacks,
            stats.ple_gate_prefill_bf16_mirror_first_hits,
            stats.ple_gate_prefill_bf16_mirror_first_ineligible,
            stats.ple_gate_decode_q4_fused_preserved,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"prefill_profile_events":{d},
        \\"prefill_profile_q4_linear_us":{d},
        \\"prefill_profile_q4_qkv_us":{d},
        \\"prefill_profile_q4_pair_us":{d},
        \\"prefill_profile_q4_gated_down_us":{d},
        \\"prefill_profile_bf16_linear_us":{d},
        \\"prefill_profile_bf16_qkv_us":{d},
        \\"prefill_profile_bf16_pair_us":{d},
        \\"prefill_profile_attention_us":{d},
        \\"prefill_profile_ple_dense_us":{d},
        \\"prefill_profile_staging_us":{d},
        \\"prefill_profile_norm_us":{d},
        \\
    ,
        .{
            stats.prefill_profile_events,
            stats.prefill_profile_q4_linear_us,
            stats.prefill_profile_q4_qkv_us,
            stats.prefill_profile_q4_pair_us,
            stats.prefill_profile_q4_gated_down_us,
            stats.prefill_profile_bf16_linear_us,
            stats.prefill_profile_bf16_qkv_us,
            stats.prefill_profile_bf16_pair_us,
            stats.prefill_profile_attention_us,
            stats.prefill_profile_ple_dense_us,
            stats.prefill_profile_staging_us,
            stats.prefill_profile_norm_us,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"mtp_preproject_fused_hits":{d},
        \\"mtp_preproject_fused_f32_weight_hits":{d},
        \\"mtp_preproject_fused_bf16_weight_hits":{d},
        \\"mtp_preproject_fused_f16_weight_hits":{d},
        \\"mtp_preproject_fused_fallbacks":{d},
        \\"mtp_verify_commit_device_hits":{d},
        \\"mtp_verify_commit_device_fallbacks":{d},
        \\"mtp_verify_commit_result_downloads":{d},
        \\"mtp_verify_commit_choice_downloads":{d},
        \\
    ,
        .{
            stats.mtp_preproject_fused_hits,
            stats.mtp_preproject_fused_f32_weight_hits,
            stats.mtp_preproject_fused_bf16_weight_hits,
            stats.mtp_preproject_fused_f16_weight_hits,
            stats.mtp_preproject_fused_fallbacks,
            stats.mtp_verify_commit_device_hits,
            stats.mtp_verify_commit_device_fallbacks,
            stats.mtp_verify_commit_result_downloads,
            stats.mtp_verify_commit_choice_downloads,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\"device_kv_attempts":{d},
        \\"device_kv_successes":{d},
        \\"device_kv_reads":{d},
        \\"device_kv_writes":{d},
        \\"device_kv_compressed_v_reads":{d},
        \\"device_kv_compressed_v_writes":{d},
        \\"device_kv_compressed_v_bytes":{d},
        \\"device_kv_paged_block_table_uploads":{d},
        \\"device_kv_paged_block_table_bytes":{d},
        \\"device_kv_paged_identity_attention_reads":{d},
        \\"device_kv_fail_batch":{d},
        \\"device_kv_fail_no_cache":{d},
        \\"device_kv_fail_no_storage":{d},
        \\"device_kv_fail_no_hook":{d},
        \\"device_kv_fail_write":{d},
        \\"device_kv_fail_read":{d},
        \\"device_kv_fail_shape":{d}
        \\}}
    ,
        .{
            stats.device_kv_attempts,
            stats.device_kv_successes,
            stats.device_kv_reads,
            stats.device_kv_writes,
            stats.device_kv_compressed_v_reads,
            stats.device_kv_compressed_v_writes,
            stats.device_kv_compressed_v_bytes,
            stats.device_kv_paged_block_table_uploads,
            stats.device_kv_paged_block_table_bytes,
            stats.device_kv_paged_identity_attention_reads,
            stats.device_kv_fail_batch,
            stats.device_kv_fail_no_cache,
            stats.device_kv_fail_no_storage,
            stats.device_kv_fail_no_hook,
            stats.device_kv_fail_write,
            stats.device_kv_fail_read,
            stats.device_kv_fail_shape,
        },
    );
    return try out.toOwnedSlice(allocator);
}

test "compact CUDA stats serialize generated catalog and legacy FFN counters" {
    if (build_options.enable_cuda) {
        var stats = session_factory.CudaRuntimeStats{};
        stats.q4_0_generated_e2b_pair_q8_hits = 11;
        stats.q4_0_generated_e2b_pair_q8_fallbacks = 12;
        stats.q4_0_generated_e2b_down_q8_hits = 13;
        stats.q4_0_generated_e2b_down_q8_fallbacks = 14;
        stats.q4_0_generated_e2b_pair_only_hits = 15;
        stats.q4_0_generated_e2b_pair_only_fallbacks = 16;
        stats.generated_kernel_catalog_resolve_attempts = 17;
        stats.generated_kernel_catalog_resolve_misses = 18;
        stats.generated_kernel_catalog_hits = 19;
        stats.generated_kernel_catalog_fallbacks = 20;
        stats.launch_attention_gqa_prefill_tiled_f16_exact = 21;
        stats.launch_attention_gqa_prefill_tiled_f16_exact_hd256 = 22;
        stats.launch_attention_gqa_prefill_tiled_f16_exact_hd512 = 23;
        stats.launch_attention_gqa_prefill_tiled_f16_warp = 24;
        stats.launch_attention_gqa_prefill_tiled_f16_warp_hd256 = 25;
        stats.launch_attention_gqa_prefill_tiled_f16_warp_hd512 = 26;
        stats.launch_attention_gqa_prefill_flash_f16_sm89 = 27;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512 = 28;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3 = 29;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512 = 30;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3 = 31;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_fallbacks = 32;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks = 33;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks = 34;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512 = 35;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3 = 36;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512 = 37;
        stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3 = 38;
        stats.ple_gate_prefill_bf16_mirror_first_hits = 39;
        stats.ple_gate_prefill_bf16_mirror_first_ineligible = 40;
        stats.ple_gate_decode_q4_fused_preserved = 41;
        stats.a4b_compact_down_hits = 42;
        stats.a4b_compact_down_fallbacks = 43;
        stats.a4b_exact_lm_head_hits = 44;
        stats.a4b_exact_lm_head_fallbacks = 45;
        stats.device_kv_attempts = 46;
        stats.device_kv_successes = 47;
        stats.device_kv_fail_batch = 48;
        stats.device_kv_fail_no_cache = 49;
        stats.device_kv_fail_no_storage = 50;
        stats.device_kv_fail_no_hook = 51;
        stats.device_kv_fail_write = 52;
        stats.device_kv_fail_read = 53;
        stats.device_kv_fail_shape = 54;
        const json = try cudaStatsCompactJson(std.testing.allocator, stats, 1);
        defer std.testing.allocator.free(json);
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"q4_0_generated_e2b_pair_q8_hits\":11"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"q4_0_generated_e2b_pair_q8_fallbacks\":12"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"q4_0_generated_e2b_down_q8_hits\":13"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"q4_0_generated_e2b_down_q8_fallbacks\":14"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"q4_0_generated_e2b_pair_only_hits\":15"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"q4_0_generated_e2b_pair_only_fallbacks\":16"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"generated_kernel_catalog_resolve_attempts\":17"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"generated_kernel_catalog_resolve_misses\":18"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"generated_kernel_catalog_hits\":19"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"generated_kernel_catalog_fallbacks\":20"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_tiled_f16_exact\":21"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_tiled_f16_exact_hd256\":22"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_tiled_f16_exact_hd512\":23"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_tiled_f16_warp\":24"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_tiled_f16_warp_hd256\":25"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_tiled_f16_warp_hd512\":26"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89\":27"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512\":28"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3\":29"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512\":30"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3\":31"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_fallbacks\":32"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks\":33"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks\":34"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512\":35"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3\":36"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512\":37"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3\":38"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"ple_gate_prefill_bf16_mirror_first_hits\":39"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"ple_gate_prefill_bf16_mirror_first_ineligible\":40"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"ple_gate_decode_q4_fused_preserved\":41"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"a4b_compact_down_hits\":42"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"a4b_compact_down_fallbacks\":43"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"a4b_exact_lm_head_hits\":44"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"a4b_exact_lm_head_fallbacks\":45"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_attempts\":46"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_successes\":47"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_fail_batch\":48"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_fail_no_cache\":49"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_fail_no_storage\":50"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_fail_no_hook\":51"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_fail_write\":52"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_fail_read\":53"));
        try std.testing.expect(std.mem.containsAtLeast(u8, json, 1, "\"device_kv_fail_shape\":54"));
        var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value == .object);
    }
}

const MetalDeviceProvenance = struct {
    name_json: []u8,
    registry_id: u64,

    pub fn deinit(self: MetalDeviceProvenance, allocator: std.mem.Allocator) void {
        allocator.free(self.name_json);
    }
};

fn collectMetalDeviceProvenance(allocator: std.mem.Allocator) !?MetalDeviceProvenance {
    if (comptime !build_options.enable_metal) return null;
    // Device identity is diagnostic provenance, not a prerequisite for using a
    // non-Metal backend from a binary that was compiled with Metal support.
    // Benchmark contracts reject a missing identity separately and therefore
    // still fail closed without turning JSON serialization into an inference
    // failure.
    if (!metal_runtime.metalDeviceAvailable()) return null;

    const name_len = metal_runtime.antfly_metal_copy_device_name(null, 0);
    if (name_len == 0) return null;
    const name = try allocator.alloc(u8, name_len);
    defer allocator.free(name);
    if (metal_runtime.antfly_metal_copy_device_name(name.ptr, name.len) != name_len) {
        return null;
    }

    var info: metal_runtime.MetalDeviceInfo = .{};
    if (metal_runtime.antfly_metal_device_info_get(&info) != 0 or info.registry_id == 0) {
        return null;
    }
    return .{
        .name_json = try std.json.Stringify.valueAlloc(allocator, name, .{}),
        .registry_id = info.registry_id,
    };
}

fn metalStatsCompactJson(
    allocator: std.mem.Allocator,
    stats_opt: ?ops.BackendDebugTimingSnapshot,
    graph_stats: graph_mod.executor_stats.ExecutionStats,
) ![]u8 {
    const stats = stats_opt orelse return allocator.dupe(u8, "null");
    const provider = stats.provider;
    const stage = provider.metal_stage_timing;
    const command_operators = provider.metal_runtime_last_frame_planned_command_operator_counts;
    const command_dispatch = provider.metal_runtime_last_frame_planned_command_quant_dispatch_counts;
    const generated_route_json = try graph_mod.quant_kernel_compiler.metalRuntimeRouteSummaryJson(allocator);
    defer allocator.free(generated_route_json);
    const plan_stats = metalStatsWithRuntimePlanCounters(graph_stats, provider);
    const top_fallback = graph_mod.executor_stats.quantKernelTopFallbackReason(plan_stats);
    const fast_path_misses = graph_mod.executor_stats.quantKernelFastPathMisses(plan_stats);
    const generated_quant = metal_generated_quant_stats.Stats.fromProviderStats(provider);
    const generated_quant_top = generated_quant.topFamily();
    const device_provenance = try collectMetalDeviceProvenance(allocator);
    defer if (device_provenance) |device| device.deinit(allocator);
    const device_name_json = if (device_provenance) |device| device.name_json else "null";
    const device_registry_id = if (device_provenance) |device| device.registry_id else 0;
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(allocator);
    try appendFmt(
        allocator,
        &out,
        \\{{
        \\"device":{s},
        \\"device_registry_id":{d},
        \\"native_quant_null":{},
        \\"runtime_command_operators":{{
        \\"fallback":{d},
        \\"mul_mv":{d},
        \\"mul_mv_ext":{d},
        \\"mul_mm":{d},
        \\"get_rows":{d},
        \\"set_rows":{d},
        \\"cpy_q_to_f32":{d},
        \\"cpy_f32_to_q":{d},
        \\"attention_flash":{d},
        \\"attention_paged":{d},
        \\"attention_quantized_kv":{d},
        \\"dispatch_scalar":{d},
        \\"dispatch_mmv":{d},
        \\"dispatch_small_batch":{d},
        \\"dispatch_mm":{d}
        \\}}
    ,
        .{
            device_name_json,
            device_registry_id,
            stats.native_quant_null,
            command_operators[0],
            command_operators[1],
            command_operators[2],
            command_operators[3],
            command_operators[4],
            command_operators[5],
            command_operators[6],
            command_operators[7],
            command_operators[8],
            command_operators[9],
            command_operators[10],
            command_dispatch[0],
            command_dispatch[1],
            command_dispatch[2],
            command_dispatch[3],
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"attention_dispatch":{{
        \\"paged_1x":{d},
        \\"decode_gqa_split":{d},
        \\"generated_decode_1x":{d},
        \\"generated_flash_prefill":{d},
        \\"generated_flash_prefill_hd512":{d},
        \\"prefill_direct_kv":{d},
        \\"prefill_paged_kv":{d},
        \\"generated_rms_norm":{d}
        \\}},
        \\"decode_gqa_split_policy":{{
        \\"min_kv":{d},
        \\"below_min_kv":{d}
        \\}},
        \\"prepared_frame":{{
        \\"fast_path":{d},
        \\"fallback":{d}
        \\}},
        \\"prepared_gated_ffn":{{
        \\"direct_success":{d},
        \\"direct_fallback":{d},
        \\"backend_fallback":{d},
        \\"runtime_failure":{d}
        \\}}
    ,
        .{
            provider.metal_runtime_paged_attention_1x_calls,
            provider.metal_runtime_decode_gqa_split_calls,
            provider.metal_runtime_generated_attention_decode_1x_calls,
            provider.metal_runtime_generated_attention_flash_prefill_calls,
            provider.metal_runtime_generated_attention_flash_prefill_hd512_calls,
            provider.metal_runtime_attention_prefill_direct_kv_calls,
            provider.metal_runtime_attention_prefill_paged_kv_calls,
            provider.metal_runtime_generated_rms_norm_calls,
            provider.metal_runtime_decode_gqa_split_min_kv_tokens,
            provider.metal_runtime_decode_gqa_split_below_min_kv_calls,
            provider.metal_runtime_prepared_frame_fast_path_calls,
            provider.metal_runtime_prepared_frame_fallback_calls,
            provider.quantized_gated_ffn_direct_successes,
            provider.quantized_gated_ffn_direct_fallbacks,
            provider.quantized_gated_ffn_backend_fallbacks,
            provider.quantized_gated_ffn_runtime_failures,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"stage_timing_ns":{{
        \\"scope":"runtime_frame",
        \\"enabled":{d},
        \\"supported":{d},
        \\"complete":{d},
        \\"samples":{d},
        \\"failures":{d},
        \\"prefill":{{"frames":{d},"gpu":{d},"attention":{d},"ffn":{d},"ple":{d},"tail":{d},"embedding":{d},"other":{d}}},
        \\"decode":{{"frames":{d},"gpu":{d},"attention":{d},"ffn":{d},"ple":{d},"tail":{d},"embedding":{d},"other":{d}}}
        \\}}
    ,
        .{
            stage.enabled,
            stage.supported,
            stage.complete,
            stage.barrier_sample_count,
            stage.failureCount(),
            stage.prefill.sampled_frames,
            stage.prefill.whole_frame_gpu_nanos,
            stage.prefill.attention_nanos,
            stage.prefill.ffn_nanos,
            stage.prefill.ple_nanos,
            stage.prefill.tail_nanos,
            stage.prefill.embedding_nanos,
            stage.prefill.other_nanos,
            stage.decode.sampled_frames,
            stage.decode.whole_frame_gpu_nanos,
            stage.decode.attention_nanos,
            stage.decode.ffn_nanos,
            stage.decode.ple_nanos,
            stage.decode.tail_nanos,
            stage.decode.embedding_nanos,
            stage.decode.other_nanos,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"q8_0_dispatch":{{
        \\"scalar":{d},
        \\"mmv":{d},
        \\"small_batch":{d},
        \\"mm":{d},
        \\"rows_1":{d},
        \\"rows_2_8":{d},
        \\"rows_9_64":{d},
        \\"rows_65_plus":{d},
        \\"pair_act_mm_out_f16":{d},
        \\"linear_mm_in_f16":{d},
        \\"pair_act_rms_mmv_out_f16":{d},
        \\"linear_mmv_in_f16":{d}
        \\}},
        \\"q4_0_dispatch":{{
        \\"linear_reduce":{d},
        \\"linear_reduce_rows_1":{d},
        \\"linear_reduce_rows_2_8":{d},
        \\"linear_reduce_rows_9_64":{d},
        \\"linear_reduce_rows_65_plus":{d}
        \\}},
        \\"k_quant_dispatch":{{
        \\"q4_linear_reduce":{d},
        \\"q4_linear_reduce_rows_1":{d},
        \\"q4_linear_reduce_rows_2_8":{d},
        \\"q4_linear_reduce_rows_9_64":{d},
        \\"q4_linear_reduce_rows_65_plus":{d},
        \\"q4_pair_reduce":{d},
        \\"q4_pair_act_reduce":{d},
        \\"q4_pair_act_reduce_out_f16":{d},
        \\"q4_activation_rhs_reduce":{d},
        \\"q6_linear_reduce":{d},
        \\"q6_linear_reduce_rows_1":{d},
        \\"q6_linear_reduce_rows_2_8":{d},
        \\"q6_linear_reduce_rows_9_64":{d},
        \\"q6_linear_reduce_rows_65_plus":{d},
        \\"q6_linear_reduce_in_f16":{d}
    ,
        .{
            provider.metal_runtime_q8_0_linear_dispatch_scalar,
            provider.metal_runtime_q8_0_linear_dispatch_mmv,
            provider.metal_runtime_q8_0_linear_dispatch_small_batch,
            provider.metal_runtime_q8_0_linear_dispatch_mm,
            provider.metal_runtime_q8_0_linear_rows_1,
            provider.metal_runtime_q8_0_linear_rows_2_8,
            provider.metal_runtime_q8_0_linear_rows_9_64,
            provider.metal_runtime_q8_0_linear_rows_65_plus,
            provider.metal_runtime_q8_0_pair_activation_mm_f16_output,
            provider.metal_runtime_q8_0_linear_mm_f16_input,
            provider.metal_runtime_q8_0_pair_activation_rms_scale_mmv_f16_output,
            provider.metal_runtime_q8_0_linear_mmv_f16_input,
            provider.metal_runtime_q4_0_linear_reduce,
            provider.metal_runtime_q4_0_linear_reduce_rows_1,
            provider.metal_runtime_q4_0_linear_reduce_rows_2_8,
            provider.metal_runtime_q4_0_linear_reduce_rows_9_64,
            provider.metal_runtime_q4_0_linear_reduce_rows_65_plus,
            provider.metal_runtime_q4_k_linear_reduce,
            provider.metal_runtime_q4_k_linear_reduce_rows_1,
            provider.metal_runtime_q4_k_linear_reduce_rows_2_8,
            provider.metal_runtime_q4_k_linear_reduce_rows_9_64,
            provider.metal_runtime_q4_k_linear_reduce_rows_65_plus,
            provider.metal_runtime_q4_k_pair_reduce,
            provider.metal_runtime_q4_k_pair_activation_reduce,
            provider.metal_runtime_q4_k_pair_activation_reduce_f16_output,
            provider.metal_runtime_q4_k_activation_rhs_reduce,
            provider.metal_runtime_q6_k_linear_reduce,
            provider.metal_runtime_q6_k_linear_reduce_rows_1,
            provider.metal_runtime_q6_k_linear_reduce_rows_2_8,
            provider.metal_runtime_q6_k_linear_reduce_rows_9_64,
            provider.metal_runtime_q6_k_linear_reduce_rows_65_plus,
            provider.metal_runtime_q6_k_linear_reduce_f16_input,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"q6_high_row_mm_matrix":{d}
        \\}},
        \\"lm_head_q4_q6_refine":{{"dispatches":{d},"resident_sampling_rejections":{d}}},
        \\"q4_0_policy":{{
        \\"mmv_nr4_nsg2":{d},
        \\"mmv_nr8_nsg2":{d},
        \\"mmv_nr4_nsg4":{d},
        \\"mmv_nr8_nsg4":{d},
        \\"mmv_variant_fallbacks":{d},
        \\"mm_sg_aligned":{d},
        \\"mm_sg_aligned_tail":{d},
        \\"mm_sg_unrolled":{d}
        \\}}
    ,
        .{
            provider.metal_runtime_q6_k_high_row_mm_matrix_dispatches,
            provider.metal_runtime_lm_head_q4_q6_refine_dispatches,
            provider.metal_runtime_lm_head_q4_resident_sampling_rejections,
            provider.metal_runtime_q4_0_mmv_nr4_nsg2_dispatches,
            provider.metal_runtime_q4_0_mmv_nr8_nsg2_dispatches,
            provider.metal_runtime_q4_0_mmv_nr4_nsg4_dispatches,
            provider.metal_runtime_q4_0_mmv_nr8_nsg4_dispatches,
            provider.metal_runtime_q4_0_mmv_variant_fallbacks,
            provider.metal_runtime_q4_0_mm_sg_aligned_dispatches,
            provider.metal_runtime_q4_0_mm_sg_aligned_tail_dispatches,
            provider.metal_runtime_q4_0_mm_sg_unrolled_dispatches,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"q4_0_pair_activation_policy":{{
        \\"mmv_nr4_nsg2":{d},
        \\"mmv_nr8_nsg2":{d},
        \\"mmv_nr4_nsg4":{d},
        \\"mmv_nr8_nsg4":{d},
        \\"mmv_variant_fallbacks":{d},
        \\"mm_m32_n64_aligned":{d},
        \\"mm_m32_n64_tail":{d},
        \\"mm_m32_n32_aligned":{d},
        \\"mm_m32_n32_tail":{d},
        \\"mm_variant_fallbacks":{d}
        \\}}
    ,
        .{
            provider.metal_runtime_q4_0_pair_activation_mmv_nr4_nsg2_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mmv_nr8_nsg2_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mmv_nr4_nsg4_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mmv_nr8_nsg4_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mmv_variant_fallbacks,
            provider.metal_runtime_q4_0_pair_activation_mm_m32_n64_aligned_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mm_m32_n64_tail_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mm_m32_n32_aligned_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mm_m32_n32_tail_dispatches,
            provider.metal_runtime_q4_0_pair_activation_mm_variant_fallbacks,
        },
    );
    // Keys and their order come from the shared counter-name table; the emitted
    // JSON must stay byte-identical to the historical hand-written key list.
    try appendFmt(allocator, &out, ",\n\"generated_quant_dispatch\":{{", .{});
    for (quant_matmul.generated_quant_counter_names, 0..) |counter, counter_index| {
        const separator: []const u8 = if (counter_index + 1 == quant_matmul.generated_quant_counter_names.len) "" else ",";
        try appendFmt(allocator, &out, "\n\"{s}\":{d}{s}", .{
            counter.name,
            quant_matmul.generatedQuantDispatchCount(&provider.metal_runtime_antfly_generated_dispatch_counts, counter.format, counter.epilogue),
            separator,
        });
    }
    try appendFmt(
        allocator,
        &out,
        \\
        \\}},
        \\"generated_quant_routes":{s},
        \\"metal_generated_quant":{d},
        \\"metal_generated_quant_family_count":{d},
        \\"metal_generated_quant_top_family":{f},
        \\"metal_generated_quant_top_count":{d},
        \\"jit_exact_dispatch":{{
        \\"q4_0":{d},
        \\"q4_k":{d}
        \\}}
    ,
        .{
            generated_route_json,
            generated_quant.generatedTotal(),
            generated_quant.nonzeroFamilyCount(),
            std.json.fmt(generated_quant_top.name, .{}),
            generated_quant_top.count,
            provider.metal_runtime_jit_exact_q4_0_hits,
            provider.metal_runtime_jit_exact_q4_k_hits,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"quant_kernel_plan":{{
        \\"planned":{d},
        \\"handwritten_production":{d},
        \\"generated_production":{d},
        \\"unsupported_routes":{d},
        \\"fast_path_misses":{d},
        \\"generated_candidates":{d},
        \\"generated_artifact_missing":{d},
        \\"generated_runtime_not_wired":{d},
        \\"unsupported":{d},
        \\"unsupported_format":{d},
        \\"unsupported_shape":{d},
        \\"unsupported_epilogue":{d},
        \\"unsupported_backend":{d},
        \\"tensor_core_repack_required":{d},
        \\"top_fallback_reason":{f},
        \\"top_fallback_count":{d}
        \\}}
    ,
        .{
            plan_stats.quant_kernel_planned_ops,
            plan_stats.quant_kernel_handwritten_production,
            plan_stats.quant_kernel_generated_production,
            plan_stats.quant_kernel_unsupported_routes,
            fast_path_misses,
            plan_stats.quant_kernel_generated_candidates,
            plan_stats.quant_kernel_fallback_generated_artifact_missing,
            plan_stats.quant_kernel_fallback_generated_runtime_not_wired,
            plan_stats.quant_kernel_fallback_unsupported,
            plan_stats.quant_kernel_fallback_unsupported_format,
            plan_stats.quant_kernel_fallback_unsupported_shape,
            plan_stats.quant_kernel_fallback_unsupported_epilogue,
            plan_stats.quant_kernel_fallback_unsupported_backend,
            plan_stats.quant_kernel_fallback_tensor_core_repack_required,
            std.json.fmt(top_fallback.name, .{}),
            top_fallback.count,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"frame_fallbacks":{{
        \\"decode_attempts":{d},
        \\"decode_success":{d},
        \\"decode_disabled":{d},
        \\"decode_scratch_fail":{d},
        \\"decode_fallback":{d},
        \\"decode_batch":{d},
        \\"decode_initial":{d},
        \\"decode_layer":{d},
        \\"decode_tail":{d},
        \\"prefill_plan":{d},
        \\"prefill_plan_attempts":{d},
        \\"prefill_plan_fail":{d},
        \\"prefill_execute":{d},
        \\"prefill_execute_attempts":{d},
        \\"prefill_execute_fail":{d},
        \\"prefill_missing_ple":{d}
        \\}}
    ,
        .{
            provider.active_decode_frame_attempts,
            provider.active_decode_frame_successes,
            provider.active_decode_frame_disabled,
            provider.active_decode_frame_scratch_failures,
            provider.active_decode_frame_fallbacks,
            provider.active_decode_frame_batch_fallbacks,
            provider.active_decode_frame_initial_tensor_fallbacks,
            provider.active_decode_frame_layer_fallbacks,
            provider.active_decode_frame_tail_fallbacks,
            provider.prefill_frame_plan_successes,
            provider.prefill_frame_plan_attempts,
            provider.prefill_frame_plan_failures,
            provider.prefill_frame_execute_successes,
            provider.prefill_frame_execute_attempts,
            provider.prefill_frame_execute_failures,
            provider.prefill_frame_execute_missing_ple,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"projected_expert_arena":{{
        \\"enabled":{d},
        \\"capacities":[{d},{d},{d},{d}],
        \\"layer_attempts":[{d},{d},{d},{d}],
        \\"route_hits":[{d},{d},{d},{d}],
        \\"route_misses":[{d},{d},{d},{d}],
        \\"all_hit_layers":[{d},{d},{d},{d}],
        \\"token_attempts":[{d},{d},{d},{d}],
        \\"all_hit_tokens":[{d},{d},{d},{d}]
        \\}}
    ,
        .{
            provider.a4b_moe_projected_enabled,
            ops.a4b_projected_slot_capacities[0],
            ops.a4b_projected_slot_capacities[1],
            ops.a4b_projected_slot_capacities[2],
            ops.a4b_projected_slot_capacities[3],
            provider.a4b_moe_projected_layer_attempts[0],
            provider.a4b_moe_projected_layer_attempts[1],
            provider.a4b_moe_projected_layer_attempts[2],
            provider.a4b_moe_projected_layer_attempts[3],
            provider.a4b_moe_projected_route_hits[0],
            provider.a4b_moe_projected_route_hits[1],
            provider.a4b_moe_projected_route_hits[2],
            provider.a4b_moe_projected_route_hits[3],
            provider.a4b_moe_projected_route_misses[0],
            provider.a4b_moe_projected_route_misses[1],
            provider.a4b_moe_projected_route_misses[2],
            provider.a4b_moe_projected_route_misses[3],
            provider.a4b_moe_projected_all_hit_layers[0],
            provider.a4b_moe_projected_all_hit_layers[1],
            provider.a4b_moe_projected_all_hit_layers[2],
            provider.a4b_moe_projected_all_hit_layers[3],
            provider.a4b_moe_projected_token_attempts[0],
            provider.a4b_moe_projected_token_attempts[1],
            provider.a4b_moe_projected_token_attempts[2],
            provider.a4b_moe_projected_token_attempts[3],
            provider.a4b_moe_projected_all_hit_tokens[0],
            provider.a4b_moe_projected_all_hit_tokens[1],
            provider.a4b_moe_projected_all_hit_tokens[2],
            provider.a4b_moe_projected_all_hit_tokens[3],
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"mapped_layer0_selected_prefetch":{{
        \\"attempts":{d},
        \\"successes":{d},
        \\"failures":{d},
        \\"logical_bytes":{d}
        \\}}
    ,
        .{
            provider.a4b_moe_mapped_layer0_selected_prefetch_attempts,
            provider.a4b_moe_mapped_layer0_selected_prefetch_successes,
            provider.a4b_moe_mapped_layer0_selected_prefetch_failures,
            provider.a4b_moe_mapped_layer0_selected_prefetch_logical_bytes,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"mapped_layer0_prewarm":{{
        \\"attempts":{d},
        \\"successes":{d},
        \\"failures":{d},
        \\"logical_bytes":{d},
        \\"page_touches":{d},
        \\"nanos":{d}
        \\}}
    ,
        .{
            provider.a4b_moe_mapped_layer0_prewarm_attempts,
            provider.a4b_moe_mapped_layer0_prewarm_successes,
            provider.a4b_moe_mapped_layer0_prewarm_failures,
            provider.a4b_moe_mapped_layer0_prewarm_logical_bytes,
            provider.a4b_moe_mapped_layer0_prewarm_page_touches,
            provider.a4b_moe_mapped_layer0_prewarm_nanos,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"resident_mapped":{{
        \\"attempts":{d},
        \\"successes":{d},
        \\"failures":{d},
        \\"fused_gate_up":{{
        \\"attempts":{d},
        \\"successes":{d},
        \\"failures":{d}
        \\}},
        \\"split_gate_up":{{
        \\"attempts":{d},
        \\"successes":{d},
        \\"failures":{d}
        \\}},
        \\"dispatches":{{
        \\"split_gate_up":{d},
        \\"fused_gate_up":{d},
        \\"down":{d},
        \\"reduce":{d},
        \\"broadcast":{d}
        \\}},
        \\"model_buffer":{{
        \\"prepare_attempts":{d},
        \\"prepare_successes":{d},
        \\"prepare_failures":{d},
        \\"logical_bytes":{d},
        \\"allocated_bytes":{d}
        \\}},
        \\"residency_set":{{
        \\"allocation_count":{d},
        \\"allocated_bytes":{d},
        \\"commit_count":{d},
        \\"request_count":{d}
        \\}}
        \\}}
    ,
        .{
            provider.a4b_moe_resident_mapped_attempts,
            provider.a4b_moe_resident_mapped_successes,
            provider.a4b_moe_resident_mapped_failures,
            provider.a4b_moe_resident_fused_gate_up_attempts,
            provider.a4b_moe_resident_fused_gate_up_successes,
            provider.a4b_moe_resident_fused_gate_up_failures,
            provider.a4b_moe_resident_split_gate_up_attempts,
            provider.a4b_moe_resident_split_gate_up_successes,
            provider.a4b_moe_resident_split_gate_up_failures,
            provider.metal_runtime_mapped_moe_split_gate_up_dispatches,
            provider.metal_runtime_mapped_moe_fused_gate_up_dispatches,
            provider.metal_runtime_mapped_moe_down_dispatches,
            provider.metal_runtime_mapped_moe_reduce_dispatches,
            provider.metal_runtime_mapped_moe_broadcast_dispatches,
            provider.metal_runtime_mapped_model_prepare_attempts,
            provider.metal_runtime_mapped_model_prepare_successes,
            provider.metal_runtime_mapped_model_prepare_failures,
            provider.metal_runtime_mapped_model_logical_bytes,
            provider.metal_runtime_mapped_model_allocated_bytes,
            provider.metal_runtime_mapped_moe_residency_allocation_count,
            provider.metal_runtime_mapped_moe_residency_allocated_bytes,
            provider.metal_runtime_mapped_moe_residency_commit_count,
            provider.metal_runtime_mapped_moe_residency_request_count,
        },
    );
    try appendFmt(
        allocator,
        &out,
        \\,
        \\"residency":{{
        \\"quantized_slots":{d},
        \\"quantized_prepared_bytes":{d},
        \\"runtime_prepared_slots":{d},
        \\"runtime_prepared_bytes":{d},
        \\"runtime_private_slots":{d},
        \\"runtime_private_bytes":{d},
        \\"runtime_mapped_slots":{d},
        \\"runtime_mapped_bytes":{d},
        \\"runtime_mapped_attempts":{d},
        \\"runtime_mapped_fallbacks":{d},
        \\"runtime_mapped_failures":{d},
        \\"a4b_linear_attempts":{d},
        \\"a4b_linear_successes":{d},
        \\"a4b_linear_fallbacks":{d},
        \\"a4b_pair_attempts":{d},
        \\"a4b_pair_successes":{d},
        \\"a4b_pair_fallbacks":{d},
        \\"a4b_scatter_attempts":{d},
        \\"a4b_scatter_successes":{d},
        \\"a4b_scatter_fallbacks":{d},
        \\"a4b_slot_arena_attempts":{d},
        \\"a4b_slot_arena_successes":{d},
        \\"a4b_slot_arena_failures":{d},
        \\"a4b_checkpoint_attempts":{d},
        \\"a4b_checkpoint_all_hit_tokens":{d},
        \\"a4b_checkpoint_miss_tokens":{d},
        \\"a4b_checkpoint_replays":{d},
        \\"a4b_slot_uploads":{d},
        \\"a4b_slot_upload_bytes":{d},
        \\"active_frame_bootstrap_misses":{d},
        \\"misses":{d}
        \\}}
        \\}}
    ,
        .{
            provider.metal_provider_quantized_slots,
            provider.metal_provider_quantized_prepared_bytes,
            provider.metal_provider_quantized_runtime_prepared_slots,
            provider.metal_provider_quantized_runtime_prepared_bytes,
            provider.metal_provider_quantized_runtime_private_slots,
            provider.metal_provider_quantized_runtime_private_bytes,
            provider.metal_provider_quantized_runtime_mapped_slots,
            provider.metal_provider_quantized_runtime_mapped_bytes,
            provider.metal_provider_quantized_runtime_mapped_attempts,
            provider.metal_provider_quantized_runtime_mapped_fallbacks,
            provider.metal_provider_quantized_runtime_mapped_failures,
            provider.a4b_packed_q4_0_linear_attempts,
            provider.a4b_packed_q4_0_linear_successes,
            provider.a4b_packed_q4_0_linear_fallbacks,
            provider.a4b_packed_q4_0_pair_attempts,
            provider.a4b_packed_q4_0_pair_successes,
            provider.a4b_packed_q4_0_pair_fallbacks,
            provider.a4b_moe_scatter_attempts,
            provider.a4b_moe_scatter_successes,
            provider.a4b_moe_scatter_fallbacks,
            provider.a4b_moe_slot_arena_attempts,
            provider.a4b_moe_slot_arena_successes,
            provider.a4b_moe_slot_arena_failures,
            provider.a4b_moe_checkpoint_attempts,
            provider.a4b_moe_checkpoint_all_hit_tokens,
            provider.a4b_moe_checkpoint_miss_tokens,
            provider.a4b_moe_checkpoint_replays,
            provider.a4b_moe_slot_uploads,
            provider.a4b_moe_slot_upload_bytes,
            provider.compressed_block_active_frame_bootstrap_misses,
            metalResidencyMisses(provider),
        },
    );
    return try out.toOwnedSlice(allocator);
}

fn metalResidencyMisses(provider: ops.NativeQuantTimingStats) u64 {
    return provider.metal_provider_quantized_runtime_mapped_fallbacks +|
        provider.metal_provider_quantized_runtime_mapped_failures +|
        provider.compressed_block_active_frame_bootstrap_misses;
}

fn metalStatsWithRuntimePlanCounters(
    graph_stats: graph_mod.executor_stats.ExecutionStats,
    provider: ops.NativeQuantTimingStats,
) graph_mod.executor_stats.ExecutionStats {
    if (graph_stats.quant_kernel_planned_ops != 0) return graph_stats;
    var stats = graph_stats;

    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q8_0_linear_rows_1, .q8_0, .rows_1, .none, .mmv);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, saturatingSub(provider.metal_runtime_q8_0_linear_rows_2_8, quant_matmul.generatedQuantDispatchCount(&provider.metal_runtime_antfly_generated_dispatch_counts, .q8_0, .none)), .q8_0, .rows_2_8, .none, .small_batch);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q8_0_linear_rows_9_64, .q8_0, .rows_9_64, .none, .mm);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q8_0_linear_rows_65_plus, .q8_0, .rows_65_plus, .none, .mm);

    const q4_0_linear_reduce_rows = provider.metal_runtime_q4_0_linear_reduce_rows_1 +
        provider.metal_runtime_q4_0_linear_reduce_rows_2_8 +
        provider.metal_runtime_q4_0_linear_reduce_rows_9_64 +
        provider.metal_runtime_q4_0_linear_reduce_rows_65_plus;
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_rows_1, .q4_0, .rows_1, .none, .mmv);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_rows_2_8, .q4_0, .rows_2_8, .none, .small_batch);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_rows_9_64, .q4_0, .rows_9_64, .none, .mm);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_rows_65_plus, .q4_0, .rows_65_plus, .none, .mm);
    addMetalRuntimeHandwrittenPlanCounter(&stats, saturatingSub(provider.metal_runtime_q4_0_linear_reduce, q4_0_linear_reduce_rows));
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_f16_input);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_f16_output);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_f16_input_f16_output);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_linear_reduce_sumsq);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_pair);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_pair_reduce);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_pair_activation_reduce);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_pair_activation_reduce_f16_output);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_pair_activation_rms_scale_reduce_f16_output);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_activation_rhs_reduce);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_activation_rhs_reduce_f16_output);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_ple_activation_rhs_reduce_f16_output);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_0_ple_linear_reduce_f16_input);

    const q4_k_linear_reduce_rows = provider.metal_runtime_q4_k_linear_reduce_rows_1 +
        provider.metal_runtime_q4_k_linear_reduce_rows_2_8 +
        provider.metal_runtime_q4_k_linear_reduce_rows_9_64 +
        provider.metal_runtime_q4_k_linear_reduce_rows_65_plus;
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_linear_reduce_rows_1, .q4_k, .rows_1, .none, .mmv);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_linear_reduce_rows_2_8, .q4_k, .rows_2_8, .none, .small_batch);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_linear_reduce_rows_9_64, .q4_k, .rows_9_64, .none, .mm);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_linear_reduce_rows_65_plus, .q4_k, .rows_65_plus, .none, .mm);
    addMetalRuntimeHandwrittenPlanCounter(&stats, saturatingSub(provider.metal_runtime_q4_k_linear_reduce, q4_k_linear_reduce_rows));
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_pair_reduce);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_pair_activation_reduce);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_pair_activation_reduce_f16_output);
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q4_k_activation_rhs_reduce);

    const q6_k_linear_reduce_rows = provider.metal_runtime_q6_k_linear_reduce_rows_1 +
        provider.metal_runtime_q6_k_linear_reduce_rows_2_8 +
        provider.metal_runtime_q6_k_linear_reduce_rows_9_64 +
        provider.metal_runtime_q6_k_linear_reduce_rows_65_plus;
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q6_k_linear_reduce_rows_1, .q6_k, .rows_1, .none, .mmv);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q6_k_linear_reduce_rows_2_8, .q6_k, .rows_2_8, .none, .small_batch);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q6_k_linear_reduce_rows_9_64, .q6_k, .rows_9_64, .none, .mm);
    addMetalRuntimeObservedHandwrittenPlanCounter(&stats, provider.metal_runtime_q6_k_linear_reduce_rows_65_plus, .q6_k, .rows_65_plus, .none, .mm);
    addMetalRuntimeHandwrittenPlanCounter(&stats, saturatingSub(provider.metal_runtime_q6_k_linear_reduce, q6_k_linear_reduce_rows));
    addMetalRuntimeHandwrittenPlanCounter(&stats, provider.metal_runtime_q6_k_linear_reduce_f16_input);

    inline for (quant_matmul.generated_quant_counter_names) |counter| {
        addMetalRuntimeGeneratedPlanCounter(
            &stats,
            quant_matmul.generatedQuantDispatchCount(&provider.metal_runtime_antfly_generated_dispatch_counts, counter.format, counter.epilogue),
            @field(quant_matmul.Format, @tagName(counter.format)),
            @field(graph_mod.quant_kernel_compiler.Epilogue, @tagName(counter.epilogue)),
        );
    }
    return stats;
}

fn addMetalRuntimeHandwrittenPlanCounter(
    stats: *graph_mod.executor_stats.ExecutionStats,
    count: u64,
) void {
    if (count == 0) return;
    stats.quant_kernel_planned_ops += count;
    stats.quant_kernel_handwritten_production += count;
}

fn addMetalRuntimeObservedHandwrittenPlanCounter(
    stats: *graph_mod.executor_stats.ExecutionStats,
    count: u64,
    format: quant_matmul.Format,
    row_bucket: quant_matmul.RowBucket,
    epilogue: graph_mod.quant_kernel_compiler.Epilogue,
    dispatch: quant_matmul.DispatchKind,
) void {
    if (count == 0) return;
    const lowering = graph_mod.quant_kernel_compiler.registryLoweringFor(.metal, format, row_bucket, epilogue, dispatch);
    stats.quant_kernel_planned_ops += count;
    stats.quant_kernel_handwritten_production += count;
    if (lowering.candidate_route == .generated_dev_candidate) {
        stats.quant_kernel_generated_candidates += count;
    }
}

fn saturatingSub(lhs: u64, rhs: u64) u64 {
    return if (lhs > rhs) lhs - rhs else 0;
}

fn addMetalRuntimeGeneratedPlanCounter(
    stats: *graph_mod.executor_stats.ExecutionStats,
    count: u64,
    format: quant_matmul.Format,
    epilogue: graph_mod.quant_kernel_compiler.Epilogue,
) void {
    if (count == 0) return;
    const lowering = graph_mod.quant_kernel_compiler.registryLoweringFor(.metal, format, .rows_2_8, epilogue, .small_batch);
    stats.quant_kernel_planned_ops += count;
    switch (lowering.production_route) {
        .generated_production => stats.quant_kernel_generated_production += count,
        else => if (lowering.candidate_route == .generated_dev_candidate) {
            stats.quant_kernel_generated_candidates += count;
        } else {
            stats.quant_kernel_unsupported_routes += count;
        },
    }
}

fn writeJsonTiming(
    allocator: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    model_dir: []const u8,
    backend_name: []const u8,
    result: *const generation.GenerationResult,
    load_model_ms: u64,
    prompt_prep_ms: u64,
    scheduler_ms: u64,
    backend_setup_ms: u64,
    decode_setup_ms: u64,
    generate_ms: u64,
    total_ms: u64,
    metal_stats_opt: ?ops.BackendDebugTimingSnapshot,
    graph_stats: graph_mod.executor_stats.ExecutionStats,
    cuda_stats_opt: ?session_factory.CudaRuntimeStats,
    cuda_generate_stats_opt: ?session_factory.CudaRuntimeStats,
    draft_cuda_stats_opt: ?session_factory.CudaRuntimeStats,
    draft_cuda_generate_stats_opt: ?session_factory.CudaRuntimeStats,
) !void {
    const inner_timing = result.timing_ms orelse generation.GenerationTimingMs{};
    const runtime_stats = graph_mod.metal_executor.getTimingStats();
    const decoder_debug_stats = generation.getDecoderRuntimeDebugStats();
    const decode_ms = if (inner_timing.decode != 0) inner_timing.decode else generate_ms;
    const speculative_json = if (result.speculative) |stats| blk: {
        const quality = stats.mtp_quality;
        const profile = stats.mtp_profile;
        var profile_out = std.ArrayListUnmanaged(u8).empty;
        errdefer profile_out.deinit(allocator);
        try appendFmt(
            allocator,
            &profile_out,
            \\{{
            \\"enabled":{},
            \\"sync_enabled":{},
            \\"draft_steps":{d},
            \\"resident_draft_steps":{d},
            \\"host_draft_steps":{d},
            \\"target_verify_calls":{d},
            \\"target_verify_rows":{d},
            \\"target_verify_argmax_calls":{d},
            \\"target_verify_argmax_rows":{d},
            \\"target_verify_argmax_batched_calls":{d},
            \\"target_verify_argmax_syncs":{d},
            \\"dedicated_runtime_hits":{d},
            \\"dedicated_runtime_fallbacks":{d},
            \\"device_verify_commit_hits":{d},
            \\"device_verify_commit_fallbacks":{d},
            \\"device_verify_commit_result_downloads":{d},
            \\"target_choice_downloads":{d},
            \\
        ,
            .{
                profile.enabled,
                profile.sync_enabled,
                profile.draft_steps,
                profile.resident_draft_steps,
                profile.host_draft_steps,
                profile.target_verify_calls,
                profile.target_verify_rows,
                profile.target_verify_argmax_calls,
                profile.target_verify_argmax_rows,
                profile.target_verify_argmax_batched_calls,
                profile.target_verify_argmax_syncs,
                profile.dedicated_runtime_hits,
                profile.dedicated_runtime_fallbacks,
                profile.device_verify_commit_hits,
                profile.device_verify_commit_fallbacks,
                profile.device_verify_commit_result_downloads,
                profile.target_choice_downloads,
            },
        );
        try appendFmt(
            allocator,
            &profile_out,
            \\"commit_forwards_required":{d},
            \\"commit_forwards_avoided":{d},
            \\"accepted_hidden_reuse_rows":{d},
            \\"activation_copies":{d},
            \\"materializations":{d},
            \\"materialization_hidden_only_hits":{d},
            \\"materialization_hidden_only_fallbacks":{d},
            \\"correction_materializations":{d},
            \\"bonus_materializations":{d},
            \\"deferred_materializations":{d},
            \\"pending_flushes":{d},
            \\"bonus_skips":{d},
            \\"fallback_calls":{d},
            \\"draft_embedding_cache_hits":{d},
            \\"draft_embedding_cache_misses":{d},
            \\"draft_embedding_cache_inserts":{d},
            \\"draft_embedding_cache_evictions":{d},
            \\"draft_embedding_cache_disabled":{d},
            \\"draft_target_embedding_cross_copies":{d},
            \\"draft_token_ns":{d},
            \\"draft_target_embedding_ns":{d},
            \\"draft_concat_ns":{d},
            \\"draft_preprojection_ns":{d},
            \\"draft_assistant_ns":{d},
            \\"draft_postprojection_ns":{d},
            \\"draft_argmax_ns":{d},
            \\"draft_lm_head_ns":{d},
            \\"draft_selection_ns":{d},
            \\"target_verify_ns":{d},
            \\"activation_copy_ns":{d},
            \\"materialization_ns":{d},
            \\"fallback_ns":{d}
            \\}}
        ,
            .{
                profile.commit_forwards_required,
                profile.commit_forwards_avoided,
                profile.accepted_hidden_reuse_rows,
                profile.activation_copies,
                profile.materializations,
                profile.materialization_hidden_only_hits,
                profile.materialization_hidden_only_fallbacks,
                profile.correction_materializations,
                profile.bonus_materializations,
                profile.deferred_materializations,
                profile.pending_flushes,
                profile.bonus_skips,
                profile.fallback_calls,
                profile.draft_embedding_cache_hits,
                profile.draft_embedding_cache_misses,
                profile.draft_embedding_cache_inserts,
                profile.draft_embedding_cache_evictions,
                profile.draft_embedding_cache_disabled,
                profile.draft_target_embedding_cross_copies,
                profile.draft_token_ns,
                profile.draft_target_embedding_ns,
                profile.draft_concat_ns,
                profile.draft_preprojection_ns,
                profile.draft_assistant_ns,
                profile.draft_postprojection_ns,
                profile.draft_argmax_ns,
                profile.draft_lm_head_ns,
                profile.draft_selection_ns,
                profile.target_verify_ns,
                profile.activation_copy_ns,
                profile.materialization_ns,
                profile.fallback_ns,
            },
        );
        const profile_json = try profile_out.toOwnedSlice(allocator);
        defer allocator.free(profile_json);
        const counters = try std.fmt.allocPrint(
            allocator,
            \\"draft_source":"{s}",
            \\"lookup_attempts":{d},
            \\"lookup_hits":{d},
            \\"lookup_ns":{d},
            \\"verification_passes":{d},
            \\"verification_ns":{d},
            \\"device_verification_passes":{d},
            \\"fallback_reason":{f},
        ,
            .{
                stats.draft_source,
                stats.lookup_attempts,
                stats.lookup_hits,
                stats.lookup_ns,
                stats.rounds,
                stats.verification_ns,
                stats.device_verification_passes,
                std.json.fmt(stats.fallback_reason orelse stats.mtp_disabled_reason, .{}),
            },
        );
        defer allocator.free(counters);
        break :blk try std.fmt.allocPrint(
            allocator,
            \\{{
            \\{s}
            \\"speculation_policy":"{s}",
            \\"speculation_calibration":"{s}",
            \\"speculation_policy_decision":"{s}",
            \\"rounds":{d},
            \\"drafted":{d},
            \\"matched":{d},
            \\"rejected":{d},
            \\"accepted":{d},
            \\"corrections":{d},
            \\"bonus":{d},
            \\"adaptive_fallbacks":{d},
            \\"mtp_enabled":{},
            \\"mtp_graph_replay":"{s}",
            \\"mtp_acceptance_permille":{d},
            \\"mtp_acceptance_gate_fallbacks":{d},
            \\"mtp_profile":{s},
            \\"mtp_quality":{{
            \\"mismatches":{d},
            \\"mismatches_with_assistant_logits":{d},
            \\"target_in_assistant_top2":{d},
            \\"target_in_assistant_top4":{d},
            \\"target_in_assistant_top8":{d},
            \\"draft_in_target_top2":{d},
            \\"format_or_control_misses":{d},
            \\"near_tie_misses":{d},
            \\"confident_misses":{d},
            \\"avg_assistant_target_margin":{d:.6}
            \\}}
            \\}}
        ,
            .{
                counters,
                stats.speculation_policy.name(),
                stats.speculation_calibration.name(),
                stats.speculation_policy_decision.name(),
                stats.rounds,
                stats.drafted_tokens,
                stats.matched_draft_tokens,
                stats.rejectedDraftTokens(),
                stats.accepted_tokens,
                stats.correction_tokens,
                stats.bonus_tokens,
                stats.adaptive_fallbacks,
                stats.mtp_enabled,
                stats.mtp_graph_replay_status,
                stats.acceptancePermille(),
                stats.mtp_acceptance_gate_fallbacks,
                profile_json,
                quality.mismatches,
                quality.mismatches_with_assistant_logits,
                quality.target_in_assistant_top2,
                quality.target_in_assistant_top4,
                quality.target_in_assistant_top8,
                quality.draft_in_target_top2,
                quality.format_or_control_misses,
                quality.near_tie_misses,
                quality.confident_misses,
                quality.averageAssistantTargetMargin(),
            },
        );
    } else try allocator.dupe(u8, "null");
    defer allocator.free(speculative_json);
    const metal_json = try metalStatsCompactJson(allocator, metal_stats_opt, graph_stats);
    defer allocator.free(metal_json);
    const cuda_json = if (comptime build_options.enable_cuda) blk: {
        if (cuda_stats_opt) |cuda_stats| {
            var cuda_out = std.ArrayListUnmanaged(u8).empty;
            errdefer cuda_out.deinit(allocator);
            try appendFmt(
                allocator,
                &cuda_out,
                \\{{
                \\"kernel_launches":{d},
                \\"launches_per_token":{d:.6},
                \\"stream_syncs":{d},
                \\"syncs_per_token":{d:.6},
                \\"upload_syncs":{d},
                \\"pinned_scalar_uploads":{d},
                \\"pinned_scalar_upload_bytes":{d},
                \\"pinned_scalar_upload_fallbacks":{d},
                \\"pinned_scalar_upload_wrap_syncs":{d},
                \\"pinned_scalar_downloads":{d},
                \\"pinned_scalar_download_bytes":{d},
                \\"pinned_scalar_download_fallbacks":{d},
                \\"download_syncs":{d},
                \\"eval_syncs":{d},
                \\"h2d_bytes":{d},
                \\"d2h_bytes":{d},
                \\"d2d_bytes":{d},
                \\"cross_backend_copies":{d},
                \\"cross_backend_copy_bytes":{d},
                \\"cross_backend_event_records":{d},
                \\"cross_backend_event_waits":{d},
                \\"cross_backend_sync_fallbacks":{d},
                \\
            ,
                .{
                    cuda_stats.kernel_launches,
                    perToken(cuda_stats.kernel_launches, result.tokens_used),
                    cuda_stats.stream_syncs,
                    perToken(cuda_stats.stream_syncs, result.tokens_used),
                    cuda_stats.upload_syncs,
                    cuda_stats.pinned_scalar_uploads,
                    cuda_stats.pinned_scalar_upload_bytes,
                    cuda_stats.pinned_scalar_upload_fallbacks,
                    cuda_stats.pinned_scalar_upload_wrap_syncs,
                    cuda_stats.pinned_scalar_downloads,
                    cuda_stats.pinned_scalar_download_bytes,
                    cuda_stats.pinned_scalar_download_fallbacks,
                    cuda_stats.download_syncs,
                    cuda_stats.eval_syncs,
                    cuda_stats.h2d_bytes,
                    cuda_stats.d2h_bytes,
                    cuda_stats.d2d_bytes,
                    cuda_stats.cross_backend_copies,
                    cuda_stats.cross_backend_copy_bytes,
                    cuda_stats.cross_backend_event_records,
                    cuda_stats.cross_backend_event_waits,
                    cuda_stats.cross_backend_sync_fallbacks,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"a4b_resident_source_bytes":{d},
                \\"a4b_resident_source_count":{d},
                \\"a4b_load_plan_ns":{d},
                \\"a4b_load_dense_upload_ns":{d},
                \\"a4b_load_dense_weight_count":{d},
                \\"a4b_load_dense_mmap_weight_count":{d},
                \\"a4b_load_host_stage_ns":{d},
                \\"a4b_load_h2d_ns":{d},
                \\"a4b_load_finalize_ns":{d},
                \\"a4b_load_total_ns":{d},
                \\"a4b_load_workers":{d},
                \\"a4b_load_staging_bytes":{d},
                \\"a4b_load_chunks":{d},
                \\"a4b_load_pipeline_attempts":{d},
                \\"a4b_load_pipeline_successes":{d},
                \\"a4b_load_pipeline_fallbacks":{d},
                \\"a4b_load_prepared_pack_hits":{d},
                \\"a4b_load_prepared_pack_misses":{d},
                \\
            ,
                .{
                    cuda_stats.a4b_resident_source_bytes,
                    cuda_stats.a4b_resident_source_count,
                    cuda_stats.a4b_load_plan_ns,
                    cuda_stats.a4b_load_dense_upload_ns,
                    cuda_stats.a4b_load_dense_weight_count,
                    cuda_stats.a4b_load_dense_mmap_weight_count,
                    cuda_stats.a4b_load_host_stage_ns,
                    cuda_stats.a4b_load_h2d_ns,
                    cuda_stats.a4b_load_finalize_ns,
                    cuda_stats.a4b_load_total_ns,
                    cuda_stats.a4b_load_workers,
                    cuda_stats.a4b_load_staging_bytes,
                    cuda_stats.a4b_load_chunks,
                    cuda_stats.a4b_load_pipeline_attempts,
                    cuda_stats.a4b_load_pipeline_successes,
                    cuda_stats.a4b_load_pipeline_fallbacks,
                    cuda_stats.a4b_load_prepared_pack_hits,
                    cuda_stats.a4b_load_prepared_pack_misses,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"temp_buffer_hits":{d},
                \\"temp_buffer_misses":{d},
                \\"temp_buffer_releases":{d},
                \\"temp_buffer_evictions":{d},
                \\"temp_buffer_cached_bytes":{d},
                \\"deferred_free_queued":{d},
                \\"deferred_free_drains":{d},
                \\"deferred_free_forced_drains":{d},
                \\"deferred_free_pending_bytes":{d},
                \\"deferred_free_reclaimed_bytes":{d},
                \\"graph_capture_begins":{d},
                \\"graph_capture_replays":{d},
                \\"graph_capture_discards":{d},
                \\"graph_capture_instantiates":{d},
                \\"graph_capture_update_successes":{d},
                \\"graph_capture_update_failures":{d},
                \\"graph_capture_update_unavailable":{d},
                \\"graph_capture_scalar_updates":{d},
                \\"graph_capture_persistent_replays":{d},
                \\"graph_capture_capacity_skips":{d},
                \\"graph_capture_route_downgrades":{d},
                \\"temp_arena_plan_observations":{d},
                \\"temp_arena_plan_activations":{d},
                \\"temp_arena_plan_invalidations":{d},
                \\"temp_arena_plan_slots":{d},
                \\
            ,
                .{
                    cuda_stats.temp_buffer_hits,
                    cuda_stats.temp_buffer_misses,
                    cuda_stats.temp_buffer_releases,
                    cuda_stats.temp_buffer_evictions,
                    cuda_stats.temp_buffer_cached_bytes,
                    cuda_stats.deferred_free_queued,
                    cuda_stats.deferred_free_drains,
                    cuda_stats.deferred_free_forced_drains,
                    cuda_stats.deferred_free_pending_bytes,
                    cuda_stats.deferred_free_reclaimed_bytes,
                    cuda_stats.cuda_graph_capture_begins,
                    cuda_stats.cuda_graph_capture_replays,
                    cuda_stats.cuda_graph_capture_discards,
                    cuda_stats.cuda_graph_capture_instantiates,
                    cuda_stats.cuda_graph_capture_update_successes,
                    cuda_stats.cuda_graph_capture_update_failures,
                    cuda_stats.cuda_graph_capture_update_unavailable,
                    cuda_stats.cuda_graph_capture_scalar_updates,
                    cuda_stats.cuda_graph_capture_persistent_replays,
                    cuda_stats.cuda_graph_capture_capacity_skips,
                    cuda_stats.capture_route_downgrades,
                    cuda_stats.cuda_temp_arena_plan_observations,
                    cuda_stats.cuda_temp_arena_plan_activations,
                    cuda_stats.cuda_temp_arena_plan_invalidations,
                    cuda_stats.cuda_temp_arena_plan_slots,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"launch_embedding":{d},
                \\"launch_linear":{d},
                \\"launch_linear_qkv":{d},
                \\"launch_norm":{d},
                \\"launch_rope":{d},
                \\"launch_attention":{d},
                \\"launch_attention_gqa_decode":{d},
                \\"launch_attention_gqa_decode_generated":{d},
                \\"launch_attention_gqa_decode_score_prework":{d},
                \\"launch_attention_gqa_decode_score_prework_serial":{d},
                \\"launch_attention_gqa_decode_score_prework_serial_hd256":{d},
                \\"launch_attention_gqa_decode_score_prework_serial_hd512":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_hd256":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_hd512":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_fallbacks":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_forbidden_routes":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_symbol_fallbacks":{d},
                \\"launch_attention_gqa_decode_fast":{d},
                \\"launch_attention_gqa_decode_fast_fallbacks":{d},
                \\"launch_attention_gqa_prefill_fast":{d},
                \\"launch_attention_gqa_prefill_tiled":{d},
                \\"launch_attention_gqa_prefill_mma":{d},
                \\"launch_attention_gqa_prefill_mma_m32":{d},
                \\"launch_attention_gqa_scalar":{d},
                \\"launch_elementwise":{d},
                \\"launch_scalar":{d},
                \\"launch_argmax":{d},
                \\"launch_qwen3vl_mrope":{d},
                \\"launch_qwen3vl_vision_rope":{d},
                \\"launch_qwen3vl_vision_attention":{d},
                \\
            ,
                .{
                    cuda_stats.launch_embedding,
                    cuda_stats.launch_linear,
                    cuda_stats.launch_linear_qkv,
                    cuda_stats.launch_norm,
                    cuda_stats.launch_rope,
                    cuda_stats.launch_attention,
                    cuda_stats.launch_attention_gqa_decode,
                    cuda_stats.launch_attention_gqa_decode_generated,
                    cuda_stats.launch_attention_gqa_decode_score_prework,
                    cuda_stats.launch_attention_gqa_decode_score_prework_serial,
                    cuda_stats.launch_attention_gqa_decode_score_prework_serial_hd256,
                    cuda_stats.launch_attention_gqa_decode_score_prework_serial_hd512,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_hd256,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_hd512,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_forbidden_routes,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_symbol_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_fast,
                    cuda_stats.launch_attention_gqa_decode_fast_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_fast,
                    cuda_stats.launch_attention_gqa_prefill_tiled,
                    cuda_stats.launch_attention_gqa_prefill_mma,
                    cuda_stats.launch_attention_gqa_prefill_mma_m32,
                    cuda_stats.launch_attention_gqa_scalar,
                    cuda_stats.launch_elementwise,
                    cuda_stats.launch_scalar,
                    cuda_stats.launch_argmax,
                    cuda_stats.launch_qwen3vl_mrope,
                    cuda_stats.launch_qwen3vl_vision_rope,
                    cuda_stats.launch_qwen3vl_vision_attention,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"launch_attention_gqa_decode_wide":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_hd256":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_hd512":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_fallbacks":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_ineligible_fallbacks":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_symbol_fallbacks":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_forbidden_routes":{d},
                \\
            ,
                .{
                    cuda_stats.launch_attention_gqa_decode_wide,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_hd256,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_hd512,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_ineligible_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_symbol_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_forbidden_routes,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"launch_attention_gqa_prefill_tiled_f16_exact":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_exact_hd256":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_exact_hd512":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_warp":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_warp_hd256":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_warp_hd512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallbacks":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3":{d},
                \\
            ,
                .{
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd256,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd512,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd256,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"ple_gate_prefill_bf16_mirror_first_hits":{d},
                \\"ple_gate_prefill_bf16_mirror_first_ineligible":{d},
                \\"ple_gate_decode_q4_fused_preserved":{d},
                \\
            ,
                .{
                    cuda_stats.ple_gate_prefill_bf16_mirror_first_hits,
                    cuda_stats.ple_gate_prefill_bf16_mirror_first_ineligible,
                    cuda_stats.ple_gate_decode_q4_fused_preserved,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"activation_multiply_fused":{d},
                \\"linear_activation_slice_fused_q4_0":{d},
                \\"add_mul_scalar_fused":{d},
                \\"rms_norm_add_output_scale_fused":{d},
                \\"rms_norm_add_weighted_embedding_fused_q6_k":{d},
                \\"rms_norm_add_output_scale_fallbacks":{d},
                \\"gated_down_fused_q8":{d},
                \\"gated_down_fused_q4_0":{d},
                \\"gated_down_fused_q4_0_precompute":{d},
                \\"gated_down_fused_q4_0_tile4":{d},
                \\"gated_down_fused_q4_0_tile8":{d},
                \\"gated_down_fused_q4_0_tile16":{d},
                \\"gated_down_fused_q4":{d},
                \\"gated_down_fallbacks":{d},
                \\"qkv_fused_q8":{d},
                \\"qkv_fused_q4_0":{d},
                \\"qkv_fused_q4_0_tile4":{d},
                \\"qkv_fused_q4_0_tile8":{d},
                \\"qkv_fused_q4":{d},
                \\"qkv_fused_q4_q4_f32":{d},
                \\"qkv_fused_f32":{d},
                \\"qkv_fused_f16":{d},
                \\"qkv_fallback_unsupported":{d},
                \\"qkv_kernel_unavailable":{d},
                \\"linear_pair_fused_q8":{d},
                \\"linear_pair_fused_q4_0":{d},
                \\"linear_pair_fused_q4_0_activation":{d},
                \\"linear_pair_fused_q4_0_tile4":{d},
                \\"linear_pair_fused_q4_0_tile8":{d},
                \\"linear_pair_fused_q4":{d},
                \\"linear_pair_fallbacks":{d},
                \\
            ,
                .{
                    cuda_stats.activation_multiply_fused,
                    cuda_stats.linear_activation_slice_fused_q4_0,
                    cuda_stats.add_mul_scalar_fused,
                    cuda_stats.rms_norm_add_output_scale_fused,
                    cuda_stats.rms_norm_add_weighted_embedding_fused_q6_k,
                    cuda_stats.rms_norm_add_output_scale_fallbacks,
                    cuda_stats.gated_down_fused_q8,
                    cuda_stats.gated_down_fused_q4_0,
                    cuda_stats.gated_down_fused_q4_0_precompute,
                    cuda_stats.gated_down_fused_q4_0_tile4,
                    cuda_stats.gated_down_fused_q4_0_tile8,
                    cuda_stats.gated_down_fused_q4_0_tile16,
                    cuda_stats.gated_down_fused_q4,
                    cuda_stats.gated_down_fallbacks,
                    cuda_stats.qkv_fused_q8,
                    cuda_stats.qkv_fused_q4_0,
                    cuda_stats.qkv_fused_q4_0_tile4,
                    cuda_stats.qkv_fused_q4_0_tile8,
                    cuda_stats.qkv_fused_q4,
                    cuda_stats.qkv_fused_q4_q4_f32,
                    cuda_stats.qkv_fused_f32,
                    cuda_stats.qkv_fused_f16,
                    cuda_stats.qkv_fallback_unsupported,
                    cuda_stats.qkv_kernel_unavailable,
                    cuda_stats.linear_pair_fused_q8,
                    cuda_stats.linear_pair_fused_q4_0,
                    cuda_stats.linear_pair_fused_q4_0_activation,
                    cuda_stats.linear_pair_fused_q4_0_tile4,
                    cuda_stats.linear_pair_fused_q4_0_tile8,
                    cuda_stats.linear_pair_fused_q4,
                    cuda_stats.linear_pair_fallbacks,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"q4_0_q8_1_prefill_linear_hits":{d},
                \\"q4_0_q8_1_prefill_linear_rows2_hits":{d},
                \\"q4_0_q8_1_prefill_linear_rows4_hits":{d},
                \\"q4_0_q8_1_prefill_linear_rows8_c4_hits":{d},
                \\"q4_0_q8_1_prefill_linear_e4b_down_rows_hits":{d},
                \\"q4_0_q8_1_prefill_linear_generic_rows_hits":{d},
                \\"q4_0_q8_1_prefill_linear_tile8_rows_hits":{d},
                \\"q4_0_q8_1_prefill_qkv_hits":{d},
                \\"q4_0_q8_1_prefill_qkv_rows4_hits":{d},
                \\"q4_0_q8_1_prefill_qkv_tile8_rows_hits":{d},
                \\"q4_0_q8_1_prefill_qkv_tile8_w8_rows_hits":{d},
                \\"q4_0_q8_1_prefill_pair_hits":{d},
                \\"q4_0_q8_1_prefill_pair_rows2_hits":{d},
                \\"q4_0_q8_1_prefill_pair_rows4_hits":{d},
                \\"q4_0_q8_1_prefill_pair_rows8_c2_hits":{d},
                \\"q4_0_q8_1_prefill_pair_rows16_c1_hits":{d},
                \\"q4_0_q8_1_prefill_pair_generic_rows_hits":{d},
                \\"q4_0_q8_1_prefill_pair_tile8_rows_hits":{d},
                \\"q4_0_q8_1_prefill_gated_down_hits":{d},
                \\"q4_0_q8_1_prefill_gated_down_rows2_hits":{d},
                \\"q4_0_q8_1_prefill_gated_down_rows4_hits":{d},
                \\"q4_0_q8_1_prefill_gated_down_rows8_c4_hits":{d},
                \\"q4_0_q8_1_prefill_gated_down_e4b_down_rows_hits":{d},
                \\"q4_0_q8_1_prefill_gated_down_generic_rows_hits":{d},
                \\"q4_0_q8_1_prefill_gated_down_tile8_rows_hits":{d},
                \\
            ,
                .{
                    cuda_stats.q4_0_q8_1_prefill_linear_hits,
                    cuda_stats.q4_0_q8_1_prefill_linear_rows2_hits,
                    cuda_stats.q4_0_q8_1_prefill_linear_rows4_hits,
                    cuda_stats.q4_0_q8_1_prefill_linear_rows8_c4_hits,
                    cuda_stats.q4_0_q8_1_prefill_linear_e4b_down_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_linear_generic_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_linear_tile8_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_qkv_hits,
                    cuda_stats.q4_0_q8_1_prefill_qkv_rows4_hits,
                    cuda_stats.q4_0_q8_1_prefill_qkv_tile8_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_qkv_tile8_w8_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_pair_hits,
                    cuda_stats.q4_0_q8_1_prefill_pair_rows2_hits,
                    cuda_stats.q4_0_q8_1_prefill_pair_rows4_hits,
                    cuda_stats.q4_0_q8_1_prefill_pair_rows8_c2_hits,
                    cuda_stats.q4_0_q8_1_prefill_pair_rows16_c1_hits,
                    cuda_stats.q4_0_q8_1_prefill_pair_generic_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_pair_tile8_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_gated_down_hits,
                    cuda_stats.q4_0_q8_1_prefill_gated_down_rows2_hits,
                    cuda_stats.q4_0_q8_1_prefill_gated_down_rows4_hits,
                    cuda_stats.q4_0_q8_1_prefill_gated_down_rows8_c4_hits,
                    cuda_stats.q4_0_q8_1_prefill_gated_down_e4b_down_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_gated_down_generic_rows_hits,
                    cuda_stats.q4_0_q8_1_prefill_gated_down_tile8_rows_hits,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"lm_head_argmax_fused_q8":{d},
                \\"lm_head_argmax_fused_q4_0":{d},
                \\"lm_head_argmax_fused_q4_0_q8_1":{d},
                \\"lm_head_argmax_q4_0_q8_1_fallbacks":{d},
                \\"lm_head_argmax_fused_q4":{d},
                \\"lm_head_argmax_fused_q6":{d},
                \\"lm_head_argmax_generated_q6_k_q8_1_hits":{d},
                \\"lm_head_argmax_generated_q6_k_q8_1_fallbacks":{d},
                \\"lm_head_argmax_fallbacks":{d},
                \\"q4k_decode_fast_hits":{d},
                \\"q4k_decode_fast_fallbacks":{d},
                \\"q4_0_generated_mmv_hits":{d},
                \\"q4_0_generated_mmv_fallbacks":{d},
                \\"q4_0_generated_mm_hits":{d},
                \\"q4_0_generated_mm_fallbacks":{d},
                \\"q4_0_generated_pair_hits":{d},
                \\"q4_0_generated_pair_fallbacks":{d},
                \\"q4_0_generated_pair_q8_hits":{d},
                \\"q4_0_generated_pair_q8_fallbacks":{d},
                \\"q4_0_generated_down_q8_hits":{d},
                \\"q4_0_generated_down_q8_fallbacks":{d},
                \\"q4_0_generated_e2b_pair_q8_hits":{d},
                \\"q4_0_generated_e2b_pair_q8_fallbacks":{d},
                \\"q4_0_generated_e2b_down_q8_hits":{d},
                \\"q4_0_generated_e2b_down_q8_fallbacks":{d},
                \\"q4_0_generated_e2b_pair_only_hits":{d},
                \\"q4_0_generated_e2b_pair_only_fallbacks":{d},
                \\"q4_0_generated_e2b_exact_pair_f32_hits":{d},
                \\"q4_0_generated_e2b_exact_pair_f32_fallbacks":{d},
                \\"q4_0_generated_e2b_exact_down_f32_hits":{d},
                \\"q4_0_generated_e2b_exact_down_f32_fallbacks":{d},
                \\
            ,
                .{
                    cuda_stats.lm_head_argmax_fused_q8,
                    cuda_stats.lm_head_argmax_fused_q4_0,
                    cuda_stats.lm_head_argmax_fused_q4_0_q8_1,
                    cuda_stats.lm_head_argmax_q4_0_q8_1_fallbacks,
                    cuda_stats.lm_head_argmax_fused_q4,
                    cuda_stats.lm_head_argmax_fused_q6,
                    cuda_stats.lm_head_argmax_generated_q6_k_q8_1_hits,
                    cuda_stats.lm_head_argmax_generated_q6_k_q8_1_fallbacks,
                    cuda_stats.lm_head_argmax_fallbacks,
                    cuda_stats.q4k_decode_fast_hits,
                    cuda_stats.q4k_decode_fast_fallbacks,
                    cuda_stats.q4_0_generated_mmv_hits,
                    cuda_stats.q4_0_generated_mmv_fallbacks,
                    cuda_stats.q4_0_generated_mm_hits,
                    cuda_stats.q4_0_generated_mm_fallbacks,
                    cuda_stats.q4_0_generated_pair_hits,
                    cuda_stats.q4_0_generated_pair_fallbacks,
                    cuda_stats.q4_0_generated_pair_q8_hits,
                    cuda_stats.q4_0_generated_pair_q8_fallbacks,
                    cuda_stats.q4_0_generated_down_q8_hits,
                    cuda_stats.q4_0_generated_down_q8_fallbacks,
                    cuda_stats.q4_0_generated_e2b_pair_q8_hits,
                    cuda_stats.q4_0_generated_e2b_pair_q8_fallbacks,
                    cuda_stats.q4_0_generated_e2b_down_q8_hits,
                    cuda_stats.q4_0_generated_e2b_down_q8_fallbacks,
                    cuda_stats.q4_0_generated_e2b_pair_only_hits,
                    cuda_stats.q4_0_generated_e2b_pair_only_fallbacks,
                    cuda_stats.q4_0_generated_e2b_exact_pair_f32_hits,
                    cuda_stats.q4_0_generated_e2b_exact_pair_f32_fallbacks,
                    cuda_stats.q4_0_generated_e2b_exact_down_f32_hits,
                    cuda_stats.q4_0_generated_e2b_exact_down_f32_fallbacks,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"q4_0_ggml_q8_1_e2b_ffn_hits":{d},
                \\"q4_0_ggml_q8_1_e2b_ffn_fallbacks":{d},
                \\"q4_0_ggml_q8_1_quantize_fallbacks":{d},
                \\"q4_0_ggml_q8_1_pair_fallbacks":{d},
                \\"q4_0_ggml_q8_1_down_fallbacks":{d},
                \\
            ,
                .{
                    cuda_stats.q4_0_ggml_q8_1_e2b_ffn_hits,
                    cuda_stats.q4_0_ggml_q8_1_e2b_ffn_fallbacks,
                    cuda_stats.q4_0_ggml_q8_1_quantize_fallbacks,
                    cuda_stats.q4_0_ggml_q8_1_pair_fallbacks,
                    cuda_stats.q4_0_ggml_q8_1_down_fallbacks,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"generated_kernel_catalog_resolve_attempts":{d},
                \\"generated_kernel_catalog_resolve_misses":{d},
                \\"generated_kernel_catalog_hits":{d},
                \\"generated_kernel_catalog_fallbacks":{d},
                \\
            ,
                .{
                    cuda_stats.generated_kernel_catalog_resolve_attempts,
                    cuda_stats.generated_kernel_catalog_resolve_misses,
                    cuda_stats.generated_kernel_catalog_hits,
                    cuda_stats.generated_kernel_catalog_fallbacks,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"bf16_cublaslt_linear_calls":{d},
                \\"bf16_cublaslt_qkv_calls":{d},
                \\"bf16_cublaslt_activation_staging_calls":{d},
                \\"bf16_cublaslt_activation_mirror_hits":{d},
                \\"bf16_cublaslt_fallbacks":{d},
                \\"bf16_cublaslt_tuning_tuned_calls":{d},
                \\"bf16_cublaslt_tuning_heuristic_calls":{d},
                \\"bf16_cublaslt_tuning_api_fallbacks":{d},
                \\"bf16_scalar_linear_calls":{d},
                \\"bf16_scalar_qkv_calls":{d},
                \\"rms_norm_bf16_mirror_hits":{d},
                \\"mtp_verify_commit_device_hits":{d},
                \\"mtp_verify_commit_device_fallbacks":{d},
                \\"mtp_verify_commit_result_downloads":{d},
                \\"mtp_verify_commit_choice_downloads":{d},
                \\
            ,
                .{
                    cuda_stats.bf16_cublaslt_linear_calls,
                    cuda_stats.bf16_cublaslt_qkv_calls,
                    cuda_stats.bf16_cublaslt_activation_staging_calls,
                    cuda_stats.bf16_cublaslt_activation_mirror_hits,
                    cuda_stats.bf16_cublaslt_fallbacks,
                    cuda_stats.bf16_cublaslt_tuning_tuned_calls,
                    cuda_stats.bf16_cublaslt_tuning_heuristic_calls,
                    cuda_stats.bf16_cublaslt_tuning_api_fallbacks,
                    cuda_stats.bf16_scalar_linear_calls,
                    cuda_stats.bf16_scalar_qkv_calls,
                    cuda_stats.rms_norm_bf16_mirror_hits,
                    cuda_stats.mtp_verify_commit_device_hits,
                    cuda_stats.mtp_verify_commit_device_fallbacks,
                    cuda_stats.mtp_verify_commit_result_downloads,
                    cuda_stats.mtp_verify_commit_choice_downloads,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"decoder_runtime_linear_slot_prepares":{d},
                \\"decoder_runtime_linear_slot_prepare_misses":{d},
                \\"decoder_runtime_rms_norm_slot_prepares":{d},
                \\"decoder_runtime_rms_norm_slot_prepare_misses":{d},
                \\"decoder_runtime_linear_apply_hits":{d},
                \\"decoder_runtime_linear_apply_misses":{d},
                \\"decoder_runtime_linear_pair_apply_hits":{d},
                \\"decoder_runtime_linear_qkv_apply_hits":{d},
                \\"decoder_runtime_rms_norm_apply_hits":{d},
                \\"decoder_runtime_rms_norm_apply_misses":{d},
                \\"decoder_runtime_attention_residual_attempts":{d},
                \\"decoder_runtime_attention_residual_hits":{d},
                \\"decoder_runtime_attention_residual_misses":{d},
                \\"decoder_runtime_gated_ffn_attempts":{d},
                \\"decoder_runtime_gated_ffn_hits":{d},
                \\"decoder_runtime_gated_ffn_misses":{d},
                \\"decoder_runtime_pinned_eviction_skips":{d},
                \\"decode_profile_events":{d},
                \\"decode_profile_qkv_us":{d},
                \\"decode_profile_gqa_attention_us":{d},
                \\"decode_profile_attention_output_us":{d},
                \\"decode_profile_attention_norm_residual_us":{d},
                \\"decode_profile_ffn_gate_up_us":{d},
                \\"decode_profile_ffn_gated_down_us":{d},
                \\"decode_profile_ffn_post_norm_us":{d},
                \\"decode_profile_lm_head_argmax_us":{d},
                \\"decode_profile_graph_replay_us":{d},
                \\
            ,
                .{
                    cuda_stats.decoder_runtime_linear_slot_prepares,
                    cuda_stats.decoder_runtime_linear_slot_prepare_misses,
                    cuda_stats.decoder_runtime_rms_norm_slot_prepares,
                    cuda_stats.decoder_runtime_rms_norm_slot_prepare_misses,
                    cuda_stats.decoder_runtime_linear_apply_hits,
                    cuda_stats.decoder_runtime_linear_apply_misses,
                    cuda_stats.decoder_runtime_linear_pair_apply_hits,
                    cuda_stats.decoder_runtime_linear_qkv_apply_hits,
                    cuda_stats.decoder_runtime_rms_norm_apply_hits,
                    cuda_stats.decoder_runtime_rms_norm_apply_misses,
                    cuda_stats.decoder_runtime_attention_residual_attempts,
                    cuda_stats.decoder_runtime_attention_residual_hits,
                    cuda_stats.decoder_runtime_attention_residual_misses,
                    cuda_stats.decoder_runtime_gated_ffn_attempts,
                    cuda_stats.decoder_runtime_gated_ffn_hits,
                    cuda_stats.decoder_runtime_gated_ffn_misses,
                    cuda_stats.decoder_runtime_pinned_eviction_skips,
                    cuda_stats.decode_profile_events,
                    cuda_stats.decode_profile_qkv_us,
                    cuda_stats.decode_profile_gqa_attention_us,
                    cuda_stats.decode_profile_attention_output_us,
                    cuda_stats.decode_profile_attention_norm_residual_us,
                    cuda_stats.decode_profile_ffn_gate_up_us,
                    cuda_stats.decode_profile_ffn_gated_down_us,
                    cuda_stats.decode_profile_ffn_post_norm_us,
                    cuda_stats.decode_profile_lm_head_argmax_us,
                    cuda_stats.decode_profile_graph_replay_us,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"prefill_profile_events":{d},
                \\"prefill_profile_q4_linear_us":{d},
                \\"prefill_profile_q4_qkv_us":{d},
                \\"prefill_profile_q4_pair_us":{d},
                \\"prefill_profile_q4_gated_down_us":{d},
                \\"prefill_profile_bf16_linear_us":{d},
                \\"prefill_profile_bf16_qkv_us":{d},
                \\"prefill_profile_bf16_pair_us":{d},
                \\"prefill_profile_attention_us":{d},
                \\"prefill_profile_ple_dense_us":{d},
                \\"prefill_profile_staging_us":{d},
                \\"prefill_profile_norm_us":{d},
                \\
            ,
                .{
                    cuda_stats.prefill_profile_events,
                    cuda_stats.prefill_profile_q4_linear_us,
                    cuda_stats.prefill_profile_q4_qkv_us,
                    cuda_stats.prefill_profile_q4_pair_us,
                    cuda_stats.prefill_profile_q4_gated_down_us,
                    cuda_stats.prefill_profile_bf16_linear_us,
                    cuda_stats.prefill_profile_bf16_qkv_us,
                    cuda_stats.prefill_profile_bf16_pair_us,
                    cuda_stats.prefill_profile_attention_us,
                    cuda_stats.prefill_profile_ple_dense_us,
                    cuda_stats.prefill_profile_staging_us,
                    cuda_stats.prefill_profile_norm_us,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"launch_norm_layer":{d},
                \\"launch_norm_add_layer":{d},
                \\"launch_norm_rms":{d},
                \\"launch_norm_rms_add":{d},
                \\"launch_norm_rms_add_mul_scalar":{d},
                \\"launch_norm_rms_add_output_scale":{d},
                \\"launch_norm_rms_bare":{d},
                \\"launch_norm_head_rope":{d},
                \\"rms_norm_add_fused":{d},
                \\"rms_norm_add_output_scale_fused":{d},
                \\"rms_norm_add_output_scale_fallbacks":{d},
                \\
            ,
                .{
                    cuda_stats.launch_norm_layer,
                    cuda_stats.launch_norm_add_layer,
                    cuda_stats.launch_norm_rms,
                    cuda_stats.launch_norm_rms_add,
                    cuda_stats.launch_norm_rms_add_mul_scalar,
                    cuda_stats.launch_norm_rms_add_output_scale,
                    cuda_stats.launch_norm_rms_bare,
                    cuda_stats.launch_norm_head_rope,
                    cuda_stats.rms_norm_add_fused,
                    cuda_stats.rms_norm_add_output_scale_fused,
                    cuda_stats.rms_norm_add_output_scale_fallbacks,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"dense_stream_requests":{d},
                \\"dense_stream_hits":{d},
                \\"dense_stream_misses":{d},
                \\"dense_stream_fallbacks":{d},
                \\"dense_stream_evictions":{d},
                \\"dense_stream_read_ms":{d},
                \\"dense_stream_h2d_ms":{d},
                \\"dense_stream_read_bytes":{d},
                \\"dense_stream_uploaded_bytes":{d},
                \\"dense_stream_resident_bytes":{d},
                \\"dense_prefetch_enqueues":{d},
                \\"dense_prefetch_ready_hits":{d},
                \\"dense_prefetch_inflight_steals":{d},
                \\"dense_prefetch_sync_reads":{d},
                \\"dense_prefetch_host_read_ms":{d},
                \\"dense_prefetch_upload_ms":{d},
                \\
            ,
                .{
                    cuda_stats.dense_stream_requests,
                    cuda_stats.dense_stream_hits,
                    cuda_stats.dense_stream_misses,
                    cuda_stats.dense_stream_fallbacks,
                    cuda_stats.dense_stream_evictions,
                    cuda_stats.dense_stream_read_ns / std.time.ns_per_ms,
                    cuda_stats.dense_stream_h2d_ns / std.time.ns_per_ms,
                    cuda_stats.dense_stream_read_bytes,
                    cuda_stats.dense_stream_uploaded_bytes,
                    cuda_stats.dense_stream_resident_bytes,
                    cuda_stats.dense_prefetch_enqueues,
                    cuda_stats.dense_prefetch_ready_hits,
                    cuda_stats.dense_prefetch_inflight_steals,
                    cuda_stats.dense_prefetch_sync_reads,
                    cuda_stats.dense_prefetch_host_read_ns / std.time.ns_per_ms,
                    cuda_stats.dense_prefetch_upload_ns / std.time.ns_per_ms,
                },
            );
            try appendFmt(
                allocator,
                &cuda_out,
                \\"device_kv_attempts":{d},
                \\"device_kv_successes":{d},
                \\"device_kv_writes":{d},
                \\"device_kv_reads":{d},
                \\"device_kv_compressed_v_writes":{d},
                \\"device_kv_compressed_v_reads":{d},
                \\"device_kv_compressed_v_bytes":{d},
                \\"device_kv_paged_block_table_uploads":{d},
                \\"device_kv_paged_block_table_bytes":{d},
                \\"device_kv_paged_identity_attention_reads":{d},
                \\"device_kv_fail_batch":{d},
                \\"device_kv_fail_no_cache":{d},
                \\"device_kv_fail_no_storage":{d},
                \\"device_kv_fail_no_hook":{d},
                \\"device_kv_fail_write":{d},
                \\"device_kv_fail_read":{d},
                \\"device_kv_fail_shape":{d}
                \\}}
                \\
            ,
                .{
                    cuda_stats.device_kv_attempts,
                    cuda_stats.device_kv_successes,
                    cuda_stats.device_kv_writes,
                    cuda_stats.device_kv_reads,
                    cuda_stats.device_kv_compressed_v_writes,
                    cuda_stats.device_kv_compressed_v_reads,
                    cuda_stats.device_kv_compressed_v_bytes,
                    cuda_stats.device_kv_paged_block_table_uploads,
                    cuda_stats.device_kv_paged_block_table_bytes,
                    cuda_stats.device_kv_paged_identity_attention_reads,
                    cuda_stats.device_kv_fail_batch,
                    cuda_stats.device_kv_fail_no_cache,
                    cuda_stats.device_kv_fail_no_storage,
                    cuda_stats.device_kv_fail_no_hook,
                    cuda_stats.device_kv_fail_write,
                    cuda_stats.device_kv_fail_read,
                    cuda_stats.device_kv_fail_shape,
                },
            );
            break :blk try cuda_out.toOwnedSlice(allocator);
        }
        break :blk try allocator.dupe(u8, "null");
    } else try allocator.dupe(u8, "null");
    defer allocator.free(cuda_json);

    const cuda_generate_json = if (comptime build_options.enable_cuda) blk: {
        if (cuda_generate_stats_opt) |cuda_stats| {
            var cuda_generate_out = std.ArrayListUnmanaged(u8).empty;
            errdefer cuda_generate_out.deinit(allocator);
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\{{
                \\"kernel_launches":{d},
                \\"launches_per_token":{d:.6},
                \\"stream_syncs":{d},
                \\"syncs_per_token":{d:.6},
                \\"upload_syncs":{d},
                \\"pinned_scalar_uploads":{d},
                \\"pinned_scalar_upload_bytes":{d},
                \\"pinned_scalar_upload_fallbacks":{d},
                \\"pinned_scalar_upload_wrap_syncs":{d},
                \\"pinned_scalar_downloads":{d},
                \\"pinned_scalar_download_bytes":{d},
                \\"pinned_scalar_download_fallbacks":{d},
                \\"download_syncs":{d},
                \\"eval_syncs":{d},
                \\"device_alloc_calls":{d},
                \\"device_free_calls":{d},
                \\"temp_buffer_hits":{d},
                \\"temp_buffer_misses":{d},
                \\"temp_buffer_releases":{d},
                \\"temp_buffer_evictions":{d},
                \\"h2d_bytes":{d},
                \\"d2h_bytes":{d},
                \\"d2d_bytes":{d},
                \\"cross_backend_copies":{d},
                \\"cross_backend_copy_bytes":{d},
                \\"cross_backend_event_records":{d},
                \\"cross_backend_event_waits":{d},
                \\"cross_backend_sync_fallbacks":{d},
                \\"to_float32_calls":{d},
                \\"to_float32_bytes":{d},
                \\
            ,
                .{
                    cuda_stats.kernel_launches,
                    perToken(cuda_stats.kernel_launches, result.tokens_used),
                    cuda_stats.stream_syncs,
                    perToken(cuda_stats.stream_syncs, result.tokens_used),
                    cuda_stats.upload_syncs,
                    cuda_stats.pinned_scalar_uploads,
                    cuda_stats.pinned_scalar_upload_bytes,
                    cuda_stats.pinned_scalar_upload_fallbacks,
                    cuda_stats.pinned_scalar_upload_wrap_syncs,
                    cuda_stats.pinned_scalar_downloads,
                    cuda_stats.pinned_scalar_download_bytes,
                    cuda_stats.pinned_scalar_download_fallbacks,
                    cuda_stats.download_syncs,
                    cuda_stats.eval_syncs,
                    cuda_stats.device_alloc_calls,
                    cuda_stats.device_free_calls,
                    cuda_stats.temp_buffer_hits,
                    cuda_stats.temp_buffer_misses,
                    cuda_stats.temp_buffer_releases,
                    cuda_stats.temp_buffer_evictions,
                    cuda_stats.h2d_bytes,
                    cuda_stats.d2h_bytes,
                    cuda_stats.d2d_bytes,
                    cuda_stats.cross_backend_copies,
                    cuda_stats.cross_backend_copy_bytes,
                    cuda_stats.cross_backend_event_records,
                    cuda_stats.cross_backend_event_waits,
                    cuda_stats.cross_backend_sync_fallbacks,
                    cuda_stats.to_float32_calls,
                    cuda_stats.to_float32_bytes,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"a4b_route_calls":{d},
                \\"a4b_decode_calls":{d},
                \\"a4b_prefill_calls":{d},
                \\"a4b_prefill_plane_calls":{d},
                \\"a4b_router_f32_prefill_calls":{d},
                \\"a4b_compact_down_hits":{d},
                \\"a4b_compact_down_fallbacks":{d},
                \\"a4b_exact_lm_head_hits":{d},
                \\"a4b_exact_lm_head_fallbacks":{d},
                \\
            ,
                .{
                    cuda_stats.a4b_route_calls,
                    cuda_stats.a4b_decode_calls,
                    cuda_stats.a4b_prefill_calls,
                    cuda_stats.a4b_prefill_plane_calls,
                    cuda_stats.a4b_router_f32_prefill_calls,
                    cuda_stats.a4b_compact_down_hits,
                    cuda_stats.a4b_compact_down_fallbacks,
                    cuda_stats.a4b_exact_lm_head_hits,
                    cuda_stats.a4b_exact_lm_head_fallbacks,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"batched_decode_passes":{d},
                \\"argmax_choice_downloads":{d},
                \\"device_kv_attempts":{d},
                \\"device_kv_successes":{d},
                \\"device_kv_reads":{d},
                \\"device_kv_writes":{d},
                \\"device_kv_paged_block_table_uploads":{d},
                \\"device_kv_paged_block_table_bytes":{d},
                \\"device_kv_paged_identity_attention_reads":{d},
                \\"device_kv_fail_batch":{d},
                \\"device_kv_fail_no_cache":{d},
                \\"device_kv_fail_no_storage":{d},
                \\"device_kv_fail_no_hook":{d},
                \\"device_kv_fail_write":{d},
                \\"device_kv_fail_read":{d},
                \\"device_kv_fail_shape":{d},
                \\
            ,
                .{
                    cuda_stats.batched_decode_passes,
                    cuda_stats.argmax_choice_downloads,
                    cuda_stats.device_kv_attempts,
                    cuda_stats.device_kv_successes,
                    cuda_stats.device_kv_reads,
                    cuda_stats.device_kv_writes,
                    cuda_stats.device_kv_paged_block_table_uploads,
                    cuda_stats.device_kv_paged_block_table_bytes,
                    cuda_stats.device_kv_paged_identity_attention_reads,
                    cuda_stats.device_kv_fail_batch,
                    cuda_stats.device_kv_fail_no_cache,
                    cuda_stats.device_kv_fail_no_storage,
                    cuda_stats.device_kv_fail_no_hook,
                    cuda_stats.device_kv_fail_write,
                    cuda_stats.device_kv_fail_read,
                    cuda_stats.device_kv_fail_shape,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"graph_capture_begins":{d},
                \\"graph_capture_replays":{d},
                \\"graph_capture_discards":{d},
                \\"graph_capture_instantiates":{d},
                \\"graph_capture_update_successes":{d},
                \\"graph_capture_update_failures":{d},
                \\"graph_capture_update_unavailable":{d},
                \\"graph_capture_scalar_updates":{d},
                \\"graph_capture_persistent_replays":{d},
                \\"graph_capture_capacity_skips":{d},
                \\"graph_capture_route_downgrades":{d},
                \\"temp_arena_plan_observations":{d},
                \\"temp_arena_plan_activations":{d},
                \\"temp_arena_plan_invalidations":{d},
                \\"temp_arena_plan_slots":{d},
                \\"launch_linear":{d},
                \\"launch_linear_qkv":{d},
                \\
            ,
                .{
                    cuda_stats.cuda_graph_capture_begins,
                    cuda_stats.cuda_graph_capture_replays,
                    cuda_stats.cuda_graph_capture_discards,
                    cuda_stats.cuda_graph_capture_instantiates,
                    cuda_stats.cuda_graph_capture_update_successes,
                    cuda_stats.cuda_graph_capture_update_failures,
                    cuda_stats.cuda_graph_capture_update_unavailable,
                    cuda_stats.cuda_graph_capture_scalar_updates,
                    cuda_stats.cuda_graph_capture_persistent_replays,
                    cuda_stats.cuda_graph_capture_capacity_skips,
                    cuda_stats.capture_route_downgrades,
                    cuda_stats.cuda_temp_arena_plan_observations,
                    cuda_stats.cuda_temp_arena_plan_activations,
                    cuda_stats.cuda_temp_arena_plan_invalidations,
                    cuda_stats.cuda_temp_arena_plan_slots,
                    cuda_stats.launch_linear,
                    cuda_stats.launch_linear_qkv,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"decoder_runtime_linear_slot_prepares":{d},
                \\"decoder_runtime_linear_slot_prepare_misses":{d},
                \\"decoder_runtime_rms_norm_slot_prepares":{d},
                \\"decoder_runtime_rms_norm_slot_prepare_misses":{d},
                \\"decoder_runtime_linear_apply_hits":{d},
                \\"decoder_runtime_linear_apply_misses":{d},
                \\"decoder_runtime_linear_pair_apply_hits":{d},
                \\"decoder_runtime_linear_qkv_apply_hits":{d},
                \\"decoder_runtime_rms_norm_apply_hits":{d},
                \\"decoder_runtime_rms_norm_apply_misses":{d},
                \\"decoder_runtime_attention_residual_attempts":{d},
                \\"decoder_runtime_attention_residual_hits":{d},
                \\"decoder_runtime_attention_residual_misses":{d},
                \\"decoder_runtime_gated_ffn_attempts":{d},
                \\"decoder_runtime_gated_ffn_hits":{d},
                \\"decoder_runtime_gated_ffn_misses":{d},
                \\"decoder_runtime_pinned_eviction_skips":{d},
                \\"decode_profile_events":{d},
                \\"decode_profile_qkv_us":{d},
                \\"decode_profile_gqa_attention_us":{d},
                \\"decode_profile_attention_output_us":{d},
                \\"decode_profile_attention_norm_residual_us":{d},
                \\"decode_profile_ffn_gate_up_us":{d},
                \\"decode_profile_ffn_gated_down_us":{d},
                \\"decode_profile_ffn_post_norm_us":{d},
                \\"decode_profile_lm_head_argmax_us":{d},
                \\"decode_profile_graph_replay_us":{d},
                \\
            ,
                .{
                    cuda_stats.decoder_runtime_linear_slot_prepares,
                    cuda_stats.decoder_runtime_linear_slot_prepare_misses,
                    cuda_stats.decoder_runtime_rms_norm_slot_prepares,
                    cuda_stats.decoder_runtime_rms_norm_slot_prepare_misses,
                    cuda_stats.decoder_runtime_linear_apply_hits,
                    cuda_stats.decoder_runtime_linear_apply_misses,
                    cuda_stats.decoder_runtime_linear_pair_apply_hits,
                    cuda_stats.decoder_runtime_linear_qkv_apply_hits,
                    cuda_stats.decoder_runtime_rms_norm_apply_hits,
                    cuda_stats.decoder_runtime_rms_norm_apply_misses,
                    cuda_stats.decoder_runtime_attention_residual_attempts,
                    cuda_stats.decoder_runtime_attention_residual_hits,
                    cuda_stats.decoder_runtime_attention_residual_misses,
                    cuda_stats.decoder_runtime_gated_ffn_attempts,
                    cuda_stats.decoder_runtime_gated_ffn_hits,
                    cuda_stats.decoder_runtime_gated_ffn_misses,
                    cuda_stats.decoder_runtime_pinned_eviction_skips,
                    cuda_stats.decode_profile_events,
                    cuda_stats.decode_profile_qkv_us,
                    cuda_stats.decode_profile_gqa_attention_us,
                    cuda_stats.decode_profile_attention_output_us,
                    cuda_stats.decode_profile_attention_norm_residual_us,
                    cuda_stats.decode_profile_ffn_gate_up_us,
                    cuda_stats.decode_profile_ffn_gated_down_us,
                    cuda_stats.decode_profile_ffn_post_norm_us,
                    cuda_stats.decode_profile_lm_head_argmax_us,
                    cuda_stats.decode_profile_graph_replay_us,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"prefill_profile_events":{d},
                \\"prefill_profile_q4_linear_us":{d},
                \\"prefill_profile_q4_qkv_us":{d},
                \\"prefill_profile_q4_pair_us":{d},
                \\"prefill_profile_q4_gated_down_us":{d},
                \\"prefill_profile_bf16_linear_us":{d},
                \\"prefill_profile_bf16_qkv_us":{d},
                \\"prefill_profile_bf16_pair_us":{d},
                \\"prefill_profile_attention_us":{d},
                \\"prefill_profile_ple_dense_us":{d},
                \\"prefill_profile_staging_us":{d},
                \\"prefill_profile_norm_us":{d},
                \\
            ,
                .{
                    cuda_stats.prefill_profile_events,
                    cuda_stats.prefill_profile_q4_linear_us,
                    cuda_stats.prefill_profile_q4_qkv_us,
                    cuda_stats.prefill_profile_q4_pair_us,
                    cuda_stats.prefill_profile_q4_gated_down_us,
                    cuda_stats.prefill_profile_bf16_linear_us,
                    cuda_stats.prefill_profile_bf16_qkv_us,
                    cuda_stats.prefill_profile_bf16_pair_us,
                    cuda_stats.prefill_profile_attention_us,
                    cuda_stats.prefill_profile_ple_dense_us,
                    cuda_stats.prefill_profile_staging_us,
                    cuda_stats.prefill_profile_norm_us,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"launch_norm":{d},
                \\"launch_norm_layer":{d},
                \\"launch_norm_add_layer":{d},
                \\"launch_norm_rms":{d},
                \\"launch_norm_rms_add":{d},
                \\"launch_norm_rms_add_mul_scalar":{d},
                \\"launch_norm_rms_add_output_scale":{d},
                \\"launch_norm_rms_bare":{d},
                \\"launch_norm_head_rope":{d},
                \\"launch_attention":{d},
                \\"launch_attention_gqa_decode":{d},
                \\"launch_attention_gqa_decode_generated":{d},
                \\"launch_attention_gqa_decode_score_prework":{d},
                \\"launch_attention_gqa_decode_score_prework_serial":{d},
                \\"launch_attention_gqa_decode_score_prework_serial_hd256":{d},
                \\"launch_attention_gqa_decode_score_prework_serial_hd512":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_hd256":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_hd512":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_fallbacks":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_forbidden_routes":{d},
                \\"launch_attention_gqa_decode_score_prework_tiled64_symbol_fallbacks":{d},
                \\"launch_attention_gqa_decode_fast":{d},
                \\"launch_attention_gqa_decode_fast_fallbacks":{d},
                \\"launch_attention_gqa_prefill_fast":{d},
                \\"launch_attention_gqa_prefill_tiled":{d},
                \\"launch_attention_gqa_prefill_mma":{d},
                \\"launch_attention_gqa_prefill_mma_m32":{d},
                \\"launch_attention_gqa_scalar":{d},
                \\"launch_elementwise":{d},
                \\"launch_scalar":{d},
                \\"launch_argmax":{d},
                \\
            ,
                .{
                    cuda_stats.launch_norm,
                    cuda_stats.launch_norm_layer,
                    cuda_stats.launch_norm_add_layer,
                    cuda_stats.launch_norm_rms,
                    cuda_stats.launch_norm_rms_add,
                    cuda_stats.launch_norm_rms_add_mul_scalar,
                    cuda_stats.launch_norm_rms_add_output_scale,
                    cuda_stats.launch_norm_rms_bare,
                    cuda_stats.launch_norm_head_rope,
                    cuda_stats.launch_attention,
                    cuda_stats.launch_attention_gqa_decode,
                    cuda_stats.launch_attention_gqa_decode_generated,
                    cuda_stats.launch_attention_gqa_decode_score_prework,
                    cuda_stats.launch_attention_gqa_decode_score_prework_serial,
                    cuda_stats.launch_attention_gqa_decode_score_prework_serial_hd256,
                    cuda_stats.launch_attention_gqa_decode_score_prework_serial_hd512,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_hd256,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_hd512,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_forbidden_routes,
                    cuda_stats.launch_attention_gqa_decode_score_prework_tiled64_symbol_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_fast,
                    cuda_stats.launch_attention_gqa_decode_fast_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_fast,
                    cuda_stats.launch_attention_gqa_prefill_tiled,
                    cuda_stats.launch_attention_gqa_prefill_mma,
                    cuda_stats.launch_attention_gqa_prefill_mma_m32,
                    cuda_stats.launch_attention_gqa_scalar,
                    cuda_stats.launch_elementwise,
                    cuda_stats.launch_scalar,
                    cuda_stats.launch_argmax,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"launch_qwen3vl_mrope":{d},
                \\"launch_qwen3vl_vision_rope":{d},
                \\"launch_qwen3vl_vision_attention":{d},
                \\
            ,
                .{
                    cuda_stats.launch_qwen3vl_mrope,
                    cuda_stats.launch_qwen3vl_vision_rope,
                    cuda_stats.launch_qwen3vl_vision_attention,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"launch_attention_gqa_decode_wide":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_hd256":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_hd512":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_fallbacks":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_ineligible_fallbacks":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_symbol_fallbacks":{d},
                \\"launch_attention_gqa_decode_splitk_online_sm89_forbidden_routes":{d},
                \\
            ,
                .{
                    cuda_stats.launch_attention_gqa_decode_wide,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_hd256,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_hd512,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_ineligible_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_symbol_fallbacks,
                    cuda_stats.launch_attention_gqa_decode_splitk_online_sm89_forbidden_routes,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"launch_attention_gqa_prefill_tiled_f16_exact":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_exact_hd256":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_exact_hd512":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_warp":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_warp_hd256":{d},
                \\"launch_attention_gqa_prefill_tiled_f16_warp_hd512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallbacks":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512":{d},
                \\"launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3":{d},
                \\
            ,
                .{
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd256,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_exact_hd512,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd256,
                    cuda_stats.launch_attention_gqa_prefill_tiled_f16_warp_hd512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd256_q3,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_hd512_q3,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_ineligible_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_symbol_fallbacks,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd256_q3,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q512,
                    cuda_stats.launch_attention_gqa_prefill_flash_f16_sm89_fallback_hd512_q3,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"lm_head_argmax_fused_q8":{d},
                \\"lm_head_argmax_fused_q4_0":{d},
                \\"lm_head_argmax_fused_q4_0_q8_1":{d},
                \\"lm_head_argmax_q4_0_q8_1_fallbacks":{d},
                \\"lm_head_argmax_fused_q4":{d},
                \\"lm_head_argmax_fused_q6":{d},
                \\"lm_head_argmax_generated_q6_k_q8_1_hits":{d},
                \\"lm_head_argmax_generated_q6_k_q8_1_fallbacks":{d},
                \\"lm_head_argmax_fallbacks":{d},
                \\"mtp_verify_commit_device_hits":{d},
                \\"mtp_verify_commit_device_fallbacks":{d},
                \\"mtp_verify_commit_result_downloads":{d},
                \\"mtp_verify_commit_choice_downloads":{d},
                \\
            ,
                .{
                    cuda_stats.lm_head_argmax_fused_q8,
                    cuda_stats.lm_head_argmax_fused_q4_0,
                    cuda_stats.lm_head_argmax_fused_q4_0_q8_1,
                    cuda_stats.lm_head_argmax_q4_0_q8_1_fallbacks,
                    cuda_stats.lm_head_argmax_fused_q4,
                    cuda_stats.lm_head_argmax_fused_q6,
                    cuda_stats.lm_head_argmax_generated_q6_k_q8_1_hits,
                    cuda_stats.lm_head_argmax_generated_q6_k_q8_1_fallbacks,
                    cuda_stats.lm_head_argmax_fallbacks,
                    cuda_stats.mtp_verify_commit_device_hits,
                    cuda_stats.mtp_verify_commit_device_fallbacks,
                    cuda_stats.mtp_verify_commit_result_downloads,
                    cuda_stats.mtp_verify_commit_choice_downloads,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"ple_gate_prefill_bf16_mirror_first_hits":{d},
                \\"ple_gate_prefill_bf16_mirror_first_ineligible":{d},
                \\"ple_gate_decode_q4_fused_preserved":{d},
                \\
            ,
                .{
                    cuda_stats.ple_gate_prefill_bf16_mirror_first_hits,
                    cuda_stats.ple_gate_prefill_bf16_mirror_first_ineligible,
                    cuda_stats.ple_gate_decode_q4_fused_preserved,
                },
            );
            try appendFmt(
                allocator,
                &cuda_generate_out,
                \\"activation_multiply_fused":{d},
                \\"linear_activation_slice_fused_q4_0":{d},
                \\"add_mul_scalar_fused":{d},
                \\"rms_norm_add_fused":{d},
                \\"rms_norm_add_output_scale_fused":{d},
                \\"rms_norm_add_weighted_embedding_fused_q6_k":{d},
                \\"rms_norm_add_output_scale_fallbacks":{d},
                \\"gated_down_fused_q8":{d},
                \\"gated_down_fused_q4_0":{d},
                \\"gated_down_fused_q4_0_precompute":{d},
                \\"gated_down_fused_q4_0_tile4":{d},
                \\"gated_down_fused_q4_0_tile8":{d},
                \\"gated_down_fused_q4_0_tile16":{d},
                \\"gated_down_fused_q4":{d},
                \\"gated_down_fallbacks":{d},
                \\"deferred_free_queued":{d},
                \\"deferred_free_drains":{d},
                \\"deferred_free_forced_drains":{d},
                \\"deferred_free_reclaimed_bytes":{d}
                \\}}
            ,
                .{
                    cuda_stats.activation_multiply_fused,
                    cuda_stats.linear_activation_slice_fused_q4_0,
                    cuda_stats.add_mul_scalar_fused,
                    cuda_stats.rms_norm_add_fused,
                    cuda_stats.rms_norm_add_output_scale_fused,
                    cuda_stats.rms_norm_add_weighted_embedding_fused_q6_k,
                    cuda_stats.rms_norm_add_output_scale_fallbacks,
                    cuda_stats.gated_down_fused_q8,
                    cuda_stats.gated_down_fused_q4_0,
                    cuda_stats.gated_down_fused_q4_0_precompute,
                    cuda_stats.gated_down_fused_q4_0_tile4,
                    cuda_stats.gated_down_fused_q4_0_tile8,
                    cuda_stats.gated_down_fused_q4_0_tile16,
                    cuda_stats.gated_down_fused_q4,
                    cuda_stats.gated_down_fallbacks,
                    cuda_stats.deferred_free_queued,
                    cuda_stats.deferred_free_drains,
                    cuda_stats.deferred_free_forced_drains,
                    cuda_stats.deferred_free_reclaimed_bytes,
                },
            );
            break :blk try cuda_generate_out.toOwnedSlice(allocator);
        }
        break :blk try allocator.dupe(u8, "null");
    } else try allocator.dupe(u8, "null");
    defer allocator.free(cuda_generate_json);

    const draft_cuda_json = if (comptime build_options.enable_cuda)
        try cudaStatsCompactJson(allocator, draft_cuda_stats_opt, result.tokens_used)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(draft_cuda_json);

    const draft_cuda_generate_json = if (comptime build_options.enable_cuda)
        try cudaStatsCompactJson(allocator, draft_cuda_generate_stats_opt, result.tokens_used)
    else
        try allocator.dupe(u8, "null");
    defer allocator.free(draft_cuda_generate_json);

    const runtime_json = try std.fmt.allocPrint(
        allocator,
        \\{{
        \\"decode_greedy_calls":{d},
        \\"decode_greedy_device_token_handoff_attempts":{d},
        \\"decode_greedy_device_token_handoff_hits":{d},
        \\"decode_greedy_device_token_handoff_fallbacks":{d},
        \\"decode_greedy_device_token_seeds":{d}
        \\}}
    ,
        .{
            runtime_stats.decode_greedy_calls,
            runtime_stats.decode_greedy_device_token_handoff_attempts,
            runtime_stats.decode_greedy_device_token_handoff_hits,
            runtime_stats.decode_greedy_device_token_handoff_fallbacks,
            runtime_stats.decode_greedy_device_token_seeds,
        },
    );
    defer allocator.free(runtime_json);

    const generation_decoder_runtime_json = try std.fmt.allocPrint(
        allocator,
        \\{{
        \\"forward_attempts":{d},
        \\"backend_not_device_decode":{d},
        \\"graph_blocked":{d},
        \\"kv_missing":{d},
        \\"non_greedy":{d},
        \\"grammar_blocked":{d},
        \\"device_token_handoff_attempts":{d},
        \\"device_token_handoff_hits":{d},
        \\"device_token_handoff_fallbacks":{d},
        \\"device_token_handoff_seeds":{d}
        \\}}
    ,
        .{
            decoder_debug_stats.forward_attempts,
            decoder_debug_stats.backend_not_device_decode,
            decoder_debug_stats.graph_blocked,
            decoder_debug_stats.kv_missing,
            decoder_debug_stats.non_greedy,
            decoder_debug_stats.grammar_blocked,
            decoder_debug_stats.device_token_handoff_attempts,
            decoder_debug_stats.device_token_handoff_hits,
            decoder_debug_stats.device_token_handoff_fallbacks,
            decoder_debug_stats.device_token_handoff_seeds,
        },
    );
    defer allocator.free(generation_decoder_runtime_json);

    const token_ids_json = try tokenIdsJson(allocator, result.token_ids);
    defer allocator.free(token_ids_json);

    const json = try std.fmt.allocPrint(
        allocator,
        \\{{
        \\"model_dir":{f},
        \\"backend":{f},
        \\"tokens":{d},
        \\"token_ids":{s},
        \\"finish_reason":{f},
        \\"decode_tok_per_s":{d:.6},
        \\"timing_ms":{{
        \\"load_model":{d},
        \\"prompt_prep":{d},
        \\"scheduler":{d},
        \\"backend_setup":{d},
        \\"decode_setup":{d},
        \\"generate":{d},
        \\"total":{d},
        \\"prompt_format_inner":{d},
        \\"tokenize_inner":{d},
        \\"multimodal_prepare_inner":{d},
        \\"runtime_prepare_inner":{d},
        \\"prefill_inner":{d},
        \\"decode_inner":{d},
        \\"text_decode_inner":{d},
        \\"first_delta_inner":{f},
        \\"total_inner":{d}
        \\}},
        \\"runtime":{s},
        \\"generation_decoder_runtime":{s},
        \\"speculative":{s},
        \\"metal":{s},
        \\"cuda":{s},
        \\"cuda_generate":{s},
        \\"draft_cuda":{s},
        \\"draft_cuda_generate":{s}
        \\}}
        \\
    ,
        .{
            std.json.fmt(model_dir, .{}),
            std.json.fmt(backend_name, .{}),
            result.tokens_used,
            token_ids_json,
            std.json.fmt(result.finish_reason, .{}),
            tokensPerSecond(result.tokens_used, decode_ms),
            load_model_ms,
            prompt_prep_ms,
            scheduler_ms,
            backend_setup_ms,
            decode_setup_ms,
            generate_ms,
            total_ms,
            inner_timing.prompt_format,
            inner_timing.tokenize,
            inner_timing.multimodal_prepare,
            inner_timing.runtime_prepare,
            inner_timing.prefill,
            inner_timing.decode,
            inner_timing.text_decode,
            std.json.fmt(inner_timing.first_delta, .{}),
            inner_timing.total,
            runtime_json,
            generation_decoder_runtime_json,
            speculative_json,
            metal_json,
            cuda_json,
            cuda_generate_json,
            draft_cuda_json,
            draft_cuda_generate_json,
        },
    );
    defer allocator.free(json);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = json });
}

fn printGpuHostedTimingDetails(cb_opt: ?*const ops.ComputeBackend) void {
    if (!build_options.enable_metal) {
        return;
    }
    const backend_stats = if (cb_opt) |cb| cb.debugTimingSnapshot() else debug_timing.fallbackGpuTimingSnapshot();
    const backend_kind: ops.BackendKind = if (cb_opt) |cb| cb.kind() else .metal;
    const decoder_runtime_runtime_ready = if (cb_opt) |cb| cb.decoderRuntimeReady() else false;
    const decoder_runtime_embeddings_prepared = if (cb_opt) |cb| cb.decoderRuntimeAbsoluteEmbeddingsPrepared() else false;
    debug_timing.printBackendTimingDetails(
        backend_kind,
        backend_stats,
        decoder_runtime_runtime_ready,
        decoder_runtime_embeddings_prepared,
    );
}

fn printMetalQuantDispatchSummary(metal_snapshot: ops.BackendDebugTimingSnapshot, plan_stats: graph_mod.executor_stats.ExecutionStats) void {
    const top_fallback = graph_mod.executor_stats.quantKernelTopFallbackReason(plan_stats);
    const fast_path_misses = graph_mod.executor_stats.quantKernelFastPathMisses(plan_stats);
    print(
        "metal_a4b_moe: linear_attempts={d} linear_successes={d} linear_fallbacks={d} pair_attempts={d} pair_successes={d} pair_fallbacks={d} scatter_attempts={d} scatter_successes={d} scatter_fallbacks={d} slot_arena_attempts={d} slot_arena_successes={d} slot_arena_failures={d} mapped_layer0_attempts={d} mapped_layer0_successes={d} mapped_layer0_failures={d} selected_prefetch_attempts={d} selected_prefetch_successes={d} selected_prefetch_failures={d} selected_prefetch_logical_bytes={d} prewarm_attempts={d} prewarm_successes={d} prewarm_failures={d} prewarm_logical_bytes={d} prewarm_page_touches={d} prewarm_ms={d} checkpoint_attempts={d} checkpoint_all_hit_tokens={d} checkpoint_miss_tokens={d} checkpoint_replays={d} slot_uploads={d} slot_upload_bytes={d}\n",
        .{
            metal_snapshot.provider.a4b_packed_q4_0_linear_attempts,
            metal_snapshot.provider.a4b_packed_q4_0_linear_successes,
            metal_snapshot.provider.a4b_packed_q4_0_linear_fallbacks,
            metal_snapshot.provider.a4b_packed_q4_0_pair_attempts,
            metal_snapshot.provider.a4b_packed_q4_0_pair_successes,
            metal_snapshot.provider.a4b_packed_q4_0_pair_fallbacks,
            metal_snapshot.provider.a4b_moe_scatter_attempts,
            metal_snapshot.provider.a4b_moe_scatter_successes,
            metal_snapshot.provider.a4b_moe_scatter_fallbacks,
            metal_snapshot.provider.a4b_moe_slot_arena_attempts,
            metal_snapshot.provider.a4b_moe_slot_arena_successes,
            metal_snapshot.provider.a4b_moe_slot_arena_failures,
            metal_snapshot.provider.a4b_moe_mapped_layer0_attempts,
            metal_snapshot.provider.a4b_moe_mapped_layer0_successes,
            metal_snapshot.provider.a4b_moe_mapped_layer0_failures,
            metal_snapshot.provider.a4b_moe_mapped_layer0_selected_prefetch_attempts,
            metal_snapshot.provider.a4b_moe_mapped_layer0_selected_prefetch_successes,
            metal_snapshot.provider.a4b_moe_mapped_layer0_selected_prefetch_failures,
            metal_snapshot.provider.a4b_moe_mapped_layer0_selected_prefetch_logical_bytes,
            metal_snapshot.provider.a4b_moe_mapped_layer0_prewarm_attempts,
            metal_snapshot.provider.a4b_moe_mapped_layer0_prewarm_successes,
            metal_snapshot.provider.a4b_moe_mapped_layer0_prewarm_failures,
            metal_snapshot.provider.a4b_moe_mapped_layer0_prewarm_logical_bytes,
            metal_snapshot.provider.a4b_moe_mapped_layer0_prewarm_page_touches,
            @divTrunc(metal_snapshot.provider.a4b_moe_mapped_layer0_prewarm_nanos, std.time.ns_per_ms),
            metal_snapshot.provider.a4b_moe_checkpoint_attempts,
            metal_snapshot.provider.a4b_moe_checkpoint_all_hit_tokens,
            metal_snapshot.provider.a4b_moe_checkpoint_miss_tokens,
            metal_snapshot.provider.a4b_moe_checkpoint_replays,
            metal_snapshot.provider.a4b_moe_slot_uploads,
            metal_snapshot.provider.a4b_moe_slot_upload_bytes,
        },
    );
    print(
        "metal_a4b_resident_mapped: attempts={d} successes={d} failures={d} fused_attempts={d} fused_successes={d} fused_failures={d} split_attempts={d} split_successes={d} split_failures={d}\n",
        .{
            metal_snapshot.provider.a4b_moe_resident_mapped_attempts,
            metal_snapshot.provider.a4b_moe_resident_mapped_successes,
            metal_snapshot.provider.a4b_moe_resident_mapped_failures,
            metal_snapshot.provider.a4b_moe_resident_fused_gate_up_attempts,
            metal_snapshot.provider.a4b_moe_resident_fused_gate_up_successes,
            metal_snapshot.provider.a4b_moe_resident_fused_gate_up_failures,
            metal_snapshot.provider.a4b_moe_resident_split_gate_up_attempts,
            metal_snapshot.provider.a4b_moe_resident_split_gate_up_successes,
            metal_snapshot.provider.a4b_moe_resident_split_gate_up_failures,
        },
    );
    print(
        "metal_a4b_resident_runtime: split_gate_up_dispatches={d} fused_gate_up_dispatches={d} down_dispatches={d} reduce_dispatches={d} broadcast_dispatches={d} model_prepare_attempts={d} model_prepare_successes={d} model_prepare_failures={d} model_logical_bytes={d} model_allocated_bytes={d} residency_allocations={d} residency_allocated_bytes={d} residency_commits={d} residency_requests={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_mapped_moe_split_gate_up_dispatches,
            metal_snapshot.provider.metal_runtime_mapped_moe_fused_gate_up_dispatches,
            metal_snapshot.provider.metal_runtime_mapped_moe_down_dispatches,
            metal_snapshot.provider.metal_runtime_mapped_moe_reduce_dispatches,
            metal_snapshot.provider.metal_runtime_mapped_moe_broadcast_dispatches,
            metal_snapshot.provider.metal_runtime_mapped_model_prepare_attempts,
            metal_snapshot.provider.metal_runtime_mapped_model_prepare_successes,
            metal_snapshot.provider.metal_runtime_mapped_model_prepare_failures,
            metal_snapshot.provider.metal_runtime_mapped_model_logical_bytes,
            metal_snapshot.provider.metal_runtime_mapped_model_allocated_bytes,
            metal_snapshot.provider.metal_runtime_mapped_moe_residency_allocation_count,
            metal_snapshot.provider.metal_runtime_mapped_moe_residency_allocated_bytes,
            metal_snapshot.provider.metal_runtime_mapped_moe_residency_commit_count,
            metal_snapshot.provider.metal_runtime_mapped_moe_residency_request_count,
        },
    );
    for (ops.a4b_projected_slot_capacities, 0..) |capacity, projection| {
        print(
            "metal_a4b_moe_projected_arena: enabled={d} slots={d} layer_attempts={d} route_hits={d} route_misses={d} all_hit_layers={d} token_attempts={d} all_hit_tokens={d}\n",
            .{
                metal_snapshot.provider.a4b_moe_projected_enabled,
                capacity,
                metal_snapshot.provider.a4b_moe_projected_layer_attempts[projection],
                metal_snapshot.provider.a4b_moe_projected_route_hits[projection],
                metal_snapshot.provider.a4b_moe_projected_route_misses[projection],
                metal_snapshot.provider.a4b_moe_projected_all_hit_layers[projection],
                metal_snapshot.provider.a4b_moe_projected_token_attempts[projection],
                metal_snapshot.provider.a4b_moe_projected_all_hit_tokens[projection],
            },
        );
    }
    print(
        "metal_quant_kernel_plan: planned={d} handwritten_production={d} generated_production={d} unsupported_routes={d} fast_path_misses={d} generated_candidates={d} generated_artifact_missing={d} generated_runtime_not_wired={d} unsupported={d} unsupported_format={d} unsupported_shape={d} unsupported_epilogue={d} unsupported_backend={d} tensor_core_repack_required={d} top_fallback_reason={s} top_fallback_count={d}\n",
        .{
            plan_stats.quant_kernel_planned_ops,
            plan_stats.quant_kernel_handwritten_production,
            plan_stats.quant_kernel_generated_production,
            plan_stats.quant_kernel_unsupported_routes,
            fast_path_misses,
            plan_stats.quant_kernel_generated_candidates,
            plan_stats.quant_kernel_fallback_generated_artifact_missing,
            plan_stats.quant_kernel_fallback_generated_runtime_not_wired,
            plan_stats.quant_kernel_fallback_unsupported,
            plan_stats.quant_kernel_fallback_unsupported_format,
            plan_stats.quant_kernel_fallback_unsupported_shape,
            plan_stats.quant_kernel_fallback_unsupported_epilogue,
            plan_stats.quant_kernel_fallback_unsupported_backend,
            plan_stats.quant_kernel_fallback_tensor_core_repack_required,
            top_fallback.name,
            top_fallback.count,
        },
    );
    print(
        "metal_jit_exact_dispatch: q4_0={d} q4_k={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_jit_exact_q4_0_hits,
            metal_snapshot.provider.metal_runtime_jit_exact_q4_k_hits,
        },
    );
    print(
        "metal_q8_0_dispatch: scalar={d} mmv={d} small_batch={d} mm={d} rows_1={d} rows_2_8={d} rows_9_64={d} rows_65_plus={d} pair_act_mm_out_f16={d} linear_mm_in_f16={d} pair_act_rms_mmv_out_f16={d} linear_mmv_in_f16={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_q8_0_linear_dispatch_scalar,
            metal_snapshot.provider.metal_runtime_q8_0_linear_dispatch_mmv,
            metal_snapshot.provider.metal_runtime_q8_0_linear_dispatch_small_batch,
            metal_snapshot.provider.metal_runtime_q8_0_linear_dispatch_mm,
            metal_snapshot.provider.metal_runtime_q8_0_linear_rows_1,
            metal_snapshot.provider.metal_runtime_q8_0_linear_rows_2_8,
            metal_snapshot.provider.metal_runtime_q8_0_linear_rows_9_64,
            metal_snapshot.provider.metal_runtime_q8_0_linear_rows_65_plus,
            metal_snapshot.provider.metal_runtime_q8_0_pair_activation_mm_f16_output,
            metal_snapshot.provider.metal_runtime_q8_0_linear_mm_f16_input,
            metal_snapshot.provider.metal_runtime_q8_0_pair_activation_rms_scale_mmv_f16_output,
            metal_snapshot.provider.metal_runtime_q8_0_linear_mmv_f16_input,
        },
    );
    print(
        "metal_attention_dispatch: paged_1x={d} decode_gqa_split={d} generated_decode_1x={d} shared_decode={d} generated_flash_prefill={d} generated_flash_prefill_hd512={d} prefill_direct_kv={d} prefill_paged_kv={d} generated_rms_norm={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_paged_attention_1x_calls,
            metal_snapshot.provider.metal_runtime_decode_gqa_split_calls,
            metal_snapshot.provider.metal_runtime_generated_attention_decode_1x_calls,
            metal_snapshot.provider.metal_runtime_shared_decode_attention_calls,
            metal_snapshot.provider.metal_runtime_generated_attention_flash_prefill_calls,
            metal_snapshot.provider.metal_runtime_generated_attention_flash_prefill_hd512_calls,
            metal_snapshot.provider.metal_runtime_attention_prefill_direct_kv_calls,
            metal_snapshot.provider.metal_runtime_attention_prefill_paged_kv_calls,
            metal_snapshot.provider.metal_runtime_generated_rms_norm_calls,
        },
    );
    print(
        "metal_decode_gqa_split_policy: min_kv={d} below_min_kv={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_decode_gqa_split_min_kv_tokens,
            metal_snapshot.provider.metal_runtime_decode_gqa_split_below_min_kv_calls,
        },
    );
    print(
        "metal_prepared_frame: fast_path={d} fallback={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_prepared_frame_fast_path_calls,
            metal_snapshot.provider.metal_runtime_prepared_frame_fallback_calls,
        },
    );
    print(
        "metal_q4_0_dispatch: linear_reduce={d} linear_reduce_rows={d}/{d}/{d}/{d} linear_reduce_in_f16={d} linear_reduce_out_f16={d} linear_reduce_in_f16_out_f16={d} linear_reduce_sumsq={d} pair_act_reduce={d} pair_act_reduce_out_f16={d} pair_act_rms_scale_reduce_out_f16={d} activation_rhs_reduce={d} activation_rhs_reduce_out_f16={d} rms_norm_add_sumsq={d} pair_reduce={d} pair={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_rows_1,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_rows_2_8,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_rows_9_64,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_rows_65_plus,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_f16_input,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_f16_output,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_f16_input_f16_output,
            metal_snapshot.provider.metal_runtime_q4_0_linear_reduce_sumsq,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_reduce,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_reduce_f16_output,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_rms_scale_reduce_f16_output,
            metal_snapshot.provider.metal_runtime_q4_0_activation_rhs_reduce,
            metal_snapshot.provider.metal_runtime_q4_0_activation_rhs_reduce_f16_output,
            metal_snapshot.provider.metal_runtime_rms_norm_add_sumsq,
            metal_snapshot.provider.metal_runtime_q4_0_pair_reduce,
            metal_snapshot.provider.metal_runtime_q4_0_pair,
        },
    );
    print(
        "metal_q4_q6_k_dispatch: q4_linear_reduce={d} q4_linear_reduce_rows={d}/{d}/{d}/{d} q4_pair_reduce={d} q4_pair_act_reduce={d} q4_pair_act_reduce_out_f16={d} q4_activation_rhs_reduce={d} q6_linear_reduce={d} q6_linear_reduce_rows={d}/{d}/{d}/{d} q6_linear_reduce_in_f16={d} q6_high_row_mm_matrix={d} lm_head_q4_q6_refine_dispatches={d} lm_head_q4_resident_sampling_rejections={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_q4_k_linear_reduce,
            metal_snapshot.provider.metal_runtime_q4_k_linear_reduce_rows_1,
            metal_snapshot.provider.metal_runtime_q4_k_linear_reduce_rows_2_8,
            metal_snapshot.provider.metal_runtime_q4_k_linear_reduce_rows_9_64,
            metal_snapshot.provider.metal_runtime_q4_k_linear_reduce_rows_65_plus,
            metal_snapshot.provider.metal_runtime_q4_k_pair_reduce,
            metal_snapshot.provider.metal_runtime_q4_k_pair_activation_reduce,
            metal_snapshot.provider.metal_runtime_q4_k_pair_activation_reduce_f16_output,
            metal_snapshot.provider.metal_runtime_q4_k_activation_rhs_reduce,
            metal_snapshot.provider.metal_runtime_q6_k_linear_reduce,
            metal_snapshot.provider.metal_runtime_q6_k_linear_reduce_rows_1,
            metal_snapshot.provider.metal_runtime_q6_k_linear_reduce_rows_2_8,
            metal_snapshot.provider.metal_runtime_q6_k_linear_reduce_rows_9_64,
            metal_snapshot.provider.metal_runtime_q6_k_linear_reduce_rows_65_plus,
            metal_snapshot.provider.metal_runtime_q6_k_linear_reduce_f16_input,
            metal_snapshot.provider.metal_runtime_q6_k_high_row_mm_matrix_dispatches,
            metal_snapshot.provider.metal_runtime_lm_head_q4_q6_refine_dispatches,
            metal_snapshot.provider.metal_runtime_lm_head_q4_resident_sampling_rejections,
        },
    );
    print(
        "metal_q4_0_policy: mmv_nr4_nsg2={d} mmv_nr8_nsg2={d} mmv_nr4_nsg4={d} mmv_nr8_nsg4={d} mmv_variant_fallbacks={d} mm_sg_aligned={d} mm_sg_aligned_tail={d} mm_sg_unrolled={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_q4_0_mmv_nr4_nsg2_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_mmv_nr8_nsg2_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_mmv_nr4_nsg4_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_mmv_nr8_nsg4_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_mmv_variant_fallbacks,
            metal_snapshot.provider.metal_runtime_q4_0_mm_sg_aligned_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_mm_sg_aligned_tail_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_mm_sg_unrolled_dispatches,
        },
    );
    print(
        "metal_q4_0_pair_activation_policy: mmv_nr4_nsg2={d} mmv_nr8_nsg2={d} mmv_nr4_nsg4={d} mmv_nr8_nsg4={d} mmv_variant_fallbacks={d} mm_m32_n64_aligned={d} mm_m32_n64_tail={d} mm_m32_n32_aligned={d} mm_m32_n32_tail={d} mm_variant_fallbacks={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr4_nsg2_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr8_nsg2_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr4_nsg4_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr8_nsg4_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_variant_fallbacks,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n64_aligned_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n64_tail_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n32_aligned_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n32_tail_dispatches,
            metal_snapshot.provider.metal_runtime_q4_0_pair_activation_mm_variant_fallbacks,
        },
    );
    print("metal_generated_quant_dispatch:", .{});
    for (quant_matmul.generated_quant_counter_names) |counter| {
        print(" {s}={d}", .{
            counter.name,
            quant_matmul.generatedQuantDispatchCount(
                &metal_snapshot.provider.metal_runtime_antfly_generated_dispatch_counts,
                counter.format,
                counter.epilogue,
            ),
        });
    }
    print("\n", .{});
    print(
        "metal_q4_0_ple_dispatch: activation_rhs_reduce_out_f16={d} linear_reduce_in_f16={d}\n",
        .{
            metal_snapshot.provider.metal_runtime_q4_0_ple_activation_rhs_reduce_f16_output,
            metal_snapshot.provider.metal_runtime_q4_0_ple_linear_reduce_f16_input,
        },
    );
}

fn printMetalStageTiming(provider: ops.NativeQuantTimingStats) void {
    const stage = provider.metal_stage_timing;
    std.debug.print(
        "metal_stage_timing_ns: enabled={d} supported={d} complete={d} scope=runtime_frame prefill_frames={d} prefill_gpu={d} prefill_attention={d} prefill_ffn={d} prefill_ple={d} prefill_tail={d} prefill_embedding={d} prefill_other={d} decode_frames={d} decode_gpu={d} decode_attention={d} decode_ffn={d} decode_ple={d} decode_tail={d} decode_embedding={d} decode_other={d} samples={d} failures={d}\n",
        .{
            stage.enabled,
            stage.supported,
            stage.complete,
            stage.prefill.sampled_frames,
            stage.prefill.whole_frame_gpu_nanos,
            stage.prefill.attention_nanos,
            stage.prefill.ffn_nanos,
            stage.prefill.ple_nanos,
            stage.prefill.tail_nanos,
            stage.prefill.embedding_nanos,
            stage.prefill.other_nanos,
            stage.decode.sampled_frames,
            stage.decode.whole_frame_gpu_nanos,
            stage.decode.attention_nanos,
            stage.decode.ffn_nanos,
            stage.decode.ple_nanos,
            stage.decode.tail_nanos,
            stage.decode.embedding_nanos,
            stage.decode.other_nanos,
            stage.barrier_sample_count,
            stage.failureCount(),
        },
    );
}

fn envFlagEnabled(name: [:0]const u8) bool {
    return platform.env.getenvBool(name.ptr);
}

fn detailedGpuTimingEnabled() bool {
    return envFlagEnabled("ANTFLY_DEBUG_METAL_TIMING") or envFlagEnabled("ANTFLY_DEBUG_GPT_STATS");
}

fn metalExecutorReuseProbeEnabled() bool {
    return envFlagEnabled("ANTFLY_METAL_EXECUTOR_REUSE_PROBE");
}

fn gemmaPrefillPrewarmEnabled() bool {
    if (envFlagEnabled("ANTFLY_METAL_DISABLE_GEMMA_PREFILL_PREWARM")) return false;
    return envFlagEnabled("ANTFLY_METAL_ENABLE_GEMMA_PREFILL_PREWARM");
}

fn prefillGreedyTokenEnabled() bool {
    return !envFlagEnabled("ANTFLY_METAL_DISABLE_PREFILL_GREEDY_TOKEN");
}

fn runtimeTokenDecodeEnabled() bool {
    return !envFlagEnabled("ANTFLY_METAL_DISABLE_RUNTIME_TOKEN_DECODE");
}

fn forcePrefillHostLogits() bool {
    return envFlagEnabled("ANTFLY_METAL_FORCE_PREFILL_HOST_LOGITS");
}

fn traceGenerateTopLogitsEnabled() bool {
    return envFlagEnabled("ANTFLY_METAL_TRACE_GENERATE_TOP_LOGITS");
}

fn dumpGenerateLogitsPath() ?[]const u8 {
    const path = platform.env.getenv("ANTFLY_METAL_DUMP_GENERATE_LOGITS_F32") orelse return null;
    return if (path.len == 0) null else path;
}

fn parseTeacherForceTokenIdsValue(allocator: std.mem.Allocator, raw: []const u8) ![]i32 {
    var ids = std.ArrayListUnmanaged(i32).empty;
    errdefer ids.deinit(allocator);
    var tokens = std.mem.tokenizeAny(u8, raw, ", \t\r\n");
    while (tokens.next()) |token| {
        const id = std.fmt.parseInt(i32, token, 10) catch return error.InvalidTeacherForceTokenIds;
        try ids.append(allocator, id);
    }
    if (ids.items.len == 0) return error.InvalidTeacherForceTokenIds;
    return ids.toOwnedSlice(allocator);
}

fn teacherForceTokenIds(allocator: std.mem.Allocator) !?[]i32 {
    const raw = platform.env.getenv("ANTFLY_METAL_TEACHER_FORCE_TOKEN_IDS") orelse return null;
    return try parseTeacherForceTokenIdsValue(allocator, raw);
}

fn diagnosticGenerateTokenLimit(
    configured_max_tokens: usize,
    teacher_force_token_ids: ?[]const i32,
    dump_logits_path: ?[]const u8,
) !usize {
    const ids = teacher_force_token_ids orelse return configured_max_tokens;
    // Teacher forcing changes model output, so require the paired raw-logit
    // evidence path instead of allowing a stray environment variable to alter
    // an ordinary CLI or server request silently.
    if (dump_logits_path == null) return error.TeacherForceRequiresLogitDump;
    // Never truncate a requested teacher sequence: a partial quality record can
    // otherwise look complete while comparing fewer tokens than the fixture.
    if (configured_max_tokens == 0 or ids.len > configured_max_tokens)
        return error.TeacherForceTokenCountExceedsMaxTokens;
    return ids.len;
}

/// Write the exact host logits produced by the live generation runtime. The
/// opt-in path is treated as a basename so multi-step diagnostics cannot
/// silently overwrite earlier records.
fn dumpGenerateLogits(
    allocator: std.mem.Allocator,
    io: std.Io,
    base_path: ?[]const u8,
    label: []const u8,
    step: usize,
    logits: []const f32,
) !void {
    const base = base_path orelse return;
    const path = try std.fmt.allocPrint(allocator, "{s}.{d}.{s}.f32", .{ base, step, label });
    defer allocator.free(path);
    const bytes = std.mem.sliceAsBytes(logits);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = bytes });
    std.debug.print(
        "generate_logits_dump step={d} label={s} count={d} bytes={d} format=f32-native path={s}\n",
        .{ step, label, logits.len, bytes.len, path },
    );
}

fn traceGenerateTopLogits(label: []const u8, step: usize, logits: []const f32) void {
    if (!traceGenerateTopLogitsEnabled()) return;
    var top_ids = @as([8]usize, @splat(0));
    var top_vals = @as([8]f32, @splat(-std.math.inf(f32)));
    for (logits, 0..) |logit, idx| {
        var insert_at: ?usize = null;
        for (top_vals, 0..) |current, slot| {
            if (logit > current) {
                insert_at = slot;
                break;
            }
        }
        if (insert_at) |slot| {
            var i: usize = top_vals.len - 1;
            while (i > slot) : (i -= 1) {
                top_vals[i] = top_vals[i - 1];
                top_ids[i] = top_ids[i - 1];
            }
            top_vals[slot] = logit;
            top_ids[slot] = idx;
        }
    }
    std.debug.print("generate_top_logits step={d} label={s}:", .{ step, label });
    for (top_ids, top_vals) |id, value| {
        std.debug.print(" {d}:{d:.6}", .{ id, value });
    }
    std.debug.print("\n", .{});
}

fn generationKvBackendKind(backend: backends.BackendType) ?runtime.kv.pool.BackendKind {
    return switch (backend) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        .pjrt, .wasm => null,
    };
}

// Promoted default: prefill residency prewarm is default-on. It is a pure
// residency optimization guarded downstream to the CUDA backend and Gemma
// non-MoE configs, and a failure never aborts generation. Explicit env values
// keep overriding in both directions (the DISABLE variables and an explicit
// `0` on either enable variable turn it off).
fn cudaGemmaPrefillPrewarmEnabled() bool {
    if (envFlagEnabled("ANTFLY_INFERENCE_DISABLE_GEMMA_PREFILL_PREWARM")) return false;
    if (envFlagEnabled("ANTFLY_INFERENCE_CUDA_DISABLE_GEMMA_PREFILL_PREWARM")) return false;
    if (platform.env.getenv("ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM")) |_| {
        if (!platform.env.getenvBoolDefault("ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM", true)) return false;
    }
    if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM")) |_| {
        if (!platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM", true)) return false;
    }
    return platform.env.getenvBoolDefault(
        "ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM",
        platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM", true),
    );
}

fn prewarmCudaGemmaPrefillResidency(
    allocator: std.mem.Allocator,
    cb: *const ops.ComputeBackend,
    gpt_config: gpt_mod.Config,
    prompt_tokens: usize,
) !bool {
    if (cb.kind() != .cuda or gpt_config.family != .gemma or gpt_config.usesMoe()) return false;
    const configured_layer_count: usize = @intCast(gpt_config.num_hidden_layers);
    const prepare = try cb.decoderRuntimePrepareOrReuseFamily(
        allocator,
        gpt_config,
        prompt_tokens,
        configured_layer_count,
    );
    if (!prepare.prepared) return false;

    const embedding = try gpt_arch.getEmbeddingWeight(cb, gpt_config);
    defer cb.free(embedding);

    const final_norm = gpt_arch.getModelWeight(cb, gpt_config, "model.norm.weight") catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => null,
        else => return err,
    };
    defer if (final_norm) |weight| cb.free(weight);

    const lm_head = try gpt_arch.getLmHeadWeight(cb, gpt_config);
    defer cb.free(lm_head);
    return true;
}

fn printLiveWholeModelExecutorDetails(runtime_opt: ?*const graph_mod.model_runtime.ModelRuntime) void {
    if (runtime_opt) |runtime_model| {
        runtime_model.printDebugTiming();
    }
}

fn isPureGreedyConfig(config: generation.GenerationConfig) bool {
    return config.temperature <= 0 and
        config.repetition_penalty == 1.0 and
        config.frequency_penalty == 0 and
        config.presence_penalty == 0;
}

fn liveWholeModelDeclineError(err: anyerror) bool {
    return switch (err) {
        error.UnsupportedOperation,
        error.UnsupportedTensorType,
        error.UnsupportedShape,
        error.UnsupportedPrimitiveOp,
        error.UnsupportedBackend,
        error.UnsupportedCompileBackend,
        => true,
        else => false,
    };
}

fn liveWholeModelExecutorRequestedForPreparedA4b(
    opts: *const Options,
    prepared_a4b: bool,
) bool {
    if (opts.pipeline_stage != null or envFlagEnabled("ANTFLY_METAL_DISABLE_LIVE_WHOLE_MODEL_EXECUTOR")) return false;
    const explicit_whole_model = opts.mode != null and opts.mode.? == .compiled and
        opts.compiled_target != null and opts.compiled_target.? == .whole_model;
    if (explicit_whole_model and !prepared_a4b) return false;
    if (!explicit_whole_model and opts.backend != .metal) return false;
    return switch (opts.backend) {
        .auto, .native, .metal => true,
        else => false,
    };
}

fn liveWholeModelExecutorRequested(
    opts: *const Options,
    gpt_config: gpt_mod.Config,
) bool {
    if (!liveWholeModelExecutorServesFamily(gpt_config.family)) return false;
    return liveWholeModelExecutorRequestedForPreparedA4b(
        opts,
        gemma4_runtime.supportsPreparedA4bRuntimeConfig(gpt_config),
    );
}

/// The live executor's families (`metal_executor.servesFamily`), shared
/// with the server's choice.
fn liveWholeModelExecutorServesFamily(family: gpt_mod.ModelFamily) bool {
    return graph_mod.metal_executor.servesFamily(family);
}

fn liveWholeModelFirstGreedyToken(
    output: *graph_mod.model_runtime.ModelOutput,
    allocator: std.mem.Allocator,
    config: *const gpt_mod.Config,
) !i32 {
    return @intCast(try output.greedyTokenSuppress(allocator, config.vocab_size, config.suppressTokenIds()));
}

fn liveWholeModelShouldStopOnEos(gpt_config: gpt_mod.Config, ignore_eos: bool, token_id: i32) bool {
    return !ignore_eos and token_id >= 0 and gpt_config.isEosToken(@intCast(token_id));
}

fn liveWholeModelPrefillChunkSize(config: generation.GenerationConfig, prompt_tokens: usize) usize {
    const admitted = if (config.prefill_chunk_size > 0)
        config.prefill_chunk_size
    else
        runtime.tier.memory.generation_default_prefill_chunk_tokens;
    return @max(@min(admitted, prompt_tokens), 1);
}

fn runLiveWholeModelExecutorReuseProbe(
    allocator: std.mem.Allocator,
    io: std.Io,
    model: *model_manager_mod.LoadedModel,
    gpt_config: @import("models/gpt.zig").Config,
    prompt_ids: []const i64,
    prefill_chunk_size: usize,
    kv_dtype: runtime.kv.pool.KvDType,
) !void {
    if (!model.session.backend().usesGpuHostedSession()) return;

    gpt_arch.resetDebugTimingStats();

    const started_at = std.Io.Timestamp.now(io, .awake);
    var executor = (try model.wholeModelExecutor(allocator, kv_dtype)) orelse return;
    defer executor.deinit();
    var runtime_model = try executor.createRuntime(allocator);
    defer runtime_model.deinit();
    runtime_model.resetDebugTimingStats();
    const created_runtime_at = std.Io.Timestamp.now(io, .awake);

    var processed: usize = 0;
    var output_accum: ?graph_mod.model_runtime.ModelOutput = null;
    errdefer if (output_accum) |*owned| owned.deinit(allocator);
    const allow_swa_ring = generation.generationKvCapacityPolicyForRoute(
        .metal_whole_model,
        gpt_config,
        .{},
        kv_dtype,
    ) == .split_swa_ring;
    while (processed < prompt_ids.len) {
        const chunk_end = @min(prompt_ids.len, processed + @max(prefill_chunk_size, 1));
        if (output_accum) |*owned| owned.deinit(allocator);
        output_accum = null;
        output_accum = try runtime_model.prefill(allocator, .{
            .input_ids = prompt_ids[processed..chunk_end],
            .seq_len = chunk_end,
            .query_seq_len = chunk_end - processed,
            .attention_mode = .paged_prefill,
            .max_inflight_tokens = if (allow_swa_ring) runtime.tier.memory.generationMaxInflightTokens(prefill_chunk_size) else 0,
            .allow_swa_ring = allow_swa_ring,
            .kv_only = chunk_end < prompt_ids.len,
            .force_host_logits = forcePrefillHostLogits(),
            .prefer_greedy_token = prefillGreedyTokenEnabled() and chunk_end == prompt_ids.len,
        });
        processed = chunk_end;
    }
    const finished_prefill_at = std.Io.Timestamp.now(io, .awake);
    var first_token_at = finished_prefill_at;
    if (runtime_model.capabilities().supports_greedy_decode) {
        _ = try liveWholeModelFirstGreedyToken(&output_accum.?, allocator, &gpt_config);
        first_token_at = std.Io.Timestamp.now(io, .awake);
    }
    if (output_accum) |*owned| owned.deinit(allocator);
    const finished_at = first_token_at;

    print(
        "metal_executor_reuse_ms: backend_setup={d} prefill={d} first_token={d} total={d}\n",
        .{
            durationMillis(started_at, created_runtime_at),
            durationMillis(created_runtime_at, finished_prefill_at),
            durationMillis(finished_prefill_at, first_token_at),
            durationMillis(started_at, finished_at),
        },
    );
    print(
        "metal_executor_reuse_first_token_ms: service={d} prefill={d} sample={d}\n",
        .{
            durationMillis(created_runtime_at, first_token_at),
            durationMillis(created_runtime_at, finished_prefill_at),
            durationMillis(finished_prefill_at, first_token_at),
        },
    );
    printLiveWholeModelExecutorDetails(&runtime_model);
}

fn tryRunLiveWholeModelExecutorGenerate(
    allocator: std.mem.Allocator,
    io: std.Io,
    opts: *const Options,
    model: *model_manager_mod.LoadedModel,
    gpt_config: @import("models/gpt.zig").Config,
    tokenizer: tokenizer_mod.Tokenizer,
    config: generation.GenerationConfig,
    kv_dtype: runtime.kv.pool.KvDType,
    kv_capacity_policy: runtime.tier.memory.GenerationKvCapacityPolicy,
    prompt_token_ids: []const i32,
    prompt_tokens: usize,
    started_at: std.Io.Timestamp,
    loaded_model_at: std.Io.Timestamp,
    encoded_prompt_at: std.Io.Timestamp,
) !bool {
    if (!liveWholeModelExecutorRequested(opts, gpt_config)) return false;
    // Formatted streaming uses the generation pipeline's public-channel projection.
    if (opts.stream and !opts.raw_prompt) return false;
    if (generation.NativeDecodeState.requiresDeepSeekV4CompressedCache(gpt_config)) return false;
    if (config.draft_model != null or config.speculation_requested) return false;
    if (opts.image_count > 0 or opts.audio_count > 0 or opts.video_path != null) return false;

    gpt_arch.resetDebugTimingStats();

    var executor = (model.wholeModelExecutor(allocator, kv_dtype) catch |err| {
        debugGenerateSetup("live whole-model executor unavailable err={s}", .{@errorName(err)});
        if (liveWholeModelDeclineError(err)) return false;
        return err;
    }) orelse return false;
    defer executor.deinit();

    var runtime_model = executor.createRuntime(allocator) catch |err| {
        debugGenerateSetup("live whole-model runtime unavailable err={s}", .{@errorName(err)});
        if (liveWholeModelDeclineError(err)) return false;
        return err;
    };
    defer runtime_model.deinit();
    if ((opts.print_timing or opts.json_timing_path != null) and model.session.backend().usesGpuHostedSession()) {
        runtime_model.resetDebugTimingStats();
    }
    const created_runtime_at = std.Io.Timestamp.now(io, .awake);

    const prompt_ids = try allocator.alloc(i64, prompt_tokens);
    defer allocator.free(prompt_ids);
    for (prompt_token_ids, 0..) |token_id, idx| prompt_ids[idx] = token_id;
    if (prompt_ids.len == 0) return error.EmptyPrompt;
    // Prewarming and execution must use the same admitted row geometry.
    // Passing the complete long-context prompt to prepare() would preplan and
    // reserve full-prompt Metal scratch before chunked execution begins.
    const admitted_chunk = liveWholeModelPrefillChunkSize(config, prompt_ids.len);
    const requested_chunk = @min(prompt_tokens, metal_long_prefill_chunk);
    const long_prefill_enabled = if (comptime build_options.enable_metal)
        model.session.backend() == .metal and kv_dtype == .f16 and
            admitted_chunk >= requested_chunk and qualifiesMetalLongPrefill(opts.*, prompt_tokens) and
            gemma4_runtime.supportsPreparedA4bRuntimeConfig(gpt_config) and isPureGreedyConfig(config) and
            @import("util/resident_experts.zig").fastPathFor(gpt_config.resident_experts) and metal_runtime.appleSimdgroupDeviceDefault() and
            graph_mod.metal_executor.setGroupedFlashPrefill(&runtime_model, true)
    else
        false;
    defer if (comptime build_options.enable_metal) {
        if (long_prefill_enabled) _ = graph_mod.metal_executor.setGroupedFlashPrefill(&runtime_model, false);
    };
    const prefill_chunk_size = if (long_prefill_enabled) requested_chunk else admitted_chunk;
    if (long_prefill_enabled and opts.print_timing) {
        print("metal_a4b_long_prefill: enabled={d} admitted_chunk={d} effective_chunk={d}\n", .{ @intFromBool(long_prefill_enabled), admitted_chunk, prefill_chunk_size });
    }

    var warmed_runtime_at = created_runtime_at;
    var runtime_prewarm_ms: u64 = 0;
    if (build_options.enable_metal and
        gpt_config.family == .gemma and
        model.session.backend().usesGpuHostedSession() and
        gemmaPrefillPrewarmEnabled())
    {
        const prewarm_started_at = std.Io.Timestamp.now(io, .awake);
        const prewarm_ok = runtime_model.prepare(allocator, .{
            .kv_tokens_hint = prefill_chunk_size,
        }) catch |err| blk: {
            std.log.warn("Gemma4 Metal runtime prewarm failed for {s}: {s}", .{ opts.model_dir, @errorName(err) });
            break :blk false;
        };
        warmed_runtime_at = std.Io.Timestamp.now(io, .awake);
        runtime_prewarm_ms = durationMillis(prewarm_started_at, warmed_runtime_at);
        if (!prewarm_ok) {
            std.log.warn("Gemma4 Metal runtime prewarm declined for {s}", .{opts.model_dir});
        }
        if (opts.print_timing or opts.json_timing_path != null) {
            runtime_model.resetDebugTimingStats();
        }
    }
    const runtime_caps = runtime_model.capabilities();

    var all_token_ids = std.ArrayListUnmanaged(i64).empty;
    defer all_token_ids.deinit(allocator);
    try all_token_ids.appendSlice(allocator, prompt_ids);

    var generated_token_ids = std.ArrayListUnmanaged(i32).empty;
    defer generated_token_ids.deinit(allocator);

    var finish_reason: []const u8 = "length";
    const configured_max_tokens: usize = if (opts.max_tokens > 0) @intCast(opts.max_tokens) else 0;
    const dump_generate_logits_path = dumpGenerateLogitsPath();
    const teacher_force_token_ids = try teacherForceTokenIds(allocator);
    defer if (teacher_force_token_ids) |ids| allocator.free(ids);
    if (teacher_force_token_ids) |ids| {
        for (ids) |id| {
            if (id < 0 or @as(usize, @intCast(id)) >= gpt_config.vocab_size) return error.InvalidTeacherForceTokenIds;
        }
    }
    const max_tokens = try diagnosticGenerateTokenLimit(
        configured_max_tokens,
        teacher_force_token_ids,
        dump_generate_logits_path,
    );
    const sampling_config: graph_mod.model_runtime.SamplingConfig = .{
        .temperature = config.temperature,
        .top_p = config.top_p,
        .top_k = config.top_k,
        .min_p = config.min_p,
        .repetition_penalty = config.repetition_penalty,
        .frequency_penalty = config.frequency_penalty,
        .presence_penalty = config.presence_penalty,
    };
    // A raw-logit evidence run must consume the same ModelOutput tensors as
    // sampling instead of the device-only greedy/sample shortcut.
    const diagnostic_host_logits = dump_generate_logits_path != null or teacher_force_token_ids != null;
    if (dump_generate_logits_path != null) {
        std.debug.print("generate_logits_suppress_token_ids:", .{});
        for (gpt_config.suppressTokenIds()) |token_id| std.debug.print(" {d}", .{token_id});
        std.debug.print("\n", .{});
    }
    const use_runtime_token_decode = runtimeTokenDecodeEnabled() and !diagnostic_host_logits;
    const use_greedy_decode = use_runtime_token_decode and runtime_caps.supports_greedy_decode and isPureGreedyConfig(config);
    const use_sample_decode = use_runtime_token_decode and runtime_caps.supports_sample_decode and !use_greedy_decode;
    const prefer_prefill_greedy_token = prefillGreedyTokenEnabled() and use_greedy_decode;
    const allow_swa_ring = kv_capacity_policy == .split_swa_ring;
    // The full-history planes are sized once for the prompt and the
    // generation that follows, instead of growing a chunk at a time.
    const kv_backing_capacity_hint = if (long_prefill_enabled and @import("util/resident_experts.zig").resident_decode_request and
        prompt_ids.len > prefill_chunk_size and
        platform.env.getenvBoolDefault("ANTFLY_INFERENCE_METAL_PREFILL_RESERVE_KV", true))
        decoder_prefill.knownSequenceTokens(prompt_ids.len, configured_max_tokens)
    else
        0;
    const graph_stats_before_generate = graph_mod.executor_stats.snapshot();
    debugGenerateSetup("live prefill prompt_token_count={d}", .{prompt_ids.len});
    const prefill_started_at = std.Io.Timestamp.now(io, .awake);
    var output = blk: {
        var processed: usize = 0;
        var output_accum: ?graph_mod.model_runtime.ModelOutput = null;
        errdefer if (output_accum) |*owned| owned.deinit(allocator);

        while (processed < prompt_ids.len) {
            const chunk_end = @min(prompt_ids.len, processed + prefill_chunk_size);
            if (output_accum) |*owned| owned.deinit(allocator);
            output_accum = null;
            output_accum = runtime_model.prefill(allocator, .{
                .input_ids = prompt_ids[processed..chunk_end],
                .seq_len = chunk_end,
                .query_seq_len = chunk_end - processed,
                .attention_mode = .paged_prefill,
                .max_inflight_tokens = if (allow_swa_ring) runtime.tier.memory.generationMaxInflightTokens(prefill_chunk_size) else 0,
                .allow_swa_ring = allow_swa_ring,
                .kv_backing_capacity_hint = if (processed == 0) kv_backing_capacity_hint else 0,
                .kv_only = chunk_end < prompt_ids.len,
                .force_host_logits = forcePrefillHostLogits(),
                .prefer_greedy_token = prefer_prefill_greedy_token and chunk_end == prompt_ids.len,
            }) catch |err| {
                debugGenerateSetup("live whole-model prefill unavailable err={s}", .{@errorName(err)});
                if (liveWholeModelDeclineError(err)) return false;
                return err;
            };
            processed = chunk_end;
        }
        break :blk output_accum.?;
    };
    const finished_prefill_at = std.Io.Timestamp.now(io, .awake);
    defer output.deinit(allocator);

    var streamed_bytes: usize = 0;
    var generated: usize = 0;
    var first_token_at: ?std.Io.Timestamp = null;
    while (generated < max_tokens) {
        const sampled_token_i32: i32 = if (use_greedy_decode) blk: {
            if (generated == 0) break :blk try liveWholeModelFirstGreedyToken(&output, allocator, &gpt_config);
            const greedy = try runtime_model.decodeGreedy(allocator, .{
                .token_id = all_token_ids.items[all_token_ids.items.len - 1],
                .position = all_token_ids.items.len - 1,
                .attention_mode = .paged_decode,
                .continuation = .{ .remaining_tokens = max_tokens - generated },
            });
            break :blk @intCast(greedy.token_id);
        } else if (generated != 0 and use_sample_decode) blk: {
            const sampled = try runtime_model.decodeSample(allocator, .{
                .decode = .{
                    .token_id = all_token_ids.items[all_token_ids.items.len - 1],
                    .position = all_token_ids.items.len - 1,
                    .attention_mode = .paged_decode,
                    .continuation = .{ .remaining_tokens = max_tokens - generated },
                },
                .sampling = sampling_config,
                .token_history = all_token_ids.items,
            });
            break :blk @intCast(sampled.token_id);
        } else blk: {
            const output_logits = try output.takeHostLogits(allocator);
            defer allocator.free(output_logits);
            const stage = if (generated == 0) "prefill" else "decode";
            traceGenerateTopLogits(stage, generated, output_logits);
            try dumpGenerateLogits(allocator, io, dump_generate_logits_path, stage, generated, output_logits);
            break :blk @intCast(try graph_mod.model_runtime.sampleTokenFromLogitsSuppressInPlace(
                allocator,
                output_logits,
                sampling_config,
                all_token_ids.items,
                gpt_config.suppressTokenIds(),
            ));
        };
        const next_token_i32 = if (teacher_force_token_ids) |ids| ids[generated] else sampled_token_i32;
        const next_token_i64: i64 = next_token_i32;
        if (liveWholeModelShouldStopOnEos(gpt_config, config.ignore_eos, next_token_i32)) {
            finish_reason = "stop";
            break;
        }
        try generated_token_ids.append(allocator, next_token_i32);
        try all_token_ids.append(allocator, next_token_i64);
        generated += 1;
        if (generated == 1) first_token_at = std.Io.Timestamp.now(io, .awake);
        if (opts.stream) {
            const decoded = try tokenizer.decode(allocator, generated_token_ids.items);
            defer allocator.free(decoded);
            // Byte-fallback tokens can complete a UTF-8 character on the next
            // step. Keep the undecided suffix until the tokenizer resolves it.
            const end = stableRawStreamEnd(decoded, streamed_bytes);
            if (end > streamed_bytes) {
                try std.Io.File.stdout().writeStreamingAll(io, decoded[streamed_bytes..end]);
                streamed_bytes = end;
            }
        }

        if (liveWholeModelShouldStopOnEos(gpt_config, config.ignore_eos, next_token_i32)) {
            finish_reason = "stop";
            break;
        }
        if (generated >= max_tokens) break;
        if (use_greedy_decode or use_sample_decode) continue;

        const next_output = try runtime_model.decode(allocator, .{
            .token_id = next_token_i64,
            .position = all_token_ids.items.len - 1,
            .attention_mode = .paged_decode,
        });
        output.deinit(allocator);
        output = next_output;
    }

    const result_token_ids = try allocator.dupe(i32, generated_token_ids.items);
    defer allocator.free(result_token_ids);
    const result_text = if (result_token_ids.len > 0)
        try tokenizer.decode(allocator, result_token_ids)
    else
        try allocator.dupe(u8, "");
    defer allocator.free(result_text);

    const finished_generate_at = std.Io.Timestamp.now(io, .awake);
    const graph_generate_stats = graph_mod.executor_stats.delta(graph_mod.executor_stats.snapshot(), graph_stats_before_generate);
    const load_model_ms = durationMillis(started_at, loaded_model_at);
    const prompt_prep_ms = durationMillis(loaded_model_at, encoded_prompt_at);
    const backend_setup_ms = durationMillis(encoded_prompt_at, created_runtime_at);
    const generate_ms = durationMillis(warmed_runtime_at, finished_generate_at);
    const total_ms = durationMillis(started_at, finished_generate_at);
    const decode_ms = durationMillis(finished_prefill_at, finished_generate_at);
    const first_token_value_at = first_token_at orelse finished_generate_at;
    if (opts.stream) {
        try std.Io.File.stdout().writeStreamingAll(io, result_text[@min(streamed_bytes, result_text.len)..]);
        try std.Io.File.stdout().writeStreamingAll(io, "\n");
    } else {
        print("{s}\n", .{result_text});
    }
    if (opts.print_token_ids) {
        print("token_ids:", .{});
        for (result_token_ids) |id| print(" {d}", .{id});
        print("\n", .{});
    }
    if (opts.print_finish_reason or opts.print_token_count) {
        if (opts.print_finish_reason and opts.print_token_count) {
            print("finish_reason={s} tokens={d}\n", .{ finish_reason, result_token_ids.len });
        } else if (opts.print_finish_reason) {
            print("finish_reason={s}\n", .{finish_reason});
        } else {
            print("tokens={d}\n", .{result_token_ids.len});
        }
    }
    if (opts.print_timing) {
        print(
            "timing_ms: load_model={d} prompt_prep={d} scheduler=0 backend_setup={d} runtime_prewarm={d} decode_setup=0 generate={d} total={d}\n",
            .{
                load_model_ms,
                prompt_prep_ms,
                backend_setup_ms,
                runtime_prewarm_ms,
                generate_ms,
                total_ms,
            },
        );
        print(
            "first_token_ms: request={d} service={d} prefill={d} sample={d}\n",
            .{
                durationMillis(started_at, first_token_value_at),
                durationMillis(warmed_runtime_at, first_token_value_at),
                durationMillis(prefill_started_at, finished_prefill_at),
                durationMillis(finished_prefill_at, first_token_value_at),
            },
        );
        print("decode_tok_per_s={d:.3}\n", .{tokensPerSecond(result_token_ids.len, decode_ms)});
        if (model.session.backend().usesGpuHostedSession()) {
            printLiveWholeModelExecutorDetails(&runtime_model);
            if (metalExecutorReuseProbeEnabled()) {
                try runLiveWholeModelExecutorReuseProbe(
                    allocator,
                    io,
                    model,
                    gpt_config,
                    prompt_ids,
                    prefill_chunk_size,
                    kv_dtype,
                );
            }
        }
        if (build_options.enable_metal and opts.backend == .metal) {
            const metal_snapshot = runtime_model.debugTimingStats().backend;
            const gated_stats = decoder_gated_runtime.getTimingStats();
            print(
                "metal_direct_paths: gated_direct_ok={d} gated_direct_fail={d} gated_direct_fail_replace={d} gated_direct_fail_attn={d} gated_direct_fail_prefix={d} gated_direct_fail_ffn={d} dense_fast_attempts={d} gated_fast_attempts={d}\n",
                .{
                    metal_snapshot.provider.compressed_block_gated_direct_successes,
                    metal_snapshot.provider.compressed_block_gated_direct_runtime_failures,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_replace_span,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_attention_span,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_attention_prefix,
                    metal_snapshot.provider.compressed_block_gated_direct_fail_gated_ffn,
                    metal_snapshot.quant.dense_block_fast_attempts,
                    metal_snapshot.quant.gated_block_fast_attempts,
                },
            );
            printMetalQuantDispatchSummary(
                metal_snapshot,
                metalStatsWithRuntimePlanCounters(graph_generate_stats, metal_snapshot.provider),
            );
            print(
                "metal_gated_quantized_block: calls={d} quantized_branch={d} attn_calls={d} attn_nulls={d} attn_prefill_nulls={d} attn_decode_nulls={d} norm_nulls={d} f32_kv_calls={d} f32_kv_ok={d} f32_kv_nulls={d} f32_quant_direct_ok={d} f32_quant_direct_fail={d} compressed_f32_reroutes={d} active_bootstrap_misses={d}\n",
                .{
                    metal_snapshot.provider.compressed_block_gated_calls,
                    metal_snapshot.provider.compressed_block_gated_quantized_branch_calls,
                    metal_snapshot.provider.compressed_block_quantized_attention_calls,
                    metal_snapshot.provider.compressed_block_gated_quantized_attention_nulls,
                    metal_snapshot.provider.compressed_block_gated_quantized_attention_prefill_nulls,
                    metal_snapshot.provider.compressed_block_gated_quantized_attention_decode_nulls,
                    metal_snapshot.provider.compressed_block_gated_quantized_norm_nulls,
                    metal_snapshot.provider.f32_kv_gated_block_calls,
                    metal_snapshot.provider.f32_kv_gated_block_successes,
                    metal_snapshot.provider.f32_kv_gated_block_nulls,
                    metal_snapshot.provider.f32_kv_quant_direct_block_successes,
                    metal_snapshot.provider.f32_kv_quant_direct_block_failures,
                    metal_snapshot.provider.compressed_block_active_frame_f32_reroutes,
                    metal_snapshot.provider.compressed_block_active_frame_bootstrap_misses,
                },
            );
            print(
                "metal_decoder_frame: begins={d} submits={d} wait_ms={d} gpu_ms={d} last_compute_encoders={d} last_blit_encoders={d} total_compute_encoders={d} total_blit_encoders={d}\n",
                .{
                    metal_snapshot.provider.decoder_runtime_frame_begins,
                    metal_snapshot.provider.decoder_runtime_frame_submits,
                    @divTrunc(metal_snapshot.provider.decoder_runtime_frame_wait_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.decoder_runtime_frame_gpu_nanos, std.time.ns_per_ms),
                    metal_snapshot.provider.metal_runtime_last_frame_compute_encoder_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_encoder_count,
                    metal_snapshot.provider.metal_runtime_compute_encoder_count,
                    metal_snapshot.provider.metal_runtime_blit_encoder_count,
                },
            );
            printMetalStageTiming(metal_snapshot.provider);
            print(
                "metal_decoder_frame_blits: upload={d} copy={d} slice={d} attention_span={d} ffn_copy={d} embedding={d} other={d}\n",
                .{
                    metal_snapshot.provider.metal_runtime_last_frame_blit_buffer_upload_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_buffer_copy_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_buffer_slice_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_attention_span_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_ffn_copy_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_embedding_count,
                    metal_snapshot.provider.metal_runtime_last_frame_blit_other_count,
                },
            );
            print(
                "metal_decoder_frame_compute_sources: quant_linear={d} quant_qkv={d} quant_pair_act={d} attention={d} rms_norm={d} head_rope={d} ffn={d} ple={d} tail={d} embedding={d} dense_linear={d} layer={d} other={d}\n",
                .{
                    metal_snapshot.provider.metal_runtime_last_frame_compute_quant_linear_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_quant_qkv_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_quant_pair_act_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_attention_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_rms_norm_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_head_rope_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_ffn_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_ple_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_tail_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_embedding_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_dense_linear_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_layer_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_other_count,
                },
            );
            print(
                "metal_decoder_frame_compute_regions: attention={d} attention_project={d} ffn_norm={d} ffn={d} ple={d} tail={d} embedding={d} layer={d} other={d}\n",
                .{
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_attention_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_attention_project_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_ffn_norm_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_ffn_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_ple_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_tail_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_embedding_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_layer_count,
                    metal_snapshot.provider.metal_runtime_last_frame_compute_region_other_count,
                },
            );
            print(
                "metal_active_decode_kernels: attention_f32={d} quant_linear={d} quant_attn_linear={d} quant_ffn_down={d} quant_ple={d} quant_gate_up_pair={d} rms_norm={d} rms_norm_add={d} layer_norm={d} add={d} head_norm_rope_fused={d} blit={d}\n",
                .{
                    metal_snapshot.provider.active_decode_attention_f32_kernels,
                    metal_snapshot.provider.active_decode_quant_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_attention_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_ffn_down_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_ple_linear_kernels,
                    metal_snapshot.provider.active_decode_quant_gate_up_pair_kernels,
                    metal_snapshot.provider.active_decode_rms_norm_kernels,
                    metal_snapshot.provider.active_decode_rms_norm_add_kernels,
                    metal_snapshot.provider.active_decode_layer_norm_kernels,
                    metal_snapshot.provider.active_decode_add_kernels,
                    metal_snapshot.provider.active_decode_head_norm_rope_fused_kernels,
                    metal_snapshot.provider.active_decode_blit_copies,
                },
            );
            print(
                "metal_active_decode_ops: layers={d} layer_input_direct={d}/{d} attn_norm={d} q_linear={d} qkv={d} head_norm={d} rope={d} head_norm_rope_fused={d} ple={d} final_fused_argmax={d} final_split_argmax={d}\n",
                .{
                    metal_snapshot.provider.active_decode_layers,
                    metal_snapshot.provider.active_decode_layer_input_direct_hits,
                    metal_snapshot.provider.active_decode_layer_input_direct_attempts,
                    metal_snapshot.provider.active_decode_attn_norm_ops,
                    metal_snapshot.provider.active_decode_q_linear_ops,
                    metal_snapshot.provider.active_decode_qkv_ops,
                    metal_snapshot.provider.active_decode_head_norm_ops,
                    metal_snapshot.provider.active_decode_rope_ops,
                    metal_snapshot.provider.active_decode_head_norm_rope_fused_ops,
                    metal_snapshot.provider.active_decode_ple_ops,
                    metal_snapshot.provider.active_decode_final_fused_argmax_ops,
                    metal_snapshot.provider.active_decode_final_split_argmax_ops,
                },
            );
            print(
                "metal_frame_fallbacks: decode_attempts={d} decode_success={d} decode_disabled={d} decode_scratch_fail={d} decode_fallback={d} decode_batch={d} decode_initial={d} decode_layer={d} decode_tail={d} prefill_plan={d}/{d} prefill_plan_fail={d} prefill_execute={d}/{d} prefill_execute_fail={d} prefill_missing_ple={d}\n",
                .{
                    metal_snapshot.provider.active_decode_frame_attempts,
                    metal_snapshot.provider.active_decode_frame_successes,
                    metal_snapshot.provider.active_decode_frame_disabled,
                    metal_snapshot.provider.active_decode_frame_scratch_failures,
                    metal_snapshot.provider.active_decode_frame_fallbacks,
                    metal_snapshot.provider.active_decode_frame_batch_fallbacks,
                    metal_snapshot.provider.active_decode_frame_initial_tensor_fallbacks,
                    metal_snapshot.provider.active_decode_frame_layer_fallbacks,
                    metal_snapshot.provider.active_decode_frame_tail_fallbacks,
                    metal_snapshot.provider.prefill_frame_plan_successes,
                    metal_snapshot.provider.prefill_frame_plan_attempts,
                    metal_snapshot.provider.prefill_frame_plan_failures,
                    metal_snapshot.provider.prefill_frame_execute_successes,
                    metal_snapshot.provider.prefill_frame_execute_attempts,
                    metal_snapshot.provider.prefill_frame_execute_failures,
                    metal_snapshot.provider.prefill_frame_execute_missing_ple,
                },
            );
            print(
                "metal_frame_contract: ops={d} scopes={d} barriers={d} windows={d} full_frames={d} layer_contracts={d} tail_contracts={d} local_plan_bypass={d} scope_links={d} layer_runtime={d}/{d} layer_runtime_fail={d} layer_staged_path={d} tail_hits={d} tail_misses={d} no_runtime={d} no_active={d} invalid_contract={d} invalid_shape={d} missing_plan={d} plan_mismatch={d} output_hidden_set={d}\n",
                .{
                    metal_snapshot.provider.prefill_frame_contract_ops,
                    metal_snapshot.provider.prefill_frame_contract_scopes,
                    metal_snapshot.provider.prefill_frame_contract_barriers,
                    metal_snapshot.provider.prefill_frame_contract_windows,
                    metal_snapshot.provider.prefill_frame_contract_full_frames,
                    metal_snapshot.provider.prefill_frame_executor_layer_contracts,
                    metal_snapshot.provider.prefill_frame_executor_tail_contracts,
                    metal_snapshot.provider.prefill_frame_executor_local_plan_bypasses,
                    metal_snapshot.provider.prefill_frame_executor_scope_links,
                    metal_snapshot.provider.prefill_frame_executor_layer_runtime_successes,
                    metal_snapshot.provider.prefill_frame_executor_layer_runtime_calls,
                    metal_snapshot.provider.prefill_frame_executor_layer_runtime_failures,
                    metal_snapshot.provider.prefill_frame_executor_layer_staged_paths,
                    metal_snapshot.provider.prefill_frame_tail_contract_hits,
                    metal_snapshot.provider.prefill_frame_tail_contract_misses,
                    metal_snapshot.provider.prefill_frame_execute_no_runtime,
                    metal_snapshot.provider.prefill_frame_execute_no_active_frame,
                    metal_snapshot.provider.prefill_frame_execute_invalid_contract,
                    metal_snapshot.provider.prefill_frame_execute_invalid_shape,
                    metal_snapshot.provider.prefill_frame_execute_missing_plan,
                    metal_snapshot.provider.prefill_frame_execute_plan_mismatch,
                    metal_snapshot.provider.prefill_frame_execute_output_hidden_set,
                },
            );
            print(
                "metal_quant_block_apply_ms: total={d} replace_span={d} attention_span={d} attention_prefix={d} gated_ffn={d} command_wait={d} gpu={d}\n",
                .{
                    @divTrunc(metal_snapshot.provider.compressed_block_apply_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_replace_span_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_attention_span_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_attention_prefix_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_gated_ffn_residual_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_command_wait_nanos, std.time.ns_per_ms),
                    @divTrunc(metal_snapshot.provider.compressed_block_gpu_nanos, std.time.ns_per_ms),
                },
            );
            print(
                "metal_gated_quantized_failures: span_update={d} span_attn={d} post_linear_fail={d} ffn_direct_ok={d} ffn_direct_fallback={d} ffn_backend_fallback={d} ffn_runtime_fail={d}\n",
                .{
                    metal_snapshot.provider.compressed_attention_residual_update_span_failures,
                    metal_snapshot.provider.compressed_attention_residual_attention_span_failures,
                    metal_snapshot.provider.compressed_attention_residual_post_linear_failures,
                    metal_snapshot.provider.quantized_gated_ffn_direct_successes,
                    metal_snapshot.provider.quantized_gated_ffn_direct_fallbacks,
                    metal_snapshot.provider.quantized_gated_ffn_backend_fallbacks,
                    metal_snapshot.provider.quantized_gated_ffn_runtime_failures,
                },
            );
            print(
                "metal_gemma_family: qkv_hits={d} qkv_fallbacks={d} attn_hits={d} attn_fallbacks={d} ffn_hits={d} ffn_fallbacks={d}\n",
                .{
                    gated_stats.gemma_fused_qkv_hits,
                    gated_stats.gemma_fused_qkv_fallbacks,
                    gated_stats.gemma_fused_attn_residual_hits,
                    gated_stats.gemma_fused_attn_residual_fallbacks,
                    gated_stats.gemma_fused_ffn_hits,
                    gated_stats.gemma_fused_ffn_fallbacks,
                },
            );
            print(
                "metal_gemma_runtime_residency: qkv_hits={d} qkv_fallbacks={d} o_proj_hits={d} o_proj_fallbacks={d} mlp_proj_hits={d} mlp_proj_fallbacks={d} attention_matmul_hits={d} attention_matmul_fallbacks={d} rms_norm_hits={d} rms_norm_fallbacks={d} softmax_hits={d} softmax_fallbacks={d} residual_add_hits={d} residual_add_fallbacks={d} elementwise_mul_hits={d} elementwise_mul_fallbacks={d}\n",
                .{
                    gated_stats.gemma_qkv_hits,
                    gated_stats.gemma_qkv_fallbacks,
                    gated_stats.gemma_o_proj_hits,
                    gated_stats.gemma_o_proj_fallbacks,
                    gated_stats.gemma_mlp_proj_hits,
                    gated_stats.gemma_mlp_proj_fallbacks,
                    gated_stats.gemma_attention_matmul_hits,
                    gated_stats.gemma_attention_matmul_fallbacks,
                    gated_stats.gemma_rms_norm_hits,
                    gated_stats.gemma_rms_norm_fallbacks,
                    gated_stats.gemma_softmax_hits,
                    gated_stats.gemma_softmax_fallbacks,
                    gated_stats.gemma_residual_add_hits,
                    gated_stats.gemma_residual_add_fallbacks,
                    gated_stats.gemma_elementwise_mul_hits,
                    gated_stats.gemma_elementwise_mul_fallbacks,
                },
            );
        }
    }
    if (opts.json_timing_path) |path| {
        const live_timing = generation.GenerationTimingMs{
            .prompt_format = 0,
            .tokenize = durationMillis(loaded_model_at, encoded_prompt_at),
            .runtime_prepare = durationMillis(encoded_prompt_at, warmed_runtime_at),
            .prefill = durationMillis(prefill_started_at, finished_prefill_at),
            .decode = durationMillis(finished_prefill_at, finished_generate_at),
            .total = durationMillis(started_at, finished_generate_at),
        };
        const live_result = generation.GenerationResult{
            .text = result_text,
            .token_ids = result_token_ids,
            .prompt_tokens = prompt_tokens,
            .tokens_used = result_token_ids.len,
            .finish_reason = finish_reason,
            .timing_ms = live_timing,
            .allocator = allocator,
        };
        const metal_stats: ?ops.BackendDebugTimingSnapshot = if (comptime build_options.enable_metal) blk: {
            if (model.session.backend() == .metal) break :blk runtime_model.debugTimingStats().backend;
            break :blk null;
        } else null;
        try writeJsonTiming(
            allocator,
            io,
            path,
            opts.model_dir,
            @tagName(model.session.backend()),
            &live_result,
            durationMillis(started_at, loaded_model_at),
            durationMillis(loaded_model_at, encoded_prompt_at),
            0,
            durationMillis(encoded_prompt_at, created_runtime_at),
            0,
            durationMillis(warmed_runtime_at, finished_generate_at),
            durationMillis(started_at, finished_generate_at),
            metal_stats,
            graph_generate_stats,
            null,
            null,
            null,
            null,
        );
    }
    return true;
}

const stableRawStreamEnd = @import("pipelines/gemma4_channels.zig").stableRawStreamEnd;

test "raw streaming retains incomplete tokenizer bytes and emits their completed character once" {
    try std.testing.expectEqual(@as(usize, 3), stableRawStreamEnd("LSM", 0));
    try std.testing.expectEqual(@as(usize, 3), stableRawStreamEnd("LSM��", 3));
    try std.testing.expectEqual(@as(usize, 3), stableRawStreamEnd("LSM\xe2\x82", 3));
    try std.testing.expectEqual(@as(usize, 6), stableRawStreamEnd("LSM€", 3));
    try std.testing.expectEqual(@as(usize, 7), stableRawStreamEnd("LSM�!", 3));
}

const CliStreamPrinter = struct {
    wrote_text: bool = false,
    first_delta_ns: u64 = 0,

    fn onToken(raw_ctx: *anyopaque, token_text: []const u8) bool {
        const self: *@This() = @ptrCast(@alignCast(raw_ctx));
        if (token_text.len > 0) {
            if (!self.wrote_text) self.first_delta_ns = platform.time.monotonicNs();
            print("{s}", .{token_text});
            self.wrote_text = true;
        }
        return true;
    }
};

fn generateWithOptionalStreaming(
    pipeline: anytype,
    messages: []const generation.Message,
    config: generation.GenerationConfig,
    stream: bool,
) !generation.GenerationResult {
    if (!stream) return pipeline.generate(messages, config);

    var stream_printer = CliStreamPrinter{};
    const started_ns = platform.time.monotonicNs();
    var result = try pipeline.generateStreaming(
        messages,
        config,
        @ptrCast(&stream_printer),
        CliStreamPrinter.onToken,
    );
    errdefer result.deinit();
    if (stream_printer.wrote_text) {
        if (result.timing_ms) |*timing| timing.first_delta = (stream_printer.first_delta_ns -| started_ns) / std.time.ns_per_ms;
    }
    if (!stream_printer.wrote_text and result.text.len > 0) {
        print("{s}", .{result.text});
    }
    print("\n", .{});
    return result;
}

fn serverGenerateRequest(opts: Options, messages: []const api.ChatMessage) api.GenerateRequest {
    const draft_requested = opts.draft_model != null;
    return .{
        .model = opts.model_dir,
        .messages = messages,
        .max_tokens = opts.max_tokens,
        .temperature = opts.temperature,
        .top_p = opts.top_p,
        .top_k = opts.top_k,
        .ignore_eos = if (opts.ignore_eos) true else null,
        .repetition_penalty = opts.repetition_penalty,
        .stream = if (opts.stream) true else null,
        .stream_options = if (opts.stream) .{ .include_usage = true } else null,
        .draft_model = opts.draft_model,
        .speculative_k = if (draft_requested) opts.speculative_k else null,
        .speculation_policy = if (draft_requested) opts.speculation_policy.name() else null,
        .speculation_calibration = if (draft_requested) opts.speculation_calibration.name() else null,
        .cache_dtype = opts.cache_dtype,
        .cache_compaction_ratio = opts.cache_compaction_ratio,
        .backend = generateBackendOverrideForChoice(opts.backend),
        .mode = serverGenerateModeName(opts),
        .compiled_target = serverGenerateCompiledTargetName(opts),
    };
}

fn serializeServerGenerateRequest(allocator: std.mem.Allocator, request: api.GenerateRequest) ![]u8 {
    return std.json.Stringify.valueAlloc(allocator, request, .{ .emit_null_optional_fields = false });
}

fn runServerGenerate(allocator: std.mem.Allocator, io: std.Io, opts: Options, quiet_errors: bool) !void {
    if (!serverGenerateSupportsOptions(opts)) {
        return error.UnsupportedServerGenerateOption;
    }

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    var http = httpx.Client.init(allocator, io_impl.io());
    defer http.deinit();

    const url = try generateEndpointUrl(allocator, opts.server_url.?);
    defer allocator.free(url);

    const messages = [_]api.ChatMessage{.{
        .role = .user,
        .content = .{ .string = opts.prompt },
    }};
    const request = serverGenerateRequest(opts, &messages);
    const body = try serializeServerGenerateRequest(allocator, request);
    defer allocator.free(body);

    if (opts.stream) {
        return try runServerGenerateStream(allocator, io, &http, url, body, opts, quiet_errors);
    }

    const started_at = std.Io.Timestamp.now(io, .awake);
    var resp = try http.post(url, .{ .json = body, .timeout_ms = 300_000 });
    defer resp.deinit();
    const finished_at = std.Io.Timestamp.now(io, .awake);
    if (!resp.ok()) {
        if (!quiet_errors) {
            if (resp.body) |payload| {
                print("server_error status={d} body={s}\n", .{ resp.status.code, payload });
            } else {
                print("server_error status={d}\n", .{resp.status.code});
            }
        }
        return error.GenerateRequestFailed;
    }
    const payload = resp.body orelse return error.EmptyResponse;
    var parsed = try std.json.parseFromSlice(api.GenerateResponse, allocator, payload, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const choice = if (parsed.value.choices.len > 0) parsed.value.choices[0] else return error.EmptyResponse;

    print("{s}\n", .{choice.message.content.valueOrNull() orelse ""});
    if (opts.print_finish_reason or opts.print_token_count) {
        if (opts.print_finish_reason) print("finish_reason={s}", .{@tagName(choice.finish_reason)});
        if (opts.print_token_count) {
            if (opts.print_finish_reason) print(" ", .{});
            if (parsed.value.usage) |usage| print("tokens={d}", .{usage.completion_tokens}) else print("tokens=unknown", .{});
        }
        print("\n", .{});
    }
    if (opts.print_timing) {
        const total_ms = durationMillis(started_at, finished_at);
        if (parsed.value.speculation.valueOrNull()) |status| {
            const summary = try formatServerSpeculationStatus(allocator, status);
            defer allocator.free(summary);
            print("{s}\n", .{summary});
        }
        if (parsed.value.usage) |usage| {
            const tokens_per_sec: f64 = if (total_ms > 0) @as(f64, @floatFromInt(usage.completion_tokens)) * 1000.0 / @as(f64, @floatFromInt(total_ms)) else 0;
            print("timing_ms: server_request={d} total={d} tokens_per_sec={d:.2}\n", .{ total_ms, total_ms, tokens_per_sec });
        } else print("timing_ms: server_request={d} total={d} tokens_per_sec=unknown\n", .{ total_ms, total_ms });
    }
}

fn generateBackendOverrideForChoice(choice: BackendChoice) ?api.ModelBackend {
    return switch (choice) {
        .auto => null,
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        .xla => .xla,
        .webgpu => .webgpu,
    };
}

const SseEventBoundary = struct {
    end: usize,
    delimiter_len: usize,
};

fn formatServerSpeculationStatus(allocator: std.mem.Allocator, status: api.GenerateSpeculationStatus) ![]u8 {
    return std.fmt.allocPrint(
        allocator,
        "speculation: policy={s} calibration={s} decision={s} disabled_reason={s}",
        .{ status.policy, status.calibration, status.decision, status.disabled_reason.valueOrNull() orelse "none" },
    );
}

pub const ServerGenerateSseWriter = struct {
    allocator: std.mem.Allocator,
    buffer: std.ArrayListUnmanaged(u8) = .empty,
    finish_reason: ?api.FinishReason = null,
    usage: ?api.GenerateUsage = null,
    speculation_summary: ?[]u8 = null,
    stream_error: bool = false,
    /// When set, streamed content deltas are also appended here so callers
    /// (chat) can retain the assistant reply for multi-turn history.
    capture: ?*std.ArrayListUnmanaged(u8) = null,
    reasoning_capture: ?*std.ArrayListUnmanaged(u8) = null,

    pub fn deinit(self: *@This()) void {
        self.buffer.deinit(self.allocator);
        if (self.speculation_summary) |summary| self.allocator.free(summary);
    }

    pub fn writeAll(self: *@This(), data: []const u8) !void {
        try self.buffer.appendSlice(self.allocator, data);
        try self.processCompleteEvents();
    }

    pub fn finish(self: *@This()) !void {
        try self.processCompleteEvents();
        if (std.mem.trim(u8, self.buffer.items, " \t\r\n").len != 0) return error.InvalidResponse;
    }

    fn processCompleteEvents(self: *@This()) !void {
        while (findSseEventBoundary(self.buffer.items)) |boundary| {
            try self.handleEvent(self.buffer.items[0..boundary.end]);
            const consumed = boundary.end + boundary.delimiter_len;
            const remaining = self.buffer.items[consumed..];
            std.mem.copyForwards(u8, self.buffer.items[0..remaining.len], remaining);
            self.buffer.shrinkRetainingCapacity(remaining.len);
        }
    }

    fn handleEvent(self: *@This(), raw_event: []const u8) !void {
        var event_name: ?[]const u8 = null;
        var data = std.ArrayListUnmanaged(u8).empty;
        defer data.deinit(self.allocator);

        var lines = std.mem.splitScalar(u8, raw_event, '\n');
        while (lines.next()) |raw_line| {
            const line = std.mem.trim(u8, raw_line, "\r");
            if (line.len == 0 or line[0] == ':') continue;
            if (std.mem.startsWith(u8, line, "event:")) {
                event_name = std.mem.trim(u8, line["event:".len..], " ");
            } else if (std.mem.startsWith(u8, line, "data:")) {
                var value = line["data:".len..];
                if (std.mem.startsWith(u8, value, " ")) value = value[1..];
                if (data.items.len > 0) try data.append(self.allocator, '\n');
                try data.appendSlice(self.allocator, value);
            }
        }

        if (data.items.len == 0) return;
        if (event_name) |name| {
            if (std.mem.eql(u8, name, "error")) {
                self.stream_error = true;
                print("server_stream_error={s}\n", .{data.items});
                return;
            }
        }
        if (std.mem.eql(u8, data.items, "[DONE]")) return;

        var parsed = try std.json.parseFromSlice(api.GenerateChunk, self.allocator, data.items, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.speculation.valueOrNull()) |status| {
            const summary = try formatServerSpeculationStatus(self.allocator, status);
            if (self.speculation_summary) |old| self.allocator.free(old);
            self.speculation_summary = summary;
        }
        if (parsed.value.usage.valueOrNull()) |usage| self.usage = usage;
        for (parsed.value.choices) |choice| {
            if (self.reasoning_capture) |capture| {
                if (choice.delta.reasoning_content.valueOrNull()) |text| try capture.appendSlice(self.allocator, text);
            }
            if (choice.delta.content.valueOrNull()) |content| {
                print("{s}", .{content});
                if (self.capture) |capture| {
                    try capture.appendSlice(self.allocator, content);
                }
            }
            if (choice.finish_reason) |finish_reason| {
                self.finish_reason = finish_reason;
            }
        }
    }
};

fn findSseEventBoundary(data: []const u8) ?SseEventBoundary {
    if (std.mem.indexOf(u8, data, "\n\n")) |idx| {
        return .{ .end = idx, .delimiter_len = 2 };
    }
    if (std.mem.indexOf(u8, data, "\r\n\r\n")) |idx| {
        return .{ .end = idx, .delimiter_len = 4 };
    }
    return null;
}

fn runServerGenerateStream(
    allocator: std.mem.Allocator,
    io: std.Io,
    http: *httpx.Client,
    url: []const u8,
    body: []const u8,
    opts: Options,
    quiet_errors: bool,
) !void {
    var stream_writer = ServerGenerateSseWriter{ .allocator = allocator };
    defer stream_writer.deinit();

    const headers = [_][2][]const u8{
        .{ "Accept", "text/event-stream" },
    };

    const started_at = std.Io.Timestamp.now(io, .awake);
    var resp = try http.requestToWriter(.POST, url, .{
        .json = body,
        .headers = &headers,
        .timeout_ms = 300_000,
    }, &stream_writer, null, null);
    defer resp.deinit();
    const finished_at = std.Io.Timestamp.now(io, .awake);

    if (!resp.ok()) {
        if (!quiet_errors) {
            if (stream_writer.buffer.items.len > 0) {
                print("server_error status={d} body={s}\n", .{ resp.status.code, stream_writer.buffer.items });
            } else {
                print("server_error status={d}\n", .{resp.status.code});
            }
        }
        return error.GenerateRequestFailed;
    }
    try stream_writer.finish();
    if (stream_writer.stream_error) return error.GenerateRequestFailed;

    print("\n", .{});
    if (opts.print_finish_reason or opts.print_token_count) {
        const finish_reason = if (stream_writer.finish_reason) |reason| @tagName(reason) else "unknown";
        const completion_tokens = if (stream_writer.usage) |usage|
            if (usage.completion_tokens >= 0) @as(?usize, @intCast(usage.completion_tokens)) else null
        else
            null;
        if (opts.print_finish_reason and opts.print_token_count) {
            if (completion_tokens) |tokens|
                print("finish_reason={s} tokens={d}\n", .{ finish_reason, tokens })
            else
                print("finish_reason={s} tokens=unavailable\n", .{finish_reason});
        } else if (opts.print_finish_reason) {
            print("finish_reason={s}\n", .{finish_reason});
        } else if (completion_tokens) |tokens| {
            print("tokens={d}\n", .{tokens});
        } else {
            print("tokens=unavailable\n", .{});
        }
    }
    if (opts.print_timing) {
        const total_ms = durationMillis(started_at, finished_at);
        if (stream_writer.speculation_summary) |summary| print("{s}\n", .{summary});
        if (stream_writer.usage) |usage| {
            const tokens_per_sec: f64 = if (total_ms > 0 and usage.completion_tokens >= 0)
                @as(f64, @floatFromInt(usage.completion_tokens)) * 1000.0 / @as(f64, @floatFromInt(total_ms))
            else
                0;
            print("timing_ms: server_request={d} total={d} tokens_per_sec={d:.2}\n", .{ total_ms, total_ms, tokens_per_sec });
        } else {
            print("timing_ms: server_request={d} total={d}\n", .{ total_ms, total_ms });
        }
    }
}

fn requireWarmServer(opts: Options) bool {
    return opts.require_server or platform.env.getenvBool("ANTFLY_INFERENCE_REQUIRE_WARM_SERVER");
}

fn defaultServerModelName(model_dir: []const u8) ?[]const u8 {
    const home = platform.env.getenv("HOME") orelse return null;
    return stripDefaultModelsDir(home, model_dir);
}

fn stripDefaultModelsDir(home: []const u8, model_dir: []const u8) ?[]const u8 {
    const marker = "/.antfly/inference/models/";
    if (!std.mem.startsWith(u8, model_dir, home)) return null;
    const rest = model_dir[home.len..];
    if (!std.mem.startsWith(u8, rest, marker)) return null;
    const model_name = rest[marker.len..];
    if (model_name.len == 0) return null;
    return model_name;
}

fn serverGenerateSupportsOptions(opts: Options) bool {
    return !opts.prompt_lookup and opts.video_path == null and opts.image_count == 0 and
        opts.audio_count == 0 and
        !opts.raw_prompt and
        !opts.no_bos and
        !opts.raw_decode_bench and
        !opts.no_chat_template and
        (opts.draft_model != null or opts.speculation_policy == .auto) and
        (opts.draft_model != null or opts.speculation_calibration == .none) and
        !opts.debug_mtp and
        !opts.debug_gemma4_target and
        !opts.disable_gemma_embedding_scale and
        opts.prefill_chunk_size == 0 and
        opts.host_budget_mb == 0 and
        opts.backend_budget_mb == 0 and
        opts.combined_budget_mb == 0 and
        opts.kv_budget_mb == 0 and
        opts.scratch_budget_mb == 0 and
        !opts.a4b_options_explicit and
        opts.artifact_dir == null and
        opts.json_timing_path == null and
        !hasLocalKernelJitOptions(opts) and
        !opts.print_token_ids and
        !opts.print_prompt_token_ids and
        !opts.print_prompt and
        !opts.print_chat_template_status;
}

fn compiledTargetName(target: CompiledTarget) []const u8 {
    return switch (target) {
        .partitioned => "partitioned",
        .whole_model => "whole-model",
    };
}

fn serverGenerateModeName(opts: Options) ?[]const u8 {
    if (opts.mode) |mode| return @tagName(mode);
    if (opts.backend == .metal) return @tagName(ExecutionMode.compiled);
    return null;
}

fn serverGenerateCompiledTargetName(opts: Options) ?[]const u8 {
    if (opts.compiled_target) |target| return compiledTargetName(target);
    if (opts.backend == .metal and (opts.mode == null or opts.mode.? != .eager)) return compiledTargetName(.whole_model);
    return null;
}

pub fn generateEndpointUrl(allocator: std.mem.Allocator, server_url: []const u8) ![]u8 {
    const root = trimRightSlash(server_url);
    if (std.mem.endsWith(u8, root, "/ai/v1")) {
        return try std.fmt.allocPrint(allocator, "{s}/generate", .{root});
    }
    return try std.fmt.allocPrint(allocator, "{s}/ai/v1/generate", .{root});
}

fn trimRightSlash(value: []const u8) []const u8 {
    var end = value.len;
    while (end > 0 and value[end - 1] == '/') : (end -= 1) {}
    return value[0..end];
}

fn validateDraftTokenizerCompatibility(
    target_tokenizer: tokenizer_mod.Tokenizer,
    draft_tokenizer: tokenizer_mod.Tokenizer,
    target_cfg: @import("models/gpt.zig").Config,
    draft_cfg: @import("models/gpt.zig").Config,
) !void {
    if (draft_cfg.gemma4_mtp_assistant) {
        if (draft_tokenizer.vocabSize() != target_tokenizer.vocabSize() or
            draft_cfg.vocab_size != target_cfg.vocab_size)
        {
            return error.IncompatibleDraftTokenizer;
        }
        return;
    }
    const target_special = target_tokenizer.specialTokens();
    const draft_special = draft_tokenizer.specialTokens();
    if (draft_tokenizer.vocabSize() != target_tokenizer.vocabSize() or
        draft_cfg.vocab_size != target_cfg.vocab_size or
        draft_special.cls_id != target_special.cls_id or
        draft_special.sep_id != target_special.sep_id or
        draft_special.pad_id != target_special.pad_id or
        draft_special.unk_id != target_special.unk_id)
    {
        return error.IncompatibleDraftTokenizer;
    }
}

fn parseArgs(args: []const []const u8) !Options {
    if (args.len < 2) {
        printUsage();
        return error.InvalidArguments;
    }

    var opts = Options{
        .model_dir = args[0],
        .prompt = if (std.mem.eql(u8, args[1], "--prompt-file")) "" else args[1],
    };

    var i: usize = if (std.mem.eql(u8, args[1], "--prompt-file")) 1 else 2;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--prompt-file")) {
            i += 1;
            if (i >= args.len or args[i].len == 0) return error.MissingPromptFile;
            if (opts.prompt_file != null or opts.prompt.len != 0) return error.ConflictingPromptSources;
            opts.prompt_file = args[i];
        } else if (std.mem.eql(u8, arg, "--backend")) {
            i += 1;
            if (i >= args.len) return error.MissingBackendValue;
            opts.backend = parseBackendChoice(args[i]) orelse return error.InvalidBackend;
        } else if (std.mem.eql(u8, arg, "--artifact-dir")) {
            i += 1;
            if (i >= args.len) return error.MissingArtifactDir;
            opts.artifact_dir = args[i];
        } else if (std.mem.eql(u8, arg, "--mode")) {
            i += 1;
            if (i >= args.len) return error.MissingMode;
            opts.mode = parseExecutionMode(args[i]) orelse return error.InvalidMode;
        } else if (std.mem.startsWith(u8, arg, "--mode=")) {
            opts.mode = parseExecutionMode(arg["--mode=".len..]) orelse return error.InvalidMode;
        } else if (std.mem.eql(u8, arg, "--compiled-target")) {
            i += 1;
            if (i >= args.len) return error.MissingCompiledTarget;
            opts.compiled_target = parseCompiledTarget(args[i]) orelse return error.InvalidCompiledTarget;
        } else if (std.mem.startsWith(u8, arg, "--compiled-target=")) {
            opts.compiled_target = parseCompiledTarget(arg["--compiled-target=".len..]) orelse return error.InvalidCompiledTarget;
        } else if (std.mem.eql(u8, arg, "--max-tokens")) {
            i += 1;
            if (i >= args.len) return error.MissingMaxTokens;
            opts.max_tokens = try std.fmt.parseInt(i32, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--temperature")) {
            i += 1;
            if (i >= args.len) return error.MissingTemperature;
            opts.temperature = try std.fmt.parseFloat(f32, args[i]);
        } else if (std.mem.eql(u8, arg, "--top-p")) {
            i += 1;
            if (i >= args.len) return error.MissingTopP;
            opts.top_p = try std.fmt.parseFloat(f32, args[i]);
        } else if (std.mem.eql(u8, arg, "--top-k")) {
            i += 1;
            if (i >= args.len) return error.MissingTopK;
            opts.top_k = try std.fmt.parseInt(i32, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--repetition-penalty")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.repetition_penalty = try std.fmt.parseFloat(f32, args[i]);
        } else if (std.mem.eql(u8, arg, "--a4b-text-device-kv")) {
            opts.stage_device_kv = .text;
        } else if (std.mem.eql(u8, arg, "--a4b-media-device-kv")) {
            opts.stage_device_kv = .media;
        } else if (std.mem.eql(u8, arg, "--a4b-stage-forwarded-prompt")) {
            opts.stage_forwarded_prompt = true;
        } else if (std.mem.eql(u8, arg, "--a4b-stage-expected-gguf")) {
            i += 1;
            if (i >= args.len or args[i].len == 0) return error.InvalidArguments;
            opts.stage_expected_gguf = args[i];
        } else if (std.mem.eql(u8, arg, "--prefill-chunk-size")) {
            i += 1;
            if (i >= args.len) return error.MissingPrefillChunkSize;
            opts.prefill_chunk_size = try std.fmt.parseInt(usize, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--draft-model")) {
            i += 1;
            if (i >= args.len) return error.MissingDraftModel;
            opts.draft_model = args[i];
        } else if (std.mem.eql(u8, arg, "--prompt-lookup")) {
            opts.prompt_lookup = true;
        } else if (std.mem.eql(u8, arg, "--speculative-k")) {
            i += 1;
            if (i >= args.len) return error.MissingSpeculativeK;
            opts.speculative_k = try std.fmt.parseInt(u32, args[i], 10);
            if (opts.speculative_k == 0 or opts.speculative_k > runtime.tier.memory.generation_max_speculative_k) {
                return error.InvalidSpeculativeK;
            }
        } else if (std.mem.eql(u8, arg, "--speculation-plain-first")) {
            opts.speculation_plain_first = true;
        } else if (std.mem.eql(u8, arg, "--speculation-unpipelined")) {
            opts.speculation_unpipelined = true;
        } else if (std.mem.eql(u8, arg, "--speculation-policy")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.speculation_policy = generation.parseSpeculationPolicy(args[i]) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--speculation-calibration")) {
            i += 1;
            if (i >= args.len) return error.InvalidArguments;
            opts.speculation_calibration = generation.parseSpeculationCalibration(args[i]) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--video")) {
            i += 1;
            if (i >= args.len) return error.MissingVideoPath;
            if (opts.video_path != null) return error.VideoLimitExceeded;
            opts.video_path = args[i];
        } else if (std.mem.eql(u8, arg, "--image")) {
            i += 1;
            if (i >= args.len) return error.MissingImagePath;
            if (opts.image_count >= opts.image_paths.len) return error.TooManyImages;
            opts.image_paths[opts.image_count] = args[i];
            opts.image_count += 1;
        } else if (std.mem.eql(u8, arg, "--audio")) {
            i += 1;
            if (i >= args.len) return error.MissingAudioPath;
            if (opts.audio_count >= opts.audio_paths.len) return error.TooManyAudioInputs;
            opts.audio_paths[opts.audio_count] = args[i];
            opts.audio_count += 1;
        } else if (std.mem.eql(u8, arg, "--no-chat-template")) {
            opts.no_chat_template = true;
        } else if (std.mem.eql(u8, arg, "--enable-thinking")) {
            opts.enable_thinking = true;
        } else if (std.mem.eql(u8, arg, "--disable-thinking")) {
            opts.enable_thinking = false;
        } else if (std.mem.eql(u8, arg, "--print-finish-reason")) {
            opts.print_finish_reason = true;
        } else if (std.mem.eql(u8, arg, "--print-token-count")) {
            opts.print_token_count = true;
        } else if (std.mem.eql(u8, arg, "--print-token-ids")) {
            opts.print_token_ids = true;
        } else if (std.mem.eql(u8, arg, "--print-prompt-token-ids")) {
            opts.print_prompt_token_ids = true;
        } else if (std.mem.eql(u8, arg, "--print-prompt")) {
            opts.print_prompt = true;
        } else if (std.mem.eql(u8, arg, "--print-chat-template-status")) {
            opts.print_chat_template_status = true;
        } else if (std.mem.eql(u8, arg, "--print-timing")) {
            opts.print_timing = true;
        } else if (std.mem.eql(u8, arg, "--stream")) {
            opts.stream = true;
        } else if (std.mem.eql(u8, arg, "--json-timing")) {
            i += 1;
            if (i >= args.len) return error.MissingJsonTimingPath;
            opts.json_timing_path = args[i];
        } else if (std.mem.eql(u8, arg, "--qwen3vl-parity-json")) {
            i += 1;
            if (i >= args.len) return error.MissingQwen3VlParityJsonPath;
            opts.qwen3vl_parity_json_path = args[i];
        } else if (std.mem.eql(u8, arg, "--qwen3vl-parity-patch-f32le")) {
            i += 1;
            if (i >= args.len) return error.MissingQwen3VlParityPatchPath;
            opts.qwen3vl_parity_patch_path = args[i];
        } else if (std.mem.eql(u8, arg, "--qwen3vl-parity-logits-f32le")) {
            i += 1;
            if (i >= args.len) return error.MissingQwen3VlParityLogitsPath;
            opts.qwen3vl_parity_logits_path = args[i];
        } else if (std.mem.eql(u8, arg, kernel_jit_profile_output.cli_flag)) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitProfileOut;
            try kernel_jit_profile_output.validateOutputPath(args[i]);
            opts.kernel_jit_profile_out = args[i];
        } else if (std.mem.eql(u8, arg, "--kernel-jit-draft-profile-out")) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitDraftProfileOut;
            try kernel_jit_profile_output.validateOutputPath(args[i]);
            opts.kernel_jit_draft_profile_out = args[i];
            opts.kernel_jit_options_explicit = true;
        } else if (std.mem.eql(u8, arg, "--kernel-jit-mode")) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitMode;
            opts.kernel_jit.mode = std.meta.stringToEnum(kernel_jit.Mode, args[i]) orelse return error.InvalidKernelJitMode;
            opts.kernel_jit_options_explicit = true;
            opts.kernel_jit_mode_explicit = true;
        } else if (std.mem.eql(u8, arg, kernel_jit_profile_output.qualified_profile_cli_flag)) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitQualifiedProfile;
            kernel_jit_profile_output.validateOutputPath(args[i]) catch return error.InvalidKernelJitQualifiedProfilePath;
            opts.kernel_jit.qualified_profile_path = args[i];
            opts.kernel_jit_options_explicit = true;
        } else if (std.mem.eql(u8, arg, "--kernel-jit-draft-qualified-profile")) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitDraftQualifiedProfile;
            kernel_jit_profile_output.validateOutputPath(args[i]) catch return error.InvalidKernelJitQualifiedProfilePath;
            opts.kernel_jit_draft_qualified_profile = args[i];
            opts.kernel_jit_options_explicit = true;
        } else if (std.mem.eql(u8, arg, "--kernel-jit-cache-dir")) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitCacheDir;
            opts.kernel_jit.cache_dir = args[i];
            opts.kernel_jit_options_explicit = true;
        } else if (std.mem.eql(u8, arg, "--kernel-jit-max-cache-mb")) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitMaxCacheMb;
            opts.kernel_jit.max_cache_bytes_mb = try std.fmt.parseInt(usize, args[i], 10);
            opts.kernel_jit_options_explicit = true;
        } else if (std.mem.eql(u8, arg, "--kernel-jit-preload-budget-ms")) {
            i += 1;
            if (i >= args.len) return error.MissingKernelJitPreloadBudgetMs;
            opts.kernel_jit.preload_budget_ms = try std.fmt.parseInt(u64, args[i], 10);
            opts.kernel_jit_options_explicit = true;
        } else if (std.mem.eql(u8, arg, "--debug-mtp")) {
            opts.debug_mtp = true;
        } else if (std.mem.eql(u8, arg, "--debug-gemma4-target")) {
            opts.debug_gemma4_target = true;
        } else if (std.mem.eql(u8, arg, "--disable-gemma-embedding-scale")) {
            opts.disable_gemma_embedding_scale = true;
        } else if (std.mem.eql(u8, arg, "--raw-prompt")) {
            opts.raw_prompt = true;
        } else if (std.mem.eql(u8, arg, "--no-bos")) {
            opts.no_bos = true;
        } else if (std.mem.eql(u8, arg, "--raw-decode-bench")) {
            opts.raw_decode_bench = true;
        } else if (std.mem.eql(u8, arg, "--ignore-eos")) {
            opts.ignore_eos = true;
        } else if (std.mem.eql(u8, arg, "--cache-dtype")) {
            i += 1;
            if (i >= args.len) return error.MissingCacheDtype;
            opts.cache_dtype = args[i];
        } else if (std.mem.eql(u8, arg, "--cache-compaction-ratio")) {
            i += 1;
            if (i >= args.len) return error.MissingCacheCompactionRatio;
            opts.cache_compaction_ratio = try std.fmt.parseFloat(f32, args[i]);
        } else if (std.mem.eql(u8, arg, "--host-budget-mb")) {
            i += 1;
            if (i >= args.len) return error.MissingHostBudget;
            opts.host_budget_mb = try std.fmt.parseInt(usize, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--backend-budget-mb")) {
            i += 1;
            if (i >= args.len) return error.MissingBackendBudget;
            opts.backend_budget_mb = try std.fmt.parseInt(usize, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--combined-budget-mb")) {
            i += 1;
            if (i >= args.len) return error.MissingCombinedBudget;
            opts.combined_budget_mb = try std.fmt.parseInt(usize, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--kv-budget-mb")) {
            i += 1;
            if (i >= args.len) return error.MissingKvBudget;
            opts.kv_budget_mb = try std.fmt.parseInt(usize, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--scratch-budget-mb")) {
            i += 1;
            if (i >= args.len) return error.MissingScratchBudget;
            opts.scratch_budget_mb = try std.fmt.parseInt(usize, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--server")) {
            i += 1;
            if (i >= args.len) return error.MissingServerUrl;
            opts.server_url = args[i];
        } else if (std.mem.eql(u8, arg, "--require-server")) {
            opts.require_server = true;
        } else {
            printUsage();
            return error.InvalidArguments;
        }
    }
    try applyA4bEnvironment(&opts);
    if (opts.prompt_lookup and opts.draft_model != null) return error.ConflictingDraftSources;
    if (opts.prompt_lookup and (opts.raw_decode_bench or opts.pipeline_stage != null)) return error.InvalidArguments;
    return opts;
}

/// Gemma 4 A4B's load and envelope knobs are qualification controls, not
/// user options: `ANTFLY_A4B_RESIDENCY` (auto|streamed|resident),
/// `ANTFLY_A4B_MEMORY_BUDGET_MB`, `ANTFLY_A4B_KV_BUDGET_MB`,
/// `ANTFLY_A4B_SCRATCH_RESERVE_MB`, `ANTFLY_A4B_LOAD_STRATEGY`,
/// `ANTFLY_A4B_LOAD_WORKERS`, `ANTFLY_A4B_LOAD_STAGING_MB`,
/// `ANTFLY_A4B_PREPARED_PACK`, `ANTFLY_A4B_DROP_HOST_CACHE_AFTER_LOAD`, and the
/// debugging split `ANTFLY_A4B_PIPELINE_STAGE=BEGIN:END`. Without them the
/// backend sizes the envelope (CUDA from device memory, Metal from system
/// memory), and the long-prefill lane runs wherever it qualifies.
fn applyA4bEnvironment(opts: *Options) !void {
    const env = platform.env;
    if (env.getenv("ANTFLY_A4B_RESIDENCY")) |value| {
        opts.a4b_residency_mode = std.meta.stringToEnum(ops.A4bResidencyMode, value) orelse return error.InvalidA4bResidencyMode;
        opts.a4b_options_explicit = true;
    }
    inline for (.{
        .{ "ANTFLY_A4B_MEMORY_BUDGET_MB", "a4b_memory_budget_mb" },
        .{ "ANTFLY_A4B_KV_BUDGET_MB", "a4b_kv_budget_mb" },
        .{ "ANTFLY_A4B_SCRATCH_RESERVE_MB", "a4b_scratch_reserve_mb" },
        .{ "ANTFLY_A4B_LOAD_STAGING_MB", "a4b_load_staging_mb" },
        .{ "ANTFLY_A4B_LOAD_WORKERS", "a4b_load_workers" },
    }) |entry| if (env.getenv(entry[0])) |value| {
        @field(opts, entry[1]) = try std.fmt.parseInt(@FieldType(Options, entry[1]), value, 10);
        opts.a4b_options_explicit = true;
    };
    if (env.getenv("ANTFLY_A4B_LOAD_STRATEGY")) |value| {
        opts.a4b_load_strategy = std.meta.stringToEnum(ops.A4bLoadStrategy, value) orelse return error.InvalidA4bLoadStrategy;
        opts.a4b_options_explicit = true;
    }
    if (env.getenv("ANTFLY_A4B_PREPARED_PACK")) |value| {
        opts.a4b_prepared_pack = std.meta.stringToEnum(ops.A4bPreparedPackMode, value) orelse return error.InvalidA4bPreparedPackMode;
        opts.a4b_options_explicit = true;
    }
    if (env.getenvBool("ANTFLY_A4B_DROP_HOST_CACHE_AFTER_LOAD")) {
        opts.a4b_drop_host_cache_after_load = true;
        opts.a4b_options_explicit = true;
    }
    if (env.getenv("ANTFLY_A4B_PIPELINE_STAGE")) |value| {
        const split = std.mem.indexOfScalar(u8, value, ':') orelse return error.InvalidArguments;
        opts.pipeline_stage = .{ try std.fmt.parseInt(u16, value[0..split], 10), try std.fmt.parseInt(u16, value[split + 1 ..], 10) };
    }
}

/// Resident placement, asked for or the default where every expert fits
/// (Metal: 32 GiB of system memory with live room for the resident envelope,
/// as `metalA4bResidentDefault`).
fn a4bResidentRequested(opts: Options) bool {
    return switch (opts.a4b_residency_mode) {
        .resident => true,
        .streamed => false,
        .auto => opts.backend == .metal and opts.a4b_memory_budget_mb == 0 and
            @import("graph/backend_contracts.zig").metalA4bResidentDefault(std.process.totalSystemMemory() catch 0),
    };
}

fn parseBackendChoice(value: []const u8) ?BackendChoice {
    return native_backend_choice.parse(value);
}

fn parseExecutionMode(value: []const u8) ?ExecutionMode {
    if (std.mem.eql(u8, value, "eager")) return .eager;
    if (std.mem.eql(u8, value, "compiled")) return .compiled;
    return null;
}

fn parseCompiledTarget(value: []const u8) ?CompiledTarget {
    if (std.mem.eql(u8, value, "partitioned")) return .partitioned;
    if (std.mem.eql(u8, value, "whole-model")) return .whole_model;
    if (std.mem.eql(u8, value, "whole_model")) return .whole_model;
    return null;
}

fn printBudgetExceeded(
    session: backends.Session,
    run_budget: *const runtime.tier.memory.RunBudget,
) void {
    var buf: [512]u8 = undefined;
    const msg = session_factory.memoryBudgetExceededDetail(session, run_budget, &buf) catch {
        print("memory budget exceeded\n", .{});
        return;
    };
    print("{s}\n", .{msg});
}

fn printSpeculativeStats(result: *const generation.GenerationResult) void {
    const stats = result.speculative orelse return;
    if (std.mem.eql(u8, stats.draft_source, "prompt_lookup")) {
        print("prompt_lookup attempts={d} hits={d} lookup_ns={d} verification_ns={d} fallback={s}\n", .{ stats.lookup_attempts, stats.lookup_hits, stats.lookup_ns, stats.verification_ns, stats.fallback_reason orelse "none" });
    }
    print(
        "speculative: policy={s} calibration={s} decision={s} rounds={d} drafted={d} matched={d} rejected={d} accepted={d} corrections={d} bonus={d} adaptive_fallbacks={d} planned_plain={d} planned_pipeline={d}/{d} mtp_enabled={} mtp_graph_replay={s} mtp_acceptance_permille={d} mtp_acceptance_gate_fallbacks={d}",
        .{
            stats.speculation_policy.name(),
            stats.speculation_calibration.name(),
            stats.speculation_policy_decision.name(),
            stats.rounds,
            stats.drafted_tokens,
            stats.matched_draft_tokens,
            stats.rejectedDraftTokens(),
            stats.accepted_tokens,
            stats.correction_tokens,
            stats.bonus_tokens,
            stats.adaptive_fallbacks,
            stats.planned_plain_tokens,
            stats.planned_pipeline_hits,
            stats.planned_pipeline_hits + stats.planned_pipeline_misses,
            stats.mtp_enabled,
            stats.mtp_graph_replay_status,
            stats.acceptancePermille(),
            stats.mtp_acceptance_gate_fallbacks,
        },
    );
    if (stats.mtp_disabled_reason) |reason| {
        print(" mtp_disabled_reason={s}", .{reason});
    }
    print("\n", .{});
    const profile = stats.mtp_profile;
    if (profile.enabled) {
        print(
            "mtp_profile: sync={} draft_steps={d} resident_draft_steps={d} host_draft_steps={d} target_verify_calls={d} target_verify_rows={d} target_verify_argmax_calls={d} target_verify_argmax_rows={d} target_verify_argmax_batched_calls={d} target_verify_argmax_syncs={d} dedicated_runtime_hits={d} dedicated_runtime_fallbacks={d} device_verify_commit_hits={d} device_verify_commit_fallbacks={d} device_verify_commit_result_downloads={d} target_choice_downloads={d} commit_forwards_required={d} commit_forwards_avoided={d} accepted_hidden_reuse_rows={d} activation_copies={d} materializations={d} hidden_only_materializations={d} hidden_only_fallbacks={d} correction_materializations={d} bonus_materializations={d} deferred_materializations={d} pending_flushes={d} bonus_skips={d} fallback_calls={d}",
            .{
                profile.sync_enabled,
                profile.draft_steps,
                profile.resident_draft_steps,
                profile.host_draft_steps,
                profile.target_verify_calls,
                profile.target_verify_rows,
                profile.target_verify_argmax_calls,
                profile.target_verify_argmax_rows,
                profile.target_verify_argmax_batched_calls,
                profile.target_verify_argmax_syncs,
                profile.dedicated_runtime_hits,
                profile.dedicated_runtime_fallbacks,
                profile.device_verify_commit_hits,
                profile.device_verify_commit_fallbacks,
                profile.device_verify_commit_result_downloads,
                profile.target_choice_downloads,
                profile.commit_forwards_required,
                profile.commit_forwards_avoided,
                profile.accepted_hidden_reuse_rows,
                profile.activation_copies,
                profile.materializations,
                profile.materialization_hidden_only_hits,
                profile.materialization_hidden_only_fallbacks,
                profile.correction_materializations,
                profile.bonus_materializations,
                profile.deferred_materializations,
                profile.pending_flushes,
                profile.bonus_skips,
                profile.fallback_calls,
            },
        );
        print(
            " draft_embed_cache_hits={d} draft_embed_cache_misses={d} draft_embed_cache_inserts={d} draft_embed_cache_evictions={d} draft_embed_cache_disabled={d} draft_embedding_cross_copies={d} draft_ms={d} draft_embedding_ms={d} draft_concat_ms={d} draft_preprojection_ms={d} draft_assistant_ms={d} draft_postprojection_ms={d} draft_argmax_ms={d} draft_lm_head_ms={d} draft_selection_ms={d} verify_ms={d} activation_copy_ms={d} materialization_ms={d} fallback_ms={d}\n",
            .{
                profile.draft_embedding_cache_hits,
                profile.draft_embedding_cache_misses,
                profile.draft_embedding_cache_inserts,
                profile.draft_embedding_cache_evictions,
                profile.draft_embedding_cache_disabled,
                profile.draft_target_embedding_cross_copies,
                profile.draft_token_ns / std.time.ns_per_ms,
                profile.draft_target_embedding_ns / std.time.ns_per_ms,
                profile.draft_concat_ns / std.time.ns_per_ms,
                profile.draft_preprojection_ns / std.time.ns_per_ms,
                profile.draft_assistant_ns / std.time.ns_per_ms,
                profile.draft_postprojection_ns / std.time.ns_per_ms,
                profile.draft_argmax_ns / std.time.ns_per_ms,
                profile.draft_lm_head_ns / std.time.ns_per_ms,
                profile.draft_selection_ns / std.time.ns_per_ms,
                profile.target_verify_ns / std.time.ns_per_ms,
                profile.activation_copy_ns / std.time.ns_per_ms,
                profile.materialization_ns / std.time.ns_per_ms,
                profile.fallback_ns / std.time.ns_per_ms,
            },
        );
    }
    const quality = stats.mtp_quality;
    if (stats.mtp_enabled and quality.mismatches > 0) {
        print(
            "mtp_quality: mismatches={d} with_assistant_logits={d} target_in_assistant_top2={d} target_in_assistant_top4={d} target_in_assistant_top8={d} draft_in_target_top2={d} format_or_control_misses={d} near_tie_misses={d} confident_misses={d} avg_assistant_target_margin={d:.6}\n",
            .{
                quality.mismatches,
                quality.mismatches_with_assistant_logits,
                quality.target_in_assistant_top2,
                quality.target_in_assistant_top4,
                quality.target_in_assistant_top8,
                quality.draft_in_target_top2,
                quality.format_or_control_misses,
                quality.near_tie_misses,
                quality.confident_misses,
                quality.averageAssistantTargetMargin(),
            },
        );
    }
}

fn printGemma4TargetDebug(
    cb: *const ops.ComputeBackend,
    tokenizer: tokenizer_mod.Tokenizer,
    manifest: manifest_mod.ModelManifest,
    cfg: gpt_mod.Config,
    prompt_ids: []const i32,
) !void {
    const special = tokenizer.specialTokens();
    print(
        "gemma4_target_debug: family={s} hidden={d} layers={d} heads={d} kv_heads={d} global_kv_heads={d} head_dim={d} global_head_dim={d} sliding_window={d} sliding_pattern={d} kv_shared_layers={d} ple_hidden={d} attention_k_eq_v={} rope_theta={d:.6} rope_local_theta={d:.6} rope_partial_factor={d:.6} rope_dim_override={d} final_logit_softcap={d:.6} embedding_scale={d:.6} weight_tying={} norm_offset={d:.6}\n",
        .{
            @tagName(cfg.family),
            cfg.hidden_size,
            cfg.num_hidden_layers,
            cfg.num_attention_heads,
            cfg.num_key_value_heads,
            cfg.num_global_key_value_heads,
            cfg.attention_head_dim,
            cfg.global_head_dim,
            cfg.sliding_window,
            cfg.sliding_window_pattern,
            cfg.num_kv_shared_layers,
            cfg.ple_hidden_size,
            cfg.attention_k_eq_v,
            cfg.rope_theta,
            cfg.rope_local_theta,
            cfg.rope_partial_factor,
            cfg.rope_dim_override,
            cfg.final_logit_softcapping,
            cfg.tokenEmbeddingScale(),
            cfg.weight_tying,
            cfg.norm_weight_offset,
        },
    );
    print(
        "gemma4_tokenizer_debug: vocab={d} bos={d} eos={d} pad={d} unk={d} manifest_bos={s} manifest_eos={s} manifest_pad={s} add_bos={} add_eos={}\n",
        .{
            tokenizer.vocabSize(),
            special.cls_id,
            special.sep_id,
            special.pad_id,
            special.unk_id,
            manifest.bos_token,
            manifest.eos_token,
            manifest.pad_token,
            manifest.add_bos_token,
            manifest.add_eos_token,
        },
    );
    print("gemma4_prompt_debug: tokens={d} ids", .{prompt_ids.len});
    for (prompt_ids[0..@min(prompt_ids.len, 48)]) |id| print(" {d}", .{id});
    if (prompt_ids.len > 48) print(" ...", .{});
    print("\n", .{});

    print(
        "gemma4_weight_debug: raw_token_embd={} model_token_embd={} raw_output={} lm_head={} raw_output_norm={} model_norm={}\n",
        .{
            try backendHasWeight(cb, "token_embd.weight"),
            try backendHasWeight(cb, "model.embed_tokens.weight"),
            try backendHasWeight(cb, "output.weight"),
            try backendHasWeight(cb, "lm_head.weight"),
            try backendHasWeight(cb, "output_norm.weight"),
            try backendHasWeight(cb, "model.norm.weight"),
        },
    );
    try printDebugWeightSample(cb, cfg, "model.norm.weight");
    try printDebugWeightSample(cb, cfg, "model.layers.0.input_layernorm.weight");
    try printDebugWeightSample(cb, cfg, "model.layers.0.post_attention_layernorm.weight");
    try printDebugWeightSample(cb, cfg, "model.layers.0.pre_feedforward_layernorm.weight");
    try printDebugWeightSample(cb, cfg, "model.layers.0.post_feedforward_layernorm.weight");
    try printDebugWeightSample(cb, cfg, "model.layers.0.self_attn.q_norm.weight");
    try printDebugWeightSample(cb, cfg, "model.layers.0.self_attn.k_norm.weight");

    const layer_samples = [_]usize{ 0, 1, 4, 5, 6, 47 };
    for (layer_samples) |layer| {
        if (layer >= cfg.num_hidden_layers) continue;
        print(
            "gemma4_layer_debug: layer={d} sliding={} shared_tail={} donor={?} kv_heads={d} head_dim={d} rope_dim={d} rope_freq_dim={d} omits_v={}\n",
            .{
                layer,
                cfg.layerUsesSlidingAttention(layer),
                cfg.layerSharesKv(layer),
                cfg.kvDonorLayerIndex(layer),
                cfg.effectiveKVHeadsForLayer(layer),
                cfg.effectiveHeadDimForLayer(layer),
                cfg.layerRopeDim(layer),
                cfg.layerRopeFrequencyDim(layer),
                cfg.layerOmitsVProj(layer),
            },
        );
    }
}

fn backendHasWeight(cb: *const ops.ComputeBackend, name: []const u8) !bool {
    const weight = cb.getWeight(name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => return false,
        else => return err,
    };
    cb.free(weight);
    return true;
}

fn printDebugWeightSample(cb: *const ops.ComputeBackend, cfg: gpt_mod.Config, name: []const u8) !void {
    const weight = gpt_arch.getModelWeight(cb, cfg, name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => {
            print("gemma4_weight_sample: {s} missing\n", .{name});
            return;
        },
        else => return err,
    };
    defer cb.free(weight);
    const values = try cb.toFloat32(weight, std.heap.page_allocator);
    defer std.heap.page_allocator.free(values);
    print("gemma4_weight_sample: {s} len={d} first", .{ name, values.len });
    for (values[0..@min(values.len, 8)]) |value| print(" {d:.6}", .{value});
    print("\n", .{});
}

fn configureBackendPreference(session_manager: *backends.SessionManager, choice: BackendChoice) void {
    native_backend_choice.configureSessionPreference(session_manager, choice);
}

fn a4bInferenceRequest(opts: Options) ?ops.A4bInferenceRequest {
    if (!opts.a4b_options_explicit) return null;
    return .{
        .residency_mode = opts.a4b_residency_mode,
        .memory_budget_mb = opts.a4b_memory_budget_mb,
        .kv_budget_mb = opts.a4b_kv_budget_mb,
        .scratch_reserve_mb = opts.a4b_scratch_reserve_mb,
        .load_strategy = opts.a4b_load_strategy,
        .load_workers = opts.a4b_load_workers,
        .load_staging_mb = opts.a4b_load_staging_mb,
        .prepared_pack = opts.a4b_prepared_pack,
        .drop_host_cache_after_load = opts.a4b_drop_host_cache_after_load,
    };
}

const metal_long_prefill_chunk: usize = 896;

fn qualifiesMetalLongPrefill(opts: Options, prompt_tokens: usize) bool {
    // An unset mode runs eagerly; only `--mode compiled` opts out.
    return (opts.mode orelse .eager) == .eager and a4bResidentRequested(opts) and
        opts.pipeline_stage == null and opts.draft_model == null and opts.raw_prompt and
        opts.image_count == 0 and opts.video_path == null and opts.audio_count == 0 and
        (prompt_tokens == 870 or prompt_tokens >= metal_long_prefill_chunk) and
        (opts.prefill_chunk_size == 0 or opts.prefill_chunk_size == metal_long_prefill_chunk);
}

test "Metal long prefill preserves shorter, streamed and explicit chunk routes" {
    var opts = try parseArgs(&.{ "model", "prompt", "--mode", "eager", "--backend", "metal", "--raw-prompt", "--max-tokens", "512" });
    opts.a4b_residency_mode = .resident;
    try std.testing.expect(qualifiesMetalLongPrefill(opts, 3750));
    try std.testing.expect(qualifiesMetalLongPrefill(opts, 870));
    try std.testing.expect(!qualifiesMetalLongPrefill(opts, 869));
    try std.testing.expect(!qualifiesMetalLongPrefill(opts, metal_long_prefill_chunk - 1));
    try std.testing.expect(qualifiesMetalLongPrefill(opts, metal_long_prefill_chunk));
    try std.testing.expect(qualifiesMetalLongPrefill(opts, metal_long_prefill_chunk + 1));
    opts.prefill_chunk_size = 256;
    try std.testing.expect(!qualifiesMetalLongPrefill(opts, 3750));
    opts.prefill_chunk_size = 0;
    opts.a4b_residency_mode = .streamed;
    try std.testing.expect(!qualifiesMetalLongPrefill(opts, 3750));
    opts.a4b_residency_mode = .resident;
    opts.max_tokens = 128;
    try std.testing.expect(qualifiesMetalLongPrefill(opts, 3750));
    opts.max_tokens = 16;
    try std.testing.expect(qualifiesMetalLongPrefill(opts, 4096));
    opts.max_tokens = 512;
    opts.pipeline_stage = .{ 0, 1 };
    try std.testing.expect(!qualifiesMetalLongPrefill(opts, 3750));
}

test "Metal long prefill is the default path: unset --mode qualifies, explicit compiled opts out" {
    var opts = try parseArgs(&.{ "model", "prompt", "--backend", "metal", "--raw-prompt", "--max-tokens", "32" });
    try std.testing.expectEqual(@as(?ExecutionMode, null), opts.mode);
    opts.a4b_residency_mode = .resident;
    try std.testing.expect(qualifiesMetalLongPrefill(opts, 3750));
    opts.mode = .eager;
    try std.testing.expect(qualifiesMetalLongPrefill(opts, 3750));
    opts.mode = .compiled;
    try std.testing.expect(!qualifiesMetalLongPrefill(opts, 3750));
}

fn acquireCliGenerationResources(
    manager: *model_manager_mod.ModelManager,
    target: backends.Session,
    draft: ?backends.Session,
    components: []const runtime.tier.memory.GptGenerationBudgetComponent,
    limits: runtime.tier.memory.Limits,
    prompt_tokens: usize,
    max_tokens: usize,
    chunk: *usize,
    budget: *runtime.tier.memory.RunBudget,
    media_amounts: runtime.tier.memory.AdmissionAmounts,
) !model_manager_mod.GenerationAdmissionLease {
    const memory = runtime.tier.memory;
    // Preserve fixed request reservations (including media) when a busy
    // process controller makes us retry with a smaller model prefill chunk.
    var fixed_budget = budget.*;
    for (components) |component| fixed_budget.releaseEstimate(try component.estimate(prompt_tokens, max_tokens, chunk.*));
    var requests: [2]model_manager_mod.GenerationAdmissionRequest = undefined;
    while (true) {
        for (components, 0..) |component, i| {
            requests[i] = .{
                .session = if (i == 0) target else draft.?,
                .resources = .{
                    .backend_class = if (component.backend == .native) .cpu else .gpu,
                    .limits = limits,
                    .amounts = try memory.AdmissionAmounts.fromEstimate(try component.estimate(prompt_tokens, max_tokens, chunk.*)),
                },
            };
        }
        requests[0].resources.amounts = try requests[0].resources.amounts.merge(media_amounts);
        return manager.acquireGenerationResources(requests[0..components.len]) catch |err| {
            if (err != error.ResourceTemporarilyUnavailable and err != error.ResourceLimitExceeded) return err;
            if (chunk.* <= 32) return err;
            for (components) |component| if (component.fixed_prefill_shape) {
                return err;
            };
            const ceiling = std.math.ceilPowerOfTwo(usize, chunk.*) catch chunk.*;
            const smaller = @max(@as(usize, 32), ceiling / 2);
            budget.* = fixed_budget;
            chunk.* = try runtime.tier.memory.reserveGptGenerationAtLargestChunk(budget, components, prompt_tokens, max_tokens, smaller);
            continue;
        };
    }
}

const ModelLoadBudget = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    options: Options,
    resources: ?*model_manager_mod.ModelManager.SharedResources = null,

    fn policy(self: *ModelLoadBudget) !model_manager_mod.ModelLoadPolicy {
        return .{
            .limits = try budgetOverrides(self.options).toByteLimits(),
            .resources = self.resources,
            .preflight = .{ .context = self, .check = check },
        };
    }

    fn configure(self: *ModelLoadBudget, manager: *model_manager_mod.ModelManager) !void {
        // Pass selective overrides, not defaults: the exact plan must widen
        // its envelope before the operator's caps are applied.
        try (try self.policy()).configure(manager);
    }

    fn check(raw: *anyopaque, model_dir: []const u8, manifest: *const manifest_mod.ModelManifest, backend: backends.BackendType, a4b_request: ?ops.A4bInferenceRequest) !model_manager_mod.ModelLoadAdmission {
        const self: *const ModelLoadBudget = @ptrCast(@alignCast(raw));
        var opts = self.options;
        opts.model_dir = model_dir;
        if (opts.stage_expected_gguf) |expected| try validateWorkerCheckpoint(self.allocator, self.io, manifest, expected);
        return preflightModelLoadBudget(self.allocator, manifest, opts, backend, a4b_request);
    }
};

fn validateWorkerCheckpoint(allocator: std.mem.Allocator, io: std.Io, manifest: *const manifest_mod.ModelManifest, expected: []const u8) !void {
    if (!manifest.usesGgufWeights()) return error.A4bWorkerCheckpointMismatch;
    const selected = manifest.gguf_path orelse return error.A4bWorkerCheckpointMismatch;
    const expected_path = try std.Io.Dir.cwd().realPathFileAlloc(io, expected, allocator);
    defer allocator.free(expected_path);
    const selected_path = try std.Io.Dir.cwd().realPathFileAlloc(io, selected, allocator);
    defer allocator.free(selected_path);
    if (!std.mem.eql(u8, expected_path, selected_path)) return error.A4bWorkerCheckpointMismatch;
}

test "A4B media worker preflight binds directory selection to the verified GGUF" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "verified.gguf", .data = "verified" });
    try tmp.dir.writeFile(io, .{ .sub_path = "selected.gguf", .data = "other" });
    const verified = try tmp.dir.realPathFileAlloc(io, "verified.gguf", a);
    defer a.free(verified);
    const selected = try tmp.dir.realPathFileAlloc(io, "selected.gguf", a);
    defer a.free(selected);
    const opts = try parseArgs(&.{ "model", "prompt", "--a4b-stage-expected-gguf", verified });
    var budget = ModelLoadBudget{ .allocator = a, .io = io, .options = opts };
    try std.testing.expectError(error.A4bWorkerCheckpointMismatch, ModelLoadBudget.check(&budget, "model", &.{ .allocator = a, .gguf_path = selected }, .metal, null));
    try validateWorkerCheckpoint(a, io, &.{ .allocator = a, .gguf_path = verified }, verified);
}

fn loadWeightTier(backend: backends.BackendType) runtime.tier.memory.ResidencyTier {
    return if (backend.usesGpuHostedSession()) .backend else .host;
}

fn selectsDiffusionGemma(allocator: std.mem.Allocator, path: []const u8) !bool {
    // Use the same weight selection as the loader when an export contains
    // both a GGUF and safetensors, or a separate vision projector.
    var listing: ?manifest_mod.ModelManifest = null;
    defer if (listing) |*manifest| manifest.deinit();
    const gguf_path = if (std.mem.endsWith(u8, path, ".gguf")) path else blk: {
        listing = manifest_mod.loadListingFromDir(allocator, path) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return false,
        };
        if (!listing.?.usesGgufWeights()) return false;
        break :blk listing.?.gguf_path orelse return false;
    };
    var region = c_file.MmapRegion.init(allocator, gguf_path) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    region.preserveFileCacheOnDeinit();
    defer region.deinit();
    const arch = @import("gguf/format.zig").readArchitectureFromPrefix(region.data) orelse return false;
    return std.mem.eql(u8, arch, "diffusion-gemma");
}

const DiffusionMediaInputs = struct {
    const Projector = @import("architectures/gemma4_projector.zig");
    projector: ?*Projector.ProjectorStore = null,
    bytes: [8][]const u8 = undefined,
    rows: [8]usize = undefined,
    count: usize = 0,
    video: ?[]const u8 = null,
    video_allowance: usize = 0,
    host_bytes: usize = 0,
    backend_bytes: usize = 0,
    workspace_bytes: usize = 0,

    fn load(self: *@This(), allocator: std.mem.Allocator, io: std.Io, paths: []const []const u8, video_path: ?[]const u8, path: []const u8, backend: @import("pipelines/diffusion_media.zig").ProjectionBackend) !void {
        self.projector = try Projector.ProjectorStore.openDiffusion(allocator, path);
        const sizes = try @import("pipelines/diffusion_media.zig").projectorMemory(self.projector.?);
        self.host_bytes = sizes.host;
        self.backend_bytes = sizes.backend;
        if (video_path) |clip| {
            const video = @import("pipelines/gemma4_video.zig");
            const bytes = try std.Io.Dir.cwd().readFileAlloc(io, clip, allocator, .limited(256 << 20));
            self.video = bytes;
            self.video_allowance = try video.promptAllowance(allocator, bytes, .{}, null);
            self.host_bytes +|= bytes.len;
            const plan = try @import("pipelines/diffusion_media.zig").videoPlan(self.projector.?, backend);
            self.workspace_bytes +|= plan.workspace;
            self.host_bytes +|= plan.host;
        }
        const media = @import("pipelines/diffusion_media.zig");
        var geometries: [8]Projector.Geometry = undefined;
        for (paths) |image_path| {
            const data = try std.Io.Dir.cwd().readFileAlloc(io, image_path, allocator, .limited(64 << 20));
            self.bytes[self.count] = data;
            const plan = try media.imagePlan(self.projector.?, data, backend);
            geometries[self.count] = plan.geometry;
            self.count += 1;
            self.rows[self.count - 1] = plan.tokens;
            if (backend == .cuda) {
                self.host_bytes +|= plan.host;
                self.workspace_bytes +|= plan.workspace;
            } else self.host_bytes +|= plan.pixels;
        }
        // Metal charges the largest tower pass once (see `diffusion_media.imagesWorkspace`).
        if (backend != .cuda and self.count != 0) {
            const pass = try media.imagesWorkspace(self.projector.?, geometries[0..self.count], backend);
            self.host_bytes +|= pass.host;
            self.workspace_bytes +|= pass.device;
        }
    }

    fn addToMemoryPlan(self: *const @This(), plan: *@import("pipelines/block_diffusion.zig").TextMemoryPlan, prompt: usize, width: usize, source_cuda: bool) !void {
        const projector = self.projector orelse return;
        const workspace = if (source_cuda)
            try std.math.mul(usize, try Projector.diffusionSourceVisionWorkspace(projector, self.video != null), if (self.video != null) 1 else self.count)
        else
            self.workspace_bytes;
        plan.host_weights +|= self.host_bytes;
        plan.backend_weights +|= self.backend_bytes;
        plan.request.scratch_bytes +|= workspace;
        plan.request.host_metadata_bytes +|= prompt *| width *| @sizeOf(f32);
    }

    fn deinit(self: *@This(), allocator: std.mem.Allocator) void {
        if (self.projector) |projector| projector.close();
        if (self.video) |bytes| allocator.free(bytes);
        for (self.bytes[0..self.count]) |bytes| allocator.free(bytes);
    }
};

const DiffusionPromptEncoding = @import("pipelines/diffusion_media.zig").PromptEncoding;

fn runDiffusionText(allocator: std.mem.Allocator, io: std.Io, opts: Options) !void {
    const pipeline = @import("pipelines/block_diffusion.zig");
    if (opts.audio_count != 0 or (opts.image_count != 0 and opts.video_path != null)) return error.UnsupportedDiffusionModality;
    if (opts.mode == .compiled or opts.raw_decode_bench or opts.pipeline_stage != null or opts.draft_model != null or opts.prompt_lookup or
        opts.cache_dtype != null or opts.a4b_options_explicit or opts.kernel_jit_options_explicit or
        opts.temperature != 0 or opts.top_p != 0 or opts.top_k != 0 or opts.repetition_penalty != 1) return error.UnsupportedDiffusionOption;
    const backend: backends.BackendType = switch (opts.backend) {
        .cuda => .cuda,
        .metal => .metal,
        .auto => if (build_options.enable_cuda) .cuda else if (build_options.enable_metal) .metal else return error.UnsupportedBackend,
        else => return error.UnsupportedBackend,
    };
    const start = platform.time.monotonicNs();
    const trace = pipeline.model.tracePhase;
    trace("begin", "cli");
    defer trace("end", "cli");
    trace("begin", "manifest");
    const selection = try @import("registry/model_selection.zig").fromDirectory(allocator, io, opts.model_dir);
    var construction = try @import("models/session_loader.zig").ComponentConstruction.init(allocator, io, selection, null, null);
    defer construction.deinit();
    const path = try construction.artifacts().constructionPath(opts.model_dir);
    defer allocator.free(path);
    var manifest = try manifest_mod.loadFromDir(allocator, path);
    defer manifest.deinit();
    const artifact_path = manifest.gguf_path orelse return error.MissingCheckpoint;
    try construction.verifyPath(artifact_path);
    trace("end", "manifest");
    trace("begin", "tokenizer");
    const loader = @import("models/tokenizer_loader.zig");
    var loaded = try loader.loadSelected(allocator, opts.model_dir, &manifest, try loader.select(allocator, opts.model_dir, manifest), .{ .artifacts = construction.artifacts() });
    defer loaded.deinit(allocator);
    const tokenizer = if (loaded.hf) |h| h.tokenizer() else if (loaded.sp) |sp| sp.tokenizer() else return error.NoTokenizerFound;
    trace("end", "tokenizer");
    const gguf = try @import("models/tensor_store.zig").GgufStore.initAbsolute(allocator, artifact_path);
    const store = gguf.tensorStore();
    defer store.deinit();
    store.preserveFileCacheOnDeinit();
    const source_arithmetic = @import("architectures/diffusion_gemma_mps_reference.zig");
    const source_profile = if (backend == .metal) source_arithmetic.select(store) else null;
    var media_inputs = DiffusionMediaInputs{};
    defer media_inputs.deinit(allocator);
    var parts: [9]generation.Message.ContentPart = undefined;
    if (opts.image_count != 0 or opts.video_path != null) {
        const projector_path = manifest.gguf_projector_path orelse return error.MissingProjector;
        try construction.verifyPath(projector_path);
        try media_inputs.load(allocator, io, opts.image_paths[0..opts.image_count], opts.video_path, projector_path, if (backend == .cuda) .cuda else if (source_profile != null) .metal_mps else .metal);
        for (0..media_inputs.count) |i| parts[i] = .{ .image = i };
        parts[media_inputs.count] = .{ .text = opts.prompt };
    }
    // The checkpoint template places the first text token immediately after the video marker.
    const video_content = if (media_inputs.video != null) try std.mem.concat(allocator, u8, &.{ "<|video|>", opts.prompt }) else null;
    defer if (video_content) |owned| allocator.free(owned);
    const messages = [_]generation.Message{.{ .role = "user", .content = video_content orelse opts.prompt, .image_bytes = if (media_inputs.count != 0) media_inputs.bytes[0..media_inputs.count] else null, .content_parts = if (media_inputs.count != 0) parts[0 .. media_inputs.count + 1] else null }};
    const rendered = if (opts.raw_prompt) try allocator.dupe(u8, opts.prompt) else if (opts.no_chat_template) try generation.formatMessages(allocator, &messages) else blk: {
        var template = try generation.ChatTemplate.init(allocator, manifest.chat_template orelse return error.MissingChatTemplate, manifest.bos_token, manifest.eos_token, manifest.unk_token, manifest.pad_token);
        defer template.deinit();
        break :blk try template.applyWithOptions(allocator, &messages, .{ .enable_thinking = opts.enable_thinking });
    };
    defer allocator.free(rendered);
    trace("begin", "gguf");
    try construction.finish();
    const cfg = try @import("architectures/model_definition.zig").diffusionGemmaBackboneFromStore(allocator, store);
    const limit: usize = @intCast(@max(0, opts.max_tokens));
    const aligned_output = std.mem.alignForward(usize, limit, pipeline.canvas_length);
    const expanded = if (media_inputs.count != 0) try @import("architectures/gemma4_multimodal.zig").expandPromptText(allocator, rendered, media_inputs.rows[0..media_inputs.count], &.{}) else null;
    defer if (expanded) |owned| allocator.free(owned);
    const encoding = DiffusionPromptEncoding{ .limit = cfg.max_position_embeddings -| aligned_output, .bos = manifest.bos_token, .add_bos = !opts.no_bos and manifest.add_bos_token };
    const ids = try encoding.tokens(allocator, tokenizer, expanded orelse rendered);
    defer allocator.free(ids);
    if (opts.print_chat_template_status) print("chat_template: {s}\n", .{if (opts.raw_prompt or opts.no_chat_template) "disabled" else "applied"});
    if (opts.print_prompt) print("{s}\n", .{rendered});
    if (opts.print_prompt_token_ids and media_inputs.video == null) print("prompt_token_ids: {any}\n", .{ids});

    const arithmetic = @import("architectures/diffusion_gemma_arithmetic.zig");
    const previous_resident = arithmetic.setResidentText(false);
    defer _ = arithmetic.setResidentText(previous_resident);
    const reserved_prompt = @min(encoding.limit, try std.math.add(usize, ids.len, media_inputs.video_allowance));
    var plan = try pipeline.estimateTextMemory(store, backend, cfg, reserved_prompt, aligned_output, media_inputs.count != 0 or media_inputs.video != null);
    try media_inputs.addToMemoryPlan(&plan, reserved_prompt, cfg.hidden_size, false);
    trace("end", "gguf");
    if (backend == .cuda) {
        if (comptime build_options.enable_cuda) {
            trace("begin", "cuda_init");
            var compute = try @import("ops/cuda/cuda_compute.zig").CudaCompute.init(allocator);
            defer compute.deinit();
            trace("end", "cuda_init");
            trace("begin", "admission");
            var placement: @TypeOf(compute).Bf16BankPlacement = .{};
            var device = try compute.deviceMemoryInfo();
            const unified = (try compute.ctx.driver.defaultDeviceMemory()).unified;
            // The resident BF16 text weights (compact projections, BF16
            // source arithmetic, device sampling) on a qualified device; F32
            // projections elsewhere. The expert banks are on the device
            // either way.
            if (arithmetic.residentTextQualified(store, cfg.num_hidden_layers, cfg.num_experts_per_tok, compute.ctx.info.compute_major, compute.ctx.info.compute_minor)) {
                if (@import("ops/cuda/cuda_compute.zig").prepareBf16SourceOperations(&compute.computeBackend())) {
                    _ = arithmetic.setResidentText(true);
                    compute.pinned_bf16_file_upload = true;
                    if (media_inputs.projector) |projector| projector.diffusion_source = true;
                    std.log.info("diffusion CUDA using resident BF16 text weights and device sampling", .{});
                } else |err| std.log.info("diffusion CUDA resident BF16 kernels unavailable: {s}", .{@errorName(err)});
            }
            const resident_text = arithmetic.cudaEnabled();
            plan = try pipeline.estimateTextMemory(store, backend, cfg, reserved_prompt, aligned_output, media_inputs.count != 0 or media_inputs.video != null);
            try media_inputs.addToMemoryPlan(&plan, reserved_prompt, cfg.hidden_size, resident_text);
            const decoder = @import("architectures/diffusion_gemma.zig");
            defer {
                compute.prepared_bf16_banks = null;
                placement.clear(&compute);
                compute.mapped_bf16_funding = null;
            }
            // Uploaded expert banks first; where admission or the device
            // cannot hold them, a coherent device reads the file's pages.
            const uploaded: ?runtime.tier.memory.RunBudget = admitDiffusionText(plan, opts, device.total_bytes, unified, false) catch |err| switch (err) {
                error.MemoryBudgetExceeded => null,
                else => return err,
            };
            if (uploaded) |admitted| try reclaimDiffusionUploadPages(&compute, gguf, store, &placement, admitted.backendTotalBytes(), &device);
            var budget: runtime.tier.memory.RunBudget = undefined;
            if (uploaded != null and uploaded.?.backendTotalBytes() <= device.free_bytes) {
                budget = uploaded.?;
            } else {
                if (!compute.supportsMappedBf16Banks()) {
                    std.log.err("diffusion CUDA expert banks need {d} bytes on the device (plan total {d}), driver reports {d} free of {d}; this device cannot map them from the file", .{ plan.backend_weights, if (uploaded) |admitted| admitted.backendTotalBytes() else plan.backend_weights, device.free_bytes, device.total_bytes });
                    _ = try admitDiffusionText(plan, opts, device.total_bytes, unified, true);
                    return error.MemoryBudgetExceeded;
                }
                var admission_plan = plan;
                const candidate_bytes = try decoder.visitMappedExpertBanks(store, null, &compute);
                admission_plan.backend_weights = try std.math.sub(usize, admission_plan.backend_weights, candidate_bytes);
                budget = try admitDiffusionText(admission_plan, opts, device.total_bytes, unified, true);
                compute.mapped_bf16_funding = .{ .unplaced = &budget };
                _ = try decoder.visitMappedExpertBanks(store, &placement, &compute);
                _ = try budget.tryReserveWeight(.backend, try std.math.sub(usize, candidate_bytes, placement.bytes));
                compute.prepared_bf16_banks = &placement;
                std.log.info("diffusion CUDA expert placement mapped={d} banks/{d} bytes, remaining expert uploads={d} bytes", .{ placement.by_source.count(), placement.bytes, candidate_bytes - placement.bytes });
            }
            try reclaimDiffusionUploadPages(&compute, gguf, store, &placement, budget.backendTotalBytes(), &device);
            if (budget.backendTotalBytes() > device.free_bytes) {
                std.log.err("diffusion CUDA admission requires {d} bytes on the device, driver reports {d} free of {d}", .{ budget.backendTotalBytes(), device.free_bytes, device.total_bytes });
                return error.MemoryBudgetExceeded;
            }
            trace("end", "admission");
            return generateDiffusionBlocks(allocator, io, opts, &compute.computeBackend(), store, tokenizer, ids, rendered, start, &media_inputs, encoding, &budget, source_profile);
        }
    } else if (comptime build_options.enable_metal) {
        var budget = try admitDiffusionText(plan, opts, 0, false, true);
        var hosted = @import("ops/gpu_hosted_store.zig").WeightStore{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
        defer hosted.lazy_weights.deinit(allocator);
        var compute = try @import("ops/metal_compute.zig").MetalCompute.init(allocator, &hosted, null);
        defer compute.deinit();
        return generateDiffusionBlocks(allocator, io, opts, &compute.computeBackend(), store, tokenizer, ids, rendered, start, &media_inputs, encoding, &budget, source_profile);
    }
    return error.UnsupportedBackend;
}

fn reclaimDiffusionUploadPages(
    compute: *@import("ops/cuda/cuda_compute.zig").CudaCompute,
    gguf: *@import("models/tensor_store.zig").GgufStore,
    store: @import("models/tensor_store.zig").TensorStore,
    placement: *const @import("ops/cuda/cuda_compute.zig").CudaCompute.Bf16BankPlacement,
    required: usize,
    device: *@import("ops/cuda/context.zig").DeviceMemoryInfo,
) !void {
    if (required > device.free_bytes and @import("builtin").os.tag == .linux and
        store.streamedGgufDescriptor() != null and
        (try compute.ctx.driver.defaultDeviceMemory()).unified)
    {
        // On integrated Linux CUDA devices the driver can report MemFree
        // even when our read-only expert banks are in reclaimable cache.
        // Release the last banks first to preserve the next upload's pages.
        var remaining = gguf.parsed.tensors.len;
        while (remaining > 0 and required > device.free_bytes) {
            remaining -= 1;
            const tensor = gguf.parsed.tensors[remaining];
            if (!std.mem.endsWith(u8, tensor.name, "_exps.weight") or tensor.tensor_type != .known or tensor.tensor_type.known != .BF16) continue;
            if (placement.by_source.count() != 0) {
                const primary = store.ggufMappedArtifactBytes() orelse return error.InvalidCheckpoint;
                if (tensor.data_offset >= primary.len) return error.InvalidCheckpoint;
                if (placement.by_source.contains(@intFromPtr(primary.ptr + @as(usize, @intCast(tensor.data_offset))))) continue;
            }
            gguf.discardTensorFileCache(tensor.name);
            device.* = try compute.deviceMemoryInfo();
        }
    }
}

fn admitDiffusionText(plan: @import("pipelines/block_diffusion.zig").TextMemoryPlan, opts: Options, device_bytes: usize, unified: bool, report_denial: bool) !runtime.tier.memory.RunBudget {
    const mem = runtime.tier.memory;
    const capacity = mem.defaultSharedAdmissionLimits().host_limit_bytes;
    var limits = mem.limitsForDiscreteDevice(mem.defaultLimitsForBackend(.gpu), device_bytes, 0);
    // The mapping and device allocations may share physical RAM on either
    // backend. Bound their sum even when the driver reports separate heaps.
    limits.host_limit_bytes = capacity;
    limits.combined_limit_bytes = capacity;
    // An integrated device's KV and scratch caps follow the pool, as the
    // serving limits do (`backends.defaultMemoryLimits`).
    if (unified) limits = mem.unifiedPoolLimits(mem.clampUnifiedDeviceLimits(limits, capacity));
    limits = try mem.withAutomaticScratchFloor(limits, opts.scratch_budget_mb, plan.request.host_metadata_bytes, plan.request.scratch_bytes);
    limits = try applyBudgetOverrides(limits, opts);
    limits = mem.clampDiscreteDeviceLimits(limits, device_bytes, 0);
    limits = mem.clampUnifiedDeviceLimits(limits, capacity);
    var budget = mem.RunBudget.init(limits);
    errdefer if (report_denial and budget.last_denial != null) {
        var message: [512]u8 = undefined;
        std.log.err("diffusion admission: {s}", .{budget.lastDenialString(&message) catch "memory budget exceeded"});
    };
    _ = try budget.tryReserveWeight(.host, plan.host_weights);
    _ = try budget.tryReserveWeight(.backend, plan.backend_weights);
    try budget.reserveEstimate(plan.request);
    return budget;
}

fn generateDiffusionBlocks(allocator: std.mem.Allocator, io: std.Io, opts: Options, cb: *const ops.ComputeBackend, store: @import("models/tensor_store.zig").TensorStore, tokenizer: tokenizer_mod.Tokenizer, initial_ids: []const i64, rendered: []const u8, start: u64, media_inputs: *const DiffusionMediaInputs, encoding: DiffusionPromptEncoding, budget: *runtime.tier.memory.RunBudget, source_profile: ?@import("architectures/diffusion_gemma_mps_reference.zig").Configuration) !void {
    const diffusion = @import("pipelines/block_diffusion.zig");
    const source_arithmetic = @import("architectures/diffusion_gemma_mps_reference.zig");
    var provider = try source_arithmetic.Provider.openConfigured(allocator, source_profile);
    defer if (provider) |*loaded| loaded.close();
    if (provider) |*loaded| try loaded.activate();
    const projection_start = platform.time.monotonicNs();
    var projected = if (media_inputs.count != 0) try DiffusionMediaInputs.Projector.encodeProjectedImagesWithResample(cb, allocator, media_inputs.projector.?, media_inputs.bytes[0..media_inputs.count], .torchvision_bicubic) else null;
    defer if (projected) |*rows| rows.deinit();
    var video = if (media_inputs.video) |bytes| try @import("pipelines/gemma4_video.zig").encode(cb, .{ .run_budget = budget, .explicit_scratch_limit = opts.scratch_budget_mb }, allocator, media_inputs.projector, bytes) else null;
    defer if (video) |*v| v.deinit();
    const media_projection_ns = if (projected != null or video != null) platform.time.monotonicNs() - projection_start else 0;
    const video_ids = if (video) |v| ids: {
        const prompt = try @import("architectures/gemma4_multimodal.zig").expandDiffusionVideoPrompt(allocator, rendered, v.timestamps_us, v.images.tokens_per_image);
        defer allocator.free(prompt);
        break :ids try encoding.tokens(allocator, tokenizer, prompt);
    } else null;
    defer if (video_ids) |owned| allocator.free(owned);
    const ids = video_ids orelse initial_ids;
    if (video_ids != null) {
        if (ids.len > initial_ids.len + media_inputs.video_allowance) return error.PromptTooLong;
        if (opts.print_prompt_token_ids) print("prompt_token_ids: {any}\n", .{ids});
    }
    diffusion.model.tracePhase("begin", "weights");
    const weights = try diffusion.model.TextModel.loadGguf(cb, allocator, store);
    diffusion.model.tracePhase("end", "weights");
    defer {
        diffusion.model.tracePhase("begin", "weight_release");
        weights.deinit(cb);
        diffusion.model.tracePhase("end", "weight_release");
    }
    const Projection = @import("pipelines/gemma4_channels.zig").Projection;
    const header = try tokenizer.encode(allocator, "<|channel>thought\n");
    defer allocator.free(header);
    const close = try tokenizer.encode(allocator, "<channel|>");
    defer allocator.free(close);
    const turn = try tokenizer.encode(allocator, "<turn|>");
    defer allocator.free(turn);
    const eos = try tokenizer.encode(allocator, "<eos>");
    defer allocator.free(eos);
    const tool = try tokenizer.encode(allocator, "<|tool_response>");
    defer allocator.free(tool);
    if (turn.len != 1 or eos.len != 1 or tool.len != 1 or turn[0] < 0 or eos[0] < 0 or tool[0] < 0) return error.InvalidStopTokenizer;
    const stops = [_]u32{ @intCast(eos[0]), @intCast(turn[0]), @intCast(tool[0]) };
    const private = generation.canonicalGemma4Prompt(rendered);
    if (private != null and (header.len < 2 or close.len != 1 or turn.len != 1)) return error.InvalidChannelTokenizer;
    const Sink = struct {
        allocator: std.mem.Allocator,
        io: std.Io,
        ids: std.ArrayList(i64) = .empty,
        tokenizer: tokenizer_mod.Tokenizer,
        projection: ?Projection,
        stream: bool,
        emitted: usize = 0,
        first: ?u64 = null,
        visible: ?u64 = null,

        logit_path: ?[]const u8 = null,

        fn firstRefinement(context: *anyopaque, prompt: []const i64, canvas: *const diffusion.Tokens, logits: []const f32) !void {
            const self: *@This() = @ptrCast(@alignCast(context));
            try dumpGenerateLogits(self.allocator, self.io, self.logit_path, "diffusion", 0, logits);
            const path = try std.fmt.allocPrint(self.allocator, "{s}.0.diffusion-ids.json", .{self.logit_path.?});
            defer self.allocator.free(path);
            const ids_json = try std.json.Stringify.valueAlloc(self.allocator, .{ .prompt_ids = prompt, .canvas_ids = canvas[0..] }, .{});
            defer self.allocator.free(ids_json);
            try std.Io.Dir.cwd().writeFile(self.io, .{ .sub_path = path, .data = ids_json });
        }

        fn write(self: *@This(), finished: bool) !void {
            const public = if (self.projection) |projection| projection.publicTokens(self.ids.items) else self.ids.items;
            const tokens = try self.allocator.alloc(i32, public.len);
            defer self.allocator.free(tokens);
            for (tokens, public) |*dst, src| dst.* = @intCast(src);
            const text = try self.tokenizer.decodeText(self.allocator, tokens);
            defer self.allocator.free(text);
            const end = if (finished) text.len else stableRawStreamEnd(text, self.emitted);
            if (end > self.emitted) {
                try std.Io.File.stdout().writeStreamingAll(self.io, text[self.emitted..end]);
                if (self.visible == null) self.visible = platform.time.monotonicNs();
                self.emitted = end;
            }
        }

        fn publish(ptr: *anyopaque, block: []const u32) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.first == null) self.first = platform.time.monotonicNs();
            for (block) |id| try self.ids.append(self.allocator, id);
            if (self.projection) |*projection| projection.update(self.ids.items);
            if (self.stream) try self.write(false);
        }
    };
    var sink = Sink{
        .allocator = allocator,
        .io = io,
        .tokenizer = tokenizer,
        .logit_path = dumpGenerateLogitsPath(),
        .stream = opts.stream,
        .projection = if (private) |starts_in_thought| Projection.init(starts_in_thought, header[0], close[0], turn[0], header) else null,
    };
    defer sink.ids.deinit(allocator);
    const loaded_at = platform.time.monotonicNs();
    const planned_forward = @import("architectures/diffusion_gemma_ops.zig");
    if (!planned_forward.supported(cb, &weights)) {
        std.log.err("DiffusionGemma's planned forward needs BF16 routed expert banks (a BF16 GGUF) and a backend with grouped attention, device routes and routed experts", .{});
        return error.UnsupportedDiffusionBackend;
    }
    const planned = try planned_forward.Planned.create(allocator, cb.*, &weights);
    defer planned.destroy();
    var request = try diffusion.TextRequest.init(allocator, cb, planned, ids, 17, .{ .context = &sink, .publish = Sink.publish, .first_refinement = if (sink.logit_path != null) Sink.firstRefinement else null });
    defer request.deinit();
    if (projected) |rows| if (!std.mem.eql(usize, rows.tokens_per_image, media_inputs.rows[0..media_inputs.count])) return error.ImagePlaceholderCountMismatch;
    const projected_rows = if (projected) |*rows| rows.promptRows() else if (video) |*v| v.images.promptRows() else null;
    if (projected_rows) |rows| {
        const token = @import("architectures/gemma4_multimodal.zig").singleTokenId;
        request.vision = .{
            .start_id = try token(allocator, tokenizer, "<|image>"),
            .soft_id = try token(allocator, tokenizer, if (video != null) "<|video|>" else "<|image|>"),
            .end_id = try token(allocator, tokenizer, "<image|>"),
            .rows = rows,
        };
    }
    const result = try diffusion.generate(&request, @intCast(@max(0, opts.max_tokens)), if (opts.ignore_eos) &.{} else &stops, .{});
    try sink.write(true);
    try std.Io.File.stdout().writeStreamingAll(io, "\n");
    if (opts.print_token_ids) print("token_ids: {any}\n", .{sink.ids.items});
    if (opts.print_token_count) print("tokens: {d}\n", .{result.emitted_tokens});
    if (opts.print_finish_reason) print("finish_reason: {s}\n", .{@tagName(result.reason)});
    const finished = platform.time.monotonicNs();
    if (opts.json_timing_path) |path| {
        const process = platform.process_memory.pressureSnapshot();
        const cuda_peak: ?usize = if (build_options.enable_cuda and cb.isDirect(.cuda)) peak: {
            const compute: *@import("ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
            break :peak compute.ctx.device_allocations.snapshot().physical_peak;
        } else null;
        const metal_peak: ?u64 = if (build_options.enable_metal and cb.kind() == .metal)
            @import("backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_peak_live_bytes
        else
            null;
        const timing = .{
            .peak_cuda_owned_device_buffer_bytes = cuda_peak,
            .peak_metal_owned_tensor_bytes = metal_peak,
            .peak_process_rss_bytes = if (process.available) process.peak_resident_bytes else null,
            .model_dir = opts.model_dir,
            .architecture = "diffusion-gemma",
            .prompt_tokens = ids.len,
            .output_tokens = result.emitted_tokens,
            .committed_blocks = result.committed_blocks,
            .decoder_passes = result.decoder_passes,
            .finish_reason = @tagName(result.reason),
            .load_and_prompt_ns = loaded_at - start,
            .media_projection_ns = media_projection_ns,
            .prompt_prefill_ns = result.prompt_prefill_ns,
            .refinement_ns = result.refinement_ns,
            .committed_block_encode_ns = result.committed_block_encode_ns,
            .request_ns = finished - loaded_at,
            .total_ns = finished - start,
            .first_commit_ns = if (sink.first) |at| at - start else null,
            .first_commit_monotonic_ns = sink.first,
            .first_visible_ns = if (sink.visible) |at| at - start else null,
        };
        const bytes = try std.json.Stringify.valueAlloc(allocator, timing, .{});
        defer allocator.free(bytes);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = bytes });
    }
    if (opts.print_timing) print("diffusion: passes={d} blocks={d} first_commit_ns={?d} total_ns={d}\n", .{ result.decoder_passes, result.committed_blocks, if (sink.first) |at| at - start else null, finished - start });
    diffusion.model.tracePhase("begin", "teardown");
}

fn preflightModelLoadBudget(
    allocator: std.mem.Allocator,
    manifest: *const manifest_mod.ModelManifest,
    opts: Options,
    backend: backends.BackendType,
    a4b_request: ?ops.A4bInferenceRequest,
) !model_manager_mod.ModelLoadAdmission {
    const reservation_tier = loadWeightTier(backend);
    if (backend == .metal or backend == .cuda) {
        const a4b_config = if (backend == .cuda)
            try session_factory.resolveCudaA4bInferenceConfigForModelListing(
                allocator,
                opts.model_dir,
                manifest.*,
                a4b_request,
            )
        else
            try session_factory.resolveA4bInferenceConfigForModelListing(
                allocator,
                opts.model_dir,
                manifest.*,
                a4b_request,
            );
        if (a4b_config != null) {
            // Require the exact weights+KV+scratch construction plan and a
            // retained lease, including in offline managers without a serving
            // policy. The encoded GGUF size is not the resident GPU envelope.
            return .managed;
        }
    }
    const weight_bytes = estimateModelArtifactBytes(allocator, manifest) catch 0;
    if (weight_bytes == 0) return .managed;

    var limits = runtime.tier.memory.defaultLimitsForBackend(switch (reservation_tier) {
        .host => .cpu,
        .backend => .gpu,
        .disk => return .preflight_checked,
    });
    limits = try session_factory.widenBudgetLimitsForModelPath(
        allocator,
        opts.model_dir,
        limits,
        backend,
    );
    limits = try applyBudgetOverrides(limits, opts);
    var run_budget = runtime.tier.memory.RunBudget.init(limits);
    _ = run_budget.tryReserveWeight(reservation_tier, weight_bytes) catch |err| {
        if (err == error.MemoryBudgetExceeded) {
            var buf: [512]u8 = undefined;
            const msg = run_budget.lastDenialString(&buf) catch "memory budget exceeded before model load";
            print("model load preflight ({s}): {s}; model artifact requires ~{d} MB before prompt/KV/scratch\n", .{
                @tagName(backend),
                msg,
                weight_bytes / (1024 * 1024),
            });
        }
        return err;
    };
    // The canonical plan accounts for format expansion, host staging and
    // retained workspace. Keep one source of truth for every CLI load.
    return .managed;
}

fn estimateModelArtifactBytes(
    allocator: std.mem.Allocator,
    manifest: *const manifest_mod.ModelManifest,
) !usize {
    return std.math.cast(
        usize,
        try session_factory.estimateNativeWeightBytes(allocator, manifest.*),
    ) orelse error.ResourceLimitExceeded;
}

fn validateVideoOptions(opts: Options) !void {
    if (opts.video_path == null) return;
    if (opts.image_count > 0 or opts.audio_count > 0) return error.UnsupportedMixedVideoInput;
    if (opts.raw_prompt or opts.draft_model != null) return error.UnsupportedVideoGenerationOption;
}

test "native generate shares target draft and artifact admission with refunds" {
    const a = std.testing.allocator;
    const mib: usize = 1024 * 1024;
    var budget = ModelLoadBudget{ .allocator = a, .io = std.testing.io, .options = .{
        .model_dir = "target",
        .prompt = "hello",
        .host_budget_mb = 8,
        .combined_budget_mb = 8,
        .scratch_budget_mb = 8,
    } };
    var resources = try model_manager_mod.ModelManager.SharedResources.init(a, try budgetOverrides(budget.options).toByteLimits());
    defer resources.deinit();
    budget.resources = &resources;
    var draft = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
    defer draft.deinit();
    try budget.configure(&draft);
    {
        var target = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
        defer target.deinit();
        try budget.configure(&target);
        var target_lease = try target.admitHostPreflight(5 * mib);
        defer target_lease.release();
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, draft.admitHostPreflight(5 * mib));
        var artifact = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
        defer artifact.deinit();
        try (try budget.policy()).configure(&artifact);
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, artifact.admitHostPreflight(5 * mib));
        try std.testing.expectEqual(5 * mib, draft.currentAdmissionAmounts().hostTotalBytes());
    }
    // Closing a sibling must neither close the shared domain nor keep its
    // reservations. The still-live draft can now use the released capacity.
    var retry = try draft.admitHostPreflight(5 * mib);
    retry.release();
    try std.testing.expectEqual(@as(usize, 0), draft.currentAdmissionAmounts().hostTotalBytes());
}

test "native generate artifact fast path rejects load caps before tokenizer or plugin work" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const weights = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(weights);
    @memset(weights, 0);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = weights });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"llama\",\"hidden_size\":4,\"num_hidden_layers\":1,\"num_attention_heads\":2,\"intermediate_size\":8,\"vocab_size\":16}" });
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    var budget = ModelLoadBudget{ .allocator = a, .io = std.testing.io, .options = .{
        .model_dir = root,
        .prompt = "hello",
        .backend = .xla,
        .max_tokens = 1,
        .host_budget_mb = 1,
    } };
    // A missing tokenizer/plugin must not mask the caller's load cap. This
    // invokes the actual pre-model-load artifact entry point without a GPU.
    try std.testing.expectError(error.MemoryBudgetExceeded, native_run_artifact.tryRunMatchingArtifact(a, std.testing.io, root, "xla", root, "hello", true, true, try budget.policy()));
    const artifact_path = try std.fs.path.join(a, &.{ root, "model.exec" });
    defer a.free(artifact_path);
    const manifest_path = try std.fs.path.join(a, &.{ root, "model.exec.inference.json" });
    defer a.free(manifest_path);
    try compiled_artifact.writeManifest(a, std.testing.io, manifest_path, .{
        .backend = "xla",
        .kind = "pjrt_executable",
        .model_dir = root,
        .artifact_path = artifact_path,
        .prompt_tokens = 1,
        .seq_len = 1,
        .query_seq_len = 1,
        .attention_mode = "paged_prefill",
        .raw_prompt = true,
        .chat_template_applied = false,
    });
    try std.testing.expectError(error.MemoryBudgetExceeded, native_run_artifact.runArtifactPrompt(a, std.testing.io, manifest_path, "hello", false, true, true, try budget.policy()));
    const package_path = try compiled_artifact.packageManifestPath(a, root, "xla", root, "pjrt_executable", compiled_artifact.pjrt_parameter_mode_inputs);
    defer a.free(package_path);
    try compiled_artifact.writePackageManifest(a, std.testing.io, package_path, .{
        .backend = "xla",
        .model_dir = root,
        .kind = "pjrt_executable",
        .pjrt_parameter_mode = compiled_artifact.pjrt_parameter_mode_inputs,
        .artifacts = &.{.{ .manifest_path = manifest_path, .artifact_path = artifact_path, .artifact_role = compiled_artifact.artifact_role_prefill, .seq_len = 1, .query_seq_len = 1, .attention_mode = "paged_prefill" }},
    });
    try std.testing.expectError(error.MemoryBudgetExceeded, native_run_artifact.runArtifactPrompt(a, std.testing.io, package_path, "hello", false, true, true, try budget.policy()));
}

test "native generate installs selective load caps for target and draft managers" {
    const a = std.testing.allocator;
    var budget = ModelLoadBudget{ .allocator = a, .io = std.testing.io, .options = .{
        .model_dir = "target",
        .prompt = "hello",
        .backend_budget_mb = 8192,
        .kv_budget_mb = 512,
        .scratch_budget_mb = 256,
    } };
    var target = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
    defer target.deinit();
    var draft = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
    defer draft.deinit();
    for ([_]*model_manager_mod.ModelManager{ &target, &draft }) |manager| {
        try budget.configure(manager);
        try std.testing.expect(manager.model_load_preflight != null);
        try std.testing.expect(manager.admission_enabled);
        const limits = manager.admission_limit_overrides;
        try std.testing.expectEqual(@as(usize, 8192 * 1024 * 1024), limits.backend_limit_bytes);
        try std.testing.expectEqual(@as(usize, 512 * 1024 * 1024), limits.kv_limit_bytes);
        try std.testing.expectEqual(@as(usize, 256 * 1024 * 1024), limits.scratch_limit_bytes);
        // The manager derives the combined cap from its resolved host and
        // backend limits, after widening for the exact load plan.
        try std.testing.expectEqual(@as(usize, 0), limits.host_limit_bytes);
        try std.testing.expectEqual(@as(usize, 0), limits.combined_limit_bytes);
    }
}

test "native generate load budget uses the resolved backend when options are automatic" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const weights = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(weights);
    @memset(weights, 0);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = weights });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"bert\",\"hidden_size\":4,\"num_hidden_layers\":1,\"num_attention_heads\":2,\"intermediate_size\":8,\"vocab_size\":16}" });
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "model.safetensors" });
    defer a.free(path);
    const manifest = manifest_mod.ModelManifest{ .allocator = a, .safetensors_path = path };
    const options = Options{ .model_dir = root, .prompt = "hello", .backend = .auto, .host_budget_mb = 1, .backend_budget_mb = 8, .combined_budget_mb = 16 };
    // No device is loaded: preflight must charge the actual candidate's tier,
    // rather than rejecting the CUDA candidate against the CPU host cap.
    try std.testing.expectEqual(.managed, try preflightModelLoadBudget(a, &manifest, options, .cuda, null));
    try std.testing.expectError(error.MemoryBudgetExceeded, preflightModelLoadBudget(a, &manifest, options, .native, null));
    var capped = options;
    capped.backend_budget_mb = 1;
    try std.testing.expectError(error.MemoryBudgetExceeded, preflightModelLoadBudget(a, &manifest, capped, .cuda, null));
}

test "video CLI accepts one clip and rejects conflicting inputs" {
    const opts = try parseArgs(&.{ "model", "describe", "--video", "clip.mp4", "--backend", "cuda" });
    try std.testing.expectEqualStrings("clip.mp4", opts.video_path.?);
    try validateVideoOptions(opts);
    try std.testing.expect(!serverGenerateSupportsOptions(opts));
    try std.testing.expectError(error.MissingVideoPath, parseArgs(&.{ "model", "describe", "--video" }));
    try std.testing.expectError(error.VideoLimitExceeded, parseArgs(&.{ "model", "describe", "--video", "a.mp4", "--video", "b.mp4" }));
    for ([_][]const u8{ "--image", "--audio" }) |flag| {
        const mixed = try parseArgs(&.{ "model", "describe", "--video", "clip.mp4", flag, "media" });
        try std.testing.expectError(error.UnsupportedMixedVideoInput, validateVideoOptions(mixed));
    }
    const raw = try parseArgs(&.{ "model", "describe", "--video", "clip.mp4", "--raw-prompt" });
    try std.testing.expectError(error.UnsupportedVideoGenerationOption, validateVideoOptions(raw));
    const draft = try parseArgs(&.{ "model", "describe", "--video", "clip.mp4", "--draft-model", "draft" });
    try std.testing.expectError(error.UnsupportedVideoGenerationOption, validateVideoOptions(draft));
}

fn printUsage() void {
    print(
        \\usage: antfly inference generate <model-dir|model> <prompt|--prompt-file path> [--server http://host:port] [--require-server] [--stream] [--image path]... [--audio path] [--video clip] [--backend auto|native|metal|cuda|xla|webgpu] [--mode eager|compiled] [--compiled-target partitioned|whole-model] [--max-tokens N] [--temperature V] [--top-p V] [--top-k N] [--repetition-penalty V] [--prefill-chunk-size N] [--draft-model path | --prompt-lookup] [--speculative-k N] [--speculation-policy auto|force|off] [--speculation-calibration none|probe|positive] [--speculation-plain-first] [--speculation-unpipelined] [--cache-dtype f16|f32|int8|fp8|int4|polar4|turbo3] [--host-budget-mb N] [--backend-budget-mb N] [--combined-budget-mb N] [--kv-budget-mb N] [--scratch-budget-mb N] [--artifact-dir <path>] [--no-chat-template] [--enable-thinking|--disable-thinking] [--raw-prompt] [--no-bos] [--raw-decode-bench] [--ignore-eos] [--debug-mtp] [--debug-gemma4-target] [--disable-gemma-embedding-scale] [--print-finish-reason] [--print-token-count] [--print-token-ids] [--print-prompt-token-ids] [--print-prompt] [--print-chat-template-status] [--print-timing] [--json-timing path] [--qwen3vl-parity-json path] [--qwen3vl-parity-patch-f32le path] [--qwen3vl-parity-logits-f32le path] [--kernel-jit-mode off|shadow|on|required] [--kernel-jit-cache-dir path] [--kernel-jit-max-cache-mb N] [--kernel-jit-preload-budget-ms N] [--kernel-jit-profile-out path] [--kernel-jit-qualified-profile path] [--kernel-jit-draft-profile-out path] [--kernel-jit-draft-qualified-profile path]
        \\  Loads a native GGUF/SafeTensors model and prints generated text to stdout.
        \\  --a4b-worker HOST BIN GGUF END_LAYER repeats contiguous Gemma 4 A4B Metal stages over SSH. Use - for the positional GGUF and local for a local worker.
        \\  --a4b-timeout-seconds SECONDS sets an optional deadline for the whole distributed request.
        \\  --a4b-decode-frame-stage INDEX groups local Metal layers into one decode command frame. Repeat to select additional stages.
        \\  --a4b-device-kv-stage INDEX keeps FP16 KV on Metal for a noninitial text, image, or video stage. Repeat to select additional stages.
        \\  --trace-shard-boundaries records per-stage relay traffic and worker timings for a distributed request.
        \\  --share-media-prompt lets suffix workers consume the first worker's expanded media prompt. --suffix-device-kv keeps KV on Metal for a 1:29 media split.
        \\  Distributed generation requires Python 3 and greedy sampling. --coordinator-worker INDEX runs the relay on an SSH worker. --coordinator-profile FILE uses a measured SSH placement.
        \\  With --server or ANTFLY_INFERENCE_SERVER_URL, sends the request to an already-running inference server.
        \\  --prompt-file reads up to 16 MiB of text, supporting prompts beyond process argument limits.
        \\  --stream prints generated text incrementally as token deltas arrive.
        \\  --video accepts one clip with a Gemma 4 vision projector. Sampling targets 1 FPS, up to 32 frames.
        \\  CUDA uses NVDEC for supported H.264, HEVC and AV1 MP4. Portable decoding supports H.264, AV1, VP8, VP9 and MJPEG. HEVC requires NVDEC or VideoToolbox. Video may be combined with text.
        \\  --require-server or ANTFLY_INFERENCE_REQUIRE_WARM_SERVER=1 fails unless a server URL is configured.
        \\  --prompt-lookup proposes tokens from this request for local greedy text generation without an assistant.
        \\  draft-model enables native speculative decoding with a tokenizer-compatible drafter such as a Gemma 4 *-assistant model.
        \\  speculation-calibration defaults to none; Gemma4 MTP auto mode requires probe or positive to run the drafter.
        \\  Explicit compiled backends consult ~/.antfly/inference/artifacts/<owner>/<model>/<backend>/... by default.
        \\  artifact-dir overrides that lookup root.
        \\  whole-model compiled generate prefers package manifests before raw sidecar scanning.
        \\  compiled-target=whole-model requests a compiled backend only when it can own the full traced graph shape.
        \\  raw-decode-bench runs transformer-body decode without logits/sampling for llama-bench-style baselines.
        \\  ignore-eos keeps generating after EOS for benchmark compatibility with engines that do not stop on the same EOG token set.
        \\  Kernel-JIT options are local-only and bypass ANTFLY_INFERENCE_SERVER_URL; an explicit --server remains an error.
        \\  A qualified profile reloads matching package records from the selected cache before model publication; use mode on or required.
        \\  Profile capture auto-selects shadow unless a conflicting mode is explicit. Target and draft profiles are model-bound and separate.
        \\
    , .{});
}

fn budgetOverrideLimits(opts: Options) !runtime.tier.memory.Limits {
    return budgetOverrides(opts).toByteLimits();
}

fn budgetOverrides(opts: Options) runtime.tier.memory.BudgetOverridesMib {
    return .{
        .host = opts.host_budget_mb,
        .backend = opts.backend_budget_mb,
        .combined = opts.combined_budget_mb,
        .kv = opts.kv_budget_mb,
        .scratch = opts.scratch_budget_mb,
    };
}

fn applyBudgetOverrides(defaults: runtime.tier.memory.Limits, opts: Options) !runtime.tier.memory.Limits {
    return budgetOverrides(opts).apply(defaults);
}

fn graphModeEnabled() bool {
    return getenvBool("ANTFLY_GRAPH_MODE");
}

fn nativeGenerateSchedulerEnabled() bool {
    return !getenvBool("ANTFLY_DISABLE_NATIVE_GENERATE_SCHEDULER");
}

pub fn effectiveGenerationKvDType(
    requested: runtime.kv.pool.KvDType,
    backend_kind: runtime.kv.pool.BackendKind,
    config: gpt_mod.Config,
    prompt_tokens: usize,
    max_tokens: usize,
) runtime.kv.pool.KvDType {
    if (backend_kind != .cuda or config.family != .gemma) return requested;
    switch (requested) {
        .polar4, .turbo3 => {},
        else => return requested,
    }
    const min_tokens = platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_TURBOQUANT_MIN_TOKENS") orelse 256;
    if (min_tokens == 0) return requested;
    const total_tokens = prompt_tokens + max_tokens;
    if (total_tokens < min_tokens) return .f32;
    if (requested == .turbo3 and !platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_ENABLE_TURBO3_KV")) {
        return .polar4;
    }
    return requested;
}

fn getenvBool(comptime name: [*:0]const u8) bool {
    return platform.env.getenvBool(name);
}

fn countPromptTokens(attention_mask: anytype) usize {
    var count: usize = 0;
    while (count < attention_mask.len and attention_mask[count] != 0) : (count += 1) {}
    return count;
}

test "metal stats compact json exposes generated quant and fallback counters" {
    var snapshot = ops.BackendDebugTimingSnapshot{ .native_quant_null = false };
    snapshot.provider.metal_runtime_last_frame_planned_command_operator_counts[1] = 2;
    snapshot.provider.metal_runtime_last_frame_planned_command_quant_dispatch_counts[2] = 3;
    snapshot.provider.metal_runtime_q8_0_linear_rows_2_8 = 4;
    snapshot.provider.metal_runtime_decode_gqa_split_calls = 31;
    snapshot.provider.metal_runtime_decode_gqa_split_min_kv_tokens = 32;
    snapshot.provider.metal_runtime_decode_gqa_split_below_min_kv_calls = 17;
    snapshot.provider.metal_runtime_generated_attention_flash_prefill_calls = 35;
    snapshot.provider.metal_runtime_generated_attention_flash_prefill_hd512_calls = 7;
    snapshot.provider.metal_runtime_attention_prefill_direct_kv_calls = 42;
    snapshot.provider.metal_runtime_prepared_frame_fast_path_calls = 29;
    snapshot.provider.metal_runtime_prepared_frame_fallback_calls = 2;
    snapshot.provider.quantized_gated_ffn_direct_successes = 28;
    snapshot.provider.quantized_gated_ffn_direct_fallbacks = 3;
    snapshot.provider.quantized_gated_ffn_backend_fallbacks = 4;
    snapshot.provider.quantized_gated_ffn_runtime_failures = 5;
    snapshot.provider.metal_stage_timing = .{
        .enabled = 1,
        .supported = 1,
        .complete = 1,
        .barrier_sample_count = 12,
        .prefill = .{ .sampled_frames = 1, .whole_frame_gpu_nanos = 100, .attention_nanos = 40, .ffn_nanos = 60 },
        .decode = .{ .sampled_frames = 5, .whole_frame_gpu_nanos = 500, .attention_nanos = 200, .ffn_nanos = 300 },
    };
    snapshot.provider.metal_runtime_q4_0_mmv_nr4_nsg2_dispatches = 37;
    snapshot.provider.metal_runtime_q4_0_mmv_nr8_nsg2_dispatches = 38;
    snapshot.provider.metal_runtime_q4_0_mmv_nr4_nsg4_dispatches = 39;
    snapshot.provider.metal_runtime_q4_0_mmv_nr8_nsg4_dispatches = 40;
    snapshot.provider.metal_runtime_q4_0_mmv_variant_fallbacks = 41;
    snapshot.provider.metal_runtime_q4_0_mm_sg_aligned_dispatches = 42;
    snapshot.provider.metal_runtime_q4_0_mm_sg_aligned_tail_dispatches = 43;
    snapshot.provider.metal_runtime_q4_0_mm_sg_unrolled_dispatches = 44;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr4_nsg2_dispatches = 45;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr8_nsg2_dispatches = 46;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr4_nsg4_dispatches = 47;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_nr8_nsg4_dispatches = 48;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mmv_variant_fallbacks = 49;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n64_aligned_dispatches = 50;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n64_tail_dispatches = 51;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n32_aligned_dispatches = 52;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mm_m32_n32_tail_dispatches = 53;
    snapshot.provider.metal_runtime_q4_0_pair_activation_mm_variant_fallbacks = 54;
    snapshot.provider.metal_runtime_jit_exact_q4_0_hits = 25;
    snapshot.provider.metal_runtime_jit_exact_q4_k_hits = 26;
    const generated_counts = &snapshot.provider.metal_runtime_antfly_generated_dispatch_counts;
    generated_counts[@backingInt(quant_matmul.GeneratedQuantFormatIndex.q8_0)][@backingInt(quant_matmul.GeneratedQuantEpilogueIndex.none)] = 5;
    generated_counts[@backingInt(quant_matmul.GeneratedQuantFormatIndex.q6_k)][@backingInt(quant_matmul.GeneratedQuantEpilogueIndex.bias)] = 24;
    generated_counts[@backingInt(quant_matmul.GeneratedQuantFormatIndex.q6_k)][@backingInt(quant_matmul.GeneratedQuantEpilogueIndex.bias_gelu)] = 6;
    snapshot.provider.active_decode_frame_fallbacks = 7;
    snapshot.provider.prefill_frame_execute_successes = 8;
    snapshot.provider.prefill_frame_execute_attempts = 9;
    snapshot.provider.metal_provider_quantized_runtime_mapped_fallbacks = 10;
    snapshot.provider.compressed_block_active_frame_bootstrap_misses = 11;
    snapshot.provider.metal_provider_quantized_runtime_mapped_failures = 12;
    snapshot.provider.a4b_moe_checkpoint_attempts = 3;
    snapshot.provider.a4b_moe_checkpoint_all_hit_tokens = 2;
    snapshot.provider.a4b_moe_checkpoint_miss_tokens = 1;
    snapshot.provider.a4b_moe_checkpoint_replays = 1;
    snapshot.provider.a4b_moe_projected_enabled = 1;
    snapshot.provider.a4b_moe_projected_layer_attempts = .{ 30, 30, 30, 30 };
    snapshot.provider.a4b_moe_projected_route_hits = .{ 100, 120, 140, 160 };
    snapshot.provider.a4b_moe_projected_route_misses = .{ 140, 120, 100, 80 };
    snapshot.provider.a4b_moe_projected_all_hit_layers = .{ 1, 2, 3, 4 };
    snapshot.provider.a4b_moe_projected_token_attempts = .{ 5, 5, 5, 5 };
    snapshot.provider.a4b_moe_projected_all_hit_tokens = .{ 0, 1, 2, 3 };

    const graph_stats = graph_mod.executor_stats.ExecutionStats{
        .quant_kernel_planned_ops = 12,
        .quant_kernel_handwritten_production = 13,
        .quant_kernel_generated_production = 14,
        .quant_kernel_unsupported_routes = 15,
        .quant_kernel_generated_candidates = 16,
        .quant_kernel_fallback_generated_artifact_missing = 17,
        .quant_kernel_fallback_generated_runtime_not_wired = 18,
        .quant_kernel_fallback_unsupported_format = 19,
        .quant_kernel_fallback_unsupported_shape = 27,
        .quant_kernel_fallback_unsupported_epilogue = 20,
        .quant_kernel_fallback_unsupported_backend = 21,
        .quant_kernel_fallback_tensor_core_repack_required = 22,
        .quant_kernel_fallback_unsupported = 23,
    };

    const json = try metalStatsCompactJson(std.testing.allocator, snapshot, graph_stats);
    defer std.testing.allocator.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
    defer parsed.deinit();

    const root = parsed.value.object;
    if (build_options.enable_metal and metal_runtime.metalDeviceAvailable()) {
        try std.testing.expect(root.get("device").? == .string);
        try std.testing.expect(root.get("device").?.string.len > 0);
        try std.testing.expect(root.get("device_registry_id").?.integer > 0);
    } else {
        try std.testing.expect(root.get("device").? == .null);
        try std.testing.expectEqual(@as(i64, 0), root.get("device_registry_id").?.integer);
    }
    try std.testing.expectEqual(false, root.get("native_quant_null").?.bool);
    try std.testing.expectEqual(@as(i64, 2), root.get("runtime_command_operators").?.object.get("mul_mv").?.integer);
    try std.testing.expectEqual(@as(i64, 3), root.get("runtime_command_operators").?.object.get("dispatch_small_batch").?.integer);
    try std.testing.expectEqual(@as(i64, 4), root.get("q8_0_dispatch").?.object.get("rows_2_8").?.integer);
    try std.testing.expectEqual(@as(i64, 31), root.get("attention_dispatch").?.object.get("decode_gqa_split").?.integer);
    try std.testing.expectEqual(@as(i64, 35), root.get("attention_dispatch").?.object.get("generated_flash_prefill").?.integer);
    try std.testing.expectEqual(@as(i64, 7), root.get("attention_dispatch").?.object.get("generated_flash_prefill_hd512").?.integer);
    try std.testing.expectEqual(@as(i64, 42), root.get("attention_dispatch").?.object.get("prefill_direct_kv").?.integer);
    try std.testing.expectEqual(@as(i64, 0), root.get("attention_dispatch").?.object.get("prefill_paged_kv").?.integer);
    try std.testing.expectEqual(@as(i64, 32), root.get("decode_gqa_split_policy").?.object.get("min_kv").?.integer);
    try std.testing.expectEqual(@as(i64, 17), root.get("decode_gqa_split_policy").?.object.get("below_min_kv").?.integer);
    try std.testing.expectEqual(@as(i64, 29), root.get("prepared_frame").?.object.get("fast_path").?.integer);
    try std.testing.expectEqual(@as(i64, 2), root.get("prepared_frame").?.object.get("fallback").?.integer);
    const prepared_gated_ffn = root.get("prepared_gated_ffn").?.object;
    try std.testing.expectEqual(@as(i64, 28), prepared_gated_ffn.get("direct_success").?.integer);
    try std.testing.expectEqual(@as(i64, 3), prepared_gated_ffn.get("direct_fallback").?.integer);
    try std.testing.expectEqual(@as(i64, 4), prepared_gated_ffn.get("backend_fallback").?.integer);
    try std.testing.expectEqual(@as(i64, 5), prepared_gated_ffn.get("runtime_failure").?.integer);
    const stage_timing = root.get("stage_timing_ns").?.object;
    try std.testing.expectEqualStrings("runtime_frame", stage_timing.get("scope").?.string);
    try std.testing.expectEqual(@as(i64, 1), stage_timing.get("complete").?.integer);
    try std.testing.expectEqual(@as(i64, 1), stage_timing.get("prefill").?.object.get("frames").?.integer);
    try std.testing.expectEqual(@as(i64, 300), stage_timing.get("decode").?.object.get("ffn").?.integer);
    const q4_0_policy = root.get("q4_0_policy").?.object;
    try std.testing.expectEqual(@as(i64, 37), q4_0_policy.get("mmv_nr4_nsg2").?.integer);
    try std.testing.expectEqual(@as(i64, 38), q4_0_policy.get("mmv_nr8_nsg2").?.integer);
    try std.testing.expectEqual(@as(i64, 39), q4_0_policy.get("mmv_nr4_nsg4").?.integer);
    try std.testing.expectEqual(@as(i64, 40), q4_0_policy.get("mmv_nr8_nsg4").?.integer);
    try std.testing.expectEqual(@as(i64, 41), q4_0_policy.get("mmv_variant_fallbacks").?.integer);
    try std.testing.expectEqual(@as(i64, 42), q4_0_policy.get("mm_sg_aligned").?.integer);
    try std.testing.expectEqual(@as(i64, 43), q4_0_policy.get("mm_sg_aligned_tail").?.integer);
    try std.testing.expectEqual(@as(i64, 44), q4_0_policy.get("mm_sg_unrolled").?.integer);
    const pair_policy = root.get("q4_0_pair_activation_policy").?.object;
    try std.testing.expectEqual(@as(i64, 45), pair_policy.get("mmv_nr4_nsg2").?.integer);
    try std.testing.expectEqual(@as(i64, 46), pair_policy.get("mmv_nr8_nsg2").?.integer);
    try std.testing.expectEqual(@as(i64, 47), pair_policy.get("mmv_nr4_nsg4").?.integer);
    try std.testing.expectEqual(@as(i64, 48), pair_policy.get("mmv_nr8_nsg4").?.integer);
    try std.testing.expectEqual(@as(i64, 49), pair_policy.get("mmv_variant_fallbacks").?.integer);
    try std.testing.expectEqual(@as(i64, 50), pair_policy.get("mm_m32_n64_aligned").?.integer);
    try std.testing.expectEqual(@as(i64, 51), pair_policy.get("mm_m32_n64_tail").?.integer);
    try std.testing.expectEqual(@as(i64, 52), pair_policy.get("mm_m32_n32_aligned").?.integer);
    try std.testing.expectEqual(@as(i64, 53), pair_policy.get("mm_m32_n32_tail").?.integer);
    try std.testing.expectEqual(@as(i64, 54), pair_policy.get("mm_variant_fallbacks").?.integer);
    try std.testing.expectEqual(@as(i64, 5), root.get("generated_quant_dispatch").?.object.get("q8_0_small_batch").?.integer);
    try std.testing.expectEqual(@as(i64, 24), root.get("generated_quant_dispatch").?.object.get("q6_k_small_batch_bias").?.integer);
    try std.testing.expectEqual(@as(i64, 6), root.get("generated_quant_dispatch").?.object.get("q6_k_small_batch_bias_gelu").?.integer);
    try std.testing.expectEqual(@as(i64, 35), root.get("metal_generated_quant").?.integer);
    try std.testing.expectEqual(@as(i64, 2), root.get("metal_generated_quant_family_count").?.integer);
    try std.testing.expectEqualStrings("q6_k", root.get("metal_generated_quant_top_family").?.string);
    try std.testing.expectEqual(@as(i64, 30), root.get("metal_generated_quant_top_count").?.integer);
    try std.testing.expectEqual(@as(i64, 25), root.get("jit_exact_dispatch").?.object.get("q4_0").?.integer);
    try std.testing.expectEqual(@as(i64, 26), root.get("jit_exact_dispatch").?.object.get("q4_k").?.integer);
    try std.testing.expectEqualStrings(
        "antfly_q8_0_small_batch_bias_msl_v1",
        root.get("generated_quant_routes").?.object.get("q8_0_small_batch_bias").?.object.get("kernel_id").?.string,
    );
    try std.testing.expectEqualStrings(
        "antfly_q6_k_small_batch_bias_msl_v1",
        root.get("generated_quant_routes").?.object.get("q6_k_small_batch_bias").?.object.get("kernel_id").?.string,
    );
    try std.testing.expectEqual(@as(i64, 12), root.get("quant_kernel_plan").?.object.get("planned").?.integer);
    try std.testing.expectEqual(@as(i64, 13), root.get("quant_kernel_plan").?.object.get("handwritten_production").?.integer);
    try std.testing.expectEqual(@as(i64, 14), root.get("quant_kernel_plan").?.object.get("generated_production").?.integer);
    try std.testing.expectEqual(@as(i64, 15), root.get("quant_kernel_plan").?.object.get("unsupported_routes").?.integer);
    try std.testing.expectEqual(@as(i64, 144), root.get("quant_kernel_plan").?.object.get("fast_path_misses").?.integer);
    try std.testing.expectEqual(@as(i64, 16), root.get("quant_kernel_plan").?.object.get("generated_candidates").?.integer);
    try std.testing.expectEqual(@as(i64, 17), root.get("quant_kernel_plan").?.object.get("generated_artifact_missing").?.integer);
    try std.testing.expectEqual(@as(i64, 18), root.get("quant_kernel_plan").?.object.get("generated_runtime_not_wired").?.integer);
    try std.testing.expectEqual(@as(i64, 19), root.get("quant_kernel_plan").?.object.get("unsupported_format").?.integer);
    try std.testing.expectEqual(@as(i64, 27), root.get("quant_kernel_plan").?.object.get("unsupported_shape").?.integer);
    try std.testing.expectEqual(@as(i64, 20), root.get("quant_kernel_plan").?.object.get("unsupported_epilogue").?.integer);
    try std.testing.expectEqual(@as(i64, 21), root.get("quant_kernel_plan").?.object.get("unsupported_backend").?.integer);
    try std.testing.expectEqual(@as(i64, 22), root.get("quant_kernel_plan").?.object.get("tensor_core_repack_required").?.integer);
    try std.testing.expectEqual(@as(i64, 23), root.get("quant_kernel_plan").?.object.get("unsupported").?.integer);
    try std.testing.expectEqualStrings("unsupported_shape", root.get("quant_kernel_plan").?.object.get("top_fallback_reason").?.string);
    try std.testing.expectEqual(@as(i64, 27), root.get("quant_kernel_plan").?.object.get("top_fallback_count").?.integer);
    try std.testing.expectEqual(@as(i64, 7), root.get("frame_fallbacks").?.object.get("decode_fallback").?.integer);
    try std.testing.expectEqual(@as(i64, 8), root.get("frame_fallbacks").?.object.get("prefill_execute").?.integer);
    try std.testing.expectEqual(@as(i64, 9), root.get("frame_fallbacks").?.object.get("prefill_execute_attempts").?.integer);
    const projected_arena = root.get("projected_expert_arena").?.object;
    try std.testing.expectEqual(@as(i64, 1), projected_arena.get("enabled").?.integer);
    try std.testing.expectEqual(@as(i64, 12), projected_arena.get("capacities").?.array.items[1].integer);
    try std.testing.expectEqual(@as(i64, 140), projected_arena.get("route_hits").?.array.items[2].integer);
    try std.testing.expectEqual(@as(i64, 80), projected_arena.get("route_misses").?.array.items[3].integer);
    try std.testing.expectEqual(@as(i64, 2), projected_arena.get("all_hit_tokens").?.array.items[2].integer);
    try std.testing.expectEqual(@as(i64, 10), root.get("residency").?.object.get("runtime_mapped_fallbacks").?.integer);
    try std.testing.expectEqual(@as(i64, 11), root.get("residency").?.object.get("active_frame_bootstrap_misses").?.integer);
    try std.testing.expectEqual(@as(i64, 12), root.get("residency").?.object.get("runtime_mapped_failures").?.integer);
    try std.testing.expectEqual(@as(i64, 3), root.get("residency").?.object.get("a4b_checkpoint_attempts").?.integer);
    try std.testing.expectEqual(@as(i64, 2), root.get("residency").?.object.get("a4b_checkpoint_all_hit_tokens").?.integer);
    try std.testing.expectEqual(@as(i64, 1), root.get("residency").?.object.get("a4b_checkpoint_miss_tokens").?.integer);
    try std.testing.expectEqual(@as(i64, 1), root.get("residency").?.object.get("a4b_checkpoint_replays").?.integer);
    try std.testing.expectEqual(@as(i64, 33), root.get("residency").?.object.get("misses").?.integer);

    const null_json = try metalStatsCompactJson(std.testing.allocator, null, .{});
    defer std.testing.allocator.free(null_json);
    try std.testing.expectEqualStrings("null", null_json);
}

test "metal stats compact json derives plan counters from runtime generated dispatches" {
    var snapshot = ops.BackendDebugTimingSnapshot{ .native_quant_null = false };
    const generated_counts = &snapshot.provider.metal_runtime_antfly_generated_dispatch_counts;
    // q8_0/none is a promoted production route; q5_k/bias_gelu is still a dev
    // candidate (q5_k/bias was promoted, so it no longer covers the candidate
    // branch of this test).
    generated_counts[@backingInt(quant_matmul.GeneratedQuantFormatIndex.q8_0)][@backingInt(quant_matmul.GeneratedQuantEpilogueIndex.none)] = 2;
    generated_counts[@backingInt(quant_matmul.GeneratedQuantFormatIndex.q5_k)][@backingInt(quant_matmul.GeneratedQuantEpilogueIndex.bias_gelu)] = 3;

    const json = try metalStatsCompactJson(std.testing.allocator, snapshot, .{});
    defer std.testing.allocator.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
    defer parsed.deinit();

    const plan = parsed.value.object.get("quant_kernel_plan").?.object;
    try std.testing.expectEqual(@as(i64, 5), plan.get("planned").?.integer);
    try std.testing.expectEqual(@as(i64, 0), plan.get("handwritten_production").?.integer);
    try std.testing.expectEqual(@as(i64, 2), plan.get("generated_production").?.integer);
    try std.testing.expectEqual(@as(i64, 0), plan.get("fast_path_misses").?.integer);
    try std.testing.expectEqual(@as(i64, 3), plan.get("generated_candidates").?.integer);
    try std.testing.expectEqualStrings("none", plan.get("top_fallback_reason").?.string);
    try std.testing.expectEqual(@as(i64, 0), plan.get("top_fallback_count").?.integer);
}

test "metal stats compact json derives plan counters from runtime handwritten dispatches" {
    var snapshot = ops.BackendDebugTimingSnapshot{ .native_quant_null = false };
    snapshot.provider.metal_runtime_q8_0_linear_rows_1 = 2;
    snapshot.provider.metal_runtime_q8_0_linear_rows_2_8 = 4;
    snapshot.provider.metal_runtime_q8_0_linear_rows_9_64 = 3;
    snapshot.provider.metal_runtime_q4_0_linear_reduce = 6;
    snapshot.provider.metal_runtime_q4_0_linear_reduce_rows_2_8 = 6;
    snapshot.provider.metal_runtime_q4_0_pair_activation_reduce = 5;
    snapshot.provider.metal_runtime_q6_k_linear_reduce = 10;
    snapshot.provider.metal_runtime_q6_k_linear_reduce_rows_1 = 3;
    snapshot.provider.metal_runtime_q6_k_high_row_mm_matrix_dispatches = 7;
    snapshot.provider.metal_runtime_lm_head_q4_q6_refine_dispatches = 7;
    snapshot.provider.metal_runtime_lm_head_q4_resident_sampling_rejections = 2;

    const json = try metalStatsCompactJson(std.testing.allocator, snapshot, .{});
    defer std.testing.allocator.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
    defer parsed.deinit();

    const q4_0 = parsed.value.object.get("q4_0_dispatch").?.object;
    try std.testing.expectEqual(@as(i64, 6), q4_0.get("linear_reduce").?.integer);
    try std.testing.expectEqual(@as(i64, 6), q4_0.get("linear_reduce_rows_2_8").?.integer);
    const k_quant = parsed.value.object.get("k_quant_dispatch").?.object;
    try std.testing.expectEqual(@as(i64, 10), k_quant.get("q6_linear_reduce").?.integer);
    try std.testing.expectEqual(@as(i64, 3), k_quant.get("q6_linear_reduce_rows_1").?.integer);
    try std.testing.expectEqual(@as(i64, 7), k_quant.get("q6_high_row_mm_matrix").?.integer);
    const refine = parsed.value.object.get("lm_head_q4_q6_refine").?.object;
    try std.testing.expectEqual(@as(i64, 7), refine.get("dispatches").?.integer);
    try std.testing.expectEqual(@as(i64, 2), refine.get("resident_sampling_rejections").?.integer);

    const plan = parsed.value.object.get("quant_kernel_plan").?.object;
    try std.testing.expectEqual(@as(i64, 30), plan.get("planned").?.integer);
    try std.testing.expectEqual(@as(i64, 30), plan.get("handwritten_production").?.integer);
    try std.testing.expectEqual(@as(i64, 0), plan.get("generated_production").?.integer);
    try std.testing.expectEqual(@as(i64, 0), plan.get("fast_path_misses").?.integer);
    try std.testing.expectEqual(@as(i64, 6), plan.get("generated_candidates").?.integer);
    try std.testing.expectEqualStrings("none", plan.get("top_fallback_reason").?.string);
    try std.testing.expectEqual(@as(i64, 0), plan.get("top_fallback_count").?.integer);
}

test "metal stats compact json saturates residency miss summary" {
    var provider = ops.NativeQuantTimingStats{};
    provider.metal_provider_quantized_runtime_mapped_fallbacks = std.math.maxInt(u64);
    provider.metal_provider_quantized_runtime_mapped_failures = 1;
    provider.compressed_block_active_frame_bootstrap_misses = 1;
    try std.testing.expectEqual(std.math.maxInt(u64), metalResidencyMisses(provider));
}

test "raw decode bench json includes metal compact stats" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fs.path.join(std.testing.allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "raw_decode_timing.json" });
    defer std.testing.allocator.free(path);

    var snapshot = ops.BackendDebugTimingSnapshot{ .native_quant_null = false };
    snapshot.provider.metal_runtime_last_frame_planned_command_quant_dispatch_counts[2] = 7;

    const graph_stats = graph_mod.executor_stats.ExecutionStats{
        .quant_kernel_planned_ops = 5,
        .quant_kernel_unsupported_routes = 2,
        .quant_kernel_generated_candidates = 3,
        .quant_kernel_fallback_unsupported_shape = 2,
    };

    try writeRawDecodeBenchJson(
        std.testing.allocator,
        std.testing.io,
        path,
        "test-model",
        "metal",
        .{
            .tokens = 4,
            .warmup_tokens = 1,
            .prompt_tokens = 2,
            .scope = "hidden_decode_no_lm_head_sampler",
            .device_warmup_ms = 3,
            .prefill_ms = 4,
            .warmup_ms = 5,
            .decode_ms = 6,
        },
        10,
        11,
        12,
        13,
        14,
        15,
        snapshot,
        graph_stats,
        null,
        null,
    );

    const actual = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, std.testing.allocator, .limited(128 * 1024));
    defer std.testing.allocator.free(actual);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, actual, .{});
    defer parsed.deinit();

    const metal = parsed.value.object.get("metal").?.object;
    try std.testing.expectEqual(@as(i64, 7), metal.get("runtime_command_operators").?.object.get("dispatch_small_batch").?.integer);
    try std.testing.expectEqual(@as(i64, 5), metal.get("quant_kernel_plan").?.object.get("planned").?.integer);
    try std.testing.expectEqual(@as(i64, 2), metal.get("quant_kernel_plan").?.object.get("fast_path_misses").?.integer);
    try std.testing.expectEqual(@as(i64, 3), metal.get("quant_kernel_plan").?.object.get("generated_candidates").?.integer);
    try std.testing.expectEqualStrings("unsupported_shape", metal.get("quant_kernel_plan").?.object.get("top_fallback_reason").?.string);
    try std.testing.expectEqual(@as(i64, 2), metal.get("quant_kernel_plan").?.object.get("top_fallback_count").?.integer);
}

test "Metal auto draft admission defaults off and stays Gemma4 MTP-only" {
    const opts = Options{
        .model_dir = "model",
        .prompt = "prompt",
        .backend = .metal,
        .speculation_policy = .auto,
    };
    try std.testing.expect(shouldSkipMetalAutoDraftLoadWithGate(opts, false, false));
    try std.testing.expect(shouldSkipMetalAutoDraftLoadWithGate(opts, true, false));
    try std.testing.expect(shouldSkipMetalAutoDraftLoadWithGate(opts, false, true));
    try std.testing.expect(!shouldSkipMetalAutoDraftLoadWithGate(opts, true, true));
}

test "draft KV backend follows the loaded draft session" {
    try std.testing.expectEqual(@as(?runtime.kv.pool.BackendKind, .native), generationKvBackendKind(.native));
    try std.testing.expectEqual(@as(?runtime.kv.pool.BackendKind, .metal), generationKvBackendKind(.metal));
    try std.testing.expectEqual(@as(?runtime.kv.pool.BackendKind, null), generationKvBackendKind(.pjrt));
    const mixed_draft: gpt_mod.Config = .{
        .family = .gemma,
        .hidden_size = 512,
        .num_hidden_layers = 6,
        .num_attention_heads = 8,
        .num_key_value_heads = 4,
        .position_encoding = .rope,
        .sliding_window = 1024,
        .sliding_window_pattern = 6,
    };
    const draft_pool = decoder_storage.poolPlan(.native, .f16, &mixed_draft, .{});
    try std.testing.expectEqual(runtime.kv.pool.BackendKind.native, draft_pool.backend);
    try std.testing.expectEqual(@as(?u32, null), draft_pool.sliding_window_size);
}

test "generate CLI rejects unsupported cache compaction before model loading" {
    try validateCacheCompactionOption(null);
    try std.testing.expectError(error.InvalidCompactionRatio, validateCacheCompactionOption(0.0));
    try std.testing.expectError(error.KvStorageCompactionNotSupported, validateCacheCompactionOption(0.5));
}

test "generate CLI recognizes help before required positional arguments" {
    try std.testing.expect(generateHelpRequested(&.{"--help"}));
    try std.testing.expect(generateHelpRequested(&.{"-h"}));
    try std.testing.expect(generateHelpRequested(&.{"help"}));
    try std.testing.expect(generateHelpRequested(&.{ "model", "prompt", "--help" }));
    try std.testing.expect(!generateHelpRequested(&.{ "model", "help" }));
}

test "parseArgs accepts artifact dir" {
    const opts = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--backend",
        "xla",
        "--artifact-dir",
        "/tmp/artifacts",
        "--max-tokens",
        "1",
        "--raw-prompt",
    });
    try std.testing.expectEqual(BackendChoice.xla, opts.backend);
    try std.testing.expectEqualStrings("/tmp/artifacts", opts.artifact_dir.?);
    try std.testing.expectEqual(@as(i32, 1), opts.max_tokens);
    try std.testing.expect(opts.raw_prompt);
}

test "A4B envelope knobs build the explicit request; the old flags are gone" {
    var opts = try parseArgs(&.{ "/tmp/model", "hello" });
    try std.testing.expect(a4bInferenceRequest(opts) == null);
    opts.a4b_residency_mode = .streamed;
    opts.a4b_memory_budget_mb = 4096;
    opts.a4b_kv_budget_mb = 768;
    opts.a4b_scratch_reserve_mb = 256;
    opts.a4b_load_strategy = .pipeline;
    opts.a4b_load_workers = 6;
    opts.a4b_load_staging_mb = 384;
    opts.a4b_prepared_pack = .required;
    opts.a4b_drop_host_cache_after_load = true;
    opts.a4b_options_explicit = true;
    const request = a4bInferenceRequest(opts).?;
    try std.testing.expectEqual(ops.A4bResidencyMode.streamed, request.residency_mode);
    try std.testing.expectEqual(@as(u32, 4096), request.memory_budget_mb);
    try std.testing.expectEqual(@as(u32, 768), request.kv_budget_mb);
    try std.testing.expectEqual(@as(u32, 256), request.scratch_reserve_mb);
    try std.testing.expectEqual(ops.A4bLoadStrategy.pipeline, request.load_strategy);
    try std.testing.expectEqual(@as(u8, 6), request.load_workers);
    try std.testing.expectEqual(@as(u32, 384), request.load_staging_mb);
    try std.testing.expectEqual(ops.A4bPreparedPackMode.required, request.prepared_pack);
    try std.testing.expect(request.drop_host_cache_after_load);
    try std.testing.expect(!serverGenerateSupportsOptions(opts));
    for ([_][]const u8{ "--a4b-residency-mode", "--a4b-memory-budget-mb", "--a4b-kv-budget-mb", "--a4b-metal-long-prefill", "--a4b-pipeline-stage" }) |flag|
        try std.testing.expectError(error.InvalidArguments, parseArgs(&.{ "/tmp/model", "hello", flag, "1" }));
}

test "parseArgs preserves explicit chat template thinking mode" {
    const disabled = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--disable-thinking",
    });
    try std.testing.expectEqual(@as(?bool, false), disabled.enable_thinking);

    const enabled = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--enable-thinking",
    });
    try std.testing.expectEqual(@as(?bool, true), enabled.enable_thinking);
}

test "parseArgs accepts compiled target" {
    const opts = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--backend",
        "xla",
        "--mode",
        "compiled",
        "--compiled-target",
        "whole-model",
    });
    try std.testing.expectEqual(BackendChoice.xla, opts.backend);
    try std.testing.expectEqual(ExecutionMode.compiled, opts.mode.?);
    try std.testing.expectEqual(CompiledTarget.whole_model, opts.compiled_target.?);
}

test "parseArgs accepts kernel JIT profile output" {
    const opts = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--backend",
        "metal",
        "--kernel-jit-profile-out",
        "/tmp/profile.json",
    });
    try std.testing.expectEqualStrings("/tmp/profile.json", opts.kernel_jit_profile_out.?);
    if (build_options.enable_metal) {
        try std.testing.expectEqual(kernel_jit.Mode.shadow, (try validateKernelJitOptions(std.testing.io, opts)).mode);
    } else {
        try std.testing.expectError(error.KernelJitProfileRequiresMetalBackend, validateKernelJitOptions(std.testing.io, opts));
    }

    try std.testing.expectError(error.MissingKernelJitProfileOut, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-profile-out",
    }));
    try std.testing.expectError(error.InvalidKernelJitProfileOut, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-profile-out",
        "",
    }));
}

test "parseArgs accepts native kernel JIT configuration" {
    const opts = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--backend",
        "metal",
        "--kernel-jit-mode",
        "on",
        "--kernel-jit-cache-dir",
        "/tmp/jit-cache",
        "--kernel-jit-max-cache-mb",
        "256",
        "--kernel-jit-preload-budget-ms",
        "120000",
        "--kernel-jit-qualified-profile",
        "/tmp/profile.json",
    });
    try std.testing.expectEqual(kernel_jit.Mode.on, opts.kernel_jit.mode);
    try std.testing.expectEqualStrings("/tmp/jit-cache", opts.kernel_jit.cache_dir.?);
    try std.testing.expectEqual(@as(usize, 256), opts.kernel_jit.max_cache_bytes_mb);
    try std.testing.expectEqual(@as(u64, 120_000), opts.kernel_jit.preload_budget_ms);
    try std.testing.expectEqualStrings("/tmp/profile.json", opts.kernel_jit.qualified_profile_path.?);
    try std.testing.expect(opts.kernel_jit_options_explicit);
    if (build_options.enable_metal) {
        _ = try validateKernelJitOptions(std.testing.io, opts);
    } else {
        try std.testing.expectError(error.KernelJitProfileRequiresMetalBackend, validateKernelJitOptions(std.testing.io, opts));
    }

    try std.testing.expectError(error.MissingKernelJitMode, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-mode",
    }));
    try std.testing.expectError(error.InvalidKernelJitMode, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-mode",
        "automatic",
    }));
    try std.testing.expectError(error.InvalidKernelJitQualifiedProfilePath, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-qualified-profile",
        "",
    }));
}

test "parseArgs accepts isolated target and draft kernel JIT profiles" {
    const capture_opts = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--backend",
        "metal",
        "--draft-model",
        "/tmp/draft",
        "--kernel-jit-profile-out",
        "/tmp/target-capture.json",
        "--kernel-jit-draft-profile-out",
        "/tmp/draft-capture.json",
    });
    try std.testing.expectEqualStrings("/tmp/target-capture.json", capture_opts.kernel_jit_profile_out.?);
    try std.testing.expectEqualStrings("/tmp/draft-capture.json", capture_opts.kernel_jit_draft_profile_out.?);
    if (build_options.enable_metal) {
        const target_config = try validateKernelJitOptions(std.testing.io, capture_opts);
        try std.testing.expectEqual(kernel_jit.Mode.shadow, target_config.mode);
        try std.testing.expect(target_config.profile_capture_only);
        try std.testing.expect((try draftKernelJitConfig(target_config, null, true)).profile_capture_only);
        try std.testing.expect(!(try draftKernelJitConfig(target_config, null, false)).profile_capture_only);
    } else {
        try std.testing.expectError(error.KernelJitProfileRequiresMetalBackend, validateKernelJitOptions(std.testing.io, capture_opts));
    }

    const qualified_opts = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--backend",
        "metal",
        "--draft-model",
        "/tmp/draft",
        "--kernel-jit-mode",
        "on",
        "--kernel-jit-qualified-profile",
        "/tmp/target-qualified.json",
        "--kernel-jit-draft-qualified-profile",
        "/tmp/draft-qualified.json",
    });
    if (build_options.enable_metal) {
        const target_config = try validateKernelJitOptions(std.testing.io, qualified_opts);
        const draft_config = try draftKernelJitConfig(target_config, qualified_opts.kernel_jit_draft_qualified_profile, false);
        try std.testing.expectEqualStrings("/tmp/target-qualified.json", target_config.qualified_profile_path.?);
        try std.testing.expectEqualStrings("/tmp/draft-qualified.json", draft_config.qualified_profile_path.?);
        try std.testing.expect((try draftKernelJitConfig(target_config, null, false)).qualified_profile_path == null);

        var draft_only_opts = qualified_opts;
        draft_only_opts.kernel_jit.qualified_profile_path = null;
        const draft_only_target = try validateKernelJitOptions(std.testing.io, draft_only_opts);
        try std.testing.expect(draft_only_target.qualified_profile_path == null);
        try std.testing.expectEqualStrings(
            "/tmp/draft-qualified.json",
            (try draftKernelJitConfig(draft_only_target, draft_only_opts.kernel_jit_draft_qualified_profile, false)).qualified_profile_path.?,
        );

        var required_target = target_config;
        required_target.mode = .required;
        const unprofiled_draft = try draftKernelJitConfig(required_target, null, false);
        try std.testing.expectEqual(kernel_jit.Mode.off, unprofiled_draft.mode);
        try std.testing.expect(!unprofiled_draft.profile_capture_only);
        const required_draft = try draftKernelJitConfig(required_target, "/tmp/draft-qualified.json", false);
        try std.testing.expectEqual(kernel_jit.Mode.required, required_draft.mode);
    } else {
        try std.testing.expectError(error.KernelJitProfileRequiresMetalBackend, validateKernelJitOptions(std.testing.io, qualified_opts));
    }

    try std.testing.expectError(error.MissingKernelJitDraftProfileOut, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-draft-profile-out",
    }));
    try std.testing.expectError(error.InvalidKernelJitProfileOut, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-draft-profile-out",
        "",
    }));
    try std.testing.expectError(error.MissingKernelJitDraftQualifiedProfile, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-draft-qualified-profile",
    }));
    try std.testing.expectError(error.InvalidKernelJitQualifiedProfilePath, parseArgs(&.{
        "/tmp/model",
        "hello",
        "--kernel-jit-draft-qualified-profile",
        "",
    }));
}

test "native kernel JIT profile policy is fail closed" {
    try std.testing.expectError(
        error.KernelJitTargetDraftProfileOutputConflict,
        validateKernelJitOptions(std.testing.io, .{
            .model_dir = "/tmp/model",
            .prompt = "hello",
            .backend = .metal,
            .draft_model = "/tmp/draft",
            .kernel_jit_profile_out = "/tmp/capture.json",
            .kernel_jit_draft_profile_out = "/tmp/capture.json",
        }),
    );
    try std.testing.expectError(
        error.KernelJitTargetDraftProfileOutputConflict,
        validateKernelJitOptions(std.testing.io, .{
            .model_dir = "/tmp/model",
            .prompt = "hello",
            .backend = .metal,
            .draft_model = "/tmp/draft",
            .kernel_jit_profile_out = "capture.json",
            .kernel_jit_draft_profile_out = "./capture.json",
        }),
    );
    try std.testing.expectError(
        error.KernelJitProfileRequiresMetalBackend,
        validateKernelJitOptions(std.testing.io, .{
            .model_dir = "/tmp/model",
            .prompt = "hello",
            .backend = .native,
            .kernel_jit_profile_out = "/tmp/capture.json",
        }),
    );
    try std.testing.expectError(
        error.KernelJitProfileRequiresMetalBackend,
        validateKernelJitOptions(std.testing.io, .{
            .model_dir = "/tmp/model",
            .prompt = "hello",
            .backend = .cuda,
            .kernel_jit = .{ .mode = .on, .qualified_profile_path = "/tmp/qualified.json" },
        }),
    );
    const explicit_off = try parseArgs(&.{
        "/tmp/model",
        "hello",
        "--backend",
        "metal",
        "--kernel-jit-mode",
        "off",
        "--kernel-jit-profile-out",
        "/tmp/capture.json",
    });
    try std.testing.expectError(
        error.KernelJitProfileCaptureRequiresShadow,
        validateKernelJitOptions(std.testing.io, explicit_off),
    );
    try std.testing.expectError(
        error.KernelJitDraftProfileRequiresDraftModel,
        validateKernelJitOptions(std.testing.io, .{
            .model_dir = "/tmp/model",
            .prompt = "hello",
            .backend = .metal,
            .kernel_jit_draft_profile_out = "/tmp/draft-capture.json",
        }),
    );
    try std.testing.expectError(
        error.KernelJitDraftProfileRequiresDraftModel,
        validateKernelJitOptions(std.testing.io, .{
            .model_dir = "/tmp/model",
            .prompt = "hello",
            .backend = .metal,
            .kernel_jit = .{ .mode = .on },
            .kernel_jit_draft_qualified_profile = "/tmp/draft-qualified.json",
        }),
    );
    try std.testing.expectError(
        error.KernelJitQualifiedProfileCaptureConflict,
        validateKernelJitOptions(std.testing.io, .{
            .model_dir = "/tmp/model",
            .prompt = "hello",
            .backend = .metal,
            .kernel_jit = .{ .mode = .on, .qualified_profile_path = "/tmp/qualified.json" },
            .kernel_jit_profile_out = "/tmp/capture.json",
        }),
    );
}

test "explicit local kernel JIT options bypass only ambient server routing" {
    const ambient = "http://127.0.0.1:8090";
    try std.testing.expectEqualStrings(ambient, selectedServerUrl(.{
        .model_dir = "/tmp/model",
        .prompt = "hello",
    }, ambient).?);
    try std.testing.expect(selectedServerUrl(.{
        .model_dir = "/tmp/model",
        .prompt = "hello",
        .kernel_jit_options_explicit = true,
    }, ambient) == null);
    try std.testing.expectEqualStrings("http://explicit:8090", selectedServerUrl(.{
        .model_dir = "/tmp/model",
        .prompt = "hello",
        .server_url = "http://explicit:8090",
        .kernel_jit_options_explicit = true,
    }, ambient).?);
}

test "parseArgs accepts server URL" {
    const opts = try parseArgs(&.{
        "gemma-e2b",
        "hello",
        "--server",
        "http://127.0.0.1:8090",
        "--require-server",
        "--stream",
        "--max-tokens",
        "4",
    });
    try std.testing.expectEqualStrings("gemma-e2b", opts.model_dir);
    try std.testing.expectEqualStrings("http://127.0.0.1:8090", opts.server_url.?);
    try std.testing.expect(opts.require_server);
    try std.testing.expect(opts.stream);
    try std.testing.expectEqual(@as(i32, 4), opts.max_tokens);
}

test "server generate routes metal requests to whole model" {
    const opts = Options{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
    };
    try std.testing.expectEqualStrings("compiled", serverGenerateModeName(opts).?);
    try std.testing.expectEqualStrings("whole-model", serverGenerateCompiledTargetName(opts).?);
}

test "server generate rejects unsupported server options" {
    try std.testing.expect(serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .print_token_ids = true,
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .prefill_chunk_size = 64,
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .backend_budget_mb = 4096,
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .artifact_dir = "/tmp/artifacts",
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .speculation_policy = .force,
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .json_timing_path = "/tmp/timing.json",
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .kernel_jit_profile_out = "/tmp/profile.json",
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .metal,
        .kernel_jit_options_explicit = true,
    }));
    try std.testing.expect(!serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .cuda,
        .raw_decode_bench = true,
    }));
    try std.testing.expect(serverGenerateSupportsOptions(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .cuda,
        .ignore_eos = true,
    }));
}

test "server generate forwards only explicit ignore eos" {
    const messages = [_]api.ChatMessage{.{
        .role = .user,
        .content = .{ .string = "hello" },
    }};
    const defaults = serverGenerateRequest(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .cuda,
    }, &messages);
    const default_body = try serializeServerGenerateRequest(std.testing.allocator, defaults);
    defer std.testing.allocator.free(default_body);
    try std.testing.expect(std.mem.indexOf(u8, default_body, "\"ignore_eos\"") == null);

    const controlled = serverGenerateRequest(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .cuda,
        .ignore_eos = true,
    }, &messages);
    const controlled_body = try serializeServerGenerateRequest(std.testing.allocator, controlled);
    defer std.testing.allocator.free(controlled_body);
    try std.testing.expect(std.mem.indexOf(u8, controlled_body, "\"ignore_eos\":true") != null);
}

test "server generate stream requests terminal usage accounting" {
    const messages = [_]api.ChatMessage{.{
        .role = .user,
        .content = .{ .string = "hello" },
    }};
    const request = serverGenerateRequest(.{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .cuda,
        .stream = true,
    }, &messages);
    const body = try serializeServerGenerateRequest(std.testing.allocator, request);
    defer std.testing.allocator.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"stream_options\":{\"include_usage\":true}") != null);
}

test "server generate forwards supported speculation options" {
    const opts = Options{
        .model_dir = "gemma-e2b",
        .prompt = "hello",
        .backend = .cuda,
        .draft_model = "gemma-e2b-mtp",
        .speculative_k = 7,
        .speculation_policy = .force,
        .speculation_calibration = .positive,
    };
    try std.testing.expect(serverGenerateSupportsOptions(opts));

    const messages = [_]api.ChatMessage{.{
        .role = .user,
        .content = .{ .string = opts.prompt },
    }};
    const request = serverGenerateRequest(opts, &messages);
    const body = try serializeServerGenerateRequest(std.testing.allocator, request);
    defer std.testing.allocator.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"draft_model\":\"gemma-e2b-mtp\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"speculative_k\":7") != null);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"speculation_policy\":\"force\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, body, "\"speculation_calibration\":\"positive\"") != null);
}

test "server generate stream retains final speculation status" {
    var writer = ServerGenerateSseWriter{ .allocator = std.testing.allocator };
    defer writer.deinit();
    try writer.writeAll(
        "data: {\"id\":\"chunk-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gemma-e2b\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"speculation\":{\"policy\":\"auto\",\"calibration\":\"probe\",\"decision\":\"disabled_slow\",\"disabled_reason\":\"mtp_auto_cost_probe_slow\"}}\n\n",
    );
    try writer.writeAll(
        "data: {\"id\":\"chunk-2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gemma-e2b\",\"choices\":[],\"usage\":{\"prompt_tokens\":2003,\"completion_tokens\":300,\"total_tokens\":2303}}\n\n",
    );
    try writer.finish();
    try std.testing.expectEqualStrings(
        "speculation: policy=auto calibration=probe decision=disabled_slow disabled_reason=mtp_auto_cost_probe_slow",
        writer.speculation_summary.?,
    );
    try std.testing.expectEqual(api.FinishReason.stop, writer.finish_reason.?);
    try std.testing.expectEqual(@as(i64, 2003), writer.usage.?.prompt_tokens);
    try std.testing.expectEqual(@as(i64, 300), writer.usage.?.completion_tokens);
}

test "server model name strips local models dir prefix" {
    try std.testing.expectEqualStrings(
        "ggml-org/gemma-4-e2b-it-gguf",
        stripDefaultModelsDir(
            "/Users/alice",
            "/Users/alice/.antfly/inference/models/ggml-org/gemma-4-e2b-it-gguf",
        ).?,
    );
    try std.testing.expect(stripDefaultModelsDir(
        "/Users/alice",
        "/tmp/models/ggml-org/gemma-4-e2b-it-gguf",
    ) == null);
}

test "only explicit prepared A4B may route compiled whole model through live executor" {
    const opts = Options{
        .model_dir = "/tmp/model",
        .prompt = "hello",
        .backend = .metal,
        .mode = .compiled,
        .compiled_target = .whole_model,
    };
    try std.testing.expect(!liveWholeModelExecutorRequestedForPreparedA4b(&opts, false));
    try std.testing.expect(liveWholeModelExecutorRequestedForPreparedA4b(&opts, true));
}

test "live whole-model route uses the shared KV capacity policy" {
    const gpt_config = gpt_mod.Config{
        .family = .gemma,
        .num_hidden_layers = 6,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 6,
        .ple_hidden_size = 256,
    };
    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.full_history,
        generation.generationKvCapacityPolicyForRoute(.standard, gpt_config, .{}, .f16),
    );
    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.full_history,
        generation.generationKvCapacityPolicyForRoute(.metal_whole_model, gpt_config, .{
            .prompt_cache_enabled = true,
        }, .f16),
    );
    try std.testing.expectEqual(
        runtime.tier.memory.GenerationKvCapacityPolicy.full_history,
        generation.generationKvCapacityPolicyForRoute(.metal_whole_model, gpt_config, .{
            .cache_compaction_ratio = 0.5,
        }, .f16),
    );
}

test "live whole-model prewarm stays within admitted prefill geometry" {
    try std.testing.expectEqual(
        @as(usize, 128),
        liveWholeModelPrefillChunkSize(.{ .prefill_chunk_size = 128 }, 65_536),
    );
    try std.testing.expectEqual(
        @as(usize, 64),
        liveWholeModelPrefillChunkSize(.{ .prefill_chunk_size = 128 }, 64),
    );
    try std.testing.expectEqual(
        runtime.tier.memory.generation_default_prefill_chunk_tokens,
        liveWholeModelPrefillChunkSize(.{}, 65_536),
    );
}

test "live whole-model first greedy token honors configured suppression" {
    const allocator = std.testing.allocator;
    var config = gpt_mod.Config{ .vocab_size = 3, .suppress_token_ids_len = 1 };
    config.suppress_token_ids[0] = 1;
    var output = graph_mod.model_runtime.ModelOutput{ .logits = try allocator.dupe(f32, &.{ 0, 9, 8 }) };
    defer output.deinit(allocator);
    try std.testing.expectEqual(@as(i32, 2), try liveWholeModelFirstGreedyToken(&output, allocator, &config));
    try std.testing.expectEqualSlices(f32, &.{ 0, 9, 8 }, try output.hostLogits(allocator));
}

test "live whole-model generation excludes all EOS tokens unless ignored" {
    var gpt_config = gpt_mod.Config{
        .eos_token_id = 7,
        .extra_eos_token_ids_len = 1,
    };
    gpt_config.extra_eos_token_ids[0] = 9;

    try std.testing.expect(liveWholeModelShouldStopOnEos(gpt_config, false, 7));
    try std.testing.expect(liveWholeModelShouldStopOnEos(gpt_config, false, 9));
    try std.testing.expect(!liveWholeModelShouldStopOnEos(gpt_config, false, 4));
    try std.testing.expect(!liveWholeModelShouldStopOnEos(gpt_config, true, 7));
    try std.testing.expect(!liveWholeModelShouldStopOnEos(gpt_config, false, -1));
}

test "teacher-force token IDs accept delimiters and reject malformed input" {
    const allocator = std.testing.allocator;
    const ids = try parseTeacherForceTokenIdsValue(allocator, "1, 2\t3\n4");
    defer allocator.free(ids);
    try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3, 4 }, ids);

    try std.testing.expectError(
        error.InvalidTeacherForceTokenIds,
        parseTeacherForceTokenIdsValue(allocator, ""),
    );
    try std.testing.expectError(
        error.InvalidTeacherForceTokenIds,
        parseTeacherForceTokenIdsValue(allocator, "1,nope,3"),
    );
}

test "teacher forcing requires a dump path and never truncates its token contract" {
    const ids = [_]i32{ 1, 2, 3 };
    try std.testing.expectEqual(@as(usize, 7), try diagnosticGenerateTokenLimit(7, null, null));
    try std.testing.expectError(
        error.TeacherForceRequiresLogitDump,
        diagnosticGenerateTokenLimit(3, &ids, null),
    );
    try std.testing.expectError(
        error.TeacherForceTokenCountExceedsMaxTokens,
        diagnosticGenerateTokenLimit(2, &ids, "/tmp/logits"),
    );
    try std.testing.expectError(
        error.TeacherForceTokenCountExceedsMaxTokens,
        diagnosticGenerateTokenLimit(0, &ids, "/tmp/logits"),
    );
    try std.testing.expectEqual(
        @as(usize, ids.len),
        try diagnosticGenerateTokenLimit(8, &ids, "/tmp/logits"),
    );
}

extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern fn unsetenv(name: [*:0]const u8) c_int;

test "cuda gemma prefill prewarm defaults on with bidirectional env overrides" {
    const allocator = std.testing.allocator;
    const names = [_][:0]const u8{
        "ANTFLY_INFERENCE_DISABLE_GEMMA_PREFILL_PREWARM",
        "ANTFLY_INFERENCE_CUDA_DISABLE_GEMMA_PREFILL_PREWARM",
        "ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM",
        "ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM",
    };
    var saved: [names.len]?[:0]u8 = @splat(null);
    defer for (names, saved) |name, value| {
        if (value) |owned| {
            _ = setenv(name.ptr, owned.ptr, 1);
            allocator.free(owned);
        } else {
            _ = unsetenv(name.ptr);
        }
    };
    for (names, &saved) |name, *slot| {
        if (platform.env.getenv(name.ptr)) |value| slot.* = try allocator.dupeSentinel(u8, value, 0);
        _ = unsetenv(name.ptr);
    }

    // Unset: promoted default-on.
    try std.testing.expect(cudaGemmaPrefillPrewarmEnabled());

    // Explicit 0 on either enable variable disables.
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM", "0", 1));
    try std.testing.expect(!cudaGemmaPrefillPrewarmEnabled());
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM", "1", 1));
    try std.testing.expect(cudaGemmaPrefillPrewarmEnabled());
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM", "0", 1));
    try std.testing.expect(!cudaGemmaPrefillPrewarmEnabled());
    try std.testing.expectEqual(@as(c_int, 0), unsetenv("ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM"));

    // Either explicit false wins when both enable variables are configured.
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM", "1", 1));
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM", "0", 1));
    try std.testing.expect(!cudaGemmaPrefillPrewarmEnabled());
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM", "0", 1));
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_CUDA_GEMMA_PREFILL_PREWARM", "1", 1));
    try std.testing.expect(!cudaGemmaPrefillPrewarmEnabled());
    try std.testing.expectEqual(@as(c_int, 0), unsetenv("ANTFLY_INFERENCE_GEMMA_PREFILL_PREWARM"));

    // The DISABLE variables always win.
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_CUDA_DISABLE_GEMMA_PREFILL_PREWARM", "1", 1));
    try std.testing.expect(!cudaGemmaPrefillPrewarmEnabled());
    try std.testing.expectEqual(@as(c_int, 0), unsetenv("ANTFLY_INFERENCE_CUDA_DISABLE_GEMMA_PREFILL_PREWARM"));
    try std.testing.expectEqual(@as(c_int, 0), setenv("ANTFLY_INFERENCE_DISABLE_GEMMA_PREFILL_PREWARM", "1", 1));
    try std.testing.expect(!cudaGemmaPrefillPrewarmEnabled());
}

test "native generation raw budget overrides preserve omitted composite and scratch provenance" {
    const mib = runtime.tier.memory.bytes_per_mib;
    var opts: Options = .{ .model_dir = "unused", .prompt = "unused", .host_budget_mb = 3 };
    const raw = try budgetOverrideLimits(opts);
    try std.testing.expectEqual(@as(usize, 3 * mib), raw.host_limit_bytes);
    try std.testing.expectEqual(@as(usize, 0), raw.combined_limit_bytes);
    try std.testing.expectEqual(@as(usize, 0), raw.scratch_limit_bytes);
    const applied = try applyBudgetOverrides(.{ .backend_limit_bytes = 7 * mib }, opts);
    try std.testing.expectEqual(@as(usize, 10 * mib), applied.combined_limit_bytes);
    opts.combined_budget_mb = 4;
    opts.scratch_budget_mb = 2;
    const explicit = try budgetOverrideLimits(opts);
    try std.testing.expectEqual(@as(usize, 4 * mib), explicit.combined_limit_bytes);
    try std.testing.expectEqual(@as(usize, 2 * mib), explicit.scratch_limit_bytes);
    opts.host_budget_mb = std.math.maxInt(usize);
    try std.testing.expectError(error.Overflow, budgetOverrideLimits(opts));
}

test "native generate artifact tokenizer admission rejects oversized parse before lookup" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = "x" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"llama\",\"hidden_size\":4,\"num_hidden_layers\":1,\"num_attention_heads\":2,\"intermediate_size\":8,\"vocab_size\":2}" });
    const json = "{\"version\":\"1.0\",\"model\":{\"type\":\"BPE\",\"vocab\":{\"a\":0,\"b\":1},\"merges\":[]}}";
    const padded = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(padded);
    @memset(padded, ' ');
    @memcpy(padded[0..json.len], json);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "tokenizer.json", .data = padded });
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    var budget = ModelLoadBudget{ .allocator = a, .io = std.testing.io, .options = .{
        .model_dir = root,
        .prompt = "a",
        .backend = .xla,
        .max_tokens = 1,
        .host_budget_mb = 1,
        .combined_budget_mb = 1,
    } };
    var resources = try model_manager_mod.ModelManager.SharedResources.init(a, try budgetOverrides(budget.options).toByteLimits());
    defer resources.deinit();
    budget.resources = &resources;
    // Weights fit, but tokenizer construction must fail before parsing.
    try std.testing.expectError(error.ResourceLimitExceeded, native_run_artifact.tryRunMatchingArtifact(a, std.testing.io, root, "xla", root, "a", true, true, try budget.policy()));
    var observer = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
    defer observer.deinit();
    try budget.configure(&observer);
    try std.testing.expectEqual(@as(usize, 0), observer.currentAdmissionAmounts().hostTotalBytes());
}

test "native generate admits target draft transients beside residency and shrinks prefill" {
    for ([_]usize{ 0, 4096 }) |media_bytes| {
        const a = std.testing.allocator;
        const memory = runtime.tier.memory;
        const cfg = gpt_mod.Config{
            .family = .llama,
            .hidden_size = 128,
            .num_hidden_layers = 4,
            .num_attention_heads = 4,
            .num_key_value_heads = 4,
            .intermediate_size = 256,
            .vocab_size = 1024,
        };
        const small = try memory.AdmissionAmounts.fromEstimate(try memory.estimateGptGeneration(.native, .f16, cfg, 256, 1, 32));
        const large = try memory.AdmissionAmounts.fromEstimate(try memory.estimateGptGeneration(.native, .f16, cfg, 256, 1, 256));
        const resident_bytes = 4 * large.hostTotalBytes();
        const limits = memory.Limits{ .host_limit_bytes = resident_bytes + 2 * small.hostTotalBytes() + media_bytes, .combined_limit_bytes = resident_bytes + 2 * small.hostTotalBytes() + media_bytes };
        var resources = try model_manager_mod.ModelManager.SharedResources.init(a, limits);
        defer resources.deinit();
        var manager = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
        defer manager.deinit();
        try (model_manager_mod.ModelLoadPolicy{ .limits = limits, .resources = &resources }).configure(&manager);
        var residency = try manager.admitHostPreflight(resident_bytes);
        defer residency.release();
        const session = backends.Session{ .ptr = undefined, .vtable = undefined };
        const component = memory.GptGenerationBudgetComponent{ .backend = .native, .kv_dtype = .f16, .config = cfg };
        const components = [_]memory.GptGenerationBudgetComponent{ component, component };
        var budget = memory.RunBudget.init(limits);
        var credit = try @import("pipelines/preprocessing_memory.zig").BudgetCredit.reserve(&budget, media_bytes);
        defer credit.deinit();
        var chunk = try memory.reserveGptGenerationAtLargestChunk(&budget, &components, 256, 1, 256);
        try std.testing.expectEqual(@as(usize, 256), chunk);
        {
            var lease = try acquireCliGenerationResources(&manager, session, session, &components, limits, 256, 1, &chunk, &budget, .{ .host_scratch_bytes = media_bytes });
            defer lease.release();
            try std.testing.expectEqual(@as(usize, 32), chunk);
            try std.testing.expectEqual(media_bytes + 2 * small.scratchTotalBytes(), budget.scratchTotalBytes());
            try std.testing.expectEqual(limits.host_limit_bytes, manager.currentAdmissionAmounts().hostTotalBytes());
        }
        try std.testing.expectEqual(resident_bytes, manager.currentAdmissionAmounts().hostTotalBytes());
        var extra = try manager.admitHostPreflight(small.hostTotalBytes());
        defer extra.release();
        const before = manager.currentAdmissionAmounts();
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, acquireCliGenerationResources(&manager, session, session, &components, limits, 256, 1, &chunk, &budget, .{ .host_scratch_bytes = media_bytes }));
        try std.testing.expectEqualDeep(before, manager.currentAdmissionAmounts());
    }
}

test "native generation file prompts avoid process argument limits" {
    const file = try parseArgs(&.{ "model", "--prompt-file", "long.txt", "--audio", "clip.wav", "--backend", "cuda" });
    try std.testing.expectEqualStrings("long.txt", file.prompt_file.?);
    try std.testing.expectEqualStrings("", file.prompt);
    try std.testing.expectEqual(@as(usize, 1), file.audio_count);
    try std.testing.expectEqual(BackendChoice.cuda, file.backend);
    const ordinary = try parseArgs(&.{ "model", "keep positional prompts" });
    try std.testing.expect(ordinary.prompt_file == null);
    try std.testing.expectEqualStrings("keep positional prompts", ordinary.prompt);
    try std.testing.expectError(error.MissingPromptFile, parseArgs(&.{ "model", "--prompt-file" }));
    try std.testing.expectError(error.ConflictingPromptSources, parseArgs(&.{ "model", "text", "--prompt-file", "long.txt" }));
    try std.testing.expectError(error.ConflictingPromptSources, parseArgs(&.{ "model", "--prompt-file", "first.txt", "--prompt-file", "second.txt" }));
}

test "prompt lookup CLI is local and never loads a draft model" {
    const opts = try parseArgs(&.{ "model", "prompt", "--prompt-lookup", "--speculative-k", "8", "--speculation-policy", "force" });
    try std.testing.expect(opts.prompt_lookup and opts.draft_model == null and opts.speculative_k == 8);
    try std.testing.expect(!serverGenerateSupportsOptions(opts));
    try std.testing.expect(selectedServerUrl(opts, "http://localhost:8080") == null);
    try std.testing.expectError(error.UnsupportedDiffusionOption, runDiffusionText(std.testing.allocator, std.testing.io, opts));
    try std.testing.expectError(error.ConflictingDraftSources, parseArgs(&.{ "model", "prompt", "--prompt-lookup", "--draft-model", "draft" }));
}
