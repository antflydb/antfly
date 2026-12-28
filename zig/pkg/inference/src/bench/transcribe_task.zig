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

//! Benchmark-only public transcription task: encoded audio, existing bounded
//! preprocessing and loaded prompt/tokenizer assets, through real token output.
const std = @import("std");
const platform = @import("antfly_platform");
const inference = @import("inference_internal");
const memory = inference.runtime.tier.memory;
const Control = inference.execution_control.InferenceExecutionControl;

fn transient(amounts: memory.AdmissionAmounts, definition_bytes: usize) !memory.AdmissionAmounts {
    var result = amounts;
    result.host_weight_bytes = 0;
    result.backend_weight_bytes = 0;
    result.host_scratch_bytes = try std.math.sub(usize, result.host_scratch_bytes, definition_bytes);
    return result;
}
fn waitRetired(controller: *memory.AdmissionController, initial: memory.AdmissionAmounts, retained_definition_bytes: usize, control: Control) !void {
    while (!std.meta.eql(try transient(controller.snapshot(), retained_definition_bytes), initial)) {
        try control.check();
        inference.platform.time.sleepNs(100 * std.time.ns_per_us);
    }
}

const ActualCudaPolicy = struct {
    row_selection_stats: bool,
    projections: []const u8,
    projection_schedule: []const u8,
    encoder_attention: []const u8,
    cross_kv: []const u8,
    residual_sum: bool,
    im2col: bool,
    f16_vendor_linear_calls: usize,
    f16_vendor_qkv_calls: usize,
    f16_scalar_linear_calls: usize,
    decoder_qkv_slot_hits: usize,
};

fn actualCudaPolicy(session: anytype) !?ActualCudaPolicy {
    if (comptime !@import("build_options").enable_cuda) return null;
    if (session.backend() != .cuda) return null;
    const binding = session.invocation_diagnostics orelse return error.TranscriptionPolicyUnavailable;
    const stable = binding.stable_backend orelse return error.TranscriptionPolicyUnavailable;
    const Cuda = inference.native_compute.cuda;
    // Certify the actual canonical owner before casting; all fields read here
    // are immutable construction/publication metadata pinned by model lifetime.
    if (Cuda.foreignTensorCopyTarget(&stable) == null) return error.TranscriptionPolicyUnavailable;
    const actual: *Cuda.CudaCompute = @ptrCast(@alignCast(stable.ptr));
    const policy = actual.runtime_policy.seq2seq;
    return .{
        .row_selection_stats = actual.row_selection_stats_enabled,
        .projections = @tagName(policy.projections),
        .projection_schedule = @tagName(policy.projection_schedule),
        .encoder_attention = @tagName(policy.encoder_attention),
        .cross_kv = @tagName(policy.cross_kv),
        .residual_sum = policy.residual_sum,
        .im2col = policy.im2col,
        .f16_vendor_linear_calls = actual.stats.f16_cublaslt_linear_calls,
        .f16_vendor_qkv_calls = actual.stats.f16_cublaslt_qkv_calls,
        .f16_scalar_linear_calls = actual.stats.f16_scalar_linear_calls,
        .decoder_qkv_slot_hits = actual.stats.decoder_runtime_linear_qkv_apply_hits,
    };
}

const Transcription = inference.pipelines.transcription;

// Detach only public response data for report/output publication, before its
// request arena dies. This bounded publication copy belongs in task time;
// JSON formatting/file/log I/O occurs after terminal cleanup and is excluded.
fn publicationCopy(a: std.mem.Allocator, value: Transcription.TranscribeResult) !Transcription.TranscribeResult {
    var held = value;
    held.allocator = a;
    held.text = try a.dupe(u8, value.text);
    errdefer a.free(held.text);
    held.language = if (value.language) |language| try a.dupe(u8, language) else null;
    errdefer if (held.language) |language| a.free(language);
    held.tokens = try a.dupe(i32, value.tokens);
    errdefer a.free(held.tokens);
    const segments = try a.alloc(Transcription.TimedSegment, value.segments.len);
    errdefer a.free(segments);
    var built: usize = 0;
    errdefer for (segments[0..built]) |segment| a.free(segment.text);
    for (value.segments, segments) |segment, *copy| {
        copy.* = segment;
        copy.text = try a.dupe(u8, segment.text);
        built += 1;
    }
    held.segments = segments;
    return held;
}

fn parityVector(a: std.mem.Allocator, value: *const Transcription.TranscribeResult, timestamps: bool) ![]f32 {
    var values = std.ArrayListUnmanaged(f32).empty;
    errdefer values.deinit(a);
    const Append = struct {
        fn number(allocator: std.mem.Allocator, output: *std.ArrayListUnmanaged(f32), integer: u64) !void {
            if (integer > 16_777_216) return error.TranscriptionParityIntegerOutOfRange;
            try output.append(allocator, @floatFromInt(integer));
        }
        fn bytes(allocator: std.mem.Allocator, output: *std.ArrayListUnmanaged(f32), data: []const u8) !void {
            try number(allocator, output, data.len);
            for (data) |byte| try number(allocator, output, byte);
        }
    };
    try Append.number(a, &values, 1); // stable parity schema
    try Append.number(a, &values, @intFromBool(timestamps));
    try Append.number(a, &values, @backingInt(value.termination));
    try Append.number(a, &values, @backingInt(value.selected_attempt_termination));
    try Append.number(a, &values, @intFromBool(value.silent));
    if (!std.math.isFinite(value.temperature)) return error.InvalidTranscriptionOutput;
    try values.append(a, value.temperature); // exact selected retry policy
    try Append.bytes(a, &values, value.text);
    try Append.bytes(a, &values, value.language orelse "");
    try Append.number(a, &values, value.tokens.len);
    for (value.tokens) |token| {
        if (token < 0) return error.InvalidTranscriptionOutput;
        try Append.number(a, &values, @intCast(token));
    }
    try Append.number(a, &values, value.segments.len);
    for (value.segments) |segment| {
        try Append.number(a, &values, segment.start_ms);
        try Append.number(a, &values, segment.end_ms);
        try Append.bytes(a, &values, segment.text);
    }
    return values.toOwnedSlice(a);
}

fn validatePublication(value: *const Transcription.TranscribeResult, vocab: usize, eos: i32, timestamp_begin: i32, timestamps: bool, window_ms: u64, require_eos: bool) !void {
    // This result field comes from actual EOT branches, never stripped tokens.
    if (require_eos and value.selected_attempt_termination != .eos) return error.TranscriptionDidNotReachEos;
    if (!std.math.isFinite(value.avg_logprob) or !std.math.isFinite(value.no_speech_prob)) return error.InvalidTranscriptionOutput;
    for (value.tokens) |token| {
        if (token < 0 or @as(u64, @intCast(token)) >= vocab or token == eos) return error.InvalidTranscriptionOutput;
        if (timestamps and token >= timestamp_begin) return error.PublicTextContainsTimestampToken;
    }
    if (!timestamps and value.segments.len != 0) return error.UnexpectedTimestampSegments;
    var previous_start: u64 = 0;
    for (value.segments) |segment| {
        if (segment.start_ms > segment.end_ms or segment.end_ms > window_ms or segment.start_ms < previous_start) return error.InvalidTimestampSegmentBounds;
        previous_start = segment.start_ms;
    }
}

fn writeSamples(a: std.mem.Allocator, samples: []const u64) !void {
    if (samples.len == 0) return;
    const sorted = try a.dupe(u64, samples);
    defer a.free(sorted);
    std.mem.sort(u64, sorted, {}, std.sort.asc(u64));
    std.debug.print("transcription_task_metric name=complete_task_lifecycle count={d} p50_ns={d} p95_ns={d} min_ns={d} terminal_quota=baseline request_arena=destroyed\n", .{ sorted.len, sorted[sorted.len / 2], sorted[@min(sorted.len - 1, sorted.len * 95 / 100)], sorted[0] });
}

pub fn run(init: std.process.Init, model: anytype, allocator: std.mem.Allocator, options: anytype) !void {
    const session = model.session;
    const actual_backend = session.backend();
    if (!std.mem.eql(u8, @tagName(actual_backend), if (options.backend == .xla) "pjrt" else @tagName(options.backend))) return error.TranscriptionBackendSelectionMismatch;
    const config = inference.execution.architecture_session.getWhisperConfig(session) orelse return error.WhisperModelRequired;
    const initial_cuda_policy = try actualCudaPolicy(session);
    const stats_policy: ?bool = if (initial_cuda_policy) |policy| policy.row_selection_stats else null;
    std.debug.print("transcription_task_policy backend={s} cuda_row_selection_stats={s} source=cached_compute_construction\n", .{ @tagName(actual_backend), if (stats_policy) |enabled| if (enabled) "device" else "reference" else "not_applicable" });
    const prompt = if (model.whisper_prompt_cache) |*cache| cache else return error.WhisperPromptCacheRequired;
    const lifetime = session.model_lifetime orelse return error.TranscriptionModelLifetimeRequired;
    const domain = if (lifetime.admission_domain) |pin| pin.retain() else return error.TranscriptionAdmissionRequired;
    defer domain.release();
    const watchdog = try inference.HardCancellationWatchdog.create(allocator);
    defer watchdog.destroy();
    try watchdog.start(init.io);
    _ = session.configureExecutionDiagnostics(options.diagnostics);
    const max_output_tokens: usize = if (options.transcribe_max_output_tokens == 0) config.max_target_positions else options.transcribe_max_output_tokens;
    if (max_output_tokens > config.max_target_positions) return error.InvalidTranscriptionContext;
    if (max_output_tokens == 0) return error.InvalidTranscriptionContext;
    const lifecycle_samples = try allocator.alloc(u64, options.iterations);
    defer allocator.free(lifecycle_samples);
    for (0..options.warmup + options.iterations) |iteration| {
        const lifecycle_start = inference.platform.time.monotonicNs();
        const timeout_seconds: u64 = if (iteration == 0) options.transcribe_cold_timeout_seconds else 120;
        const control = Control{ .io = init.io, .deadline_ns = inference.platform.time.monotonicNs() + timeout_seconds * std.time.ns_per_s, .hard_cancellation = watchdog.boundary(), .native_call_policy = .require_supervision, .cancellation_grace_ns = std.time.ns_per_s };
        const initial_definition_bytes = try inference.execution.architecture_session.whisperRetainedDefinitionHostBytes(session);
        const initial = try transient(domain.controller().snapshot(), initial_definition_bytes);
        var arena = std.heap.ArenaAllocator.init(allocator);
        var arena_open = true;
        defer if (arena_open) arena.deinit();
        const a = arena.allocator();
        const audio_bytes = try std.Io.Dir.cwd().readFileAlloc(init.io, options.transcribe_audio, a, .limited(32 * 1024 * 1024));
        var forced_scratch: [3]@typeInfo(@TypeOf(prompt.automatic_ids)).pointer.child = undefined;
        const forced_ids = try prompt.resolveWithTimestamps(&forced_scratch, options.transcribe_language, options.transcribe_timestamps);
        var pipeline = inference.pipelines.transcription.TranscriptionPipeline.init(a, session, session, model.getTokenizer(), .{
            .pjrt_decoder_cache = options.pjrt.decoder_cache,
            .max_length = config.max_target_positions,
            .max_output_tokens = max_output_tokens,
            .decoder_start_token_id = config.decoder_start_token_id,
            .vocab_size = config.vocab_size,
            .eos_token_id = config.eos_token_id,
            .n_mels = config.num_mel_bins,
            .forced_decoder_ids = forced_ids,
            .language = options.transcribe_language,
            .language_tokens = prompt.language_tokens,
            .decode = prompt.decode,
            .no_timestamps_id = prompt.no_timestamps_id,
            .timestamps = options.transcribe_timestamps,
            .max_decode_working_bytes = 64 * 1024 * 1024,
            .audio_context = .full,
        });
        var pipeline_open = true;
        defer if (pipeline_open) pipeline.deinit();
        // This offline task owns only model lifetime pins, with no enclosing
        // numerical lane, matching reviewed public server factories.
        pipeline.incremental_cleanup_contract = .no_enclosing_lanes;
        pipeline.execution_control = control;
        try control.check();
        const start = inference.platform.time.monotonicNs();
        var decoded = try inference.pipelines.audio.decodeBounded(a, audio_bytes, .{}, pipeline.config.max_decode_working_bytes);
        var decoded_open = true;
        defer if (decoded_open) decoded.deinit();
        // Use the public single-window task honestly; do not silently discard
        // the tail of a longer recording. Existing long-transcription owns it.
        if (decoded.sample_rate == 0 or decoded.samples.len > try std.math.mul(usize, decoded.sample_rate, pipeline.config.chunk_length_s)) return error.TranscriptionAudioExceedsSingleWindow;
        try control.check();
        const audio_samples = decoded.samples.len;
        const sample_rate = decoded.sample_rate;
        const conditioning = if (options.transcribe_prompt) |text| block: {
            if (prompt.decode.start_of_prev_id == null) return error.TranscriptionPromptNotSupported;
            break :block try pipeline.encodePromptText(a, text);
        } else &.{};
        const prefix_capacity = @min(inference.pipelines.transcription.maxPromptPrefixTokens(config.max_target_positions), config.max_target_positions -| 2);
        const conditioning_tokens = @min(conditioning.len, prefix_capacity);
        if (options.transcribe_prompt != null and conditioning_tokens == 0) return error.EmptyTranscriptionPrompt;
        var result = try pipeline.transcribePcmConditioned(decoded.samples, decoded.sample_rate, conditioning);
        var result_open = true;
        defer if (result_open) result.deinit();
        const returned = inference.platform.time.monotonicNs();
        if (options.transcribe_mode == .performance and !result.timing.kv_cached) return error.ActualIncrementalDecoderRequired;
        if (!std.math.isFinite(result.avg_logprob) or !std.math.isFinite(result.no_speech_prob)) return error.InvalidTranscriptionOutput;
        const duration_ms = @as(u64, @intCast(audio_samples)) * 1000 / sample_rate;
        const window_ms = @as(u64, @intCast(pipeline.config.chunk_length_s)) * 1000;
        try validatePublication(&result, config.vocab_size, config.eos_token_id, prompt.decode.timestamp_begin_id, options.transcribe_timestamps, window_ms, options.transcribe_require_eos);
        var publication = try publicationCopy(allocator, result);
        defer publication.deinit();
        result.deinit();
        result_open = false;
        decoded.deinit();
        decoded_open = false;
        pipeline.deinit();
        pipeline_open = false;
        arena.deinit();
        arena_open = false;
        const retained_definition_bytes = try inference.execution.architecture_session.whisperRetainedDefinitionHostBytes(session);
        try waitRetired(domain.controller(), initial, retained_definition_bytes, control);
        const retired = inference.platform.time.monotonicNs();
        const record = try std.json.Stringify.valueAlloc(allocator, .{
            .schema_version = 1,
            .task = "public_transcription",
            .benchmark_mode = @tagName(options.transcribe_mode),
            .cold_request_timeout_seconds = options.transcribe_cold_timeout_seconds,
            .warm_request_timeout_seconds = 120,
            .cached_performance_eligible = options.transcribe_mode == .performance and publication.timing.kv_cached,
            .pjrt_device = if (options.backend == .xla) @tagName(options.pjrt.device) else null,
            .pjrt_precision = if (options.backend == .xla) @tagName(options.pjrt.precision) else null,
            .requested_backend = @tagName(options.backend),
            .selected_backend = @tagName(actual_backend),
            .encoder_backend = @tagName(actual_backend),
            .decoder_backend = @tagName(actual_backend),
            .fixture = @tagName(options.source_fixture_label),
            .audio_path = options.transcribe_audio,
            .audio_samples = audio_samples,
            .sample_rate = sample_rate,
            .width = config.d_model,
            .encoder_layers = config.encoder_layers,
            .decoder_layers = config.decoder_layers,
            .vocab_size = config.vocab_size,
            .max_length = config.max_target_positions,
            .max_output_tokens = max_output_tokens,
            .configured_eos_token_id = config.eos_token_id,
            .automatic_language = options.transcribe_language == null,
            .requested_language = options.transcribe_language,
            .conditioning_tokens = conditioning_tokens,
            .configured_warmup_iterations = options.warmup,
            .configured_measured_iterations = options.iterations,
            .persistent_model_load_in_lifecycle = false,
            .cuda_row_selection_stats_policy = if (stats_policy) |enabled| if (enabled) "device" else "reference" else "not_applicable",
            .cuda_row_selection_stats_policy_scope = "cached_actual_compute_construction_not_per_step_dispatch_proof",
            .cuda_seq2seq_policy = try actualCudaPolicy(session),
            .cuda_seq2seq_policy_scope = "actual_compute_policy_and_cumulative_completed_task_dispatch_counters",
            .encoder_input_frames = inference.pipelines.audio.whisperFramesForSeconds(inference.pipelines.audio.WHISPER_CHUNK_LENGTH),
            .mel_bins = config.num_mel_bins,
            .timestamps_requested = options.transcribe_timestamps,
            .require_eos = options.transcribe_require_eos,
            .audio_duration_ms = duration_ms,
            .timestamp_window_bound_ms = window_ms,
            .timestamp_begin_id = prompt.decode.timestamp_begin_id,
            .timestamp_scope = "single_window_public_segments_ms_text_tokens_strip_timestamps",
            .termination = @tagName(publication.termination),
            .selected_attempt_termination = @tagName(publication.selected_attempt_termination),
            .eos_observed = publication.selected_attempt_termination == .eos,
            .segments = publication.segments,
            .compression_ratio = publication.compression_ratio,
            .output_format = if (options.transcribe_output_format == .json) "json" else "parity-f32",
            .parity_scope = "exact_text_language_utf8_tokens_segments_termination_excludes_timings_and_approx_probabilities",
            .complete_task_lifecycle_ns = retired - lifecycle_start,
            .complete_task_lifecycle_scope = "encoded_file_read_audio_preprocess_admission_public_pipeline_actual_selected_termination_publication_copy_result_pcm_pipeline_arena_terminal_quota",
            .report_serialization_and_output_file_io_in_lifecycle = false,
            .encoded_file_read_in_lifecycle = true,
            .retained_report_publication_outlives_task = true,
            .diagnostic_observation = options.diagnostics,
            .retained_definition_host_scratch_bytes = retained_definition_bytes,
            .native_program_construction = if (options.diagnostics)
                if (session.executionDiagnostics()) |observed| observed.native_program_construction else null
            else
                null,
            .language = publication.language,
            .text = publication.text,
            .selected_text_tokens = publication.tokens,
            .token_list_contract = "public result excludes EOS and prompt tokens",
            .silent = publication.silent,
            .temperature = publication.temperature,
            .avg_logprob = publication.avg_logprob,
            .no_speech_prob = publication.no_speech_prob,
            .timing = publication.timing,
            .encoded_audio_and_task_ns = returned - start,
        }, .{});
        defer allocator.free(record);
        if (iteration >= options.warmup) {
            const index = iteration - options.warmup;
            lifecycle_samples[index] = retired - lifecycle_start;
            std.debug.print("transcription_task sample={d} result={s}\n", .{ index, record });
            std.debug.print("transcription_task_metric sample={d} task_ns={d} terminal_ns={d} terminal_quota=baseline request_arena=destroyed\n", .{ index, returned - start, retired - start });
            if (options.output) |path| if (index + 1 == options.iterations) {
                if (options.transcribe_output_format == .json) try std.Io.Dir.cwd().writeFile(init.io, .{ .sub_path = path, .data = record }) else {
                    const vector = try parityVector(allocator, &publication, options.transcribe_timestamps);
                    defer allocator.free(vector);
                    try std.Io.Dir.cwd().writeFile(init.io, .{ .sub_path = path, .data = std.mem.sliceAsBytes(vector) });
                }
            };
        }
    }
    if (!options.diagnostics) try writeSamples(allocator, lifecycle_samples);
}

test "transcription qualification publication ownership unwinds every allocation and parity excludes approximate values" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const borrowed = Transcription.TranscribeResult{ .allocator = a, .text = "hola", .language = "es", .tokens = &.{ 12, 34 }, .segments = &.{.{ .text = "hola", .start_ms = 0, .end_ms = 1000 }}, .termination = .eos, .selected_attempt_termination = .eos };
            var first = try publicationCopy(a, borrowed);
            defer first.deinit();
            const vector = try parityVector(a, &first, true);
            defer a.free(vector);
            first.avg_logprob = -0.125;
            first.no_speech_prob = 0.5;
            first.timing.decode_ns = 1234;
            const other = try parityVector(a, &first, true);
            defer a.free(other);
            try std.testing.expectEqualSlices(f32, vector, other);
            try validatePublication(&first, 51865, 50257, 50364, true, 30000, true);
            first.selected_attempt_termination = .context_limit;
            try std.testing.expectError(error.TranscriptionDidNotReachEos, validatePublication(&first, 51865, 50257, 50364, true, 30000, true));
            try validatePublication(&first, 51865, 50257, 50364, true, 30000, false);
            const truncated = try parityVector(a, &first, true);
            defer a.free(truncated);
            try std.testing.expect(!std.mem.eql(f32, vector, truncated));
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
