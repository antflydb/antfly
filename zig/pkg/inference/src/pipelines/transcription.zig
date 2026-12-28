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

// Speech2Seq audio transcription pipeline (Whisper via ONNX or native).
//
// Architecture: audio preprocessing → encoder → text decoder.
// Converts audio to text using Whisper-style models.
//
// Required model files:
//   - encoder_model.onnx (or via native architectures)
//   - decoder_model.onnx
//   - tokenizer.json
//   - config.json (model_type: whisper)
//   - preprocessor_config.json (mel spectrogram params)

const stage_runtime = @import("../execution/encoder_decoder_runtime.zig");
const RootInput = @import("../execution/owned_incremental_input.zig");
const decoder_stage = @import("../execution/decoder_stage.zig");
const pending_step = @import("../execution/decoder_pending_step.zig");
const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const backends = @import("../backends/backends.zig");
const session_factory = @import("../architectures/session_factory.zig");
const tokenizer_mod = @import("inference_tokenizer");
const audio = @import("audio.zig");
const whisper_prompt = @import("whisper_prompt.zig");
const whisper_timestamps = @import("whisper_timestamps.zig");
const ops = @import("../ops/ops.zig");
const whisper_arch = @import("../architectures/whisper.zig");
const InferenceExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;

pub const TranscribeConfig = struct {
    vocab_size: usize = 51865,
    max_length: usize = 448,
    pjrt_decoder_cache: ?bool = null,
    /// Per audio item, including all windows, temperature retries, timestamps
    /// and EOS. Exhaustion returns a retained prefix marked truncated.
    max_output_tokens: ?usize = null,
    language: ?[]const u8 = null,
    sample_rate: usize = 16000,
    n_mels: usize = 80,
    chunk_length_s: usize = 30,
    /// Peak live allocation budget for encoded-audio decode. The returned mono
    /// PCM is included in this budget.
    max_decode_working_bytes: usize = audio.default_decode_working_bytes,
    decoder_start_token_id: i32 = 50258,
    eos_token_id: i32 = 50257,
    /// Decoder prompt entries from generation_config.json. A null token leaves
    /// that position model-generated (Whisper uses this for language detection).
    forced_decoder_ids: ?[]const whisper_prompt.ForcedDecoderId = null,
    /// Immutable language-token vocabulary prepared with the loaded model.
    language_tokens: []const whisper_prompt.LanguageToken = &.{},
    /// Decoder generation settings (suppression lists, timestamp ids).
    decode: whisper_prompt.DecodeSettings = .{},
    /// `<|notimestamps|>`, suppressed while decoding with timestamps.
    no_timestamps_id: i32 = 50363,
    /// Emit and parse `<|t|>` timestamp tokens into `TranscribeResult.segments`.
    /// The forced decoder prompt must then omit `<|notimestamps|>`; see
    /// `PromptCache.resolveWithTimestamps`.
    timestamps: bool = false,
    /// Encoder input length. `full` is the reference 30 s window; `dynamic`
    /// encodes the audio plus one second of padding (whole seconds), which
    /// is cheaper on short segments at a small accuracy cost. Native
    /// sessions only; ONNX encoders keep the fixed window.
    audio_context: AudioContext = .full,
    /// Reference silence and hallucination guards.
    no_speech_threshold: f32 = 0.6,
    logprob_threshold: f32 = -1.0,
    compression_ratio_threshold: f32 = 2.4,
    /// Retry at rising sampling temperature when the greedy pass fails the
    /// guards (repetitive or unconfident output).
    temperature_fallback: bool = true,
    /// Force this language token in the dynamic slot instead of detecting.
    language_lock_token: ?i32 = null,
};

pub const AudioContext = enum { full, dynamic };

/// Text with measured phrase clocks or coarse recognition-window bounds.
pub const TimedSegment = struct {
    text: []const u8,
    granularity: whisper_timestamps.Granularity = .window,
    start_ms: u64,
    end_ms: u64,
    /// Measured word clocks, when the recognizer times its tokens. Empty
    /// for a recognizer that times phrases only; word spans are then
    /// estimated from the phrase (`whisper_timestamps.splitWords`).
    words: []const TimedWord = &.{},
};

/// A word as bytes `[start, end)` of its segment's text, with its clock
/// relative to the window.
pub const TimedWord = struct {
    start: usize,
    end: usize,
    start_ms: u64,
    end_ms: u64,
};

/// Wall-clock breakdown of one window, for the timing log and benchmarks.
pub const Timing = struct {
    mel_ns: u64 = 0,
    encoder_ns: u64 = 0,
    /// Decoder construction and teardown around an attempt: weight and
    /// schedule preparation, the cross-attention cache fill and its release.
    setup_ns: u64 = 0,
    /// Initial decoder prompt pass and any remaining forced-prompt steps.
    prefill_ns: u64 = 0,
    /// Generated tokens after the prompt.
    decode_ns: u64 = 0,
    decode_steps: usize = 0,
    /// True when the native KV-cached decoder ran (false for the ONNX
    /// merged-cache and full-prefix fallbacks).
    kv_cached: bool = false,

    pub fn add(self: *Timing, other: Timing) void {
        self.mel_ns += other.mel_ns;
        self.encoder_ns += other.encoder_ns;
        self.setup_ns += other.setup_ns;
        self.prefill_ns += other.prefill_ns;
        self.decode_ns += other.decode_ns;
        self.decode_steps += other.decode_steps;
        self.kv_cached = self.kv_cached or other.kv_cached;
    }
};

/// Actual selected decode termination. Unknown is the default for other
/// result constructors; output-budget exhaustion remains a propagated error.
pub const Termination = enum { unknown, eos, context_limit, output_budget, silence };
const PipelinedTermination = enum { declined, eos, context_limit, output_budget };
/// Copied actual decode-owner facts for one synchronous window. Defaults are
/// unavailable, never evidence that zero attempts or a greedy attempt occurred.
pub const WindowDecodeObservation = struct {
    available: bool = false,
    attempts_started: usize = 0,
    attempts_completed: usize = 0,
    fallback_attempts: usize = 0,
    accepted_temperature: ?f32 = null,
    accepted_termination: Termination = .unknown,
    recognized: bool = false,
    silent: bool = false,
    truncated: bool = false,
    failure: ?anyerror = null,
    overflowed: bool = false,

    pub fn beginAttempt(self: *@This()) void {
        if (self.attempts_started != 0) self.add(&self.fallback_attempts, 1);
        self.add(&self.attempts_started, 1);
    }
    pub fn completeAttempt(self: *@This()) void {
        self.add(&self.attempts_completed, 1);
    }
    fn add(self: *@This(), target: *usize, count: usize) void {
        target.* = std.math.add(usize, target.*, count) catch {
            self.overflowed = true;
            return;
        };
    }
    pub fn accept(self: *@This(), result: *const TranscribeResult) void {
        self.accepted_temperature = result.temperature;
        self.accepted_termination = result.selected_attempt_termination;
        self.silent = result.silent;
        self.truncated = result.truncated;
        self.recognized = !result.silent and std.mem.trim(u8, result.text, " \t\r\n").len != 0;
    }
    pub fn provenGreedySpeech(self: @This()) bool {
        return self.available and !self.overflowed and self.failure == null and
            self.attempts_started == 1 and self.attempts_completed == 1 and self.fallback_attempts == 0 and
            self.accepted_temperature != null and self.accepted_temperature.? == 0 and
            self.accepted_termination == .eos and self.recognized and !self.silent and !self.truncated;
    }
};

/// Invocation-local aggregate. A returned complete transcript is independent
/// of whether every window supplied an actual decode-owner observation.
pub const DecodeObservation = struct {
    planned_windows: ?usize = null,
    decoded_windows: usize = 0,
    observed_windows: usize = 0,
    unknown_windows: usize = 0,
    skipped_silent_windows: usize = 0,
    attempts_started: usize = 0,
    attempts_completed: usize = 0,
    fallback_attempts: usize = 0,
    accepted_windows: usize = 0,
    greedy_windows: usize = 0,
    silent_windows: usize = 0,
    truncated_windows: usize = 0,
    accepted_temperature_min: ?f32 = null,
    accepted_temperature_max: ?f32 = null,
    returned: bool = false,
    output_complete: bool = false,
    speech_recognized: bool = false,
    failure: ?anyerror = null,
    overflowed: bool = false,

    fn add(self: *@This(), target: *usize, count: usize) void {
        target.* = std.math.add(usize, target.*, count) catch {
            self.overflowed = true;
            return;
        };
    }
    pub fn skipSilent(self: *@This()) void {
        self.add(&self.skipped_silent_windows, 1);
    }
    pub fn recordWindow(self: *@This(), value: WindowDecodeObservation) void {
        self.add(&self.decoded_windows, 1);
        if (!value.available) {
            self.add(&self.unknown_windows, 1);
            return;
        }
        self.add(&self.observed_windows, 1);
        self.add(&self.attempts_started, value.attempts_started);
        self.add(&self.attempts_completed, value.attempts_completed);
        self.add(&self.fallback_attempts, value.fallback_attempts);
        self.overflowed = self.overflowed or value.overflowed;
        if (value.failure) |err| self.failure = err;
        if (value.silent) self.add(&self.silent_windows, 1);
        if (value.truncated) self.add(&self.truncated_windows, 1);
        if (value.provenGreedySpeech()) self.add(&self.greedy_windows, 1);
        if (value.accepted_temperature) |temperature| {
            self.add(&self.accepted_windows, 1);
            self.accepted_temperature_min = if (self.accepted_temperature_min) |previous| @min(previous, temperature) else temperature;
            self.accepted_temperature_max = if (self.accepted_temperature_max) |previous| @max(previous, temperature) else temperature;
        }
    }
    pub fn provenGreedySpeech(self: @This()) bool {
        const planned = self.planned_windows orelse return false;
        return self.returned and self.output_complete and self.speech_recognized and self.failure == null and !self.overflowed and planned != 0 and
            self.decoded_windows == planned and self.observed_windows == planned and self.unknown_windows == 0 and
            self.skipped_silent_windows == 0 and self.greedy_windows == planned and self.accepted_windows == planned and
            self.attempts_started == planned and self.attempts_completed == planned and self.fallback_attempts == 0;
    }
};

pub const TranscribeResult = struct {
    decode_observation: WindowDecodeObservation = .{},
    termination: Termination = .unknown,
    selected_attempt_termination: Termination = .unknown,
    text: []const u8,
    language: ?[]const u8,
    allocator: std.mem.Allocator,
    timing: Timing = .{},
    /// Empty unless the pipeline decoded with `timestamps`.
    segments: []const TimedSegment = &.{},
    /// Generated text tokens (timestamps stripped), usable as the
    /// conditioning prefix of the next window.
    tokens: []const i32 = &.{},
    /// Probability of `<|nospeech|>` at the first free decode position.
    no_speech_prob: f32 = 0,
    /// Mean log-probability of the generated tokens.
    avg_logprob: f32 = 0,
    /// zlib compression ratio of the text; high values mean repetition.
    compression_ratio: f32 = 0,
    /// Sampling temperature of the accepted attempt (0 = greedy).
    temperature: f32 = 0,
    /// True when the window was judged silence; `text` is empty then.
    silent: bool = false,
    truncated: bool = false,
    /// Every generated token, including EOS, timestamps and discarded retries.
    output_tokens: usize = 0,
    /// Set when the decoder closed a phrase and opened one it did not
    /// finish, the model's mark for a phrase the window cuts. A caller that
    /// decodes the audio from `ms` again takes only the first `segments`
    /// segments and `tokens` tokens of this result; the rest is that next
    /// window's to decode. A caller that does not keeps everything.
    resume_point: ?ResumePoint = null,

    pub const ResumePoint = struct { ms: u64, segments: usize, tokens: usize };

    pub fn deinit(self: *TranscribeResult) void {
        self.allocator.free(self.text);
        if (self.language) |l| self.allocator.free(l);
        for (self.segments) |segment| {
            self.allocator.free(segment.text);
            self.allocator.free(segment.words);
        }
        self.allocator.free(self.segments);
        self.allocator.free(self.tokens);
    }
};

/// Longest conditioning prefix Whisper accepts: half the decoder context
/// minus the `<|startofprev|>` token.
pub fn maxPromptPrefixTokens(max_length: usize) usize {
    return (max_length / 2) -| 1;
}

pub const TranscriptionPipeline = struct {
    /// Explicit cold caller contract, set only at reviewed server factories.
    /// Public init remains unqualified; live mutex state is never consulted.
    incremental_cleanup_contract: enum { unqualified, no_enclosing_lanes } = .unqualified,
    /// Serial CPU execution lends its admitted estimate to physical tensor
    /// allocations. Queued/microbatched and accelerator runs keep their own
    /// execution ownership and must not borrow this request-local credit.
    native_workspace: ?*@import("../backends/admitted_allocator.zig").AdmittedAllocator = null,
    memory_trace_model_key: ?u64 = null,
    batch_dispatch: ?@import("../execution/tensor_dispatch.zig").Dispatch = null,
    allocator: std.mem.Allocator,
    encoder: backends.Session,
    decoder: backends.Session,
    tokenizer: tokenizer_mod.Tokenizer,
    config: TranscribeConfig,
    execution_control: ?InferenceExecutionControl = null,
    output_token_budget: @import("transcription_budget.zig").OutputTokenBudget = .{},

    pub fn init(
        allocator: std.mem.Allocator,
        encoder: backends.Session,
        decoder: backends.Session,
        tokenizer: tokenizer_mod.Tokenizer,
        config: TranscribeConfig,
    ) TranscriptionPipeline {
        return .{
            .allocator = allocator,
            .encoder = encoder,
            .decoder = decoder,
            .tokenizer = tokenizer,
            .config = config,
            .output_token_budget = .{ .remaining = config.max_output_tokens },
        };
    }

    /// Transcribe audio from supported encoded audio bytes.
    pub fn transcribe(self: *TranscriptionPipeline, audio_data: []const u8) !TranscribeResult {
        return self.transcribeWithOptions(audio_data, .{});
    }

    /// Transcribe audio from supported encoded audio bytes, allowing format or
    /// MIME hints when container sniffing is ambiguous.
    pub fn transcribeWithOptions(
        self: *TranscriptionPipeline,
        audio_data: []const u8,
        decode_options: audio.DecodeOptions,
    ) !TranscribeResult {
        var decoded = try audio.decodeBounded(
            self.allocator,
            audio_data,
            decode_options,
            self.config.max_decode_working_bytes,
        );
        defer decoded.deinit();

        return self.transcribePcm(decoded.samples, decoded.sample_rate);
    }

    /// Transcribe interleaved PCM audio samples at the given sample rate.
    /// Multi-channel input is explicitly downmixed at the pipeline boundary.
    pub fn transcribeInterleavedPcm(
        self: *TranscriptionPipeline,
        samples: []const f32,
        sample_rate: u32,
        channels: u8,
    ) !TranscribeResult {
        const mono = try audio.downmixToMono(self.allocator, samples, channels);
        defer self.allocator.free(mono);

        return self.transcribePcm(mono, sample_rate);
    }

    /// Tokenize free text into a conditioning prefix (`transcribePcmConditioned`).
    /// The result carries plain text tokens only; the pipeline adds the
    /// `<|startofprev|>` marker itself. Caller owns the slice.
    pub fn encodePromptText(self: *TranscriptionPipeline, allocator: std.mem.Allocator, text: []const u8) ![]i32 {
        const trimmed = std.mem.trim(u8, text, " \t\r\n");
        if (trimmed.len == 0) return allocator.alloc(i32, 0);
        // Whisper prompts are tokenized with a leading space, like transcript text.
        const spaced = try std.fmt.allocPrint(allocator, " {s}", .{trimmed});
        defer allocator.free(spaced);
        const ids = try self.tokenizer.encode(allocator, spaced);
        errdefer allocator.free(ids);
        // Drop anything the tokenizer treated as a special token; the prompt
        // must not be able to inject control tokens.
        var kept: usize = 0;
        for (ids) |id| {
            if (id < 0 or id >= self.config.eos_token_id) continue;
            ids[kept] = id;
            kept += 1;
        }
        return allocator.realloc(ids, kept);
    }

    /// Transcribe PCM audio samples at the given sample rate.
    pub fn transcribePcm(self: *TranscriptionPipeline, samples: []const f32, sample_rate: u32) !TranscribeResult {
        return self.transcribePcmConditioned(samples, sample_rate, &.{});
    }

    /// Transcribe with `prompt_prefix` (from `encodePromptText`) supplied as
    /// the decoder's previous-text context. Whisper uses it for continuity
    /// across windows and to prefer the spellings it contains. Ignored when
    /// the model has no `<|startofprev|>` token.
    pub fn transcribePcmConditioned(
        self: *TranscriptionPipeline,
        samples: []const f32,
        sample_rate: u32,
        prompt_prefix: []const i32,
    ) !TranscribeResult {
        var observation: WindowDecodeObservation = .{};
        return self.transcribePcmConditionedObserved(samples, sample_rate, prompt_prefix, &observation);
    }

    /// The borrowed observation is written only during this synchronous call;
    /// it is never retained by a Session, runtime, decoder, or callback.
    pub fn transcribePcmConditionedObserved(
        self: *TranscriptionPipeline,
        samples: []const f32,
        sample_rate: u32,
        prompt_prefix: []const i32,
        observation: *WindowDecodeObservation,
    ) !TranscribeResult {
        observation.* = .{ .available = true };
        return self.transcribePcmConditionedObserving(samples, sample_rate, prompt_prefix, observation) catch |err| {
            observation.failure = err;
            return err;
        };
    }

    fn transcribePcmConditionedObserving(
        self: *TranscriptionPipeline,
        samples: []const f32,
        sample_rate: u32,
        prompt_prefix: []const i32,
        observation: *WindowDecodeObservation,
    ) !TranscribeResult {
        try self.output_token_budget.check();
        defer if (self.memory_trace_model_key) |key| session_factory.traceCudaMemoryPhase(self.decoder, key, .retirement, .{});
        const consumed_before = self.output_token_budget.consumed;
        if (self.execution_control) |control| try control.update(.tokenizing, 0, 1);
        const allocator = self.allocator;
        var timing = Timing{};

        // Encoder input length: the reference 30 s window, or the dynamic
        // context (audio plus one second) on native sessions.
        const native_encoder = session_factory.getWhisperConfig(self.encoder) != null;
        const context_seconds: u32 = if (self.config.audio_context == .dynamic and native_encoder)
            audio.dynamicContextSeconds(samples.len, sample_rate)
        else
            audio.WHISPER_CHUNK_LENGTH;
        const n_frames = audio.whisperFramesForSeconds(context_seconds);
        const n_mels = self.config.n_mels;
        if (n_mels == 0 or n_mels > std.math.maxInt(u32)) return error.InvalidInputShape;
        const mel_elements = std.math.mul(usize, n_mels, n_frames) catch return error.ResourceLimitExceeded;
        const mel_bytes = std.math.mul(usize, mel_elements, @sizeOf(f32)) catch return error.ResourceLimitExceeded;
        const pcm_bytes = std.math.mul(usize, samples.len, @sizeOf(f32)) catch return error.ResourceLimitExceeded;
        const mel_shape = [_]i64{ 1, @intCast(n_mels), @intCast(n_frames) };
        var planned = try self.encoder.planShapes(&.{.{ .name = "input_features", .shape = &mel_shape, .dtype = .f32 }}, 1);
        planned.sequence = @max(planned.sequence, n_frames);
        planned.host_preprocess_bytes = std.math.add(usize, pcm_bytes, mel_bytes) catch return error.ResourceLimitExceeded;
        // Request-owned CPU preprocessing is admitted as it allocates. The
        // physical dispatcher decides whether execution borrows that owner or
        // belongs to a fused batch; queued requests must not prepay idle peaks.
        var device_waiter: @import("../runtime/tier/memory.zig").DeviceWaiter = .{};
        defer if (device_waiter.queued) self.encoder.run_admission.?.controller.dequeueDeviceStart(&device_waiter);
        var encoder_permit: ?@import("../backends/session.zig").RunPermit = if (self.native_workspace != null)
            null
        else if (self.execution_control) |control|
            try self.encoder.admitOrderedDeviceStart(planned, control, &device_waiter)
        else
            try self.encoder.admit(planned);
        defer if (encoder_permit) |*permit| permit.deinit();
        if (encoder_permit) |*permit| try stage_runtime.prepareEncoderPermit(self.encoder, self.decoder, self.batch_dispatch, self.execution_control, .incremental, permit);

        const mel_started = platform.time.monotonicNs();
        const mel = try audio.whisperMelFromPcmSecondsMels(allocator, samples, sample_rate, context_seconds, @intCast(n_mels));
        var mel_owned = true;
        defer if (mel_owned) allocator.free(mel);
        timing.mel_ns = platform.time.monotonicNs() -| mel_started;

        // 1. Run encoder on [1, n_mels, n_frames] log-mel input.
        const encoder_started = platform.time.monotonicNs();
        var mel_tensor = try backends.Tensor.initFloat32Owned(allocator, "input_features", &mel_shape, mel);
        mel_owned = false;
        var tensor_owned = true;
        defer if (tensor_owned) mel_tensor.deinit();
        var input_cleanup: RootInput.Cleanup = if (self.incremental_cleanup_contract == .no_enclosing_lanes)
            try RootInput.Cleanup.beginForPairWithoutEnclosingLanes(self.encoder, self.decoder, self.execution_control)
        else
            .unqualified;
        defer input_cleanup.finish();
        if (self.memory_trace_model_key) |key| {
            const held: @import("../runtime/tier/memory.zig").AdmissionAmounts = if (encoder_permit) |permit| if (permit.lease) |lease| lease.amounts else .{} else .{};
            session_factory.traceCudaMemoryPhase(self.encoder, key, .encoder, held);
        }
        var encoder_outputs = try stage_runtime.encodeForIncrementalWithPermit(allocator, self.encoder, self.decoder, &.{mel_tensor}, self.batch_dispatch, self.execution_control, if (encoder_permit) |*permit| permit else null);
        mel_tensor.deinit();
        tensor_owned = false;
        var encoder_outputs_live = true;
        defer if (encoder_outputs_live) encoder_outputs.deinit(allocator);
        timing.encoder_ns = platform.time.monotonicNs() -| encoder_started;
        const enc_seq_len: usize = switch (encoder_outputs) {
            .host => |outputs| if (outputs.len == 0) return error.NoEncoderOutput else if (outputs[0].shape.len >= 2) @intCast(outputs[0].shape[1]) else 1,
            .resident => |value| @intCast(value.shape[1]),
        };
        const enc_mask = try allocator.alloc(i64, enc_seq_len);
        defer allocator.free(enc_mask);
        @memset(enc_mask, 1);
        var owned_input = try RootInput.OwnedIncrementalInput.take(allocator, &encoder_outputs, self.decoder, &input_cleanup);
        encoder_outputs_live = false;
        defer owned_input.deinit();

        // 2. Decode, retrying at rising temperature when the greedy pass
        //    fails the reference guards (repetitive text or low confidence).
        const temperatures = [_]f32{ 0.0, 0.2, 0.4, 0.6, 0.8, 1.0 };
        var chosen: ?Attempt = null;
        defer if (chosen) |*attempt| attempt.deinit(allocator);
        // The best attempt the guards failed, kept in case every later
        // attempt fails as well (below).
        var best_failed: ?Attempt = null;
        defer if (best_failed) |*attempt| attempt.deinit(allocator);
        // One decoder serves every attempt at this window: a retry rewinds
        // it to the end of the prompt instead of preparing another.
        var window_decoder: WindowDecoder = .{};
        defer window_decoder.deinit(allocator, &timing);
        var forced_buffer: [max_forced_decoder_ids]whisper_prompt.ForcedDecoderId = undefined;
        const timestamped_forced = self.timestampedFallbackPrompt(&forced_buffer);
        var last_failed = false;
        for (temperatures, 0..) |temperature, attempt_index| {
            if (attempt_index > 0 and (!self.config.temperature_fallback or self.output_token_budget.remaining == 0)) break;
            observation.beginAttempt();
            const final_attempt = !self.config.temperature_fallback or (attempt_index + 1 == temperatures.len and timestamped_forced == null);
            var attempt = try self.decodeAttempt(&window_decoder, &owned_input, final_attempt, enc_seq_len, enc_mask, prompt_prefix, temperature, attempt_index, &timing, &device_waiter);
            observation.completeAttempt();
            errdefer attempt.deinit(allocator);
            // Diagnostic: treat each window's first N attempts as failing the
            // guards, to exercise and time the retries on any recording.
            const needs_fallback = attempt.compression_ratio > self.config.compression_ratio_threshold or
                attempt.avg_logprob < self.config.logprob_threshold or
                attempt_index < (platform.env.getenvUsize("ANTFLY_WHISPER_FORCE_FALLBACK") orelse 0);
            if (platform.env.getenvBool("ANTFLY_WHISPER_TRACE_WINDOWS")) {
                const tokens = attempt.generated.items;
                std.debug.print("whisper_attempt: temperature={d:.1} tokens={d} termination={s} avg_logprob={d:.3} compression={d:.2} no_speech={d:.3} retry={} head=", .{ temperature, tokens.len, @tagName(attempt.termination), attempt.avg_logprob, attempt.compression_ratio, attempt.no_speech_prob, needs_fallback });
                for (tokens[0..@min(tokens.len, 10)]) |token| std.debug.print("{d} ", .{token});
                std.debug.print("\n", .{});
            }
            self.replaceKeepingBest(&chosen, &best_failed, attempt);
            last_failed = needs_fallback;
            if (!needs_fallback) break;
            // A window that can take timestamps retries with them from the
            // greedy attempt on, instead of sampling without them first.
            if (timestamped_forced != null) break;
        }
        // A window whose greedy attempt without timestamps fails the guards
        // is decoded again greedily with them, as the reference long-form
        // transcribers decode every window (PyTorch's `generate` requires them
        // past 30 s, OpenAI's `transcribe` defaults to them): on dense speech
        // the greedy attempt without them stops after a few tokens and every
        // sampled retry without them fails the guards as well. The text is
        // returned without the timestamps; the cut they mark still moves the
        // next window. When the timestamped greedy attempt fails too, the
        // window takes the sampled retries without timestamps: with them, a
        // dense window's draws repeat to the context limit and fail in turn
        // (large-v3-turbo's last window of 600 words a minute ran all six,
        // 630 tokens, and kept the last draw anyway).
        var resume_sampled = false;
        if (last_failed and self.output_token_budget.remaining != 0) if (timestamped_forced) |forced| {
            const saved_forced = self.config.forced_decoder_ids;
            self.config.timestamps = true;
            self.config.forced_decoder_ids = forced;
            defer {
                self.config.timestamps = false;
                self.config.forced_decoder_ids = saved_forced;
            }
            observation.beginAttempt();
            var attempt = try self.decodeAttempt(&window_decoder, &owned_input, false, enc_seq_len, enc_mask, prompt_prefix, temperatures[0], temperatures.len, &timing, &device_waiter);
            observation.completeAttempt();
            errdefer attempt.deinit(allocator);
            const needs_fallback = attempt.compression_ratio > self.config.compression_ratio_threshold or
                attempt.avg_logprob < self.config.logprob_threshold;
            if (platform.env.getenvBool("ANTFLY_WHISPER_TRACE_WINDOWS")) {
                std.debug.print("whisper_attempt: timestamped temperature={d:.1} tokens={d} termination={s} avg_logprob={d:.3} compression={d:.2} retry={}\n", .{ temperatures[0], attempt.generated.items.len, @tagName(attempt.termination), attempt.avg_logprob, attempt.compression_ratio, needs_fallback });
            }
            self.replaceKeepingBest(&chosen, &best_failed, attempt);
            resume_sampled = needs_fallback;
        };
        if (resume_sampled) for (temperatures[1..], 1..) |temperature, attempt_index| {
            if (self.output_token_budget.remaining == 0) break;
            observation.beginAttempt();
            var attempt = try self.decodeAttempt(&window_decoder, &owned_input, attempt_index + 1 == temperatures.len, enc_seq_len, enc_mask, prompt_prefix, temperature, attempt_index, &timing, &device_waiter);
            observation.completeAttempt();
            errdefer attempt.deinit(allocator);
            const needs_fallback = attempt.compression_ratio > self.config.compression_ratio_threshold or
                attempt.avg_logprob < self.config.logprob_threshold;
            if (platform.env.getenvBool("ANTFLY_WHISPER_TRACE_WINDOWS")) {
                std.debug.print("whisper_attempt: temperature={d:.1} tokens={d} termination={s} avg_logprob={d:.3} compression={d:.2} retry={} after a timestamped attempt\n", .{ temperature, attempt.generated.items.len, @tagName(attempt.termination), attempt.avg_logprob, attempt.compression_ratio, needs_fallback });
            }
            self.replaceKeepingBest(&chosen, &best_failed, attempt);
            if (!needs_fallback) break;
        };
        // A conditioned window that stops at the context limit has more
        // speech than the decode budget the previous text leaves it (the
        // prefix takes up to half the context). It is decoded once more
        // greedily without the previous text, with the whole context, as
        // the reference long-form transcribers decode windows that their
        // conditioning would cut (PyTorch's `generate` does not condition
        // by default). The unconditioned attempt is kept when it passes the
        // guards and decodes more of the window.
        if (prompt_prefix.len > 0 and chosen.?.termination == .context_limit and self.output_token_budget.remaining != 0) {
            observation.beginAttempt();
            var attempt = try self.decodeAttempt(&window_decoder, &owned_input, false, enc_seq_len, enc_mask, &.{}, temperatures[0], 0, &timing, &device_waiter);
            observation.completeAttempt();
            errdefer attempt.deinit(allocator);
            const passes = attempt.compression_ratio <= self.config.compression_ratio_threshold and
                attempt.avg_logprob >= self.config.logprob_threshold;
            const longer = attempt.termination == .eos or attempt.generated.items.len > chosen.?.generated.items.len;
            if (platform.env.getenvBool("ANTFLY_WHISPER_TRACE_WINDOWS")) {
                std.debug.print("whisper_attempt: unconditioned temperature=0.0 tokens={d} termination={s} avg_logprob={d:.3} compression={d:.2} kept={}\n", .{ attempt.generated.items.len, @tagName(attempt.termination), attempt.avg_logprob, attempt.compression_ratio, passes and longer });
            }
            if (passes and longer) self.replaceKeepingBest(&chosen, &best_failed, attempt) else attempt.deinit(allocator);
        }
        window_decoder.deinit(allocator, &timing);
        if (platform.env.getenvBool("ANTFLY_WHISPER_TRACE_WINDOWS")) {
            const tokens = chosen.?.generated.items;
            std.debug.print("whisper_window: samples={d} context_s={d} prefix={d} tokens={d} temperature={d:.1} termination={s} tail=", .{ samples.len, context_seconds, prompt_prefix.len, tokens.len, chosen.?.temperature, @tagName(chosen.?.termination) });
            const rules = self.timestampRules();
            for (tokens[tokens.len -| 8..]) |token| {
                if (rules.isTimestamp(token)) std.debug.print("<{d}ms> ", .{@as(i64, token - rules.timestamp_begin) * 20}) else std.debug.print("{d} ", .{token});
            }
            std.debug.print("\n", .{});
        }
        // When every attempt failed the guards, the window keeps the
        // failed attempt with the best average log-probability among those
        // that do not repeat (faster-whisper's choice), not the last
        // high-temperature draw: a dense window's greedy attempt just under
        // the log-probability threshold holds its words, the last draw a few
        // stray ones.
        if (!self.passesGuards(&chosen.?)) if (best_failed) |best| if (best.avg_logprob > chosen.?.avg_logprob) {
            const last = chosen.?;
            chosen = best;
            best_failed = last;
        };
        var result = try self.finishWindow(&chosen.?, windowDurationMs(samples.len, sample_rate, context_seconds), timing, self.output_token_budget.consumed - consumed_before);
        observation.accept(&result);
        result.decode_observation = observation.*;
        return result;
    }

    /// Materialize owned, valid UTF-8 text before window stitching and byte
    /// offsets are computed. Token IDs and usage retain all generated work.
    fn finishWindow(self: *TranscriptionPipeline, attempt: *const Attempt, window_ms: u64, timing: Timing, output_tokens: usize) !TranscribeResult {
        const allocator = self.allocator;
        // Whisper treats a window as silence when the no-speech token was
        // likely at the first step and the decode was unconfident anyway.
        const silent = attempt.no_speech_prob > self.config.no_speech_threshold and
            attempt.avg_logprob < self.config.logprob_threshold;

        // 3. Text and timed segments.
        const rules = self.timestampRules();
        const language = if (self.config.language) |language|
            try allocator.dupe(u8, language)
        else if (attempt.detected_language) |language|
            try allocator.dupe(u8, language)
        else
            null;
        errdefer if (language) |l| allocator.free(l);

        const timestamped = attempt.timestamped orelse self.config.timestamps;
        var text_tokens = std.ArrayListUnmanaged(i32).empty;
        errdefer text_tokens.deinit(allocator);
        if (!silent) for (attempt.generated.items) |token| {
            if (timestamped and rules.isTimestamp(token)) continue;
            try text_tokens.append(allocator, token);
        };
        const text = try self.tokenizer.decodeText(allocator, text_tokens.items);
        errdefer allocator.free(text);

        var segments = std.ArrayListUnmanaged(TimedSegment).empty;
        errdefer {
            for (segments.items) |segment| allocator.free(segment.text);
            segments.deinit(allocator);
        }
        var resume_point: ?TranscribeResult.ResumePoint = null;
        if (timestamped and !silent) {
            const token_segments = try whisper_timestamps.parseSegments(allocator, rules, attempt.generated.items, window_ms);
            defer allocator.free(token_segments);
            const cut_at = whisper_timestamps.resumePoint(rules, attempt.generated.items);
            if (cut_at) |point| {
                var kept_tokens: usize = 0;
                for (attempt.generated.items[0..point.tokens]) |token| kept_tokens += @intFromBool(!rules.isTimestamp(token));
                resume_point = .{ .ms = point.ms, .segments = 0, .tokens = kept_tokens };
            }
            for (token_segments) |segment| {
                if (cut_at) |point| if (segment.token_end <= point.tokens) {
                    resume_point.?.segments = segments.items.len + 1;
                };
                const raw = try self.tokenizer.decodeText(allocator, attempt.generated.items[segment.token_start..segment.token_end]);
                defer allocator.free(raw);
                const trimmed = std.mem.trim(u8, raw, " \t\r\n");
                if (trimmed.len == 0) {
                    if (resume_point) |*point| point.segments = @min(point.segments, segments.items.len);
                    continue;
                }
                try segments.ensureUnusedCapacity(allocator, 1);
                segments.appendAssumeCapacity(.{
                    .text = try allocator.dupe(u8, trimmed),
                    .granularity = segment.granularity,
                    .start_ms = segment.start_ms,
                    .end_ms = segment.end_ms,
                });
            }
        }
        const tokens = try text_tokens.toOwnedSlice(allocator);
        errdefer allocator.free(tokens);
        return .{
            .text = text,
            .language = language,
            .allocator = allocator,
            .timing = timing,
            .segments = try segments.toOwnedSlice(allocator),
            .tokens = tokens,
            .no_speech_prob = attempt.no_speech_prob,
            .avg_logprob = attempt.avg_logprob,
            .compression_ratio = attempt.compression_ratio,
            .temperature = attempt.temperature,
            .silent = silent,
            .termination = if (silent) .silence else attempt.termination,
            .selected_attempt_termination = attempt.termination,

            .truncated = !attempt.completed and (!silent or self.output_token_budget.remaining == 0),
            .output_tokens = output_tokens,
            .resume_point = resume_point,
        };
    }

    /// Lock the dynamic language slot to `code` for later windows. Returns
    /// false when the model has no token for it.
    pub fn lockLanguage(self: *TranscriptionPipeline, code: []const u8) bool {
        const token = whisper_prompt.languageTokenForCode(self.config.language_tokens, code) orelse return false;
        self.config.language_lock_token = token;
        return true;
    }

    const max_forced_decoder_ids = 8;

    /// The forced prompt a timestamped fallback decodes: the pipeline's own
    /// without its `<|notimestamps|>`. Null when the pipeline already
    /// decodes timestamps, retries no window, has no timestamp tokens, or
    /// its prompt does not end with `<|notimestamps|>`.
    fn timestampedFallbackPrompt(self: *const TranscriptionPipeline, buffer: *[max_forced_decoder_ids]whisper_prompt.ForcedDecoderId) ?[]const whisper_prompt.ForcedDecoderId {
        if (self.config.timestamps or !self.config.temperature_fallback) return null;
        const rules = self.timestampRules();
        if (rules.timestamp_begin < 0 or @as(usize, @intCast(rules.timestamp_begin)) >= self.config.vocab_size) return null;
        const forced = self.config.forced_decoder_ids orelse return null;
        if (forced.len == 0 or forced.len > buffer.len) return null;
        const last = forced[forced.len - 1];
        if (last.token_id == null or last.token_id.? != self.config.no_timestamps_id) return null;
        @memcpy(buffer[0 .. forced.len - 1], forced[0 .. forced.len - 1]);
        return buffer[0 .. forced.len - 1];
    }

    fn timestampRules(self: *const TranscriptionPipeline) whisper_timestamps.Rules {
        return .{
            .timestamp_begin = self.config.decode.timestamp_begin_id,
            .eot = self.config.eos_token_id,
            .no_timestamps = self.config.no_timestamps_id,
            .max_initial_timestamp_index = self.config.decode.max_initial_timestamp_index,
        };
    }

    /// One full decode of the window at `temperature` (0 = greedy).
    const Attempt = struct {
        termination: Termination = .unknown,

        completed: bool = false,
        generated: std.ArrayListUnmanaged(i32),
        detected_language: ?[]const u8,
        no_speech_prob: f32,
        avg_logprob: f32,
        compression_ratio: f32,
        temperature: f32,
        /// Whether the attempt decoded timestamp tokens; null means the
        /// pipeline's setting. A window can be decoded with them when the
        /// pipeline's own setting has them off (`timestampedFallback`).
        timestamped: ?bool = null,

        pub fn deinit(self: *Attempt, allocator: std.mem.Allocator) void {
            self.generated.deinit(allocator);
        }
    };

    fn passesGuards(self: *const TranscriptionPipeline, attempt: *const Attempt) bool {
        return attempt.compression_ratio <= self.config.compression_ratio_threshold and
            attempt.avg_logprob >= self.config.logprob_threshold;
    }

    /// `replaceChosenAttempt` that keeps the replaced attempt in `best` when
    /// it does not repeat and has the best average log-probability so far.
    fn replaceKeepingBest(self: *const TranscriptionPipeline, chosen: *?Attempt, best: *?Attempt, next: Attempt) void {
        const allocator = self.allocator;
        if (chosen.*) |previous| {
            var replaced = previous;
            const usable = replaced.compression_ratio <= self.config.compression_ratio_threshold and
                (if (best.*) |current| replaced.avg_logprob > current.avg_logprob else true);
            if (usable) {
                if (best.*) |*old| old.deinit(allocator);
                best.* = replaced;
            } else replaced.deinit(allocator);
        }
        chosen.* = next;
    }

    fn replaceChosenAttempt(allocator: std.mem.Allocator, chosen: *?Attempt, next: Attempt) void {
        if (chosen.*) |*previous| previous.deinit(allocator);
        chosen.* = next;
    }

    /// The decoder one window's attempts share, with the prompt its cache
    /// holds. Every attempt at a window decodes the same prompt, and the
    /// language a prompt slot detects is an argmax, so a retry keeps the
    /// cross-attention cache, the prepared weights and the prompt rows, and
    /// decodes from the last prompt token. A decoder per attempt left each
    /// one's prepared weight slots occupied until the window ended, and a
    /// window that retried ran out of them.
    const WindowDecoder = struct {
        decoder: ?decoder_stage.Decoder = null,
        prompt: std.ArrayListUnmanaged(i64) = .empty,
        detected_language: ?[]const u8 = null,

        fn deinit(self: *WindowDecoder, allocator: std.mem.Allocator, timing: *Timing) void {
            if (self.decoder) |*decoder| {
                const teardown_started = platform.time.monotonicNs();
                decoder.deinit();
                timing.setup_ns += platform.time.monotonicNs() -| teardown_started;
            }
            self.decoder = null;
            self.prompt.deinit(allocator);
            self.prompt = .empty;
        }

        /// The rows a retry keeps: all of the prompt but its last token,
        /// whose step yields the first free token again. Null when this
        /// decoder cannot rewind or holds no completed prompt.
        fn rewind(self: *WindowDecoder, prompt_end: usize) ?usize {
            const decoder = if (self.decoder) |*value| value else return null;
            if (self.prompt.items.len != prompt_end or prompt_end < 2) return null;
            const native = decoder.nativeDecoder() orelse return null;
            return if (native.rewind(prompt_end - 1)) prompt_end - 1 else null;
        }
    };

    fn prepareDecoder(
        self: *TranscriptionPipeline,
        encoder: *const stage_runtime.EncoderOutputs,
        source: ?*const decoder_stage.RetainedEncoderSource,
        enc_seq_len: usize,
        enc_mask: []const i64,
        initial_query_rows: ?usize,
        waiter: *@import("../runtime/tier/memory.zig").DeviceWaiter,
    ) !decoder_stage.Decoder {
        const options: decoder_stage.Decoder.Options = .{
            .expected_initial_query_rows = initial_query_rows,
            .compiled_cache = self.config.pjrt_decoder_cache,
        };
        const decoder = self.decoder.withAdmissionControl(self.execution_control);
        while (true) {
            return decoder_stage.Decoder.initWithSource(self.allocator, decoder, encoder, enc_seq_len, enc_mask, self.config.vocab_size, self.execution_control, options, source) catch |err| {
                if (err != error.ResourceTemporarilyUnavailable or waiter.wait_deadline_ns == 0) return err;
                const control = self.execution_control orelse return err;
                const controller = (self.decoder.run_admission orelse return err).controller;
                if (controller != (self.encoder.run_admission orelse return err).controller) return err;
                // Init has unwound its tentative leases and provider gates.
                // Observe after that unwind so our own refunds do not spin
                // the loop. No tokens have run and the encoder stays owned.
                try control.check();
                const remaining = waiter.wait_deadline_ns -| platform.time.monotonicNs();
                if (remaining <= 100 * std.time.ns_per_ms) return err;
                const epoch = controller.capacityEpoch();
                if (!waiter.queued and !controller.tryProtectDeviceContinuation(waiter)) return err;
                if (control.io) |io| {
                    try controller.waitForCapacityChange(io, epoch, 100 * std.time.ns_per_ms);
                } else {
                    platform.time.sleepNs(100 * std.time.ns_per_ms);
                }
                try control.check();
                if (platform.time.monotonicNs() >= waiter.wait_deadline_ns) return err;
                continue;
            };
        }
    }

    fn decodeAttempt(
        self: *TranscriptionPipeline,
        window_decoder: *WindowDecoder,
        input: *RootInput.OwnedIncrementalInput,
        final_attempt: bool,
        enc_seq_len: usize,
        enc_mask: []const i64,
        prompt_prefix: []const i32,
        temperature: f32,
        seed: usize,
        timing: *Timing,
        waiter: *@import("../runtime/tier/memory.zig").DeviceWaiter,
    ) !Attempt {
        try self.output_token_budget.check();
        const allocator = self.allocator;
        const max_len = self.config.max_length;
        if (max_len == 0) return error.InvalidTranscriptionMaxLength;
        var dec_ids = try allocator.alloc(i64, max_len);
        defer allocator.free(dec_ids);

        // Optional conditioning prefix: <|startofprev|> p1..pk, then the
        // ordinary <|startoftranscript|> prompt. Forced prompt positions are
        // relative to <|startoftranscript|>, so they shift by the prefix.
        const prefix_capacity = @min(maxPromptPrefixTokens(max_len), max_len -| 2);
        const prefix_len = if (self.config.decode.start_of_prev_id != null) @min(prompt_prefix.len, prefix_capacity) else 0;
        const prefix = prompt_prefix[prompt_prefix.len - prefix_len ..];
        var dec_len: usize = 0;
        if (prefix_len > 0) {
            dec_ids[0] = self.config.decode.start_of_prev_id.?;
            for (prefix, 0..) |token, i| dec_ids[1 + i] = token;
            dec_len = prefix_len + 1;
        }
        const offset = dec_len;
        dec_ids[dec_len] = self.config.decoder_start_token_id;
        dec_len += 1;
        const forced = self.config.forced_decoder_ids orelse &.{};
        try validateForcedDecoderIds(forced, max_len -| offset);
        const prompt_end = offset + forcedDecoderPromptEnd(forced);
        var forced_index: usize = 0;
        var detected_language: ?[]const u8 = null;

        const scratch_logits = try allocator.alloc(f32, self.config.vocab_size);
        defer allocator.free(scratch_logits);
        var generated = std.ArrayListUnmanaged(i32).empty;
        errdefer generated.deinit(allocator);
        const rules = self.timestampRules();
        var prng = std.Random.DefaultPrng.init(0x5eed_0000 + @as(u64, seed));
        const random = prng.random();
        var logprob_sum: f64 = 0;
        var no_speech_prob: f32 = 0;

        // Complete only already-known contiguous forced positions, using the
        // exact same operation as later iterations. Dynamic slots stay pending.
        whisper_prompt.appendKnownForced(dec_ids, &dec_len, forced, &forced_index, offset);
        const initial_query_rows: ?usize = if (dec_len < max_len and !(dec_len >= prompt_end and self.output_token_budget.remaining == 0)) dec_len else null;
        var decoder_position: usize = 0;
        if (window_decoder.rewind(prompt_end)) |kept| {
            @memcpy(dec_ids[0..prompt_end], window_decoder.prompt.items);
            dec_len = prompt_end;
            forced_index = forced.len;
            detected_language = window_decoder.detected_language;
            decoder_position = kept;
        } else {
            window_decoder.deinit(allocator, timing);
            const setup_started = platform.time.monotonicNs();
            window_decoder.decoder = try self.prepareDecoder(&input.encoder, if (input.source) |*source| source else null, enc_seq_len, enc_mask, initial_query_rows, waiter);
            timing.setup_ns += platform.time.monotonicNs() -| setup_started;
        }
        const decoder_runtime = &window_decoder.decoder.?;
        if (self.memory_trace_model_key) |key| {
            const held: @import("../runtime/tier/memory.zig").AdmissionAmounts =
                if (decoder_runtime.nativeDecoder()) |native| native.admittedRunAmounts() catch .{} else .{};
            session_factory.traceCudaMemoryPhase(self.decoder, key, .decode, held);
        }
        timing.kv_cached = decoder_runtime.route != .full_prefix;
        // Suppression list handed to the device token-choice kernel.
        var suppress_scratch = std.ArrayListUnmanaged(i32).empty;
        defer suppress_scratch.deinit(allocator);
        const rules_active = self.config.timestamps and rules.timestamp_begin >= 0 and
            @as(usize, @intCast(rules.timestamp_begin)) < self.config.vocab_size;

        // A sampled attempt draws on the device past its first free token,
        // so it keeps the device statistics and the pipelined loop; the
        // first free token is drawn on the host from the prompt's logits,
        // which also carry the no-speech probe.
        const sample_mode: ?u32 = if (temperature > 0) ops.whisperLogitsSampleMode(temperature) else null;

        var first_step = true;
        var completed = false;
        var pipelined_offered = false;
        var termination: Termination = .context_limit;
        while (dec_len < max_len) {
            whisper_prompt.appendKnownForced(dec_ids, &dec_len, forced, &forced_index, offset);
            if (dec_len == max_len) break;

            const generated_position = dec_len;
            if (generated_position >= prompt_end and self.output_token_budget.remaining == 0) {
                termination = .output_budget;
                break;
            }
            if (self.execution_control) |control| try control.update(.executing, @intCast(generated_position), @intCast(self.config.max_length));
            const step_started = platform.time.monotonicNs();
            const dynamic_language_slot = forced_index < forced.len and
                forced[forced_index].position + offset == generated_position and
                forced[forced_index].token_id == null and
                generated_position == offset + 1;

            var stats_request: ?whisper_arch.StatsRequest = null;
            const device_sampled = sample_mode != null and generated_position > prompt_end;
            if (decoder_runtime.nativeDecoder() != null and (temperature == 0 or device_sampled) and !dynamic_language_slot) {
                const free_text = generated_position >= prompt_end;
                suppress_scratch.clearRetainingCapacity();
                if (free_text) {
                    try suppress_scratch.appendSlice(allocator, self.config.decode.suppress_tokens);
                    if (generated_position == prompt_end) try suppress_scratch.appendSlice(allocator, self.config.decode.begin_suppress_tokens);
                    if (rules_active) try suppress_scratch.append(allocator, rules.no_timestamps);
                }
                const vocab = self.config.vocab_size;
                const window = if (free_text and rules_active)
                    whisper_timestamps.ruleWindow(rules, generated.items, vocab)
                else
                    whisper_timestamps.RuleWindow{ .text_allowed = true, .ts_min = vocab, .ts_max = vocab };
                stats_request = whisper_arch.StatsRequest{
                    .params = .{
                        .out_dim = @intCast(vocab),
                        .suppress_count = @intCast(suppress_scratch.items.len),
                        .ts_begin = if (free_text and rules_active) @intCast(rules.timestamp_begin) else @intCast(vocab),
                        .text_allowed = @intFromBool(window.text_allowed),
                        .ts_min = @intCast(window.ts_min),
                        .ts_max = @intCast(window.ts_max),
                        .eot = if (self.config.eos_token_id >= 0) @intCast(self.config.eos_token_id) else @intCast(vocab),
                        .probe_id = if (free_text and generated_position == prompt_end and self.config.no_timestamps_id > 0) @intCast(self.config.no_timestamps_id - 1) else @intCast(vocab),
                    },
                    .suppress = suppress_scratch.items,
                };
                if (device_sampled) {
                    var mode = ops.whisper_logits_mode_choose | sample_mode.?;
                    if (rules_active) mode |= ops.whisper_logits_mode_timestamps;
                    if (self.config.eos_token_id >= 0 and std.mem.indexOfScalar(i32, suppress_scratch.items, self.config.eos_token_id) == null) mode |= ops.whisper_logits_mode_eot_allowed;
                    stats_request.?.params.mode = mode;
                    stats_request.?.params.reserved = whisper_timestamps.sampleSeed(seed, generated_position);
                }
            }
            // The initial prompt can already include every forced token. Its
            // forward pass fills KV and predicts the first free token together.
            const prefill_step = decoder_position == 0 or generated_position < prompt_end;
            var decoder_row = try decoder_runtime.step(dec_ids[0..dec_len], decoder_position, stats_request, self.batch_dispatch);
            if (final_attempt and first_step) input.retireAfterPrefill(decoder_runtime);
            first_step = false;
            decoder_position = dec_len;
            defer decoder_row.deinit();
            const step_stats = decoder_row.stats;
            const last_logits = decoder_row.logits;
            const vocab_size = last_logits.len;
            const step_ns = platform.time.monotonicNs() -| step_started;
            if (!prefill_step) {
                timing.decode_ns += step_ns;
                timing.decode_steps += 1;
            } else timing.prefill_ns += step_ns;

            var best_token: i32 = undefined;
            if (step_stats) |*stats| {
                if (device_sampled) {
                    // The device drew the token; the statistics carry it.
                    best_token = @intCast(whisper_timestamps.statsId(stats, whisper_timestamps.stats_choice_token) orelse 0);
                    logprob_sum += stats[whisper_timestamps.stats_choice_logprob];
                } else if (generated_position >= prompt_end) {
                    if (generated_position == prompt_end) no_speech_prob = whisper_timestamps.statsProbeProbability(stats);
                    const eot: u32 = if (self.config.eos_token_id >= 0) @intCast(self.config.eos_token_id) else 0;
                    var eot_allowed = self.config.eos_token_id >= 0;
                    for (suppress_scratch.items) |t| if (t == self.config.eos_token_id) {
                        eot_allowed = false;
                    };
                    if (whisper_timestamps.chooseFromStats(stats, rules_active, eot, eot_allowed)) |choice| {
                        best_token = @intCast(choice.token);
                        logprob_sum += choice.logprob;
                    } else {
                        // Every token suppressed: mirror the host argmax over
                        // an all -inf row.
                        best_token = 0;
                        logprob_sum += -100.0;
                    }
                } else {
                    best_token = @intCast(whisper_timestamps.statsId(stats, whisper_timestamps.stats_raw_id) orelse 0);
                }
            } else if (dynamic_language_slot) {
                if (self.config.language_lock_token) |locked| {
                    best_token = locked;
                    detected_language = whisper_prompt.languageCodeForToken(self.config.language_tokens, locked);
                } else if (whisper_prompt.detectLanguageToken(self.config.language_tokens, last_logits)) |detected| {
                    detected_language = detected.code;
                    best_token = detected.token_id;
                } else best_token = @intCast(argmax(last_logits));
            } else if (generated_position >= prompt_end) {
                if (generated_position == prompt_end) {
                    no_speech_prob = tokenProbability(last_logits, self.config.no_timestamps_id - 1);
                }
                // Free text position: apply the model's suppression lists and
                // the timestamp grammar before choosing.
                const scored = scratch_logits[0..@min(vocab_size, scratch_logits.len)];
                @memcpy(scored, last_logits[0..scored.len]);
                whisper_timestamps.suppressTokens(scored, self.config.decode.suppress_tokens);
                if (generated_position == prompt_end)
                    whisper_timestamps.suppressTokens(scored, self.config.decode.begin_suppress_tokens);
                if (self.config.timestamps) whisper_timestamps.applyRules(rules, scored, generated.items);
                const choice = if (temperature > 0) sampleToken(scored, temperature, random) else argmax(scored);
                best_token = @intCast(choice);
                logprob_sum += tokenLogProbability(scored, choice);
            } else {
                best_token = @intCast(argmax(last_logits));
            }
            // The prompt is complete and in the cache: a retry of this
            // window can start from it, whatever this attempt goes on to do.
            if (generated_position == prompt_end and window_decoder.prompt.items.len == 0) {
                try window_decoder.prompt.appendSlice(allocator, dec_ids[0..prompt_end]);
                window_decoder.detected_language = detected_language;
            }
            // Prompt slots are control tokens. Do not terminate before the
            // artifact-defined prompt is complete even if a malformed model
            // predicts EOS for a dynamic slot.
            if (generated_position >= prompt_end) {
                try self.output_token_budget.consume();
                if (best_token == self.config.eos_token_id) {
                    completed = true;
                    termination = .eos;
                    break;
                }
            }

            dec_ids[dec_len] = best_token;
            dec_len += 1;
            if (generated_position >= prompt_end) try generated.append(allocator, best_token);
            if (forced_index < forced.len and forced[forced_index].position + offset == generated_position) {
                forced_index += 1;
            }

            // Past the first free token every greedy step has the same
            // shape, so the device can choose tokens and keep the grammar
            // itself while the host runs one step ahead. It starts after the
            // first free step that came back as device statistics (the
            // prompt step itself, or the step after a prompt that was read
            // back as logits) and is offered once: anything the backend
            // declines leaves the loop on the synchronous path.
            if (decoder_runtime.nativeDecoder()) |decoder| {
                if ((temperature == 0 or device_sampled) and step_stats != null and generated_position >= prompt_end and !pipelined_offered and dec_len < max_len and self.output_token_budget.remaining != 0) {
                    pipelined_offered = true;
                    switch (try self.decodePipelined(decoder, dec_ids, &dec_len, &generated, &suppress_scratch, rules, rules_active, &logprob_sum, timing, if (device_sampled) .{ .mode = sample_mode.?, .attempt = seed } else null)) {
                        .declined => {},
                        .eos => {
                            termination = .eos;
                            completed = true;
                            break;
                        },
                        .context_limit => {
                            termination = .context_limit;
                            break;
                        },
                        .output_budget => {
                            termination = .output_budget;
                            break;
                        },
                    }
                }
            }
        }

        // The reference divides by the token count plus the EOT that ended it.
        const avg_logprob: f32 = @floatCast(logprob_sum / @as(f64, @floatFromInt(generated.items.len + 1)));
        const text = try self.tokenizer.decode(allocator, generated.items);
        defer allocator.free(text);
        return .{
            .generated = generated,
            .termination = termination,

            .completed = completed,
            .detected_language = detected_language,
            .no_speech_prob = no_speech_prob,
            .avg_logprob = avg_logprob,
            .compression_ratio = try compressionRatio(allocator, text),
            .temperature = temperature,
            .timestamped = self.config.timestamps,
        };
    }

    /// Greedy free-text steps with one step in flight: while the frame
    /// for position p runs, the host encodes the frame for p+1 (embedding
    /// the token slot the frame for p writes), then waits for p and
    /// submits p+1. Returns an actual EOS or context-limit reason when decoding finished
    /// here; declined means the backend could not pipeline
    /// and the caller must continue synchronously from `dec_len`, which
    /// is then consistent with the decoder cache.
    fn decodePipelined(
        self: *TranscriptionPipeline,
        decoder: *session_factory.WhisperNativeDecoder,
        dec_ids: []i64,
        dec_len: *usize,
        generated: *std.ArrayListUnmanaged(i32),
        suppress_scratch: *std.ArrayListUnmanaged(i32),
        rules: whisper_timestamps.Rules,
        rules_active: bool,
        logprob_sum: *f64,
        timing: *Timing,
        sampled: ?PipelinedSampling,
    ) !PipelinedTermination {
        const allocator = self.allocator;
        const max_len = try self.output_token_budget.decodeEnd(dec_len.*, self.config.max_length);
        const trace = platform.env.getenvBool("ANTFLY_WHISPER_TRACE_PIPELINE");
        suppress_scratch.clearRetainingCapacity();
        try suppress_scratch.appendSlice(allocator, self.config.decode.suppress_tokens);
        if (rules_active) try suppress_scratch.append(allocator, rules.no_timestamps);
        var eot_allowed = self.config.eos_token_id >= 0;
        for (suppress_scratch.items) |t| if (t == self.config.eos_token_id) {
            eot_allowed = false;
        };
        const vocab = self.config.vocab_size;
        const state = whisper_timestamps.grammarState(rules, generated.items, vocab, rules_active);
        var stage = pending_step.PipelinedStage(session_factory.WhisperNativeDecoder).begin(decoder, &state) orelse {
            if (trace) std.debug.print("whisper_pipeline: declined (backend pipeline or grammar seed)\n", .{});
            return .declined;
        };
        defer stage.deinit();
        var mode: u32 = ops.whisper_logits_mode_device_window | ops.whisper_logits_mode_choose;
        if (rules_active) mode |= ops.whisper_logits_mode_timestamps;
        if (eot_allowed) mode |= ops.whisper_logits_mode_eot_allowed;
        if (sampled) |sampling| mode |= sampling.mode;
        var params = ops.WhisperLogitsParams{
            .out_dim = @intCast(vocab),
            .suppress_count = @intCast(suppress_scratch.items.len),
            .ts_begin = if (rules_active) @intCast(rules.timestamp_begin) else @intCast(vocab),
            .text_allowed = 1,
            .ts_min = @intCast(vocab),
            .ts_max = @intCast(vocab),
            .eot = if (self.config.eos_token_id >= 0) @intCast(self.config.eos_token_id) else @intCast(vocab),
            .probe_id = @intCast(vocab),
            .mode = mode,
        };

        // The first in-flight step embeds the token the host just chose.
        var step_started = platform.time.monotonicNs();
        // Each step draws with its own seed, named by the position it fills.
        if (sampled) |sampling| params.reserved = whisper_timestamps.sampleSeed(sampling.attempt, dec_len.*);
        if (!try stage.encodePrefix(dec_ids[0..dec_len.*], params, suppress_scratch.items)) return .declined;
        try stage.submit();
        var steps: usize = 0;
        // With the trace on: host time encoding the lookahead against time
        // waiting for the step in flight. Encoding longer than the wait means
        // the host paces the steps.
        var encode_ns: u64 = 0;
        var wait_ns: u64 = 0;
        defer if (trace) std.debug.print("whisper_pipeline: {d} steps in flight mode encode_us={d} wait_us={d}\n", .{ steps, encode_ns / std.time.ns_per_us, wait_ns / std.time.ns_per_us });

        while (true) {
            const position = dec_len.*;
            if (self.execution_control) |control| try control.update(.executing, @intCast(position), @intCast(self.config.max_length));
            // Encode the next step while this one runs; it reads the token
            // this step's choice kernel writes to `slot`.
            if (sampled) |sampling| params.reserved = whisper_timestamps.sampleSeed(sampling.attempt, position + 1);
            const encode_started = if (trace) platform.time.monotonicNs() else 0;
            const lookahead = if (position + 1 < max_len)
                try stage.encodeLookahead(params, suppress_scratch.items)
            else
                false;
            const wait_started = if (trace) platform.time.monotonicNs() else 0;
            const stats = try stage.awaitStats();
            if (trace) {
                encode_ns += wait_started -| encode_started;
                wait_ns += platform.time.monotonicNs() -| wait_started;
            }
            steps += 1;
            if (trace and !lookahead and position + 1 < max_len) std.debug.print("whisper_pipeline: lookahead unsupported at position {d}\n", .{position});
            const now = platform.time.monotonicNs();
            timing.decode_ns += now -| step_started;
            timing.decode_steps += 1;
            step_started = now;
            const token: i32 = @intCast(whisper_timestamps.statsId(&stats, whisper_timestamps.stats_choice_token) orelse 0);
            logprob_sum.* += stats[whisper_timestamps.stats_choice_logprob];
            try self.output_token_budget.consume();
            if (token == self.config.eos_token_id) {
                // The encoded lookahead, if any, predicted past the end.
                if (lookahead) try decoder.discard();
                return .eos;
            }
            dec_ids[dec_len.*] = token;
            dec_len.* += 1;
            try generated.append(allocator, token);
            if (!lookahead) {
                // Either the length limit or a backend that could not
                // encode the lookahead; the cache is consistent with
                // `dec_len` either way.
                if (self.output_token_budget.remaining == 0) return .output_budget;
                return if (dec_len.* >= max_len) .context_limit else .declined;
            }
            try stage.submitLookahead();
        }
    }

    /// A sampled attempt's draw inside the pipelined loop: the mode bits
    /// of `ops.whisperLogitsSampleMode` and the attempt its seeds derive from.
    const PipelinedSampling = struct { mode: u32, attempt: u64 };

    pub fn deinit(_: *TranscriptionPipeline) void {
        // Sessions and tokenizer are borrowed — caller manages their lifetime.
    }
};

fn forcedDecoderPromptEnd(forced: []const whisper_prompt.ForcedDecoderId) usize {
    return if (forced.len == 0) 1 else forced[forced.len - 1].position +| 1;
}

fn argmax(values: []const f32) usize {
    var best_id: usize = 0;
    var best_val: f32 = -std.math.inf(f32);
    for (values, 0..) |value, i| {
        if (value > best_val) {
            best_val = value;
            best_id = i;
        }
    }
    return best_id;
}

fn logSumExp(values: []const f32) f32 {
    var max_value: f32 = -std.math.inf(f32);
    for (values) |v| if (v > max_value) {
        max_value = v;
    };
    if (max_value == -std.math.inf(f32)) return max_value;
    var sum: f64 = 0;
    for (values) |v| if (v != -std.math.inf(f32)) {
        sum += @exp(@as(f64, v - max_value));
    };
    return max_value + @as(f32, @floatCast(@log(sum)));
}

fn tokenLogProbability(logits: []const f32, token: usize) f64 {
    if (token >= logits.len or logits[token] == -std.math.inf(f32)) return -100.0;
    return @as(f64, logits[token]) - @as(f64, logSumExp(logits));
}

fn tokenProbability(logits: []const f32, token: i32) f32 {
    if (token < 0 or @as(usize, @intCast(token)) >= logits.len) return 0;
    const lse = logSumExp(logits);
    return @exp(logits[@intCast(token)] - lse);
}

/// Sample from softmax(logits / temperature); -inf entries are excluded.
fn sampleToken(logits: []const f32, temperature: f32, random: std.Random) usize {
    var max_value: f32 = -std.math.inf(f32);
    for (logits) |v| if (v > max_value) {
        max_value = v;
    };
    if (max_value == -std.math.inf(f32)) return 0;
    var total: f64 = 0;
    for (logits) |v| if (v != -std.math.inf(f32)) {
        total += @exp(@as(f64, (v - max_value) / temperature));
    };
    var target = random.float(f64) * total;
    var last_valid: usize = 0;
    for (logits, 0..) |v, i| {
        if (v == -std.math.inf(f32)) continue;
        last_valid = i;
        target -= @exp(@as(f64, (v - max_value) / temperature));
        if (target <= 0) return i;
    }
    return last_valid;
}

/// Bytes of `text` over its zlib-compressed size, the reference repetition
/// signal. Short texts compress poorly and score below 1.
pub fn compressionRatio(allocator: std.mem.Allocator, text: []const u8) !f32 {
    if (text.len == 0) return 0;
    // The compressor needs a writable output buffer up front.
    var sink: std.Io.Writer.Allocating = try .initCapacity(allocator, @max(@as(usize, 256), text.len));
    defer sink.deinit();
    const window = try allocator.alloc(u8, std.compress.flate.max_window_len);
    defer allocator.free(window);
    var compress = try std.compress.flate.Compress.init(&sink.writer, window, .zlib, .default);
    try compress.writer.writeAll(text);
    try compress.finish();
    const compressed = sink.written().len;
    if (compressed == 0) return 0;
    return @as(f32, @floatFromInt(text.len)) / @as(f32, @floatFromInt(compressed));
}

test "hallucination guard helpers" {
    const allocator = std.testing.allocator;
    const repetitive = "the the the the the the the the the the the the the the the the the the the the the the the the the the";
    const varied = "quick brown fox jumps over one lazy dog near the riverbank at dusk";
    try std.testing.expect((try compressionRatio(allocator, repetitive)) > 2.4);
    try std.testing.expect((try compressionRatio(allocator, varied)) < 2.4);
    try std.testing.expectEqual(@as(f32, 0), try compressionRatio(allocator, ""));

    const logits = [_]f32{ 0, 0, 2.0, -std.math.inf(f32) };
    try std.testing.expectApproxEqAbs(@as(f32, 0.7869), tokenProbability(&logits, 2), 1e-3);
    try std.testing.expect(tokenLogProbability(&logits, 2) > tokenLogProbability(&logits, 0));
    try std.testing.expectEqual(@as(f64, -100.0), tokenLogProbability(&logits, 3));
    var prng = std.Random.DefaultPrng.init(7);
    for (0..20) |_| try std.testing.expect(sampleToken(&logits, 0.5, prng.random()) != 3);
}

fn windowDurationMs(sample_count: usize, sample_rate: u32, chunk_length_s: usize) u64 {
    if (sample_rate == 0) return 0;
    const ms = (@as(u64, sample_count) * 1000) / sample_rate;
    return @min(ms, @as(u64, chunk_length_s) * 1000);
}

test "argmax and window duration helpers" {
    try std.testing.expectEqual(@as(usize, 2), argmax(&.{ 0.1, 0.5, 0.9, 0.2 }));
    try std.testing.expectEqual(@as(usize, 0), argmax(&.{}));
    try std.testing.expectEqual(@as(u64, 2500), windowDurationMs(40_000, 16_000, 30));
    try std.testing.expectEqual(@as(u64, 30_000), windowDurationMs(16_000 * 45, 16_000, 30));
    try std.testing.expectEqual(@as(usize, 223), maxPromptPrefixTokens(448));
}

fn validateForcedDecoderIds(forced: []const whisper_prompt.ForcedDecoderId, max_len: usize) !void {
    var previous_position: usize = 0;
    for (forced) |entry| {
        if (entry.position == 0 or entry.position <= previous_position or entry.position >= max_len) {
            return error.InvalidWhisperDecoderPrompt;
        }
        previous_position = entry.position;
    }
}

test "Whisper decoder prompts retain dynamic language slots without gaps" {
    const forced = [_]whisper_prompt.ForcedDecoderId{
        .{ .position = 1, .token_id = null },
        .{ .position = 2, .token_id = 50359 },
        .{ .position = 3, .token_id = 50363 },
    };
    try validateForcedDecoderIds(&forced, 16);
    try std.testing.expectEqual(@as(usize, 4), forcedDecoderPromptEnd(&forced));
}

test "Whisper decoder prompts reject unsorted and out of bounds entries" {
    try std.testing.expectError(error.InvalidWhisperDecoderPrompt, validateForcedDecoderIds(&.{
        .{ .position = 2, .token_id = 10 },
        .{ .position = 1, .token_id = null },
    }, 8));
    try std.testing.expectError(error.InvalidWhisperDecoderPrompt, validateForcedDecoderIds(&.{
        .{ .position = 8, .token_id = 10 },
    }, 8));
}

test "exhausted transcription fails before touching model resources" {
    var pipeline = TranscriptionPipeline.init(std.testing.allocator, undefined, undefined, undefined, .{ .max_output_tokens = 1 });
    try pipeline.output_token_budget.consume();
    try std.testing.expectError(error.InferenceOutputTokensExceeded, pipeline.transcribePcmConditioned(&.{0.1}, 16000, &.{}));
}

fn checkTranscriptionPendingFault(fail_on_encode: usize, choice_token: i32, expected: ?PipelinedTermination, remaining: ?usize, sampled: ?TranscriptionPipeline.PipelinedSampling) !void {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    const fixture = @import("../ops/media_residency_test.zig");
    const Probe = struct {
        compute: native.NativeCompute,
        fail_on_encode: usize,
        choice_token: i32,
        encodes: usize = 0,
        modes: [4]u32 = @splat(0),
        seeds: [4]u32 = @splat(0),
        submits: usize = 0,
        waits: usize = 0,
        active: bool = false,
        submitted: bool = false,
        fn get(raw: *anyopaque) *@This() {
            const compute: *native.NativeCompute = @ptrCast(@alignCast(raw));
            return @fieldParentPtr("compute", compute);
        }
        fn kind(_: *anyopaque) ops.BackendKind {
            return .metal;
        }
        fn pipeline(_: *anyopaque, _: bool) bool {
            return true;
        }
        fn begin(raw: *anyopaque) !bool {
            get(raw).active = true;
            return true;
        }
        fn activeFrame(raw: *anyopaque) bool {
            return get(raw).active;
        }
        fn submittedFrame(raw: *anyopaque) bool {
            return get(raw).submitted;
        }
        fn submit(raw: *anyopaque) !void {
            const self = get(raw);
            self.active = false;
            self.submitted = true;
            self.submits += 1;
        }
        fn wait(raw: *anyopaque) !void {
            const self = get(raw);
            self.submitted = false;
            self.waits += 1;
        }
        fn finish(raw: *anyopaque) !void {
            get(raw).active = false;
        }
        fn cancel(raw: *anyopaque) !void {
            get(raw).active = false;
        }
        fn scope(_: *anyopaque) !bool {
            return true;
        }
        fn regime(_: *anyopaque, _: ops.DecoderRuntimeFrameRegime) !void {}
        fn grammar(_: *anyopaque, _: *const ops.WhisperGrammarState) bool {
            return true;
        }
        fn deviceEmbedding(raw: *anyopaque, weight: ops.CT, _: usize, width: usize) !?ops.CT {
            return try get(raw).compute.computeBackend().embeddingLookup(weight, &.{1}, 1, width);
        }
        fn encode(raw: *anyopaque, logits: ops.CT, params: *const ops.WhisperLogitsParams, _: []const i32) !bool {
            const self = get(raw);
            if (self.encodes < self.modes.len) {
                self.modes[self.encodes] = params.mode;
                self.seeds[self.encodes] = params.reserved;
            }
            // Numerical Native projection really completed before this callback;
            // frame callbacks only bound its asynchronous lifecycle for the test.
            const values = try self.compute.computeBackend().toFloat32(logits, std.testing.allocator);
            defer std.testing.allocator.free(values);
            try std.testing.expectEqual(@as(usize, 4), values.len);
            self.encodes += 1;
            if (self.encodes == self.fail_on_encode) return error.UnsupportedOperation;
            return true;
        }
        fn read(raw: *anyopaque, _: usize, stats: *ops.WhisperLogitsStatsRaw) bool {
            @memset(stats, 0);
            stats[whisper_timestamps.stats_choice_token] = @bitCast(@as(u32, @intCast(get(raw).choice_token)));
            return true;
        }
    };
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.deinitOwned();
    try fixture.putWeight(&weights, "model.decoder.embed_tokens.weight", &.{ 4, 4 }, null);
    try fixture.putWeight(&weights, "model.decoder.embed_positions.weight", &.{ 8, 4 }, null);
    try fixture.putWeight(&weights, "model.decoder.layer_norm.weight", &.{4}, 1);
    try fixture.putWeight(&weights, "model.decoder.layer_norm.bias", &.{4}, 0);
    var probe = Probe{ .compute = native.NativeCompute.init(a, &weights, null), .fail_on_encode = fail_on_encode, .choice_token = choice_token };
    defer probe.compute.deinit();
    const base = probe.compute.computeBackend();
    const config = whisper_arch.Config{ .d_model = 4, .decoder_layers = 0, .decoder_attention_heads = 1, .vocab_size = 4, .max_target_positions = 8 };
    const encoder = try base.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 1, 4 });
    defer base.free(encoder);
    var cache = try whisper_arch.DecodeCache.init(&base, a, config, encoder, 1);
    const warm = try whisper_arch.decoderStepCachedLogits(&base, a, config, &.{0}, &cache);
    a.free(warm);
    var table = base.vtable.*;
    table.backendKind = Probe.kind;
    table.regions.commands = .{ .setPipelinedFrames = Probe.pipeline, .beginFrame = Probe.begin, .hasActiveFrame = Probe.activeFrame, .hasSubmittedFrame = Probe.submittedFrame, .submitFrame = Probe.submit, .waitSubmittedFrame = Probe.wait, .submitAndWaitFrame = Probe.finish, .cancelFrame = Probe.cancel };
    table.regions.decoder.beginPlannedComputeScope = Probe.scope;
    table.regions.decoder.setActiveFrameRegime = Probe.regime;
    table.regions.token_selection.writeGrammar = Probe.grammar;
    table.regions.token_selection.encodeLogitsStats = Probe.encode;
    table.regions.token_selection.readLogitsStats = Probe.read;
    table.embeddingLookupDeviceToken = Probe.deviceEmbedding;
    var backend = base;
    backend.vtable = &table;
    var decoder = session_factory.WhisperNativeDecoder{ .allocator = a, .cb = .{ .backend = backend, .guard = .{}, .owns_backend = false }, .config = config, .cache = cache, .gate = null };
    defer decoder.deinit();
    var task = TranscriptionPipeline.init(a, undefined, undefined, undefined, .{ .vocab_size = 4, .max_length = 4, .eos_token_id = 3, .max_output_tokens = remaining });
    var tokens = [_]i64{ 0, 1, 0, 0 };
    var length: usize = 2;
    var generated = std.ArrayListUnmanaged(i32).empty;
    defer generated.deinit(a);
    var suppressed = std.ArrayListUnmanaged(i32).empty;
    defer suppressed.deinit(a);
    var logprob: f64 = 0;
    var timing = Timing{};
    if (expected) |reason| {
        const actual = try task.decodePipelined(&decoder, &tokens, &length, &generated, &suppressed, .{ .timestamp_begin = 4, .eot = 3, .no_timestamps = 4 }, false, &logprob, &timing, sampled);
        try std.testing.expectEqual(reason, actual);
        // A sampled loop asks every step for a draw at its temperature
        // under a seed of its own; a greedy loop asks for none.
        for (probe.modes[0..@min(probe.encodes, probe.modes.len)], probe.seeds[0..@min(probe.encodes, probe.seeds.len)], 0..) |mode, step_seed, step| {
            if (sampled) |sampling| {
                try std.testing.expectEqual(sampling.mode, mode & (ops.whisper_logits_mode_sample | 0xffff_0000));
                try std.testing.expect(mode & ops.whisper_logits_mode_choose != 0);
                try std.testing.expectEqual(whisper_timestamps.sampleSeed(sampling.attempt, 2 + step), step_seed);
            } else {
                try std.testing.expectEqual(@as(u32, 0), mode & ops.whisper_logits_mode_sample);
                try std.testing.expectEqual(@as(u32, 0), step_seed);
            }
        }
        try std.testing.expect(!probe.active and !probe.submitted);
        try std.testing.expectEqual(probe.submits, probe.waits);
        if (reason == .eos) {
            try std.testing.expectEqual(@as(usize, 0), generated.items.len);
            try std.testing.expectEqual(@as(usize, 2), length);
        } else if (reason == .output_budget) {
            // The budget bounds the step and its lookahead: the prefix that
            // fit is kept and reported as the synchronous loop reports it,
            // and no step is encoded past the budget.
            try std.testing.expectEqual(@as(usize, remaining.?), generated.items.len);
            try std.testing.expectEqual(2 + remaining.?, length);
            try std.testing.expectEqual(remaining.?, probe.encodes);
            try std.testing.expectEqual(@as(?usize, 0), task.output_token_budget.remaining);
        } else {
            try std.testing.expectEqual(@as(usize, 2), generated.items.len);
            try std.testing.expectEqual(@as(usize, 4), length);
        }
        return;
    }
    try std.testing.expectError(error.UnsupportedOperation, task.decodePipelined(&decoder, &tokens, &length, &generated, &suppressed, .{ .timestamp_begin = 4, .eot = 3, .no_timestamps = 4 }, false, &logprob, &timing, sampled));
    try std.testing.expectEqual(fail_on_encode, probe.encodes);
    try std.testing.expect(!probe.active and !probe.submitted);
    try std.testing.expectEqual(@as(usize, 0), generated.items.len);
    try std.testing.expectEqual(@as(usize, 2), length);
    // Every frame that was submitted is waited for before the error leaves;
    // a failure at the first encode has submitted none.
    try std.testing.expectEqual(fail_on_encode - 1, probe.submits);
    try std.testing.expectEqual(probe.submits, probe.waits);
}

test "transcription initial pipeline error cannot decline after actual decoder projection" {
    try checkTranscriptionPendingFault(1, 1, null, null, null);
}
test "transcription lookahead error cannot publish after actual decoder projection" {
    try checkTranscriptionPendingFault(2, 1, null, null, null);
}

test "transcription keeps the best non-repeating failed attempt when every attempt fails" {
    const a = std.testing.allocator;
    var task = TranscriptionPipeline.init(a, undefined, undefined, undefined, .{ .vocab_size = 4, .max_length = 4, .eos_token_id = 3 });
    const Make = struct {
        fn attempt(allocator: std.mem.Allocator, logprob: f32, compression: f32, tokens: usize) !TranscriptionPipeline.Attempt {
            var generated = std.ArrayListUnmanaged(i32).empty;
            try generated.appendNTimes(allocator, 1, tokens);
            return .{ .generated = generated, .detected_language = null, .no_speech_prob = 0, .avg_logprob = logprob, .compression_ratio = compression, .temperature = 0 };
        }
    };
    var chosen: ?TranscriptionPipeline.Attempt = null;
    defer if (chosen) |*attempt| attempt.deinit(a);
    var best: ?TranscriptionPipeline.Attempt = null;
    defer if (best) |*attempt| attempt.deinit(a);
    // Greedy: just under the log-probability threshold, does not repeat.
    task.replaceKeepingBest(&chosen, &best, try Make.attempt(a, -1.01, 2.0, 121));
    // A repeating attempt with a better log-probability is never kept.
    task.replaceKeepingBest(&chosen, &best, try Make.attempt(a, -0.2, 10.6, 224));
    // The last draw, worse.
    task.replaceKeepingBest(&chosen, &best, try Make.attempt(a, -4.8, 1.1, 18));
    try std.testing.expect(!task.passesGuards(&chosen.?));
    try std.testing.expectEqual(@as(usize, 121), best.?.generated.items.len);
    try std.testing.expect(best.?.avg_logprob > chosen.?.avg_logprob);
}

test "transcription selected fallback cannot inherit previous attempt EOS termination" {
    const a = std.testing.allocator;
    const Make = struct {
        fn attempt(allocator: std.mem.Allocator, termination: Termination) !TranscriptionPipeline.Attempt {
            var generated = std.ArrayListUnmanaged(i32).empty;
            try generated.append(allocator, 1);
            return .{ .generated = generated, .detected_language = null, .no_speech_prob = 0, .avg_logprob = 0, .compression_ratio = 0, .temperature = 0, .termination = termination };
        }
    };
    var chosen: ?TranscriptionPipeline.Attempt = null;
    defer if (chosen) |*attempt| attempt.deinit(a);
    TranscriptionPipeline.replaceChosenAttempt(a, &chosen, try Make.attempt(a, .eos));
    try std.testing.expect(chosen.?.termination == .eos);
    TranscriptionPipeline.replaceChosenAttempt(a, &chosen, try Make.attempt(a, .context_limit));
    try std.testing.expect(chosen.?.termination == .context_limit);
    TranscriptionPipeline.replaceChosenAttempt(a, &chosen, try Make.attempt(a, .unknown));
    try std.testing.expect(chosen.?.termination == .unknown);
    const other_path = TranscribeResult{ .text = "", .language = null, .allocator = a };
    try std.testing.expect(other_path.termination == .unknown and other_path.selected_attempt_termination == .unknown);
}

test "transcription actual pipelined EOT and context limit have distinct termination evidence" {
    try checkTranscriptionPendingFault(std.math.maxInt(usize), 3, .eos, null, null);
    try checkTranscriptionPendingFault(std.math.maxInt(usize), 1, .context_limit, null, null);
}

test "transcription sampled attempt stays pipelined with a seed for every step" {
    const sampling = TranscriptionPipeline.PipelinedSampling{ .mode = ops.whisperLogitsSampleMode(0.4).?, .attempt = 2 };
    try checkTranscriptionPendingFault(std.math.maxInt(usize), 1, .context_limit, null, sampling);
    try checkTranscriptionPendingFault(std.math.maxInt(usize), 3, .eos, null, sampling);
}

test "transcription actual last output budget slot can be EOS while a partial prefix reports exhaustion" {
    try checkTranscriptionPendingFault(std.math.maxInt(usize), 3, .eos, 1, null);
    try checkTranscriptionPendingFault(std.math.maxInt(usize), 1, .output_budget, 1, null);
}

const utf8_test_tokenizer =
    \\{"model":{"type":"BPE","vocab":{"ok":0,"Ã":1,"©":2,"ä":3,"¸":4,"ĸ":5,"ð":6,"Ł":7,"ĺ":8,"Ģ":9},"merges":[]},"pre_tokenizer":{"type":"ByteLevel","add_prefix_space":false},"decoder":{"type":"ByteLevel"}}
;

fn checkUtf8Window(allocator: std.mem.Allocator, tokenizer: tokenizer_mod.Tokenizer, ids: []const i32, expected: []const u8, timestamps: bool, completed: bool) !void {
    var pipeline = TranscriptionPipeline.init(allocator, undefined, undefined, tokenizer, .{
        .timestamps = timestamps,
        .decode = .{ .timestamp_begin_id = 100 },
    });
    var generated = std.ArrayListUnmanaged(i32).empty;
    defer generated.deinit(allocator);
    if (timestamps) try generated.append(allocator, 100);
    try generated.appendSlice(allocator, ids);
    pipeline.output_token_budget = .{ .remaining = 0, .consumed = generated.items.len };
    const attempt = TranscriptionPipeline.Attempt{
        .completed = completed,
        .generated = generated,
        .detected_language = "ja",
        .no_speech_prob = 0,
        .avg_logprob = 0,
        .compression_ratio = 1,
        .temperature = 0,
    };
    var result = try pipeline.finishWindow(&attempt, 1000, .{}, generated.items.len);
    defer result.deinit();
    try std.testing.expectEqualStrings(expected, result.text);
    try std.testing.expectEqualSlices(i32, ids, result.tokens);
    try std.testing.expectEqual(generated.items.len, result.output_tokens);
    try std.testing.expectEqual(!completed, result.truncated);
    if (timestamps and expected.len > 0) {
        try std.testing.expectEqual(@as(usize, 1), result.segments.len);
        try std.testing.expectEqualStrings(expected, result.segments[0].text);
        try std.testing.expectEqual(whisper_timestamps.Granularity.window, result.segments[0].granularity);
        try std.testing.expectEqual(@as(u64, 0), result.segments[0].start_ms);
        try std.testing.expectEqual(@as(u64, 1000), result.segments[0].end_ms);
    } else try std.testing.expectEqual(@as(usize, 0), result.segments.len);

    // The wire type must remain a JSON string, even at a byte-token cutoff.
    // Keep wire assertions outside the result-ownership allocation sweep:
    // JSON's arena growth can depend on the backing allocator's remaps.
    const wire_allocator = std.testing.allocator;
    const json = try std.json.Stringify.valueAlloc(wire_allocator, .{ .text = result.text, .segments = result.segments }, .{});
    defer wire_allocator.free(json);
    const parsed = try std.json.parseFromSlice(std.json.Value, wire_allocator, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(expected, parsed.value.object.get("text").?.string);
    if (result.segments.len > 0) {
        const segment = parsed.value.object.get("segments").?.array.items[0].object;
        try std.testing.expectEqualStrings(expected, segment.get("text").?.string);
        try std.testing.expectEqualStrings("window", segment.get("granularity").?.string);
    }
}

fn checkTimestampEvidence(allocator: std.mem.Allocator, tokenizer: tokenizer_mod.Tokenizer) !void {
    var pipeline = TranscriptionPipeline.init(allocator, undefined, undefined, tokenizer, .{ .timestamps = true, .decode = .{ .timestamp_begin_id = 100 } });
    var generated = std.ArrayListUnmanaged(i32).empty;
    defer generated.deinit(allocator);
    // One bracketed phrase followed by an unfinished, nonzero-start tail.
    try generated.appendSlice(allocator, &.{ 100, 0, 150, 175, 1, 2 });
    pipeline.output_token_budget = .{ .remaining = 0, .consumed = generated.items.len };
    const attempt = TranscriptionPipeline.Attempt{ .generated = generated, .detected_language = null, .no_speech_prob = 0, .avg_logprob = 0, .compression_ratio = 1, .temperature = 0 };
    var result = try pipeline.finishWindow(&attempt, 30000, .{}, generated.items.len);
    defer result.deinit();
    try std.testing.expect(result.truncated);
    try std.testing.expectEqualStrings("oké", result.text);
    try std.testing.expectEqualSlices(i32, &.{ 0, 1, 2 }, result.tokens);
    try std.testing.expectEqual(@as(usize, 6), result.output_tokens);
    try std.testing.expectEqual(@as(usize, 2), result.segments.len);
    try std.testing.expectEqualStrings("ok", result.segments[0].text);
    try std.testing.expectEqual(whisper_timestamps.Granularity.phrase, result.segments[0].granularity);
    try std.testing.expectEqual(@as(u64, 0), result.segments[0].start_ms);
    try std.testing.expectEqual(@as(u64, 1000), result.segments[0].end_ms);
    try std.testing.expectEqualStrings("é", result.segments[1].text);
    try std.testing.expectEqual(whisper_timestamps.Granularity.window, result.segments[1].granularity);
    try std.testing.expectEqual(@as(u64, 0), result.segments[1].start_ms);
    try std.testing.expectEqual(@as(u64, 30000), result.segments[1].end_ms);
}

test "Whisper preserves mixed phrase and window evidence through every allocation failure" {
    var hf = try tokenizer_mod.hf.HfTokenizer.loadFromBytes(std.testing.allocator, utf8_test_tokenizer);
    defer hf.deinitSelf();
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, checkTimestampEvidence, .{hf.tokenizer()});
}

test "a Whisper window without timestamps falls back to a prompt with them and returns their text without them" {
    const a = std.testing.allocator;
    var hf = try tokenizer_mod.hf.HfTokenizer.loadFromBytes(a, utf8_test_tokenizer);
    defer hf.deinitSelf();
    const forced = [_]whisper_prompt.ForcedDecoderId{ .{ .position = 1, .token_id = 7 }, .{ .position = 2, .token_id = 8 }, .{ .position = 3, .token_id = 9 } };
    var pipeline = TranscriptionPipeline.init(a, undefined, undefined, hf.tokenizer(), .{ .vocab_size = 200, .no_timestamps_id = 9, .forced_decoder_ids = &forced, .decode = .{ .timestamp_begin_id = 100 } });
    var buffer: [TranscriptionPipeline.max_forced_decoder_ids]whisper_prompt.ForcedDecoderId = undefined;
    // The fallback prompt is the pipeline's without its trailing <|notimestamps|>.
    const fallback = pipeline.timestampedFallbackPrompt(&buffer).?;
    try std.testing.expectEqualSlices(whisper_prompt.ForcedDecoderId, forced[0..2], fallback);
    // None when the window already decodes timestamps, never retries, or
    // the prompt does not end with <|notimestamps|>.
    pipeline.config.timestamps = true;
    try std.testing.expect(pipeline.timestampedFallbackPrompt(&buffer) == null);
    pipeline.config.timestamps = false;
    pipeline.config.temperature_fallback = false;
    try std.testing.expect(pipeline.timestampedFallbackPrompt(&buffer) == null);
    pipeline.config.temperature_fallback = true;
    pipeline.config.forced_decoder_ids = forced[0..2];
    try std.testing.expect(pipeline.timestampedFallbackPrompt(&buffer) == null);
    pipeline.config.forced_decoder_ids = &forced;
    pipeline.config.vocab_size = 100;
    try std.testing.expect(pipeline.timestampedFallbackPrompt(&buffer) == null);
    pipeline.config.vocab_size = 200;

    // A timestamped attempt in a pipeline that returns no timestamps: the
    // text drops the timestamp tokens and the phrase cut is still reported.
    var generated = std.ArrayListUnmanaged(i32).empty;
    defer generated.deinit(a);
    try generated.appendSlice(a, &.{ 100, 0, 150, 175, 1, 2 });
    pipeline.output_token_budget = .{ .remaining = 0, .consumed = generated.items.len };
    const attempt = TranscriptionPipeline.Attempt{ .completed = true, .generated = generated, .detected_language = null, .no_speech_prob = 0, .avg_logprob = 0, .compression_ratio = 1, .temperature = 0, .timestamped = true };
    var result = try pipeline.finishWindow(&attempt, 30000, .{}, generated.items.len);
    defer result.deinit();
    try std.testing.expectEqualStrings("oké", result.text);
    try std.testing.expectEqualSlices(i32, &.{ 0, 1, 2 }, result.tokens);
    try std.testing.expectEqual(@as(u64, 1000), result.resume_point.?.ms);
}

test "Whisper output cutoffs preserve UTF-8 strings for text and timed segments" {
    const a = std.testing.allocator;
    var hf = try tokenizer_mod.hf.HfTokenizer.loadFromBytes(a, utf8_test_tokenizer);
    defer hf.deinitSelf();
    const tokenizer = hf.tokenizer();
    const ids = [_]i32{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
    const prefixes = [_][]const u8{ "", "ok", "ok", "oké", "oké", "oké", "oké世", "oké世", "oké世", "oké世", "oké世😀" };
    for ([_]bool{ false, true }) |timestamps| {
        for (prefixes, 0..) |expected, end| {
            try checkUtf8Window(a, tokenizer, ids[0..end], expected, timestamps, false);
        }
        try checkUtf8Window(a, tokenizer, &ids, "oké世😀", timestamps, true);
        try checkUtf8Window(a, tokenizer, &.{1}, "", timestamps, false);
        // Resynchronize after invalid interior pieces without dropping the
        // following ASCII text or changing completion evidence.
        try checkUtf8Window(a, tokenizer, &.{ 1, 0, 2, 3, 0 }, "okok", timestamps, true);
    }
    // Incremental decoding must still preserve byte pieces across calls.
    const raw = try tokenizer.decode(a, &.{1});
    defer a.free(raw);
    try std.testing.expectEqualSlices(u8, &.{0xc3}, raw);
}

test "Whisper UTF-8 result materialization releases every failed allocation" {
    var hf = try tokenizer_mod.hf.HfTokenizer.loadFromBytes(std.testing.allocator, utf8_test_tokenizer);
    defer hf.deinitSelf();
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, checkUtf8Window, .{ hf.tokenizer(), @as([]const i32, &.{ 0, 1, 2, 3 }), @as([]const u8, "oké"), true, false });
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, checkUtf8Window, .{ hf.tokenizer(), @as([]const i32, &.{1}), @as([]const u8, ""), true, false });
}

test "transcription decode observation distinguishes missing silence truncation retries and greedy EOS" {
    var absent: WindowDecodeObservation = .{};
    try std.testing.expect(!absent.provenGreedySpeech());
    absent.available = true;
    try std.testing.expect(!absent.provenGreedySpeech());
    var value: WindowDecodeObservation = .{ .available = true };
    value.beginAttempt();
    try std.testing.expect(!value.provenGreedySpeech());
    value.completeAttempt();
    var result = TranscribeResult{ .allocator = std.testing.allocator, .text = "spoken", .language = null, .temperature = 0, .selected_attempt_termination = .eos };
    value.accept(&result);
    try std.testing.expect(value.provenGreedySpeech());
    for ([_]Termination{ .unknown, .context_limit, .output_budget, .silence }) |termination| {
        result.selected_attempt_termination = termination;
        value.accept(&result);
        try std.testing.expect(!value.provenGreedySpeech());
    }
    result.selected_attempt_termination = .eos;
    result.silent = true;
    value.accept(&result);
    try std.testing.expect(!value.provenGreedySpeech());
    result.silent = false;
    result.truncated = true;
    value.accept(&result);
    try std.testing.expect(!value.provenGreedySpeech());
    result.truncated = false;
    value.accept(&result);
    value.beginAttempt();
    value.completeAttempt();
    result.temperature = 0.2;
    value.accept(&result);
    try std.testing.expectEqual(@as(usize, 2), value.attempts_started);
    try std.testing.expectEqual(@as(usize, 1), value.fallback_attempts);
    try std.testing.expectEqual(@as(?f32, 0.2), value.accepted_temperature);
    try std.testing.expect(!value.provenGreedySpeech());
    value.attempts_started = std.math.maxInt(usize);
    value.beginAttempt();
    try std.testing.expect(value.overflowed);
    try std.testing.expect(!value.provenGreedySpeech());
}

test "transcription observed adapter retains cancellation and zero-budget before any Session access" {
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var pipeline = TranscriptionPipeline.init(std.testing.allocator, undefined, undefined, undefined, .{});
    pipeline.execution_control = .{ .check_fn = Cancel.check };
    var observed: WindowDecodeObservation = .{};
    try std.testing.expectError(error.Cancelled, pipeline.transcribePcmConditionedObserved(&.{1}, 16000, &.{}, &observed));
    try std.testing.expect(observed.available);
    try std.testing.expectEqual(@as(?anyerror, error.Cancelled), observed.failure);
    try std.testing.expectEqual(@as(usize, 0), observed.attempts_started);
    try std.testing.expect(observed.accepted_temperature == null and !observed.provenGreedySpeech());
    pipeline.execution_control = null;
    pipeline.output_token_budget.remaining = 0;
    try std.testing.expectError(error.InferenceOutputTokensExceeded, pipeline.transcribePcmConditionedObserved(&.{1}, 16000, &.{}, &observed));
    try std.testing.expectEqual(@as(?anyerror, error.InferenceOutputTokensExceeded), observed.failure);
    try std.testing.expectEqual(@as(usize, 0), observed.attempts_completed);
    try std.testing.expect(!observed.provenGreedySpeech());
}
