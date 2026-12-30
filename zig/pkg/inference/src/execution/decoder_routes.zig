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

//! Decoder route and output-placement policy. Tasks supply semantic request
//! facts; this owner selects physical schedules without task configuration,
//! tokenizers, streaming callbacks or pipeline ownership.
const std = @import("std");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const runtime = @import("../runtime/root.zig");
const gpt_mod = @import("../models/gpt.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const gemma4_runtime = @import("../architectures/gemma4_runtime.zig");

pub const Request = struct {
    storage: @import("decoder_storage.zig").Request,
    has_token_observer: bool,
    exact_hybrid: bool,
};
/// Donor-layer count for a KV-only (no final-row output) prefill chunk,
/// covering both E4B's and E2B's dense donor-layer shapes.
pub fn metalKvOnlyDonorLayers(config: gpt_mod.Config) ?usize {
    return config.metalE2bSharedKvPrefillDonorLayers() orelse config.sharedKvPrefillDonorLayers();
}

/// Metal's default prompt chunk for E4B's and E2B's dense donor-layer shapes.
pub fn metalPreparedEmbeddingChunkRows(config: gpt_mod.Config, admitted_rows: usize) ?usize {
    if (metalKvOnlyDonorLayers(config) == null) return null;
    return @min(@as(usize, 512), if (admitted_rows == 0) 512 else admitted_rows);
}

/// Qualifies f16-KV requests with A4B's qualified MoE decoder to use the
/// prepared/whole-model Metal runtime. Gemma 4 E2B and E4B media prompts take
/// the pipeline's planned prefill and decode instead.
pub fn supportsPreparedMediaRuntime(config: gpt_mod.Config, dtype: runtime.kv.pool.KvDType) bool {
    return dtype == .f16 and config.ple_hidden_size == 0 and gemma4_runtime.hasQualifiedA4bDecoder(config);
}

/// Profitability/promotion is separate from the provider's legal input forms.
pub fn prefersPreparedMediaRuntime(config: gpt_mod.Config, dtype: runtime.kv.pool.KvDType) bool {
    return supportsPreparedMediaRuntime(config, dtype) and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_METAL_PREPARED_MEDIA_RUNTIME", true);
}

/// Whether a Metal pool keeps its KV on the device only: a route that owns
/// the device KV (planned steps of the dense shared-KV layouts, or the
/// prepared runtime) never reads a host mirror.
pub fn metalDeviceOnlyKv(config: gpt_mod.Config, dtype: runtime.kv.pool.KvDType) bool {
    return dtype == .f16 and (metalKvOnlyDonorLayers(config) != null or supportsPreparedMediaRuntime(config, dtype));
}

/// Whether a request is asked to decode through planned steps
/// (`ANTFLY_GPT_PLAIN_KV=1` for a model `gpt.plainKvServes`). Such a
/// request reads its KV only through device views of the paged storage: on
/// Metal a host mirror would make each attention gather the history instead
/// of reading the device pages (A4B at 3,017 tokens: 0.3 against 93 tok/s),
/// so its pool keeps the device copy only, as the prepared runtime's does.
pub fn plannedDecodeRequested(config: gpt_mod.Config) bool {
    return gpt_arch.plainKvServes(&config) and std.mem.eql(u8, platform.env.getenv("ANTFLY_GPT_PLAIN_KV") orelse "", "1");
}

pub fn retainsPreparedPromptInputs(backend: runtime.kv.pool.BackendKind, config: gpt_mod.Config) bool {
    return (backend == .cuda or backend == .metal) and config.sharedKvPrefillDonorLayers() != null;
}

pub const PrefillOutputIntent = @import("../graph/backend_contracts.zig").PrefillOutputIntent;

pub fn ordinaryMetalGemmaDraftNeedsContiguousState(
    backend: ops.BackendKind,
    config: gpt_mod.Config,
    has_paged_kv_state: bool,
) bool {
    return backend == .metal and
        config.family == .gemma and
        !config.gemma4_mtp_assistant and
        !has_paged_kv_state;
}

pub fn supportsSpeculativeTargetVerification(
    backend: ops.BackendKind,
    target_config: gpt_mod.Config,
) bool {
    // Qualified A4B Metal decode is qLen=1-only. Keep speculative decoding out
    // of the request before either target or draft state is mutated; the
    // reserve-time check remains as a fail-closed backstop.
    return backend != .metal or
        !gemma4_runtime.isQualifiedA4bArchitecture(target_config);
}

/// Multi-query verification changed later greedy choices on Gemma 4.
/// Never route an unrecognized Gemma 4 layout through that verifier.
pub const PromptLookupVerification = enum { unavailable, multi_query, decode_rows };

pub fn promptLookupVerification(backend: ops.BackendKind, config: gpt_mod.Config) PromptLookupVerification {
    if (!supportsSpeculativeTargetVerification(backend, config)) return .unavailable;
    const e2b = config.family == .gemma and config.hidden_size == 1536 and
        config.num_hidden_layers == 35 and config.num_kv_shared_layers == 20;
    const gemma4_12b = config.family == .gemma and config.hidden_size == 3840 and config.num_hidden_layers == 48;
    const e4b = gemma4E4bLayout(config);
    if (!config.usesGemma4Channels() and !e2b and !e4b and !gemma4_12b) return .multi_query;
    if (backend != .cuda and backend != .native) return .unavailable;
    if (config.usesMoe() or config.gemma4_mtp_assistant or config.num_attention_heads == 0 or config.vocab_size != 262144 or
        config.headDim() != 256 or config.global_head_dim != 512) return .unavailable;
    if (config.isGemma4E2bDenseLayout() or e4b) return .decode_rows;
    if (backend == .cuda and gemma4_12b and config.num_attention_heads == 16 and config.effectiveKVHeads() == 8 and
        config.num_kv_shared_layers == 0) return .decode_rows;
    return .unavailable;
}

pub fn supportsPromptLookupTarget(backend: ops.BackendKind, config: gpt_mod.Config) bool {
    return promptLookupVerification(backend, config) != .unavailable;
}

/// Upper bound for eligible shared-pipeline targets. The resident
/// decoders and model drafts have their own verification limits.
pub fn promptLookupLimit(backend: ops.BackendKind) usize {
    return switch (backend) {
        .cuda => @min(8, runtime.tier.memory.generation_max_speculative_k),
        .native => runtime.tier.memory.generation_max_speculative_k,
        else => 0,
    };
}

test "prompt lookup uses decode rows on E2B independently of model speculation" {
    const config: gpt_mod.Config = .{
        .family = .gemma,
        .gemma4_channel_protocol = true,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .vocab_size = 262144,
        .ple_hidden_size = 256,
        .num_kv_shared_layers = 20,
        .intermediate_size = 6144,
        .shared_layer_intermediate_size = 12288,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
    };
    try std.testing.expectEqual(.decode_rows, promptLookupVerification(.cuda, config));
    try std.testing.expectEqual(.decode_rows, promptLookupVerification(.native, config));
    try std.testing.expect(!supportsPromptLookupTarget(.metal, config));
    try std.testing.expect(supportsSpeculativeTargetVerification(.native, config));
    try std.testing.expect(supportsSpeculativeTargetVerification(.cuda, config));
}

test "prompt lookup excludes unqualified Gemma 4 layouts independently of model speculation" {
    const gemma4: gpt_mod.Config = .{ .family = .gemma, .gemma4_channel_protocol = true };
    try std.testing.expect(!supportsPromptLookupTarget(.cuda, gemma4));
    try std.testing.expect(!supportsPromptLookupTarget(.native, gemma4));
    try std.testing.expect(supportsSpeculativeTargetVerification(.cuda, gemma4));
    try std.testing.expect(supportsPromptLookupTarget(.native, .{ .family = .gemma }));
}

test "prompt lookup admits dense Gemma 4 12B CUDA decode rows only" {
    var model: gpt_mod.Config = .{
        .family = .gemma,
        .gemma4_channel_protocol = true,
        .hidden_size = 3840,
        .num_hidden_layers = 48,
        .vocab_size = 262144,
        .num_attention_heads = 16,
        .num_key_value_heads = 8,
        .attention_head_dim = 256,
        .global_head_dim = 512,
    };
    try std.testing.expectEqual(.decode_rows, promptLookupVerification(.cuda, model));
    try std.testing.expectEqual(.unavailable, promptLookupVerification(.native, model));
    try std.testing.expectEqual(.unavailable, promptLookupVerification(.metal, model));
    model.num_local_experts = 128;
    model.num_experts_per_tok = 8;
    try std.testing.expectEqual(.unavailable, promptLookupVerification(.cuda, model));
}

test "prompt lookup verification width follows backend qualification" {
    try std.testing.expectEqual(@as(usize, 8), promptLookupLimit(.cuda));
    try std.testing.expectEqual(@as(usize, 0), promptLookupLimit(.metal));
    try std.testing.expectEqual(@as(usize, runtime.tier.memory.generation_max_speculative_k), promptLookupLimit(.native));
}

pub fn supportsCudaVerifiedGreedyPair(config: *const gpt_mod.Config) bool {
    return config.hasQwen35VisionArchitectureContract() and config.recurrent_device_only_state and
        config.hidden_size == 1024 and config.vocab_size == 248320 and config.num_attention_heads == 8 and
        config.effectiveKVHeads() == 2 and config.headDim() == 256 and config.sliding_window == 0 and
        @import("../ops/cuda/gated_delta.zig").packetGeometrySupported(config.qwen35_linear_num_key_heads, config.qwen35_linear_num_value_heads, config.qwen35_linear_key_head_dim, config.qwen35_linear_value_head_dim, config.qwen35_linear_conv_kernel_dim);
}

test "verified pair route checks the released decoder geometry and resident state" {
    var small = try gpt_mod.parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config.json"));
    small.recurrent_device_only_state = true;
    try std.testing.expect(supportsCudaVerifiedGreedyPair(&small));
    const storage = @import("decoder_storage.zig");
    var pool = storage.requestMetadataPool(storage.poolPlan(.cuda, .f16, &small, .{}));
    try std.testing.expectEqual(@as(?u32, small.max_position_embeddings), pool.sliding_window_size);
    try std.testing.expect(pool.retainsFullPrefix(4031));
    try std.testing.expect(pool.retainsFullPrefix(small.max_position_embeddings));
    try std.testing.expect(!pool.retainsFullPrefix(@as(usize, small.max_position_embeddings) + 1));
    pool.sliding_window_size = null;
    try std.testing.expect(pool.retainsFullPrefix(std.math.maxInt(usize)));
    small.recurrent_device_only_state = false;
    try std.testing.expect(!supportsCudaVerifiedGreedyPair(&small));
    var large = try gpt_mod.parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config-4b.json"));
    large.recurrent_device_only_state = true;
    try std.testing.expect(!supportsCudaVerifiedGreedyPair(&large));
}

pub fn shouldUseCudaPendingTokenReadback(
    backend_kind: ops.BackendKind,
    enabled: bool,
    pure_greedy: bool,
    use_speculative: bool,
    has_grammar: bool,
    graph_runtime_present: bool,
    execution_lock_present: bool,
    max_tokens: usize,
) bool {
    return enabled and
        backend_kind == .cuda and
        pure_greedy and
        !use_speculative and
        !has_grammar and
        !graph_runtime_present and
        !execution_lock_present and
        max_tokens >= 2;
}

pub fn requiresCudaDecodeGraphBeforeEagerFallback(
    backend_kind: ops.BackendKind,
    graph_replay_required: bool,
    pure_greedy: bool,
    query_seq_len: usize,
    has_external_graph_runtime: bool,
    has_grammar: bool,
) bool {
    return graph_replay_required and
        backend_kind == .cuda and
        pure_greedy and
        query_seq_len == 1 and
        !has_external_graph_runtime and
        !has_grammar;
}

pub fn prefillOutputIntent(is_final_chunk: bool, use_greedy_token: bool, capture_last_hidden: bool) PrefillOutputIntent {
    if (!is_final_chunk) return .kv_only;
    if (use_greedy_token) return if (capture_last_hidden) .greedy_token_and_hidden else .greedy_token;
    return if (capture_last_hidden) .last_logits_and_hidden else .last_logits;
}

pub fn shouldUsePrefillFirstTokenPath(backend_kind: ops.BackendKind, pure_greedy: bool, use_speculative: bool, enabled: bool) bool {
    return enabled and backend_kind == .cuda and pure_greedy and !use_speculative;
}

pub fn directPrefillExecutionMutex(
    prepared_multimodal: bool,
    use_cuda_prefill_greedy_token: bool,
    use_metal_prefill_greedy_token: bool,
    execution_lock: ?*std.atomic.Mutex,
) ?*std.atomic.Mutex {
    return if (prepared_multimodal or use_cuda_prefill_greedy_token or use_metal_prefill_greedy_token) execution_lock else null;
}

pub fn prefillFinalChunkNeedsDirectExecution(
    total_chunk_end: usize,
    seq_len: usize,
    output_intent: PrefillOutputIntent,
    prefer_cuda_direct_last_logits: bool,
    use_metal_target_last_logits: bool,
) bool {
    return total_chunk_end == seq_len and
        switch (output_intent) {
            .kv_only => false,
            .greedy_token, .greedy_token_and_hidden, .last_logits_and_hidden => true,
            .last_logits => prefer_cuda_direct_last_logits or use_metal_target_last_logits,
        };
}

pub fn shouldUseMetalGemmaTargetLastLogits(
    kind: ops.BackendKind,
    config: *const gpt_mod.Config,
    capture_last_hidden: bool,
) bool {
    return !capture_last_hidden and
        kind == .metal and
        config.family == .gemma and
        config.hasPle() and
        !config.gemma4_mtp_assistant;
}

pub fn batchKvMutationMutex(
    execution_lock: ?*std.atomic.Mutex,
    kv_lock: ?*std.atomic.Mutex,
) ?*std.atomic.Mutex {
    return if (kv_lock != null) execution_lock else null;
}

pub fn coalescedPrefillChunkSizeForFirstToken(
    backend_kind: ops.BackendKind,
    pure_greedy: bool,
    use_speculative: bool,
    enabled: bool,
    seq_len: usize,
    current_chunk_size: usize,
    coalesce_token_limit: usize,
) usize {
    if (!shouldUsePrefillFirstTokenPath(backend_kind, pure_greedy, use_speculative, enabled)) return current_chunk_size;
    if (coalesce_token_limit == 0 or seq_len > coalesce_token_limit) return current_chunk_size;
    return @max(current_chunk_size, seq_len);
}

pub fn schedulerChunkForPrefillIteration(scheduler_chunk: usize, current_chunk_size: usize, first_token_coalesced: bool) usize {
    if (first_token_coalesced) return current_chunk_size;
    if (scheduler_chunk > 0) return scheduler_chunk;
    return current_chunk_size;
}

pub fn wholeModelPrefillChunkSize(configured_chunk: usize, scheduler_chunk: usize, prompt_tokens: usize) usize {
    const requested = if (configured_chunk > 0)
        configured_chunk
    else
        runtime.tier.memory.generation_default_prefill_chunk_tokens;
    return @max(@min(@min(requested, if (scheduler_chunk > 0) scheduler_chunk else requested), prompt_tokens), 1);
}

pub fn wholeModelExecutionPrefillChunkSize(
    backend_kind: ?ops.BackendKind,
    configured_chunk: usize,
    scheduler_chunk: usize,
    prompt_tokens: usize,
    bounded_swa_prefill: bool,
) usize {
    // Only the Metal whole-model runtime supports incremental prefill today.
    // PJRT resets its runtime on every prefill call, so splitting a
    // prompt would discard the KV state produced by the preceding chunk.
    if (backend_kind != .metal) return @max(prompt_tokens, 1);
    if (!bounded_swa_prefill and configured_chunk == 0) return @max(prompt_tokens, 1);
    return wholeModelPrefillChunkSize(configured_chunk, scheduler_chunk, prompt_tokens);
}

fn gemma4E4bLayout(config: gpt_mod.Config) bool {
    return config.family == .gemma and config.hidden_size == 2560 and config.num_hidden_layers == 42 and
        config.num_kv_shared_layers == 18 and config.num_attention_heads == 8 and
        config.num_key_value_heads == 2 and config.attention_head_dim == 256 and config.global_head_dim == 512 and
        !config.gemma4_mtp_assistant and !config.usesMoe();
}

pub fn cudaE4bPrefillKvCapacity(config: gpt_mod.Config, prompt_tokens: usize, output_tokens: i32, context_limit: usize) ?usize {
    if (!gemma4E4bLayout(config) or prompt_tokens <= 2048 or output_tokens <= 0) return null;
    const tokens = std.math.add(usize, prompt_tokens, @intCast(output_tokens)) catch return null;
    if (tokens > @min(context_limit, config.max_position_embeddings)) return null;
    const reserved_tokens = prompt_tokens + @min(@as(usize, @intCast(output_tokens)), 256);
    return std.mem.alignForward(usize, reserved_tokens, 16);
}

test "native prefill KV reservation and prompt lookup honor qualified E4B limits" {
    var config = gpt_mod.Config{
        .family = .gemma,
        .vocab_size = 262144,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_kv_shared_layers = 18,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .max_position_embeddings = 131072,
        .image_token_index = 255,
        .vision_patch_size = 14,
    };
    try std.testing.expectEqual(.decode_rows, promptLookupVerification(.cuda, config));
    try std.testing.expectEqual(.decode_rows, promptLookupVerification(.native, config));
    try std.testing.expect(supportsSpeculativeTargetVerification(.native, config));
    try std.testing.expect(supportsSpeculativeTargetVerification(.cuda, config));
    try std.testing.expect(config.isMultimodal());
    try std.testing.expectEqual(@as(?usize, 131072), cudaE4bPrefillKvCapacity(config, 131040, 32, 131072));
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 131041, 32, 131072) == null);
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 65536, 32, 32768) == null);
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 65536, -1, 131072) == null);
    config.max_position_embeddings = 32768;
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 65536, 32, 131072) == null);
    config.num_key_value_heads = 1;
    try std.testing.expect(cudaE4bPrefillKvCapacity(config, 4096, 32, 131072) == null);
}

pub fn compiledSampleRequestEligible(
    request: Request,
    has_grammar: bool,
    has_suppress_token_ids: bool,
) bool {
    return !request.storage.pure_greedy and
        !has_grammar and
        !request.storage.grammar and
        !has_suppress_token_ids;
}

pub fn shouldUseCudaPrefillGreedyToken(
    backend_kind: ops.BackendKind,
    request: Request,
    allow_resident_greedy_token: bool,
    has_suppress_token_ids: bool,
    enabled: bool,
) bool {
    _ = has_suppress_token_ids;
    return enabled and
        allow_resident_greedy_token and
        backend_kind == .cuda and
        !request.has_token_observer and
        request.storage.pure_greedy and
        !request.storage.grammar;
}

pub fn shouldUsePreparedPrefillGreedyToken(backend: ops.BackendKind, model: gpt_mod.Config, request: Request, allow: bool, needs_host_logits: bool, enabled: bool) bool {
    if (needs_host_logits or request.has_token_observer or !request.exact_hybrid or request.storage.compaction or
        !gpt_arch.canUseFastGreedyArgmaxForConfig(model)) return false;
    return switch (backend) {
        .cuda => shouldUseCudaPrefillGreedyToken(backend, request, allow, model.suppressTokenIds().len != 0, enabled),
        .metal => enabled and allow and request.storage.pure_greedy and !request.storage.grammar,
        else => false,
    };
}

pub fn shouldUsePreparedQwenPrefillGreedyToken(backend: ops.BackendKind, model: gpt_mod.Config, request: Request, allow: bool, needs_host_logits: bool, enabled: bool) bool {
    return model.hasQwen35VisionArchitectureContract() and
        shouldUsePreparedPrefillGreedyToken(backend, model, request, allow, needs_host_logits, enabled);
}

pub const default_positioned_prefill_items: usize = 8;
pub const max_positioned_prefill_items: usize = 16;
// The qualified serial prefill pack pool covers at most 4096 rows.
// Keep larger page counts within that complete transient lifetime bound.
pub const max_positioned_prefill_rows: usize = 4096;

pub fn positionedPrefillItemLimit(backend: ops.BackendKind, wide: bool) usize {
    return if (backend == .cuda and wide) max_positioned_prefill_items else default_positioned_prefill_items;
}

pub fn positionedPrefillBatchLimit(configured: usize, seq: usize) !usize {
    return positionedPrefillGeometryLimit(configured, seq, false);
}

pub fn positionedPrefillBatchLimitForBackend(kind: ops.BackendKind, configured: usize, seq: usize) !usize {
    return positionedPrefillGeometryLimit(configured, seq, kind == .cuda and platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES"));
}

pub fn positionedPrefillGeometryLimit(configured: usize, seq: usize, wide: bool) !usize {
    const capacity = if (wide) max_positioned_prefill_items else default_positioned_prefill_items;
    const rows = if (wide) 8192 else max_positioned_prefill_rows;
    if (configured == 0 or configured > capacity or seq == 0) return error.InvalidBatchDecodeState;
    return @min(configured, @max(@as(usize, 1), rows / seq));
}

pub fn positionedPrefillHostScratch(items: usize, seq: usize, vocab: usize) !usize {
    if (items > default_positioned_prefill_items) return error.InvalidBatchDecodeState;
    return positionedPrefillHostScratchCapacity(items, seq, vocab);
}

pub fn positionedPrefillHostScratchForBackend(kind: ops.BackendKind, items: usize, seq: usize, vocab: usize) !usize {
    if (kind == .cuda and platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES"))
        return positionedPrefillHostScratchCapacity(items, seq, vocab);
    return positionedPrefillHostScratch(items, seq, vocab);
}

pub fn positionedPrefillHostScratchCapacity(items: usize, seq: usize, vocab: usize) !usize {
    if (items == 0 or items > max_positioned_prefill_items or seq == 0 or vocab == 0) return error.InvalidBatchDecodeState;
    const logits = std.math.mul(usize, items, vocab) catch return error.ResourceLimitExceeded;
    const logits_bytes = std.math.mul(usize, logits, 2 * @sizeOf(f32)) catch return error.ResourceLimitExceeded;
    const positions = std.math.mul(usize, items, seq) catch return error.ResourceLimitExceeded;
    const position_bytes = std.math.mul(usize, positions, 3 * @sizeOf(u32)) catch return error.ResourceLimitExceeded;
    const arrays = std.math.add(usize, logits_bytes, position_bytes) catch return error.ResourceLimitExceeded;
    return std.math.add(usize, arrays, 32 * 1024) catch error.ResourceLimitExceeded;
}

pub fn cudaCapturedPrefillGreedyEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_PREFILL_PREPARED_TAIL_GREEDY", true);
}

pub fn metalPreparedPrefillHiddenCaptureEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_ENABLE_METAL_PREFILL_HIDDEN_CAPTURE", false) and
        !platform.env.getenvBool("ANTFLY_GEMMA4_MTP_DISABLE_METAL_PREFILL_HIDDEN_CAPTURE");
}

test "Metal E2B dense layout qualifies for the prepared media runtime" {
    // E2B's dense shape has its own donor-layer lookup; the E4B one
    // rejects it.
    const e2b_config = gpt_mod.Config{
        .family = .gemma,
        .position_encoding = .rope,
        .gemma4_channel_protocol = true,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .vocab_size = 262144,
        .ple_hidden_size = 256,
        .num_kv_shared_layers = 20,
        .intermediate_size = 6144,
        .shared_layer_intermediate_size = 12288,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .sliding_window = 512,
    };
    try std.testing.expect(e2b_config.isGemma4E2bDenseLayout());
    try std.testing.expect(e2b_config.sharedKvPrefillDonorLayers() == null);
    try std.testing.expect(e2b_config.metalE2bSharedKvPrefillDonorLayers() != null);
    // E2B media takes planned prefill; its KV stays on the device only.
    try std.testing.expect(!supportsPreparedMediaRuntime(e2b_config, .f16));
    try std.testing.expect(!prefersPreparedMediaRuntime(e2b_config, .f16));
    try std.testing.expect(metalDeviceOnlyKv(e2b_config, .f16));
    for ([_]runtime.kv.pool.KvDType{ .f32, .bf16, .int8, .fp8, .int4 }) |dtype| try std.testing.expect(!metalDeviceOnlyKv(e2b_config, dtype));
    var e2b_unsupported = e2b_config;
    e2b_unsupported.hidden_size = 1537;
    try std.testing.expect(!metalDeviceOnlyKv(e2b_unsupported, .f16));

    // The prepared-embedding prefill chunks E2B at the same 512 rows as E4B.
    try std.testing.expectEqual(@as(?usize, 512), metalPreparedEmbeddingChunkRows(e2b_config, 0));
    try std.testing.expectEqual(@as(?usize, 1), metalPreparedEmbeddingChunkRows(e2b_config, 1));
    try std.testing.expectEqual(@as(?usize, 128), metalPreparedEmbeddingChunkRows(e2b_config, 128));
    try std.testing.expect(metalPreparedEmbeddingChunkRows(e2b_unsupported, 512) == null);

    // A non-final chunk of a media prompt over 512 rows updates KV without a
    // final row, which needs the donor-layer count.
    try std.testing.expectEqual(@as(?usize, 15), metalKvOnlyDonorLayers(e2b_config));
    try std.testing.expect(metalKvOnlyDonorLayers(e2b_unsupported) == null);
}

test "Metal shared KV prefill keeps admitted chunks and isolates unsupported adapters" {
    const config = gpt_mod.Config{ .family = .gemma, .position_encoding = .rope, .hidden_size = 2560, .num_hidden_layers = 42, .num_attention_heads = 8, .num_key_value_heads = 2, .attention_head_dim = 256, .global_head_dim = 512, .num_kv_shared_layers = 18, .sliding_window = 512, .sliding_window_pattern = 6, .ple_hidden_size = 256 };
    try std.testing.expectEqual(@as(?usize, 512), metalPreparedEmbeddingChunkRows(config, 0));
    try std.testing.expectEqual(@as(?usize, 512), metalPreparedEmbeddingChunkRows(config, 8192));
    try std.testing.expectEqual(@as(?usize, 1), metalPreparedEmbeddingChunkRows(config, 1));
    try std.testing.expectEqual(@as(?usize, 128), metalPreparedEmbeddingChunkRows(config, 128));
    try std.testing.expect(retainsPreparedPromptInputs(.metal, config));
    try std.testing.expect(retainsPreparedPromptInputs(.cuda, config));
    try std.testing.expect(!retainsPreparedPromptInputs(.native, config));
    try std.testing.expect(!supportsPreparedMediaRuntime(config, .f16));
    try std.testing.expect(metalDeviceOnlyKv(config, .f16));
    for ([_]runtime.kv.pool.KvDType{ .f32, .bf16, .int8, .fp8, .int4 }) |dtype| try std.testing.expect(!metalDeviceOnlyKv(config, dtype));
    var unsupported = config;
    unsupported.position_encoding = .absolute;
    try std.testing.expect(!metalDeviceOnlyKv(unsupported, .f16));
    unsupported = config;
    unsupported.gemma4_mtp_assistant = true;
    try std.testing.expect(metalPreparedEmbeddingChunkRows(unsupported, 512) == null);
    unsupported = config;
    unsupported.num_hidden_layers = 35;
    try std.testing.expect(metalPreparedEmbeddingChunkRows(unsupported, 512) == null);
    try std.testing.expect(!retainsPreparedPromptInputs(.metal, unsupported));
}

test "prepared prefill greedy intent excludes logit observers compaction and sampled consumers" {
    const model = @import("testing/decoder.zig").config();
    const base = Request{ .storage = .{ .pure_greedy = true, .grammar = false, .prompt_cache = false, .compaction = false, .speculation = false, .draft = false }, .has_token_observer = false, .exact_hybrid = true };
    for ([_]ops.BackendKind{ .metal, .cuda }) |backend| {
        try std.testing.expect(shouldUsePreparedPrefillGreedyToken(backend, model, base, true, false, true));
        try std.testing.expect(!shouldUsePreparedPrefillGreedyToken(backend, model, base, true, true, true));
        try std.testing.expect(!shouldUsePreparedPrefillGreedyToken(backend, model, base, false, false, true));
        for (0..4) |mode| {
            var request = base;
            switch (mode) {
                0 => request.has_token_observer = true,
                1 => request.storage.compaction = true,
                2 => request.storage.pure_greedy = false,
                3 => request.storage.grammar = true,
                else => unreachable,
            }
            try std.testing.expect(!shouldUsePreparedPrefillGreedyToken(backend, model, request, true, false, true));
        }
    }
}
