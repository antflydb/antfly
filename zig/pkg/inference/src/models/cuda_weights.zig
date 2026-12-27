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

//! CUDA artifact admission and prepared device inventory. Owns preflight,
//! upload ordering and rollback before a session publishes a stable compute
//! owner. Architecture execution and serving remain outside this boundary.
const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const backend_factory = @import("../backends/compute_factory.zig");
const host_weights = @import("host_weights.zig");
const device_weights = @import("device_weights.zig");
const model_definition = @import("../architectures/model_definition.zig");
const manifest_mod = @import("manifest.zig");
const kernel_jit = @import("../graph/kernel_jit.zig");
const backend_contracts = @import("../graph/backend_contracts.zig");
const runtime = @import("../runtime/root.zig");
const qwen35_execution = @import("../architectures/qwen35_execution.zig");
const boundary_bundle = @import("gliner_boundary_bundle.zig");
const gliner_decide_qualification = @import("gliner_decide_qualification.zig");
const gliner_specialty = @import("gliner_specialty_qualification.zig");
const LoadedWeight = @import("weight_source.zig").LoadedWeight;
const Tensor = @import("../backends/tensor.zig").Tensor;
const gpt_mod = @import("gpt.zig");
const c_file = @import("../util/c_file.zig");
const cuda_load_plan = @import("../ops/cuda/load_plan.zig");
const memorilla_qualification = @import("../models/memorilla_qualification.zig");
const cuda_compute_mod = if (build_options.enable_cuda) @import("../ops/cuda/cuda_compute.zig") else struct {};
const a4b_prepared_pack_mod = @import("../ops/cuda/families/gemma4/a4b_prepared_pack.zig");
const ArchConfig = model_definition.ArchConfig;
const SessionTask = @import("../backends/session.zig").ModelContract.Task;
const TaskOverride = SessionTask;
const GgufInspectionReport = host_weights.GgufInspectionReport;
const requiresModernBertSpanClassifier = host_weights.requiresModernBertSpanClassifier;
const inspectGgufModelForListing = host_weights.inspectGgufModelForListing;
const sessionTaskForModelType = device_weights.sessionTaskForModelType;
const qualifiedA4bArtifact = device_weights.qualifiedA4bArtifact;
const resolveA4bGptInferenceConfig = device_weights.resolveA4bGptInferenceConfig;
const estimateNativeWeightBytes = device_weights.estimateNativeWeightBytes;
const mib = device_weights.mib;
const BackendType = @import("../backends/backends.zig").BackendType;

pub fn ensureCudaGlinerModernBertGgufEligible(
    manifest: manifest_mod.ModelManifest,
    report: GgufInspectionReport,
) !void {
    if (!requiresModernBertSpanClassifier(manifest)) return;
    for (report.all_tensor_types) |entry| {
        if (!entry.tensor_type.isQuantized()) continue;
        switch (entry.tensor_type) {
            .known => |kind| if (kind != .Q8_0) return error.UnsupportedCudaQuantizedModernBertSpan,
            else => return error.UnsupportedCudaQuantizedModernBertSpan,
        }
    }
}

/// A dense causal GGUF decoder on CUDA: every quantized tensor has a CUDA
/// projection, embedding and head kernel (Q4_0, Q4_K, Q6_K, Q8_0). Other
/// quantizations (Q5_0, Q5_K, ...) have no linear kernel and are refused at
/// load rather than at the first projection.
pub fn ensureCudaCausalGgufEligible(report: GgufInspectionReport) !void {
    for (report.all_tensor_types) |entry| {
        if (!entry.tensor_type.isQuantized()) continue;
        switch (entry.tensor_type) {
            .known => |kind| switch (kind) {
                .Q4_0, .Q4_K, .Q6_K, .Q8_0 => {},
                else => return error.UnsupportedCudaArchitecture,
            },
            else => return error.UnsupportedCudaArchitecture,
        }
    }
}

pub fn resolveCudaA4bInferenceConfigForModelListing(
    allocator: std.mem.Allocator,
    model_path: []const u8,
    manifest: manifest_mod.ModelManifest,
    request: ?backend_contracts.A4bInferenceRequest,
) !?backend_contracts.A4bInferenceConfig {
    var report_opt = try inspectGgufModelForListing(allocator, model_path, manifest);
    defer if (report_opt) |*report| report.deinit();
    const report = report_opt orelse {
        if (request != null) return error.A4bUnsupportedArtifact;
        return null;
    };
    const config = report.gpt_config orelse {
        if (request != null) return error.A4bUnsupportedGeometry;
        return null;
    };
    return resolveCudaA4bGptInferenceConfig(config, request, qualifiedA4bArtifact(report));
}

pub fn resolveCudaA4bGptInferenceConfig(
    gpt_config: gpt_mod.Config,
    request: ?backend_contracts.A4bInferenceRequest,
    artifact_qualified: bool,
) !?backend_contracts.A4bInferenceConfig {
    // Apply the CUDA defaults (the qualified envelope, resident placement) before
    // the geometry pre-pass. Validating the raw request first rejects an
    // explicit `residency_mode: resident` without `memory_budget_mb` against
    // the streamed floor, so the documented default could never apply.
    const effective = backend_contracts.effectiveResidentExpertRequest(request, backend_contracts.maxQualifiedCudaResidentBudgetMb());
    const detected = (try resolveA4bGptInferenceConfig(
        gpt_config,
        if (request != null) effective else null,
        artifact_qualified,
    )) orelse return null;
    // Tests resolve against the qualified envelope; the device sizing has its
    // own test in backend_contracts.
    const device_bytes: u64 = if (@import("builtin").is_test) 0 else @import("../backends/backends.zig").cudaDeviceMemoryBytes(.cuda);
    // `ANTFLY_INFERENCE_CUDA_A4B_PREFILL_SCRATCH_MB=0` keeps the default
    // reserve, and with it 256-row chunks for prompts past the coalescing limit.
    const prefill_scratch_mb: u32 = @intCast(@min(platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_A4B_PREFILL_SCRATCH_MB") orelse backend_contracts.resident_expert_prefill_scratch_mb, 2048));
    // `ANTFLY_INFERENCE_CUDA_A4B_PREFILL_WEIGHTS_MB=0` keeps the qualified
    // weight share: no dense BF16 mirrors. Asking for packed expert planes
    // (`ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES`) adds their bytes.
    const planes_mb: u32 = if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES")) |scope|
        (if (std.mem.eql(u8, scope, "off")) 0 else backend_contracts.resident_expert_prefill_planes_mb)
    else
        0;
    // The mirrors exist only without the int8 activation tiles.
    const mirrors_mb: u32 = if (@import("../execution/gemma4_native_plan.zig").quantizedProjections()) 0 else backend_contracts.resident_expert_prefill_weights_mb;
    const prefill_weights_mb: u32 = @intCast(@min(platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_A4B_PREFILL_WEIGHTS_MB") orelse mirrors_mb + planes_mb, 64 * 1024));
    const sized = backend_contracts.deviceSizedResidentExpertRequest(request, backend_contracts.qualifiedGeometry(detected.geometry) orelse detected.geometry, device_bytes, prefill_scratch_mb, prefill_weights_mb);
    return try backend_contracts.buildCudaA4bInferenceConfig(sized, detected.geometry);
}

pub fn cudaProfileForArch(
    arch_config: ArchConfig,
    task: SessionTask,
    model_manifest: *const manifest_mod.ModelManifest,
) ?CudaCapabilityProfile {
    return switch (arch_config) {
        .whisper => |cfg| blk: {
            // Initial public dense-F32 bundle contract. Actual adapter/kernel
            // names remain generic; checkpoint configuration stays here.
            if (task != .generic or model_manifest.usesGgufWeights() or
                cfg.d_model == 0 or cfg.encoder_layers == 0 or cfg.decoder_layers == 0 or
                cfg.encoder_attention_heads == 0 or cfg.decoder_attention_heads == 0 or
                cfg.d_model % cfg.encoder_attention_heads != 0 or cfg.d_model % cfg.decoder_attention_heads != 0 or
                cfg.d_model / cfg.encoder_attention_heads != 64 or cfg.d_model / cfg.decoder_attention_heads != 64 or
                cfg.encoder_ffn_dim == 0 or cfg.decoder_ffn_dim == 0 or cfg.num_mel_bins == 0 or
                cfg.vocab_size == 0 or cfg.max_source_positions == 0 or cfg.max_source_positions > 4096 or cfg.max_target_positions == 0) break :blk null;
            break :blk .transformer_seq2seq;
        },
        .clip, .clap => .clipclap,
        .bert => .bert_encoder,
        .modern_bert => |cfg| blk: {
            if (cfg.num_attention_heads == 0 or cfg.hidden_size % cfg.num_attention_heads != 0) break :blk null;
            const head_dim = cfg.hidden_size / cfg.num_attention_heads;
            // GLiDE shares ModernBERT's device operator contract; its prompt
            // and readout remain independent of the GLiNER extraction path.
            if (model_manifest.glide_declared and !model_manifest.glide_unsupported and
                model_manifest.glide_backbone == .encoder and head_dim == 64 and
                cfg.hidden_size == 1024 and cfg.intermediate_size == 2624 and cfg.num_hidden_layers == 28 and
                cfg.max_position_embeddings > 0 and cfg.max_position_embeddings <= 8192) break :blk .gliner25_modern_bert;
            if (task == .extractor and model_manifest.gliner_architecture == .span and
                model_manifest.gliner_span_encoder_family == .modern_bert and
                cfg.max_position_embeddings > 0 and cfg.max_position_embeddings <= 8192 and
                (head_dim == 64 or head_dim == 128)) break :blk .gliner25_modern_bert;
            if (head_dim <= 128 and cfg.laya != null and cfg.laya.?.format == .laya and
                !cfg.laya.?.packing.enabled() and cfg.laya.?.max_len <= 512) break :blk .laya;
            break :blk null;
        },
        .deberta => .deberta_reranker,
        .gliner => .gliner2,
        .gliner_boundary => |cfg| if (cfg.encoder.family == .deberta) .gliner25_boundary else null,
        .gliner_modern_bert => |cfg| if (cfg.num_attention_heads > 0 and cfg.max_position_embeddings <= 8192 and
            (cfg.hidden_size / cfg.num_attention_heads == 64 or cfg.hidden_size / cfg.num_attention_heads == 128)) .gliner25_modern_bert else null,
        .florence => .florence2,
        .gpt => |cfg| switch (cfg.family) {
            .gemma => .gemma4,
            .qwen3 => if (task == .generic and model_manifest.isLastTokenDecoderEmbedder())
                .qwen3_embedding
            else if (task == .generic and model_manifest.model_type == .generator and
                (((model_manifest.nativeWeightArtifactKind() == .safetensors or model_manifest.usesGgufWeights()) and
                    denseCausalTransformerGeometrySupported(cfg)) or cudaQwen3GenerationEligible(cfg, model_manifest)))
                .causal_transformer
            else
                null,
            .qwen3_vl => if (task == .generic and
                model_manifest.model_type == .generator and
                model_manifest.isQwen3VlGenerationSafetensorsBundle())
                .qwen3_vl_generation
            else
                null,
            .qwen3_5 => if (model_manifest.glide_declared and !model_manifest.glide_unsupported and
                model_manifest.glide_backbone == .decoder and glideDecoderGeometrySupported(cfg, model_manifest.decider_joint))
                .lightonocr3
            else if (task == .generic and model_manifest.isLightOnOcr3() and
                cfg.hasQwen35VisionArchitectureContract() and
                cfg.qwen35_linear_key_head_dim == 128 and cfg.qwen35_linear_value_head_dim == 128 and
                cfg.qwen35_linear_conv_kernel_dim == 4)
                .lightonocr3
            else
                null,
            else => null,
        },
        .embedding_gemma2 => .embedding_gemma2,
        else => null,
    };
}

/// Initial dense Qwen3 generation route. This admits the canonical 8B
/// SafeTensors contract used by Memorilla, not every model in the family.
/// Artifact integrity and numerical qualification remain separate gates.
fn cudaQwen3GenerationEligible(cfg: gpt_mod.Config, model_manifest: *const manifest_mod.ModelManifest) bool {
    if (model_manifest.model_type != .generator or
        !std.mem.eql(u8, model_manifest.config_model_arch, "qwen3")) return false;
    switch (model_manifest.nativeWeightArtifactKind() orelse return false) {
        .safetensors, .sharded_safetensors => {},
        else => return false,
    }
    if (!@import("../architectures/gpt.zig").denseQwen3PrefillEligible(cfg)) return false;
    return cfg.hidden_size == 4096 and cfg.num_hidden_layers == 36 and
        cfg.num_attention_heads == 32 and cfg.effectiveKVHeads() == 8 and
        cfg.headDim() == 128 and cfg.intermediate_size == 12288 and
        cfg.vocab_size == 151936 and
        cfg.max_position_embeddings > 0 and cfg.max_position_embeddings <= 40960 and
        cfg.num_local_experts == 0 and cfg.num_experts_per_tok == 0 and cfg.num_shared_experts == 0 and
        cfg.rope_layout == .half_split and cfg.rope_partial_factor == 1 and
        cfg.rope_dim_override == 0 and cfg.rope_theta == 1_000_000 and cfg.rope_freq_scale == 1 and
        cfg.norm_eps == 1e-6 and cfg.final_logit_softcapping == 0 and !cfg.weight_tying;
}

test "Qwen3 generation CUDA admission is scoped to dense 8B SafeTensors" {
    const cfg = gpt_mod.Config{
        .family = .qwen3,
        .hidden_size = 4096,
        .num_hidden_layers = 36,
        .num_attention_heads = 32,
        .num_key_value_heads = 8,
        .attention_head_dim = 128,
        .intermediate_size = 12288,
        .vocab_size = 151936,
        .max_position_embeddings = 40960,
        .norm_type = .rms_norm,
        .position_encoding = .rope,
        .activation = .silu,
        .norm_eps = 1e-6,
        .rope_theta = 1_000_000,
    };
    const manifest = manifest_mod.ModelManifest{
        .allocator = std.testing.allocator,
        .model_type = .generator,
        .config_model_arch = "qwen3",
        .safetensors_index_path = "model.safetensors.index.json",
    };
    try std.testing.expectEqual(CudaCapabilityProfile.causal_transformer, cudaProfileForArch(.{ .gpt = cfg }, .generic, &manifest).?);
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .classifier, &manifest) == null);
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .extractor, &manifest) == null);
    var unsupported = cfg;
    unsupported.num_local_experts = 8;
    unsupported.num_experts_per_tok = 2;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = unsupported }, .generic, &manifest) == null);
    unsupported = cfg;
    unsupported.attention_head_dim = 256;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = unsupported }, .generic, &manifest) == null);
    unsupported = cfg;
    unsupported.rope_partial_factor = 0.5;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = unsupported }, .generic, &manifest) == null);
    unsupported = cfg;
    unsupported.sliding_window = 512;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = unsupported }, .generic, &manifest) == null);
    unsupported = cfg;
    unsupported.max_position_embeddings = 131072;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = unsupported }, .generic, &manifest) == null);
    unsupported = cfg;
    unsupported.ple_hidden_size = 256;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = unsupported }, .generic, &manifest) == null);
    var wrong_role = manifest;
    wrong_role.model_type = .reranker;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .generic, &wrong_role) == null);
    var gguf = manifest;
    gguf.safetensors_index_path = null;
    gguf.gguf_path = "model.gguf";
    try std.testing.expect(!cudaQwen3GenerationEligible(cfg, &gguf));
    var absent_weights = manifest;
    absent_weights.safetensors_index_path = null;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .generic, &absent_weights) == null);
}

fn glideDecoderGeometrySupported(cfg: gpt_mod.Config, joint: bool) bool {
    if (cfg.headDim() != 256 or cfg.qwen35_linear_num_key_heads != 16 or
        cfg.qwen35_linear_key_head_dim != 128 or cfg.qwen35_linear_value_head_dim != 128 or
        cfg.qwen35_linear_conv_kernel_dim != 4) return false;
    return switch (cfg.num_hidden_layers) {
        24 => !joint and cfg.num_attention_heads == 8 and cfg.effectiveKVHeads() == 2 and
            cfg.qwen35_linear_num_value_heads == 16 and
            ((cfg.hidden_size == 1024 and cfg.intermediate_size == 3584) or
                (cfg.hidden_size == 2048 and cfg.intermediate_size == 6144)),
        32 => joint and cfg.num_attention_heads == 16 and cfg.effectiveKVHeads() == 4 and
            cfg.qwen35_linear_num_value_heads == 32 and cfg.hidden_size == 2560 and
            cfg.intermediate_size == 9216 and cfg.qwen35_has_linear_attention and
            cfg.qwen35_full_attention_interval == 4 and !cfg.usesMoe(),
        64 => cfg.num_attention_heads == 24 and cfg.effectiveKVHeads() == 4 and
            cfg.qwen35_linear_num_value_heads == 48 and cfg.hidden_size == 5120 and
            cfg.intermediate_size == 17408 and cfg.qwen35_has_linear_attention and
            cfg.qwen35_full_attention_interval == 4 and !cfg.usesMoe(),
        else => false,
    };
}

/// Value-only contract for the existing dense causal decoder kernels. This
/// describes geometry, not a model-name alias or an embedding output policy.
fn denseCausalTransformerGeometrySupported(cfg: @import("gpt.zig").Config) bool {
    if (cfg.hidden_size == 0 or cfg.num_hidden_layers == 0 or cfg.vocab_size == 0 or
        cfg.intermediate_size == 0 or cfg.num_attention_heads == 0 or
        cfg.max_position_embeddings == 0 or cfg.usesMoe() or
        cfg.norm_type != .rms_norm or cfg.position_encoding != .rope or cfg.activation != .silu)
        return false;
    const kv_heads = cfg.effectiveKVHeads();
    if (kv_heads == 0 or kv_heads > cfg.num_attention_heads or cfg.num_attention_heads % kv_heads != 0)
        return false;
    if (cfg.attention_head_dim == 0 and cfg.hidden_size % cfg.num_attention_heads != 0)
        return false;
    const head_dim = cfg.headDim();
    return head_dim == 64 or head_dim == 128 or head_dim == 256;
}

/// Shared cold policy for both actual upload and representation admission.
pub fn strictF32UploadForProfile(profile: CudaCapabilityProfile, model_manifest: *const manifest_mod.ModelManifest) bool {
    return profile == .laya or profile == .gliner25_boundary or profile == .gliner25_modern_bert or model_manifest.gliner_specialty_profile != null;
}

pub fn cudaSupportsArch(arch_config: ArchConfig, model_manifest: *const manifest_mod.ModelManifest) bool {
    return cudaProfileForArch(arch_config, .generic, model_manifest) != null;
}

pub fn glinerCudaBudgetFloor(arch_config: ArchConfig, encoded_bytes: u64) !runtime.tier.memory.Limits {
    if (encoded_bytes == 0) return .{};
    const cfg = switch (arch_config) {
        .modern_bert, .gliner_modern_bert => |config| config,
        else => return .{},
    };
    const weights = std.math.cast(usize, encoded_bytes) orelse return error.ResourceLimitExceeded;
    const scratch = try layaCudaWorkspace(1, 16384, 16384, cfg.hidden_size, cfg.intermediate_size);
    const host = try std.math.add(usize, weights, mib(256));
    const backend = try std.math.add(usize, try estimateBackendWeightResidencyBytes(.cuda, weights), try std.math.add(usize, scratch, mib(64)));
    return .{
        .host_limit_bytes = host,
        .backend_limit_bytes = backend,
        .combined_limit_bytes = try std.math.add(usize, host, backend),
        .scratch_limit_bytes = scratch,
    };
}

pub fn layaCudaWorkspace(batch: usize, sequence: usize, options: usize, hidden: usize, intermediate: usize) !usize {
    const mul = std.math.mul;
    const add = std.math.add;
    const encoder_width = try add(usize, try mul(usize, hidden, 20), try mul(usize, intermediate, 6));
    const head_width = try mul(usize, hidden, 32);
    const activations = try mul(usize, try mul(usize, batch, sequence), @max(encoder_width, head_width));
    const scorer = try mul(usize, try mul(usize, batch, options), try mul(usize, hidden, 8));
    // Include integer staging, action features, and allocator alignment headroom.
    return add(usize, try mul(usize, try add(usize, activations, scorer), 4), 1024 * 1024);
}

pub fn estimateBackendWeightResidencyBytes(
    backend: BackendType,
    encoded_bytes: usize,
) !usize {
    return switch (backend) {
        .cuda => cuda_load_plan.estimateEncodedArtifactDeviceBytes(encoded_bytes),
        .metal => encoded_bytes,
        .native, .wasm => 0,
        .pjrt => error.UnsupportedBackend,
    };
}

const CudaResidentUpload = struct {
    key: []const u8,
    loaded: *const LoadedWeight,
    mmap_bytes: ?[]const u8,
    mmap_base: ?usize,
    mmap_offset: ?usize,
};

fn loadedWeightMmapSpan(loaded: *const LoadedWeight) ?struct { bytes: []const u8, base: usize, offset: usize } {
    if (loaded.quantized_storage) |storage| {
        if (storage.raw_mmap_backed) {
            if (storage.raw_mmap_source_bytes) |full| {
                if (c_file.mappedSliceOffset(full, storage.raw_bytes)) |offset| {
                    return .{ .bytes = storage.raw_bytes, .base = @intFromPtr(full.ptr), .offset = offset };
                }
            }
        }
    }
    if (loaded.tensor.mmap_source_bytes) |full| {
        if (c_file.mappedSliceOffset(full, loaded.tensor.data)) |offset| {
            return .{ .bytes = loaded.tensor.data, .base = @intFromPtr(full.ptr), .offset = offset };
        }
    }
    return null;
}

fn cudaResidentUploadLessThan(_: void, lhs: CudaResidentUpload, rhs: CudaResidentUpload) bool {
    if (lhs.mmap_offset) |lhs_offset| {
        if (rhs.mmap_offset) |rhs_offset| {
            const lhs_base = lhs.mmap_base.?;
            const rhs_base = rhs.mmap_base.?;
            if (lhs_base != rhs_base) return lhs_base < rhs_base;
            if (lhs_offset != rhs_offset) return lhs_offset < rhs_offset;
        } else return true;
    } else if (rhs.mmap_offset != null) return false;
    return std.mem.lessThan(u8, lhs.key, rhs.key);
}

test "CUDA resident uploads follow mmap offsets before heap weights" {
    var mapped: [64]u8 = @splat(0);
    var loaded: LoadedWeight = undefined;
    const base = @intFromPtr(mapped[0..].ptr);
    var uploads = [_]CudaResidentUpload{
        .{ .key = "heap", .loaded = &loaded, .mmap_bytes = null, .mmap_base = null, .mmap_offset = null },
        .{ .key = "later", .loaded = &loaded, .mmap_bytes = mapped[40..48], .mmap_base = base, .mmap_offset = 40 },
        .{ .key = "earlier", .loaded = &loaded, .mmap_bytes = mapped[8..16], .mmap_base = base, .mmap_offset = 8 },
    };
    std.mem.sort(CudaResidentUpload, &uploads, {}, cudaResidentUploadLessThan);
    try std.testing.expectEqualStrings("earlier", uploads[0].key);
    try std.testing.expectEqualStrings("later", uploads[1].key);
    try std.testing.expectEqualStrings("heap", uploads[2].key);
}

/// CUDA preference training builds only the Gemma text graph.  Unified
/// checkpoints also contain modality towers that are unreachable from that
/// graph and must not consume scarce device residency.  Shared-tail K/V
/// projections are omitted for the same reason: those layers consume their
/// donor layer's cache in the graph.
fn gemma4CudaTrainingUsesWeight(arch_config: ArchConfig, name: []const u8) bool {
    const config = switch (arch_config) {
        .gpt => |value| value,
        else => return false,
    };
    if (config.family != .gemma) return false;
    const relative_name = if (config.weight_prefix.len == 0)
        if (std.mem.startsWith(u8, name, "model.")) name["model.".len..] else name
    else blk: {
        if (std.mem.eql(u8, name, "lm_head.weight")) return true;
        if (name.len <= config.weight_prefix.len or
            !std.mem.startsWith(u8, name, config.weight_prefix) or
            name[config.weight_prefix.len] != '.') return false;
        break :blk name[config.weight_prefix.len + 1 ..];
    };

    if (std.mem.startsWith(u8, relative_name, "layers.")) {
        const after_layers = relative_name["layers.".len..];
        if (std.mem.indexOfScalar(u8, after_layers, '.')) |layer_end| {
            const layer = std.fmt.parseInt(usize, after_layers[0..layer_end], 10) catch return false;
            const suffix = after_layers[layer_end + 1 ..];
            if (config.layerSharesKv(layer) and
                (std.mem.eql(u8, suffix, "self_attn.k_proj.weight") or
                    std.mem.eql(u8, suffix, "self_attn.v_proj.weight"))) return false;
            if (config.layerOmitsVProj(layer) and
                std.mem.eql(u8, suffix, "self_attn.v_proj.weight")) return false;
        }
    }

    if (config.weight_prefix.len == 0) return true;
    if (std.mem.eql(u8, name, "lm_head.weight")) return true;
    return name.len > config.weight_prefix.len and
        std.mem.startsWith(u8, name, config.weight_prefix) and
        name[config.weight_prefix.len] == '.';
}

test "gemma4 CUDA text training excludes unreachable unified modality weights" {
    const unified = ArchConfig{ .gpt = .{
        .family = .gemma,
        .weight_prefix = "model.language_model",
    } };
    try std.testing.expect(gemma4CudaTrainingUsesWeight(unified, "model.language_model.embed_tokens.weight"));
    try std.testing.expect(gemma4CudaTrainingUsesWeight(unified, "model.language_model.layers.41.mlp.down_proj.weight"));
    try std.testing.expect(gemma4CudaTrainingUsesWeight(unified, "lm_head.weight"));
    try std.testing.expect(!gemma4CudaTrainingUsesWeight(unified, "model.audio_tower.layers.0.self_attn.q_proj.weight"));
    try std.testing.expect(!gemma4CudaTrainingUsesWeight(unified, "model.vision_tower.vision_model.embeddings.patch_embedding.weight"));
    try std.testing.expect(!gemma4CudaTrainingUsesWeight(unified, "model.multi_modal_projector.mm_input_projection_weight"));

    const text_only = ArchConfig{ .gpt = .{ .family = .gemma } };
    try std.testing.expect(gemma4CudaTrainingUsesWeight(text_only, "model.layers.0.self_attn.q_proj.weight"));
}

const seq2seq_policy = @import("../ops/cuda/runtime_policy.zig");

/// Compatibility names are resolved only by the model adapter, once before
/// publication. Generic compute policy never consults model-named variables.
fn resolveSeq2seqPolicy(architecture: ArchConfig, initial: seq2seq_policy.Seq2seq) seq2seq_policy.Seq2seq {
    var policy = initial;
    if (architecture != .whisper) return policy;
    if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_F16") == null and
        platform.env.getenv("ANTFLY_CUDA_WHISPER_F16_WEIGHTS") != null)
    {
        const enabled = platform.env.getenvBool("ANTFLY_CUDA_WHISPER_F16_WEIGHTS");
        policy.projections = if (enabled) .f16 else .f32;
        policy.residual_sum = enabled;
        if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_IM2COL") == null) policy.im2col = enabled;
        policy.projection_schedule = if (enabled) .rowpair_epilogue else .legacy;
        policy.cross_kv = if (enabled) .f16 else .f32;
        policy.cross_schedule = if (enabled) .split_kv_128 else .legacy;
        policy.encoder_attention = if (enabled) .f16 else .f32;
    }
    if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_CUDNN") == null and
        platform.env.getenv("ANTFLY_CUDA_WHISPER_CUDNN") != null)
    {
        policy.vendor_attention = platform.env.getenvBool("ANTFLY_CUDA_WHISPER_CUDNN");
        if (policy.vendor_attention and platform.env.getenv("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_F16") == null)
            policy.encoder_attention = .f16;
    }
    return policy;
}

/// Resolve the compact visual block's four projection biases only after the
/// full checkpoint is resident. Norms and every generic F32 consumer continue
/// using their original storage.
fn prepareCompactVisionBiases(compute: *cuda_compute_mod.CudaCompute, cfg: gpt_mod.Config) !void {
    if (!cfg.hasQwen35VisionArchitectureContract() or !cfg.vision_use_gelu_tanh or
        !cuda_compute_mod.CudaCompute.lightOnBf16VisionEnabled(&compute.computeBackend())) return;
    const hidden = cfg.vision_hidden_size;
    const layers = cfg.vision_num_hidden_layers;
    if (!((hidden == 768 and layers == 12) or (hidden == 1024 and layers == 24)) or cfg.vision_intermediate_size != 4 * hidden) return;
    const suffixes = [_][]const u8{ "attn.qkv.bias", "attn.proj.bias", "mlp.linear_fc1.bias", "mlp.linear_fc2.bias" };
    const widths = [_]usize{ 3 * hidden, hidden, cfg.vision_intermediate_size, hidden };
    var biases: [24 * suffixes.len]*cuda_compute_mod.CudaTensor = undefined;
    var count: usize = 0;
    var key_buf: [96]u8 = undefined;
    for (0..layers) |layer| for (suffixes, widths) |suffix, width| {
        const name = try std.fmt.bufPrint(&key_buf, "model.visual.blocks.{d}.{s}", .{ layer, suffix });
        const tensor = compute.resident_weights.getPtr(name) orelse continue;
        if (tensor.shape.len == 1 and tensor.elem_count == width) {
            biases[count] = tensor;
            count += 1;
        }
    };
    try compute.prepareCompactVisionBiases(biases[0..count]);
}

fn uploadSeq2seqCudaWeight(compute: anytype, name: []const u8, loaded: *const LoadedWeight, precision: seq2seq_policy.Seq2seq.Precision) !void {
    if (precision == .f32 or loaded.tensor.shape.len != 2 or !std.mem.endsWith(u8, name, ".weight"))
        return compute.insertWeightFromLoaded(try compute.allocator.dupe(u8, name), loaded);
    if (loaded.quantized or loaded.quantized_storage != null) return error.UnsupportedTensorType;
    if (loaded.tensor.dtype == .f16)
        return compute.insertF16WeightFromTensor(try compute.allocator.dupe(u8, name), &loaded.tensor);
    if (loaded.tensor.dtype != .f32) return error.UnsupportedTensorType;
    const values = loaded.tensor.asFloat32();
    const half = try compute.allocator.alloc(f16, values.len);
    defer compute.allocator.free(half);
    for (values, half) |value, *destination| {
        destination.* = @floatCast(value);
        if (!std.math.isFinite(destination.*)) return error.InvalidModelWeights;
    }
    var converted = loaded.tensor;
    converted.dtype = .f16;
    converted.data = std.mem.sliceAsBytes(half);
    converted.mmap_source_bytes = null;
    return compute.insertF16WeightFromTensor(try compute.allocator.dupe(u8, name), &converted);
}

fn uploadMemorillaBf16Matrix(compute: anytype, name: []const u8, loaded: *const LoadedWeight) !void {
    if (loaded.quantized or loaded.quantized_storage != null) return error.UnsupportedMemorillaPrecision;
    switch (loaded.tensor.dtype) {
        .bf16 => try compute.insertBf16WeightFromTensor(try compute.allocator.dupe(u8, name), &loaded.tensor),
        .f32 => try compute.insertBf16WeightFromF32Tensor(try compute.allocator.dupe(u8, name), &loaded.tensor),
        else => return error.UnsupportedMemorillaPrecision,
    }
}

fn uploadGlinerCudaWeight(compute: anytype, name: []const u8, loaded: *const LoadedWeight, precision: GlinerCudaPrecision) !void {
    // Only the explicit DeBERTa experiment also converts classifier/boundary
    // linear weights. Embedding and normalization storage stays FP32.
    // Packed-only weights have no dense tensor shape. Check the requested
    // policy before the rank gate so explicit mixed precision cannot silently
    // execute the default Q8 route or change only attention precision.
    if (precision != .auto and precision != .fp32 and (loaded.quantized or loaded.quantized_storage != null))
        return error.UnsupportedGlinerCudaPrecision;
    // Preserve embeddings, normalization and bias storage. Ordinary reduced
    // encoder profiles retain FP32 heads; the explicit DeBERTa experiment
    // additionally lowers dense classifier/boundary projection matrices.
    // Accumulation and externally visible logits remain FP32.
    const experimental_enabled = if (@hasField(@TypeOf(compute.*), "gliner")) compute.gliner.deberta_bf16 else false;
    const experimental_head = (precision == .bf16 or precision == .bf16_full) and experimental_enabled and
        (std.mem.startsWith(u8, name, "boundary_head.") or std.mem.startsWith(u8, name, "classifier."));
    if (precision == .auto or precision == .fp32 or loaded.tensor.shape.len != 2 or
        (!experimental_head and !std.mem.startsWith(u8, name, "model.layers.") and !std.mem.startsWith(u8, name, "encoder.layer.")) or !std.mem.endsWith(u8, name, ".weight"))
    {
        try compute.insertWeightFromLoaded(try compute.allocator.dupe(u8, name), loaded);
        // Insertion has committed the owned name to the resident map. Any
        // later rounding error must leave its cleanup to session teardown.
        if (precision == .bf16_full) {
            if (comptime @hasDecl(@TypeOf(compute.*), "roundGlinerBf16Weight")) try compute.roundGlinerBf16Weight(name) else return error.UnsupportedGlinerCudaPrecision;
        }
        return;
    }
    if (loaded.quantized or loaded.quantized_storage != null or loaded.tensor.dtype != .f32)
        return error.UnsupportedGlinerCudaPrecision;
    if (precision == .bf16 or precision == .bf16_full) {
        try compute.insertBf16WeightFromF32Tensor(try compute.allocator.dupe(u8, name), &loaded.tensor);
        return;
    }
    const values = loaded.tensor.asFloat32();
    const half = try compute.allocator.alloc(f16, values.len);
    defer compute.allocator.free(half);
    for (values, half) |value, *dest| {
        dest.* = @floatCast(value);
        if (!std.math.isFinite(dest.*)) return error.UnsupportedGlinerCudaPrecision;
    }
    var tensor = loaded.tensor;
    tensor.dtype = .f16;
    tensor.data = std.mem.sliceAsBytes(half);
    // This insertion API consumes the name on failure as well as success.
    return compute.insertF16WeightFromTensor(try compute.allocator.dupe(u8, name), &tensor);
}

test "GLiNER BF16 encoder upload protects embeddings and gates head experiment" {
    const Fake = struct {
        allocator: std.mem.Allocator,
        reduced: usize = 0,
        protected: usize = 0,
        gliner: struct { deberta_bf16: bool = false } = .{},
        fn insertWeightFromLoaded(self: *@This(), name: []const u8, _: *const LoadedWeight) !void {
            self.allocator.free(name);
            self.protected += 1;
        }
        fn insertBf16WeightFromF32Tensor(self: *@This(), name: []const u8, _: *const Tensor) !void {
            self.allocator.free(name);
            self.reduced += 1;
        }
        fn insertF16WeightFromTensor(_: *@This(), _: []const u8, _: *const Tensor) !void {
            return error.UnexpectedPrecision;
        }
    };
    var compute = Fake{ .allocator = std.testing.allocator };
    var values = [_]f32{ 1, 2, 3, 4 };
    var loaded = LoadedWeight{ .tensor = .{ .data = std.mem.sliceAsBytes(&values), .dtype = .f32, .shape = &.{ 2, 2 }, .name = "", .allocator = std.testing.allocator, .owns_data = false, .owns_shape = false } };
    try uploadGlinerCudaWeight(&compute, "encoder.layer.0.attention.self.query_proj.weight", &loaded, .bf16);
    try uploadGlinerCudaWeight(&compute, "model.layers.0.attn.Wqkv.weight", &loaded, .bf16);
    try uploadGlinerCudaWeight(&compute, "embeddings.word_embeddings.weight", &loaded, .bf16);
    try uploadGlinerCudaWeight(&compute, "encoder.LayerNorm.weight", &loaded, .bf16);
    try uploadGlinerCudaWeight(&compute, "label_classifier.0.weight", &loaded, .bf16);
    try uploadGlinerCudaWeight(&compute, "encoder.layer.0.attention.self.query_proj.weight", &loaded, .fp32);
    try std.testing.expectEqual(@as(usize, 2), compute.reduced);
    try std.testing.expectEqual(@as(usize, 4), compute.protected);
    try uploadGlinerCudaWeight(&compute, "classifier.0.weight", &loaded, .bf16);
    try std.testing.expectEqual(@as(usize, 5), compute.protected);
    compute.gliner.deberta_bf16 = true;
    try uploadGlinerCudaWeight(&compute, "classifier.0.weight", &loaded, .bf16);
    try uploadGlinerCudaWeight(&compute, "boundary_head.boundary_encoder.left_projection.weight", &loaded, .bf16);
    try uploadGlinerCudaWeight(&compute, "encoder.rel_embeddings.weight", &loaded, .bf16);
    try std.testing.expectEqual(@as(usize, 4), compute.reduced);
    try std.testing.expectEqual(@as(usize, 6), compute.protected);
}

test "GLiNER BF16 encoder upload rounding failure preserves committed key ownership" {
    const Fake = struct {
        allocator: std.mem.Allocator,
        resident_key: ?[]const u8 = null,
        releases: usize = 0,
        fn insertWeightFromLoaded(self: *@This(), name: []const u8, _: *const LoadedWeight) !void {
            self.resident_key = name;
        }
        pub fn roundGlinerBf16Weight(_: *@This(), _: []const u8) !void {
            return error.InjectedBf16RoundingFailure;
        }
        fn insertBf16WeightFromF32Tensor(_: *@This(), _: []const u8, _: *const Tensor) !void {
            return error.UnexpectedUpload;
        }
        fn insertF16WeightFromTensor(_: *@This(), _: []const u8, _: *const Tensor) !void {
            return error.UnexpectedUpload;
        }
        fn deinit(self: *@This()) void {
            if (self.resident_key) |key| {
                self.allocator.free(key);
                self.resident_key = null;
                self.releases += 1;
            }
        }
    };
    var compute = Fake{ .allocator = std.testing.allocator };
    defer compute.deinit();
    var values = [_]f32{ 1, 2, 3, 4 };
    const loaded = LoadedWeight{ .tensor = .{ .data = std.mem.sliceAsBytes(&values), .dtype = .f32, .shape = &.{4}, .name = "", .allocator = std.testing.allocator, .owns_data = false, .owns_shape = false } };
    const name = "encoder.LayerNorm.weight";
    try std.testing.expectError(error.InjectedBf16RoundingFailure, uploadGlinerCudaWeight(&compute, name, &loaded, .bf16_full));
    try std.testing.expectEqualStrings(name, compute.resident_key.?);
    compute.deinit();
    try std.testing.expectEqual(@as(usize, 1), compute.releases);
}

test "GLiNER Decide CUDA mixed precision rejects packed-only weights before upload" {
    const Compute = struct {
        allocator: std.mem.Allocator,
        fn insertWeightFromLoaded(_: *@This(), _: []const u8, _: *const LoadedWeight) !void {
            return error.UnexpectedUpload;
        }
        fn insertBf16WeightFromF32Tensor(_: *@This(), _: []const u8, _: *const Tensor) !void {
            return error.UnexpectedUpload;
        }
        fn insertF16WeightFromTensor(_: *@This(), _: []const u8, _: *const Tensor) !void {
            return error.UnexpectedUpload;
        }
    };
    var compute = Compute{ .allocator = std.testing.allocator };
    var loaded = LoadedWeight{
        .tensor = .{ .data = &.{}, .dtype = .f32, .shape = &.{}, .name = "", .allocator = std.testing.allocator, .owns_data = false, .owns_shape = false },
        .quantized = true,
    };
    for ([_]GlinerCudaPrecision{ .fp16, .bf16, .bf16_full }) |precision|
        try std.testing.expectError(error.UnsupportedGlinerCudaPrecision, uploadGlinerCudaWeight(&compute, "model.layers.0.attn.Wqkv.weight", &loaded, precision));
}

pub const CudaCapabilityProfile = if (build_options.enable_cuda) cuda_compute_mod.CapabilityProfile else enum {
    transformer_seq2seq,
    clipclap,
    bert_encoder,
    laya,
    deberta_reranker,
    gliner2,
    gliner2_training,
    gliner25_boundary,
    gliner25_modern_bert,
    florence2,
    gemma4,
    gemma4_training,
    qwen3_embedding,
    causal_transformer,
    embedding_gemma2,
    qwen3_vl_generation,
    lightonocr3,
};
pub const GlinerCudaPrecision = enum { auto, fp32, fp16, bf16, bf16_full };
pub const PreparedCudaWeights = struct {
    memorilla_profile: ?memorilla_qualification.Profile = null,
    glide_head: ?*@import("glide.zig").Head = null,
    allocator: std.mem.Allocator,
    compute: ?*if (build_options.enable_cuda) cuda_compute_mod.CudaCompute else void,
    architecture: ArchConfig,
    recurrent_execution: ?qwen35_execution.Decision,
    task: SessionTask,
    span_encoder_family: @FieldType(manifest_mod.ModelManifest, "gliner_span_encoder_family"),
    decision_identity: ?gliner_decide_qualification.Identity,
    boundary_identity: ?boundary_bundle.Identity,
    budget_floor: runtime.tier.memory.Limits,

    pub fn takeGlideHead(self: *@This()) ?*@import("glide.zig").Head {
        const head = self.glide_head;
        self.glide_head = null;
        return head;
    }
    pub fn deinit(self: *PreparedCudaWeights) void {
        if (self.glide_head) |head| {
            host_weights.destroyGlideHead(self.allocator, head);
            self.glide_head = null;
        }
        const compute = self.compute orelse return;
        self.compute = null;
        backend_factory.closeCuda(self.allocator, compute);
    }

    pub fn takeCompute(self: *PreparedCudaWeights) *if (build_options.enable_cuda) cuda_compute_mod.CudaCompute else void {
        const compute = self.compute orelse unreachable;
        self.compute = null;
        return compute;
    }
};

/// A frozen lookup table can be narrowed once the training session has
/// validated both splits. Keep the source owner alive until that point.
/// Never publish a partial vocabulary in the resident weight namespace.
pub const DeferredEmbedding = struct {
    owner: ?@FieldType(host_weights.PreparedWeights, "weights") = null,
    table: ?*const Tensor = null,
    key: []const u8 = &.{},

    pub fn deinit(self: *DeferredEmbedding) void {
        if (self.owner) |*owner| owner.deinitOwned();
        self.* = .{};
    }
};

/// Construction-only policy resolved by load admission. Never retained as a
/// pointer or re-read from mutable process policy after the session is built.
pub const LoadOptions = struct {
    load_control: ?@import("../execution_control.zig").InferenceExecutionControl = null,
    // Training chooses explicitly. Serving resolves its opt-in at load time.
    glide_nf4: ?bool = null,
    decider_bf16_training: bool = false,
    frozen_embedding: ?*DeferredEmbedding = null,
    plane_host_admission: ?cuda_load_plan.PlaneHostAdmission = null,
    bf16_host_funded: bool = false,
    host_lease: ?*?runtime.tier.memory.AdmissionLease = null,
    allow_automatic_plan: bool = true,
};

/// Selection borrows the prepared producer, after its source store has moved.
/// The original LoadedModel no longer owns an inventory at this boundary.
pub fn nativeExecutionPlan(prepared: *const host_weights.PreparedWeights, options: LoadOptions) ?@import("../execution/gemma4_native_plan.zig").Plan {
    if (prepared.architecture != .gpt) return null;
    const policy = @import("../execution/gemma4_native_plan.zig");
    const explicit = platform.env.getenv("ANTFLY_INFERENCE_CUDA_GEMMA4_NATIVE_PLAN") != null;
    const automatic = options.allow_automatic_plan and policy.automaticArtifact(prepared.architecture.gpt, if (prepared.weights.tensor_store) |store| store.ggufFile() else null);
    return if (explicit or automatic) policy.Plan.resolve(prepared.architecture.gpt) else null;
}

pub fn prepare(
    allocator: std.mem.Allocator,
    requested_model_path: []const u8,
    override: ?TaskOverride,
    config: kernel_jit.Config,
    load_context: kernel_jit.LoadContext,
    a4b_request: ?backend_contracts.A4bInferenceRequest,
    required_profile_override: ?CudaCapabilityProfile,
    gliner_precision: GlinerCudaPrecision,
    selected_manifest: ?*const manifest_mod.ModelManifest,
) !PreparedCudaWeights {
    return prepareWithOptions(allocator, requested_model_path, override, config, load_context, a4b_request, required_profile_override, gliner_precision, selected_manifest, .{});
}

pub fn prepareWithOptions(
    allocator: std.mem.Allocator,
    requested_model_path: []const u8,
    override: ?TaskOverride,
    config: kernel_jit.Config,
    load_context: kernel_jit.LoadContext,
    a4b_request: ?backend_contracts.A4bInferenceRequest,
    required_profile_override: ?CudaCapabilityProfile,
    requested_gliner_precision: GlinerCudaPrecision,
    selected_manifest: ?*const manifest_mod.ModelManifest,
    options: LoadOptions,
) !PreparedCudaWeights {
    if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
    const load_started_ns = platform.time.monotonicNs();
    defer std.log.info("inference_model_load backend=cuda phase=total elapsed_ms={d}", .{(platform.time.monotonicNs() -| load_started_ns) / std.time.ns_per_ms});
    try config.validate();
    if (config.mode.failClosed() and !load_context.allowsQualification()) {
        return error.KernelJitRequiredDynamicLoad;
    }

    var model_manifest = if (selected_manifest) |selected| try selected.clone(allocator) else try manifest_mod.loadFromDir(allocator, requested_model_path);
    const model_path = model_manifest.source_root orelse requested_model_path;
    var manifest_owned = true;
    defer if (manifest_owned) model_manifest.deinit();
    const load_control = options.load_control;
    const profile_io = if (load_control) |active| active.io orelse std.Options.debug_io else std.Options.debug_io;
    const profile_generation = if (model_manifest.memorilla_profile) |profile|
        try memorilla_qualification.artifactGeneration(allocator, profile_io, model_path, profile, load_control orelse .{})
    else
        null;
    if (model_manifest.memorilla_profile) |profile| {
        try memorilla_qualification.requireCudaEnvironment();
        if (override != null or a4b_request != null or required_profile_override != null)
            return error.IncompatibleCudaLoadPolicies;
        if (memorilla_qualification.metalQ4Decoder(profile)) return error.UnsupportedMemorillaBackend;
        try memorilla_qualification.requireRecipe(profile, model_manifest);
        try memorilla_qualification.verifyArtifacts(allocator, model_path, profile, load_control orelse .{});
        try memorilla_qualification.verifySelectedPaths(allocator, profile_io, model_path, model_manifest);
    }
    try model_manifest.requireRecognizedGlinerArchitecture();
    if (model_manifest.gliner_specialty_profile) |profile|
        try gliner_specialty.requireBackend(profile, .cuda);
    if (model_manifest.embedding_style == .embedding_gemma2)
        try cuda_compute_mod.preflightProfileDevice(.embedding_gemma2);
    if (model_manifest.gliner_boundary_bundle) |receipt| {
        // This CUDA profile consumes canonical FP32 boundary weights. A
        // reduced artifact needs its own qualified storage/compute profile;
        // converting it silently would disagree with the executor identity.
        if (receipt.value.precision != .fp32) return error.UnsupportedGlinerCudaPrecision;
    }
    if (model_manifest.usesGgufWeights() and
        model_manifest.gliner_architecture == .span and
        model_manifest.gliner_span_encoder_family == .modern_bert)
    {
        var report_opt = try inspectGgufModelForListing(allocator, model_path, model_manifest);
        defer if (report_opt) |*report| report.deinit();
        if (report_opt) |report| try ensureCudaGlinerModernBertGgufEligible(model_manifest, report);
    }
    if (model_manifest.usesGgufWeights() and model_manifest.model_type == .generator) {
        var report_opt = try inspectGgufModelForListing(allocator, model_path, model_manifest);
        defer if (report_opt) |*report| report.deinit();
        if (report_opt) |report| if (std.mem.eql(u8, report.architecture, "qwen3"))
            try ensureCudaCausalGgufEligible(report);
    }
    const a4b_inference = if (required_profile_override == null)
        try resolveCudaA4bInferenceConfigForModelListing(
            allocator,
            model_path,
            model_manifest,
            a4b_request,
        )
    else
        null;
    if (a4b_inference) |a4b| {
        if (a4b.residency_mode != .resident)
            return error.A4bCudaStreamingUnsupported;

        // Required, stale, and malformed deployment packs fail before native
        // session construction or any CUDA allocation. The hot loader later
        // checks its exact source inventory against the canonical GGUF catalog.
        if (a4b.prepared_pack != .off) {
            const source_artifact_path = model_manifest.gguf_path orelse
                return error.A4bCudaPackedStoreUnavailable;
            const installed = a4b_prepared_pack_mod.preflightInstalled(
                allocator,
                model_path,
                source_artifact_path,
                .{
                    .moe_layer_count = a4b.geometry.moe_layer_count,
                    .expert_count = a4b.geometry.expert_count,
                    .top_k = a4b.geometry.top_k,
                    .hidden_size = a4b.geometry.hidden_size,
                    .expert_intermediate_size = a4b.geometry.expert_intermediate_size,
                    .encoded_expert_bytes = a4b.geometry.encoded_expert_bytes,
                },
            ) catch |err| switch (a4b.prepared_pack) {
                .auto => blk: {
                    std.log.warn(
                        "cuda_a4b: ignoring unusable optional prepared pack during early preflight error={s}; using canonical GGUF",
                        .{@errorName(err)},
                    );
                    break :blk false;
                },
                .required => return err,
                .off => unreachable,
            };
            if (!installed and a4b.prepared_pack == .required)
                return error.A4bPreparedPackRequired;
        }
    }

    const debug_cuda_session = platform.env.getenvBool("ANTFLY_INFERENCE_DEBUG_CUDA_SESSION");
    if (debug_cuda_session) std.log.info("cuda-session: prepare host weights start path={s}", .{model_path});
    // Every load drops the artifact from the file cache when it finishes, so
    // a start reads the weights from storage. The A4B load reads its sources
    // through its own staged pipeline.
    if (a4b_inference == null) {
        if (model_manifest.gguf_path orelse model_manifest.safetensors_path) |artifact| {
            const read_ahead_started_ns = platform.time.monotonicNs();
            const bytes = c_file.readAheadFile(allocator, artifact) catch 0;
            if (bytes != 0) std.log.info("inference_model_load backend=cuda phase=read_ahead bytes={d} elapsed_ms={d}", .{ bytes, (platform.time.monotonicNs() -| read_ahead_started_ns) / std.time.ns_per_ms });
        }
    }
    const host_prepare_started_ns = platform.time.monotonicNs();
    manifest_owned = false; // fromOwnedManifest consumes it even on failure.
    var loaded_model = try model_definition.LoadedModel.fromOwnedManifest(allocator, model_path, model_manifest);
    defer loaded_model.deinit();
    var host_weights_owner = try host_weights.prepare(allocator, model_path, &loaded_model, .{ .intent = .device_upload });
    defer host_weights_owner.deinit();
    const source_task = sessionTaskForModelType(loaded_model.manifest.model_type, override);
    std.log.info("inference_model_load backend=cuda phase=host_prepare elapsed_ms={d}", .{(platform.time.monotonicNs() -| host_prepare_started_ns) / std.time.ns_per_ms});
    if (debug_cuda_session) std.log.info("cuda-session: prepare host weights done path={s}", .{model_path});
    if (a4b_inference) |a4b| {
        try cuda_compute_mod.CudaCompute.preflightA4bPreparedPackInventory(
            allocator,
            &host_weights_owner.weights,
            a4b,
            model_path,
            model_manifest.gguf_path orelse return error.A4bCudaPackedStoreUnavailable,
        );
    }
    const architecture_profile = cudaProfileForArch(
        host_weights_owner.architecture,
        source_task,
        &model_manifest,
    ) orelse return error.UnsupportedCudaArchitecture;
    if (required_profile_override == .gemma4_training) {
        const training_config = switch (host_weights_owner.architecture) {
            .gpt => |value| value,
            else => return error.UnsupportedCudaArchitecture,
        };
        if (training_config.family != .gemma) return error.UnsupportedCudaArchitecture;
        if (training_config.usesMoe()) return error.UnsupportedGemmaMoeTraining;
    }
    if (model_manifest.memorilla_profile != null) {
        if (host_weights_owner.weights.tensor_store) |store| store.preserveFileCacheOnDeinit();
    }
    if (model_manifest.memorilla_profile) |profile| {
        const expected: CudaCapabilityProfile = if (memorilla_qualification.role(profile) == .encoder) .qwen3_embedding else .causal_transformer;
        if (architecture_profile != expected) return error.UnsupportedMemorillaArtifact;
    }
    if (required_profile_override == .causal_transformer and architecture_profile != .causal_transformer)
        return error.UnsupportedCudaArchitecture;
    const memorilla_encoder_profile = if (model_manifest.memorilla_profile) |profile| memorilla_qualification.role(profile) == .encoder else false;
    if (required_profile_override == .qwen3_embedding or memorilla_encoder_profile) {
        if (architecture_profile != .qwen3_embedding) return error.UnsupportedCudaArchitecture;
        const cfg = switch (host_weights_owner.architecture) {
            .gpt => |value| value,
            else => return error.UnsupportedCudaArchitecture,
        };
        if (cfg.family != .qwen3 or cfg.hidden_size != 2560 or cfg.num_hidden_layers != 36 or
            cfg.num_attention_heads != 32 or cfg.effectiveKVHeads() != 8 or cfg.headDim() != 128 or
            cfg.intermediate_size != 9728 or cfg.usesMoe()) return error.UnsupportedCudaArchitecture;
    }
    if ((required_profile_override == .causal_transformer or model_manifest.memorilla_profile != null) and architecture_profile == .causal_transformer and
        !cudaQwen3GenerationEligible(host_weights_owner.architecture.gpt, &model_manifest)) return error.UnsupportedCudaArchitecture;
    const cuda_profile = required_profile_override orelse architecture_profile;
    var gliner_precision = requested_gliner_precision;
    var experimental_deberta_bf16 = (gliner_precision == .bf16 or gliner_precision == .bf16_full) and (cuda_profile == .gliner25_boundary or (model_manifest.gliner_classification_head == .label_marker_mlp and host_weights_owner.architecture == .gliner));
    if (gliner_precision != .auto and gliner_precision != .fp32 and cuda_profile != .gliner25_modern_bert and !experimental_deberta_bf16)
        return error.UnsupportedGlinerCudaPrecision;
    const jit_scope = cuda_compute_mod.kernelJitRouteScopeForLoadedWeights(
        cuda_profile,
        &host_weights_owner.weights.resident_weights,
    );

    if (debug_cuda_session) std.log.info("cuda-session: init cuda compute start path={s}", .{model_path});
    const device_init_started_ns = platform.time.monotonicNs();
    const cuda_compute = try backend_factory.createCuda(
        allocator,
        config,
        cuda_profile,
        jit_scope,
        load_context,
    );
    errdefer backend_factory.closeCuda(allocator, cuda_compute);
    if (options.host_lease) |slot| {
        cuda_compute.gemma4.ple_host_lease = slot.*;
        slot.* = null;
    }
    std.log.info("inference_model_load backend=cuda phase=device_init elapsed_ms={d}", .{(platform.time.monotonicNs() -| device_init_started_ns) / std.time.ns_per_ms});
    if (debug_cuda_session) std.log.info("cuda-session: init cuda compute done path={s}", .{model_path});

    if (debug_cuda_session) std.log.info("cuda-session: require profile {s}", .{@tagName(cuda_profile)});
    try cuda_compute.requireProfile(cuda_profile);
    if (cuda_profile == .causal_transformer and (model_manifest.memorilla_profile != null or required_profile_override == .causal_transformer) and
        !cuda_compute.kernels.hasQwen3GenerationPrimitives()) return error.UnsupportedCudaArchitecture;
    const automatic_gliner_bf16 = requested_gliner_precision == .auto and required_profile_override == null and
        @import("../models/gliner25_bf16_policy.zig").sourceEligible(host_weights_owner.decision_identity) and
        !platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_DISABLE_GLINER_BF16") and cuda_compute.prepareQualifiedGlinerBf16();
    if (automatic_gliner_bf16) {
        gliner_precision = .bf16_full;
        experimental_deberta_bf16 = true;
    }
    const dense_gemma4 = cuda_profile == .gemma4 and host_weights_owner.architecture == .gpt and
        host_weights_owner.architecture.gpt.usesGemma4Channels() and
        !host_weights_owner.architecture.gpt.usesMoe() and !host_weights_owner.architecture.gpt.gemma4_mtp_assistant;
    const gemma4_ple_host = @import("../ops/cuda/families/gemma4/ple_host.zig");
    try cuda_compute.configureGemma4Dense(dense_gemma4, dense_gemma4 and
        gemma4_ple_host.e4bConfig(host_weights_owner.architecture.gpt));
    cuda_compute.gemma4.ple_host_enabled = dense_gemma4 and gemma4_ple_host.requested() and
        gemma4_ple_host.eligibleConfig(host_weights_owner.architecture.gpt);
    if (cuda_compute.gemma4.ple_host_lease != null and !cuda_compute.gemma4.ple_host_enabled)
        return error.InvalidCudaState;
    if (cuda_profile == .gemma4 and host_weights_owner.architecture == .gpt) {
        cuda_compute.gemma4.native_plan = nativeExecutionPlan(&host_weights_owner, options);
        if (cuda_compute.gemma4.native_plan) |*plan| {
            cuda_compute.kernels.grouped_f16_flash_prefill = plan.flash_prefill;
            // GB10 has controlled text/image/audio/video parity and timing.
            // SM89 keeps explicit experimental admission until measured there;
            // other targets retain their original attention schedule.
            const qualified_warp = cuda_compute.ctx.info.compute_major == 12 and cuda_compute.ctx.info.compute_minor == 1;
            const requested_sm89 = cuda_compute.ctx.info.compute_major == 8 and cuda_compute.ctx.info.compute_minor == 9 and platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_F16_WARP_DECODE");
            if (qualified_warp and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_TEMP_LRU", true)) {
                cuda_compute.temp_lru = true;
                cuda_compute.configureBoundedTemporaryReuse();
            }

            const mqa = host_weights_owner.architecture.gpt.num_key_value_heads == 1;
            const automatic_mqa = mqa and plan.automatic and qualified_warp;
            if (automatic_mqa) {
                if (cuda_compute.kernels.gqa_prefill_profile == .automatic and
                    platform.env.getenv("ANTFLY_INFERENCE_CUDA_GQA_PREFILL_PROFILE") == null)
                {
                    cuda_compute.kernels.gqa_prefill_profile = .mma;
                    cuda_compute.kernels.single_kv_flash_prefill = plan.flash_prefill;
                    cuda_compute.kernels.single_kv_flash_min_keys = @import("../ops/cuda/kernels.zig").singleKvFlashMinKeys();
                } else if (cuda_compute.kernels.gqa_prefill_profile == .flash_f16_sm89 or cuda_compute.kernels.gqa_prefill_profile == .required_flash_f16_sm89) {
                    cuda_compute.kernels.single_kv_flash_prefill = plan.flash_prefill;
                }
                if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_Q4_0_LM_HEAD_Q8_1_ARGMAX") == null)
                    cuda_compute.tuned_route_gates.lm_head_q8_1_argmax = true;
            }
            plan.warp_decode = plan.warp_decode and (qualified_warp or requested_sm89);
            if (plan.warp_decode) {
                cuda_compute.kernels.f16_gqa_warp_split_enabled = true;
                cuda_compute.kernels.f16_mqa_warp_split_enabled = qualified_warp and
                    mqa and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_F16_MQA_WARP_SPLIT", automatic_mqa);
                cuda_compute.kernels.gqa_score_prework_mode = @import("../ops/cuda/kernels.zig").scorePreworkModeForPartitionedDecode(
                    cuda_compute.kernels.gqa_score_prework_mode,
                    cuda_compute.kernels.gqa_score_prework_consumer_mode,
                    qualified_warp,
                );
            }
            std.log.info("cuda_gemma4_native_plan projections={s} donor_layers={d} flash_prefill={} capture_prefill={}", .{
                @tagName(plan.projection), plan.geometry.donor_layers, plan.flash_prefill, plan.capture_prefill,
            });
        }
    }
    if (cuda_profile == .transformer_seq2seq) {
        const precision = resolveSeq2seqPolicy(host_weights_owner.architecture, cuda_compute.runtime_policy.seq2seq);
        if (precision.encoder_attention == .f16 and host_weights_owner.architecture == .whisper and host_weights_owner.architecture.whisper.max_source_positions > 1500)
            return error.UnsupportedCudaArchitecture;
        try cuda_compute.configureSeq2seqPolicy(precision);
    }
    const decide_fp32 = if (host_weights_owner.decision_identity) |identity|
        gliner_decide_qualification.qualifiedVariant(identity) == .decide_deberta
    else
        false;
    const glide_nf4 = options.glide_nf4 orelse @import("glide.zig").deciderNf4Enabled(model_manifest.decider_joint);
    if (glide_nf4 and !model_manifest.glide_declared) return error.ExpectedGlideModel;
    const glide_fp32 = model_manifest.glide_declared and platform.env.getenvBool("ANTFLY_GLIDE_CUDA_FP32");
    if (glide_nf4 and glide_fp32 and model_manifest.decider_joint) return error.IncompatibleGlidePrecision;
    const multimodal_bf16 = model_manifest.decider_joint and !options.decider_bf16_training and
        platform.env.getenvBool("ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16");
    const preserve_bf16 = options.decider_bf16_training or multimodal_bf16;
    cuda_compute.glide.multimodal_bf16 = multimodal_bf16;
    if (preserve_bf16 and (!model_manifest.decider_joint or glide_fp32 or glide_nf4 or cuda_compute.ctx.info.compute_major < 8)) return error.IncompatibleGlidePrecision;
    cuda_compute.glide.cuda = model_manifest.glide_declared;
    // Readout requests reuse their per-layer temporaries under their own
    // in-use peak (`request_high_water.zig`).
    cuda_compute.request_high_water.enabled = model_manifest.glide_declared and
        platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_REQUEST_HIGH_WATER_REUSE", true);
    cuda_compute.glide.grouped_chunk16 = model_manifest.decider_joint and
        cuda_compute.ctx.info.compute_major == 12 and cuda_compute.ctx.info.compute_minor == 1;
    cuda_compute.glide.stream_mapped_upload = c_file.supports_posix_file_advice and (model_manifest.glide_midloop or model_manifest.decider_joint) and !glide_fp32;
    // Long 27B prompts alternate 4,096-row FFN tiles with the grouped
    // recurrent and attention activations. Publish the configured maximum
    // to the managed retention quota; shorter requests use its usual limit.
    const gb10 = cuda_compute.ctx.info.compute_major == 12 and cuda_compute.ctx.info.compute_minor == 1;
    const gb10_glide_decoder = model_manifest.glide_midloop and !glide_fp32 and gb10;
    // Decider's bare vision tower uses the same 16 x 72 attention as GLiDE
    // 27B. The dispatcher and workspace planner still check each image shape.
    cuda_compute.glide.gb10_vision_attention = gb10 and !glide_fp32 and
        (model_manifest.decider_joint or (model_manifest.glide_midloop and model_manifest.glide_vision));
    cuda_compute.glide.bf16_vision_hd64 = model_manifest.decider_joint and platform.env.getenvBoolDefault("ANTFLY_DECIDER_CUDA_VISION_BF16", preserve_bf16);
    // HD72 BF16 SDPA exceeds the Decider readout gradient tolerance on GB10.
    cuda_compute.glide.vision_cudnn_default = !model_manifest.decider_joint;
    // The shared multimodal graph follows the training patch and
    // normalization schedule, including byte input statistics.
    cuda_compute.glide.vision_byte_welford = multimodal_bf16 or options.decider_bf16_training and (platform.env.getenvBool("ANTFLY_DECIDER_CUDA_VISION_BYTE_WELFORD") or
        platform.env.getenvBool("ANTFLY_CUDA_TRAINING_BF16_VISION"));
    if (gb10_glide_decoder and cuda_compute.runtime_policy.temp_cache_mb == null and !glide_nf4) {
        cuda_compute.glide.gb10_long_temp_cache = true;
        cuda_compute.runtime_policy.temp_cache_mb = 4096;
    }
    cuda_compute.glide.gb10_gate_up_workspace = gb10_glide_decoder and
        cuda_compute.cublaslt != null and cuda_compute.cublaslt.?.version == 130101 and
        platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_CUBLASLT_WORKSPACE_MB") == null and
        platform.env.getenvUsize("ANTFLY_CUDA_CUBLASLT_WORKSPACE_MB") == null;
    if (model_manifest.memorilla_profile != null and
        (cuda_compute.kernels.gqa_decode_profile != .off or cuda_compute.kernels.gqa_prefill_profile != .automatic or cuda_compute.kernels.gqa_attention_decode_splitk_online_workspace.ptr != 0 or
            cuda_compute.kernels.attention_match_repeat_scratch.ptr != 0)) return error.UnsupportedMemorillaCudaPolicy;
    if (model_manifest.memorilla_profile != null and
        (cuda_compute.ctx.info.compute_major != 12 or cuda_compute.ctx.info.compute_minor != 1))
        return error.UnsupportedMemorillaDevice;
    cuda_compute.strict_f32_weights = required_profile_override == .causal_transformer or required_profile_override == .qwen3_embedding or model_manifest.memorilla_profile != null or glide_fp32 or (!model_manifest.glide_declared and (strictF32UploadForProfile(cuda_profile, &model_manifest) or decide_fp32));
    // The qualified managed path owns fresh KV and eager request state. The
    // generic SM121 capture defaults are for other serving profiles.
    if (model_manifest.memorilla_profile != null) cuda_compute.capture_gates = .{};
    if (model_manifest.memorilla_profile != null and memorilla_qualification.researchFastPrefill()) {
        cuda_compute.kernels.memorilla_research_fast_prefill = true;
        std.log.info("memorilla_research_attention: cooperative f32 prefill (not a qualified identity) path={s}", .{model_path});
    }
    if (model_manifest.memorilla_profile == .qwen3_decoder_f32_kv_f32_v1) {
        if (cuda_compute.cublaslt) |*blas| blas.memorilla_f32_prefill = true;
    }
    // Research-only: Memorilla decoder-layer matrices stay BF16
    // (`memorilla_qualification.researchBf16Matrices`).
    const memorilla_bf16_matrices = model_manifest.memorilla_profile != null and memorilla_qualification.researchBf16Matrices();
    if (memorilla_bf16_matrices) std.log.info("memorilla_research_precision: bf16 layer matrices (not a qualified identity) path={s}", .{model_path});
    if (memorilla_bf16_matrices) cuda_compute.memorilla_research_bf16_mirror = true;
    cuda_compute.qualified_decide_fp32 = decide_fp32 and !experimental_deberta_bf16;
    // Source-pinned accurate Tensor Core projections. Explicit FP32 remains
    // a diagnostic control; training and unsupported hardware keep that route.
    cuda_compute.gliner.gliner25_fast_f32_enabled = gliner_precision == .auto and required_profile_override == null and
        @import("../models/gliner25_fast_f32_policy.zig").identityEligible(host_weights_owner.boundary_identity, host_weights_owner.decision_identity) and
        @import("../ops/cuda/families/gliner/gliner25_fast_f32.zig").deviceSupported(cuda_compute.ctx.info.compute_major, cuda_compute.ctx.info.compute_minor) and
        !platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_DISABLE_GLINER_FAST_F32");
    cuda_compute.gliner.deberta_bf16 = experimental_deberta_bf16;
    cuda_compute.gliner.bf16_reference = gliner_precision == .bf16_full;
    if (cuda_compute.gliner.bf16_reference) {
        cuda_compute.gliner.bf16_full.flags = if (automatic_gliner_bf16) @import("../models/gliner25_bf16_policy.zig").qualified_flags else @intCast(platform.env.getenvUsize("ANTFLY_GLINER25_BF16_SEMANTIC_FLAGS") orelse @import("../ops/cuda/families/gliner/gliner25_bf16_full.zig").python_bf16_flags);
        try cuda_compute.gliner.bf16_full.init(&cuda_compute.ctx);
    }
    cuda_compute.qualified_decide_q8 = if (host_weights_owner.decision_identity) |identity|
        gliner_decide_qualification.qualifiedVariant(identity) == .decide_deberta_q8
    else
        false;
    if (cuda_compute.qualified_decide_q8) cuda_compute.runtime_policy.workspace_bytes = gliner_specialty.cuda_matmul_workspace_bytes;
    cuda_compute.qualified_span_fp32 = model_manifest.gliner_specialty_profile != null;
    if (model_manifest.gliner_specialty_profile) |profile| {
        // Model admission reserves this exact shared sequential GEMM bound.
        // Install it as generic operator policy, without enlarging it from env.
        cuda_compute.runtime_policy.workspace_bytes = gliner_specialty.cuda_matmul_workspace_bytes;
        std.log.info("gliner_specialty_cuda_policy profile={s} weights=f32 attention=f32 diagnostic_overrides=ignored", .{@tagName(profile)});
    }
    cuda_compute.gliner.encoder_attention = cuda_profile == .gliner25_modern_bert;
    cuda_compute.gliner.boundary_inference = cuda_profile == .gliner25_boundary;
    if (cuda_compute.gliner.boundary_inference or cuda_compute.qualified_decide_fp32) cuda_compute.runtime_policy.workspace_bytes = gliner_specialty.cuda_matmul_workspace_bytes;
    cuda_compute.gliner.mixed_attention = cuda_compute.gliner.encoder_attention and ((model_manifest.glide_declared and !glide_fp32) or gliner_precision == .fp16 or gliner_precision == .bf16);
    // F32 boundary models (GLiNER2.5) take the F16 tensor-core boundary
    // attention and TF32 projections. GB10: 4,096 words 2,680 -> 297 ms in a
    // Debug build, entity F1 1.000 against PyTorch F32 on the sweep's rows.
    // `ANTFLY_INFERENCE_CUDA_GLINER_TENSOR_CORE_BOUNDARY_ATTENTION=0` keeps the
    // F32 per-query kernel, `ANTFLY_INFERENCE_CUDA_GLINER_TF32=0` F32 compute.
    // Decision and specialty bundles keep their qualified F32 arithmetic.
    const reduced_boundary = cuda_compute.gliner.boundary_inference and !experimental_deberta_bf16 and
        host_weights_owner.decision_identity == null and !cuda_compute.qualified_span_fp32 and !cuda_compute.qualified_decide_fp32 and
        cuda_compute.ctx.info.compute_major >= 8;
    cuda_compute.gliner.tensor_core_boundary_attention = reduced_boundary and
        platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GLINER_TENSOR_CORE_BOUNDARY_ATTENTION", true);
    if (reduced_boundary and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GLINER_TF32", true)) cuda_compute.tf32_projections = true;
    if (cuda_compute.gliner.boundary_inference) std.log.info("gliner_boundary_cuda_arithmetic tensor_core_attention={any} tf32_projections={any}", .{ cuda_compute.gliner.tensor_core_boundary_attention, cuda_compute.tf32_projections });
    cuda_compute.gliner.q8_f16_mirrors = cuda_compute.qualified_decide_q8 or (cuda_compute.gliner.encoder_attention and
        host_weights_owner.decision_identity != null and !host_weights_owner.decision_identity.?.inventory.all_f32 and
        platform.env.getenvBool("ANTFLY_CUDA_GLINER_1B_Q8_F16_MIRRORS"));
    cuda_compute.gliner.q8_f16_attention = cuda_compute.gliner.q8_f16_mirrors and
        platform.env.getenvBoolDefault("ANTFLY_CUDA_GLINER_1B_Q8_F16_ATTENTION", true);
    cuda_compute.laya_optimizations = (cuda_profile == .laya or cuda_profile == .gliner25_modern_bert) and platform.env.getenvBoolDefault("ANTFLY_CUDA_LAYA_OPTIMIZATIONS", true);
    cuda_compute.laya_fusion = cuda_compute.laya_optimizations and platform.env.getenvBoolDefault("ANTFLY_CUDA_LAYA_FUSION", true);
    if (a4b_inference != null and !cuda_compute.kernels.hasGemma4A4BResidentQ4_0Primitives()) {
        return error.A4bCudaKernelUnavailable;
    }
    cuda_compute.gemma4.a4b_inference = a4b_inference;
    cuda_compute.gemma4.prefill_weight_mirrors = if (a4b_inference) |a4b| backend_contracts.residentExpertPrefillWeightsAdmitted(a4b) else false;
    const dense_q16 = dense_gemma4 and blk: {
        const cfg = host_weights_owner.architecture.gpt;
        break :blk cfg.num_attention_heads == 16 and cfg.num_key_value_heads == 8 and
            cfg.attention_head_dim == 256 and cfg.num_global_key_value_heads == 1 and
            cfg.global_head_dim == 512 and cfg.sliding_window == 1024;
    };
    // A4B's decode attention is partitioned by key range on the GB10. The
    // score-prework route's value consumer walks an eighth of the keys on one
    // warp: a step was 65.9 ms at 63,515 tokens of context where the
    // partitioned kernels take 23.0 and llama.cpp 20.0, and the two are level
    // from 81 to 3,485 tokens (docs/design/inference/plan-execution.md,
    // "Gemma 4 at maximum context on CUDA"). The dense 16-head model stays
    // opt-in.
    const a4b_partitioned = a4bPartitionedDecode(
        a4b_inference != null,
        cuda_compute.ctx.info.compute_major,
        cuda_compute.ctx.info.compute_minor,
        if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_F16_GQA16_WARP_SPLIT") != null) platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_F16_GQA16_WARP_SPLIT") else null,
    );
    cuda_compute.kernels.f16_gqa16_warp_split_enabled = a4b_partitioned or
        (dense_q16 and gb10 and platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_F16_GQA16_WARP_SPLIT"));
    if (a4b_partitioned) cuda_compute.kernels.gqa_score_prework_mode = @import("../ops/cuda/kernels.zig").scorePreworkModeForPartitionedDecode(
        cuda_compute.kernels.gqa_score_prework_mode,
        cuda_compute.kernels.gqa_score_prework_consumer_mode,
        true,
    );
    var resident_uploads: std.ArrayListUnmanaged(CudaResidentUpload) = .empty;
    defer resident_uploads.deinit(allocator);
    var deferred: ?struct { key: []const u8, table: *const Tensor } = null;
    const defer_embedding = options.decider_bf16_training and model_manifest.decider_joint and options.frozen_embedding != null;
    if (defer_embedding and options.frozen_embedding.?.owner != null) return error.InvalidCudaState;
    var it = host_weights_owner.weights.resident_weights.iterator();
    while (it.next()) |entry| {
        if (required_profile_override == .gemma4_training and
            !gemma4CudaTrainingUsesWeight(host_weights_owner.architecture, entry.key_ptr.*))
        {
            continue;
        }
        if (defer_embedding and (std.mem.eql(u8, entry.key_ptr.*, "embed_tokens.weight") or
            std.mem.eql(u8, entry.key_ptr.*, "model.embed_tokens.weight") or
            std.mem.eql(u8, entry.key_ptr.*, "language_model.embed_tokens.weight") or
            std.mem.eql(u8, entry.key_ptr.*, "model.language_model.embed_tokens.weight")))
        {
            if (deferred != null) return error.DuplicateWeight;
            const weight = entry.value_ptr;
            if (weight.quantized or weight.quantized_storage != null or weight.tensor.dtype != .bf16) return error.IncompatibleGlidePrecision;
            _ = try weight.tensor.denseElementCount();
            deferred = .{ .key = entry.key_ptr.*, .table = &weight.tensor };
            continue;
        }
        const span = loadedWeightMmapSpan(entry.value_ptr);
        try resident_uploads.append(allocator, .{
            .key = entry.key_ptr.*,
            .loaded = entry.value_ptr,
            .mmap_bytes = if (span) |mapped| mapped.bytes else null,
            .mmap_base = if (span) |mapped| mapped.base else null,
            .mmap_offset = if (span) |mapped| mapped.offset else null,
        });
    }
    std.mem.sort(CudaResidentUpload, resident_uploads.items, {}, cudaResidentUploadLessThan);
    const dense_upload_start_ns = platform.time.monotonicNs();
    var dense_mmap_weight_count: usize = 0;
    if (a4b_inference != null) {
        for (resident_uploads.items) |upload| {
            if (upload.mmap_offset != null) dense_mmap_weight_count += 1;
        }
        std.log.info("cuda_a4b: dense upload start weights={d} mmap_weights={d} access=offset_sorted_sequential", .{
            resident_uploads.items.len,
            dense_mmap_weight_count,
        });
    }
    const packed_glide = model_manifest.glide_declared and !glide_nf4 and !glide_fp32 and
        cuda_compute.ctx.info.compute_major == 12 and cuda_compute.ctx.info.compute_minor == 1 and
        try uploadPackedGlideWeights(cuda_compute, resident_uploads.items, preserve_bf16, if (options.decider_bf16_training) profile_io else null);
    if (packed_glide) std.log.info("inference_model_load backend=cuda phase=packed_dense_weights weights={d} bytes={d}", .{ resident_uploads.items.len, cuda_compute.packed_dense_weight_storage.len });
    const packed_q4_mirrors = if (!packed_glide and !model_manifest.glide_declared and
        (gliner_precision == .auto or gliner_precision == .fp32) and
        platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_PACKED_DENSE_Q4_MIRROR_UPLOAD") and
        cuda_compute.canPackMappedQ4MirrorUploads())
        try uploadPackedMappedQ4Mirrors(cuda_compute, resident_uploads.items)
    else
        false;
    if (packed_q4_mirrors) std.log.info("cuda_a4b: packed dense Q4 and BF16 mirrors bytes={d} weights={d}", .{
        cuda_compute.packed_dense_weight_storage.len,
        cuda_compute.resident_weights.count(),
    });
    var nf4_count: usize = 0;
    var nf4_bytes: usize = 0;
    var staging: cuda_compute_mod.WeightStaging = if (glide_nf4)
        try @import("../ops/cuda/offloaded_nf4.zig").initStaging(cuda_compute)
    else
        .{};
    defer staging.deinit(cuda_compute);
    const release_uploaded_pages = cuda_compute_mod.releaseUploadedPages();
    if (!packed_glide) for (resident_uploads.items) |upload| {
        if (load_control) |active| try active.check();
        const research_bf16 = model_manifest.memorilla_profile != null and memorilla_bf16_matrices and
            memorilla_qualification.isResearchBf16Matrix(upload.key, upload.loaded.tensor.shape.len);
        if (packed_q4_mirrors and cuda_compute.resident_weights.contains(upload.key)) continue;
        if (upload.mmap_bytes) |bytes| {
            c_file.MmapRegion.adviseBytesSequential(bytes);
            if (a4b_inference != null and bytes.len >= 64 * 1024) {
                const scan = c_file.MmapRegion.SequentialRead{ .bytes = bytes };
                scan.populateForRead();
            }
        }
        if (glide_nf4 and isGlideProjectionWeight(upload.key, upload.loaded.tensor.shape.len)) {
            if (upload.loaded.quantized or upload.loaded.quantized_storage != null) return error.UnsupportedGlideCheckpoint;
            nf4_bytes += try cuda_compute.insertOffloadedNf4Staged(upload.key, &upload.loaded.tensor, &staging);
            nf4_count += 1;
        } else if (model_manifest.glide_declared)
            try uploadGlideCudaWeight(cuda_compute, try allocator.dupe(u8, upload.key), upload.loaded, !glide_fp32, preserve_bf16)
        else if (research_bf16)
            try uploadMemorillaBf16Matrix(cuda_compute, upload.key, upload.loaded)
        else if (cuda_profile == .transformer_seq2seq)
            try uploadSeq2seqCudaWeight(cuda_compute, upload.key, upload.loaded, cuda_compute.runtime_policy.seq2seq.projections)
        else
            try uploadGlinerCudaWeight(cuda_compute, upload.key, upload.loaded, gliner_precision);
        // The bounded upload window requires a successful release. Other
        // uploads can discard mapped pages on a best-effort basis once
        // the copy has fenced all host readers.
        if (upload.mmap_bytes) |bytes| {
            if (cuda_compute.glide.stream_mapped_upload) {
                try c_file.MmapRegion.releaseMappedPages(bytes);
            } else if (release_uploaded_pages or (cuda_compute.gemma4.e4b_sm89_qualified and a4b_inference == null)) {
                c_file.MmapRegion.adviseBytesDontNeed(bytes);
            }
        }
    };
    if (glide_nf4) {
        if (nf4_count == 0) return error.UnsupportedGlideCheckpoint;
        std.log.info("GLiDE CUDA frozen_nf4_projections={d} packed_host_bytes={d}", .{ nf4_count, nf4_bytes });
    }
    // The source is immutable and every completed upload released its PTEs.
    // Keep clean OS cache pages available for a replacement worker.
    if (cuda_compute.glide.stream_mapped_upload) {
        if (host_weights_owner.weights.tensor_store) |store| store.preserveFileCacheOnDeinit();
    }
    if (cuda_compute.gemma4.ple_host_lease != null) return error.InvalidCudaState;
    if (cuda_compute.stats.gemma4_mapped_upload_chunks != 0)
        std.log.info("inference_model_load backend=cuda phase=mapped_weight_upload chunks={d}", .{cuda_compute.stats.gemma4_mapped_upload_chunks});
    std.log.info("inference_model_load backend=cuda phase=weight_upload weights={d} elapsed_ms={d}", .{ resident_uploads.items.len, (platform.time.monotonicNs() -| dense_upload_start_ns) / std.time.ns_per_ms });
    if (a4b_inference != null) {
        cuda_compute.noteA4bDenseUpload(
            platform.time.monotonicNs() -| dense_upload_start_ns,
            resident_uploads.items.len,
            dense_mmap_weight_count,
        );
        std.log.info("cuda_a4b: dense upload complete weights={d} elapsed_ms={d}", .{
            resident_uploads.items.len,
            (platform.time.monotonicNs() -| dense_upload_start_ns) / std.time.ns_per_ms,
        });
    }
    if (a4b_inference != null) {
        try cuda_compute.loadA4bResidentFromHostStore(
            &host_weights_owner.weights,
            model_path,
            model_manifest.gguf_path orelse return error.A4bCudaPackedStoreUnavailable,
            options.plane_host_admission,
        );
        if (!a4b_inference.?.drop_host_cache_after_load) {
            if (host_weights_owner.weights.tensor_store) |store| {
                store.preserveFileCacheOnDeinit();
                std.log.info("cuda_a4b: retaining clean checkpoint pages for shared-cache reloads", .{});
            }
        }
    }
    if (debug_cuda_session) std.log.info("cuda-session: uploaded resident weights count={d}", .{resident_uploads.items.len});
    if (cuda_compute.gliner.q8_f16_mirrors) {
        std.log.info("cuda: attached {d} decoded Q8 FP16 projection mirrors; raw Q8 and F32 heads retained; original_decide={any}", .{ cuda_compute.gliner.boundary_f16_mirrors.count(), cuda_compute.qualified_decide_q8 });
    }
    if (cuda_profile == .lightonocr3 and host_weights_owner.architecture == .gpt)
        try prepareCompactVisionBiases(cuda_compute, host_weights_owner.architecture.gpt);
    if (model_manifest.memorilla_profile != null) {
        // Retained load-time staging cannot outlive its cold-load admission.
        _ = cuda_compute.releaseMemorillaRequestResources() catch @panic("Memorilla CUDA load cleanup failed; worker restart required");
    }
    const upload_stats = cuda_compute.snapshotStats();
    if (model_manifest.memorilla_profile) |profile| {
        const expected = if (memorilla_qualification.role(profile) == .encoder) memorilla_qualification.encoder_weight_bytes else memorilla_qualification.decoder_weight_bytes;
        if (!cuda_compute.strict_f32_weights or cuda_compute.lazy_host_store != null or
            cuda_compute.capture_gates.persistent_replay or cuda_compute.capture_gates.update_exec or cuda_compute.capture_gates.device_scalars or
            (if (memorilla_bf16_matrices) upload_stats.resident_weight_bytes >= expected else upload_stats.resident_weight_bytes != expected) or
            upload_stats.bf16_mirror_weight_count != 0)
            return error.UnsupportedMemorillaPrecision;
        const after = try memorilla_qualification.artifactGeneration(allocator, profile_io, model_path, profile, load_control orelse .{});
        if (!std.mem.eql(u8, &after, &profile_generation.?)) return error.ModelArtifactsChanging;
    }
    if (upload_stats.bf16_mirror_weight_count > 0) {
        // The default-on prefill mirrors trade device memory for cuBLASLt
        // prefill speed; say so at load time so an OOM investigation can see
        // the cost and the switch without reading source.
        std.log.info(
            "cuda: attached {d} BF16 prefill weight mirrors (+{d} MiB device memory); ANTFLY_INFERENCE_CUDA_BERT_Q4_0_BF16_PREFILL=0 disables",
            .{ upload_stats.bf16_mirror_weight_count, upload_stats.bf16_mirror_weight_bytes / (1024 * 1024) },
        );
    }

    var generation_budget = if (host_weights_owner.architecture == .gliner_modern_bert or
        (host_weights_owner.architecture == .modern_bert and loaded_model.manifest.gliner_span_encoder_family == .modern_bert))
        try glinerCudaBudgetFloor(host_weights_owner.architecture, try estimateNativeWeightBytes(allocator, model_manifest))
    else
        runtime.tier.memory.Limits{};
    if (cuda_compute.ctx.info.compute_major == 12 and cuda_compute.ctx.info.compute_minor == 1) {
        if (cuda_compute.gemma4.native_plan) |plan| {
            generation_budget = runtime.tier.memory.maxCompositeLimits(generation_budget, try plan.generationBudgetFloor(host_weights_owner.architecture.gpt, cuda_compute.ctx.device_allocations.snapshot().live, runtime.tier.memory.defaultLimitsForBackend(.gpu)));
        }
    }
    // Artifact preparation has never been tokenizer-sealed. Publication must
    // independently seal the target owner after parsing its tokenizer snapshot.
    var resolved_arch_config = host_weights_owner.architecture;
    // Qwen3_5Model saves the bare language_model, without the generation wrapper.
    if (model_manifest.decider_joint and resolved_arch_config == .gpt) {
        resolved_arch_config.gpt.weight_prefix = "language_model";
        resolved_arch_config.gpt.vision_byte_normalization = cuda_compute.glide.vision_byte_welford;
    }
    const recurrent_execution: ?qwen35_execution.Decision = if (resolved_arch_config == .gpt and
        resolved_arch_config.gpt.isQwen35() and resolved_arch_config.gpt.qwen35_has_linear_attention)
    blk: {
        const decision = qwen35_execution.apply(&resolved_arch_config.gpt, cuda_compute.ctx.info.compute_major, qwen35_execution.cudaCoreEnabled());
        const placement_format = "inference recurrent placement backend=cuda placement={s} reason={s} compute={d}.{d}";
        const placement_args = .{
            @tagName(decision.placement), @tagName(decision.reason), cuda_compute.ctx.info.compute_major, cuda_compute.ctx.info.compute_minor,
        };
        // The native benchmark runner suppresses info logs. Keep its placement
        // evidence explicit instead of inferring execution from a backend name.
        if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
            std.debug.print(placement_format ++ "\n", placement_args)
        else
            std.log.info(placement_format, placement_args);
        break :blk decision;
    } else null;
    const glide_head = try host_weights.loadGlideHead(allocator, model_manifest, model_path, resolved_arch_config, .cuda);
    errdefer if (glide_head) |head| host_weights.destroyGlideHead(allocator, head);
    if (glide_head) |head| if (head.config.joint) {
        const glide = @import("glide.zig");
        if (cuda_compute.resident_weights.contains(glide.readout_weight)) return error.InvalidGlideReadout;
        const tensor = Tensor{
            .name = glide.readout_weight,
            .data = std.mem.sliceAsBytes(head.readout),
            .dtype = .f32,
            .shape = &.{ glide.max_options, @intCast(head.hidden_size) },
            .allocator = allocator,
            .owns_data = false,
            .owns_shape = false,
        };
        try cuda_compute.insertWeightFromTensor(try allocator.dupe(u8, glide.readout_weight), &tensor);
    };
    if (deferred) |source| options.frozen_embedding.?.* = .{
        .table = source.table,
        .key = source.key,
        .owner = host_weights_owner.takeWeights(),
    };
    return .{
        .allocator = allocator,
        .glide_head = glide_head,
        .compute = cuda_compute,
        .memorilla_profile = model_manifest.memorilla_profile,
        .architecture = resolved_arch_config,
        .recurrent_execution = recurrent_execution,
        .task = source_task,
        .span_encoder_family = loaded_model.manifest.gliner_span_encoder_family,
        .decision_identity = host_weights_owner.decision_identity,
        .boundary_identity = host_weights_owner.boundary_identity,
        .budget_floor = generation_budget,
    };
}

test "CUDA dense seq2seq bundle profile checks actual encoder decoder geometry" {
    const manifest = manifest_mod.ModelManifest{ .allocator = std.testing.allocator, .model_type = .generator };
    const Config = @import("whisper.zig").Config;
    for ([_]u32{ 384, 768 }) |width| {
        const layers: u32 = if (width == 384) 4 else 12;
        const cfg = Config{ .d_model = width, .encoder_layers = layers, .decoder_layers = layers, .encoder_attention_heads = width / 64, .decoder_attention_heads = width / 64, .encoder_ffn_dim = width * 4, .decoder_ffn_dim = width * 4 };
        try std.testing.expectEqual(CudaCapabilityProfile.transformer_seq2seq, cudaProfileForArch(.{ .whisper = cfg }, .generic, &manifest).?);
        try std.testing.expect(cudaProfileForArch(.{ .whisper = cfg }, .classifier, &manifest) == null);
        var invalid = cfg;
        invalid.encoder_attention_heads = 0;
        try std.testing.expect(cudaProfileForArch(.{ .whisper = invalid }, .generic, &manifest) == null);
        invalid = cfg;
        invalid.decoder_attention_heads = 3;
        if (width / 3 != 64) try std.testing.expect(cudaProfileForArch(.{ .whisper = invalid }, .generic, &manifest) == null);
        invalid = cfg;
        invalid.max_source_positions = 4097;
        try std.testing.expect(cudaProfileForArch(.{ .whisper = invalid }, .generic, &manifest) == null);
    }
}

test "CUDA dense seq2seq explicit matrix precision preserves F32 bias and actual linear rounding" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const matrix = [_]f32{ 1.0003, -0.3333, 2.9997, 0.1251 };
    const bias = [_]f32{ 0.125123, -0.5 };
    const input = [_]f32{ 1.5, -0.75 };
    const matrix_loaded = LoadedWeight{ .tensor = .{ .data = @constCast(std.mem.sliceAsBytes(&matrix)), .dtype = .f32, .shape = &.{ 2, 2 }, .name = "matrix.weight", .allocator = a, .owns_data = false, .owns_shape = false } };
    const bias_loaded = LoadedWeight{ .tensor = .{ .data = @constCast(std.mem.sliceAsBytes(&bias)), .dtype = .f32, .shape = &.{2}, .name = "norm.bias", .allocator = a, .owns_data = false, .owns_shape = false } };
    for ([_]seq2seq_policy.Seq2seq.Precision{ .f32, .f16 }) |precision| {
        var compute = cuda_compute_mod.CudaCompute.init(a) catch |err| switch (err) {
            error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
            else => return err,
        };
        defer compute.deinit();
        compute.capability_profile = .transformer_seq2seq;
        compute.configureSeq2seqPolicy(.{ .projections = precision }) catch |err| switch (err) {
            error.CudaKernelUnavailable => return error.SkipZigTest,
            else => return err,
        };
        try uploadSeq2seqCudaWeight(&compute, "matrix.weight", &matrix_loaded, precision);
        try uploadSeq2seqCudaWeight(&compute, "norm.bias", &bias_loaded, precision);
        const cb = compute.computeBackend();
        const weight = try cb.getWeight("matrix.weight");
        defer cb.free(weight);
        const offset = try cb.getWeight("norm.bias");
        defer cb.free(offset);
        const stored: *cuda_compute_mod.CudaTensor = @ptrCast(@alignCast(weight));
        const stored_bias: *cuda_compute_mod.CudaTensor = @ptrCast(@alignCast(offset));
        try std.testing.expectEqual(if (precision == .f16) @import("../backends/tensor.zig").DType.f16 else .f32, stored.dtype);
        try std.testing.expectEqual(@import("../backends/tensor.zig").DType.f32, stored_bias.dtype);
        const x = try cb.fromFloat32Shape(&input, &.{ 1, 2 });
        defer cb.free(x);
        const output = try cb.linear(x, weight, offset, 1, 2, 2);
        defer cb.free(output);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        for (actual, 0..) |value, row| {
            var expected = bias[row];
            for (input, 0..) |item, column| {
                const raw = matrix[row * 2 + column];
                const selected: f32 = if (precision == .f16) @floatCast(@as(f16, @floatCast(raw))) else raw;
                expected += selected * item;
            }
            try std.testing.expectApproxEqAbs(expected, value, 1e-5);
        }
        try std.testing.expectError(error.InvalidCudaState, compute.configureSeq2seqPolicy(.{}));
        if (precision == .f16) {
            const before = compute.ctx.device_allocations.snapshot();
            const invalid = [_]f32{ std.math.inf(f32), 1, 2, 3 };
            var invalid_loaded = matrix_loaded;
            invalid_loaded.tensor.data = @constCast(std.mem.sliceAsBytes(&invalid));
            try std.testing.expectError(error.InvalidModelWeights, uploadSeq2seqCudaWeight(&compute, "bad.weight", &invalid_loaded, precision));
            try std.testing.expectEqualDeep(before, compute.ctx.device_allocations.snapshot());
            try std.testing.expect(!compute.resident_weights.contains("bad.weight"));
        }
    }
}

test "CUDA dense seq2seq cold conversion unwinds every metadata OOM before publication" {
    const Probe = struct {
        allocator: std.mem.Allocator,
        uploads: usize = 0,
        fn insertWeightFromLoaded(self: *@This(), key: []const u8, _: *const LoadedWeight) !void {
            self.allocator.free(key);
            return error.UnexpectedUpload;
        }
        fn insertF16WeightFromTensor(self: *@This(), key: []const u8, tensor: *const Tensor) !void {
            defer self.allocator.free(key);
            try std.testing.expectEqual(@import("../backends/tensor.zig").DType.f16, tensor.dtype);
            try std.testing.expectEqualStrings("matrix.weight", key);
            try std.testing.expectEqual(@as(usize, 8), tensor.data.len);
            for (0..4) |index| try std.testing.expectEqual(@as(u16, 0x3c00), std.mem.readInt(u16, tensor.data[index * 2 ..][0..2], .little));
            self.uploads += 1;
        }
        fn run(allocator: std.mem.Allocator) !void {
            var self = @This(){ .allocator = allocator };
            const values = [_]f32{ 1, 1, 1, 1 };
            const loaded = LoadedWeight{ .tensor = .{ .data = @constCast(std.mem.sliceAsBytes(&values)), .dtype = .f32, .shape = &.{ 2, 2 }, .name = "matrix.weight", .allocator = allocator, .owns_data = false, .owns_shape = false } };
            try uploadSeq2seqCudaWeight(&self, "matrix.weight", &loaded, .f16);
            try std.testing.expectEqual(@as(usize, 1), self.uploads);
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
}

test "CUDA reduced cold temporary half upload retries failed SDK wait before returning ownership" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const driver = @import("../ops/cuda/driver.zig");
    const Probe = struct {
        var actual: *const fn (driver.CUstream) callconv(.c) driver.CUresult = undefined;
        var calls: usize = 0;
        fn synchronize(stream: driver.CUstream) callconv(.c) driver.CUresult {
            calls += 1;
            if (calls == 1) return 1;
            return actual(stream);
        }
    };
    const a = std.testing.allocator;
    var compute = cuda_compute_mod.CudaCompute.init(a) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const values = [_]f32{ 1.001, 2.002, 3.003, 4.004 };
    const loaded = LoadedWeight{ .tensor = .{ .data = @constCast(std.mem.sliceAsBytes(&values)), .dtype = .f32, .shape = &.{ 2, 2 }, .name = "matrix.weight", .allocator = a, .owns_data = false, .owns_shape = false } };
    const before = compute.ctx.device_allocations.snapshot();
    Probe.actual = compute.ctx.driver.fns.cuStreamSynchronize;
    Probe.calls = 0;
    compute.ctx.driver.fns.cuStreamSynchronize = Probe.synchronize;
    defer compute.ctx.driver.fns.cuStreamSynchronize = Probe.actual;
    // The injected first SDK wait logs its expected driver failure.
    @import("../test_error_logs.zig").expectErrorLogs(1);
    try std.testing.expectError(error.CudaDriverError, uploadSeq2seqCudaWeight(&compute, "matrix.weight", &loaded, .f16));
    try std.testing.expect(Probe.calls >= 2);
    try std.testing.expect(!compute.resident_weights.contains("matrix.weight"));
    try std.testing.expectEqual(before.live, compute.ctx.device_allocations.snapshot().live);
}

test "CUDA causal transformer profile distinguishes generation from embedding and validates geometry" {
    var manifest = manifest_mod.ModelManifest{ .allocator = std.testing.allocator, .model_type = .generator, .safetensors_path = "weights.safetensors" };
    var cfg = gpt_mod.Config{ .family = .qwen3, .hidden_size = 1024, .num_hidden_layers = 28, .num_attention_heads = 16, .num_key_value_heads = 8, .attention_head_dim = 128, .intermediate_size = 3072, .vocab_size = 151936, .position_encoding = .rope, .norm_type = .rms_norm, .activation = .silu };
    try std.testing.expectEqual(CudaCapabilityProfile.causal_transformer, cudaProfileForArch(.{ .gpt = cfg }, .generic, &manifest).?);
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .classifier, &manifest) == null);
    manifest.model_type = .embedder;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .generic, &manifest) == null);
    manifest.model_type = .generator;
    manifest.safetensors_path = null;
    manifest.gguf_path = "model.gguf";
    try std.testing.expectEqual(CudaCapabilityProfile.causal_transformer, cudaProfileForArch(.{ .gpt = cfg }, .generic, &manifest).?);
    manifest.safetensors_path = "weights.safetensors";
    manifest.gguf_path = null;
    cfg.num_key_value_heads = 3;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .generic, &manifest) == null);
    cfg.num_key_value_heads = 8;
    cfg.attention_head_dim = 127;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .generic, &manifest) == null);
    cfg.attention_head_dim = 128;
    cfg.num_attention_heads = 0;
    try std.testing.expect(cudaProfileForArch(.{ .gpt = cfg }, .generic, &manifest) == null);
}

pub const isGlideProjectionWeight = @import("glide.zig").isProjectionWeight;

const TensorDType = @import("../backends/tensor.zig").DType;

/// Native LoRA and QLoRA merges retain FP16 transformer projections. Other
/// weights follow the publisher BF16 checkpoint storage contract.
pub fn glidePackedDestination(name: []const u8, rank: usize, source: TensorDType) ?TensorDType {
    const projection = isGlideProjectionWeight(name, rank);
    if (source == .f16 and projection) return .f16;
    if (source != .bf16) return null;
    return if (projection) .f16 else if (rank >= 2) .bf16 else .f32;
}

fn uploadPackedMappedQ4Mirrors(compute: *cuda_compute_mod.CudaCompute, uploads: []const CudaResidentUpload) !bool {
    var candidates: std.ArrayList(cuda_compute_mod.CudaCompute.MappedQ4MirrorUpload) = .empty;
    defer candidates.deinit(compute.allocator);
    for (uploads) |upload| {
        const entry: cuda_compute_mod.CudaCompute.MappedQ4MirrorUpload = .{
            .key = upload.key,
            .storage = upload.loaded.quantized_storage orelse continue,
        };
        if (compute.canPackMappedQ4Mirror(entry)) try candidates.append(compute.allocator, entry);
    }
    return compute.tryUploadPackedMappedQ4Mirrors(candidates.items);
}

fn uploadPackedGlideWeights(compute: *cuda_compute_mod.CudaCompute, uploads: []const CudaResidentUpload, preserve_bf16: bool, io: ?std.Io) !bool {
    const plan = try compute.allocator.alloc(cuda_compute_mod.CudaCompute.Bf16WeightUpload, uploads.len);
    defer compute.allocator.free(plan);
    for (uploads, plan) |upload, *entry| {
        const weight = upload.loaded;
        if (weight.quantized or weight.quantized_storage != null) return false;
        const dtype = glidePackedDestination(upload.key, weight.tensor.shape.len, weight.tensor.dtype) orelse return false;
        if (preserve_bf16 and weight.tensor.dtype != .bf16) return error.IncompatibleGlidePrecision;
        entry.* = .{ .key = upload.key, .tensor = &weight.tensor, .dtype = if (preserve_bf16 and dtype == .f16) .bf16 else dtype };
    }
    return compute.tryUploadPackedBf16WeightsWithIo(plan, io) catch |err| switch (err) {
        error.NonFiniteWeight => error.UnsupportedGlideCheckpoint,
        else => err,
    };
}

fn uploadGlideCudaWeight(compute: *cuda_compute_mod.CudaCompute, name: []const u8, loaded: *const LoadedWeight, mixed: bool, preserve_bf16: bool) !void {
    var transferred = false;
    errdefer if (!transferred) compute.allocator.free(name);
    if (loaded.quantized or loaded.quantized_storage != null) return error.UnsupportedGlideCheckpoint;
    if (preserve_bf16 and loaded.tensor.dtype != .bf16) return error.IncompatibleGlidePrecision;
    const projection = mixed and !preserve_bf16 and isGlideProjectionWeight(name, loaded.tensor.shape.len);
    if (mixed and !projection and loaded.tensor.shape.len >= 2 and loaded.tensor.dtype == .bf16) {
        transferred = true;
        return compute.insertGlideWeightFromTensor(name, &loaded.tensor);
    }
    if (projection and loaded.tensor.dtype == .f16) {
        const count = try loaded.tensor.denseElementCount();
        if (loaded.tensor.data.len != try std.math.mul(usize, count, 2)) return error.InvalidShape;
        for (0..count) |i| {
            const bits = std.mem.readInt(u16, loaded.tensor.data[2 * i ..][0..2], .little);
            if (!std.math.isFinite(@as(f16, @bitCast(bits)))) return error.UnsupportedGlideCheckpoint;
        }
        transferred = true;
        return compute.insertGlideWeightFromTensor(name, &loaded.tensor);
    }
    if (projection and loaded.tensor.dtype == .bf16) {
        const count = try loaded.tensor.denseElementCount();
        if (loaded.tensor.data.len != try std.math.mul(usize, count, 2)) return error.InvalidShape;
        const half = try compute.allocator.alloc(f16, count);
        defer compute.allocator.free(half);
        try narrowGlideBf16Projection(loaded.tensor.data, half);
        var tensor = loaded.tensor;
        tensor.dtype = .f16;
        tensor.data = std.mem.sliceAsBytes(half);
        tensor.mmap_source_bytes = null;
        transferred = true;
        return compute.insertGlideWeightFromTensor(name, &tensor);
    }
    var converted = try @import("weight_source.zig").denseF32View(compute.allocator, &loaded.tensor);
    defer converted.deinit();
    if (!projection) {
        transferred = true;
        return compute.insertGlideWeightFromTensor(name, &converted);
    }
    const values = converted.asFloat32();
    const half = try compute.allocator.alloc(f16, values.len);
    defer compute.allocator.free(half);
    for (values, half) |value, *dest| {
        dest.* = @floatCast(value);
        if (!std.math.isFinite(dest.*)) return error.UnsupportedGlideCheckpoint;
    }
    var tensor = converted;
    tensor.dtype = .f16;
    tensor.data = std.mem.sliceAsBytes(half);
    transferred = true;
    return compute.insertGlideWeightFromTensor(name, &tensor);
}

// Convert directly into the fallback upload so the largest projection does
// not require an additional full FP32 host matrix on unified-memory devices.
fn narrowGlideBf16Projection(raw: []const u8, half: []f16) !void {
    for (half, 0..) |*dest, i| {
        const bits = std.mem.readInt(u16, raw[2 * i ..][0..2], .little);
        // 0x4780 is BF16 65536, the first BF16 magnitude outside finite F16.
        if (bits & 0x7fff >= 0x4780) return error.UnsupportedGlideCheckpoint;
        const value: f32 = @bitCast(@as(u32, bits) << 16);
        dest.* = @floatCast(value);
    }
}

test "GLiDE CUDA fallback projection narrows unaligned BF16 bytes without an FP32 matrix" {
    const a = std.testing.allocator;
    const unaligned = try a.alloc(u8, 1 + 258 * 2);
    defer a.free(unaligned);
    var half: [258]f16 = undefined;
    @memset(unaligned, 0);
    for ([_]u16{ 0x3f80, 0xc020, 0x477f }, 0..) |input, i| {
        std.mem.writeInt(u16, unaligned[1 + 2 * (255 + i) ..][0..2], input, .little);
    }
    try narrowGlideBf16Projection(unaligned[1..], &half);
    try std.testing.expectEqualSlices(f16, &.{ 1, -2.5, 65280 }, half[255..]);
    for ([_]u16{ 0x4780, 0xc780, 0x7f80, 0x7fc0 }) |invalid| {
        std.mem.writeInt(u16, unaligned[1..3], invalid, .little);
        try std.testing.expectError(error.UnsupportedGlideCheckpoint, narrowGlideBf16Projection(unaligned[1..], &half));
    }
}

test "GLiDE CUDA compact projections recognize encoder and wrapped decoder names" {
    try std.testing.expect(isGlideProjectionWeight("model.layers.0.mlp.Wi.weight", 2));
    try std.testing.expect(isGlideProjectionWeight("model.language_model.layers.0.linear_attn.in_proj_qkv.weight", 2));
    try std.testing.expect(!isGlideProjectionWeight("model.language_model.layers.0.linear_attn.conv1d.weight", 3));
    try std.testing.expect(!isGlideProjectionWeight("model.language_model.layers.0.input_layernorm.weight", 1));
    try std.testing.expect(!isGlideProjectionWeight("model.language_model.embed_tokens.weight", 2));
    try std.testing.expect(!isGlideProjectionWeight("glide_readout.weight", 2));
    const merged = "model.language_model.layers.63.mlp.down_proj.weight";
    try std.testing.expectEqual(@as(?TensorDType, .f16), glidePackedDestination(merged, 2, .bf16));
    try std.testing.expectEqual(@as(?TensorDType, .f16), glidePackedDestination(merged, 2, .f16));
    try std.testing.expect(glidePackedDestination(merged, 2, .f32) == null);
    try std.testing.expect(glidePackedDestination("model.language_model.norm.weight", 1, .f16) == null);
}

fn a4bPartitionedDecode(a4b: bool, compute_major: i32, compute_minor: i32, configured: ?bool) bool {
    return a4b and compute_major == 12 and compute_minor == 1 and (configured orelse true);
}

test "A4B decode attention is partitioned by key range on the GB10 unless it is switched off" {
    try std.testing.expect(a4bPartitionedDecode(true, 12, 1, null));
    try std.testing.expect(a4bPartitionedDecode(true, 12, 1, true));
    try std.testing.expect(!a4bPartitionedDecode(true, 12, 1, false));
    try std.testing.expect(!a4bPartitionedDecode(true, 8, 9, null));
    try std.testing.expect(!a4bPartitionedDecode(false, 12, 1, true));
}
