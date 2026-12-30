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

//! Artifact-derived load/admission geometry. This layer describes tokenizer,
//! representation, persistent-weight and temporary preparation requirements;
//! serving owns eviction, admission leases, publication and cancellation lanes.
const PublishedArtifacts = @import("../registry/published_artifacts.zig").PublishedArtifacts;
const ModelSource = @import("model_source.zig").ModelSource;
const tokenizer_loader = @import("tokenizer_loader.zig");
const std = @import("std");
const backends = @import("../backends/backends.zig");
const manifest_mod = @import("manifest.zig");
const gliner_specialty = @import("gliner_specialty_qualification.zig");
const c_file = @import("../util/c_file.zig");
const gguf_format = @import("../gguf/format.zig");
const session_factory = @import("../architectures/session_factory.zig");
const backend_contracts = @import("../graph/backend_contracts.zig");
const metal_runtime = @import("../backends/metal_runtime.zig");
const runtime = @import("../runtime/root.zig");
fn manifestHasNativeAssets(man: manifest_mod.ModelManifest) bool {
    return man.nativeWeightArtifactKind() != null;
}

pub const ModelLoadAdmissionPlan = struct {
    /// Maximum simultaneous bytes while parsing/importing/repacking.
    peak: runtime.tier.memory.AdmissionAmounts,
    mapped_host_weight_bytes: usize = 0,
    /// Optional coherent CUDA file-backed BF16 source. The selected plan
    /// reclassifies the exact banks under the lifetime of the model lease.
    bf16_source_bytes: usize = 0,
    bf16_source_pages: usize = 0,
    bf16_host_funded: bool = false,
    /// Bytes retained by the completed backend session.
    resident: runtime.tier.memory.AdmissionAmounts,
    /// Minimum serving envelope justified by the same resolved load plan.
    /// Operator overrides are applied after this floor.
    limit_floor: runtime.tier.memory.Limits = .{},
    /// CUDA A4B serving excludes temporary GGUF staging and reuses the
    /// resident KV/scratch reservation through a bounded session sub-ledger.
    serving_floor: ?runtime.tier.memory.Limits = null,
    /// Optional default CUDA mirrors, disjoint from the mandatory artifact.
    /// Explicit operator requests never receive a compatibility fallback.
    optional_cuda_peak_weight_bytes: usize = 0,
    optional_cuda_resident_weight_bytes: usize = 0,
    /// The automatic CUDA plan needs no mirror bytes: its projections read
    /// the quantized weights, so admission cannot withhold it.
    automatic_cuda_plan_unfunded: bool = false,

    pub fn mappedBf16Plan(self: @This()) !@This() {
        var mapped = self;
        mapped.peak.host_weight_bytes = try std.math.add(usize, self.peak.host_weight_bytes, self.bf16_source_pages);
        mapped.resident.host_weight_bytes = try std.math.add(usize, self.resident.host_weight_bytes, self.bf16_source_pages);
        mapped.peak.backend_weight_bytes = try std.math.sub(usize, self.peak.backend_weight_bytes, self.bf16_source_bytes);
        mapped.resident.backend_weight_bytes = try std.math.sub(usize, self.resident.backend_weight_bytes, self.bf16_source_bytes);
        mapped.bf16_host_funded = true;
        return mapped;
    }

    pub fn withoutOptionalCudaMirrors(self: @This()) @This() {
        var mandatory = self;
        mandatory.peak.backend_weight_bytes -= self.optional_cuda_peak_weight_bytes;
        mandatory.resident.backend_weight_bytes -= self.optional_cuda_resident_weight_bytes;
        mandatory.optional_cuda_peak_weight_bytes = 0;
        mandatory.optional_cuda_resident_weight_bytes = 0;
        return mandatory;
    }
};

pub fn modelRunWorkspaceAllowance(weight_bytes: usize) usize {
    const min_workspace = 16 * 1024 * 1024;
    const max_workspace = 1024 * 1024 * 1024;
    return std.math.clamp(weight_bytes / 8, min_workspace, max_workspace);
}

pub const TokenizerArtifactKind = enum {
    huggingface,
    sentencepiece,
    wordpiece,
};

pub const tokenizer_fixed_resident_bytes = 16 * 1024 * 1024;

pub const tokenizer_fixed_peak_bytes = 24 * 1024 * 1024;

pub fn checkedScaledBytes(base: usize, multiplier: usize, fixed: usize) !usize {
    return std.math.add(
        usize,
        std.math.mul(usize, base, multiplier) catch
            return error.ResourceLimitExceeded,
        fixed,
    ) catch return error.ResourceLimitExceeded;
}

pub fn tokenizerAdmissionPlan(encoded_bytes: usize, kind: TokenizerArtifactKind) !ModelLoadAdmissionPlan {
    const factors: struct { resident: usize, peak: usize } = switch (kind) {
        .huggingface => .{ .resident = 10, .peak = 13 },
        .wordpiece => .{ .resident = 7, .peak = 9 },
        // Keep the published matcher while constructing the replacement and
        // its batched token journal; both belong to the construction peak.
        .sentencepiece => .{ .resident = 5, .peak = 10 },
    };
    return .{
        .peak = .{
            .host_weight_bytes = try checkedScaledBytes(
                encoded_bytes,
                factors.peak,
                tokenizer_fixed_peak_bytes,
            ),
        },
        .resident = .{
            .host_weight_bytes = try checkedScaledBytes(
                encoded_bytes,
                factors.resident,
                tokenizer_fixed_resident_bytes,
            ),
        },
    };
}

pub fn tokenizerFileAdmissionPlan(
    allocator: std.mem.Allocator,
    path: []const u8,
    kind: TokenizerArtifactKind,
) !ModelLoadAdmissionPlan {
    const encoded_u64 = try c_file.fileSize(allocator, path);
    const encoded = std.math.cast(usize, encoded_u64) orelse
        return error.ResourceLimitExceeded;
    return tokenizerAdmissionPlan(encoded, kind);
}

pub fn tokenizerLoadAdmissionPlan(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    man: *const manifest_mod.ModelManifest,
    tokenizer_type: manifest_mod.TokenizerType,
) !ModelLoadAdmissionPlan {
    return tokenizerLoadAdmissionPlanWithArtifacts(allocator, model_dir, man, tokenizer_type, null);
}

pub fn tokenizerLoadAdmissionPlanWithArtifacts(
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    man: *const manifest_mod.ModelManifest,
    tokenizer_type: manifest_mod.TokenizerType,
    artifacts: ?*PublishedArtifacts,
) !ModelLoadAdmissionPlan {
    var sentencepiece_sidecar_bytes: usize = 0;
    // Admission and loading must inspect the same catalog-selected artifacts,
    // including export-local vocabularies and root metadata fallbacks.
    if (tokenizer_type == .huggingface) {
        if (man.tokenizer_json_path) |path| return tokenizerFileAdmissionPlan(allocator, path, .huggingface);
        if (man.vocab_txt_path) |path| {
            var encoded: usize = 0;
            for ([_]?[]const u8{ path, man.tokenizer_config_path, man.special_tokens_map_path }) |candidate| {
                if (candidate) |selected| {
                    const size = std.math.cast(usize, try c_file.fileSize(allocator, selected)) orelse return error.ResourceLimitExceeded;
                    encoded = std.math.add(usize, encoded, size) catch return error.ResourceLimitExceeded;
                }
            }
            return tokenizerAdmissionPlan(encoded, .wordpiece);
        }
    } else {
        var encoded: usize = 0;
        var found_sentencepiece = false;
        const sidecars = [_][]const u8{
            "tokenizer.model",
            "tokenizer.json",
            "added_tokens.json",
        };
        for (sidecars) |name| {
            const path = if (artifacts) |source|
                (try source.resolve(name)) orelse continue
            else
                try std.fs.path.join(allocator, &.{ model_dir, name });
            defer allocator.free(path);
            if (artifacts == null and !c_file.fileExists(allocator, path)) continue;
            const size = std.math.cast(
                usize,
                try c_file.fileSize(allocator, path),
            ) orelse return error.ResourceLimitExceeded;
            encoded = std.math.add(usize, encoded, size) catch
                return error.ResourceLimitExceeded;
            if (std.mem.eql(u8, name, "tokenizer.model")) {
                found_sentencepiece = true;
            }
        }
        if (found_sentencepiece) {
            return tokenizerAdmissionPlan(encoded, .sentencepiece);
        }
        sentencepiece_sidecar_bytes = encoded;
    }
    if (man.gguf_path) |path| {
        if (artifacts) |source| try source.verifyPath(path);
        var region = try c_file.MmapRegion.init(allocator, path);
        // Tokenizer admission reads the header just before model loading.
        // Closing this view must preserve the checkpoint payload cache.
        region.preserveFileCacheOnDeinit();
        defer region.deinit();
        const encoded = try gguf_format.encodedMetadataBytesWithPrefix(
            region.data,
            "tokenizer.",
        );
        if (encoded == 0) return error.NoTokenizerFound;
        var plan = try tokenizerAdmissionPlan(
            std.math.add(usize, encoded, sentencepiece_sidecar_bytes) catch return error.ResourceLimitExceeded,
            if (tokenizer_type == .huggingface)
                .huggingface
            else
                .sentencepiece,
        );
        // The tokenizer loader currently parses the complete GGUF metadata and
        // tensor-info header before extracting tokenizer arrays. Account for
        // those temporary copied keys/names/dimensions in the construction peak.
        const header_bytes = try gguf_format.encodedHeaderBytes(region.data);
        if (header_bytes < encoded) return error.InvalidTokenizerMetadata;
        const non_tokenizer_header = header_bytes - encoded;
        plan.peak.host_weight_bytes = std.math.add(
            usize,
            plan.peak.host_weight_bytes,
            std.math.mul(usize, non_tokenizer_header, 3) catch
                return error.ResourceLimitExceeded,
        ) catch return error.ResourceLimitExceeded;
        return plan;
    }
    return error.NoTokenizerFound;
}

pub const ComponentArtifactEstimate = union(enum) {
    disabled,
    onnx: usize,
    native: *const manifest_mod.ModelManifest,

    pub fn init(allocator: std.mem.Allocator, source: ModelSource) !ComponentArtifactEstimate {
        if (source.kind == .onnx) {
            var artifacts = try backends.imported_onnx_session.inspectArtifactSetWithReader(
                allocator,
                source.path,
                source.external_base_dir,
                source.external_reader,
            );
            defer artifacts.deinit();
            return .{ .onnx = artifacts.encoded_bytes };
        }

        // Native sessions accept directories as well as direct GGUF paths.
        // Loading the manifest is essential here: a directory's stat size only
        // describes its entries and bears no relation to resident model bytes.
        return .{ .native = source.manifest orelse return error.NoModelFileFound };
    }

    pub fn deinit(self: *ComponentArtifactEstimate) void {
        self.* = .disabled;
    }

    pub fn encodedBytes(self: *const ComponentArtifactEstimate) !usize {
        return switch (self.*) {
            .disabled => 0,
            .onnx => |bytes| bytes,
            .native => |man| estimateModelArtifactBytes(man.*),
        };
    }

    pub fn extraBackendResidentAmounts(
        self: *const ComponentArtifactEstimate,
        backend: backends.BackendType,
    ) runtime.tier.memory.AdmissionAmounts {
        if (backend == .cuda) return switch (self.*) {
            .native => |man| cudaDecideQ8MirrorAdmission(man.*),
            .disabled, .onnx => .{},
        };
        if (backend != .metal) return .{};
        return switch (self.*) {
            .native => |man| session_factory.metalDebertaFastPathAdmissionAmounts(man.*),
            .disabled, .onnx => .{},
        };
    }
};

pub fn addArtifactBytes(total: *usize, allocator: std.mem.Allocator, maybe_path: ?[]const u8) !void {
    const path = maybe_path orelse return;
    const size = if (std.mem.endsWith(u8, path, ".onnx")) blk: {
        var artifacts = try backends.imported_onnx_session.inspectArtifactSet(allocator, path);
        defer artifacts.deinit();
        break :blk artifacts.encoded_bytes;
    } else std.math.cast(usize, try c_file.fileSize(allocator, path)) orelse
        return error.ResourceLimitExceeded;
    total.* = std.math.add(usize, total.*, size) catch return error.ResourceLimitExceeded;
}

pub fn estimateModelArtifactBytes(man: manifest_mod.ModelManifest) !usize {
    var total: usize = 0;
    const uses_native_weights = manifestHasNativeAssets(man);
    if (uses_native_weights) {
        const native_weight_bytes = std.math.cast(
            usize,
            try session_factory.estimateNativeWeightBytes(man.allocator, man),
        ) orelse return error.ResourceLimitExceeded;
        total = std.math.add(usize, total, native_weight_bytes) catch
            return error.ResourceLimitExceeded;
    } else {
        if (man.onnx_path) |path| {
            var artifacts = try backends.imported_onnx_session.inspectArtifactSetWithBase(man.allocator, path, if (man.onnx_logical_path) |logical| std.fs.path.dirname(logical) else null);
            defer artifacts.deinit();
            total = artifacts.encoded_bytes;
        }
    }

    if (total == 0) return error.NoModelFileFound;
    return total;
}

pub fn estimateModelLoadAdmission(
    model_path: []const u8,
    man: manifest_mod.ModelManifest,
    backend_runtime: backends.BackendRuntime,
    a4b_request: ?backend_contracts.A4bInferenceRequest,
    laya_packed: bool,
) !ModelLoadAdmissionPlan {
    const base = try estimateBaseModelLoadAdmission(model_path, man, backend_runtime, a4b_request, laya_packed);
    return withNativeAuxiliaryAdmission(man, backend_runtime.backend, base);
}

pub fn a4bGpuModelLoadAdmission(
    config: backend_contracts.A4bInferenceConfig,
    encoded_artifact_bytes: usize,
    backend: backends.BackendType,
) ModelLoadAdmissionPlan {
    const budget: usize = @intCast(config.memory_budget_bytes);
    const kv: usize = @intCast(config.kv_budget_bytes);
    const scratch: usize = @intCast(config.safety_reserve_bytes);
    const weights = budget -| kv -| scratch;
    const resident = runtime.tier.memory.AdmissionAmounts{
        .backend_weight_bytes = weights,
        .backend_kv_bytes = kv,
        .backend_scratch_bytes = scratch,
    };
    var peak = resident;
    // CUDA constructs a temporary native GGUF session while uploading its
    // resident representation. Metal maps the encoded artifact directly and
    // does not retain a second host copy.
    if (backend == .cuda) peak.host_weight_bytes = encoded_artifact_bytes;
    const host_staging = if (backend == .cuda) encoded_artifact_bytes else 0;
    return .{
        .peak = peak,
        .resident = resident,
        .limit_floor = .{
            .host_limit_bytes = host_staging,
            .backend_limit_bytes = budget,
            .combined_limit_bytes = budget +| host_staging,
            .kv_limit_bytes = kv,
            .scratch_limit_bytes = scratch,
        },
        .serving_floor = if (backend == .cuda) .{
            .backend_limit_bytes = budget,
            .combined_limit_bytes = budget,
            .kv_limit_bytes = kv,
            .scratch_limit_bytes = scratch,
        } else null,
    };
}

/// A resident Metal decoder keeps its projector's prepared linear slots on
/// the model's provider for the model's lifetime. Their device copies are
/// outside the decoder's own envelope, so the load lease and the serving
/// floor grow by the projector's bytes; media requests then charge no device
/// weights of their own (`model_manager.projectorRunAdmissionAmounts`).
pub fn withMetalProjectorSlotAdmission(plan: ModelLoadAdmissionPlan, projector_bytes: usize) !ModelLoadAdmissionPlan {
    var result = plan;
    const slots = runtime.tier.memory.AdmissionAmounts{ .backend_weight_bytes = projector_bytes };
    result.resident = try result.resident.merge(slots);
    result.peak = try result.peak.merge(slots);
    result.limit_floor.backend_limit_bytes = try std.math.add(usize, result.limit_floor.backend_limit_bytes, projector_bytes);
    result.limit_floor.combined_limit_bytes = try std.math.add(usize, result.limit_floor.combined_limit_bytes, projector_bytes);
    return result;
}

pub fn onnxModelLoadAdmission(
    weights: usize,
    backend_runtime: backends.BackendRuntime,
) !ModelLoadAdmissionPlan {
    return switch (backend_runtime.backend) {
        .metal, .cuda => .{
            .peak = .{
                // The importer retains encoded host bytes while constructing device
                // parameters and graph metadata.
                .backend_weight_bytes = weights,
                .host_weight_bytes = weights,
            },
            .resident = .{ .backend_weight_bytes = weights },
        },
        .native, .wasm => .{
            .peak = .{
                // The current ONNX path reads the encoded protobuf and then owns the
                // converted parameter storage, so reserve both copies.
                .host_weight_bytes = std.math.mul(usize, weights, 2) catch
                    return error.ResourceLimitExceeded,
            },
            .resident = .{ .host_weight_bytes = weights },
        },
        .pjrt => return error.UnsupportedBackend,
    };
}

/// Provider operands are shared across shape specializations. GPU policy
/// reserves the whole bounded provider arena, including its internal workspace;
/// host conversion needs at most one additional largest operand at a time.
pub fn pjrtModelLoadAdmission(encoded: usize, represented: usize, largest: usize, policy: ?session_factory.PjrtSessionOptions.MemoryPolicy) !ModelLoadAdmissionPlan {
    return pjrtModelLoadAdmissionWithAliases(encoded, represented, largest, 0, policy);
}

pub fn pjrtModelLoadAdmissionWithAliases(encoded: usize, represented: usize, largest: usize, mapped_aliases: usize, policy: ?session_factory.PjrtSessionOptions.MemoryPolicy) !ModelLoadAdmissionPlan {
    const independent_host = std.math.sub(usize, represented, mapped_aliases) catch return error.ResourceLimitExceeded;
    const source = std.math.add(usize, encoded, independent_host) catch return error.ResourceLimitExceeded;
    var host = source;
    var backend: usize = 0;
    if (policy != null and policy.? == .cuda) {
        const cuda = policy.?.cuda;
        if (cuda.capacity_bytes == 0 or cuda.capacity_bytes > cuda.device_bytes) return error.InvalidPjrtMemoryPolicy;
        if (represented > cuda.capacity_bytes) return error.MemoryBudgetExceeded;
        backend = cuda.capacity_bytes;
    } else host = std.math.add(usize, host, represented) catch return error.ResourceLimitExceeded;
    return .{
        .peak = .{ .host_weight_bytes = std.math.add(usize, host, largest) catch return error.ResourceLimitExceeded, .backend_weight_bytes = backend },
        .resident = .{ .host_weight_bytes = host, .backend_weight_bytes = backend },
    };
}

fn pjrtArtifactLoadAdmission(man: manifest_mod.ModelManifest, policy: ?session_factory.PjrtSessionOptions.MemoryPolicy) !ModelLoadAdmissionPlan {
    const store = try @import("tensor_store.zig").openFromManifest(man.allocator, man);
    defer {
        store.preserveFileCacheOnDeinit();
        store.deinit();
    }
    const footprint = try store.float32Footprint(man.allocator);
    const Encoded = struct {
        bytes: usize = 0,
        fn visit(raw: *anyopaque, bytes: []const u8, class: @import("../execution/storage_inventory.zig").Class) !void {
            if (class != .mapped_file) return;
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.bytes = std.math.add(usize, self.bytes, bytes.len) catch return error.ResourceLimitExceeded;
        }
    };
    var encoded = Encoded{};
    if (!try store.visitStorageSpans(.{ .ptr = &encoded, .visit_fn = Encoded.visit })) return error.UnsupportedTensorStore;
    var aliases: usize = 0;
    if (man.source_root) |root| {
        const arch = try @import("../architectures/model_definition.zig").detectArchitectureWithGgufFile(man.allocator, root, man, store.ggufFile());
        if (@import("host_weights.zig").preservesMappedF32(arch, man)) aliases = footprint.mapped_f32_alias_bytes;
    }
    return pjrtModelLoadAdmissionWithAliases(encoded.bytes, footprint.bytes, footprint.largest_tensor_bytes, aliases, policy);
}

test "PJRT admission charges shared operands once and the bounded CUDA arena" {
    const cpu = try pjrtModelLoadAdmission(100, 400, 160, .cpu);
    try std.testing.expectEqual(@as(usize, 900), cpu.resident.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 1060), cpu.peak.host_weight_bytes);
    const gpu = try pjrtModelLoadAdmission(100, 400, 160, .{ .cuda = .{ .capacity_bytes = 1024, .device_bytes = 4096 } });
    try std.testing.expectEqual(@as(usize, 500), gpu.resident.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 660), gpu.peak.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 1024), gpu.resident.backend_weight_bytes);
    try std.testing.expectError(error.MemoryBudgetExceeded, pjrtModelLoadAdmission(100, 1025, 160, .{ .cuda = .{ .capacity_bytes = 1024, .device_bytes = 4096 } }));
    try std.testing.expectError(error.ResourceLimitExceeded, pjrtModelLoadAdmission(std.math.maxInt(usize), 1, 1, .cpu));
}

test "PJRT admission credits only proven mapped F32 host aliases" {
    const cpu = try pjrtModelLoadAdmissionWithAliases(400, 400, 160, 400, .cpu);
    try std.testing.expectEqual(@as(usize, 800), cpu.resident.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 960), cpu.peak.host_weight_bytes);
    const gpu = try pjrtModelLoadAdmissionWithAliases(400, 400, 160, 400, .{ .cuda = .{ .capacity_bytes = 1024, .device_bytes = 4096 } });
    try std.testing.expectEqual(@as(usize, 400), gpu.resident.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 560), gpu.peak.host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 1024), gpu.resident.backend_weight_bytes);
    const mixed = try pjrtModelLoadAdmissionWithAliases(400, 600, 160, 400, .cpu);
    try std.testing.expectEqual(@as(usize, 1200), mixed.resident.host_weight_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, pjrtModelLoadAdmissionWithAliases(400, 400, 160, 401, .cpu));
    try std.testing.expectError(error.MemoryBudgetExceeded, pjrtModelLoadAdmissionWithAliases(400, 400, 160, 400, .{ .cuda = .{ .capacity_bytes = 399, .device_bytes = 4096 } }));
}

pub fn nativeModelLoadAdmission(
    weights: usize,
    backend: backends.BackendType,
    extra_backend_resident: runtime.tier.memory.AdmissionAmounts,
) !ModelLoadAdmissionPlan {
    return switch (backend) {
        .metal => blk: {
            const encoded_resident = try session_factory.estimateBackendWeightResidencyBytes(.metal, weights);
            var resident = extra_backend_resident;
            resident.backend_weight_bytes = std.math.add(
                usize,
                encoded_resident,
                resident.backend_weight_bytes,
            ) catch return error.ResourceLimitExceeded;
            var peak = resident;
            peak.host_weight_bytes = weights / 4;
            break :blk .{
                // Device weights plus persistent architecture caches, bounded
                // graph-plan scratch, and conservative host import staging.
                .peak = peak,
                .resident = resident,
            };
        },
        .cuda => .{
            .peak = .{
                // CUDA construction currently builds a complete native session first,
                // then uploads every resident weight before releasing the native copy.
                .backend_weight_bytes = std.math.add(usize, try session_factory.estimateBackendWeightResidencyBytes(.cuda, weights), extra_backend_resident.backend_weight_bytes) catch return error.ResourceLimitExceeded,
                .host_weight_bytes = weights,
            },
            .resident = .{
                .backend_weight_bytes = std.math.add(usize, try session_factory.estimateBackendWeightResidencyBytes(.cuda, weights), extra_backend_resident.backend_weight_bytes) catch return error.ResourceLimitExceeded,
            },
        },
        .native, .wasm => .{
            .peak = .{
                // Native import may retain a source mapping while materializing or
                // repacking resident weights.
                .host_weight_bytes = std.math.add(usize, weights, weights / 4) catch
                    return error.ResourceLimitExceeded,
            },
            .resident = .{ .host_weight_bytes = weights },
        },
        .pjrt => return error.UnsupportedBackend,
    };
}

pub fn qwenEmbeddingAdmissionConfig(
    backend: backends.BackendType,
    man: ?*const manifest_mod.ModelManifest,
    config: ?@import("../architectures/gpt.zig").Config,
) ?@import("../architectures/gpt.zig").Config {
    if (backend != .metal) return null;
    const manifest = man orelse return null;
    if (manifest.model_type != .embedder or !manifest.isLastTokenDecoderEmbedder()) return null;
    const cfg = config orelse return null;
    if (!@import("../architectures/gpt.zig").denseQwen3PrefillEligible(cfg)) return null;
    return cfg;
}

pub fn sessionRunAdmissionModelProfile(
    backend_runtime: backends.BackendRuntime,
    man: ?*const manifest_mod.ModelManifest,
    config: ?@import("../architectures/gpt.zig").Config,
) @import("../backends/session.zig").RunAdmission.ModelProfile {
    const manifest = man orelse return .{};
    const qwen_cfg = qwenEmbeddingAdmissionConfig(backend_runtime.backend, man, config);
    return .{
        .hidden_size = manifest.hidden_size,
        .intermediate_size = manifest.intermediate_size,
        .attention_heads = manifest.num_attention_heads,
        .embedding_gemma2_cuda = manifest.embedding_style == .embedding_gemma2 and backend_runtime.backend == .cuda,
        .qwen_dense_workspace = qwen_cfg != null,
        .query_width = if (qwen_cfg) |cfg| @as(usize, cfg.num_attention_heads) * cfg.headDim() else 0,
        .kv_width = if (qwen_cfg) |cfg| @as(usize, cfg.effectiveKVHeads()) * cfg.headDim() else 0,
    };
}

pub fn admissionBackendClassForRuntime(
    backend_runtime: backends.BackendRuntime,
) runtime.tier.memory.BackendClass {
    return if (backend_runtime.usesGpuHostedSession()) .gpu else .cpu;
}

/// CUDA PJRT buffers and temporary allocations live inside the bounded arena
/// already charged to model residency. Request IO remains separate host storage.
fn hasReservedPjrtArena(backend_runtime: backends.BackendRuntime, resident: runtime.tier.memory.AdmissionAmounts) bool {
    if (backend_runtime.backend != .pjrt) return false;
    const policy = backend_runtime.pjrt_memory_policy orelse return false;
    return policy == .cuda and policy.cuda.capacity_bytes != 0 and resident.backend_weight_bytes >= policy.cuda.capacity_bytes;
}

test "PJRT admission credits only a fully reserved CUDA provider arena" {
    const gpu = backends.BackendRuntime{ .backend = .pjrt, .pjrt_memory_policy = .{ .cuda = .{ .capacity_bytes = 1024, .device_bytes = 4096 } } };
    try std.testing.expect(hasReservedPjrtArena(gpu, .{ .backend_weight_bytes = 1024 }));
    try std.testing.expect(!hasReservedPjrtArena(gpu, .{ .backend_weight_bytes = 1023 }));
    try std.testing.expect(!hasReservedPjrtArena(.{ .backend = .pjrt, .pjrt_memory_policy = .cpu }, .{ .backend_weight_bytes = 1024 }));
    try std.testing.expect(!hasReservedPjrtArena(.{ .backend = .pjrt }, .{ .backend_weight_bytes = 1024 }));
    try std.testing.expect(!hasReservedPjrtArena(.{ .backend = .cuda, .pjrt_memory_policy = gpu.pjrt_memory_policy }, .{ .backend_weight_bytes = 1024 }));
}

pub fn attachSessionRunAdmission(
    allocator: std.mem.Allocator,
    session: *backends.Session,
    controller: *runtime.tier.memory.AdmissionController,
    backend_runtime: backends.BackendRuntime,
    limits: runtime.tier.memory.Limits,
    resident: runtime.tier.memory.AdmissionAmounts,
    man: ?*const manifest_mod.ModelManifest,
) !void {
    const backend_class = admissionBackendClassForRuntime(backend_runtime);
    try session_factory.configureSharedCacheAdmissionForSession(
        session.*,
        allocator,
        controller,
        backend_class,
        limits,
        resident,
    );
    const weight_bytes = std.math.add(
        usize,
        resident.host_weight_bytes,
        resident.backend_weight_bytes,
    ) catch std.math.maxInt(usize);
    const qwen_cfg = if (backend_runtime.backend == .metal and
        metal_runtime.appleSimdgroupFeatureEnabled("ANTFLY_METAL_ENABLE_QWEN3_EMBED_BATCHING", true))
        session_factory.getGptConfig(session.*)
    else
        null;
    session.run_admission = .{
        .controller = controller,
        .backend_class = backend_class,
        .limits = limits,
        .static_workspace_bytes = modelRunWorkspaceAllowance(weight_bytes),
        .static_workspace_kind = .estimate,
        .backend_workspace_reserved = hasReservedPjrtArena(backend_runtime, resident),
        .required_residency = resident,
        .model_profile = sessionRunAdmissionModelProfile(backend_runtime, man, qwen_cfg),
    };
}

test "SentencePiece sidecar admission includes overlays when the base vocabulary is in GGUF" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    var layout = try @import("../gguf/writer.zig").buildLayout(a, &.{.{ .key = "tokenizer.ggml.model", .value = .{ .string = "llama" } }}, &.{});
    defer layout.deinit(a);
    const data = try a.alloc(u8, std.mem.alignForward(usize, layout.header_bytes.len, 32));
    defer a.free(data);
    @memset(data, 0);
    @memcpy(data[0..layout.header_bytes.len], layout.header_bytes);
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "tokenizer.gguf", .data = data });
    const root = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..] });
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "tokenizer.gguf" });
    defer a.free(path);
    const man = manifest_mod.ModelManifest{ .allocator = a, .gguf_path = path };
    const without = try tokenizerLoadAdmissionPlan(a, root, &man, .sentencepiece);
    const overlay = "{\"added_tokens\":[{\"content\":\"<control>\",\"id\":11}]}";
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "tokenizer.json", .data = overlay });
    const with = try tokenizerLoadAdmissionPlan(a, root, &man, .sentencepiece);
    try std.testing.expect(with.peak.host_weight_bytes >= without.peak.host_weight_bytes + overlay.len);
    try std.testing.expect(with.resident.host_weight_bytes >= without.resident.host_weight_bytes + overlay.len);
}

/// Exact F32 specialty mappings remain resident while Metal mirrors borrow them.
/// Size is a prefilter; construction still authenticates the complete digest.
pub fn metalQualifiedSpecialtyF32HostSourceBytes(
    man: manifest_mod.ModelManifest,
    artifact_bytes: usize,
) usize {
    const declared = man.gliner_specialty_profile orelse return 0;
    const artifact_kind = man.nativeWeightArtifactKind() orelse return 0;
    if (man.gliner_architecture != .span or
        man.gliner_span_encoder_family != .deberta or
        artifact_kind != .safetensors or
        man.safetensors_index_path != null)
    {
        return 0;
    }
    const size_profile = gliner_specialty.profileForWeightSize(
        std.math.cast(u64, artifact_bytes) orelse return 0,
    ) orelse return 0;
    return if (size_profile == declared) artifact_bytes else 0;
}

pub fn addMetalResidentHostSource(plan: *ModelLoadAdmissionPlan, bytes: usize) !void {
    if (bytes == 0) return;
    const resident_host = std.math.add(
        usize,
        plan.resident.host_weight_bytes,
        bytes,
    ) catch return error.ResourceLimitExceeded;
    // Preserve the existing import staging above the newly resident source.
    const peak_host = std.math.add(
        usize,
        plan.peak.host_weight_bytes,
        bytes,
    ) catch return error.ResourceLimitExceeded;
    plan.resident.host_weight_bytes = resident_host;
    plan.peak.host_weight_bytes = peak_host;
}

/// Whether the default CUDA device qualifies for DiffusionGemma's resident
/// BF16 text path. Opens the driver without creating a context.
pub fn diffusionGemmaResidentQualified(store: @import("tensor_store.zig").TensorStore, cfg: @import("gpt.zig").Config) bool {
    if (comptime !@import("build_options").enable_cuda) return false;
    var driver = @import("../ops/cuda/driver.zig").CudaDriver.open() catch return false;
    defer driver.deinit();
    const capability = driver.defaultComputeCapability() orelse return false;
    return @import("../architectures/diffusion_gemma_arithmetic.zig").residentTextQualified(store, cfg.num_hidden_layers, cfg.num_experts_per_tok, capability.major, capability.minor);
}

/// DiffusionGemma's CUDA serving session uploads the routed expert banks and
/// runs the resident BF16 text path when its device qualifies. Those banks
/// are optional mirrors here: admission that cannot fund them loads the
/// ordinary plan, whose experts stay in the mapped GGUF, and the session then
/// sees `allow_automatic_plan == false` and does not select the resident path.
pub fn diffusionGemmaLoadPlan(man: manifest_mod.ModelManifest, backend_kind: backends.BackendType, qualified: *const fn (@import("tensor_store.zig").TensorStore, @import("gpt.zig").Config) bool) !ModelLoadAdmissionPlan {
    const block_diffusion = @import("../pipelines/block_diffusion.zig");
    const arithmetic = @import("../architectures/diffusion_gemma_arithmetic.zig");
    const gguf = try @import("tensor_store.zig").GgufStore.initAbsolute(man.allocator, man.gguf_path.?);
    const store = gguf.tensorStore();
    store.preserveFileCacheOnDeinit();
    defer store.deinit();
    const checkpoint = try block_diffusion.CheckpointMemory.inspect(store, backend_kind);
    const resident: ?block_diffusion.CheckpointMemory = if (backend_kind == .cuda and
        qualified(store, try @import("../architectures/model_definition.zig").diffusionGemmaBackboneFromStore(man.allocator, store)))
    sized: {
        const previous = arithmetic.setResidentText(true);
        defer _ = arithmetic.setResidentText(previous);
        break :sized try block_diffusion.CheckpointMemory.inspect(store, backend_kind);
    } else null;
    var host = checkpoint.host_weights;
    var backend = checkpoint.backend_weights;
    if (man.gguf_projector_path) |path| {
        const projector = try @import("../architectures/gemma4_projector.zig").ProjectorStore.open(man.allocator, path);
        defer projector.close();
        projector.gguf.tensorStore().preserveFileCacheOnDeinit();
        const sizes = try @import("../pipelines/diffusion_media.zig").projectorMemory(projector);
        host = try std.math.add(usize, host, sizes.host);
        backend = try std.math.add(usize, backend, sizes.backend);
    }
    const coherent = if (@import("build_options").enable_cuda and backend_kind == .cuda and
        checkpoint.mapped_expert_bytes != 0 and @import("../architectures/diffusion_gemma.zig").cudaMappedBf16ExpertSources())
    supported: {
        var driver = @import("../ops/cuda/driver.zig").CudaDriver.open() catch break :supported false;
        defer driver.deinit();
        break :supported driver.defaultSupportsMappedBf16Banks();
    } else false;
    const mirrors = if (resident) |sized| try std.math.sub(usize, sized.backend_weights, checkpoint.backend_weights) else 0;
    const upload = if (resident) |sized| @max(checkpoint.largest_dense_upload, sized.largest_dense_upload) else checkpoint.largest_dense_upload;
    return .{
        .bf16_source_bytes = if (coherent) checkpoint.mapped_expert_bytes else 0,
        .bf16_source_pages = if (coherent) checkpoint.mapped_expert_pages else 0,
        .optional_cuda_peak_weight_bytes = mirrors,
        .optional_cuda_resident_weight_bytes = mirrors,
        .peak = .{
            .host_weight_bytes = try std.math.add(usize, host, upload),
            .backend_weight_bytes = try std.math.add(usize, try std.math.add(usize, backend, checkpoint.compact_upload), mirrors),
        },
        .resident = .{ .host_weight_bytes = host, .backend_weight_bytes = try std.math.add(usize, backend, mirrors) },
    };
}

test "DiffusionGemma CUDA load plan funds the resident expert banks as optional mirrors" {
    const env = @import("antfly_platform").env;
    const path = env.getenv("ANTFLY_DIFFUSIONGEMMA_TEXT_GGUF") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const Qualified = struct {
        fn yes(_: @import("tensor_store.zig").TensorStore, _: @import("gpt.zig").Config) bool {
            return true;
        }
        fn no(_: @import("tensor_store.zig").TensorStore, _: @import("gpt.zig").Config) bool {
            return false;
        }
    };
    const man = manifest_mod.ModelManifest{ .allocator = a, .gguf_path = path };
    const ordinary = try diffusionGemmaLoadPlan(man, .cuda, Qualified.no);
    const resident = try diffusionGemmaLoadPlan(man, .cuda, Qualified.yes);
    try std.testing.expectEqual(@as(usize, 0), ordinary.optional_cuda_resident_weight_bytes);
    // Sixty BF16 banks (gate/up and down for 30 layers) are about 46 GB, less
    // the compact BF16 projections' saving over their widened F32 copies.
    std.debug.print("DiffusionGemma optional resident bytes={d} ordinary backend={d}\n", .{ resident.optional_cuda_resident_weight_bytes, ordinary.resident.backend_weight_bytes });
    try std.testing.expect(resident.optional_cuda_resident_weight_bytes > 30 * 1024 * 1024 * 1024);
    try std.testing.expectEqual(resident.optional_cuda_resident_weight_bytes, resident.optional_cuda_peak_weight_bytes);
    const mandatory = resident.withoutOptionalCudaMirrors();
    try std.testing.expectEqual(ordinary.resident.backend_weight_bytes, mandatory.resident.backend_weight_bytes);
    try std.testing.expectEqual(ordinary.peak.backend_weight_bytes, mandatory.peak.backend_weight_bytes);
    // The automatic selection must agree with the device: a GB10 qualifies.
    if (comptime !@import("build_options").enable_cuda) return;
    var driver = @import("../ops/cuda/driver.zig").CudaDriver.open() catch return;
    defer driver.deinit();
    const capability = driver.defaultComputeCapability() orelse return;
    if (capability.major != 12 or capability.minor != 1) return;
    const automatic = try estimateModelLoadAdmission(path, .{ .allocator = a, .gguf_path = path, .config_model_arch = "diffusion_gemma" }, .{ .backend = .cuda }, null, false);
    try std.testing.expectEqual(resident.optional_cuda_resident_weight_bytes, automatic.optional_cuda_resident_weight_bytes);
}

pub fn withNativeAuxiliaryAdmission(man: manifest_mod.ModelManifest, backend: backends.BackendType, base: ModelLoadAdmissionPlan) !ModelLoadAdmissionPlan {
    return withNativeAuxiliaryAdmissionForPolicy(man, backend, base, @import("../ops/cuda/families/gemma4/ple_host.zig").requested());
}

pub fn withNativeAuxiliaryAdmissionForPolicy(man: manifest_mod.ModelManifest, backend: backends.BackendType, base: ModelLoadAdmissionPlan, host_ple: bool) !ModelLoadAdmissionPlan {
    var result = base;
    const metal_projector = backend == .metal and man.hasQwen3VlGgufProjector();
    if ((backend == .native and man.hasLightOnOcr3GgufProjector()) or metal_projector) {
        var mapped = try @import("mapped_gguf.zig").MappedGguf.open(man.allocator, man.gguf_projector_path.?);
        mapped.region.preserveFileCacheOnDeinit();
        defer mapped.deinit(man.allocator);
        const projector = try @import("../architectures/qwen3vl_projector.zig").SharedGgufWeights.footprint(man.allocator, &mapped.parsed, metal_projector);
        const load_bytes = std.math.add(usize, mapped.region.data.len, projector.host_staging) catch return error.ResourceLimitExceeded;
        const peak_bytes = std.math.add(usize, projector.host_resident, load_bytes) catch return error.ResourceLimitExceeded;
        result.resident = try result.resident.merge(.{
            .host_weight_bytes = projector.host_resident,
            .backend_weight_bytes = projector.backend_resident,
        });
        result.peak = try result.peak.merge(.{
            .host_weight_bytes = peak_bytes,
            .backend_weight_bytes = projector.backend_resident,
        });
    }
    // Admit mirrors from the parsed donor inventory. Automatic mirrors can
    // fall back under pressure. A requested BF16 plan must fund its storage.
    const native_plan = @import("../execution/gemma4_native_plan.zig");
    if (backend == .cuda and man.gguf_path != null and native_plan.selected() == .bf16_donors) {
        const explicit = native_plan.explicitSelection() == .bf16_donors;
        // A standalone GGUF has no directory manifest. Use its selected
        // file path just as the native loader does for architecture lookup.
        const root = man.source_root orelse man.gguf_path.?;
        const store = try @import("tensor_store.zig").openFromManifest(man.allocator, man);
        defer {
            store.preserveFileCacheOnDeinit();
            store.deinit();
        }
        const arch = try @import("../architectures/model_definition.zig").detectArchitectureWithGgufFile(man.allocator, root, man, store.ggufFile());
        if (arch == .gpt and (explicit or native_plan.automaticArtifact(arch.gpt, store.ggufFile()))) admitted: {
            const selected = native_plan.Geometry.resolve(arch.gpt) orelse break :admitted;
            if (native_plan.quantizedProjections()) {
                result.automatic_cuda_plan_unfunded = !explicit;
                break :admitted;
            }
            const mirrors = try selected.mirroredBf16Bytes(store.ggufFile() orelse break :admitted);
            if (!explicit) {
                result.optional_cuda_peak_weight_bytes = mirrors;
                result.optional_cuda_resident_weight_bytes = mirrors;
            }
            result.peak.backend_weight_bytes = try std.math.add(usize, result.peak.backend_weight_bytes, mirrors);
            result.resident.backend_weight_bytes = try std.math.add(usize, result.resident.backend_weight_bytes, mirrors);
        }
    }
    if (backend == .cuda and host_ple and man.gguf_path != null) {
        const host_bytes = try session_factory.cudaPleHostBytesForPolicy(man.allocator, man.source_root orelse std.fs.path.dirname(man.gguf_path.?) orelse ".", man, host_ple);
        if (host_bytes != 0) {
            const artifact_bytes = try estimateModelArtifactBytes(man);
            const remaining = std.math.sub(usize, artifact_bytes, host_bytes) catch return error.ResourceLimitExceeded;
            const before = try session_factory.estimateBackendWeightResidencyBytes(.cuda, artifact_bytes);
            const after = try session_factory.estimateBackendWeightResidencyBytes(.cuda, remaining);
            const discount = before - after;
            result.peak.backend_weight_bytes = std.math.sub(usize, result.peak.backend_weight_bytes, discount) catch return error.ResourceLimitExceeded;
            result.resident.backend_weight_bytes = std.math.sub(usize, result.resident.backend_weight_bytes, discount) catch return error.ResourceLimitExceeded;
            try addMetalResidentHostSource(&result, host_bytes);
            result.mapped_host_weight_bytes = host_bytes;
        }
    }
    if (!session_factory.usesJinaRetrievalAdapter(man, backend)) return result;
    const adapter = (try man.jinaRetrievalAdapter()) orelse return result;
    const weights = std.math.cast(usize, try c_file.fileSize(man.allocator, adapter.weights)) orelse return error.ResourceLimitExceeded;
    const config = std.math.cast(usize, try c_file.fileSize(man.allocator, adapter.config)) orelse return error.ResourceLimitExceeded;
    // Mapping/header parsing and F32 staging are temporary on CPU/CUDA. Metal
    // retains the adapter reader for lazy merges; its encoded mapping stays live.
    const peak = try checkedScaledBytes(weights, 5, try checkedScaledBytes(config, 13, 0));
    result.peak.host_weight_bytes = std.math.add(usize, result.peak.host_weight_bytes, peak) catch return error.ResourceLimitExceeded;
    if (backend == .metal) result.resident.host_weight_bytes = std.math.add(usize, result.resident.host_weight_bytes, weights) catch return error.ResourceLimitExceeded;
    return result;
}

pub fn withJinaAdapterAdmission(man: manifest_mod.ModelManifest, backend: backends.BackendType, base: ModelLoadAdmissionPlan) !ModelLoadAdmissionPlan {
    return withNativeAuxiliaryAdmission(man, backend, base);
}

const safetensors_format = @import("safetensors.zig");

/// Every represented tensor must be dense F32 and have a complete checked
/// extent. Unknown/mixed formats keep the existing conservative load plan.
/// This does not read or materialize a numerical tensor payload.
fn strictF32DeviceBytes(header: *const safetensors_format.Header, data_offset: u64, file_bytes: usize) !?usize {
    if (header.tensors.count() == 0 or data_offset % @alignOf(f32) != 0) return null;
    var bytes: usize = 0;
    var it = header.tensors.iterator();
    while (it.next()) |entry| {
        const tensor = entry.value_ptr;
        if (tensor.dtype != .f32 or tensor.data_start % @alignOf(f32) != 0) return null;
        var elements: usize = 1;
        for (tensor.shape) |dimension| {
            if (dimension < 0) return error.InvalidSafetensorsWeightExtent;
            const size = std.math.cast(usize, dimension) orelse return error.ResourceLimitExceeded;
            if (size == 0) return null;
            elements = std.math.mul(usize, elements, size) catch return error.ResourceLimitExceeded;
        }
        const extent = std.math.mul(usize, elements, @sizeOf(f32)) catch return error.ResourceLimitExceeded;
        if (tensor.data_end < tensor.data_start or tensor.data_end - tensor.data_start != extent) return error.InvalidSafetensorsWeightExtent;
        const end = std.math.add(u64, data_offset, tensor.data_end) catch return error.ResourceLimitExceeded;
        if (end > file_bytes) return error.InvalidSafetensorsWeightExtent;
        bytes = std.math.add(usize, bytes, extent) catch return error.ResourceLimitExceeded;
    }
    // Same finite metadata/alignment margin as the retained eager inventory.
    const padded = std.math.add(usize, bytes, @max(bytes / 16, 64 * 1024 * 1024)) catch return error.ResourceLimitExceeded;
    return padded;
}

/// Strict dense upload policy is established from the parsed architecture,
/// not a repository/model name or artifact-size fingerprint. Optional packed,
/// quantized, LoRA, sharded and companion layouts retain their old bound.
fn strictDenseF32CudaLoadPlan(man: manifest_mod.ModelManifest, encoded: usize, packed_weights: bool) !?ModelLoadAdmissionPlan {
    if (packed_weights or man.nativeWeightArtifactKind() != .safetensors or man.nativeCompanion() != .none) return null;
    const span = man.gliner_span_declared and man.gliner_architecture == .span and man.gliner_span_encoder_family == .modern_bert;
    if (!man.laya_declared and !span) return null;
    const nested = if (span) try std.fs.path.join(man.allocator, &.{ std.fs.path.dirname(man.safetensors_path.?) orelse return null, "encoder_config/config.json" }) else null;
    defer if (nested) |path| man.allocator.free(path);
    const config_path = nested orelse man.config_path orelse return null;
    var config_source = try c_file.MmapRegion.initLimited(man.allocator, config_path, 16 * 1024 * 1024);
    defer config_source.deinit();
    if (span) {
        const expected = man.gliner_span_encoder_digest orelse return null;
        if (!std.meta.eql(expected, @import("gliner_boundary_bundle.zig").Digest.of(config_source.data))) return error.ModelArtifactsChanging;
    }
    const cfg = @import("../architectures/modern_bert_config.zig").parseConfig(man.allocator, config_source.data) catch return null;
    if (cfg.lora_rank != 0) return null;
    if (cfg.laya) |decision| {
        if ((try decision.effectiveWeightQuantization()) != .none or decision.packing.enabled()) return null;
    } else if (!span) return null;
    const cuda_weights = @import("cuda_weights.zig");
    const model_definition = @import("../architectures/model_definition.zig");
    // A pruned dev build without these families has no payload to build.
    const architecture: model_definition.ArchConfig = if (span) arch: {
        if (comptime !model_definition.hasPayload(.gliner_modern_bert)) return null;
        break :arch .{ .gliner_modern_bert = cfg };
    } else arch: {
        if (comptime !model_definition.hasPayload(.modern_bert)) return null;
        break :arch .{ .modern_bert = cfg };
    };
    const profile = cuda_weights.cudaProfileForArch(architecture, if (span) .extractor else .classifier, &man) orelse return null;
    // These actual uploader profiles prohibit packed expansion of dense source
    // tensors. Explicit F16/BF16 encoder uploads only reduce this F32 bound.
    if (!cuda_weights.strictF32UploadForProfile(profile, &man)) return null;
    var source = safetensors_format.MMapReader.openFileAbsoluteLimited(man.allocator, man.safetensors_path.?, encoded, 8 * 1024 * 1024) catch |err| switch (err) {
        error.HeaderTooLarge => return null,
        else => return err,
    };
    defer source.deinit();
    const device = (try strictF32DeviceBytes(&source.header, source.data_offset, source.file_bytes.len)) orelse return null;
    // Import/repacking staging remains charged; this removes only speculative
    // F16/quantized expansion from a proved unchanged-F32 device representation.
    const host = std.math.add(usize, encoded, encoded / 4) catch return error.ResourceLimitExceeded;
    return .{ .peak = .{ .host_weight_bytes = host, .backend_weight_bytes = device }, .resident = .{ .backend_weight_bytes = device } };
}

const DeciderCudaWeightInventory = struct {
    // Cover the readout head, device flag and small ownership tables.
    const margin = 64 * 1024 * 1024;
    // Bounded parser allocations, name maps and source ownership metadata.
    const metadata_budget = safetensors_format.MetadataBudget{
        .bytes = @import("decider.zig").metadata_budget_bytes,
        .tensors = @import("decider.zig").metadata_budget_tensors,
    };
    device: usize = margin,
    nf4: bool = false,
    packed_host: usize = 0,
    largest_projection: usize = 0,
    largest_staging: usize = 0,
    largest_mapped_import: usize = 0,
    owned_host_copies: usize = 0,
    all_mapped: bool = c_file.supports_posix_file_advice,

    fn add(self: *@This(), reader: *const safetensors_format.MMapReader, name: []const u8) !bool {
        const weight = reader.header.tensors.get(name) orelse return error.TensorNotFound;
        if (weight.encoding != .dense) return false;
        const dtype = @import("cuda_weights.zig").deciderPackedDestination(name, weight.shape.len, weight.dtype) orelse return false;
        // Validates the shape, bounds and encoded extent without touching the payload.
        const raw = try reader.rawTensorBytes(name);
        const bytes = raw.len;
        const borrowed = reader.borrowsDenseBytes(raw, weight.dtype);
        self.all_mapped = self.all_mapped and reader.mmap_region != null and borrowed;
        // readTensor retains an aligned copy in the host inventory until every
        // CUDA upload is complete. The source mapping remains live as well.
        if (!borrowed) self.owned_host_copies = try std.math.add(usize, self.owned_host_copies, bytes);
        if (bytes == 0) return false;
        const vector = dtype == .f32;
        const projection = dtype == .f16;
        if (projection and self.nf4) {
            // Two nibbles per byte plus one F32 absmax per 64 weights.
            // The host encoder fallback widens one projection to F32.
            const n = bytes / 2;
            const packed_bytes = (n + 1) / 2 + 4 * ((n + 63) / 64);
            self.packed_host = try std.math.add(usize, self.packed_host, packed_bytes);
            self.largest_projection = @max(self.largest_projection, bytes);
            const staging = try std.math.mul(usize, bytes, 2);
            self.largest_staging = @max(self.largest_staging, staging);
            self.largest_mapped_import = @max(self.largest_mapped_import, try std.math.add(usize, bytes, staging));
            return true;
        }
        // Packed vectors retain both their BF16 source and widened F32 slot.
        const device_bytes = if (vector) try std.math.mul(usize, bytes, 3) else bytes;
        const alignment = @import("../ops/cuda/buffer.zig").DeviceBuffer.allocation_alignment;
        self.device = try std.math.add(usize, self.device, try std.math.add(usize, device_bytes, alignment - 1));
        // An ordinary (unpacked) upload converts a single weight at a time.
        const staging = try std.math.mul(usize, bytes, @as(usize, if (projection) 1 else if (vector) 2 else 0));
        self.largest_staging = @max(self.largest_staging, staging);
        // The ordinary upload may need a whole source projection and its host
        // conversion; direct matrix copies retire source PTEs per DMA window.
        const window = @import("../ops/cuda/cuda_compute.zig").mapped_weight_upload_chunk_bytes;
        const source = if (projection or vector) bytes else @min(bytes, window);
        self.largest_mapped_import = @max(self.largest_mapped_import, try std.math.add(usize, source, staging));
        return true;
    }
};

/// The Decider CUDA uploader keeps BF16 matrices at two bytes per element and
/// widens vectors. The bound covers both packed and per-tensor upload paths.
fn deciderCudaLoadPlan(man: manifest_mod.ModelManifest) !?ModelLoadAdmissionPlan {
    return deciderPlanForPrecision(man, @import("decider.zig").deciderNf4Enabled(man.decider_declared));
}

fn deciderPlanForPrecision(man: manifest_mod.ModelManifest, nf4: bool) !?ModelLoadAdmissionPlan {
    if (!man.decider_declared or man.decider_unsupported or man.nativeCompanion() != .none or
        @import("antfly_platform").env.getenvBool("ANTFLY_DECIDER_CUDA_FP32")) return null;
    var inventory: DeciderCudaWeightInventory = .{ .nf4 = nf4 };
    var budget = DeciderCudaWeightInventory.metadata_budget;
    var encoded: usize = 0;
    switch (man.nativeWeightArtifactKind() orelse return null) {
        .safetensors => {
            var reader = try budget.openReader(man.allocator, man.safetensors_path.?);
            defer reader.deinit();
            if (reader.header.tensors.count() == 0) return null;
            encoded = reader.file_bytes.len;
            var names = reader.header.tensors.keyIterator();
            while (names.next()) |name| if (!try inventory.add(&reader, name.*)) return null;
        },
        .sharded_safetensors => {
            const shards = try safetensors_format.ShardedReader.initAbsoluteWithBudget(man.allocator, man.safetensors_index_path.?, budget);
            defer shards.deinit();
            if (shards.index.weight_map.count() == 0) return null;
            var names = shards.index.weight_map.keyIterator();
            while (names.next()) |name| {
                const prior = shards.readers.count();
                const weight = try shards.findTensorMeta(name.*);
                if (shards.readers.count() != prior)
                    encoded = try std.math.add(usize, encoded, weight.reader.file_bytes.len);
                if (!try inventory.add(weight.reader, name.*)) return null;
            }
        },
        else => return null,
    }
    const source = if (inventory.all_mapped) inventory.largest_mapped_import else try std.math.add(usize, try std.math.add(usize, encoded, inventory.owned_host_copies), inventory.largest_staging);
    // At most four simultaneous input projections plus the output matrix.
    // Allow an extra F16 weight on the host for the non-SM80 decode path.
    if (inventory.nf4) {
        const expanded = try std.math.mul(usize, inventory.largest_projection, 5);
        inventory.device = try std.math.add(usize, inventory.device, expanded);
    }
    const resident_host = try std.math.add(usize, try std.math.add(usize, DeciderCudaWeightInventory.margin, inventory.packed_host), inventory.largest_projection);
    const host = try std.math.add(usize, source, resident_host);
    return .{
        .peak = .{ .host_weight_bytes = host, .backend_weight_bytes = inventory.device },
        .resident = .{ .host_weight_bytes = resident_host, .backend_weight_bytes = inventory.device },
        .limit_floor = .{
            .host_limit_bytes = host,
            .backend_limit_bytes = inventory.device,
            .combined_limit_bytes = try std.math.add(usize, host, inventory.device),
        },
    };
}

pub fn estimateBaseModelLoadAdmission(
    model_path: []const u8,
    man: manifest_mod.ModelManifest,
    backend_runtime: backends.BackendRuntime,
    a4b_request: ?backend_contracts.A4bInferenceRequest,
    laya_packed: bool,
) !ModelLoadAdmissionPlan {
    if (man.memorilla_profile) |profile| {
        if (backend_runtime.backend != .cuda and backend_runtime.backend != .metal) return error.UnsupportedMemorillaBackend;
        const qualified = @import("../models/memorilla_qualification.zig");
        try qualified.requireRecipe(profile, man);
        var amounts = try qualified.residencyPlan(man.allocator, profile, model_path);
        if (qualified.metalQ4Decoder(profile) and backend_runtime.backend != .metal)
            return error.UnsupportedMemorillaBackend;
        if (backend_runtime.backend == .metal and (qualified.metalQ4Decoder(profile) or qualified.researchBf16Matrices())) {
            amounts = qualified.metalSharedWeightResidencyPlan(amounts.resident.host_weight_bytes);
        } else if (backend_runtime.backend == .metal) {
            // The Metal store keeps widened host weights for lazy device upload.
            amounts.peak.host_weight_bytes = try std.math.add(usize, amounts.peak.host_weight_bytes, amounts.peak.backend_weight_bytes);
            amounts.resident.host_weight_bytes = amounts.peak.host_weight_bytes;
        }
        return .{ .peak = amounts.peak, .resident = amounts.resident };
    }
    if (man.isDiffusionGemmaGguf()) {
        if (backend_runtime.backend != .cuda and backend_runtime.backend != .metal) return error.UnsupportedBackend;
        return diffusionGemmaLoadPlan(man, backend_runtime.backend, diffusionGemmaResidentQualified);
    }
    // Inspect Decider before generic sizing, which opens the shard index with the
    // ordinary reader's larger metadata allowance.
    if (backend_runtime.backend == .cuda) {
        if (deciderCudaLoadPlan(man) catch |err| switch (err) {
            error.MetadataBudgetExceeded => return error.ResourceLimitExceeded,
            else => return err,
        }) |plan| return plan;
    }
    const weights = try estimateModelArtifactBytes(man);
    if (man.native_arch_hint == .nemotron3_diarization) {
        switch (backend_runtime.backend) {
            .native, .metal, .cuda => {},
            .pjrt, .wasm => return error.UnsupportedBackend,
        }
        // Metal can retain mapped F32 weights alongside device allocations.
        var plan = try nativeModelLoadAdmission(weights, backend_runtime.backend, .{});
        if (backend_runtime.backend == .metal) {
            plan.resident.host_weight_bytes = weights;
            plan.peak.host_weight_bytes = try std.math.add(usize, plan.peak.host_weight_bytes, weights);
        }
        return plan;
    }
    if (man.native_arch_hint == .parakeet) {
        const backend = switch (backend_runtime.backend) {
            .native => @import("../native_parakeet.zig").Backend.native,
            .metal => .metal,
            .cuda => .cuda,
            .pjrt, .wasm => return error.UnsupportedBackend,
        };
        // Position projections grow on first use up to the cache limit.
        // Metal can retain mapped F32 weights alongside device allocations
        // and runs the TDT predictor against host checkpoint rows.
        var plan = try nativeModelLoadAdmission(weights, backend_runtime.backend, .{});
        const resident = if (backend == .native) &plan.resident.host_weight_bytes else &plan.resident.backend_weight_bytes;
        const peak = if (backend == .native) &plan.peak.host_weight_bytes else &plan.peak.backend_weight_bytes;
        const runtime_bytes = backend.positionCacheLimit() + (32 << 20);
        resident.* = try std.math.add(usize, resident.*, runtime_bytes);
        peak.* = try std.math.add(usize, peak.*, runtime_bytes + (32 << 20));
        if (backend == .metal) {
            plan.resident.host_weight_bytes = weights;
            plan.peak.host_weight_bytes = try std.math.add(usize, plan.peak.host_weight_bytes, weights);
        }
        return plan;
    }
    if (man.isQwen4()) {
        if (backend_runtime.backend != .cuda or !man.hasQwen4CudaWeights()) return error.UnsupportedBackend;
        const qwen = @import("../architectures/qwen4_graph.zig");
        if (!man.usesGgufWeights()) {
            if (!qwen.nvfp4.matchesRelease(man.allocator, &man)) return error.UnsupportedRelease;
            const resident = std.math.cast(usize, qwen.nvfp4.resident_bytes + qwen.execution_streams * (qwen.nvfp4.dense_staging_bytes + @import("../ops/cuda/hybrid_decode.zig").workspace_bytes)) orelse return error.UnsupportedBackend;
            const bank = qwen.nvfp4.bank_payload_bytes;
            // Page reclamation after a CUDA upload is advisory. Budget one full
            // mapped BF16 endpoint alongside the expert bank and reader metadata.
            const mapped_endpoint = qwen.vocab_size * 2048 * @sizeOf(u16);
            return .{
                .peak = .{ .backend_weight_bytes = resident + bank, .host_weight_bytes = mapped_endpoint + bank + (512 << 20) },
                .resident = .{ .backend_weight_bytes = resident, .host_weight_bytes = 8 << 20 },
            };
        }
        var mapped = try c_file.MmapRegion.init(man.allocator, man.gguf_path.?);
        mapped.preserveFileCacheOnDeinit();
        defer mapped.deinit();
        const bytes = try qwen.storage(man.allocator, mapped.data, qwen.execution_streams * @import("../ops/cuda/hybrid_decode.zig").workspace_bytes);
        return .{ .peak = .{ .backend_weight_bytes = bytes.peak, .host_weight_bytes = 2 * qwen.header_bytes + (8 << 20) }, .resident = .{ .backend_weight_bytes = bytes.resident, .host_weight_bytes = 8 << 20 } };
    }
    if (man.isInkling2() and man.usesGgufWeights()) {
        if (backend_runtime.backend != .metal) return error.UnsupportedBackend;
        const inkling = @import("../architectures/inkling2_gguf.zig");
        const decoder = try inkling.loadStorage(man.allocator, man.gguf_path.?);
        var resident = try std.math.add(usize, weights, decoder.expansion_bytes);
        var staging = decoder.staging_bytes;
        if (man.gguf_projector_path) |path| {
            const projector = try inkling.loadStorage(man.allocator, path);
            try addArtifactBytes(&resident, man.allocator, path);
            resident = try std.math.add(usize, resident, projector.expansion_bytes);
            staging = @max(staging, projector.staging_bytes);
        }
        var plan = try nativeModelLoadAdmission(resident, .metal, .{});
        // The mapped files supply the weights. Host-owned conversion buffers
        // retire within a layer or endpoint, with room for the parser, router
        // and controller banks that can be live alongside a converted weight.
        plan.peak.host_weight_bytes = try std.math.add(usize, staging, @import("../architectures/inkling2_checkpoint.zig").metal_load_metadata_bytes);
        return plan;
    }
    if (man.isInkling2()) {
        if (backend_runtime.backend == .metal) {
            var total = weights;
            try addArtifactBytes(&total, man.allocator, man.inkling2_adapter_weights_path);
            var plan = try nativeModelLoadAdmission(total, .metal, .{});
            const inkling = @import("../architectures/inkling2_checkpoint.zig");
            const config = man.config_path orelse return plan;
            const resolved = if (man.inkling2_shard_path == null)
                try inkling.resolveShard(man.allocator, man.safetensors_index_path orelse return plan)
            else
                null;
            defer if (resolved) |path| man.allocator.free(path);
            if (try inkling.mappedMetalStagingBytes(man.allocator, config, man.inkling2_shard_path orelse resolved.?)) |staging|
                plan.peak.host_weight_bytes = staging;
            return plan;
        }
        if (backend_runtime.backend != .cuda) return error.UnsupportedBackend;
        var total = weights;
        if (man.inkling2_draft_path) |path| try addArtifactBytes(&total, man.allocator, path);
        return nativeModelLoadAdmission(total, .cuda, .{});
    }
    if (!manifestHasNativeAssets(man)) return onnxModelLoadAdmission(weights, backend_runtime);
    if (backend_runtime.backend == .pjrt) return pjrtArtifactLoadAdmission(man, backend_runtime.pjrt_memory_policy);
    if (backend_runtime.backend == .metal) {
        if (!laya_packed) {
            if (try session_factory.layaResidentLoadAmounts(man, weights)) |resident| {
                return .{ .peak = resident.peak, .resident = resident.resident };
            }
        }
        if (try session_factory.glinerBoundaryResidentLoadAmounts(man, weights)) |resident| {
            return .{ .peak = resident.peak, .resident = resident.resident };
        }
        if (try session_factory.deciderDecoderResidentLoadAmounts(man, weights)) |resident| {
            return .{ .peak = resident.peak, .resident = resident.resident };
        }
    }
    if (backend_runtime.backend == .metal or backend_runtime.backend == .cuda) {
        const config = if (backend_runtime.backend == .cuda)
            try session_factory.resolveCudaA4bInferenceConfigForModelListing(
                man.allocator,
                model_path,
                man,
                a4b_request,
            )
        else
            try session_factory.resolveA4bInferenceConfigForModelListing(
                man.allocator,
                model_path,
                man,
                a4b_request,
            );
        if (config) |resolved| {
            const plan = a4bGpuModelLoadAdmission(resolved, weights, backend_runtime.backend);
            if (backend_runtime.backend != .metal or resolved.residency_mode != .resident or
                !@import("../execution/gemma4_native_plan.zig").metalProjectorProviderSlotsAllowed()) return plan;
            const path = man.gguf_projector_path orelse return plan;
            return withMetalProjectorSlotAdmission(plan, std.math.cast(usize, try c_file.fileSize(man.allocator, path)) orelse return error.ResourceLimitExceeded);
        }
    }
    const extra_backend_resident = if (backend_runtime.backend == .metal)
        session_factory.metalDebertaFastPathAdmissionAmounts(man)
    else if (backend_runtime.backend == .cuda)
        cudaDecideQ8MirrorAdmission(man)
    else
        runtime.tier.memory.AdmissionAmounts{};
    if (backend_runtime.backend == .cuda) if (try strictDenseF32CudaLoadPlan(man, weights, laya_packed)) |precise| return precise;
    var plan = try nativeModelLoadAdmission(weights, backend_runtime.backend, extra_backend_resident);
    if (backend_runtime.backend == .metal) {
        const host_source_bytes = metalQualifiedSpecialtyF32HostSourceBytes(man, weights);
        try addMetalResidentHostSource(&plan, host_source_bytes);
    }
    return plan;
}

test "strict F32 CUDA footprint authenticates every dtype extent and checked dimension" {
    const a = std.testing.allocator;
    const cases = [_][]const u8{
        "{\"w\":{\"dtype\":\"F32\",\"shape\":[2,2],\"data_offsets\":[0,16]}}",
        "{\"w\":{\"dtype\":\"BF16\",\"shape\":[2,2],\"data_offsets\":[0,8]}}",
        "{\"w\":{\"dtype\":\"F32\",\"shape\":[2,2],\"data_offsets\":[0,12]}}",
        "{\"w\":{\"dtype\":\"F32\",\"shape\":[9223372036854775807,9223372036854775807],\"data_offsets\":[0,16]}}",
    };
    for (cases, 0..) |json, index| {
        const padded_header = std.mem.alignForward(usize, json.len, 8);
        const raw = try a.alloc(u8, 8 + padded_header);
        defer a.free(raw);
        std.mem.writeInt(u64, raw[0..8], padded_header, .little);
        @memset(raw[8..], ' ');
        @memcpy(raw[8..][0..json.len], json);
        var parsed = try safetensors_format.parseHeader(a, raw);
        defer parsed.header.deinit();
        switch (index) {
            0 => {
                try std.testing.expectEqual(@as(?usize, 64 * 1024 * 1024 + 16), try strictF32DeviceBytes(&parsed.header, parsed.data_offset, raw.len + 16));
                try std.testing.expectError(error.InvalidSafetensorsWeightExtent, strictF32DeviceBytes(&parsed.header, parsed.data_offset, raw.len + 15));
            },
            1 => try std.testing.expectEqual(@as(?usize, null), try strictF32DeviceBytes(&parsed.header, parsed.data_offset, raw.len + 8)),
            2 => try std.testing.expectError(error.InvalidSafetensorsWeightExtent, strictF32DeviceBytes(&parsed.header, parsed.data_offset, raw.len + 16)),
            3 => try std.testing.expectError(error.ResourceLimitExceeded, strictF32DeviceBytes(&parsed.header, parsed.data_offset, std.math.maxInt(usize))),
            else => unreachable,
        }
    }
}

test "Decider CUDA admission counts merged F16 projections with BF16 vectors and import staging" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const header =
        \\{"model.language_model.layers.0.mlp.up_proj.weight":{"dtype":"F16","shape":[2,4],"data_offsets":[0,16]},"norm":{"dtype":"BF16","shape":[2],"data_offsets":[16,20]}}
    ;
    const header_bytes = comptime std.mem.alignForward(usize, header.len, 8);
    var raw: [8 + header_bytes + 20]u8 = @splat(0);
    std.mem.writeInt(u64, raw[0..8], header_bytes, .little);
    @memset(raw[8..][0..header_bytes], ' ');
    @memcpy(raw[8..][0..header.len], header);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = &raw });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "model.safetensors", a);
    defer a.free(path);
    var man = manifest_mod.ModelManifest{ .allocator = a, .safetensors_path = path, .decider_declared = true };
    const plan = (try deciderCudaLoadPlan(man)).?;
    try std.testing.expectEqual(DeciderCudaWeightInventory.margin + 16 + 3 * 4 + 2 * 255, plan.peak.backend_weight_bytes);
    const peak_host = if (c_file.supports_posix_file_advice) 32 else raw.len + 16;
    try std.testing.expectEqual(DeciderCudaWeightInventory.margin + peak_host, plan.peak.host_weight_bytes);
    try std.testing.expectEqual(plan.peak.backend_weight_bytes, plan.resident.backend_weight_bytes);
    // One partial block covers eight weights with four code bytes and one F32 scale.
    const quant = (try deciderPlanForPrecision(man, true)).?;
    try std.testing.expectEqual(DeciderCudaWeightInventory.margin + 8 + 16, quant.resident.host_weight_bytes);
    try std.testing.expectEqual(DeciderCudaWeightInventory.margin + 3 * 4 + 255 + 5 * 16, quant.resident.backend_weight_bytes);
    try std.testing.expect(quant.peak.host_weight_bytes >= quant.resident.host_weight_bytes + 48);
    // With an odd data offset both tensors get aligned host copies. They
    // survive together until the host session is released after CUDA upload.
    var unaligned: [raw.len + 1]u8 = undefined;
    @memcpy(unaligned[0..raw.len], &raw);
    std.mem.writeInt(u64, unaligned[0..8], header_bytes + 1, .little);
    unaligned[8 + header_bytes] = ' ';
    unaligned[raw.len] = 0;
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = &unaligned });
    const copied = (try deciderCudaLoadPlan(man)).?;
    try std.testing.expectEqual(DeciderCudaWeightInventory.margin + unaligned.len + 20 + 16, copied.peak.host_weight_bytes);
    try std.testing.expectEqual(plan.resident, copied.resident);
    man.decider_unsupported = true;
    try std.testing.expect((try deciderCudaLoadPlan(man)) == null);
}

test "Decider CUDA base admission checks metadata limits before generic artifact sizing" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const oversized_index = try a.alloc(u8, DeciderCudaWeightInventory.metadata_budget.bytes + 1);
    defer a.free(oversized_index);
    @memset(oversized_index, '!');
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors.index.json", .data = oversized_index });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "model.safetensors.index.json", a);
    defer a.free(path);
    var man = manifest_mod.ModelManifest{ .allocator = a, .safetensors_index_path = path, .decider_declared = true };
    try std.testing.expectError(error.ResourceLimitExceeded, estimateBaseModelLoadAdmission(".", man, .{ .backend = .cuda }, null, false));

    var prefix: [8]u8 = undefined;
    std.mem.writeInt(u64, &prefix, DeciderCudaWeightInventory.metadata_budget.bytes, .little);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = &prefix });
    const single = try tmp.dir.realPathFileAlloc(std.testing.io, "model.safetensors", a);
    defer a.free(single);
    man.safetensors_path = single;
    try std.testing.expectError(error.ResourceLimitExceeded, estimateBaseModelLoadAdmission(".", man, .{ .backend = .cuda }, null, false));
}

test "strict F32 load plan uses parsed dense span upload policy and preserves unknown representation fallback" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(std.testing.io, "encoder_config");
    const config = "{\"model_type\":\"modernbert\",\"hidden_size\":64,\"intermediate_size\":128,\"num_hidden_layers\":1,\"num_attention_heads\":1,\"max_position_embeddings\":64}";
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "encoder_config/config.json", .data = config });
    const json = "{\"w\":{\"dtype\":\"F32\",\"shape\":[2,2],\"data_offsets\":[0,16]}}";
    const header_bytes = std.mem.alignForward(usize, json.len, 8);
    const raw = try a.alloc(u8, 8 + header_bytes + 16);
    defer a.free(raw);
    @memset(raw, 0);
    std.mem.writeInt(u64, raw[0..8], header_bytes, .little);
    @memset(raw[8..][0..header_bytes], ' ');
    @memcpy(raw[8..][0..json.len], json);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = raw });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model.safetensors" });
    defer a.free(path);
    var man = manifest_mod.ModelManifest{ .allocator = a, .safetensors_path = path, .gliner_span_declared = true, .gliner_architecture = .span, .gliner_span_encoder_family = .modern_bert, .gliner_span_encoder_digest = @import("gliner_boundary_bundle.zig").Digest.of(config) };
    const plan = (try strictDenseF32CudaLoadPlan(man, raw.len, false)).?;
    try std.testing.expectEqual(@as(usize, 64 * 1024 * 1024 + 16), plan.peak.backend_weight_bytes);
    try std.testing.expectEqual(raw.len + raw.len / 4, plan.peak.host_weight_bytes);
    try std.testing.expectEqual(plan.peak.backend_weight_bytes, plan.resident.backend_weight_bytes);
    try std.testing.expectEqual(@as(?ModelLoadAdmissionPlan, null), try strictDenseF32CudaLoadPlan(man, raw.len, true));
    man.gliner_span_encoder_family = .unknown;
    try std.testing.expectEqual(@as(?ModelLoadAdmissionPlan, null), try strictDenseF32CudaLoadPlan(man, raw.len, false));
    man.gliner_span_encoder_family = .modern_bert;
    man.gliner_span_encoder_digest.?.size_bytes += 1;
    try std.testing.expectError(error.ModelArtifactsChanging, strictDenseF32CudaLoadPlan(man, raw.len, false));
}

test "Inkling Metal admission includes packaged adapter weights before loading" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "base.safetensors", .data = "base" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "adapter.safetensors", .data = "factors" });
    const base = try tmp.dir.realPathFileAlloc(std.testing.io, "base.safetensors", a);
    defer a.free(base);
    const adapter = try tmp.dir.realPathFileAlloc(std.testing.io, "adapter.safetensors", a);
    defer a.free(adapter);
    const man: manifest_mod.ModelManifest = .{
        .allocator = a,
        .config_model_arch = @import("../architectures/inkling2_checkpoint.zig").architecture,
        .safetensors_path = base,
        .inkling2_adapter_weights_path = adapter,
    };
    const expected = try nativeModelLoadAdmission("base".len + "factors".len, .metal, .{});
    try std.testing.expectEqualDeep(expected, try estimateBaseModelLoadAdmission(".", man, .{ .backend = .metal }, null, false));
}

test "released Inkling Metal load admits mapped staging independently of resident weights" {
    const dir = @import("antfly_platform").env.getenv("ANTFLY_INKLING2_METAL_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var man = try manifest_mod.loadFromDir(a, dir);
    defer man.deinit();
    const weights = try estimateModelArtifactBytes(man);
    const ordinary = try nativeModelLoadAdmission(weights, .metal, .{});
    const plan = try estimateBaseModelLoadAdmission(dir, man, .{ .backend = .metal }, null, false);
    try std.testing.expectEqualDeep(ordinary.resident, plan.resident);
    try std.testing.expectEqual(ordinary.peak.backend_weight_bytes, plan.peak.backend_weight_bytes);
    try std.testing.expect(plan.peak.host_weight_bytes > @import("../architectures/inkling2_checkpoint.zig").metal_load_metadata_bytes);
    try std.testing.expect(plan.peak.host_weight_bytes < ordinary.peak.host_weight_bytes);
    std.debug.print("Inkling Metal checkpoint admission resident={d} staging={d} generic_staging={d}\n", .{ plan.resident.backend_weight_bytes, plan.peak.host_weight_bytes, ordinary.peak.host_weight_bytes });
}

fn cudaDecideQ8MirrorAdmission(man: manifest_mod.ModelManifest) runtime.tier.memory.AdmissionAmounts {
    // Cheap pre-load reservation only. Session construction still authenticates
    // both Q8 files and sidecars before enabling any execution mirrors.
    if (man.gliner_classification_head != .label_marker_mlp or man.gliner_span_encoder_family != .deberta or
        man.nativeWeightArtifactKind() != .gguf) return .{};
    return .{ .backend_weight_bytes = @import("../models/gliner_decide_qualification.zig").cuda_q8_projection_mirror_bytes };
}

test "automatic native load admission uses parsed inventory independent of generator marker" {
    try built_architectures.skipUnlessPayload(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const platform = @import("antfly_platform");
    const path = platform.env.getenv("ANTFLY_CUDA_NATIVE_MODEL") orelse return error.SkipZigTest;
    const native_plan = @import("../execution/gemma4_native_plan.zig");
    if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_GEMMA4_NATIVE_PLAN") != null or native_plan.selected() != .bf16_donors) return error.SkipZigTest;
    var manifest = try manifest_mod.loadFromDir(std.testing.allocator, path);
    defer manifest.deinit();
    // The discovery hint must not grant or withhold eligibility. Keep the
    // actual selected artifact and derive geometry/storage from its metadata.
    manifest.gguf_generator_gemma4 = false;
    const plan = try estimateModelLoadAdmission(path, manifest, .{ .backend = .cuda }, null, false);
    // Projections on the quantized weights fund no mirror.
    const mirrors: usize = if (native_plan.quantizedProjections()) 0 else 4508876800;
    try std.testing.expectEqual(mirrors, plan.optional_cuda_peak_weight_bytes);
    try std.testing.expectEqual(mirrors, plan.optional_cuda_resident_weight_bytes);
    try std.testing.expectEqual(mirrors == 0, plan.automatic_cuda_plan_unfunded);
    const direct = manifest_mod.ModelManifest{ .allocator = std.testing.allocator, .gguf_path = manifest.gguf_path.? };
    const direct_plan = try withNativeAuxiliaryAdmissionForPolicy(direct, .cuda, .{ .peak = .{}, .resident = .{} }, false);
    try std.testing.expectEqual(plan.optional_cuda_peak_weight_bytes, direct_plan.optional_cuda_peak_weight_bytes);
    try std.testing.expectEqual(plan.optional_cuda_resident_weight_bytes, direct_plan.optional_cuda_resident_weight_bytes);
    var loaded = try @import("../architectures/model_definition.zig").LoadedModel.fromOwnedManifest(std.testing.allocator, path, try manifest.clone(std.testing.allocator));
    defer loaded.deinit();
    var prepared = try @import("host_weights.zig").prepare(std.testing.allocator, path, &loaded, .{ .intent = .device_upload });
    defer prepared.deinit();
    try std.testing.expect(loaded.weights == null);
    try std.testing.expect(prepared.architecture == .gpt);
    const owned_store = prepared.weights.tensor_store orelse return error.MissingPreparedWeightSource;
    try std.testing.expect(native_plan.automaticArtifact(prepared.architecture.gpt, owned_store.ggufFile()));
    const selected = @import("cuda_weights.zig").nativeExecutionPlan(&prepared, .{}) orelse return error.MissingPreparedNativeExecutionPlan;
    try std.testing.expect(selected.automatic);
    try std.testing.expectEqual(native_plan.Projection.bf16_donors, selected.projection);
    try std.testing.expect(@import("cuda_weights.zig").nativeExecutionPlan(&prepared, .{ .allow_automatic_plan = false }) == null);
    const mandatory = plan.withoutOptionalCudaMirrors();
    try std.testing.expectEqual(plan.peak.backend_weight_bytes - mirrors, mandatory.peak.backend_weight_bytes);
    try std.testing.expectEqual(plan.resident.backend_weight_bytes - mirrors, mandatory.resident.backend_weight_bytes);
}

const built_architectures = @import("../architectures/built.zig");
