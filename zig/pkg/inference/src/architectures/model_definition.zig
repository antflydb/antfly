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

//! Artifact semantics and typed weight sources, independent of backend preparation.
const std = @import("std");
const gliner_specialty = @import("../models/gliner_specialty_qualification.zig");
const platform = @import("antfly_platform");
const compat = @import("../io/compat.zig");
const bert = @import("../models/bert.zig");
const t5_mod = @import("../models/t5.zig");
const gpt_mod = @import("../models/gpt.zig");
const whisper_mod = @import("../models/whisper.zig");
const florence_mod = @import("../models/florence.zig");
const clip_mod = @import("../models/clip.zig");
const clap_mod = @import("../models/clap.zig");
const deberta_mod = @import("../models/deberta.zig");
const layoutlmv3_mod = @import("../models/layoutlmv3.zig");
const modern_bert_arch = @import("modern_bert.zig");
const nomic_bert_arch = @import("nomic_bert.zig");
const embedding_gemma2_arch = @import("embedding_gemma2.zig");
const gliner_boundary_model = @import("../models/gliner_boundary.zig");
const gliner_decide_qualification = @import("../models/gliner_decide_qualification.zig");
const manifest_mod = @import("../models/manifest.zig");
const tensor_store_mod = @import("../models/tensor_store.zig");
const gguf_mod = @import("../gguf/root.zig");
const c_file = @import("../util/c_file.zig");
const built = @import("built.zig");

pub const ArchType = enum {
    bert,
    modern_bert,
    nomic_bert,
    embedding_gemma2,
    deberta,
    t5,
    gpt,
    whisper,
    florence,
    clip,
    clap,
    gliner,
    gliner_modern_bert,
    gliner_boundary,
    layoutlmv3,
};

/// Architecture-specific config, tagged union. A family excluded from a
/// development build (`built.zig`) has a `noreturn` payload.
pub const ArchConfig = union(ArchType) {
    bert: built.Payload(&.{.bert}, bert.Config),
    modern_bert: built.Payload(&.{ .modern_bert, .gliner }, modern_bert_arch.Config),
    nomic_bert: built.Payload(&.{.nomic_bert}, nomic_bert_arch.Config),
    embedding_gemma2: built.Payload(&.{.embedding_gemma2}, embedding_gemma2_arch.Config),
    deberta: built.Payload(&.{ .deberta, .gliner }, deberta_mod.Config),
    t5: built.Payload(&.{.t5}, t5_mod.Config),
    gpt: built.Payload(&.{.gpt}, gpt_mod.Config),
    whisper: built.Payload(&.{.whisper}, whisper_mod.Config),
    florence: built.Payload(&.{.florence}, florence_mod.Config),
    clip: built.Payload(&.{.clip}, clip_mod.Config),
    clap: built.Payload(&.{.clap}, clap_mod.Config),
    gliner: built.Payload(&.{.gliner}, deberta_mod.Config),
    gliner_modern_bert: built.Payload(&.{.gliner}, modern_bert_arch.Config),
    gliner_boundary: built.Payload(&.{.gliner}, gliner_boundary_model.Config),
    layoutlmv3: built.Payload(&.{.layoutlmv3}, layoutlmv3_mod.Config),
};

const arch_families = std.EnumArray(ArchType, built.Family).init(.{
    .bert = .bert,
    .modern_bert = .modern_bert,
    .nomic_bert = .nomic_bert,
    .embedding_gemma2 = .embedding_gemma2,
    .deberta = .deberta,
    .t5 = .t5,
    .gpt = .gpt,
    .whisper = .whisper,
    .florence = .florence,
    .clip = .clip,
    .clap = .clap,
    .gliner = .gliner,
    .gliner_modern_bert = .gliner,
    .gliner_boundary = .gliner,
    .layoutlmv3 = .layoutlmv3,
});

/// Whether this build includes `tag`'s payload. A function that reads a
/// payload through a `*ArchConfig` must return early when this is false:
/// Zig 0.17 lowers a pointer access of a `noreturn` union payload to an
/// unconditional trap at the access, even behind a runtime tag check, so the
/// tag check alone does not protect a pruned development build.
pub fn hasPayload(comptime tag: ArchType) bool {
    return comptime @FieldType(ArchConfig, @tagName(tag)) != noreturn;
}

/// False in a development build that compiles no ArchConfig family (for
/// example `-Ddev-architectures=inkling2`): no architecture session can exist.
pub fn hasAnyPayload() bool {
    return comptime blk: {
        for (@typeInfo(ArchType).@"enum".field_names) |name| if (@FieldType(ArchConfig, name) != noreturn) break :blk true;
        break :blk false;
    };
}

/// Builds `ArchConfig.tag`, or fails when this build excludes the family.
fn arch(comptime tag: ArchType, value: anytype) error{ArchitectureNotBuilt}!ArchConfig {
    if (comptime @FieldType(ArchConfig, @tagName(tag)) == noreturn) return built.notBuilt(comptime arch_families.get(tag));
    return @unionInit(ArchConfig, @tagName(tag), value);
}

/// Backend-independent load result. Owns artifact metadata and the original
/// typed weight source; preparation selects residency, packing and schedules.
pub const LoadedModel = struct {
    manifest: manifest_mod.ModelManifest,
    architecture: ArchConfig,
    weights: ?tensor_store_mod.TensorStore,

    pub fn open(allocator: std.mem.Allocator, path: []const u8) !LoadedModel {
        return fromOwnedManifest(allocator, path, try manifest_mod.loadFromDir(allocator, path));
    }

    /// Capture an already authenticated selection without rediscovering paths.
    /// LoadedModel retains its ordinary sole ownership of all metadata.
    pub fn fromManifest(allocator: std.mem.Allocator, path: []const u8, manifest: *const manifest_mod.ModelManifest) !LoadedModel {
        return fromOwnedManifest(allocator, path, try manifest.clone(allocator));
    }

    /// Consumes metadata on success and failure. Admission can inspect one
    /// snapshot before opening weights without reparsing the artifact manifest.
    pub fn fromOwnedManifest(allocator: std.mem.Allocator, path: []const u8, owned_manifest: manifest_mod.ModelManifest) !LoadedModel {
        var manifest = owned_manifest;
        errdefer manifest.deinit();
        const weights = try tensor_store_mod.openFromManifest(allocator, manifest);
        errdefer weights.deinit();
        // Reuse parsed GGUF metadata instead of mapping and parsing it again.
        var architecture = try detectArchitectureWithGgufFile(allocator, manifest.source_root orelse path, manifest, weights.ggufFile());
        if (architecture == .gpt) try refineRopeDimFromStore(allocator, &architecture.gpt, weights);
        return .{ .manifest = manifest, .architecture = architecture, .weights = weights };
    }

    pub fn takeWeights(self: *LoadedModel) tensor_store_mod.TensorStore {
        const weights = self.weights.?;
        self.weights = null;
        return weights;
    }

    pub fn deinit(self: *LoadedModel) void {
        if (self.weights) |weights| weights.deinit();
        self.manifest.deinit();
        self.* = undefined;
    }
};

/// The language-model weight prefix a safetensors checkpoint actually uses,
/// probed once from its tensor names: the config's (`model.language_model`
/// for a multimodal export), none (a text-only export's `model.layers.*`),
/// or `language_model` (bare `language_model.*`). Every weight then resolves
/// under that one prefix (`gpt.getModelWeight` never falls back per name).
/// Null when no checkpoint names are readable or none of them match: the
/// config's prefix stands.
fn checkpointWeightPrefix(allocator: std.mem.Allocator, model_path: []const u8, configured: []const u8) !?[]const u8 {
    const names = (try checkpointTensorNames(allocator, model_path)) orelse return null;
    defer allocator.free(names);
    return checkpointWeightPrefixFromNames(names, configured);
}

/// `checkpointWeightPrefix` over the bytes that list a checkpoint's tensor
/// names (a safetensors header or an index's weight map).
fn checkpointWeightPrefixFromNames(names: []const u8, configured: []const u8) ?[]const u8 {
    const Candidate = struct { prefix: []const u8, probe: []const u8 };
    var configured_probe: [256]u8 = undefined;
    const configured_name = std.fmt.bufPrint(&configured_probe, "\"{s}.embed_tokens.weight\"", .{configured}) catch return null;
    if (std.mem.indexOf(u8, names, configured_name) != null) return configured;
    const candidates = [_]Candidate{
        .{ .prefix = "model.language_model", .probe = "\"model.language_model.embed_tokens.weight\"" },
        .{ .prefix = "", .probe = "\"model.embed_tokens.weight\"" },
        .{ .prefix = "language_model", .probe = "\"language_model.embed_tokens.weight\"" },
    };
    for (candidates) |candidate| {
        if (std.mem.indexOf(u8, names, candidate.probe) != null) return candidate.prefix;
    }
    return null;
}

/// The bytes naming a safetensors checkpoint's tensors: the index's weight
/// map, else the single file's JSON header. Null without either.
fn checkpointTensorNames(allocator: std.mem.Allocator, model_path: []const u8) !?[]u8 {
    const index_path = try std.fmt.allocPrint(allocator, "{s}/model.safetensors.index.json", .{model_path});
    defer allocator.free(index_path);
    if (c_file.readFileMax(allocator, index_path, 64 * 1024 * 1024)) |bytes| return bytes else |err| switch (err) {
        error.OutOfMemory => return err,
        else => {},
    }
    const single_path = try std.fmt.allocPrint(allocator, "{s}/model.safetensors", .{model_path});
    defer allocator.free(single_path);
    const length_bytes = c_file.readRegion(allocator, single_path, 0, 8) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    defer allocator.free(length_bytes);
    if (length_bytes.len != 8) return null;
    const header_len = std.mem.readInt(u64, length_bytes[0..8], .little);
    if (header_len == 0 or header_len > 256 * 1024 * 1024) return null;
    return c_file.readRegion(allocator, single_path, 8, @intCast(header_len)) catch |err| switch (err) {
        error.OutOfMemory => err,
        else => null,
    };
}

test "a checkpoint's weight prefix is the naming its tensors use" {
    const multimodal = "{\"model.language_model.embed_tokens.weight\":{},\"model.visual.blocks.0.attn.qkv.weight\":{}}";
    const text_only = "{\"model.embed_tokens.weight\":{},\"model.layers.0.input_layernorm.weight\":{}}";
    const bare = "{\"language_model.embed_tokens.weight\":{},\"visual.blocks.0.attn.qkv.weight\":{}}";
    try std.testing.expectEqualStrings("model.language_model", checkpointWeightPrefixFromNames(multimodal, "model.language_model").?);
    try std.testing.expectEqualStrings("", checkpointWeightPrefixFromNames(text_only, "model.language_model").?);
    try std.testing.expectEqualStrings("language_model", checkpointWeightPrefixFromNames(bare, "model.language_model").?);
    try std.testing.expectEqualStrings("vlm.model.language_model", checkpointWeightPrefixFromNames("{\"vlm.model.language_model.embed_tokens.weight\":{}}", "vlm.model.language_model").?);
    try std.testing.expect(checkpointWeightPrefixFromNames("{\"lm_head.weight\":{}}", "model.language_model") == null);
}

pub fn detectArchitecture(allocator: std.mem.Allocator, model_path: []const u8, mf: manifest_mod.ModelManifest) !ArchConfig {
    return detectArchitectureWithGgufFile(allocator, model_path, mf, null);
}

pub fn detectArchitectureWithGgufFile(
    allocator: std.mem.Allocator,
    model_path: []const u8,
    mf: manifest_mod.ModelManifest,
    parsed_gguf: ?*const gguf_mod.format.File,
) !ArchConfig {
    // Recognize a boundary checkpoint before the legacy span branches. Public
    // qualification remains gated independently of this internal typed loader.
    try mf.requireRecognizedGlinerArchitecture();
    if (mf.gliner_architecture == .boundary) {
        const config = mf.gliner_boundary_config orelse return error.InvalidGlinerBoundaryConfig;
        return try arch(.gliner_boundary, config);
    }
    // Try to read config.json for model_type
    const config_path: ?[]u8 = if (mf.config_path) |selected|
        try allocator.dupe(u8, selected)
    else if (mf.source_root == null)
        try std.fmt.allocPrint(allocator, "{s}/config.json", .{model_path})
    else
        null;
    defer if (config_path) |path| allocator.free(path);

    const maybe_config_bytes = if (config_path) |path| c_file.readFile(allocator, path) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => null,
    } else null;
    if (maybe_config_bytes) |config_bytes| {
        defer allocator.free(config_bytes);

        if (try detectModelType(allocator, config_bytes)) |model_type| {
            defer allocator.free(model_type);
            if (std.mem.eql(u8, model_type, "extractor")) {
                if (mf.gliner_architecture == .span and (mf.gliner_span_declared or mf.gliner_specialty_profile != null))
                    try verifyGlinerDecisionSnapshot(config_bytes, mf.gliner_span_config_digest);
                const wrapper = try parseLegacyGlinerWrapper(allocator, config_bytes);
                if (mf.gliner_span_encoder_family == .modern_bert) {
                    return try arch(.modern_bert, try loadGlinerModernBertEncoderConfigVerified(allocator, model_path, mf.gliner_span_encoder_digest));
                }
                // Original Fastino checkpoints keep wrapper metadata here and
                // the actual DeBERTa geometry/activation in a local sidecar.
                var cfg = try loadLegacyGlinerEncoderConfigVerified(allocator, model_path, wrapper, mf.gliner_span_encoder_digest);
                cfg.gliner_count_layer = wrapper.count_layer;
                cfg.gliner_quantized_weights = try glinerGgufMatricesQuantized(allocator, mf, parsed_gguf);
                try applyGlinerLabelTokenIds(allocator, model_path, mf, &cfg);
                return try arch(.gliner, cfg);
            }
            if (mf.gliner_model_type.len > 0) {
                // Split GLiNER bundles keep the DeBERTa encoder config in
                // config.json and use antfly_inference_bundle/gliner_config sidecars
                // to identify the GLiNER wrapper.
                var cfg = try deberta_mod.parseConfig(allocator, config_bytes);
                cfg.gliner_quantized_weights = try glinerGgufMatricesQuantized(allocator, mf, parsed_gguf);
                try applyGlinerLabelTokenIds(allocator, model_path, mf, &cfg);
                return try arch(.gliner, cfg);
            }
            if (embedding_gemma2_arch.isModel(model_type)) {
                if (mf.usesGgufWeights()) return error.UnsupportedEmbeddingGemma2Precision;
                return try arch(.embedding_gemma2, try embedding_gemma2_arch.parseConfig(allocator, config_bytes));
            }
            if (modern_bert_arch.isModernBertModel(model_type)) {
                return try arch(.modern_bert, try modern_bert_arch.parseConfig(allocator, config_bytes));
            }
            if (nomic_bert_arch.isNomicBertModel(model_type)) {
                return try arch(.nomic_bert, try nomic_bert_arch.parseConfig(allocator, config_bytes));
            }
            if (deberta_mod.isDebertaModel(model_type)) {
                return try arch(.deberta, try deberta_mod.parseConfig(allocator, config_bytes));
            }
            if (t5_mod.isT5Model(model_type)) {
                return try arch(.t5, try t5_mod.parseConfig(allocator, config_bytes));
            }
            if (gpt_mod.isUnsupportedGemmaModelType(model_type)) return error.UnsupportedModelArchitecture;
            if (gpt_mod.isGenerativeModel(model_type) or
                std.mem.eql(u8, model_type, "colqwen2") or
                std.mem.eql(u8, model_type, "jina_embeddings_v5"))
            {
                var cfg = try gpt_mod.parseConfig(allocator, config_bytes);
                if (mf.usesGgufWeights()) {
                    if (mf.isLightOnOcr3()) {
                        // GGUF stores the additive RMSNorm offset in the weights.
                        // Split recurrent matrices share HF head order when K and V head counts agree.
                        if (!cfg.hasQwen35VisionArchitectureContract() or cfg.hidden_size != 1024 or cfg.num_hidden_layers != 24 or
                            cfg.qwen35_linear_num_key_heads != 16 or cfg.qwen35_linear_num_value_heads != 16)
                            return error.InvalidMultimodalConfig;
                        const store = if (parsed_gguf == null) try tensor_store_mod.GgufStore.initAbsolute(allocator, mf.gguf_path.?) else null;
                        defer if (store) |owned| owned.tensorStore().deinit();
                        try validateLightOnGguf(parsed_gguf orelse &store.?.parsed, cfg);
                        const projector = try tensor_store_mod.GgufStore.initAbsolute(allocator, mf.gguf_projector_path orelse return error.InvalidProjectorContract);
                        projector.tensorStore().preserveFileCacheOnDeinit();
                        defer projector.tensorStore().deinit();
                        _ = try @import("projector_format.zig").inspectQwen35ClipContract(&projector.parsed, &cfg);
                        cfg.norm_weight_offset = 0;
                        cfg.weight_prefix = "";
                        return try arch(.gpt, cfg);
                    }
                    const gguf_path = mf.gguf_path.?;
                    if (try detectArchitectureFromOptionalGgufFile(allocator, gguf_path, parsed_gguf)) |gguf_config| {
                        switch (gguf_config) {
                            .gpt => |gguf_cfg| overlayGptStructuralConfig(&cfg, gguf_cfg),
                            else => {},
                        }
                    }
                } else if (cfg.weight_prefix.len != 0) {
                    if (try checkpointWeightPrefix(allocator, model_path, cfg.weight_prefix)) |prefix| cfg.weight_prefix = prefix;
                }
                return try arch(.gpt, cfg);
            }
            if (whisper_mod.isWhisperModel(model_type)) {
                return try arch(.whisper, try whisper_mod.parseConfig(allocator, config_bytes));
            }
            if (florence_mod.isFlorenceModel(model_type)) {
                return try arch(.florence, try florence_mod.parseConfig(allocator, config_bytes));
            }
            if (clip_mod.isClipModel(model_type)) {
                return try arch(.clip, try clip_mod.parseConfig(allocator, config_bytes));
            }
            if (clap_mod.isClapModel(model_type)) {
                return try arch(.clap, try clap_mod.parseConfig(allocator, config_bytes));
            }
            if (std.mem.eql(u8, model_type, "layoutlmv3")) {
                return try arch(.layoutlmv3, try layoutlmv3_mod.parseConfig(allocator, config_bytes));
            }
            if (bert.isBertModel(model_type)) {
                return try arch(.bert, try bert.parseConfig(allocator, config_bytes));
            }
        }
    }

    if (mf.usesGgufWeights()) {
        const gguf_path = mf.gguf_path.?;
        if (try detectArchitectureFromOptionalGgufFile(allocator, gguf_path, parsed_gguf)) |gguf_config| {
            return gguf_config;
        }
    }

    // Default: BERT
    return try arch(.bert, makeBertConfig(mf));
}

pub const legacy_gliner_encoder_config_max_bytes: usize = 1024 * 1024;

const LegacyGlinerWrapper = struct {
    count_layer: deberta_mod.GlinerCountLayer = .count_lstm_v2,
    /// deberta.Config defaults describe deberta-v3-base; any other backbone
    /// needs its encoder sidecar.
    base_encoder: bool = true,
};

/// Wrapper fields of a span (`SpanExtractor`) config.json that change the
/// executed graph. Unsupported values fail closed instead of running the
/// wrong head.
fn parseLegacyGlinerWrapper(allocator: std.mem.Allocator, config_bytes: []const u8) !LegacyGlinerWrapper {
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, config_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGlinerConfig;
    const obj = parsed.value.object;
    var wrapper = LegacyGlinerWrapper{};
    if (obj.get("counting_layer")) |value| {
        if (value != .string) return error.InvalidGlinerConfig;
        wrapper.count_layer = std.meta.stringToEnum(deberta_mod.GlinerCountLayer, value.string) orelse
            return error.UnsupportedGlinerCountingLayer;
    }
    if (obj.get("token_pooling")) |value| {
        if (value != .string or !std.mem.eql(u8, value.string, "first")) return error.UnsupportedGlinerTokenPooling;
    }
    if (obj.get("use_moe")) |value| {
        if (value != .bool or value.bool) return error.UnsupportedGlinerMoe;
    }
    if (obj.get("span_head")) |value| if (value == .object) {
        if (value.object.get("span_mode")) |mode| {
            if (mode != .string or !std.mem.eql(u8, mode.string, "markerV0")) return error.UnsupportedGlinerSpanMode;
        }
    };
    if (obj.get("model_name")) |value| if (value == .string) {
        wrapper.base_encoder = std.mem.endsWith(u8, value.string, "deberta-v3-base");
    };
    return wrapper;
}

test "legacy GLiNER wrapper selects the counting layer and rejects unsupported heads" {
    const a = std.testing.allocator;
    const decide = try parseLegacyGlinerWrapper(a,
        \\{"architecture":"span","counting_layer":"count_lstm","model_name":"microsoft/deberta-v3-large","token_pooling":"first","use_moe":false,"span_head":{"span_mode":"markerV0"}}
    );
    try std.testing.expectEqual(deberta_mod.GlinerCountLayer.count_lstm, decide.count_layer);
    try std.testing.expect(!decide.base_encoder);
    const base = try parseLegacyGlinerWrapper(a,
        \\{"model_name":"microsoft/deberta-v3-base"}
    );
    try std.testing.expectEqual(deberta_mod.GlinerCountLayer.count_lstm_v2, base.count_layer);
    try std.testing.expect(base.base_encoder);
    try std.testing.expectError(error.UnsupportedGlinerCountingLayer, parseLegacyGlinerWrapper(a,
        \\{"counting_layer":"count_lstm_moe"}
    ));
    try std.testing.expectError(error.UnsupportedGlinerMoe, parseLegacyGlinerWrapper(a,
        \\{"use_moe":true}
    ));
}

pub fn loadLegacyGlinerEncoderConfig(allocator: std.mem.Allocator, model_path: []const u8, wrapper: LegacyGlinerWrapper) !deberta_mod.Config {
    return loadLegacyGlinerEncoderConfigVerified(allocator, model_path, wrapper, null);
}

fn loadLegacyGlinerEncoderConfigVerified(allocator: std.mem.Allocator, model_path: []const u8, wrapper: LegacyGlinerWrapper, expected: ?gliner_decide_qualification.Digest) !deberta_mod.Config {
    const io = compat.io();
    const managed_receipt = @import("../registry/managed_receipt.zig");
    var receipt = try managed_receipt.loadValidated(allocator, io, model_path);
    defer if (receipt) |*validated| validated.deinit();
    // Match manifest/ModelManager sidecar resolution: a managed receipt is
    // authoritative, and unmanaged local aliases must stay inside the model
    // root. Never resolve the wrapper's encoder-name/remote locator.
    const config_path: ?[]u8 = if (receipt) |*validated|
        if (validated.find("encoder_config/config.json")) |artifact|
            try allocator.dupe(u8, artifact.canonical_path)
        else
            null
    else
        managed_receipt.resolveContainedArtifactPath(allocator, io, model_path, "encoder_config/config.json") catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
    defer if (config_path) |path| allocator.free(path);
    // Built-in geometry is deberta-v3-base; never guess it for other backbones.
    const path = config_path orelse return if (wrapper.base_encoder) .{} else error.MissingGlinerEncoderConfig;
    const snapshot = @import("../runtime/file_snapshot.zig");
    const bytes = try snapshot.read(allocator, io, compat.cwd(), path, legacy_gliner_encoder_config_max_bytes, null);
    defer allocator.free(bytes);
    if (expected != null) try verifyGlinerDecisionSnapshot(bytes, expected);
    return deberta_mod.parseConfig(allocator, bytes);
}

fn loadGlinerModernBertEncoderConfigVerified(allocator: std.mem.Allocator, model_path: []const u8, expected: ?gliner_decide_qualification.Digest) !modern_bert_arch.Config {
    const io = compat.io();
    const managed_receipt = @import("../registry/managed_receipt.zig");
    var receipt = try managed_receipt.loadValidated(allocator, io, model_path);
    defer if (receipt) |*validated| validated.deinit();
    const config_path = if (receipt) |*validated|
        if (validated.find("encoder_config/config.json")) |artifact|
            try allocator.dupe(u8, artifact.canonical_path)
        else
            return error.MissingGlinerEncoderConfig
    else
        try managed_receipt.resolveContainedArtifactPath(allocator, io, model_path, "encoder_config/config.json");
    defer allocator.free(config_path);
    const snapshot = @import("../runtime/file_snapshot.zig");
    const bytes = try snapshot.read(allocator, io, compat.cwd(), config_path, legacy_gliner_encoder_config_max_bytes, null);
    defer allocator.free(bytes);
    if (expected != null) try verifyGlinerDecisionSnapshot(bytes, expected);
    return modern_bert_arch.parseConfig(allocator, bytes);
}

// Sidecars supply multimodal token IDs and preprocessing. Verify that the
// decoder uses the matching hybrid geometry and a Q4_K_M (file type 15: Q4_K
// and Q6_K matrices) or Q8_0 (file type 7) serialization.
fn validateLightOnGguf(file: *const gguf_mod.format.File, cfg: gpt_mod.Config) !void {
    const view = gguf_mod.metadata.View.init(file);
    const file_type = view.getU64("general.file_type");
    const q8_0 = file_type == 7;
    if (!std.mem.eql(u8, view.getString("general.architecture") orelse "", "qwen35") or
        (file_type != 15 and !q8_0) or
        view.getU64("qwen35.block_count") != cfg.num_hidden_layers or
        view.getU64("qwen35.embedding_length") != cfg.hidden_size or
        view.getU64("qwen35.feed_forward_length") != cfg.intermediate_size or
        view.getU64("qwen35.attention.head_count") != cfg.num_attention_heads or
        view.getU64("qwen35.attention.head_count_kv") != cfg.num_key_value_heads or
        view.getU64("qwen35.attention.key_length") != cfg.headDim() or
        view.getU64("qwen35.attention.value_length") != cfg.headDim() or
        view.getU64("qwen35.full_attention_interval") != cfg.qwen35_full_attention_interval or
        view.getU64("qwen35.ssm.conv_kernel") != cfg.qwen35_linear_conv_kernel_dim or
        view.getU64("qwen35.ssm.group_count") != cfg.qwen35_linear_num_key_heads or
        view.getU64("qwen35.ssm.time_step_rank") != cfg.qwen35_linear_num_value_heads or
        view.getU64("qwen35.ssm.state_size") != cfg.qwen35_linear_key_head_dim or
        view.getU64("qwen35.ssm.inner_size") != @as(u64, cfg.qwen35_linear_num_value_heads) * cfg.qwen35_linear_value_head_dim)
        return error.InvalidMultimodalConfig;
    const layers = view.find("qwen35.attention.recurrent_layers") orelse return error.InvalidMultimodalConfig;
    if (layers.value != .array or layers.value.array.values.len != cfg.num_hidden_layers) return error.InvalidMultimodalConfig;
    for (layers.value.array.values, 0..) |flag, i| {
        if (flag != .bool_ or flag.bool_ != cfg.layerUsesQwen35LinearAttention(i)) return error.InvalidMultimodalConfig;
    }
    const catalog = gguf_mod.tensor_catalog.Catalog.init(file);
    const h = cfg.hidden_size;
    const intermediate = cfg.intermediate_size;
    const q = @as(u64, cfg.num_attention_heads) * cfg.headDim();
    const kv = @as(u64, cfg.num_key_value_heads) * cfg.headDim();
    const k = @as(u64, cfg.qwen35_linear_num_key_heads) * cfg.qwen35_linear_key_head_dim;
    const v = @as(u64, cfg.qwen35_linear_num_value_heads) * cfg.qwen35_linear_value_head_dim;
    try requireLightOnTensor(catalog, "token_embd.weight", &.{ h, cfg.vocab_size }, true, q8_0);
    try requireLightOnTensor(catalog, "output_norm.weight", &.{h}, false, q8_0);
    const Spec = struct { []const u8, []const u64, bool };
    const shared = [_]Spec{
        .{ "attn_norm.weight", &.{h}, false },
        .{ "post_attention_norm.weight", &.{h}, false },
        .{ "ffn_gate.weight", &.{ h, intermediate }, true },
        .{ "ffn_up.weight", &.{ h, intermediate }, true },
        .{ "ffn_down.weight", &.{ intermediate, h }, true },
    };
    const recurrent = [_]Spec{
        .{ "attn_qkv.weight", &.{ h, 2 * k + v }, true },
        .{ "attn_gate.weight", &.{ h, v }, true },
        .{ "ssm_alpha.weight", &.{ h, cfg.qwen35_linear_num_value_heads }, true },
        .{ "ssm_beta.weight", &.{ h, cfg.qwen35_linear_num_value_heads }, true },
        .{ "ssm_out.weight", &.{ v, h }, true },
        .{ "ssm_conv1d.weight", &.{ cfg.qwen35_linear_conv_kernel_dim, 2 * k + v }, false },
        .{ "ssm_a", &.{cfg.qwen35_linear_num_value_heads}, false },
        .{ "ssm_dt.bias", &.{cfg.qwen35_linear_num_value_heads}, false },
        .{ "ssm_norm.weight", &.{cfg.qwen35_linear_value_head_dim}, false },
    };
    const attention = [_]Spec{
        .{ "attn_q.weight", &.{ h, 2 * q }, true },
        .{ "attn_k.weight", &.{ h, kv }, true },
        .{ "attn_v.weight", &.{ h, kv }, true },
        .{ "attn_output.weight", &.{ q, h }, true },
        .{ "attn_q_norm.weight", &.{cfg.headDim()}, false },
        .{ "attn_k_norm.weight", &.{cfg.headDim()}, false },
    };
    var buf: [64]u8 = undefined;
    for (0..cfg.num_hidden_layers) |i| {
        const layer: []const Spec = if (cfg.layerUsesQwen35LinearAttention(i)) &recurrent else &attention;
        for ([_][]const Spec{ &shared, layer }) |group| {
            for (group) |spec| {
                const suffix, const dims, const quantized = spec;
                try requireLightOnTensor(catalog, try std.fmt.bufPrint(&buf, "blk.{d}.{s}", .{ i, suffix }), dims, quantized, q8_0);
            }
        }
    }
}

/// A LightOnOCR-3 0.8B decoder GGUF header (no tensor data) whose matrices
/// are `matrix` and whose vectors are `vector`, under `file_type`.
fn lightOnTestGguf(arena: std.mem.Allocator, cfg: gpt_mod.Config, file_type: u32, matrix: gguf_mod.tensor_types.KnownTensorType, vector: gguf_mod.tensor_types.KnownTensorType) !gguf_mod.format.File {
    const format = gguf_mod.format;
    var metadata: std.ArrayList(format.MetadataEntry) = .empty;
    const Scalar = struct { []const u8, u64 };
    const k = @as(u64, cfg.qwen35_linear_num_key_heads) * cfg.qwen35_linear_key_head_dim;
    const v = @as(u64, cfg.qwen35_linear_num_value_heads) * cfg.qwen35_linear_value_head_dim;
    const scalars = [_]Scalar{
        .{ "general.file_type", file_type },
        .{ "qwen35.block_count", cfg.num_hidden_layers },
        .{ "qwen35.embedding_length", cfg.hidden_size },
        .{ "qwen35.feed_forward_length", cfg.intermediate_size },
        .{ "qwen35.attention.head_count", cfg.num_attention_heads },
        .{ "qwen35.attention.head_count_kv", cfg.num_key_value_heads },
        .{ "qwen35.attention.key_length", cfg.headDim() },
        .{ "qwen35.attention.value_length", cfg.headDim() },
        .{ "qwen35.full_attention_interval", cfg.qwen35_full_attention_interval },
        .{ "qwen35.ssm.conv_kernel", cfg.qwen35_linear_conv_kernel_dim },
        .{ "qwen35.ssm.group_count", cfg.qwen35_linear_num_key_heads },
        .{ "qwen35.ssm.time_step_rank", cfg.qwen35_linear_num_value_heads },
        .{ "qwen35.ssm.state_size", cfg.qwen35_linear_key_head_dim },
        .{ "qwen35.ssm.inner_size", v },
    };
    try metadata.append(arena, .{ .key = "general.architecture", .value = .{ .string = "qwen35" } });
    for (scalars) |entry| try metadata.append(arena, .{ .key = entry[0], .value = .{ .u32 = @intCast(entry[1]) } });
    const flags = try arena.alloc(format.MetadataValue, cfg.num_hidden_layers);
    for (flags, 0..) |*flag, i| flag.* = .{ .bool_ = cfg.layerUsesQwen35LinearAttention(i) };
    try metadata.append(arena, .{ .key = "qwen35.attention.recurrent_layers", .value = .{ .array = .{ .element_type = .bool_, .values = flags } } });

    var tensors: std.ArrayList(format.TensorInfo) = .empty;
    const Add = struct {
        fn add(a: std.mem.Allocator, list: *std.ArrayList(format.TensorInfo), name: []const u8, dims: []const u64, known: gguf_mod.tensor_types.KnownTensorType) !void {
            try list.append(a, .{ .name = name, .dimensions = try a.dupe(u64, dims), .tensor_type = .{ .known = known }, .offset = 0, .data_offset = 0 });
        }
    };
    const h = cfg.hidden_size;
    const inter = cfg.intermediate_size;
    const q = @as(u64, cfg.num_attention_heads) * cfg.headDim();
    const kv = @as(u64, cfg.num_key_value_heads) * cfg.headDim();
    const heads = cfg.qwen35_linear_num_value_heads;
    try Add.add(arena, &tensors, "token_embd.weight", &.{ h, cfg.vocab_size }, matrix);
    try Add.add(arena, &tensors, "output_norm.weight", &.{h}, vector);
    const Spec = struct { []const u8, []const u64, bool };
    for (0..cfg.num_hidden_layers) |i| {
        const shared = [_]Spec{
            .{ "attn_norm.weight", &.{h}, false },        .{ "post_attention_norm.weight", &.{h}, false },
            .{ "ffn_gate.weight", &.{ h, inter }, true }, .{ "ffn_up.weight", &.{ h, inter }, true },
            .{ "ffn_down.weight", &.{ inter, h }, true },
        };
        const recurrent = [_]Spec{
            .{ "attn_qkv.weight", &.{ h, 2 * k + v }, true },                    .{ "attn_gate.weight", &.{ h, v }, true },
            .{ "ssm_alpha.weight", &.{ h, heads }, true },                       .{ "ssm_beta.weight", &.{ h, heads }, true },
            .{ "ssm_out.weight", &.{ v, h }, true },                             .{ "ssm_conv1d.weight", &.{ cfg.qwen35_linear_conv_kernel_dim, 2 * k + v }, false },
            .{ "ssm_a", &.{heads}, false },                                      .{ "ssm_dt.bias", &.{heads}, false },
            .{ "ssm_norm.weight", &.{cfg.qwen35_linear_value_head_dim}, false },
        };
        const attention = [_]Spec{
            .{ "attn_q.weight", &.{ h, 2 * q }, true },          .{ "attn_k.weight", &.{ h, kv }, true },
            .{ "attn_v.weight", &.{ h, kv }, true },             .{ "attn_output.weight", &.{ q, h }, true },
            .{ "attn_q_norm.weight", &.{cfg.headDim()}, false }, .{ "attn_k_norm.weight", &.{cfg.headDim()}, false },
        };
        const layer: []const Spec = if (cfg.layerUsesQwen35LinearAttention(i)) &recurrent else &attention;
        for ([_][]const Spec{ &shared, layer }) |group| for (group) |spec| {
            try Add.add(arena, &tensors, try std.fmt.allocPrint(arena, "blk.{d}.{s}", .{ i, spec[0] }), spec[1], if (spec[2]) matrix else vector);
        };
    }
    return .{
        .header = .{ .version = 3, .tensor_count = tensors.items.len, .metadata_count = metadata.items.len },
        .metadata = metadata.items,
        .tensors = tensors.items,
        .alignment = format.default_alignment,
        .data_region_offset = 0,
    };
}

test "LightOnOCR-3 GGUF validation accepts Q8_0 (file type 7) and Q4_K_M, and rejects mixed serializations" {
    try built.skipUnlessPayload(.gpt);
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const cfg = try gpt_mod.parseConfig(arena, @embedFile("../models/testdata/lightonocr3/config.json"));

    // Q8_0: Q8_0 matrices, F32 vectors and convolution.
    const q8 = try lightOnTestGguf(arena, cfg, 7, .Q8_0, .F32);
    try validateLightOnGguf(&q8, cfg);
    // Q4_K_M keeps its own matrix types.
    const q4 = try lightOnTestGguf(arena, cfg, 15, .Q4_K, .F32);
    try validateLightOnGguf(&q4, cfg);

    // File type 7 does not admit K-quant matrices, nor 15 Q8_0 ones.
    const q8_label_k_matrices = try lightOnTestGguf(arena, cfg, 7, .Q4_K, .F32);
    try std.testing.expectError(error.UnsupportedTensorType, validateLightOnGguf(&q8_label_k_matrices, cfg));
    const q4_label_q8_matrices = try lightOnTestGguf(arena, cfg, 15, .Q8_0, .F32);
    try std.testing.expectError(error.UnsupportedTensorType, validateLightOnGguf(&q4_label_q8_matrices, cfg));
    // Vectors stay F32; other file types (F16 = 1, Q8_0 pure = 7 only) are refused.
    const f16_vectors = try lightOnTestGguf(arena, cfg, 7, .Q8_0, .F16);
    try std.testing.expectError(error.UnsupportedTensorType, validateLightOnGguf(&f16_vectors, cfg));
    const f16_file = try lightOnTestGguf(arena, cfg, 1, .Q8_0, .F32);
    try std.testing.expectError(error.InvalidMultimodalConfig, validateLightOnGguf(&f16_file, cfg));

    // One Q8_0 matrix replaced by F16 is refused.
    var one_f16 = try lightOnTestGguf(arena, cfg, 7, .Q8_0, .F32);
    for (one_f16.tensors) |*tensor| {
        if (std.mem.eql(u8, tensor.name, "blk.3.attn_q.weight")) tensor.tensor_type = .{ .known = .F16 };
    }
    try std.testing.expectError(error.UnsupportedTensorType, validateLightOnGguf(&one_f16, cfg));
    // A missing tensor or a wrong shape is refused.
    var missing = try lightOnTestGguf(arena, cfg, 7, .Q8_0, .F32);
    missing.tensors = missing.tensors[0 .. missing.tensors.len - 1];
    try std.testing.expectError(error.MissingWeight, validateLightOnGguf(&missing, cfg));
    var reshaped = try lightOnTestGguf(arena, cfg, 7, .Q8_0, .F32);
    reshaped.tensors[0].dimensions[1] -= 1;
    try std.testing.expectError(error.InvalidTensorShape, validateLightOnGguf(&reshaped, cfg));
}

fn requireLightOnTensor(catalog: gguf_mod.tensor_catalog.Catalog, name: []const u8, dims: []const u64, quantized: bool, q8_0: bool) !void {
    const tensor = catalog.find(name) orelse return error.MissingWeight;
    if (!std.mem.eql(u64, tensor.dimensions, dims)) return error.InvalidTensorShape;
    if (tensor.tensor_type != .known) return error.UnsupportedTensorType;
    const supported = if (!quantized)
        tensor.tensor_type.known == .F32
    else if (q8_0)
        tensor.tensor_type.known == .Q8_0
    else
        tensor.tensor_type.known == .Q4_K or tensor.tensor_type.known == .Q6_K;
    if (!supported) return error.UnsupportedTensorType;
}

/// Whether every encoder-layer matrix in the selected GGUF is quantized. A
/// filtered export may retain dense projections; those still need mirrors to
/// avoid the Metal path's implicit Q8 staging. Embedding tables and the head
/// do not participate in the encoder linear mirror policy.
fn glinerGgufMatricesQuantized(allocator: std.mem.Allocator, mf: manifest_mod.ModelManifest, parsed_gguf: ?*const gguf_mod.format.File) !bool {
    if (!mf.usesGgufWeights()) return false;
    if (parsed_gguf) |file| return ggufEncoderLayerMatricesAllQuantized(file.tensors);
    const store = try tensor_store_mod.GgufStore.initAbsolute(allocator, mf.gguf_path.?);
    defer store.tensorStore().deinit();
    const file = store.tensorStore().ggufFile() orelse return false;
    return ggufEncoderLayerMatricesAllQuantized(file.tensors);
}

fn ggufEncoderLayerMatricesAllQuantized(tensors: []const gguf_mod.format.TensorInfo) bool {
    var found = false;
    for (tensors) |tensor| {
        if (!std.mem.startsWith(u8, tensor.name, "encoder.layer.") or tensor.dimensions.len != 2) continue;
        found = true;
        if (!tensor.tensor_type.isQuantized()) return false;
    }
    return found;
}

test "GLiNER mixed GGUF encoder matrices retain Metal mirrors" {
    var matrix_dims = [_]u64{ 1024, 1024 };
    var embedding_dims = [_]u64{ 1024, 128011 };
    const tensors = [_]gguf_mod.format.TensorInfo{
        .{ .name = "embeddings.word_embeddings.weight", .dimensions = &embedding_dims, .tensor_type = .{ .known = .F32 }, .offset = 0, .data_offset = 0 },
        .{ .name = "encoder.layer.0.attention.self.query_proj.weight", .dimensions = &matrix_dims, .tensor_type = .{ .known = .Q8_0 }, .offset = 0, .data_offset = 0 },
        .{ .name = "encoder.layer.0.attention.self.key_proj.weight", .dimensions = &matrix_dims, .tensor_type = .{ .known = .F32 }, .offset = 0, .data_offset = 0 },
    };
    try std.testing.expect(!ggufEncoderLayerMatricesAllQuantized(&tensors));
    try std.testing.expect(ggufEncoderLayerMatricesAllQuantized(tensors[0..2]));
    try std.testing.expect(!ggufEncoderLayerMatricesAllQuantized(tensors[0..1]));
}

test "GLiNER Decide Q8 bundle can use quantized encoder path" {
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_Q8_BUNDLE_DIR") orelse return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const path = try std.fs.path.join(allocator, &.{ directory, "gliner2-encoder.Q8_0.gguf" });
    defer allocator.free(path);
    const store = try tensor_store_mod.GgufStore.initAbsolute(allocator, path);
    defer store.tensorStore().deinit();
    const file = store.tensorStore().ggufFile() orelse return error.InvalidGguf;
    try std.testing.expect(ggufEncoderLayerMatricesAllQuantized(file.tensors));
}

fn detectArchitectureFromOptionalGgufFile(
    allocator: std.mem.Allocator,
    gguf_path: []const u8,
    parsed_gguf: ?*const gguf_mod.format.File,
) !?ArchConfig {
    if (parsed_gguf) |file| return detectArchitectureFromGgufFile(file);
    return detectArchitectureFromGguf(allocator, gguf_path);
}

test "architecture detection ignores an unselected colocated GGUF" {
    const allocator = std.testing.allocator;
    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .safetensors_path = try allocator.dupe(u8, "model.safetensors"),
        // If architecture detection attempts to inspect this optional export,
        // the deliberately missing path makes the regression fail immediately.
        .gguf_path = try allocator.dupe(u8, "missing-export.gguf"),
    };
    defer manifest.deinit();

    const detected = try detectArchitectureWithGgufFile(
        allocator,
        "missing-model-directory",
        manifest,
        null,
    );
    try std.testing.expect(detected == .bert);
}

fn applyGlinerLabelTokenIds(allocator: std.mem.Allocator, model_path: []const u8, mf: manifest_mod.ModelManifest, cfg: *deberta_mod.Config) !void {
    cfg.label_marker_decision_head = mf.gliner_classification_head == .label_marker_mlp;
    if (mf.gliner_classification_head == .label_marker_mlp and mf.gliner_token_l != 0)
        cfg.classification_token_id = mf.gliner_token_l
    else if (mf.gliner_token_c != 0)
        cfg.classification_token_id = mf.gliner_token_c;
    if (mf.gliner_token_e != 0) cfg.entity_token_id = mf.gliner_token_e;
    if (mf.gliner_token_r != 0) cfg.relation_token_id = mf.gliner_token_r;

    // Captured catalog markers, including rebound legacy manifests, remain
    // authoritative. Never reopen a later or unlisted default token sidecar.
    if (mf.source_root != null or mf.gliner_specialty_profile != null) return;

    const at_path = try std.fmt.allocPrint(allocator, "{s}/added_tokens.json", .{model_path});
    defer allocator.free(at_path);
    if (c_file.readFile(allocator, at_path)) |at_bytes| {
        defer allocator.free(at_bytes);
        const at_parsed = try std.json.parseFromSlice(std.json.Value, allocator, at_bytes, .{});
        defer at_parsed.deinit();
        const classification_marker = if (mf.gliner_classification_head == .label_marker_mlp) "[L]" else "[C]";
        if (at_parsed.value.object.get(classification_marker)) |v| {
            if (v == .integer) cfg.classification_token_id = v.integer;
        }
        if (at_parsed.value.object.get("[E]")) |v| {
            if (v == .integer) cfg.entity_token_id = v.integer;
        }
        if (at_parsed.value.object.get("[R]")) |v| {
            if (v == .integer) cfg.relation_token_id = v.integer;
        }
    } else |err| {
        if (err == error.OutOfMemory) return err;
    }
}

pub fn detectArchitectureFromGguf(allocator: std.mem.Allocator, gguf_path: []const u8) !?ArchConfig {
    const store = try tensor_store_mod.GgufStore.initAbsolute(allocator, gguf_path);
    // Architecture discovery borrows the checkpoint before the weight owner opens it.
    store.tensorStore().preserveFileCacheOnDeinit();
    defer store.tensorStore().deinit();

    const file = store.tensorStore().ggufFile() orelse return null;
    const detected = (try detectArchitectureFromGgufFile(file)) orelse return null;
    return switch (detected) {
        .gpt => |cfg| blk: {
            var refined = cfg;
            if (store.mmap_region) |region| {
                refineRopeDimFromFreqs(&refined, file, region.data);
            }
            break :blk try arch(.gpt, refined);
        },
        else => detected,
    };
}

fn detectArchitectureFromGgufFile(file: *const gguf_mod.format.File) !?ArchConfig {
    const meta = gguf_mod.metadata.View.init(file);
    if (gpt_mod.isUnsupportedGemmaModelType(meta.getString("general.architecture") orelse "")) return error.UnsupportedModelArchitecture;
    if (gpt_mod.parseGgufMetadata(meta)) |cfg| {
        var refined = cfg;
        refineGptConfigFromGgufFile(&refined, file);
        return try arch(.gpt, refined);
    }
    if (bert.parseGgufMetadata(meta)) |cfg| {
        var refined = cfg;
        refineBertConfigFromGgufTensorInfo(&refined, file);
        return try arch(.bert, refined);
    }
    if (t5_mod.parseGgufMetadata(meta)) |cfg| {
        return try arch(.t5, cfg);
    }
    if (whisper_mod.parseGgufMetadata(meta)) |cfg| {
        return try arch(.whisper, cfg);
    }
    if (deberta_mod.parseGgufMetadata(meta)) |cfg| {
        return try arch(.deberta, cfg);
    }
    if (layoutlmv3_mod.parseGgufMetadata(meta)) |cfg| {
        return try arch(.layoutlmv3, cfg);
    }
    if (florence_mod.parseGgufMetadata(meta)) |cfg| {
        return try arch(.florence, cfg);
    }
    if (clip_mod.parseGgufMetadata(meta)) |cfg| {
        return try arch(.clip, cfg);
    }
    if (clap_mod.parseGgufMetadata(meta)) |cfg| {
        return try arch(.clap, cfg);
    }
    return null;
}

pub fn diffusionGemmaBackboneFromStore(allocator: std.mem.Allocator, weights: tensor_store_mod.TensorStore) !gpt_mod.Config {
    const file = weights.ggufFile() orelse return error.InvalidCheckpoint;
    var config = gpt_mod.parseDiffusionGemmaBackboneMetadata(gguf_mod.metadata.View.init(file)) orelse return error.InvalidCheckpoint;
    refineGptConfigFromGgufFile(&config, file);
    try refineRopeDimFromStore(allocator, &config, weights);
    return config;
}

/// Detect effective RoPE dimension from rope_freqs.weight tensor.
/// Gemma 4 uses rope.dimension_count for the frequency domain and may also
/// provide custom frequency factors where a leading prefix is 1.0 and the
/// remaining lanes are ~1e30 (effectively disabling rotation). llama.cpp
/// consumes both contracts. Count that exact mask-shaped prefix to derive the
/// active rotary width while preserving the metadata-derived frequency width.
fn refineRopeDimFromStore(allocator: std.mem.Allocator, config: *gpt_mod.Config, weights: tensor_store_mod.TensorStore) !void {
    const file = weights.ggufFile() orelse return;
    const tensor = findGgufTensor(file, "rope_freqs.weight") orelse return;
    if (tensor.dimensions.len != 1 or tensor.tensor_type != .known or tensor.tensor_type.known != .F32) return;
    // Composite stores deliberately cannot authenticate one complete artifact.
    // Read the declared control tensor through its ordinary routed source; do
    // not reopen a path or weaken ggufArtifactBytes' bundle-identity contract.
    const count = std.math.cast(usize, tensor.dimensions[0]) orelse return error.InvalidTensorShape;
    if (count == 0 or count > config.maxHeadDim() / 2) return;
    const expected_dim = std.math.cast(i64, count) orelse return error.InvalidTensorShape;
    const bytes = std.math.mul(usize, count, @sizeOf(f32)) catch return error.InvalidTensorShape;
    var reference = try weights.describeTensor(allocator, "rope_freqs.weight");
    defer reference.deinit(allocator);
    var loaded = try weights.loadTensorRef(&reference);
    defer loaded.deinit();
    if (loaded.tensor.dtype != .f32 or loaded.tensor.shape.len != 1 or loaded.tensor.shape[0] != expected_dim or loaded.tensor.data.len != bytes)
        return error.InvalidTensorShape;
    refineRopeMask(config, loaded.tensor.data, count);
}

fn refineRopeDimFromFreqs(config: *gpt_mod.Config, file: *const gguf_mod.format.File, raw_data: []const u8) void {
    const tensor = findGgufTensor(file, "rope_freqs.weight") orelse return;
    if (tensor.dimensions.len < 1) return;
    switch (tensor.tensor_type) {
        .known => |k| if (k != .F32) return,
        .bitnet_tl2 => return,
        .unknown => return,
    }

    const n_vals = std.math.cast(usize, tensor.dimensions[0]) orelse return;
    const byte_offset_u64 = std.math.add(u64, file.data_region_offset, tensor.offset) catch return;
    const byte_offset = std.math.cast(usize, byte_offset_u64) orelse return;
    const byte_len = std.math.mul(usize, n_vals, @sizeOf(f32)) catch return;
    const end = std.math.add(usize, byte_offset, byte_len) catch return;
    if (end > raw_data.len) return;

    refineRopeMask(config, raw_data[byte_offset..end], n_vals);
}

fn refineRopeMask(config: *gpt_mod.Config, factors: []const u8, n_vals: usize) void {
    var n_active: u32 = 0;
    for (0..n_vals) |i| {
        const bits = std.mem.readInt(u32, factors[i * @sizeOf(f32) ..][0..4], .little);
        const factor: f32 = @bitCast(bits);
        if (factor == 1.0) {
            n_active += 1;
        } else break;
    }
    if (n_active == 0 or n_active >= n_vals) return;
    // This runtime representation models Gemma's binary active/disabled mask,
    // not arbitrary per-lane scaling. Fail closed for any other factor table.
    for (n_active..n_vals) |i| {
        const bits = std.mem.readInt(u32, factors[i * @sizeOf(f32) ..][0..4], .little);
        const factor: f32 = @bitCast(bits);
        if (!std.math.isFinite(factor) or factor < 1.0e20) return;
    }
    config.rope_dim_override = n_active * 2; // each factor covers a pair of dimensions
    std.log.info("rope_freqs.weight: {d}/{d} active entries -> rope_dim_override={d}", .{ n_active, n_vals, config.rope_dim_override });
}

test "Gemma4 GGUF rope factors refine active lanes despite explicit frequency dimension" {
    var dimensions = [_]u64{256};
    var metadata = [_]gguf_mod.format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "gemma4" } },
        .{ .key = "gemma4.rope.dimension_count", .value = .{ .u32 = 512 } },
        .{ .key = "gemma4.rope.dimension_count_swa", .value = .{ .u32 = 256 } },
    };
    var tensors = [_]gguf_mod.format.TensorInfo{.{
        .name = "rope_freqs.weight",
        .dimensions = &dimensions,
        .tensor_type = .{ .known = .F32 },
        .offset = 0,
        .data_offset = 0,
    }};
    const file = gguf_mod.format.File{
        .header = .{ .version = 3, .tensor_count = 1, .metadata_count = metadata.len },
        .metadata = &metadata,
        .tensors = &tensors,
        .alignment = 32,
        .data_region_offset = 0,
    };
    var factors: [256]f32 = undefined;
    @memset(factors[0..64], 1.0);
    @memset(factors[64..], 1.0e30);

    var config = gpt_mod.Config{
        .family = .gemma,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
        .rope_partial_factor = 1.0,
    };
    refineRopeDimFromFreqs(&config, &file, std.mem.sliceAsBytes(factors[0..]));

    try std.testing.expectEqual(@as(u32, 128), config.rope_dim_override);
    try std.testing.expectEqual(@as(u32, 256), config.layerRopeActiveDim(0));
    try std.testing.expectEqual(@as(u32, 128), config.layerRopeActiveDim(4));
    try std.testing.expectEqual(@as(u32, 512), config.layerRopeFrequencyDim(4));
}

test "GGUF rope refinement rejects non-mask frequency factors" {
    var dimensions = [_]u64{4};
    var tensors = [_]gguf_mod.format.TensorInfo{.{
        .name = "rope_freqs.weight",
        .dimensions = &dimensions,
        .tensor_type = .{ .known = .F32 },
        .offset = 0,
        .data_offset = 0,
    }};
    const file = gguf_mod.format.File{
        .header = .{ .version = 3, .tensor_count = 1, .metadata_count = 0 },
        .metadata = &.{},
        .tensors = &tensors,
        .alignment = 32,
        .data_region_offset = 0,
    };
    var factors = [_]f32{ 1.0, 1.0, 2.0, 2.0 };
    var config = gpt_mod.Config{ .family = .gemma, .rope_dim_override = 0 };
    refineRopeDimFromFreqs(&config, &file, std.mem.sliceAsBytes(factors[0..]));
    try std.testing.expectEqual(@as(u32, 0), config.rope_dim_override);
}

pub fn overlayGptStructuralConfig(target: *gpt_mod.Config, source: gpt_mod.Config) void {
    // Lightweight config.json sidecars often declare only model_type. Keep
    // GGUF stop-token defaults when that sidecar supplies no EOS policy;
    // otherwise generation ignores turn boundaries and runs to max_tokens.
    // An explicit sidecar policy remains authoritative.
    if (target.eos_token_id < 0 and source.eos_token_id >= 0) {
        target.eos_token_id = source.eos_token_id;
        target.extra_eos_token_ids = source.extra_eos_token_ids;
        target.extra_eos_token_ids_len = source.extra_eos_token_ids_len;
    }
    if (target.family == .other or source.family != .llama or target.family == .llama) {
        target.family = source.family;
    }
    target.hidden_size = source.hidden_size;
    target.num_hidden_layers = source.num_hidden_layers;
    target.num_attention_heads = source.num_attention_heads;
    target.num_key_value_heads = source.num_key_value_heads;
    target.attention_head_dim = source.attention_head_dim;
    target.intermediate_size = source.intermediate_size;
    if (source.vocab_size != 0) {
        target.vocab_size = source.vocab_size;
    }
    target.max_position_embeddings = source.max_position_embeddings;
    if (source.sliding_window != 0 or target.sliding_window == 0) {
        target.sliding_window = source.sliding_window;
    }
    target.num_local_experts = source.num_local_experts;
    target.num_experts_per_tok = source.num_experts_per_tok;
    if (target.family == .other or source.family != .llama or target.family == .llama) {
        target.norm_type = source.norm_type;
        target.position_encoding = source.position_encoding;
        target.activation = source.activation;
        target.norm_eps = source.norm_eps;
        target.weight_prefix = source.weight_prefix;
    }
    target.norm_weight_offset = source.norm_weight_offset;
    if (source.rope_theta != 10000.0 or target.rope_theta == 10000.0) {
        target.rope_theta = source.rope_theta;
    }
    // Gemma 4: overlay per-layer GQA and shared KV fields from GGUF.
    if (source.num_kv_shared_layers > 0) target.num_kv_shared_layers = source.num_kv_shared_layers;
    if (source.global_head_dim > 0) target.global_head_dim = source.global_head_dim;
    if (source.num_global_key_value_heads > 0) target.num_global_key_value_heads = source.num_global_key_value_heads;
    // A scalar GGUF feed_forward_length means every layer uses the same size.
    // Keep zero authoritative here: HF Gemma 4 config.json derives a doubled
    // shared-tail size, but some valid GGUF conversions store uniform 10240-wide
    // FFNs. Retaining the sidecar's 20480 makes quant kernels read past the
    // 10240-wide weight and can crash the Metal backend.
    target.shared_layer_intermediate_size = source.shared_layer_intermediate_size;
    if (source.sliding_window_pattern != 6) target.sliding_window_pattern = source.sliding_window_pattern;
    if (source.rope_local_theta != 10000.0 or target.rope_local_theta == 10000.0) {
        target.rope_local_theta = source.rope_local_theta;
    }
    // Gemma 4: Per-Layer Embeddings (PLE).
    if (source.ple_hidden_size > 0) target.ple_hidden_size = source.ple_hidden_size;
    // Active RoPE lanes refined from a mask-shaped rope_freqs.weight tensor.
    if (source.rope_dim_override > 0) target.rope_dim_override = source.rope_dim_override;

    // Fields below describe the GGUF artifact itself rather than a preference, so the
    // GGUF-derived value wins over config.json. `source` is always a fully GGUF-derived
    // config here; the alternative is silently running weights under a description that
    // does not match them.
    //
    // weight_tying is set by observing whether the file carries a separate output.weight.
    // A GGUF with no output.weight may ship a config.json that omits tie_word_embeddings;
    // without this the runtime looks for a lm_head.weight that does not exist.
    target.weight_tying = source.weight_tying;
    // rope_partial_factor is derived from rope.dimension_count against the head dim, which
    // is how llama.cpp reads the same file. unsloth's Gemma 4 config.json claims 0.25 while
    // its GGUF declares full-width rotation, and honoring config.json produced empty output.
    target.rope_partial_factor = source.rope_partial_factor;
    // Softcapping is often absent from GGUF metadata, so only a positive value is authoritative.
    if (source.final_logit_softcapping != 0.0) target.final_logit_softcapping = source.final_logit_softcapping;
}

pub fn refineGptConfigFromGgufTensorInfo(config: *gpt_mod.Config, file: *const gguf_mod.format.File) void {
    refineGemma4AttentionKEqualVFromGgufTensors(config, file);
    if (findGgufTensor(file, "token_embd.weight")) |tensor| {
        if (tensor.dimensions.len >= 2) {
            config.vocab_size = @intCast(tensor.dimensions[tensor.dimensions.len - 1]);
            config.hidden_size = @intCast(tensor.dimensions[tensor.dimensions.len - 2]);
        }
        // No separate output.weight → lm_head reuses embedding weights.
        if (findGgufTensor(file, "output.weight") == null) {
            config.weight_tying = true;
        }
        return;
    }
    if (findGgufTensor(file, "tok_embeddings.weight")) |tensor| {
        if (tensor.dimensions.len >= 2) {
            config.vocab_size = @intCast(tensor.dimensions[tensor.dimensions.len - 1]);
            config.hidden_size = @intCast(tensor.dimensions[tensor.dimensions.len - 2]);
        }
        if (findGgufTensor(file, "output.weight") == null) {
            config.weight_tying = true;
        }
        return;
    }
    if (findGgufTensor(file, "output.weight")) |tensor| {
        if (tensor.dimensions.len >= 2) {
            config.vocab_size = @intCast(tensor.dimensions[tensor.dimensions.len - 1]);
            config.hidden_size = @intCast(tensor.dimensions[tensor.dimensions.len - 2]);
        }
    }
}

fn refineGptConfigFromGgufFile(config: *gpt_mod.Config, file: *const gguf_mod.format.File) void {
    refineGptConfigFromGgufTensorInfo(config, file);
}

/// BERT-family GGUF conversions (e.g. bge-m3) may omit `bert.vocab_size`;
/// the embedding tensor's row count is authoritative.
fn refineBertConfigFromGgufTensorInfo(config: *bert.Config, file: *const gguf_mod.format.File) void {
    if (findGgufTensor(file, "token_embd.weight")) |tensor| {
        if (tensor.dimensions.len >= 2) {
            config.vocab_size = @intCast(tensor.dimensions[tensor.dimensions.len - 1]);
        }
    }
}

fn findGgufTensor(file: *const gguf_mod.format.File, name: []const u8) ?*const gguf_mod.format.TensorInfo {
    for (file.tensors) |*tensor| {
        if (std.mem.eql(u8, tensor.name, name)) return tensor;
    }
    return null;
}

test "gemma4 gguf explicit shared-tail k weights do not disable shared kv" {
    var emb_dims = [_]u64{ 1536, 262144 };
    var k_dims = [_]u64{ 1536, 256 };
    var tensors = [_]gguf_mod.format.TensorInfo{
        .{
            .name = "token_embd.weight",
            .dimensions = &emb_dims,
            .tensor_type = .{ .known = .F16 },
            .offset = 0,
            .data_offset = 64,
        },
        .{
            .name = "blk.15.attn_k.weight",
            .dimensions = &k_dims,
            .tensor_type = .{ .known = .F16 },
            .offset = 0,
            .data_offset = 64,
        },
    };
    const file = gguf_mod.format.File{
        .header = .{ .version = 3, .tensor_count = tensors.len, .metadata_count = 0 },
        .metadata = &.{},
        .tensors = &tensors,
        .alignment = 32,
        .data_region_offset = 64,
    };

    var config = gpt_mod.Config{
        .family = .gemma,
        .num_hidden_layers = 35,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
        .num_kv_shared_layers = 20,
        .shared_layer_intermediate_size = 12288,
    };

    refineGptConfigFromGgufFile(&config, &file);

    try std.testing.expectEqual(@as(u32, 20), config.num_kv_shared_layers);
    try std.testing.expect(config.layerUsesSharedTail(15));
    try std.testing.expect(config.layerSharesKv(15));
    try std.testing.expectEqual(@as(?usize, 13), config.kvDonorLayerIndex(15));
    try std.testing.expectEqual(@as(u32, 12288), config.intermediateSize(15));
}

pub fn sameDigest(left: gliner_decide_qualification.Digest, right: gliner_decide_qualification.Digest) bool {
    return left.size_bytes == right.size_bytes and std.mem.eql(u8, &left.sha256, &right.sha256);
}

pub fn verifyGlinerDecisionSnapshot(bytes: []const u8, expected: ?gliner_decide_qualification.Digest) !void {
    const wanted = expected orelse return error.MissingGlinerDecisionIdentity;
    if (!sameDigest(gliner_decide_qualification.Digest.of(bytes), wanted))
        return error.GlinerDecisionArtifactMismatch;
}

pub fn detectModelType(allocator: std.mem.Allocator, json: []const u8) !?[]const u8 {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, json, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    defer parsed.deinit();

    if (parsed.value != .object) return null;
    const value = parsed.value.object.get("model_type") orelse return null;
    if (value != .string) return null;
    return try allocator.dupe(u8, value.string);
}

pub fn makeBertConfig(mf: manifest_mod.ModelManifest) bert.Config {
    return .{
        .model_type = mf.bert_model_type,
        .vocab_size = mf.bert_vocab_size,
        .hidden_size = mf.hidden_size,
        .num_hidden_layers = mf.num_hidden_layers,
        .num_attention_heads = mf.num_attention_heads,
        .intermediate_size = mf.intermediate_size,
        .max_position_embeddings = mf.max_position_embeddings,
        .type_vocab_size = mf.bert_type_vocab_size,
        .layer_norm_eps = mf.bert_layer_norm_eps,
        .num_labels = mf.num_labels,
        .pad_token_id = mf.bert_pad_token_id,
        .position_embedding_offset = mf.bert_position_embedding_offset,
        .position_id_mode = if (mf.bert_model_type == .roberta) .roberta_padding else .absolute,
    };
}

fn refineGemma4AttentionKEqualVFromGgufTensors(config: *gpt_mod.Config, file: *const gguf_mod.format.File) void {
    if (config.family != .gemma or !config.usesGemmaSlidingAttention()) return;

    const layer = firstFullAttentionLayer(config.*) orelse return;
    if (hasGgufLayerWeight(file, layer, "attn_v.weight", "self_attn.v_proj.weight")) {
        config.attention_k_eq_v = false;
        return;
    }
    if (hasGgufLayerWeight(file, layer, "attn_k.weight", "self_attn.k_proj.weight")) {
        config.attention_k_eq_v = true;
    }
}

fn firstFullAttentionLayer(config: gpt_mod.Config) ?usize {
    if (config.num_hidden_layers == 0) return null;
    for (0..config.num_hidden_layers) |layer| {
        if (!config.layerUsesSlidingAttention(layer)) return layer;
    }
    return null;
}

fn hasGgufLayerWeight(file: *const gguf_mod.format.File, layer: usize, comptime raw_suffix: []const u8, comptime hf_suffix: []const u8) bool {
    var raw_buf: [128]u8 = undefined;
    const raw_name = std.fmt.bufPrint(&raw_buf, "blk.{d}.{s}", .{ layer, raw_suffix }) catch return false;
    if (findGgufTensor(file, raw_name) != null) return true;

    var hf_buf: [160]u8 = undefined;
    const hf_name = std.fmt.bufPrint(&hf_buf, "model.layers.{d}.{s}", .{ layer, hf_suffix }) catch return false;
    return findGgufTensor(file, hf_name) != null;
}

test "LoadedModel transfers the typed weight source independently of metadata and unwinds failures" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"bert\",\"hidden_size\":4,\"num_hidden_layers\":1,\"num_attention_heads\":1,\"intermediate_size\":8,\"vocab_size\":2}" });
    const header = "{\"embeddings.word_embeddings.weight\":{\"dtype\":\"F32\",\"shape\":[2,4],\"data_offsets\":[0,32]}}";
    const padded_len = comptime std.mem.alignForward(usize, header.len, 8);
    var bytes: [8 + padded_len + 32]u8 = undefined;
    @memset(&bytes, ' ');
    std.mem.writeInt(u64, bytes[0..8], padded_len, .little);
    @memcpy(bytes[8..][0..header.len], header);
    const payload = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8 };
    @memcpy(bytes[8 + padded_len ..], std.mem.asBytes(&payload));
    try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = &bytes });
    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer allocator.free(path);
    const Check = struct {
        fn run(a: std.mem.Allocator, model_path: []const u8) !void {
            var model = try LoadedModel.open(a, model_path);
            var owns_model = true;
            defer if (owns_model) model.deinit();
            try std.testing.expect(model.architecture == .bert);
            try std.testing.expectEqual(@as(u32, 4), model.architecture.bert.hidden_size);
            const weights = model.takeWeights();
            defer weights.deinit();
            model.deinit();
            owns_model = false;
            const source = (try weights.weightSource()).?;
            var weight = try source.getTensor("embeddings.word_embeddings.weight");
            defer weight.deinit();
            try std.testing.expectEqualSlices(i64, &.{ 2, 4 }, weight.tensor.shape);
            try std.testing.expectEqualSlices(u8, std.mem.asBytes(&[_]f32{ 1, 2, 3, 4, 5, 6, 7, 8 }), weight.tensor.data);
        }
    };
    try platform.allocator.checkAllAllocationFailures(allocator, Check.run, .{path});
    try Check.run(allocator, path);
}

test "context generation keeps GGUF EOS defaults with a minimal model sidecar" {
    const allocator = std.testing.allocator;
    var gguf_config = gpt_mod.Config{ .eos_token_id = 1 };
    gguf_config.extra_eos_token_ids[0] = 106;
    gguf_config.extra_eos_token_ids_len = 1;
    var minimal = try gpt_mod.parseConfig(allocator,
        \\{"model_type":"gemma4"}
    );
    overlayGptStructuralConfig(&minimal, gguf_config);
    try std.testing.expect(minimal.isEosToken(1));
    try std.testing.expect(minimal.isEosToken(106));
    try std.testing.expect(!minimal.isEosToken(105));

    var explicit = try gpt_mod.parseConfig(allocator,
        \\{"model_type":"gemma4","eos_token_id":[17,23]}
    );
    overlayGptStructuralConfig(&explicit, gguf_config);
    try std.testing.expect(explicit.isEosToken(17));
    try std.testing.expect(explicit.isEosToken(23));
    try std.testing.expect(!explicit.isEosToken(1));
    try std.testing.expect(!explicit.isEosToken(106));
}

pub fn applyQualifiedGlinerSpecialtyExecutionPolicy(arch_config: *ArchConfig, profile: gliner_specialty.Profile) !void {
    if (profile != .pii) return;
    if (comptime !hasPayload(.gliner)) return error.UnsupportedGlinerSpecialtyArtifact;
    if (std.meta.activeTag(arch_config.*) != .gliner) return error.UnsupportedGlinerSpecialtyArtifact;
    arch_config.gliner.metal_require_f32_weight_mirrors = true;
}

test "qualified PII specialty requires DeBERTa F32 mirrors without changing GLiGuard" {
    try built.skipUnlessPayload(.gliner);
    var pii = ArchConfig{ .gliner = .{} };
    try applyQualifiedGlinerSpecialtyExecutionPolicy(&pii, .pii);
    try std.testing.expect(pii.gliner.metal_require_f32_weight_mirrors);

    var guard = ArchConfig{ .gliner = .{} };
    try applyQualifiedGlinerSpecialtyExecutionPolicy(&guard, .gliguard);
    try std.testing.expect(!guard.gliner.metal_require_f32_weight_mirrors);
}

test "GLiNER captured markers ignore later default token overrides" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "added_tokens.json", .data = "{\"[C]\":9,\"[E]\":10,\"[R]\":11,\"[L]\":12}" });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const mf = manifest_mod.ModelManifest{ .allocator = a, .source_root = root, .gliner_token_c = 3, .gliner_token_e = 4, .gliner_token_r = 5, .gliner_token_l = 6 };
    var cfg = deberta_mod.Config{};
    try applyGlinerLabelTokenIds(a, root, mf, &cfg);
    try std.testing.expectEqual(@as(i64, 3), cfg.classification_token_id);
    try std.testing.expectEqual(@as(i64, 4), cfg.entity_token_id);
    try std.testing.expectEqual(@as(i64, 5), cfg.relation_token_id);
    var label = mf;
    label.gliner_classification_head = .label_marker_mlp;
    try applyGlinerLabelTokenIds(a, root, label, &cfg);
    try std.testing.expectEqual(@as(i64, 6), cfg.classification_token_id);
}

test "GGUF rotary refinement reads routed tensors without whole bundle exposure" {
    const a = std.testing.allocator;
    const Write = struct {
        fn integer(list: *std.ArrayList(u8), allocator: std.mem.Allocator, comptime T: type, value: T) !void {
            var bytes: [@sizeOf(T)]u8 = undefined;
            std.mem.writeInt(T, &bytes, value, .little);
            try list.appendSlice(allocator, &bytes);
        }
    };
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(a);
    try data.appendSlice(a, "GGUF");
    try Write.integer(&data, a, u32, 3);
    try Write.integer(&data, a, u64, 1);
    try Write.integer(&data, a, u64, 0);
    const name = "rope_freqs.weight";
    try Write.integer(&data, a, u64, name.len);
    try data.appendSlice(a, name);
    try Write.integer(&data, a, u32, 1);
    try Write.integer(&data, a, u64, 256);
    try Write.integer(&data, a, u32, 0);
    try Write.integer(&data, a, u64, 0);
    while (data.items.len % 32 != 0) try data.append(a, 0);
    for (0..256) |i| try Write.integer(&data, a, u32, @bitCast(@as(f32, if (i < 64) 1 else 1e30)));
    const owner = try tensor_store_mod.GgufStore.initOwnedBytes(a, "rotary-control.gguf", data.items);
    const original = owner.tensorStore();
    defer original.deinit();
    // The routed table still supplies metadata and named tensors, but it is
    // intentionally not the exact complete-artifact implementation identity.
    const routed_table = original.vtable.*;
    var routed = original;
    routed.vtable = &routed_table;
    try std.testing.expect(routed.ggufArtifactBytes() == null);
    var config = gpt_mod.Config{ .family = .gemma, .attention_head_dim = 256, .global_head_dim = 512, .sliding_window = 512, .sliding_window_pattern = 6 };
    try refineRopeDimFromStore(a, &config, routed);
    try std.testing.expectEqual(@as(u32, 128), config.rope_dim_override);
    try std.testing.expectEqual(@as(u32, 128), config.layerRopeActiveDim(5));
    try std.testing.expectEqual(@as(u32, 512), config.layerRopeFrequencyDim(5));
}
